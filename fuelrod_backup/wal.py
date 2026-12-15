"""Prune a PostgreSQL WAL archive folder (``WAL_ARCHIVE_DIR``) after backups.

The folder is whatever ``archive_command`` copies finished segments into. The rule is the one
``pg_archivecleanup`` uses: segments sort by name, everything *before* the oldest segment still wanted is removed, and
the wanted ones are those newer than ``WAL_KEEP_DAYS`` (plus the newest segment of each timeline, always). Only files
named like WAL are touched — segments (optionally compressed), and the ``.backup`` labels that belong to removed
segments. ``.history`` and ``.partial`` files, other files and sub-folders are never deleted.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from pathlib import Path

from .config import Config, DbType, looks_remote

_COMPRESSION = r"(?:\.(?:gz|lz4|zst|bz2|xz))?"
_SEGMENT = re.compile(rf"^([0-9A-F]{{8}})([0-9A-F]{{16}}){_COMPRESSION}$")
_LABEL = re.compile(rf"^([0-9A-F]{{8}})([0-9A-F]{{16}})\.[0-9A-F]{{8}}\.backup{_COMPRESSION}$")


class WalError(RuntimeError):
    """The archive folder is unusable or unsafe to prune."""


@dataclass
class WalPlan:
    directory: Path
    keep_days: int
    remove: list[Path] = field(default_factory=list)
    kept: int = 0
    freed: int = 0

    def to_dict(self) -> dict:
        return {
            "directory": str(self.directory), "keep_days": self.keep_days, "removed": len(self.remove),
            "kept": self.kept, "freed_bytes": self.freed, "files": [p.name for p in self.remove],
        }


def check_directory(directory: str | Path, base_dir: str | Path | None = None) -> Path:
    """The resolved archive folder, or WalError when it is missing, remote, the backup folder itself or too broad."""
    text = str(directory).strip()
    if not text:
        raise WalError("WAL_ARCHIVE_DIR is not set")
    if looks_remote(text):
        raise WalError("WAL_ARCHIVE_DIR must be a local folder (the server writes the archive)")
    path = Path(text).expanduser()
    if not path.is_dir():
        raise WalError(f"WAL archive folder not found: {path}")
    resolved = path.resolve()
    if resolved == Path(resolved.anchor) or len(resolved.parts) < 2:
        raise WalError(f"refusing to prune a drive or filesystem root: {resolved}")
    if base_dir:
        root = Path(str(base_dir)).resolve()
        if resolved == root or resolved in root.parents or root in resolved.parents:
            raise WalError(f"WAL archive {resolved} overlaps the backup folder {root}; use a separate folder")
    return resolved


def plan_prune(directory: Path, keep_days: int, now: float | None = None) -> WalPlan:
    """What would be removed: per timeline, the segments before the oldest one newer than *keep_days*."""
    plan = WalPlan(directory, keep_days)
    if keep_days <= 0:
        return plan
    cutoff = (time.time() if now is None else now) - keep_days * 86400
    segments: dict[str, list[tuple[str, Path]]] = {}
    labels: list[tuple[str, str, Path]] = []
    for entry in directory.iterdir():
        if not entry.is_file() or entry.is_symlink():
            continue
        if m := _SEGMENT.match(entry.name):
            segments.setdefault(m.group(1), []).append((m.group(1) + m.group(2), entry))
        elif m := _LABEL.match(entry.name):
            labels.append((m.group(1), m.group(1) + m.group(2), entry))
    oldest_kept: dict[str, str] = {}
    for timeline, items in segments.items():
        items.sort()
        newer = [name for name, path in items if path.stat().st_mtime >= cutoff]
        oldest_kept[timeline] = newer[0] if newer else items[-1][0]  # never empty a timeline
        for name, path in items:
            if name < oldest_kept[timeline]:
                plan.remove.append(path)
            else:
                plan.kept += 1
    for timeline, name, path in labels:
        if timeline in oldest_kept and name < oldest_kept[timeline]:
            plan.remove.append(path)
    plan.remove.sort()
    plan.freed = sum(p.stat().st_size for p in plan.remove)
    return plan


def prune(directory: Path, keep_days: int, *, dry_run: bool = False, now: float | None = None) -> WalPlan:
    plan = plan_prune(directory, keep_days, now)
    if not dry_run:
        for path in plan.remove:
            path.unlink(missing_ok=True)
    return plan


def prune_after_backup(cfg: Config) -> WalPlan | None:
    """Run by `backup` for PostgreSQL: prune WAL_ARCHIVE_DIR unless WAL_PRUNE is off or no folder is set."""
    if cfg.db_type != DbType.POSTGRES or not cfg.wal_prune or not str(cfg.wal_archive_dir).strip():
        return None
    directory = check_directory(cfg.wal_archive_dir, cfg.base_dir)
    return prune(directory, cfg.wal_keep_days)
