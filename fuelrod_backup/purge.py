"""Selective deletion of local backups (`purge`): by age, by count, or everything in scope."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path

from .catalog import CatalogEntry, list_backups

_STATE_FILE = ".incremental_state.json"


@dataclass
class PurgePlan:
    doomed: list[CatalogEntry] = field(default_factory=list)
    protected: list[CatalogEntry] = field(default_factory=list)  # live incremental chains, kept unless --all

    @property
    def total_bytes(self) -> int:
        return sum(e.size for e in self.doomed)


def build_plan(
    entries: list[CatalogEntry],
    *,
    older_than_days: int | None = None,
    keep_last: int | None = None,
    everything: bool = False,
    chain_files: set[str] | None = None,
    now: float | None = None,
) -> PurgePlan:
    """
    Decide what to delete. Criteria combine with AND: a backup must be older than the cutoff **and**
    outside the newest *keep_last* of its database. ``everything`` ignores both (and chain protection).
    """
    now = time.time() if now is None else now
    chain_files = chain_files or set()
    plan = PurgePlan()
    by_db: dict[tuple[str, str], list[CatalogEntry]] = {}
    for e in entries:
        by_db.setdefault((e.engine, e.database), []).append(e)
    for group in by_db.values():
        newest_first = sorted(group, key=lambda e: e.mtime, reverse=True)
        for rank, e in enumerate(newest_first):
            if everything:
                plan.doomed.append(e)
                continue
            if keep_last is not None and rank < keep_last:
                continue
            if older_than_days is not None and (now - e.mtime) < older_than_days * 86400:
                continue
            if Path(e.file).name in chain_files:
                plan.protected.append(e)
                continue
            plan.doomed.append(e)
    return plan


def delete_plan(plan: PurgePlan, base_dir: Path, *, everything: bool) -> list[Path]:
    """Delete the planned files plus their manifests; with *everything*, the incremental state too."""
    removed: list[Path] = []
    for e in plan.doomed:
        path = Path(e.file)
        stamp_files = [path, *path.parent.glob(f"manifest_{_stamp(path)}.txt")] if _stamp(path) else [path]
        for f in stamp_files:
            try:
                f.unlink()
                removed.append(f)
            except FileNotFoundError:
                pass
    if everything:
        for state in base_dir.rglob(_STATE_FILE):
            state.unlink(missing_ok=True)
    return removed


def _stamp(path: Path) -> str:
    """``app_20261215_101500_inc.dump.gz`` -> ``20261215_101500`` (the manifest's timestamp)."""
    parts = path.name.split(".")[0].split("_")
    return "_".join(parts[-3:-1]) if parts[-1] == "inc" and len(parts) >= 3 else "_".join(parts[-2:])


def collect(base_dir: str, engines: list[str] | None, databases: list[str] | None) -> list[CatalogEntry]:
    entries = list_backups(base_dir, engines)
    return [e for e in entries if not databases or e.database in databases]
