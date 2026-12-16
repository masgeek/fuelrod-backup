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
    skipped: list[tuple[str, str]] = field(default_factory=list)  # (engine, database) using incremental backups
    orphan_manifests: list[Path] = field(default_factory=list)  # manifest_*.txt whose dump is already gone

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
    skip_databases: set[tuple[str, str]] | None = None,
    now: float | None = None,
) -> PurgePlan:
    """
    Decide what to delete. Criteria combine with AND: a backup must be older than the cutoff **and**
    outside the newest *keep_last* of its database. ``everything`` ignores both (and chain protection).
    Databases in *skip_databases* (the ones backed up incrementally) are left alone completely.
    """
    now = time.time() if now is None else now
    chain_files = chain_files or set()
    skip_databases = skip_databases or set()
    plan = PurgePlan()
    by_db: dict[tuple[str, str], list[CatalogEntry]] = {}
    for e in entries:
        by_db.setdefault((e.engine, e.database), []).append(e)
    for key, group in by_db.items():
        if key in skip_databases:
            plan.skipped.append(key)
            continue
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


def find_orphan_manifests(
    base_dir: Path,
    entries: list[CatalogEntry],
    plan: PurgePlan,
    *,
    engines: set[str] | None = None,
    databases: set[str] | None = None,
    skip_databases: set[tuple[str, str]] | None = None,
) -> list[Path]:
    """
    ``manifest_<stamp>.txt`` files in a database folder whose dump no longer exists (or is about to go).

    A dump's own manifest is removed with it by :func:`delete_plan`; this finds the ones left behind by earlier
    deletions. Databases in *skip_databases* are left alone, like their dumps.
    """
    skip_databases = skip_databases or set()
    doomed = {e.file for e in plan.doomed}
    live = {(e.engine, e.database, _stamp(Path(e.file))) for e in entries if e.file not in doomed}
    going = {(e.engine, e.database, _stamp(Path(e.file))) for e in entries if e.file in doomed}
    orphans = []
    for manifest in sorted(base_dir.glob("*/*/manifest_*.txt")):
        engine, database = manifest.parent.parent.name, manifest.parent.name
        if (engines and engine not in engines) or (databases and database not in databases):
            continue
        if (engine, database) in skip_databases:
            continue
        key = (engine, database, manifest.name[len("manifest_"):-len(".txt")])
        if key not in live and key not in going:
            orphans.append(manifest)
    return orphans


def incremental_databases(base_dir: Path, configs: list) -> set[tuple[str, str]]:
    """
    ``(engine, database)`` pairs that are backed up incrementally: they hold an incremental state file, or
    their engine's config has INCREMENTAL on for them (an empty INCREMENTAL_DATABASES means every database).
    """
    found: set[tuple[str, str]] = set()
    for state in base_dir.rglob(_STATE_FILE):
        rel = state.parent.relative_to(base_dir).parts
        if len(rel) == 2:
            found.add((rel[0], rel[1]))
    for cfg in configs:
        if not cfg.incremental:
            continue
        engine = cfg.db_type.value
        engine_dir = base_dir / engine
        if not engine_dir.is_dir():
            continue
        for db_dir in (d for d in engine_dir.iterdir() if d.is_dir()):
            if not cfg.incremental_databases or db_dir.name in cfg.incremental_databases:
                found.add((engine, db_dir.name))
    return found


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
    for manifest in plan.orphan_manifests:
        try:
            manifest.unlink()
            removed.append(manifest)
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
