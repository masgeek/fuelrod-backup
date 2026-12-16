"""`backup --dry-run`: what the next backup would do, database by database, without touching anything."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path

from .adapters.base import DbAdapter
from .config import Config

FULL = "full"
INCREMENT = "increment"
SKIP = "skip"
EXCLUDED = "excluded"
NOT_SELECTED = "not selected"


@dataclass
class PlanRow:
    database: str
    action: str
    detail: str
    replaces: list[str] = field(default_factory=list)  # earlier full backups the replace window would delete
    tables: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "database": self.database, "action": self.action, "detail": self.detail,
            "replaces": self.replaces, "tables": self.tables,
        }


def plan_database(db: str, cfg: Config, adapter: DbAdapter) -> PlanRow:
    """Mirror of the decisions `_backup_one` makes, with no dump, no state change and no file written."""
    from .backup import (
        _active_chain_files,
        _chain_depth,
        _load_incremental_state,
        _replaceable,
        _validate_path_component,
        changed_tables,
        tracked_signature,
    )
    from .chains import find_remote_state

    _validate_path_component(db, "database name")
    db_dir = Path(cfg.backup_dir) / db
    kind = adapter.incremental_kind
    if not isinstance(kind, str) or not kind:
        kind = "tables"
    incremental = (
        cfg.incremental and adapter.supports_incremental
        and (not cfg.incremental_databases or db in cfg.incremental_databases)
    )

    def full(reason: str) -> PlanRow:
        row = PlanRow(db, FULL, reason)
        if cfg.replace_window > 0:
            gone = _replaceable(db_dir, time.time(), cfg.replace_window, _active_chain_files(db_dir))
            row.replaces = sorted(p.name for p in gone)
        return row

    if not incremental:
        why = "incremental is off" if not cfg.incremental else (
            "not in INCREMENTAL_DATABASES" if adapter.supports_incremental else "engine has no increments"
        )
        return full(f"full dump ({why})")

    if cfg.force_full:
        return full("full dump (--full: starts a new incremental chain and retires the current one)")

    state = _load_incremental_state(db_dir, allow_pushed=True)
    from_remote = False
    if state is None:
        try:
            state = find_remote_state(cfg, db_dir)
            from_remote = state is not None
        except Exception:  # noqa: BLE001 — an unreachable destination just means no remote chain
            state = None
    if state is None:
        return full("full dump (no incremental chain yet: this one becomes the base)")

    base = str(state.get("base") or "")
    note = " (chain state from the push destination)" if from_remote else ""
    depth = _chain_depth(db_dir, base, state)
    if kind == "tables":
        changed = changed_tables(state.get("signature", {}), tracked_signature(adapter, db, cfg))
        if not changed:
            return PlanRow(db, SKIP, f"no table changes since {base}{note}")
        if depth >= cfg.incremental_keep:
            return full(f"full dump (the chain has {depth}/{cfg.incremental_keep} increments: starts a new one){note}")
        return PlanRow(db, INCREMENT, f"{len(changed)} changed table(s) on {base}{note}", tables=sorted(changed))
    if not base or depth >= cfg.incremental_keep:
        return full(f"full dump (the chain has {depth}/{cfg.incremental_keep} increments: starts a new one){note}")
    if not adapter.can_incremental(db, state):
        return full("full dump (the base can no longer be extended on the server)")
    if not adapter.incremental_pending(db, state):
        return PlanRow(db, SKIP, f"no changes since {base}{note}")
    return PlanRow(db, INCREMENT, f"{kind} increment on {base}{note}")


def plan_engine(cfg: Config, adapter: DbAdapter, databases: list[str] | None) -> dict:
    """A row for every database on the server: what happens to it, or why it is left out."""
    from .backup import _resolve_databases

    available = adapter.list_databases()
    chosen, problem = _resolve_databases(list(databases) if databases else None, cfg, adapter)
    chosen_set = set(chosen)
    excluded = set(cfg.exclude_databases) | set(cfg.exclude_databases_cli)
    rows: list[PlanRow] = []
    for db in available:
        if db in chosen_set:
            try:
                rows.append(plan_database(db, cfg, adapter))
            except Exception as exc:  # noqa: BLE001 — one unreadable database must not hide the others
                rows.append(PlanRow(db, FULL, f"could not be planned precisely: {exc}"))
        elif db in excluded:
            rows.append(PlanRow(db, EXCLUDED, "BACKUP_EXCLUDE_DATABASES / --exclude-db"))
        elif databases:
            rows.append(PlanRow(db, NOT_SELECTED, "not named with --db"))
        else:
            rows.append(PlanRow(db, NOT_SELECTED, "not in BACKUP_DATABASES"))
    return {
        "engine": cfg.db_type.value,
        "replace_window": cfg.replace_window,
        "problem": problem,
        "databases": [r.to_dict() for r in rows],
    }
