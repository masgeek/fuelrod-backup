"""Is a database ready for incremental backups? Server prerequisites plus the state of its backup chain."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from .adapters.base import DbAdapter
from .config import Config

# Verdicts, most to least urgent.
BLOCKED = "blocked"      # incremental cannot work: every run is a full dump
NEEDS_FULL = "needs-full"  # fine, but the next run starts a new chain with a full dump
READY = "ready"          # the next run writes an increment (or skips when nothing changed)
EXCLUDED = "excluded"    # not in INCREMENTAL_DATABASES: always a full dump, by choice
DISABLED = "disabled"    # INCREMENTAL=false


@dataclass
class DbReadiness:
    database: str
    status: str
    next_run: str
    detail: str
    base: str | None = None
    chain_depth: int | None = None
    hints: list[str] = field(default_factory=list)

    @property
    def applied(self) -> bool:
        """Incremental backups are switched on for this database (whatever state its chain is in)."""
        return self.status not in (EXCLUDED, DISABLED)

    def as_dict(self) -> dict:
        return {
            "database": self.database, "applied": self.applied, "status": self.status,
            "next_run": self.next_run, "detail": self.detail, "base": self.base,
            "chain_depth": self.chain_depth, "hints": self.hints,
        }


def _read_state(db_dir: Path) -> tuple[dict | None, str | None]:
    """The sidecar state and, when it cannot be used, the reason why."""
    path = db_dir / ".incremental_state.json"
    if not path.is_file():
        return None, "no full backup has been recorded yet"
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None, "the chain state file is unreadable"
    if not isinstance(state, dict):
        return None, "the chain state file is malformed"
    if state.get("kind", "tables") == "tables" and any("." not in t for t in state.get("signature", {})):
        return None, "the chain was recorded by an older version: the next run starts a new one"
    base = state.get("base")
    if not base:
        return None, "the chain state names no base backup"
    if not (db_dir / base).is_file():
        from . import pushed

        # Deleted locally after a push is fine: the next increment needs only this state file.
        if not pushed.is_pushed(db_dir.parent.parent, f"{db_dir.parent.name}/{db_dir.name}/{base}"):
            return None, f"the base backup {base} no longer exists"
    return state, None


def check_database(cfg: Config, adapter: DbAdapter, database: str, prerequisites_ok: bool) -> DbReadiness:
    """Readiness of one database for the next ``backup`` run."""
    from .backup import _chain_depth, changed_tables, tracked_signature

    if not cfg.incremental:
        return DbReadiness(database, DISABLED, "full", "INCREMENTAL is false")
    if cfg.incremental_databases and database not in cfg.incremental_databases:
        return DbReadiness(database, EXCLUDED, "full", "not in INCREMENTAL_DATABASES")
    blocker = adapter.incremental_blocker(database)
    if blocker:
        return DbReadiness(database, BLOCKED, "full", blocker)
    if not prerequisites_ok:
        return DbReadiness(database, BLOCKED, "full", "a server prerequisite is missing (see above)")

    db_dir = (Path(cfg.backup_dir) / database)
    state, reason = _read_state(db_dir)
    if state is None:
        return DbReadiness(database, NEEDS_FULL, "full", reason or "no usable chain")

    base = state.get("base")
    kind = state.get("kind", "tables")
    depth = _chain_depth(db_dir, base, state)
    common = {"base": base, "chain_depth": depth}
    if kind == "tables":
        try:
            changed = changed_tables(state.get("signature", {}), tracked_signature(adapter, database, cfg))
        except Exception as exc:  # noqa: BLE001 — report it, do not crash the whole check
            return DbReadiness(database, BLOCKED, "full", f"could not read table change counters: {exc}", **common)
        if changed and depth >= cfg.incremental_keep:
            return DbReadiness(
                database, NEEDS_FULL, "full",
                f"the chain is full ({depth}/{cfg.incremental_keep} increments): the next run starts a new one",
                **common,
            )
        if changed:
            return DbReadiness(
                database, READY, f"increment of {len(changed)} table(s)",
                f"{len(changed)} table(s) changed since {base}", **common,
            )
        return DbReadiness(database, READY, "skip (nothing changed)", f"no table changes since {base}", **common)

    if depth >= cfg.incremental_keep:
        return DbReadiness(
            database, NEEDS_FULL, "full",
            f"the chain is full ({depth}/{cfg.incremental_keep} increments): the next run starts a new one", **common,
        )
    try:
        possible = adapter.can_incremental(database, state)
    except Exception as exc:  # noqa: BLE001
        return DbReadiness(database, BLOCKED, "full", f"could not check the chain against the server: {exc}", **common)
    if not possible:
        return DbReadiness(
            database, NEEDS_FULL, "full",
            "the base can no longer be extended on the server (a newer full backup, or purged binary logs)", **common,
        )
    try:
        pending = adapter.incremental_pending(database, state)
    except Exception as exc:  # noqa: BLE001
        return DbReadiness(database, BLOCKED, "full", f"could not read the server position: {exc}", **common)
    nxt = "increment" if pending else "skip (nothing changed)"
    detail = f"{depth}/{cfg.incremental_keep} increments on {base}"
    return DbReadiness(database, READY, nxt, detail, **common)


def check_engine(cfg: Config, adapter: DbAdapter, databases: list[str]) -> dict:
    """Prerequisites of the engine plus a readiness row per database."""
    prereqs: list[dict] = []
    ok = True
    if cfg.incremental and adapter.supports_incremental:
        try:
            for status, message, hint in adapter.incremental_prerequisites():
                prereqs.append({"status": status, "message": message, "hint": hint})
                ok = ok and status == "ok"
        except Exception as exc:  # noqa: BLE001
            prereqs.append({"status": "fail", "message": f"could not check prerequisites: {exc}", "hint": ""})
            ok = False
    rows = [check_database(cfg, adapter, db, ok) for db in databases]
    return {
        "engine": cfg.db_type.value,
        "supported": adapter.supports_incremental,
        "enabled": cfg.incremental,
        "listed": list(cfg.incremental_databases),  # empty = every database
        "prerequisites": prereqs,
        "databases": [r.as_dict() for r in rows],
    }
