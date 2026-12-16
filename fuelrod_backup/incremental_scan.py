"""Find the schemas worth backing up incrementally (big ones), verify they can be, and plan the config changes."""

from __future__ import annotations

from dataclasses import dataclass, field

from .adapters.base import DbAdapter
from .config import Config
from .fileutil import human_size

CANDIDATE = "candidate"        # big enough and verified: safe to switch on
UNVERIFIED = "unverified"      # big enough, but incremental backups cannot work yet (reason given)
BELOW = "below-threshold"      # no schema reaches the threshold
UNSUPPORTED = "unsupported"    # this engine cannot report schema sizes
SKIPPED = "skipped"            # verified, but the user ticked no schema for it


@dataclass
class SchemaRow:
    name: str
    size: int
    big: bool

    def to_dict(self) -> dict:
        return {"schema": self.name, "bytes": self.size, "size": human_size(self.size), "candidate": self.big}


@dataclass
class DbScan:
    database: str
    status: str
    schemas: list[SchemaRow] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)
    unit: str = "schema"  # "database" for engines whose increments cover the whole database (MariaDB, SQL Server)
    applied: bool = False  # incremental backups are already switched on for this database in the current config
    tracked: list[str] = field(default_factory=list)  # PostgreSQL: the schemas those increments follow (empty = all)

    @property
    def candidates(self) -> list[str]:
        return [s.name for s in self.schemas if s.big]

    @property
    def all_schemas(self) -> list[str]:
        return [s.name for s in self.schemas]

    def to_dict(self) -> dict:
        return {
            "database": self.database, "status": self.status, "unit": self.unit, "candidate_schemas": self.candidates,
            "schemas": [s.to_dict() for s in self.schemas], "problems": self.problems,
            "applied": self.applied, "tracked_schemas": self.tracked,
        }


def scan_database(
    cfg: Config, adapter: DbAdapter, database: str, min_bytes: int, prerequisites_ok: bool,
    failed: list[str] | None = None,
) -> DbScan:
    """Size every schema of *database*; for the big ones, check that increments can really be taken."""
    if not adapter.supports_schema_sizes:
        return DbScan(database, UNSUPPORTED, problems=[f"{cfg.db_type.value} cannot report schema sizes"])
    try:
        sizes = adapter.schema_sizes(database)
    except Exception as exc:  # noqa: BLE001 — report it per database instead of aborting the whole scan
        return DbScan(database, UNVERIFIED, problems=[f"could not read schema sizes: {exc}"])
    rows = [SchemaRow(name, size, size >= min_bytes) for name, size in sizes.items()]
    unit = "schema" if adapter.incremental_kind == "tables" else "database"
    result = DbScan(database, BELOW, rows, unit=unit)
    if not result.candidates:
        return result

    problems: list[str] = []
    if not prerequisites_ok:
        problems.append(
            "; ".join(failed) if failed else "a server prerequisite for incremental backups is missing (see above)"
        )
    blocker = adapter.incremental_blocker(database)
    if blocker:
        problems.append(blocker)
    if not problems and unit == "database":
        pass  # prerequisites (binary logging, differentials) are all there is to verify for a whole-database chain
    elif not problems:
        try:
            wanted = set(result.candidates)
            tracked = [t for t in adapter.table_change_signature(database) if t.split(".", 1)[0] in wanted]
        except Exception as exc:  # noqa: BLE001
            problems.append(f"could not read table change counters: {exc}")
        else:
            if not tracked:
                problems.append("no table in the big schemas has change counters yet (empty, or statistics reset)")
    result.problems = problems
    result.status = UNVERIFIED if problems else CANDIDATE
    return result


def scan_engine(cfg: Config, adapter: DbAdapter, databases: list[str], min_bytes: int) -> dict:
    """Prerequisites of the engine plus a scan row per database."""
    prereqs: list[dict] = []
    ok = True
    if adapter.supports_incremental:
        try:
            for status, message, hint in adapter.incremental_prerequisites():
                prereqs.append({"status": status, "message": message, "hint": hint})
                ok = ok and status == "ok"
        except Exception as exc:  # noqa: BLE001
            prereqs.append({"status": "fail", "message": f"could not check prerequisites: {exc}", "hint": ""})
            ok = False
    else:
        ok = False
        prereqs.append({"status": "fail", "message": "this engine has no incremental backups", "hint": ""})
    failed = [p["message"] for p in prereqs if p["status"] != "ok"]
    rows = []
    for db in databases:
        row = scan_database(cfg, adapter, db, min_bytes, ok, failed)
        row.applied = is_applied(cfg, adapter, db)
        if row.applied and row.unit == "schema":
            row.tracked = list(cfg.incremental_schema_map.get(db) or cfg.incremental_schemas)
        rows.append(row.to_dict())
    return {
        "engine": cfg.db_type.value,
        "min_size": min_bytes,
        "prerequisites": prereqs,
        "databases": rows,
    }


def is_applied(cfg: Config, adapter: DbAdapter, database: str) -> bool:
    """Incremental is on for *database* now: INCREMENTAL, a capable engine, and listed (or the list is empty)."""
    return bool(
        cfg.incremental and adapter.supports_incremental
        and (not cfg.incremental_databases or database in cfg.incremental_databases)
    )


def plan_changes(results: list[dict], raw: dict[str, str], list_key) -> dict[str, str]:
    """
    The config keys to write for every verified candidate: INCREMENTAL on, the database added to the engine's
    INCREMENTAL_DATABASES, and its big schemas recorded in INCREMENTAL_DB_SCHEMAS (only when they are a strict
    subset of the database's schemas — tracking all of them needs no entry). Existing entries are kept.
    """
    import json

    from .config import parse_db_list, parse_schema_map

    changes: dict[str, str] = {}
    schema_map = parse_schema_map(raw.get("INCREMENTAL_DB_SCHEMAS", ""))
    schema_changed = False
    for result in results:
        picked = [d for d in result["databases"] if d["status"] == CANDIDATE]
        if not picked:
            continue
        changes["INCREMENTAL"] = "true"
        key = list_key(result["engine"], "INCREMENTAL_DATABASES", raw)
        names = parse_db_list(changes.get(key, raw.get(key, "")))
        for entry in picked:
            if entry["database"] not in names:
                names.append(entry["database"])
            every = {s["schema"] for s in entry["schemas"]}
            if entry.get("unit", "schema") != "schema":
                continue  # the whole database is tracked: there is no schema list to record
            if set(entry["candidate_schemas"]) < every:
                schema_map[entry["database"]] = list(entry["candidate_schemas"])
                schema_changed = True
            elif entry["database"] in schema_map:
                del schema_map[entry["database"]]
                schema_changed = True
        changes[key] = json.dumps(names, separators=(",", ":"))
    if schema_changed:
        changes["INCREMENTAL_DB_SCHEMAS"] = json.dumps(schema_map, separators=(",", ":")) if schema_map else ""
    return changes
