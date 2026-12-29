"""Backup wizard and execution logic."""

from __future__ import annotations

import gzip
import json
import re
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from rich.console import Console
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn, TimeElapsedColumn
from rich.table import Column, Table

from . import prompt as questionary
from .adapters import get_adapter
from .adapters.base import DbAdapter, IncrementalUnavailable
from .catalog import size_anomaly
from .config import WEEKDAYS, Config
from .crypto import CryptoError, encrypt_file, validate_config
from .fileutil import human_size
from .lock import LockError, run_lock
from .notify import EXIT_ABORTED, EXIT_OK, notify, report_delivery_errors
from .output import die as _die
from .output import emit, json_enabled, register, warn

console = register(Console())


# ──────────────────────────────────────────────────────────────────────────────
#  Helpers
# ──────────────────────────────────────────────────────────────────────────────

def _notify_finished(cfg: Config, command: str, dumped: list[dict]) -> None:
    """Send the success notification; delivery problems are warnings only."""
    changed = [d for d in dumped if d.get("status") == "ok"]
    summary = (
        f"{len(changed)} database(s) backed up"
        if not any(d.get("status") == "unchanged" for d in dumped)
        else f"{len(changed)} dumped, "
             f"{sum(1 for d in dumped if d.get('status') == 'unchanged')} unchanged"
    )
    errors = notify(
        status="success",
        command=command,
        cfg=cfg,
        summary=summary,
        exit_code=EXIT_OK,
    )
    report_delivery_errors(errors, console)


def _section(title: str) -> None:
    console.print()
    console.rule(f"[bold cyan]{title}[/]")
    console.print()


_SAFE_PATH_RE = re.compile(r"^[A-Za-z0-9_\- ]+$")

# Sidecar written next to the dumps of a database when INCREMENTAL is enabled.
_STATE_FILE = ".incremental_state.json"

# Suffix marking a partial dump that only holds tables changed since the base.
_INCREMENT_SUFFIX = "_inc"


def _load_incremental_state(db_dir: Path, allow_pushed: bool = False) -> dict | None:
    """
    Read the incremental state sidecar, or None when absent/unreadable.

    The recorded base must still exist locally. With *allow_pushed* it may instead be a file the push ledger says
    reached a destination (the local copy was deleted after the push): taking the next increment needs only the state.
    """
    path = db_dir / _STATE_FILE
    if not path.is_file():
        return None
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(state, dict):
        return None
    kind = state.get("kind", "tables")
    if kind == "tables" and "signature" not in state:
        return None
    if kind != "tables" and "kind" not in state:
        return None
    if kind == "tables" and any("." not in table for table in state["signature"]):
        return None  # written before table names were schema-qualified: start a new chain
    # The recorded base must still exist, otherwise fall back to a full dump.
    base = state.get("base")
    if not base:
        return None
    if not (db_dir / base).is_file():
        if not allow_pushed:
            return None
        from . import pushed

        if not pushed.is_pushed(db_dir.parent.parent, f"{db_dir.parent.name}/{db_dir.name}/{base}"):
            return None
    return state


def _save_incremental_state(db_dir: Path, state: dict) -> None:
    """Write the sidecar, stamping who wrote it and when, with a generation that grows on every write."""
    import socket
    import time

    try:
        previous = json.loads((db_dir / _STATE_FILE).read_text(encoding="utf-8"))
        generation = int(previous.get("generation", 0) or 0) + 1
    except (OSError, ValueError, AttributeError, TypeError):
        generation = max(1, int(state.get("generation", 0) or 0) + 1)
    state = {**state, "generation": generation, "host": socket.gethostname(), "updated": int(time.time())}
    (db_dir / _STATE_FILE).write_text(json.dumps(state, indent=2), encoding="utf-8")


def tracked_signature(adapter, db: str, cfg: Config) -> dict[str, int]:
    """
    The per-table change counters of *db*, limited to INCREMENTAL_SCHEMAS when that is set.

    Keys are ``schema.table``. A table outside the selected schemas is never reported as changed, so
    increments leave it alone and only a full backup captures it.
    """
    signature = adapter.table_change_signature(db)
    schemas = cfg.schemas_for(db)
    if not schemas:
        return signature
    wanted = set(schemas)
    return {name: count for name, count in signature.items() if name.split(".", 1)[0] in wanted}


def changed_tables(previous: dict[str, int], current: dict[str, int]) -> list[str]:
    """
    Tables whose change counter moved, plus tables that appeared or vanished.

    A vanished table is deliberately excluded from the incremental dump: there
    is nothing to dump, and its rows stay in the base backup.
    """
    changed = [t for t, count in current.items() if previous.get(t) != count]
    return sorted(changed)


def _increment_files(db_dir: Path) -> list[Path]:
    """Every incremental artifact in *db_dir*, oldest first (matches ``_inc.<ext>``)."""
    return sorted(
        (p for p in db_dir.glob(f"*{_INCREMENT_SUFFIX}.*") if p.is_file()),
        key=lambda p: (p.stat().st_mtime, p.name),
    )


def _chain_depth(db_dir: Path, base_name: str, state: dict | None = None) -> int:
    """Number of increments already taken on top of *base_name* (historical count)."""
    if state and isinstance(state.get("chain_depth"), int):
        return int(state["chain_depth"])
    base = db_dir / base_name
    if not base.is_file():
        return 0
    base_mtime = base.stat().st_mtime
    return sum(1 for p in _increment_files(db_dir) if p.stat().st_mtime > base_mtime)


def _full_dumps(db_dir: Path) -> list[Path]:
    """Every full dump in *db_dir* (not an increment, not a manifest), oldest first."""
    return sorted(
        (
            p for p in db_dir.iterdir()
            if p.is_file() and _INCREMENT_SUFFIX + "." not in p.name and not p.name.startswith("manifest_")
            and p.name.endswith(_DUMP_PATTERNS_SUFFIXES)
        ),
        key=lambda p: (p.stat().st_mtime, p.name),
    )


def list_chains(db_dir: Path) -> list[tuple[Path, list[Path]]]:
    """
    The full chains of *db_dir*, newest first, as ``(full dump, its increments)``.

    An increment belongs to the newest full dump taken before it, so a chain ends where the next full dump begins.
    """
    if not db_dir.is_dir():
        return []
    fulls = _full_dumps(db_dir)
    increments = _increment_files(db_dir)
    chains: list[tuple[Path, list[Path]]] = []
    for i, base in enumerate(fulls):
        start = base.stat().st_mtime
        end = fulls[i + 1].stat().st_mtime if i + 1 < len(fulls) else float("inf")
        chains.append((base, [p for p in increments if start < p.stat().st_mtime < end]))
    return chains[::-1]


def _chain_start(db_dir: Path, base_name: str, state: dict | None) -> datetime | None:
    """When the chain's full dump was taken: the state's timestamp, else the file's mtime."""
    stamp = (state or {}).get("timestamp")
    if isinstance(stamp, str):
        try:
            return datetime.strptime(stamp, "%Y%m%d_%H%M%S")
        except ValueError:
            pass
    base = db_dir / base_name
    return datetime.fromtimestamp(base.stat().st_mtime) if base.is_file() else None


def full_day_due(cfg: Config, db_dir: Path, base_name: str, state: dict | None, now: datetime | None = None) -> bool:
    """
    True when INCREMENTAL_FULL_DAY has come round since the chain's full dump was taken.

    The first backup on or after the chosen weekday starts a new chain, so a missed day only delays the full
    dump to the next run. False when the setting is blank or the chain's age is unknown.
    """
    if not cfg.incremental_full_day:
        return False
    started = _chain_start(db_dir, base_name, state)
    if started is None:
        return False
    now = now or datetime.now()
    target = WEEKDAYS.index(cfg.incremental_full_day)
    last = (now - timedelta(days=(now.weekday() - target) % 7)).replace(hour=0, minute=0, second=0, microsecond=0)
    return started < last


def chain_expired(cfg: Config, db_dir: Path, base_name: str, state: dict | None, now: datetime | None = None) -> str:
    """Why the current chain must end (so the next backup is a full dump), or '' when it can take another increment."""
    if cfg.incremental_full_day:
        if full_day_due(cfg, db_dir, base_name, state, now):
            return f"{cfg.incremental_full_day} has come round since the last full dump"
        return ""
    depth = _chain_depth(db_dir, base_name, state)
    if depth >= cfg.incremental_keep:
        return f"the chain is full ({depth}/{cfg.incremental_keep} increments)"
    return ""


def retire_chains(db_dir: Path, new_base: Path, keep_chains: int) -> list[Path]:
    """
    After a new full dump: delete the chains older than the newest *keep_chains*, each whole
    (full dump, increments, manifest).

    With 1 (the default) only the increments older than the new full dump go; the old full dumps are left to the
    normal retention. Returns the removed paths.
    """
    if keep_chains <= 1:
        return prune_obsolete_increments(db_dir, new_base)
    from .purge import _stamp

    removed: list[Path] = []
    for base, increments in list_chains(db_dir)[keep_chains:]:
        stamp = _stamp(base)
        doomed = [*increments, base, *(db_dir.glob(f"manifest_{stamp}.txt") if stamp else [])]
        for path in doomed:
            try:
                path.unlink()
            except OSError:
                continue
            removed.append(path)
    return removed


def prune_incremental(
    db_dir: Path,
    keep: int,
    *,
    base_file: Path | None = None,
) -> list[Path]:
    """
    Delete all but the newest *keep* incremental dumps.

    The base dump is never removed here — an incremental dump is meaningless
    without it — so age-based retention must not be the only thing pruning
    this directory. Returns the removed paths.
    """
    increments = _increment_files(db_dir)
    if base_file is not None and base_file.is_file():
        base_mtime = base_file.stat().st_mtime
        increments = [p for p in increments if p.stat().st_mtime > base_mtime]
    removed: list[Path] = []
    for path in increments[:-keep] if keep > 0 else increments:
        try:
            path.unlink()
        except OSError:
            continue
        removed.append(path)
    return removed


def prune_obsolete_increments(db_dir: Path, base_file: Path) -> list[Path]:
    """Delete increment files older than *base_file* (they belong to a superseded chain)."""
    if not base_file.is_file():
        return []
    base_mtime = base_file.stat().st_mtime
    removed: list[Path] = []
    for path in _increment_files(db_dir):
        if path.stat().st_mtime > base_mtime:
            continue
        try:
            path.unlink()
        except OSError:
            continue
        removed.append(path)
    return removed


def _protected_bases(backup_dir: Path) -> set[str]:
    """File names of every incremental chain base that must not be pruned."""
    protected: set[str] = set()
    if not backup_dir.is_dir():
        return protected
    for state_path in backup_dir.rglob(_STATE_FILE):
        state = _load_incremental_state(state_path.parent, allow_pushed=True)
        base = state.get("base") if state else None
        if base:
            protected.add(base)
    return protected


def _active_chain_files(backup_dir: Path, keep_chains: int = 1) -> set[str]:
    """
    Base *and* increment file names of every live incremental chain.

    With *keep_chains* above 1 the newest chains of each database count as live too, so retention and purge
    leave the whole of them alone (INCREMENTAL_KEEP_CHAINS).
    """
    protected: set[str] = set()
    if not backup_dir.is_dir():
        return protected
    for state_path in backup_dir.rglob(_STATE_FILE):
        state = _load_incremental_state(state_path.parent, allow_pushed=True)
        if not state:
            continue
        base = state.get("base")
        if not base:
            continue
        protected.add(base)
        protected.update(n for n in state.get("increments", []) if isinstance(n, str))
        if keep_chains > 1:
            for older_base, older_increments in list_chains(state_path.parent)[:keep_chains]:
                protected.add(older_base.name)
                protected.update(p.name for p in older_increments)
        base_path = state_path.parent / base
        if not base_path.is_file():
            continue  # the base is only on a destination: the state's own list names the increments
        base_mtime = base_path.stat().st_mtime
        for path in _increment_files(state_path.parent):
            if path.stat().st_mtime > base_mtime:
                protected.add(path.name)
    return protected


def incremental_candidates(db_dir: Path, base_file: Path) -> list[Path]:
    """Every increment that belongs to *base_file*'s chain, oldest first (nothing is trimmed for the engine)."""
    if not base_file.is_file():
        return []
    base_mtime = base_file.stat().st_mtime
    # When a sidecar records a different base, these increments belong to another
    # chain and must not be layered onto this one (MSSQL differentials are tied to
    # their base LSN; binlogs start from their base's coordinates).
    state = _load_incremental_state(db_dir)
    if state is not None:
        if state.get("base") != base_file.name:
            # A superseded chain kept by INCREMENTAL_KEEP_CHAINS: its increments are the ones taken before the
            # next full dump.
            for base, increments in list_chains(db_dir):
                if base == base_file:
                    return increments
            return []
    elif (db_dir / _STATE_FILE).is_file():
        # A sidecar exists but is unreadable or points at a vanished base: the
        # ownership of these increments cannot be proven, so restore only the base.
        return []
    return [
        p for p in _increment_files(db_dir)
        if p.name != base_file.name and p.stat().st_mtime > base_mtime
    ]


def incremental_chain(
    db_dir: Path, base_file: Path, kind: str = "tables", upto: Path | str | None = None,
) -> list[Path]:
    """
    Incremental dumps that belong on top of *base_file*, in apply order.

    Only dumps newer than the base are applied, so restoring an old base plus
    everything after it reproduces the state at the newest dump. Differential
    backups are cumulative from the base, so only the newest one applies.

    *upto* (a file or file name) stops the chain at that increment, for a restore to an earlier point;
    for ``differential`` it is the one differential to apply. It must belong to this chain
    (``ValueError`` otherwise).
    """
    candidates = incremental_candidates(db_dir, base_file)
    if upto is not None:
        name = Path(upto).name
        names = [p.name for p in candidates]
        if name not in names:
            raise ValueError(f"{name} is not an increment of {base_file.name}")
        candidates = candidates[: names.index(name) + 1]
    if kind == "differential":
        return candidates[-1:]
    return candidates


def _human_interval(seconds: int) -> str:
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds % size == 0:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def _replaceable(
    db_dir: Path, reference_mtime: float, window_seconds: int, protect: set[str], keep: Path | None = None,
) -> list[Path]:
    """
    The earlier *full* backups of a database (and their manifests) made less than *window_seconds* before
    *reference_mtime*. Increments and files of a live chain (*protect*) are never included.
    """
    if window_seconds <= 0 or not db_dir.is_dir():
        return []
    from .purge import _stamp

    cutoff = reference_mtime - window_seconds
    found: list[Path] = []
    for old in db_dir.iterdir():
        if (
            old == keep or not old.is_file() or old.name in protect or "_inc." in old.name
            or not old.name.endswith(_DUMP_PATTERNS_SUFFIXES) or old.name.startswith("manifest_")
        ):
            continue
        if old.stat().st_mtime < cutoff:
            continue
        stamp = _stamp(old)
        for f in (old, *(db_dir.glob(f"manifest_{stamp}.txt") if stamp else [])):
            if f != keep and f.exists() and f not in found:
                found.append(f)
    return found


def _replace_recent(db_dir: Path, new_file: Path, window_seconds: int, protect: set[str]) -> list[Path]:
    """
    Delete the earlier *full* backups of this database made less than *window_seconds* before *new_file*,
    with their manifests. Increments and files of a live chain (*protect*) are never touched.
    """
    if window_seconds <= 0 or not new_file.exists():
        return []
    removed = _replaceable(db_dir, new_file.stat().st_mtime, window_seconds, protect, keep=new_file)
    for f in removed:
        f.unlink()
    return removed


def _unique_dump_path(db_dir: Path, stem: str, ext: str) -> Path:
    """
    Pick a free dump path for *stem*+*ext*.

    Two backups within the same second would otherwise collide and the second
    would silently overwrite the first.
    """
    candidate = db_dir / f"{stem}{ext}"
    counter = 1
    while candidate.exists():
        candidate = db_dir / f"{stem}_{counter}{ext}"
        counter += 1
    return candidate


def _validate_path_component(name: str, label: str = "name") -> str:
    """Validate that *name* is safe to use as a filesystem path component."""
    if not name or not _SAFE_PATH_RE.match(name):
        _die(
            f"Invalid {label} '{name}': only letters, digits, underscores, "
            "hyphens, and spaces are permitted."
        )
    return name


# ──────────────────────────────────────────────────────────────────────────────
#  Interactive wizard
# ──────────────────────────────────────────────────────────────────────────────

def _wizard_connection(cfg: Config, adapter: DbAdapter) -> None:
    """Optionally override connection settings, then test."""
    _section("Connection")

    console.print(f"  Engine: [cyan]{cfg.db_type.value}[/]")
    if cfg.use_docker:
        console.print(f"  Mode  : [cyan]Docker[/] — service '[bold]{cfg.service}[/]'")
    else:
        console.print(f"  Mode  : Direct — {cfg.host}:{cfg.port}")
    console.print(f"  User  : {cfg.user}")
    console.print()

    if questionary.confirm("Override connection settings?", default=False).ask():
        if not cfg.use_docker:
            cfg.host = questionary.text("Host", default=cfg.host).ask() or cfg.host
            cfg.port = int(questionary.text("Port", default=str(cfg.port)).ask() or cfg.port)
        cfg.user = questionary.text("Username", default=cfg.user).ask() or cfg.user
        new_pass = questionary.password("Password (blank to keep current)").ask() or ""
        if new_pass:
            cfg.password = new_pass

    if not cfg.password:
        _die("Password is required. Set the appropriate *_PASSWORD variable in .backup.")

    console.print()
    try:
        questionary.check_connection_with_countdown(adapter.check_connection, cfg.connection_timeout)
    except TimeoutError as exc:
        _die(str(exc))
    console.print("[green]Connection OK.[/]")


def _resolve_databases(
        databases: list[str] | None, cfg: Config, adapter: DbAdapter,
) -> tuple[list[str], str | None]:
    """
    Pick the databases to back up: explicit ``--db`` names, else BACKUP_DATABASES, else everything.

    Returns ``(names, error)``. Names from BACKUP_DATABASES that no longer exist on the server are
    skipped with a warning; if none remain that is an error rather than a silent full backup.
    """
    if databases:
        # Naming a database on the command line overrides the configured exclusions, but not --exclude-db.
        kept = [d for d in databases if d not in cfg.exclude_databases_cli]
        return kept, (None if kept else "every database given with --db is also given with --exclude-db")
    available = adapter.list_databases()
    if not available:
        return [], "no databases found"
    excluded = set(cfg.exclude_databases) | set(cfg.exclude_databases_cli)
    if not cfg.backup_databases:
        chosen = available
    else:
        chosen = [d for d in cfg.backup_databases if d in available]
        for missing in (d for d in cfg.backup_databases if d not in available):
            warn(f"BACKUP_DATABASES lists '{missing}' but it is not on the server; skipping.")
        if not chosen:
            return [], "none of the databases in BACKUP_DATABASES exist on the server"
    skipped = [d for d in chosen if d in excluded]
    chosen = [d for d in chosen if d not in excluded]
    if skipped and not json_enabled():
        console.print(f"  [dim]Skipping excluded database(s): {', '.join(skipped)}[/]")
    if not chosen:
        return [], "every database is excluded (BACKUP_EXCLUDE_DATABASES / --exclude-db)"
    return chosen, None


def _wizard_databases(cfg: Config, adapter: DbAdapter) -> list[str]:
    """Let user pick which databases to back up."""
    _section("Select Databases")

    all_dbs = [d for d in adapter.list_databases() if d not in cfg.exclude_databases]
    if not all_dbs:
        _die("No databases to back up: none on the server, or all are excluded.")

    table = Table(show_header=True, header_style="bold")
    table.add_column("#", style="dim", width=4)
    table.add_column("Database", min_width=24)
    table.add_column("Size", justify="right")
    for i, db in enumerate(all_dbs):
        size = adapter.get_db_size(db)
        table.add_row(str(i), db, size)
    console.print(table)

    choices = [questionary.Choice(title=db, value=db, checked=db in cfg.backup_databases) for db in all_dbs]
    selected = questionary.checkbox(
        "Select databases to back up (Space to toggle, Enter to confirm, none = all)",
        choices=choices,
    ).ask()

    if not selected:
        console.print("  No selection — backing up [bold]all[/] databases.")
        return all_dbs
    return selected


def _wizard_options(cfg: Config) -> None:
    """Override compress / keep-days / base_dir."""
    _section("Backup Options")

    cfg.compress = questionary.confirm(
        "Compress output with gzip?", default=cfg.compress
    ).ask()

    days_str = questionary.text(
        "Keep backups for N days (0 = forever)",
        default=str(cfg.days_to_keep),
    ).ask()
    try:
        cfg.days_to_keep = int(days_str or cfg.days_to_keep)
    except ValueError:
        pass

    # Show the base root (suffix /<db_type> is appended automatically via backup_dir)
    raw_base = questionary.text(
        "Output directory (/<db_type> suffix appended automatically)",
        default=str(cfg.base_dir),
    ).ask() or str(cfg.base_dir)

    # Store only the raw root; suffix is always applied via backup_dir property
    cfg.base_dir = str(Path(raw_base))


def _wizard_schemas(cfg: Config, adapter: DbAdapter, db: str) -> list[str]:
    """Let user pick which schemas to back up for a specific database."""
    if not adapter.supports_schemas:
        return []

    _section(f"Schemas for {db}")
    all_schemas = adapter.get_user_schemas(db)
    if not all_schemas:
        console.print("  No user schemas found.")
        return []

    choices = [questionary.Choice(title=s, value=s) for s in sorted(all_schemas)]
    selected = questionary.checkbox(
        "Select schemas to back up (Space to toggle, Enter to confirm, none = all)",
        choices=choices,
    ).ask()

    if not selected:
        console.print("  No selection — backing up [bold]all[/] schemas.")
        return []
    return selected

@dataclass
class _ChainPlan:
    """What one database's backup will write: a full dump, or an increment on top of a chain."""

    incremental: bool  # the database takes part in incremental backups
    state: dict | None  # the chain being continued; None = start with a full dump
    base_name: str | None
    tables: list[str] | None  # changed tables; [] marks a file-based increment; None = full dump

    @property
    def is_increment(self) -> bool:
        return self.tables is not None


def _plan_chain(
        db: str, cfg: Config, adapter: DbAdapter, db_dir: Path, kind: str, *, force_full: bool, phase, task_id,
) -> _ChainPlan | None:
    """Decide full dump or increment from the chain state. None means nothing changed, so nothing to dump."""
    incremental = (
        cfg.incremental
        and adapter.supports_incremental
        and (not cfg.incremental_databases or db in cfg.incremental_databases)
    )
    if cfg.incremental and adapter.supports_incremental and not incremental:
        # This database was taken out of the incremental list: forget its chain so the
        # old base and increments age out normally instead of being protected forever.
        (db_dir / _STATE_FILE).unlink(missing_ok=True)
    state = _load_incremental_state(db_dir, allow_pushed=True) if incremental and not force_full else None
    if state is None and incremental and not force_full:
        from .chains import adopt_remote_state

        try:
            state = adopt_remote_state(cfg, db_dir)
        except Exception as exc:  # noqa: BLE001 — a destination that cannot be reached must not stop the backup
            phase(f"[dim]{db}[/]  [dim]no remote chain state: {exc}[/]")
            state = None
        if state is not None:
            phase(f"[dim]{db}[/]  [dim]continuing the incremental chain recorded on the push destination[/]")
    tables: list[str] | None = None
    base_name: str | None = None

    if state is not None:
        base_name = state.get("base")
        if kind == "tables":
            current = tracked_signature(adapter, db, cfg)
            tables = changed_tables(state.get("signature", {}), current)
            if not tables:
                phase(f"[dim]{db}[/]  [dim]no changes[/]")
                if task_id is None:
                    console.print(
                        f"  [dim]-[/] {db} [dim]— no table changes since the last backup[/]"
                    )
                return None
            if chain_expired(cfg, db_dir, base_name or "", state):
                # Each increment only holds what changed since the run before it, so none of them can be
                # dropped without losing changes: the chain ends (by length, or on INCREMENTAL_FULL_DAY) and the
                # next full backup starts a new one.
                state = None
                base_name = None
                tables = None
        elif (
            not base_name
            or chain_expired(cfg, db_dir, base_name, state)
            or not adapter.can_incremental(db, state)
        ):
            # No usable chain: start a fresh one with a full dump.
            state = None
            base_name = None
        elif not adapter.incremental_pending(db, state):
            phase(f"[dim]{db}[/]  [dim]no changes[/]")
            if task_id is None:
                console.print(f"  [dim]-[/] {db} [dim]— no changes since the last backup[/]")
            return None
        else:
            tables = []  # marker: this run writes an increment

    return _ChainPlan(incremental=bool(incremental), state=state, base_name=base_name, tables=tables)


def _write_backup_manifest(
        manifest_file: Path, db: str, cfg: Config, timestamp: str, plan: _ChainPlan, kind: str,
) -> None:
    mode = "incremental" if plan.is_increment else "full"
    with manifest_file.open("w") as mf:
        mf.write(f"Database  : {db}\n")
        mf.write(f"Engine    : {cfg.db_type.value}\n")
        mf.write(f"Timestamp : {timestamp}\n")
        mf.write(f"Host      : {cfg.host}:{cfg.port}\n")
        mf.write(f"User      : {cfg.user}\n")
        mf.write(f"Docker    : {cfg.use_docker}\n")
        mf.write(f"Compressed: {cfg.compress}\n")
        mf.write(f"Encrypted  : {cfg.encrypt_tool if cfg.encrypt else 'no'}\n")
        mf.write(f"Mode      : {mode}\n")
        if plan.base_name:
            mf.write(f"Base      : {plan.base_name}\n")
        if kind == "tables" and plan.is_increment:
            if cfg.schemas_for(db):
                mf.write(f"Schemas   : {', '.join(cfg.schemas_for(db))}\n")
            mf.write(f"Tables    : {len(plan.tables)} changed\n")
            for t in plan.tables:
                mf.write(f"  - {t}\n")
        elif plan.is_increment:
            mf.write(f"Incremental: {kind}\n")


def _run_dump(
        db: str, adapter: DbAdapter, dump_file: Path, manifest_file: Path, db_dir: Path, plan: _ChainPlan, kind: str,
        schemas: list[str] | None, phase,
) -> dict:
    """Write the dump or increment. Returns the engine's extra chain state.

    Raises IncrementalUnavailable (after removing the partial files) when the chain became unusable mid-run.
    """
    state_extra: dict = {}
    try:
        if plan.is_increment:
            phase(f"[cyan]{db}[/]  taking a {kind} increment…")
            if kind == "tables":
                adapter.backup_tables(db, dump_file, plan.tables or [])
            else:
                try:
                    state_extra = adapter.backup_incremental(
                        db,
                        dump_file,
                        base_file=db_dir / (plan.base_name or ""),
                        state=plan.state or {},
                    )
                except IncrementalUnavailable:
                    # The chain became unusable mid-run (e.g. logs purged): the caller starts over
                    # with a full dump rather than shipping a broken increment.
                    dump_file.unlink(missing_ok=True)
                    manifest_file.unlink(missing_ok=True)
                    raise
        else:
            phase(f"[cyan]{db}[/]  dumping…")
            adapter.backup_db(
                db,
                dump_file,
                include_schemas=schemas or [],
                exclude_schemas=[],
            )
            if plan.incremental:
                state_extra = adapter.incremental_state_after_full(db, dump_file)
    except BaseException:
        # A failed dump must not leave a zero-byte artifact (or its manifest) behind: increments are
        # picked up by name, so one would silently corrupt the restore chain.
        dump_file.unlink(missing_ok=True)
        manifest_file.unlink(missing_ok=True)
        raise
    return state_extra


def _compress_and_encrypt(db: str, cfg: Config, adapter: DbAdapter, dump_file: Path, phase) -> Path:
    """Gzip (unless the engine already did) and then encrypt, so the plaintext never leaves the host."""
    if cfg.compress and dump_file.suffix != ".bak" and adapter.dump_is_compressed() is True:
        # pg_dump already compressed the data: gzip on top saves a few percent for a lot of CPU time.
        phase(f"[dim]{db}[/]  [dim]already compressed by the engine; skipping gzip[/]")
    elif cfg.compress and dump_file.suffix != ".bak":
        phase(f"[cyan]{db}[/]  compressing…")
        gz_file = Path(str(dump_file) + ".gz")
        with dump_file.open("rb") as f_in, gzip.open(gz_file, "wb", compresslevel=6) as f_out:
            shutil.copyfileobj(f_in, f_out)
        dump_file.unlink()
        dump_file = gz_file

    # Encrypt after compression so the plaintext never leaves the host.
    if cfg.encrypt:
        phase(f"[cyan]{db}[/]  encrypting ({cfg.encrypt_tool})…")
        try:
            dump_file = encrypt_file(dump_file, cfg)
        except CryptoError as exc:
            _die(str(exc))
    return dump_file


def _record_chain_state(
        db: str, cfg: Config, adapter: DbAdapter, db_dir: Path, dump_file: Path, plan: _ChainPlan, kind: str,
        timestamp: str, state_extra: dict,
) -> None:
    """Write the chain sidecar after compression, so `base` points at the file that actually survives on disk."""
    state, base_name, tables, is_increment = plan.state, plan.base_name, plan.tables, plan.is_increment
    if kind == "tables":
        signature = tracked_signature(adapter, db, cfg)
        if signature:
            prior = (state or {}).get("chain_depth")
            if not is_increment:
                depth = 0
            elif isinstance(prior, int):
                depth = prior + 1
            else:  # a chain recorded before depth was stored: count the increments on disk (this one included)
                depth = _chain_depth(db_dir, base_name or "")
            _save_incremental_state(db_dir, {
                "kind": "tables",
                "base": base_name if is_increment else dump_file.name,
                "timestamp": timestamp,
                "tables": tables or [],
                "signature": signature,
                "chain_depth": depth,
                "increments": [*(state or {}).get("increments", []), dump_file.name] if is_increment else [],
            })
    elif is_increment:
        new_state = dict(state or {})
        new_state.update(state_extra)
        new_state["kind"] = kind
        new_state["base"] = base_name
        new_state["timestamp"] = timestamp
        new_state["chain_depth"] = _chain_depth(db_dir, base_name or "", state) + 1
        new_state["increments"] = (
            [dump_file.name] if kind == "differential"
            else [*(state or {}).get("increments", []), dump_file.name]
        )
        _save_incremental_state(db_dir, new_state)
        if kind == "differential":
            # Differential backups are cumulative: only the newest is useful.
            prune_incremental(db_dir, 1, base_file=db_dir / (base_name or ""))
    elif state_extra:
        new_state = {
            "kind": kind,
            "base": dump_file.name,
            "timestamp": timestamp,
            "chain_depth": 0,
            "increments": [],
        }
        new_state.update(state_extra)
        _save_incremental_state(db_dir, new_state)
        retire_chains(db_dir, dump_file, cfg.incremental_keep_chains)
    else:
        # The engine cannot support increments (e.g. binlog disabled):
        # drop any stale sidecar and orphaned increments so the next run
        # starts a clean chain with a full dump.
        (db_dir / _STATE_FILE).unlink(missing_ok=True)
        prune_obsolete_increments(db_dir, dump_file)


def _backup_one(
        db: str,
        cfg: Config,
        adapter: DbAdapter,
        *,
        schemas: list[str] | None = None,
        progress=None,
        task_id=None,
        _force_full: bool = False,
) -> Path | None:
    """
    Dump a single database. Returns the final dump file path.

    Returns None when an incremental backup found nothing to dump, so an
    unchanged database costs nothing.
    """

    def _phase(desc: str) -> None:
        if task_id is not None:
            progress.update(task_id, description=desc)

    _validate_path_component(db, "database name")
    db_dir = Path(cfg.backup_dir) / db
    db_dir = db_dir.resolve()
    if not str(db_dir).startswith(str(Path(cfg.backup_dir).resolve())):
        _die(f"Path traversal detected for database '{db}'")
    db_dir.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    kind = adapter.incremental_kind
    if not isinstance(kind, str) or not kind:
        kind = "tables"

    # ── Plan ───────────────────────────────────────────────────────────────────
    plan = _plan_chain(
        db, cfg, adapter, db_dir, kind, force_full=_force_full or cfg.force_full, phase=_phase, task_id=task_id,
    )
    if plan is None:
        return None
    ext = adapter.dump_extension
    suffix = f"{_INCREMENT_SUFFIX}{ext}" if plan.is_increment else ext
    dump_file = _unique_dump_path(db_dir, f"{db}_{timestamp}", suffix)
    manifest_file = db_dir / f"manifest_{timestamp}.txt"
    _write_backup_manifest(manifest_file, db, cfg, timestamp, plan, kind)

    # ── Execute ────────────────────────────────────────────────────────────────
    try:
        state_extra = _run_dump(db, adapter, dump_file, manifest_file, db_dir, plan, kind, schemas, _phase)
    except IncrementalUnavailable:
        return _backup_one(
            db, cfg, adapter,
            schemas=schemas, progress=progress, task_id=task_id,
            _force_full=True,
        )
    dump_file = _compress_and_encrypt(db, cfg, adapter, dump_file, _phase)
    if plan.incremental:
        _record_chain_state(db, cfg, adapter, db_dir, dump_file, plan, kind, timestamp, state_extra)

    if cfg.replace_window > 0 and not plan.is_increment:
        gone = _replace_recent(
            db_dir, dump_file, cfg.replace_window, _active_chain_files(db_dir, cfg.incremental_keep_chains),
        )
        replaced = [p for p in gone if not p.name.startswith("manifest_")]
        if replaced and task_id is None and not json_enabled():
            window = _human_interval(cfg.replace_window)
            console.print(f"  [dim]{db}: replaced {len(replaced)} earlier backup(s) made within {window}[/]")

    size = dump_file.stat().st_size
    human = human_size(size)

    if task_id is not None:
        progress.update(task_id, description=f"[green]✓ {db}[/]  [dim]{human}[/]", completed=1)
    else:
        console.print(f"  [green]✓[/] {dump_file.name}  ([dim]{human}[/])")

    return dump_file


# ──────────────────────────────────────────────────────────────────────────────
#  Cleanup old backups
# ──────────────────────────────────────────────────────────────────────────────

def _prune_by_profile(base_dir: str, profile: dict[str, int], protect: set[str]) -> None:
    """Apply a GFS retention profile independently to each database folder."""
    from .retention import select_keep

    _prune_with(base_dir, lambda dumps: select_keep(dumps, profile), protect)


def _prune_newest(base_dir: str, keep_last: int, protect: set[str]) -> None:
    """Keep only the *keep_last* newest dumps per database folder (plus any live incremental chain)."""

    def newest(dumps: list[Path]) -> set[Path]:
        return set(sorted(dumps, key=lambda p: p.stat().st_mtime, reverse=True)[:keep_last])

    _prune_with(base_dir, newest, protect)


def _prune_with(base_dir: str, select, protect: set[str]) -> None:
    """Delete, per database folder, every dump *select* does not return (nothing checks sync state)."""
    for db_dir in Path(base_dir).iterdir():
        if not db_dir.is_dir():
            continue
        dumps = [f for pat in _DUMP_PATTERNS for f in db_dir.glob(pat) if f.is_file()]
        keep = select(dumps)
        for f in dumps:
            if f not in keep and f.name not in protect:
                f.unlink()
                console.print(f"  [dim]Removed old backup: {f.name}[/]")
        for manifest in db_dir.glob("manifest_*.txt"):
            stamp = manifest.stem.removeprefix("manifest_")
            if not any(stamp in f.name for f in dumps if f.exists()):
                manifest.unlink()
        if not any(db_dir.iterdir()):
            db_dir.rmdir()
            console.print(f"  [dim]Removed empty directory: {db_dir.name}[/]")


def _write_manifest(cfg: Config) -> None:
    """Rewrite BASE_DIR/manifest.json; an index that cannot be written must never fail a backup."""
    if not cfg.manifest or not cfg.base_dir:
        return
    from .manifest import write_local

    try:
        write_local(Path(cfg.base_dir))
    except OSError as exc:
        warn(f"could not update manifest.json: {exc}")


def _cleanup_cfg(cfg: Config) -> None:
    """Retention for one engine: KEEP_LAST, else the RETENTION profile, else KEEP_DAYS."""
    base = str(cfg.backup_dir)
    # Keep every file of a live chain: an increment is useless without its base.
    protect = _active_chain_files(Path(base), cfg.incremental_keep_chains)
    if cfg.keep_last > 0:
        _prune_newest(base, cfg.keep_last, protect)
        return
    if cfg.retention:
        from .retention import parse_profile

        try:
            profile = parse_profile(cfg.retention)
        except ValueError as exc:
            warn(f"RETENTION ignored — {exc}")
        else:
            if profile:
                _prune_by_profile(base, profile, protect)
                return
    _cleanup_old(base, cfg.days_to_keep, protect=protect)


_DUMP_PATTERNS_SUFFIXES = (".dump", ".dump.gz", ".sql", ".sql.gz", ".bak", ".age", ".gpg", ".zip")
_DUMP_PATTERNS = ("*.dump", "*.dump.gz", "*.sql", "*.sql.gz", "*.bak", "*.age", "*.gpg", "*.zip")


def _cleanup_old(base_dir: str, days: int, protect: set[str] | None = None) -> None:
    """
    Delete dumps older than *days*.

    *protect* holds file names that must survive regardless of age — the base
    of an incremental chain, whose increments are meaningless without it.
    """
    if days <= 0:
        return
    import time
    keep = protect or set()
    cutoff = time.time() - days * 86400
    base = Path(base_dir)
    for pattern in (
        "**/*.dump", "**/*.dump.gz", "**/*.sql", "**/*.sql.gz", "**/*.bak",
        "**/*.age", "**/*.gpg", "**/manifest_*.txt",
    ):
        for f in base.glob(pattern):
            if f.name in keep:
                continue
            if f.stat().st_mtime < cutoff:
                f.unlink()
                console.print(f"  [dim]Removed old backup: {f.name}[/]")
    # Remove empty per-database subdirectories left after file pruning
    for db_dir in base.iterdir():
        if db_dir.is_dir() and not any(db_dir.iterdir()):
            db_dir.rmdir()
            console.print(f"  [dim]Removed empty directory: {db_dir.name}[/]")


# ──────────────────────────────────────────────────────────────────────────────
#  Public entry point
# ──────────────────────────────────────────────────────────────────────────────

def _prune_wal(cfg: Config) -> None:
    """PostgreSQL: trim the WAL archive after a backup. A problem here is a warning, never a failed backup."""
    from .wal import WalError, prune_after_backup

    try:
        plan = prune_after_backup(cfg)
    except (WalError, OSError) as exc:
        warn(f"WAL pruning skipped: {exc}")
        return
    if plan and plan.remove and not json_enabled():
        from .fileutil import human_size

        console.print(
            f"  [dim]WAL archive: removed {len(plan.remove)} segment file(s) "
            f"({human_size(plan.freed)}), kept {plan.kept} from the last {plan.keep_days} day(s)[/]"
        )


def run_backup(cfg: Config, **kwargs) -> None:
    """Main backup workflow, serialised per engine by a run lock."""
    from .lock import LockError, run_lock

    if not cfg.base_dir:
        _die("BASE_DIR is not set. Add it to .backup/.env config.")
    try:
        with run_lock(cfg.base_dir, cfg.db_type.value, "backup"):
            _run_backup(cfg, **kwargs)
    except LockError as exc:
        _die(str(exc))


def _select_interactively(cfg: Config, adapter: DbAdapter) -> tuple[list[str], dict[str, list[str]]]:
    """The wizard: connection, databases, schemas, options, then a confirmation. Returns (databases, schemas per db)."""
    db_schemas: dict[str, list[str]] = {}
    console.print(Panel(f"[bold cyan]{cfg.db_type.value.upper()} Backup Wizard[/]", expand=False))

    _wizard_connection(cfg, adapter)

    selected_dbs = _wizard_databases(cfg, adapter)

    # Collect schemas for each selected database
    for db in selected_dbs:
        db_schemas[db] = _wizard_schemas(cfg, adapter, db)

    _wizard_options(cfg)

    # Summary + confirm
    _section("Summary")
    console.print(f"  Engine      : [cyan]{cfg.db_type.value}[/]")
    console.print(f"  Databases   : [bold]{', '.join(selected_dbs)}[/]")
    for db in selected_dbs:
        if db_schemas.get(db):
            console.print(f"    - {db}: schemas {', '.join(db_schemas[db])}")
    console.print(f"  Compress    : {cfg.compress}")
    console.print(f"  Retention   : {cfg.days_to_keep} days")
    console.print(f"  Output dir  : {cfg.backup_dir}")
    console.print()

    if not questionary.confirm("Proceed with backup?", default=True).ask():
        console.print("[yellow]Aborted by user.[/]")
        sys.exit(EXIT_ABORTED)

    return selected_dbs, db_schemas


def _select_non_interactively(cfg: Config, adapter: DbAdapter, databases: list[str] | None) -> list[str]:
    """Check the connection and resolve the database list from the options."""
    if not cfg.password:
        _die("Password is required. Set it in .backup.")

    try:
        questionary.check_connection_with_countdown(adapter.check_connection, cfg.connection_timeout)
    except TimeoutError as exc:
        _die(str(exc))
    console.print("[green]Connection OK.[/]")

    dbs_to_backup, problem = _resolve_databases(databases, cfg, adapter)
    if problem:
        _die(problem.capitalize() + ".")
    return dbs_to_backup


def _dump_databases(
        cfg: Config, adapter: DbAdapter, dbs_to_backup: list[str], db_schemas: dict[str, list[str]],
        schemas: list[str] | None,
) -> list[dict]:
    """Dump each database with a progress bar; returns one result entry per database."""
    n = len(dbs_to_backup)
    dumped: list[dict] = []
    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}", table_column=Column(min_width=44)),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        overall = progress.add_task(f"[bold cyan]0/{n} databases[/]", total=n)
        for i, db in enumerate(dbs_to_backup, 1):
            task_id = progress.add_task(f"[dim]{db}[/]", total=1, completed=0)
            try:
                # Use wizard-selected schemas or global CLI schemas
                db_schemas_list = db_schemas.get(db) or schemas
                dump_file = _backup_one(db, cfg, adapter, schemas=db_schemas_list, progress=progress, task_id=task_id)
                entry = {
                    "database": db,
                    "file": str(dump_file) if dump_file else None,
                    "size": dump_file.stat().st_size if dump_file else 0,
                    "status": "ok" if dump_file else "unchanged",
                }
                warning = size_anomaly(dump_file, cfg.size_warn_ratio) if dump_file else None
                if warning:
                    entry["warning"] = warning
                    warn(warning)
                dumped.append(entry)
            except subprocess.CalledProcessError as exc:
                progress.update(task_id, description=f"[red]✗ {db}[/]", completed=1)
                dumped.append({"database": db, "file": None, "size": 0,
                                "status": "fail", "error": f"exit code {exc.returncode}"})
                _die(f"Backup failed for '{db}': exit code {exc.returncode}")
            except Exception as exc:
                progress.update(task_id, description=f"[red]✗ {db}[/]", completed=1)
                _die(f"Backup failed for '{db}': {exc}")
            progress.update(overall, advance=1, description=f"[bold cyan]{i}/{n} databases[/]")
    return dumped


def _run_backup(
        cfg: Config,
        *,
        interactive: bool = True,
        databases: list[str] | None = None,
        compress: bool | None = None,
        keep_days: int | None = None,
        schemas: list[str] | None = None,
) -> None:
    """Main backup workflow."""
    adapter = get_adapter(cfg)

    if cfg.encrypt:
        try:
            validate_config(cfg)
        except CryptoError as exc:
            _die(str(exc))

    # Apply CLI overrides before wizard (wizard may further override)
    if compress is not None:
        cfg.compress = compress
    if keep_days is not None:
        cfg.days_to_keep = keep_days

    if interactive:
        dbs_to_backup, db_schemas = _select_interactively(cfg, adapter)
    else:
        dbs_to_backup, db_schemas = _select_non_interactively(cfg, adapter, databases), {}

    if not cfg.base_dir:
        _die("BASE_DIR is not set. Add it to .backup/.env config.")

    Path(cfg.backup_dir).mkdir(parents=True, exist_ok=True)

    from .hooks import HookError, run_hook

    hook_ctx = {"engine": cfg.db_type.value, "backup_dir": str(cfg.backup_dir)}
    try:
        run_hook(cfg.hook_pre_backup, "pre_backup", hook_ctx)
    except HookError as exc:
        _die(f"Backup aborted: {exc}")

    _section("Running Backup")

    dumped = _dump_databases(cfg, adapter, dbs_to_backup, db_schemas, schemas)

    _cleanup_cfg(cfg)
    _write_manifest(cfg)
    _prune_wal(cfg)

    try:
        run_hook(cfg.hook_post_backup, "post_backup", hook_ctx)
    except HookError as exc:
        warn(str(exc))

    if json_enabled():
        emit({
            "command": "backup",
            "status": "ok",
            "engine": cfg.db_type.value,
            "backup_dir": str(cfg.backup_dir),
            "compressed": cfg.compress,
            "keep_days": cfg.days_to_keep,
            "databases": dumped,
        })
        _notify_finished(cfg, "backup", dumped)
        return

    _notify_finished(cfg, "backup", dumped)

    console.print()
    console.print(Panel("[bold green]BACKUP COMPLETE[/]", expand=False))


# ──────────────────────────────────────────────────────────────────────────────
#  Parallel multi-engine entry point
# ──────────────────────────────────────────────────────────────────────────────

def _backup_engine(
        cfg: Config,
        progress: Progress,
        task_id,
        *,
        databases: list[str] | None,
        compress: bool | None,
        keep_days: int | None,
        schemas: list[str] | None,
) -> tuple[str, bool, str]:
    """Back up every database of one engine for the parallel run; returns (engine, ok, error)."""
    engine = cfg.db_type.value
    lock_stack = ExitStack()

    def _phase(desc: str) -> None:
        progress.update(task_id, description=desc)

    try:
        if compress is not None:
            cfg.compress = compress
        if keep_days is not None:
            cfg.days_to_keep = keep_days

        if not cfg.password:
            return engine, False, "password not set — check config"

        adapter = get_adapter(cfg)
        _phase(f"[cyan]{engine}[/]  connecting…")
        try:
            questionary.check_connection_with_countdown(adapter.check_connection, cfg.connection_timeout)
        except TimeoutError as exc:
            return engine, False, str(exc)

        dbs_to_backup, problem = _resolve_databases(databases, cfg, adapter)
        if problem:
            return engine, False, problem

        if not cfg.base_dir:
            return engine, False, "BASE_DIR not set"

        lock_stack.enter_context(run_lock(cfg.base_dir, engine, "backup"))
        Path(cfg.backup_dir).mkdir(parents=True, exist_ok=True)

        n_dbs = len(dbs_to_backup)
        progress.update(task_id, total=n_dbs, completed=0)
        for i, db in enumerate(dbs_to_backup, 1):
            _phase(f"[cyan]{engine}[/]  [{i}/{n_dbs}] dumping {db}…")
            _backup_one(db, cfg, adapter, schemas=schemas)
            progress.advance(task_id)

        _cleanup_cfg(cfg)
        _write_manifest(cfg)
        return engine, True, ""

    except LockError as exc:
        return engine, False, str(exc)
    except subprocess.CalledProcessError as exc:
        return engine, False, f"subprocess exit {exc.returncode}"
    except Exception as exc:
        return engine, False, str(exc)
    finally:
        lock_stack.close()


def _report_parallel(results: list[tuple[str, bool, str]]) -> None:
    """Print (or emit) the per-engine outcome and exit 1 when any engine failed."""
    all_ok = all(ok for _, ok, _ in results)
    console.print()
    for engine, ok, err in sorted(results):
        if ok:
            console.print(f"  [green]✓[/] {engine}")
        else:
            console.print(f"  [red]✗[/] {engine}: {err}")
            all_ok = False

    if json_enabled():
        emit({
            "command": "backup",
            "status": "ok" if all_ok else "fail",
            "mode": "parallel",
            "engines": [
                {"engine": engine, "status": "ok" if ok else "fail", "error": err}
                for engine, ok, err in sorted(results)
            ],
        })
        if not all_ok:
            sys.exit(1)
        return

    console.print()
    if all_ok:
        console.print(Panel("[bold green]ALL ENGINES COMPLETE[/]", expand=False))
    else:
        console.print(Panel("[bold red]SOME ENGINES FAILED — see output above[/]", expand=False))
        sys.exit(1)


def run_parallel_backup(
        configs: list[Config],
        *,
        databases: list[str] | None = None,
        compress: bool | None = None,
        keep_days: int | None = None,
        schemas: list[str] | None = None,
) -> None:
    """Run non-interactive backups for every engine in *configs* in parallel.

    Each engine's output is prefixed with ``[engine]`` so interleaved lines
    remain readable.  A final summary table shows pass/fail per engine.
    """
    if len(configs) == 1:
        run_backup(
            configs[0],
            interactive=False,
            databases=databases,
            compress=compress,
            keep_days=keep_days,
            schemas=schemas,
        )
        return

    console.print(Panel(
        f"[bold cyan]Parallel backup — {len(configs)} engine(s): "
        f"{', '.join(c.db_type.value for c in configs)}[/]",
        expand=False,
    ))

    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}", table_column=Column(min_width=44)),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        with ThreadPoolExecutor(max_workers=len(configs)) as pool:
            # Keyed by position: Config is a mutable dataclass, so it is unhashable.
            task_ids = [
                progress.add_task(f"[dim]{cfg.db_type.value}[/]  starting…", total=None)
                for cfg in configs
            ]
            futures = {
                pool.submit(
                    _backup_engine, cfg, progress, task_ids[idx],
                    databases=databases, compress=compress, keep_days=keep_days, schemas=schemas,
                ): idx
                for idx, cfg in enumerate(configs)
            }
            results: list[tuple[str, bool, str]] = []
            for fut in as_completed(futures):
                engine, ok, err = fut.result()
                tid = task_ids[futures[fut]]
                if ok:
                    progress.update(tid, description=f"[green]✓ {engine}[/]")
                else:
                    progress.update(tid, description=f"[red]✗ {engine}  {err}[/]", total=1, completed=1)
                results.append((engine, ok, err))

    _report_parallel(results)
