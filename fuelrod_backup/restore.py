"""Interactive restore wizard."""

from __future__ import annotations

import re
import subprocess
import sys
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path

from rich.console import Console
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn, TimeElapsedColumn
from rich.table import Column, Table

from . import prompt as questionary
from .adapters import get_adapter
from .adapters.base import DbAdapter
from .config import Config
from .crypto import CryptoError, decrypt_if_needed, is_encrypted
from .fileutil import gunzip_to_temp, human_file_size
from .notify import EXIT_ABORTED, EXIT_OK, notify, report_delivery_errors
from .output import die as _die
from .output import emit, fail_step, json_enabled, register
from .pgdump_dir import unpacked
from .procenv import minimal_env

console = register(Console())

_SYSTEM_SCHEMA_RE = re.compile(
    r"^(pg_catalog|information_schema|pg_toast|pg_temp.*|-|pg_)$"
)
# _SYSTEM_ROLE_RE = re.compile(r"^(-|pg_[a-z_]+)$")
_SYSTEM_ROLE_RE = re.compile(r'^(postgres|pg_[a-z_]+)$', re.IGNORECASE)

# Second words of compound pg_restore object types.
_TYPE_KEYWORDS = frozenset({"CONSTRAINT", "ACL", "DATA", "OWNED", "SET", "BY"})

# Backup file extensions browsed in the restore wizard
_BACKUP_EXTENSIONS = ("*.dump", "*.dump.gz", "*.sql", "*.sql.gz", "*.zip", "*.bak")


def _section(title: str) -> None:
    console.print()
    console.rule(f"[bold cyan]{title}[/]")
    console.print()


def _validate_resolved_path(resolved: Path, expected_base: Path) -> None:
    """Ensure *resolved* is within *expected_base* to prevent symlink escape."""
    if not str(resolved).startswith(str(expected_base.resolve())):
        _die(
            f"Path '{resolved}' is outside the expected base directory "
            f"'{expected_base}'. Refusing to proceed."
        )


# ──────────────────────────────────────────────────────────────────────────────
#  TOC parsing helpers (PostgreSQL only)
# ──────────────────────────────────────────────────────────────────────────────

def _split_toc_line(parts: list[str]) -> tuple[str, str, str, str] | None:
    """
    Parse a non-comment TOC line into (obj_type, schema, name, owner).

    TOC format: id; oid flags TYPE [subtype] SCHEMA [TABLE] NAME OWNER

    The owner is always the last token and the name is always second-to-last.
    Anchoring from the end correctly handles object types whose tag includes a
    table reference before the object name (CONSTRAINT, FK CONSTRAINT, INDEX,
    DEFAULT, TRIGGER, RULE) -- those extra tokens are simply ignored between
    the schema position and parts[-2].

    Compound types (TABLE DATA, FK CONSTRAINT, SEQUENCE OWNED BY, ...) have a
    keyword in parts[4] that is not a schema name; detect these via
    _TYPE_KEYWORDS to find the correct schema position.
    """
    # Minimum valid line: id oid oid TYPE schema name owner = 7 tokens.
    if len(parts) < 7:
        return None

    # Owner and name are always the last two tokens, regardless of how many
    # table-reference tokens appear between the schema and the object name.
    owner = parts[-1]
    name = parts[-2]

    if len(parts) > 4 and parts[4] in _TYPE_KEYWORDS:
        if len(parts) > 5 and parts[5] == "BY":
            obj_type = f"{parts[3]} {parts[4]} BY"
            schema = parts[6] if len(parts) > 6 else "-"
        else:
            obj_type = f"{parts[3]} {parts[4]}"
            schema = parts[5] if len(parts) > 5 else "-"
    else:
        obj_type = parts[3]
        schema = parts[4]

    return obj_type, schema, name, owner


def _iter_toc(toc: str):
    """Yield (obj_type, schema, name, owner) for every non-comment TOC line."""
    for line in toc.splitlines():
        if line.startswith(";") or not line.strip():
            continue
        parts = line.split()
        entry = _split_toc_line(parts)
        if entry:
            yield entry


def _parse_schemas_from_toc(toc: str) -> list[str]:
    schemas: set[str] = set()
    for obj_type, schema, name, _ in _iter_toc(toc):
        if obj_type == "SCHEMA":
            candidate = name
        else:
            candidate = schema
        if candidate != "-" and not _SYSTEM_SCHEMA_RE.match(candidate):
            schemas.add(candidate)
    return sorted(schemas)


def _parse_owners_from_toc(toc: str) -> list[str]:
    """
    Extract all roles referenced in a pg_restore TOC dump.

    Only considers:
      - explicit ROLE/USER/GROUP objects
      - owners of objects
    Ignore system roles, table names, indexes, and schemas.
    """
    roles = set()
    for obj_type, schema, name, owner in _iter_toc(toc):
        if owner != "-" and not _SYSTEM_ROLE_RE.match(owner):
            roles.add(owner)
        if obj_type.upper() in ("ROLE", "USER", "GROUP"):
            if name != "-" and not _SYSTEM_ROLE_RE.match(name):
                roles.add(name)
    return sorted(roles)


def _parse_tables_from_toc(toc: str, schemas: list[str]) -> list[str]:
    schema_set = set(schemas)
    tables: list[str] = []
    for obj_type, schema, name, _ in _iter_toc(toc):
        if obj_type == "TABLE" and schema in schema_set:
            tables.append(f"{schema}.{name}")
    return tables


# ──────────────────────────────────────────────────────────────────────────────
#  Step implementations
# ──────────────────────────────────────────────────────────────────────────────

def _step_connection(cfg: Config, adapter: DbAdapter) -> None:
    _section("Step 1 — Connection")

    console.print(f"  Engine : [cyan]{cfg.db_type.value}[/]")
    if cfg.use_docker:
        console.print(f"  Mode   : [cyan]Docker[/] (service: {cfg.service})")
    else:
        console.print(f"  Mode   : Direct — {cfg.host}:{cfg.port}")
    console.print(f"  User   : {cfg.user}")
    console.print(f"  Source : {cfg.restore_root()}")
    console.print()

    if questionary.confirm("Override connection settings?", default=False).ask():
        if not cfg.use_docker:
            cfg.host = questionary.text("Host", default=cfg.host).ask() or cfg.host
            cfg.port = int(questionary.text("Port", default=str(cfg.port)).ask() or cfg.port)
        cfg.user = questionary.text("Username", default=cfg.user).ask() or cfg.user
        new_pass = questionary.password("Password (blank to keep current)").ask() or ""
        if new_pass:
            cfg.password = new_pass

    try:
        questionary.check_connection_with_countdown(adapter.check_connection, cfg.connection_timeout)
    except TimeoutError as exc:
        _die(str(exc))
    console.print("[green]Connection OK.[/]")


def choose_restore_root(cfg: Config, source_dir: str | None = None, interactive: bool = True) -> str:
    """
    Decide which backup root this restore reads from and store it in ``cfg.restore_dir``.

    ``--from-dir`` wins. Otherwise BASE_DIR plus RESTORE_DIRS are the candidates; when more than one
    exists and the run is interactive the user picks one. Non-interactive runs use BASE_DIR.
    """
    from .config import looks_remote

    if source_dir and looks_remote(source_dir):
        cfg.restore_dir = source_dir.strip()  # an rclone remote: its backups are downloaded once the engine is known
        return cfg.restore_dir
    if source_dir:
        path = Path(source_dir).expanduser()
        if not path.is_dir():
            _die(f"--from-dir is not a directory: {path}")
        cfg.restore_dir = str(path.resolve())
        return cfg.restore_dir
    existing = [r for r in cfg.restore_roots() if looks_remote(r) or Path(r).is_dir()]
    if len(existing) > 1 and interactive and sys.stdin.isatty():
        from .engine_select import available_engines

        choices = []
        for root in cfg.restore_roots():
            remote = looks_remote(root)
            usable = remote or Path(root).is_dir()
            found = ", ".join(available_engines(root)) if usable else ""
            note = f"[{found}]" if found else ("[no engine folders]" if usable else "[not found]")
            tag = "  (BASE_DIR)" if root == cfg.base_dir else ("  (remote)" if remote else "")
            choices.append(questionary.Choice(title=f"{root}{tag}  {note}", value=root, disabled=(
                None if usable else "directory not found"
            )))
        picked = questionary.select("Restore from which backup folder?", choices=choices, default=existing[0]).ask()
        if not picked:
            _die("No backup folder selected.")
        cfg.restore_dir = picked if looks_remote(picked) else str(Path(picked).resolve())
    elif len(existing) == 1 and existing[0] != cfg.base_dir:
        only = existing[0]  # BASE_DIR is missing; the one root that exists
        cfg.restore_dir = only if looks_remote(only) else str(Path(only).resolve())
    return cfg.restore_root()


def _step_select_top_dir(cfg: Config) -> Path:
    """Step 2: pick a top-level project/group folder from BASE_DIR."""
    _section("Step 2 — Select Project Directory")

    base = Path(cfg.restore_root()).resolve()
    top_dirs = sorted([d for d in base.iterdir() if d.is_dir() and not d.is_symlink()])
    if not top_dirs:
        _die(f"No directories found in {base}")

    table = Table(show_header=True, header_style="bold")
    table.add_column("#", style="dim", width=4)
    table.add_column("Directory", min_width=24)
    table.add_column("Backups", justify="right")
    for i, d in enumerate(top_dirs):
        count = sum(len(list(d.rglob(pat))) for pat in _BACKUP_EXTENSIONS)
        table.add_row(str(i), d.name, str(count))
    console.print(table)

    choices = [questionary.Choice(title=d.name, value=d) for d in top_dirs]
    top_dir: Path = questionary.select("Select directory", choices=choices).ask()
    top_dir = top_dir.resolve()
    _validate_resolved_path(top_dir, base)
    console.print(f"  Selected: [bold]{top_dir.name}[/]")
    return top_dir


def _direct_engine_dir(cfg: Config) -> Path | None:
    """BASE_DIR/<engine> when backups are written straight under BASE_DIR (no project level)."""
    engine_dir = Path(cfg.restore_root()).resolve() / cfg.db_type.value
    return engine_dir if engine_dir.is_dir() and not engine_dir.is_symlink() else None


def _resolve_engine_dir(top_dir: Path, db_type_value: str) -> Path:
    """Resolve top_dir/<db_type> and die clearly if it doesn't exist."""
    engine_dir = top_dir / db_type_value
    if not engine_dir.is_dir():
        _die(
            f"No '{db_type_value}' folder found under {top_dir}. "
            f"Expected: {engine_dir}"
        )
    return engine_dir


def _step_select_database(engine_dir: Path) -> tuple[Path, str]:
    """Step 3: pick a database folder inside the engine dir."""
    _section("Step 3 — Select Database")

    engine_dir = engine_dir.resolve()
    db_dirs = sorted([d for d in engine_dir.iterdir() if d.is_dir() and not d.is_symlink()])
    if not db_dirs:
        _die(f"No database folders found in {engine_dir}")

    table = Table(show_header=True, header_style="bold")
    table.add_column("#", style="dim", width=4)
    table.add_column("Database", min_width=24)
    table.add_column("Backups", justify="right")
    for i, d in enumerate(db_dirs):
        count = sum(len(list(d.glob(pat))) for pat in _BACKUP_EXTENSIONS)
        table.add_row(str(i), d.name, str(count))
    console.print(table)

    choices = [questionary.Choice(title=d.name, value=d) for d in db_dirs]
    db_dir: Path = questionary.select("Select database", choices=choices).ask()
    db_dir = db_dir.resolve()
    _validate_resolved_path(db_dir, engine_dir)
    console.print(f"  Selected: [bold]{db_dir.name}[/]")
    return db_dir, db_dir.name


def _step_select_file(db_dir: Path, database: str) -> Path:
    """Step 4: list backup files directly in db_dir; return chosen file."""
    _section("Step 4 — Select Backup File")

    backups = _list_backup_files(db_dir)
    if not backups:
        _die(f"No backup files found for '{database}' in {db_dir}")

    table = Table(show_header=True, header_style="bold")
    table.add_column("#", style="dim", width=4)
    table.add_column("File", min_width=46)
    table.add_column("Size", justify="right")
    for i, f in enumerate(backups):
        table.add_row(str(i), f.name, human_file_size(f))
    console.print(table)

    choices = [questionary.Choice(title=f.name, value=f) for f in backups]
    chosen: Path = questionary.select(
        "Select backup file (latest = last entry)", choices=choices, default=backups[-1]
    ).ask()
    console.print(f"  Selected: [bold]{chosen.name}[/]")
    return chosen


def _step_schema_selection(toc: str) -> tuple[list[str], list[str]]:
    """Step 4 (PG only): parse schemas from TOC, let user pick."""
    _section("Step 4 — Schema Selection")

    schemas = _parse_schemas_from_toc(toc)

    if not schemas:
        console.print("  No named user schemas detected — restoring everything.")
        return [], []

    choices = [questionary.Choice(title=s, value=s) for s in schemas]
    selected = questionary.checkbox(
        "Select schemas to restore (blank = all)", choices=choices
    ).ask() or []

    schema_args: list[str] = []
    if selected:
        for s in selected:
            schema_args += ["-n", s]
        console.print(f"  Schema filter: [bold]{', '.join(selected)}[/]")
    else:
        console.print("  All schemas will be restored.")
        selected = schemas

    return schema_args, selected


def _step_table_selection(toc: str, selected_schemas: list[str]) -> list[str]:
    """Step 4b (PG only): optional table selection within chosen schemas."""
    if not selected_schemas:
        return []

    tables = _parse_tables_from_toc(toc, selected_schemas)
    if not tables:
        return []

    console.print()
    console.print(f"  [bold]Tables in selected schemas ({len(tables)} total):[/]")

    choices = [questionary.Choice(title=t, value=t) for t in tables]
    selected = questionary.checkbox(
        "Select tables (blank = all)", choices=choices
    ).ask() or []

    table_args: list[str] = []
    if selected:
        for entry in selected:
            table_args += ["-t", entry]
        console.print(f"  Table filter applied: {', '.join(selected)}")
    return table_args


def _step_schema_remap(selected_schemas: list[str]) -> dict[str, str]:
    """
    Optional step: let the user rename each selected schema on the target.

    Returns a mapping of {original_name: target_name} for schemas that should
    be renamed after pg_restore completes.  Schemas kept under their original
    name are omitted from the dict.

    Why post-restore rename: pg_restore has no --target-schema flag, so objects
    are always restored under the name embedded in the dump.  We rename
    afterwards using ALTER SCHEMA RENAME (fast, atomic) if the target name is
    free, or SET SCHEMA on each object if the target already exists (e.g.
    remapping 'fuelrod' into 'public').
    """
    _section("Step 4b — Schema Remapping (optional)")
    console.print(
        "  Dump schema(s): "
        + ", ".join(f"[bold]{s}[/]" for s in selected_schemas)
    )
    console.print("  Leave blank to keep each name as-is.\n")
    mapping: dict[str, str] = {}
    for schema in selected_schemas:
        new_name = (
            questionary.text(f"  Restore '{schema}' as", default=schema).ask() or schema
        ).strip()
        if new_name and new_name != schema:
            mapping[schema] = new_name

    if mapping:
        for src, dst in mapping.items():
            console.print(f"  [cyan]{src}[/] → [bold]{dst}[/]")
    else:
        console.print("  No remapping — schemas will be restored under their original names.")
    return mapping


def _step_role_analysis(toc: str, adapter) -> list[str]:
    """Step 5 (PG only): find missing roles, offer create / no-owner / ignore."""
    _section("Step 5 — Role Analysis")

    owners = _parse_owners_from_toc(toc)
    extra_args: list[str] = []

    if not owners:
        console.print("  No role information found in dump TOC.")
        return extra_args

    missing: list[str] = []
    for owner in owners:
        exists = adapter.role_exists(owner)
        marker = "[green]EXISTS [/]" if exists else "[red]MISSING[/]"
        console.print(f"  [{marker}]  {owner}")
        if not exists:
            missing.append(owner)

    if not missing:
        console.print("\n  [green]All roles present.[/]")
        return extra_args

    console.print()
    console.print(f"  [yellow]WARN:[/] {len(missing)} role(s) are missing on the target server.")
    console.print()

    action = questionary.select(
        "How should missing roles be handled?",
        choices=[
            questionary.Choice("Ignore (restore will warn/fail on ownership)", value="ignore"),
            questionary.Choice("Create missing roles interactively", value="create"),
            questionary.Choice("Restore with --no-owner --no-privileges (skip ownership)", value="no_owner"),
        ],
        default="ignore",
    ).ask()

    if action == "create":
        for role in missing:
            console.print(f"\n  Creating role: [bold]{role}[/]")
            superuser = questionary.confirm("  Superuser?", default=False).ask()
            can_login = questionary.confirm("  Can login?", default=True).ask()
            password = questionary.password("  Password (blank = no password)").ask() or None
            adapter.create_role(role, superuser=superuser, can_login=can_login, password=password)
            console.print(f"  [green]Role '{role}' created.[/]")
    elif action == "no_owner":
        extra_args += ["--no-owner", "--no-privileges"]
        console.print("  Will use --no-owner --no-privileges.")
    else:
        console.print("  [yellow]Ignoring missing roles — errors may appear in restore output.[/]")

    return extra_args


def _step_restore_options_pg() -> tuple[list[str], list[str], int, bool]:
    """Step 6 (PG only): scope, clean mode, parallelism, dry-run."""
    _section("Step 6 — Restore Options")

    scope_choice = questionary.select(
        "Restore scope",
        choices=[
            questionary.Choice("Full restore — schema + data", value="full"),
            questionary.Choice("Schema only", value="schema"),
            questionary.Choice("Data only", value="data"),
        ],
    ).ask()

    scope_args: list[str] = []
    if scope_choice == "schema":
        scope_args = ["--schema-only"]
    elif scope_choice == "data":
        scope_args = ["--data-only"]

    clean_args: list[str] = []
    if scope_choice != "data":
        clean_choice = questionary.select(
            "Object handling",
            choices=[
                questionary.Choice("Clean — DROP existing then recreate", value="clean"),
                questionary.Choice("Append — overlay onto existing objects", value="append"),
            ],
        ).ask()
        if clean_choice == "clean":
            clean_args = ["--clean", "--if-exists"]

    jobs_str = questionary.text("Parallel restore workers", default="1").ask() or "1"
    try:
        jobs = max(1, int(jobs_str))
    except ValueError:
        jobs = 1

    dry_run = questionary.confirm("Dry run? (show plan only — no changes made)", default=False).ask()

    return scope_args, clean_args, jobs, dry_run


def _step_target_db(database: str, dry_run: bool, adapter: DbAdapter, *, existing_only: bool = False) -> str:
    """Step 7: confirm target database, drop/recreate if needed (``existing_only``: must exist, left untouched)."""
    _section("Step 7 — Target Database")

    target = questionary.text(
        "Restore into database name", default=database
    ).ask() or database

    if existing_only:
        _require_existing_target(adapter, target)
    elif not dry_run:
        if adapter.db_exists(target):
            drop_it = questionary.select(
                "Action",
                choices=[
                    questionary.Choice("Drop and recreate (clean slate)", value="drop"),
                    questionary.Choice("Keep existing (overlay)", value="keep"),
                ],
                default="keep",
            ).ask()
        else:
            drop_it = "drop"  # nothing to keep — just create it
        _prepare_target_db(target, adapter, drop_existing=(drop_it == "drop"))

    return target


# ──────────────────────────────────────────────────────────────────────────────
#  Execute restore (PostgreSQL-specific)
# ──────────────────────────────────────────────────────────────────────────────

def _require_existing_target(adapter: DbAdapter, target: str) -> None:
    """A single increment is applied onto a database that already holds its base: it is never created or dropped."""
    if not _target_exists(adapter, target):
        _die(f"Database '{target}' does not exist. A single increment is applied onto an existing database; "
             "restore its base (or use --incremental-upto) to create it.")


def _check_single_increment(adapter: DbAdapter, backup_file: Path) -> None:
    """Refuse what cannot be restored on its own: a non-increment file, or an engine whose increments need the base."""
    if not _is_increment(backup_file):
        _die(f"--incremental-only needs an increment file (…_inc.<ext>); {backup_file.name} is a full backup.")
    if not adapter.supports_incremental:
        _die(f"{adapter.__class__.__name__} has no incremental backups.")
    if adapter.incremental_kind == "differential":
        _die("A differential backup cannot be restored alone: SQL Server needs its base restored first "
             "(use --incremental-upto to restore the base and this differential).")


def _guard_target(
        cfg: Config,
        adapter: DbAdapter,
        target_db: str,
        *,
        interactive: bool,
        force: bool,
        safety_dump: bool,
) -> None:
    """
    Restore guardrails: summarise what is about to be overwritten, refuse to restore
    over active connections without consent, and optionally take a safety dump first.
    """
    try:
        exists = adapter.db_exists(target_db)
    except Exception:  # noqa: BLE001 — a failed probe must not block the restore itself
        return
    if not exists:
        return

    try:
        tables = adapter.get_table_count(target_db)
        size = adapter.get_db_size(target_db)
    except Exception:  # noqa: BLE001
        tables, size = "?", "?"
    active = adapter.active_connections(target_db)

    _section("Restore Guardrails")
    console.print(f"  Target '{target_db}' already exists: {tables} table(s), {size}.")
    console.print("  [yellow]Restoring will overwrite its current contents.[/]")

    if active:
        console.print(f"  [red]{active} active connection(s)[/] to '{target_db}'.")
        if interactive:
            if not questionary.confirm("Restore anyway?", default=False).ask():
                console.print("[yellow]Aborted by user.[/]")
                sys.exit(EXIT_ABORTED)
        elif not force:
            _die(f"Refusing to restore over {active} active connection(s) to '{target_db}'. Use --force to proceed.")

    if interactive and not safety_dump:
        safety_dump = bool(questionary.confirm(
            "Take a safety dump of the current database first?", default=True
        ).ask())
    if safety_dump:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_dir = Path(cfg.backup_dir) / target_db
        out_dir.mkdir(parents=True, exist_ok=True)
        out = out_dir / f"{target_db}_pre_restore_{stamp}{adapter.dump_extension}"
        console.print(f"  Safety dump → {out}")
        try:
            adapter.backup_db(target_db, out, include_schemas=[], exclude_schemas=[])
        except Exception as exc:
            _die(f"Safety dump failed ({exc}); restore aborted.")


def _execute_pg_restore_v2(
        backup_file: Path,
        target_db: str,
        restore_args: list[str],
        cfg: Config,
) -> None:
    """Restore a dump via a real file path so pg_restore parallelism can work."""
    base_args = [
                    "-U", cfg.user,
                    "-h", cfg.host,
                    "-p", str(cfg.port),
                    "-d", target_db,
                    "-v",
                ] + restore_args
    work_file = backup_file
    tmp_plain: Path | None = None
    ctr_path: str | None = None
    # Minimal env; PGPASSWORD/PGUSER are forwarded into the container via bare `-e NAME`
    # so the secret never appears in the host process list.
    env = minimal_env({"PGPASSWORD": cfg.password, "PGUSER": cfg.user})

    try:
        if backup_file.suffix == ".gz":
            tmp_plain = gunzip_to_temp(backup_file)
            work_file = tmp_plain

        # A parallel dump is a packed folder: pg_restore takes the unpacked folder as its input path.
        with unpacked(work_file) as source:
            if cfg.use_docker:
                ctr_path = f"/tmp/pg_restore_{uuid.uuid4().hex}.dump"  # noqa: S108 — in the container, unique per call
                subprocess.run(
                    ["docker", "cp", str(source), f"{cfg.service}:{ctr_path}"],
                    check=True,
                    env=minimal_env(),
                )
                subprocess.run(
                    [
                        "docker", "exec", "-i",
                        "-e", "PGPASSWORD",
                        "-e", "PGUSER",
                        cfg.service,
                        cfg.pg_restore_cmd,
                        *base_args,
                        ctr_path,
                    ],
                    env=env,
                    check=True,
                )
            else:
                subprocess.run(
                    [cfg.pg_restore_cmd, *base_args, str(source)],
                    env=env,
                    check=True,
                )
    finally:
        if ctr_path:
            subprocess.run(
                ["docker", "exec", cfg.service, "rm", "-rf", ctr_path],
                check=False,
                env=minimal_env(),
            )
        if tmp_plain and tmp_plain.exists():
            tmp_plain.unlink()


def _list_backup_files(db_dir: Path) -> list[Path]:
    """All backup artifacts directly inside *db_dir*, oldest first."""
    backups: list[Path] = []
    for pat in _BACKUP_EXTENSIONS:
        backups.extend(db_dir.glob(pat))
    return sorted(set(backups), key=lambda p: (p.stat().st_mtime, p.name))


def _resolve_backup_file(db_dir: Path, database: str, file_name: str | None) -> Path:
    """
    Resolve the backup file for a non-interactive run.

    With *file_name* it must exist inside *db_dir* (no path separators, no
    traversal); otherwise the most recently modified backup is used.
    """
    backups = _list_backup_files(db_dir)
    if not backups:
        _die(f"No backup files found for '{database}' in {db_dir}")

    if not file_name:
        return backups[-1]

    if "/" in file_name or "\\" in file_name or file_name in (".", ".."):
        _die(f"Invalid backup file name: {file_name!r} (must be a bare file name).")

    chosen = db_dir / file_name
    _validate_resolved_path(chosen.resolve(), db_dir.resolve())
    if not chosen.is_file():
        _die(f"Backup file not found: {chosen}")
    return chosen


def _prepare_target_db(
    target: str,
    adapter: DbAdapter,
    *,
    drop_existing: bool,
) -> None:
    """Create the target database, optionally dropping an existing one first."""
    if not adapter.db_exists(target):
        console.print(f"  Creating '{target}'...")
        adapter.create_db(target)
        return

    console.print(f"  [yellow]Database '{target}' already exists.[/]")
    if not drop_existing:
        console.print("  Keeping existing database — restore will overlay onto it.")
        return

    killed = adapter.terminate_connections(target)
    if killed:
        console.print(f"  [yellow]Terminated {killed} active connection(s) to '{target}'.[/]")
    console.print(f"  Dropping '{target}'...")
    adapter.drop_db(target)
    console.print(f"  Creating '{target}'...")
    adapter.create_db(target)


@dataclass
class RestorePlan:
    """What to restore and how, decided before anything is executed (from prompts or from options)."""

    toc: str = ""
    selected_schemas: list[str] = field(default_factory=list)
    schema_args: list[str] = field(default_factory=list)
    schema_remap: dict[str, str] = field(default_factory=dict)
    scope_args: list[str] = field(default_factory=list)
    clean_args: list[str] = field(default_factory=list)
    table_args: list[str] = field(default_factory=list)
    role_args: list[str] = field(default_factory=list)
    jobs: int = 1
    dry_run: bool = False


def _perform_restore(
        cfg: Config,
        adapter: DbAdapter,
        backup_file: Path,
        target_db: str,
        plan: RestorePlan,
        *,
        extra_files: list[Path] | None = None,
        interactive: bool = True,
        force: bool = False,
        safety_dump: bool = False,
        increment_only: bool = False,
) -> None:
    """
    Run the engine-specific restore and print the post-restore report.

    *extra_files* are applied after the main dump, oldest first — used to layer
    an incremental chain on top of its base. With *increment_only*, *backup_file*
    is an increment applied on its own onto the existing target (no base, nothing dropped).
    """
    _guard_target(cfg, adapter, target_db, interactive=interactive, force=force, safety_dump=safety_dump)

    # Increments can be encrypted like any other artifact; decrypt them before
    # the adapter sees them.
    extra_files = [_decrypt_for_restore(p, cfg) for p in (extra_files or [])]

    console.print()
    console.print(f"  Restoring [bold]{backup_file.name}[/] → [bold]{target_db}[/]")

    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}", table_column=Column(min_width=44)),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("[cyan]Preparing…[/]", total=None)

        try:
            if adapter.supports_toc:
                restore_args: list[str] = []
                restore_args += plan.clean_args
                restore_args += plan.scope_args
                restore_args += plan.schema_args
                restore_args += plan.table_args
                restore_args += plan.role_args
                if plan.jobs > 1:
                    restore_args += ["-j", str(plan.jobs)]

                # Increments are additive on top of the base, so they carry
                # only the narrowing options — never --clean/--if-exists,
                # which would wipe what the base just restored.
                incremental_args = list(plan.schema_args) + list(plan.role_args)
                if plan.jobs > 1:
                    incremental_args += ["-j", str(plan.jobs)]

                if increment_only:
                    extra_files = [backup_file]  # applied below, onto what the database already holds
                else:
                    schemas_to_ensure = plan.selected_schemas or _parse_schemas_from_toc(plan.toc)
                    if schemas_to_ensure:
                        progress.update(task, description=f"[cyan]Ensuring {len(schemas_to_ensure)} schema(s)…[/]")
                        adapter.ensure_schemas(target_db, schemas_to_ensure)

                    progress.update(task, description=f"[cyan]Running pg_restore ({backup_file.name})…[/]")
                    _execute_pg_restore_v2(backup_file, target_db, restore_args, cfg)
            elif extra_files:
                # Engine-native chains (MSSQL differential, MariaDB binlog) are
                # applied as a single unit, because the base may need to be left
                # unrecovered (NORECOVERY) until the last increment lands.
                no_owner = "--no-owner" in plan.role_args
                progress.update(
                    task,
                    description=f"[cyan]Restoring {backup_file.name} + {len(extra_files)} increment(s)…[/]",
                )
                adapter.restore_chain(
                    target_db,
                    backup_file,
                    extra_files,
                    schemas=plan.selected_schemas,
                    no_owner=no_owner,
                )
            else:
                progress.update(task, description=f"[cyan]Restoring {backup_file.name}…[/]")
                no_owner = "--no-owner" in plan.role_args
                adapter.restore_db(
                    target_db,
                    backup_file,
                    schemas=plan.selected_schemas,
                    no_owner=no_owner,
                )

            if adapter.supports_toc and plan.schema_remap and not increment_only:
                for src, dst in plan.schema_remap.items():
                    progress.update(task, description=f"[cyan]Remapping {src} → {dst}…[/]")
                    try:
                        adapter.remap_schema(src, dst, target_db)
                    except Exception as exc:  # noqa: BLE001
                        console.print(f"  [yellow]WARN:[/] remap {src} → {dst} failed: {exc}")

            if adapter.supports_toc:
                for i, extra in enumerate(extra_files or [], 1):
                    progress.update(
                        task,
                        description=f"[cyan]Applying increment {i}/{len(extra_files)} ({extra.name})…[/]",
                    )
                    # An increment holds whole tables that the base already restored, so
                    # replace them: drop first (keeping foreign keys), restore, re-add the keys.
                    fk_statements = adapter.detach_tables(target_db, _tables_in_toc(adapter.read_toc(extra)))
                    _execute_pg_restore_v2(extra, target_db, incremental_args, cfg)
                    adapter.reattach_tables(target_db, fk_statements)

            progress.update(task, description=f"[green]✓ Restore complete → {target_db}[/]", total=1, completed=1)

        except subprocess.CalledProcessError as exc:
            fail_step(
                progress, task, "Restore failed",
                f"Restore failed (exit {exc.returncode}). Check output above for details.",
            )
        except Exception as exc:
            fail_step(progress, task, "Restore failed", f"Restore failed: {exc}")

    if adapter.supports_toc:
        _section("Post-Restore Report")
        table_count = adapter.get_table_count(target_db)
        console.print(f"  Tables restored : {table_count}")
        for schema in plan.selected_schemas:
            effective = plan.schema_remap.get(schema, schema)
            cnt = adapter.get_table_count(target_db, schema=effective)
            label = f"{schema} → {effective}" if schema in plan.schema_remap else schema
            console.print(f"    {label:<36} {cnt} tables")

    _notify_finished(cfg, backup_file, target_db)

    if json_enabled():
        emit({
            "command": "restore", "status": "ok", "engine": cfg.db_type.value,
            "source_file": str(backup_file), "target_db": target_db, "executed": True,
        })
        return

    console.print()
    console.print(Panel(f"[bold green]RESTORE COMPLETE → {target_db}[/]", expand=False))


@dataclass
class RestoreOptions:
    """Every knob of one restore run; ``run_restore`` accepts them as keyword arguments."""

    interactive: bool = True
    project: str | None = None
    database: str | None = None
    file_name: str | None = None
    target: str | None = None
    scope: str = "full"
    clean: bool = True
    schemas: list[str] | None = None
    no_owner: bool = False
    dry_run: bool = False
    yes: bool = False
    incremental_chain: bool = False
    incremental_upto: str | None = None  # stop the chain at this increment (implies incremental_chain)
    increment_only: bool = False  # apply just the chosen increment onto the existing target database
    force: bool = False
    safety_dump: bool = False


def run_restore(cfg: Config, opts: RestoreOptions | None = None, **kwargs) -> None:
    """Restore a database, serialised per engine with backups by a run lock."""
    from .lock import LockError, run_lock

    if not cfg.base_dir:
        _die(f"Backup directory not found: {cfg.base_dir}")
    try:
        with run_lock(cfg.base_dir, cfg.db_type.value, "restore"):
            _run_restore(cfg, replace(opts or RestoreOptions(), **kwargs))
    except LockError as exc:
        _die(str(exc))


def _analyse_interactively(adapter: DbAdapter, backup_file: Path, database: str) -> RestorePlan:
    """Read the dump (TOC for engines that have one) and ask the engine-specific questions."""
    toc, schema_args, table_args, role_args, schema_remap = "", [], [], [], {}
    scope_args, clean_args, jobs, dry_run, selected_schemas = [], [], 1, False, []

    if adapter.supports_toc:
        _section("Analysing Dump")
        with Progress(
            SpinnerColumn(),
            TextColumn("{task.description}", table_column=Column(min_width=44)),
            TimeElapsedColumn(),
            console=console,
        ) as _p:
            _t = _p.add_task("[cyan]Reading table of contents…[/]", total=None)
            try:
                toc = adapter.read_toc(backup_file)
                _p.update(_t, description="[green]✓ TOC loaded[/]", total=1, completed=1)
            except subprocess.CalledProcessError as exc:
                fail_step(_p, _t, "TOC read failed", f"Failed to read dump TOC: {exc}")

        meta_lines = [
            line.lstrip("; ") for line in toc.splitlines()
            if line.startswith(";") and any(
                kw in line for kw in ("dbname", "Dump Version", "Dumped from", "Dumped by", "Format", "Compression")
            )
        ]
        if meta_lines:
            console.print("\n  [bold]Dump metadata:[/]")
            for ml in meta_lines:
                console.print(f"    {ml}")

        if adapter.supports_schemas:
            schema_args, selected_schemas = _step_schema_selection(toc)
            table_args = _step_table_selection(toc, selected_schemas)
            if selected_schemas:
                schema_remap = _step_schema_remap(selected_schemas)

        if adapter.supports_roles:
            role_args = _step_role_analysis(toc, adapter)

        scope_args, clean_args, jobs, dry_run = _step_restore_options_pg()

    elif adapter.supports_schemas:
        # Non-PG engine with schemas (e.g. MSSQL)
        available = adapter.get_user_schemas(database)
        if available:
            _section("Step 4 — Schema Selection")
            choices = [questionary.Choice(title=s, value=s) for s in available]
            selected_schemas = questionary.checkbox(
                "Select schemas to restore (blank = all)", choices=choices
            ).ask() or []

        dry_run = questionary.confirm("Dry run? (show plan only — no changes made)", default=False).ask()
    else:
        # MariaDB / plain SQL
        dry_run = questionary.confirm("Dry run? (show plan only — no changes made)", default=False).ask()
    return RestorePlan(
        toc=toc, selected_schemas=selected_schemas, schema_args=schema_args, schema_remap=schema_remap,
        scope_args=scope_args, clean_args=clean_args, table_args=table_args, role_args=role_args, jobs=jobs,
        dry_run=dry_run,
    )


def _print_restore_summary(
        cfg: Config, adapter: DbAdapter, backup_file: Path, target_db: str, plan: RestorePlan,
) -> None:
    console.print()
    console.print(Panel("[bold]RESTORE SUMMARY[/]", expand=False))
    console.print(f"  Engine      : [cyan]{cfg.db_type.value}[/]")
    console.print(f"  Source file : [bold]{backup_file.name}[/]")
    console.print(f"  Target DB   : [bold]{target_db}[/]")
    if adapter.supports_schemas:
        console.print(f"  Schemas     : {', '.join(plan.selected_schemas) or 'all'}")
        if plan.schema_remap:
            for src, dst in plan.schema_remap.items():
                console.print(f"  Remap       : [cyan]{src}[/] → [bold]{dst}[/]")
    if adapter.supports_toc:
        console.print(f"  Scope       : {plan.scope_args[0].lstrip('-') if plan.scope_args else 'full'}")
        console.print(f"  Drop first  : {'yes' if plan.clean_args else 'no'}")
        console.print(f"  Workers     : {plan.jobs}")
        console.print(f"  No-owner    : {'yes' if '--no-owner' in plan.role_args else 'no'}")
    console.print(f"  Dry run     : {plan.dry_run}")
    console.print()


def _run_restore(cfg: Config, o: RestoreOptions) -> None:
    """Restore a database from a dump file.

    Interactive by default. With ``interactive=False`` every prompt is replaced
    by an explicit option, so the command is safe to run from cron or CI.
    """
    if not o.interactive:
        run_restore_noninteractive(cfg, o)
        return

    adapter = get_adapter(cfg)

    if not cfg.password:
        _die("Password is required. Set the appropriate *_PASSWORD variable in .backup.")
    if not cfg.restore_root() or not Path(cfg.restore_root()).is_dir():
        _die(f"Backup directory not found: {cfg.restore_root()}")

    console.print(Panel(f"[bold cyan]{cfg.db_type.value.upper()} Restore Wizard[/]", expand=False))

    # Step 1 — Connection
    _step_connection(cfg, adapter)

    # Step 2 — BASE_DIR/<engine> is what `backup` writes; use it directly when present,
    # otherwise let the user pick a project/group folder that contains <engine>.
    engine_dir = _direct_engine_dir(cfg)
    if engine_dir is None:
        top_dir = _step_select_top_dir(cfg)
        engine_dir = _resolve_engine_dir(top_dir, cfg.db_type.value)
    console.print(f"  Engine dir : [dim]{engine_dir}[/]")

    # Step 3 — Select database folder
    db_dir, database = _step_select_database(engine_dir)

    # Step 4 — Select backup file from that folder only
    backup_file = _step_select_file(db_dir, database)
    picked = _is_increment(backup_file)
    single = o.increment_only or bool(
        picked and not (o.incremental_upto or o.incremental_chain) and _ask_alone(adapter)
    )
    chain: list[Path] = []
    if single:
        _check_single_increment(adapter, backup_file)
    else:
        backup_file = _increment_base(backup_file)
        upto = o.incremental_upto or (picked.name if picked else None)

        # Resolve the chain from the artifact on disk, before decryption copies the
        # base to a temporary directory away from its increments.
        if upto or o.incremental_chain:
            chain = _resolve_chain(backup_file, True, adapter, upto)
        else:
            chain = _ask_chain(backup_file, adapter)

    if is_encrypted(backup_file):
        console.print(f"  [cyan]Encrypted[/] artifact — decrypting with {cfg.encrypt_tool}…")
        backup_file = _decrypt_for_restore(backup_file, cfg)

    plan = _analyse_interactively(adapter, backup_file, database)

    # Step 7 — Target database
    target_db = _step_target_db(database, plan.dry_run, adapter, existing_only=single)
    _guard_binlog_target(adapter, [backup_file] if single else chain, database, target_db)
    _print_restore_summary(cfg, adapter, backup_file, target_db, plan)

    if plan.dry_run:
        if json_enabled():
            emit({
                "command": "restore", "status": "dry_run", "engine": cfg.db_type.value,
                "source_file": str(backup_file), "target_db": target_db, "executed": False,
            })
        else:
            console.print("[yellow]Dry run complete. No changes were made.[/]")
        return

    if not questionary.confirm("Proceed with restore? This may be destructive.", default=True).ask():
        console.print("[yellow]Aborted by user.[/]")
        sys.exit(EXIT_ABORTED)

    _perform_restore(
        cfg, adapter, backup_file, target_db, plan,
        extra_files=chain, interactive=True, safety_dump=o.safety_dump, increment_only=single,
    )


# ──────────────────────────────────────────────────────────────────────────────
#  Non-interactive restore
# ──────────────────────────────────────────────────────────────────────────────

_SCOPE_ARGS = {
    "full": [],
    "schema": ["--schema-only"],
    "data": ["--data-only"],
}


def _derive_plan(adapter: DbAdapter, backup_file: Path, o: RestoreOptions) -> RestorePlan:
    """Non-interactive plan: every engine-specific choice comes from the options and from the dump itself."""
    plan = RestorePlan()
    if adapter.supports_toc:
        plan.toc = _read_toc_quiet(adapter, backup_file)

        if adapter.supports_schemas:
            available = _parse_schemas_from_toc(plan.toc)
            plan.selected_schemas = list(o.schemas) if o.schemas else available
            if o.schemas:
                unknown = [s for s in plan.selected_schemas if available and s not in available]
                if unknown:
                    _die(f"Schema(s) not present in the dump: {', '.join(unknown)}")
                for s in plan.selected_schemas:
                    plan.schema_args += ["-n", s]

        if adapter.supports_roles and o.no_owner:
            plan.role_args = ["--no-owner", "--no-privileges"]
        elif adapter.supports_roles:
            missing = [r for r in _parse_owners_from_toc(plan.toc) if not adapter.role_exists(r)]
            if missing:
                console.print(
                    f"  [yellow]WARN:[/] {len(missing)} role(s) missing on target: "
                    f"{', '.join(missing)}"
                )
                console.print("        Pass --no-owner to skip ownership, or create them first.")

        plan.scope_args = _SCOPE_ARGS[o.scope]
        if o.clean and o.scope != "data":
            plan.clean_args = ["--clean", "--if-exists"]
    elif adapter.supports_schemas and o.schemas:
        plan.selected_schemas = list(o.schemas)
    return plan


def run_restore_noninteractive(cfg: Config, opts: RestoreOptions | None = None, **kwargs) -> None:
    """Restore without any prompt; every decision comes from the caller."""
    o = replace(opts or RestoreOptions(), **kwargs)
    adapter = get_adapter(cfg)

    if not cfg.password:
        _die("Password is required. Set the appropriate *_PASSWORD variable in .backup.")
    if not cfg.restore_root() or not Path(cfg.restore_root()).is_dir():
        _die(f"Backup directory not found: {cfg.restore_root()}")
    if o.scope not in _SCOPE_ARGS:
        _die(f"Invalid scope {o.scope!r}. Use one of: {', '.join(_SCOPE_ARGS)}.")
    if not o.database:
        _die("--db is required with --no-interactive (the database folder name).")

    console.print(Panel(
        f"[bold cyan]{cfg.db_type.value.upper()} Restore[/] [dim](non-interactive)[/]",
        expand=False,
    ))

    base = Path(cfg.restore_root()).resolve()
    if o.project:
        top_dir = (base / o.project).resolve()
        _validate_resolved_path(top_dir, base)
        if not top_dir.is_dir():
            _die(f"Project directory not found: {top_dir}")
        engine_dir = _resolve_engine_dir(top_dir, cfg.db_type.value)
    else:
        engine_dir = _direct_engine_dir(cfg)
        if engine_dir is None:
            _die(f"--project is required: no '{cfg.db_type.value}' folder directly under {base}.")
    db_dir = (engine_dir / o.database).resolve()
    _validate_resolved_path(db_dir, engine_dir)
    if not db_dir.is_dir():
        _die(f"Database directory not found: {db_dir}")

    backup_file = _resolve_backup_file(db_dir, o.database, o.file_name)
    picked = _is_increment(backup_file)
    target_db = o.target or o.database
    single = o.increment_only
    chain: list[Path] = []
    if single:
        _check_single_increment(adapter, backup_file)
        _guard_binlog_target(adapter, [backup_file], o.database, target_db)
    else:
        backup_file = _increment_base(backup_file)
        upto = o.incremental_upto or (picked.name if picked else None)
        # Resolve the chain from the artifact on disk: decryption copies the base to a
        # temporary directory, away from the increments that sit next to the original.
        chain = _resolve_chain(backup_file, o.incremental_chain or bool(upto), adapter, upto)
        _guard_binlog_target(adapter, chain, o.database, target_db)
    backup_file = _decrypt_for_restore(backup_file, cfg)

    plan = _derive_plan(adapter, backup_file, o)

    # ── Plan ────────────────────────────────────────────────────────
    console.print()
    console.print(Panel("[bold]RESTORE PLAN[/]", expand=False))
    console.print(f"  Engine      : [cyan]{cfg.db_type.value}[/]")
    console.print(f"  Source file : [bold]{backup_file.name}[/]  ({human_file_size(backup_file)})")
    console.print(f"  Target DB   : [bold]{target_db}[/]")
    if adapter.supports_schemas:
        console.print(f"  Schemas     : {', '.join(plan.selected_schemas) or 'all'}")
    if adapter.supports_toc:
        console.print(f"  Scope       : {o.scope}")
        console.print(f"  Drop first  : {'yes' if plan.clean_args else 'no'}")
        console.print(f"  No-owner    : {'yes' if o.no_owner else 'no'}")
    if single:
        console.print("  Mode        : [bold]single increment[/] — applied onto the existing database, nothing dropped")
        console.print(f"  Target DB   : {'exists' if _target_exists(adapter, target_db) else '[red]missing[/]'}")
    else:
        console.print(f"  Increments : {len(chain) if chain else 'none'}")
        console.print(f"  Drop target : {'yes' if _target_exists(adapter, target_db) else 'no (will be created)'}")
    console.print()

    if o.dry_run:
        console.print("[yellow]Dry run complete. No changes were made.[/]")
        return

    if not o.yes:
        if json_enabled():
            emit({
                "command": "restore", "status": "plan", "engine": cfg.db_type.value,
                "source_file": str(backup_file), "target_db": target_db, "executed": False,
                "reason": "no --yes given",
            })
        else:
            console.print(
                "[yellow]Not executed.[/] Non-interactive restore requires --yes to run "
                "(or --dry-run to only print this plan)."
            )
        return

    if single:
        _require_existing_target(adapter, target_db)
    else:
        _prepare_target_db(target_db, adapter, drop_existing=o.clean and o.scope != "data")

    _perform_restore(
        cfg, adapter, backup_file, target_db, plan,
        extra_files=chain, interactive=False, force=o.force, safety_dump=o.safety_dump, increment_only=single,
    )


def _resolve_chain(backup_file: Path, wanted: bool, adapter: DbAdapter, upto: str | None = None) -> list[Path]:
    """Incremental dumps to layer on top of *backup_file*, oldest first (stopping at *upto* when given)."""
    if not (wanted or upto):
        return []
    if not adapter.supports_incremental:
        _die(f"{adapter.__class__.__name__} has no incremental backups — dropping the flag.")
    from .backup import incremental_chain

    try:
        chain = incremental_chain(backup_file.parent, backup_file, adapter.incremental_kind, upto)
    except ValueError as exc:
        _die(str(exc))
    if not chain:
        console.print("  [dim]No incremental dumps newer than this base — restoring the base only.[/]")
    else:
        console.print(f"  [cyan]Chain:[/] {backup_file.name} + {len(chain)} increment(s)")
    return chain


_TOC_TABLE_RE = re.compile(r"^\d+;\s+\d+\s+\d+\s+TABLE\s+(\S+)\s+(\S+)\s+\S+\s*$", re.MULTILINE)


def _tables_in_toc(toc: str) -> list[tuple[str, str]]:
    """``(schema, table)`` for every TABLE entry in a ``pg_restore --list`` listing."""
    return [(m.group(1), m.group(2)) for m in _TOC_TABLE_RE.finditer(toc)]


def _guard_binlog_target(
    adapter: DbAdapter,
    chain: list[Path],
    source_db: str,
    target_db: str,
) -> None:
    """Binlog events carry their database name, so a MariaDB chain cannot be renamed."""
    if chain and adapter.incremental_kind == "binlog" and target_db != source_db:
        _die(
            f"MariaDB binlog increments replay into '{source_db}', not '{target_db}'. "
            f"Restore the chain to '{source_db}', or restore a full dump to rename."
        )


def _is_increment(backup_file: Path) -> Path | None:
    """The file itself when it is an increment artifact (``_inc.<ext>``), else None."""
    return backup_file if "_inc." in backup_file.name else None


def _ask_alone(adapter: DbAdapter) -> bool:
    """Interactive: an increment was picked — restore it alone, or its base plus the chain up to it?"""
    if not adapter.supports_incremental or adapter.incremental_kind == "differential":
        return False  # a differential is useless without its base
    return bool(questionary.select(
        "You picked an increment. How should it be restored?",
        choices=[
            questionary.Choice("Its base plus every increment up to it (point-in-time)", value=False),
            questionary.Choice("This increment alone, onto the existing database", value=True),
        ],
    ).ask())


def _ask_chain(backup_file: Path, adapter: DbAdapter) -> list[Path]:
    """Interactive: offer the increments of *backup_file*'s chain and return the ones to apply (may be empty)."""
    if not adapter.supports_incremental:
        return []
    from .backup import incremental_candidates

    candidates = incremental_candidates(backup_file.parent, backup_file)
    if not candidates:
        return []
    differential = adapter.incremental_kind == "differential"
    choices = [questionary.Choice(title="Base only (no increments)", value=None)]
    for i, inc in enumerate(candidates, 1):
        title = f"{'Apply' if differential else 'Up to'} {inc.name}"
        choices.append(questionary.Choice(
            title=f"{title}  (newest)" if i == len(candidates) else f"{title}  ({i} of {len(candidates)})",
            value=inc.name,
        ))
    answer = questionary.select(
        f"{len(candidates)} increment(s) follow {backup_file.name}. Restore to which point?",
        choices=choices, default=choices[-1],
    ).ask()
    if answer is None:
        return []
    return _resolve_chain(backup_file, True, adapter, answer)


def _increment_base(backup_file: Path) -> Path:
    """Swap an increment artifact for the base backup its chain needs."""
    if "_inc." not in backup_file.name:
        return backup_file
    from .backup import _load_incremental_state

    state = _load_incremental_state(backup_file.parent)
    base = state.get("base") if state else None
    if not base or not (backup_file.parent / base).is_file():
        _die(f"{backup_file.name} is an increment and its base backup is missing.")
    console.print(f"  [cyan]Increment selected[/] — restoring its base [bold]{base}[/] and the chain up to it")
    return backup_file.parent / base


def _target_exists(adapter: DbAdapter, target: str) -> bool:
    """db_exists() that never raises — used only for the plan summary."""
    try:
        return adapter.db_exists(target)
    except Exception:  # noqa: BLE001 — plan output must not abort the run
        return False


def _notify_finished(cfg: Config, backup_file: Path, target_db: str) -> None:
    """Send the success notification; delivery problems are warnings only."""
    errors = notify(
        status="success",
        command="restore",
        cfg=cfg,
        summary=f"{backup_file.name} → {target_db}",
        exit_code=EXIT_OK,
    )
    report_delivery_errors(errors, console)


def _decrypt_for_restore(backup_file: Path, cfg: Config) -> Path:
    """Return a working copy of an encrypted artifact, or the original path."""
    try:
        return decrypt_if_needed(backup_file, cfg)
    except CryptoError as exc:
        _die(str(exc))


def _read_toc_quiet(adapter: DbAdapter, backup_file: Path) -> str:
    """Read the dump TOC, dying with a clear message on failure."""
    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}", table_column=Column(min_width=44)),
        TimeElapsedColumn(),
        console=console,
    ) as p:
        t = p.add_task("[cyan]Reading table of contents…[/]", total=None)
        try:
            toc = adapter.read_toc(backup_file)
        except (subprocess.CalledProcessError, FileNotFoundError, OSError) as exc:
            fail_step(p, t, "TOC read failed", f"Failed to read dump TOC: {exc}")
        p.update(t, description="[green]✓ TOC loaded[/]", total=1, completed=1)
        return toc
