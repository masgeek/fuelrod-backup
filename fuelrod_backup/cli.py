"""Typer CLI entry point: `fuelrod-backup backup` and `fuelrod-backup restore`."""

from __future__ import annotations

import sys
from importlib.metadata import version as _pkg_version
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.panel import Panel

from .config import Config, DbType, load_all_configs, load_config
from .engine_select import load_config_choosing_engine as _choose_cfg
from .notify import EXIT_ABORTED, EXIT_FAILURE, EXIT_USAGE, EXIT_VERIFY_FAILED
from .output import emit, enable_json, error, json_enabled, register, warn

_VERSION = _pkg_version("fuelrod-backup")


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"fuelrod-backup {_VERSION}")
        raise typer.Exit()


app = typer.Typer(
    name="fuelrod-backup",
    help="Interactive database backup and restore tool (PostgreSQL, MariaDB, MSSQL).\n\n"
         "Aliases: fr-bkp, fbkp (commands) \u2022 bk = backup, rs = restore, ls = list.\n\n"
         "With no command (just `fr-bkp`) it runs `backup`; use --help to list the commands.",
    add_completion=False,
    invoke_without_command=True,
)

# `init` is a group: bare `init` runs the full wizard, `init incremental` a focused one.
init_app = typer.Typer(help="Create or update the .backup config file.", invoke_without_command=True)
app.add_typer(init_app, name="init")


def _force_utf8_output() -> None:
    """
    Make stdout/stderr UTF-8 tolerant before anything prints.

    Windows consoles still default to a legacy code page (cp1252), where Rich's
    box-drawing and status glyphs (✓, ✗, ─) raise UnicodeEncodeError mid-render.
    Reconfiguring to utf-8 with errors="replace" makes degraded output
    possible instead of a traceback.
    """
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(encoding="utf-8", errors="replace")
            except (ValueError, OSError):  # already-detached or non-reconfigurable stream
                pass


@app.callback()
def _main(
    ctx: typer.Context,
    version: Annotated[
        bool,
        typer.Option("--version", "-V", callback=_version_callback, is_eager=True, help="Show version and exit."),
    ] = False,
    as_json: Annotated[bool, _JSON_OPT] = False,
) -> None:
    _force_utf8_output()
    _enable_json(as_json)
    if ctx.invoked_subcommand is None:
        ctx.invoke(backup, as_json=as_json)  # bare `fuelrod-backup` / `fr-bkp` is the same as `backup`
console = register(Console())

# Reusable option definitions
_CONFIG_OPT = typer.Option("--config", "-c", help="Path to .backup or .env config file.", exists=True, dir_okay=False)
_DOCKER_OPT = typer.Option("--docker/--no-docker", help="Override USE_DOCKER from config (highest priority).")
_VERBOSE_OPT = typer.Option(
    "--verbose", "-v", count=True,
    help="Show every rclone command and file as it happens (-v), or rclone's debug output (-vv).",
)
_RCLONE_OPT = typer.Option("--rclone", help="Path to the rclone executable, e.g. D:/tools/rclone.exe (RCLONE_CMD).")
_DB_TYPE_OPT = typer.Option("--db-type", "-t", help="Database engine: postgres | mariadb | mssql.")
_JSON_OPT = typer.Option(
    "--json",
    help="Emit a machine-readable JSON document on stdout instead of human output.",
)


def _enable_json(as_json: bool) -> bool:
    """
    Switch the process into JSON output mode; returns whether it is active.

    Sticky by design: a global `--json` before the subcommand must not be undone
    by a subcommand that defaults to False, so this only ever turns the mode on.
    """
    if as_json:
        enable_json(True)
    return json_enabled()


def _apply_docker_override(cfg, use_docker: bool | None) -> None:
    """Apply --docker/--no-docker CLI flag if explicitly provided."""
    if use_docker is not None:
        cfg.use_docker = use_docker


def _fail(msg: str, code: int) -> None:
    """Report a fatal message on stderr and exit with the contract's code."""
    if json_enabled():
        error(msg)
    else:
        console.print(f"[bold red]ERROR:[/] {msg}")
    raise typer.Exit(code=code)


def _validate_db_type(db_type: str | None) -> None:
    if db_type is not None and db_type.lower() not in (e.value for e in DbType):
        _fail(f"Unknown --db-type '{db_type}'. Choose: postgres, mariadb, mssql", EXIT_USAGE)
        raise typer.Exit(code=1)


@app.command()
def backup(
        no_interactive: Annotated[
            bool,
            typer.Option("--no-interactive", "-n", help="Skip all wizard prompts; back up all databases."),
        ] = False,
        all_engines: Annotated[
            bool,
            typer.Option(
                "--all-engines", "-a",
                help="Backup every engine configured with PG_/MY_/MS_ prefixes in parallel (non-interactive).",
            ),
        ] = False,
        compress: Annotated[
            bool | None,
            typer.Option("--compress/--no-compress", help="Compress output with gzip."),
        ] = None,
        keep_days: Annotated[
            int | None,
            typer.Option("--keep-days", "-k", help="Delete backups older than N days (0 = keep forever)."),
        ] = None,
        encrypt: Annotated[
            bool | None,
            typer.Option(
                "--encrypt/--no-encrypt",
                help="Encrypt artifacts with age/gpg after compression (overrides ENCRYPT).",
            ),
        ] = None,
        databases: Annotated[
            list[str],
            typer.Option(
                "--db", "-d",
                help="Database(s) to back up (repeatable). Default: BACKUP_DATABASES, else all.",
            ),
        ] = [],
        schemas: Annotated[
            list[str],
            typer.Option("--schema", "-s", help="Schemas to back up (repeatable). Only applies to supported engines."),
        ] = [],
        replace_within: Annotated[
            str | None,
            typer.Option(
                "--replace-within",
                help="Interval such as 15m, 90s or 2h: replace this database's earlier full backups made less "
                     "than this long ago (default: BACKUP_REPLACE_WINDOW; 0 = off). Never touches incremental chains.",
            ),
        ] = None,
        replace: Annotated[
            bool | None,
            typer.Option(
                "--replace/--no-replace",
                help="Replace earlier full backups made within BACKUP_REPLACE_WINDOW (default 15m); overrides "
                     "BACKUP_REPLACE.",
            ),
        ] = None,
        exclude_db: Annotated[
            list[str],
            typer.Option(
                "--exclude-db", "-X",
                help="Database(s) to skip entirely (repeatable); added to BACKUP_EXCLUDE_DATABASES and also "
                     "removes the name from --db.",
            ),
        ] = [],
        incremental_db: Annotated[
            list[str],
            typer.Option(
                "--incremental-db", "-I",
                help="Use incremental backups for this database only (repeatable). Overrides "
                     "INCREMENTAL_DATABASES; every other database gets a full dump.",
            ),
        ] = [],
        incremental_schema: Annotated[
            list[str],
            typer.Option(
                "--incremental-schema",
                help="PostgreSQL: track only these schemas for increments (repeatable). Overrides "
                     "INCREMENTAL_SCHEMAS; tables in other schemas are captured by full backups only.",
            ),
        ] = [],
        dry_run: Annotated[
            bool,
            typer.Option(
                "--dry-run",
                help="Show what would happen to every database (full dump, increment, skipped, excluded, or an "
                     "earlier backup replaced by the replace window) and change nothing.",
            ),
        ] = False,
        use_docker: Annotated[bool | None, _DOCKER_OPT] = None,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Back up one or more databases (postgres | mariadb | mssql). Alias: bk.

    Use --all-engines to back up every engine whose PG_/MY_/MS_ credentials
    are configured, running all engines in parallel. --dry-run previews every
    configured engine (or only --db-type) without --all-engines.
    """
    from .backup import run_backup, run_parallel_backup

    _validate_db_type(db_type)
    _enable_json(as_json)
    if dry_run:
        _backup_dry_run(
            config_file, db_type, list(databases), exclude_db, incremental_db, incremental_schema,
            replace_within, replace, use_docker,
        )
        return
    if all_engines:
        configs = load_all_configs(config_file)
        for cfg in configs:
            _apply_docker_override(cfg, use_docker)
            _apply_incremental_dbs(cfg, incremental_db, incremental_schema)
            cfg.exclude_databases_cli = list(dict.fromkeys(exclude_db))
            _apply_replace_window(cfg, replace_within, replace)
        if encrypt is not None:
            for c in configs:
                c.encrypt = encrypt
        run_parallel_backup(
            configs,
            databases=list(databases) or None,
            schemas=list(schemas),

            compress=compress,
            keep_days=keep_days,
        )
        return

    cfg = _choose_cfg(config_file, db_type, interactive=not no_interactive and not as_json, loader=load_config)
    _apply_docker_override(cfg, use_docker)
    _apply_incremental_dbs(cfg, incremental_db, incremental_schema)
    cfg.exclude_databases_cli = list(dict.fromkeys(exclude_db))
    _apply_replace_window(cfg, replace_within, replace)
    if encrypt is not None:
        cfg.encrypt = encrypt
    run_backup(
        cfg,
        interactive=not no_interactive,
        databases=list(databases) or None,
        compress=compress,
        keep_days=keep_days,
        schemas=list(schemas),
    )


@app.command()
def restore(
        no_interactive: Annotated[
            bool,
            typer.Option(
                "--no-interactive", "-n",
                help="Skip all wizard prompts. Requires --db; needs --yes to execute.",
            ),
        ] = False,
        project: Annotated[
            str | None,
            typer.Option(
                "--project", "-p",
                help="Project/group folder under BASE_DIR (omit when BASE_DIR/<engine> exists).",
            ),
        ] = None,
        from_dir: Annotated[
            str | None,
            typer.Option(
                "--from-dir",
                help="Backup root to restore from: a folder or an rclone remote such as s3:bucket/db-backup. "
                     "Default: BASE_DIR, or a prompt when RESTORE_DIRS adds more roots.",
            ),
        ] = None,
        fetch_latest: Annotated[
            int,
            typer.Option(
                "--fetch-latest", min=0,
                help="From a remote root, download only the newest N backups of each database (0 = all).",
            ),
        ] = 3,
        keep_download: Annotated[
            bool,
            typer.Option("--keep-download", help="Keep backups downloaded from a remote root (default: delete)."),
        ] = False,
        databases: Annotated[
            list[str],
            typer.Option("--db", "-d", help="Database(s) to restore (repeatable)."),
        ] = [],
        file_name: Annotated[
            str | None,
            typer.Option("--file", "-f", help="Backup file name inside the database folder. Default: latest."),
        ] = None,
        target: Annotated[
            str | None,
            typer.Option("--target-db", help="Restore into this database name (default: same as --db)."),
        ] = None,
        scope: Annotated[
            str,
            typer.Option("--scope", help="full | schema | data (PostgreSQL only)."),
        ] = "full",
        clean: Annotated[
            bool,
            typer.Option("--clean/--no-clean", help="Drop existing objects before restoring."),
        ] = True,
        schemas: Annotated[
            list[str],
            typer.Option("--schema", help="Restore only this schema (repeatable)."),
        ] = [],
        no_owner: Annotated[
            bool,
            typer.Option("--no-owner", help="Restore with --no-owner --no-privileges (skip ownership)."),
        ] = False,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", help="Print the restore plan and exit without changing anything."),
        ] = False,
        yes: Annotated[
            bool,
            typer.Option("--yes", "-y", help="Execute without the final confirmation (non-interactive)."),
        ] = False,
        chain: Annotated[
            bool,
            typer.Option(
                "--incremental-chain",
                help="After restoring the chosen base dump, apply every newer _inc dump in order.",
            ),
        ] = False,
        force: Annotated[
            bool,
            typer.Option("--force", help="Restore even if the target database has active connections."),
        ] = False,
        safety_dump: Annotated[
            bool,
            typer.Option("--safety-dump", help="Dump the existing target database before overwriting it."),
        ] = False,
        all_engines: Annotated[
            bool,
            typer.Option(
                "--all-engines", "-a",
                help="Run the restore wizard for each engine configured with PG_/MY_/MS_ prefixes, one after another.",
            ),
        ] = False,
        use_docker: Annotated[bool | None, _DOCKER_OPT] = None,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Restore a database from a dump file (postgres | mariadb | mssql). Alias: rs.

    Interactive by default. With --no-interactive every prompt is replaced by
    an explicit option: --db is required (--project only for a project-folder layout),
    --file defaults to the
    latest backup, and --yes is required to actually execute (otherwise the
    plan is printed and nothing is changed).
    """
    from .restore import choose_restore_root, run_restore

    _validate_db_type(db_type)
    _enable_json(as_json)
    prompt_root = not no_interactive and not as_json
    source = from_dir or None

    def stage_remote(cfg_: Config) -> None:
        """A remote root is downloaded (newest backups only) into a temporary folder the wizard then reads."""
        from .config import looks_remote
        from .restore_source import stage_remote_root

        if cfg_.restore_dir and looks_remote(cfg_.restore_dir):
            cfg_.restore_dir = str(stage_remote_root(cfg_, fetch_latest, keep_download))

    if all_engines:
        configs = load_all_configs(config_file)
        if configs:
            source = choose_restore_root(configs[0], source, prompt_root) if (source or prompt_root) else None
            if source == configs[0].base_dir:
                source = None  # BASE_DIR picked: leave restore_dir empty for every engine
        for cfg in configs:
            _apply_docker_override(cfg, use_docker)
            if source:
                cfg.restore_dir = source
            stage_remote(cfg)
        if len(configs) > 1:
            console.print(
                f"[bold cyan]Restoring {len(configs)} engine(s):[/] "
                + ", ".join(c.db_type.value for c in configs)
            )
        for cfg in configs:
            if len(configs) > 1:
                console.print(f"\n[bold cyan]─── {cfg.db_type.value.upper()} ───[/]")
            run_restore(cfg, interactive=not no_interactive)
        return

    if not databases:
        if no_interactive:
            _fail("--db is required with --no-interactive.", EXIT_USAGE)
    elif len(databases) > 1 and not no_interactive:
        _fail("Interactive restore handles one database at a time.", EXIT_USAGE)

    picked: dict[str, str] = {}

    def load_with_root(path, db_type_override=None):
        """Load the config, then pick the restore root once (the engine prompt may reload the config)."""
        loaded = load_config(path, db_type_override=db_type_override)
        if "root" not in picked:
            picked["root"] = choose_restore_root(loaded, source, prompt_root)
        elif picked["root"] != loaded.base_dir:
            loaded.restore_dir = picked["root"]
        return loaded

    cfg = _choose_cfg(config_file, db_type, interactive=prompt_root, loader=load_with_root)
    _apply_docker_override(cfg, use_docker)
    stage_remote(cfg)

    if len(databases) > 1:
        # Multi-database automation: one target database per source.
        for db in databases:
            run_restore(
                cfg,
                interactive=False,
                project=project,
                database=db,
                file_name=file_name,
                target=target,
                scope=scope,
                clean=clean,
                schemas=list(schemas),
                no_owner=no_owner,
                dry_run=dry_run,
                yes=yes,
                incremental_chain=chain,
                force=force,
                safety_dump=safety_dump,
            )
        return

    run_restore(
        cfg,
        interactive=not no_interactive,
        project=project,
        database=databases[0] if databases else None,
        file_name=file_name,
        target=target,
        scope=scope,
        clean=clean,
        schemas=list(schemas),
        no_owner=no_owner,
        dry_run=dry_run,
        yes=yes,
        incremental_chain=chain,
        force=force,
        safety_dump=safety_dump,
    )


def _apply_replace_window(cfg, within: str | None, replace: bool | None) -> None:
    """--replace / --no-replace / --replace-within DURATION: how recent an earlier full backup must be to go."""
    from .config import DEFAULT_REPLACE_WINDOW, parse_duration

    try:
        if replace is False:
            cfg.replace_window = 0
        elif within is not None:
            cfg.replace_window = parse_duration(within)
        elif replace and not cfg.replace_window:
            cfg.replace_window = parse_duration(DEFAULT_REPLACE_WINDOW)
    except ValueError as exc:
        _fail(f"--replace-within: {exc}", EXIT_USAGE)


def _apply_incremental_dbs(cfg, names: list[str], schemas: list[str] | None = None) -> None:
    """--incremental-db NAME…: incremental for exactly those databases; --incremental-schema: only those schemas."""
    if names:
        cfg.incremental = True
        cfg.incremental_databases = list(dict.fromkeys(names))
    if schemas:
        cfg.incremental = True
        cfg.incremental_schemas = list(dict.fromkeys(schemas))
        cfg.incremental_schema_map = {}  # the flag applies to every database, whatever the config says per database


def _engine_cfgs(config_file: Path | None, db_type: str | None, use_docker: bool | None = None) -> list:
    """One config per configured engine, or just *db_type* when given. Never prompts."""
    if db_type is not None:
        cfgs = [load_config(config_file, db_type_override=db_type)]
    else:
        cfgs = load_all_configs(config_file)
    for c in cfgs:
        _apply_docker_override(c, use_docker)
    return cfgs


@app.command("purge")
def purge_cmd(
        engine: Annotated[
            list[str],
            typer.Option("--engine", "-e", help="Restrict to this engine (repeatable): postgres | mariadb | mssql."),
        ] = [],
        database: Annotated[
            list[str],
            typer.Option("--db", "-d", help="Restrict to this database folder (repeatable)."),
        ] = [],
        older_than: Annotated[
            int | None,
            typer.Option("--older-than", min=0, help="Delete backups older than N days."),
        ] = None,
        keep_last: Annotated[
            int | None,
            typer.Option("--keep-last", min=0, help="Keep the newest N backups of each database, delete the rest."),
        ] = None,
        everything: Annotated[
            bool,
            typer.Option("--all", help="Delete every backup in scope, including live incremental chains."),
        ] = False,
        include_incremental: Annotated[
            bool,
            typer.Option(
                "--include-incremental",
                help="Also purge databases that are backed up incrementally (they are skipped by default).",
            ),
        ] = False,
        dry_run: Annotated[bool, typer.Option("--dry-run", help="Show what would be deleted and exit.")] = False,
        yes: Annotated[bool, typer.Option("--yes", "-y", help="Do not ask for confirmation.")] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Delete local backups: by age, by count, or everything in scope (never touches the remote).

    Pick at least one of --older-than, --keep-last or --all. --older-than and --keep-last combine: a backup
    goes only if it is old enough AND outside the newest N. Databases that are backed up incrementally
    are skipped entirely (--include-incremental to purge them; then a live chain is kept unless --all).
    Backups that were never synced off-site are deleted too, so check `list` first.
    """
    from .backup import _active_chain_files
    from .fileutil import human_size, remove_empty_dirs
    from .lock import LockError, run_lock
    from .manifest import write_local
    from .purge import build_plan, collect, delete_plan, incremental_databases

    _enable_json(as_json)
    for name in engine:
        _validate_db_type(name)
    if older_than is None and keep_last is None and not everything:
        _fail("Say what to purge: --older-than DAYS, --keep-last N or --all.", EXIT_USAGE)
    if everything and (older_than is not None or keep_last is not None):
        _fail("--all cannot be combined with --older-than or --keep-last.", EXIT_USAGE)
    cfg = load_config(config_file)
    if not cfg.base_dir or not Path(cfg.base_dir).is_dir():
        _fail(f"Backup directory not found: {cfg.base_dir}", EXIT_FAILURE)
    base = Path(cfg.base_dir)

    skip: set[tuple[str, str]] = set()
    if not include_incremental:
        try:
            configs = load_all_configs(config_file)
        except SystemExit:
            configs = [cfg]
        skip = incremental_databases(base, configs or [cfg])
    entries = collect(cfg.base_dir, list(engine) or None, list(database) or None)
    plan = build_plan(
        entries, older_than_days=older_than, keep_last=keep_last, everything=everything,
        chain_files=_active_chain_files(base), skip_databases=skip,
    )
    skipped_names = [f"{eng}/{db}" for eng, db in sorted(plan.skipped)]
    summary = {
        "command": "purge", "base_dir": cfg.base_dir, "dry_run": dry_run,
        "files": len(plan.doomed), "bytes": plan.total_bytes, "protected": len(plan.protected),
        "skipped_incremental": skipped_names,
    }
    if skipped_names and not json_enabled():
        console.print(
            f"[dim]Skipping {len(skipped_names)} database(s) backed up incrementally: {', '.join(skipped_names)} "
            "(--include-incremental to purge them too).[/]"
        )
    if not plan.doomed:
        if json_enabled():
            emit({**summary, "status": "nothing-to-do"})
        else:
            console.print("[green]Nothing to purge.[/]")
        return

    if not json_enabled():
        from rich.table import Table

        table = Table(show_header=True, header_style="bold")
        for col in ("Engine", "Database", "File", "Size"):
            table.add_column(col, overflow="fold")
        for e in plan.doomed:
            table.add_row(e.engine, e.database, Path(e.file).name, human_size(e.size))
        console.print(table)
        kept = f"; {len(plan.protected)} kept as part of a live incremental chain." if plan.protected else "."
        console.print(f"[bold]{len(plan.doomed)} file(s), {human_size(plan.total_bytes)}[/] would be deleted{kept}")
        console.print("[yellow]Local files only; copies already pushed off-site are not touched.[/]")
    if dry_run:
        if json_enabled():
            emit({**summary, "status": "dry-run", "plan": [e.file for e in plan.doomed]})
        return
    if not yes:
        if json_enabled() or not sys.stdin.isatty():
            _fail("Purging deletes files for good: add --yes (or use --dry-run to preview).", EXIT_USAGE)
        from . import prompt as q

        if not q.confirm(f"Delete these {len(plan.doomed)} file(s) permanently?", default=False).ask():
            console.print("[yellow]Aborted — nothing was deleted.[/]")
            raise typer.Exit(code=EXIT_ABORTED)

    engines_involved = sorted({e.engine for e in plan.doomed})
    try:
        from contextlib import ExitStack

        with ExitStack() as stack:
            for name in engines_involved:
                stack.enter_context(run_lock(cfg.base_dir, name, "purge"))
            removed = delete_plan(plan, base, everything=everything)
    except LockError as exc:
        _fail(str(exc), EXIT_FAILURE)
    remove_empty_dirs(base)
    if cfg.manifest:
        try:
            write_local(base)
        except OSError as exc:
            warn(f"could not update manifest.json: {exc}")
    if json_enabled():
        emit({**summary, "status": "ok", "removed": len(removed)})
    else:
        console.print(f"[green]✓[/] Deleted {len(plan.doomed)} backup(s), {human_size(plan.total_bytes)} freed.")


@app.command("remotes")
def remotes_cmd(
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """List the rclone remotes on this host, their type, and which settings use them."""
    from .remotes import collect
    from .storage import rclone_available, rclone_bin

    _enable_json(as_json)
    cfg = load_config(config_file)
    remotes, source = collect(cfg, rclone_bin() if rclone_available() else None)
    if json_enabled():
        emit({"command": "remotes", "source": source, "count": len(remotes),
              "remotes": [r.to_dict() for r in remotes]})
        return
    if not remotes:
        console.print("[yellow]No rclone remotes configured. Run `rclone config` or `fuelrod-backup init sync`.[/]")
        return
    from rich.table import Table

    table = Table(show_header=True, header_style="bold", caption=f"source: {source}")
    for col in ("Remote", "Type", "Used by"):
        table.add_column(col, overflow="fold")
    for r in remotes:
        style = "red" if r.type == "missing" else None
        table.add_row(f"{r.name}:", r.type, ", ".join(r.used_by) or "—", style=style)
    console.print(table)
    if any(r.type == "missing" for r in remotes):
        console.print("[red]A setting points at a remote rclone does not know. Run `init sync` or `rclone config`.[/]")


@app.command("list")
def list_cmd(
        engine: Annotated[
            str | None,
            typer.Option("--engine", "-e", help="Restrict to one engine: postgres | mariadb | mssql."),
        ] = None,
        database: Annotated[
            str | None,
            typer.Option("--db", "-d", help="Restrict to one database folder."),
        ] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """List backups under BASE_DIR per engine and database (size, age, encrypted, incremental). Alias: ls."""
    from .catalog import list_backups
    from .fileutil import human_size

    _enable_json(as_json)
    _validate_db_type(engine)
    cfg = load_config(config_file)
    if not cfg.base_dir or not Path(cfg.base_dir).is_dir():
        _fail(f"Backup directory not found: {cfg.base_dir}", EXIT_FAILURE)
    entries = list_backups(cfg.base_dir, [engine] if engine else None, database)
    if json_enabled():
        emit({"command": "list", "base_dir": cfg.base_dir, "count": len(entries),
                     "backups": [e.to_dict() for e in entries]})
        return
    if not entries:
        console.print(f"[yellow]No backups found under {cfg.base_dir}.[/]")
        return
    import time

    from rich.table import Table

    table = Table(show_header=True, header_style="bold")
    for col in ("Engine", "Database", "File", "Size", "Age", "Flags"):
        table.add_column(col, overflow="fold")
    for e in entries:
        flags = ",".join(f for f, on in (("enc", e.encrypted), ("gz", e.compressed), ("inc", e.incremental)) if on)
        size = human_size(e.size)
        age = f"{(time.time() - e.mtime) / 86400:.1f}d"
        table.add_row(e.engine, e.database, Path(e.file).name, size, age, flags)
    console.print(table)
    console.print(f"  {len(entries)} backup(s)")


def _schedule_wizard(q, config_file: Path | None) -> list[dict]:
    """Ask what to schedule, for which engines and when. Returns one spec per job (see _schedule_entries)."""
    from . import schedule as sched

    installed = sched.list_jobs()
    if installed:
        console.print("[bold]Already scheduled:[/]")
        for j in installed:
            console.print(f"  {j.job + ('/' + j.engine if j.engine else ''):<18} {j.when}", soft_wrap=True)
        console.print()

    jobs = q.checkbox(
        "Which jobs do you want to schedule?",
        choices=[q.Choice(f"{name:<7} {sched.JOB_HELP[name]}", value=name) for name in sched.JOBS],
    ).ask() or []
    if not jobs:
        return []

    try:
        configured = list(dict.fromkeys(c.db_type.value for c in load_all_configs(config_file)))
    except SystemExit:
        configured = []
    try:
        cfg = load_config(config_file)
    except SystemExit:
        cfg = None
    monitoring = bool(cfg and cfg.cronitor_api_key)

    specs: list[dict] = []
    for job in jobs:
        console.print()
        console.rule(f"[bold cyan]{job}[/] — {sched.JOB_HELP[job]}")
        engines: list[str | None] = [None]
        if sched.per_engine(job) and configured:
            picked = configured
            if len(configured) > 1:
                picked = q.checkbox(
                    f"Which engines for the {job}? (one entry each)",
                    choices=[q.Choice(e, value=e, checked=True) for e in configured],
                ).ask() or []
            engines = picked or [None]
        cron = _ask_when(q, job)
        stagger = False
        if len(engines) > 1 and cron != sched.REBOOT:
            stagger = bool(q.confirm(
                f"Start the engines {sched.STAGGER_MINUTES} minutes apart instead of all at once?", default=True,
            ).ask())
        extra = (
            q.text(f"Extra options for the {job} (blank for none, e.g. --latest 5)", default="").ask() or ""
        ).strip()
        monitor = False
        if monitoring:
            monitor = bool(q.confirm(f"Monitor the {job} with Cronitor?", default=True).ask())
        specs.append({"job": job, "engines": engines, "cron": cron, "stagger": stagger,
                      "extra": [extra] if extra else [], "monitor": monitor})
    if not monitoring:
        console.print("\n[dim]Tip: set CRONITOR_API_KEY (init --section monitoring) to watch runs in Cronitor.[/]")
    return specs


def _ask_when(q, job: str) -> str | None:
    """Ask for a schedule in plain terms and return a cron expression (None = the job's default)."""
    from . import schedule as sched

    default = sched.default_cron(job)
    kind = q.select(
        f"When should the {job} run?",
        choices=[
            q.Choice(f"Default — {sched.describe(default)}", value="default"),
            q.Choice("Every day at a time", value="daily"),
            q.Choice("Every N hours", value="hours"),
            q.Choice("Every N minutes", value="minutes"),
            q.Choice("On certain weekdays", value="weekdays"),
            q.Choice("Once a month", value="monthly"),
            q.Choice("Custom cron expression or macro (@daily, @hourly, @reboot, ...)", value="custom"),
        ],
        default="default",
    ).ask()
    if kind in (None, "default"):
        return None
    if kind == "hours":
        hours = _ask_int(q, "Every how many hours?", 6, 1, 23)
        cron = sched.cron_every_hours(hours, _ask_int(q, "At which minute?", 0, 0, 59))
    elif kind == "minutes":
        cron = sched.cron_every_minutes(_ask_int(q, "Every how many minutes?", 15, 1, 59))
    elif kind == "daily":
        hour, minute = _ask_time(q, "At what time? (HH:MM, 24 h)", "02:00")
        cron = sched.cron_daily(hour, minute)
    elif kind == "weekdays":
        days = q.checkbox("On which days?", choices=[q.Choice(d, value=d) for d in sched.WEEKDAYS]).ask() or []
        if not days:
            return None
        hour, minute = _ask_time(q, "At what time? (HH:MM, 24 h)", "02:00")
        cron = sched.cron_weekdays(days, hour, minute)
    elif kind == "monthly":
        day = _ask_int(q, "On which day of the month? (1-28)", 1, 1, 28)
        hour, minute = _ask_time(q, "At what time? (HH:MM, 24 h)", "02:00")
        cron = sched.cron_monthly(day, hour, minute)
    else:
        cron = ""
        for _attempt in range(3):
            raw = q.text("Cron expression (5 fields) or macro", default="0 2 * * *").ask() or ""
            try:
                cron = sched.normalise_cron(raw)
                break
            except ValueError as exc:
                console.print(f"  [red]{exc}[/]")
        else:
            return None
    console.print(f"  [dim]-> {sched.describe(cron)}   ({cron})[/]")
    return cron


def _ask_int(q, label: str, default: int, low: int, high: int) -> int:
    for _attempt in range(3):
        raw = (q.text(label, default=str(default)).ask() or "").strip()
        if raw.isdigit() and low <= int(raw) <= high:
            return int(raw)
        console.print(f"  [red]Enter a number from {low} to {high}.[/]")
    return default


def _ask_time(q, label: str, default: str) -> tuple[int, int]:
    import re

    for _attempt in range(3):
        raw = (q.text(label, default=default).ask() or "").strip()
        m = re.fullmatch(r"(\d{1,2}):(\d{2})", raw)
        if m and int(m.group(1)) < 24 and int(m.group(2)) < 60:
            return int(m.group(1)), int(m.group(2))
        console.print("  [red]Use HH:MM, for example 02:30.[/]")
    hour, minute = default.split(":")
    return int(hour), int(minute)


def _schedule_entries(
    spec: dict, config_file: Path | None, log_file: str | None, monitor_key: str | None = None,
) -> list[tuple]:
    """Entries (engine, text, installer argv, log file) for one job spec; raises ValueError on bad input."""
    from . import cronitor
    from . import schedule as sched

    job, engines = spec["job"], spec["engines"]
    if monitor_key and len(engines) > 1:
        raise ValueError("--cronitor-key names one monitor, but this job has one entry per engine; use --cronitor")
    entries = []
    for index, engine in enumerate(engines):
        key = monitor_key or (cronitor.monitor_key(job, engine) if spec.get("monitor") else None)
        if key and not cronitor.valid_key(key):
            raise ValueError(f"invalid Cronitor monitor key {key!r} (letters, digits, '-', '_' and '.')")
        command = sched.build_command(
            job, None, str(config_file.resolve()) if config_file else None, list(spec.get("extra", [])),
            engine=engine, monitor_key=key,
        )
        cron = spec.get("cron")
        if cron is None:
            cron = sched.default_cron(job, index)
        elif spec.get("stagger"):
            cron = sched.shift_cron(sched.normalise_cron(cron), index * sched.STAGGER_MINUTES)
        log = sched.engine_log(log_file, engine) if (log_file and engine and len(engines) > 1) else log_file
        log = log or sched.default_log(job, engine)
        text, argv = sched.render(job, cron, command, log, engine=engine)
        entries.append((engine, text, argv, log))
    return entries


@app.command("schedule")
def schedule_cmd(
        job: Annotated[
            str,
            typer.Option("--job", "-j", help="What to schedule: backup, pull, push, quota, verify or doctor."),
        ] = "backup",
        cron: Annotated[
            str | None,
            typer.Option("--cron", help="Cron expression ('0 2 * * *') or macro (@daily, @hourly, @reboot, ...)."),
        ] = None,
        log_file: Annotated[
            str | None, typer.Option("--log", help="File the job appends its output to.")
        ] = None,
        extra: Annotated[
            list[str],
            typer.Option("--arg", "-a", help="Extra option for the job, e.g. --arg '--latest 5' (repeatable)."),
        ] = [],
        interactive: Annotated[
            bool,
            typer.Option("--interactive", "-i", help="Choose jobs, engines and times from a guided wizard."),
        ] = False,
        cronitor: Annotated[
            bool,
            typer.Option("--cronitor", help="Watch every entry with Cronitor (needs CRONITOR_API_KEY)."),
        ] = False,
        cronitor_key: Annotated[
            str | None,
            typer.Option("--cronitor-key", help="Cronitor monitor key for one entry (default: automatic per job)."),
        ] = None,
        apply: Annotated[bool, typer.Option("--apply", help="Install the job instead of only printing it.")] = False,
        list_jobs: Annotated[bool, typer.Option("--list", "-l", help="List the installed jobs.")] = False,
        remove: Annotated[bool, typer.Option("--remove", help="Remove the installed entries for --job.")] = False,
        db_type: Annotated[
            str | None,
            typer.Option("--db-type", "-t", help="Schedule only this engine (default: one per configured engine)."),
        ] = None,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Schedule backup, pull, push, quota, verify or doctor runs (cron / Windows Task Scheduler).

    Use --interactive for a guided setup (jobs, engines, frequency, extra options, Cronitor), or pass --job and
    --cron. backup, pull, verify and doctor get **one entry per database engine** (every engine in your config, or
    only --db-type), never one combined entry; the default start times of a job's entries are 10 minutes apart.
    push and quota get a single entry. The installed command uses the short name `fr-bkp`.

    --cronitor wraps each entry in `fr-bkp exec <key> -- ...`, which pings Cronitor on start, completion and failure.
    Each job has its own entry, so they are installed, listed (--list) and removed (--remove) independently.
    Prints the crontab line or schtasks command; --apply installs it.

    Example: fr-bkp schedule --job backup --cron "0 2 * * *" --cronitor --apply
    """
    import subprocess

    from . import schedule as sched

    if job not in sched.JOBS:
        _fail(f"Unknown job '{job}'. Choose from: {', '.join(sched.JOBS)}", EXIT_USAGE)
    if list_jobs:
        jobs = sched.list_jobs()
        if json_enabled():
            emit({"command": "schedule", "jobs": [j.__dict__ for j in jobs]})
        elif not jobs:
            console.print("[yellow]No fuelrod-backup jobs are scheduled.[/]")
        else:
            for j in jobs:
                label = f"{j.job}/{j.engine}" if j.engine else j.job
                console.print(f"  [bold]{label:<18}[/] {j.when}  [dim]{j.command}[/]", soft_wrap=True)
        return
    _validate_db_type(db_type)
    if remove:
        removed = sched.remove_job(job, db_type, every_engine=db_type is None)
        if not removed:
            _fail(f"No scheduled {job} job was found.", EXIT_FAILURE)
        console.print(f"[green]Removed {removed} scheduled {job} entr{'y' if removed == 1 else 'ies'}.[/]")
        return

    def engines_for(name: str) -> list[str | None]:
        if not sched.per_engine(name):
            return [None]
        if db_type:
            return [db_type]
        return list(dict.fromkeys(c.db_type.value for c in load_all_configs(config_file))) or [None]

    if interactive:
        from . import prompt as q

        specs = _schedule_wizard(q, config_file)
        if not specs:
            console.print("[yellow]Nothing selected.[/]")
            return
        keys: list[str | None] = [None] * len(specs)
    else:
        specs = [{"job": job, "engines": engines_for(job), "cron": cron, "stagger": False,
                  "extra": list(extra), "monitor": cronitor or bool(cronitor_key)}]
        keys = [cronitor_key]

    entries: list[tuple] = []
    try:
        for spec, key in zip(specs, keys, strict=True):
            entries += [(spec["job"], *e) for e in _schedule_entries(spec, config_file, log_file, key)]
    except ValueError as exc:
        _fail(str(exc), EXIT_USAGE)

    if any("exec" in e[2] for e in entries):
        try:
            if not load_config(config_file).cronitor_api_key:
                console.print("[yellow]Note:[/] CRONITOR_API_KEY is not set, so `exec` cannot ping Cronitor yet "
                              "(fr-bkp init --section monitoring).")
        except SystemExit:
            pass
    for name, engine, text, _argv, _log in entries:
        if len(entries) > 1:
            console.print(f"[bold]{name}{'/' + engine if engine else ''}[/]")
        console.print(text, markup=False, soft_wrap=True)

    if interactive:
        from . import prompt as q

        apply = bool(q.confirm(f"Install these {len(entries)} entr{'y' if len(entries) == 1 else 'ies'} now?",
                               default=True).ask())
    if not apply:
        console.print()
        console.print("Re-run with --apply to install it.")
        return
    try:
        for name, engine, text, argv, log in entries:
            Path(log).parent.mkdir(parents=True, exist_ok=True)
            if argv:
                subprocess.run(argv, check=True)  # noqa: S603
            else:
                sched.install_cron(name, text, engine)
        for spec in specs:
            if spec["engines"] != [None] and sched.remove_job(spec["job"], None):
                console.print(f"[dim]Replaced the old combined {spec['job']} entry with one entry per engine.[/]")
    except (subprocess.CalledProcessError, OSError) as exc:
        _fail(f"Could not install the schedule: {exc}", EXIT_FAILURE)
    console.print(f"[green]Scheduled {len(entries)} entr{'y' if len(entries) == 1 else 'ies'}.[/]")


@app.command("exec", context_settings={"allow_extra_args": True, "ignore_unknown_options": True})
def exec_cmd(
        ctx: typer.Context,
        monitor: Annotated[str, typer.Argument(help="Cronitor monitor key, e.g. fuelrod-backup-backup-postgres.")],
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Run an fr-bkp command and report it to Cronitor (start, then complete or fail with the exit code).

    Everything after `--` is the command: fr-bkp exec fuelrod-backup-backup-postgres -- backup --db-type postgres
    Needs CRONITOR_API_KEY (env or config). A Cronitor outage never changes the command's own result.
    """
    import subprocess
    import time

    from . import cronitor

    command = list(ctx.args)
    if not command:
        _fail("Nothing to run. Usage: fr-bkp exec <monitor-key> -- <command> [options]", EXIT_USAGE)
    if not cronitor.valid_key(monitor):
        _fail(f"Invalid Cronitor monitor key {monitor!r} (letters, digits, '-', '_' and '.').", EXIT_USAGE)
    cfg = load_config(config_file)
    api_key = cfg.cronitor_api_key
    if not api_key:
        error("CRONITOR_API_KEY is not set; running the command without monitoring.")

    def tell(state: str, **kw) -> None:
        if api_key:
            problem = cronitor.ping(api_key, monitor, state, base_url=cfg.cronitor_url, series=series, **kw)
            if problem:
                error(problem)

    series = cronitor.new_series()
    started = time.monotonic()
    tell("run")
    try:
        code = subprocess.run([sys.executable, "-m", "fuelrod_backup.cli", *command], check=False).returncode  # noqa: S603
    except OSError as exc:
        tell("fail", status_code=127, duration=time.monotonic() - started, message=str(exc))
        _fail(f"Could not run the command: {exc}", EXIT_FAILURE)
    took = time.monotonic() - started
    tell("complete" if code == 0 else "fail", status_code=code, duration=took,
         message=f"{' '.join(command[:3])} exited {code}")
    if code:
        raise typer.Exit(code=code)


@app.command("doctor")
def doctor(
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        skip_connection: Annotated[
            bool,
            typer.Option("--skip-connection", help="Skip the live database connection test."),
        ] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Run pre-flight checks and report everything that is not ready.

    Verifies the config file, credentials, BASE_DIR writability and free disk
    space, required external binaries (pg_dump, mariadb-dump, ...), Docker and
    the service state, the database connection, and rclone/n8n configuration.
    Exits non-zero if any check fails.
    """
    from .doctor import run_doctor

    _enable_json(as_json)
    _validate_db_type(db_type)
    cfgs = _engine_cfgs(config_file, db_type)
    if len(cfgs) == 1:
        code = run_doctor(cfgs[0], skip_connection=skip_connection)
    else:
        payloads: list = []
        code = 0
        for c in cfgs:
            code = run_doctor(c, skip_connection=skip_connection, collect=payloads if json_enabled() else None) or code
        if json_enabled():
            emit({"command": "doctor", "status": "fail" if code else "ok", "engines": payloads})
    if code:
        raise typer.Exit(code=code)


def _scan_databases(cfg, adapter, given: list[str]) -> list[str]:
    """
    Databases for `incremental check` / `incremental scan`: every database on the server (BACKUP_EXCLUDE_DATABASES
    still applies; BACKUP_DATABASES does not), or only those named with --db.
    """
    from .backup import _resolve_databases

    if given:
        names, problem = _resolve_databases(list(given), cfg, adapter)
        if problem:
            _fail(f"{cfg.db_type.value}: {problem}", EXIT_FAILURE)
        return names
    excluded = set(cfg.exclude_databases) | set(cfg.exclude_databases_cli)
    names = [d for d in adapter.list_databases() if d not in excluded]
    if not names:
        _fail(f"{cfg.db_type.value}: no databases found to scan.", EXIT_FAILURE)
    return names


@app.command("incremental-check", hidden=True, help="Alias of `incremental check`.")
def incremental_check_cmd(
        databases: Annotated[
            list[str],
            typer.Option("--db", "-d", help="Only these database(s) (repeatable). Default: every database."),
        ] = [],
        strict: Annotated[
            bool,
            typer.Option("--strict", help="Also exit non-zero when a database needs a full backup first."),
        ] = False,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Check whether databases are ready for incremental backups.

    Per engine it verifies the server prerequisites (PostgreSQL track_counts, MariaDB binary logging and
    mysqlbinlog, SQL Server differential support), then per database the state of the backup chain: whether a base
    exists, the chain is full, the base is still valid on the server, and what the next `backup` run will do
    (increment, skip, or a new full). Runs for every configured engine unless --db-type is given. Covers every
    database on the server, not only BACKUP_DATABASES; --db NAME narrows it.

    Exit 3 when a database selected for incremental backups is blocked (every run would be a full dump);
    with --strict also when it only needs a full backup first.
    """
    from .adapters import get_adapter
    from .incremental_check import BLOCKED, NEEDS_FULL, check_engine

    _enable_json(as_json)
    _validate_db_type(db_type)
    results: list[dict] = []
    for cfg in _engine_cfgs(config_file, db_type):
        adapter = get_adapter(cfg)
        if not cfg.password:
            _fail(f"{cfg.db_type.value}: password is not set; cannot reach the server.", EXIT_FAILURE)
        try:
            adapter.check_connection()
            names = _scan_databases(cfg, adapter, databases)
        except (typer.Exit, SystemExit):
            raise
        except Exception as exc:  # noqa: BLE001 — surface it as an operational failure, not a traceback
            _fail(f"{cfg.db_type.value}: cannot reach the server: {exc}", EXIT_FAILURE)
        results.append(check_engine(cfg, adapter, names))

    bad = {BLOCKED, NEEDS_FULL} if strict else {BLOCKED}
    failing = [(r["engine"], d["database"]) for r in results for d in r["databases"] if d["status"] in bad]
    if json_enabled():
        emit({"command": "incremental-check", "status": "fail" if failing else "ok", "engines": results})
    else:
        _print_incremental_check(results)
    if failing:
        raise typer.Exit(code=EXIT_VERIFY_FAILED)


def _confirm_schemas(candidates: list[dict]) -> None:
    """
    For every candidate PostgreSQL database with more than one schema, let the user tick the schemas to track.

    The big ones are ticked to start with. Ticking nothing leaves that database out; cancelling aborts everything.
    Edits the scan rows in place, so the planned config changes follow the choice.
    """
    from . import prompt as q
    from .incremental_scan import SKIPPED

    for entry in candidates:
        if entry.get("unit", "schema") != "schema" or len(entry["schemas"]) < 2:
            continue
        picked = q.checkbox(
            f"{entry['database']}: which schemas should increments track?",
            choices=[
                q.Choice(f"{s['schema']}  ({s['size']})", value=s["schema"], checked=s["candidate"])
                for s in entry["schemas"]
            ],
        ).ask()
        if picked is None:
            console.print("[yellow]Aborted: nothing was written.[/]")
            raise typer.Exit(code=EXIT_ABORTED)
        entry["candidate_schemas"] = list(picked)
        if not picked:
            entry["status"] = SKIPPED
            console.print(f"  [dim]{entry['database']}: no schema chosen, left out.[/]")


def _stdin_is_tty() -> bool:
    return sys.stdin.isatty()


@app.command("incremental-scan", hidden=True, help="Alias of `incremental scan`.")
def incremental_scan_cmd(
        databases: Annotated[
            list[str],
            typer.Option("--db", "-d", help="Only these database(s) (repeatable). Default: every database."),
        ] = [],
        min_size: Annotated[
            str | None,
            typer.Option("--min-size", help="Schemas at least this big are candidates, e.g. 400M or 2G "
                                           "(default: INCREMENTAL_MIN_SIZE, 400M)."),
        ] = None,
        apply: Annotated[
            bool,
            typer.Option("--apply", help="Switch incremental backups on for the verified candidates "
                                         "(config file: INCREMENTAL, INCREMENTAL_DATABASES, INCREMENTAL_DB_SCHEMAS)."),
        ] = False,
        yes: Annotated[bool, typer.Option("--yes", "-y", help="With --apply: do not ask for confirmation.")] = False,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Find what is big enough to deserve incremental backups, verify it, and optionally switch it on.

    PostgreSQL: sizes every user schema and marks those at or above --min-size (default 400M) as candidates.
    MariaDB and SQL Server: increments cover a whole database, so each database is sized and judged as a whole.
    Each candidate database is then verified: the server prerequisites hold (PostgreSQL track_counts, MariaDB
    binary logging and its reader, SQL Server differentials), nothing blocks incremental backups and, for PostgreSQL,
    the big schemas have tables with change counters. With --apply the verified candidates are written to the config
    file: INCREMENTAL=true, the database added to the engine's INCREMENTAL_DATABASES and, for PostgreSQL, its big
    schemas to INCREMENTAL_DB_SCHEMAS. Existing entries are kept. The first backup after that is a full dump.

    Exit 3 with --apply when there are candidates but none could be verified (nothing is written); 4 when the
    confirmation is declined. Without --yes, --apply needs a terminal.
    """
    from .adapters import get_adapter
    from .config import _find_config_file, _parse_env_file, user_config_dir
    from .incremental_scan import CANDIDATE, SKIPPED, UNVERIFIED, plan_changes, scan_engine
    from .quota import parse_size

    _enable_json(as_json)
    _validate_db_type(db_type)
    try:
        override = parse_size(min_size) if min_size else None
    except ValueError as exc:
        _fail(f"--min-size: {exc}", EXIT_USAGE)
    results: list[dict] = []
    for cfg in _engine_cfgs(config_file, db_type):
        adapter = get_adapter(cfg)
        if not adapter.supports_schema_sizes:
            continue
        if not cfg.password:
            _fail(f"{cfg.db_type.value}: password is not set; cannot reach the server.", EXIT_FAILURE)
        try:
            adapter.check_connection()
            names = _scan_databases(cfg, adapter, databases)
        except (typer.Exit, SystemExit):
            raise
        except Exception as exc:  # noqa: BLE001
            _fail(f"{cfg.db_type.value}: cannot reach the server: {exc}", EXIT_FAILURE)
        results.append(scan_engine(cfg, adapter, names, override or cfg.incremental_min_size))
    if not results:
        _fail("No configured engine can report schema sizes.", EXIT_USAGE)

    rows = [d for r in results for d in r["databases"]]
    for r in results:
        for d in r["databases"]:
            d["engine"] = r["engine"]  # the rows are edited in place by the schema questions
    picked = [d for d in rows if d["status"] == CANDIDATE]
    unverified = [d for d in rows if d["status"] == UNVERIFIED]
    target = (config_file or _find_config_file() or (user_config_dir() / ".backup")) if apply else None
    changes: dict[str, str] = {}
    written = False
    if not json_enabled():
        _print_incremental_scan(results)
    if apply and picked:
        if not target.is_file():
            _fail(f"No config file at {target}; run `fuelrod-backup init` first or pass --config.", EXIT_USAGE)
        if not yes and not json_enabled() and _stdin_is_tty():
            _confirm_schemas(picked)  # a database with several schemas: the user decides which are tracked
        current = _parse_env_file(target)
        changes = {
            k: v for k, v in plan_changes(results, current, _list_key_for).items() if current.get(k, "") != v
        }
    if apply and not json_enabled():
        for d in (r for r in rows if r["status"] in (UNVERIFIED, SKIPPED)):
            what = ", ".join(d["candidate_schemas"]) if d.get("unit", "schema") == "schema" else "whole database"
            why = "; ".join(d["problems"]) or "no schema chosen"
            console.print(f"[yellow]Not applied:[/] {d['engine']}/{d['database']} ({what}) — {why}")
    if not json_enabled():
        if changes:
            console.print(f"\n[bold]Changes for {target}:[/]")
            for key, value in changes.items():
                console.print(f"  {key}={value or '(removed)'}")
    if changes:
        if not yes:
            if json_enabled() or not _stdin_is_tty():
                _fail("--apply needs --yes when there is no terminal.", EXIT_USAGE)
            if not typer.confirm("Write these settings?", default=False):
                console.print("[yellow]Aborted: nothing was written.[/]")
                raise typer.Exit(code=EXIT_ABORTED)
        import shutil

        shutil.copy2(target, target.with_name(target.name + ".bak"))  # an unattended edit keeps the previous file
        _update_config_keys(
            target, {k: v for k, v in changes.items() if v},
            remove={k for k, v in changes.items() if not v},
        )
        written = True
    failed = apply and bool(unverified) and not picked
    if json_enabled():
        emit({
            "command": "incremental-scan", "status": "fail" if failed else "ok", "engines": results,
            "applied": written, "config": str(target) if target else None, "changes": changes,
        })
    else:
        if written:
            console.print(f"\n[green]✓ Config updated: {target}[/]  The next backup of these databases is a full dump.")
        elif apply and not picked and not unverified:
            console.print("\n[dim]Nothing to apply: no schema reaches the threshold.[/]")
        elif apply and picked:
            console.print("\n[dim]Already configured: the config file needs no changes.[/]")
        elif not apply and picked:
            console.print("\n[dim]Run again with --apply to switch these on.[/]")
    if failed:
        raise typer.Exit(code=EXIT_VERIFY_FAILED)


def _backup_dry_run(
    config_file, db_type, databases, exclude_db, incremental_db, incremental_schema,
    replace_within, replace, use_docker,
) -> None:
    """`backup --dry-run`: the plan for every configured engine (or just --db-type), nothing changed."""
    from .adapters import get_adapter
    from .backup_plan import plan_engine

    if db_type is None:  # the preview covers every configured engine unless --db-type narrows it
        configs = load_all_configs(config_file)
    else:
        configs = [_choose_cfg(config_file, db_type, interactive=False, loader=load_config)]
    results = []
    for cfg in configs:
        _apply_docker_override(cfg, use_docker)
        _apply_incremental_dbs(cfg, incremental_db, incremental_schema)
        cfg.exclude_databases_cli = list(dict.fromkeys(exclude_db))
        _apply_replace_window(cfg, replace_within, replace)
        try:
            results.append(plan_engine(cfg, get_adapter(cfg), databases or None))
        except Exception as exc:  # noqa: BLE001 — one unreachable engine must not hide the others
            first = str(exc).strip().splitlines()[0][:160] if str(exc).strip() else type(exc).__name__
            results.append({
                "engine": cfg.db_type.value, "replace_window": cfg.replace_window,
                "problem": f"could not plan the backup: {first}", "databases": [],
            })
    if json_enabled():
        emit({"command": "backup", "dry_run": True, "engines": results})
    else:
        _print_backup_plan(results)
    if all(r["problem"] and not r["databases"] for r in results):
        raise typer.Exit(code=EXIT_FAILURE)


def _print_backup_plan(results: list[dict]) -> None:
    from rich.table import Table

    from .backup import _human_interval as _interval_text
    from .backup_plan import EXCLUDED, FULL, INCREMENT, NOT_SELECTED, SKIP

    style = {FULL: "green", INCREMENT: "cyan", SKIP: "yellow", EXCLUDED: "dim", NOT_SELECTED: "dim"}
    for result in results:
        window = result["replace_window"]
        rule = f"replace window {_interval_text(window)}" if window else "replace window off"
        console.print(f"\n[bold]{result['engine']}[/]  [dim]({rule})[/]")
        if result.get("problem"):
            console.print(f"  [red]{result['problem']}[/]")
        if not result["databases"]:
            continue
        table = Table(show_header=True, header_style="bold")
        for column in ("Database", "Plan", "Why", "Replaces"):
            table.add_column(column)
        for d in result["databases"]:
            color = style.get(d["action"], "white")
            gone = [n for n in d["replaces"] if not n.startswith("manifest_")]
            table.add_row(d["database"], f"[{color}]{d['action']}[/]", d["detail"], "\n".join(gone) or "-")
        console.print(table)
        counts = {a: sum(1 for d in result["databases"] if d["action"] == a) for a in style}
        console.print(
            "  " + ", ".join(f"{n} {a}" for a, n in counts.items() if n) + "  [dim]— nothing was changed.[/]"
        )


def _print_incremental_scan(results: list[dict]) -> None:
    from rich.table import Table

    from .fileutil import human_size
    from .incremental_scan import BELOW, CANDIDATE, UNVERIFIED

    style = {CANDIDATE: "green", UNVERIFIED: "red", BELOW: "dim"}
    for result in results:
        console.print(
            f"\n[bold]{result['engine']}[/]  schemas of at least {human_size(result['min_size'])} are candidates"
        )
        for p in result["prerequisites"]:
            mark = "[green]✓[/]" if p["status"] == "ok" else "[red]✗[/]"
            console.print(f"  {mark} {p['message']}" + (f"  [dim]{p['hint']}[/]" if p["hint"] else ""))
        table = Table(show_header=True, header_style="bold")
        for column in ("Database", "Schema", "Size", "Incremental", "Verdict"):
            table.add_column(column)
        for d in result["databases"]:
            color = style.get(d["status"], "white")
            on = "[green]● applied[/]" if d.get("applied") else "[dim]○ not applied[/]"
            tracked = d.get("tracked_schemas") or []
            if not d["schemas"]:
                table.add_row(
                    d["database"], "-", "-", on, f"[{color}]{d['status']}[/]  {'; '.join(d['problems'])}",
                )
            for i, s in enumerate(d["schemas"]):
                verdict = ""
                if s["candidate"]:
                    verdict = f"[{color}]{d['status']}[/]" + (f"  {'; '.join(d['problems'])}" if d["problems"] else "")
                label = d["database"] if i == 0 else ""
                if d.get("unit") == "database":
                    name, mark = "(whole database)", on
                elif d.get("applied"):
                    name = s["schema"]
                    mark = "[green]● tracked[/]" if not tracked or s["schema"] in tracked else "[dim]○ not tracked[/]"
                else:
                    name, mark = s["schema"], on if i == 0 else ""
                table.add_row(label, name, s["size"], mark, verdict or "[dim]below threshold[/]")
        console.print(table)
        applied = [d["database"] for d in result["databases"] if d.get("applied")]
        console.print(
            f"  Incremental is already applied to {len(applied)} of {len(result['databases'])} database(s)"
            + (f": {', '.join(applied)}" if applied else "") + "."
        )


def _print_incremental_check(results: list[dict]) -> None:
    from rich.table import Table

    from .incremental_check import BLOCKED, DISABLED, EXCLUDED, NEEDS_FULL, READY

    style = {READY: "green", NEEDS_FULL: "yellow", BLOCKED: "red", EXCLUDED: "dim", DISABLED: "dim"}
    for result in results:
        console.print()
        console.rule(f"[bold cyan]{result['engine']}[/]")
        if not result["supported"]:
            console.print("  This engine does not support incremental backups.")
            continue
        if not result["enabled"]:
            console.print("  Incremental backups are off (INCREMENTAL=false); every run is a full dump.")
        for row in result["prerequisites"]:
            mark = "[green]✓[/]" if row["status"] == "ok" else "[red]✗[/]"
            console.print(f"  {mark} {row['message']}")
            if row["hint"]:
                console.print(f"      [dim]{row['hint']}[/]")
        if not result["databases"]:
            continue
        table = Table(show_header=True, header_style="bold")
        for col in ("Database", "Incremental", "Status", "Next run", "Detail"):
            table.add_column(col)
        for d in result["databases"]:
            color = style.get(d["status"], "white")
            mark = "[green]● applied[/]" if d["applied"] else "[dim]○ not applied[/]"
            table.add_row(d["database"], mark, f"[{color}]{d['status']}[/]", d["next_run"], d["detail"])
        console.print(table)
        applied = [d["database"] for d in result["databases"] if d["applied"]]
        scope = "from INCREMENTAL_DATABASES" if result["listed"] else "INCREMENTAL_DATABASES is empty: every database"
        console.print(
            f"  Incremental is applied to {len(applied)} of {len(result['databases'])} database(s)"
            + (f" ({scope}): {', '.join(applied)}" if applied else "") + "."
        )


@app.command("verify")
def verify(
        engine: Annotated[
            str | None,
            typer.Option("--engine", "-e", help="Restrict to one engine folder: postgres | mariadb | mssql."),
        ] = None,
        project: Annotated[
            str | None,
            typer.Option("--project", "-p", help="Restrict to one project folder under BASE_DIR."),
        ] = None,
        databases: Annotated[
            list[str],
            typer.Option("--db", "-d", help="Restrict to these database folders (repeatable)."),
        ] = [],
        latest: Annotated[
            bool,
            typer.Option("--latest", "-l", help="Verify only the newest backup per database."),
        ] = False,
        checksum: Annotated[
            bool,
            typer.Option("--checksum", "-k", help="Also compute a SHA-256 for each artifact."),
        ] = False,
        deep: Annotated[
            bool,
            typer.Option("--deep", help="Fully decompress/CRC every archive (slow on large trees)."),
        ] = False,
        parallel: Annotated[
            int | None,
            typer.Option("--parallel", "-j", help="Concurrent workers. Default: min(8, CPU count)."),
        ] = None,
        restore_test: Annotated[
            bool,
            typer.Option(
                "--restore-test",
                help="Restore the newest full backup per database into a throwaway database and sanity-check it.",
            ),
        ] = False,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Verify that backup files on disk are actually restorable.

    Checks each artifact under BASE_DIR: gzip/zip integrity, SQL headers,
    SQL Server backup headers, and — when pg_restore is available — the
    PostgreSQL table of contents. Exits non-zero if any artifact fails.
    """
    from .verify import run_verify

    _enable_json(as_json)
    _validate_db_type(db_type)
    if restore_test:
        from .restoretest import run_restore_test

        cfg = _choose_cfg(config_file, engine or db_type, interactive=not as_json, loader=load_config)
        code = run_restore_test(cfg, database=databases[0] if databases else None)
        if code:
            raise typer.Exit(code=code)
        return
    cfg = load_config(config_file, db_type_override=db_type)
    if engine:
        _validate_db_type(engine)
    code = run_verify(
        cfg,
        engine=engine,
        project=project,
        database=databases[0] if databases else None,
        latest_only=latest,
        checksum=checksum,
        deep=deep,
        parallel=parallel,
    )
    if code:
        raise typer.Exit(code=code)


@app.command("drop")
def drop(
        disconnect_only: Annotated[bool, typer.Option(
            "--disconnect-only",
            help="Terminate all connections to the database instead of dropping it.",
        )] = False,
        db: Annotated[str | None, typer.Option(
            "--db", "-d",
            help="Target database — skip the database prompt (used with --disconnect-only).",
        )] = None,
        use_docker: Annotated[bool | None, _DOCKER_OPT] = None,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Interactively drop a database or schema.

    Kills all active connections before dropping a database.
    Schema drop uses CASCADE (removes all objects inside the schema).
    Requires typing the name to confirm — operation is irreversible.

    Use --disconnect-only to terminate connections WITHOUT dropping anything.
    """
    from .drop import run_drop

    _enable_json(as_json)
    _validate_db_type(db_type)
    cfg = _choose_cfg(config_file, db_type, interactive=not as_json, loader=load_config)
    _apply_docker_override(cfg, use_docker)
    run_drop(cfg, disconnect_only=disconnect_only, db_name=db)


@app.command("create")
def create(
        as_json: Annotated[bool, _JSON_OPT] = False,
        use_docker: Annotated[bool | None, _DOCKER_OPT] = None,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Interactively create a database or schema.

    Creates a new database, or a new PostgreSQL schema inside
    an existing database. Name confirmation is required.
    """
    from .create import run_create

    _enable_json(as_json)
    _validate_db_type(db_type)
    cfg = _choose_cfg(config_file, db_type, interactive=not as_json, loader=load_config)
    _apply_docker_override(cfg, use_docker)
    run_create(cfg)


@app.command("test")
def test_connection(
        use_docker: Annotated[bool | None, _DOCKER_OPT] = None,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
) -> None:
    """Test the connection for every configured engine and print resolved settings.

    Use --db-type to test only one engine.
    """
    _validate_db_type(db_type)
    _enable_json(as_json)
    cfgs = _engine_cfgs(config_file, db_type, use_docker)

    results = [_test_one(c, use_docker, as_json) for c in cfgs]
    if as_json:
        import json
        print(json.dumps(results[0] if len(results) == 1 else {"engines": results}, indent=2))
    if not all(r["connection_successful"] for r in results):
        raise typer.Exit(code=1)


def _test_one(cfg, use_docker: bool | None, as_json: bool) -> dict:
    """Test one engine's connection; prints human output unless *as_json*. Returns the JSON payload."""
    from .adapters import get_adapter

    if not as_json:
        pass_hint = (
            f"{'*' * min(len(cfg.password), 6)}  ({len(cfg.password)} chars)"
            if cfg.password else "[red]NOT SET[/]"
        )
        source = str(cfg.config_source) if cfg.config_source else "[red]none found — using defaults only[/]"
        docker_override = " [yellow](CLI override)[/]" if use_docker is not None else ""

        console.print()
        console.rule(f"[bold cyan]{cfg.db_type.value}[/]")
        console.print("[bold]Resolved settings:[/]")
        console.print(f"  Config source : {source}")
        console.print(f"  DB type       : [cyan]{cfg.db_type.value}[/]")
        mode = f"[cyan]Docker[/] — service {cfg.service!r}" if cfg.use_docker else "Direct"
        console.print(f"  Mode          : {mode}{docker_override}")
        console.print(f"  Host          : {cfg.host}:{cfg.port}")
        console.print(f"  User          : {cfg.user}")
        console.print(f"  Password      : {pass_hint}")
        console.print(f"  Backup dir    : {cfg.backup_dir}")
        console.print(f"  Compress      : {cfg.compress}")
        console.print(f"  Retain        : {cfg.days_to_keep} days")
        console.print()

    payload = {
        "config_source": str(cfg.config_source) if cfg.config_source else None,
        "db_type": cfg.db_type.value,
        "mode": "docker" if cfg.use_docker else "direct",
        "host": f"{cfg.host}:{cfg.port}",
        "user": cfg.user,
        "password_set": bool(cfg.password),
        "backup_dir": str(cfg.backup_dir),
    }
    try:
        get_adapter(cfg).check_connection()
    except Exception as exc:  # noqa: BLE001 — any failure is a failed test, reported per engine
        if not as_json:
            console.print(f"[bold red]✗ Connection failed:[/] {exc}")
        return {**payload, "connection_successful": False, "error": str(exc)}
    if not as_json:
        console.print("[bold green]✓ Connection successful.[/]")
    return {**payload, "connection_successful": True}


@init_app.callback(invoke_without_command=True)
def init_config(
        ctx: typer.Context = None,
        output: Annotated[
            Path,
            typer.Option("--output", "-o", help="Path for the config file.", dir_okay=False),
        ] = None,
        section: Annotated[
            list[str],
            typer.Option(
                "--section", "-s",
                help="Configure only this group of settings (repeatable, or 'all'): "
                     "storage, backup, encryption, notifications, push, quota, pull, rclone, n8n.",
            ),
        ] = [],
        advanced: Annotated[
            bool,
            typer.Option("--advanced", help="Skip the connection wizard and pick which setting groups to review."),
        ] = False,
        list_settings: Annotated[
            bool,
            typer.Option("--list", "-l", help="List every setting with its current value, default and description."),
        ] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
) -> None:
    """Create or update a .backup config file interactively.

    The main wizard covers the connection and storage basics and then offers the advanced settings
    (retention, hooks, notifications, encryption, push/pull, quota, rclone, n8n). Re-running it only
    changes what you answer; every other line of the file is kept.

    Subcommands configure one feature: connection, storage, backup, incremental, databases, restore,
    encryption, notifications, push, pull, sync, quota, monitoring, n8n, rclone.
    """
    if ctx is not None and ctx.invoked_subcommand is not None:
        return
    from . import prompt as q
    from .config import _find_config_file, _parse_env_file, user_config_dir
    from .settings import SECTIONS

    if output is None:
        output = user_config_dir() / ".backup"
    output = output.resolve()
    updating = output.exists()

    _enable_json(as_json)
    if list_settings:
        _print_settings(output, as_json)
        return
    if section or advanced:
        names = None if not section else (list(SECTIONS) if "all" in section else list(dict.fromkeys(section)))
        unknown = [n for n in names or [] if n not in SECTIONS]
        if unknown:
            _fail(f"Unknown section(s): {', '.join(unknown)}. Choose from: {', '.join(SECTIONS)} or all.", EXIT_USAGE)
        _run_advanced(q, output, names)
        return
    if as_json:
        import json
        cfg = load_config(None)
        print(json.dumps({
            "output_file": str(output),
            "proposed_keys": {
                "DB_TYPE": cfg.db_type.value,
                "DB_USERNAME": cfg.user,
                "DB_HOST": cfg.host,
                "DB_PORT": str(cfg.port),
                "BASE_DIR": cfg.base_dir,
                "KEEP_DAYS": cfg.days_to_keep,
            }
        }, indent=2))
        return

    existing_source: Path | None = output if updating else _find_config_file()
    existing_cfg = load_config(existing_source) if existing_source else None
    existing_raw: dict[str, str] = (
        _parse_env_file(existing_source) if existing_source and existing_source.is_file() else {}
    )

    console.print()
    if updating:
        title = f"[bold cyan]fuelrod-backup — update config[/]\n[dim]{output}[/]"
    else:
        title = "[bold cyan]fuelrod-backup — init wizard[/]\nNo existing config found — creating a new one."
    console.print(Panel(title, expand=False))

    if existing_source and not updating:
        console.print(f"  [yellow]Note:[/] Pre-filling from auto-discovered config: [dim]{existing_source}[/]")

    console.print(f"\n  Config will be written to: [bold]{output}[/]\n")

    # ── Config mode ────────────────────────────────────────────────
    console.rule("[bold cyan]Config mode[/]")
    has_prefixed = any(
        k.startswith(("PG_", "MY_", "MS_")) for k in existing_raw
    )
    mode: str = q.select(
        "Configuration mode",
        choices=[
            q.Choice("Single-engine  (DB_TYPE + DB_* keys)", value="single"),
            q.Choice("Multi-engine   (PG_* / MY_* / MS_* keys, parallel backup)", value="multi"),
        ],
        default="multi" if has_prefixed else "single",
    ).ask()

    if mode == "multi":
        _init_multi_engine(q, output, updating, existing_raw)
    else:
        _init_single_engine(q, output, updating, existing_cfg, existing_raw)

    if output.is_file():
        _init_replace_window(q, output)
    if output.is_file() and q.confirm(
        "Configure an rclone remote to pull backups from?", default=False
    ).ask():
        _save_pull_source(q, output)
    if output.is_file() and q.confirm(
        "Configure an rclone remote to push backups to?", default=False
    ).ask():
        _save_remote_target(q, output, "PUSH")
    if output.is_file() and q.confirm(
        "Review the advanced settings now? (retention, hooks, notifications, encryption, quota, ...)", default=False,
    ).ask():
        _run_advanced(q, output, None)


# ──────────────────────────────────────────────────────────────────────────────
#  init helpers
# ──────────────────────────────────────────────────────────────────────────────

def _init_replace_window(q, output: Path) -> None:
    """Main wizard step: replace an earlier full backup made shortly before a new one (BACKUP_REPLACE[_WINDOW])."""
    from .config import _parse_env_file
    from .settings import BY_KEY

    current = _parse_env_file(output) if output.is_file() else {}
    on = current.get("BACKUP_REPLACE", "false").strip().lower() in ("true", "1", "yes", "on")
    console.print()
    console.rule("[bold cyan]Repeated backups[/]")
    if not q.confirm(
        "Replace a database's earlier full backup when a new one is made soon after it? (BACKUP_REPLACE)\n"
        "Never touches incremental chains.",
        default=on,
    ).ask():
        if "BACKUP_REPLACE" in current:
            _update_config_keys(output, {"BACKUP_REPLACE": "false"})
        return
    window = _ask_setting(q, BY_KEY["BACKUP_REPLACE_WINDOW"], current.get("BACKUP_REPLACE_WINDOW"))
    keys = {"BACKUP_REPLACE": "true"}
    if window:
        keys["BACKUP_REPLACE_WINDOW"] = window
    _update_config_keys(output, keys)
    shown = keys.get("BACKUP_REPLACE_WINDOW", "15m")
    console.print(f"  [green]✓[/] Replacing backups made within {shown} of each other")


def _init_generic_remote(q, output: Path, updating: bool, existing_raw: dict[str, str]) -> dict[str, str]:
    """Collect a generic rclone remote string."""
    console.print()
    console.rule("[bold cyan]Off-site Generic Remote[/]")
    ex_remote = existing_raw.get("REMOTE", "")
    remote = q.text(
        "rclone remote spec (REMOTE)\n"
        "Example: 'sftp:user@host:/path' or 'b2:bucket/folder' or '/mnt/backups'",
        default=ex_remote
    ).ask() or ex_remote
    return {"REMOTE": remote} if remote else {}


def _pick_databases(q, setting, current: str | None, db_lookup, title: str | None = None) -> str | None:
    """Choose databases from the live server when reachable, else type them; stored as a JSON list."""
    from .config import parse_db_list
    from .settings import format_db_list, normalise

    try:
        selected = parse_db_list(current or "")
    except ValueError:
        selected = []
    available = db_lookup() if db_lookup else None
    label = title or f"{setting.help} ({setting.key})"
    if available:
        # Keep names already in the config even if the server no longer lists them.
        names = available + [d for d in selected if d not in available]
        picked = q.checkbox(
            f"{title or setting.help}\n(none ticked = every database)",
            choices=[q.Choice(n, checked=n in selected) for n in names],
        ).ask()
        return None if picked is None else format_db_list(picked)
    console.print("  [dim]Could not list databases from the server — type names, comma separated.[/]")
    for _attempt in range(3):
        raw = q.text(label, default=format_db_list(selected)).ask()
        if raw is None:
            return None
        try:
            return normalise(setting, raw)
        except ValueError as exc:
            console.print(f"  [red]{exc}[/]")
    return None


def _ask_setting(q, setting, current: str | None, db_lookup=None) -> str | None:
    """Prompt for one setting. Returns the normalised value, or None to leave it untouched."""
    from .settings import normalise

    if setting.key == "DISABLED_ENGINES":
        from .config import parse_disabled_engines
        from .settings import format_db_list

        try:
            off = parse_disabled_engines(current or "")
        except ValueError:
            off = []
        picked = q.checkbox(
            "Which engines should be switched off?\n(settings stay in the file; none ticked = all enabled)",
            choices=[q.Choice(e.value, checked=e.value in off) for e in DbType],
        ).ask()
        return None if picked is None else format_db_list(picked)
    if setting.kind == "jsonlist":
        return _pick_databases(q, setting, current, db_lookup)

    from .settings import suggestion

    label = f"{setting.help} ({setting.key})"
    shown = current if current is not None else setting.default
    hint = suggestion(setting) if current is None else None
    if hint:  # nothing set yet: offer the value this machine suits as the default
        shown = hint[0]
        console.print(f"  [dim]Suggested for this machine: {hint[0]} — {hint[1]}.[/]")
    if setting.kind == "bool":
        is_on = shown.strip().lower() in ("true", "1", "yes", "on")
        return "true" if q.confirm(label, default=is_on).ask() else "false"
    if setting.kind == "choice":
        picked = q.select(
            label,
            choices=[q.Choice(c or "(none)", value=c) for c in setting.choices],
            default=shown if shown in setting.choices else setting.choices[0],
        ).ask()
        return picked if picked is not None else None
    if setting.kind == "secret":
        value = q.password(f"{label} [blank = keep current]").ask()
        return value or None
    for _attempt in range(3):
        raw = q.text(label, default=shown).ask()
        if raw is None:
            return None
        try:
            return normalise(setting, raw)
        except ValueError as exc:
            console.print(f"  [red]{exc}[/]")
    console.print("  [yellow]Too many invalid answers; keeping the current value.[/]")
    return None


def _run_advanced(
    q, output: Path, sections: list[str] | None,
    only_keys: set[str] | None = None, db_type: str | None = None, title: str | None = None,
) -> None:
    """Walk the advanced setting groups and merge the answers into the config file.

    *title* prints one heading instead of one per group (used by the focused `init <feature>` commands).
    """
    from . import settings as st
    from .config import _parse_env_file

    existing_raw = _parse_env_file(output) if output.is_file() else {}
    if sections is None:
        sections = q.checkbox(
            "Which settings do you want to review?",
            choices=[q.Choice(title=title, value=name) for name, title in st.SECTIONS.items()],
        ).ask() or []
        if not sections:
            console.print("[yellow]Nothing selected.[/]")
            return

    def db_lookup() -> list[str] | None:
        """Databases on the configured server, or None when it cannot be reached."""
        from .adapters import get_adapter

        try:
            cfg = load_config(output, db_type_override=db_type)
            adapter = get_adapter(cfg)
            adapter.check_connection()
            return adapter.list_databases()
        except Exception:  # noqa: BLE001 — unreachable server just means "type the names instead"
            return None

    values = dict(existing_raw)
    changes: dict[str, str] = {}
    removals: set[str] = set()
    if title:
        console.print()
        console.rule(f"[bold cyan]{title}[/]")
    for name in sections:
        if not title:
            console.print()
            console.rule(f"[bold cyan]{st.SECTIONS[name]}[/]")
        for setting in st.in_section(name):
            if only_keys is not None and setting.key not in only_keys:
                continue
            if not st.applies(setting, values):
                continue
            answer = _ask_setting(q, setting, values.get(setting.key), db_lookup)
            if answer is None:
                continue
            present = setting.key in existing_raw
            if answer == "":
                if present:
                    removals.add(setting.key)
                    changes.pop(setting.key, None)
                    values.pop(setting.key, None)
                continue
            if answer == existing_raw.get(setting.key) or (not present and answer == setting.default):
                values[setting.key] = answer
                changes.pop(setting.key, None)
                continue
            changes[setting.key] = answer
            values[setting.key] = answer
            removals.discard(setting.key)

    if not changes and not removals:
        console.print("\n[yellow]No changes.[/]")
        return
    console.print()
    for key, value in changes.items():
        shown = "***" if st.BY_KEY[key].kind == "secret" else value
        console.print(f"  [green]+[/] {key}={shown}")
    for key in sorted(removals):
        console.print(f"  [red]-[/] {key}")
    if not q.confirm(f"Save these changes to {output}?", default=True).ask():
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(EXIT_ABORTED)
    _write_config(output, [f"{k}={v}" for k, v in changes.items()], True, remove=removals)


def _print_settings(output: Path, as_json: bool) -> None:
    """`init --list`: every setting, where it is configured, its current value and its default."""
    from rich.table import Table

    from . import settings as st
    from .config import _parse_env_file

    raw = _parse_env_file(output) if output.is_file() else {}
    rows = []
    for s in st.SETTINGS:
        rows.append({
            "key": s.key, "group": s.group, "type": s.kind, "default": s.default,
            "value": "***" if s.kind == "secret" and s.key in raw else raw.get(s.key),
            "configure_with": f"init --section {s.group}" if s.advanced else f"{s.wizard}",
            "description": s.help,
        })
    if as_json:
        import json

        print(json.dumps({"config_file": str(output), "settings": rows}, indent=2))
        return
    table = Table(show_header=True, header_style="bold")
    for col in ("Key", "Group", "Current", "Default", "Set with", "Description"):
        table.add_column(col, overflow="fold")
    for r in rows:
        table.add_row(
            r["key"], r["group"], r["value"] if r["value"] is not None else "[dim](not set)[/]", r["default"] or "-",
            r["configure_with"], r["description"],
        )
    console.print(f"[dim]{output}[/]")
    console.print(table)


def _update_config_keys(output: Path, keys: dict[str, str], remove: set[str] | None = None) -> None:
    """
    Merge *keys* into the config file at *output* without touching anything else.

    Existing ``KEY=value`` lines (also ``export KEY=value``) are updated in place, new keys are
    appended, and every other line — comments, blank lines, keys this wizard does not manage —
    is kept exactly as it is. Keys named in *remove* are deleted.
    """
    remove = remove or set()
    new_lines: list[str] = []
    set_keys: set[str] = set()

    for line in output.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key = stripped.split("=", 1)[0].removeprefix("export ").strip()
            if key in remove:
                continue
            if key in keys:
                if key not in set_keys:  # a duplicated key keeps only its first line
                    new_lines.append(f"{key}={keys[key]}")
                    set_keys.add(key)
                continue
        new_lines.append(line)

    # Add new keys at the end
    missing = [key for key in keys if key not in set_keys]
    if missing:
        if new_lines and new_lines[-1].strip():
            new_lines.append("")
        new_lines.extend(f"{key}={keys[key]}" for key in missing)

    output.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
    try:
        output.chmod(0o600)
    except OSError:
        pass


def _init_s3_remote(q, output: Path, updating: bool, existing_raw: dict[str, str]) -> dict[str, str]:
    from . import rclone_config

    console.print()
    console.rule("[bold cyan]Off-site S3 Target[/]")

    ex_remote = existing_raw.get("S3_REMOTE", "s3-backup")
    remote_name = q.text("rclone remote name (S3_REMOTE)", default=ex_remote).ask() or ex_remote

    ex_bucket = existing_raw.get("S3_BUCKET", "")
    bucket = q.text("S3 bucket (S3_BUCKET)", default=ex_bucket).ask() or ex_bucket
    if not bucket:
        console.print("[yellow]Skipping S3 config (bucket required).[/]")
        return {}

    ex_prefix = existing_raw.get("S3_PREFIX", "")
    prefix = q.text("S3 key prefix (S3_PREFIX)", default=ex_prefix).ask() or ex_prefix

    ex_provider = existing_raw.get("S3_PROVIDER", "")
    provider_choice = q.select(
        "S3 provider",
        choices=[q.Choice(label, v) for label, v in rclone_config.S3_PROVIDERS],
        default=ex_provider or "",
    ).ask()
    provider_val = provider_choice.value if hasattr(provider_choice, "value") else provider_choice

    ex_region = existing_raw.get("S3_REGION", "")
    region = q.text("S3 region (S3_REGION)", default=ex_region).ask() or ex_region

    ex_endpoint = existing_raw.get("S3_ENDPOINT", "")
    endpoint = q.text("S3 endpoint (S3_ENDPOINT) [leave blank for AWS]", default=ex_endpoint).ask() or ex_endpoint

    console.print("\n  S3 credentials can be stored in rclone config or .backup file.")
    use_env_auth = q.confirm("Store keys in rclone config? (secrets will NOT be in .backup)", default=True).ask()

    ex_access = existing_raw.get("S3_ACCESS_KEY_ID", "")
    ex_secret = existing_raw.get("S3_SECRET_ACCESS_KEY", "")

    access_key = q.text("Access Key ID (S3_ACCESS_KEY_ID)", default=ex_access).ask() or ex_access
    secret_key = q.password("Secret Access Key (S3_SECRET_ACCESS_KEY)", default=ex_secret).ask() or ex_secret

    try:
        rclone_config.write_remote(
            remote_name,
            "s3",
            rclone_config.s3_options(access_key, secret_key, provider_val, region, endpoint, not use_env_auth)
        )
        console.print(f"[bold green]✓[/] rclone remote {remote_name} configured.")
    except Exception as exc:
        console.print(f"[bold red]✗[/] rclone config failed: {exc}")

    return {
        "S3_REMOTE": remote_name,
        "S3_BUCKET": bucket,
        "S3_PREFIX": prefix,
        "S3_PROVIDER": provider_val,
        "S3_REGION": region,
        "S3_ENDPOINT": endpoint,
        "S3_ACCESS_KEY_ID": access_key,
        "S3_SECRET_ACCESS_KEY": secret_key,
    }

def _write_config(output: Path, lines: list[str], updating: bool, remove: set[str] | None = None) -> None:
    """
    Save the wizard's *lines*. A new file is written in full. An existing file is merged instead:
    the wizard's keys are updated in place and everything it does not ask about (NOTIFY_*, RETENTION,
    PULL_REMOTE, PUSH_*, ENCRYPT_*, hooks, comments ...) is preserved. The previous file is kept as
    ``<name>.bak``. Keys in *remove* are deleted (for example an engine you just deselected).
    """
    import shutil

    output.parent.mkdir(parents=True, exist_ok=True)
    if output.is_file() and output.read_text(encoding="utf-8").strip():
        shutil.copy2(output, output.with_name(output.name + ".bak"))
        managed: dict[str, str] = {}
        for line in lines:
            stripped = line.strip()
            if stripped and not stripped.startswith("#") and "=" in stripped:
                key, value = stripped.split("=", 1)
                managed[key.strip()] = value
        _update_config_keys(output, managed, remove)
    else:
        output.write_text("\n".join(lines) + "\n", encoding="utf-8")
        try:
            output.chmod(0o600)
        except OSError:
            pass
    verb = "updated" if updating else "written"
    console.print(f"\n[bold green]✓[/] Config {verb}: [bold]{output}[/]")
    console.print("  [yellow]Note:[/] This file contains a plaintext password — keep it private.")
    console.print(f"\n  Verify with: [bold]fuelrod-backup test --config {output}[/]\n")


def _collect_engine_settings(q, engine: str, prefix: str, raw: dict[str, str]) -> dict[str, str]:
    """Interactively collect per-engine connection settings, returning a key→value dict."""
    if engine == "mariadb":
        def_user, def_port, def_service = "root", "3306", "mariadb"
    elif engine == "mssql":
        def_user, def_port, def_service = "sa", "1433", "mssql"
    else:
        def_user, def_port, def_service = "postgres", "5432", "postgres"

    def ex(short: str, default: str = "") -> str:
        return raw.get(prefix + short, default)

    console.print()
    console.rule(f"[bold cyan]{engine.upper()} connection mode[/]")
    use_docker: bool = q.select(
        f"How does the tool connect to {engine}?",
        choices=[
            q.Choice("Docker  (exec into a running container)", value=True),
            q.Choice("Direct  (host:port, no Docker)", value=False),
        ],
        default=ex("USE_DOCKER", "true").lower() in ("true", "1", "yes"),
    ).ask()

    if use_docker:
        service = q.text(f"Container name ({prefix}SERVICE)", default=ex("SERVICE", def_service)).ask() or def_service
        host = ex("HOST", "127.0.0.1")
        port = ex("PORT", def_port)
    else:
        service = ex("SERVICE", def_service)
        host = q.text(f"Host ({prefix}HOST)", default=ex("HOST", "127.0.0.1")).ask() or "127.0.0.1"
        port = q.text(f"Port ({prefix}PORT)", default=ex("PORT", def_port)).ask() or def_port

    console.print()
    console.rule(f"[bold cyan]{engine.upper()} credentials[/]")
    username = q.text(f"Username ({prefix}USERNAME)", default=ex("USERNAME", def_user)).ask() or def_user
    ex_pass = ex("PASSWORD", "")
    if ex_pass:
        change = q.confirm("Change password? (current is set)", default=False).ask()
        password = q.password(f"New password ({prefix}PASSWORD)").ask() or ex_pass if change else ex_pass
    else:
        password = q.password(f"Password ({prefix}PASSWORD)").ask() or ""

    console.print()
    console.rule(f"[bold cyan]{engine.upper()} advanced[/]")
    settings: dict[str, str] = {
        "USERNAME": username,
        "PASSWORD": password,
        "HOST": host,
        "PORT": port,
        "SERVICE": service,
        "USE_DOCKER": "true" if use_docker else "false",
    }

    if engine == "postgres":
        settings["DUMP_CMD"] = (
            q.text(f"pg_dump command ({prefix}DUMP_CMD)", default=ex("DUMP_CMD", "pg_dump")).ask()
            or "pg_dump"
        )
        settings["RESTORE_CMD"] = (
            q.text(f"pg_restore command ({prefix}RESTORE_CMD)", default=ex("RESTORE_CMD", "pg_restore")).ask()
            or "pg_restore"
        )
        settings["CMD"] = (
            q.text(f"psql command ({prefix}CMD)", default=ex("CMD", "psql")).ask()
            or "psql"
        )
    elif engine == "mariadb":
        settings["DUMP_CMD"] = (
            q.text(f"Dump command ({prefix}DUMP_CMD)", default=ex("DUMP_CMD", "mariadb-dump")).ask()
            or "mariadb-dump"
        )
        settings["CMD"] = (
            q.text(f"Client command ({prefix}CMD)", default=ex("CMD", "mysql")).ask()
            or "mysql"
        )
    elif engine == "mssql":
        settings["BACKUP_DIR"] = q.text(
            f"Backup dir inside container ({prefix}BACKUP_DIR)",
            default=ex("BACKUP_DIR", "/var/opt/mssql/backups"),
        ).ask() or "/var/opt/mssql/backups"

    return settings


def _init_multi_engine(q, output: Path, updating: bool, existing_raw: dict[str, str]) -> None:
    from .config import _ENGINE_PREFIXES

    engine_labels = {
        "postgres": "PostgreSQL",
        "mariadb":  "MariaDB / MySQL",
        "mssql":    "Microsoft SQL Server",
    }
    prefixes = dict(_ENGINE_PREFIXES)  # {engine: prefix}

    # Pre-select engines that already have prefixed keys in the file
    active = {e for e, p in prefixes.items() if any(k.startswith(p) for k in existing_raw)}

    console.print()
    console.rule("[bold cyan]Engines to configure[/]")
    default_active = active or {"postgres"}
    selected_engines: list[str] = q.checkbox(
        "Select engines (Space to toggle, Enter to confirm)",
        choices=[
            q.Choice(title=engine_labels[e], value=e, checked=(e in default_active))
            for e in prefixes
        ],
    ).ask() or []

    if not selected_engines:
        console.print("[yellow]No engines selected — aborted.[/]")
        raise typer.Exit(0)

    # Collect per-engine settings
    engine_settings: dict[str, dict[str, str]] = {}
    for engine in selected_engines:
        prefix = prefixes[engine]
        console.print(f"\n[bold cyan]━━━ {engine_labels[engine]} ({prefix}*) ━━━[/]")
        engine_settings[engine] = _collect_engine_settings(q, engine, prefix, existing_raw)

    # Shared settings
    console.print()
    console.rule("[bold cyan]Shared settings[/]")
    ex_base    = existing_raw.get("BASE_DIR",          str(output.parent / "db-backup"))
    ex_compress = existing_raw.get("COMPRESS_FILE",    "true")
    ex_keep    = existing_raw.get("KEEP_DAYS",         "7")
    ex_timeout = existing_raw.get("CONNECTION_TIMEOUT","30")

    base_dir = q.text(
        "Backup root directory (BASE_DIR)  [dim]/<engine> appended automatically[/]",
        default=ex_base,
    ).ask() or ex_base
    compress: bool = q.confirm(
        "Compress backups with gzip? (COMPRESS_FILE)",
        default=ex_compress.lower() in ("true", "1", "yes"),
    ).ask()
    keep_days_str = q.text("Retain backups for N days — 0 = keep forever (KEEP_DAYS)", default=ex_keep).ask() or ex_keep
    try:
        keep_days = max(0, int(keep_days_str))
    except ValueError:
        keep_days = 7
    timeout_str = q.text("Connection timeout in seconds (CONNECTION_TIMEOUT)", default=ex_timeout).ask() or ex_timeout
    try:
        conn_timeout = max(1, int(timeout_str))
    except ValueError:
        conn_timeout = 30

    # Summary
    console.print()
    console.print(Panel("[bold]Config summary — multi-engine[/]", expand=False))
    console.print(f"  Output file : [bold]{output}[/]")
    console.print(f"  Engines     : [cyan]{', '.join(selected_engines)}[/]")
    console.print(f"  Backup dir  : {base_dir}/<engine>/")
    console.print(f"  Compress    : {compress}")
    console.print(f"  Retain      : {keep_days} days")
    console.print(f"  Timeout     : {conn_timeout}s")
    for engine, settings in engine_settings.items():
        mode_str = (
            f"Docker — {settings['SERVICE']}"
            if settings["USE_DOCKER"] == "true"
            else f"Direct — {settings['HOST']}:{settings['PORT']}"
        )
        pass_display = "(set)" if settings["PASSWORD"] else "[red]NOT SET[/]"
        console.print(f"  [{engine}] {mode_str}  user={settings['USERNAME']}  pass={pass_display}")
    console.print()

    action = "Update" if updating else "Write"
    if not q.confirm(f"{action} config file?", default=True).ask():
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(0)

    # Build file
    engine_comment = {
        "postgres": "PostgreSQL (PG_*)",
        "mariadb":  "MariaDB / MySQL (MY_*)",
        "mssql":    "MSSQL (MS_*)",
    }
    lines: list[str] = [
        "# fuelrod-backup configuration — multi-engine mode",
        f"# {'Updated' if updating else 'Generated'} by: fuelrod-backup init",
        "#",
        "# Run: fuelrod-backup backup --all-engines",
        "",
        "# ── Shared ──────────────────────────────────────────────────────",
        f"BASE_DIR={base_dir}",
        f"COMPRESS_FILE={'true' if compress else 'false'}",
        f"KEEP_DAYS={keep_days}",
        f"CONNECTION_TIMEOUT={conn_timeout}",
        "",
    ]

    for engine in selected_engines:
        prefix = prefixes[engine]
        settings = engine_settings[engine]
        lines += [f"# ── {engine_comment[engine]} ──────────────────────────────────────"]
        for short, val in settings.items():
            lines.append(f"{prefix}{short}={val}")
        lines.append("")

    # Off-site sync
    if q.confirm("\nConfigure an off-site sync remote now?", default=False).ask():
        remote_type = q.select(
            "Remote configuration type",
            choices=[
                q.Choice("Guided S3 Setup", value="s3"),
                q.Choice("Generic rclone remote", value="generic"),
            ],
            default="s3",
        ).ask()

        if remote_type == "s3":
            s3_keys = _init_s3_remote(q, output, updating, existing_raw)
            for k, v in s3_keys.items():
                lines.append(f"{k}={v}")
            if s3_keys:
                lines.append("")
        else:
            gen_keys = _init_generic_remote(q, output, updating, existing_raw)
            for k, v in gen_keys.items():
                lines.append(f"{k}={v}")
            if gen_keys:
                lines.append("")

    # An engine that was configured before but is no longer selected must really go away,
    # otherwise --all-engines would still pick up its PG_/MY_/MS_ credentials.
    dropped = {
        f"{prefixes[engine]}{short}"
        for engine in prefixes
        if engine not in selected_engines
        for short in ("USERNAME", "PASSWORD", "HOST", "PORT", "SERVICE", "USE_DOCKER")
        if f"{prefixes[engine]}{short}" in existing_raw
    }
    _write_config(output, lines, updating, remove=dropped)


def _init_single_engine(q, output: Path, updating: bool, existing_cfg, existing_raw: dict[str, str]) -> None:
    # ── Engine ─────────────────────────────────────────────────────
    console.rule("[bold cyan]Database engine[/]")
    existing_db_type = existing_cfg.db_type.value if existing_cfg else "postgres"
    db_type: str = q.select(
        "Database engine",
        choices=[
            q.Choice("PostgreSQL", value="postgres"),
            q.Choice("MariaDB / MySQL", value="mariadb"),
            q.Choice("Microsoft SQL Server", value="mssql"),
        ],
        default=existing_db_type,
    ).ask()

    if db_type == "mariadb":
        _def_user, _def_port, _def_service = "root", "3306", "mariadb"
        _def_dump_cmd, _def_client_cmd = "mariadb-dump", "mysql"
    elif db_type == "mssql":
        _def_user, _def_port, _def_service = "sa", "1433", "mssql"
        _def_dump_cmd, _def_client_cmd = "", ""
    else:
        _def_user, _def_port, _def_service = "postgres", "5432", "postgres"
        _def_dump_cmd, _def_client_cmd = "pg_dump", "psql"

    ex = existing_cfg
    ex_use_docker = ex.use_docker if ex else True
    ex_service    = ex.service    if ex else _def_service
    ex_host       = ex.host       if ex else "127.0.0.1"
    ex_port       = str(ex.port)  if ex else _def_port
    ex_user       = ex.user       if ex else _def_user
    ex_pass       = ex.password   if ex else ""
    ex_base_dir   = ex.base_dir   if ex else str(output.parent / "db-backup")
    ex_compress   = ex.compress   if ex else True
    ex_keep_days  = ex.days_to_keep if ex else 7
    ex_timeout    = ex.connection_timeout if ex else 30
    ex_pg_dump    = ex.pg_dump_cmd    if ex else "pg_dump"
    ex_pg_restore = ex.pg_restore_cmd if ex else "pg_restore"
    ex_mysql_dump = ex.mysql_dump_cmd if ex else _def_dump_cmd if db_type == "mariadb" else "mariadb-dump"
    ex_mysql_cmd  = ex.mysql_cmd      if ex else _def_client_cmd if db_type == "mariadb" else "mysql"
    ex_mssql_dir  = ex.mssql_backup_dir if ex else "/var/opt/mssql/backups"

    # ── Connection mode ────────────────────────────────────────────
    console.print()
    console.rule("[bold cyan]Connection mode[/]")
    use_docker: bool = q.select(
        "How does the tool connect to the database?",
        choices=[
            q.Choice("Docker  (exec into a running container)", value=True),
            q.Choice("Direct  (host:port, no Docker)", value=False),
        ],
        default=ex_use_docker,
    ).ask()

    if use_docker:
        service = q.text("Container name (SERVICE)", default=ex_service).ask() or ex_service
        host, port = ex_host, ex_port
    else:
        service = ex_service
        host = q.text("Host (DB_HOST)", default=ex_host).ask() or ex_host
        port = q.text("Port (DB_PORT)", default=ex_port).ask() or ex_port

    # ── Credentials ────────────────────────────────────────────────
    console.print()
    console.rule("[bold cyan]Credentials[/]")
    username = q.text("Username (DB_USERNAME)", default=ex_user).ask() or ex_user
    if updating and ex_pass:
        change_pass = q.confirm("Change password? (current password is set)", default=False).ask()
        password = q.password("New password (DB_PASSWORD)").ask() or ex_pass if change_pass else ex_pass
    else:
        password = q.password("Password (DB_PASSWORD)").ask() or ex_pass

    # ── Backup storage ─────────────────────────────────────────────
    console.print()
    console.rule("[bold cyan]Backup storage[/]")
    base_dir = q.text(
        "Backup root directory (BASE_DIR)  [dim]/<db_type> appended automatically[/]",
        default=ex_base_dir,
    ).ask() or ex_base_dir

    compress: bool = q.confirm("Compress backups with gzip? (COMPRESS_FILE)", default=ex_compress).ask()

    keep_days_str = q.text(
        "Retain backups for N days — 0 = keep forever (KEEP_DAYS)",
        default=str(ex_keep_days),
    ).ask() or str(ex_keep_days)
    try:
        keep_days = max(0, int(keep_days_str))
    except ValueError:
        keep_days = ex_keep_days

    # ── Advanced ───────────────────────────────────────────────────
    console.print()
    console.rule("[bold cyan]Advanced[/]")
    timeout_str = q.text(
        "Connection timeout in seconds (CONNECTION_TIMEOUT)",
        default=str(ex_timeout),
    ).ask() or str(ex_timeout)
    try:
        conn_timeout = max(1, int(timeout_str))
    except ValueError:
        conn_timeout = ex_timeout

    if db_type == "postgres":
        pg_dump_cmd    = q.text("pg_dump command (PG_DUMP_CMD)",       default=ex_pg_dump).ask()    or ex_pg_dump
        pg_restore_cmd = q.text("pg_restore command (PG_RESTORE_CMD)", default=ex_pg_restore).ask() or ex_pg_restore
    elif db_type == "mariadb":
        mysql_dump_cmd = q.text("Dump command (MYSQL_DUMP_CMD)",   default=ex_mysql_dump).ask() or ex_mysql_dump
        mysql_cmd      = q.text("Client command (MYSQL_CMD)",       default=ex_mysql_cmd).ask()  or ex_mysql_cmd
    else:
        mssql_backup_dir = q.text(
            "Backup directory inside container (MSSQL_BACKUP_DIR)",
            default=ex_mssql_dir,
        ).ask() or ex_mssql_dir

    # ── Summary ────────────────────────────────────────────────────
    console.print()
    console.print(Panel("[bold]Config summary[/]", expand=False))
    console.print(f"  Output file   : [bold]{output}[/]")
    console.print(f"  Engine        : [cyan]{db_type}[/]")
    console.print(f"  Mode          : {'Docker — ' + service if use_docker else f'Direct — {host}:{port}'}")
    console.print(f"  User          : {username}")
    console.print(f"  Password      : {'(set)' if password else '[red]NOT SET[/]'}")
    console.print(f"  Backup dir    : {base_dir}/{db_type}/")
    console.print(f"  Compress      : {compress}")
    console.print(f"  Retain        : {keep_days} days")
    console.print(f"  Timeout       : {conn_timeout}s")
    console.print()

    action = "Update" if updating else "Write"
    if not q.confirm(f"{action} config file?", default=True).ask():
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(0)

    lines: list[str] = [
        "# fuelrod-backup configuration",
        f"# {'Updated' if updating else 'Generated'} by: fuelrod-backup init",
        "#",
        "# Place this file in the directory you run fuelrod-backup from,",
        "# or pass it explicitly with: fuelrod-backup --config /path/to/.backup",
        "",
        f"DB_TYPE={db_type}",
        "",
        "# ── Connection ──────────────────────────────────────────────────",
        f"DB_USERNAME={username}",
        f"DB_PASSWORD={password}",
        f"DB_HOST={host}",
        f"DB_PORT={port}",
        "",
        "# ── Docker ──────────────────────────────────────────────────────",
        f"USE_DOCKER={'true' if use_docker else 'false'}",
        f"SERVICE={service}",
        "",
        "# ── Backup storage ──────────────────────────────────────────────",
        f"BASE_DIR={base_dir}",
        f"COMPRESS_FILE={'true' if compress else 'false'}",
        f"KEEP_DAYS={keep_days}",
        "",
        "# ── Timeouts ────────────────────────────────────────────────────",
        f"CONNECTION_TIMEOUT={conn_timeout}",
        "",
    ]

    if db_type == "postgres":
        lines += [
            "# ── PostgreSQL binaries (on PATH or inside container) ───────────",
            f"PG_DUMP_CMD={pg_dump_cmd}",
            f"PG_RESTORE_CMD={pg_restore_cmd}",
            "",
        ]
    elif db_type == "mariadb":
        lines += [
            "# ── MariaDB / MySQL binaries ────────────────────────────────────",
            f"MYSQL_DUMP_CMD={mysql_dump_cmd}",
            f"MYSQL_CMD={mysql_cmd}",
            "",
        ]
    else:
        lines += [
            "# ── MSSQL ───────────────────────────────────────────────────────",
            f"MSSQL_BACKUP_DIR={mssql_backup_dir}",
            "",
        ]

    # Off-site sync
    if q.confirm("\nConfigure an off-site sync remote now?", default=False).ask():
        remote_type = q.select(
            "Remote configuration type",
            choices=[
                q.Choice("Guided S3 Setup", value="s3"),
                q.Choice("Generic rclone remote", value="generic"),
            ],
            default="s3",
        ).ask()

        if remote_type == "s3":
            s3_keys = _init_s3_remote(q, output, updating, existing_raw)
            for k, v in s3_keys.items():
                lines.append(f"{k}={v}")
            if s3_keys:
                lines.append("")
        else:
            gen_keys = _init_generic_remote(q, output, updating, existing_raw)
            for k, v in gen_keys.items():
                lines.append(f"{k}={v}")
            if gen_keys:
                lines.append("")

    _write_config(output, lines, updating)


def _list_key_for(engine: str, base_key: str, raw: dict[str, str]) -> str:
    """The config key that holds *engine*'s list: PG_/MY_/MS_ form when it has its own keys, else the plain one."""
    from .config import _ENGINE_PREFIXES, DbType, engine_list_key

    prefix = _ENGINE_PREFIXES[DbType(engine)]
    file_engine = (raw.get("DB_TYPE") or "postgres").strip().lower()
    has_own_keys = any(k.startswith(prefix) for k in raw)
    return engine_list_key(base_key, engine) if (has_own_keys or engine != file_engine) else base_key


def _configure_engine_lists(q, output: Path, base_key: str, db_type: str | None) -> None:
    """Ask which engines to configure, then pick the databases of each and merge them into the config file."""
    from . import settings as st
    from .config import _parse_env_file, load_config
    from .engine_select import candidate_engines

    raw = _parse_env_file(output) if output.is_file() else {}
    base_setting = st.BY_KEY[base_key]
    if db_type:
        engines = [db_type]
    else:
        found = candidate_engines(load_config(output), output)
        engines = found if len(found) < 2 else (q.checkbox(
            "Which engines do you want to configure?",
            choices=[q.Choice(e, checked=True) for e in found],
        ).ask() or [])
    if not engines:
        console.print("[yellow]No engine selected.[/]")
        return

    from .adapters import get_adapter

    changes: dict[str, str] = {}
    removals: set[str] = set()
    for engine in engines:
        key = _list_key_for(engine, base_key, raw)
        current = raw.get(key) if key in raw else raw.get(base_key) if key == base_key else None

        def lookup(engine=engine):
            try:
                cfg = load_config(output, db_type_override=engine)
                adapter = get_adapter(cfg)
                adapter.check_connection()
                return adapter.list_databases()
            except Exception:  # noqa: BLE001 — unreachable server just means "type the names instead"
                return None

        console.print()
        console.rule(f"[bold cyan]{engine}[/]  [dim]({key})[/]")
        answer = _pick_databases(
            q, base_setting, current, lookup, title=f"{engine}: {base_setting.help.split(': ', 1)[-1]}",
        )
        if answer is None or answer == (current or ""):
            continue
        if answer == "":
            removals.add(key)
        else:
            changes[key] = answer
    if not changes and not removals:
        console.print("\n[yellow]No changes.[/]")
        return
    console.print()
    for key, value in changes.items():
        console.print(f"  [green]+[/] {key}={value}")
    for key in sorted(removals):
        console.print(f"  [red]-[/] {key}")
    if not q.confirm(f"Save these changes to {output}?", default=True).ask():
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(EXIT_ABORTED)
    _write_config(output, [f"{k}={v}" for k, v in changes.items()], output.is_file(), remove=removals)


@init_app.command("databases")
def databases_init(
        output: Annotated[
            Path,
            typer.Option("--output", "-o", help="Path for the config file.", dir_okay=False),
        ] = None,
        db_type: Annotated[
            str | None,
            typer.Option("--db-type", "-t", help="Engine whose databases are listed (default: DB_TYPE)."),
        ] = None,
) -> None:
    """Choose, per engine, which databases `backup` covers when --db is not given.

    Stored as a JSON list in BACKUP_DATABASES (the DB_TYPE engine) or PG_ / MY_ / MS_BACKUP_DATABASES.
    """
    from . import prompt as q
    from .config import user_config_dir

    _validate_db_type(db_type)
    if output is None:
        output = user_config_dir() / ".backup"
    _configure_engine_lists(q, output.resolve(), "BACKUP_DATABASES", db_type)
    if q.confirm("Also choose databases that must never be backed up (BACKUP_EXCLUDE_DATABASES)?", default=False).ask():
        _configure_engine_lists(q, output.resolve(), "BACKUP_EXCLUDE_DATABASES", db_type)


@init_app.command("incremental")
def incremental_init(
        output: Annotated[
            Path,
            typer.Option("--output", "-o", help="Path for the config file.", dir_okay=False),
        ] = None,
        db_type: Annotated[
            str | None,
            typer.Option("--db-type", "-t", help="Engine whose databases are listed (default: DB_TYPE)."),
        ] = None,
) -> None:
    """Configure incremental backups: on/off, chain length, the binary-log reader and which databases use them.

    Merges INCREMENTAL, INCREMENTAL_KEEP and MYSQL_BINLOG_CMD (default mariadb-binlog), then asks per engine
    which databases use increments (INCREMENTAL_DATABASES for the DB_TYPE engine, PG_ / MY_ / MS_INCREMENTAL_DATABASES
    for the others). For PostgreSQL it also asks which schemas are tracked (INCREMENTAL_SCHEMAS).
    """
    from . import prompt as q
    from .config import user_config_dir

    _validate_db_type(db_type)
    if output is None:
        output = user_config_dir() / ".backup"
    output = output.resolve()
    _run_advanced(
        q, output, ["backup"],
        only_keys={"INCREMENTAL", "INCREMENTAL_KEEP", "INCREMENTAL_MIN_SIZE", "MYSQL_BINLOG_CMD"}, db_type=db_type,
    )
    _configure_engine_lists(q, output, "INCREMENTAL_DATABASES", db_type)
    _configure_incremental_schemas(q, output, db_type)


def _configure_incremental_schemas(q, output: Path, db_type: str | None) -> None:
    """PostgreSQL only: pick, for each incremental database, which schemas increments track (INCREMENTAL_DB_SCHEMAS)."""
    import json

    from .adapters import get_adapter
    from .config import _parse_env_file, load_config, parse_db_list, parse_schema_map

    if db_type and db_type != "postgres":
        return
    raw = _parse_env_file(output) if output.is_file() else {}
    if raw.get("INCREMENTAL", "false").strip().lower() not in ("true", "1", "yes"):
        return
    try:
        cfg = load_config(output, db_type_override="postgres")
    except SystemExit:
        return
    if not cfg.password:
        return

    console.print()
    console.rule("[bold cyan]postgres[/]  [dim](INCREMENTAL_DB_SCHEMAS)[/]")
    try:
        shared = parse_db_list(raw.get("INCREMENTAL_SCHEMAS", ""))
    except ValueError:
        shared = []
    try:
        current = parse_schema_map(raw.get("INCREMENTAL_DB_SCHEMAS", ""))
    except ValueError:
        current = {}

    adapter = None
    try:
        adapter = get_adapter(cfg)
        adapter.check_connection()
        names = cfg.incremental_databases or adapter.list_databases()
    except Exception:  # noqa: BLE001 — an unreachable server just means "type the names instead"
        adapter = None
        names = cfg.incremental_databases
    if not names:
        text = q.text("Databases to configure, comma-separated", default="").ask()
        names = [t.strip() for t in (text or "").split(",") if t.strip()]
    if not names:
        return

    console.print(
        "  Increments then look at the tables of these schemas only; tables in the other schemas are "
        "captured by each full backup, not by increments. Each database is asked on its own."
    )
    chosen: dict[str, list[str]] = {}
    for name in names:
        start = current.get(name) or shared
        available: list[str] = []
        if adapter is not None:
            try:
                available = adapter.get_user_schemas(name)
            except Exception:  # noqa: BLE001 — fall back to typing the names
                available = []
        if available:
            picked = q.checkbox(
                f"{name}: schemas tracked for increments (none ticked = all schemas)",
                choices=[q.Choice(s, checked=s in start) for s in available],
            ).ask()
        else:
            text = q.text(f"{name}: schemas to track, comma-separated (blank = all)", default=", ".join(start)).ask()
            picked = None if text is None else [t.strip() for t in text.split(",") if t.strip()]
        if picked is None:
            return  # cancelled: nothing is written
        if picked:
            chosen[name] = list(picked)

    # Databases that were configured earlier but are not part of this run keep their entry.
    merged = {**{k: v for k, v in current.items() if k not in names}, **chosen}
    _update_config_keys(
        output,
        {"INCREMENTAL_DB_SCHEMAS": json.dumps(merged, separators=(",", ":"))} if merged else {},
        remove=({"INCREMENTAL_DB_SCHEMAS"} if not merged else set()) | ({"INCREMENTAL_SCHEMAS"} if shared else set()),
    )
    for name in names:
        console.print(f"  [green]✓[/] {name}: {', '.join(chosen[name]) if name in chosen else 'all schemas'}")
    if shared:
        console.print("  [dim]The shared INCREMENTAL_SCHEMAS list was replaced by these per-database entries.[/]")


def _restore_suggestions(output: Path, taken) -> list[tuple[str, str]]:
    """Places backups already go to or come from (push destinations, pull source), minus the roots already listed."""
    from .storage import resolve_destinations

    try:
        cfg = load_config(output if output.is_file() else None)
    except Exception:  # noqa: BLE001 — a broken config just means no suggestions
        return []
    found: list[tuple[str, str]] = []
    for spec in resolve_destinations(cfg):
        found.append((spec, "push destination"))
    if cfg.pull_remote:
        found.append((cfg.pull_remote, "pull source"))
    seen: set[str] = set()
    unique = []
    for spec, label in found:
        if spec and spec not in seen and not taken(spec):
            seen.add(spec)
            unique.append((spec, label))
    return unique


def _ask_restore_root(q, output: Path, taken) -> str:
    """Ask what kind of place holds the backups (suggested push destination, rclone remote / S3, folder)."""
    from .storage import list_remotes, rclone_available

    names: list[str] = []
    if rclone_available():
        try:
            names = list_remotes()
        except SystemExit:  # rclone could not list its remotes
            names = []
    choices = [
        q.Choice(f"{spec}  ({label})", value=f"use:{spec}") for spec, label in _restore_suggestions(output, taken)
    ]
    choices.append(q.Choice(
        "An rclone remote / S3 (pick from the remotes configured on this machine)" if names
        else "An rclone remote / S3 (none configured: run `rclone config` first)",
        value="remote", disabled=None if names else "no rclone remotes found",
    ))
    choices += [
        q.Choice("A local or network folder", value="local"),
        q.Choice("Type a folder or remote (name:path) by hand", value="manual"),
        q.Choice("Cancel", value="cancel"),
    ]
    kind = q.select("Where are the backups?", choices=choices).ask()
    if kind in (None, "cancel"):
        return ""
    if kind.startswith("use:"):
        return kind[4:]
    if kind == "remote":
        added = _init_rclone_target(
            q, {}, "RESTORE", names, "Folder inside the remote that holds the postgres/mariadb/mssql folders "
            "(blank = remote root)", must_exist=True,
        )
        return added.get("RESTORE_REMOTE", "")
    prompt = "Folder path (e.g. D:/archive/db-backup)" if kind == "local" else "Folder or remote (name:path)"
    return (q.text(prompt).ask() or "").strip()


@init_app.command("restore")
def restore_init(
        output: Annotated[
            Path,
            typer.Option("--output", "-o", help="Path for the config file.", dir_okay=False),
        ] = None,
        add: Annotated[
            list[str],
            typer.Option("--add", "-a", help="Add a restore root without prompting (repeatable)."),
        ] = [],
        remove: Annotated[
            list[str],
            typer.Option("--remove", "-r", help="Remove a restore root without prompting (repeatable)."),
        ] = [],
        clear: Annotated[bool, typer.Option("--clear", help="Remove every extra restore root.")] = False,
) -> None:
    """Define the extra folders or rclone remotes (S3 …) `restore` can read backups from (RESTORE_DIRS).

    BASE_DIR is always offered; `restore` asks which root to use when more than one exists.
    Without options a small menu adds and removes roots; --add / --remove / --clear skip it.
    """
    import os

    from . import prompt as q
    from .config import _parse_env_file, looks_remote, split_paths, user_config_dir
    from .storage import list_remotes as remote_names

    if output is None:
        output = user_config_dir() / ".backup"
    output = output.resolve()
    raw = _parse_env_file(output) if output.is_file() else {}
    base = (raw.get("BASE_DIR") or "").strip()
    roots = split_paths(raw.get("RESTORE_DIRS", ""))

    def same(a: str, b: str) -> bool:
        return os.path.normcase(os.path.abspath(os.path.expanduser(a))) == os.path.normcase(
            os.path.abspath(os.path.expanduser(b)))

    def add_root(path: str) -> None:
        path = path.strip().strip('"')
        if not path:
            return
        if looks_remote(path):
            if any(r.strip().rstrip("/").lower() == path.rstrip("/").lower() for r in roots):
                console.print(f"  [yellow]{path} is already listed.[/]")
                return
            roots.append(path)
            try:
                known = remote_names()
            except SystemExit:
                known = None  # rclone is not installed here; the entry is still saved
            if known is not None and path.partition(":")[0] not in known:
                console.print(
                    f"  [yellow]Note:[/] rclone has no remote named '{path.partition(':')[0]}' on this machine "
                    "(see `fuelrod-backup remotes`)."
                )
            return
        if base and same(path, base):
            console.print(f"  [yellow]{path} is BASE_DIR, which is always offered.[/]")
        elif any(same(path, r) for r in roots):
            console.print(f"  [yellow]{path} is already listed.[/]")
        else:
            roots.append(path)
            if not Path(path).expanduser().is_dir():
                console.print(f"  [yellow]Note:[/] {path} does not exist right now (restore skips it until it does).")

    if clear:
        roots.clear()
    for path in remove:
        roots[:] = [r for r in roots if not same(r, path)]
    for path in add:
        add_root(path)

    if not (clear or add or remove):
        console.print(f"\n  BASE_DIR     : {base or '(default)'}")
        while True:
            console.print("  Extra roots : " + (", ".join(roots) if roots else "[dim](none)[/]"))
            actions = [q.Choice("Add a folder", value="add"), q.Choice("Done", value="done")]
            if roots:
                actions.insert(1, q.Choice("Remove a folder", value="remove"))
                actions.insert(2, q.Choice("Remove all", value="clear"))
            action = q.select("RESTORE_DIRS", choices=actions).ask()
            if action in (None, "done"):
                break
            if action == "add":
                add_root(_ask_restore_root(q, output, lambda spec: any(
                    same(spec, r) if not looks_remote(spec) and not looks_remote(r)
                    else spec.rstrip("/").lower() == r.rstrip("/").lower() for r in [*roots, *([base] if base else [])]
                )))
            elif action == "remove":
                gone = q.select("Remove which folder?", choices=roots).ask()
                roots[:] = [r for r in roots if r != gone]
            elif action == "clear":
                roots.clear()

    new_value = " | ".join(roots)
    if new_value == (raw.get("RESTORE_DIRS") or "").strip() or (not roots and "RESTORE_DIRS" not in raw):
        console.print("\n[yellow]No changes.[/]")
        return
    console.print(f"\n  RESTORE_DIRS={new_value}" if roots else "\n  RESTORE_DIRS removed")
    if not (add or remove or clear) and not q.confirm(f"Save these changes to {output}?", default=True).ask():
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(EXIT_ABORTED)
    if output.is_file():
        _update_config_keys(output, {"RESTORE_DIRS": new_value} if roots else {}, None if roots else {"RESTORE_DIRS"})
    else:
        _write_config(output, [f"RESTORE_DIRS={new_value}"] if roots else [], False)


@init_app.command("sync")
def sync_init(
        output: Annotated[
            Path,
            typer.Option("--output", "-o", help="Path for the config file.", dir_okay=False),
        ] = None,
) -> None:
    """Configure off-site sync settings without running a full init wizard."""
    from . import prompt as q
    from .config import _parse_env_file, user_config_dir

    if output is None:
        output = user_config_dir() / ".backup"
    output = output.resolve()

    existing_raw = _parse_env_file(output) if output.is_file() else {}

    remote_type = q.select(
        "Remote configuration type",
        choices=[
            q.Choice("Guided S3 Setup", value="s3"),
            q.Choice("Generic rclone remote", value="generic"),
        ],
        default="s3",
    ).ask()

    if remote_type == "s3":
        keys = _init_s3_remote(q, output, output.exists(), existing_raw)
    else:
        keys = _init_generic_remote(q, output, output.exists(), existing_raw)

    if keys:
        _update_config_keys(output, keys)
        console.print(f"\n[bold green]✓[/] Sync settings updated in [bold]{output}[/]")
    else:
        console.print("\n[yellow]No changes made to config.[/]")


def _init_rclone_target(
    q, existing_raw: dict[str, str], prefix: str, names: list[str], dir_prompt: str, *, must_exist: bool,
    preselected: str | None = None,
) -> dict[str, str]:
    """Collect <prefix>_REMOTE from the rclone remotes already configured on this machine."""
    from .pull import _lsf_dirs
    from .storage import StorageError

    ex_name, _, ex_sub = existing_raw.get(f"{prefix}_REMOTE", "").partition(":")
    name = preselected or q.select(
        "rclone remote",
        choices=[q.Choice(f"{n}:", value=n) for n in names],
        default=ex_name if ex_name in names else names[0],
    ).ask()
    if not name:
        return {}
    sub = (q.text(dir_prompt, default=ex_sub).ask() or "").strip().strip("/")
    spec = f"{name}:{sub}"

    if q.confirm("Test the connection now?", default=True).ask():
        try:
            folders = _lsf_dirs(spec, [])
        except StorageError as exc:
            if not must_exist and "not found" in str(exc).lower():
                console.print("  [green]✓ Connected.[/] The directory does not exist yet; it is created on first push.")
            else:
                console.print(f"  [bold red]✗ Connection test failed:[/] {exc}")
                if not q.confirm("Save these settings anyway?", default=False).ask():
                    return {}
        else:
            found = ", ".join(folders) if folders else "no sub-folders"
            console.print(f"  [green]✓ Connected.[/] Top-level folders: [bold]{found}[/]")

    return {f"{prefix}_REMOTE": spec}


def _collect_push_destinations(q, existing_raw: dict[str, str], names: list[str]) -> dict[str, str]:
    """Collect one or several push destinations (rclone remotes and/or local folders) into PUSH_REMOTE."""
    current = [d.strip() for d in existing_raw.get("PUSH_REMOTE", "").split("|") if d.strip()]
    dests: list[str] = []
    if current:
        console.print("  Current destinations: " + ", ".join(current))
        if q.confirm("Keep them?", default=True).ask():
            dests = list(current)

    while True:
        spec = ""
        if names:
            choices = [q.Choice(f"{n}:  (rclone remote)", value=n) for n in names]
            choices.append(q.Choice("A local folder (e.g. a OneDrive or network folder)", value=""))
            pick = q.select("Add a destination", choices=choices, default=names[0]).ask()
            if pick:
                added = _init_rclone_target(
                    q, {}, "PUSH", names, "Path inside the remote to upload into (blank = remote root)",
                    must_exist=False, preselected=pick,
                )
                spec = added.get("PUSH_REMOTE", "")
        if not spec and not (names and pick):
            hint = "Folder path, e.g. D:/OneDrive/Backups" if names else "Destination (folder or rclone name:path)"
            spec = (q.text(f"{hint}, blank to finish", default="").ask() or "").strip()
            if "|" in spec:
                console.print("  [red]A destination cannot contain '|'.[/]")
                spec = ""
            if spec:
                from .storage import parse_remote

                folder = Path(spec).expanduser()
                if parse_remote(spec).provider == "local" and not folder.is_dir():
                    if q.confirm(f"{folder} does not exist. Create it?", default=True).ask():
                        folder.mkdir(parents=True, exist_ok=True)
                    else:
                        spec = ""
        if spec and spec not in dests:
            dests.append(spec)
        if not q.confirm("Add another destination?", default=False).ask():
            break
    return {"PUSH_REMOTE": "|".join(dests)} if dests else {}


def _save_remote_target(q, output: Path, prefix: str) -> None:
    from .config import _parse_env_file
    from .storage import list_remotes, rclone_available

    pull = prefix == "PULL"
    existing_raw = _parse_env_file(output) if output.is_file() else {}
    title = (
        "Pull source (download backups from an rclone remote)" if pull
        else "Push target (upload backups to an rclone remote)"
    )
    console.print()
    console.rule(f"[bold cyan]{title}[/]")

    names: list[str] = []
    if rclone_available():
        try:
            names = list_remotes()
        except SystemExit:  # list_remotes exits when rclone cannot list remotes
            names = []

    if not pull:
        keys = _collect_push_destinations(q, existing_raw, names)
    elif names:
        keys = _init_rclone_target(
            q, existing_raw, prefix, names,
            "Path inside the remote (blank = remote root)" if pull
            else "Path inside the remote to upload into (blank = remote root)",
            must_exist=pull,
        )
    else:
        console.print(
            "  [yellow]No rclone remotes found.[/] Create one with [bold]rclone config[/], then run this again."
        )
        spec = (q.text(
            "rclone remote spec (name:path), blank to cancel", default=existing_raw.get(f"{prefix}_REMOTE", ""),
        ).ask() or "").strip()
        keys = {f"{prefix}_REMOTE": spec} if spec else {}

    label = "Pull source" if pull else "Push target"
    if not keys:
        console.print()
        console.print(f"[yellow]No {label.lower()} configured.[/]")
        return
    if not output.is_file():
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text("", encoding="utf-8")
    _update_config_keys(output, keys)
    console.print()
    console.print(f"[bold green]✓[/] {label} saved to [bold]{output}[/]")
    verb = "pull" if pull else "push"
    action = "download backups from" if pull else "upload backups to"
    console.print(f"  Run [bold]fuelrod-backup {verb}[/] to {action} it.")


def _save_pull_source(q, output: Path) -> None:
    _save_remote_target(q, output, "PULL")


@init_app.command("pull")
def pull_init(
        output: Annotated[
            Path,
            typer.Option("--output", "-o", help="Path for the config file.", dir_okay=False),
        ] = None,
) -> None:
    """Configure the server `pull` downloads backups from (PULL_REMOTE), without a full init."""
    from . import prompt as q
    from .config import user_config_dir

    if output is None:
        output = user_config_dir() / ".backup"
    _save_pull_source(q, output.resolve())
    _run_extras(q, output.resolve(), "pull", "Pull behaviour")


@init_app.command("push")
def push_init(
        output: Annotated[
            Path,
            typer.Option("--output", "-o", help="Path for the config file.", dir_okay=False),
        ] = None,
) -> None:
    """Configure the server `push` (sync) uploads backups to (PUSH_REMOTE), without a full init."""
    from . import prompt as q
    from .config import user_config_dir

    if output is None:
        output = user_config_dir() / ".backup"
    _save_remote_target(q, output.resolve(), "PUSH")
    _run_extras(q, output.resolve(), "push", "Push behaviour")


def _run_extras(q, output: Path, name: str, title: str) -> None:
    """After choosing a destination, offer that feature's tuning settings (include globs, latest, ...)."""
    from . import settings as st

    keys = st.INIT_EXTRAS[name]
    console.print(f"\n  [dim]{name.capitalize()} tuning: {', '.join(keys)}[/]")
    if not q.confirm(f"Review the {name} speed and selection settings now?", default=True).ask():
        return
    _run_advanced(q, output, [name], only_keys=set(st.INIT_EXTRAS[name]), title=title)


def _register_init_feature(name: str, title: str, keys: tuple[str, ...]) -> None:
    """Add `init <name>`: ask only that feature's settings and merge them into the config file."""

    def command(
            output: Annotated[
                Path,
                typer.Option("--output", "-o", help="Path for the config file.", dir_okay=False),
            ] = None,
            db_type: Annotated[
                str | None,
                typer.Option("--db-type", "-t", help="Engine to use when a setting needs the server."),
            ] = None,
    ) -> None:
        from . import prompt as q
        from . import settings as st
        from .config import user_config_dir

        _validate_db_type(db_type)
        if output is None:
            output = user_config_dir() / ".backup"
        groups = list(dict.fromkeys(st.BY_KEY[k].group for k in keys))
        _run_advanced(q, output.resolve(), groups, only_keys=set(keys), db_type=db_type, title=title)

    command.__name__ = f"init_{name}"
    command.__doc__ = f"{title}: {len(keys)} setting{'s' if len(keys) != 1 else ''}, without the full init wizard."
    init_app.command(name)(command)


def _register_init_features() -> None:
    from . import settings as st

    for _name, (_title, _keys) in st.INIT_COMMANDS.items():
        _register_init_feature(_name, _title, _keys)


_register_init_features()


@app.command("n8n-backup")
def n8n_backup_cmd(
        no_interactive: Annotated[
            bool,
            typer.Option("--no-interactive", "-n", help="Skip wizard; back up all services."),
        ] = False,
        services: Annotated[
            list[str],
            typer.Option("--service", "-s", help="Service(s) to back up (repeatable). Default: all."),
        ] = [],
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Back up n8n Docker volumes (hot snapshot, no downtime)."""
    from .n8n_backup import run_n8n_backup

    _enable_json(as_json)
    cfg = load_config(config_file)
    run_n8n_backup(cfg, interactive=not no_interactive, services=list(services) or None)


@app.command("n8n-restore")
def n8n_restore_cmd(
        service: Annotated[
            str | None,
            typer.Option("--service", "-s", help="Service name to restore."),
        ] = None,
        backup_file: Annotated[
            Path | None,
            typer.Option("--file", "-f", help="Backup .tar.gz to restore directly.", exists=True, dir_okay=False),
        ] = None,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", help="Show plan only — no changes made."),
        ] = False,
        verbose: Annotated[
            bool,
            typer.Option("--verbose", "-v", help="Print detailed step logs."),
        ] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Restore an n8n Docker volume from a backup archive."""
    from .n8n_restore import run_n8n_restore

    _enable_json(as_json)
    cfg = load_config(config_file)
    run_n8n_restore(cfg, service=service, backup_file=backup_file, dry_run=dry_run, verbose=verbose)


@app.command("quota")
def quota_cmd(
        remote: Annotated[
            list[str],
            typer.Option(
                "--remote", "-r",
                help="Destination to measure: rclone remote or local folder; repeatable "
                     "(default: PUSH_REMOTE, then REMOTE / S3_*).",
            ),
        ] = [],
        quota: Annotated[
            str | None,
            typer.Option("--quota", "-q", help="Size limit, e.g. 500M, 50G, 1T (default: PUSH_QUOTA)."),
        ] = None,
        target: Annotated[
            int | None,
            typer.Option("--target", help="Prune down to this percent of the quota (default: PUSH_QUOTA_TARGET, 90)."),
        ] = None,
        keep: Annotated[
            int | None,
            typer.Option(
                "--keep",
                help="Newest backups per database that are never pruned (default: PUSH_QUOTA_KEEP, 1).",
            ),
        ] = None,
        prune: Annotated[
            bool,
            typer.Option("--prune", help="Delete the oldest backups until usage fits (default: report only)."),
        ] = False,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-n", help="With --prune: show what would be deleted without deleting."),
        ] = False,
        rclone: Annotated[str | None, _RCLONE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Show how much of your remote quota the backups use, and optionally prune the oldest.

    Usage is the total size of the files under the remote path, compared with the quota you
    set. With --prune, the oldest files are deleted until usage is at --target percent of the
    quota; the newest --keep backups of every database are never deleted. Exits 1 when the
    remote is still over quota, so it can run from cron or a monitor (notifications fire too).
    """
    from .notify import notify, report_delivery_errors
    from .quota import enforce_quota, parse_size, print_report
    from .storage import (
        StorageError,
        _die,
        parse_remote,
        provider_args,
        rclone_available,
        use_rclone,
    )

    _enable_json(as_json)
    cfg = load_config(config_file)
    if rclone:
        use_rclone(rclone)
    if not rclone_available():
        _die("rclone not found in PATH. Install it from https://rclone.org/install/ or pass --rclone PATH.")

    from .storage import resolve_destinations

    specs = resolve_destinations(cfg, list(remote) or None)
    if not specs:
        _fail("No destination configured. Pass --remote or set PUSH_REMOTE (see `init push`).", EXIT_USAGE)
    quota_text = (quota or cfg.push_quota).strip()
    if not quota_text:
        _fail("No quota set. Pass --quota 50G or set PUSH_QUOTA in your config.", EXIT_USAGE)
    try:
        limit = parse_size(quota_text)
        targets = [parse_remote(spec) for spec in specs]
    except ValueError as exc:
        _fail(str(exc), EXIT_USAGE)

    reports = []
    unreadable = 0
    for tgt in targets:
        location = tgt.location
        try:
            report = enforce_quota(
                location, provider_args(tgt.provider, cfg), quota=limit,
                target_pct=target if target is not None else cfg.push_quota_target,
                keep=keep if keep is not None else cfg.push_quota_keep,
                prune=prune, dry_run=dry_run,
            )
        except StorageError as exc:
            unreadable += 1
            if json_enabled():
                reports.append({"remote": location, "error": str(exc), "over_quota": True})
            else:
                console.print(f"[bold]Destination[/] {location}")
                console.print(f"  [bold red]Could not read it:[/] {exc}")
            continue
        reports.append(report)
        if not json_enabled():
            console.print(f"[bold]Destination[/] {location}")
            print_report(report, table=True)
            if report.over and not prune:
                console.print("  Run with [bold]--prune[/] to delete the oldest backups until usage fits.")

    over = unreadable > 0 or any(not isinstance(r, dict) and r.over for r in reports)
    if json_enabled():
        rows = [r if isinstance(r, dict) else r.to_dict() for r in reports]
        emit({"command": "quota", "status": "fail" if over else "ok", "destinations": rows})

    usable = [r for r in reports if not isinstance(r, dict)]
    worst = max(usable, key=lambda r: r.percent, default=None)
    summary = (
        f"{worst.percent:.0f}% of quota used on {worst.remote}" if worst else "no destination could be read"
    ) + (f" ({unreadable} unreadable)" if unreadable else "")
    errors = notify(
        status="failure" if over else "success", command="quota", cfg=cfg, summary=summary,
        exit_code=EXIT_FAILURE if over else 0,
    )
    report_delivery_errors(errors, console)
    if over:
        raise typer.Exit(code=EXIT_FAILURE)


@app.command("pull")
def pull_cmd(
        remote: Annotated[
            str | None,
            typer.Option(
                "--remote", "-r",
                help="Source rclone remote, e.g. s3:my-bucket/backups (default: REMOTE / S3_*).",
            ),
        ] = None,
        dest: Annotated[
            Path | None,
            typer.Option("--dest", help="Local destination directory (default: BASE_DIR).", file_okay=False),
        ] = None,
        engine: Annotated[
            list[str],
            typer.Option("--engine", "-e", help="Only pull these engine folders (repeatable)."),
        ] = [],
        database: Annotated[
            list[str],
            typer.Option("--db", "-d", help="Only pull these database folders (repeatable)."),
        ] = [],
        include: Annotated[
            list[str],
            typer.Option(
                "--include", "-i",
                help="rclone glob to include (repeatable; overrides PUSH_INCLUDE), e.g. *.dump.gz.",
            ),
        ] = [],
        exclude: Annotated[
            list[str],
            typer.Option(
                "--exclude", "-x",
                help="Glob of files to never download (repeatable), e.g. '*_inc.*', 'manifest_*.txt' or "
                     "'postgres/sonar/*'. Also PULL_EXCLUDE in config (| separated).",
            ),
        ] = [],
        since: Annotated[
            int | None,
            typer.Option("--since", help="Only pull files modified in the last N days."),
        ] = None,
        parallel: Annotated[
            int,
            typer.Option("--parallel", "-j", help="Engine/database folders to download at the same time."),
        ] = 4,
        transfers: Annotated[
            int | None,
            typer.Option(
                "--transfers", help="Parallel file transfers inside each folder job (default: PULL_TRANSFERS, 4).",
            ),
        ] = None,
        streams: Annotated[
            int | None,
            typer.Option(
                "--streams",
                help="Connections used to download one large file (default: PULL_STREAMS, 8). Raise it on a fast link.",
            ),
        ] = None,
        checkers: Annotated[
            int,
            typer.Option("--checkers", help="Parallel checkers inside each folder job."),
        ] = 8,
        bwlimit: Annotated[
            str | None,
            typer.Option("--bwlimit", help="Bandwidth limit per job, e.g. 10M (rclone syntax)."),
        ] = None,
        latest: Annotated[
            int | None,
            typer.Option(
                "--latest",
                help="Only the newest N backups of each database (manifest and an incremental's base come along). "
                     "0 = all (default: PULL_LATEST).",
            ),
        ] = None,
        pick: Annotated[
            bool,
            typer.Option("--pick", help="Choose interactively which databases and which backups to download."),
        ] = False,
        overwrite: Annotated[
            bool,
            typer.Option("--overwrite", help="Download everything again, replacing local files (ignores history)."),
        ] = False,
        ignore_history: Annotated[
            bool,
            typer.Option(
                "--ignore-history",
                help="Also download files that were pulled before but are no longer in the local folder.",
            ),
        ] = False,
        delete_remote: Annotated[
            bool | None,
            typer.Option(
                "--delete-remote/--no-delete-remote",
                help="After pulling, delete the files on the server that are verified to be in the local folder "
                     "with the same size (default: PULL_DELETE_REMOTE, false). Needs --yes.",
            ),
        ] = None,
        keep_remote: Annotated[
            int | None,
            typer.Option(
                "--keep-remote",
                help="With --delete-remote: newest backups per database to leave on the server (default: "
                     "PULL_KEEP_REMOTE, 0).",
            ),
        ] = None,
        verify: Annotated[
            bool,
            typer.Option("--verify", help="With --delete-remote: also compare checksums (rclone check) first."),
        ] = False,
        yes: Annotated[
            bool,
            typer.Option("--yes", "-y", help="Confirm deleting server files without asking."),
        ] = False,
        no_manifest: Annotated[
            bool,
            typer.Option(
                "--no-manifest",
                help="Do not read manifest.json from the server; list its folders instead (slower).",
            ),
        ] = False,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-n", help="Show what would be downloaded; change nothing."),
        ] = False,
        rclone: Annotated[str | None, _RCLONE_OPT] = None,
        verbose: Annotated[int, _VERBOSE_OPT] = 0,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Download backups from an rclone remote to local storage, in parallel.

    Expects the layout `sync` uploads: <remote>/<engine>/<database>/<files>. Each
    engine/database folder is its own rclone job and --parallel jobs run at once.
    Never deletes anything, and skips files that already exist locally unless
    --overwrite is given.

    Use --remote for any rclone remote you have configured (rclone config), or set
    PULL_REMOTE so a plain `pull` works.
    """
    from .pull import run_pull
    from .storage import set_verbose, use_rclone

    _enable_json(as_json)
    for e in engine:
        _validate_db_type(e)
    cfg = load_config(config_file)
    if rclone:
        use_rclone(rclone)
    set_verbose(verbose)
    deleting = cfg.pull_delete_remote if delete_remote is None else delete_remote
    if deleting and not dry_run and not yes and not json_enabled() and sys.stdin.isatty():
        from . import prompt as q

        console.print(
            "[bold yellow]--delete-remote removes files on the server[/] once they are verified in the local folder."
        )
        yes = bool(q.confirm("Delete the pulled files on the server?", default=False).ask())
        if not yes:
            console.print("[yellow]Aborted.[/]")
            raise typer.Exit(code=EXIT_ABORTED)
    code = run_pull(
        cfg,
        remote=remote or None,
        dest=dest,
        engines=list(engine) or None,
        databases=list(database) or None,
        include_patterns=list(include) or None,
        since=since,
        workers=parallel,
        transfers=transfers if transfers is not None else cfg.pull_transfers,
        checkers=checkers,
        bwlimit=bwlimit,
        dry_run=dry_run,
        overwrite=overwrite,
        ignore_history=ignore_history,
        delete_remote=delete_remote,
        keep_remote=keep_remote,
        verify=verify,
        yes=yes,
        use_manifest=not no_manifest,
        exclude_patterns=list(exclude) or None,
        latest=latest,
        streams=streams,
        pick=pick,
    )
    if code:
        raise typer.Exit(code=code)


@app.command("move-schema")
def move_schema_cmd(
        schema: Annotated[
            str | None,
            typer.Argument(help="Schema to move, e.g. workflow (picked from a list when omitted)."),
        ] = None,
        source: Annotated[
            str | None,
            typer.Option("--from-db", "--from", help="Database the schema is in (asked when omitted)."),
        ] = None,
        target: Annotated[
            str | None,
            typer.Option("--to-db", "--to", help="Database to move it to (asked when omitted)."),
        ] = None,
        create_db: Annotated[
            bool,
            typer.Option("--create-db", help="Create the target database when it does not exist."),
        ] = False,
        drop_source: Annotated[
            bool,
            typer.Option(
                "--drop-source",
                help="After the copy is verified, drop the schema from the source database (refused while objects "
                     "outside the schema depend on it). Default: keep it.",
            ),
        ] = False,
        new_name: Annotated[
            str | None,
            typer.Option(
                "--rename-to", "--as",
                help="Name the schema gets in the target database (e.g. workflow -> public). An empty schema of "
                     "that name there (a fresh database's public) is replaced.",
            ),
        ] = None,
        resume: Annotated[
            bool,
            typer.Option(
                "--resume",
                help="The copy is already in the target database: verify it against the source instead of copying "
                     "again (use with --drop-source to finish a move).",
            ),
        ] = False,
        keep_owner: Annotated[
            bool,
            typer.Option("--keep-owner", help="Keep owners and privileges (the roles must exist in the target)."),
        ] = False,
        yes: Annotated[bool, typer.Option("--yes", "-y", help="Do not ask for confirmation.")] = False,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-d", help="Run the checks and show the plan; change nothing."),
        ] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Move a PostgreSQL schema to another database on the same server (copy, verify, then optionally drop).

    On a terminal, anything not given is asked for: source database, schema (listed with sizes), target database
    (or a new one), whether to keep or drop the source afterwards, and a confirmation after the plan is shown.
    A safety dump is written first; the source is only dropped after every table's row count matches the copy.
    """
    from .adapters import get_adapter
    from .lock import LockError, run_lock
    from .move_schema import MoveAborted, MoveError, Ops, move_schema

    _enable_json(as_json)
    cfg = load_config(config_file, db_type_override="postgres")
    adapter = get_adapter(cfg)
    interactive = not yes and not as_json and _stdin_is_tty()
    try:
        adapter.check_connection()
        databases = adapter.list_databases()
    except Exception as exc:  # noqa: BLE001
        _fail(f"Cannot reach PostgreSQL: {exc}", EXIT_FAILURE)
    if (schema is None or source is None or target is None) and not interactive:
        _fail("Give the schema, --from-db and --to-db (they are only asked for on a terminal).", EXIT_USAGE)
    if drop_source and not (yes or interactive):
        _fail("--drop-source needs --yes when there is no terminal.", EXIT_USAGE)
    ask_drop = interactive and not drop_source and not dry_run
    if interactive:
        from . import prompt as q
        from .fileutil import human_size

        if source is None:
            source = q.select("Move a schema out of which database?", choices=databases).ask()
        if source and schema is None:
            sizes = adapter._runner.schema_sizes(source)
            if not sizes:
                _fail(f"{source} has no user schemas to move.", EXIT_FAILURE)
            schema = q.select(
                f"Which schema in {source}?",
                choices=[q.Choice(f"{name}  ({human_size(size)})", value=name) for name, size in sorted(sizes.items())],
            ).ask()
        if target is None and source and schema:
            others = [d for d in databases if d != source]
            picked = q.select(
                f"Move {source}.{schema} to which database?",
                choices=[*others, q.Choice("(a new database…)", value="")],
            ).ask()
            if picked == "":
                picked = q.text("Name of the new database:").ask()
                create_db = bool(picked)
            target = picked
        if not (source and schema and target):
            console.print("[yellow]Aborted: nothing was changed.[/]")
            raise typer.Exit(code=EXIT_ABORTED)
        if new_name is None:
            answer = q.text(f"Schema name in {target}? (Enter keeps '{schema}', or type e.g. public)", default="").ask()
            if answer is None:
                console.print("[yellow]Aborted: nothing was changed.[/]")
                raise typer.Exit(code=EXIT_ABORTED)
            new_name = answer.strip() or None
        if ask_drop:
            choice = q.select(
                "After the copy is verified, what happens to the original?",
                choices=[
                    q.Choice("Keep it (safe; remove it later)", value=False),
                    q.Choice("Drop it from the source database", value=True),
                ],
            ).ask()
            if choice is None:
                console.print("[yellow]Aborted: nothing was changed.[/]")
                raise typer.Exit(code=EXIT_ABORTED)
            drop_source = choice

    def say(message: str) -> None:
        if not json_enabled():
            console.print(f"  [dim]{message}[/]")

    def confirm_copy(rep) -> bool:
        if not json_enabled():
            _print_move_plan(rep)
        note = f" ({target} will be created)" if target not in databases else ""
        return yes or not interactive or typer.confirm(f"Copy {source}.{schema} into {target}?{note}", default=False)

    def confirm_drop(rep) -> bool:
        if yes or not interactive:
            return True
        answer = typer.prompt(
            f"Verified. Type the schema name to DROP {source}.{schema} now, or press Enter to keep it",
            default="", show_default=False,
        )
        return answer.strip() == schema

    try:
        with run_lock(cfg.base_dir, "postgres", "move-schema"):
            rep = move_schema(
                cfg, adapter, Ops(adapter._runner), schema, source, target,
                create_db=create_db, drop_source=drop_source, keep_owner=keep_owner, dry_run=dry_run,
                resume=resume, new_name=new_name if new_name != schema else None,
                confirm_copy=confirm_copy, confirm_drop=confirm_drop if (interactive or drop_source) else None, say=say,
            )
    except LockError as exc:
        _fail(str(exc), EXIT_FAILURE)
    except MoveAborted:
        console.print("[yellow]Aborted: nothing was changed.[/]")
        raise typer.Exit(code=EXIT_ABORTED) from None
    except MoveError as exc:
        _fail(str(exc), EXIT_FAILURE)
    if json_enabled():
        emit(rep.to_dict())
        if rep.problems:
            raise typer.Exit(code=EXIT_FAILURE)
        return
    if rep.problems:
        _print_move_plan(rep)
        raise typer.Exit(code=EXIT_FAILURE)
    if dry_run:
        _print_move_plan(rep)
        console.print("  [dim]Dry run: nothing was changed.[/]")
        return
    console.print(
        f"\n[green]✓[/] {schema}{' → ' + rep.target_schema if rep.target_schema not in ('', schema) else ''}: "
        f"{len(rep.tables)} table(s), {sum(rep.tables.values())} row(s) copied from "
        f"{source} to {target} and verified."
    )
    console.print(f"  Safety dump: {rep.safety_dump}")
    console.print(
        f"  [green]{source}.{schema} was dropped.[/]" if rep.dropped_source
        else f"  [yellow]{source}.{schema} was kept.[/] Remove it later with: fuelrod-backup move-schema {schema} "
        f"--from-db {source} --to-db {target} --resume --drop-source"
        + (f" --rename-to {new_name}" if new_name and new_name != schema else "")
    )
    for w in rep.warnings:
        console.print(f"  [yellow]![/] {w}")
    console.print(
        "  Point the application at the new database (for n8n: DB_POSTGRESDB_DATABASE and DB_POSTGRESDB_SCHEMA)."
    )


def _print_move_plan(rep) -> None:
    from rich.table import Table

    final = rep.target_schema or rep.schema
    renamed = f" (as {final})" if final != rep.schema else ""
    console.print(f"\n[bold]Move schema[/] {rep.schema}:  {rep.source} → {rep.target}{renamed}")
    if rep.tables:
        table = Table(show_header=True, header_style="bold")
        table.add_column("Table")
        table.add_column("Rows", justify="right")
        for name, rows in rep.tables.items():
            table.add_row(name, str(rows))
        console.print(table)
    for p in rep.problems:
        console.print(f"  [red]✗[/] {p}")
    for w in rep.warnings:
        console.print(f"  [yellow]![/] {w}")


@app.command("wal-prune")
def wal_prune_cmd(
        directory: Annotated[
            Path | None,
            typer.Option("--dir", help="WAL archive folder (default: WAL_ARCHIVE_DIR)."),
        ] = None,
        keep_days: Annotated[
            int | None,
            typer.Option("--keep-days", "-k", min=0, help="Keep segments newer than N days (default: WAL_KEEP_DAYS)."),
        ] = None,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-d", help="List what would be removed; delete nothing."),
        ] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Prune a PostgreSQL WAL archive folder (it also runs after every PostgreSQL backup).

    Removes WAL segments older than WAL_KEEP_DAYS from the folder archive_command writes to, keeping the newest
    segment of every timeline. Only WAL file names are touched, never the server's pg_wal.
    """
    from .fileutil import human_size
    from .wal import WalError, check_directory, prune

    _enable_json(as_json)
    cfg = load_config(config_file, db_type_override="postgres")
    days = cfg.wal_keep_days if keep_days is None else keep_days
    try:
        folder = check_directory(directory or cfg.wal_archive_dir, cfg.base_dir)
    except WalError as exc:
        _fail(str(exc), EXIT_USAGE)
    if days <= 0:
        _fail("WAL_KEEP_DAYS is 0 (keep everything); pass --keep-days N to prune.", EXIT_USAGE)
    plan = prune(folder, days, dry_run=dry_run)
    if json_enabled():
        emit({"command": "wal-prune", "dry_run": dry_run, **plan.to_dict()})
        return
    verb = "Would remove" if dry_run else "Removed"
    console.print(
        f"{verb} [bold]{len(plan.remove)}[/] WAL file(s) ({human_size(plan.freed)}) from {folder}; "
        f"kept {plan.kept} segment(s) from the last {days} day(s)."
    )
    if dry_run:
        for p in plan.remove[:20]:
            console.print(f"  [dim]{p.name}[/]")
        if len(plan.remove) > 20:
            console.print(f"  [dim]… and {len(plan.remove) - 20} more[/]")


@app.command("sync")
def sync_cmd(
        remote: Annotated[
            list[str],
            typer.Option(
                "--remote", "-r",
                help="Destination: an rclone remote (s3:bucket/backups, b2:bucket, ...) or a local folder "
                     "(D:/OneDrive/Backups). Repeat for several destinations; default PUSH_REMOTE.",
            ),
        ] = [],
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-d", help="Show what would happen — no files moved or deleted."),
        ] = False,
        force: Annotated[
            bool,
            typer.Option(
                "--force",
                help="Upload every selected file again, ignoring the push ledger and files already at the "
                     "destination (PUSH_SKIP_UPLOADED / PUSH_SKIP_EXISTING).",
            ),
        ] = False,
        days: Annotated[
            int | None,
            typer.Option("--days", "-n", help="Prune remote files older than N days (overrides BACKUP_AGE)."),
        ] = None,
        include: Annotated[
            list[str],
            typer.Option("--include", "-i", help="Glob pattern to include (repeatable, overrides PULL_INCLUDE)."),
        ] = [],
        keep_local: Annotated[
            bool | None,
            typer.Option(
                "--keep-local/--delete-local",
                help="Keep or delete the local files after a successful upload (default: PUSH_DELETE_LOCAL, true). "
                     "Keep them if you also `pull`, or the next pull downloads them again.",
            ),
        ] = None,
        list_remotes: Annotated[
            bool,
            typer.Option(
                "--list-remotes",
                help="List the rclone remotes configured on this host and exit (see also `remotes`).",
            ),
        ] = False,
        no_interactive: Annotated[
            bool,
            typer.Option("--no-interactive", "-ni", help="Skip interactive selection of schemas and date range."),
        ] = False,
        transfers: Annotated[
            int | None,
            typer.Option("--transfers", help="Number of parallel file transfers. Default: 4."),
        ] = None,
        checkers: Annotated[
            int | None,
            typer.Option("--checkers", help="Number of parallel checkers. Default: 8."),
        ] = None,
        bwlimit: Annotated[
            str | None,
            typer.Option(
                "--bwlimit", help="Upload bandwidth cap, e.g. 10M, or 0 for unlimited (default: PUSH_BWLIMIT).",
            ),
        ] = None,
        since: Annotated[
            int | None,
            typer.Option("--since", help="Only upload files modified in the last N days."),
        ] = None,
        until: Annotated[
            int | None,
            typer.Option("--until", help="Only upload files modified before N days ago."),
        ] = None,
        schema: Annotated[
            list[str],
            typer.Option("--schema", "-s", help="Only upload artifacts for these databases/schemas (repeatable)."),
        ] = [],
        latest: Annotated[
            int | None,
            typer.Option(
                "--latest", "-L",
                help="Upload only the newest N backups of each database (default: PUSH_LATEST, 1). 0 = all files.",
            ),
        ] = None,
        quota: Annotated[
            str | None,
            typer.Option(
                "--quota", "-q",
                help="Remote size limit, e.g. 50G (default: PUSH_QUOTA). When set, the oldest remote backups are "
                     "pruned to fit it after the upload, and the 2-day age prune only runs if --days is given.",
            ),
        ] = None,
        rclone: Annotated[str | None, _RCLONE_OPT] = None,
        verbose: Annotated[int, _VERBOSE_OPT] = 0,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Upload backups to any rclone remote and prune old files there.

    Also available as `push`. Set PUSH_REMOTE in config to use a configured rclone
    remote by default.

    Works with every backend rclone supports: Google Drive, S3, S3-compatible
    (MinIO, Wasabi), Backblaze B2, SFTP, Azure Blob, WebDAV. Local files are
    deleted only after a successful upload.
    """
    from .storage import run_sync, set_verbose, use_rclone

    _enable_json(as_json)
    cfg = load_config(config_file)
    if rclone:
        use_rclone(rclone)
    set_verbose(verbose)
    code = run_sync(
        cfg,
        remote=list(remote) or None,
        force=force,
        dry_run=dry_run,
        age_days=days,
        include_patterns=list(include) or None,
        delete_local=cfg.push_delete_local if keep_local is None else not keep_local,
        show_remotes=list_remotes,
        transfers=transfers,
        checkers=checkers,
        bwlimit=bwlimit,
        since=since,
        until=until,
        schemas=list(schema),
        interactive=not no_interactive,
        latest=latest,
        quota=quota,
    )
    if code:
        raise typer.Exit(code=code)


app.command("push", help="Upload backups to an rclone remote (alias of sync).")(sync_cmd)

# `incremental check` / `incremental scan`, with `inc` as the short form. The old hyphenated names keep working.
incremental_app = typer.Typer(help="Find, verify and check databases for incremental backups.", no_args_is_help=True)
incremental_app.command("check")(incremental_check_cmd)
incremental_app.command("scan")(incremental_scan_cmd)
app.add_typer(incremental_app, name="incremental")
app.add_typer(incremental_app, name="inc", hidden=True)

# Short command aliases (hidden from --help; same function, same options).
COMMAND_ALIASES: dict[str, str] = {"bk": "backup", "rs": "restore", "ls": "list"}
_ALIAS_TARGETS = {"backup": backup, "restore": restore, "list": list_cmd}
for _alias, _target in COMMAND_ALIASES.items():
    app.command(_alias, hidden=True, help=f"Alias of `{_target}`.")(_ALIAS_TARGETS[_target])


@app.command("migrate")
def migrate(
        source_db: Annotated[
            str | None,
            typer.Option("--source-db", "-s", help="Source MariaDB database name."),
        ] = None,
        target_db: Annotated[
            str | None,
            typer.Option("--target-db", "-t", help="Target PostgreSQL database name (default: same as source)."),
        ] = None,
        target_schema: Annotated[
            str,
            typer.Option("--target-schema", help="PostgreSQL schema to migrate into."),
        ] = "public",
        batch_size: Annotated[
            int,
            typer.Option("--batch-size", "-b", help="Rows per INSERT batch."),
        ] = 1000,
        parallel: Annotated[
            int,
            typer.Option("--parallel", "-p", help="Number of tables to migrate in parallel."),
        ] = 4,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", help="Show migration plan only — no writes."),
        ] = False,
        no_interactive: Annotated[
            bool,
            typer.Option("--no-interactive", "-n", help="Skip wizard prompts."),
        ] = False,
        validate: Annotated[
            bool,
            typer.Option("--validate/--no-validate", help="Run row count reconciliation after migration."),
        ] = True,
        validate_checksums: Annotated[
            bool,
            typer.Option("--validate-checksums", help="Also compare MD5 checksums (slower)."),
        ] = False,
        fail_fast: Annotated[
            bool,
            typer.Option("--fail-fast", help="Stop on first table failure."),
        ] = False,
        unsigned_checks: Annotated[
            bool,
            typer.Option("--unsigned-checks/--no-unsigned-checks", help="Generate CHECK >= 0 for UNSIGNED columns."),
        ] = False,
        enum_as_type: Annotated[
            bool,
            typer.Option(
                "--enum-as-type/--enum-as-check",
                help="Convert ENUM to PG CREATE TYPE (default: TEXT+CHECK).",
            ),
        ] = False,
        skip_tables: Annotated[
            list[str],
            typer.Option("--skip-table", help="Table(s) to skip (repeatable)."),
        ] = [],
        only_tables: Annotated[
            list[str],
            typer.Option("--only-table", help="Migrate only these table(s) (repeatable)."),
        ] = [],
        report_file: Annotated[
            Path | None,
            typer.Option("--report", "-r", help="Write JSON migration report to this file."),
        ] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Migrate one or more databases from MariaDB to PostgreSQL.

    Requires both MY_* (source) and PG_* (target) credentials in .backup config.
    Use --dry-run to preview the migration plan without writing any data.
    """
    from .config import DbType
    from .migrate import run_migrate

    _enable_json(as_json)
    all_cfgs = load_all_configs(config_file)
    src_cfgs = [c for c in all_cfgs if c.db_type == DbType.MARIADB]
    dst_cfgs = [c for c in all_cfgs if c.db_type == DbType.POSTGRES]

    if not src_cfgs:
        _fail(
            "No MariaDB source config found. "
            "Set MY_USERNAME and MY_HOST in .backup (multi-engine mode).",
            EXIT_FAILURE,
        )
    if not dst_cfgs:
        _fail(
            "No PostgreSQL target config found. "
            "Set PG_USERNAME and PG_HOST in .backup (multi-engine mode).",
            EXIT_FAILURE,
        )

    run_migrate(
        src_cfg=src_cfgs[0],
        dst_cfg=dst_cfgs[0],
        interactive=not no_interactive,
        source_db=source_db,
        target_db=target_db,
        target_schema=target_schema,
        batch_size=batch_size,
        parallel=parallel,
        dry_run=dry_run,
        validate=validate,
        validate_checksums=validate_checksums,
        fail_fast=fail_fast,
        unsigned_checks=unsigned_checks,
        enum_as_type=enum_as_type,
        skip_tables=list(skip_tables) or None,
        only_tables=list(only_tables) or None,
        report_file=report_file,
    )


if __name__ == "__main__":
    app()
