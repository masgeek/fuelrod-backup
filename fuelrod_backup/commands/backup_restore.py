"""backup and restore commands (and their flag helpers)."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from ..config import Config, load_all_configs, load_config
from ..engine_select import load_config_choosing_engine as _choose_cfg
from ..notify import EXIT_FAILURE, EXIT_USAGE
from ..output import emit, json_enabled
from .common import (
    _CONFIG_OPT,
    _DB_TYPE_OPT,
    _DOCKER_OPT,
    _JSON_OPT,
    _apply_docker_override,
    _enable_json,
    _fail,
    _validate_db_type,
    console,
)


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
        full: Annotated[
            bool,
            typer.Option(
                "--full",
                help="Start a new incremental chain: every incremental database in this run gets a full dump "
                     "instead of an increment, and its old chain is retired. Narrow it with --db.",
            ),
        ] = False,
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
    from ..backup import run_backup, run_parallel_backup

    _validate_db_type(db_type)
    _enable_json(as_json)
    if dry_run:
        _backup_dry_run(
            config_file, db_type, list(databases), exclude_db, incremental_db, incremental_schema,
            replace_within, replace, use_docker, full,
        )
        return
    if all_engines:
        configs = load_all_configs(config_file)
        for cfg in configs:
            _apply_docker_override(cfg, use_docker)
            _apply_incremental_dbs(cfg, incremental_db, incremental_schema)
            cfg.exclude_databases_cli = list(dict.fromkeys(exclude_db))
            _apply_replace_window(cfg, replace_within, replace)
            _apply_force_full(cfg, full)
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
    _apply_force_full(cfg, full)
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
        upto: Annotated[
            str | None,
            typer.Option(
                "--incremental-upto",
                help="Apply the chain only up to this increment (file name from the database folder) to restore "
                     "to an earlier point; implies --incremental-chain. Without it, interactive restore asks.",
            ),
        ] = None,
        only: Annotated[
            bool,
            typer.Option(
                "--incremental-only",
                help="Restore just the increment given as --file, on its own: no base, no earlier increments, "
                     "nothing dropped. The target database must already exist (not available for SQL Server).",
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
    from ..restore import choose_restore_root, run_restore

    _validate_db_type(db_type)
    _enable_json(as_json)
    prompt_root = not no_interactive and not as_json
    source = from_dir or None

    def stage_remote(cfg_: Config) -> None:
        """A remote root is downloaded (newest backups only) into a temporary folder the wizard then reads."""
        from ..config import looks_remote
        from ..restore_source import stage_remote_root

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
    if (upto or only) and len(databases) > 1:
        _fail("--incremental-upto / --incremental-only name one file, so they work with a single --db.", EXIT_USAGE)
    if only and (upto or chain):
        _fail("--incremental-only restores one increment alone; drop --incremental-chain / --incremental-upto.",
              EXIT_USAGE)
    if only and no_interactive and not file_name:
        _fail("--incremental-only needs --file naming the increment.", EXIT_USAGE)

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
        incremental_upto=upto,
        increment_only=only,
        force=force,
        safety_dump=safety_dump,
    )


def _apply_replace_window(cfg, within: str | None, replace: bool | None) -> None:
    """--replace / --no-replace / --replace-within DURATION: how recent an earlier full backup must be to go."""
    from ..config import DEFAULT_REPLACE_WINDOW, parse_duration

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


def _apply_force_full(cfg, full: bool) -> None:
    """--full: incremental databases start a new chain with a full dump (other databases are always full)."""
    cfg.force_full = bool(full)
    if full and not cfg.incremental:
        console.print(f"[dim]--full: incremental backups are off for {cfg.db_type.value}, every backup is full.[/]")


def _backup_dry_run(
    config_file, db_type, databases, exclude_db, incremental_db, incremental_schema,
    replace_within, replace, use_docker, full=False,
) -> None:
    """`backup --dry-run`: the plan for every configured engine (or just --db-type), nothing changed."""
    from ..adapters import get_adapter
    from ..backup_plan import plan_engine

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
        cfg.force_full = bool(full)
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

    from ..backup import _human_interval as _interval_text
    from ..backup_plan import EXCLUDED, FULL, INCREMENT, NOT_SELECTED, SKIP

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
