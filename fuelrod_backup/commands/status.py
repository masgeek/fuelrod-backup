"""Read-only inspection commands: list, remotes, doctor, verify and the connection test."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from ..config import load_config
from ..engine_select import load_config_choosing_engine as _choose_cfg
from ..notify import EXIT_FAILURE, EXIT_USAGE
from ..output import emit, json_enabled
from .common import (
    _CONFIG_OPT,
    _DB_TYPE_OPT,
    _DOCKER_OPT,
    _JSON_OPT,
    _choose_backup_dirs,
    _enable_json,
    _engine_cfgs,
    _fail,
    _validate_db_type,
    console,
)


def remotes_cmd(
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """List the rclone remotes on this host, their type, and which settings use them."""
    from ..remotes import collect
    from ..storage import rclone_available, rclone_bin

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
    from ..catalog import list_backups
    from ..fileutil import human_size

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
    from ..doctor import run_doctor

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
        directory: Annotated[
            list[Path],
            typer.Option(
                "--dir", "-D",
                help="Backup folder to verify instead of BASE_DIR (repeatable). With RESTORE_DIRS set, a terminal "
                     "run asks which folder(s) to verify.",
            ),
        ] = [],
        missing: Annotated[
            bool,
            typer.Option(
                "--missing",
                help="Check what is absent instead of what is corrupt: databases with no backup (or a stale one), "
                     "missing manifests, empty files, and incremental chains without their base or increments.",
            ),
        ] = False,
        max_age: Annotated[
            str,
            typer.Option("--max-age", help="With --missing: warn when a database's newest backup is older than this "
                                           "(e.g. 36h, 2d; 0 = never)."),
        ] = "2d",
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Verify that backup files on disk are actually restorable.

    Checks each artifact under BASE_DIR: gzip/zip integrity, SQL headers,
    SQL Server backup headers, and — when pg_restore is available — the
    PostgreSQL table of contents. Exits non-zero if any artifact fails.
    --missing looks for what is absent instead (exit 3 when something is).
    """
    from ..verify import run_verify

    _enable_json(as_json)
    _validate_db_type(db_type)
    if missing:
        from ..completeness import run_missing
        from ..config import parse_duration

        try:
            age = parse_duration(max_age) if max_age.strip() not in ("0", "") else 0
        except ValueError as exc:
            _fail(f"--max-age: {exc}", EXIT_USAGE)
        cfg = _choose_cfg(config_file, engine or db_type, interactive=not as_json, loader=load_config)
        code = 0
        for here in _each_location(cfg, directory):
            code = run_missing(here, databases=list(databases) or None, max_age=age) or code
        if code:
            raise typer.Exit(code=code)
        return
    if restore_test:
        from ..restoretest import run_restore_test

        cfg = _choose_cfg(config_file, engine or db_type, interactive=not as_json, loader=load_config)
        code = run_restore_test(cfg, database=databases[0] if databases else None)
        if code:
            raise typer.Exit(code=code)
        return
    cfg = load_config(config_file, db_type_override=db_type)
    if engine:
        _validate_db_type(engine)
    code = 0
    for here in _each_location(cfg, directory):
        code = run_verify(
            here,
            engine=engine,
            project=project,
            database=databases[0] if databases else None,
            latest_only=latest,
            checksum=checksum,
            deep=deep,
            parallel=parallel,
        ) or code
    if code:
        raise typer.Exit(code=code)


def _each_location(cfg, directory: list[Path]):
    """One config per backup folder to check: --dir values, else BASE_DIR (a terminal run may pick several)."""
    import dataclasses

    locations = _choose_backup_dirs(cfg, directory or None, question="Which backup folder(s) should be verified?")
    if len(locations) > 1 and json_enabled():
        _fail("--json works with a single backup folder; pass one --dir.", EXIT_USAGE)
    for loc in locations:
        if len(locations) > 1 and not json_enabled():
            console.print(f"\n[bold cyan]═══ {loc} ═══[/]")
        yield dataclasses.replace(cfg, base_dir=str(loc))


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
    from ..adapters import get_adapter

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
