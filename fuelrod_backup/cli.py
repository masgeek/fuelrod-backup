"""Typer CLI entry point: `fuelrod-backup backup` and `fuelrod-backup restore`."""

from __future__ import annotations

import sys
from importlib.metadata import version as _pkg_version
from pathlib import Path
from typing import Annotated

import typer
from rich.panel import Panel

from .commands.backup_restore import (
    backup,
    restore,
)
from .commands.common import (
    _JSON_OPT,
    _enable_json,
    _fail,
    _validate_db_type,
    console,
)
from .commands.config_files import _list_key_for, _update_config_keys, _write_config
from .commands.incremental import (
    incremental_check_cmd,
    incremental_scan_cmd,
)
from .commands.init_prompts import (
    _init_generic_remote,
    _init_rclone_target,
    _init_replace_window,
    _init_s3_remote,
    _pick_databases,
    _run_advanced,
    _save_pull_source,
    _save_remote_target,
)
from .commands.maintenance import (
    create,
    drop,
    exec_cmd,
    n8n_backup_cmd,
    n8n_restore_cmd,
    purge_cmd,
    quota_cmd,
    wal_prune_cmd,
)
from .commands.migrate_db import migrate
from .commands.move_schema import move_schema_cmd
from .commands.schedule import schedule_cmd
from .commands.status import doctor, list_cmd, remotes_cmd, test_connection, verify
from .commands.transfer import pull_cmd, sync_cmd
from .config import load_config
from .notify import EXIT_ABORTED, EXIT_USAGE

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

app.command()(backup)


app.command()(restore)


app.command("purge")(purge_cmd)


app.command("remotes")(remotes_cmd)


app.command("list")(list_cmd)


app.command("schedule")(schedule_cmd)


app.command("exec", context_settings={"allow_extra_args": True, "ignore_unknown_options": True})(exec_cmd)


app.command("doctor")(doctor)


app.command("incremental-check", hidden=True, help="Alias of `incremental check`.")(incremental_check_cmd)


app.command("incremental-scan", hidden=True, help="Alias of `incremental scan`.")(incremental_scan_cmd)


app.command("verify")(verify)


app.command("drop")(drop)


app.command("create")(create)


app.command("test")(test_connection)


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


app.command("n8n-backup")(n8n_backup_cmd)


app.command("n8n-restore")(n8n_restore_cmd)


app.command("quota")(quota_cmd)


app.command("pull")(pull_cmd)


app.command("move-schema")(move_schema_cmd)


app.command("wal-prune")(wal_prune_cmd)


app.command("sync")(sync_cmd)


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


app.command("migrate")(migrate)


if __name__ == "__main__":
    app()
