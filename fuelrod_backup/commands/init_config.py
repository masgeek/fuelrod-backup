"""The init command: full wizard for single- and multi-engine configs."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Annotated

import typer
from rich.panel import Panel

from ..config import load_config
from ..notify import EXIT_USAGE
from .common import (
    _JSON_OPT,
    _enable_json,
    _fail,
    console,
)
from .config_files import _write_config
from .init_prompts import (
    _init_generic_remote,
    _init_replace_window,
    _init_s3_remote,
    _run_advanced,
    _save_pull_source,
    _save_remote_target,
)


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
    from .. import prompt as q
    from ..config import _find_config_file, _parse_env_file, user_config_dir
    from ..settings import SECTIONS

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


def _print_settings(output: Path, as_json: bool) -> None:
    """`init --list`: every setting, where it is configured, its current value and its default."""
    from rich.table import Table

    from .. import settings as st
    from ..config import _parse_env_file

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


_ENGINE_LABELS = {
    "postgres": "PostgreSQL",
    "mariadb":  "MariaDB / MySQL",
    "mssql":    "Microsoft SQL Server",
}
_ENGINE_COMMENTS = {
    "postgres": "PostgreSQL (PG_*)",
    "mariadb":  "MariaDB / MySQL (MY_*)",
    "mssql":    "MSSQL (MS_*)",
}


def _ask_engines(q, prefixes: dict[str, str], existing_raw: dict[str, str]) -> list[str]:
    """Which engines to configure; those already present in the file are pre-selected."""
    active = {e for e, p in prefixes.items() if any(k.startswith(p) for k in existing_raw)}

    console.print()
    console.rule("[bold cyan]Engines to configure[/]")
    default_active = active or {"postgres"}
    selected_engines: list[str] = q.checkbox(
        "Select engines (Space to toggle, Enter to confirm)",
        choices=[
            q.Choice(title=_ENGINE_LABELS[e], value=e, checked=(e in default_active))
            for e in prefixes
        ],
    ).ask() or []

    if not selected_engines:
        console.print("[yellow]No engines selected — aborted.[/]")
        raise typer.Exit(0)
    return selected_engines


def _ask_shared_settings(q, output: Path, existing_raw: dict[str, str]) -> tuple[str, bool, int, int]:
    """BASE_DIR, COMPRESS_FILE, KEEP_DAYS and CONNECTION_TIMEOUT shared by every engine."""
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
    return base_dir, compress, keep_days, conn_timeout


def _print_multi_engine_summary(
        output: Path, selected_engines: list[str], engine_settings: dict[str, dict[str, str]],
        base_dir: str, compress: bool, keep_days: int, conn_timeout: int,
) -> None:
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


def _multi_engine_lines(
        updating: bool, prefixes: dict[str, str], selected_engines: list[str],
        engine_settings: dict[str, dict[str, str]], base_dir: str, compress: bool, keep_days: int, conn_timeout: int,
) -> list[str]:
    """The .backup file content for the multi-engine wizard."""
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
        lines += [f"# ── {_ENGINE_COMMENTS[engine]} ──────────────────────────────────────"]
        for short, val in engine_settings[engine].items():
            lines.append(f"{prefix}{short}={val}")
        lines.append("")
    return lines


def _offer_offsite_remote(q, output: Path, updating: bool, existing_raw: dict[str, str]) -> list[str]:
    """Optionally configure an off-site sync remote; returns the config lines to append."""
    lines: list[str] = []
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
            keys = _init_s3_remote(q, output, updating, existing_raw)
        else:
            keys = _init_generic_remote(q, output, updating, existing_raw)
        for k, v in keys.items():
            lines.append(f"{k}={v}")
        if keys:
            lines.append("")
    return lines


def _init_multi_engine(q, output: Path, updating: bool, existing_raw: dict[str, str]) -> None:
    from ..config import _ENGINE_PREFIXES

    prefixes = dict(_ENGINE_PREFIXES)  # {engine: prefix}
    selected_engines = _ask_engines(q, prefixes, existing_raw)

    engine_settings: dict[str, dict[str, str]] = {}
    for engine in selected_engines:
        prefix = prefixes[engine]
        console.print(f"\n[bold cyan]━━━ {_ENGINE_LABELS[engine]} ({prefix}*) ━━━[/]")
        engine_settings[engine] = _collect_engine_settings(q, engine, prefix, existing_raw)

    base_dir, compress, keep_days, conn_timeout = _ask_shared_settings(q, output, existing_raw)
    _print_multi_engine_summary(
        output, selected_engines, engine_settings, base_dir, compress, keep_days, conn_timeout,
    )

    action = "Update" if updating else "Write"
    if not q.confirm(f"{action} config file?", default=True).ask():
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(0)

    lines = _multi_engine_lines(
        updating, prefixes, selected_engines, engine_settings, base_dir, compress, keep_days, conn_timeout,
    )
    lines += _offer_offsite_remote(q, output, updating, existing_raw)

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


@dataclass
class _SingleEngineAnswers:
    """Everything the single-engine wizard asks for."""

    db_type: str
    use_docker: bool
    service: str
    host: str
    port: str
    username: str
    password: str
    base_dir: str
    compress: bool
    keep_days: int
    conn_timeout: int
    binaries: dict[str, str]  # engine-specific settings, in file order


def _ask_single_engine(q, output: Path, updating: bool, existing_cfg) -> _SingleEngineAnswers:
    """Run the prompts (engine, connection, credentials, storage, advanced) with the existing values as defaults."""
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
        binaries = {"PG_DUMP_CMD": pg_dump_cmd, "PG_RESTORE_CMD": pg_restore_cmd}
    elif db_type == "mariadb":
        mysql_dump_cmd = q.text("Dump command (MYSQL_DUMP_CMD)",   default=ex_mysql_dump).ask() or ex_mysql_dump
        mysql_cmd      = q.text("Client command (MYSQL_CMD)",       default=ex_mysql_cmd).ask()  or ex_mysql_cmd
        binaries = {"MYSQL_DUMP_CMD": mysql_dump_cmd, "MYSQL_CMD": mysql_cmd}
    else:
        mssql_backup_dir = q.text(
            "Backup directory inside container (MSSQL_BACKUP_DIR)",
            default=ex_mssql_dir,
        ).ask() or ex_mssql_dir
        binaries = {"MSSQL_BACKUP_DIR": mssql_backup_dir}

    return _SingleEngineAnswers(
        db_type=db_type, use_docker=use_docker, service=service, host=host, port=port, username=username,
        password=password, base_dir=base_dir, compress=compress, keep_days=keep_days, conn_timeout=conn_timeout,
        binaries=binaries,
    )


def _print_single_engine_summary(output: Path, a: _SingleEngineAnswers) -> None:
    console.print()
    console.print(Panel("[bold]Config summary[/]", expand=False))
    console.print(f"  Output file   : [bold]{output}[/]")
    console.print(f"  Engine        : [cyan]{a.db_type}[/]")
    console.print(f"  Mode          : {'Docker — ' + a.service if a.use_docker else f'Direct — {a.host}:{a.port}'}")
    console.print(f"  User          : {a.username}")
    console.print(f"  Password      : {'(set)' if a.password else '[red]NOT SET[/]'}")
    console.print(f"  Backup dir    : {a.base_dir}/{a.db_type}/")
    console.print(f"  Compress      : {a.compress}")
    console.print(f"  Retain        : {a.keep_days} days")
    console.print(f"  Timeout       : {a.conn_timeout}s")
    console.print()


_BINARIES_HEADER = {
    "postgres": "# ── PostgreSQL binaries (on PATH or inside container) ───────────",
    "mariadb": "# ── MariaDB / MySQL binaries ────────────────────────────────────",
    "mssql": "# ── MSSQL ───────────────────────────────────────────────────────",
}


def _single_engine_lines(updating: bool, a: _SingleEngineAnswers) -> list[str]:
    """The .backup file content for the single-engine wizard."""
    lines: list[str] = [
        "# fuelrod-backup configuration",
        f"# {'Updated' if updating else 'Generated'} by: fuelrod-backup init",
        "#",
        "# Place this file in the directory you run fuelrod-backup from,",
        "# or pass it explicitly with: fuelrod-backup --config /path/to/.backup",
        "",
        f"DB_TYPE={a.db_type}",
        "",
        "# ── Connection ──────────────────────────────────────────────────",
        f"DB_USERNAME={a.username}",
        f"DB_PASSWORD={a.password}",
        f"DB_HOST={a.host}",
        f"DB_PORT={a.port}",
        "",
        "# ── Docker ──────────────────────────────────────────────────────",
        f"USE_DOCKER={'true' if a.use_docker else 'false'}",
        f"SERVICE={a.service}",
        "",
        "# ── Backup storage ──────────────────────────────────────────────",
        f"BASE_DIR={a.base_dir}",
        f"COMPRESS_FILE={'true' if a.compress else 'false'}",
        f"KEEP_DAYS={a.keep_days}",
        "",
        "# ── Timeouts ────────────────────────────────────────────────────",
        f"CONNECTION_TIMEOUT={a.conn_timeout}",
        "",
        _BINARIES_HEADER[a.db_type if a.db_type in _BINARIES_HEADER else "mssql"],
        *(f"{key}={value}" for key, value in a.binaries.items()),
        "",
    ]
    return lines


def _init_single_engine(q, output: Path, updating: bool, existing_cfg, existing_raw: dict[str, str]) -> None:
    answers = _ask_single_engine(q, output, updating, existing_cfg)
    _print_single_engine_summary(output, answers)

    action = "Update" if updating else "Write"
    if not q.confirm(f"{action} config file?", default=True).ask():
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(0)

    lines = _single_engine_lines(updating, answers)

    lines += _offer_offsite_remote(q, output, updating, existing_raw)

    _write_config(output, lines, updating)
