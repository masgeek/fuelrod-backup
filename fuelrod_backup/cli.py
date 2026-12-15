"""Typer CLI entry point: `fuelrod-backup backup` and `fuelrod-backup restore`."""

from __future__ import annotations

import sys
from importlib.metadata import version as _pkg_version
from pathlib import Path
from typing import Annotated

import typer

from .commands.backup_restore import (
    backup,
    restore,
)
from .commands.common import (
    _JSON_OPT,
    _enable_json,
    _validate_db_type,
    console,
)
from .commands.config_files import _list_key_for, _update_config_keys, _write_config
from .commands.incremental import (
    incremental_check_cmd,
    incremental_scan_cmd,
)
from .commands.init_config import (
    init_config,
)
from .commands.init_prompts import (
    _init_generic_remote,
    _init_rclone_target,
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
from .notify import EXIT_ABORTED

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


init_app.callback(invoke_without_command=True)(init_config)


# ──────────────────────────────────────────────────────────────────────────────
#  init helpers
# ──────────────────────────────────────────────────────────────────────────────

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
