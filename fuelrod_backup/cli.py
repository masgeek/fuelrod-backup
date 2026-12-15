"""Typer CLI entry point: the `app`, its callback and the registration of every command.

The command bodies live in `fuelrod_backup.commands.*`; this module only wires them together."""

from __future__ import annotations

import sys
from importlib.metadata import version as _pkg_version
from typing import Annotated

import typer

from .commands.backup_restore import (
    backup,
    restore,
)
from .commands.common import (
    _JSON_OPT,
    _enable_json,
)
from .commands.incremental import (
    incremental_check_cmd,
    incremental_scan_cmd,
)
from .commands.init_config import (
    init_config,
)
from .commands.init_focused import (
    databases_init,
    incremental_init,
    pull_init,
    push_init,
    register_init_features,
    restore_init,
    sync_init,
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

# ── Commands (registration order is the order shown by --help) ───────────────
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

# `init`: the bare group runs the full wizard, the subcommands are focused ones.
init_app.callback(invoke_without_command=True)(init_config)
init_app.command("databases")(databases_init)
init_app.command("incremental")(incremental_init)
init_app.command("restore")(restore_init)
init_app.command("sync")(sync_init)
init_app.command("pull")(pull_init)
init_app.command("push")(push_init)
register_init_features(init_app)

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
