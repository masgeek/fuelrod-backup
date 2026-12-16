"""Helpers shared by every command module: option definitions, console, JSON/fail/TTY/config helpers."""

from __future__ import annotations

import sys
from pathlib import Path

import typer
from rich.console import Console

from ..config import DbType, load_all_configs, load_config
from ..notify import EXIT_USAGE
from ..output import enable_json, error, json_enabled, register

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


def _engine_cfgs(config_file: Path | None, db_type: str | None, use_docker: bool | None = None) -> list:
    """One config per configured engine, or just *db_type* when given. Never prompts."""
    if db_type is not None:
        cfgs = [load_config(config_file, db_type_override=db_type)]
    else:
        cfgs = load_all_configs(config_file)
    for c in cfgs:
        _apply_docker_override(c, use_docker)
    return cfgs


def _stdin_is_tty() -> bool:
    return sys.stdin.isatty()


def _choose_backup_dirs(cfg, explicit: list[Path] | None, *, question: str, ask: bool = True) -> list[Path]:
    """Which local backup folders a command works on.

    Explicit `--dir` values win. Otherwise BASE_DIR, and on a terminal with other local RESTORE_DIRS configured a
    checkbox (BASE_DIR ticked) offers the rest. Cancelling exits 4; ticking nothing is a usage error.
    """
    from ..config import looks_remote
    from ..notify import EXIT_ABORTED, EXIT_FAILURE

    if explicit:
        locations = [Path(d).expanduser() for d in explicit]
    else:
        locations = [Path(cfg.base_dir)] if cfg.base_dir else []
        others = [r for r in cfg.restore_roots() if not looks_remote(r) and Path(r) != Path(cfg.base_dir or "")]
        if others and ask and not json_enabled() and _stdin_is_tty():
            from .. import prompt as q

            roots = [cfg.base_dir, *others] if cfg.base_dir else others
            picked = q.checkbox(
                question, choices=[q.Choice(r, value=r, checked=(r == cfg.base_dir)) for r in roots],
            ).ask()
            if picked is None:
                console.print("[yellow]Aborted.[/]")
                raise typer.Exit(code=EXIT_ABORTED)
            if not picked:
                _fail("No folder chosen.", EXIT_USAGE)
            locations = [Path(r) for r in picked]
    if not locations:
        _fail("No backup folder: set BASE_DIR or pass --dir.", EXIT_FAILURE)
    for loc in locations:
        if not loc.is_dir():
            _fail(f"Backup directory not found: {loc}", EXIT_FAILURE)
    return locations
