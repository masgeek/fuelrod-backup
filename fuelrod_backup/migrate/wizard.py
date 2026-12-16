"""Interactive migration wizard (follows backup.py _wizard_* style)."""

from __future__ import annotations

import sys

from rich.console import Console
from rich.panel import Panel

from .. import prompt as questionary
from ..adapters.mariadb import MariaDbAdapter
from ..notify import EXIT_ABORTED
from ..output import register

console = register(Console())


def _section(title: str) -> None:
    console.print()
    console.rule(f"[bold cyan]{title}[/]")
    console.print()


def _die(msg: str) -> None:
    console.print(f"[bold red]ERROR:[/] {msg}")
    sys.exit(1)


def _connect(cfg, adapter, *, title: str, engine: str, label: str, env_key: str) -> None:
    """Show the connection, offer to override it, then check it (exits when it cannot connect)."""
    _section(title)
    console.print(f"  Engine: [cyan]{engine}[/]")
    if cfg.use_docker:
        console.print(f"  Mode  : [cyan]Docker[/] — service '[bold]{cfg.service}[/]'")
    else:
        console.print(f"  Mode  : Direct — {cfg.host}:{cfg.port}")
    console.print(f"  User  : {cfg.user}")
    console.print()

    if questionary.confirm(f"Override {label.lower()} connection settings?", default=False).ask():
        if not cfg.use_docker:
            cfg.host = questionary.text(f"{label} host", default=cfg.host).ask() or cfg.host
            cfg.port = int(questionary.text(f"{label} port", default=str(cfg.port)).ask() or cfg.port)
        cfg.user = questionary.text(f"{label} username", default=cfg.user).ask() or cfg.user
        new_pass = questionary.password(f"{label} password (blank = keep current)").ask() or ""
        if new_pass:
            cfg.password = new_pass

    if not cfg.password:
        _die(f"{label} password is required. Set {env_key} in .backup.")

    try:
        questionary.check_connection_with_countdown(adapter.check_connection, cfg.connection_timeout)
    except TimeoutError as exc:
        _die(str(exc))
    console.print(f"[green]{label} connection OK.[/]")


def _ask_options() -> dict:
    """Schema, batch size, workers, validation and ENUM handling."""
    target_schema: str = questionary.text("Target PostgreSQL schema", default="public").ask() or "public"
    _section("Migration Options")
    batch_size = int(
        questionary.text("Batch size (rows per INSERT)", default="1000").ask() or "1000"
    )
    parallel = int(
        questionary.text("Parallel workers (tables)", default="4").ask() or "4"
    )
    validate = questionary.confirm("Validate row counts after migration?", default=True).ask()
    validate_checksums = False
    if validate:
        validate_checksums = questionary.confirm(
            "Also compare MD5 checksums? (slower)", default=False
        ).ask()

    _section("ENUM Handling")
    enum_choice = questionary.select(
        "How to handle ENUM columns?",
        choices=[
            questionary.Choice("TEXT + CHECK constraint (safe, no global type)", value="check"),
            questionary.Choice("CREATE TYPE enum (named PG enum type)", value="type"),
        ],
        default="check",
    ).ask()
    return dict(
        target_schema=target_schema,
        batch_size=batch_size,
        parallel=parallel,
        validate=validate,
        validate_checksums=validate_checksums,
        enum_as_type=enum_choice == "type",
    )


def _print_summary(src_cfg, dst_cfg, src_db: str, dst_db: str, options: dict) -> None:
    _section("Migration Summary")
    console.print(f"  Source     : mariadb://{src_cfg.user}@{src_cfg.host}:{src_cfg.port}/{src_db}")
    console.print(f"  Target     : postgres://{dst_cfg.user}@{dst_cfg.host}:{dst_cfg.port}/{dst_db}")
    console.print(f"  Schema     : {options['target_schema']}")
    console.print(f"  Batch size : {options['batch_size']}")
    console.print(f"  Workers    : {options['parallel']}")
    console.print(f"  Validate   : {options['validate']} (checksums: {options['validate_checksums']})")
    console.print(f"  ENUM mode  : {'CREATE TYPE' if options['enum_as_type'] else 'TEXT + CHECK'}")
    console.print()


def run_migrate_wizard(src_cfg, dst_cfg) -> tuple:
    """Interactive wizard — returns (src_db, dst_db, options_dict) or exits."""
    from ..adapters.postgres import PostgresAdapter

    console.print(Panel(
        "[bold cyan]MariaDB → PostgreSQL Migration Wizard[/]",
        expand=False,
    ))
    src_adapter = MariaDbAdapter(src_cfg)
    _connect(src_cfg, src_adapter, title="Source Connection (MariaDB)", engine="mariadb", label="Source",
             env_key="MY_PASSWORD")
    _connect(dst_cfg, PostgresAdapter(dst_cfg), title="Target Connection (PostgreSQL)", engine="postgres",
             label="Target", env_key="PG_PASSWORD")

    _section("Select Source Database")
    all_dbs = src_adapter.list_databases()
    if not all_dbs:
        _die("No databases found on MariaDB server.")
    src_db: str = questionary.select("Source database to migrate", choices=all_dbs).ask()

    _section("Target Database")
    dst_db = questionary.text("Target PostgreSQL database name", default=src_db).ask() or src_db

    options = _ask_options()
    _print_summary(src_cfg, dst_cfg, src_db, dst_db, options)

    if not questionary.confirm(
        "[bold red]Proceed? This will write data to the target PostgreSQL database.[/]",
        default=False,
    ).ask():
        console.print("[yellow]Aborted.[/]")
        sys.exit(EXIT_ABORTED)
    return src_db, dst_db, options
