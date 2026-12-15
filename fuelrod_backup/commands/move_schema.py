"""The move-schema command."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from ..config import load_config
from ..notify import EXIT_ABORTED, EXIT_FAILURE, EXIT_USAGE
from ..output import emit, json_enabled
from .common import (
    _CONFIG_OPT,
    _JSON_OPT,
    _enable_json,
    _fail,
    _stdin_is_tty,
    console,
)


def _ask_move_choices(
        adapter, databases: list[str], schema: str | None, source: str | None, target: str | None,
        create_db: bool, new_name: str | None, drop_source: bool, ask_drop: bool,
) -> tuple[str, str, str, bool, str | None, bool]:
    """Prompt for whatever was not given; returns (schema, source, target, create_db, new_name, drop_source)."""
    from .. import prompt as q
    from ..fileutil import human_size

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
    return schema, source, target, create_db, new_name, drop_source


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
    from ..adapters import get_adapter
    from ..lock import LockError, run_lock
    from ..move_schema import MoveAborted, MoveError, Ops, move_schema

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
        schema, source, target, create_db, new_name, drop_source = _ask_move_choices(
            adapter, databases, schema, source, target, create_db, new_name, drop_source, ask_drop,
        )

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
    _report_move(rep, schema, source, target, new_name, dry_run)


def _report_move(rep, schema: str, source: str, target: str, new_name: str | None, dry_run: bool) -> None:
    """Print (or emit) the outcome; exits 1 when the report lists problems."""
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
