"""Incremental-backup commands: incremental check and incremental scan."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from ..notify import EXIT_ABORTED, EXIT_FAILURE, EXIT_USAGE, EXIT_VERIFY_FAILED
from ..output import emit, json_enabled
from .common import (
    _CONFIG_OPT,
    _DB_TYPE_OPT,
    _JSON_OPT,
    _enable_json,
    _engine_cfgs,
    _fail,
    _stdin_is_tty,
    _validate_db_type,
    console,
)
from .config_files import _list_key_for, _update_config_keys


def _scan_databases(cfg, adapter, given: list[str]) -> list[str]:
    """
    Databases for `incremental check` / `incremental scan`: every database on the server (BACKUP_EXCLUDE_DATABASES
    still applies; BACKUP_DATABASES does not), or only those named with --db.
    """
    from ..backup import _resolve_databases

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
    from ..adapters import get_adapter
    from ..incremental_check import BLOCKED, NEEDS_FULL, check_engine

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
    from .. import prompt as q
    from ..incremental_scan import SKIPPED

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
    from ..config import _find_config_file, user_config_dir
    from ..incremental_scan import CANDIDATE, UNVERIFIED
    from ..quota import parse_size

    _enable_json(as_json)
    _validate_db_type(db_type)
    try:
        override = parse_size(min_size) if min_size else None
    except ValueError as exc:
        _fail(f"--min-size: {exc}", EXIT_USAGE)
    results = _scan_engines(config_file, db_type, databases, override)

    rows = [d for r in results for d in r["databases"]]
    for r in results:
        for d in r["databases"]:
            d["engine"] = r["engine"]  # the rows are edited in place by the schema questions
    picked = [d for d in rows if d["status"] == CANDIDATE]
    unverified = [d for d in rows if d["status"] == UNVERIFIED]
    target = (config_file or _find_config_file() or (user_config_dir() / ".backup")) if apply else None
    if not json_enabled():
        _print_incremental_scan(results)
    changes = _plan_scan_changes(results, picked, target, yes) if apply and picked else {}
    if apply and not json_enabled():
        _print_not_applied(rows)
        _print_changes(target, changes)
    written = bool(changes) and _write_scan_changes(target, changes, yes)
    failed = apply and bool(unverified) and not picked
    if json_enabled():
        emit({
            "command": "incremental-scan", "status": "fail" if failed else "ok", "engines": results,
            "applied": written, "config": str(target) if target else None, "changes": changes,
        })
    else:
        _print_scan_outcome(target, apply, written, bool(picked), bool(unverified))
    if failed:
        raise typer.Exit(code=EXIT_VERIFY_FAILED)


def _scan_engines(
        config_file: Path | None, db_type: str | None, databases: list[str], override: int | None,
) -> list[dict]:
    """Size every configured engine that can report schema sizes (exits when none can)."""
    from ..adapters import get_adapter
    from ..incremental_scan import scan_engine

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
    return results


def _plan_scan_changes(results: list[dict], picked: list[dict], target: Path, yes: bool) -> dict[str, str]:
    """The config keys --apply would change (after asking which schemas to track, on a terminal)."""
    from ..config import _parse_env_file
    from ..incremental_scan import plan_changes

    if not target.is_file():
        _fail(f"No config file at {target}; run `fuelrod-backup init` first or pass --config.", EXIT_USAGE)
    if not yes and not json_enabled() and _stdin_is_tty():
        _confirm_schemas(picked)  # a database with several schemas: the user decides which are tracked
    current = _parse_env_file(target)
    return {k: v for k, v in plan_changes(results, current, _list_key_for).items() if current.get(k, "") != v}


def _print_not_applied(rows: list[dict]) -> None:
    from ..incremental_scan import SKIPPED, UNVERIFIED

    for d in (r for r in rows if r["status"] in (UNVERIFIED, SKIPPED)):
        what = ", ".join(d["candidate_schemas"]) if d.get("unit", "schema") == "schema" else "whole database"
        why = "; ".join(d["problems"]) or "no schema chosen"
        console.print(f"[yellow]Not applied:[/] {d['engine']}/{d['database']} ({what}) — {why}")


def _print_changes(target: Path | None, changes: dict[str, str]) -> None:
    if changes:
        console.print(f"\n[bold]Changes for {target}:[/]")
        for key, value in changes.items():
            console.print(f"  {key}={value or '(removed)'}")


def _write_scan_changes(target: Path, changes: dict[str, str], yes: bool) -> bool:
    """Confirm (unless --yes), back up the config file and merge the changes in. Returns True once written."""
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
    return True


def _print_scan_outcome(
        target: Path | None, apply: bool, written: bool, has_picked: bool, has_unverified: bool,
) -> None:
    if written:
        console.print(f"\n[green]✓ Config updated: {target}[/]  The next backup of these databases is a full dump.")
    elif apply and not has_picked and not has_unverified:
        console.print("\n[dim]Nothing to apply: no schema reaches the threshold.[/]")
    elif apply and has_picked:
        console.print("\n[dim]Already configured: the config file needs no changes.[/]")
    elif not apply and has_picked:
        console.print("\n[dim]Run again with --apply to switch these on.[/]")


def _print_incremental_scan(results: list[dict]) -> None:
    from rich.table import Table

    from ..fileutil import human_size
    from ..incremental_scan import BELOW, CANDIDATE, UNVERIFIED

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

    from ..incremental_check import BLOCKED, DISABLED, EXCLUDED, NEEDS_FULL, READY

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
