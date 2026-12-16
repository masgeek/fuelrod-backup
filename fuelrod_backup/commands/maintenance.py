"""Housekeeping commands: purge, drop, create, exec, n8n backup/restore, quota and wal-prune."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Annotated

import typer

from ..config import load_all_configs, load_config
from ..engine_select import load_config_choosing_engine as _choose_cfg
from ..notify import EXIT_ABORTED, EXIT_FAILURE, EXIT_USAGE
from ..output import emit, error, json_enabled, warn
from .common import (
    _CONFIG_OPT,
    _DB_TYPE_OPT,
    _DOCKER_OPT,
    _JSON_OPT,
    _RCLONE_OPT,
    _apply_docker_override,
    _enable_json,
    _fail,
    _validate_db_type,
    console,
)


def purge_cmd(
        engine: Annotated[
            list[str],
            typer.Option("--engine", "-e", help="Restrict to this engine (repeatable): postgres | mariadb | mssql."),
        ] = [],
        database: Annotated[
            list[str],
            typer.Option("--db", "-d", help="Restrict to this database folder (repeatable)."),
        ] = [],
        older_than: Annotated[
            int | None,
            typer.Option("--older-than", min=0, help="Delete backups older than N days."),
        ] = None,
        keep_last: Annotated[
            int | None,
            typer.Option("--keep-last", min=0, help="Keep the newest N backups of each database, delete the rest."),
        ] = None,
        everything: Annotated[
            bool,
            typer.Option("--all", help="Delete every backup in scope, including live incremental chains."),
        ] = False,
        include_incremental: Annotated[
            bool,
            typer.Option(
                "--include-incremental",
                help="Also purge databases that are backed up incrementally (they are skipped by default).",
            ),
        ] = False,
        directory: Annotated[
            list[Path],
            typer.Option(
                "--dir", "-D",
                help="Backup folder to purge (repeatable). Default: BASE_DIR; on a terminal with RESTORE_DIRS set, "
                     "you are asked which of those folders to purge.",
            ),
        ] = [],
        dry_run: Annotated[bool, typer.Option("--dry-run", help="Show what would be deleted and exit.")] = False,
        yes: Annotated[bool, typer.Option("--yes", "-y", help="Do not ask for confirmation.")] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Delete local backups: by age, by count, or everything in scope (never touches the remote).

    Pick at least one of --older-than, --keep-last or --all. --older-than and --keep-last combine: a backup
    goes only if it is old enough AND outside the newest N. Databases that are backed up incrementally
    are skipped entirely (--include-incremental to purge them; then a live chain is kept unless --all).
    Backups that were never synced off-site are deleted too, so check `list` first.
    """
    from ..backup import _active_chain_files
    from ..fileutil import find_empty_dirs, human_size
    from ..lock import LockError, run_lock
    from ..manifest import write_local
    from ..purge import _stamp, build_plan, collect, delete_plan, find_orphan_manifests, incremental_databases

    _enable_json(as_json)
    for name in engine:
        _validate_db_type(name)
    if older_than is None and keep_last is None and not everything:
        _fail("Say what to purge: --older-than DAYS, --keep-last N or --all.", EXIT_USAGE)
    if everything and (older_than is not None or keep_last is not None):
        _fail("--all cannot be combined with --older-than or --keep-last.", EXIT_USAGE)
    cfg = load_config(config_file)
    from ..config import looks_remote

    if directory:
        locations = [Path(d).expanduser() for d in directory]
    else:
        locations = [Path(cfg.base_dir)] if cfg.base_dir else []
        others = [r for r in cfg.restore_roots() if not looks_remote(r) and Path(r) != Path(cfg.base_dir or "")]
        if others and not yes and not json_enabled() and sys.stdin.isatty():
            from .. import prompt as q

            roots = [cfg.base_dir, *others] if cfg.base_dir else others
            picked = q.checkbox(
                "Which backup folder(s) should be purged?",
                choices=[q.Choice(r, value=r, checked=(r == cfg.base_dir)) for r in roots],
            ).ask()
            if picked is None:
                console.print("[yellow]Aborted — nothing was deleted.[/]")
                raise typer.Exit(code=EXIT_ABORTED)
            if not picked:
                _fail("No folder chosen.", EXIT_USAGE)
            locations = [Path(r) for r in picked]
    if not locations:
        _fail("No backup folder: set BASE_DIR or pass --dir.", EXIT_FAILURE)
    for loc in locations:
        if not loc.is_dir():
            _fail(f"Backup directory not found: {loc}", EXIT_FAILURE)

    payloads: list[dict] = []

    def _emit(payload: dict) -> None:
        if len(locations) > 1:
            payloads.append(payload)
        else:
            emit(payload)

    def _purge_one(base: Path) -> None:
        skip: set[tuple[str, str]] = set()
        if not include_incremental:
            try:
                configs = load_all_configs(config_file)
            except SystemExit:
                configs = [cfg]
            skip = incremental_databases(base, configs or [cfg])
        entries = collect(str(base), list(engine) or None, list(database) or None)
        plan = build_plan(
            entries, older_than_days=older_than, keep_last=keep_last, everything=everything,
            chain_files=_active_chain_files(base), skip_databases=skip,
        )
        plan.orphan_manifests = find_orphan_manifests(
            base, entries, plan, engines=set(engine), databases=set(database), skip_databases=skip,
        )
        skipped_names = [f"{eng}/{db}" for eng, db in sorted(plan.skipped)]

        # Empty folders go too, within the same engine/database scope as the files.
        if database:
            engines_in_scope = list(engine) or [p.name for p in base.iterdir() if p.is_dir()]
            folder_roots = [base / e / d for e in engines_in_scope for d in database]
        elif engine:
            folder_roots = [base / e for e in engine]
        else:
            folder_roots = [base]

        def _in_scope(path: Path) -> bool:
            return any(path == r or r in path.parents for r in folder_roots)

        going: set[Path] = set(plan.orphan_manifests)
        for e in plan.doomed:
            dump = Path(e.file)
            going.add(dump)
            going.update(dump.parent.glob(f"manifest_{_stamp(dump)}.txt"))
        empty_folders = [p for p in find_empty_dirs(base, going) if _in_scope(p)]

        def _clear_folders() -> int:
            removed_dirs = 0
            for folder in find_empty_dirs(base):  # deepest first
                if _in_scope(folder):
                    try:
                        folder.rmdir()
                        removed_dirs += 1
                    except OSError:
                        pass
            return removed_dirs

        def _delete(engines_involved: list[str]) -> list[Path]:
            try:
                from contextlib import ExitStack

                with ExitStack() as stack:
                    for name in engines_involved:
                        stack.enter_context(run_lock(str(base), name, "purge"))
                    return delete_plan(plan, base, everything=everything)
            except LockError as exc:
                _fail(str(exc), EXIT_FAILURE)

        def _refresh_manifest() -> None:
            if cfg.manifest:
                try:
                    write_local(base)
                except OSError as exc:
                    warn(f"could not update manifest.json: {exc}")

        orphans = len(plan.orphan_manifests)
        summary = {
            "command": "purge", "base_dir": str(base), "dry_run": dry_run,
            "files": len(plan.doomed), "bytes": plan.total_bytes, "protected": len(plan.protected),
            "skipped_incremental": skipped_names, "orphan_manifests": orphans, "empty_folders": len(empty_folders),
        }
        if not json_enabled():
            scope = ", ".join([*engine, *database]) or "every engine and database"
            console.print(f"[bold]Purging local backups in[/] {base}  [dim]({scope})[/]", soft_wrap=True)
            if skipped_names:
                console.print(
                    f"[dim]Skipping {len(skipped_names)} database(s) backed up incrementally: "
                    f"{', '.join(skipped_names)} (--include-incremental to purge them too).[/]"
                )
        extras = ", ".join(
            part for part in (
                f"{orphans} orphaned manifest file(s)" if orphans else "",
                f"{len(empty_folders)} empty folder(s)" if empty_folders else "",
            ) if part
        )

        if not plan.doomed:  # only leftovers (manifests of backups that are gone, empty folders), if anything
            if not extras:
                if json_enabled():
                    _emit({**summary, "status": "nothing-to-do"})
                else:
                    console.print("[green]Nothing to purge.[/]")
                return
            if dry_run:
                if json_enabled():
                    _emit({**summary, "status": "dry-run", "plan": [str(p) for p in plan.orphan_manifests]})
                else:
                    console.print(
                        f"[yellow]No backups to delete; {extras} in {base} would be removed.[/]", soft_wrap=True,
                    )
                return
            _delete(sorted({p.parent.parent.name for p in plan.orphan_manifests}))
            removed_folders = _clear_folders()
            _refresh_manifest()
            if json_enabled():
                _emit({**summary, "status": "ok", "removed": 0, "removed_folders": removed_folders})
            else:
                console.print(f"[green]✓[/] No backups to delete; removed {extras} from {base}.", soft_wrap=True)
            return

        if not json_enabled():
            from rich.table import Table

            table = Table(show_header=True, header_style="bold")
            for col in ("Engine", "Database", "File", "Size"):
                table.add_column(col, overflow="fold")
            for e in plan.doomed:
                table.add_row(e.engine, e.database, Path(e.file).name, human_size(e.size))
            console.print(table)
            kept = f"; {len(plan.protected)} kept as part of a live incremental chain." if plan.protected else "."
            console.print(
                f"[bold]{len(plan.doomed)} file(s), {human_size(plan.total_bytes)}[/] "
                f"would be deleted from {base}{kept}",
                soft_wrap=True,
            )
            if extras:
                console.print(f"{extras} would be removed too.")
            console.print("[yellow]Local files only; copies already pushed off-site are not touched.[/]")
        if dry_run:
            if json_enabled():
                _emit({**summary, "status": "dry-run", "plan": [e.file for e in plan.doomed]})
            return
        if not yes:
            if json_enabled() or not sys.stdin.isatty():
                _fail("Purging deletes files for good: add --yes (or use --dry-run to preview).", EXIT_USAGE)
            from .. import prompt as q

            if not q.confirm(f"Delete these {len(plan.doomed)} file(s) from {base} permanently?", default=False).ask():
                console.print("[yellow]Aborted — nothing was deleted.[/]")
                raise typer.Exit(code=EXIT_ABORTED)

        involved = {e.engine for e in plan.doomed} | {p.parent.parent.name for p in plan.orphan_manifests}
        removed = _delete(sorted(involved))
        removed_folders = _clear_folders()
        _refresh_manifest()
        if json_enabled():
            _emit({**summary, "status": "ok", "removed": len(removed), "removed_folders": removed_folders})
        else:
            console.print(
                f"[green]✓[/] Deleted {len(plan.doomed)} backup(s) from {base}, {human_size(plan.total_bytes)} freed"
                + (f"; removed {orphans} orphaned manifest file(s)" if orphans else "")
                + (f"{' and' if orphans else ';'} {removed_folders} empty folder(s)" if removed_folders else "")
                + ".",
                soft_wrap=True,
            )

    for location in locations:
        _purge_one(location)
    if payloads:
        emit({"command": "purge", "locations": payloads})

def exec_cmd(
        ctx: typer.Context,
        monitor: Annotated[str, typer.Argument(help="Cronitor monitor key, e.g. fuelrod-backup-backup-postgres.")],
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Run an fr-bkp command and report it to Cronitor (start, then complete or fail with the exit code).

    Everything after `--` is the command: fr-bkp exec fuelrod-backup-backup-postgres -- backup --db-type postgres
    Needs CRONITOR_API_KEY (env or config). A Cronitor outage never changes the command's own result.
    """
    import subprocess
    import time

    from .. import cronitor

    command = list(ctx.args)
    if not command:
        _fail("Nothing to run. Usage: fr-bkp exec <monitor-key> -- <command> [options]", EXIT_USAGE)
    if not cronitor.valid_key(monitor):
        _fail(f"Invalid Cronitor monitor key {monitor!r} (letters, digits, '-', '_' and '.').", EXIT_USAGE)
    cfg = load_config(config_file)
    api_key = cfg.cronitor_api_key
    if not api_key:
        error("CRONITOR_API_KEY is not set; running the command without monitoring.")

    def tell(state: str, **kw) -> None:
        if api_key:
            problem = cronitor.ping(api_key, monitor, state, base_url=cfg.cronitor_url, series=series, **kw)
            if problem:
                error(problem)

    series = cronitor.new_series()
    started = time.monotonic()
    tell("run")
    try:
        code = subprocess.run([sys.executable, "-m", "fuelrod_backup.cli", *command], check=False).returncode  # noqa: S603
    except OSError as exc:
        tell("fail", status_code=127, duration=time.monotonic() - started, message=str(exc))
        _fail(f"Could not run the command: {exc}", EXIT_FAILURE)
    took = time.monotonic() - started
    tell("complete" if code == 0 else "fail", status_code=code, duration=took,
         message=f"{' '.join(command[:3])} exited {code}")
    if code:
        raise typer.Exit(code=code)


def drop(
        disconnect_only: Annotated[bool, typer.Option(
            "--disconnect-only",
            help="Terminate all connections to the database instead of dropping it.",
        )] = False,
        db: Annotated[str | None, typer.Option(
            "--db", "-d",
            help="Target database — skip the database prompt (used with --disconnect-only).",
        )] = None,
        use_docker: Annotated[bool | None, _DOCKER_OPT] = None,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Interactively drop a database or schema.

    Kills all active connections before dropping a database.
    Schema drop uses CASCADE (removes all objects inside the schema).
    Requires typing the name to confirm — operation is irreversible.

    Use --disconnect-only to terminate connections WITHOUT dropping anything.
    """
    from ..drop import run_drop

    _enable_json(as_json)
    _validate_db_type(db_type)
    cfg = _choose_cfg(config_file, db_type, interactive=not as_json, loader=load_config)
    _apply_docker_override(cfg, use_docker)
    run_drop(cfg, disconnect_only=disconnect_only, db_name=db)


def create(
        as_json: Annotated[bool, _JSON_OPT] = False,
        use_docker: Annotated[bool | None, _DOCKER_OPT] = None,
        db_type: Annotated[str | None, _DB_TYPE_OPT] = None,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Interactively create a database or schema.

    Creates a new database, or a new PostgreSQL schema inside
    an existing database. Name confirmation is required.
    """
    from ..create import run_create

    _enable_json(as_json)
    _validate_db_type(db_type)
    cfg = _choose_cfg(config_file, db_type, interactive=not as_json, loader=load_config)
    _apply_docker_override(cfg, use_docker)
    run_create(cfg)


def n8n_backup_cmd(
        no_interactive: Annotated[
            bool,
            typer.Option("--no-interactive", "-n", help="Skip wizard; back up all services."),
        ] = False,
        services: Annotated[
            list[str],
            typer.Option("--service", "-s", help="Service(s) to back up (repeatable). Default: all."),
        ] = [],
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Back up n8n Docker volumes (hot snapshot, no downtime)."""
    from ..n8n_backup import run_n8n_backup

    _enable_json(as_json)
    cfg = load_config(config_file)
    run_n8n_backup(cfg, interactive=not no_interactive, services=list(services) or None)


def n8n_restore_cmd(
        service: Annotated[
            str | None,
            typer.Option("--service", "-s", help="Service name to restore."),
        ] = None,
        backup_file: Annotated[
            Path | None,
            typer.Option("--file", "-f", help="Backup .tar.gz to restore directly.", exists=True, dir_okay=False),
        ] = None,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", help="Show plan only — no changes made."),
        ] = False,
        verbose: Annotated[
            bool,
            typer.Option("--verbose", "-v", help="Print detailed step logs."),
        ] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Restore an n8n Docker volume from a backup archive."""
    from ..n8n_restore import run_n8n_restore

    _enable_json(as_json)
    cfg = load_config(config_file)
    run_n8n_restore(cfg, service=service, backup_file=backup_file, dry_run=dry_run, verbose=verbose)


def quota_cmd(
        remote: Annotated[
            list[str],
            typer.Option(
                "--remote", "-r",
                help="Destination to measure: rclone remote or local folder; repeatable "
                     "(default: PUSH_REMOTE, then REMOTE / S3_*).",
            ),
        ] = [],
        quota: Annotated[
            str | None,
            typer.Option("--quota", "-q", help="Size limit, e.g. 500M, 50G, 1T (default: PUSH_QUOTA)."),
        ] = None,
        target: Annotated[
            int | None,
            typer.Option("--target", help="Prune down to this percent of the quota (default: PUSH_QUOTA_TARGET, 90)."),
        ] = None,
        keep: Annotated[
            int | None,
            typer.Option(
                "--keep",
                help="Newest backups per database that are never pruned (default: PUSH_QUOTA_KEEP, 1).",
            ),
        ] = None,
        prune: Annotated[
            bool,
            typer.Option("--prune", help="Delete the oldest backups until usage fits (default: report only)."),
        ] = False,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-n", help="With --prune: show what would be deleted without deleting."),
        ] = False,
        rclone: Annotated[str | None, _RCLONE_OPT] = None,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Show how much of your remote quota the backups use, and optionally prune the oldest.

    Usage is the total size of the files under the remote path, compared with the quota you
    set. With --prune, the oldest files are deleted until usage is at --target percent of the
    quota; the newest --keep backups of every database are never deleted. Exits 1 when the
    remote is still over quota, so it can run from cron or a monitor (notifications fire too).
    """
    from ..notify import notify, report_delivery_errors
    from ..quota import enforce_quota, parse_size, print_report
    from ..storage import (
        StorageError,
        _die,
        parse_remote,
        provider_args,
        rclone_available,
        use_rclone,
    )

    _enable_json(as_json)
    cfg = load_config(config_file)
    if rclone:
        use_rclone(rclone)
    if not rclone_available():
        _die("rclone not found in PATH. Install it from https://rclone.org/install/ or pass --rclone PATH.")

    from ..storage import resolve_destinations

    specs = resolve_destinations(cfg, list(remote) or None)
    if not specs:
        _fail("No destination configured. Pass --remote or set PUSH_REMOTE (see `init push`).", EXIT_USAGE)
    quota_text = (quota or cfg.push_quota).strip()
    if not quota_text:
        _fail("No quota set. Pass --quota 50G or set PUSH_QUOTA in your config.", EXIT_USAGE)
    try:
        limit = parse_size(quota_text)
        targets = [parse_remote(spec) for spec in specs]
    except ValueError as exc:
        _fail(str(exc), EXIT_USAGE)

    reports = []
    unreadable = 0
    for tgt in targets:
        location = tgt.location
        try:
            report = enforce_quota(
                location, provider_args(tgt.provider, cfg), quota=limit,
                target_pct=target if target is not None else cfg.push_quota_target,
                keep=keep if keep is not None else cfg.push_quota_keep,
                prune=prune, dry_run=dry_run,
            )
        except StorageError as exc:
            unreadable += 1
            if json_enabled():
                reports.append({"remote": location, "error": str(exc), "over_quota": True})
            else:
                console.print(f"[bold]Destination[/] {location}")
                console.print(f"  [bold red]Could not read it:[/] {exc}")
            continue
        reports.append(report)
        if not json_enabled():
            console.print(f"[bold]Destination[/] {location}")
            print_report(report, table=True)
            if report.over and not prune:
                console.print("  Run with [bold]--prune[/] to delete the oldest backups until usage fits.")

    over = unreadable > 0 or any(not isinstance(r, dict) and r.over for r in reports)
    if json_enabled():
        rows = [r if isinstance(r, dict) else r.to_dict() for r in reports]
        emit({"command": "quota", "status": "fail" if over else "ok", "destinations": rows})

    usable = [r for r in reports if not isinstance(r, dict)]
    worst = max(usable, key=lambda r: r.percent, default=None)
    summary = (
        f"{worst.percent:.0f}% of quota used on {worst.remote}" if worst else "no destination could be read"
    ) + (f" ({unreadable} unreadable)" if unreadable else "")
    errors = notify(
        status="failure" if over else "success", command="quota", cfg=cfg, summary=summary,
        exit_code=EXIT_FAILURE if over else 0,
    )
    report_delivery_errors(errors, console)
    if over:
        raise typer.Exit(code=EXIT_FAILURE)


def wal_prune_cmd(
        directory: Annotated[
            Path | None,
            typer.Option("--dir", help="WAL archive folder (default: WAL_ARCHIVE_DIR)."),
        ] = None,
        keep_days: Annotated[
            int | None,
            typer.Option("--keep-days", "-k", min=0, help="Keep segments newer than N days (default: WAL_KEEP_DAYS)."),
        ] = None,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-d", help="List what would be removed; delete nothing."),
        ] = False,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Prune a PostgreSQL WAL archive folder (it also runs after every PostgreSQL backup).

    Removes WAL segments older than WAL_KEEP_DAYS from the folder archive_command writes to, keeping the newest
    segment of every timeline. Only WAL file names are touched, never the server's pg_wal.
    """
    from ..fileutil import human_size
    from ..wal import WalError, check_directory, prune

    _enable_json(as_json)
    cfg = load_config(config_file, db_type_override="postgres")
    days = cfg.wal_keep_days if keep_days is None else keep_days
    try:
        folder = check_directory(directory or cfg.wal_archive_dir, cfg.base_dir)
    except WalError as exc:
        _fail(str(exc), EXIT_USAGE)
    if days <= 0:
        _fail("WAL_KEEP_DAYS is 0 (keep everything); pass --keep-days N to prune.", EXIT_USAGE)
    plan = prune(folder, days, dry_run=dry_run)
    if json_enabled():
        emit({"command": "wal-prune", "dry_run": dry_run, **plan.to_dict()})
        return
    verb = "Would remove" if dry_run else "Removed"
    console.print(
        f"{verb} [bold]{len(plan.remove)}[/] WAL file(s) ({human_size(plan.freed)}) from {folder}; "
        f"kept {plan.kept} segment(s) from the last {days} day(s)."
    )
    if dry_run:
        for p in plan.remove[:20]:
            console.print(f"  [dim]{p.name}[/]")
        if len(plan.remove) > 20:
            console.print(f"  [dim]… and {len(plan.remove) - 20} more[/]")
