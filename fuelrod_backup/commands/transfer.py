"""Off-site transfer commands: pull, and sync (push)."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from ..config import load_config
from ..notify import EXIT_ABORTED
from ..output import json_enabled
from .common import (
    _CONFIG_OPT,
    _JSON_OPT,
    _RCLONE_OPT,
    _VERBOSE_OPT,
    _enable_json,
    _validate_db_type,
    console,
)


def pull_cmd(
        remote: Annotated[
            str | None,
            typer.Option(
                "--remote", "-r",
                help="Source rclone remote, e.g. s3:my-bucket/backups (default: REMOTE / S3_*).",
            ),
        ] = None,
        dest: Annotated[
            Path | None,
            typer.Option(
                "--dest",
                help="Local destination directory (default: BASE_DIR; with RESTORE_DIRS set, a terminal run asks "
                     "which folder to pull into).",
                file_okay=False,
            ),
        ] = None,
        engine: Annotated[
            list[str],
            typer.Option("--engine", "-e", help="Only pull these engine folders (repeatable)."),
        ] = [],
        database: Annotated[
            list[str],
            typer.Option("--db", "-d", help="Only pull these database folders (repeatable)."),
        ] = [],
        include: Annotated[
            list[str],
            typer.Option(
                "--include", "-i",
                help="rclone glob to include (repeatable; overrides PUSH_INCLUDE), e.g. *.dump.gz.",
            ),
        ] = [],
        exclude: Annotated[
            list[str],
            typer.Option(
                "--exclude", "-x",
                help="Glob of files to never download (repeatable), e.g. '*_inc.*', 'manifest_*.txt' or "
                     "'postgres/sonar/*'. Also PULL_EXCLUDE in config (| separated).",
            ),
        ] = [],
        since: Annotated[
            int | None,
            typer.Option("--since", help="Only pull files modified in the last N days."),
        ] = None,
        parallel: Annotated[
            int,
            typer.Option("--parallel", "-j", help="Engine/database folders to download at the same time."),
        ] = 4,
        transfers: Annotated[
            int | None,
            typer.Option(
                "--transfers", help="Parallel file transfers inside each folder job (default: PULL_TRANSFERS, 4).",
            ),
        ] = None,
        streams: Annotated[
            int | None,
            typer.Option(
                "--streams",
                help="Connections used to download one large file (default: PULL_STREAMS, 8). Raise it on a fast link.",
            ),
        ] = None,
        checkers: Annotated[
            int,
            typer.Option("--checkers", help="Parallel checkers inside each folder job."),
        ] = 8,
        bwlimit: Annotated[
            str | None,
            typer.Option("--bwlimit", help="Bandwidth limit per job, e.g. 10M (rclone syntax)."),
        ] = None,
        latest: Annotated[
            int | None,
            typer.Option(
                "--latest",
                help="Only the newest N backups of each database (manifest and an incremental's base come along). "
                     "0 = all (default: PULL_LATEST).",
            ),
        ] = None,
        pick: Annotated[
            bool,
            typer.Option("--pick", help="Choose interactively which databases and which backups to download."),
        ] = False,
        overwrite: Annotated[
            bool,
            typer.Option("--overwrite", help="Download everything again, replacing local files (ignores history)."),
        ] = False,
        ignore_history: Annotated[
            bool,
            typer.Option(
                "--ignore-history",
                help="Also download files that were pulled before but are no longer in the local folder.",
            ),
        ] = False,
        delete_remote: Annotated[
            bool | None,
            typer.Option(
                "--delete-remote/--no-delete-remote",
                help="After pulling, delete the files on the server that are verified to be in the local folder "
                     "with the same size (default: PULL_DELETE_REMOTE, false). Needs --yes.",
            ),
        ] = None,
        keep_remote: Annotated[
            int | None,
            typer.Option(
                "--keep-remote",
                help="With --delete-remote: newest backups per database to leave on the server (default: "
                     "PULL_KEEP_REMOTE, 0).",
            ),
        ] = None,
        verify: Annotated[
            bool,
            typer.Option("--verify", help="With --delete-remote: also compare checksums (rclone check) first."),
        ] = False,
        yes: Annotated[
            bool,
            typer.Option("--yes", "-y", help="Confirm deleting server files without asking."),
        ] = False,
        no_manifest: Annotated[
            bool,
            typer.Option(
                "--no-manifest",
                help="Do not read manifest.json from the server; list its folders instead (slower).",
            ),
        ] = False,
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-n", help="Show what would be downloaded; change nothing."),
        ] = False,
        rclone: Annotated[str | None, _RCLONE_OPT] = None,
        verbose: Annotated[int, _VERBOSE_OPT] = 0,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Download backups from an rclone remote to local storage, in parallel.

    Expects the layout `sync` uploads: <remote>/<engine>/<database>/<files>. Each
    engine/database folder is its own rclone job and --parallel jobs run at once.
    Never deletes anything, and skips files that already exist locally unless
    --overwrite is given.

    Use --remote for any rclone remote you have configured (rclone config), or set
    PULL_REMOTE so a plain `pull` works.
    """
    from ..pull import run_pull
    from ..storage import set_verbose, use_rclone

    _enable_json(as_json)
    for e in engine:
        _validate_db_type(e)
    cfg = load_config(config_file)
    if rclone:
        use_rclone(rclone)
    set_verbose(verbose)
    deleting = cfg.pull_delete_remote if delete_remote is None else delete_remote
    if deleting and not dry_run and not yes and not json_enabled() and _interactive_pull():
        from .. import prompt as q

        console.print(
            "[bold yellow]--delete-remote removes files on the server[/] once they are verified in the local folder."
        )
        answer = q.confirm("Delete the pulled files on the server?", default=False).ask()
        if answer is None:  # Ctrl-C / Esc: the operator abandoned the whole command
            console.print("[yellow]Aborted.[/]")
            raise typer.Exit(code=EXIT_ABORTED)
        if answer:
            yes = True
        else:  # "No" only declines the deletion — the pull itself carries on and keeps the server files
            console.print("[dim]Keeping the files on the server; pulling only.[/]")
            deleting = delete_remote = False
    asked = dest is None
    if asked and not dry_run and _interactive_pull():
        dest = _choose_pull_dest(cfg)
    code = run_pull(
        cfg,
        remote=remote or None,
        dest=dest,
        engines=list(engine) or None,
        databases=list(database) or None,
        include_patterns=list(include) or None,
        since=since,
        workers=parallel,
        transfers=transfers if transfers is not None else cfg.pull_transfers,
        checkers=checkers,
        bwlimit=bwlimit,
        dry_run=dry_run,
        overwrite=overwrite,
        ignore_history=ignore_history,
        delete_remote=delete_remote,
        keep_remote=keep_remote,
        verify=verify,
        yes=yes,
        use_manifest=not no_manifest,
        exclude_patterns=list(exclude) or None,
        latest=latest,
        streams=streams,
        pick=pick,
    )
    if code:
        raise typer.Exit(code=code)
    if dest is not None and not dry_run and _interactive_pull():
        _remember_pull_dest(cfg, dest, config_file)


def _interactive_pull() -> bool:
    from .common import _stdin_is_tty

    return _stdin_is_tty() and not json_enabled()


def _local_roots(cfg) -> list[str]:
    """The local folders a pull can fill: BASE_DIR first, then the local RESTORE_DIRS (never an rclone remote)."""
    from ..config import looks_remote

    return [r for r in cfg.restore_roots() if not looks_remote(r)]


def _choose_pull_dest(cfg) -> Path | None:
    """Ask which known backup folder to pull into; None keeps the default (BASE_DIR)."""
    from .. import prompt as q

    roots = _local_roots(cfg)
    if len(roots) < 2:
        return None
    other = "Another folder…"
    choices = [q.Choice(title=f"{r}{'  (BASE_DIR)' if r == cfg.base_dir else ''}", value=r) for r in roots]
    choices.append(q.Choice(title=other, value=other))
    picked = q.select("Pull into which folder?", choices=choices, default=roots[0]).ask()
    if not picked:
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(code=EXIT_ABORTED)
    if picked == other:
        picked = (q.text("Folder to pull into:").ask() or "").strip().strip('"')
        if not picked:
            console.print("[yellow]Aborted.[/]")
            raise typer.Exit(code=EXIT_ABORTED)
    return None if picked == cfg.base_dir else Path(picked).expanduser()


def _remember_pull_dest(cfg, dest: Path, config_file: Path | None) -> None:
    """After a pull into a folder `restore` does not know yet, offer to add it to RESTORE_DIRS."""
    import os

    from .. import prompt as q
    from ..config import _find_config_file, split_paths

    key = os.path.normcase(os.path.abspath(dest))
    if any(os.path.normcase(os.path.abspath(os.path.expanduser(r))) == key for r in _local_roots(cfg)):
        return
    target = config_file or _find_config_file()
    if target is None or not Path(target).is_file():
        return
    if not q.confirm(f"Add {dest} to RESTORE_DIRS so restore and purge offer it?", default=True).ask():
        return
    from ..config import _parse_env_file
    from .config_files import _update_config_keys

    roots = split_paths(_parse_env_file(Path(target)).get("RESTORE_DIRS", ""))
    _update_config_keys(Path(target), {"RESTORE_DIRS": " | ".join([*roots, str(Path(dest).resolve())])})
    console.print(f"  [green]✓[/] RESTORE_DIRS now includes {Path(dest).resolve()}")


def sync_cmd(
        remote: Annotated[
            list[str],
            typer.Option(
                "--remote", "-r",
                help="Destination: an rclone remote (s3:bucket/backups, b2:bucket, ...) or a local folder "
                     "(D:/OneDrive/Backups). Repeat for several destinations; default PUSH_REMOTE.",
            ),
        ] = [],
        dry_run: Annotated[
            bool,
            typer.Option("--dry-run", "-d", help="Show what would happen — no files moved or deleted."),
        ] = False,
        force: Annotated[
            bool,
            typer.Option(
                "--force",
                help="Upload every selected file again, ignoring the push ledger and files already at the "
                     "destination (PUSH_SKIP_UPLOADED / PUSH_SKIP_EXISTING).",
            ),
        ] = False,
        days: Annotated[
            int | None,
            typer.Option("--days", "-n", help="Prune remote files older than N days (overrides BACKUP_AGE)."),
        ] = None,
        include: Annotated[
            list[str],
            typer.Option("--include", "-i", help="Glob pattern to include (repeatable, overrides PULL_INCLUDE)."),
        ] = [],
        keep_local: Annotated[
            bool | None,
            typer.Option(
                "--keep-local/--delete-local",
                help="Keep or delete the local files after a successful upload (default: PUSH_DELETE_LOCAL, true). "
                     "Keep them if you also `pull`, or the next pull downloads them again.",
            ),
        ] = None,
        list_remotes: Annotated[
            bool,
            typer.Option(
                "--list-remotes",
                help="List the rclone remotes configured on this host and exit (see also `remotes`).",
            ),
        ] = False,
        no_interactive: Annotated[
            bool,
            typer.Option("--no-interactive", "-ni", help="Skip interactive selection of schemas and date range."),
        ] = False,
        transfers: Annotated[
            int | None,
            typer.Option("--transfers", help="Number of parallel file transfers. Default: 4."),
        ] = None,
        checkers: Annotated[
            int | None,
            typer.Option("--checkers", help="Number of parallel checkers. Default: 8."),
        ] = None,
        bwlimit: Annotated[
            str | None,
            typer.Option(
                "--bwlimit", help="Upload bandwidth cap, e.g. 10M, or 0 for unlimited (default: PUSH_BWLIMIT).",
            ),
        ] = None,
        max_transfer: Annotated[
            str | None,
            typer.Option(
                "--max-transfer",
                help="Most data this push uploads, e.g. 20G, or 0 for no cap (default: PUSH_MAX_TRANSFER). "
                     "The push stops cleanly at the cap; the rest goes on the next push.",
            ),
        ] = None,
        since: Annotated[
            int | None,
            typer.Option("--since", help="Only upload files modified in the last N days."),
        ] = None,
        until: Annotated[
            int | None,
            typer.Option("--until", help="Only upload files modified before N days ago."),
        ] = None,
        schema: Annotated[
            list[str],
            typer.Option("--schema", "-s", help="Only upload artifacts for these databases/schemas (repeatable)."),
        ] = [],
        latest: Annotated[
            int | None,
            typer.Option(
                "--latest", "-L",
                help="Upload only the newest N backups of each database (default: PUSH_LATEST, 1). 0 = all files.",
            ),
        ] = None,
        quota: Annotated[
            str | None,
            typer.Option(
                "--quota", "-q",
                help="Remote size limit, e.g. 50G (default: PUSH_QUOTA). When set, the oldest remote backups are "
                     "pruned to fit it after the upload, and the 2-day age prune only runs if --days is given.",
            ),
        ] = None,
        rclone: Annotated[str | None, _RCLONE_OPT] = None,
        verbose: Annotated[int, _VERBOSE_OPT] = 0,
        as_json: Annotated[bool, _JSON_OPT] = False,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Upload backups to any rclone remote and prune old files there.

    Also available as `push`. Set PUSH_REMOTE in config to use a configured rclone
    remote by default.

    Works with every backend rclone supports: Google Drive, S3, S3-compatible
    (MinIO, Wasabi), Backblaze B2, SFTP, Azure Blob, WebDAV. Local files are
    deleted only after a successful upload.
    """
    from ..storage import run_sync, set_verbose, use_rclone

    _enable_json(as_json)
    cfg = load_config(config_file)
    if rclone:
        use_rclone(rclone)
    set_verbose(verbose)
    code = run_sync(
        cfg,
        remote=list(remote) or None,
        force=force,
        dry_run=dry_run,
        age_days=days,
        include_patterns=list(include) or None,
        delete_local=cfg.push_delete_local if keep_local is None else not keep_local,
        show_remotes=list_remotes,
        transfers=transfers,
        checkers=checkers,
        bwlimit=bwlimit,
        max_transfer=max_transfer,
        since=since,
        until=until,
        schemas=list(schema),
        interactive=not no_interactive,
        latest=latest,
        quota=quota,
    )
    if code:
        raise typer.Exit(code=code)
