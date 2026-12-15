"""Restore from a remote backup root (rclone remote or S3): stage the newest backups locally first."""

from __future__ import annotations

import atexit
import shutil
import tempfile
from pathlib import Path

from rich.console import Console

from .config import Config
from .fileutil import human_size
from .output import register
from .quota import list_remote
from .storage import (
    StorageError,
    _die,
    parse_remote,
    provider_args,
    rclone_available,
    run_rclone_process,
    select_latest,
)

console = register(Console())

FETCH_LATEST = 3  # newest backups per database downloaded from a remote root (0 = all)
_STAGES: list[Path] = []


def _remote(spec: str):
    if not rclone_available():
        _die("rclone not found in PATH. Install it from https://rclone.org/install/")
    try:
        return parse_remote(spec)
    except ValueError as exc:
        _die(str(exc))


def remote_engines(spec: str, cfg: Config | None = None) -> list[str]:
    """Engine folders (postgres / mariadb / mssql) found directly under the remote root *spec*."""
    from .config import DbType

    if not rclone_available():
        return []
    target = parse_remote(spec)
    try:
        result = run_rclone_process(
            ["lsf", "--dirs-only", target.location, *provider_args(target.provider, cfg)], 60,
        )
    except Exception:  # noqa: BLE001 — an unreachable remote just offers no engines
        return []
    if result.returncode != 0:
        return []
    names = {ln.strip().rstrip("/") for ln in result.stdout.decode(errors="replace").splitlines()}
    return [e.value for e in DbType if e.value in names]


def _safe(path: str) -> bool:
    parts = path.split("/")
    return bool(path) and not path.startswith("/") and ".." not in parts and "" not in parts


def stage_remote_root(cfg: Config, latest: int = FETCH_LATEST, keep: bool = False) -> Path:
    """
    Download the newest *latest* backups (with manifests and incremental bases) of every database of
    ``cfg.db_type`` from the remote root in ``cfg.restore_dir`` into a temporary folder, and return it.

    The folder mirrors the backup layout (``<engine>/<database>/<file>``), so the restore wizard works on it
    unchanged. It is deleted when the process exits unless *keep* is set.
    """
    spec = cfg.restore_dir
    target = _remote(spec)
    extra = provider_args(target.provider, cfg)
    engine = cfg.db_type.value
    source = f"{target.location.rstrip('/')}/{engine}" if not target.location.endswith(":") else (
        f"{target.location}{engine}"
    )
    try:
        files = [f for f in list_remote(source, extra) if _safe(f.path)]
    except StorageError as exc:
        _die(f"Could not list {source}: {exc}")
    if not files:
        _die(f"No {engine} backups found under {spec}. The folder must hold <engine>/<database>/<files>.")
    chosen = select_latest(files, latest) if latest > 0 else files

    staging = Path(tempfile.mkdtemp(prefix="fuelrod-restore-"))
    if not keep:
        _STAGES.append(staging)
    dest = staging / engine
    dest.mkdir(parents=True)
    listing = staging / ".files"
    listing.write_text("\n".join(f.path for f in chosen), encoding="utf-8")
    console.print(
        f"  Downloading [bold]{len(chosen)}[/] file(s) ({human_size(sum(f.size for f in chosen))}) "
        f"from [cyan]{spec}[/] → {staging}"
    )
    try:
        result = run_rclone_process(
            ["copy", source, str(dest), "--files-from-raw", str(listing), "--transfers", "4", *extra], 3600, "restore",
        )
    except Exception as exc:  # noqa: BLE001 — surfaced as a clean error, and the staging folder is removed
        shutil.rmtree(staging, ignore_errors=True)
        _die(f"Download from {spec} failed: {exc}")
    listing.unlink(missing_ok=True)
    if result.returncode != 0:
        lines = [ln for ln in result.stderr.decode(errors="replace").splitlines() if ln.strip()]
        shutil.rmtree(staging, ignore_errors=True)
        _die(f"Download from {spec} failed: {lines[-1] if lines else f'rclone exited {result.returncode}'}")
    if keep:
        console.print(f"  Kept the downloaded backups in [bold]{staging}[/]")
    return staging


def cleanup_stages() -> None:
    """Delete every staging folder created in this process."""
    for path in _STAGES:
        shutil.rmtree(path, ignore_errors=True)
    _STAGES.clear()


atexit.register(cleanup_stages)
