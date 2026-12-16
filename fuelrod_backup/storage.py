"""Off-site sync over rclone remotes (Google Drive, S3, Backblaze B2, SFTP, ...).

The `rclone` binary is invoked directly with list-form argv and an explicit
minimal environment — no shell, and nothing from the caller's environment
(credentials included) reaches the subprocess. The upload mechanics are
identical for every provider; only the remote spec and a couple of
provider-specific flags differ. `Remote` parses ``<provider>:<path>``
and `provider_args()` supplies the per-provider flags (Google Drive needs
trash disabled, S3 needs its provider pinned), so adding a backend is a data
change rather than a code change.

Safety guarantee: local files are deleted only after `rclone.copy()` completes
without raising, so a failed upload can never destroy the local backup.
"""

from __future__ import annotations

import re
import subprocess
import sys
from dataclasses import dataclass, field, replace
from pathlib import Path

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from .config import Config
from .fileutil import human_file_size
from .notify import EXIT_FAILURE, EXIT_OK
from .output import die as _die
from .output import emit, json_enabled, register, warn

console = register(Console())

# Providers we know about, and the remote names rclone uses for them. Anything
# else rclone supports still works — it just gets no provider-specific flags.
KNOWN_PROVIDERS = ("s3", "b2", "sftp", "s3compliant", "azureblob", "webdav")


class StorageError(RuntimeError):
    """Raised when a transfer fails; never leaves local files deleted."""


class UploadStopped(StorageError):
    """rclone stopped on purpose partway through: the transfer cap (``capped``) or a provider upload limit."""

    def __init__(self, message: str, *, capped: bool) -> None:
        super().__init__(message)
        self.capped = capped


# rclone exit codes: 7 = fatal error that retrying cannot fix (e.g. Drive's daily upload limit with
# --drive-stop-on-upload-limit), 8 = the --max-transfer cap was reached.
_EXIT_FATAL, _EXIT_MAX_TRANSFER = 7, 8


def _upload_error(returncode: int, stderr: bytes) -> StorageError:
    err = stderr.decode(errors="replace").strip()
    reason = err.splitlines()[-1] if err else f"rclone exited {returncode}"
    if returncode == _EXIT_MAX_TRANSFER:
        return UploadStopped(reason, capped=True)
    if returncode == _EXIT_FATAL:
        return UploadStopped(reason, capped=False)
    return StorageError(reason)

# Transfer tuning shared by every provider.
TRANSFER_ARGS = [
    "--create-empty-src-dirs",
    "--transfers", "4",
    "--checkers", "8",
    "--tpslimit", "10",
    "--bwlimit", "2M",
    "--contimeout", "60s",
    "--timeout", "300s",
    "--retries", "3",
    "--low-level-retries", "10",
]


def _limit_args(cfg: Config, max_transfer: str | None) -> list[str]:
    """Flags that make a push stop before a provider's daily limit does: the data cap and Drive's own limit."""
    # Backend flags are accepted for any remote and only act on Google Drive (also behind a crypt remote), so
    # hitting Drive's daily upload limit ends the push at once instead of retrying into an account flag.
    args = ["--drive-stop-on-upload-limit"]
    cap = (cfg.push_max_transfer if max_transfer is None else max_transfer).strip()
    if cap and cap.lower() not in ("0", "off", "none", "unlimited"):
        from .quota import parse_size

        try:
            size = parse_size(cap)
        except ValueError as exc:
            _die(f"PUSH_MAX_TRANSFER / --max-transfer: {exc}")
        # cautious: do not start a file that would not fit under the cap, so no upload is cut off midway.
        args += ["--max-transfer", str(size), "--cutoff-mode", "cautious"]
    return args


def _speed_args(cfg: Config, provider: str, bwlimit: str | None) -> list[str]:
    """Upload speed flags from PUSH_BWLIMIT / PUSH_TPSLIMIT / PUSH_STREAMS; later flags win over TRANSFER_ARGS."""
    limit = (bwlimit if bwlimit is not None else cfg.push_bwlimit).strip()
    args = ["--bwlimit", "off" if limit.lower() in ("0", "off", "none", "unlimited") else limit]
    args += ["--tpslimit", str(cfg.push_tpslimit)]  # 0 = unlimited in rclone
    streams = max(1, cfg.push_streams)
    args += ["--multi-thread-streams", str(streams), "--buffer-size", "32M"]
    if provider in ("s3", "s3compliant"):
        args += ["--s3-upload-concurrency", str(streams), "--s3-chunk-size", "16M"]
    return args


@dataclass(frozen=True)
class Remote:
    """A parsed rclone remote: ``provider:path``."""

    spec: str
    provider: str
    path: str

    @property
    def target(self) -> str:
        return f"{self.provider}:{self.path}"

    @property
    def location(self) -> str:
        """What to hand to rclone: a plain folder for local destinations, ``provider:path`` otherwise."""
        if self.provider == "local":
            return str(Path(self.path).expanduser())
        return self.target if self.path else self.provider + ":"


def _section(title: str) -> None:
    console.print()
    console.rule(f"[bold cyan]{title}[/]")
    console.print()


def parse_remote(spec: str) -> Remote:
    """
    Split ``provider:path`` into its parts.

    A bare path (no colon before the first slash) is treated as a local
    destination, which rclone also supports.
    """
    raw = spec.strip()
    if not raw:
        raise ValueError("remote must not be empty")

    head, sep, tail = raw.partition(":")
    drive_letter = len(head) == 1 and head.isalpha() and tail[:1] in ("/", chr(92))
    if not sep or "/" in head or drive_letter:
        # No provider prefix (or a Windows drive such as D:/OneDrive) — a local directory.
        return Remote(spec=raw, provider="local", path=raw)

    provider = head.strip().lower()
    return Remote(spec=raw, provider=provider, path=tail.strip("/"))


def _ignore_local_size(cfg: Config | None) -> bool:
    """
    Whether to skip rclone's size comparison for plain folders.

    Google Drive for Desktop and OneDrive (Windows) and their macOS clients report a rounded-up size right after a
    write (9733 bytes shown as 10240), which rclone's after-copy check calls "corrupted on transfer". Linux has
    no such client, so ``auto`` leaves the check on there; LOCAL_IGNORE_SIZE forces it either way (a FUSE mount
    on Linux can show the same). rclone still compares hashes where both sides can give one.
    """
    mode = cfg.local_ignore_size if cfg is not None else "auto"
    if mode in ("true", "false"):
        return mode == "true"
    return sys.platform in ("win32", "darwin")


def provider_args(provider: str, cfg: Config | None = None) -> list[str]:
    """Provider-specific rclone flags."""
    if provider == "local":
        return ["--ignore-size"] if _ignore_local_size(cfg) else []
    if provider in ("s3", "s3compliant"):
        args: list[str] = []
        if cfg is None:
            return args
        if cfg.s3_provider:
            args += ["--s3-provider", cfg.s3_provider]
        if cfg.s3_region:
            args += ["--s3-region", cfg.s3_region]
        if cfg.s3_endpoint:
            args += ["--s3-endpoint", cfg.s3_endpoint]
        # Credentials from .backup override whatever rclone has stored, so a
        # remote can be used without touching the rclone config at all.
        if cfg.s3_access_key_id and cfg.s3_secret_access_key:
            args += [
                "--s3-access-key-id", cfg.s3_access_key_id,
                "--s3-secret-access-key", cfg.s3_secret_access_key,
            ]
        return args
    return []


def rclone_env() -> dict[str, str]:
    """Minimal environment for rclone — the parent env is never inherited."""
    import os

    # SystemRoot/windir: without them Go (and so rclone) cannot resolve DNS on Windows
    # ("getaddrinfow: A non-recoverable error occurred during a database lookup").
    keys = ("PATH", "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA",
            "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "RCLONE_CONFIG_PASS", "TEMP", "TMP",
            "SystemRoot", "windir", "ProgramData")
    return {key: os.environ[key] for key in keys if key in os.environ}


_RCLONE = "rclone"


def use_rclone(command: str | None) -> None:
    """Choose the rclone executable (name on PATH or full path, e.g. D:/tools/rclone.exe)."""
    global _RCLONE
    _RCLONE = (command or "").strip().strip('"') or "rclone"


def rclone_bin() -> str:
    """The rclone executable to run (RCLONE_CMD / --rclone, default ``rclone``)."""
    return _RCLONE


def rclone_available() -> bool:
    import shutil

    return shutil.which(_RCLONE) is not None


_VERBOSE = 0
_SECRET_FLAGS = ("--s3-secret-access-key", "--s3-access-key-id", "--sftp-pass", "--pass", "--password")
_TRANSFER_COMMANDS = ("copy", "sync", "move", "check", "delete", "deletefile")


def set_verbose(level: int) -> None:
    """0 = quiet, 1 = log every rclone command and file (-v), 2 = rclone debug output (-vv)."""
    global _VERBOSE
    _VERBOSE = max(0, int(level))


def verbose_level() -> int:
    return _VERBOSE


def mask_args(args: list[str]) -> list[str]:
    """Copy of *args* with credential values hidden, safe to print."""
    masked: list[str] = []
    hide = False
    for arg in args:
        if hide:
            masked.append("***")
            hide = False
        elif arg in _SECRET_FLAGS:
            masked.append(arg)
            hide = True
        elif arg.split("=", 1)[0] in _SECRET_FLAGS and "=" in arg:
            masked.append(arg.split("=", 1)[0] + "=***")
        else:
            masked.append(arg)
    return masked


def log_line(text: str) -> None:
    """Verbose output: on stderr in JSON mode (stdout stays one JSON document), else on the console."""
    if json_enabled():
        print(text, file=sys.stderr, flush=True)
    else:
        console.print(text, markup=False, highlight=False, soft_wrap=True)


def _verbose_flags(command: str) -> list[str]:
    if not _VERBOSE or command not in _TRANSFER_COMMANDS:
        return []
    return ["-vv" if _VERBOSE >= 2 else "-v", "--stats", "5s"]


def run_rclone_process(args: list[str], timeout: float | None, label: str = "") -> subprocess.CompletedProcess:
    """
    Run rclone and return the finished process (stdout/stderr captured).

    With verbose on, the command is echoed first (credentials masked) and rclone's log — every file
    copied, skipped or deleted, plus periodic transfer stats — is streamed live instead of being
    held back until the process exits. *label* prefixes the lines so parallel jobs stay readable.
    """
    import threading

    full = [rclone_bin(), *args, *_verbose_flags(args[0])]
    if not _VERBOSE:
        return subprocess.run(  # noqa: S603 — list form, fixed binary, no shell
            full, capture_output=True, check=False, env=rclone_env(), timeout=timeout, stdin=subprocess.DEVNULL,
        )

    prefix = f"[{label}] " if label else ""
    secrets = [args[i + 1] for i, a in enumerate(args[:-1]) if a in _SECRET_FLAGS and args[i + 1]]
    shown = [rclone_bin(), *mask_args(args), *_verbose_flags(args[0])]
    log_line(prefix + "$ " + " ".join(f'"{a}"' if " " in a else a for a in shown))

    proc = subprocess.Popen(  # noqa: S603 — list form, fixed binary, no shell
        full, stdout=subprocess.PIPE, stderr=subprocess.PIPE, stdin=subprocess.DEVNULL, env=rclone_env(),
    )
    out_chunks: list[bytes] = []
    err_chunks: list[bytes] = []

    def pump_err() -> None:
        for raw in iter(proc.stderr.readline, b""):
            err_chunks.append(raw)
            line = raw.decode(errors="replace").rstrip()
            for secret in secrets:
                line = line.replace(secret, "***")
            if line:
                log_line(prefix + line)

    def pump_out() -> None:
        out_chunks.append(proc.stdout.read())

    threads = [threading.Thread(target=pump_err, daemon=True), threading.Thread(target=pump_out, daemon=True)]
    for t in threads:
        t.start()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        raise
    finally:
        for t in threads:
            t.join(timeout=5)
    return subprocess.CompletedProcess(full, proc.returncode, b"".join(out_chunks), b"".join(err_chunks))


def _run_rclone(args: list[str], *, timeout: int = 3600) -> tuple[int, str, str]:
    """Run rclone with *args*; returns (returncode, stdout, stderr)."""
    try:
        result = run_rclone_process(args, timeout)
    except FileNotFoundError:
        _die("rclone not found in PATH. Install it from https://rclone.org/install/")
    except subprocess.TimeoutExpired:
        _die(f"rclone timed out after {timeout}s: {' '.join(args[:3])}")
    return (
        result.returncode,
        result.stdout.decode(errors="replace"),
        result.stderr.decode(errors="replace"),
    )


def list_remotes() -> list[str]:
    """Remote names rclone has configured."""
    if not rclone_available():
        _die("rclone not found in PATH. Install it from https://rclone.org/install/")
    code, out, err = _run_rclone(["listremotes"], timeout=30)
    if code != 0:
        _die(f"rclone listremotes failed: {err.strip() or out.strip()}")
    return [line.split(":", 1)[0] for line in out.splitlines() if line.strip()]


def default_remote(cfg: Config) -> str | None:
    """
    Remote to use when the caller does not pass one.

    Generic remote (REMOTE) takes precedence, followed by S3 settings.
    """
    if cfg.remote:
        return cfg.remote

    # If a named remote is configured (S3_REMOTE), use it as the prefix
    prefix = cfg.s3_remote if cfg.s3_remote else "s3"

    if cfg.s3_bucket:
        target = f"{prefix}:{cfg.s3_bucket}"
        if cfg.s3_prefix:
            target += f"/{cfg.s3_prefix.strip('/')}"
        return target

    if cfg.s3_remote:
        # A named remote (created by init) may carry its own bucket/path.
        return f"{cfg.s3_remote}:"

    return None


def _collect_files(base_dir: Path, patterns: list[str]) -> list[Path]:
    """Return all files under base_dir matching any of the glob patterns."""
    seen: set[Path] = set()
    result: list[Path] = []
    for pattern in patterns:
        for f in base_dir.rglob(pattern):
            if f.name == "manifest.json" and f.parent == base_dir:
                continue  # the index is regenerated at the destination, not copied as a backup
            if f.name == ".pushed.json" and f.parent == base_dir:
                continue  # the local push ledger never leaves this machine
            if f.is_file() and f not in seen:
                seen.add(f)
                result.append(f)
    return sorted(result)


# n8n volume snapshots (.tar.gz) count too: without them "newest N" silently dropped every n8n archive.
_ARTIFACT_SUFFIXES = (".dump", ".dump.gz", ".sql", ".sql.gz", ".zip", ".bak", ".age", ".gpg", ".tar.gz", ".tgz")
_DATED_DIR = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _is_artifact(path: Path) -> bool:
    return path.name.endswith(_ARTIFACT_SUFFIXES) and not path.name.startswith("manifest_")


def _mtime(f) -> float:
    return f.mtime if hasattr(f, "mtime") else f.stat().st_mtime


def select_latest(files: list, latest: int, chain: dict | None = None) -> list:
    """
    Keep only the newest *latest* backups of each database folder.

    Each backup's manifest travels with it. When the newest backup is an incremental dump, the whole
    chain it needs comes along: its full base and every increment between that base and it (an
    increment is useless without them), so a database backed up incrementally is the exception to
    "newest N". Other files (state sidecars, notes) are not kept. Works on local ``Path`` objects and on
    remote listings (``.mtime`` attribute).

    *chain* is the destination manifest's record of this folder's live chain (``{"files": [base, increments…]}``).
    When a chosen backup belongs to it, exactly those files are used instead of inferring the chain from
    modification times, which some remotes do not preserve.
    """
    if latest <= 0:
        return list(files)

    def folder(f):
        # n8n snapshots sit in dated sub-folders (n8n/<service>/<date>/); "newest N" is per service, not per day.
        parent = f.parent
        if isinstance(parent, str):  # a remote listing: "n8n/n8n/2026-12-15"
            head, _, leaf = parent.rpartition("/")
            return head if _DATED_DIR.match(leaf) else parent
        return parent.parent if _DATED_DIR.match(parent.name) else parent

    by_dir: dict = {}
    for f in files:
        by_dir.setdefault(folder(f), []).append(f)

    def order(f):
        return (_mtime(f), f.name)

    kept: list = []
    for group in by_dir.values():
        artifacts = sorted((f for f in group if _is_artifact(f)), key=order)
        chosen = artifacts[-latest:]
        increments = [f for f in chosen if "_inc." in f.name]
        if increments:
            oldest = min(_mtime(p) for p in increments)
            fulls = [f for f in artifacts if "_inc." not in f.name and _mtime(f) <= oldest]
            base = (fulls or [f for f in artifacts if "_inc." not in f.name])[-1:]
            newest = max(_mtime(p) for p in increments)
            floor = _mtime(base[0]) if base else oldest
            between = [f for f in artifacts if "_inc." in f.name and floor < _mtime(f) <= newest]
            chosen = sorted({*chosen, *base, *between}, key=order)
        names = set(chain.get("files", [])) if chain else set()
        if names and any(f.name in names for f in chosen):
            chosen = sorted(
                {*(f for f in chosen if "_inc." not in f.name), *(f for f in artifacts if f.name in names)}, key=order,
            )
        kept.extend(chosen)
        for manifest in (f for f in group if f.name.startswith("manifest_") and f.name.endswith(".txt")):
            stamp = manifest.name[len("manifest_"):-len(".txt")]
            if any(stamp in c.name for c in chosen):
                kept.append(manifest)
    return sorted(kept, key=lambda f: (str(f.parent), f.name))


def _remove_empty_local_dirs(base_dir: Path) -> None:
    """Pushing with local deletion leaves empty engine/database folders behind; tidy them up."""
    from .fileutil import remove_empty_dirs

    gone = remove_empty_dirs(base_dir)
    if gone and not json_enabled():
        console.print(f"  [dim]Removed {len(gone)} empty folder(s).[/]")


def _refresh_local_manifest(base_dir: Path) -> None:
    from .manifest import write_local

    try:
        write_local(base_dir)
    except OSError as exc:
        warn(f"could not update manifest.json: {exc}")


def _refresh_destination_manifest(remote_path: str, extra: list[str], chains: dict | None = None) -> None:
    """List the destination once and publish manifest.json there so `pull` never has to traverse it."""
    from .manifest import refresh_remote

    try:
        refresh_remote(remote_path, extra, chains)
    except StorageError as exc:
        warn(f"could not update the manifest on {remote_path}: {exc}")


def _rel(base_dir: Path, f: Path) -> str:
    return f.relative_to(base_dir).as_posix()


def _confirmed_pushed(base_dir: Path, f: Path, destinations: list[str]) -> bool:
    """The push ledger says *f* (at its current size) reached every one of *destinations*."""
    from . import pushed

    try:
        size = f.stat().st_size
    except OSError:
        return False
    rel = _rel(Path(base_dir), f)
    return all(pushed.is_pushed(Path(base_dir), rel, size, d) for d in destinations)


def _record_push(base_dir: Path, remote_path: str, files: list[Path], extra: list[str]) -> None:
    """After a successful upload: note the files in the ledger and put each database's chain state next to them."""
    from . import pushed
    from .chains import upload_states

    pairs = []
    for f in files:
        try:
            pairs.append((_rel(base_dir, f), f.stat().st_size))
        except OSError:
            continue
    if not pairs:
        return
    try:
        pushed.record(base_dir, remote_path, pairs)
    except OSError as exc:
        warn(f"could not update the push ledger: {exc}")
        return
    keys = {"/".join(rel.split("/")[:2]) for rel, _size in pairs if rel.count("/") >= 2}
    try:
        upload_states(base_dir, remote_path, extra, keys)
    except (OSError, StorageError) as exc:
        warn(f"could not upload the incremental state files: {exc}")


def _upload(base_dir: Path, remote_path: str, transfer_args: list[str], count: int) -> None:
    """
    Upload *base_dir* to *remote_path*.

    Raises StorageError on failure so the caller never deletes local files after
    a failed transfer.
    """
    if _VERBOSE:
        console.print(f"[cyan]Uploading {count} file(s) → {remote_path}[/]") if not json_enabled() else None
        try:
            result = run_rclone_process(["copy", str(base_dir) + "/", remote_path, *transfer_args], None)
        except FileNotFoundError as exc:
            raise StorageError("rclone not found in PATH") from exc
        if result.returncode != 0:
            raise _upload_error(result.returncode, result.stderr or b"")
        return

    if json_enabled():
        # In JSON mode, we must capture output to prevent corrupting the stdout payload.
        try:
            result = subprocess.run(
                [rclone_bin(), "copy", str(base_dir) + "/", remote_path, *transfer_args],
                capture_output=True,
                check=False,
                env=rclone_env(),
                stdin=subprocess.DEVNULL,
            )
        except FileNotFoundError as exc:
            raise StorageError("rclone not found in PATH") from exc
        if result.returncode != 0:
            raise _upload_error(result.returncode, result.stderr or b"")
        return

    # Non-JSON mode: let rclone stream its native high-performance progress bar to the console.
    console.print(f"[cyan]Uploading {count} file(s) → {remote_path}[/]")
    try:
        result = subprocess.run(
            [rclone_bin(), "copy", str(base_dir) + "/", remote_path, *transfer_args, "--progress"],
            stdout=sys.stdout,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            check=False,
            env=rclone_env(),
        )
    except FileNotFoundError as exc:
        raise StorageError("rclone not found in PATH") from exc
    if result.returncode != 0:
        raise _upload_error(result.returncode, result.stderr or b"")

    console.print("[green]Upload complete.[/]")


# Files the interactive folder table counts; historically it also replaced the include patterns (kept as is).
_INTERACTIVE_PATTERNS = ["*.dump", "*.dump.gz", "*.sql", "*.sql.gz", "*.zip", "*.bak"]


def _resolve_base_dir(cfg: Config) -> Path:
    """BASE_DIR, or ./db-backup when it is missing; exits when neither exists."""
    base_dir = Path(cfg.base_dir).resolve()
    if not base_dir.is_dir():
        local_fallback = Path.cwd() / "db-backup"
        if local_fallback.is_dir():
            return local_fallback
        _die(f"Backup root directory not found: {base_dir}")
    return base_dir


def _resolve_target(cfg: Config, remote: str | None):
    """Parse the destination (--remote, PUSH_REMOTE, then REMOTE / S3_*); exits when there is none."""
    if not remote and cfg.push_remote:
        remote = cfg.push_remote  # PUSH_REMOTE: a configured rclone remote
    spec = remote or default_remote(cfg)
    if not spec:
        _die("No remote configured. Pass --remote, or set PUSH_REMOTE / REMOTE / S3_* (see `init push`).")
    try:
        return parse_remote(spec)
    except ValueError as exc:
        _die(str(exc))


def _resolve_quota_bytes(cfg: Config, quota: str | None) -> int:
    quota_text = (quota if quota is not None else cfg.push_quota).strip()
    if not quota_text or quota_text == "0":
        return 0
    from .quota import parse_size

    try:
        return parse_size(quota_text)
    except ValueError as exc:
        _die(str(exc))


def _ask_folders_and_range(
        base_dir: Path, schemas: list[str], since: int | None, until: int | None,
) -> tuple[list[str], int | None, int | None]:
    """Interactive step: show the backup folders, ask which to sync and the date range."""
    from . import prompt as q

    db_dirs = sorted([d for d in base_dir.iterdir() if d.is_dir() and not d.is_symlink()])
    if not db_dirs:
        _die(f"No backup folders found in {base_dir}")

    table = Table(show_header=True, header_style="bold")
    table.add_column("#", style="dim", width=4)
    table.add_column("Folder", min_width=24)
    table.add_column("Backups", justify="right")
    for i, d in enumerate(db_dirs):
        count = sum(len(list(d.rglob(pat))) for pat in _INTERACTIVE_PATTERNS)
        table.add_row(str(i), d.name, str(count))
    console.print(table)

    selected = q.checkbox(
        "Select folders to sync (Space to toggle, Enter to confirm, none = all)",
        choices=[q.Choice(db.name, value=db.name) for db in db_dirs],
    ).ask()
    if selected:
        schemas = selected

    if since is None or until is None:
        val = q.text("Date range in days (since, until) [e.g. '30, 0' for last 30 days, blank for all]",
                     default=f"{since or ''}, {until or ''}").ask()
        if val:
            parts = [p.strip() for p in val.split(",")]
            if len(parts) >= 1 and parts[0].isdigit():
                since = int(parts[0])
            if len(parts) >= 2 and parts[1].isdigit():
                until = int(parts[1])
    return schemas, since, until


def _select_files(
        base_dir: Path, patterns: list[str], *, since: int | None, until: int | None,
        schemas: list[str], keep_latest: int,
) -> list[Path]:
    """The local backups to send: matching the patterns, inside the date range and folders, newest N per database."""
    import time

    files = _collect_files(base_dir, patterns)
    now = time.time()
    if since is not None:
        cutoff = now - (since * 86400)
        files = [f for f in files if f.stat().st_mtime >= cutoff]
    if until is not None:
        cutoff = now - (until * 86400)
        files = [f for f in files if f.stat().st_mtime <= cutoff]
    if schemas:
        files = [f for f in files if any(s in f.parts for s in schemas)]
    if keep_latest:
        files = select_latest(files, keep_latest)
    return files


def _print_sync_header(
        base_dir: Path, remote_path: str, provider: str, keep_latest: int, prune_text: str, dry_run: bool,
) -> None:
    console.print()
    console.print(Panel(
        "[bold cyan]Off-site Sync[/]\n"
        f"  Local   : {base_dir}\n"
        f"  Remote  : {remote_path}\n"
        f"  Backend : {provider}\n"
        f"  Latest  : {keep_latest or 'all'} backup(s) per database\n"
        f"  Prune   : {prune_text}\n"
        f"  Dry run : {dry_run}",
        expand=False,
    ))


def _print_upload_table(base_dir: Path, files: list[Path], to_upload: list[Path], already: int) -> None:
    table = Table(show_header=True, header_style="bold")
    table.add_column("File", min_width=48)
    table.add_column("Size", justify="right")
    table.add_column("Upload")
    new = {id(f) for f in to_upload}
    for f in files:
        table.add_row(
            str(f.relative_to(base_dir)), human_file_size(f),
            "[green]new[/]" if id(f) in new else "[dim]already uploaded[/]",
        )
    console.print(table)
    console.print(f"  Total: [bold]{len(files)}[/] file(s), [bold]{len(to_upload)}[/] to upload"
                  + (f", {already} already at this destination" if already else ""))


def _build_transfer_args(
        cfg: Config, provider: str, *, patterns: list[str], schemas: list[str], use_list: bool, force: bool,
        bwlimit: str | None, transfers: int | None, checkers: int | None, max_transfer: str | None = None,
) -> list[str]:
    """rclone flags for the upload: provider and speed settings, overrides, and the include filters."""
    transfer_args = list(TRANSFER_ARGS) + provider_args(provider, cfg)
    transfer_args += _speed_args(cfg, provider, bwlimit)
    if provider == "local":  # the bandwidth/rate limits are for network uploads
        for flag in ("--bwlimit", "--tpslimit"):
            while flag in transfer_args:
                i = transfer_args.index(flag)
                del transfer_args[i:i + 2]
    else:
        transfer_args += _limit_args(cfg, max_transfer)
    if transfers is not None:
        for i, arg in enumerate(transfer_args):
            if arg == "--transfers":
                transfer_args[i+1] = str(transfers)
    if checkers is not None:
        for i, arg in enumerate(transfer_args):
            if arg == "--checkers":
                transfer_args[i+1] = str(checkers)

    if cfg.push_skip_existing and not force:
        transfer_args.append("--ignore-existing")  # dump names are unique: a name that exists is the same backup

    if not use_list:  # with --latest or skipped files the exact file list is passed via --files-from instead
        for pat in patterns:
            transfer_args += ["--include", pat]
        for s in schemas:
            transfer_args += ["--include", f"{s}/**"]
    return transfer_args


def _upload_files(
        cfg: Config, provider: str, base_dir: Path, remote_path: str, transfer_args: list[str],
        to_upload: list[Path], use_list: bool,
) -> None:
    """Run the upload (with an explicit file list when needed) and record what arrived in the ledger."""
    files_from: Path | None = None
    if use_list:
        import tempfile

        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8") as fh:
            fh.write("\n".join(f.relative_to(base_dir).as_posix() for f in to_upload) + "\n")
            files_from = Path(fh.name)
        transfer_args += ["--files-from", str(files_from)]
    try:
        _upload(base_dir, remote_path, transfer_args, len(to_upload))
    except UploadStopped as exc:
        # rclone stopped on purpose (the transfer cap or a provider limit): keep what arrived, leave the rest.
        arrived = _arrived(base_dir, remote_path, to_upload)
        _record_push(base_dir, remote_path, arrived, provider_args(provider, cfg))
        left = len(to_upload) - len(arrived)
        if not exc.capped:
            _die(
                f"Upload stopped by the provider after {len(arrived)} of {len(to_upload)} file(s): {exc}. "
                f"The other {left} stay local; push again once the limit resets."
            )
        warn(
            f"Transfer cap reached: {len(arrived)} of {len(to_upload)} file(s) uploaded, {left} left for the next "
            "push (raise PUSH_MAX_TRANSFER or pass --max-transfer to send more)."
        )
        return
    except StorageError as exc:
        _die(f"Upload failed — no local files were deleted: {exc}")
    finally:
        if files_from is not None:
            files_from.unlink(missing_ok=True)
    _record_push(base_dir, remote_path, to_upload, provider_args(provider, cfg))


def _arrived(base_dir: Path, remote_path: str, files: list[Path]) -> list[Path]:
    """The files among *files* that are on the remote at their local size (after an upload that stopped midway)."""
    import json
    import tempfile

    with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8") as fh:
        fh.write("\n".join(_rel(base_dir, f) for f in files) + "\n")
        listing = Path(fh.name)
    try:
        code, out, _err = _run_rclone(["lsjson", remote_path, "-R", "--files-only", "--files-from", str(listing)])
    finally:
        listing.unlink(missing_ok=True)
    if code != 0:
        return []  # cannot tell: record nothing, so nothing is deleted locally and the next push re-checks
    try:
        remote = {e["Path"]: e["Size"] for e in json.loads(out or "[]")}
    except (ValueError, KeyError, TypeError):
        return []
    arrived = []
    for f in files:
        try:
            if remote.get(_rel(base_dir, f)) == f.stat().st_size:
                arrived.append(f)
        except OSError:
            continue
    return arrived


def _delete_uploaded_locally(
        cfg: Config, base_dir: Path, files: list[Path], remote_path: str, dry_run: bool,
) -> int:
    """Delete local files the ledger confirms are at the destination; returns how many were removed."""
    removed = 0
    _section("Local cleanup")
    for f in files:
        if dry_run:
            console.print(f"  [dim][DRY RUN] Would remove: {f}[/]")
        elif f.exists():
            if not _confirmed_pushed(base_dir, f, [remote_path]):
                console.print(f"  [yellow]Kept (not recorded as uploaded): {f}[/]")
                continue
            f.unlink()
            removed += 1
            console.print(f"  [dim]Removed: {f}[/]")
    if removed:
        _remove_empty_local_dirs(base_dir)
    if removed and cfg.manifest:
        _refresh_local_manifest(base_dir)
    return removed


def _prune_remote_by_age(
        cfg: Config, provider: str, remote_path: str, patterns: list[str], days: int, *,
        dry_run: bool, transfers: int | None, checkers: int | None,
) -> tuple[list[str], list[str]]:
    """Delete remote files older than *days* per pattern; returns (patterns pruned, error messages)."""
    pruned: list[str] = []
    prune_errors: list[str] = []
    _section(f"Pruning remote files older than {days} days")
    for pat in patterns:
        prune_args = [
            *provider_args(provider, cfg),
            "--min-age", f"{days}d",
            "--include", pat,
            "--tpslimit", "10",
            "--rmdirs",
        ]
        p_transfers = str(transfers) if transfers is not None else "2"
        p_checkers = str(checkers) if checkers is not None else "4"
        prune_args += ["--transfers", p_transfers, "--checkers", p_checkers]
        if dry_run:
            prune_args.append("--dry-run")
        console.print(f"  [dim]Pruning pattern: {pat}[/]")
        try:
            code, _stdout, err = _run_rclone(["delete", remote_path, *prune_args], timeout=1800)
            if code != 0:
                raise RuntimeError(err.strip().splitlines()[-1] if err.strip() else f"exit {code}")
            pruned.append(pat)
        except Exception as exc:
            prune_errors.append(f"{pat}: {exc}")
            console.print(f"  [yellow]Warning: prune failed for '{pat}': {exc}[/]")
    return pruned, prune_errors


def _enforce_remote_quota(
        cfg: Config, provider: str, remote_path: str, quota_bytes: int, dry_run: bool, prune_errors: list[str],
):
    """Prune the remote down to the quota; failures are appended to *prune_errors*. Returns the report or None."""
    from .quota import enforce_quota, print_report

    _section("Remote quota")
    try:
        quota_report = enforce_quota(
            remote_path, provider_args(provider, cfg), quota=quota_bytes,
            target_pct=cfg.push_quota_target, keep=cfg.push_quota_keep, dry_run=dry_run,
        )
        print_report(quota_report)
        if quota_report.over:
            prune_errors.append("quota: still over the limit after pruning")
        return quota_report
    except StorageError as exc:
        prune_errors.append(f"quota: {exc}")
        console.print(f"  [yellow]Warning: quota check failed: {exc}[/]")
        return None


@dataclass
class SyncOptions:
    """Every knob of one sync/push run; ``run_sync`` accepts them as keyword arguments."""

    remote: str | list[str] | None = None
    dry_run: bool = False
    age_days: int | None = None
    include_patterns: list[str] | None = None
    delete_local: bool = True
    show_remotes: bool = False
    transfers: int | None = None
    checkers: int | None = None
    bwlimit: str | None = None
    max_transfer: str | None = None
    since: int | None = None
    until: int | None = None
    schemas: list[str] = field(default_factory=list)
    interactive: bool = True
    latest: int | None = None
    quota: str | None = None
    force: bool = False


def _sync_one(cfg: Config, opts: SyncOptions, *, collect: list | None = None, out: dict | None = None) -> int:
    """Sync backups to one destination (rclone remote or local folder), then prune old files there."""
    schemas, since, until, transfers = list(opts.schemas), opts.since, opts.until, opts.transfers

    def _out(payload: dict) -> None:
        if collect is not None:
            collect.append(payload)
        else:
            emit(payload)

    if opts.show_remotes:
        names = list_remotes()
        if json_enabled():
            emit({"command": "sync", "action": "list-remotes", "remotes": names})
        else:
            _section("Configured rclone remotes")
            for name in names or []:
                console.print(f"  {name}:")
            if not names:
                console.print("  [yellow]No remotes configured. Run `rclone config`.[/]")
        return EXIT_OK

    if not rclone_available():
        _die("rclone not found in PATH. Install it from https://rclone.org/install/")

    # ── Plan: destination, limits, what to send ────────────────────────────────
    target = _resolve_target(cfg, opts.remote)
    provider = target.provider
    remote_path = target.location
    quota_bytes = _resolve_quota_bytes(cfg, opts.quota)
    # Age pruning only runs when --days is given. It used to default to 2 days, which deleted freshly
    # uploaded backups that were older than that straight away; use --days or a quota to limit the remote.
    days = opts.age_days if opts.age_days is not None else 0
    prune_by_age = opts.age_days is not None
    prune_text = f"files older than {days} days on remote" if prune_by_age else "off (set --days N or a quota)"
    patterns = opts.include_patterns or cfg.push_include or ["*"]
    keep_latest = cfg.push_latest if opts.latest is None else max(0, opts.latest)

    base_dir = _resolve_base_dir(cfg)
    if opts.interactive and not json_enabled():
        schemas, since, until = _ask_folders_and_range(base_dir, schemas, since, until)
        patterns = _INTERACTIVE_PATTERNS

    if provider == "local":
        dest_dir = Path(remote_path).resolve()
        if dest_dir == base_dir or base_dir in dest_dir.parents:
            _die(f"Destination {dest_dir} is inside the backup folder {base_dir}; choose a folder outside it.")

    if not json_enabled():
        _print_sync_header(base_dir, remote_path, provider, keep_latest, prune_text, opts.dry_run)

    _section("Files to sync")
    files = _select_files(base_dir, patterns, since=since, until=until, schemas=schemas, keep_latest=keep_latest)
    if out is not None:
        out["files"], out["base_dir"] = files, base_dir

    if not files:
        message = f"No files matching patterns in {base_dir}. Nothing to do."
        if json_enabled():
            _out({
                "command": "sync", "status": "ok", "remote": remote_path,
                "uploaded": 0, "pruned": False, "detail": message,
            })
        else:
            console.print(f"  [yellow]{message}[/]")
        return EXIT_OK

    # Files the ledger already shows at this destination are not sent again (unless --force).
    to_upload = list(files)
    if cfg.push_skip_uploaded and not opts.force:
        to_upload = [f for f in files if not _confirmed_pushed(base_dir, f, [remote_path])]
    already = len(files) - len(to_upload)
    use_list = bool(keep_latest) or already > 0  # an explicit file list replaces the include patterns

    if not json_enabled():
        _print_upload_table(base_dir, files, to_upload, already)

    transfers = cfg.push_transfers if transfers is None else transfers
    transfer_args = _build_transfer_args(
        cfg, provider, patterns=patterns, schemas=schemas, use_list=use_list, force=opts.force,
        bwlimit=opts.bwlimit, transfers=transfers, checkers=opts.checkers, max_transfer=opts.max_transfer,
    )

    # ── Execute: upload, local cleanup, remote prune, quota ────────────────────
    _section("Uploading")
    if opts.dry_run:
        console.print(f"  [dim][DRY RUN] Would copy {len(to_upload)} file(s) {base_dir}/ → {remote_path}[/]")
        for f in to_upload:
            console.print(f"  [dim]  {f.relative_to(base_dir)}[/]")
        if already:
            console.print(f"  [dim]  ({already} file(s) already uploaded are skipped; --force sends them again)[/]")
    elif not to_upload:
        console.print(f"  [green]Nothing new to upload:[/] all {len(files)} file(s) are already at {remote_path}.")
    else:
        _upload_files(cfg, provider, base_dir, remote_path, transfer_args, to_upload, use_list)

    removed = _delete_uploaded_locally(cfg, base_dir, files, remote_path, opts.dry_run) if opts.delete_local else 0

    pruned: list[str] = []
    prune_errors: list[str] = []
    if prune_by_age:
        pruned, prune_errors = _prune_remote_by_age(
            cfg, provider, remote_path, patterns, days,
            dry_run=opts.dry_run, transfers=transfers, checkers=opts.checkers,
        )

    quota_report = None
    if quota_bytes:
        quota_report = _enforce_remote_quota(cfg, provider, remote_path, quota_bytes, opts.dry_run, prune_errors)

    if cfg.manifest and not opts.dry_run:
        from .chains import chains_from_states

        _refresh_destination_manifest(remote_path, provider_args(provider, cfg), chains_from_states(base_dir))

    # ── Report ─────────────────────────────────────────────────────────────────
    status = "warn" if prune_errors else "ok"
    if json_enabled():
        _out({
            "command": "sync",
            "status": status,
            "remote": remote_path,
            "backend": provider,
            "files": len(files),
            "latest": keep_latest,
            "quota": quota_report.to_dict() if quota_report else None,
            "uploaded": 0 if opts.dry_run else len(to_upload),
            "skipped_already_uploaded": already,
            "removed_locally": removed,
            "pruned_patterns": pruned,
            "prune_errors": prune_errors,
            "dry_run": opts.dry_run,
        })
    else:
        console.print()
        if prune_errors:
            console.print(Panel(
                f"[bold yellow]SYNC COMPLETE — {len(prune_errors)} prune pattern(s) failed[/]\n"
                f"[dim]Upload and local cleanup succeeded.[/]",
                expand=False,
            ))
        else:
            console.print(Panel("[bold green]SYNC COMPLETE[/]", expand=False))

    return EXIT_OK


def resolve_destinations(cfg: Config, remote: str | list[str] | None = None) -> list[str]:
    """
    Where to push: ``--remote`` (repeatable), else ``PUSH_REMOTE``, else ``REMOTE`` / ``S3_*``.

    An entry is an rclone remote (``name:path``) or a local folder. ``|`` separates several
    destinations inside one value, for example ``PUSH_REMOTE=akilimo-bkp:backups|D:/OneDrive/Backups``.
    """
    items = [remote] if isinstance(remote, str) else list(remote or [])
    if not items and cfg.push_remote:
        items = [cfg.push_remote]
    found: list[str] = []
    for item in items:
        for part in item.split("|"):
            part = part.strip()
            if part and part not in found:
                found.append(part)
    if not found and items:
        return [items[0]]  # an explicit but blank value is an error, not a reason to use the default
    if not found:
        fallback = default_remote(cfg)
        if fallback:
            found.append(fallback)
    return found


def run_sync(cfg: Config, opts: SyncOptions | None = None, **kwargs) -> int:
    """Push backups to one or several destinations. Local files are deleted only after every upload succeeded."""
    opts = replace(opts or SyncOptions(), **kwargs)
    if opts.show_remotes:
        return _sync_one(cfg, SyncOptions(show_remotes=True))
    dests = resolve_destinations(cfg, opts.remote)
    if len(dests) <= 1:
        return _sync_one(cfg, replace(opts, remote=dests[0] if dests else None))

    delete_local, interactive, dry_run = opts.delete_local, opts.interactive, opts.dry_run
    if not json_enabled():
        console.print()
        console.print(Panel(
            "[bold cyan]Push to " + str(len(dests)) + " destinations[/]\n" + "\n".join(f"  - {d}" for d in dests),
            expand=False,
        ))
        if interactive:
            console.print("  [dim]Interactive selection is skipped when pushing to several destinations.[/]")

    collected: list[dict] = []
    outcomes: list[tuple[str, int]] = []
    selection: dict = {}
    for dest in dests:
        if not json_enabled():
            _section(f"Destination: {dest}")
        this: dict = {}
        try:
            code = _sync_one(
                cfg, replace(opts, remote=dest, delete_local=False, interactive=False),
                collect=collected if json_enabled() else None, out=this,
            )
        except SystemExit as exc:  # _die inside one destination must not stop the others
            code = exc.code if isinstance(exc.code, int) and exc.code else EXIT_FAILURE
        outcomes.append((dest, code))
        selection = this or selection

    failed = [dest for dest, code in outcomes if code]
    files = selection.get("files") or []
    removed = 0
    if delete_local and files and not dry_run:
        if failed:
            if not json_enabled():
                console.print(f"\n  [yellow]Local files kept: {len(failed)} destination(s) failed.[/]")
        else:
            for f in files:
                if f.exists() and _confirmed_pushed(selection["base_dir"], f, dests):
                    f.unlink()
                    removed += 1
            if removed and selection.get("base_dir"):
                _remove_empty_local_dirs(selection["base_dir"])
            if removed and cfg.manifest and selection.get("base_dir"):
                _refresh_local_manifest(selection["base_dir"])
            if not json_enabled():
                console.print(f"\n  [dim]Removed {removed} local file(s) after all uploads succeeded.[/]")

    if json_enabled():
        emit({
            "command": "sync",
            "status": "fail" if failed else "ok",
            "destinations": [{"destination": d, "exit_code": c} for d, c in outcomes],
            "details": collected,
            "removed_locally": removed,
        })
    elif failed:
        console.print(Panel(
            f"[bold red]PUSH FINISHED — {len(failed)} of {len(dests)} destination(s) failed[/]", expand=False,
        ))
    else:
        console.print(Panel(f"[bold green]PUSH COMPLETE — {len(dests)} destinations[/]", expand=False))
    return EXIT_FAILURE if failed else EXIT_OK
