"""Configuration dataclass and config file parser (.backup / .env)."""

from __future__ import annotations

import json
import os
import re
import shutil
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from rich.console import Console as _Console

_console = _Console(stderr=True)


class DbType(StrEnum):
    POSTGRES = "postgres"
    MARIADB = "mariadb"
    MSSQL = "mssql"


# Maps each engine to the config key prefix used in multi-engine mode
_ENGINE_PREFIXES: dict[str, str] = {
    DbType.POSTGRES: "PG_",
    DbType.MARIADB: "MY_",
    DbType.MSSQL: "MS_",
}


DEFAULT_BINLOG_CMD = "mariadb-binlog"
LEGACY_BINLOG_CMD = "mysqlbinlog"


@dataclass
class Config:
    user: str = "postgres"
    password: str = ""
    host: str = "127.0.0.1"
    port: int = 5432
    service: str = "postgres"  # Docker container name
    use_docker: bool = True
    base_dir: str = ""  # backup root directory (raw root)
    compress: bool = False
    days_to_keep: int = 7
    # Incremental backups — dump only what changed since the last full dump;
    # the base dump is kept until a new chain supersedes it.
    incremental: bool = False
    incremental_keep: int = 5
    incremental_full_day: str = ""  # INCREMENTAL_FULL_DAY: weekday that starts a new full chain (blank = by length)
    incremental_keep_chains: int = 1  # INCREMENTAL_KEEP_CHAINS: full chains (full dump + increments) kept
    incremental_min_size: int = 400 * 1024 * 1024  # INCREMENTAL_MIN_SIZE (bytes): big schemas are candidates
    incremental_databases: list[str] = field(default_factory=list)  # empty = every database
    incremental_schemas: list[str] = field(default_factory=list)  # PostgreSQL: empty = every schema
    incremental_schema_map: dict[str, list[str]] = field(default_factory=dict)  # per database; wins over the list
    backup_databases: list[str] = field(default_factory=list)  # empty = every database
    exclude_databases: list[str] = field(default_factory=list)  # BACKUP_EXCLUDE_DATABASES: never backed up
    exclude_databases_cli: list[str] = field(default_factory=list)  # --exclude-db: also filters an explicit --db
    force_full: bool = False  # --full (run-time only): incremental databases start a new chain with a full dump
    # Operations: retention profile, lifecycle hooks, size-trend warning
    keep_last: int = 0  # keep only the newest N backups per database (0 = off)
    replace_window: int = 0  # BACKUP_REPLACE_WINDOW in seconds; a new full backup replaces earlier ones this recent
    retention: str = ""            # RETENTION — e.g. "daily=7,weekly=4,monthly=12" (overrides KEEP_DAYS)
    hook_pre_backup: str = ""      # PRE_BACKUP_HOOK — command; non-zero exit aborts the backup
    hook_post_backup: str = ""     # POST_BACKUP_HOOK — command; failure only warns
    size_warn_ratio: float = 0.5   # SIZE_WARN_RATIO — warn when a dump is < ratio x previous (0 = off)
    rclone_cmd: str = "rclone"     # RCLONE_CMD — rclone executable (name or full path, e.g. D:/tools/rclone.exe)
    # Push/pull defaults: a configured rclone remote
    local_ignore_size: str = "auto"  # LOCAL_IGNORE_SIZE — skip rclone's size check on plain folders (auto/true/false)
    push_max_transfer: str = ""    # PUSH_MAX_TRANSFER — most data one push sends, e.g. 20G ("" = no cap)
    push_quota: str = ""           # PUSH_QUOTA — size limit for the remote backup path, e.g. 50G ("" = off)
    push_quota_target: int = 90    # PUSH_QUOTA_TARGET — prune down to this percent of the quota
    push_quota_keep: int = 1       # PUSH_QUOTA_KEEP — newest backups per database that are never pruned
    wal_prune: bool = True          # WAL_PRUNE — prune WAL_ARCHIVE_DIR after PostgreSQL backups (needs a folder)
    wal_archive_dir: str = ""       # WAL_ARCHIVE_DIR — where archive_command copies WAL segments
    wal_keep_days: int = 7          # WAL_KEEP_DAYS — keep segments newer than this (0 = keep everything)
    push_skip_uploaded: bool = True  # PUSH_SKIP_UPLOADED — never re-send files the push ledger says already arrived
    push_skip_existing: bool = True  # PUSH_SKIP_EXISTING — rclone --ignore-existing: skip names the destination holds
    push_delete_local: bool = True # PUSH_DELETE_LOCAL — delete local files after a successful push (false = keep them)
    restore_dirs: list[str] = field(default_factory=list)  # RESTORE_DIRS — extra roots restore can read
    restore_dir: str = ""          # runtime: root chosen for this restore (empty = BASE_DIR), not a setting
    push_include: list[str] = field(default_factory=list)  # PUSH_INCLUDE — globs push uploads (empty = all)
    pull_include: list[str] = field(default_factory=list)  # PULL_INCLUDE — globs pull downloads (empty = all)
    push_latest: int = 1           # PUSH_LATEST — newest backups per database to upload (0 = all)
    push_bwlimit: str = "2M"       # PUSH_BWLIMIT — upload bandwidth cap (rclone syntax); "0" / "off" = unlimited
    push_tpslimit: int = 10        # PUSH_TPSLIMIT — API transactions per second (0 = unlimited)
    push_transfers: int = 4        # PUSH_TRANSFERS — files uploaded in parallel
    push_streams: int = 4          # PUSH_STREAMS — connections used to upload one large file
    push_remote: str = ""          # PUSH_REMOTE — configured rclone remote (e.g. akilimo-bkp:/in); beats REMOTE
    pull_delete_remote: bool = False  # PULL_DELETE_REMOTE — delete server files after they are safely pulled
    pull_keep_remote: int = 0      # PULL_KEEP_REMOTE — newest backups per database to leave on the server
    pull_exclude: str = ""         # PULL_EXCLUDE — globs of files pull never downloads, separated by |
    pull_remote: str = ""          # PULL_REMOTE — configured rclone remote to pull from (e.g. akilimo-bkp:)
    pull_latest: int = 1           # PULL_LATEST — newest backups per database to pull (0 = all)
    pull_transfers: int = 4        # PULL_TRANSFERS — files downloaded in parallel inside each folder job
    pull_streams: int = 8          # PULL_STREAMS — connections used to download one large file
    cronitor_api_key: str = ""     # CRONITOR_API_KEY — telemetry key used by `exec` / scheduled jobs
    cronitor_url: str = "https://cronitor.link"  # CRONITOR_URL — telemetry base URL
    manifest: bool = True          # MANIFEST — keep manifest.json (an index of all backups) up to date
    # Encryption at rest (age by default, gpg supported)
    encrypt: bool = False
    encrypt_tool: str = "age"
    encrypt_recipient: str = ""
    encrypt_identity_file: str = ""
    encrypt_passphrase_file: str = ""
    # Notifications (webhook and/or command hooks)
    notify_on: str = ""            # NOTIFY_ON — success | failure | all
    notify_url: str = ""           # NOTIFY_URL — webhook endpoint
    notify_timeout: int = 15       # NOTIFY_TIMEOUT
    notify_hook_success: str = ""  # NOTIFY_HOOK_SUCCESS — command template
    notify_hook_failure: str = ""  # NOTIFY_HOOK_FAILURE — command template
    # Off-site sync (rclone)
    remote: str = ""                   # REMOTE — default rclone remote (e.g. "s3:bucket" or "my-b2:")
    s3_remote: str = ""                 # S3_REMOTE — rclone remote name
    s3_bucket: str = ""                 # S3_BUCKET
    s3_prefix: str = ""                 # S3_PREFIX — key prefix inside the bucket
    s3_provider: str = ""               # S3_PROVIDER — Minio, Wasabi, ...
    s3_region: str = ""                 # S3_REGION
    s3_endpoint: str = ""               # S3_ENDPOINT — for self-hosted S3
    s3_access_key_id: str = ""          # S3_ACCESS_KEY_ID
    s3_secret_access_key: str = ""      # S3_SECRET_ACCESS_KEY

    connection_timeout: int = 30  # seconds; applies to driver connect + docker subprocess checks
    pg_dump_jobs: int = 1  # >1 dumps tables in parallel (pg_dump -F d -j N), packed into one file
    pg_dump_level: int | None = None  # pg_dump -Z level 0-9; None = pg_dump default
    # n8n volume backup
    n8n_services: list[str] = field(default_factory=lambda: ["n8n"])
    skip_services: list[str] = field(default_factory=lambda: [])
    psql_cmd: str = "psql"
    pg_dump_cmd: str = "pg_dump"
    pg_restore_cmd: str = "pg_restore"
    # Engine selector
    db_type: DbType = DbType.POSTGRES
    # MariaDB / MySQL specific
    mysql_dump_cmd: str = "mariadb-dump"
    mysql_cmd: str = "mysql"
    mysql_binlog_cmd: str = DEFAULT_BINLOG_CMD
    # MSSQL specific
    mssql_backup_dir: str = "/var/opt/mssql/backups"  # path inside container
    config_source: Path | None = field(default=None, repr=False)  # which file was loaded

    def binlog_command(self) -> str:
        """
        The binary-log reader to run for MariaDB incremental backups.

        The default is ``mariadb-binlog`` (MariaDB 11 no longer ships ``mysqlbinlog``). When the default is
        not installed on this host but ``mysqlbinlog`` is (MySQL, older MariaDB), that is used instead.
        An explicitly configured command is always used as given, and so is any command in Docker mode,
        where it runs inside the container.
        """
        if self.mysql_binlog_cmd != DEFAULT_BINLOG_CMD or self.use_docker:
            return self.mysql_binlog_cmd
        if shutil.which(DEFAULT_BINLOG_CMD) is None and shutil.which(LEGACY_BINLOG_CMD):
            return LEGACY_BINLOG_CMD
        return self.mysql_binlog_cmd

    def schemas_for(self, db: str) -> list[str]:
        """Schemas tracked for increments of *db*: its own entry, else the shared list (empty = every schema)."""
        return self.incremental_schema_map.get(db) or self.incremental_schemas

    @property
    def backup_dir(self) -> Path:
        """
        Return the effective backup directory with db_type suffix appended.
        Example: /backups/postgres, /backups/mariadb, /backups/mssql
        """
        return Path(self.base_dir) / self.db_type.value

    def restore_root(self) -> str:
        """The folder restore reads backups from: the one picked for this run, else BASE_DIR."""
        return self.restore_dir or self.base_dir

    def restore_roots(self) -> list[str]:
        """BASE_DIR first, then RESTORE_DIRS (folders or rclone remotes), without duplicates."""
        import os

        seen: set[str] = set()
        roots: list[str] = []
        for root in [self.base_dir, *self.restore_dirs]:
            if not root:
                continue
            key = (
                root.strip().rstrip("/").lower() if looks_remote(root)
                else os.path.normcase(os.path.abspath(os.path.expanduser(root)))
            )
            if key not in seen:
                seen.add(key)
                roots.append(root)
        return roots


def _parse_env_file(path: Path) -> dict[str, str]:
    """
    Parse a shell-style key=value file (.backup or .env).

    Rules (matches docker-compose / python-dotenv behaviour):
    - Blank lines and lines starting with # are ignored
    - Leading `export ` is stripped
    - Quoted values  ("..." or '...'):  inner content is used verbatim, no comment stripping
    - Unquoted values: trailing whitespace stripped, then inline # comments stripped
      (a space or tab before # is required to distinguish '#' in a value from a comment)
    """
    result: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        line = re.sub(r"^export\s+", "", line)
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip()

        if len(val) >= 2 and val[0] in ('"', "'") and val[-1] == val[0]:
            # Quoted value — use content verbatim (no comment stripping inside quotes)
            val = val[1:-1]
        else:
            # Unquoted value — strip trailing inline comment (space/tab + # required)
            val = re.sub(r"[ \t]#.*$", "", val).rstrip()

        result[key] = val
    return result


def looks_remote(spec: str) -> bool:
    """True for an rclone remote (``s3:bucket/dir``); False for a folder, including ``D:\\x`` and ``./x:y``."""
    head, sep, tail = (spec or "").strip().partition(":")
    drive_letter = len(head) == 1 and head.isalpha() and tail[:1] in ("/", chr(92))
    return bool(sep) and "/" not in head and chr(92) not in head and not drive_letter


def split_paths(text: str) -> list[str]:
    """``D:\\a b | E:\\c`` -> ['D:\\a b', 'E:\\c'] (``|`` separated; spaces inside a path are kept)."""
    return [p.strip().strip('"') for p in (text or "").split("|") if p.strip().strip('"')]


def split_globs(text: str) -> list[str]:
    """``*.dump.gz | postgres/**`` -> ['*.dump.gz', 'postgres/**'] (| or whitespace separated)."""
    return [p for p in re.split(r"[|\s]+", text or "") if p]


DEFAULT_REPLACE_WINDOW = "15m"
# Weekday names INCREMENTAL_FULL_DAY accepts, Monday first (index = datetime.weekday()).
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


def _parse_min_size(text: str) -> int:
    from .quota import parse_size

    return parse_size(text)


def parse_duration(text: str) -> int:
    """
    Seconds in *text*: ``15m``, ``90s``, ``2h``, ``1d``, or a bare number of minutes (``15``).
    Blank, ``0``, ``off``, ``no`` and ``false`` mean 0 (off). Raises ValueError otherwise; capped at one day.
    """
    value = (text or "").strip().lower()
    if value in ("", "0", "off", "no", "false", "none"):
        return 0
    match = re.fullmatch(r"(\d+)\s*([smhd]?)", value)
    if not match:
        raise ValueError("expected a duration such as 15m, 90s, 2h or 1d (0 or off = disabled)")
    seconds = int(match.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400, "": 60}[match.group(2)]
    return min(seconds, 86400)


def parse_schema_map(text: str) -> dict[str, list[str]]:
    """Parse ``{"app": ["public"], "crm": ["sales", "audit"]}`` (database -> schemas). Blank gives {}."""
    value = (text or "").strip()
    if not value:
        return {}
    try:
        data = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError(f"not valid JSON: {exc.msg}") from None
    if not isinstance(data, dict) or not all(
        isinstance(k, str) and isinstance(v, list) and all(isinstance(i, str) for i in v) for k, v in data.items()
    ):
        raise ValueError('must be a JSON object of database -> list of schemas, e.g. {"app":["public"]}')
    return {k: list(dict.fromkeys(i.strip() for i in v if i.strip())) for k, v in data.items() if k.strip()}


def parse_db_list(text: str) -> list[str]:
    """
    Parse a database list: a JSON array (``["app","crm"]``) or, leniently, comma separated names.

    Raises ValueError when a JSON array holds anything but strings.
    """
    value = (text or "").strip()
    if not value:
        return []
    if value.startswith("["):
        try:
            items = json.loads(value)
        except json.JSONDecodeError as exc:
            raise ValueError(f"not valid JSON: {exc.msg}") from None
        if not isinstance(items, list) or not all(isinstance(i, str) for i in items):
            raise ValueError("must be a JSON list of database names")
    else:
        items = value.split(",")
    names: list[str] = []
    for item in items:
        name = item.strip()
        if name and name not in names:
            names.append(name)
    return names


def engine_list_key(key: str, engine: str) -> str:
    """``BACKUP_DATABASES`` + ``postgres`` -> ``PG_BACKUP_DATABASES`` (the per-engine form of a list key)."""
    return _ENGINE_PREFIXES[DbType(engine)] + key


def _load_engine_lists(cfg: Config, get) -> None:
    """
    BACKUP_DATABASES / INCREMENTAL_DATABASES are per engine: database names on a PostgreSQL server mean
    nothing on MariaDB. ``PG_`` / ``MY_`` / ``MS_`` keys hold each engine's list; the unprefixed key is
    the shorthand for the engine named by ``DB_TYPE`` and is ignored for every other engine.
    """
    try:
        file_engine = DbType(get("DB_TYPE", "postgres").strip().lower())
    except ValueError:
        file_engine = DbType.POSTGRES
    unset = "\0unset"

    def one(key: str) -> list[str]:
        value = get(engine_list_key(key, cfg.db_type), unset)
        if value == unset:
            value = get(key, "") if cfg.db_type == file_engine else ""
        try:
            return parse_db_list(value)
        except ValueError:
            return []

    cfg.backup_databases = one("BACKUP_DATABASES")
    cfg.exclude_databases = one("BACKUP_EXCLUDE_DATABASES")
    cfg.incremental_databases = one("INCREMENTAL_DATABASES")


def _load_pg_dump(cfg: Config, get) -> None:
    """PG_DUMP_JOBS (parallel table dump) and PG_DUMP_LEVEL (pg_dump -Z compression level)."""
    try:
        cfg.pg_dump_jobs = min(64, max(1, int(get("PG_DUMP_JOBS", "1"))))
    except ValueError:
        cfg.pg_dump_jobs = 1
    raw = get("PG_DUMP_LEVEL", "").strip()
    cfg.pg_dump_level = int(raw) if raw.isdigit() and 0 <= int(raw) <= 9 else None


def _load_incremental(cfg: Config, get) -> None:
    """Parse INCREMENTAL / INCREMENTAL_KEEP / INCREMENTAL_DATABASES from any lookup callable."""
    cfg.incremental = get("INCREMENTAL", "false").strip().lower() in ("true", "1", "yes")
    try:
        cfg.incremental_min_size = _parse_min_size(get("INCREMENTAL_MIN_SIZE", "400M"))
    except ValueError:
        cfg.incremental_min_size = 400 * 1024 * 1024
    try:
        cfg.incremental_keep = int(get("INCREMENTAL_KEEP", "5"))
    except ValueError:
        cfg.incremental_keep = 5
    day = get("INCREMENTAL_FULL_DAY", "").strip().lower()
    cfg.incremental_full_day = day if day in WEEKDAYS else ""
    try:
        cfg.incremental_keep_chains = max(1, int(get("INCREMENTAL_KEEP_CHAINS", "1")))
    except ValueError:
        cfg.incremental_keep_chains = 1
    try:
        cfg.incremental_schemas = parse_db_list(get("INCREMENTAL_SCHEMAS", ""))
    except ValueError:
        cfg.incremental_schemas = []
    try:
        cfg.incremental_schema_map = parse_schema_map(get("INCREMENTAL_DB_SCHEMAS", ""))
    except ValueError:
        cfg.incremental_schema_map = {}


def _load_ops(cfg: Config, get) -> None:
    """Parse RETENTION / lifecycle hooks / SIZE_WARN_RATIO from any lookup callable."""
    cfg.retention = get("RETENTION", "").strip()
    try:
        on = get("BACKUP_REPLACE", "false").strip().lower() in ("true", "1", "yes", "on")
        cfg.replace_window = parse_duration(get("BACKUP_REPLACE_WINDOW", DEFAULT_REPLACE_WINDOW)) if on else 0
    except ValueError:
        cfg.replace_window = 0
    try:
        cfg.keep_last = max(0, int(get("KEEP_LAST", "0")))
    except ValueError:
        cfg.keep_last = 0
    cfg.manifest = get("MANIFEST", "true").strip().lower() not in ("false", "0", "no", "off")
    cfg.cronitor_api_key = get("CRONITOR_API_KEY", "").strip()
    cfg.cronitor_url = get("CRONITOR_URL", "https://cronitor.link").strip() or "https://cronitor.link"
    cfg.hook_pre_backup = get("PRE_BACKUP_HOOK", "").strip()
    cfg.hook_post_backup = get("POST_BACKUP_HOOK", "").strip()
    try:
        cfg.size_warn_ratio = max(0.0, float(get("SIZE_WARN_RATIO", "0.5")))
    except ValueError:
        cfg.size_warn_ratio = 0.5


def _load_pull(cfg: Config, get) -> None:
    """Parse RCLONE_CMD / PULL_REMOTE / PUSH_REMOTE from any lookup callable."""
    cfg.rclone_cmd = get("RCLONE_CMD", "rclone").strip() or "rclone"
    cfg.pull_remote = get("PULL_REMOTE", "").strip()
    for attr, key, default, low, high in (
        ("pull_latest", "PULL_LATEST", 1, 0, 1000),
        ("pull_transfers", "PULL_TRANSFERS", 4, 1, 64),
        ("pull_streams", "PULL_STREAMS", 8, 1, 64),
    ):
        try:
            setattr(cfg, attr, min(high, max(low, int(get(key, str(default))))))
        except ValueError:
            setattr(cfg, attr, default)
    cfg.pull_exclude = get("PULL_EXCLUDE", "").strip()
    cfg.pull_delete_remote = get("PULL_DELETE_REMOTE", "false").strip().lower() in ("true", "1", "yes", "on")
    try:
        cfg.pull_keep_remote = max(0, int(get("PULL_KEEP_REMOTE", "0")))
    except ValueError:
        cfg.pull_keep_remote = 0
    cfg.push_remote = get("PUSH_REMOTE", "").strip()
    cfg.push_delete_local = get("PUSH_DELETE_LOCAL", "true").strip().lower() not in ("false", "0", "no", "off")
    cfg.wal_prune = get("WAL_PRUNE", "true").strip().lower() not in ("false", "0", "no", "off")
    cfg.wal_archive_dir = get("WAL_ARCHIVE_DIR", "").strip()
    try:
        cfg.wal_keep_days = min(3650, max(0, int(get("WAL_KEEP_DAYS", "7"))))
    except ValueError:
        cfg.wal_keep_days = 7
    cfg.push_skip_uploaded = get("PUSH_SKIP_UPLOADED", "true").strip().lower() not in ("false", "0", "no", "off")
    cfg.push_skip_existing = get("PUSH_SKIP_EXISTING", "true").strip().lower() not in ("false", "0", "no", "off")
    cfg.push_quota = get("PUSH_QUOTA", "").strip()
    cfg.push_max_transfer = get("PUSH_MAX_TRANSFER", "").strip()
    cfg.local_ignore_size = get("LOCAL_IGNORE_SIZE", "auto").strip().lower()
    if cfg.local_ignore_size not in ("auto", "true", "false"):
        cfg.local_ignore_size = "auto"
    if cfg.push_max_transfer.lower() in ("0", "off", "none"):
        cfg.push_max_transfer = ""
    try:
        cfg.push_quota_target = min(100, max(1, int(get("PUSH_QUOTA_TARGET", "90"))))
    except ValueError:
        cfg.push_quota_target = 90
    try:
        cfg.push_quota_keep = max(0, int(get("PUSH_QUOTA_KEEP", "1")))
    except ValueError:
        cfg.push_quota_keep = 1
    cfg.restore_dirs = split_paths(get("RESTORE_DIRS", ""))
    cfg.push_include = split_globs(get("PUSH_INCLUDE", ""))
    cfg.pull_include = split_globs(get("PULL_INCLUDE", ""))
    cfg.push_bwlimit = get("PUSH_BWLIMIT", "2M").strip() or "2M"
    for attr, key, default, low, high in (
        ("push_tpslimit", "PUSH_TPSLIMIT", 10, 0, 1000),
        ("push_transfers", "PUSH_TRANSFERS", 4, 1, 64),
        ("push_streams", "PUSH_STREAMS", 4, 1, 64),
    ):
        try:
            setattr(cfg, attr, min(high, max(low, int(get(key, str(default))))))
        except ValueError:
            setattr(cfg, attr, default)
    try:
        cfg.push_latest = max(0, int(get("PUSH_LATEST", "1")))
    except ValueError:
        cfg.push_latest = 1


def _load_encryption(cfg: Config, get) -> None:
    """Parse the encryption-at-rest settings from any lookup callable."""
    cfg.encrypt = get("ENCRYPT", "false").strip().lower() in ("true", "1", "yes")
    cfg.encrypt_tool = get("ENCRYPT_TOOL", "age").strip() or "age"
    cfg.encrypt_recipient = get("ENCRYPT_RECIPIENT", "").strip()
    cfg.encrypt_identity_file = get("ENCRYPT_IDENTITY_FILE", "").strip()
    cfg.encrypt_passphrase_file = get("ENCRYPT_PASSPHRASE_FILE", "").strip()


def _load_remote(cfg: Config, get) -> None:
    """Parse the generic rclone remote from any lookup callable."""
    cfg.remote = get("REMOTE", "").strip()


def _load_s3(cfg: Config, get) -> None:
    """Parse the S3 off-site settings from any lookup callable."""
    cfg.s3_remote = get("S3_REMOTE", "").strip()
    cfg.s3_bucket = get("S3_BUCKET", "").strip()
    cfg.s3_prefix = get("S3_PREFIX", "").strip()
    cfg.s3_provider = get("S3_PROVIDER", "").strip()
    cfg.s3_region = get("S3_REGION", "").strip()
    cfg.s3_endpoint = get("S3_ENDPOINT", "").strip()
    cfg.s3_access_key_id = get("S3_ACCESS_KEY_ID", "").strip()
    cfg.s3_secret_access_key = get("S3_SECRET_ACCESS_KEY", "").strip()



def _load_notifications(cfg: Config, get) -> None:
    """Parse notification settings from any lookup callable."""
    cfg.notify_on = get("NOTIFY_ON", "").strip()
    cfg.notify_url = get("NOTIFY_URL", "").strip()
    cfg.notify_hook_success = get("NOTIFY_HOOK_SUCCESS", "").strip()
    cfg.notify_hook_failure = get("NOTIFY_HOOK_FAILURE", "").strip()
    try:
        cfg.notify_timeout = int(get("NOTIFY_TIMEOUT", "15"))
    except ValueError:
        cfg.notify_timeout = 15


def user_config_dir() -> Path:
    """
    Return the user-scoped config directory for fuelrod-backup.

    - Windows: ``%APPDATA%\\fuelrod-backup``
    - macOS/Linux: ``$XDG_CONFIG_HOME/fuelrod-backup`` (defaults to ``~/.config/fuelrod-backup``)
    """
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata) / "fuelrod-backup"
        fallback = os.environ.get("USERPROFILE")
        if fallback:
            return Path(fallback) / "AppData" / "Roaming" / "fuelrod-backup"
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg:
        return Path(xdg) / "fuelrod-backup"
    return Path.home() / ".config" / "fuelrod-backup"


def _find_config_file() -> Path | None:
    """
    Search for a config file, checking these locations in order:

    1. User config directory     (.backup then .env)
       Windows: %APPDATA%\\fuelrod-backup  |  macOS/Linux: ~/.config/fuelrod-backup
    2. Home directory root       (~/.backup then ~/.env)  — backward compat
    3. Current working directory (.backup then .env)
    4. Package project directory (.backup then .env)
    5. Repo root / one level up  (.backup then .env)

    Returns the first file found, or None.
    """
    pkg_dir = Path(__file__).parent.parent  # fuelrod-backup/
    repo_root = pkg_dir.parent  # proxy-tool/
    cwd = Path.cwd()
    home = Path.home()

    search_dirs: list[Path] = []
    search_dirs.append(user_config_dir())
    if home not in search_dirs:
        search_dirs.append(home)
    if cwd not in search_dirs:
        search_dirs.append(cwd)
    if pkg_dir not in search_dirs:
        search_dirs.append(pkg_dir)
    if repo_root not in search_dirs:
        search_dirs.append(repo_root)

    for directory in search_dirs:
        for name in (".backup", ".env", ".env-backup"):
            candidate = directory / name
            if candidate.is_file():
                return candidate

    return None


def load_config(config_file: Path | None = None, db_type_override: str | None = None) -> Config:
    """
    Build a Config by merging (lowest → highest priority):
      1. Dataclass defaults
      2. .backup or .env file (auto-discovered, or explicit --config path)
      3. Environment variables (always win)
      4. db_type_override (CLI --db-type flag, highest priority for engine selection)

    The resolved config_source field records which file was actually used.
    """
    cfg = Config()

    if config_file is None:
        config_file = _find_config_file()

    raw: dict[str, str] = {}
    if config_file and config_file.is_file():
        raw = _parse_env_file(config_file)
        cfg.config_source = config_file.resolve()
        _console.print(f"[dim]config:[/] {cfg.config_source}")
    else:
        _console.print("[dim]config:[/] [yellow]no config file found — using defaults[/]")

    def _get(key: str, default: str = "") -> str:
        return os.environ.get(key, raw.get(key, default))

    # Engine selector — CLI override wins over file/env
    if db_type_override is not None:
        try:
            cfg.db_type = DbType(db_type_override.lower())
        except ValueError:
            cfg.db_type = DbType.POSTGRES
    else:
        try:
            cfg.db_type = DbType(_get("DB_TYPE", "postgres").lower())
            if cfg.db_type.value in disabled_engines(raw):
                from .output import error

                error(
                    f"{cfg.db_type.value} is disabled (DISABLED_ENGINES). Pass --db-type to use another engine, "
                    "or remove it from DISABLED_ENGINES to enable it again."
                )
                raise SystemExit(2)
        except ValueError:
            cfg.db_type = DbType.POSTGRES

    # Default BASE_DIR: next to the config file if one was found, else cwd/db-backup.
    # Never fall back into site-packages (Path(__file__) is wrong after pip install).
    if config_file:
        _fallback_base = str(config_file.parent / "db-backup")
    else:
        _fallback_base = str(Path.cwd() / "db-backup")

    raw_base = _get("BASE_DIR", _fallback_base)
    cfg.base_dir = str(Path(raw_base))

    # Per-engine defaults for user, port, and service container name
    if cfg.db_type == DbType.MARIADB:
        _default_user, _default_port, _default_service = "root", "3306", "mariadb"
    elif cfg.db_type == DbType.MSSQL:
        _default_user, _default_port, _default_service = "sa", "1433", "mssql"
    else:
        _default_user, _default_port, _default_service = "postgres", "5432", "postgres"

    # For each connection field, fall back to the engine-prefixed key so that
    # a multi-engine config (PG_*/MY_*/MS_*) also works with single-engine commands.
    _pfx = _ENGINE_PREFIXES[cfg.db_type]

    def _getc(generic: str, prefixed_short: str, default: str = "") -> str:
        return _get(generic, "") or _get(_pfx + prefixed_short, default)

    cfg.user = _getc("DB_USERNAME", "USERNAME", _default_user)
    cfg.password = _getc("DB_PASSWORD", "PASSWORD", "")
    cfg.host = _getc("DB_HOST", "HOST", "127.0.0.1")
    cfg.service = _getc("SERVICE", "SERVICE", _default_service)
    cfg.use_docker = _getc("USE_DOCKER", "USE_DOCKER", "true").strip().lower() in ("true", "1", "yes")
    cfg.compress = _get("COMPRESS_FILE", "false").strip().lower() in ("true", "1", "yes")
    try:
        cfg.connection_timeout = int(_get("CONNECTION_TIMEOUT", "30"))
    except ValueError:
        cfg.connection_timeout = 30
    _load_pg_dump(cfg, _get)

    cfg.psql_cmd = _get("PSQL_CMD", "psql")
    cfg.pg_dump_cmd = _get("PG_DUMP_CMD", "pg_dump")
    cfg.pg_restore_cmd = _get("PG_RESTORE_CMD", "pg_restore")

    # MariaDB / MySQL
    cfg.mysql_dump_cmd = _get("MYSQL_DUMP_CMD", "mysqldump")
    cfg.mysql_cmd = _get("MYSQL_CMD", "mysql")
    cfg.mysql_binlog_cmd = _get("MYSQL_BINLOG_CMD", DEFAULT_BINLOG_CMD)

    # MSSQL
    cfg.mssql_backup_dir = _get("MSSQL_BACKUP_DIR", "/var/opt/mssql/backups")

    try:
        cfg.port = int(_getc("DB_PORT", "PORT", _default_port))
    except ValueError:
        cfg.port = int(_default_port)

    try:
        cfg.days_to_keep = int(_get("KEEP_DAYS", "7"))
    except ValueError:
        cfg.days_to_keep = 7

    _load_incremental(cfg, _get)
    _load_engine_lists(cfg, _get)
    _load_ops(cfg, _get)
    _load_pull(cfg, _get)
    _load_encryption(cfg, _get)
    _load_remote(cfg, _get)
    _load_s3(cfg, _get)
    _load_notifications(cfg, _get)

    # n8n volume backup
    raw_n8n = _get("N8N_SERVICES", "n8n").strip()
    cfg.n8n_services = [s.strip() for s in raw_n8n.split() if s.strip()]
    raw_skip = _get("SKIP_SERVICES", "").strip()
    cfg.skip_services = [s.strip() for s in raw_skip.split() if s.strip()] if raw_skip else []

    from .storage import use_rclone  # lazy: storage imports this module

    use_rclone(cfg.rclone_cmd)
    return cfg


def _load_prefixed_config(
    db_type: DbType,
    prefix: str,
    raw: dict[str, str],
    config_file: Path | None,
    fallback_base: str,
) -> Config | None:
    """Build a Config for *db_type* using *prefix*-keyed values (e.g. PG_, MY_, MS_).

    Returns None when neither ``{prefix}USERNAME`` nor ``{prefix}HOST`` is set,
    meaning this engine is not configured for multi-engine mode.
    """
    def _get(key: str, default: str = "") -> str:
        return os.environ.get(key, raw.get(key, default))

    def _ep(short: str, default: str = "") -> str:
        return os.environ.get(prefix + short, raw.get(prefix + short, default))

    if not (_ep("USERNAME") or _ep("HOST")):
        return None

    cfg = Config()
    cfg.db_type = db_type
    cfg.config_source = config_file.resolve() if config_file else None

    # Shared settings (no per-engine prefix)
    cfg.base_dir = str(Path(_get("BASE_DIR", fallback_base)))
    cfg.compress = _get("COMPRESS_FILE", "false").strip().lower() in ("true", "1", "yes")
    try:
        cfg.days_to_keep = int(_get("KEEP_DAYS", "7"))
    except ValueError:
        cfg.days_to_keep = 7
    _load_incremental(cfg, _get)
    _load_engine_lists(cfg, _get)
    _load_ops(cfg, _get)
    _load_pull(cfg, _get)
    _load_encryption(cfg, _get)
    _load_remote(cfg, _get)
    _load_s3(cfg, _get)
    _load_notifications(cfg, _get)
    try:
        cfg.connection_timeout = int(_get("CONNECTION_TIMEOUT", "30"))
    except ValueError:
        cfg.connection_timeout = 30
    _load_pg_dump(cfg, _get)

    # Per-engine connection defaults
    if db_type == DbType.MARIADB:
        _def_user, _def_port, _def_service = "root", "3306", "mariadb"
    elif db_type == DbType.MSSQL:
        _def_user, _def_port, _def_service = "sa", "1433", "mssql"
    else:
        _def_user, _def_port, _def_service = "postgres", "5432", "postgres"

    cfg.user = _ep("USERNAME", _def_user)
    cfg.password = _ep("PASSWORD", "")
    cfg.host = _ep("HOST", "127.0.0.1")
    cfg.service = _ep("SERVICE", _def_service)
    cfg.use_docker = _ep("USE_DOCKER", "true").strip().lower() in ("true", "1", "yes")
    try:
        cfg.port = int(_ep("PORT", _def_port))
    except ValueError:
        cfg.port = int(_def_port)

    if db_type == DbType.POSTGRES:
        cfg.pg_dump_cmd = _ep("DUMP_CMD", "pg_dump")
        cfg.pg_restore_cmd = _ep("RESTORE_CMD", "pg_restore")
        cfg.psql_cmd = _ep("CMD", "psql")
    elif db_type == DbType.MARIADB:
        cfg.mysql_dump_cmd = _ep("DUMP_CMD", "mysqldump")
        cfg.mysql_cmd = _ep("CMD", "mysql")
        cfg.mysql_binlog_cmd = _ep("BINLOG_CMD", DEFAULT_BINLOG_CMD)
    elif db_type == DbType.MSSQL:
        cfg.mssql_backup_dir = _ep("BACKUP_DIR", "/var/opt/mssql/backups")

    return cfg


def parse_disabled_engines(text: str) -> list[str]:
    """``DISABLED_ENGINES`` -> engine names (postgres / mariadb / mssql); raises ValueError on anything else."""
    names = [n.lower() for n in parse_db_list(text)]
    unknown = [n for n in names if n not in _ENGINE_PREFIXES]
    if unknown:
        raise ValueError(f"unknown engine {', '.join(unknown)}; use postgres, mariadb or mssql")
    return list(dict.fromkeys(names))


def disabled_engines(raw: dict[str, str] | None = None) -> list[str]:
    """Engines switched off with DISABLED_ENGINES (environment wins over the file); bad values disable nothing."""
    if raw is None:
        found = _find_config_file()
        raw = _parse_env_file(found) if found and found.is_file() else {}
    try:
        return parse_disabled_engines(os.environ.get("DISABLED_ENGINES", raw.get("DISABLED_ENGINES", "")))
    except ValueError:
        return []


def load_all_configs(config_file: Path | None = None) -> list[Config]:
    """Return one Config per engine that has prefixed keys in the config file.

    Looks for ``PG_USERNAME``/``PG_HOST`` (postgres), ``MY_*`` (mariadb),
    ``MS_*`` (mssql).  Shared settings (``BASE_DIR``, ``COMPRESS_FILE``,
    ``KEEP_DAYS``, ``CONNECTION_TIMEOUT``) are read without a prefix and
    applied to every engine config.

    Falls back to a single :func:`load_config` call when no engine-prefixed
    keys are found (preserves backward-compatibility with ``DB_TYPE`` configs).
    """
    if config_file is None:
        config_file = _find_config_file()

    raw: dict[str, str] = {}
    if config_file and config_file.is_file():
        raw = _parse_env_file(config_file)

    fallback_base = str(
        (config_file.parent / "db-backup") if config_file else (Path.cwd() / "db-backup")
    )

    off = disabled_engines(raw)
    configs: list[Config] = []
    skipped: list[str] = []
    for db_type_val, prefix in _ENGINE_PREFIXES.items():
        cfg = _load_prefixed_config(DbType(db_type_val), prefix, raw, config_file, fallback_base)
        if cfg is None:
            continue
        if db_type_val in off:
            skipped.append(db_type_val)
            continue
        configs.append(cfg)
    if skipped and not configs:
        from .output import error

        error(f"every configured engine is disabled (DISABLED_ENGINES: {', '.join(skipped)}); enable one to continue.")
        raise SystemExit(2)

    if not configs:
        # No engine-prefixed keys found — behave like single-engine load_config
        return [load_config(config_file)]

    src = str(config_file.resolve()) if config_file else "[yellow]none[/]"
    _console.print(f"[dim]config:[/] {src}")
    engines = ", ".join(c.db_type.value for c in configs)
    _console.print(f"[dim]engines:[/] {engines}")
    if skipped:
        _console.print(f"[dim]disabled (DISABLED_ENGINES):[/] {', '.join(skipped)}")
    return configs
