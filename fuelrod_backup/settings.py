"""The registry of every configuration key, so that `init` can offer all of them.

Each key the config loader reads has one `Setting` here: what it is, its type, default, the group it
belongs to and (for keys with a dedicated wizard) which command sets it. `init --list` prints the
registry, `init --section <name>` walks one group, and a test fails when a key is read in
``config.py`` without an entry here, so a new option can never be left out of the wizards.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

# Groups the advanced wizard walks, in order: name -> title
SECTIONS: dict[str, str] = {
    "storage": "Backup storage and retention",
    "backup": "Backup behaviour (incremental, hooks, size warning)",
    "encryption": "Encryption at rest",
    "notifications": "Notifications",
    "push": "Push (sync) behaviour",
    "quota": "Remote quota",
    "pull": "Pull behaviour",
    "rclone": "rclone",
    "n8n": "n8n volume backup",
    "monitoring": "Monitoring (Cronitor)",
}


@dataclass(frozen=True)
class Setting:
    key: str
    group: str  # a SECTIONS name, or "core" / "remote" for keys other wizards own
    kind: str  # text | bool | int | float | choice | secret | path | size | list | jsonlist
    default: str
    help: str
    choices: tuple[str, ...] = ()
    minimum: int | None = None
    maximum: int | None = None
    depends_on: tuple[str, ...] = ()  # (key, "true") / (key, "*") = only ask when that key is set
    also: tuple[tuple[str, str], ...] = ()  # further (key, expected) conditions that must all hold
    wizard: str = "init"  # the command that asks for it
    validate: Callable[[str], None] | None = field(default=None, compare=False)

    @property
    def advanced(self) -> bool:
        return self.group in SECTIONS


def _check_retention(value: str) -> None:
    from .retention import parse_profile

    parse_profile(value)


def _check_size(value: str) -> None:
    from .quota import parse_size

    parse_size(value)


def _check_url(value: str) -> None:
    if not value.lower().startswith(("http://", "https://")):
        raise ValueError("must start with http:// or https://")


def _check_ratio(value: str) -> None:
    if float(value) < 0:
        raise ValueError("must be 0 or more")


def _check_duration(value: str) -> None:
    from .config import parse_duration

    parse_duration(value)


def _check_dump_level(value: str) -> None:
    if value.strip() and not (value.strip().isdigit() and 0 <= int(value.strip()) <= 9):
        raise ValueError("expected a number from 0 to 9, or blank")


def _check_schema_map(value: str) -> None:
    from .config import parse_schema_map

    parse_schema_map(value)


def _check_db_list(value: str) -> None:
    from .config import parse_db_list

    parse_db_list(value)


def format_db_list(value: str | list[str]) -> str:
    """Canonical JSON text for a database list, e.g. ``["app","crm"]``; empty list -> ``""``."""
    import json

    from .config import parse_db_list

    names = value if isinstance(value, list) else parse_db_list(value)
    return json.dumps(names, separators=(",", ":")) if names else ""


S = Setting
SETTINGS: tuple[Setting, ...] = (
    # ── connection + core storage (asked by the main `init` wizard) ──
    S("DB_TYPE", "core", "choice", "postgres", "Database engine", ("postgres", "mariadb", "mssql")),
    S("DISABLED_ENGINES", "core", "jsonlist", "",
      'Engines to switch off without deleting their settings, a JSON list such as ["mssql"]; multi-engine '
      "runs skip them and the default DB_TYPE cannot be one (--db-type still can)",
      validate=lambda v: __import__("fuelrod_backup.config", fromlist=["x"]).parse_disabled_engines(v)),
    S("DB_USERNAME", "core", "text", "", "Database user"),
    S("DB_PASSWORD", "core", "secret", "", "Database password"),
    S("DB_HOST", "core", "text", "127.0.0.1", "Database host"),
    S("DB_PORT", "core", "int", "", "Database port", minimum=1, maximum=65535),
    S("USE_DOCKER", "core", "bool", "true", "Run the dump/restore tools inside a Docker container"),
    S("SERVICE", "core", "text", "", "Docker container name"),
    S("BASE_DIR", "core", "path", "", "Backup root directory"),
    S("COMPRESS_FILE", "core", "bool", "false", "Compress backups with gzip"),
    S("KEEP_DAYS", "core", "int", "7", "Keep backups for N days (0 = forever)", minimum=0),
    S("CONNECTION_TIMEOUT", "core", "int", "30", "Connection timeout in seconds", minimum=1),
    S("PG_DUMP_JOBS", "core", "int", "1",
      "PostgreSQL: tables dumped in parallel (pg_dump -j). 1 = a single process; above 1 the dump is built in a "
      "temporary folder and packed into one file (host mode; Docker falls back to 1)", minimum=1, maximum=64,
      depends_on=("DB_TYPE", "postgres"), also=(("USE_DOCKER", "false"),)),
    S("PG_DUMP_LEVEL", "core", "text", "",
      "PostgreSQL: pg_dump compression level 0-9 (blank = pg_dump default, 6). Lower is faster; "
      "0 stores uncompressed data so COMPRESS_FILE can compress it", validate=_check_dump_level,
      depends_on=("DB_TYPE", "postgres")),
    S("RESTORE_DIRS", "core", "list", "",
      "Extra folders or rclone remotes (s3:b/dir) `restore` can read from, | separated; BASE_DIR is always offered",
      wizard="init restore"),
    S("PG_DUMP_CMD", "core", "text", "pg_dump", "pg_dump command"),
    S("PG_RESTORE_CMD", "core", "text", "pg_restore", "pg_restore command"),
    S("PSQL_CMD", "core", "text", "psql", "psql command"),
    S("MYSQL_DUMP_CMD", "core", "text", "mysqldump", "mysqldump / mariadb-dump command"),
    S("MYSQL_CMD", "core", "text", "mysql", "mysql client command"),
    S("MYSQL_BINLOG_CMD", "backup", "text", "mariadb-binlog",
      "Binary-log reader for MariaDB incremental backups (falls back to mysqlbinlog when mariadb-binlog is absent)",
      depends_on=("INCREMENTAL", "true")),
    S("MSSQL_BACKUP_DIR", "core", "text", "/var/opt/mssql/backups", "SQL Server backup directory inside the container"),

    # ── storage ──
    S("WAL_PRUNE", "storage", "bool", "true",
      "PostgreSQL: after each backup, delete old WAL segments from WAL_ARCHIVE_DIR (does nothing while it is blank)"),
    S("WAL_ARCHIVE_DIR", "storage", "path", "",
      "PostgreSQL: local folder archive_command copies WAL segments into; pruned after backups, never the "
      "server's pg_wal", depends_on=("WAL_PRUNE", "true")),
    S("WAL_KEEP_DAYS", "storage", "int", "7",
      "Keep WAL segments newer than this many days (the newest of each timeline is always kept; 0 = keep all)",
      minimum=0, maximum=3650, depends_on=("WAL_PRUNE", "true")),
    S("BACKUP_REPLACE", "storage", "bool", "false",
      "Replace a database's earlier full backup when a new one is made within BACKUP_REPLACE_WINDOW of it "
      "(off by default). Never touches incremental chains; the old file goes only after the new one is complete"),
    S("BACKUP_REPLACE_WINDOW", "storage", "text", "15m",
      "How recent an earlier full backup must be to be replaced: 15m, 90s, 2h or 1d (max 1d)",
      depends_on=("BACKUP_REPLACE", "true"), validate=_check_duration),
    S("KEEP_LAST", "storage", "int", "0",
      "Keep only the newest N backups per database and delete the rest, synced or not "
      "(overrides KEEP_DAYS and RETENTION; 0 = off)", minimum=0),
    S("RETENTION", "storage", "text", "",
      "GFS retention, e.g. daily=7,weekly=4,monthly=12 (overrides KEEP_DAYS; blank = use KEEP_DAYS)",
      validate=_check_retention),
    S("MANIFEST", "storage", "bool", "true", "Keep manifest.json, an index of all backups that pull reads"),

    # ── backup behaviour ──
    S("INCREMENTAL", "backup", "bool", "false",
      "Incremental backups (PostgreSQL: changed tables; MSSQL: differential; MariaDB: binary log)"),
    S("INCREMENTAL_MIN_SIZE", "backup", "size", "400M",
      "Schemas (PostgreSQL) or databases (MariaDB, SQL Server) at least this big are suggested for incremental "
      "backups by `incremental scan` (e.g. 400M, 2G)", depends_on=("INCREMENTAL", "true"), validate=_check_size),
    S("INCREMENTAL_KEEP", "backup", "int", "5",
      "Increments allowed on one full dump before the next backup starts a new chain "
      "(ignored when INCREMENTAL_FULL_DAY is set)", minimum=1, depends_on=("INCREMENTAL", "true")),
    S("INCREMENTAL_FULL_DAY", "backup", "choice", "none",
      "Weekday that starts a new full chain: the first backup on or after it is a full dump and every other "
      "day is an increment (none = start a new chain every INCREMENTAL_KEEP increments)",
      ("none", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"),
      depends_on=("INCREMENTAL", "true")),
    S("INCREMENTAL_KEEP_CHAINS", "backup", "int", "1",
      "Full chains (a full dump plus its increments) to keep restorable; older chains are deleted whole, "
      "even when not pushed (1 = only the newest chain keeps its increments)", minimum=1,
      depends_on=("INCREMENTAL", "true")),
    S("BACKUP_EXCLUDE_DATABASES", "backup", "jsonlist", "",
      'DB_TYPE engine: databases that are never backed up, a JSON list such as ["scratch","test"]; they are '
      'skipped when no --db is given, whatever BACKUP_DATABASES says (other engines use PG_/MY_/MS_ forms)',
      validate=_check_db_list),
    S("BACKUP_DATABASES", "backup", "jsonlist", "",
      'DB_TYPE engine: databases to back up when --db is not given, a JSON list such as ["app","crm"] '
      '(blank = all; other engines use PG_/MY_/MS_BACKUP_DATABASES)',
      validate=_check_db_list),
    S("INCREMENTAL_DATABASES", "backup", "jsonlist", "",
      'DB_TYPE engine: databases that use incremental backups, a JSON list such as ["app","crm"] '
      '(blank = all; other engines use PG_/MY_/MS_INCREMENTAL_DATABASES)',
      depends_on=("INCREMENTAL", "true"), validate=_check_db_list),
    S("INCREMENTAL_SCHEMAS", "backup", "jsonlist", "",
      'PostgreSQL: schemas whose tables are tracked for increments, a JSON list such as ["fuelrod"] '
      '(blank = all). Tables in other schemas are captured only by each full backup',
      depends_on=("INCREMENTAL", "true"), validate=_check_db_list),
    S("INCREMENTAL_DB_SCHEMAS", "backup", "text", "",
      'PostgreSQL: schemas tracked per database, a JSON object such as {"app":["public"],"crm":["sales"]}; a '
      'database listed here uses its own schemas instead of INCREMENTAL_SCHEMAS. `init incremental` asks per database',
      depends_on=("INCREMENTAL", "true"), validate=_check_schema_map),
    S("SIZE_WARN_RATIO", "backup", "float", "0.5",
      "Warn when a dump is smaller than this fraction of the previous one (0 = off)", validate=_check_ratio),
    S("PRE_BACKUP_HOOK", "backup", "text", "", "Command run before a backup; a non-zero exit aborts it"),
    S("POST_BACKUP_HOOK", "backup", "text", "", "Command run after a backup; failure only warns"),

    # ── encryption ──
    S("ENCRYPT", "encryption", "bool", "false", "Encrypt backups at rest"),
    S("ENCRYPT_TOOL", "encryption", "choice", "age", "Encryption tool", ("age", "gpg"), depends_on=("ENCRYPT", "true")),
    S("ENCRYPT_RECIPIENT", "encryption", "text", "", "Recipient (age public key or gpg key id)",
      depends_on=("ENCRYPT", "true")),
    S("ENCRYPT_IDENTITY_FILE", "encryption", "path", "", "Private key file used to decrypt (age identity)",
      depends_on=("ENCRYPT", "true")),
    S("ENCRYPT_PASSPHRASE_FILE", "encryption", "path", "", "File holding a passphrase (gpg symmetric)",
      depends_on=("ENCRYPT", "true")),

    # ── notifications ──
    S("NOTIFY_ON", "notifications", "choice", "", "When to notify", ("", "success", "failure", "all")),
    S("NOTIFY_URL", "notifications", "text", "", "Webhook URL (JSON POST)", depends_on=("NOTIFY_ON", "*"),
      validate=_check_url),
    S("NOTIFY_TIMEOUT", "notifications", "int", "15", "Notification timeout in seconds", minimum=1,
      depends_on=("NOTIFY_ON", "*")),
    S("NOTIFY_HOOK_SUCCESS", "notifications", "text", "", "Command run on success ({status} {command} {summary})",
      depends_on=("NOTIFY_ON", "*")),
    S("NOTIFY_HOOK_FAILURE", "notifications", "text", "", "Command run on failure", depends_on=("NOTIFY_ON", "*")),

    # ── push ──
    S("PUSH_REMOTE", "remote", "text", "", "Push destinations (rclone remotes / folders, | separated)",
      wizard="init push"),
    S("PG_BACKUP_EXCLUDE_DATABASES", "core", "jsonlist", "",
      'PostgreSQL: databases that are never backed up, a JSON list (blank = none)',
      wizard="init databases", validate=_check_db_list),
    S("MY_BACKUP_EXCLUDE_DATABASES", "core", "jsonlist", "",
      'MariaDB: databases that are never backed up, a JSON list (blank = none)',
      wizard="init databases", validate=_check_db_list),
    S("MS_BACKUP_EXCLUDE_DATABASES", "core", "jsonlist", "",
      'SQL Server: databases that are never backed up, a JSON list (blank = none)',
      wizard="init databases", validate=_check_db_list),
    S("PG_BACKUP_DATABASES", "core", "jsonlist", "",
      'PostgreSQL: databases to back up when --db is not given, a JSON list (blank = all)',
      wizard="init databases", validate=_check_db_list),
    S("MY_BACKUP_DATABASES", "core", "jsonlist", "",
      'MariaDB: databases to back up when --db is not given, a JSON list (blank = all)',
      wizard="init databases", validate=_check_db_list),
    S("MS_BACKUP_DATABASES", "core", "jsonlist", "",
      'SQL Server: databases to back up when --db is not given, a JSON list (blank = all)',
      wizard="init databases", validate=_check_db_list),
    S("PG_INCREMENTAL_DATABASES", "core", "jsonlist", "",
      'PostgreSQL: databases that use incremental backups, a JSON list (blank = all)',
      wizard="init incremental", validate=_check_db_list),
    S("MY_INCREMENTAL_DATABASES", "core", "jsonlist", "",
      'MariaDB: databases that use incremental backups, a JSON list (blank = all)',
      wizard="init incremental", validate=_check_db_list),
    S("MS_INCREMENTAL_DATABASES", "core", "jsonlist", "",
      'SQL Server: databases that use incremental backups, a JSON list (blank = all)',
      wizard="init incremental", validate=_check_db_list),
    S("PUSH_INCLUDE", "push", "list", "",
      "Globs of files push uploads, | separated, e.g. postgres/** *.dump.gz (blank = every backup)"),
    S("PUSH_LATEST", "push", "int", "1", "Newest backups per database a push uploads (0 = all)", minimum=0),
    S("PUSH_BWLIMIT", "push", "text", "2M",
      "Upload bandwidth cap, e.g. 2M or 10M (rclone syntax); 0 or off = unlimited. The 2M default is the main "
      "reason a push is slow on a fast link"),
    S("PUSH_TPSLIMIT", "push", "int", "10",
      "Remote API calls per second (0 = unlimited); a low value keeps providers such as Google Drive from "
      "flagging the account", minimum=0, maximum=1000),
    S("PUSH_TRANSFERS", "push", "int", "4", "Files uploaded in parallel", minimum=1, maximum=64),
    S("LOCAL_IGNORE_SIZE", "push", "choice", "auto",
      "Skip rclone's size check when copying to or from a plain folder. auto = on for Windows and macOS, where "
      "Google Drive for Desktop / OneDrive report a rounded-up size after a write and rclone calls it "
      "'corrupted on transfer'; off on Linux", ("auto", "true", "false")),
    S("PUSH_MAX_TRANSFER", "push", "size", "",
      "Most data one push uploads, e.g. 20G (blank = no cap). The push stops cleanly at the cap and the rest "
      "goes next time; keeps a push under Google Drive's daily upload limit", validate=_check_size),
    S("PUSH_STREAMS", "push", "int", "4",
      "Connections used to upload one large file (S3 multipart concurrency); raise it on a fast link",
      minimum=1, maximum=64),
    S("PUSH_SKIP_UPLOADED", "push", "bool", "true",
      "Skip files the push ledger (.pushed.json) says already reached this destination with the same size; "
      "`push --force` sends everything again"),
    S("PUSH_SKIP_EXISTING", "push", "bool", "true",
      "Skip files whose name already exists at the destination, whatever their date or size (dump names are "
      "unique, so this stops re-uploads when a remote does not keep modification times)"),
    S("PUSH_DELETE_LOCAL", "push", "bool", "true", "Delete local files after a successful push"),

    # ── quota ──
    S("PUSH_QUOTA", "quota", "size", "", "Remote size limit, e.g. 50G (blank = no quota)", validate=_check_size),
    S("PUSH_QUOTA_TARGET", "quota", "int", "90", "Prune down to this percent of the quota", minimum=1, maximum=100,
      depends_on=("PUSH_QUOTA", "*")),
    S("PUSH_QUOTA_KEEP", "quota", "int", "1", "Newest backups per database never pruned", minimum=0,
      depends_on=("PUSH_QUOTA", "*")),

    # ── pull ──
    S("PULL_REMOTE", "remote", "text", "", "rclone remote pull downloads from", wizard="init pull"),
    S("PULL_INCLUDE", "pull", "list", "", "Globs of files pull downloads, | separated (blank = everything)"),
    S("PULL_EXCLUDE", "pull", "list", "", "Globs of files pull never downloads, | separated"),
    S("PULL_LATEST", "pull", "int", "1",
      "Newest backups of each database pull downloads (0 = all). A database backed up incrementally is the "
      "exception: its whole chain (base and increments) comes along",
      minimum=0),
    S("PULL_TRANSFERS", "pull", "int", "4", "Files downloaded in parallel inside each database folder", minimum=1,
      maximum=64),
    S("PULL_STREAMS", "pull", "int", "8",
      "Connections used to download one large file (rclone --multi-thread-streams); raise it on a fast link",
      minimum=1, maximum=64),
    S("PULL_DELETE_REMOTE", "pull", "bool", "false", "Delete server files after they are verified locally"),
    S("PULL_KEEP_REMOTE", "pull", "int", "0", "Newest backups per database left on the server", minimum=0,
      depends_on=("PULL_DELETE_REMOTE", "true")),

    # ── rclone ──
    S("RCLONE_CMD", "rclone", "text", "rclone", "rclone executable (name on PATH or full path)"),
    S("REMOTE", "remote", "text", "", "Generic rclone remote for sync", wizard="init sync"),
    S("S3_REMOTE", "remote", "text", "", "rclone remote name for S3", wizard="init sync"),
    S("S3_BUCKET", "remote", "text", "", "S3 bucket", wizard="init sync"),
    S("S3_PREFIX", "remote", "text", "", "S3 key prefix", wizard="init sync"),
    S("S3_PROVIDER", "remote", "text", "", "S3 provider", wizard="init sync"),
    S("S3_REGION", "remote", "text", "", "S3 region", wizard="init sync"),
    S("S3_ENDPOINT", "remote", "text", "", "S3 endpoint", wizard="init sync"),
    S("S3_ACCESS_KEY_ID", "remote", "text", "", "S3 access key id", wizard="init sync"),
    S("S3_SECRET_ACCESS_KEY", "remote", "secret", "", "S3 secret access key", wizard="init sync"),

    # ── n8n ──
    S("N8N_SERVICES", "n8n", "list", "n8n", "Docker services to snapshot with n8n-backup (space separated)"),
    S("SKIP_SERVICES", "n8n", "list", "", "Services n8n-backup must skip (space separated)"),

    # ── monitoring ──
    S("CRONITOR_API_KEY", "monitoring", "secret", "", "Cronitor telemetry API key (blank = no monitoring)"),
    S("CRONITOR_URL", "monitoring", "text", "https://cronitor.link", "Cronitor telemetry base URL",
      depends_on=("CRONITOR_API_KEY", "*")),
)

BY_KEY: dict[str, Setting] = {s.key: s for s in SETTINGS}


def in_section(name: str) -> list[Setting]:
    return [s for s in SETTINGS if s.group == name]


# One focused `init <name>` command per feature area: (title, setting keys). Settings that belong to
# a dedicated interactive flow (init databases / incremental / push / pull / sync) are not repeated here.
INIT_COMMANDS: dict[str, tuple[str, tuple[str, ...]]] = {
    "connection": ("Database connection and client tools", (
        "DB_TYPE", "DISABLED_ENGINES", "DB_USERNAME", "DB_PASSWORD", "DB_HOST", "DB_PORT", "USE_DOCKER", "SERVICE",
        "CONNECTION_TIMEOUT", "MSSQL_BACKUP_DIR", "PG_DUMP_JOBS", "PG_DUMP_LEVEL",
        "PG_DUMP_CMD", "PG_RESTORE_CMD", "PSQL_CMD", "MYSQL_DUMP_CMD", "MYSQL_CMD",
    )),
    "storage": ("Backup folder, compression and retention", (
        "BASE_DIR", "COMPRESS_FILE", "MANIFEST", "KEEP_DAYS", "KEEP_LAST", "RETENTION",
        "BACKUP_REPLACE", "BACKUP_REPLACE_WINDOW", "WAL_PRUNE", "WAL_ARCHIVE_DIR", "WAL_KEEP_DAYS",
    )),
    "backup": ("Backup hooks and size warning", ("SIZE_WARN_RATIO", "PRE_BACKUP_HOOK", "POST_BACKUP_HOOK")),
    "encryption": ("Encryption at rest", tuple(s.key for s in SETTINGS if s.group == "encryption")),
    "notifications": ("Notifications", tuple(s.key for s in SETTINGS if s.group == "notifications")),
    "quota": ("Remote quota", tuple(s.key for s in SETTINGS if s.group == "quota")),
    "monitoring": ("Monitoring (Cronitor)", tuple(s.key for s in SETTINGS if s.group == "monitoring")),
    "n8n": ("n8n volume backup", tuple(s.key for s in SETTINGS if s.group == "n8n")),
    "rclone": ("rclone executable", tuple(s.key for s in SETTINGS if s.group == "rclone")),
}
# Commands that ask about a destination first and then these extra tuning settings.
INIT_EXTRAS: dict[str, tuple[str, ...]] = {
    "push": tuple(s.key for s in SETTINGS if s.group == "push"),
    "pull": tuple(s.key for s in SETTINGS if s.group == "pull"),
}


def _is_set(value: str | None, expected: str) -> bool:
    if expected == "*":
        return bool((value or "").strip())
    text = (value or "").strip().lower()
    if expected == "true":
        return text in ("true", "1", "yes", "on")
    if expected == "false":
        return text not in ("true", "1", "yes", "on")
    return text == expected


def applies(setting: Setting, values: dict[str, str]) -> bool:
    """False when the setting only matters if another one is switched on and it is not."""
    if not setting.depends_on:
        return True
    for dep_key, expected in (setting.depends_on, *setting.also):
        dep = BY_KEY.get(dep_key)
        if not _is_set(values.get(dep_key, dep.default if dep else ""), expected):
            return False
    return True


def suggestion(setting: Setting) -> tuple[str, str] | None:
    """A recommended value for this machine and a short reason, or None when the default is fine."""
    if setting.key == "PG_DUMP_JOBS":
        import os

        cores = os.cpu_count() or 1
        if cores < 2:
            return None
        return str(min(8, max(2, cores // 2))), f"this machine has {cores} CPU cores; half of them, at most 8"
    if setting.key == "PG_DUMP_LEVEL":
        return "1", "level 1 is much faster than pg_dump's default 6 for a file only slightly larger"
    return None


def normalise(setting: Setting, raw: str) -> str:
    """Validate *raw* for *setting* and return the text to store. Raises ValueError with a readable message."""
    value = raw.strip()
    if setting.kind == "bool":
        if value.lower() not in ("true", "false", "1", "0", "yes", "no", "on", "off"):
            raise ValueError("answer true or false")
        return "true" if value.lower() in ("true", "1", "yes", "on") else "false"
    if setting.kind in ("int", "float"):
        if not value:
            return ""
        try:
            number = int(value) if setting.kind == "int" else float(value)
        except ValueError:
            raise ValueError(f"{value!r} is not a number") from None
        if setting.minimum is not None and number < setting.minimum:
            raise ValueError(f"must be at least {setting.minimum}")
        if setting.maximum is not None and number > setting.maximum:
            raise ValueError(f"must be at most {setting.maximum}")
    if setting.kind == "choice" and value not in setting.choices:
        raise ValueError("choose one of: " + ", ".join(c or "(none)" for c in setting.choices))
    if value and setting.validate is not None:
        setting.validate(value)
    if setting.kind == "jsonlist" and value:
        return format_db_list(value)
    return value


def render_markdown() -> str:
    """The settings reference table used in docs/CONFIGURATION.md (kept in sync by a test)."""
    owners = {"core": "`init`", "remote": None}
    lines = [
        "| Key | Default | Description | Set with |",
        "|-----|---------|-------------|----------|",
    ]
    for s in SETTINGS:
        if s.advanced:
            owner = f"`init --section {s.group}`"
        else:
            owner = owners.get(s.group) or f"`{s.wizard}`"
        default = f"`{s.default}`" if s.default else "—"
        note = f" (only when `{s.depends_on[0]}` is set)" if s.depends_on else ""
        lines.append(f"| `{s.key}` | {default} | {s.help}{note} | {owner} |")
    return "\n".join(lines)


if __name__ == "__main__":
    print(render_markdown())
