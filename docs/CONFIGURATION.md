# Configuration Reference

Config is loaded from three layers in this order (highest priority last):

1. Internal defaults
2. Config file (`--config` path, or auto-discovered)
3. Environment variables

## Auto-discovery

On startup the tool walks these directories in order, checking each for `.backup`, `.env`, and `.env-backup`:

1. Current working directory
2. Project directory (package root)
3. Parent repo directory

The first file found is used. Pass `--config PATH` to bypass discovery entirely.

## Core Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `DB_TYPE` | ✓ | `postgres`, `mariadb`, or `mssql` |
| `DB_USERNAME` | ✓ | Database login user |
| `DB_PASSWORD` | ✓ | Database login password |
| `DB_HOST` | ✓ | Hostname or IP address |
| `DB_PORT` | ✓ | Port number |
| `USE_DOCKER` | | `true`/`false` — route connections through a Docker container |
| `SERVICE` | | Container name (required when `USE_DOCKER=true`) |
| `BASE_DIR` | | Backup root directory (defaults to `<config-dir>/db-backup`) |
| `COMPRESS_FILE` | | `true`/`false` — gzip backup output (default: `false`) |
| `KEEP_DAYS` | | Retain backups for N days; `0` keeps everything (default: `7`) |
| `CONNECTION_TIMEOUT` | | Connection timeout in seconds (default: `30`) |

## Settings Reference

Every key the loader reads, with its default and the command that sets it. `fuelrod-backup init --list`
prints the same table with your current values (passwords masked), and `init --section NAME` /
`--advanced` configure a group interactively. Re-running `init` only changes what you answer and keeps
every other line of the file. This table is generated from `fuelrod_backup/settings.py` and a test
fails when it is out of date; regenerate it with `python -m fuelrod_backup.settings`.

<!-- settings:start -->
| Key | Default | Description | Set with |
|-----|---------|-------------|----------|
| `DB_TYPE` | `postgres` | Database engine | `init` |
| `DISABLED_ENGINES` | — | Engines to switch off without deleting their settings, a JSON list such as ["mssql"]; multi-engine runs skip them and the default DB_TYPE cannot be one (--db-type still can) | `init` |
| `DB_USERNAME` | — | Database user | `init` |
| `DB_PASSWORD` | — | Database password | `init` |
| `DB_HOST` | `127.0.0.1` | Database host | `init` |
| `DB_PORT` | — | Database port | `init` |
| `USE_DOCKER` | `true` | Run the dump/restore tools inside a Docker container | `init` |
| `SERVICE` | — | Docker container name | `init` |
| `BASE_DIR` | — | Backup root directory | `init` |
| `COMPRESS_FILE` | `false` | Compress backups with gzip | `init` |
| `KEEP_DAYS` | `7` | Keep backups for N days (0 = forever) | `init` |
| `CONNECTION_TIMEOUT` | `30` | Connection timeout in seconds | `init` |
| `PG_DUMP_JOBS` | `1` | PostgreSQL: tables dumped in parallel (pg_dump -j). 1 = a single process; above 1 the dump is built in a temporary folder and packed into one file (host mode; Docker falls back to 1) (only when `DB_TYPE` is set) | `init` |
| `PG_DUMP_LEVEL` | — | PostgreSQL: pg_dump compression level 0-9 (blank = pg_dump default, 6). Lower is faster; 0 stores uncompressed data so COMPRESS_FILE can compress it (only when `DB_TYPE` is set) | `init` |
| `RESTORE_DIRS` | — | Extra folders or rclone remotes (s3:b/dir) `restore` can read from, | separated; BASE_DIR is always offered | `init` |
| `PG_DUMP_CMD` | `pg_dump` | pg_dump command | `init` |
| `PG_RESTORE_CMD` | `pg_restore` | pg_restore command | `init` |
| `PSQL_CMD` | `psql` | psql command | `init` |
| `MYSQL_DUMP_CMD` | `mysqldump` | mysqldump / mariadb-dump command | `init` |
| `MYSQL_CMD` | `mysql` | mysql client command | `init` |
| `MYSQL_BINLOG_CMD` | `mariadb-binlog` | Binary-log reader for MariaDB incremental backups (falls back to mysqlbinlog when mariadb-binlog is absent) (only when `INCREMENTAL` is set) | `init --section backup` |
| `MSSQL_BACKUP_DIR` | `/var/opt/mssql/backups` | SQL Server backup directory inside the container | `init` |
| `WAL_PRUNE` | `true` | PostgreSQL: after each backup, delete old WAL segments from WAL_ARCHIVE_DIR (does nothing while it is blank) | `init --section storage` |
| `WAL_ARCHIVE_DIR` | — | PostgreSQL: local folder archive_command copies WAL segments into; pruned after backups, never the server's pg_wal (only when `WAL_PRUNE` is set) | `init --section storage` |
| `WAL_KEEP_DAYS` | `7` | Keep WAL segments newer than this many days (the newest of each timeline is always kept; 0 = keep all) (only when `WAL_PRUNE` is set) | `init --section storage` |
| `BACKUP_REPLACE` | `false` | Replace a database's earlier full backup when a new one is made within BACKUP_REPLACE_WINDOW of it (off by default). Never touches incremental chains; the old file goes only after the new one is complete | `init --section storage` |
| `BACKUP_REPLACE_WINDOW` | `15m` | How recent an earlier full backup must be to be replaced: 15m, 90s, 2h or 1d (max 1d) (only when `BACKUP_REPLACE` is set) | `init --section storage` |
| `KEEP_LAST` | `0` | Keep only the newest N backups per database and delete the rest, synced or not (overrides KEEP_DAYS and RETENTION; 0 = off) | `init --section storage` |
| `RETENTION` | — | GFS retention, e.g. daily=7,weekly=4,monthly=12 (overrides KEEP_DAYS; blank = use KEEP_DAYS) | `init --section storage` |
| `MANIFEST` | `true` | Keep manifest.json, an index of all backups that pull reads | `init --section storage` |
| `INCREMENTAL` | `false` | Incremental backups (PostgreSQL: changed tables; MSSQL: differential; MariaDB: binary log) | `init --section backup` |
| `INCREMENTAL_MIN_SIZE` | `400M` | Schemas (PostgreSQL) or databases (MariaDB, SQL Server) at least this big are suggested for incremental backups by `incremental scan` (e.g. 400M, 2G) (only when `INCREMENTAL` is set) | `init --section backup` |
| `INCREMENTAL_KEEP` | `5` | Increments allowed on one full dump before the next backup starts a new chain (ignored when INCREMENTAL_FULL_DAY is set) (only when `INCREMENTAL` is set) | `init --section backup` |
| `INCREMENTAL_FULL_DAY` | `none` | Weekday that starts a new full chain: the first backup on or after it is a full dump and every other day is an increment (none = start a new chain every INCREMENTAL_KEEP increments) (only when `INCREMENTAL` is set) | `init --section backup` |
| `INCREMENTAL_KEEP_CHAINS` | `1` | Full chains (a full dump plus its increments) to keep restorable; older chains are deleted whole, even when not pushed (1 = only the newest chain keeps its increments) (only when `INCREMENTAL` is set) | `init --section backup` |
| `BACKUP_EXCLUDE_DATABASES` | — | DB_TYPE engine: databases that are never backed up, a JSON list such as ["scratch","test"]; they are skipped when no --db is given, whatever BACKUP_DATABASES says (other engines use PG_/MY_/MS_ forms) | `init --section backup` |
| `BACKUP_DATABASES` | — | DB_TYPE engine: databases to back up when --db is not given, a JSON list such as ["app","crm"] (blank = all; other engines use PG_/MY_/MS_BACKUP_DATABASES) | `init --section backup` |
| `INCREMENTAL_DATABASES` | — | DB_TYPE engine: databases that use incremental backups, a JSON list such as ["app","crm"] (blank = all; other engines use PG_/MY_/MS_INCREMENTAL_DATABASES) (only when `INCREMENTAL` is set) | `init --section backup` |
| `INCREMENTAL_SCHEMAS` | — | PostgreSQL: schemas whose tables are tracked for increments, a JSON list such as ["fuelrod"] (blank = all). Tables in other schemas are captured only by each full backup (only when `INCREMENTAL` is set) | `init --section backup` |
| `INCREMENTAL_DB_SCHEMAS` | — | PostgreSQL: schemas tracked per database, a JSON object such as {"app":["public"],"crm":["sales"]}; a database listed here uses its own schemas instead of INCREMENTAL_SCHEMAS. `init incremental` asks per database (only when `INCREMENTAL` is set) | `init --section backup` |
| `SIZE_WARN_RATIO` | `0.5` | Warn when a dump is smaller than this fraction of the previous one (0 = off) | `init --section backup` |
| `PRE_BACKUP_HOOK` | — | Command run before a backup; a non-zero exit aborts it | `init --section backup` |
| `POST_BACKUP_HOOK` | — | Command run after a backup; failure only warns | `init --section backup` |
| `ENCRYPT` | `false` | Encrypt backups at rest | `init --section encryption` |
| `ENCRYPT_TOOL` | `age` | Encryption tool (only when `ENCRYPT` is set) | `init --section encryption` |
| `ENCRYPT_RECIPIENT` | — | Recipient (age public key or gpg key id) (only when `ENCRYPT` is set) | `init --section encryption` |
| `ENCRYPT_IDENTITY_FILE` | — | Private key file used to decrypt (age identity) (only when `ENCRYPT` is set) | `init --section encryption` |
| `ENCRYPT_PASSPHRASE_FILE` | — | File holding a passphrase (gpg symmetric) (only when `ENCRYPT` is set) | `init --section encryption` |
| `NOTIFY_ON` | — | When to notify | `init --section notifications` |
| `NOTIFY_URL` | — | Webhook URL (JSON POST) (only when `NOTIFY_ON` is set) | `init --section notifications` |
| `NOTIFY_TIMEOUT` | `15` | Notification timeout in seconds (only when `NOTIFY_ON` is set) | `init --section notifications` |
| `NOTIFY_HOOK_SUCCESS` | — | Command run on success ({status} {command} {summary}) (only when `NOTIFY_ON` is set) | `init --section notifications` |
| `NOTIFY_HOOK_FAILURE` | — | Command run on failure (only when `NOTIFY_ON` is set) | `init --section notifications` |
| `PUSH_REMOTE` | — | Push destinations (rclone remotes / folders, | separated) | `init push` |
| `PG_BACKUP_EXCLUDE_DATABASES` | — | PostgreSQL: databases that are never backed up, a JSON list (blank = none) | `init` |
| `MY_BACKUP_EXCLUDE_DATABASES` | — | MariaDB: databases that are never backed up, a JSON list (blank = none) | `init` |
| `MS_BACKUP_EXCLUDE_DATABASES` | — | SQL Server: databases that are never backed up, a JSON list (blank = none) | `init` |
| `PG_BACKUP_DATABASES` | — | PostgreSQL: databases to back up when --db is not given, a JSON list (blank = all) | `init` |
| `MY_BACKUP_DATABASES` | — | MariaDB: databases to back up when --db is not given, a JSON list (blank = all) | `init` |
| `MS_BACKUP_DATABASES` | — | SQL Server: databases to back up when --db is not given, a JSON list (blank = all) | `init` |
| `PG_INCREMENTAL_DATABASES` | — | PostgreSQL: databases that use incremental backups, a JSON list (blank = all) | `init` |
| `MY_INCREMENTAL_DATABASES` | — | MariaDB: databases that use incremental backups, a JSON list (blank = all) | `init` |
| `MS_INCREMENTAL_DATABASES` | — | SQL Server: databases that use incremental backups, a JSON list (blank = all) | `init` |
| `PUSH_INCLUDE` | — | Globs of files push uploads, | separated, e.g. postgres/** *.dump.gz (blank = every backup) | `init --section push` |
| `PUSH_LATEST` | `1` | Newest backups per database a push uploads (0 = all) | `init --section push` |
| `PUSH_BWLIMIT` | `2M` | Upload bandwidth cap, e.g. 2M or 10M (rclone syntax); 0 or off = unlimited. The 2M default is the main reason a push is slow on a fast link | `init --section push` |
| `PUSH_TPSLIMIT` | `10` | Remote API calls per second (0 = unlimited); a low value keeps providers such as Google Drive from flagging the account | `init --section push` |
| `PUSH_TRANSFERS` | `4` | Files uploaded in parallel | `init --section push` |
| `LOCAL_IGNORE_SIZE` | `auto` | Skip rclone's size check when copying to or from a plain folder. auto = on for Windows and macOS, where Google Drive for Desktop / OneDrive report a rounded-up size after a write and rclone calls it 'corrupted on transfer'; off on Linux | `init --section push` |
| `PUSH_MAX_TRANSFER` | — | Most data one push uploads, e.g. 20G (blank = no cap). The push stops cleanly at the cap and the rest goes next time; keeps a push under Google Drive's daily upload limit | `init --section push` |
| `PUSH_STREAMS` | `4` | Connections used to upload one large file (S3 multipart concurrency); raise it on a fast link | `init --section push` |
| `PUSH_SKIP_UPLOADED` | `true` | Skip files the push ledger (.pushed.json) says already reached this destination with the same size; `push --force` sends everything again | `init --section push` |
| `PUSH_SKIP_EXISTING` | `true` | Skip files whose name already exists at the destination, whatever their date or size (dump names are unique, so this stops re-uploads when a remote does not keep modification times) | `init --section push` |
| `PUSH_DELETE_LOCAL` | `true` | Delete local files after a successful push | `init --section push` |
| `PUSH_QUOTA` | — | Remote size limit, e.g. 50G (blank = no quota) | `init --section quota` |
| `PUSH_QUOTA_TARGET` | `90` | Prune down to this percent of the quota (only when `PUSH_QUOTA` is set) | `init --section quota` |
| `PUSH_QUOTA_KEEP` | `1` | Newest backups per database never pruned (only when `PUSH_QUOTA` is set) | `init --section quota` |
| `PULL_REMOTE` | — | rclone remote pull downloads from | `init pull` |
| `PULL_INCLUDE` | — | Globs of files pull downloads, | separated (blank = everything) | `init --section pull` |
| `PULL_EXCLUDE` | — | Globs of files pull never downloads, | separated | `init --section pull` |
| `PULL_LATEST` | `1` | Newest backups of each database pull downloads (0 = all). A database backed up incrementally is the exception: its whole chain (base and increments) comes along | `init --section pull` |
| `PULL_TRANSFERS` | `4` | Files downloaded in parallel inside each database folder | `init --section pull` |
| `PULL_STREAMS` | `8` | Connections used to download one large file (rclone --multi-thread-streams); raise it on a fast link | `init --section pull` |
| `PULL_DELETE_REMOTE` | `false` | Delete server files after they are verified locally | `init --section pull` |
| `PULL_KEEP_REMOTE` | `0` | Newest backups per database left on the server (only when `PULL_DELETE_REMOTE` is set) | `init --section pull` |
| `RCLONE_CMD` | `rclone` | rclone executable (name on PATH or full path) | `init --section rclone` |
| `REMOTE` | — | Generic rclone remote for sync | `init sync` |
| `S3_REMOTE` | — | rclone remote name for S3 | `init sync` |
| `S3_BUCKET` | — | S3 bucket | `init sync` |
| `S3_PREFIX` | — | S3 key prefix | `init sync` |
| `S3_PROVIDER` | — | S3 provider | `init sync` |
| `S3_REGION` | — | S3 region | `init sync` |
| `S3_ENDPOINT` | — | S3 endpoint | `init sync` |
| `S3_ACCESS_KEY_ID` | — | S3 access key id | `init sync` |
| `S3_SECRET_ACCESS_KEY` | — | S3 secret access key | `init sync` |
| `N8N_SERVICES` | `n8n` | Docker services to snapshot with n8n-backup (space separated) | `init --section n8n` |
| `SKIP_SERVICES` | — | Services n8n-backup must skip (space separated) | `init --section n8n` |
| `CRONITOR_API_KEY` | — | Cronitor telemetry API key (blank = no monitoring) | `init --section monitoring` |
| `CRONITOR_URL` | `https://cronitor.link` | Cronitor telemetry base URL (only when `CRONITOR_API_KEY` is set) | `init --section monitoring` |
<!-- settings:end -->

Value conventions: booleans are `true`/`false`; lists are `|` separated (`PULL_EXCLUDE`, `PUSH_REMOTE`) or space
separated (`N8N_SERVICES`); `PUSH_REMOTE` / `PULL_REMOTE` accept rclone remotes (`name:path`) or local
folders (`D:/OneDrive/Backups`).

## Engine-specific Variables

### PostgreSQL

| Variable | Default | Description |
|----------|---------|-------------|
| `PG_DUMP_CMD` | `pg_dump` | Path or name of the pg_dump executable |
| `PG_RESTORE_CMD` | `pg_restore` | Path or name of the pg_restore executable |
| `PG_CMD` | `psql` | Path or name of the psql executable |

### MariaDB / MySQL

| Variable | Default | Description |
|----------|---------|-------------|
| `MYSQL_DUMP_CMD` | `mariadb-dump` | Path or name of the dump executable |
| `MYSQL_CMD` | `mysql` | Path or name of the client executable |
| `MYSQL_BINLOG_CMD` | `mysqlbinlog` | Path or name of the binary-log reader (MariaDB incremental backups) |

### MSSQL

| Variable | Default | Description |
|----------|---------|-------------|
| `MSSQL_BACKUP_DIR` | — | Backup directory path inside the container (Docker mode) |

## Multi-engine Mode

To manage multiple engines from a single config file, prefix each variable with the engine shorthand:

| Prefix | Engine |
|--------|--------|
| `PG_` | PostgreSQL |
| `MY_` | MariaDB/MySQL |
| `MS_` | MSSQL |

Example:

```
PG_DB_TYPE=postgres
PG_DB_USERNAME=postgres_user
PG_DB_PASSWORD=secret
PG_DB_HOST=127.0.0.1
PG_DB_PORT=5432

MY_DB_TYPE=mariadb
MY_DB_USERNAME=root
MY_DB_PASSWORD=secret
MY_DB_HOST=127.0.0.1
MY_DB_PORT=3306
```

Use `backup --all-engines` or `restore --all-engines` to operate across all configured engines.

## Output Layout

```
<BASE_DIR>/
  postgres/<database>/<YYYYMMDD-HHMMSS>.dump[.gz]
  mariadb/<database>/<YYYYMMDD-HHMMSS>.sql[.gz]
  mssql/<database>/<YYYYMMDD-HHMMSS>.bak
```

## Security Notes

- Config files generated by `init` are written with `0o600` permissions (owner read/write only).
- Never commit `.backup` or `.env` files that contain plaintext passwords.
- All subprocess calls to database tools (`pg_dump`, `mysqldump`, etc.) use an explicit minimal `env` dict; the parent process environment is never inherited.
