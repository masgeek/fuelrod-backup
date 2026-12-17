# fuelrod-backup

Interactive backup and restore CLI for PostgreSQL, MariaDB/MySQL, and Microsoft SQL Server.

## Features

- Supports `postgres`, `mariadb`, and `mssql` engines
- Interactive backup and restore wizards with progress bars
- Non-interactive backup and restore modes for automation
- Docker and direct-host connection modes
- Config bootstrap wizard (`init`, every setting reachable; `init --list`) and connection check (`test`)
- Backup retention cleanup (`KEEP_DAYS`, or GFS profiles with `RETENTION=daily=7,weekly=4,monthly=12`)
- Run locks so a backup and a restore of the same engine never overlap; pre/post backup hooks; a warning when a dump
  is suddenly much smaller than the last one
- Interactive database/schema drop, plus disconnect-without-drop (`drop`)
- Backup integrity verification (`verify`)
- Pre-flight diagnostics (`doctor`), restore drills (`verify --restore-test`) and backup listing (`list`)
- Remote quota monitoring and pruning (`quota`), a global `manifest.json` index, and scheduling of
  backup / pull / push / quota jobs (`schedule`)
- n8n Docker volume snapshots with no container downtime
- Off-site sync to Google Drive, S3, B2, SFTP or any rclone remote (`sync`), and parallel download back to local storage (`pull`)
- MariaDB → PostgreSQL migration with schema transformation, data migration, and post-migration validation (`migrate`)

## Installation

```bash
pip install fuelrod-backup
```

Or with `pipx`:

```bash
pipx install fuelrod-backup
```

## Quick Start

1. Initialize config:

```bash
fuelrod-backup init
```

2. Validate connection:

```bash
fuelrod-backup test
```

3. Run backup:

```bash
fuelrod-backup backup
```

4. Run restore:

```bash
fuelrod-backup restore
```

## Documentation

- [Command reference by topic](docs/commands/) — one page per area, linked from the table under *CLI Commands*
- [Configuration Reference](docs/CONFIGURATION.md)
- [Architecture and Workflows](docs/ARCHITECTURE.md)
- [Migration Guide](docs/MIGRATION_GUIDE.md)
- [Feature Plan](docs/FEATURE_PLAN.md)
- [Feature Checklist](docs/FEATURE_CHECKLIST.md)
- Example config: [`.backup.example`](.backup.example)

## CLI Commands

```text
fuelrod-backup init [OPTIONS]
fuelrod-backup init connection    [OPTIONS]
fuelrod-backup init storage       [OPTIONS]
fuelrod-backup init backup        [OPTIONS]
fuelrod-backup init incremental   [OPTIONS]
fuelrod-backup init databases     [OPTIONS]
fuelrod-backup init restore       [OPTIONS]
fuelrod-backup init encryption    [OPTIONS]
fuelrod-backup init notifications [OPTIONS]
fuelrod-backup init quota         [OPTIONS]
fuelrod-backup init monitoring    [OPTIONS]
fuelrod-backup init n8n           [OPTIONS]
fuelrod-backup init rclone        [OPTIONS]
fuelrod-backup list       [OPTIONS]
fuelrod-backup test       [OPTIONS]
fuelrod-backup backup     [OPTIONS]   # alias: bk; also what bare `fuelrod-backup` / `fr-bkp` runs
fuelrod-backup restore    [OPTIONS]
fuelrod-backup drop       [OPTIONS]
fuelrod-backup create     [OPTIONS]
fuelrod-backup verify    [OPTIONS]
fuelrod-backup doctor     [OPTIONS]
fuelrod-backup incremental check [OPTIONS]   # alias: inc check
fuelrod-backup incremental scan  [OPTIONS]   # alias: inc scan
fuelrod-backup move-schema SCHEMA [OPTIONS]   # move a PostgreSQL schema to another database
fuelrod-backup wal-prune        [OPTIONS]   # prune the PostgreSQL WAL archive (WAL_ARCHIVE_DIR)
fuelrod-backup migrate    [OPTIONS]
fuelrod-backup n8n-backup  [OPTIONS]
fuelrod-backup n8n-restore [OPTIONS]
fuelrod-backup sync        [OPTIONS]
fuelrod-backup init sync [OPTIONS]
fuelrod-backup remotes     [OPTIONS]
fuelrod-backup purge       [OPTIONS]
fuelrod-backup pull        [OPTIONS]
fuelrod-backup init pull [OPTIONS]
fuelrod-backup push        [OPTIONS]   (alias of sync)
fuelrod-backup init push [OPTIONS]
fuelrod-backup quota       [OPTIONS]
fuelrod-backup schedule    [OPTIONS]
fuelrod-backup exec        KEY -- COMMAND
```

The short aliases `fr-bkp` and `fbkp` are equivalent to `fuelrod-backup` for all commands, and `python -m fuelrod_backup`
works without installing the scripts. Hidden command aliases: `bk` = `backup`, `rs` = `restore`, `ls` = `list`.

### Command reference

Each command's options and behaviour are documented by topic:

| Topic | Covers |
| --- | --- |
| [Setup and health checks](docs/commands/setup.md) | `init` wizards, `test`, `doctor`, `DISABLED_ENGINES` |
| [Backup, restore and housekeeping](docs/commands/backup-and-restore.md) | `backup` (`--dry-run`, replace window, faster PostgreSQL dumps), `list`, `restore`, `drop`, `create`, `purge`, encryption, WAL pruning |
| [Incremental backups](docs/commands/incremental.md) | chains and `INCREMENTAL_KEEP`, `incremental scan` / `check`, `init databases`, `init incremental`, `PUSH_DELETE_LOCAL` |
| [Verification](docs/commands/verification.md) | `verify` (`--deep`, `--restore-test`, `--missing`) |
| [Off-site transfer](docs/commands/transfer.md) | `sync` / `push`, `pull`, `remotes`, `init sync`, `quota`, the push ledger, `manifest.json` |
| [Schemas, migration and n8n](docs/commands/schema-and-migration.md) | `move-schema`, `migrate` (MariaDB to PostgreSQL), `n8n-backup`, `n8n-restore` |
| [Scheduling and notifications](docs/commands/automation.md) | `schedule`, `exec` (Cronitor), notifications |

## Exit codes

| Code | Meaning |
|------|---------|
| `0` | success |
| `1` | operational failure (connection refused, dump failed, bad config) |
| `2` | usage error (missing or unknown option) |
| `3` | `verify` found a broken artifact |
| `4` | aborted by the operator (declined confirmation, Ctrl+C) |

An operator abort is **not** success: it exits `4`, so automation can tell "nothing was done
because a human said no" from "everything worked".

## Machine-readable output

`--json` is accepted globally and per command (`fuelrod-backup --json verify`, `fuelrod-backup
verify --json`). It silences all human output and writes a single JSON document to stdout;
diagnostics that are not part of the result (for example the auto-discovered config path) stay on
stderr, so stdout stays parseable. Every document carries a `command` and a `status` field.

```bash
fuelrod-backup doctor --json | jq '.summary'
fuelrod-backup verify --json --latest | jq '.artifacts[] | select(.status=="fail")'
```

Supported by every command that has a result worth reading: `backup`, `restore`, `verify`, `doctor`,
`create`, `drop --disconnect-only`, `n8n-backup`, `n8n-restore`, `sync` and `migrate`.

Errors never travel inside the JSON document — they go to stderr with the exit code, so stdout always
parses. Commands whose wizard normally picks the target require it explicitly under `--json`
(`n8n-restore --service --file`, `restore -n --project --db`).

## Config

Config is loaded in this order:

1. Internal defaults
2. Config file (`--config` if passed, otherwise auto-discovered)
3. Environment variables (highest priority)

### Auto-discovery order

For each directory below, files are checked in this order: `.backup`, `.env`, `.env-backup`

Directories searched:

1. home directory (`~/`) — Linux/macOS only
2. current working directory
3. package directory
4. parent repo directory

### Required keys

```
DB_TYPE=postgres|mariadb|mssql
DB_USERNAME=
DB_PASSWORD=
DB_HOST=
DB_PORT=
```

### Optional keys

Every key — with its default, description and the command that sets it — is in the generated table in
[docs/CONFIGURATION.md](docs/CONFIGURATION.md#settings-reference); `fuelrod-backup init --list` prints it with your
current values. The most used ones:

| Key | Description |
|-----|-------------|
| `USE_DOCKER` / `SERVICE` | connect via Docker exec / container name |
| `BASE_DIR` | backup root directory |
| `COMPRESS_FILE` | `true`/`false` — gzip output |
| `KEEP_DAYS` / `RETENTION` | retention days, or a GFS profile (`daily=7,weekly=4,monthly=12`) |
| `INCREMENTAL`, `INCREMENTAL_KEEP` | incremental strategy (PostgreSQL changed tables / MSSQL differential / MariaDB binary log) and how many `_inc` dumps to keep |
| `ENCRYPT`, `ENCRYPT_TOOL`, `ENCRYPT_RECIPIENT`, `ENCRYPT_IDENTITY_FILE`, `ENCRYPT_PASSPHRASE_FILE` | encryption at rest (age / gpg) |
| `NOTIFY_ON`, `NOTIFY_URL`, `NOTIFY_HOOK_SUCCESS`, `NOTIFY_HOOK_FAILURE`, `NOTIFY_TIMEOUT` | notifications |
| `PRE_BACKUP_HOOK`, `POST_BACKUP_HOOK`, `SIZE_WARN_RATIO`, `MANIFEST` | backup hooks, size-drop warning, manifest |
| `PUSH_REMOTE`, `PUSH_LATEST`, `PUSH_DELETE_LOCAL`, `PUSH_QUOTA*` | push destinations, how many backups to upload, local cleanup, quota |
| `PULL_REMOTE`, `PULL_EXCLUDE`, `PULL_DELETE_REMOTE`, `PULL_KEEP_REMOTE` | pull source, ignored files, deleting on the server |
| `RCLONE_CMD` | rclone executable when it is not on `PATH` |
| `CONNECTION_TIMEOUT` | connection timeout in seconds |

### Engine-specific keys

PostgreSQL:

| Key | Default | Description |
|-----|---------|-------------|
| `PG_DUMP_CMD` | `pg_dump` | pg_dump executable |
| `PG_RESTORE_CMD` | `pg_restore` | pg_restore executable |
| `PG_CMD` | `psql` | psql executable |

MariaDB/MySQL:

| Key | Default | Description |
|-----|---------|-------------|
| `MYSQL_DUMP_CMD` | `mariadb-dump` | dump executable |
| `MYSQL_CMD` | `mysql` | client executable |
| `MYSQL_BINLOG_CMD` | `mariadb-binlog` | binary-log reader (MariaDB incremental backups) |

MSSQL:

| Key | Default | Description |
|-----|---------|-------------|
| `MSSQL_BACKUP_DIR` | — | backup directory path inside container |

## Output layout

Backups are written under a project folder, then engine type, then database name:

```
<BASE_DIR>/
  <project>/
    postgres/
      <database>/
        <database>_<YYYYMMDD_HHMMSS>.dump[.gz]
    mariadb/
      <database>/
        <database>_<YYYYMMDD_HHMMSS>.sql[.gz]
    mssql/
      <database>/
        <database>_<YYYYMMDD_HHMMSS>.bak
```

The `<project>` folder is determined by how `BASE_DIR` is set per project. Set `BASE_DIR` to the root that contains all project folders and the restore wizard will let you navigate from there.

`backup` writes `BASE_DIR/<engine>/<database>/…` (the project level is optional), and `BASE_DIR/manifest.json` indexes everything.
`restore` uses `BASE_DIR/<engine>` directly when it exists and otherwise lets you pick a project folder.

## Notes

- PostgreSQL backups use custom format (`.dump`). Compression wraps the dump in `.gz`.
- MariaDB backups use `.sql`. Restore accepts `.sql`, `.sql.gz`, and `.zip`.
- MSSQL backups use native `.bak` format (no gzip).
- Config files generated by `init` are written with `0o600` permissions.

## License

GNU General Public License v3.0 or later. See [LICENSE](LICENSE).

## Upgrade notes

Behaviour that changed for existing setups:

- **`push` / `sync` uploads only the newest backup per database** (`PUSH_LATEST=1`). For the old
  upload-everything behaviour use `--latest 0` or `PUSH_LATEST=0`.
- **`push` / `sync` no longer prunes remote files older than 2 days.** That default deleted freshly uploaded backups
  that were older than that. Age pruning now needs `--days N`; bound the remote with a quota (`PUSH_QUOTA`) instead.
- **`BASE_DIR` now contains `manifest.json`** (set `MANIFEST=false` to stop writing it); scripts that scan the folder
  will see it. It is never uploaded as a backup file.
- **`init` keeps the keys it does not ask about** instead of rewriting the file, and saves `.backup.bak` first.
- **`test` and `doctor` run for every configured engine**, and with `--json` and several engines they emit
  `{"engines": [...]}`. `quota` exits 1 while a destination is over quota.
- `--remote` of `sync` / `push` is repeatable and accepts local folders (`D:/OneDrive/Backups`).

## Breaking Change

Single-engine mode uses engine-agnostic connection keys only:

- `DB_USERNAME`
- `DB_PASSWORD`
- `DB_HOST`
- `DB_PORT`

The legacy single-engine keys `PG_USERNAME`, `PG_PASSWORD`, `PG_HOST`, `PG_PORT` are no longer loaded in single-engine mode. Use the engine-prefixed keys (`PG_*`, `MY_*`, `MS_*`) only in multi-engine mode together with `--all-engines`.
