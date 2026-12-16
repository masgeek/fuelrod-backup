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

### `init`

Wizard to generate a `.backup` config file.

Re-running it on an existing file is safe: the wizard only updates the keys it asks about (in place) and keeps every
other line — `RETENTION`, `NOTIFY_*`, `ENCRYPT_*`, `PULL_*` / `PUSH_*`, hooks, your comments. The previous file is saved
as `.backup.bak`. The one exception is deselecting an engine in multi-engine mode, which removes that engine's
connection keys. `init sync`, `init pull` and `init push` merge the same way.

- `--output, -o PATH` — output path (default: `.backup`)
- `--list, -l` — list **every** setting with its current value, default, description and the command that sets it
  (`--json` for machines). Passwords are never shown
- `--section, -s NAME` — repeatable (or `all`): configure only that group and skip the connection wizard. Groups:
  `storage` (retention, manifest), `backup` (incremental, size warning, hooks), `encryption`, `notifications`, `push`,
  `quota`, `pull`, `rclone`, `n8n`
- `--advanced` — skip the connection wizard and pick the groups to review from a list

The main wizard ends by offering the pull/push remotes and the advanced settings, so every key of `.backup.example` can be
set from `init` (`init pull`, `init push` and `init sync` cover the remotes). Settings that only matter when another one is
on (for example `ENCRYPT_*` when `ENCRYPT=false`) are skipped; answers are validated; values equal to the default are not
written; clearing an answer removes the key; everything else in the file is left alone.

#### Focused `init` commands

Each one asks only about one feature and merges the answers into the config file (`--output PATH`; `--db-type` where a
setting needs the server). Together they cover every setting.

| Command | Configures |
|---|---|
| `init connection` | engine, host, port, credentials, Docker/service, timeout, `MSSQL_BACKUP_DIR`, dump/restore client paths |
| `init storage` | `BASE_DIR`, compression, manifest, `KEEP_DAYS`, `KEEP_LAST`, `RETENTION` |
| `init backup` | `PRE_BACKUP_HOOK`, `POST_BACKUP_HOOK`, `SIZE_WARN_RATIO` |
| `init incremental` | incremental on/off, chain length, MariaDB binary-log reader (`MYSQL_BINLOG_CMD`), which databases per engine, PostgreSQL schemas |
| `init databases` | which databases to back up, per engine |
| `init restore` | extra backup roots `restore` can read from (`RESTORE_DIRS`) — asks the kind (suggested push/pull place, rclone remote / S3 picked from `rclone listremotes`, or a folder), or `--add` / `--remove` / `--clear` |
| `init encryption` | `ENCRYPT*` |
| `init notifications` | `NOTIFY_*` |
| `init push` / `init pull` | destination or source remote, then optionally the `PUSH_*` / `PULL_*` tuning |
| `init sync` | S3 / generic rclone remote |
| `init quota` | `PUSH_QUOTA*` |
| `init monitoring` | Cronitor |
| `init n8n` | n8n services |
| `init rclone` | `RCLONE_CMD` |

### `test`

Validate the connection and print the resolved config, **for every configured engine** (`PG_*` / `MY_*` / `MS_*`
keys, or just `DB_TYPE`). Use `--db-type` to test one. Exits 1 if any connection fails; with `--json` and several
engines the output is `{"engines": [...]}`.

- `--docker / --no-docker`
- `--db-type, -t` — `postgres | mariadb | mssql`
- `--config, -c PATH`

### `backup`

Interactive or non-interactive backup with optional retention cleanup.

- `--no-interactive, -n` — skip prompts and back up all databases
- `--all-engines, -a` — back up all engines in parallel (multi-engine config)
- `--compress / --no-compress` — override `COMPRESS_FILE`
- `--keep-days, -k INT` — override `KEEP_DAYS` (`0` keeps forever)
- `--db, -d TEXT` — repeatable; restrict to specific database(s)
- `--docker / --no-docker`
- `--db-type, -t` — engine; asked interactively when several are available and none is given
- `--config, -c PATH`

A backup takes a per-engine lock (`BASE_DIR/.fuelrod-<engine>.lock`), so it never overlaps a restore or another
backup of the same engine; a stale lock is reclaimed. Around the dumps:

- `PRE_BACKUP_HOOK` / `POST_BACKUP_HOOK` — a command run before (non-zero exit aborts the backup) and after (failure
  only warns) the run; the engine and folder are passed as `FUELROD_*` environment variables
- `KEEP_LAST=2` — keep only the newest N backups per database and delete the rest on every backup run, whether or not
  they were synced off-site (overrides `KEEP_DAYS` and `RETENTION`). A live incremental chain's base and increments
  are never deleted, so a chain can leave more than N files.
- `RETENTION=daily=7,weekly=4,monthly=12` — keep the newest backup of each of the last N days/weeks/months/years per
  database (overrides `KEEP_DAYS`)
- `SIZE_WARN_RATIO=0.5` — warn when a dump is smaller than this fraction of the previous one (possible silent failure)
- `BASE_DIR/manifest.json` is rewritten after the run (see **Manifest**)

### `list`

List the backups under `BASE_DIR` per engine and database with size, age and flags (encrypted, gzip, incremental).

- `--engine, -e TEXT` / `--db, -d TEXT` — restrict to one engine / database folder
- `--json` — machine-readable output
- `--config, -c PATH`

### `restore`

Interactive restore wizard with engine-specific options. PostgreSQL includes TOC analysis for schema, table, and role filtering.

The wizard navigates the backup directory in these steps:

0. **Backup folder** — asked first when `RESTORE_DIRS` lists extra roots (BASE_DIR is always one of them). A root is a
   local folder or an rclone remote such as `s3-backup:db-backup` (laid out as `<engine>/<database>/<files>`); missing
   folders can't be picked, and each root shows which engine folders it holds. A remote root is downloaded first: the
   newest backups of each database (`--fetch-latest`, default 3; manifests and incremental bases included) go to a
   temporary folder that is deleted when the command ends (`--keep-download` keeps it). `--from-dir` skips the prompt; define the roots with `init restore`
1. **Engine** — asked when several are available (`--db-type` skips it); based on the folder chosen above
2. **Project directory** — only when backups sit under a project folder; if `BASE_DIR/<engine>` exists (what
   `backup` writes) it is used directly
3. **Database** — pick the database folder within the engine directory
4. **Backup file** — pick from files in that database folder only

Before overwriting an existing database the restore shows what will be replaced (tables, size) and refuses to run
over active connections unless you confirm (interactive) or pass `--force`. A per-engine lock keeps it from
overlapping a backup.

- `--no-interactive, -n` — skip the wizard; requires `--db` (and `--project` only if backups sit under a project folder)
- `--from-dir PATH|REMOTE` — backup root to restore from, a folder or an rclone remote like `s3:bucket/db-backup`
  (default: `BASE_DIR`; with `--no-interactive` extra `RESTORE_DIRS` are only used when you pass them here)
- `--fetch-latest N` — from a remote root, download only the newest N backups per database (default 3, `0` = all)
- `--keep-download` — keep backups downloaded from a remote root instead of deleting them
- `--project, -p TEXT` — project/group folder under the chosen root (only for a project-folder layout)
- `--db, -d TEXT` — repeatable; database(s) to restore
- `--file, -f TEXT` — backup file name inside the database folder (default: latest by mtime)
- `--target-db TEXT` — restore into a different database name
- `--scope TEXT` — `full` | `schema` | `data` (PostgreSQL)
- `--clean / --no-clean` — drop existing objects first (default: clean)
- `--schema TEXT` — repeatable; restore only these schemas
- `--no-owner` — restore with `--no-owner --no-privileges`
- `--dry-run` — print the plan and exit without changing anything
- `--incremental-chain` — after restoring the chosen base, apply every newer `_inc` dump in order
- `--incremental-upto FILE` — apply the chain only up to that increment (a point-in-time restore); implies `--incremental-chain`.
  Passing an `_inc` file as `--file` does the same. Interactive restore asks which increment to stop at
- `--incremental-only` — restore just the increment named by `--file`, on its own, onto the **existing** target database (no base,
  no earlier increments, nothing dropped). PostgreSQL replaces the tables it holds; MariaDB replays its binlog SQL. Not
  available for SQL Server, whose differentials need their base. Interactively, picking an `_inc` file offers this choice
- `--force` — restore even if the target database has active connections
- `--safety-dump` — dump the existing target database before overwriting it
- `--yes, -y` — required to actually execute a non-interactive restore
- `--all-engines, -a` — restore all engines sequentially (multi-engine config)
- `--docker / --no-docker`
- `--db-type, -t`
- `--config, -c PATH`

Without `--yes` a non-interactive run prints the plan and exits without touching the server.

```bash
# Preview a restore
fuelrod-backup restore -n -p fuelrod -d app --target-db app_restored --dry-run

# Run it unattended (cron/CI)
fuelrod-backup restore -n -p fuelrod -d app --target-db app_restored --yes
```

### Making PostgreSQL backups faster

`backup` runs `pg_dump -F c`, which is single-threaded and already compresses. Three settings change that
(`init connection` asks for them); the measured numbers are from a 50 MB, 8-table test database:

| Setting | Effect |
|---|---|
| `PG_DUMP_JOBS=4` | tables are dumped in parallel (`pg_dump -F d -j 4`) into a temporary folder next to the backup, then packed into a single `.dump` file, so retention, push, encryption and `restore` work unchanged. Host mode only (Docker falls back to one process); needs temporary space about the size of the dump. 3.0 s → 1.4 s |
| `PG_DUMP_LEVEL=1` | `pg_dump -Z 1`: much less CPU for a file only slightly larger. 3.0 s → 1.2 s; both together 0.7 s |
| `COMPRESS_FILE=true` | no longer gzips a PostgreSQL dump (it is compressed already, so gzip cost a lot of time for a few percent). It still applies with `PG_DUMP_LEVEL=0`, and to MariaDB dumps (now at gzip level 6, not 9) |

`init connection` asks for `PG_DUMP_JOBS` and `PG_DUMP_LEVEL` only for PostgreSQL (jobs only in host mode) and suggests values for the machine: half its CPU cores for jobs (at most 8), level 1 for compression.

Also worth doing: run the backup on the database host or the same LAN (a dump over a slow link is bandwidth-bound),
use host mode rather than `docker exec`, and use `INCREMENTAL=true` so only the chain's first backup is a full dump.
Restore reads parallel dumps transparently, and the restore wizard's job count (`pg_restore -j`) applies to them too.

### `incremental check`

Is a database ready for incremental backups? Per engine it checks the server prerequisites — PostgreSQL `track_counts`,
MariaDB binary logging (`log_bin`) and `mysqlbinlog`, SQL Server (the `master` database cannot take differentials) — and
per database the state of its backup chain: a base backup exists and is intact, the chain is not full
(`INCREMENTAL_KEEP`), the base is still valid on the server (no newer SQL Server full backup, binary logs not purged),
and what the next `backup` will do.

| Status | Meaning |
|---|---|
| `ready` | next run writes an increment, or skips when nothing changed |
| `needs-full` | fine, but the next run takes a full dump to start a new chain (reason shown) |
| `blocked` | incremental cannot work, so every run is a full dump (fix the prerequisite) |
| `excluded` / `disabled` | not in `INCREMENTAL_DATABASES`, or `INCREMENTAL=false` |

Runs for every configured engine unless `--db-type` is given; `--db NAME` (repeatable) limits the databases, default
`BACKUP_DATABASES` else all. Exit `3` when a database chosen for incremental backups is `blocked`; `--strict` also fails on
`needs-full`. `--json` for machines.

### `doctor`

Run pre-flight checks and report everything that is not ready yet, for every configured engine (`--db-type`
limits it to one).

_Sync destinations:_ `doctor` also connects to each off-site destination (`PUSH_REMOTE` / `REMOTE` / `S3_*` for
`sync`/`push`, and `PULL_REMOTE` for `pull`) with `rclone lsd`, so expired tokens, suspended accounts and wrong
credentials show up before a backup run. A destination folder that does not exist yet is a warning for push and a
failure for pull. `--skip-connection` skips these tests too.

- `--skip-connection` — skip the live database connection test
- `--db-type, -t` — check only this engine
- `--config, -c PATH`

Checks the Python runtime, config file discovery, credentials, `BASE_DIR` existence/writability and
free disk space, retention settings, required external binaries (`pg_dump`, `pg_restore`,
`mariadb-dump`, `mysql`), Docker and service state, the database connection, and the `rclone`
remote plus n8n service list. Each failure prints a hint with the fix. Exits non-zero on failure.

_Backup state and configuration_ (the server-dependent ones are skipped with `--skip-connection` or when the server is
unreachable):

| Check | Looks at |
|---|---|
| Incremental prerequisites and chains | PostgreSQL `track_counts`, and per database whether the next run is an increment, a skip or a new full (same logic as `incremental-check`); databases not selected for increments collapse into one row |
| Empty backup files | zero-byte dumps or increments left by a failed run, which break `restore --incremental-chain` |
| Backup freshness | databases whose newest backup is over 3 days old, and `BACKUP_DATABASES` entries with no backup at all |
| Disk headroom | free space against the largest recent full backup: a warning below twice its size, a failure below its size |
| Configured names | names in `BACKUP_DATABASES`, `INCREMENTAL_DATABASES` and `INCREMENTAL_SCHEMAS` that do not exist on the server, or that are never backed up |
| `pg_dump` / `pg_restore` version | a client older than the server, which refuses to work (host mode only) |
| Restore roots | every `RESTORE_DIRS` folder or remote exists and holds `<engine>` folders |
| Google Drive OAuth | a Drive remote still on rclone's shared OAuth client, which is rate limited and easier to get flagged |

### `verify`

Prove that backup files on disk are actually restorable. Exits non-zero if any artifact fails,
so it can gate a cron job or a restore drill.

- `--engine, -e TEXT` — restrict to one engine folder
- `--project, -p TEXT` — restrict to one project folder
- `--db, -d TEXT` — restrict to these database folders (repeatable)
- `--latest, -l` — verify only the newest backup per database
- `--checksum, -k` — also compute a SHA-256 for each artifact
- `--deep` — fully decompress and CRC-check every archive (slow on large trees)
- `--parallel, -j INT` — concurrent workers (default: `min(8, CPU count)`)
- `--dir, -D PATH` — backup folder to verify instead of `BASE_DIR` (repeatable). On a terminal, with other local
  folders in `RESTORE_DIRS` and no `--dir`, it asks which one folder to verify (`BASE_DIR` is preselected). Repeating `--dir`
  verifies each folder in turn and the exit code is non-zero if any fails; `--json` needs a single folder
- `--restore-test` — **restore drill**: restore the newest full backup of each database into a throwaway database,
  check it has tables, then drop it (exit 3 if a drill fails)
- `--db-type, -t` — engine for `--restore-test`
- `--json` — emit a machine-readable JSON document
- `--config, -c PATH`

Checks per type: gzip/zip integrity + SQL headers for `.sql`/`.sql.gz`/`.zip`, the `MICROSOFT`
media header for `.bak`, `pg_restore --list` for `.dump`/`.dump.gz` (no database connection
needed), and envelope validation for encrypted artifacts. Types that cannot be checked without an
external tool report `skip`, not failure.

By default `.sql.gz`/`.zip` archives are only probed at the header level — a full decompress of
every archive in a real backup tree (thousands of multi-GB files) is a `--deep` job. Artifacts are
checked in parallel with a progress bar.

### Incremental backups

Set `INCREMENTAL=true` to make every run after the first smaller. The strategy is chosen by the
engine and recorded in `.incremental_state.json`:

| Engine | Increment artifact | How restore applies it |
|---|---|---|
| PostgreSQL | `<db>_<ts>_inc.dump` — only tables whose DML counters moved | base, then each `_inc.dump` in order |
| MSSQL | `<db>_<ts>_inc.bak` — native `BACKUP DATABASE … WITH DIFFERENTIAL` | base `WITH NORECOVERY`, newest differential `WITH RECOVERY` |
| MariaDB / MySQL | `<db>_<ts>_inc.sql` — binary-log events since the base (`mysqlbinlog`) | base, then each `_inc.sql` in order |

To limit incremental backups to some databases, set `INCREMENTAL_DATABASES` to a JSON list
(`INCREMENTAL_DATABASES=["app","crm"]`; blank means every database; the lists are per engine, so use
`PG_` / `MY_` / `MS_INCREMENTAL_DATABASES` for engines other than `DB_TYPE`) or pass `--incremental-db app
--incremental-db crm` to `backup`. All other databases get a full dump each run, and a database taken
off the list has its old chain released so it ages out normally. `fuelrod-backup init --section backup`
lists the databases on the server and keeps the JSON list in your config file for you.

The first run always writes a full base. Later runs write an increment, or nothing at all when the
engine reports no changes. To start a new chain on demand, run `fuelrod-backup backup --full` (narrow it with
`--db app`): every incremental database in the run gets a full dump even when nothing changed. The old base and its
increments stop being protected and age out under `KEEP_DAYS` / `KEEP_LAST` / `RETENTION` (MariaDB and SQL Server
remove the old increments straight away). Databases that are not incremental are unaffected, and
`backup --dry-run --full` shows what it would do. Restore with `--incremental-chain` (or `--incremental-upto <increment>` to stop earlier):

```bash
fuelrod-backup restore -n -p fuelrod -d app --file app_20260101_000000.dump     --incremental-chain --target-db app --yes
```

- The base of a chain is never pruned by `KEEP_DAYS`. A chain holds at most `INCREMENTAL_KEEP` increments: no
  engine can drop a middle one (each holds only what changed since the run before it, or must be applied in
  sequence), so reaching the limit starts a new full base, and the old chain is removed once the new base exists.
- If a chain cannot be extended — MSSQL reports a newer full backup than the recorded base LSN, or
  MariaDB binary logs were purged — the run automatically falls back to a fresh full dump.
- Pointing restore at an `_inc` artifact resolves the chain's base from the sidecar and applies the
  matching increments.
- PostgreSQL increments hold whole tables, so restore replaces them: each table in an `_inc.dump` is
  dropped (foreign keys from other tables are remembered), re-created from the increment, and the keys
  are re-added. If a view or rule depends on one of those tables the restore stops with a clear error —
  restore a full backup instead.
- PostgreSQL change detection is DML-based (`pg_stat_user_tables` insert/update/delete counters).
  DDL-only changes to objects outside those tables are not captured — an increment is additive on
  top of its base, never a replacement. After a PostgreSQL stats reset every table looks changed,
  so the run degrades to a near-full dump rather than missing data.
- MSSQL differential backups are cumulative from the base, so only the newest one is kept and
  applied.
- MariaDB incremental backups require binary logging (`log_bin`) and a user allowed to read it
  (`REPLICATION SLAVE` / `BINLOG MONITOR`). The base dump records its position with
  `--source-data=2` (falling back to `--master-data=2`, then to a plain full dump if neither is
  allowed); the log reader is `MYSQL_BINLOG_CMD` (default `mariadb-binlog`; `mysqlbinlog` is used when only that one is installed). The captured events are
  filtered to the database, so a chain must be restored under its original database name —
  renaming requires a full dump.

### Encryption at rest

Set `ENCRYPT=true` and artifacts are encrypted after compression into `<file>.age` (or `.gpg`);
the plaintext is deleted only once the ciphertext exists, so a failed encryption never destroys a
backup. `backup --encrypt/--no-encrypt` overrides the config for one run. `doctor` reports whether
the tool, recipient and identity file are usable before you rely on it.

Restore detects the suffix automatically — interactive and `restore -n` both decrypt to a
temporary file that is removed when the process exits. Set `ENCRYPT_IDENTITY_FILE` (age) or
`ENCRYPT_PASSPHRASE_FILE` (gpg) on the machine that restores.

```bash
fuelrod-backup doctor --json | jq '.checks[] | select(.name=="Encryption at rest")'
fuelrod-backup backup -n --encrypt
fuelrod-backup restore -n -p fuelrod -d app --file app_20260101_000000.dump.gz.age --yes
```

### `drop`

Interactive database or schema drop. Terminates active connections before dropping and requires confirmation.

Use `--disconnect-only` to terminate connections **without** dropping anything.

- `--disconnect-only` — terminate all connections to the database; no data is deleted
- `--db, -d TEXT` — target database (skips the database prompt; mainly for `--disconnect-only`)
- `--docker / --no-docker`
- `--db-type, -t`
- `--config, -c PATH`

### `create`

Interactively create a database, or a new schema inside an existing PostgreSQL database. The name is confirmed
before anything is created.

- `--docker / --no-docker`
- `--db-type, -t` — engine; asked when several are available
- `--config, -c PATH`

### Finding what to back up incrementally (`incremental scan`)

`fuelrod-backup incremental scan` (short form `inc scan`; the old `incremental-scan` still works) finds what is big
enough to deserve incremental backups. Candidates are those at or above `INCREMENTAL_MIN_SIZE` (default `400M`, or
`--min-size 2G`):

- **PostgreSQL:** every user schema is sized (tables, materialized views, indexes and TOAST), because increments can
  be limited to chosen schemas.
- **MariaDB and SQL Server:** increments cover the whole database, so each database is sized and judged as a whole
  (MariaDB: data plus indexes; SQL Server: data files).

Each candidate database is then verified. The engine's prerequisites must hold (PostgreSQL `track_counts`, MariaDB
binary logging and `mariadb-binlog`, SQL Server differentials), nothing may block incremental backups, and for
PostgreSQL the big schemas need tables with change counters. Without `--apply` it only reports.

With `--apply` the verified candidates are written to the config file: `INCREMENTAL=true`, the database added to
`INCREMENTAL_DATABASES` (the `PG_` / `MY_` / `MS_` form in a multi-engine file) and, for PostgreSQL, its big schemas
to `INCREMENTAL_DB_SCHEMAS`.
Existing entries are kept, a `.bak` of the file is left, and re-running changes nothing. On a terminal it asks,
for each PostgreSQL database with more than one schema, which schemas increments should track (the big ones are
ticked; tick none to leave the database out), then asks to confirm. With `--yes` (or no terminal) it takes the big
schemas without asking, so it can run unattended. Exit 3 means there were candidates but none could be verified (nothing is written); 4 means the
confirmation was declined. The first backup after applying is a full dump. `init incremental` asks for
`INCREMENTAL_MIN_SIZE`.

### Incremental chains and `PUSH_DELETE_LOCAL`

An increment needs the chain's *state* (`.incremental_state.json`: table counters, binlog position or LSN, the list of
increments), not the base file itself. So with `PUSH_DELETE_LOCAL=true` the chain keeps going after the local files
are deleted, as long as the base reached a destination:

- **State beside the backups:** every push also uploads each database's `.incremental_state.json` next to its dumps.
  A backup with no usable local state (a replaced machine, a wiped folder) adopts the newest one from a push
  destination, provided the base file is still there, and carries on with the chain instead of taking a full dump.
- **Push ledger:** `BASE_DIR/.pushed.json` (local only) records which files reached which destination. Local cleanup
  after a push deletes only files the ledger confirms (same size, every destination), and a chain whose base is
  recorded there counts as live for retention, `purge` and `incremental check`.
- **`chains` in `manifest.json`:** the manifest published to the destination lists each chain's base and files, so
  `pull` fetches exactly the chain (base plus increments) of the newest backup instead of guessing from modification
  times. Older readers ignore the extra field.

Restoring still needs the base and increments on disk: `pull` them first.

### Moving a schema to another database (`move-schema`)

`fuelrod-backup move-schema workflow --from-db fuelrod --to-db n8n --create-db` moves one PostgreSQL schema to another
database on the same server. On a terminal just run `fuelrod-backup move-schema`: it asks for the source database, the
schema (listed with sizes), the target database (or a new one), whether to keep or drop the original afterwards, and
shows the plan for confirmation; anything given on the command line is not asked again. The source is not touched until
the copy is verified:

1. **Checks:** the schema exists, the target has no schema of that name, and nothing the schema needs lives elsewhere:
   a foreign key to a table in another schema, or an extension owned by the schema, stops the move (listed). Foreign
   keys *from* other schemas only block the final drop.
2. **Safety dump:** `BASE_DIR/postgres/<source>/schema-moves/<db>_<schema>_<stamp>.dump` (just that schema).
3. **Restore** into the target (created with `--create-db`; owners and privileges are dropped unless `--keep-owner`).
   A failed restore removes its partial copy and leaves the source alone.
4. **Verify:** every table exists in both places with the same exact row count.
   **Renaming:** `--rename-to public` (or answer the "Schema name in …?" question) restores the schema under its own name
   and then renames it, e.g. `workflow` → `public`. A schema of the final name that already exists in the target is
   replaced only when it is empty (a fresh database's `public`); otherwise the move is refused. Function bodies that spell
   out `workflow.` as text are listed as a warning, since they do not follow the rename; the schema arrives without
   privileges.
   **Extensions** that live in the schema (for example `uuid-ossp`) are created again in the copy before the restore
   (host-mode `pg_restore` only).
5. **Drop (optional):** with `--drop-source`, or by typing the schema name when asked on a terminal. A rolled-back
   `DROP SCHEMA ... CASCADE` first lists what would go with it; if any of that is outside the schema (a view or foreign
   key elsewhere) the source is kept. Without the flag the source is kept, and the command prints how to finish later:
   `move-schema ... --resume --drop-source` verifies the existing copy again and then drops.

`--dry-run` runs the checks and prints the tables and row counts. Exit code 1 on a problem, 4 when declined. It
takes the per-engine run lock, so a backup cannot run at the same time. Afterwards point the application at the new
database (for n8n: `DB_POSTGRESDB_DATABASE` and `DB_POSTGRESDB_SCHEMA`); sequences, views, functions and indexes of
the schema move with it, but roles and extensions the target does not have must be created there first.

### Pruning the PostgreSQL WAL archive

`fuelrod-backup wal-prune` (also run automatically after every PostgreSQL backup when `WAL_PRUNE=true`, the default)
trims the folder your `archive_command` copies WAL segments into. Set it with `WAL_ARCHIVE_DIR` (`init storage` asks);
until a folder is set nothing happens. Segments older than `WAL_KEEP_DAYS` (default 7, `0` = keep everything) are
deleted, following the `pg_archivecleanup` rule: for each timeline everything *before* the oldest segment still wanted
goes, and the newest segment is always kept. Compressed segments (`.gz`, `.lz4`, `.zst`, …) and the `.backup` labels
of removed segments are handled; `.history`, `.partial`, other files and sub-folders are never touched, and it never
touches the server's own `pg_wal`. The folder must be local and separate from `BASE_DIR`. `--dry-run` lists what would
go, `--keep-days N` and `--dir PATH` override the settings, and a pruning problem is only a warning after a backup.
Keep WAL for at least as long as your oldest physical base backup is needed: this tool's `pg_dump` backups do not
use WAL, but point-in-time recovery from a `pg_basebackup` does.

### Not uploading the same files again

`push` / `sync` skip what the destination already has, in two layers:

- **`PUSH_SKIP_UPLOADED`** (default on): files that the local ledger (`.pushed.json`) shows at this destination with
  the same size are left out before rclone starts. Nothing new means rclone isn't started at all.
- **`PUSH_SKIP_EXISTING`** (default on): rclone runs with `--ignore-existing`, so a name the destination already holds
  is never sent again, even when the remote does not keep modification times (the usual cause of full re-uploads;
  rclone's default check compares size *and* date). Dump names contain their timestamp, so a name is one backup.

`push --dry-run` marks every file `new` or `already uploaded`; `push --force` sends everything again (use it after
wiping a destination). A file whose size changed is uploaded again. To see why rclone itself would re-send a file, run
`rclone copy <BASE_DIR> <remote> --dry-run -vv --include "<name>"`: it prints "Sizes differ" or "Modification times differ".

### Switching an engine off (`DISABLED_ENGINES`)

`DISABLED_ENGINES=["mssql"]` (a JSON list of `postgres`, `mariadb`, `mssql`; `init connection` offers a checkbox)
turns an engine off while keeping its `PG_` / `MY_` / `MS_` settings in the file. Multi-engine commands
(`--all-engines`, `doctor`, `incremental check`/`scan`, `backup --dry-run`) skip it and say so. It also stops the
default `DB_TYPE` engine from being picked and removes it from the interactive engine prompt. `--db-type NAME`
still reaches a disabled engine for a one-off run. If every configured engine is disabled the command stops with
exit code 2. Remove the entry to switch the engine back on.

### Previewing a backup (`--dry-run`)

`fuelrod-backup backup --dry-run` covers every configured engine (`--db-type NAME` narrows it to one), lists every
database on each server and says what the next run would do with it, without dumping, deleting or writing anything:

| Plan | Meaning |
|---|---|
| `full` | a full dump, with the reason (incremental off, not on the incremental list, no chain yet, chain full) |
| `increment` | an increment on the current base (PostgreSQL also says how many tables changed) |
| `skip` | an incremental database with no changes since its last backup |
| `excluded` | left out by `BACKUP_EXCLUDE_DATABASES` / `--exclude-db` |
| `not selected` | not in `BACKUP_DATABASES`, or not named with `--db` |

The *Replaces* column names the earlier full backups the replace window (`BACKUP_REPLACE`, `--replace`) would delete
once the new one finishes; files of a live incremental chain are never listed. It honours `--db`, `--exclude-db`,
`--incremental-db`, `--replace` / `--replace-within` and `--json`, and exits 1 only when no engine could be planned.

### Replacing repeated backups

Off by default. With `BACKUP_REPLACE=true`, a new **full** backup replaces the database's earlier full backups (and their
manifests) made less than `BACKUP_REPLACE_WINDOW` before it: `15m` by default, or any of `90s`, `30m`, `2h`, `1d`.
So running `backup` several times within 15 minutes leaves only the last one. The window is sliding (measured from the
new backup, not a fixed clock slot), file names are unchanged, and the old file is deleted only after the new one is
complete, so a failed run never costs you the previous backup. Increments and the files of a live incremental chain are
never replaced.

`backup --replace` turns it on for one run (using the configured window, else 15m), `--replace-within 30m` sets the
window, `--no-replace` turns it off. `init storage` asks for both settings.

### `purge`

Delete local backups under `BASE_DIR`: `--older-than DAYS`, `--keep-last N` (newest N per database kept) or `--all`.
`--older-than` and `--keep-last` combine, so a backup goes only if it is old enough **and** outside the newest N.
Scope it with `--engine` and `--db` (repeatable). **Databases that are backed up incrementally are skipped entirely** —
those with an incremental state file, or covered by `INCREMENTAL` / `INCREMENTAL_DATABASES` for their engine — and the
run says which ones it left alone. `--include-incremental` purges them too; even then a live chain is kept unless `--all`.

It shows what will go and asks for confirmation (default no, exit code 4); `--yes` skips the prompt, which is required
with `--json` or without a terminal, and `--dry-run` only previews. Deleting is permanent and covers backups that were
never synced, so check `list` first. Remote copies are not touched; limit those with `quota` or `sync --days`.
Manifests are removed with their backups, and `manifest.json` is refreshed.

Every run names the folder it is purging. Besides the backups it also removes the leftovers in scope: `manifest_*.txt`
files whose dump is already gone, and empty folders (a database folder with nothing in it, dated n8n folders, an
engine folder once empty). That housekeeping runs even when no backup is due, needs no confirmation and is listed in
`--dry-run`. `--dir PATH` (`-D`, repeatable) purges other backup folders instead of `BASE_DIR`; on a terminal with
`RESTORE_DIRS` set (and no `--dir` or `--yes`) it asks which one of those folders to purge. Folders are never created and
rclone remotes are skipped. With `--json` and several folders the payload has a `locations` list, one entry per folder.

- `--dir, -D PATH` — backup folder to purge (repeatable; default `BASE_DIR`)
- `--include-incremental` — also purge databases that use incremental backups
- `--config, -c PATH`, `--json`

### `remotes`

List the rclone remotes available on this host with their backend type (`s3`, `drive`, `sftp`, …) and which settings
use each one (`REMOTE`, `PUSH_REMOTE`, `PULL_REMOTE`, `S3_REMOTE`). Names come from `rclone listremotes`, falling back
to the rclone config file when the binary is missing. A setting that points at a remote rclone does not know is
flagged `missing`. Secrets are never shown. Supports `--json`.

- `--config, -c PATH`

### `init sync`

Configure the off-site `sync`/`push` remote without running the full `init` wizard: a guided S3 setup (writes the
rclone remote and the `S3_*` keys) or a generic rclone remote spec (`REMOTE`). `init pull` and `init push` choose
the rclone remotes / folders used by `pull` and `push`. All three merge into the existing config file.

- `--output, -o PATH` — config file to update

### `init databases`

Choose, **per engine**, which databases `backup` covers when `--db` is not given. It asks which engines to configure
(PostgreSQL, MariaDB, SQL Server — the ones with backups, credentials or `DB_TYPE`), lists each engine's databases from
its own server and stores the choice as a JSON list in that engine's key: `PG_BACKUP_DATABASES`, `MY_BACKUP_DATABASES`
or `MS_BACKUP_DATABASES`. The plain `BACKUP_DATABASES` is the shorthand for the `DB_TYPE` engine only and is ignored for
other engines; a blank list means every database. `backup --db NAME` (repeatable) still overrides it for one run, the
interactive picker pre-ticks the configured names, and names missing from the server are skipped with a warning.

It then offers a second list, **databases to skip entirely** (`BACKUP_EXCLUDE_DATABASES`, or `PG_` / `MY_` / `MS_`
forms): they are left out whenever `--db` is not given, even when `BACKUP_DATABASES` names them or means "all", and
are hidden in the interactive picker. `backup --db NAME` overrides the configured exclusions for one run; `backup
--exclude-db NAME` (repeatable) skips more databases for one run and also removes a name given with `--db`.

- `--output, -o PATH` — config file to update
- `--db-type, -t` — configure just this engine

### `init incremental`

Configure incremental backups without the full `init` wizard: turn `INCREMENTAL` on or off, set
`INCREMENTAL_KEEP`, then tick, **per engine**, which databases use incremental backups. Each engine's databases are
listed from its own server (typed by hand when it is unreachable) and stored as a JSON list in `PG_` / `MY_` /
`MS_INCREMENTAL_DATABASES` (plain `INCREMENTAL_DATABASES` is the shorthand for the `DB_TYPE` engine). Existing keys are
merged, never rewritten.

For PostgreSQL it then asks, **for each of those databases in turn**, which schemas to track (`INCREMENTAL_DB_SCHEMAS`, a
JSON object such as `{"app":["public"],"crm":["sales"]}`; none ticked = all). A database without an entry uses the
shared `INCREMENTAL_SCHEMAS` list, which `init incremental` replaces with the per-database entries. Only tables in the
ticked schemas are watched for changes, so an increment never contains the others — those are captured by each full backup,
which means a table in an unticked schema can be out of date after restoring base + increments. One run can override the
list with `backup --incremental-schema NAME` (repeatable).

- `--output, -o PATH` — config file to update
- `--db-type, -t` — engine whose databases are listed

### `migrate`

Migrate a MariaDB database to PostgreSQL. Extracts schema from `information_schema`, transforms DDL, migrates data in batches, and validates row counts.

- `--source-db, -s TEXT` — source MariaDB database
- `--target-db, -t TEXT` — target PostgreSQL database
- `--target-schema TEXT` — PostgreSQL schema (default: `public`)
- `--batch-size, -b INT` — rows per INSERT batch (default: `1000`)
- `--parallel, -p INT` — table-level parallelism (default: `4`)
- `--dry-run` — plan only, no writes
- `--no-interactive, -n` — skip wizard
- `--validate / --no-validate` — row-count reconciliation after migration (default: on)
- `--validate-checksums` — also compare MD5 checksums (slower)
- `--fail-fast` — stop on first table failure
- `--unsigned-checks / --no-unsigned-checks` — generate `CHECK (col >= 0)` for `UNSIGNED` columns
- `--enum-as-type / --enum-as-check` — map `ENUM` to `CREATE TYPE` instead of `TEXT + CHECK`
- `--skip-table TEXT` — repeatable; exclude table(s)
- `--only-table TEXT` — repeatable; migrate only these table(s)
- `--report, -r PATH` — write JSON migration report to file
- `--json` — emit the migration report on stdout instead of the summary table
- `--config, -c PATH`

### `n8n-backup`

Hot snapshot of n8n Docker volumes as `.tar.gz` archives. No container downtime required.

- `--no-interactive, -n` — back up all services
- `--service, -s TEXT` — repeatable; restrict to specific service(s)
- `--config, -c PATH`

### `n8n-restore`

Restore an n8n volume from a `.tar.gz` archive.

- `--service, -s TEXT` — service name
- `--file, -f PATH` — path to backup archive
- `--dry-run` — show plan without making changes
- `--verbose, -v` — print detailed step logs
- `--config, -c PATH`

### `quota`

Show how much of a remote quota your backups use, and optionally prune the oldest ones. Usage is the total
size of the files under the remote path, compared with a limit you set (`PUSH_QUOTA=50G`); if the provider
reports its own total/used/free (`rclone about`), that is shown too.

- `--remote, -r TEXT` — destination to measure: an rclone remote or a local folder; repeatable (default `PUSH_REMOTE`, then
  `REMOTE` / `S3_*`). Each destination is checked against the quota separately
- `--quota, -q SIZE` — limit such as `500M`, `50G`, `1T` (default: `PUSH_QUOTA`)
- `--prune` — delete the oldest backups until usage is at `--target` percent of the quota (default 90, or
  `PUSH_QUOTA_TARGET`). A backup's dump and manifest are deleted together
- `--keep INT` — newest backups of each database that are never deleted (default 1, or `PUSH_QUOTA_KEEP`);
  if the quota is too small to fit them, pruning stops and the command reports it instead
- `--dry-run, -n` — with `--prune`, show what would be deleted
- `--json` — machine-readable output
- exits 1 while the remote is over quota (and sends the usual failure notification), so cron or a monitor can alert on it

With `PUSH_QUOTA` set, `sync` / `push` enforces the same limit on every destination after the upload (`sync --quota 50G`
overrides it).

```bash
fuelrod-backup quota -r akilimo-bkp:db-backup -q 50G            # report
fuelrod-backup quota -r akilimo-bkp:db-backup -q 50G --prune -n # preview the prune
fuelrod-backup push -q 50G                                      # upload, then prune to fit
```

### `schedule`

Schedule runs of `backup`, `pull`, `push`, `quota`, `verify` or `doctor` with cron (Linux/macOS) or Windows Task
Scheduler. The installed command uses the short name `fr-bkp` (as an absolute path when it is installed), always with
`--no-interactive --json`, and an absolute config path. Without `--apply` it only prints the crontab line / `schtasks`
command.

**Interactive:** `fr-bkp schedule --interactive` asks which jobs to schedule, which engines, and when — every day at a
time, every N hours or minutes, on certain weekdays, once a month, or a custom cron expression / macro — shows what
each means in words (`every Mon, Fri at 03:30`), offers to start the engines 10 minutes apart, takes extra options
(`--latest 5`), asks about Cronitor monitoring, and installs the entries after a confirmation.

**One entry per database engine, never a combined one.** `backup`, `pull`, `verify` and `doctor` are scheduled once for
every engine in your config (the `PG_*` / `MY_*` / `MS_*` keys, or just `DB_TYPE`), each with its own log file, so the
engines run, fail and can be changed independently. The default start times of a job's entries are 10 minutes apart
(an explicit `--cron` is used for all of them). `push` and `quota` work on the destinations rather than an engine and get
one entry. Each job has its own entry, so a backup, a push and a pull can all be installed and are replaced independently.

- `--interactive, -i` — the guided wizard described above
- `--job, -j NAME` — `backup` (default), `pull`, `push`, `quota`, `verify`, `doctor`
- `--db-type, -t NAME` — schedule only this engine instead of all configured ones
- `--cron EXPR` — a five-field crontab expression or a macro (`@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`,
  `@reboot`). Defaults per job: backup `0 2 * * *`, pull `30 3 * * *`, push `0 4 * * *`, quota `0 5 * * *`, verify
  `30 5 * * *`, doctor `0 6 * * 1`. On Windows every N minutes/hours, daily, weekly, monthly and `@reboot` schedules
  are supported (anything else falls back to daily 02:00 with a note)
- `--cronitor` / `--cronitor-key KEY` — watch the entries with [Cronitor](https://cronitor.io): each entry is wrapped
  in `fr-bkp exec <monitor-key> -- ...`; the automatic keys are `fuelrod-backup-<job>[-<engine>]`
- `--arg, -a TEXT` — repeatable; extra options for the job, e.g. `--arg "--latest 5"` or
  `--arg "--delete-remote --yes"` (a scheduled pull that deletes on the server needs `--yes`, so it is never implied)
- `--log PATH` — where the job appends its output (default: `logs/fuelrod-backup-<job>-<engine>.log` in your config
  folder; a shared `--log` gets the engine name added before its extension)
- `--apply` — install it (an older combined entry of the same job is replaced by the per-engine ones); `--list` shows the
  installed jobs and engines; `--remove` deletes the entries of `--job` (all engines, or just `--db-type`)

```bash
fr-bkp schedule --interactive
fr-bkp schedule --job backup --cron "0 2 * * *" --apply   # postgres at 02:00, mariadb 02:10, ...
fr-bkp schedule --job backup --db-type mariadb --cron "30 1 * * *" --apply
fr-bkp schedule --job pull   --cron "30 3 * * *" --cronitor --apply
fr-bkp schedule --job push   --cron "@daily" --arg "--latest 3" --apply
fr-bkp schedule --list
```

Order matters if they share data: pull the server's backups first, push to the off-site destinations afterwards.

### `exec` (Cronitor)

`fr-bkp exec <monitor-key> -- <command…>` runs an fr-bkp command and reports it to [Cronitor](https://cronitor.io)
through its telemetry API: a `run` ping when it starts, then `complete` or `fail` with the exit code, the run time and a
short message. Cronitor creates the monitor on the first ping of a new key and alerts you about missed or failed runs.
Set `CRONITOR_API_KEY` (and optionally `CRONITOR_URL`) in the config — `init --section monitoring`. Pings are
best-effort: a Cronitor outage never changes the command's own result or exit code, and with no key the command simply
runs unmonitored. `schedule --cronitor` generates these wrapped entries for you.

```bash
fr-bkp exec fuelrod-backup-backup-postgres -- backup --no-interactive --db-type postgres
```

### `pull`

Download backups from an rclone remote into local storage, in parallel. It expects the layout `sync`
uploads, `<remote>/<engine>/<database>/<files>`, and runs one rclone job per engine/database folder,
with `--parallel` jobs at a time. It never deletes anything locally. A file is downloaded only if it is neither in the
local folder (same size) nor in the **pull history** — a small record of what was already pulled, kept in your config
folder (`pull-history.json`). So if `push` (or you) removes the local copy, the next `pull` does not download it again.

- `--remote, -r TEXT` — source rclone remote, e.g. `akilimo-bkp:db-backup`. Point it at the folder that
  contains the `<engine>/` folders: only `postgres`, `mariadb` and `mssql` folders are pulled, and `pull`
  refuses to run on a directory that has none (use `--engine NAME` to override).
- `PULL_REMOTE` (config) — the remote to pull from by default, so a plain `pull` works (cron-friendly). Order:
  `--remote`, then `PULL_REMOTE`, then `REMOTE` / `S3_*`. `PUSH_REMOTE` is the same for `sync` / `push`.
- `init pull` / `init push` — pick one of your configured rclone remotes (`rclone listremotes`), enter the path
  inside it, and optionally test the connection (`init pull` also accepts a local or network folder). They write `PULL_REMOTE` / `PUSH_REMOTE` to your config file,
  and `init` offers to run them at the end.
- `--rclone PATH` / `RCLONE_CMD` (config) — rclone executable to use when it is not on `PATH`, e.g. `D:/tools/rclone.exe`.
- `--dest PATH` — local destination (default: `BASE_DIR`). On a terminal, when `RESTORE_DIRS` lists other local folders
  and `--dest` is not given, `pull` asks which known folder to fill (or "Another folder…"); rclone remotes are not
  offered. After a pull into a folder `restore` does not know yet it offers to add it to `RESTORE_DIRS`, so `restore`
  and `purge` list it from then on. Scripts, `--json` and `--dry-run` are never asked.
- `--engine, -e` / `--db, -d` — repeatable; only pull these engine / database folders
- `--include, -i GLOB` — repeatable; rclone glob to include, e.g. `*.dump.gz`
- `--exclude, -x GLOB` — repeatable; files that are never downloaded. A glob may match the file name (`*_inc.*`,
  `manifest_*.txt`), its path in the database folder, or the full `engine/database/file` path (`postgres/sonar/*` skips a
  whole database). `PULL_EXCLUDE` in config holds a default list, separated by `|`. Excluded files are also never deleted
  on the server by `--delete-remote`
- `--since INT` — only files modified in the last N days
- `--latest N` — only the newest N backups of each database; **the default is 1** (`PULL_LATEST`, 0 = all). A database backed up incrementally is the exception: when its newest backup is an increment, the full base and every increment since it come along, since each is needed to restore. The decision is made from the server's `manifest.json` alone, so nothing is listed or downloaded for the rest
- `--pick` — choose interactively: all databases or some, then the newest 1 / 3 / all backups or individual files, with the total size shown before anything downloads
- `--transfers N` / `--streams N` — files downloaded at once per folder (`PULL_TRANSFERS`, 4) and connections used for each large file (`PULL_STREAMS`, 8); raise them on a fast link, lower them if the server throttles
- `--parallel, -j INT` — folder jobs at the same time (default 4)
- `--transfers INT` / `--checkers INT` — parallelism inside each job (default 4 / 8)
- `--bwlimit TEXT` — bandwidth limit per job, e.g. `10M`
- `--overwrite` — download everything again, replacing local files (ignores the history)
- `--no-manifest` — do not read `manifest.json` from the server; list its folders instead (see **Manifest** below)
- `--ignore-history` — also fetch files that were pulled before but are no longer in the local folder
- `--delete-remote` / `--no-delete-remote` — after pulling, **delete the files on the server** that are verified to be in
  the local folder with the same size (default `PULL_DELETE_REMOTE`, false). Never touches a file whose download failed
  or that is missing locally, and keeps the database folders themselves. Needs `--yes` (or a prompt in a terminal;
  answering No just skips the deletion and the pull carries on, Ctrl-C aborts); `--dry-run` previews it
- `--keep-remote N` — with `--delete-remote`, leave the newest N backups of each database on the server (default
  `PULL_KEEP_REMOTE`, 0)
- `--verify` — with `--delete-remote`, also compare checksums (`rclone check`) before deleting
- `--yes, -y` — confirm deleting server files without asking
- `--verbose, -v` — show every rclone command (credentials masked) and its log live: each file copied, skipped or
  deleted, plus transfer stats every 5 s. `-vv` adds rclone's debug output and, for `pull`, the per-file decision
  (downloaded / already local / pulled before). In `--json` mode the extra output goes to stderr
- `--dry-run, -n` — show what would be downloaded
- `--json` — machine-readable output; exits 1 if any job fails

```bash
fuelrod-backup pull -r s3:acme-backups/prod -j 6
fuelrod-backup pull -r s3:acme-backups/prod -e postgres -d billing --since 7
fuelrod-backup pull -r akilimo-bkp:db-backup --dest D:/db-backup -j 6
```

### `sync`

Upload backup files to any rclone remote, with optional age-based remote pruning. Local files are
deleted only after a successful upload.

- `--remote, -r TEXT` — destination: an rclone remote (`s3:my-bucket/backups`, `b2:bucket`, `sftp:host:/srv/backups`)
  **or a local folder** (`D:/OneDrive/Backups`, a network share, a USB drive). Repeat it to push to several
  destinations at once; `PUSH_REMOTE` holds the default list, separated by `|`:
  `PUSH_REMOTE=akilimo-bkp:backups|D:/OneDrive/Backups`. Every destination receives the same files, local files are
  deleted only after all uploads succeeded, and one failing destination does not stop the others (exit code 1).
  With several destinations the interactive date/schema selection is skipped. A local destination must be outside
  the backup folder
- `--list-remotes` — list the rclone remotes configured on this host and exit
- `--dry-run, -d` — show plan without uploading
- `--days, -n INT` — prune remote files older than N days. Off by default; the old default of 2 days deleted
  freshly uploaded backups that were older than that, so it now only runs when you ask for it (or use a quota)
- `--include, -i GLOB` — repeatable; glob pattern to include
- `--keep-local` / `--delete-local` — keep or delete the local files after a successful upload (default: `PUSH_DELETE_LOCAL`,
  which is `true`). If you also `pull` into the same folder, keep them: deleted files are downloaded again by the next `pull`
  After deleting local files, folders that became empty are removed too (the backup folder itself stays)
- `--latest, -L INT` — upload only the newest N backups of each database, with their manifests (and the full base of
  any selected incremental dump). Default `PUSH_LATEST=1` (the most recent backup of each database); `0` uploads every file. Only the uploaded files are
  deleted locally.
- `PUSH_REMOTE` (config) — destination(s) to upload to by default, `|`-separated. `push` is an alias of `sync`, and
  `init push` sets it interactively: pick rclone remotes or a local folder (for example your OneDrive folder), and
  add as many as you like (`init` offers it too).
- `--rclone PATH` — rclone executable to use
- `--verbose, -v` — show every rclone command (credentials masked) and its log live: each file copied, skipped or
  deleted, plus transfer stats every 5 s. `-vv` adds rclone's debug output and, for `pull`, the per-file decision
  (downloaded / already local / pulled before). In `--json` mode the extra output goes to stderr
- `--json` — machine-readable output
- `--config, -c PATH`

Backends: any remote rclone supports. Provider-specific flags are applied automatically (Google
Drive gets `--drive-use-trash=false` so pruning does not keep a second copy in the trash; S3 gets
`--s3-provider` when `S3_PROVIDER` is set for MinIO/Wasabi/etc.).

```bash
fuelrod-backup sync --list-remotes
fuelrod-backup sync -r s3:acme-backups/prod --keep-local
```
### `sync`

Upload backups to any rclone remote and prune old files there.

Works with every backend rclone supports: Google Drive, S3, S3-compatible
(MinIO, Wasabi), Backblaze B2, SFTP, Azure Blob, WebDAV. Local files are
deleted only after a successful upload.

Speed: by default `push` sends only the newest backup per database (`PUSH_LATEST`, `--latest N`) and, to be gentle on
providers, caps the upload at **2 MB/s** with 10 API calls per second. On a fast link that cap is almost always the
reason a push is slow: set `PUSH_BWLIMIT=0` (or `--bwlimit 0`) for unlimited, or a figure such as `10M`. Also
`PUSH_TRANSFERS` / `--transfers` (files at once, 4), `PUSH_STREAMS` (connections per large file, 4; S3 multipart) and
`PUSH_TPSLIMIT` (keep it low for Google Drive). `init push` asks for all of these.

**Stopping before a provider does.** `PUSH_MAX_TRANSFER=20G` (or `push --max-transfer 20G`, `0` = no cap) ends a push
once that much data has gone up: rclone does not start a file that would not fit, the files that arrived are recorded
as pushed, and the rest go on the next push (exit 0, with a warning). Every push to a remote also passes
`--drive-stop-on-upload-limit`, so Google Drive's daily upload limit ends the push at once (exit 1) instead of
retrying into an account flag; the files that arrived are still recorded and nothing unconfirmed is deleted locally.

**Folders managed by Google Drive for Desktop or OneDrive.** Right after a write they report a rounded-up size (a
9,733-byte manifest shows as 10,240), which rclone reports as `corrupted on transfer: sizes differ`. With
`LOCAL_IGNORE_SIZE=auto` (the default) copies to or from a plain folder skip the size comparison on Windows and macOS,
where those clients exist, and keep it on Linux; set `true` or `false` to force either (a FUSE mount on Linux can need
`true`). rclone still compares hashes where both sides can give one. For a pull from such a folder, mark it "Available
offline" so files are not downloaded from Google on first read.

## Manifest

A **global index of every backup** is kept at the root of the backup folder: `BASE_DIR/manifest.json`. It lists every
file of every engine (`path`, `size`, `mtime`) and a `fingerprint` of that list. Without it, anything that needs to know
"what is there?" has to walk the folders — on a remote (SFTP, S3, Drive) that is one request per folder, even when nothing
changed.

- `backup` rewrites it after each run (also after the retention cleanup), `push` rewrites it after deleting local files
  and **publishes a fresh copy on every destination** after uploading and pruning, and `quota --prune` and
  `pull --delete-remote` refresh the one they changed.
- After a pull, the local `manifest.json` is rebuilt from the whole local tree, so files that were already there stay
  listed and the server's copy is never copied over it (`MANIFEST=false` turns this off, `--dry-run` writes nothing).
- `pull` reads that one file with a single request. It builds its jobs and file lists from it **without listing any
  folder**, and if the fingerprint is the same as at the end of the last complete, unfiltered pull it stops right there:
  `NOTHING NEW — no folders were listed`.
- A stale or damaged manifest is never trusted blindly: it must parse and match its own fingerprint, a failed download
  makes `pull` list that folder for real and retry, and `pull --no-manifest` always lists.
- Set `MANIFEST=false` to stop writing it. Hidden files (locks, incremental state) and the manifest itself are not listed.

## Notifications

Set `NOTIFY_ON` to `success`, `failure` or `all`, plus at least one destination:

```bash
NOTIFY_ON=failure
NOTIFY_URL=https://hooks.example.com/fuelrod
NOTIFY_HOOK_FAILURE=/usr/local/bin/backup-alert {status} {command} --summary "{summary}"
```

- The webhook receives one JSON POST (`command`, `status`, `summary`, `exit_code`, `engine`, `base_dir`).
  Only `http`/`https` are accepted.
- Hooks are command templates; `{status}`, `{command}`, `{exit_code}`, `{summary}` and scalar payload
  keys are substituted, and `FUELROD_STATUS` / `FUELROD_COMMAND` / `FUELROD_EXIT_CODE` are exported.
- Notification delivery is best-effort: a failed webhook or hook prints a warning and never changes
  the exit code of the run that triggered it.
- Wired into `backup`, `restore`, `verify` and `doctor`.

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

### Checking for missing backups (`verify --missing`)

`verify` proves the files that exist are intact; `verify --missing` looks for what is **absent**. It asks the
server which databases the backup should cover (`BACKUP_DATABASES` / `BACKUP_EXCLUDE_DATABASES`, or `--db`) and
reports, per database:

- **no backup** — no folder or no dump files (fails);
- **stale** — the newest backup is older than `--max-age` (default `2d`, `0` = never; warns);
- **empty file** — a 0-byte dump (fails);
- **manifest** — a dump without its `manifest_<stamp>.txt` (warns);
- **chain base / increment** — an incremental chain whose base or listed increments are not on disk. This fails,
  or only warns when `PUSH_DELETE_LOCAL` is on, since the files may live on the destination now (`pull` them);
- **chain state** — incremental is on for a database that never started a chain (warns).

Exit code `3` when anything is missing, `0` otherwise (warnings do not fail). If the server cannot be reached
it says so and checks the folders that exist. `--json` adds a `findings` list. Run it after a schedule to catch a
database that silently stopped being backed up.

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
