# Backup, restore and housekeeping

Run backups, restore them, and keep the folder tidy.

Part of the [fuelrod-backup docs](../../README.md#documentation).

## `backup`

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

## `list`

List the backups under `BASE_DIR` per engine and database with size, age and flags (encrypted, gzip, incremental).

- `--engine, -e TEXT` / `--db, -d TEXT` — restrict to one engine / database folder
- `--json` — machine-readable output
- `--config, -c PATH`

## `restore`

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

## Making PostgreSQL backups faster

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

## Encryption at rest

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

## `drop`

Interactive database or schema drop. Terminates active connections before dropping and requires confirmation.

Use `--disconnect-only` to terminate connections **without** dropping anything.

- `--disconnect-only` — terminate all connections to the database; no data is deleted
- `--db, -d TEXT` — target database (skips the database prompt; mainly for `--disconnect-only`)
- `--docker / --no-docker`
- `--db-type, -t`
- `--config, -c PATH`

## `create`

Interactively create a database, or a new schema inside an existing PostgreSQL database. The name is confirmed
before anything is created.

- `--docker / --no-docker`
- `--db-type, -t` — engine; asked when several are available
- `--config, -c PATH`

## Pruning the PostgreSQL WAL archive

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

## Previewing a backup (`--dry-run`)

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

## Replacing repeated backups

Off by default. With `BACKUP_REPLACE=true`, a new **full** backup replaces the database's earlier full backups (and their
manifests) made less than `BACKUP_REPLACE_WINDOW` before it: `15m` by default, or any of `90s`, `30m`, `2h`, `1d`.
So running `backup` several times within 15 minutes leaves only the last one. The window is sliding (measured from the
new backup, not a fixed clock slot), file names are unchanged, and the old file is deleted only after the new one is
complete, so a failed run never costs you the previous backup. Increments and the files of a live incremental chain are
never replaced.

`backup --replace` turns it on for one run (using the configured window, else 15m), `--replace-within 30m` sets the
window, `--no-replace` turns it off. `init storage` asks for both settings.

## `purge`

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
