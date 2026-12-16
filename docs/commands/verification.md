# Verification

Check that backups are intact and that nothing is missing.

Part of the [fuelrod-backup docs](../../README.md#documentation).

## `verify`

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

## Checking for missing backups (`verify --missing`)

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
