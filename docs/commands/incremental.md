# Incremental backups

Chains of small backups between full dumps, and how to choose databases for them.

Part of the [fuelrod-backup docs](../../README.md#documentation).

## `incremental check`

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

## Incremental backups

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
- **Weekly full dump (`INCREMENTAL_FULL_DAY`).** Set a weekday (`sunday`) and the first backup on or after it is a
  full dump; every other day is an increment. A missed day only delays the full dump to the next run, and
  `INCREMENTAL_KEEP` is then ignored. `none` (the default) keeps the length rule above. A database with no changes
  still skips, so an idle week starts no new chain.
- **Several chains (`INCREMENTAL_KEEP_CHAINS`).** The default of `1` deletes the previous chain's increments when a
  new full dump lands. With `2`–`4` the newest N chains (a full dump plus its increments) stay restorable and
  `KEEP_DAYS` / `KEEP_LAST` / `RETENTION` / `purge` leave them alone; the chain beyond N is deleted whole, with its
  manifest, even if it was never pushed. Restoring an older full dump applies only the increments taken before the
  next full dump. A weekly full dump with `INCREMENTAL_KEEP_CHAINS=4` keeps about four weeks.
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

## Finding what to back up incrementally (`incremental scan`)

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

## Incremental chains and `PUSH_DELETE_LOCAL`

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

## `init databases`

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

## `init incremental`

Configure incremental backups without the full `init` wizard: turn `INCREMENTAL` on or off, set
`INCREMENTAL_KEEP`, `INCREMENTAL_FULL_DAY` and `INCREMENTAL_KEEP_CHAINS`, then tick, **per engine**, which databases use incremental backups. Each engine's databases are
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
