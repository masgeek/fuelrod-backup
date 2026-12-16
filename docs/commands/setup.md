# Setup and health checks

Create and maintain the config, test the connection, and check the install.

Part of the [fuelrod-backup docs](../../README.md#documentation).

## `init`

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

### Focused `init` commands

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

## `test`

Validate the connection and print the resolved config, **for every configured engine** (`PG_*` / `MY_*` / `MS_*`
keys, or just `DB_TYPE`). Use `--db-type` to test one. Exits 1 if any connection fails; with `--json` and several
engines the output is `{"engines": [...]}`.

- `--docker / --no-docker`
- `--db-type, -t` — `postgres | mariadb | mssql`
- `--config, -c PATH`

## `doctor`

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

## Switching an engine off (`DISABLED_ENGINES`)

`DISABLED_ENGINES=["mssql"]` (a JSON list of `postgres`, `mariadb`, `mssql`; `init connection` offers a checkbox)
turns an engine off while keeping its `PG_` / `MY_` / `MS_` settings in the file. Multi-engine commands
(`--all-engines`, `doctor`, `incremental check`/`scan`, `backup --dry-run`) skip it and say so. It also stops the
default `DB_TYPE` engine from being picked and removes it from the interactive engine prompt. `--db-type NAME`
still reaches a disabled engine for a one-off run. If every configured engine is disabled the command stops with
exit code 2. Remove the entry to switch the engine back on.
