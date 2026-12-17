# Schemas, migration and n8n

Move a schema, migrate MariaDB to PostgreSQL, and back up n8n.

Part of the [fuelrod-backup docs](../../README.md#documentation).

## Moving a schema to another database (`move-schema`)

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

## `migrate`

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

## `n8n-backup`

Hot snapshot of n8n Docker volumes as `.tar.gz` archives. No container downtime required.

- `--no-interactive, -n` — back up all services
- `--service, -s TEXT` — repeatable; restrict to specific service(s)
- `--config, -c PATH`

## `n8n-restore`

Restore an n8n volume from a `.tar.gz` archive.

- `--service, -s TEXT` — service name
- `--file, -f PATH` — path to backup archive
- `--dry-run` — show plan without making changes
- `--verbose, -v` — print detailed step logs
- `--config, -c PATH`
