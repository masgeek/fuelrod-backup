# Changelog

All notable changes to this project are documented in this file.

## [Unreleased]

_No notable changes._

## [7.0.0] - 2026-12-16

### ⚠️ BREAKING CHANGES

- **move-schema:** add support for renaming schemas during move — Existing calls without a schema will fail due to type change.; Existing calls to move_schema_cmd without new_name will not behave as before if they relied on the previous behavior.
- **incremental:** add applied and tracked schemas to incremental scan output — existing CLI users need to adapt to new command for schema movement
- **incremental:** add incremental backup status to CLI output — Existing calls to as_dict will not return the same structure, breaking compatibility.
- **cli:** add alias for backup command and default behavior — Running 'fr-bkp' without a command now defaults to 'backup', changing previous behavior.
- **backup:** implement dry-run option for backup command — Existing calls to _replace_recent will fail as the function no longer exists
- **incremental:** implement incremental database scanning functionality — existing scripts relying on BACKUP_DATABASES will not function as before
- **backup:** add support for excluding databases from backups — Existing scripts using the CLI without this option will not exclude databases as intended.; Existing configurations relying on incremental_schemas will not function as expected.
- **incremental:** implement incremental backup support for MariaDB and PostgreSQL — changes to MYSQL_BINLOG_CMD affect existing configurations
- configure dynamic versioning for package builds — existing version retrieval methods may fail as version is now derived dynamically; existing build processes relying on the previous backend may break
- **purge:** add purge command for selective local backup deletion — existing CLI users will not recognize 'purge' command and its options
- **remotes:** add remotes command to list rclone remotes and usage — existing CLI users need to learn new command for listing remotes

### ✨ Features

- **move-schema:** add support for renaming schemas during move (e36bc6d, a29b8fb)
- **move-schema:** implement move schema functionality for PostgreSQL (7f2caa0, e84fa43)
- **incremental:** add applied and tracked schemas to incremental scan output (dede966, 930ff28)
- **incremental:** add incremental backup status to CLI output (cdc05cd, f895a97)
- **cli:** add alias for backup command and default behavior (0d3fc70, 9624415)
- **postgres:** prune the WAL archive after backups (8b40d8a, f078519)
- **backup:** implement dry-run option for backup command (40d4829, 62ad26f)
- **incremental:**
  - add support for disabling database engines in configuration (e33e132, 9069f47)
  - add incremental-check to validate database readiness (037601a)
  - add incremental-check to validate database readiness (9fa1b99)
- **incremental:** implement incremental database scanning functionality (b839d7c, 9f40fa1)
- **incremental:**
  - implement incremental backup features and configurations (cc5206b, f5caa05)
  - implement incremental backup state checks and management (61517c8)
  - implement incremental backup state checks and management (935367a)
- **backup:** add support for excluding databases from backups (85a7c25, f213beb)
- faster PostgreSQL backups, selective pull, configurable push speed (9495a38, a77ae0f)
- **incremental:** implement incremental backup support for MariaDB and PostgreSQL (07cf4f3, cd03e6a)
- **restore:**
  - restore from rclone/S3 backup roots, picked in init restore (a910f04, d8573cf)
  - restore from several backup roots, defined with init restore (33054a5)
  - restore from several backup roots, defined with init restore (7ebad42)
- **cli:** add fbkp, bk/rs/ls aliases and python -m fuelrod_backup (0d00a1c, 7b08c1e)
- **init:** add a focused init command for every feature area (a668079, 356a097)
- **push:** upload only the most recent backup per database by default (d15723e, c5e0860)
- **purge:** add purge command for selective local backup deletion (2ee9d63, 10028ad)
- **remotes:** add remotes command to list rclone remotes and usage (9fcac3e, d277038)

### 🐛 Bug fixes

- **move-schema:** stop refusing every source drop (81ee7a5, 4a1416a)
- **push:** stop re-uploading files the destination already has (8b45176, 9083609)

### ♻️ Refactoring

- output.fail_step replaces the repeated progress-bar failure then die pattern (#77) (e797b4f)
- **restore:**
  - RestorePlan and plan/execute split of the restore flows (#69) (ed2002d, 15443d8)
  - RestoreOptions replaces the 14-keyword restore signatures (#68) (30f736f)
  - RestoreOptions replaces the 14-keyword restore signatures (#68) (e9a185a)
- split run_migrate_wizard and _init_multi_engine (#73) (3a651de, 4ada96e)
- **migrate:** split migrate_database into plan, schema, data, post-data and validate steps (#72) (bcff28c, fe4f307)
- **backup:**
  - split _run_backup and run_parallel_backup (#71) (2c165a1, 04e3581)
  - split _backup_one into chain planning, dump, finalise and state steps (79d3fe5)
  - split _backup_one into chain planning, dump, finalise and state steps (9176a5a)
- SyncOptions and PullOptions replace 20-keyword signatures (#67) (3dc80aa, d2bcce9)
- one shared die() in output.py instead of eight copies (#66) (ae1a847, 67e0873)
- share human_file_size via fileutil and drop unused remote_exists (92733e7, d5d4ea8)
- **init:** split _init_single_engine into prompts, summary and file builder (48af6cf, 564cef0)
- **incremental:** split incremental_scan_cmd into scan, plan, write and report steps (8b76bc1, 075b456)
- **move-schema:** extract the prompts and the result report from move_schema_cmd (5985442, 2f15c43)
- **pull:** split run_pull into source resolution, job planning, execution and reporting (00297e4, f06192c)
- **storage:** split _sync_one into plan and execute helpers (fb72da0, 9c428fa)
- **cli:**
  - move focused init commands, slim cli.py to registration, document modules (8b6c7e8, 9f4da29)
  - move the init wizard to commands/init_config (24e4275)
  - move migrate and shared init prompts to commands/ (0fc9faa)
  - move pull, sync and move-schema to commands/transfer and commands/move_schema (959dc0d)
  - move incremental check and scan to commands/incremental (088b935)
  - move config-file writers to commands/config_files (ea945f0)
  - move schedule command to commands/schedule (d4c88fa)
  - move purge, drop, create, exec, n8n, quota and wal-prune to commands/maintenance (d9c4014)
  - move list, remotes, doctor, verify and test to commands/status (12a2ca5)
  - move backup and restore commands to commands/backup_restore (e2f1490)
  - extract shared command helpers into commands/common (aa03d0c)
  - move the init wizard to commands/init_config (b770fee)
  - move migrate and shared init prompts to commands/ (da6544d)
  - move pull, sync and move-schema to commands/transfer and commands/move_schema (17fa876)
  - move incremental check and scan to commands/incremental (f819675)
  - move config-file writers to commands/config_files (8f82882)
  - move schedule command to commands/schedule (324b026)
  - move purge, drop, create, exec, n8n, quota and wal-prune to commands/maintenance (eadfe4c)
  - move list, remotes, doctor, verify and test to commands/status (95b7ca0)
  - move backup and restore commands to commands/backup_restore (8efa677)
  - extract shared command helpers into commands/common (ca75a5c)

### 📝 Documentation

- update README with move-schema command details (2956ec6, 9d7fbcd)
- **move-schema:** document the command and module (3fdcd05, f15d26b)
- update README with backup command alias information (14c4fe7, bb9b22b)
- update documentation for new engine disabling feature (88bf5d0, 243e611)
- update documentation for incremental backup features (0b6bd9f, 04ad380, a7c95c0, d7c4eec, 0d2187a, 55a5575)
- update documentation for dynamic versioning (07eeb42, 4d7f89b)
- update documentation for new purge command (fd77484, d84fd30)
- update documentation for remotes command and architecture (ba4266d, fc3134c)

### 🛠️ Build

- update dependencies for compatibility (f373b75, 08b2490)
- configure dynamic versioning for package builds (5adb17d, 9d45b2a)

## [6.2.0] - 2026-12-15

### ✨ Features

- **backup:** incremental backups for all engines, per-database selection, KEEP_LAST (914e36d)

### 🗑️ Removed

- **workflows:** remove PR to develop workflow (9f1350c)

### 📝 Documentation

- update documentation for CI workflow changes (e358400)

## [6.1.0] - 2026-12-15

### ✨ Features

- **monitoring:** add Cronitor monitoring support for scheduled jobs (f16d03b)

### 📝 Documentation

- **agents:** update AGENTS.md with new testing and integration details (40a1023)

## [6.0.0] - 2026-11-24

### ⚠️ BREAKING CHANGES

- **push,pull:** wire pull, multi-destination push, quota, manifest, scheduling and init settings into the CLI — sync/push now uploads only the latest 3 backups of each database by default; sync/push no longer prunes remote files older than 2 days after every upload. That; with --latest (the default) --since/--until filter what is uploaded, and

### ✨ Features

- **push,pull:** wire pull, multi-destination push, quota, manifest, scheduling and init settings into the CLI (4059b68)
- add quota, pull, pull history, manifest and settings modules (cc3b795)

### 🐛 Bug fixes

- **test:** make the suite hermetic (no real rclone) and drop password-looking literals (04205b6)

### 📝 Documentation

- bring README and docs/ up to date and keep them in sync with the code (e7ed02b)

## [5.0.0] - 2026-11-24

### ⚠️ BREAKING CHANGES

- **cli:** list command, all-engine test/doctor, human-readable sizes — with more than one configured engine, 'test --json' and
- **storage:** generalize off-site sync to any rclone remote — `gdrive-sync` command removed in favor of `sync`

### ✨ Features

- add click package dependency and update poetry.lock (9a5d184)
- **cli:** list command, all-engine test/doctor, human-readable sizes (7dc2fcd)
- add restore-test drill, schedule generator and ops tests (5b6400f)
- run locks, GFS retention, lifecycle hooks, size-drop warning, restore guardrails (a2f14b0)
- **cli:** prompt for database engine in interactive restore/backup/drop/create/test (09babeb)
- **storage:** generalize off-site sync to any rclone remote (20db0db)
- **json:** add --json to migrate and route fatal errors to stderr (0205541)
- **json:** emit structured payloads for create and the n8n commands (9df4880)
- **sync:** generalize gdrive-sync to any rclone backend (31763d7)
- add notifications, command hooks and an exit-code contract (df2067a)
- add encryption at rest for backup artifacts (219a732)
- add incremental PostgreSQL backup strategy (185ab63)
- add --json machine-readable output for automation (27ea2e9)
- **doctor:** add pre-flight diagnostics command (f7d226e)
- **verify:** add offline backup integrity verification (5e33093)
- **restore:** add non-interactive restore mode (8db4a9a)
- **drop:** add disconnect-only option to terminate sessions without dropping (13f3b4f)

### 🐛 Bug fixes

- **deps:** update python dependencies (51dbd1f, c18400c)
- **tests:** catch typer.Exit — typer 0.26 vendors click as typer._click (4983104)
- **restore:** use BASE_DIR/<engine> directly instead of requiring a project level (ce915df)
- **cli:** restore missing _update_config_keys definition used by sync-init (12b5907)
- **security:** use minimal subprocess env and keep DB passwords out of docker argv (1fb2fe3)

### 📝 Documentation

- make CLAUDE.md reference AGENTS.md only (0931365)
- **agents:** cover the new modules, JSON mode and exit-code contract (228041e)

## [4.2.0] - 2026-07-10

### ✨ Features

- add `create` command and improve drop workflow with table counts (fbb5464)
- **restore:**
  - add `_execute_pg_restore_v2` for improved parallel restore and Docker support (db3b9f8)
  - update interactive restore wizard with engine-specific options and navigation flow (a4d22d2)
- **cli:** add package metadata and version check for interactive tooling (f5e666e)

### 🐛 Bug fixes

- init command defaults to home directory for config output (498f52e)
- use %USERPROFILE% for home directory on Windows (9b9bfb0)
- search user home directory for .backup on all operating systems (ea77876)
- validate service name in n8n restore and backup paths (VUL-07) (a3c57fd)
- add path bounds checks and skip symlinks in restore wizard (VUL-06) (5b4b66e)
- add missing _validate_identifier in MariaDB backup_db/restore_db (VUL-05) (7fc4cad)
- sanitize dump file stem in pg_restore container path (VUL-03) (1da9234, b6762ce, 86b2cbe)
- validate database name before filesystem path construction (VUL-01) (2737d3e)

### ♻️ Refactoring

- store config in platform-standard app directory (0a7b81a)
- centralize user_home_dir() into config.py (11ca023)
- **poetry:** update dependencies to latest versions (ebb8be1)

## [4.1.1] - 2026-05-21

### Other changes

- Next release (#34) (4f435c6)

## [4.1.0] - 2026-05-21

### ✨ Features

- **restore:** update interactive restore wizard with engine-specific options and navigation flow (#33) (a6f0088)

## [4.0.1] - 2026-05-21

### ♻️ Refactoring

- **restore:** restructure directory selection and improve validation steps (0748479)

## [4.0.0] - 2026-05-06

### ⚠️ BREAKING CHANGES

- add home directory to config search path on Linux — On Linux systems, config auto-discovery now checks ~/. before the current working directory. Configs in home take precedence over local (cwd/project) configs. To migrate: remove home config if using local configs, or use --config to specify path explicitly.

### ✨ Features

- add home directory to config search path on Linux (4f97aa5)

### 🐛 Bug fixes

- **deps:** update dependency rich to v15 (67ba108)
- **deps:** update python dependencies (fa62ed8)

### 📝 Documentation

- split FEATURE_CHECKLIST into shipped and planned sections (8b44e63)
- restructure CONFIGURATION.md with tables and multi-engine guide (58bdb76)
- rewrite ARCHITECTURE.md with migration, drop, and n8n flows (7112e9f)
- expand README and CLAUDE.md with shipped features and CLI reference (aa375ae)

## [3.0.0] - 2026-05-05

### ⚠️ BREAKING CHANGES

- refactor!(migrate): change skipped rows file extension from .jsonl to .json — The skipped rows log file now uses .json extension instead of .jsonl.
- refactor!(migrate): change BIT type mapping from BIT(n) to BOOLEAN — BIT columns in MariaDB now map to BOOLEAN in PostgreSQL instead of BIT(n).

### ✨ Features

- **migrate:**
  - add BIT(n) type mapping for n > 1 in MariaDB to PostgreSQL migration (09adf31)
  - add MariaDB to PostgreSQL migration core modules (dc6a869)
- **backup:**
  - add progress bars to backup and restore operations (441d5ab)
  - add parallel multi-engine backup support with progress and summary (a024b6b)
- add interactive drop command for databases and schemas (56bc2b0)
- **cli:** add migrate command and update MariaDB adapter with _query_rows helper (d70622a)
- **config:**
  - add multi-engine configuration support with prefixed keys and CLI override (8e3dccb)
  - enhance .backup.example with multi-engine support and detailed configurations (4ea2c1c)
- **cli:** add multi-engine support for backup and restore operations (8aab46c)

### 🐛 Bug fixes

- **migrate:** correct zerofill detection and foreign key regex in transformer (994ed50)

### ♻️ Refactoring

- **migrate:** fix indentation and add Column import in runner (af84e43)

### 📝 Documentation

- **migrate:** add comprehensive MariaDB to PostgreSQL migration guide (996c0d0)

### Other changes

- refactor!(migrate): change skipped rows file extension from .jsonl to .json (7d4bf32)
- refactor!(migrate): change BIT type mapping from BIT(n) to BOOLEAN (61d9505)

## [2.3.0] - 2026-03-30

### ✨ Features

- **config:** update renovate.json schema and labels (38ea926)
- **workflows:**
  - update PR auto-approve workflow to fetch PR number from workflow run context (f378788)
  - remove unused workflow and update PR checks to use a single GitHub App token (fb01790)
  - unify PR checks and auto-approve logic (565cff3)
- **workflows:** automate approval and request changes for PRs (c2e6f36)
- **pyproject:** add new classifiers for information technology audience (24294c9)
- **config:** update development status and environment classifiers (99369be)

### 🐛 Bug fixes

- **workflows:** expand event checks to include push events (63f8a6d)
- **pr-checks:** simplify PR lookup and create review logic (8b090cf)
- **workflows:** update GitHub script to use new API (fa3c50c)

### ♻️ Refactoring

- **workflows:** add branch filter to approval checks (ec9f486, f6643b1)
- **workflows:**
  - enable diff generation for PR workflow (ae3fc0f)
  - update GitHub Actions workflow for PR checks (ed6f21e)
- **workflows:** update PR checks to trigger build (522ca73)

## [2.2.0] - 2026-03-30

### ✨ Features

- **restore:** add schema remapping with full object migration (18fcd21)

### 🐛 Bug fixes

- **console:** simplify done message (d49cca1)
- **restore:** anchor owner/name to parts[-1]/-[2] in TOC parser (2517fbd)

### ♻️ Refactoring

- **workflows:** update auto-approve PR conditions (0d3cf0b)
- **workflows:** add conditional approval for PRs based on previous workflow run type (86207f1)

## [2.1.3] - 2026-03-30

### 🐛 Bug fixes

- **release:** stage pyproject.toml after stash pop, not before (d9ae518)

## [2.1.2] - 2026-03-30

_No notable changes._

## [2.1.1] - 2026-03-30

### 🐛 Bug fixes

- **.idea/vcs.xml:** remove unnecessary VCS mapping (7b44cd2)

## [2.1.0] - 2026-03-29

### ✨ Features

- **poetry:** add ruff package to dependencies (d13b455)
- **pyproject:** update minimum supported python version (22d2cae)

### 🐛 Bug fixes

- **.idea:** update jdk names in backup project settings (6ca28d9)
- **ci:** standardize dependency locking in workflow scripts (cf84893)

### ♻️ Refactoring

- **ci:** simplify workflow configuration (d6ec910)

### Other changes

- Add renovate.json (d3d24b8)

## [2.0.0] - 2026-03-30

### ⚠️ BREAKING CHANGES

- **config:** require engine-agnostic DB connection keys — removed support for PG_USERNAME, PG_PASSWORD, PG_HOST, and PG_PORT. Use DB_USERNAME, DB_PASSWORD, DB_HOST, and DB_PORT instead.

### ✨ Features

- **project:** update version to 2.0.0 (ae7adb7)
- **dependencies:** update poetry.lock to include rclone-python package (098fa19)
- **config:** remove backup configuration file (d83ec02)
- **backups:** implement feature plan and checklist for fuelrod-backup operations tool (1189ad9)
- **config:** require engine-agnostic DB connection keys (eb6ad52)
- **gdrive:** add Google Drive sync command (replaces gbk.sh) (a6654b1)
- **n8n:** add n8n Docker volume backup and restore (9cbfc43)

### 🐛 Bug fixes

- **minor:** check alpine image cache before n8n backup; close mariadb params item (252f1a7)
- **security:** address SQL injection, env leakage, path traversal, and file permissions (bd43b9b)
- **bugs:** fix 5 logic bugs identified in code review (37396c5)
- **security:** replace insecure mktemp usage (7b6b5b3)
- **cli:** honor config defaults and sync docs (15e975f)

### ♻️ Refactoring

- **gdrive:** use rclone-python library instead of subprocess (148ee8d)
