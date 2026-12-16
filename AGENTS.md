# AGENTS.md

Python 3.13+ (CI covers 3.13–3.15), Poetry-managed CLI (`fuelrod-backup`, short aliases `fr-bkp`, `fbkp`).

## Commands

```bash
poetry install                                   # virtualenv lives in ./.venv (poetry.toml)
poetry run ruff check .                          # CI gate — must pass before tests
poetry run pytest -q                             # ~725 unit tests, ~25 s, no DB/docker/network
poetry run pytest tests/test_migrate_types.py -q # single file
poetry run pytest -k toc -q                      # single test
poetry run pytest tests/integration -v           # 8 tests; needs IT_* env + client binaries
poetry run fuelrod-backup --help                 # CI smoke-tests the entry point
poetry build
```

No formatter/typechecker — ruff only (120-char lines, py313 target, bandit `S` rules on). CI
(`.github/workflows/ci.yml`) runs lint on 3.15, unit tests on 3.13/3.14/3.15, then a separate
`integration` job with Postgres 18 + MariaDB 13 service containers and `postgresql-client` /
`mariadb-client` installed.

Integration tests skip unless `IT_PG_HOST` / `IT_MY_HOST` (plus matching `_PORT`, `_USER`,
`_PASSWORD`) are set — see `tests/integration/conftest.py`. Plain `pytest` therefore stays hermetic.

## Architecture (non-obvious bits)

- `fuelrod_backup/cli.py` is the only Typer app. Commands are thin: load config, then call a module
  (`backup.py`, `restore.py`, `drop.py`, `create.py`, `pull.py`, `n8n_*.py`, `migrate/__init__.py::run_migrate`, …).
- `adapters/` implements `DbAdapter` (`adapters/base.py`) and is selected by
  `adapters/__init__.py::get_adapter(cfg)`. **Add engine capabilities as capability flags
  (`supports_schemas`, `supports_roles`, `supports_toc`, `supports_schema_drop`, `supports_schema_create`,
  `supports_incremental`, `dump_extension`), never `if db_type == ...` branches** — wizards read the flags.
- `runner.py::PgRunner`: psycopg3 for every query/admin op; subprocess only for `pg_dump` / `pg_restore` /
  `docker cp`. `psql` is not used.
- `migrate/` is a self-contained MariaDB→PostgreSQL pipeline (types → transform → schema → data → validate →
  report); `run_migrate()` is the public entry.
- `verify.py` / `doctor.py` / `crypto.py` / `storage.py` / `notify.py` / `output.py` are cross-cutting: verify +
  doctor gate automation, crypto encrypts at rest, storage syncs off-site, notify owns the exit-code contract,
  output owns `--json`.
- `--json` works because module consoles are built with `register(Console())` (`output.py`), which lets
  `enable_json()` null them. Log outside the payload to **stderr**; fatal errors must go through
  `output.error()` / `cli._fail()`, since a nulled console silently swallows prints.
- `manifest.py` keeps `BASE_DIR/manifest.json` (path/size/mtime + fingerprint). Any tree change (backup,
  cleanup, push cleanup, quota prune, pull `--delete-remote`) must refresh it; `pull` trusts it and falls back
  to listing when missing/invalid/stale.
- Off-site sync shells out to the `rclone` **binary** (`storage.py`), not the `rclone-python` package (installs
  as `rclone_python`, builds shell strings).
- `docs/ARCHITECTURE.md` has the full module/workflow map — read it before changing a flow.

## Hard rules

- **Never inherit the parent environment in subprocesses.** Pass an explicit minimal `env=`
  (`PgRunner._host_env()`, `procenv.minimal_env()`, or a local dict). Credential-leakage guard, not style.
- **Validate identifiers before building paths or SQL.** `_validate_identifier` (per adapter),
  `_validate_path_component` (`backup.py`), `_validate_resolved_path` (`restore.py`) close past
  path-traversal/injection bugs (VUL-01..07). Route new user-supplied db/service/file names through them.
- Ruff `S` rules are on; `S603`/`S607` are globally ignored. Other S-rules need a per-line
  `# noqa: Sxxx — <reason>`; `S608` in `migrate/` must stay justified inline.

## Config

- Three-layer merge: defaults → file → env vars (env wins).
- Auto-discovery (`config.py::_find_config_file`) checks the user config dir first
  (`%APPDATA%\fuelrod-backup` on Windows, `$XDG_CONFIG_HOME/fuelrod-backup` else `~/.config/fuelrod-backup`),
  then `~`, cwd, package dir, repo root — each for `.backup`, `.env`, `.env-backup`. `init` writes to
  `user_config_dir()`.
- Single-engine mode reads engine-agnostic `DB_*` only. `PG_*` / `MY_*` / `MS_*` are multi-engine keys
  (`--all-engines`, `load_all_configs()`). Legacy `PG_USERNAME` etc. are ignored in single-engine mode.
- Every key `config.py` reads needs a `settings.SETTINGS` entry and a line in `.backup.example`;
  `tests/test_settings_wizard.py` fails otherwise.
- Config writers merge, never rewrite: `cli._write_config` / `_update_config_keys` touch only wizard-managed
  keys, keep every other line, and leave a `.bak`.
- `.backup` is gitignored and auto-discovered, so a developer config can alter manual smoke runs — pass
  `--config PATH` to pin one.
- Exit codes are a contract (`notify.py`): 0 ok, 1 operational failure, 2 usage, 3 verify failed,
  4 **operator abort**. `sys.exit(0)` on a declined confirmation is a bug.

## Tests

- Use the `clean_env` / `no_config_console` fixtures from `tests/conftest.py` in config tests so the
  developer's env vars cannot leak into assertions.
- An autouse fixture (`_no_real_rclone`) makes any real `rclone` invocation raise. Fake it with
  `patch_rclone(monkeypatch, fake)` from `tests/conftest.py`; it patches `_run_rclone` in `storage`,
  `manifest` and `quota`.

## Docs tests gate changes

- New command → add `fuelrod-backup <name>` to the README CLI list (a test reads it), and document its options in the
  matching topic page under `docs/commands/` (the README only keeps the list and a topic index).
- New module in `fuelrod_backup/` → add it to the module table in `docs/ARCHITECTURE.md`.
- Config key changes → update `settings.SETTINGS`, `.backup.example`, then regenerate the settings table in
  `docs/CONFIGURATION.md` with `python -m fuelrod_backup.settings`.

## Git / workflow

- `develop` is the integration branch, `main` is release. PRs target `main`/`develop`.
- `build` is the last stage of `CI` (the standalone build workflow was folded in); `release-pr` opens the develop→main PR via `workflow_run` after a green `CI` on `develop`; all jobs share `.github/actions/setup-poetry`; `release` runs when a PR is
  merged into `main` (and on manual dispatch).
- The package version is derived from Git tags by `poetry-dynamic-versioning`; `pyproject.toml` only holds a `0.0.0`
  placeholder and CI never commits a version bump. `release.yml` forces the new tag with
  `POETRY_DYNAMIC_VERSIONING_BYPASS=<tag>` at build time, so PyPI always matches it. Locally `poetry build` gives
  `6.1.1.dev2+g<sha>` after a tag (or `0.0.0` without the plugin: `poetry self add "poetry-dynamic-versioning[plugin]"`);
  force any version with `POETRY_DYNAMIC_VERSIONING_BYPASS=1.2.3 poetry build`. Builds need tags (`fetch-depth: 0`).
- Conventional Commits (`feat:`, `fix:`, `refactor:`, `chore:`, `test:`); bodies reference `VUL-nn` / issues.
- `CLAUDE.md` only contains `@AGENTS.md` — edit this file, not both.
