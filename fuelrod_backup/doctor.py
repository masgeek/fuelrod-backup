"""Pre-flight diagnostics: check everything a run needs before it starts."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from .config import Config
from .fileutil import human_size
from .notify import EXIT_FAILURE, EXIT_OK, notify
from .output import emit, json_enabled, register
from .storage import default_remote, parse_remote, provider_args, rclone_bin, run_rclone_process

console = register(Console())

_STATUS_ORDER = {"fail": 0, "warn": 1, "skip": 2, "ok": 3}
_STATUS_ICON = {"ok": "[green]✓[/]", "warn": "[yellow]![/]", "fail": "[red]✗[/]", "skip": "[dim]-[/]"}

# Free space below this is a warning — a dump that cannot land is worse than a warning.
_MIN_FREE_MB = 512


@dataclass
class Diagnosis:
    """One diagnostic result: what was checked, how it went, and what to do."""
    name: str
    status: str  # ok | warn | fail | skip
    detail: str = ""
    hint: str = ""

    @property
    def ok(self) -> bool:
        return self.status != "fail"


@dataclass
class Report:
    checks: list[Diagnosis] = field(default_factory=list)

    def add(self, name: str, status: str, detail: str = "", hint: str = "") -> Diagnosis:
        d = Diagnosis(name, status, detail, hint)
        self.checks.append(d)
        return d

    @property
    def failures(self) -> list[Diagnosis]:
        return [d for d in self.checks if d.status == "fail"]

    @property
    def warnings(self) -> list[Diagnosis]:
        return [d for d in self.checks if d.status == "warn"]

    def worst(self) -> str:
        return min(
            (d.status for d in self.checks),
            key=lambda s: _STATUS_ORDER[s],
            default="ok",
        )


# ──────────────────────────────────────────────────────────────────────────────
#  Individual checks
# ──────────────────────────────────────────────────────────────────────────────

_MIN_PYTHON = (3, 13)


def check_python(report: Report) -> None:
    version = ".".join(str(v) for v in sys.version_info[:3])
    if sys.version_info[:2] >= _MIN_PYTHON:
        report.add("Python runtime", "ok", f"{version}")
    else:
        report.add(
            "Python runtime", "fail", version,
            f"Python {_MIN_PYTHON[0]}.{_MIN_PYTHON[1]}+ is required (see pyproject requires-python).",
        )


def check_config_source(cfg: Config, report: Report) -> None:
    if cfg.config_source:
        report.add("Config file", "ok", str(cfg.config_source))
    else:
        report.add(
            "Config file", "fail", "none found",
            "Run `fuelrod-backup init` or pass --config /path/to/.backup",
        )


def check_credentials(cfg: Config, report: Report) -> None:
    missing = [k for k, v in (
        ("DB_USERNAME", cfg.user),
        ("DB_PASSWORD", cfg.password),
        ("DB_HOST", cfg.host),
        ("DB_PORT", cfg.port),
    ) if not v]
    if missing:
        report.add(
            "Credentials", "fail", f"missing: {', '.join(missing)}",
            "Set them in the config file or the environment.",
        )
    else:
        report.add("Credentials", "ok", f"{cfg.user}@{cfg.host}:{cfg.port}")


def check_base_dir(cfg: Config, report: Report) -> None:
    if not cfg.base_dir:
        report.add(
            "BASE_DIR", "fail", "not set",
            "Backups have nowhere to go — set BASE_DIR in the config file.",
        )
        return

    base = Path(cfg.base_dir)
    if not base.is_dir():
        report.add(
            "BASE_DIR", "fail", f"missing directory: {base}",
            "Create it, or point BASE_DIR somewhere that exists.",
        )
        return

    if not os.access(base, os.W_OK):
        report.add(
            "BASE_DIR", "fail", f"not writable: {base}",
            "Fix the permissions — backup/restore would fail.",
        )
        return

    report.add("BASE_DIR", "ok", str(base))

    try:
        free = shutil.disk_usage(base).free
    except OSError as exc:
        report.add("Disk space", "warn", f"unknown: {exc}")
        return

    if free < _MIN_FREE_MB * 1024 * 1024:
        report.add(
            "Disk space", "warn", f"only {human_size(free)} free",
            f"Backups need room; less than {human_size(_MIN_FREE_MB * 1024 * 1024)} left.",
        )
    else:
        report.add("Disk space", "ok", f"{human_size(free)} free")


def check_retention(cfg: Config, report: Report) -> None:
    if cfg.days_to_keep < 0:
        report.add(
            "Retention (KEEP_DAYS)", "fail", str(cfg.days_to_keep),
            "Use 0 to keep forever, or a positive number of days.",
        )
    elif cfg.days_to_keep == 0:
        report.add(
            "Retention (KEEP_DAYS)", "warn", "0 (keep forever)",
            "Backups will never be pruned — set a positive value to bound disk usage.",
        )
    else:
        report.add("Retention (KEEP_DAYS)", "ok", f"{cfg.days_to_keep} day(s)")


def check_docker(cfg: Config, report: Report) -> None:
    if not cfg.use_docker:
        report.add("Docker mode", "ok", "disabled — direct host connection")
        return

    if not shutil.which("docker"):
        report.add(
            "Docker", "fail", "docker not on PATH",
            "Install Docker, or set USE_DOCKER=false to connect directly.",
        )
        return

    try:
        state = subprocess.run(
            ["docker", "inspect", "--format", "{{.State.Status}}", cfg.service],
            capture_output=True,
            timeout=cfg.connection_timeout,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        report.add("Docker", "fail", f"inspect failed: {exc}", f"Service '{cfg.service}'?")
        return

    status = state.stdout.decode(errors="replace").strip()
    if state.returncode != 0:
        report.add(
            "Docker", "fail", f"service '{cfg.service}' not found",
            f"Check the SERVICE setting — {status or state.stderr.decode(errors='replace').strip()}",
        )
    elif status != "running":
        report.add(
            "Docker", "warn", f"service '{cfg.service}' is {status}",
            "Start it before backing up.",
        )
    else:
        report.add("Docker", "ok", f"service '{cfg.service}' running")


def check_binaries(cfg: Config, report: Report) -> None:
    """Every external executable the configured engine needs."""
    required: dict[str, str] = {}
    optional: dict[str, str] = {}

    if cfg.db_type.value == "postgres":
        required = {"pg_dump": cfg.pg_dump_cmd, "pg_restore": cfg.pg_restore_cmd}
        optional = {"psql": cfg.psql_cmd}
    elif cfg.db_type.value == "mariadb":
        required = {"mariadb-dump": cfg.mysql_dump_cmd, "mysql": cfg.mysql_cmd}

    if not required and not optional:
        report.add("External tools", "skip", f"no host binaries for {cfg.db_type.value}")
        return

    if cfg.use_docker:
        report.add(
            "External tools", "ok",
            f"run inside container '{cfg.service}' — host binaries not needed",
        )
        return

    for label, binary in required.items():
        path = shutil.which(binary)
        if path:
            report.add(f"Binary: {label}", "ok", path)
        else:
            report.add(
                f"Binary: {label}", "fail", f"{binary} not on PATH",
                f"Install {label} or set the matching *_CMD config key.",
            )

    for label, binary in optional.items():
        path = shutil.which(binary)
        status = "ok" if path else "skip"
        report.add(f"Binary: {label}", status, path or f"{binary} not on PATH")


def check_connection(cfg: Config, report: Report) -> None:
    from .adapters import get_adapter

    try:
        get_adapter(cfg).check_connection()
    except Exception as exc:  # noqa: BLE001 — any driver error is a diagnosis, not a crash
        report.add(
            "Database connection", "fail", str(exc),
            "Run `fuelrod-backup test` for the full connection report.",
        )
    else:
        report.add("Database connection", "ok", f"{cfg.db_type.value} reachable")


def check_incremental(cfg: Config, report: Report, *, skip_connection: bool = False) -> None:
    """Prerequisites of the engine's incremental strategy (MariaDB needs binary logging)."""
    if not cfg.incremental:
        report.add("Incremental backups", "skip", "disabled (INCREMENTAL=false)")
        return
    if cfg.db_type.value != "mariadb":
        report.add("Incremental backups", "ok", f"{cfg.db_type.value}: no extra prerequisites")
        return

    if not cfg.use_docker and not shutil.which(cfg.binlog_command()):
        report.add(
            "Binary: mariadb-binlog", "fail", f"{cfg.binlog_command()} not on PATH",
            "Install mariadb-binlog (or mysqlbinlog) or set MYSQL_BINLOG_CMD.",
        )
    if skip_connection:
        report.add("Binary log", "skip", "connection checks skipped")
        return

    from .adapters import get_adapter

    try:
        rows = get_adapter(cfg)._query_rows("SHOW VARIABLES LIKE 'log_bin'")  # noqa: SLF001
    except Exception as exc:  # noqa: BLE001 — a driver error is a diagnosis, not a crash
        report.add("Binary log", "warn", f"could not read log_bin: {exc}")
        return
    enabled = bool(rows) and str(rows[0].get("Value", "")).upper() in ("ON", "1")
    if enabled:
        report.add("Binary log", "ok", "log_bin is ON")
    else:
        report.add(
            "Binary log", "warn", "log_bin is OFF — every run will take a full dump",
            "Enable binary logging (log_bin) on the server to get real incremental backups.",
        )


def check_encryption(cfg: Config, report: Report) -> None:
    from .crypto import tool_available, validate_config

    if not cfg.encrypt:
        report.add(
            "Encryption at rest", "skip", "disabled (ENCRYPT=false)",
            "Backups are written unencrypted — set ENCRYPT=true with a recipient key.",
        )
        return

    if not tool_available(cfg.encrypt_tool):
        report.add(
            "Encryption at rest", "fail", f"{cfg.encrypt_tool} not on PATH",
            f"Install {cfg.encrypt_tool}, or set ENCRYPT_TOOL, or set ENCRYPT=false.",
        )
        return

    try:
        validate_config(cfg)
    except Exception as exc:  # noqa: BLE001 — CryptoError carries the user-facing message
        report.add("Encryption at rest", "fail", str(exc))
        return

    report.add("Encryption at rest", "ok", f"{cfg.encrypt_tool} → {cfg.encrypt_recipient or 'symmetric'}")
    if cfg.encrypt_tool == "age" and cfg.encrypt_identity_file:
        if not Path(cfg.encrypt_identity_file).is_file():
            report.add(
                "Encryption identity file", "fail",
                f"missing: {cfg.encrypt_identity_file}",
                "Restores of encrypted backups need this private key file.",
            )
        else:
            report.add("Encryption identity file", "ok", cfg.encrypt_identity_file)


def check_rclone(cfg: Config, report: Report) -> None:
    if not shutil.which(rclone_bin()):
        report.add(
            "rclone (off-site)", "skip", "not installed",
            "Only needed for sync — install from https://rclone.org/install/",
        )
        return

    try:
        remotes = subprocess.run(
            [rclone_bin(), "listremotes"], capture_output=True, timeout=15, check=False
        )
        names = {
            line.split(":", 1)[0]
            for line in remotes.stdout.decode(errors="replace").splitlines()
            if line.strip()
        }
    except (OSError, subprocess.TimeoutExpired) as exc:
        report.add("rclone (off-site)", "warn", f"listremotes failed: {exc}")
        return

    # 1. Check S3 configuration
    if cfg.s3_bucket:
        remote = cfg.s3_remote or "s3"
        if remote in names or (cfg.s3_access_key_id and cfg.s3_secret_access_key):
            report.add("rclone (S3)", "ok", f"target {remote} configured")
        else:
            report.add(
                "rclone (S3)", "warn", f"remote '{remote}' not configured",
                "Run `fuelrod-backup init` or `rclone config` to set up S3.",
            )




def sync_destinations(cfg: Config) -> dict[str, list[str]]:
    """Remote spec -> what uses it (``sync/push`` and ``pull``); a spec used twice is tested once."""
    found: dict[str, list[str]] = {}
    push = cfg.push_remote or default_remote(cfg)
    if push:
        found.setdefault(push, []).append("sync/push")
    if cfg.pull_remote:
        found.setdefault(cfg.pull_remote, []).append("pull")
    return found


def check_destinations(cfg: Config, report: Report, *, skip_connection: bool = False) -> None:
    """Really reach each sync/push/pull destination: connect, authenticate and list its root."""
    destinations = sync_destinations(cfg)
    if not destinations:
        report.add("Sync destinations", "skip", "none configured (REMOTE, S3_*, PUSH_REMOTE, PULL_REMOTE)")
        return
    if not shutil.which(rclone_bin()):
        report.add("Sync destinations", "skip", "rclone not installed")
        return
    for spec, uses in destinations.items():
        name = f"Destination {spec} ({', '.join(uses)})"
        if skip_connection:
            report.add(name, "skip", "connection tests skipped")
            continue
        try:
            provider = parse_remote(spec).provider
        except ValueError as exc:
            report.add(name, "fail", str(exc))
            continue
        args = [
            "lsd", spec,
            "--contimeout", "10s", "--timeout", "20s", "--retries", "1", "--low-level-retries", "1",
            *provider_args(provider, cfg),
        ]
        started = time.monotonic()
        try:
            result = run_rclone_process(args, 60)
        except subprocess.TimeoutExpired:
            report.add(name, "fail", "timed out after 60s", "Check the network, firewall and DNS from this host.")
            continue
        except OSError as exc:
            report.add(name, "fail", f"could not run rclone: {exc}")
            continue
        took = f"{time.monotonic() - started:.1f}s"
        if result.returncode == 0:
            report.add(name, "ok", f"reachable ({took})")
        elif result.returncode == 3:  # rclone: directory not found — the remote works, the path does not exist
            if "pull" in uses:
                report.add(name, "fail", "reachable, but the folder does not exist", "Nothing to pull from there.")
            else:
                report.add(name, "warn", f"reachable ({took}); folder does not exist yet", "Created on first sync.")
        else:
            lines = [ln for ln in result.stderr.decode(errors="replace").splitlines() if ln.strip()]
            report.add(
                name, "fail", (lines[-1] if lines else f"rclone exited {result.returncode}")[:200],
                "Run `fuelrod-backup remotes` to see the configured remotes, or `rclone config reconnect <remote>:`.",
            )


def check_n8n_services(cfg: Config, report: Report) -> None:
    if not cfg.n8n_services:
        report.add("n8n services", "skip", "N8N_SERVICES is empty")
        return
    report.add("n8n services", "ok", ", ".join(cfg.n8n_services))

    unknown = [s for s in cfg.skip_services if s not in cfg.n8n_services]
    if unknown:
        report.add(
            "n8n skip list", "warn", f"not in N8N_SERVICES: {', '.join(unknown)}",
            "SKIP_SERVICES entries must match a configured service.",
        )


# ──────────────────────────────────────────────────────────────────────────────
#  Orchestration
# ──────────────────────────────────────────────────────────────────────────────

# ──────────────────────────────────────────────────────────────────────────────
#  Server-aware checks: backup state, configuration against the server, tool versions
# ──────────────────────────────────────────────────────────────────────────────

# A database whose newest backup is older than this has probably stopped being backed up.
_STALE_DAYS = 3


def _server(cfg: Config):
    """``(adapter, databases)`` when the server answers, else ``(None, reason)``."""
    from .adapters import get_adapter

    if not cfg.password:
        return None, "no password configured"
    try:
        adapter = get_adapter(cfg)
        adapter.check_connection()
        return adapter, adapter.list_databases()
    except Exception as exc:  # noqa: BLE001 — a driver error is a diagnosis, not a crash
        return None, str(exc).splitlines()[0][:160] if str(exc) else type(exc).__name__


def check_incremental_chains(cfg: Config, report: Report, *, skip_connection: bool = False) -> None:
    """Per database: is the next run an increment, a skip, a new full — or can it not be incremental at all."""
    from .incremental_check import BLOCKED, DISABLED, EXCLUDED, NEEDS_FULL, READY, check_engine

    if not cfg.incremental:
        return
    if skip_connection:
        report.add("Incremental chains", "skip", "connection checks skipped")
        return
    adapter, databases = _server(cfg)
    if adapter is None:
        report.add("Incremental chains", "skip", f"server not reachable: {databases}")
        return
    if not adapter.supports_incremental:
        report.add("Incremental chains", "skip", f"{cfg.db_type.value} does not support incremental backups")
        return
    names = [d for d in databases if not cfg.backup_databases or d in cfg.backup_databases]
    result = check_engine(cfg, adapter, names)
    if cfg.db_type.value != "mariadb":  # MariaDB's prerequisites are reported by check_incremental
        for row in result["prerequisites"]:
            report.add(
                "Incremental prerequisite", "ok" if row["status"] == "ok" else "fail", row["message"], row["hint"],
            )
    status = {READY: "ok", NEEDS_FULL: "warn", BLOCKED: "fail", EXCLUDED: "skip", DISABLED: "skip"}
    hint = {
        NEEDS_FULL: "Fine: the next backup takes a full dump to start a new chain.",
        BLOCKED: "Every backup of this database is a full dump until this is fixed (see `incremental-check`).",
    }
    skipped = [r["database"] for r in result["databases"] if r["status"] in (EXCLUDED, DISABLED)]
    if skipped:  # one row for all of them: a long list of "excluded" lines hides the ones that matter
        shown = ", ".join(skipped[:6]) + (f" (+{len(skipped) - 6} more)" if len(skipped) > 6 else "")
        report.add("Incremental: other databases", "skip", f"full dump every run (not selected): {shown}")
    for row in (r for r in result["databases"] if r["status"] not in (EXCLUDED, DISABLED)):
        report.add(
            f"Incremental: {row['database']}", status.get(row["status"], "warn"),
            f"{row['status']} — next run: {row['next_run']}; {row['detail']}", hint.get(row["status"], ""),
        )


def check_backup_state(cfg: Config, report: Report) -> None:
    """What is actually on disk: empty files that would break a restore, and databases that stopped being backed up."""
    from .catalog import list_backups

    entries = list_backups(cfg.base_dir, [cfg.db_type.value]) if cfg.base_dir else []
    if not entries:
        report.add("Existing backups", "skip", f"none found under {cfg.backup_dir}")
        return

    empty = [e for e in entries if e.size == 0]
    if empty:
        shown = ", ".join(Path(e.file).name for e in empty[:5])
        if len(empty) > 5:
            shown += f" (+{len(empty) - 5} more)"
        report.add(
            "Empty backup files", "warn", f"{len(empty)} zero-byte file(s): {shown}",
            "A failed dump left these behind; an empty increment breaks `restore --incremental-chain`. Delete them.",
        )
    else:
        report.add("Empty backup files", "ok", f"none among {len(entries)} backup(s)")

    newest: dict[str, float] = {}
    for e in entries:
        if e.size:
            newest[e.database] = max(newest.get(e.database, 0.0), e.mtime)
    now = time.time()
    stale = {db: (now - m) / 86400 for db, m in newest.items() if now - m > _STALE_DAYS * 86400}
    if stale:
        detail = ", ".join(f"{db} ({age:.0f}d)" for db, age in sorted(stale.items(), key=lambda kv: -kv[1])[:5])
        report.add(
            "Backup freshness", "warn", f"no backup for over {_STALE_DAYS} days: {detail}",
            "Is the schedule still running? See `fuelrod-backup schedule`.",
        )
    else:
        report.add("Backup freshness", "ok", f"every database has a backup from the last {_STALE_DAYS} days")

    for db in cfg.backup_databases:
        if db not in newest:
            report.add(f"Backup: {db}", "warn", "listed in BACKUP_DATABASES but no backup exists yet")


def check_disk_headroom(cfg: Config, report: Report) -> None:
    """Free space against what the next dump needs: twice the largest recent full backup."""
    from .catalog import list_backups

    if not cfg.base_dir or not Path(cfg.base_dir).is_dir():
        return
    fulls: dict[str, tuple[float, int]] = {}
    for e in list_backups(cfg.base_dir, [cfg.db_type.value]):
        if not e.incremental and e.size and e.mtime >= fulls.get(e.database, (0.0, 0))[0]:
            fulls[e.database] = (e.mtime, e.size)
    if not fulls:
        return
    largest_db, (_, largest) = max(fulls.items(), key=lambda kv: kv[1][1])
    try:
        free = shutil.disk_usage(cfg.base_dir).free
    except OSError:
        return
    need = largest * 2
    detail = f"{human_size(free)} free; the largest full backup ({largest_db}) is {human_size(largest)}"
    if free < largest:
        report.add("Disk headroom", "fail", detail, "The next full backup of that database will not fit.")
    elif free < need:
        report.add(
            "Disk headroom", "warn", detail,
            "Aim for twice the largest backup (the dump plus its compressed or encrypted copy).",
        )
    else:
        report.add("Disk headroom", "ok", detail)


def _schemas_of(adapter, name: str) -> list[str]:
    try:
        return adapter.get_user_schemas(name)
    except Exception:  # noqa: BLE001 — one unreadable database must not hide the rest
        return []


def check_config_against_server(cfg: Config, report: Report, *, skip_connection: bool = False) -> None:
    """Names in BACKUP_DATABASES / INCREMENTAL_DATABASES / INCREMENTAL_SCHEMAS that do not exist on the server."""
    if not (
        cfg.backup_databases or cfg.incremental_databases or cfg.incremental_schemas
        or cfg.incremental_schema_map or cfg.exclude_databases
    ):
        return
    if skip_connection:
        report.add("Configured names", "skip", "connection checks skipped")
        return
    adapter, databases = _server(cfg)
    if adapter is None:
        report.add("Configured names", "skip", f"server not reachable: {databases}")
        return

    problems = 0
    lists = (
        ("BACKUP_DATABASES", cfg.backup_databases),
        ("INCREMENTAL_DATABASES", cfg.incremental_databases),
        ("BACKUP_EXCLUDE_DATABASES", cfg.exclude_databases),
    )
    for key, names in lists:
        missing = [n for n in names if n not in databases]
        if missing:
            problems += 1
            report.add(
                f"{key} names", "warn", f"not on the server: {', '.join(missing)}",
                "Typo, or the database was dropped.",
            )
    if cfg.backup_databases and cfg.incremental_databases:
        unbacked = [n for n in cfg.incremental_databases if n not in cfg.backup_databases]
        if unbacked:
            problems += 1
            report.add(
                "INCREMENTAL_DATABASES names", "warn",
                f"never backed up (not in BACKUP_DATABASES): {', '.join(unbacked)}",
            )
    if (cfg.incremental_schemas or cfg.incremental_schema_map) and adapter.supports_schemas:
        present: set[str] = set()
        for name in cfg.incremental_databases or cfg.backup_databases or databases:
            if name in databases:
                present.update(_schemas_of(adapter, name))
        missing = [n for n in cfg.incremental_schemas if n not in present]
        if missing:
            problems += 1
            report.add(
                "INCREMENTAL_SCHEMAS names", "warn", f"no such schema in the selected databases: {', '.join(missing)}",
                "Tables of a misspelled schema are never tracked, so increments would stay empty.",
            )
        for db_name, wanted in cfg.incremental_schema_map.items():
            if db_name not in databases:
                problems += 1
                report.add("INCREMENTAL_DB_SCHEMAS names", "warn", f"database '{db_name}' is not on the server")
                continue
            absent = [n for n in wanted if n not in set(_schemas_of(adapter, db_name))]
            if absent:
                problems += 1
                report.add(
                    "INCREMENTAL_DB_SCHEMAS names", "warn", f"{db_name}: no such schema: {', '.join(absent)}",
                    "Tables of a misspelled schema are never tracked, so increments would stay empty.",
                )
    if not problems:
        report.add("Configured names", "ok", "every database and schema in the config exists on the server")


def _tool_major(binary: str) -> int | None:
    from .procenv import minimal_env

    try:
        out = subprocess.run(
            [binary, "--version"], capture_output=True, text=True, timeout=15, env=minimal_env(),
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    import re

    m = re.search(r"(\d+)(?:\.\d+)*", out.split(")")[-1] if ")" in out else out)
    return int(m.group(1)) if m else None


def check_pg_tool_versions(cfg: Config, report: Report, *, skip_connection: bool = False) -> None:
    """pg_dump refuses to dump a server newer than itself: compare the major versions."""
    if cfg.db_type.value != "postgres" or cfg.use_docker:
        return
    if skip_connection:
        report.add("pg_dump version", "skip", "connection checks skipped")
        return
    adapter, info = _server(cfg)
    if adapter is None:
        report.add("pg_dump version", "skip", f"server not reachable: {info}")
        return
    try:
        server_major = int(adapter._runner._query_one("SHOW server_version_num").strip()) // 10000  # noqa: SLF001
    except Exception as exc:  # noqa: BLE001
        report.add("pg_dump version", "skip", f"could not read the server version: {exc}")
        return
    for label, binary in (("pg_dump", cfg.pg_dump_cmd), ("pg_restore", cfg.pg_restore_cmd)):
        if not shutil.which(binary):
            continue
        major = _tool_major(binary)
        if major is None:
            report.add(f"{label} version", "skip", "could not read the version")
        elif major < server_major:
            report.add(
                f"{label} version", "fail", f"{label} {major} is older than the server ({server_major})",
                f"Install PostgreSQL {server_major} client tools — {label} refuses to work against a newer server.",
            )
        else:
            report.add(f"{label} version", "ok", f"{label} {major}, server {server_major}")


def check_restore_roots(cfg: Config, report: Report, *, skip_connection: bool = False) -> None:
    """Every extra place `restore` can read from (RESTORE_DIRS): does it exist and hold engine folders?"""
    from .config import looks_remote
    from .engine_select import available_engines

    extra = [r for r in cfg.restore_roots() if r != cfg.restore_roots()[0]]
    for root in extra:
        name = f"Restore root {root}"
        if looks_remote(root):
            if skip_connection:
                report.add(name, "skip", "connection tests skipped")
                continue
            from .restore_source import remote_engines

            engines = remote_engines(root, cfg)
            if engines:
                report.add(name, "ok", f"remote; holds {', '.join(engines)}")
            else:
                report.add(
                    name, "warn", "remote is unreachable or has no postgres/mariadb/mssql folders",
                    "Run `fuelrod-backup remotes`, and check the folder layout `<engine>/<database>/<files>`.",
                )
        elif not Path(root).is_dir():
            report.add(
                name, "warn", "folder not found",
                "Drive or network share not mounted? Remove it with `init restore`.",
            )
        else:
            engines = available_engines(root)
            if engines:
                report.add(name, "ok", f"holds {', '.join(engines)}")
            else:
                report.add(
                    name, "warn", "no postgres/mariadb/mssql folders inside",
                    "Restore expects `<engine>/<database>/<files>`.",
                )


def check_rclone_oauth(cfg: Config, report: Report) -> None:
    """Google Drive remotes on rclone's shared OAuth client are rate limited and easy to get flagged."""
    from .config import looks_remote

    specs = set(sync_destinations(cfg)) | {r for r in cfg.restore_roots() if looks_remote(r)}
    names = {s.split(":", 1)[0] for s in specs if looks_remote(s)}
    if not names or not shutil.which(rclone_bin()):
        return
    try:
        import json

        result = run_rclone_process(["config", "dump"], 30)
        remotes = json.loads(result.stdout.decode(errors="replace") or "{}") if result.returncode == 0 else {}
    except Exception:  # noqa: BLE001 — an unreadable rclone config is reported by the rclone checks
        return
    for name in sorted(names):
        conf = remotes.get(name)
        if not isinstance(conf, dict) or conf.get("type") != "drive":
            continue
        label = f"Google Drive remote {name}"
        if conf.get("service_account_file") or conf.get("service_account_credentials"):
            report.add(label, "ok", "uses a service account")
        elif not conf.get("client_id"):
            report.add(
                label, "warn", "uses rclone's shared OAuth client (no client_id)",
                "Shared quota and abuse limits apply. Create your own OAuth client, set client_id and "
                f"client_secret, then `rclone config reconnect {name}:` — or use S3-compatible storage for backups.",
            )
        else:
            report.add(label, "ok", "uses its own OAuth client")


def run_doctor(cfg: Config, *, skip_connection: bool = False, collect: list | None = None) -> int:
    """Run every diagnostic. Returns a process exit code.

    With *collect*, the JSON payload is appended there instead of being emitted (multi-engine runs).
    """
    report = Report()

    check_python(report)
    check_config_source(cfg, report)
    check_credentials(cfg, report)
    check_base_dir(cfg, report)
    check_retention(cfg, report)
    check_binaries(cfg, report)
    check_docker(cfg, report)
    if not skip_connection:
        check_connection(cfg, report)
    check_incremental(cfg, report, skip_connection=skip_connection)
    check_incremental_chains(cfg, report, skip_connection=skip_connection)
    check_backup_state(cfg, report)
    check_disk_headroom(cfg, report)
    check_config_against_server(cfg, report, skip_connection=skip_connection)
    check_pg_tool_versions(cfg, report, skip_connection=skip_connection)
    check_encryption(cfg, report)
    check_rclone(cfg, report)
    check_destinations(cfg, report, skip_connection=skip_connection)
    check_restore_roots(cfg, report, skip_connection=skip_connection)
    check_rclone_oauth(cfg, report)
    check_n8n_services(cfg, report)

    if json_enabled():
        payload = {
            "command": "doctor",
            "engine": cfg.db_type.value,
            "status": "fail" if report.failures else "ok",
            "summary": {
                "total": len(report.checks),
                "ok": len(report.checks) - len(report.failures) - len(report.warnings),
                "warn": len(report.warnings),
                "fail": len(report.failures),
                "skip": sum(1 for d in report.checks if d.status == "skip"),
            },
            "checks": [
                {"name": d.name, "status": d.status, "detail": d.detail, "hint": d.hint}
                for d in report.checks
            ],
        }
        if collect is not None:
            collect.append(payload)
        else:
            emit(payload)
        return 1 if report.failures else 0

    console.print(Panel(f"[bold cyan]DOCTOR[/] — pre-flight checks ({cfg.db_type.value})", expand=False))

    table = Table(show_header=True, header_style="bold")
    table.add_column("", width=3)
    table.add_column("Check", min_width=22)
    table.add_column("Status", min_width=10, overflow="fold")
    table.add_column("Detail", min_width=30, overflow="fold")
    for d in report.checks:
        table.add_row(_STATUS_ICON[d.status], d.name, d.status, d.detail)
    console.print(table)

    for d in report.failures + report.warnings:
        if d.hint:
            console.print(f"  {_STATUS_ICON[d.status]} [bold]{d.name}:[/] {d.hint}")

    notify(
        status="failure" if report.failures else "success",
        command="doctor",
        cfg=cfg,
        summary=f"{len(report.failures)} failed, {len(report.warnings)} warning(s)",
        exit_code=EXIT_FAILURE if report.failures else EXIT_OK,
    )

    console.print()
    ok = len(report.checks) - len(report.failures) - len(report.warnings)
    console.print(
        f"  [green]{ok} ok[/]  [yellow]{len(report.warnings)} warning(s)[/]  "
        f"[red]{len(report.failures)} failed[/]"
    )
    console.print()
    return 1 if report.failures else 0
