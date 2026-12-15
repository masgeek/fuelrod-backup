"""MariaDB / MySQL adapter.

Driver  : pymysql  (queries — check_connection, list_databases, db_exists, …)
Backup  : mysqldump subprocess (Docker-aware)
Restore : mysql subprocess (Docker-aware)

MySQL has no schemas separate from databases, so supports_schemas = False.
"""

from __future__ import annotations

import gzip
import re
import shutil
import subprocess
import tempfile
import zipfile
from pathlib import Path

from ..config import Config
from ..output import warn
from ..procenv import minimal_env
from .base import DbAdapter, IncrementalUnavailable

# Identifiers used in DDL (DROP/CREATE DATABASE) cannot be parameterised.
# Validate them against a safe allowlist before interpolating.
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_\- ]+$")

# mysqldump --master-data=2 (or --source-data=2) records these coordinates in a
# comment at the top of the dump; MySQL 8 and MariaDB use either terminology.
_BINLOG_FILE_RE = re.compile(r"(?:MASTER|SOURCE)_LOG_FILE\s*=\s*'([^']+)'")
_BINLOG_POS_RE = re.compile(r"(?:MASTER|SOURCE)_LOG_POS\s*=\s*(\d+)")


def _read_binlog_coordinates(dump_file: Path) -> tuple[str, int] | None:
    """Parse the CHANGE MASTER/SOURCE comment written by ``--master-data=2``."""
    try:
        with dump_file.open("r", encoding="utf-8", errors="replace") as fh:
            for _ in range(200):
                line = fh.readline()
                if not line:
                    break
                file_match = _BINLOG_FILE_RE.search(line)
                pos_match = _BINLOG_POS_RE.search(line)
                if file_match and pos_match:
                    return file_match.group(1), int(pos_match.group(1))
    except OSError:
        return None
    return None


def _validate_identifier(name: str, label: str = "identifier") -> None:
    """Raise ValueError if *name* is not safe to interpolate into a SQL identifier."""
    if not name or not _SAFE_ID_RE.match(name):
        raise ValueError(
            f"Invalid {label} '{name}': only letters, digits, underscores, "
            "hyphens, and spaces are permitted."
        )


class MariaDbError(RuntimeError):
    """Raised when a MariaDB operation fails with a diagnosable error."""


class MariaDbAdapter(DbAdapter):
    supports_schemas: bool = False
    supports_roles: bool = False
    supports_toc: bool = False
    supports_incremental: bool = True
    supports_schema_sizes: bool = True
    incremental_kind: str = "binlog"
    dump_extension: str = ".sql"

    def __init__(self, cfg: Config) -> None:
        self._cfg = cfg

    # ── internal helpers ───────────────────────────────────────────

    def _connect(self, dbname: str = ""):
        """Return a pymysql connection. Imports lazily so the package works
        without pymysql installed when using other adapters."""
        try:
            import pymysql
        except ImportError as exc:
            raise MariaDbError(
                "pymysql is required for MariaDB support. "
                "Install it: pip install pymysql"
            ) from exc

        cfg = self._cfg
        kwargs: dict = dict(
            host=cfg.host,
            port=cfg.port,
            user=cfg.user,
            password=cfg.password,
            connect_timeout=cfg.connection_timeout,
            charset="utf8mb4",
        )
        if dbname:
            kwargs["database"] = dbname

        try:
            return pymysql.connect(**kwargs)
        except pymysql.err.OperationalError as exc:
            raise MariaDbError(_classify_mysql_error(exc, cfg)) from exc

    def _query_col(self, sql: str, params: tuple = (), dbname: str = "") -> list[str]:
        conn = self._connect(dbname)
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return [str(row[0]) for row in cur.fetchall()]
        finally:
            conn.close()

    def _query_one(self, sql: str, params: tuple = (), dbname: str = "") -> str:
        conn = self._connect(dbname)
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                row = cur.fetchone()
                return str(row[0]) if row else ""
        finally:
            conn.close()

    def _execute(self, sql: str, dbname: str = "") -> None:
        conn = self._connect(dbname)
        conn.autocommit(True)
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
        finally:
            conn.close()

    def _query_rows(
        self, sql: str, params: tuple = (), dbname: str = ""
    ) -> list[dict]:
        """Execute *sql* and return all rows as a list of dicts (column→value)."""
        import pymysql.cursors
        conn = self._connect(dbname)
        try:
            with conn.cursor(pymysql.cursors.DictCursor) as cur:
                cur.execute(sql, params)
                return list(cur.fetchall())
        finally:
            conn.close()

    def _docker_prefix(self) -> list[str]:
        """docker exec prefix that injects MYSQL_PWD to avoid password on CLI."""
        return [
            "docker", "exec", "-i",
            "-e", "MYSQL_PWD",  # forwarded from the docker process env, not argv
            self._cfg.service,
        ]

    def _host_env(self) -> dict[str, str]:
        return minimal_env({"MYSQL_PWD": self._cfg.password})

    # ── mandatory ──────────────────────────────────────────────────

    def check_connection(self) -> None:
        cfg = self._cfg
        binaries = [cfg.mysql_dump_cmd, cfg.mysql_cmd]
        if cfg.incremental:
            binaries.append(cfg.binlog_command())

        if cfg.use_docker:
            if not shutil.which("docker"):
                raise MariaDbError(
                    "docker binary not found in PATH. Install Docker or set USE_DOCKER=false."
                )
            state = subprocess.run(
                ["docker", "inspect", "--format", "{{.State.Status}}", cfg.service],
                capture_output=True,
                timeout=cfg.connection_timeout,
                env=minimal_env(),
            )
            status = state.stdout.decode().strip()
            if status != "running":
                raise MariaDbError(
                    f"Container '{cfg.service}' is not running (state: {status or 'missing'}). "
                    "Start it or check SERVICE= in your config."
                )
            for binary in binaries:
                chk = subprocess.run(
                    ["docker", "exec", cfg.service, "which", binary],
                    capture_output=True,
                    timeout=cfg.connection_timeout,
                    env=minimal_env(),
                )
                if chk.returncode != 0:
                    raise MariaDbError(
                        f"'{binary}' not found inside container '{cfg.service}'. "
                        "Is this a MariaDB/MySQL container?"
                    )
        else:
            for binary in binaries:
                if not shutil.which(binary):
                    raise MariaDbError(
                        f"'{binary}' not found in PATH. Install mariadb-client or mysql-client."
                    )

        # Live connection test
        conn = self._connect()
        conn.close()

    def list_databases(self) -> list[str]:
        system = {"information_schema", "performance_schema", "mysql", "sys"}
        return sorted(
            db for db in self._query_col("SHOW DATABASES")
            if db not in system
        )

    def backup_db(
        self,
        dbname: str,
        out_file: Path,
        *,
        include_schemas: list[str],
        exclude_schemas: list[str],
    ) -> None:
        """Run mysqldump and write SQL to *out_file*.

        include_schemas / exclude_schemas are table-level for MySQL.
        (MySQL has no schemas; schemas map to tables for basic filtering.)
        """
        _validate_identifier(dbname, "database name")
        cfg = self._cfg
        base_args = [
            cfg.mysql_dump_cmd,
            "-u", cfg.user,
            "-h", cfg.host,
            "-P", str(cfg.port),
            "--single-transaction",
            "--routines",
            "--triggers",
            "--events",
        ]

        if cfg.use_docker:
            cmd = self._docker_prefix() + base_args
        else:
            cmd = base_args
        env = self._host_env()

        if not cfg.incremental:
            with out_file.open("wb") as f_out:
                subprocess.run(cmd + [dbname], stdout=f_out, env=env, check=True)
            return

        # Record the binlog coordinates in a comment at the top of the dump,
        # inside the same consistent snapshot. Requires the RELOAD privilege.
        last_error = ""
        for flag in self._coordinate_flags(cmd, env):
            try:
                with out_file.open("wb") as f_out:
                    subprocess.run(
                        cmd + [flag, dbname], stdout=f_out, stderr=subprocess.PIPE, env=env, check=True,
                    )
                return
            except subprocess.CalledProcessError as exc:
                lines = (exc.stderr or b"").decode(errors="replace").strip().splitlines()
                last_error = lines[-1] if lines else f"exit {exc.returncode}"

        # No coordinates (missing RELOAD privilege, unsupported flag): still take
        # a plain full dump — the next run will treat it as a new base.
        warn(
            f"could not record the binary-log position ({last_error}): this is a plain full dump, "
            "so increments stay impossible until the RELOAD privilege / client supports it"
        )
        with out_file.open("wb") as f_out:
            subprocess.run(cmd + [dbname], stdout=f_out, env=env, check=True)

    _coord_flags: list[str] | None = None

    def _coordinate_flags(self, cmd: list[str], env: dict[str, str]) -> list[str]:
        """
        The dump flags that record the binlog position, in the order to try them.

        ``--source-data`` is the current name (MariaDB 11.x / MySQL 8.0.26+); older clients only know
        ``--master-data`` and print "unknown variable 'source-data=2'" when given the new one. The client's own
        ``--help`` says which it knows, so the wrong flag is never sent. Probed once per adapter.
        """
        if self._coord_flags is None:
            flags = ["--source-data=2", "--master-data=2"]
            try:
                probe = subprocess.run(cmd + ["--help"], capture_output=True, env=env, check=False, timeout=30)
                text = (probe.stdout + probe.stderr).decode(errors="replace")
                knows_new, knows_old = "source-data" in text, "master-data" in text
                if knows_new and not knows_old:
                    flags = ["--source-data=2"]
                elif knows_old and not knows_new:
                    flags = ["--master-data=2"]
            except (OSError, subprocess.SubprocessError):
                pass
            self._coord_flags = flags
        return self._coord_flags

    def restore_db(
        self,
        dbname: str,
        dump_file: Path,
        *,
        schemas: list[str],
        no_owner: bool,
    ) -> None:
        """Restore a .sql / .sql.gz / .zip dump into *dbname*."""
        _validate_identifier(dbname, "database name")
        cfg = self._cfg
        suffix = dump_file.suffix.lower()

        # Decompress if needed
        tmp_sql: Path | None = None
        work_file = dump_file

        try:
            if suffix == ".gz":
                with tempfile.NamedTemporaryFile(suffix=".sql", delete=False) as tmp_file:
                    tmp_sql = Path(tmp_file.name)
                with gzip.open(dump_file, "rb") as gz_in, tmp_sql.open("wb") as f_out:
                    shutil.copyfileobj(gz_in, f_out)
                work_file = tmp_sql
            elif suffix == ".zip":
                with zipfile.ZipFile(dump_file, "r") as zf:
                    sql_names = [n for n in zf.namelist() if n.endswith(".sql")]
                    if not sql_names:
                        raise MariaDbError(f"No .sql file found inside {dump_file.name}")
                    with tempfile.NamedTemporaryFile(suffix=".sql", delete=False) as tmp_file:
                        tmp_sql = Path(tmp_file.name)
                    with zf.open(sql_names[0]) as src, tmp_sql.open("wb") as dst:
                        shutil.copyfileobj(src, dst)
                work_file = tmp_sql

            base_args = [
                cfg.mysql_cmd,
                "-u", cfg.user,
                "-h", cfg.host,
                "-P", str(cfg.port),
                dbname,
            ]

            if cfg.use_docker:
                cmd = self._docker_prefix() + base_args
            else:
                cmd = base_args
            env = self._host_env()

            with work_file.open("rb") as f_in:
                subprocess.run(cmd, stdin=f_in, env=env, check=True)

        finally:
            if tmp_sql and tmp_sql.exists():
                tmp_sql.unlink()

    # ── incremental (binary log capture) ───────────────────────────

    def _safe_rows(self, sql: str) -> list[dict]:
        try:
            return self._query_rows(sql)
        except Exception:  # noqa: BLE001 — unsupported SHOW variant on other server versions
            return []

    def _master_status(self) -> tuple[str, int] | None:
        """Current binlog file/position, trying the old and new SHOW spellings."""
        for sql in ("SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"):
            for row in self._safe_rows(sql):
                name = row.get("File") or row.get("Log_name") or row.get("log_name")
                pos = row.get("Position") or row.get("Pos") or row.get("position")
                if name and pos is not None:
                    try:
                        return str(name), int(pos)
                    except (TypeError, ValueError):
                        continue
        return None

    def _binlog_files(self) -> list[str]:
        names: list[str] = []
        for row in self._safe_rows("SHOW BINARY LOGS"):
            name = row.get("Log_name") or row.get("File") or row.get("log_name")
            if name:
                names.append(str(name))
        return names

    def incremental_state_after_full(self, dbname: str, dump_file: Path) -> dict:
        coords = _read_binlog_coordinates(dump_file)
        if not coords:
            return {}
        return {"binlog_file": coords[0], "binlog_pos": coords[1]}

    def incremental_prerequisites(self) -> list[tuple[str, str, str]]:
        """Increments are captured with the binary-log reader from the binary log, so both must be available."""
        cfg = self._cfg
        rows: list[tuple[str, str, str]] = []
        if cfg.use_docker:
            rows.append(("ok", "the binary-log reader runs inside the container", ""))
        elif shutil.which(cfg.binlog_command()):
            rows.append(("ok", f"{cfg.binlog_command()} found", ""))
        else:
            rows.append((
                "fail", f"{cfg.binlog_command()} is not on PATH",
                "Install mariadb-binlog (or mysqlbinlog) or set MYSQL_BINLOG_CMD.",
            ))
        try:
            found = self._query_rows("SHOW VARIABLES LIKE 'log_bin'")
        except Exception as exc:  # noqa: BLE001 — a driver error is a diagnosis, not a crash
            rows.append(("fail", f"could not read log_bin: {exc}", ""))
            return rows
        if found and str(found[0].get("Value", "")).upper() in ("ON", "1"):
            rows.append(("ok", "binary logging (log_bin) is ON", ""))
        else:
            rows.append((
                "fail", "binary logging (log_bin) is OFF",
                "Enable log_bin on the server; until then every run takes a full dump.",
            ))
        return rows

    def can_incremental(self, dbname: str, state: dict) -> bool:
        """A binlog increment is possible while the base's log file still exists."""
        start_file = state.get("binlog_file")
        start_pos = state.get("binlog_pos")
        if not start_file or start_pos is None:
            return False
        status = self._master_status()
        files = self._binlog_files()
        if status is None or start_file not in files:
            return False
        current_file, current_pos = status
        if current_file not in files:
            return False
        if files.index(current_file) < files.index(start_file):
            return False
        return not (current_file == start_file and int(current_pos) < int(start_pos))

    def incremental_pending(self, dbname: str, state: dict) -> bool:
        status = self._master_status()
        if status is None:
            return False
        start = (state.get("binlog_file"), int(state.get("binlog_pos") or 0))
        return status != start

    def backup_incremental(
        self,
        dbname: str,
        out_file: Path,
        *,
        base_file: Path,
        state: dict,
    ) -> dict:
        """Capture the binlog events between *state* and the current position."""
        _validate_identifier(dbname, "database name")
        cfg = self._cfg

        status = self._master_status()
        files = self._binlog_files()
        start_file = state.get("binlog_file")
        if status is None or not start_file or start_file not in files:
            raise IncrementalUnavailable("binary logs are no longer available")

        end_file, end_pos = status
        if end_file not in files:
            raise IncrementalUnavailable(f"binary log {end_file} disappeared")

        start_idx = files.index(start_file)
        end_idx = files.index(end_file)
        if end_idx < start_idx:
            raise IncrementalUnavailable("binary log rotated backwards")
        selected = files[start_idx:end_idx + 1]

        args = [
            cfg.binlog_command(),
            "--read-from-remote-server",
            "--host", cfg.host,
            "--port", str(cfg.port),
            "--user", cfg.user,
            "--database", dbname,
            f"--start-position={int(state.get('binlog_pos') or 0)}",
            f"--stop-position={end_pos}",
        ]
        args += selected

        cmd = self._docker_prefix() + args if cfg.use_docker else args
        try:
            with out_file.open("wb") as f_out:
                subprocess.run(cmd, stdout=f_out, env=self._host_env(), check=True)
        except subprocess.CalledProcessError as exc:
            raise IncrementalUnavailable(f"mysqlbinlog failed: {exc}") from exc

        return {"binlog_file": end_file, "binlog_pos": end_pos}

    # ── optional ───────────────────────────────────────────────────

    def schema_sizes(self, dbname: str) -> dict[str, int]:
        """MariaDB increments cover the whole database (a schema *is* a database here): one size per database."""
        value = self._query_one(
            "SELECT COALESCE(SUM(data_length + index_length), 0) FROM information_schema.tables "
            "WHERE table_schema = %s",
            (dbname,),
        )
        try:
            return {dbname: int(float(value))}
        except (TypeError, ValueError):
            return {dbname: 0}

    def get_db_size(self, dbname: str) -> str:
        try:
            sql = (
                "SELECT ROUND(SUM(data_length + index_length) / 1024 / 1024, 1) "
                "FROM information_schema.tables "
                "WHERE table_schema = %s"
            )
            val = self._query_one(sql, (dbname,))
            return f"{val} MB" if val and val != "None" else "?"
        except MariaDbError:
            return "?"

    def get_table_count(self, dbname: str, schema: str | None = None) -> str:
        try:
            if schema:
                return "?"
            val = self._query_one(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = %s",
                (dbname,),
            )
            return str(val) if val else "0"
        except MariaDbError:
            return "?"

    def db_exists(self, dbname: str) -> bool:
        return dbname in self.list_databases()

    def drop_db(self, dbname: str) -> None:
        _validate_identifier(dbname, "database name")
        self._execute(f"DROP DATABASE IF EXISTS `{dbname}`")

    def create_db(self, dbname: str, owner: str | None = None) -> None:
        _validate_identifier(dbname, "database name")
        self._execute(
            f"CREATE DATABASE IF NOT EXISTS `{dbname}` "
            "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
        )

    def active_connections(self, dbname: str) -> int:
        try:
            rows = self._query_col(
                "SELECT ID FROM information_schema.PROCESSLIST WHERE DB = %s AND ID <> CONNECTION_ID()",
                (dbname,),
            )
        except MariaDbError:
            return 0
        return len(rows)

    def terminate_connections(self, dbname: str) -> int:
        try:
            threads = self._query_col(
                "SELECT ID FROM information_schema.PROCESSLIST WHERE DB = %s",
                (dbname,),
            )
            conn = self._connect()
            try:
                killed = 0
                with conn.cursor() as cur:
                    for tid in threads:
                        try:
                            cur.execute("KILL %s", (int(tid),))
                            killed += 1
                        except Exception:  # noqa: S110 — KILL failure is expected (conn already gone)
                            pass
                return killed
            finally:
                conn.close()
        except MariaDbError:
            return 0


# ──────────────────────────────────────────────────────────────────────────────
#  Error classifier
# ──────────────────────────────────────────────────────────────────────────────

def _classify_mysql_error(exc: Exception, cfg: Config) -> str:
    msg = str(exc).lower()
    if "access denied" in msg:
        return f"Access denied for user '{cfg.user}'. Check DB_USERNAME / DB_PASSWORD."
    if "connection refused" in msg or "can't connect" in msg:
        return f"Connection refused at {cfg.host}:{cfg.port}. Is MariaDB/MySQL running?"
    if "unknown host" in msg or "name or service not known" in msg:
        return f"Hostname '{cfg.host}' not resolvable. Check DB_HOST."
    return str(exc)
