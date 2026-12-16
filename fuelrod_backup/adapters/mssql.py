"""Microsoft SQL Server adapter.

Driver  : pymssql (queries — check_connection, list_databases, …)
Backup  : T-SQL BACKUP DATABASE … TO DISK (via pymssql — no subprocess)
Restore : T-SQL RESTORE DATABASE … FROM DISK (via pymssql — no subprocess)

Docker mode: backup writes to a path *inside* the container.
After dumping, the .bak file is copied out with `docker cp`.
For restore, the .bak is first copied into the container, then RESTORE is run.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

from ..config import Config
from .base import DbAdapter, IncrementalUnavailable

# Identifiers interpolated into DDL (BACKUP/RESTORE/DROP/CREATE/KILL) cannot
# be parameterised in T-SQL.  Validate them against a safe allowlist instead.
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_\- ]+$")


def _validate_identifier(name: str, label: str = "identifier") -> None:
    """Raise ValueError if *name* is not safe to interpolate into a SQL identifier."""
    if not name or not _SAFE_ID_RE.match(name):
        raise ValueError(
            f"Invalid {label} '{name}': only letters, digits, underscores, "
            "hyphens, and spaces are permitted."
        )


class MssqlError(RuntimeError):
    """Raised when an MSSQL operation fails with a diagnosable error."""


class MssqlAdapter(DbAdapter):
    supports_schemas: bool = True
    supports_roles: bool = False
    supports_toc: bool = False
    supports_incremental: bool = True
    supports_schema_sizes: bool = True
    incremental_kind: str = "differential"
    dump_extension: str = ".bak"

    def __init__(self, cfg: Config) -> None:
        self._cfg = cfg

    # ── internal helpers ───────────────────────────────────────────

    def _connect(self, dbname: str = "master"):
        """Return a pymssql connection. Imports lazily."""
        try:
            import pymssql
        except ImportError as exc:
            raise MssqlError(
                "pymssql is required for MSSQL support. "
                "Install it: pip install pymssql"
            ) from exc

        cfg = self._cfg
        try:
            return pymssql.connect(
                server=cfg.host,
                port=str(cfg.port),
                user=cfg.user,
                password=cfg.password,
                database=dbname,
                login_timeout=cfg.connection_timeout,
                as_dict=False,
            )
        except Exception as exc:
            raise MssqlError(_classify_mssql_error(exc, cfg)) from exc

    def _execute(self, sql: str, dbname: str = "master") -> None:
        conn = self._connect(dbname)
        conn.autocommit(True)
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
        finally:
            conn.close()

    def _query_col(self, sql: str, params: tuple = (), dbname: str = "master") -> list[str]:
        conn = self._connect(dbname)
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return [str(row[0]) for row in cur.fetchall()]
        finally:
            conn.close()

    def _query_one(self, sql: str, params: tuple = (), dbname: str = "master") -> str:
        conn = self._connect(dbname)
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                row = cur.fetchone()
                return str(row[0]) if row else ""
        finally:
            conn.close()

    # ── mandatory ──────────────────────────────────────────────────

    def check_connection(self) -> None:
        cfg = self._cfg

        if cfg.use_docker:
            import shutil
            if not shutil.which("docker"):
                raise MssqlError(
                    "docker binary not found in PATH. Install Docker or set USE_DOCKER=false."
                )
            state = subprocess.run(
                ["docker", "inspect", "--format", "{{.State.Status}}", cfg.service],
                capture_output=True,
                timeout=cfg.connection_timeout,
            )
            status = state.stdout.decode().strip()
            if status != "running":
                raise MssqlError(
                    f"Container '{cfg.service}' is not running (state: {status or 'missing'}). "
                    "Start it or check SERVICE= in your config."
                )

        # Live connection test
        conn = self._connect("master")
        conn.close()

    def list_databases(self) -> list[str]:
        system = {"master", "tempdb", "model", "msdb"}
        return sorted(
            db for db in self._query_col(
                "SELECT name FROM sys.databases WHERE state_desc = 'ONLINE' ORDER BY name"
            )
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
        """
        Run T-SQL BACKUP DATABASE writing to the container/host backup directory,
        then copy the .bak to *out_file* on the host.
        """
        self._backup_to_file(dbname, out_file, differential=False)

    def _backup_to_file(self, dbname: str, out_file: Path, *, differential: bool) -> None:
        """Take a full or differential backup and copy it out of the container."""
        _validate_identifier(dbname, "database name")
        cfg = self._cfg
        bak_name = out_file.stem + ".bak"
        clause = "DIFFERENTIAL, INIT" if differential else "FORMAT, INIT"

        if cfg.use_docker:
            ctr_path = f"{cfg.mssql_backup_dir}/{bak_name}"
            sql = (
                f"BACKUP DATABASE [{dbname}] "
                f"TO DISK = N'{ctr_path}' "
                f"WITH {clause}, COMPRESSION, STATS = 10"
            )
            self._execute(sql, "master")

            # Ensure the host directory exists
            out_file.parent.mkdir(parents=True, exist_ok=True)

            subprocess.run(
                ["docker", "cp", f"{cfg.service}:{ctr_path}", str(out_file)],
                check=True,
            )
            # Clean up inside container
            subprocess.run(
                ["docker", "exec", cfg.service, "rm", "-f", ctr_path],
                check=False,
            )
        else:
            sql = (
                f"BACKUP DATABASE [{dbname}] "
                f"TO DISK = N'{out_file}' "
                f"WITH {clause}, COMPRESSION, STATS = 10"
            )
            self._execute(sql, "master")

    # ── incremental (differential backups) ─────────────────────────

    def _latest_full(self, dbname: str) -> tuple[str, str] | None:
        """(LSN, backup_set_id) of the most recent full backup, or None if unknown."""
        try:
            row = self._query_one(
                "SELECT TOP 1 "
                "CONVERT(NVARCHAR(64), database_backup_lsn, 1) + N'|' + "
                "CONVERT(NVARCHAR(20), backup_set_id) "
                "FROM msdb.dbo.backupset "
                "WHERE database_name = %s AND type = 'D' "
                "ORDER BY backup_set_id DESC",
                (dbname,),
            )
        except Exception:  # noqa: BLE001 — change tracking is best-effort
            return None
        if not row or "|" not in row:
            return None
        lsn, set_id = row.split("|", 1)
        return (lsn, set_id) if lsn and set_id else None

    def incremental_state_after_full(self, dbname: str, dump_file: Path) -> dict:
        latest = self._latest_full(dbname)
        if latest is None:
            return {}
        return {"base_lsn": latest[0], "base_set_id": latest[1]}

    def incremental_blocker(self, dbname: str) -> str | None:
        if dbname.lower() == "master":
            return "SQL Server cannot take differential backups of the master database"
        return None

    def can_incremental(self, dbname: str, state: dict) -> bool:
        """The differential base is the newest full backup, identified by LSN and set id."""
        base_lsn = state.get("base_lsn")
        base_set_id = state.get("base_set_id")
        if not base_lsn or not base_set_id:
            return False
        return self._latest_full(dbname) == (base_lsn, base_set_id)

    def backup_incremental(
        self,
        dbname: str,
        out_file: Path,
        *,
        base_file: Path,
        state: dict,
    ) -> dict:
        try:
            self._backup_to_file(dbname, out_file, differential=True)
        except Exception as exc:  # noqa: BLE001 — e.g. a SIMPLE recovery model
            # A server that cannot take differentials still accepts full dumps.
            # Let _backup_one() throw the partial artifact away and start over.
            raise IncrementalUnavailable(f"differential backup failed: {exc}") from exc
        return {}

    def _stage_for_restore(self, dump_file: Path) -> tuple[str, str | None]:
        """Return the server-visible path for *dump_file* and a container path to clean up."""
        cfg = self._cfg
        if not cfg.use_docker:
            return str(dump_file), None
        safe_name = os.path.basename(dump_file.name)
        if not re.match(r"^[A-Za-z0-9_.-]+$", safe_name):
            raise MssqlError(f"Unsafe backup file name: {dump_file.name}")
        ctr_path = f"{cfg.mssql_backup_dir}/{safe_name}"
        subprocess.run(
            ["docker", "cp", str(dump_file), f"{cfg.service}:{ctr_path}"],
            check=True,
        )
        return ctr_path, ctr_path

    def restore_chain(
        self,
        dbname: str,
        base_file: Path,
        increments: list[Path],
        *,
        schemas: list[str],
        no_owner: bool,
    ) -> None:
        """
        Restore the base WITH NORECOVERY, then the newest differential WITH RECOVERY.

        Differential backups are cumulative from the base, so they are never
        layered on top of one another; :func:`restore._resolve_chain` keeps only
        the newest one.
        """
        if not increments:
            self.restore_db(dbname, base_file, schemas=schemas, no_owner=no_owner)
            return
        _validate_identifier(dbname, "database name")
        staged: list[str] = []
        try:
            base_path, ctr = self._stage_for_restore(base_file)
            if ctr:
                staged.append(ctr)
            self._execute(
                f"RESTORE DATABASE [{dbname}] FROM DISK = N'{base_path}' "
                "WITH REPLACE, NORECOVERY, STATS = 10",
                "master",
            )

            for i, increment in enumerate(increments):
                inc_path, ctr = self._stage_for_restore(increment)
                if ctr:
                    staged.append(ctr)
                recovery = "RECOVERY" if i == len(increments) - 1 else "NORECOVERY"
                self._execute(
                    f"RESTORE DATABASE [{dbname}] FROM DISK = N'{inc_path}' "
                    f"WITH {recovery}, STATS = 10",
                    "master",
                )
        finally:
            for ctr_path in staged:
                subprocess.run(
                    ["docker", "exec", self._cfg.service, "rm", "-f", ctr_path],
                    check=False,
                )

    def restore_db(
        self,
        dbname: str,
        dump_file: Path,
        *,
        schemas: list[str],
        no_owner: bool,
    ) -> None:
        """
        Copy the .bak into the container (Docker mode), then run RESTORE DATABASE.
        """
        _validate_identifier(dbname, "database name")

        bak_path, ctr_path = self._stage_for_restore(dump_file)
        sql = (
            f"RESTORE DATABASE [{dbname}] "
            f"FROM DISK = N'{bak_path}' "
            "WITH REPLACE, RECOVERY, STATS = 10"
        )
        try:
            self._execute(sql, "master")
        finally:
            if ctr_path:
                subprocess.run(
                    ["docker", "exec", self._cfg.service, "rm", "-f", ctr_path],
                    check=False,
                )

    # ── optional ───────────────────────────────────────────────────

    def schema_sizes(self, dbname: str) -> dict[str, int]:
        """Differentials cover the whole database: its data-file size (log files are not backed up as data)."""
        value = self._query_one(
            "SELECT CAST(COALESCE(SUM(CAST(size AS BIGINT)) * 8192, 0) AS BIGINT) "
            "FROM sys.master_files WHERE DB_NAME(database_id) = %s AND type = 0",
            (dbname,),
            "master",
        )
        try:
            return {dbname: int(float(value))}
        except (TypeError, ValueError):
            return {dbname: 0}

    def get_db_size(self, dbname: str) -> str:
        try:
            val = self._query_one(
                "SELECT CAST(SUM(size * 8.0 / 1024) AS DECIMAL(10,1)) "
                "FROM sys.master_files WHERE DB_NAME(database_id) = %s",
                (dbname,),
                "master",
            )
            return f"{val} MB" if val else "?"
        except MssqlError:
            return "?"

    def get_user_schemas(self, dbname: str) -> list[str]:
        try:
            system = {"dbo", "guest", "sys", "INFORMATION_SCHEMA"}
            return sorted(
                s for s in self._query_col(
                    "SELECT name FROM sys.schemas ORDER BY name",
                    dbname,
                )
                if s not in system
            )
        except MssqlError:
            return []

    def get_table_count(self, dbname: str, schema: str | None = None) -> str:
        try:
            if schema:
                val = self._query_one(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = %s",
                    (schema,),
                    dbname=dbname,
                )
            else:
                val = self._query_one(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_catalog = %s",
                    (dbname,),
                    dbname=dbname,
                )
            return str(val) if val else "0"
        except MssqlError:
            return "?"

    def db_exists(self, dbname: str) -> bool:
        val = self._query_one(
            "SELECT COUNT(*) FROM sys.databases WHERE name = %s",
            (dbname,),
        )
        return val == "1"

    def drop_db(self, dbname: str) -> None:
        _validate_identifier(dbname, "database name")
        self.terminate_connections(dbname)
        self._execute(f"DROP DATABASE [{dbname}]", "master")

    def create_db(self, dbname: str, owner: str | None = None) -> None:
        _validate_identifier(dbname, "database name")
        self._execute(f"CREATE DATABASE [{dbname}]", "master")

    def active_connections(self, dbname: str) -> int:
        _validate_identifier(dbname, "database name")
        try:
            return len(self._query_col(
                "SELECT CAST(spid AS NVARCHAR(10)) FROM sys.sysprocesses "
                "WHERE dbid = DB_ID(%s) AND spid <> @@SPID",
                (dbname,),
            ))
        except MssqlError:
            return 0

    def terminate_connections(self, dbname: str) -> int:
        _validate_identifier(dbname, "database name")
        try:
            spids = self._query_col(
                "SELECT CAST(spid AS NVARCHAR(10)) FROM sys.sysprocesses "
                "WHERE dbid = DB_ID(%s) AND spid <> @@SPID",
                (dbname,),
            )
        except MssqlError:
            return 0
        if not spids:
            return 0
        sql = " ".join(f"KILL {int(spid)};" for spid in spids)
        try:
            self._execute(sql, "master")  # noqa: S608 — spids are server-provided integers
        except MssqlError:
            pass
        return len(spids)


# ──────────────────────────────────────────────────────────────────────────────
#  Error classifier
# ──────────────────────────────────────────────────────────────────────────────

def _classify_mssql_error(exc: Exception, cfg: Config) -> str:
    msg = str(exc).lower()
    if "login failed" in msg:
        return f"Login failed for user '{cfg.user}'. Check MSSQL_USERNAME / MSSQL_PASSWORD."
    if "connection refused" in msg or "could not connect" in msg:
        return f"Connection refused at {cfg.host}:{cfg.port}. Is SQL Server running?"
    if "cannot open" in msg and "database" in msg:
        return "Cannot open database. Check MSSQL_HOST and that SQL Server is accessible."
    return str(exc)
