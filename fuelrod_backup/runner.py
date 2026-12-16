"""
PostgreSQL runner.

- All DB queries/admin ops use psycopg (native driver) — no psql subprocess.
- Subprocesses are used only for pg_dump, pg_restore, and docker cp (no Python alternative).
- Docker mode: psycopg connects to the exposed host:port directly; docker exec is used
  only for the dump/restore binaries so there is no env-var leakage from the container.
"""

from __future__ import annotations

import shutil
import subprocess
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import psycopg
from psycopg import sql as pgsql

from .config import Config
from .fileutil import gunzip_to_temp
from .output import warn
from .pgdump_dir import unpacked
from .procenv import minimal_env


class PgError(RuntimeError):
    """Raised when a pg operation fails with a diagnosable error."""


# ──────────────────────────────────────────────────────────────────────────────
#  Internal helpers
# ──────────────────────────────────────────────────────────────────────────────

def _classify_pg_error(exc: psycopg.Error, cfg: Config) -> PgError:
    """Turn a psycopg exception into a human-readable PgError."""
    msg = str(exc).lower()
    if "password authentication failed" in msg:
        return PgError(f"Wrong password for user '{cfg.user}'. Check DB_PASSWORD in your config.")
    if "role" in msg and "does not exist" in msg:
        return PgError(f"User '{cfg.user}' does not exist. Check DB_USERNAME in your config.")
    if "pg_hba.conf" in msg:
        return PgError(f"Connection blocked by pg_hba.conf for '{cfg.user}'.")
    if "connection refused" in msg or "could not connect" in msg:
        return PgError(f"Connection refused at {cfg.host}:{cfg.port}. Is PostgreSQL running?")
    if "no route to host" in msg or "network unreachable" in msg:
        return PgError(f"Network error reaching {cfg.host}:{cfg.port}. Check DB_HOST.")
    if "could not translate host name" in msg:
        return PgError(f"Hostname '{cfg.host}' not resolvable. Check DB_HOST.")
    if "ssl" in msg:
        return PgError("SSL negotiation failed. Try PGSSLMODE=disable in your config.")
    return PgError(str(exc))


class PgRunner:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg

    # ──────────────────────────────────────────────────────────────
    #  Native psycopg connection
    # ──────────────────────────────────────────────────────────────

    @contextmanager
    def _connect(
        self, dbname: str = "postgres", *, autocommit: bool = False
    ) -> Generator[psycopg.Connection]:
        """
        Open a psycopg connection to host:port with explicit credentials.

        Works for both Docker and non-Docker modes — psycopg connects to the
        exposed host:port directly, so there is no subprocess or env-var leakage.
        autocommit=True is required for CREATE/DROP DATABASE statements.
        """
        cfg = self.cfg
        try:
            conn = psycopg.connect(
                host=cfg.host,
                port=cfg.port,
                dbname=dbname,
                user=cfg.user,
                password=cfg.password,
                connect_timeout=cfg.connection_timeout,
                autocommit=autocommit,
            )
        except psycopg.Error as exc:
            raise _classify_pg_error(exc, cfg) from exc

        try:
            yield conn
        finally:
            conn.close()

    def _query_one(self, query: str, params: tuple = (), dbname: str = "postgres") -> str:
        """Run a query returning a single scalar value as a string."""
        with self._connect(dbname) as conn:
            with conn.cursor() as cur:
                cur.execute(query, params)
                row = cur.fetchone()
                return str(row[0]) if row else ""

    def _query_col(self, query: str, params: tuple = (), dbname: str = "postgres") -> list[str]:
        """Run a query returning a single-column result as a list of strings."""
        with self._connect(dbname) as conn:
            with conn.cursor() as cur:
                cur.execute(query, params)
                return [str(row[0]) for row in cur.fetchall()]

    def table_change_signature(self, dbname: str) -> dict[str, int]:
        """
        Per-table DML counter used to decide what an incremental dump needs.

        Uses pg_stat_user_tables (inserts + updates + deletes since the last
        stats reset). It only ever increases within a stats epoch; after a
        reset every table looks changed, which falls back to a full dump.
        """
        # Keys are schema-qualified: a table outside `public` cannot be selected by its bare name.
        query = (
            "SELECT schemaname || '.' || relname, (n_tup_ins + n_tup_upd + n_tup_del)::bigint "
            "FROM pg_stat_user_tables"
        )
        with self._connect(dbname) as conn:
            with conn.cursor() as cur:
                cur.execute(query)
                return {str(name): int(count) for name, count in cur.fetchall()}

    def schema_sizes(self, dbname: str) -> dict[str, int]:
        """On-disk size in bytes of every user schema (tables, materialized views, their indexes and TOAST data)."""
        query = (
            "SELECT n.nspname, COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint "
            "FROM pg_namespace n LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relkind IN ('r', 'm') "
            "WHERE n.nspname NOT LIKE 'pg\\_%%' AND n.nspname <> 'information_schema' "
            "GROUP BY n.nspname ORDER BY 2 DESC, 1"
        )
        with self._connect(dbname) as conn:
            with conn.cursor() as cur:
                cur.execute(query)
                return {str(name): int(size) for name, size in cur.fetchall()}

    def _execute(self, query: str | pgsql.Composed, params: tuple = (), dbname: str = "postgres") -> None:
        """Execute a DDL statement (with autocommit)."""
        with self._connect(dbname, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(query, params)

    # ──────────────────────────────────────────────────────────────
    #  Docker subprocess helpers (dump/restore only)
    # ──────────────────────────────────────────────────────────────

    def _docker_dump_prefix(self) -> list[str]:
        """docker exec prefix for pg_dump — injects PGPASSWORD only (no PGUSER leakage risk)."""
        return [
            "docker", "exec", "-i",
            "-e", "PGPASSWORD",  # value forwarded from the docker process env, not argv
            self.cfg.service,
        ]

    def _docker_restore_prefix(self) -> list[str]:
        """docker exec prefix for pg_restore — injects PGPASSWORD + PGUSER explicitly."""
        return [
            "docker", "exec", "-i",
            "-e", "PGPASSWORD",
            "-e", "PGUSER",
            self.cfg.service,
        ]

    def _host_env(self) -> dict[str, str]:
        """Minimal env with PGPASSWORD (and PGUSER, forwarded by docker -e) for subprocess calls."""
        return minimal_env({"PGPASSWORD": self.cfg.password, "PGUSER": self.cfg.user})

    # ──────────────────────────────────────────────────────────────
    #  pg_dump / pg_restore (subprocesses — unavoidable)
    # ──────────────────────────────────────────────────────────────

    def pg_dump(self, *args: str, stdout: int | None = None) -> subprocess.CompletedProcess:
        """Run pg_dump, Docker-aware. stdout is typically a file descriptor."""
        if self.cfg.use_docker:
            cmd = self._docker_dump_prefix() + [self.cfg.pg_dump_cmd] + list(args)
            return subprocess.run(cmd, stdout=stdout, env=self._host_env(), check=True)
        else:
            cmd = [self.cfg.pg_dump_cmd] + list(args)
            return subprocess.run(cmd, stdout=stdout, env=self._host_env(), check=True)

    def pg_restore(self, *args: str, stdin: int | None = None) -> subprocess.CompletedProcess:
        """Run pg_restore, Docker-aware."""
        if self.cfg.use_docker:
            cmd = self._docker_restore_prefix() + [self.cfg.pg_restore_cmd] + list(args)
            return subprocess.run(cmd, stdin=stdin, env=self._host_env(), check=True)
        else:
            cmd = [self.cfg.pg_restore_cmd] + list(args)
            return subprocess.run(cmd, stdin=stdin, env=self._host_env(), check=True)

    def read_toc(self, dump_file: Path) -> str:
        """
        Read pg_restore --list TOC.

        Uses docker cp to avoid binary pipe corruption under WSL/Docker Desktop.
        Decompresses .gz files to a temp file first.
        """
        work_file = dump_file
        tmp_plain: Path | None = None

        try:
            if dump_file.suffix == ".gz":
                tmp_plain = gunzip_to_temp(dump_file)
                work_file = tmp_plain
            with unpacked(work_file) as readable:
                return self._read_toc_from(readable)
        finally:
            if tmp_plain and tmp_plain.exists():
                tmp_plain.unlink()

    def _read_toc_from(self, work_file: Path) -> str:
        """``pg_restore --list`` of a custom-format file or an unpacked directory-format folder."""
        if not self.cfg.use_docker:
            result = subprocess.run(
                [self.cfg.pg_restore_cmd, "--list", str(work_file)],
                capture_output=True,
                check=True,
                env=self._host_env(),
            )
            return result.stdout.decode(errors="replace")

        ctr_path = f"/tmp/pg_toc_{uuid.uuid4().hex}.dump"  # noqa: S108 — inside the container, unique per call
        subprocess.run(
            ["docker", "cp", str(work_file), f"{self.cfg.service}:{ctr_path}"],
            check=True,
            env=minimal_env(),
        )
        try:
            result = subprocess.run(
                ["docker", "exec", self.cfg.service, self.cfg.pg_restore_cmd, "--list", ctr_path],
                capture_output=True,
                check=True,
                env=minimal_env(),
            )
        finally:
            subprocess.run(
                ["docker", "exec", self.cfg.service, "rm", "-rf", ctr_path],
                check=False,
                env=minimal_env(),
            )
        return result.stdout.decode(errors="replace")

    # ──────────────────────────────────────────────────────────────
    #  Pre-flight + connection check
    # ──────────────────────────────────────────────────────────────

    def check_connection(self) -> None:
        """
        Pre-flight checks then a live psycopg connection test.

        Docker mode: verifies container is running and pg_dump binary is present
        (psql is no longer required — queries use psycopg directly).
        Direct mode: verifies pg_dump binary is on PATH.
        Both modes: attempts a real psycopg connection to host:port.
        """
        cfg = self.cfg

        if cfg.use_docker:
            if not shutil.which("docker"):
                raise PgError(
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
                raise PgError(
                    f"Container '{cfg.service}' is not running (state: {status or 'missing'}). "
                    "Start it or check SERVICE= in your config."
                )
            # Only pg_dump/pg_restore need to exist inside the container now
            for binary in (cfg.pg_dump_cmd, cfg.pg_restore_cmd):
                chk = subprocess.run(
                    ["docker", "exec", cfg.service, "which", binary],
                    capture_output=True,
                    timeout=cfg.connection_timeout,
                    env=minimal_env(),
                )
                if chk.returncode != 0:
                    raise PgError(
                        f"'{binary}' not found inside container '{cfg.service}'. "
                        "Is this a PostgreSQL container?"
                    )
        else:
            for binary in (cfg.pg_dump_cmd, cfg.pg_restore_cmd):
                if not shutil.which(binary):
                    raise PgError(
                        f"'{binary}' not found in PATH. Install postgresql-client."
                    )

        # Live connection via native psycopg — no subprocess, no output parsing
        try:
            with self._connect("postgres") as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
        except PgError:
            raise
        except psycopg.Error as exc:
            raise _classify_pg_error(exc, cfg) from exc

    # ──────────────────────────────────────────────────────────────
    #  Database helpers
    # ──────────────────────────────────────────────────────────────

    def list_databases(self) -> list[str]:
        """Return non-template database names, sorted."""
        return self._query_col(
            "SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname"
        )

    def get_db_size(self, dbname: str) -> str:
        """Return human-readable size of a database."""
        try:
            return self._query_one(
                "SELECT pg_size_pretty(pg_database_size(%s))", (dbname,)
            ) or "?"
        except (PgError, psycopg.Error):
            return "?"

    def get_user_schemas(self, dbname: str) -> list[str]:
        """Return user-defined schema names for a database."""
        try:
            return self._query_col(
                "SELECT nspname FROM pg_namespace "
                "WHERE nspname NOT LIKE 'pg_%%' AND nspname <> 'information_schema' "
                "ORDER BY nspname",
                dbname=dbname,
            )
        except (PgError, psycopg.Error):
            return []

    def db_exists(self, dbname: str) -> bool:
        return (
            self._query_one("SELECT 1 FROM pg_database WHERE datname = %s", (dbname,)) == "1"
        )

    def terminate_connections(self, dbname: str) -> int:
        """
        Terminate all connections to a database except the current one.
        Returns the number of connections killed.
        """
        result = self._query_one(
            "SELECT COUNT(pg_terminate_backend(pid)) FROM pg_stat_activity "
            "WHERE datname = %s AND pid <> pg_backend_pid()",
            (dbname,),
        )
        return int(result or 0)

    def active_connections(self, dbname: str) -> int:
        result = self._query_one(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
            (dbname,),
        )
        return int(result or 0)

    def drop_db(self, dbname: str) -> None:
        self.terminate_connections(dbname)
        self._execute(
            pgsql.SQL("DROP DATABASE {}").format(pgsql.Identifier(dbname))
        )

    def drop_schema(self, dbname: str, schema: str) -> None:
        self._execute(
            pgsql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(pgsql.Identifier(schema)),
            dbname=dbname,
        )

    def create_schema(self, dbname: str, schema: str) -> None:
        self._execute(
            pgsql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(pgsql.Identifier(schema)),
            dbname=dbname,
        )

    def create_db(self, dbname: str, owner: str | None = None) -> None:
        if owner:
            stmt = pgsql.SQL("CREATE DATABASE {} OWNER {}").format(
                pgsql.Identifier(dbname), pgsql.Identifier(owner)
            )
        else:
            stmt = pgsql.SQL("CREATE DATABASE {}").format(pgsql.Identifier(dbname))
        self._execute(stmt)

    # ──────────────────────────────────────────────────────────────
    #  Role helpers
    # ──────────────────────────────────────────────────────────────

    def role_exists(self, role: str) -> bool:
        return (
            self._query_one("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)) == "1"
        )

    def create_role(
        self,
        role: str,
        *,
        superuser: bool = False,
        can_login: bool = True,
        password: str | None = None,
    ) -> None:
        """Create a PostgreSQL role using safe identifier quoting."""
        attrs: list[pgsql.Composable] = []
        attrs.append(pgsql.SQL("SUPERUSER" if superuser else "NOSUPERUSER NOCREATEDB NOCREATEROLE"))
        attrs.append(pgsql.SQL("LOGIN" if can_login else "NOLOGIN"))

        stmt = pgsql.SQL("CREATE ROLE {} WITH ").format(pgsql.Identifier(role)) + pgsql.SQL(" ").join(attrs)

        if password:
            stmt = stmt + pgsql.SQL(" PASSWORD {}").format(pgsql.Literal(password))

        self._execute(stmt)

    # ──────────────────────────────────────────────────────────────
    #  Stats helpers
    # ──────────────────────────────────────────────────────────────

    def detach_tables(self, dbname: str, tables: list[tuple[str, str]]) -> list[str]:
        """
        Drop *tables* (``(schema, name)`` pairs) so an incremental dump can recreate them.

        Foreign keys that other tables hold onto the dropped ones are remembered and returned as
        ``ALTER TABLE … ADD CONSTRAINT`` statements, and so are the views and materialized views that
        read from them (directly or through other views): their definitions, owners, grants, comments and
        materialized-view indexes. :meth:`reattach_tables` replays them once the tables are back.
        Refuses only when something other than a view (a rule on a table) depends on a table.
        """
        if not tables:
            return []
        with self._connect(dbname, autocommit=True) as conn, conn.cursor() as cur:
            oids: list[int] = []
            for schema, name in tables:
                cur.execute("SELECT to_regclass(%s)::oid", (pgsql.Identifier(schema, name).as_string(conn),))
                row = cur.fetchone()
                if row and row[0] is not None:
                    oids.append(int(row[0]))
            if not oids:
                return []

            view_statements = self._capture_dependent_views(conn, cur, oids)

            cur.execute(
                "SELECT conrelid::regclass::text, conname, pg_get_constraintdef(oid) "
                "FROM pg_constraint WHERE contype = 'f' AND confrelid = ANY(%s) AND conrelid <> ALL(%s)",
                (oids, oids),
            )
            fk_statements = [
                f"ALTER TABLE {rel} ADD CONSTRAINT {pgsql.Identifier(con).as_string(conn)} {definition}"
                for rel, con, definition in cur.fetchall()
            ]

            for schema, name in tables:
                cur.execute(pgsql.SQL("DROP TABLE IF EXISTS {} CASCADE").format(pgsql.Identifier(schema, name)))
        return fk_statements + view_statements

    @staticmethod
    def _capture_dependent_views(conn, cur, oids: list[int]) -> list[str]:
        """Statements that re-create every view / materialized view that depends on the tables *oids*."""
        cur.execute(
            "WITH RECURSIVE dep(oid, depth) AS ("
            " SELECT r.ev_class, 1 FROM pg_depend d"
            "  JOIN pg_rewrite r ON r.oid = d.objid AND d.classid = 'pg_rewrite'::regclass"
            "  WHERE d.refclassid = 'pg_class'::regclass AND d.refobjid = ANY(%s) AND r.ev_class <> ALL(%s)"
            " UNION"
            " SELECT r.ev_class, dep.depth + 1 FROM dep"
            "  JOIN pg_depend d ON d.refclassid = 'pg_class'::regclass AND d.refobjid = dep.oid"
            "  JOIN pg_rewrite r ON r.oid = d.objid AND d.classid = 'pg_rewrite'::regclass"
            "  WHERE r.ev_class <> dep.oid"
            ") "
            "SELECT c.oid, n.nspname, c.relname, c.relkind, pg_get_userbyid(c.relowner), c.relispopulated, "
            " c.reloptions, pg_get_viewdef(c.oid, true), obj_description(c.oid, 'pg_class') "
            "FROM (SELECT oid, max(depth) AS depth FROM dep GROUP BY oid) x "
            "JOIN pg_class c ON c.oid = x.oid JOIN pg_namespace n ON n.oid = c.relnamespace "
            "ORDER BY x.depth, n.nspname, c.relname",
            (oids, oids),
        )
        found = cur.fetchall()
        blocked = sorted(f"{row[1]}.{row[2]}" for row in found if row[3] not in ("v", "m"))
        if blocked:
            raise PgError(
                f"Cannot replace tables from an incremental dump: rule(s) on {', '.join(blocked)} depend on them. "
                "Restore a full backup instead."
            )

        statements: list[str] = []
        for oid, schema, name, kind, owner, populated, options, definition, comment in found:
            qualified = pgsql.Identifier(schema, name).as_string(conn)
            keyword = "MATERIALIZED VIEW" if kind == "m" else "VIEW"
            with_opts = f" WITH ({', '.join(options)})" if options else ""
            body = str(definition).rstrip().rstrip(";")
            tail = ("" if populated else " WITH NO DATA") if kind == "m" else ""
            statements.append(f"CREATE {keyword} {qualified}{with_opts} AS {body}{tail}")
            if kind == "m":
                cur.execute("SELECT pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid = %s ORDER BY 1", (oid,))
                statements.extend(str(r[0]) for r in cur.fetchall())
            statements.append(f"ALTER {keyword} {qualified} OWNER TO {pgsql.Identifier(owner).as_string(conn)}")
            cur.execute(
                "SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END, "
                "a.privilege_type, a.is_grantable FROM pg_class c, aclexplode(c.relacl) a "
                "WHERE c.oid = %s AND a.grantee <> c.relowner ORDER BY 1, 2",
                (oid,),
            )
            for grantee, privilege, grantable in cur.fetchall():
                who = "PUBLIC" if grantee == "PUBLIC" else pgsql.Identifier(grantee).as_string(conn)
                statements.append(
                    f"GRANT {privilege} ON {qualified} TO {who}" + (" WITH GRANT OPTION" if grantable else "")
                )
            if comment:
                statements.append(f"COMMENT ON {keyword} {qualified} IS {pgsql.Literal(comment).as_string(conn)}")
        return statements

    def reattach_tables(self, dbname: str, fk_statements: list[str]) -> None:
        """Re-create the foreign keys and views :meth:`detach_tables` had to drop."""
        if not fk_statements:
            return
        with self._connect(dbname, autocommit=True) as conn, conn.cursor() as cur:
            for statement in fk_statements:
                try:
                    cur.execute(statement)  # type: ignore[arg-type]
                except psycopg.Error as exc:
                    # Owner, grants and comments are cosmetic next to the object itself: warn, never fail the restore.
                    if statement.startswith(("GRANT ", "COMMENT ON ")) or " OWNER TO " in statement:
                        warn(f"could not apply `{statement[:80]}` after the incremental restore: {exc}")
                        continue
                    raise PgError(f"Could not recreate an object after incremental restore: {exc}") from exc

    def ensure_schemas(self, dbname: str, schemas: list[str]) -> None:
        """
        Create any schemas that don't already exist in the target database.

        Called before pg_restore so that schema-qualified objects can be restored
        even when the dump's own CREATE SCHEMA statement hasn't run yet (e.g. when
        restoring a subset of objects with -n, pg_restore may encounter table
        references before it processes the SCHEMA entry).
        """
        with self._connect(dbname, autocommit=True) as conn:
            with conn.cursor() as cur:
                for schema in schemas:
                    cur.execute(
                        pgsql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                            pgsql.Identifier(schema)
                        )
                    )

    def remap_schema(self, src: str, dst: str, dbname: str) -> None:
        """
        Move all objects from src schema into dst on the target database.

        If dst does not exist: ALTER SCHEMA RENAME is used atomically.

        If dst already exists (e.g. remapping fuelrod into public): each object
        type is moved with ALTER ... SET SCHEMA, then src is dropped.

        Move order matters:
          1. Functions/procedures first — triggers reference functions by OID and
             survive the move automatically; functions must leave src before
             DROP RESTRICT checks for dependents.
          2. Tables — triggers follow their table, no extra step needed.
          3. Sequences — may be owned by table columns; moved after tables.
          4. Views.
        """
        dst_exists = self._query_one(
            "SELECT COUNT(*) FROM pg_namespace WHERE nspname = %s", (dst,), dbname=dbname
        ) != "0"

        with self._connect(dbname, autocommit=True) as conn:
            with conn.cursor() as cur:
                if not dst_exists:
                    cur.execute(
                        pgsql.SQL("ALTER SCHEMA {} RENAME TO {}").format(
                            pgsql.Identifier(src), pgsql.Identifier(dst)
                        )
                    )
                    return

                # 1. Functions and procedures.
                # pg_get_function_identity_arguments returns canonical arg types
                # from pg_catalog — safe to interpolate as literal SQL for the
                # argument list, which cannot be parameterised.
                for sig in self._query_col(
                    "SELECT p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')'"
                    " FROM pg_proc p"
                    " JOIN pg_namespace n ON n.oid = p.pronamespace"
                    " WHERE n.nspname = %s",
                    (src,), dbname=dbname,
                ):
                    paren = sig.index("(")
                    func_name = sig[:paren]
                    func_args = sig[paren:]  # e.g. "(integer, text)"
                    cur.execute(
                        pgsql.SQL("ALTER ROUTINE {}.{}{} SET SCHEMA {}").format(
                            pgsql.Identifier(src),
                            pgsql.Identifier(func_name),
                            pgsql.SQL(func_args),
                            pgsql.Identifier(dst),
                        )
                    )
                # 2. Tables (triggers follow their table automatically).
                for table in self._query_col(
                    "SELECT tablename FROM pg_tables WHERE schemaname = %s",
                    (src,), dbname=dbname,
                ):
                    cur.execute(
                        pgsql.SQL("ALTER TABLE {}.{} SET SCHEMA {}").format(
                            pgsql.Identifier(src), pgsql.Identifier(table), pgsql.Identifier(dst)
                        )
                    )
                # 3. Sequences.
                for seq in self._query_col(
                    "SELECT sequencename FROM pg_sequences WHERE schemaname = %s",
                    (src,), dbname=dbname,
                ):
                    cur.execute(
                        pgsql.SQL("ALTER SEQUENCE {}.{} SET SCHEMA {}").format(
                            pgsql.Identifier(src), pgsql.Identifier(seq), pgsql.Identifier(dst)
                        )
                    )
                # 4. Views.
                for view in self._query_col(
                    "SELECT viewname FROM pg_views WHERE schemaname = %s",
                    (src,), dbname=dbname,
                ):
                    cur.execute(
                        pgsql.SQL("ALTER VIEW {}.{} SET SCHEMA {}").format(
                            pgsql.Identifier(src), pgsql.Identifier(view), pgsql.Identifier(dst)
                        )
                    )
                cur.execute(
                    pgsql.SQL("DROP SCHEMA IF EXISTS {} RESTRICT").format(
                        pgsql.Identifier(src)
                    )
                )


    def get_table_count(self, dbname: str, schema: str | None = None) -> str:
        """Return count of user tables, optionally filtered to a schema."""
        try:
            if schema:
                return self._query_one(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = %s",
                    (schema,),
                    dbname=dbname,
                )
            return self._query_one(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
                dbname=dbname,
            )
        except (PgError, psycopg.Error):
            return "?"
