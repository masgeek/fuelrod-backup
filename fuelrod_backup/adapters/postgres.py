"""PostgreSQL adapter — thin wrapper around PgRunner."""

from __future__ import annotations

from pathlib import Path

from ..config import Config
from ..runner import PgRunner
from .base import DbAdapter


def _table_pattern(qualified: str) -> str:
    """
    A ``schema.table`` name as a pg_dump ``-t`` pattern.

    pg_dump matches a bare name only against the search path, so a table in another schema is
    "not found" and the dump comes out empty. Each part is double-quoted so that case, dots and
    the pattern characters ``*`` and ``?`` inside a name are taken literally.
    """
    schema, _, table = qualified.rpartition(".")
    quote = lambda part: '"' + part.replace('"', '""') + '"'  # noqa: E731
    return f"{quote(schema)}.{quote(table)}" if schema else quote(table)


class PostgresAdapter(DbAdapter):
    supports_schemas: bool = True
    supports_roles: bool = True
    supports_toc: bool = True
    supports_schema_drop: bool = True
    supports_schema_create: bool = True
    supports_incremental: bool = True
    incremental_kind: str = "tables"
    dump_extension: str = ".dump"

    def __init__(self, cfg: Config) -> None:
        self._cfg = cfg
        self._runner = PgRunner(cfg)

    # ── mandatory ──────────────────────────────────────────────────

    def check_connection(self) -> None:
        self._runner.check_connection()

    def list_databases(self) -> list[str]:
        return self._runner.list_databases()

    def backup_db(
        self,
        dbname: str,
        out_file: Path,
        *,
        include_schemas: list[str],
        exclude_schemas: list[str],
    ) -> None:
        """Run pg_dump in custom format, streaming output to *out_file*.

        Schema filtering is intentionally NOT applied at dump time.
        Passing -n/-N to pg_dump causes ACL entries to be stored as
        "schema.TABLE tablename", which prevents pg_restore from correctly
        restoring sequences, constraints, indexes, and ACLs.
        Schema selection is handled at restore time via pg_restore -n.
        """
        base_args = [
            "-U", self._cfg.user,
            "-h", self._cfg.host,
            "-p", str(self._cfg.port),
            "-F", "c",
            "-b",
            dbname,
        ]

        with out_file.open("wb") as f_out:
            self._runner.pg_dump(*base_args, stdout=f_out.fileno())

    def incremental_prerequisites(self) -> list[tuple[str, str, str]]:
        """Changed-table detection reads pg_stat_user_tables, which only moves while track_counts is on."""
        value = self._runner._query_one("SHOW track_counts").strip().lower()  # noqa: SLF001
        if value == "on":
            return [("ok", "track_counts is on (table change counters are collected)", "")]
        return [(
            "fail", f"track_counts is {value or 'unknown'}: table change counters are not collected",
            "Set track_counts = on in postgresql.conf and reload the server.",
        )]

    def table_change_signature(self, dbname: str) -> dict[str, int]:
        """
        Per-table change counter from pg_stat_user_tables.

        The counter is the cumulative (inserts + updates + deletes) since the
        last stats reset, so it only ever moves forward within a stats epoch.
        After a stats reset every table looks changed, which degrades to a full
        dump — safe, never wrong.
        """
        return self._runner.table_change_signature(dbname)

    def backup_tables(
        self,
        dbname: str,
        out_file: Path,
        tables: list[str],
    ) -> None:
        """
        Dump only *tables* (schema + data) into *out_file*.

        Each table is passed with -t so the dump is self-contained for those
        tables. DDL-only changes to *other* objects are NOT captured — an
        incremental dump is additive on top of its base, never a replacement.
        """
        if not tables:
            raise ValueError("backup_tables requires at least one table")

        args = [
            "-U", self._cfg.user,
            "-h", self._cfg.host,
            "-p", str(self._cfg.port),
            "-F", "c",
            "-b",
            dbname,
        ]
        for table in tables:
            args += ["-t", _table_pattern(table)]

        with out_file.open("wb") as f_out:
            self._runner.pg_dump(*args, stdout=f_out.fileno())

    def restore_db(
        self,
        dbname: str,
        dump_file: Path,
        *,
        schemas: list[str],
        no_owner: bool,
    ) -> None:
        """Restore a custom-format dump.  The caller is responsible for building
        the full restore_args list; this method is not used directly by restore.py
        (restore.py calls _execute_restore for PG because it needs fine-grained
        control over scope / clean / jobs arguments)."""
        import gzip
        import shutil
        import tempfile

        extra: list[str] = []
        if no_owner:
            extra += ["--no-owner", "--no-privileges"]
        for s in schemas:
            extra += ["-n", s]

        base_args = [
            "-U", self._cfg.user,
            "-h", self._cfg.host,
            "-p", str(self._cfg.port),
            "-d", dbname,
            "-v",
        ] + extra

        if dump_file.suffix == ".gz":
            with tempfile.NamedTemporaryFile(suffix=".dump", delete=False) as tmp_file:
                tmp = Path(tmp_file.name)
            try:
                with gzip.open(dump_file, "rb") as gz_in, tmp.open("wb") as f_out:
                    shutil.copyfileobj(gz_in, f_out)
                with tmp.open("rb") as f_in:
                    self._runner.pg_restore(*base_args, stdin=f_in.fileno())
            finally:
                if tmp.exists():
                    tmp.unlink()
        else:
            with dump_file.open("rb") as f_in:
                self._runner.pg_restore(*base_args, stdin=f_in.fileno())

    # ── optional ───────────────────────────────────────────────────

    def get_db_size(self, dbname: str) -> str:
        return self._runner.get_db_size(dbname)

    def get_user_schemas(self, dbname: str) -> list[str]:
        return self._runner.get_user_schemas(dbname)

    def db_exists(self, dbname: str) -> bool:
        return self._runner.db_exists(dbname)

    def drop_db(self, dbname: str) -> None:
        self._runner.drop_db(dbname)

    def create_db(self, dbname: str, owner: str | None = None) -> None:
        self._runner.create_db(dbname, owner)

    def terminate_connections(self, dbname: str) -> int:
        return self._runner.terminate_connections(dbname)

    def active_connections(self, dbname: str) -> int:
        return self._runner.active_connections(dbname)

    # ── PG-specific extras exposed for restore.py ──────────────────

    def read_toc(self, dump_file: Path) -> str:
        return self._runner.read_toc(dump_file)

    def role_exists(self, role: str) -> bool:
        return self._runner.role_exists(role)

    def create_role(
        self,
        role: str,
        *,
        superuser: bool = False,
        can_login: bool = True,
        password: str | None = None,
    ) -> None:
        self._runner.create_role(role, superuser=superuser, can_login=can_login, password=password)

    def detach_tables(self, dbname: str, tables: list[tuple[str, str]]) -> list[str]:
        return self._runner.detach_tables(dbname, tables)

    def reattach_tables(self, dbname: str, fk_statements: list[str]) -> None:
        self._runner.reattach_tables(dbname, fk_statements)

    def ensure_schemas(self, dbname: str, schemas: list[str]) -> None:
        self._runner.ensure_schemas(dbname, schemas)

    def remap_schema(self, src: str, dst: str, dbname: str) -> None:
        self._runner.remap_schema(src, dst, dbname)

    def drop_schema(self, dbname: str, schema: str) -> None:
        self._runner.drop_schema(dbname, schema)

    def create_schema(self, dbname: str, schema: str) -> None:
        self._runner.create_schema(dbname, schema)

    def get_table_count(self, dbname: str, schema: str | None = None) -> str:
        return self._runner.get_table_count(dbname, schema)
