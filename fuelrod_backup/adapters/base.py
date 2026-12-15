"""Abstract base class for all database adapters."""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path


class IncrementalUnavailable(RuntimeError):
    """An incremental artifact cannot be produced; take a full dump instead."""


class DbAdapter(ABC):
    """
    Common interface for backup/restore across database engines.

    Capability flags (adapters override as needed):
      supports_schemas  – engine has named schemas inside a database (PG, MSSQL)
      supports_roles    – engine has role/ownership semantics readable from dump (PG)
      supports_toc      – engine can read a table-of-contents from the dump (PG)
      supports_incremental – engine can take an incremental backup
      supports_schema_sizes – schema_sizes() reports per-schema sizes (used to find incremental candidates)
      incremental_kind  – how it does so: "tables" (PG), "differential" (MSSQL),
                          "binlog" (MariaDB)
      dump_extension    – default file extension for dump files
    """

    supports_schemas: bool = False
    supports_roles: bool = False
    supports_toc: bool = False
    supports_schema_drop: bool = False
    supports_schema_create: bool = False
    supports_incremental: bool = False
    incremental_kind: str = ""
    supports_schema_sizes: bool = False
    dump_extension: str = ".dump"

    # ──────────────────────────────────────────────────────────────
    #  Mandatory — every adapter must implement these
    # ──────────────────────────────────────────────────────────────

    @abstractmethod
    def check_connection(self) -> None:
        """Verify connectivity; raise a descriptive error on failure."""

    @abstractmethod
    def list_databases(self) -> list[str]:
        """Return sorted list of non-system database names."""

    @abstractmethod
    def backup_db(
        self,
        dbname: str,
        out_file: Path,
        *,
        include_schemas: list[str],
        exclude_schemas: list[str],
    ) -> None:
        """Dump *dbname* to *out_file*."""

    def dump_is_compressed(self) -> bool:
        """True when the engine's own dump is already compressed, so gzip on top would only cost time."""
        return False

    def table_change_signature(self, dbname: str) -> dict[str, int]:
        """Return {table: change_counter} for *dbname* (empty if unsupported)."""
        return {}

    def backup_tables(
        self,
        dbname: str,
        out_file: Path,
        tables: list[str],
    ) -> None:
        """Dump only *tables* (and their data) into *out_file*."""
        raise NotImplementedError(f"{type(self).__name__} does not support incremental dumps")

    # ── incremental hooks (see incremental_kind) ──────────────────

    def incremental_prerequisites(self) -> list[tuple[str, str, str]]:
        """Server-wide requirements of the incremental strategy as ``(status, message, hint)`` rows.

        *status* is ``ok`` or ``fail``; a ``fail`` means every run would fall back to a full dump.
        """
        return []

    def incremental_blocker(self, dbname: str) -> str | None:
        """Why *dbname* specifically can never take increments (a reason), or None when it can."""
        return None

    def incremental_state_after_full(self, dbname: str, dump_file: Path) -> dict:
        """Engine state captured from a full dump (binlog coordinates, base LSN …)."""
        return {}

    def can_incremental(self, dbname: str, state: dict) -> bool:
        """Whether an increment can be taken on top of *state* right now."""
        return True

    def incremental_pending(self, dbname: str, state: dict) -> bool:
        """Whether anything changed since *state*; False means the run can be skipped."""
        return True

    def backup_incremental(
        self,
        dbname: str,
        out_file: Path,
        *,
        base_file: Path,
        state: dict,
    ) -> dict:
        """Write an increment to *out_file* and return state fields to merge."""
        raise NotImplementedError(f"{type(self).__name__} does not support incremental backups")

    def detach_tables(self, dbname: str, tables: list[tuple[str, str]]) -> list[str]:
        """Drop *tables* ahead of an incremental re-restore; returns state for :meth:`reattach_tables`."""
        return []

    def reattach_tables(self, dbname: str, fk_statements: list[str]) -> None:
        """Undo the side effects of :meth:`detach_tables` (re-create dropped foreign keys)."""

    def restore_chain(
        self,
        dbname: str,
        base_file: Path,
        increments: list[Path],
        *,
        schemas: list[str],
        no_owner: bool,
    ) -> None:
        """Restore *base_file* then layer *increments* on top, oldest first."""
        self.restore_db(dbname, base_file, schemas=schemas, no_owner=no_owner)
        for increment in increments:
            self.restore_db(dbname, increment, schemas=schemas, no_owner=no_owner)

    @abstractmethod
    def restore_db(
        self,
        dbname: str,
        dump_file: Path,
        *,
        schemas: list[str],
        no_owner: bool,
    ) -> None:
        """Restore *dump_file* into *dbname*."""

    # ──────────────────────────────────────────────────────────────
    #  Optional — sensible defaults; adapters override what they need
    # ──────────────────────────────────────────────────────────────

    def get_db_size(self, dbname: str) -> str:
        return "?"

    def get_table_count(self, dbname: str, schema: str | None = None) -> str:
        return "?"

    def schema_sizes(self, dbname: str) -> dict[str, int]:
        """Size in bytes of each user schema; engines without ``supports_schema_sizes`` return nothing."""
        return {}

    def get_user_schemas(self, dbname: str) -> list[str]:
        return []

    def db_exists(self, dbname: str) -> bool:
        return False

    def drop_db(self, dbname: str) -> None:
        raise NotImplementedError(f"{type(self).__name__} does not support drop_db")

    def create_db(self, dbname: str, owner: str | None = None) -> None:
        raise NotImplementedError(f"{type(self).__name__} does not support create_db")

    def terminate_connections(self, dbname: str) -> int:
        return 0

    def active_connections(self, dbname: str) -> int:
        """Number of other sessions currently connected to *dbname* (0 when unknown)."""
        return 0

    def drop_schema(self, dbname: str, schema: str) -> None:
        raise NotImplementedError(f"{type(self).__name__} does not support drop_schema")

    def create_schema(self, dbname: str, schema: str) -> None:
        raise NotImplementedError(f"{type(self).__name__} does not support create_schema")

    def role_exists(self, role: str) -> bool:
        raise NotImplementedError(f"{type(self).__name__} does not support role_exists")

    def create_role(
        self,
        role: str,
        *,
        superuser: bool,
        can_login: bool,
        password: str | None,
    ) -> None:
        raise NotImplementedError(f"{type(self).__name__} does not support create_role")
