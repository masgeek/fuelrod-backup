"""`move-schema`: move one PostgreSQL schema from one database to another on the same server.

Steps (the source is never touched until the copy is verified):

1. pre-flight: the schema exists, the target database is there (or ``--create-db``), the target has no such schema,
   nothing the schema needs lives in another schema (foreign keys out, extensions owned by the schema);
2. a safety dump of just that schema is written under ``BASE_DIR/postgres/<source>/schema-moves/``;
3. the dump is restored into the target database;
4. every table is compared (table list and exact row counts) between source and target;
5. only then, and only when asked, the schema is dropped from the source. First a rolled-back
   ``DROP SCHEMA ... CASCADE`` lists everything that would go with it; if that includes objects outside the schema
   (a view or foreign key in another schema, say) the drop is refused.

A failed restore removes the schema it created in the target again.

The schema can arrive under another name (``new_name``, e.g. ``workflow`` → ``public``): it is restored under its own
name and then renamed. A schema of the final name that already exists in the target is replaced only if it is empty
(a fresh database's ``public``); otherwise the move is refused.
"""

from __future__ import annotations

import re
import subprocess
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg import sql as pgsql

from .config import Config, DbType

_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_$-]{0,62}$")


class MoveError(RuntimeError):
    """The move cannot be done, or stopped part-way; the message says what state things are left in."""


class MoveAborted(MoveError):
    """The user declined at a confirmation; nothing was changed."""


@dataclass
class MoveReport:
    schema: str
    source: str
    target: str
    target_schema: str = ""
    tables: dict[str, int] = field(default_factory=dict)  # table -> row count at the source
    problems: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    safety_dump: str | None = None
    created_database: bool = False
    copied: bool = False
    verified: bool = False
    dropped_source: bool = False
    dry_run: bool = False

    def to_dict(self) -> dict:
        return {
            "command": "move-schema", "schema": self.schema, "source": self.source, "target": self.target,
            "target_schema": self.target_schema or self.schema,
            "tables": self.tables, "rows": sum(self.tables.values()), "problems": self.problems,
            "warnings": self.warnings, "safety_dump": self.safety_dump, "created_database": self.created_database,
            "copied": self.copied, "verified": self.verified, "dropped_source": self.dropped_source,
            "dry_run": self.dry_run,
        }


def check_name(name: str, label: str) -> str:
    if not _NAME.match(name or ""):
        raise MoveError(f"Invalid {label} {name!r}: use letters, digits, underscore, hyphen or $.")
    return name


class Ops:
    """The few catalog queries the move needs, on top of a ``PgRunner`` (replaced by a fake in the tests)."""

    def __init__(self, runner) -> None:
        self.r = runner

    def schema_exists(self, db: str, schema: str) -> bool:
        return self.r._query_one("SELECT count(*) FROM pg_namespace WHERE nspname = %s", (schema,), dbname=db) != "0"

    def tables(self, db: str, schema: str) -> list[str]:
        return self.r._query_col(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') ORDER BY 1", (schema,), dbname=db,
        )

    def foreign_keys_out(self, db: str, schema: str) -> list[str]:
        """Tables in *schema* that reference a table in another schema."""
        return self.r._query_col(
            "SELECT c.relname || ' -> ' || rn.nspname || '.' || rc.relname "
            "FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_class rc ON rc.oid = k.confrelid JOIN pg_namespace rn ON rn.oid = rc.relnamespace "
            "WHERE k.contype = 'f' AND n.nspname = %s AND rn.nspname <> %s ORDER BY 1", (schema, schema), dbname=db,
        )

    def foreign_keys_in(self, db: str, schema: str) -> list[str]:
        """Tables in other schemas that reference a table in *schema*."""
        return self.r._query_col(
            "SELECT n.nspname || '.' || c.relname || ' -> ' || rc.relname "
            "FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_class rc ON rc.oid = k.confrelid JOIN pg_namespace rn ON rn.oid = rc.relnamespace "
            "WHERE k.contype = 'f' AND rn.nspname = %s AND n.nspname <> %s ORDER BY 1", (schema, schema), dbname=db,
        )

    def extensions_in(self, db: str, schema: str) -> list[str]:
        return self.r._query_col(
            "SELECT e.extname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace "
            "WHERE n.nspname = %s ORDER BY 1", (schema,), dbname=db,
        )

    def row_counts(self, db: str, schema: str, tables: list[str]) -> dict[str, int]:
        counts: dict[str, int] = {}
        with self.r._connect(db) as conn, conn.cursor() as cur:
            for table in tables:
                cur.execute(pgsql.SQL("SELECT count(*) FROM {}.{}").format(
                    pgsql.Identifier(schema), pgsql.Identifier(table)))
                counts[table] = int(cur.fetchone()[0])
        return counts

    def outside_dependents(self, db: str, schema: str) -> list[str]:
        """
        Objects outside *schema* that ``DROP SCHEMA ... CASCADE`` would also destroy.

        PostgreSQL names every cascaded object in the NOTICE detail; the statement runs in a transaction that is
        rolled back. A list cut off by PostgreSQL's own limit counts as a dependent, so the caller refuses.
        """
        notices: list[str] = []
        with self.r._connect(db) as conn:
            conn.add_notice_handler(lambda d: notices.append(f"{d.message_primary}\n{d.message_detail or ''}"))
            try:
                with conn.cursor() as cur:
                    cur.execute(pgsql.SQL("DROP SCHEMA {} CASCADE").format(pgsql.Identifier(schema)))
            finally:
                conn.rollback()
        mine = (f"{schema}.", f'"{schema}".')
        found: list[str] = []
        for text in notices:
            for line in text.splitlines():
                line = line.strip()
                if line.startswith("drop cascades to "):
                    line = line[len("drop cascades to "):]
                if not line or re.match(r"^\d+ other objects?$", line):
                    continue  # the summary line; the objects themselves follow as detail lines
                if re.match(r"^and \d+ other objects", line):
                    found.append("more objects than PostgreSQL lists (the list is cut off)")
                elif not any(m in line for m in mine) and line != f"schema {schema}":
                    found.append(line)
        return found

    def schema_is_empty(self, db: str, schema: str) -> bool:
        """No tables, views, sequences, functions or standalone types in *schema*."""
        return self.r._query_one(
            "SELECT (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid) "
            "+ (SELECT count(*) FROM pg_proc p WHERE p.pronamespace = n.oid) "
            "+ (SELECT count(*) FROM pg_type t "
            "WHERE t.typnamespace = n.oid AND t.typrelid = 0 AND t.typcategory <> 'A') "
            "FROM pg_namespace n WHERE n.nspname = %s", (schema,), dbname=db,
        ) == "0"

    def functions_naming(self, db: str, schema: str) -> list[str]:
        """Functions in *schema* whose body spells out ``schema.`` (such text does not follow a rename)."""
        return self.r._query_col(
            "SELECT p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = %s AND p.prosrc ILIKE %s ORDER BY 1", (schema, f"%{schema}.%"), dbname=db,
        )

    def rename_schema(self, db: str, old: str, new: str) -> None:
        self.r._execute(
            pgsql.SQL("ALTER SCHEMA {} RENAME TO {}").format(pgsql.Identifier(old), pgsql.Identifier(new)), dbname=db,
        )

    def drop_restrict(self, db: str, schema: str) -> None:
        self.r._execute(pgsql.SQL("DROP SCHEMA {} RESTRICT").format(pgsql.Identifier(schema)), dbname=db)

    def create_extension(self, db: str, extension: str, schema: str) -> None:
        self.r._execute(
            pgsql.SQL("CREATE EXTENSION IF NOT EXISTS {} SCHEMA {}").format(
                pgsql.Identifier(extension), pgsql.Identifier(schema)),
            dbname=db,
        )

    def restore_into_existing_schema(self, cfg: Config, db: str, dump: Path, schema: str, no_owner: bool) -> None:
        """
        pg_restore with the dump's own ``CREATE SCHEMA`` (and extension) entries left out, for a target whose schema
        already exists because an extension was created in it first. Needs a host-side pg_restore (-L reads a file).
        """
        import tempfile

        entry = re.compile(rf"\bSCHEMA - {re.escape(schema)}\b|\bEXTENSION\b")
        kept = [ln for ln in self.r.read_toc(dump).splitlines() if not ln.startswith(";") and not entry.search(ln)]
        with tempfile.NamedTemporaryFile("w", suffix=".list", delete=False, encoding="utf-8") as fh:
            fh.write("\n".join(kept) + "\n")
            listing = Path(fh.name)
        try:
            args = ["-U", cfg.user, "-h", cfg.host, "-p", str(cfg.port), "-d", db, "-L", str(listing)]
            if no_owner:
                args += ["--no-owner", "--no-privileges"]
            self.r.pg_restore(*args, str(dump))
        finally:
            listing.unlink(missing_ok=True)

    def create_schema(self, db: str, schema: str) -> None:
        self.r._execute(pgsql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(pgsql.Identifier(schema)), dbname=db)

    def drop_cascade(self, db: str, schema: str) -> None:
        self.r._execute(pgsql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(pgsql.Identifier(schema)), dbname=db)

    def dump_schema(self, cfg: Config, db: str, schema: str, out_file: Path) -> None:
        connect = ["-U", cfg.user, "-h", cfg.host, "-p", str(cfg.port)]
        with out_file.open("wb") as f_out:
            self.r.pg_dump(*connect, "-F", "c", "-n", schema, "-b", db, stdout=f_out.fileno())


def preflight(
    ops: Ops, adapter, schema: str, source: str, target: str, *, create_db: bool, resume: bool = False,
    new_name: str | None = None, can_recreate_extensions: bool = True,
) -> MoveReport:
    """Everything that can be checked without changing anything."""
    final = new_name or schema
    rep = MoveReport(schema, source, target, final)
    if source == target:
        rep.problems.append("the source and the target database are the same")
        return rep
    databases = adapter.list_databases()
    if source not in databases:
        rep.problems.append(f"source database {source!r} does not exist")
        return rep
    if not ops.schema_exists(source, schema):
        rep.problems.append(f"schema {schema!r} does not exist in {source}")
        return rep
    target_exists = target in databases
    if not target_exists and not create_db:
        rep.problems.append(f"target database {target!r} does not exist (add --create-db to create it)")
    if target_exists and ops.schema_exists(target, final):
        if resume:
            rep.warnings.append(f"{target}.{final} already exists: it will be verified instead of copied again")
        elif ops.schema_is_empty(target, final):
            rep.warnings.append(f"{target}.{final} exists but is empty: it will be replaced")
        else:
            rep.problems.append(
                f"schema {final!r} already exists in {target} and is not empty; remove it first, "
                "or use --resume if it is the copy"
            )
    elif resume:
        rep.problems.append(f"--resume needs the copy in {target}, but {target}.{final} does not exist")
    if final != schema:
        if target_exists and not resume and ops.schema_exists(target, schema):
            rep.problems.append(
                f"{target} already has a schema named {schema!r}, and the copy needs that name while it is restored"
            )
        for fn in ops.functions_naming(source, schema)[:5]:
            rep.warnings.append(f"function {fn} mentions '{schema}.' in its body; update it after the rename")
        if final == "public":
            rep.warnings.append(
                "it arrives without privileges: GRANT USAGE ON SCHEMA public TO PUBLIC if other roles need it"
            )
    tables = ops.tables(source, schema)
    rep.tables = ops.row_counts(source, schema, tables)
    for fk in ops.foreign_keys_out(source, schema):
        rep.problems.append(f"foreign key to another schema ({fk}): it cannot be restored in {target}")
    for ext in ops.extensions_in(source, schema):
        if can_recreate_extensions:
            rep.warnings.append(f"extension {ext!r} lives in this schema: it is created again in the copy")
        else:
            rep.problems.append(f"extension {ext!r} lives in this schema; moving it needs a host-mode pg_restore")
    for fk in ops.foreign_keys_in(source, schema):
        rep.warnings.append(f"{fk}: another schema depends on this one; the source copy cannot be dropped")
    if not tables:
        rep.warnings.append("the schema has no tables (views, functions and sequences are still copied)")
    return rep


def verify(
    ops: Ops, source: str, target: str, schema: str, expected: dict[str, int], target_schema: str | None = None,
) -> list[str]:
    """Differences between the source tables and the copy (empty = identical table lists and row counts)."""
    schema = target_schema or schema
    found = ops.tables(target, schema)
    diffs = [f"table {t} is missing in {target}" for t in expected if t not in found]
    diffs += [f"table {t} exists only in {target}" for t in found if t not in expected]
    counts = ops.row_counts(target, schema, [t for t in found if t in expected])
    diffs += [f"{t}: {expected[t]} rows in {source}, {n} in {target}" for t, n in counts.items() if n != expected[t]]
    return diffs


def move_schema(
    cfg: Config, adapter, ops: Ops, schema: str, source: str, target: str, *,
    create_db: bool = False, drop_source: bool = False, keep_owner: bool = False, dry_run: bool = False,
    resume: bool = False, new_name: str | None = None, confirm_copy=None, confirm_drop=None, say=print,
) -> MoveReport:
    """Run the move. *confirm_copy* is asked after the pre-flight, *confirm_drop* before the source is dropped."""
    if cfg.db_type != DbType.POSTGRES:
        raise MoveError("move-schema works on PostgreSQL only")
    for name, label in ((schema, "schema"), (source, "source database"), (target, "target database")):
        check_name(name, label)
    if new_name:
        check_name(new_name, "new schema name")
    final = new_name or schema
    rep = preflight(
        ops, adapter, schema, source, target, create_db=create_db, resume=resume, new_name=new_name,
        can_recreate_extensions=not cfg.use_docker,
    )
    rep.dry_run = dry_run
    if rep.problems or dry_run:
        return rep
    if confirm_copy is not None and not confirm_copy(rep):
        raise MoveAborted("declined; nothing was changed")

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    folder = Path(cfg.backup_dir) / source / "schema-moves"
    folder.mkdir(parents=True, exist_ok=True)
    dump = folder / f"{source}_{schema}_{stamp}.dump"
    say(f"Safety dump of {source}.{schema} → {dump}")
    try:
        ops.dump_schema(cfg, source, schema, dump)
    except (subprocess.CalledProcessError, OSError) as exc:
        dump.unlink(missing_ok=True)
        raise MoveError(f"the safety dump failed, nothing was changed: {exc}") from exc
    rep.safety_dump = str(dump)

    if not resume:
        if target not in adapter.list_databases():
            say(f"Creating database {target}")
            adapter.create_db(target)
            rep.created_database = True
        replaced_empty = False
        if ops.schema_exists(target, final):
            if not ops.schema_is_empty(target, final):
                raise MoveError(f"{target}.{final} is not empty; nothing was changed")
            if final == schema:  # the restore needs this very name
                ops.drop_restrict(target, final)
                replaced_empty = True
        say(f"Restoring into {target}")
        try:
            extensions = ops.extensions_in(source, schema)
            if extensions:  # the copy's defaults and functions need them first, in the schema that is being moved
                ops.create_schema(target, schema)
                for ext in extensions:
                    ops.create_extension(target, ext, schema)
                ops.restore_into_existing_schema(cfg, target, dump, schema, not keep_owner)
            else:
                adapter.restore_db(target, dump, schemas=[], no_owner=not keep_owner)
        except (subprocess.CalledProcessError, OSError, psycopg.Error) as exc:
            ops.drop_cascade(target, schema)  # the schema did not exist before, so only our partial copy goes
            if replaced_empty:
                ops.create_schema(target, final)
            raise MoveError(
                f"the restore into {target} failed and its partial copy was removed; {source}.{schema} is untouched "
                f"(safety dump: {dump}): {exc}"
            ) from exc
        if final != schema:
            say(f"Renaming {target}.{schema} to {final}")
            try:
                if ops.schema_exists(target, final):  # an empty schema of that name (checked above)
                    ops.drop_restrict(target, final)
                ops.rename_schema(target, schema, final)
            except Exception as exc:  # noqa: BLE001 — the copy stays under its original name for a retry
                raise MoveError(
                    f"the copy is in {target} as {schema!r} but could not be renamed to {final!r}: "
                    f"{str(exc).strip().splitlines()[0]}; {source}.{schema} is untouched (safety dump: {dump})"
                ) from exc
    rep.copied = True

    say("Comparing tables and row counts")
    diffs = verify(ops, source, target, schema, rep.tables, final)
    if diffs:
        rep.problems += diffs
        raise MoveError(
            "the copy does not match the source, so nothing was dropped (both copies are kept): " + "; ".join(diffs)
        )
    rep.verified = True

    if drop_source:
        try:
            outside = ops.outside_dependents(source, schema)
        except Exception as exc:  # noqa: BLE001 — if it cannot be checked, it is not dropped
            outside = [f"could not check what depends on it: {str(exc).strip().splitlines()[0]}"]
        if outside:
            rep.warnings.append(
                f"{source}.{schema} was kept: dropping it would also remove " + "; ".join(outside[:5])
                + (f" and {len(outside) - 5} more" if len(outside) > 5 else "")
            )
        elif confirm_drop is None or confirm_drop(rep):
            try:
                ops.drop_cascade(source, schema)
            except Exception as exc:  # noqa: BLE001 — leave the verified copy and the source in place
                rep.warnings.append(f"{source}.{schema} was not dropped: {str(exc).strip().splitlines()[0]}")
            else:
                rep.dropped_source = True
    return rep
