"""End-to-end backup / restore / drill against real database servers."""

from __future__ import annotations

from pathlib import Path

import pytest

from fuelrod_backup.adapters import get_adapter
from fuelrod_backup.backup import run_backup
from fuelrod_backup.catalog import list_backups
from fuelrod_backup.restoretest import run_restore_test

pytestmark = pytest.mark.integration


def _pg_count(cfg, dbname: str) -> int:
    import psycopg

    with psycopg.connect(
        host=cfg.host, port=cfg.port, user=cfg.user, password=cfg.password, dbname=dbname
    ) as conn:
        return conn.execute("SELECT count(*) FROM items").fetchone()[0]


def _my_count(cfg, dbname: str) -> int:
    import pymysql

    conn = pymysql.connect(
        host=cfg.host, port=cfg.port, user=cfg.user, password=cfg.password, database=dbname
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM items")
            return cur.fetchone()[0]
    finally:
        conn.close()


class TestPostgres:
    def test_connection_and_listing(self, pg_cfg, pg_source):
        adapter = get_adapter(pg_cfg)
        adapter.check_connection()
        assert pg_source in adapter.list_databases()

    def test_backup_then_catalog(self, pg_cfg, pg_source):
        run_backup(pg_cfg, interactive=False, databases=[pg_source])
        entries = list_backups(pg_cfg.base_dir, ["postgres"], pg_source)
        assert len(entries) == 1 and entries[0].size > 0

    def test_backup_and_restore_roundtrip(self, pg_cfg, pg_source, db_name):
        from fuelrod_backup.restore import _execute_pg_restore_v2

        adapter = get_adapter(pg_cfg)
        run_backup(pg_cfg, interactive=False, databases=[pg_source])
        dump = list_backups(pg_cfg.base_dir, ["postgres"], pg_source)[0].file

        target = f"{db_name}_restored"
        adapter.create_db(target)
        try:
            _execute_pg_restore_v2(Path(dump), target, ["--no-owner", "--no-privileges"], pg_cfg)
            assert _pg_count(pg_cfg, target) == 3
        finally:
            adapter.drop_db(target)

    def test_restore_drill_passes(self, pg_cfg, pg_source):
        run_backup(pg_cfg, interactive=False, databases=[pg_source])
        assert run_restore_test(pg_cfg, database=pg_source) == 0

    def test_active_connection_detected(self, pg_cfg, pg_source):
        import psycopg

        adapter = get_adapter(pg_cfg)
        assert adapter.active_connections(pg_source) == 0
        with psycopg.connect(
            host=pg_cfg.host, port=pg_cfg.port, user=pg_cfg.user, password=pg_cfg.password, dbname=pg_source
        ):
            assert adapter.active_connections(pg_source) >= 1


class TestMariaDb:
    def test_connection_and_listing(self, my_cfg, my_source):
        adapter = get_adapter(my_cfg)
        adapter.check_connection()
        assert my_source in adapter.list_databases()

    def test_backup_and_restore_roundtrip(self, my_cfg, my_source, db_name):
        adapter = get_adapter(my_cfg)
        run_backup(my_cfg, interactive=False, databases=[my_source])
        entries = list_backups(my_cfg.base_dir, ["mariadb"], my_source)
        assert len(entries) == 1 and entries[0].size > 0

        target = f"{db_name}_restored"
        adapter.create_db(target)
        try:
            adapter.restore_db(target, Path(entries[0].file), schemas=[], no_owner=True)
            assert _my_count(my_cfg, target) == 3
        finally:
            adapter.drop_db(target)

    def test_restore_drill_passes(self, my_cfg, my_source):
        run_backup(my_cfg, interactive=False, databases=[my_source])
        assert run_restore_test(my_cfg, database=my_source) == 0


class TestPostgresIncremental:
    """A full dump plus a table-level increment must restore to the latest state, FKs intact."""

    def test_chain_restore_replaces_changed_tables_and_keeps_foreign_keys(self, pg_cfg, pg_source, tmp_path):
        import time

        import psycopg

        from fuelrod_backup.backup import _backup_one, incremental_chain
        from fuelrod_backup.restore import RestorePlan, _perform_restore

        def connect(dbname: str):
            return psycopg.connect(
                host=pg_cfg.host, port=pg_cfg.port, user=pg_cfg.user, password=pg_cfg.password,
                dbname=dbname, autocommit=True,
            )

        pg_cfg.incremental = True
        adapter = get_adapter(pg_cfg)
        with connect(pg_source) as conn:
            conn.execute("CREATE TABLE notes (id int PRIMARY KEY, item_id int REFERENCES items(id), body text)")
            conn.execute("INSERT INTO notes VALUES (1, 1, 'n1')")
        time.sleep(1.5)  # pg_stat counters are flushed asynchronously

        full = _backup_one(pg_source, pg_cfg, adapter)
        assert full is not None

        with connect(pg_source) as conn:
            conn.execute("INSERT INTO items (name) VALUES ('d')")  # items is referenced by notes
        time.sleep(1.5)
        increment = _backup_one(pg_source, pg_cfg, adapter)
        assert increment is not None and "_inc" in increment.name

        target = pg_source + "_r"
        with connect("postgres") as admin:
            admin.execute(f'CREATE DATABASE "{target}"')
        try:
            _perform_restore(
                pg_cfg, adapter, full, target,
                RestorePlan(toc=adapter.read_toc(full), role_args=["--no-owner"]),
                extra_files=incremental_chain(full.parent, full, adapter.incremental_kind),
                interactive=False, force=True,
            )
            with connect(target) as conn:
                assert conn.execute("SELECT count(*) FROM items").fetchone()[0] == 4
                assert conn.execute("SELECT count(*) FROM notes").fetchone()[0] == 1
                fks = conn.execute(
                    "SELECT count(*) FROM pg_constraint WHERE conrelid = 'notes'::regclass AND contype = 'f'"
                ).fetchone()[0]
                assert fks == 1
        finally:
            with connect("postgres") as admin:
                admin.execute(f'DROP DATABASE IF EXISTS "{target}" WITH (FORCE)')

    def test_views_over_a_replaced_table_are_recreated(self, pg_cfg, pg_source, tmp_path):
        """An increment drops and re-creates `items`; the views reading it (directly or via another view) survive."""
        import time

        import psycopg

        from fuelrod_backup.backup import _backup_one, incremental_chain
        from fuelrod_backup.restore import RestorePlan, _perform_restore

        def connect(dbname: str):
            return psycopg.connect(
                host=pg_cfg.host, port=pg_cfg.port, user=pg_cfg.user, password=pg_cfg.password,
                dbname=dbname, autocommit=True,
            )

        pg_cfg.incremental = True
        adapter = get_adapter(pg_cfg)
        with connect(pg_source) as conn:
            conn.execute("CREATE VIEW item_names AS SELECT id, name FROM items")
            conn.execute(
                "CREATE VIEW item_count WITH (security_barrier = true) AS SELECT count(*) AS n FROM item_names"
            )
            conn.execute("CREATE MATERIALIZED VIEW item_snapshot AS SELECT id FROM item_names")
            conn.execute("CREATE UNIQUE INDEX item_snapshot_id ON item_snapshot (id)")
            conn.execute("COMMENT ON VIEW item_names IS 'the names'")
        time.sleep(1.5)  # pg_stat counters are flushed asynchronously

        full = _backup_one(pg_source, pg_cfg, adapter)
        assert full is not None
        with connect(pg_source) as conn:
            conn.execute("INSERT INTO items (name) VALUES ('d')")
        time.sleep(1.5)
        increment = _backup_one(pg_source, pg_cfg, adapter)
        assert increment is not None and "_inc" in increment.name

        target = pg_source + "_r"
        with connect("postgres") as admin:
            admin.execute(f'CREATE DATABASE "{target}"')
        try:
            _perform_restore(
                pg_cfg, adapter, full, target,
                RestorePlan(toc=adapter.read_toc(full), role_args=["--no-owner"]),
                extra_files=incremental_chain(full.parent, full, adapter.incremental_kind),
                interactive=False, force=True,
            )
            with connect(target) as conn:
                assert conn.execute("SELECT count(*) FROM items").fetchone()[0] == 4
                assert conn.execute("SELECT n FROM item_count").fetchone()[0] == 4
                assert conn.execute("SELECT count(*) FROM item_snapshot").fetchone()[0] == 4
                comment = conn.execute("SELECT obj_description('item_names'::regclass, 'pg_class')").fetchone()[0]
                assert comment == "the names"
                index = conn.execute("SELECT 1 FROM pg_indexes WHERE indexname = 'item_snapshot_id'").fetchone()
                assert index is not None
        finally:
            with connect("postgres") as admin:
                admin.execute(f'DROP DATABASE IF EXISTS "{target}" WITH (FORCE)')
