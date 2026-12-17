"""Tests for engine-native incremental backups: MSSQL differentials and MariaDB binlogs."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from fuelrod_backup.adapters.base import IncrementalUnavailable
from fuelrod_backup.adapters.mariadb import MariaDbAdapter, _read_binlog_coordinates
from fuelrod_backup.adapters.mssql import MssqlAdapter
from fuelrod_backup.backup import (
    _backup_one,
    _load_incremental_state,
    incremental_chain,
)
from fuelrod_backup.commands import init_focused
from fuelrod_backup.config import Config, DbType
from fuelrod_backup.restore import _guard_binlog_target, _increment_base


def _cfg(tmp_path: Path, engine: DbType) -> Config:
    c = Config()
    c.db_type = engine
    c.user = "user"
    c.password = "pw"
    c.base_dir = str(tmp_path)
    c.incremental = True
    return c


def _write(path: Path, data: bytes = b"backup") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def _write_at(path: Path, mtime: int) -> Path:
    p = _write(path)
    os.utime(p, (mtime, mtime))
    return p


# ──────────────────────────────────────────────────────────────────────────────
#  State sidecar for non-table strategies
# ──────────────────────────────────────────────────────────────────────────────

class TestNonTableState:
    def test_differential_state_needs_no_signature(self, tmp_path):
        _write(tmp_path / "app_20260101_000000.bak")
        (tmp_path / ".incremental_state.json").write_text(json.dumps({
            "kind": "differential", "base": "app_20260101_000000.bak", "base_lsn": "0x1",
        }), encoding="utf-8")

        state = _load_incremental_state(tmp_path)
        assert state is not None and state["kind"] == "differential"

    def test_binlog_state_needs_no_signature(self, tmp_path):
        _write(tmp_path / "app_20260101_000000.sql")
        (tmp_path / ".incremental_state.json").write_text(json.dumps({
            "kind": "binlog", "base": "app_20260101_000000.sql",
            "binlog_file": "mysql-bin.000001", "binlog_pos": 4,
        }), encoding="utf-8")

        state = _load_incremental_state(tmp_path)
        assert state is not None and state["binlog_pos"] == 4

    def test_increment_base_is_resolved_from_state(self, tmp_path):
        base = _write(tmp_path / "app_20260101_000000.bak")
        inc = _write(tmp_path / "app_20260102_000000_inc.bak")
        (tmp_path / ".incremental_state.json").write_text(json.dumps({
            "kind": "differential", "base": base.name, "base_lsn": "0x1",
        }), encoding="utf-8")

        assert _increment_base(inc) == base

    def test_increment_without_a_base_is_refused(self, tmp_path):
        inc = _write(tmp_path / "app_20260102_000000_inc.bak")
        with pytest.raises(SystemExit):
            _increment_base(inc)


class TestChainUpto:
    def _chain(self, tmp_path, ext="dump"):
        base = _write_at(tmp_path / f"app_20260101_000000.{ext}", 100)
        incs = [_write_at(tmp_path / f"app_20260102_00000{i}_inc.{ext}", 200 + i) for i in range(3)]
        return base, incs

    def test_stops_at_the_chosen_increment(self, tmp_path):
        base, incs = self._chain(tmp_path)
        chain = incremental_chain(tmp_path, base, upto=incs[1].name)
        assert [p.name for p in chain] == [incs[0].name, incs[1].name]

    def test_accepts_a_path(self, tmp_path):
        base, incs = self._chain(tmp_path)
        assert incremental_chain(tmp_path, base, upto=incs[0]) == [incs[0]]

    def test_differential_applies_just_the_chosen_one(self, tmp_path):
        base, incs = self._chain(tmp_path, "bak")
        chain = incremental_chain(tmp_path, base, kind="differential", upto=incs[1].name)
        assert chain == [incs[1]]

    def test_an_increment_outside_the_chain_is_refused(self, tmp_path):
        base, _ = self._chain(tmp_path)
        with pytest.raises(ValueError, match="not an increment"):
            incremental_chain(tmp_path, base, upto="other_inc.dump")

    def test_picking_an_increment_restores_up_to_it(self, tmp_path):
        from fuelrod_backup.restore import _is_increment, _resolve_chain

        base, incs = self._chain(tmp_path)
        adapter = MagicMock(supports_incremental=True, incremental_kind="tables")
        picked = _is_increment(incs[1])
        assert picked == incs[1] and _is_increment(base) is None
        assert _resolve_chain(base, False, adapter, picked.name) == incs[:2]

    def test_bad_upto_stops_the_restore(self, tmp_path):
        from fuelrod_backup.restore import _resolve_chain

        base, _ = self._chain(tmp_path)
        adapter = MagicMock(supports_incremental=True, incremental_kind="tables")
        with pytest.raises(SystemExit):
            _resolve_chain(base, True, adapter, "nope_inc.dump")


class TestSingleIncrement:
    def _adapter(self, kind="tables", exists=True):
        return MagicMock(supports_incremental=True, incremental_kind=kind, supports_toc=True,
                         db_exists=MagicMock(return_value=exists))

    def test_a_full_backup_is_not_an_increment(self, tmp_path):
        from fuelrod_backup.restore import _check_single_increment

        with pytest.raises(SystemExit):
            _check_single_increment(self._adapter(), _write(tmp_path / "app_20260101_000000.dump"))

    def test_a_differential_cannot_be_restored_alone(self, tmp_path):
        from fuelrod_backup.restore import _check_single_increment

        with pytest.raises(SystemExit):
            _check_single_increment(self._adapter("differential"), _write(tmp_path / "app_1_inc.bak"))

    def test_an_increment_passes_and_needs_an_existing_target(self, tmp_path):
        from fuelrod_backup.restore import _check_single_increment, _require_existing_target

        _check_single_increment(self._adapter(), _write(tmp_path / "app_1_inc.dump"))
        _require_existing_target(self._adapter(exists=True), "app")
        with pytest.raises(SystemExit):
            _require_existing_target(self._adapter(exists=False), "app")

    def test_postgres_applies_only_the_increment(self, tmp_path, monkeypatch):
        from fuelrod_backup import restore
        from fuelrod_backup.restore import RestorePlan

        inc = _write(tmp_path / "app_1_inc.dump")
        adapter = self._adapter()
        adapter.read_toc.return_value = ""
        adapter.detach_tables.return_value = []
        calls = []
        monkeypatch.setattr(restore, "_execute_pg_restore_v2", lambda f, db, args, cfg: calls.append(f))
        monkeypatch.setattr(restore, "_guard_target", lambda *a, **k: None)
        monkeypatch.setattr(restore, "_notify_finished", lambda *a, **k: None)
        monkeypatch.setattr(restore, "_decrypt_for_restore", lambda p, cfg: p)

        restore._perform_restore(Config(), adapter, inc, "app", RestorePlan(), increment_only=True,
                                 interactive=False)

        assert calls == [inc]  # no base pg_restore, no schema work, no drop
        adapter.ensure_schemas.assert_not_called()
        adapter.detach_tables.assert_called_once()
        adapter.reattach_tables.assert_called_once()

    def test_mariadb_replays_the_increment_alone(self, tmp_path, monkeypatch):
        from fuelrod_backup import restore
        from fuelrod_backup.restore import RestorePlan

        inc = _write(tmp_path / "app_1_inc.sql")
        adapter = self._adapter("binlog")
        adapter.supports_toc = False
        monkeypatch.setattr(restore, "_guard_target", lambda *a, **k: None)
        monkeypatch.setattr(restore, "_notify_finished", lambda *a, **k: None)

        restore._perform_restore(Config(), adapter, inc, "app", RestorePlan(), increment_only=True,
                                 interactive=False)

        adapter.restore_db.assert_called_once()
        adapter.restore_chain.assert_not_called()


class TestDifferentialChain:
    def test_only_the_newest_differential_applies(self, tmp_path):
        base = _write_at(tmp_path / "app_20260101_000000.bak", 100)
        for i, ts in enumerate(("000000", "000001", "000002")):
            _write_at(tmp_path / f"app_20260102_{ts}_inc.bak", 200 + i)

        chain = incremental_chain(tmp_path, base, kind="differential")
        assert [p.name for p in chain] == ["app_20260102_000002_inc.bak"]

    def test_a_superseded_base_gets_no_increments(self, tmp_path):
        old = _write_at(tmp_path / "app_20260101_000000.bak", 100)
        new = _write_at(tmp_path / "app_20260103_000000.bak", 150)
        _write_at(tmp_path / "app_20260104_000000_inc.bak", 200)
        (tmp_path / ".incremental_state.json").write_text(json.dumps({
            "kind": "differential", "base": new.name, "base_lsn": "0x2",
        }), encoding="utf-8")

        # Increments of the live chain must never be applied to another base.
        assert incremental_chain(tmp_path, old, kind="differential") == []

    def test_unreadable_sidecar_restores_only_the_base(self, tmp_path):
        base = _write_at(tmp_path / "app_20260101_000000.dump", 100)
        _write_at(tmp_path / "app_20260102_000000_inc.dump", 200)
        (tmp_path / ".incremental_state.json").write_text("{broken", encoding="utf-8")

        assert incremental_chain(tmp_path, base) == []


# ──────────────────────────────────────────────────────────────────────────────
#  MSSQL differential backups
# ──────────────────────────────────────────────────────────────────────────────

def _mssql(latest: str | None = "0x1|42") -> MssqlAdapter:
    a = MssqlAdapter.__new__(MssqlAdapter)
    a._cfg = MagicMock()
    a._cfg.use_docker = False
    a._execute = MagicMock()
    a._query_one = MagicMock(return_value=latest)
    return a


class TestMssqlDifferential:
    def test_full_backup_records_the_latest_lsn(self, tmp_path):
        a = _mssql("0xABC|7")
        state = a.incremental_state_after_full("app", tmp_path / "app.bak")
        assert state == {"base_lsn": "0xABC", "base_set_id": "7"}

    def test_missing_lsn_disables_increments(self, tmp_path):
        a = _mssql("")
        assert a.incremental_state_after_full("app", tmp_path / "app.bak") == {}
        assert a.can_incremental("app", {}) is False

    def test_can_incremental_only_when_the_base_is_still_newest(self):
        a = _mssql("0x1|42")
        base = {"base_lsn": "0x1", "base_set_id": "42"}
        assert a.can_incremental("app", base) is True

        a._query_one.return_value = "0x2|43"
        assert a.can_incremental("app", base) is False

    def test_backup_incremental_runs_a_differential(self, tmp_path):
        a = _mssql()
        a.backup_incremental(
            "app", tmp_path / "app_inc.bak", base_file=tmp_path / "app.bak", state={},
        )
        sql = a._execute.call_args[0][0]
        assert "DIFFERENTIAL" in sql
        assert "FORMAT" not in sql

    def test_a_rejected_differential_asks_for_a_full_dump(self, tmp_path):
        a = _mssql()
        a._execute.side_effect = RuntimeError("differential is not possible in SIMPLE recovery")
        with pytest.raises(IncrementalUnavailable):
            a.backup_incremental(
                "app", tmp_path / "app_inc.bak", base_file=tmp_path / "app.bak", state={},
            )

    def test_full_backup_is_not_differential(self, tmp_path):
        a = _mssql()
        a.backup_db(
            "app", tmp_path / "app.bak", include_schemas=[], exclude_schemas=[],
        )
        sql = a._execute.call_args[0][0]
        assert "DIFFERENTIAL" not in sql and "FORMAT" in sql

    def test_restore_chain_recovers_only_after_the_last_increment(self, tmp_path):
        a = _mssql()
        base = _write(tmp_path / "app.bak")
        inc = _write(tmp_path / "app_inc.bak")

        a.restore_chain("app", base, [inc], schemas=[], no_owner=False)

        base_sql = a._execute.call_args_list[0][0][0]
        inc_sql = a._execute.call_args_list[1][0][0]
        assert "NORECOVERY" in base_sql and "WITH RECOVERY," not in base_sql
        assert "WITH RECOVERY," in inc_sql and "NORECOVERY" not in inc_sql


# ──────────────────────────────────────────────────────────────────────────────
#  MariaDB binlog backups
# ──────────────────────────────────────────────────────────────────────────────

class _BinlogAdapter:
    incremental_kind = "binlog"


class TestBinlogTargetGuard:
    def test_a_chain_cannot_be_renamed(self, tmp_path):
        inc = _write(tmp_path / "app_inc.sql")
        with pytest.raises(SystemExit):
            _guard_binlog_target(_BinlogAdapter(), [inc], "app", "app_copy")

    def test_same_name_and_full_restores_are_fine(self, tmp_path):
        inc = _write(tmp_path / "app_inc.sql")
        _guard_binlog_target(_BinlogAdapter(), [inc], "app", "app")
        _guard_binlog_target(_BinlogAdapter(), [], "app", "app_copy")


def _mariadb() -> MariaDbAdapter:
    a = MariaDbAdapter.__new__(MariaDbAdapter)
    c = Config()
    c.user = "root"
    c.password = "pw"
    c.host = "127.0.0.1"
    c.port = 3306
    c.use_docker = False
    c.mysql_dump_cmd = "mysqldump"
    c.mysql_binlog_cmd = "mysqlbinlog"
    a._cfg = c
    return a


class TestBinlogCoordinates:
    def test_parses_master_data_comment(self, tmp_path):
        dump = tmp_path / "app.sql"
        dump.write_text(
            "-- MariaDB dump 10.19\n"
            "-- CHANGE MASTER TO MASTER_LOG_FILE='mysql-bin.000003', MASTER_LOG_POS=1234;\n"
            "CREATE TABLE t (id INT);\n",
            encoding="utf-8",
        )
        assert _read_binlog_coordinates(dump) == ("mysql-bin.000003", 1234)

    def test_parses_source_terminology(self, tmp_path):
        dump = tmp_path / "app.sql"
        dump.write_text(
            "-- CHANGE REPLICATION SOURCE TO SOURCE_LOG_FILE='binlog.000010', SOURCE_LOG_POS=99;\n",
            encoding="utf-8",
        )
        assert _read_binlog_coordinates(dump) == ("binlog.000010", 99)

    def test_no_coordinates_returns_none(self, tmp_path):
        dump = tmp_path / "app.sql"
        dump.write_text("-- plain dump\n", encoding="utf-8")
        assert _read_binlog_coordinates(dump) is None

    def test_state_after_full_uses_the_dump_header(self, tmp_path):
        dump = tmp_path / "app.sql"
        dump.write_text(
            "-- CHANGE MASTER TO MASTER_LOG_FILE='mysql-bin.000007', MASTER_LOG_POS=42;\n",
            encoding="utf-8",
        )
        assert _mariadb().incremental_state_after_full("app", dump) == {
            "binlog_file": "mysql-bin.000007", "binlog_pos": 42,
        }


class TestBinlogBaseDump:
    def _run(self, tmp_path, monkeypatch, fail: tuple[str, ...] = (), client_help: str = "source-data master-data"):
        a = _mariadb()
        a._cfg.incremental = True
        seen: list[list[str]] = []

        def fake_run(cmd, **kwargs):
            if "--help" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout=client_help.encode(), stderr=b"")
            seen.append(cmd)
            if any(flag in cmd for flag in fail):
                raise subprocess.CalledProcessError(1, cmd, stderr=b"mysqldump: unknown variable 'x'\n")
            kwargs["stdout"].write(b"-- dump\n")

        monkeypatch.setattr("fuelrod_backup.adapters.mariadb.subprocess.run", fake_run)
        a.backup_db(
            "app", tmp_path / "app.sql", include_schemas=[], exclude_schemas=[],
        )
        return seen

    def test_base_dump_prefers_source_data(self, tmp_path, monkeypatch):
        seen = self._run(tmp_path, monkeypatch)
        assert "--source-data=2" in seen[0]

    def test_old_server_falls_back_to_master_data(self, tmp_path, monkeypatch):
        seen = self._run(tmp_path, monkeypatch, fail=("--source-data=2",))
        assert "--master-data=2" in seen[-1]

    def test_an_old_client_is_never_sent_the_new_flag(self, tmp_path, monkeypatch):
        """The client's --help decides, so `unknown variable 'source-data=2'` is never printed."""
        seen = self._run(tmp_path, monkeypatch, client_help="--master-data[=#]")
        assert len(seen) == 1 and "--master-data=2" in seen[0]
        assert not any("--source-data=2" in cmd for cmd in seen)

    def test_a_client_with_only_the_new_flag_is_not_sent_the_old_one(self, tmp_path, monkeypatch):
        seen = self._run(tmp_path, monkeypatch, client_help="--source-data[=#]")
        assert len(seen) == 1 and "--source-data=2" in seen[0]

    def test_the_client_is_probed_once(self, tmp_path, monkeypatch):
        a = _mariadb()
        a._cfg.incremental = True
        probes: list[list[str]] = []

        def fake_run(cmd, **kwargs):
            if "--help" in cmd:
                probes.append(cmd)
                return subprocess.CompletedProcess(cmd, 0, stdout=b"source-data", stderr=b"")
            kwargs["stdout"].write(b"-- dump\n")

        monkeypatch.setattr("fuelrod_backup.adapters.mariadb.subprocess.run", fake_run)
        for name in ("a", "b"):
            a.backup_db(name, tmp_path / f"{name}.sql", include_schemas=[], exclude_schemas=[])
        assert len(probes) == 1

    def test_no_coordinates_still_takes_a_full_dump(self, tmp_path, monkeypatch):
        seen = self._run(
            tmp_path, monkeypatch, fail=("--source-data=2", "--master-data=2"),
        )
        assert "--source-data=2" not in seen[-1]
        assert "--master-data=2" not in seen[-1]
        assert seen[-1][-1] == "app"


class TestBinlogIncremental:
    def test_can_incremental_while_the_base_log_exists(self):
        a = _mariadb()
        a._master_status = MagicMock(return_value=("mysql-bin.000002", 500))
        a._binlog_files = MagicMock(return_value=["mysql-bin.000001", "mysql-bin.000002"])
        assert a.can_incremental("app", {"binlog_file": "mysql-bin.000001", "binlog_pos": 4}) is True

    def test_purged_logs_disable_increments(self):
        a = _mariadb()
        a._master_status = MagicMock(return_value=("mysql-bin.000009", 500))
        a._binlog_files = MagicMock(return_value=["mysql-bin.000009"])
        assert a.can_incremental("app", {"binlog_file": "mysql-bin.000001", "binlog_pos": 4}) is False

    def test_pending_compares_positions(self):
        a = _mariadb()
        a._master_status = MagicMock(return_value=("mysql-bin.000001", 200))
        assert a.incremental_pending("app", {"binlog_file": "mysql-bin.000001", "binlog_pos": 100}) is True

        a._master_status.return_value = ("mysql-bin.000001", 100)
        assert a.incremental_pending("app", {"binlog_file": "mysql-bin.000001", "binlog_pos": 100}) is False

    def test_capture_uses_start_and_stop_positions(self, tmp_path, monkeypatch):
        a = _mariadb()
        a._master_status = MagicMock(return_value=("mysql-bin.000002", 250))
        a._binlog_files = MagicMock(return_value=["mysql-bin.000001", "mysql-bin.000002"])
        seen: list[list[str]] = []

        def fake_run(cmd, **kwargs):
            seen.append(cmd)
            kwargs["stdout"].write(b"/* binlog SQL */")

        monkeypatch.setattr("fuelrod_backup.adapters.mariadb.subprocess.run", fake_run)

        out = tmp_path / "app_inc.sql"
        state = a.backup_incremental(
            "app", out, base_file=tmp_path / "app.sql",
            state={"binlog_file": "mysql-bin.000001", "binlog_pos": 100},
        )

        cmd = seen[0]
        assert "--start-position=100" in cmd
        assert "--stop-position=250" in cmd
        assert cmd[-1] == "mysql-bin.000002"
        assert out.read_bytes() == b"/* binlog SQL */"
        assert state == {"binlog_file": "mysql-bin.000002", "binlog_pos": 250}

    def test_purged_logs_raise_so_the_run_falls_back_to_full(self, tmp_path):
        a = _mariadb()
        a._master_status = MagicMock(return_value=("mysql-bin.000009", 250))
        a._binlog_files = MagicMock(return_value=["mysql-bin.000009"])
        with pytest.raises(IncrementalUnavailable):
            a.backup_incremental(
                "app", tmp_path / "app_inc.sql", base_file=tmp_path / "app.sql",
                state={"binlog_file": "mysql-bin.000001", "binlog_pos": 100},
            )


# ──────────────────────────────────────────────────────────────────────────────
#  _backup_one with a differential strategy
# ──────────────────────────────────────────────────────────────────────────────

class _DifferentialAdapter:
    supports_incremental = True
    incremental_kind = "differential"
    dump_extension = ".bak"

    def __init__(self, *, usable: bool = True):
        self.usable = usable

    def backup_db(self, db, out, **kwargs):
        out.write_bytes(b"full")

    def backup_incremental(self, db, out, *, base_file, state):
        out.write_bytes(b"diff")
        return {}

    def incremental_state_after_full(self, db, dump_file):
        return {"base_lsn": "0x1"}

    def can_incremental(self, db, state):
        return self.usable

    def incremental_pending(self, db, state):
        return True


class TestDifferentialBackupOne:
    def test_forced_full_starts_a_new_chain_and_drops_the_old_differential(self, tmp_path):
        cfg = _cfg(tmp_path, DbType.MSSQL)
        adapter = _DifferentialAdapter()
        old_base = _backup_one("app", cfg, adapter)
        diff = _backup_one("app", cfg, adapter)
        assert diff is not None and diff.name.endswith("_inc.bak")

        cfg.force_full = True
        new_base = _backup_one("app", cfg, adapter)

        assert new_base is not None and "_inc" not in new_base.name and new_base.name != old_base.name
        assert not diff.exists(), "the superseded chain's differential is removed with the new base"
        state = _load_incremental_state(tmp_path / "mssql" / "app")
        assert state["base"] == new_base.name and state["chain_depth"] == 0

    def test_full_then_differential(self, tmp_path):
        cfg = _cfg(tmp_path, DbType.MSSQL)
        adapter = _DifferentialAdapter()

        base = _backup_one("app", cfg, adapter)
        inc = _backup_one("app", cfg, adapter)

        assert base is not None and "_inc" not in base.name
        assert inc is not None and inc.name.endswith("_inc.bak")
        state = _load_incremental_state(tmp_path / "mssql" / "app")
        assert state["kind"] == "differential"
        assert state["base"] == base.name
        assert state["chain_depth"] == 1

    def test_newest_differential_supersedes_the_previous(self, tmp_path):
        cfg = _cfg(tmp_path, DbType.MSSQL)
        adapter = _DifferentialAdapter()

        _backup_one("app", cfg, adapter)
        first = _backup_one("app", cfg, adapter)
        second = _backup_one("app", cfg, adapter)

        assert first is not None and second is not None
        assert first.name != second.name
        remaining = list((tmp_path / "mssql" / "app").glob("*_inc.bak"))
        assert [p.name for p in remaining] == [second.name]

    def test_unusable_chain_starts_a_new_full_dump(self, tmp_path):
        cfg = _cfg(tmp_path, DbType.MSSQL)
        _backup_one("app", cfg, _DifferentialAdapter())
        out = _backup_one("app", cfg, _DifferentialAdapter(usable=False))

        assert out is not None and "_inc" not in out.name

    def test_keep_limit_rolls_over_to_a_new_full_dump(self, tmp_path):
        cfg = _cfg(tmp_path, DbType.MSSQL)
        cfg.incremental_keep = 1
        adapter = _DifferentialAdapter()

        _backup_one("app", cfg, adapter)
        _backup_one("app", cfg, adapter)
        rolled = _backup_one("app", cfg, adapter)

        assert rolled is not None and "_inc" not in rolled.name


class _PurgedBinlogAdapter:
    supports_incremental = True
    incremental_kind = "binlog"
    dump_extension = ".sql"

    def __init__(self):
        self.full_calls = 0

    def backup_db(self, db, out, **kwargs):
        self.full_calls += 1
        out.write_bytes(b"full")

    def incremental_state_after_full(self, db, dump_file):
        return {"binlog_file": "mysql-bin.000002", "binlog_pos": 4}

    def can_incremental(self, db, state):
        return True

    def incremental_pending(self, db, state):
        return True

    def backup_incremental(self, db, out, *, base_file, state):
        out.write_bytes(b"partial")
        raise IncrementalUnavailable("logs purged")


class TestBinlogBackupOne:
    def test_purged_logs_fall_back_to_a_full_dump(self, tmp_path):
        cfg = _cfg(tmp_path, DbType.MARIADB)
        adapter = _PurgedBinlogAdapter()

        _backup_one("app", cfg, adapter)
        out = _backup_one("app", cfg, adapter)

        assert out is not None and "_inc" not in out.name
        assert adapter.full_calls == 2
        db_dir = tmp_path / "mariadb" / "app"
        assert list(db_dir.glob("*_inc.sql")) == []
        state = _load_incremental_state(db_dir)
        assert state["kind"] == "binlog" and state["base"] == out.name


class TestTablesInToc:
    def test_picks_table_entries_only(self):
        from fuelrod_backup.restore import _tables_in_toc

        toc = (
            "; Archive created at 2026-01-01\n"
            "3194; 1259 160088 TABLE public parent akilimo\n"
            "3343; 0 160088 TABLE DATA public parent akilimo\n"
            "3192; 2606 160094 CONSTRAINT public parent parent_pkey akilimo\n"
            "3195; 1259 160099 TABLE sales order_items akilimo\n"
        )
        assert _tables_in_toc(toc) == [("public", "parent"), ("sales", "order_items")]


class TestIncrementalDatabaseSelection:
    def test_parse_db_list_accepts_json_and_commas(self):
        from fuelrod_backup.config import parse_db_list

        assert parse_db_list('["app", "crm", "app"]') == ["app", "crm"]
        assert parse_db_list("app, crm") == ["app", "crm"]
        assert parse_db_list("") == []
        with pytest.raises(ValueError):
            parse_db_list('["app", 3]')
        with pytest.raises(ValueError):
            parse_db_list("[oops")

    def test_setting_is_normalised_to_compact_json(self):
        from fuelrod_backup import settings as st

        setting = st.BY_KEY["INCREMENTAL_DATABASES"]
        assert st.normalise(setting, "app, crm") == '["app","crm"]'
        assert st.normalise(setting, "[]") == ""

    def test_config_round_trip_through_a_file(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config

        cfg_file = tmp_path / ".backup"
        cfg_file.write_text('INCREMENTAL=true\nINCREMENTAL_DATABASES=["app","crm"]\n', encoding="utf-8")
        cfg = load_config(cfg_file)
        assert cfg.incremental and cfg.incremental_databases == ["app", "crm"]

    def test_only_listed_databases_use_the_chain(self, tmp_path):
        cfg = _cfg(tmp_path, DbType.MSSQL)
        cfg.incremental_databases = ["crm"]
        adapter = _DifferentialAdapter()
        db_dir = tmp_path / "mssql" / "app"
        db_dir.mkdir(parents=True)
        (db_dir / ".incremental_state.json").write_text("{}", encoding="utf-8")  # stale chain

        full = _backup_one("app", cfg, adapter)

        assert full is not None and "_inc" not in full.name
        assert not (db_dir / ".incremental_state.json").exists()  # no new chain was started


class TestIncrementalDatabaseCli:
    def test_incremental_db_option_enables_exactly_those_databases(self):
        from fuelrod_backup.commands.backup_restore import _apply_incremental_dbs

        cfg = Config()
        _apply_incremental_dbs(cfg, [])
        assert cfg.incremental is False and cfg.incremental_databases == []
        _apply_incremental_dbs(cfg, ["app", "app", "crm"])
        assert cfg.incremental is True and cfg.incremental_databases == ["app", "crm"]

    def test_init_checkbox_stores_a_json_list(self):
        from fuelrod_backup import settings as st
        from fuelrod_backup.commands.init_prompts import _pick_databases

        class _Q:
            @staticmethod
            def Choice(title, checked=False):  # noqa: N802 — mirrors questionary.Choice
                return (title, checked)

            @staticmethod
            def checkbox(_msg, choices):
                assert ("crm", True) in choices  # already in the config -> pre-ticked
                return type("A", (), {"ask": staticmethod(lambda: ["crm", "app"])})()

        setting = st.BY_KEY["INCREMENTAL_DATABASES"]
        out = _pick_databases(_Q, setting, '["crm"]', lambda: ["app", "crm", "other"])
        assert out == '["crm","app"]'


class TestIncrementalInit:
    def test_command_writes_the_three_keys_as_a_json_list(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        class _Ask:
            def __init__(self, value):
                self.value = value

            def ask(self):
                return self.value

        class _Q:
            @staticmethod
            def Choice(title, checked=False, value=None):  # noqa: N802
                return (title, checked)

            @staticmethod
            def confirm(*_a, **_k):
                return _Ask(True)  # INCREMENTAL on, and "save these changes?"

            @staticmethod
            def text(*_a, **_k):
                return _Ask("3")

            @staticmethod
            def checkbox(*_a, **_k):
                return _Ask(["app"])

            @staticmethod
            def select(*_a, **_k):
                return _Ask("none")  # INCREMENTAL_FULL_DAY: no weekly full dump

        import fuelrod_backup.prompt as prompt_mod

        for name in ("Choice", "confirm", "text", "checkbox", "select"):
            monkeypatch.setattr(prompt_mod, name, getattr(_Q, name), raising=False)
        monkeypatch.setattr(
            "fuelrod_backup.commands.init_focused.load_config", lambda *a, **k: _cfg(tmp_path, DbType.POSTGRES),
        )
        monkeypatch.setattr(
            "fuelrod_backup.adapters.get_adapter",
            lambda _c: type("A", (), {
                "check_connection": lambda s: None,
                "list_databases": lambda s: ["app", "crm"],
            })(),
        )
        cfg_file = tmp_path / ".backup"
        result = CliRunner().invoke(cli_mod.app, ["init", "incremental", "--output", str(cfg_file)])
        assert result.exit_code == 0, result.output
        text = cfg_file.read_text(encoding="utf-8")
        assert 'INCREMENTAL_DATABASES=["app"]' in text and "INCREMENTAL=true" in text


class TestBackupDatabaseSelection:
    @staticmethod
    def _adapter(names):
        return type("A", (), {"list_databases": lambda s: names})()

    def test_explicit_names_win_then_config_then_all(self, tmp_path):
        from fuelrod_backup.backup import _resolve_databases

        cfg = _cfg(tmp_path, DbType.POSTGRES)
        adapter = self._adapter(["app", "crm", "other"])
        assert _resolve_databases(None, cfg, adapter) == (["app", "crm", "other"], None)
        cfg.backup_databases = ["crm", "gone"]
        assert _resolve_databases(None, cfg, adapter) == (["crm"], None)
        assert _resolve_databases(["other"], cfg, adapter) == (["other"], None)
        cfg.backup_databases = ["gone"]
        names, problem = _resolve_databases(None, cfg, adapter)
        assert names == [] and "BACKUP_DATABASES" in problem

    def test_config_round_trip_and_command(self, tmp_path, clean_env, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod
        import fuelrod_backup.prompt as prompt_mod
        from fuelrod_backup.config import load_config

        class _Ask:
            def __init__(self, value):
                self.value = value

            def ask(self):
                return self.value

        monkeypatch.setattr(
            prompt_mod, "Choice", lambda title, checked=False, value=None: (title, checked), raising=False,
        )
        monkeypatch.setattr(prompt_mod, "confirm", lambda *a, **k: _Ask(True), raising=False)
        monkeypatch.setattr(prompt_mod, "checkbox", lambda *a, **k: _Ask(["crm"]), raising=False)
        monkeypatch.setattr(
            "fuelrod_backup.commands.init_focused.load_config", lambda *a, **k: _cfg(tmp_path, DbType.POSTGRES),
        )
        monkeypatch.setattr(
            "fuelrod_backup.adapters.get_adapter",
            lambda _c: type("A", (), {
                "check_connection": lambda s: None, "list_databases": lambda s: ["app", "crm"],
            })(),
        )
        cfg_file = tmp_path / ".backup"
        result = CliRunner().invoke(cli_mod.app, ["init", "databases", "--output", str(cfg_file)])
        assert result.exit_code == 0, result.output
        assert 'BACKUP_DATABASES=["crm"]' in cfg_file.read_text(encoding="utf-8")
        monkeypatch.undo()
        assert load_config(cfg_file).backup_databases == ["crm"]


class TestKeepLast:
    def test_only_newest_two_remain_whether_or_not_synced(self, tmp_path):
        import os

        from fuelrod_backup.backup import _prune_newest

        db = tmp_path / "app"
        db.mkdir()
        for i in range(5):
            f = db / f"app_{i}.dump"
            f.write_bytes(b"x")
            os.utime(f, (1_700_000_000 + i * 100, 1_700_000_000 + i * 100))
            (db / f"manifest_{i}.txt").write_text(f"app_{i}.dump", encoding="utf-8")
        (db / "manifest.json").write_text("{}", encoding="utf-8")

        _prune_newest(str(tmp_path), 2, protect=set())

        assert sorted(p.name for p in db.glob("*.dump")) == ["app_3.dump", "app_4.dump"]

    def test_live_chain_base_is_protected(self, tmp_path):
        import os

        from fuelrod_backup.backup import _prune_newest

        db = tmp_path / "app"
        db.mkdir()
        for i in range(4):
            f = db / f"app_{i}.dump"
            f.write_bytes(b"x")
            os.utime(f, (1_700_000_000 + i * 100,) * 2)

        _prune_newest(str(tmp_path), 1, protect={"app_0.dump"})

        assert sorted(p.name for p in db.glob("*.dump")) == ["app_0.dump", "app_3.dump"]

    def test_config_key_loads(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config

        f = tmp_path / ".backup"
        f.write_text("KEEP_LAST=2\n", encoding="utf-8")
        assert load_config(f).keep_last == 2


class TestRemotesListing:
    def test_remote_of_ignores_paths_and_drive_letters(self):
        from fuelrod_backup.remotes import _remote_of

        assert _remote_of("b2:bucket/folder") == "b2"
        assert _remote_of("C:\\backups") == ""
        assert _remote_of("/mnt/backups") == ""

    def test_collect_merges_types_usage_and_flags_missing(self, tmp_path, monkeypatch):
        import fuelrod_backup.remotes as rem

        monkeypatch.setattr(rem, "remote_types", lambda: {"b2": "s3", "gd": "drive"})
        monkeypatch.setattr(rem, "_names_from_rclone", lambda _bin: ["b2", "gd"])
        cfg = _cfg(tmp_path, DbType.POSTGRES)
        cfg.push_remote = "b2:backups"
        cfg.pull_remote = "ghost:"
        cfg.s3_remote = "b2"

        remotes, source = rem.collect(cfg, "rclone")

        by = {r.name: r for r in remotes}
        assert by["b2"].type == "s3" and by["b2"].used_by == ["PUSH_REMOTE", "S3_REMOTE"]
        assert by["gd"].used_by == []
        assert by["ghost"].type == "missing" and by["ghost"].used_by == ["PULL_REMOTE"]
        assert source == "rclone listremotes"

    def test_falls_back_to_the_config_file_without_rclone(self, tmp_path, monkeypatch):
        import fuelrod_backup.remotes as rem

        monkeypatch.setattr(rem, "remote_types", lambda: {"gd": "drive"})
        remotes, source = rem.collect(_cfg(tmp_path, DbType.POSTGRES), None)
        assert [r.name for r in remotes] == ["gd"] and source.startswith("config file")


class TestPurge:
    @staticmethod
    def _entries(tmp_path, ages_days, db="app", engine="postgres"):
        import os
        import time

        from fuelrod_backup.catalog import CatalogEntry

        folder = tmp_path / engine / db
        folder.mkdir(parents=True, exist_ok=True)
        now = time.time()
        out = []
        for i, age in enumerate(ages_days):
            f = folder / f"{db}_20261201_00000{i}.dump"
            f.write_bytes(b"x" * 10)
            m = now - age * 86400
            os.utime(f, (m, m))
            (folder / f"manifest_20261201_00000{i}.txt").write_text("m", encoding="utf-8")
            out.append(CatalogEntry(engine, db, str(f), 10, m, False, False, False))
        return out

    def test_needs_both_old_and_outside_newest_n(self, tmp_path):
        from fuelrod_backup.purge import build_plan

        entries = self._entries(tmp_path, [1, 5, 20, 40])
        plan = build_plan(entries, older_than_days=10, keep_last=1)
        assert sorted(Path(e.file).name[-11:] for e in plan.doomed) == ["000002.dump", "000003.dump"]
        plan = build_plan(entries, keep_last=2)
        assert len(plan.doomed) == 2
        assert len(build_plan(entries, older_than_days=100).doomed) == 0

    def test_live_chain_is_protected_unless_all(self, tmp_path):
        from fuelrod_backup.purge import build_plan

        entries = self._entries(tmp_path, [30, 40])
        chain = {Path(entries[1].file).name}
        plan = build_plan(entries, older_than_days=10, chain_files=chain)
        assert [Path(e.file).name for e in plan.protected] == list(chain) and len(plan.doomed) == 1
        assert len(build_plan(entries, everything=True, chain_files=chain).doomed) == 2

    def test_delete_removes_dumps_manifests_and_state_with_all(self, tmp_path):
        from fuelrod_backup.purge import build_plan, delete_plan

        entries = self._entries(tmp_path, [1, 2])
        state = tmp_path / "postgres" / "app" / ".incremental_state.json"
        state.write_text("{}", encoding="utf-8")
        plan = build_plan(entries, everything=True)
        delete_plan(plan, tmp_path, everything=True)
        left = sorted(p.name for p in (tmp_path / "postgres" / "app").iterdir())
        assert left == []

    def test_cli_requires_criteria_and_confirmation(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        self._entries(tmp_path, [50])
        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(f"BASE_DIR={tmp_path.as_posix()}\nDB_TYPE=postgres\n", encoding="utf-8")
        run = CliRunner().invoke
        assert run(cli_mod.app, ["purge", "-c", str(cfg_file)]).exit_code == 2
        assert run(cli_mod.app, ["purge", "--older-than", "10", "-c", str(cfg_file)]).exit_code == 2  # no --yes
        dry = run(cli_mod.app, ["purge", "--older-than", "10", "--dry-run", "-c", str(cfg_file)])
        assert dry.exit_code == 0 and list((tmp_path / "postgres" / "app").glob("*.dump"))
        assert f"Purging local backups in {tmp_path}" in dry.output  # the location is named up front
        assert f"would be deleted from {tmp_path}" in dry.output
        done = run(cli_mod.app, ["purge", "--older-than", "10", "--yes", "-c", str(cfg_file)])
        assert done.exit_code == 0, done.output
        assert f"from {tmp_path}" in done.output
        assert not list((tmp_path / "postgres").glob("**/*.dump"))

    def test_empty_folders_are_purged_too_even_when_no_backup_is_due(self, tmp_path):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        for rel in ("postgres/gone", "postgres/old/2026-01-01", "n8n/n8n/2026-12-01"):
            (tmp_path / rel).mkdir(parents=True)
        keep = tmp_path / "postgres" / "app"
        keep.mkdir()
        (keep / "app_1.dump").write_bytes(b"x")
        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(f"BASE_DIR={tmp_path.as_posix()}\nDB_TYPE=postgres\n", encoding="utf-8")
        run = CliRunner().invoke
        dry = run(cli_mod.app, ["purge", "--older-than", "3650", "--dry-run", "-c", str(cfg_file)])
        assert dry.exit_code == 0 and "6 empty folder(s)" in dry.output and (tmp_path / "postgres" / "gone").is_dir()
        done = run(cli_mod.app, ["purge", "--older-than", "3650", "-c", str(cfg_file)])  # nothing is old: no --yes
        assert done.exit_code == 0, done.output
        assert "removed 6 empty folder(s)" in done.output
        assert not (tmp_path / "postgres" / "gone").exists() and not (tmp_path / "n8n").exists()
        assert (keep / "app_1.dump").is_file()

    def test_empty_folder_purge_respects_the_engine_and_database_scope(self, tmp_path):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        (tmp_path / "postgres" / "a").mkdir(parents=True)
        (tmp_path / "postgres" / "b").mkdir()
        (tmp_path / "mariadb" / "a").mkdir(parents=True)
        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(f"BASE_DIR={tmp_path.as_posix()}\nDB_TYPE=postgres\n", encoding="utf-8")
        done = CliRunner().invoke(cli_mod.app, ["purge", "--all", "-d", "a", "-c", str(cfg_file)])
        assert done.exit_code == 0, done.output
        assert not (tmp_path / "postgres" / "a").exists() and not (tmp_path / "mariadb" / "a").exists()
        assert (tmp_path / "postgres" / "b").is_dir()

    def test_manifests_whose_dump_is_gone_are_purged_and_live_ones_stay(self, tmp_path):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        self._entries(tmp_path, [1])  # app_20261201_000000.dump, recent
        folder = tmp_path / "postgres" / "app"
        (folder / "manifest_20261201_000000.txt").write_text("live", encoding="utf-8")
        (folder / "manifest_20200101_000000.txt").write_text("orphan", encoding="utf-8")
        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(f"BASE_DIR={tmp_path.as_posix()}\nDB_TYPE=postgres\n", encoding="utf-8")
        run = CliRunner().invoke
        dry = run(cli_mod.app, ["purge", "--older-than", "3650", "--dry-run", "-c", str(cfg_file)])
        assert "1 orphaned manifest file(s)" in dry.output and (folder / "manifest_20200101_000000.txt").exists()
        done = run(cli_mod.app, ["purge", "--older-than", "3650", "-c", str(cfg_file)])
        assert done.exit_code == 0, done.output
        assert not (folder / "manifest_20200101_000000.txt").exists()
        assert (folder / "manifest_20261201_000000.txt").exists() and list(folder.glob("*.dump"))

    def test_a_purged_dump_takes_its_manifest_and_stray_ones_along(self, tmp_path):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        self._entries(tmp_path, [50])
        folder = tmp_path / "postgres" / "app"
        (folder / "manifest_20261201_000000.txt").write_text("mine", encoding="utf-8")
        (folder / "manifest_20190101_000000.txt").write_text("stray", encoding="utf-8")
        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(f"BASE_DIR={tmp_path.as_posix()}\nDB_TYPE=postgres\n", encoding="utf-8")
        done = CliRunner().invoke(cli_mod.app, ["purge", "--older-than", "10", "--yes", "-c", str(cfg_file)])
        assert done.exit_code == 0, done.output
        assert "orphaned manifest file(s)" in done.output
        assert not folder.exists()  # dump, both manifests and the now-empty folder are gone

    def test_a_terminal_run_picks_one_folder_to_purge(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod
        from fuelrod_backup import prompt as q

        main, other = tmp_path / "main", tmp_path / "other"
        for root in (main, other):
            self._entries(root, [50])
        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(
            f"BASE_DIR={main.as_posix()}\nDB_TYPE=postgres\nRESTORE_DIRS={other.as_posix()} | gdrive:backups\n",
            encoding="utf-8",
        )
        monkeypatch.setattr("fuelrod_backup.commands.maintenance._stdin_is_tty", lambda: True)
        seen: dict = {}
        answer = {"value": str(other)}

        def select(message, choices, default=None):
            seen["choices"], seen["default"] = [c.value for c in choices], default
            return type("A", (), {"ask": staticmethod(lambda: answer["value"])})()

        def no_checkbox(*a, **k):
            raise AssertionError("the folder prompt must be single-select")

        monkeypatch.setattr(q, "select", select)
        monkeypatch.setattr(q, "checkbox", no_checkbox)
        monkeypatch.setattr(q, "Choice", lambda title, value=None: type("C", (), {"value": value})())
        monkeypatch.setattr(q, "confirm", lambda *a, **k: type("A", (), {"ask": staticmethod(lambda: True)})())
        run = CliRunner().invoke
        done = run(cli_mod.app, ["purge", "--all", "-c", str(cfg_file)])
        assert [Path(c) for c in seen["choices"]] == [main, other], "remotes are never offered"
        assert Path(seen["default"]) == main, "BASE_DIR is preselected"
        assert not list(other.glob("**/*.dump")) and list(main.glob("**/*.dump")), done.output

        answer["value"] = None  # cancelled
        assert run(cli_mod.app, ["purge", "--all", "-c", str(cfg_file)]).exit_code == 4
        assert list(main.glob("**/*.dump"))

    def test_dir_chooses_which_location_is_purged(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        main, other, third = tmp_path / "main", tmp_path / "other", tmp_path / "third"
        for root in (main, other, third):
            self._entries(root, [50])
        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(f"BASE_DIR={main.as_posix()}\nDB_TYPE=postgres\n", encoding="utf-8")
        run = CliRunner().invoke
        one = run(cli_mod.app, ["purge", "--all", "--dir", str(other), "--yes", "-c", str(cfg_file)])
        assert one.exit_code == 0, one.output
        assert f"Purging local backups in {other}" in one.output
        assert not list(other.glob("**/*.dump")) and list(main.glob("**/*.dump")) and list(third.glob("**/*.dump"))
        from fuelrod_backup.commands import maintenance

        emitted: list[dict] = []
        monkeypatch.setattr(maintenance, "_enable_json", lambda _flag: None)  # --json would null the shared consoles
        monkeypatch.setattr(maintenance, "json_enabled", lambda: True)
        monkeypatch.setattr(maintenance, "emit", emitted.append)
        args = ["purge", "--all", "-D", str(main), "-D", str(third), "--yes", "-c", str(cfg_file)]
        two = run(cli_mod.app, args)
        assert two.exit_code == 0, two.output
        assert len(emitted) == 1 and emitted[0]["command"] == "purge"
        assert [p["base_dir"] for p in emitted[0]["locations"]] == [str(main), str(third)]
        assert not list(main.glob("**/*.dump")) and not list(third.glob("**/*.dump"))

    def test_a_missing_location_is_refused(self, tmp_path):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(f"BASE_DIR={tmp_path.as_posix()}\nDB_TYPE=postgres\n", encoding="utf-8")
        args = ["purge", "--all", "--dir", str(tmp_path / "nope"), "-y", "-c", str(cfg_file)]
        bad = CliRunner().invoke(cli_mod.app, args)
        assert bad.exit_code == 1 and "not found" in bad.output

    def test_incremental_databases_are_skipped_entirely(self, tmp_path):
        from fuelrod_backup.purge import build_plan

        entries = self._entries(tmp_path, [30, 40])
        for flags in ({"older_than_days": 10}, {"keep_last": 0}, {"everything": True}):
            plan = build_plan(entries, skip_databases={("postgres", "app")}, **flags)
            assert plan.doomed == [] and plan.skipped == [("postgres", "app")]

    def test_incremental_databases_come_from_state_files_and_config(self, tmp_path):
        from fuelrod_backup.config import Config, DbType
        from fuelrod_backup.purge import incremental_databases

        (tmp_path / "postgres" / "fromstate").mkdir(parents=True)
        (tmp_path / "postgres" / "fromstate" / ".incremental_state.json").write_text("{}", encoding="utf-8")
        for engine, db in (("postgres", "app"), ("postgres", "plain"), ("mariadb", "crm")):
            (tmp_path / engine / db).mkdir(parents=True, exist_ok=True)
        cfg = Config()
        cfg.db_type = DbType.POSTGRES
        cfg.incremental = True
        cfg.incremental_databases = ["app"]
        assert incremental_databases(tmp_path, [cfg]) == {("postgres", "fromstate"), ("postgres", "app")}
        cfg.incremental_databases = []  # blank list = every database of that engine
        assert incremental_databases(tmp_path, [cfg]) == {
            ("postgres", "fromstate"), ("postgres", "app"), ("postgres", "plain"),
        }
        cfg.incremental = False
        assert incremental_databases(tmp_path, [cfg]) == {("postgres", "fromstate")}

    def test_cli_skips_incremental_databases_unless_asked(self, tmp_path):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        self._entries(tmp_path, [50])
        cfg_file = tmp_path / ".backup"
        cfg_file.write_text(
            f"BASE_DIR={tmp_path.as_posix()}\nDB_TYPE=postgres\nINCREMENTAL=true\n"
            'INCREMENTAL_DATABASES=["app"]\n', encoding="utf-8",
        )
        run = CliRunner().invoke
        done = run(cli_mod.app, ["purge", "--older-than", "10", "--yes", "-c", str(cfg_file)])
        assert done.exit_code == 0, done.output
        assert list((tmp_path / "postgres" / "app").glob("*.dump")), "an incremental database is left alone"
        args = ["purge", "--older-than", "10", "--yes", "--include-incremental", "-c", str(cfg_file)]
        forced = run(cli_mod.app, args)
        assert forced.exit_code == 0, forced.output
        assert not list((tmp_path / "postgres").glob("**/*.dump"))


class TestIncludeGlobs:
    def test_split_globs(self):
        from fuelrod_backup.config import split_globs

        assert split_globs("postgres/** | *.dump.gz") == ["postgres/**", "*.dump.gz"]
        assert split_globs("") == []

    def test_config_keys_load(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config

        f = tmp_path / ".backup"
        f.write_text("PUSH_INCLUDE=postgres/** | *.gz\nPULL_INCLUDE=mariadb/**\n", encoding="utf-8")
        cfg = load_config(f)
        assert cfg.push_include == ["postgres/**", "*.gz"] and cfg.pull_include == ["mariadb/**"]


class TestPerEngineLists:
    def _file(self, tmp_path, body):
        f = tmp_path / ".backup"
        f.write_text(body, encoding="utf-8")
        return f

    def test_plain_key_belongs_to_db_type_only(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config

        f = self._file(tmp_path, 'DB_TYPE=postgres\nBACKUP_DATABASES=["app"]\nINCREMENTAL_DATABASES=["app"]\n')
        pg = load_config(f)
        assert pg.backup_databases == ["app"] and pg.incremental_databases == ["app"]
        my = load_config(f, db_type_override="mariadb")
        assert my.backup_databases == [] and my.incremental_databases == []

    def test_each_engine_reads_its_own_prefixed_list(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_all_configs, load_config

        f = self._file(tmp_path, (
            "DB_TYPE=postgres\nPG_HOST=h\nMY_HOST=h\nMS_HOST=h\n"
            'PG_BACKUP_DATABASES=["pgdb"]\nMY_BACKUP_DATABASES=["crm","shop"]\nMS_INCREMENTAL_DATABASES=["erp"]\n'
        ))
        by = {c.db_type.value: c for c in load_all_configs(f)}
        assert by["postgres"].backup_databases == ["pgdb"]
        assert by["mariadb"].backup_databases == ["crm", "shop"]
        assert by["mssql"].backup_databases == [] and by["mssql"].incremental_databases == ["erp"]
        assert by["postgres"].incremental_databases == []
        # single-engine commands honour the same prefixed key
        assert load_config(f, db_type_override="mariadb").backup_databases == ["crm", "shop"]

    def test_prefixed_key_beats_the_plain_one(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config

        f = self._file(tmp_path, 'DB_TYPE=postgres\nBACKUP_DATABASES=["old"]\nPG_BACKUP_DATABASES=["new"]\n')
        assert load_config(f).backup_databases == ["new"]

    def test_list_key_for_picks_the_right_form(self):
        from fuelrod_backup.commands.config_files import _list_key_for

        assert _list_key_for("postgres", "BACKUP_DATABASES", {"DB_TYPE": "postgres"}) == "BACKUP_DATABASES"
        assert _list_key_for("mariadb", "BACKUP_DATABASES", {"DB_TYPE": "postgres"}) == "MY_BACKUP_DATABASES"
        assert _list_key_for("postgres", "BACKUP_DATABASES", {"DB_TYPE": "postgres", "PG_HOST": "h"}) == (
            "PG_BACKUP_DATABASES"
        )

    def test_init_databases_writes_one_key_per_engine(self, tmp_path, clean_env, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod
        import fuelrod_backup.prompt as prompt_mod

        class _Ask:
            def __init__(self, value):
                self.value = value

            def ask(self):
                return self.value

        cfg_file = self._file(tmp_path, "DB_TYPE=postgres\nPG_HOST=h\nMY_HOST=h\n")
        picks = {"postgres": ["pgdb"], "mariadb": ["crm"]}
        seen = []

        def checkbox(message, choices):
            if "Which engines" in message:
                return _Ask(["postgres", "mariadb"])
            engine = message.split(":")[0]
            seen.append(engine)
            return _Ask(picks[engine])

        monkeypatch.setattr(
            prompt_mod, "Choice", lambda title, checked=False, value=None: (title, checked), raising=False,
        )
        monkeypatch.setattr(prompt_mod, "checkbox", checkbox, raising=False)
        monkeypatch.setattr(
            prompt_mod, "confirm", lambda msg, *a, **k: _Ask("never be backed up" not in msg), raising=False,
        )
        monkeypatch.setattr(
            "fuelrod_backup.adapters.get_adapter",
            lambda c: type("A", (), {
                "check_connection": lambda s: None,
                "list_databases": lambda s, e=c.db_type.value: {"postgres": ["pgdb", "x"], "mariadb": ["crm", "y"]}[e],
            })(),
        )
        result = CliRunner().invoke(cli_mod.app, ["init", "databases", "--output", str(cfg_file)])
        assert result.exit_code == 0, result.output
        text = cfg_file.read_text(encoding="utf-8")
        assert 'PG_BACKUP_DATABASES=["pgdb"]' in text and 'MY_BACKUP_DATABASES=["crm"]' in text
        assert seen == ["postgres", "mariadb"]


class TestCommandAliases:
    def test_aliases_are_hidden_and_resolve_to_their_target(self):
        from fuelrod_backup import cli as cli_mod

        by_name = {c.name: c for c in cli_mod.app.registered_commands}
        for alias, target in cli_mod.COMMAND_ALIASES.items():
            assert by_name[alias].hidden is True
            real = next(c for c in cli_mod.app.registered_commands if c.callback is cli_mod._ALIAS_TARGETS[target])
            assert real.name in (target, None) and by_name[alias].callback is real.callback

    def test_alias_runs_like_the_command(self):
        from typer.testing import CliRunner

        from fuelrod_backup import cli as cli_mod

        runner = CliRunner()
        for alias, target in cli_mod.COMMAND_ALIASES.items():
            res = runner.invoke(cli_mod.app, [alias, "--help"])
            assert res.exit_code == 0, (alias, res.output)
            assert "Usage" in res.output
        listing = runner.invoke(cli_mod.app, ["--help"]).output
        panel = listing.split("Commands")[-1]  # the intro names the aliases; the command table must not list them
        assert not any(f"│ {alias} " in panel for alias in cli_mod.COMMAND_ALIASES)
        assert "bk = backup" in listing


class TestRestoreRoots:
    def _cfg(self, tmp_path, *extra):
        from fuelrod_backup.config import Config

        cfg = Config()
        (tmp_path / "main" / "postgres").mkdir(parents=True, exist_ok=True)
        cfg.base_dir = str(tmp_path / "main")
        cfg.restore_dirs = [str(p) for p in extra]
        return cfg

    def test_config_parses_pipe_separated_paths_keeping_spaces(self):
        from fuelrod_backup.config import split_paths

        assert split_paths('D:\\one drive\\db | "E:\\usb" |  ') == ["D:\\one drive\\db", "E:\\usb"]

    def test_restore_dirs_load_from_config(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config

        f = tmp_path / ".backup"
        f.write_text(f"BASE_DIR={tmp_path}\nRESTORE_DIRS={tmp_path}/a | {tmp_path}/b\n", encoding="utf-8")
        assert load_config(f).restore_dirs == [f"{tmp_path}/a", f"{tmp_path}/b"]

    def test_roots_start_with_base_dir_and_drop_duplicates(self, tmp_path):
        cfg = self._cfg(tmp_path, tmp_path / "main", tmp_path / "archive")
        assert cfg.restore_roots() == [cfg.base_dir, str(tmp_path / "archive")]
        assert cfg.restore_root() == cfg.base_dir

    def test_from_dir_wins_and_must_exist(self, tmp_path):
        from fuelrod_backup.restore import choose_restore_root

        cfg = self._cfg(tmp_path)
        other = tmp_path / "usb"
        other.mkdir()
        assert choose_restore_root(cfg, str(other), interactive=False) == str(other.resolve())
        with pytest.raises(SystemExit):
            choose_restore_root(self._cfg(tmp_path), str(tmp_path / "nope"), interactive=False)

    def test_prompts_when_several_roots_exist(self, tmp_path, monkeypatch):
        import fuelrod_backup.restore as restore_mod

        archive = tmp_path / "archive"
        archive.mkdir()
        cfg = self._cfg(tmp_path, archive, tmp_path / "gone")
        seen = {}

        class Ask:
            def __init__(self, v):
                self.v = v

            def ask(self):
                return self.v

        def select(message, choices, default=None):
            seen["titles"] = [c.title for c in choices]
            seen["disabled"] = [c.disabled for c in choices]
            return Ask(str(archive))

        monkeypatch.setattr(restore_mod.questionary, "select", select)
        monkeypatch.setattr(restore_mod.sys.stdin, "isatty", lambda: True, raising=False)
        assert restore_mod.choose_restore_root(cfg, None, interactive=True) == str(archive.resolve())
        assert cfg.restore_root() == str(archive.resolve())
        assert "(BASE_DIR)" in seen["titles"][0] and "[postgres]" in seen["titles"][0]
        assert seen["disabled"][2] and "not found" in seen["titles"][2]

    def test_non_interactive_uses_base_dir_and_single_root_never_prompts(self, tmp_path, monkeypatch):
        import fuelrod_backup.restore as restore_mod

        archive = tmp_path / "archive"
        archive.mkdir()
        cfg = self._cfg(tmp_path, archive)
        monkeypatch.setattr(restore_mod.questionary, "select", lambda *a, **k: pytest.fail("must not prompt"))
        assert restore_mod.choose_restore_root(cfg, None, interactive=False) == cfg.base_dir
        solo = self._cfg(tmp_path)
        monkeypatch.setattr(restore_mod.sys.stdin, "isatty", lambda: True, raising=False)
        assert restore_mod.choose_restore_root(solo, None, interactive=True) == solo.base_dir

    def test_missing_base_dir_falls_back_to_the_only_existing_root(self, tmp_path):
        from fuelrod_backup.restore import choose_restore_root

        cfg = self._cfg(tmp_path, tmp_path / "archive")
        (tmp_path / "archive").mkdir()
        import shutil

        shutil.rmtree(tmp_path / "main")
        assert choose_restore_root(cfg, None, interactive=False) == str((tmp_path / "archive").resolve())

    def test_engine_choice_looks_in_the_chosen_root(self, tmp_path):
        from fuelrod_backup.engine_select import candidate_engines

        archive = tmp_path / "archive"
        (archive / "mariadb").mkdir(parents=True)
        cfg = self._cfg(tmp_path)
        cfg.restore_dir = str(archive)
        assert "mariadb" in candidate_engines(cfg, None)


class TestInitRestore:
    def _run(self, cfg_file, *args):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        return CliRunner().invoke(cli_mod.app, ["init", "restore", "--output", str(cfg_file), *args])

    def test_add_remove_and_clear_merge_into_the_config(self, tmp_path):
        from fuelrod_backup.config import _parse_env_file

        f = tmp_path / ".backup"
        f.write_text("BASE_DIR=./db\nKEEP_DAYS=7\n# keep me\n", encoding="utf-8")
        usb = tmp_path / "usb drive"
        usb.mkdir()
        res = self._run(f, "--add", str(usb), "--add", "./db", "--add", str(tmp_path / "later"))
        assert res.exit_code == 0, res.output
        raw = _parse_env_file(f)
        assert raw["RESTORE_DIRS"] == f"{usb} | {tmp_path / 'later'}"  # BASE_DIR itself is not duplicated
        assert raw["KEEP_DAYS"] == "7" and "# keep me" in f.read_text(encoding="utf-8")

        assert self._run(f, "--remove", str(usb)).exit_code == 0
        assert _parse_env_file(f)["RESTORE_DIRS"] == str(tmp_path / "later")

        assert self._run(f, "--clear").exit_code == 0
        assert "RESTORE_DIRS" not in _parse_env_file(f)
        assert "No changes" in self._run(f, "--clear").output

    def test_creates_the_file_when_missing(self, tmp_path):
        from fuelrod_backup.config import _parse_env_file

        f = tmp_path / "new" / ".backup"
        f.parent.mkdir()
        assert self._run(f, "--add", str(tmp_path)).exit_code == 0
        assert _parse_env_file(f)["RESTORE_DIRS"] == str(tmp_path)


class TestRemoteRestoreRoots:
    def test_looks_remote_tells_remotes_from_folders(self):
        from fuelrod_backup.config import looks_remote

        for spec in ("s3:bucket/dir", "akilimo-bkp:db-backup", "gdrive:"):
            assert looks_remote(spec), spec
        for spec in ("D:\\backups", "D:/backups", "./a:b", "/mnt/usb", "relative/dir", "C:\\x\\y"):
            assert not looks_remote(spec), spec

    def test_roots_keep_remotes_untouched_and_dedupe_them(self, tmp_path):
        from fuelrod_backup.config import Config

        cfg = Config()
        cfg.base_dir = str(tmp_path)
        cfg.restore_dirs = ["s3:Bucket/db", "s3:bucket/db/", str(tmp_path / "x")]
        assert cfg.restore_roots() == [str(tmp_path), "s3:Bucket/db", str(tmp_path / "x")]

    def test_from_dir_accepts_a_remote_without_checking_the_disk(self, tmp_path):
        from fuelrod_backup.config import Config
        from fuelrod_backup.restore import choose_restore_root

        cfg = Config()
        cfg.base_dir = str(tmp_path)
        assert choose_restore_root(cfg, "s3:bucket/db-backup", interactive=False) == "s3:bucket/db-backup"
        assert cfg.restore_root() == "s3:bucket/db-backup"

    def test_remote_is_offered_in_the_prompt_and_marked(self, tmp_path, monkeypatch):
        import fuelrod_backup.restore as restore_mod
        from fuelrod_backup.config import Config

        cfg = Config()
        (tmp_path / "postgres").mkdir()
        cfg.base_dir = str(tmp_path)
        cfg.restore_dirs = ["s3:bucket/db-backup"]
        seen = {}

        class Ask:
            def ask(self):
                return "s3:bucket/db-backup"

        def select(message, choices, default=None):
            seen["titles"] = [c.title for c in choices]
            return Ask()

        monkeypatch.setattr(restore_mod.questionary, "select", select)
        monkeypatch.setattr(restore_mod.sys.stdin, "isatty", lambda: True, raising=False)
        monkeypatch.setattr("fuelrod_backup.restore_source.rclone_available", lambda: False)  # no engine probing
        assert restore_mod.choose_restore_root(cfg, None, interactive=True) == "s3:bucket/db-backup"
        assert "(remote)" in seen["titles"][1]

    def test_staging_downloads_only_the_newest_per_database(self, tmp_path, monkeypatch):
        import fuelrod_backup.restore_source as rs
        from fuelrod_backup.config import Config, DbType
        from fuelrod_backup.quota import RemoteFile

        files = [RemoteFile(f"app/app_{i}.dump", 10, float(i)) for i in range(1, 6)]
        files += [RemoteFile("app/manifest_5.txt", 1, 5.0), RemoteFile("crm/crm_1.dump", 5, 1.0),
                  RemoteFile("../evil.dump", 1, 9.0)]
        monkeypatch.setattr(rs, "rclone_available", lambda: True)
        monkeypatch.setattr(rs, "list_remote", lambda path, extra: (seen.update(source=path), files)[1])
        seen = {}

        class Done:
            returncode = 0
            stderr = b""

        def fake_rclone(args, timeout, label=""):
            listing = Path(args[args.index("--files-from-raw") + 1]).read_text(encoding="utf-8").split("\n")
            seen["args"], seen["listing"] = args, sorted(listing)
            for rel in listing:
                target = Path(args[2]) / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text("x")
            return Done()

        monkeypatch.setattr(rs, "run_rclone_process", fake_rclone)
        cfg = Config()
        cfg.db_type = DbType.POSTGRES
        cfg.restore_dir = "s3:bucket/db-backup"
        staging = rs.stage_remote_root(cfg, latest=2)
        try:
            assert seen["source"] == "s3:bucket/db-backup/postgres"
            assert seen["listing"] == [
                "app/app_4.dump", "app/app_5.dump", "app/manifest_5.txt", "crm/crm_1.dump",
            ]
            assert (staging / "postgres" / "app" / "app_5.dump").is_file()
            assert not (staging.parent / "evil.dump").exists()
        finally:
            rs.cleanup_stages()
        assert not staging.exists()

    def test_keep_leaves_the_download_in_place(self, tmp_path, monkeypatch):
        import shutil

        import fuelrod_backup.restore_source as rs
        from fuelrod_backup.config import Config, DbType
        from fuelrod_backup.quota import RemoteFile

        monkeypatch.setattr(rs, "rclone_available", lambda: True)
        monkeypatch.setattr(rs, "list_remote", lambda p, e: [RemoteFile("app/a.dump", 1, 1.0)])

        class Done:
            returncode = 0
            stderr = b""

        monkeypatch.setattr(rs, "run_rclone_process", lambda *a, **k: Done())
        cfg = Config()
        cfg.db_type = DbType.POSTGRES
        cfg.restore_dir = "s3:b/x"
        staging = rs.stage_remote_root(cfg, latest=1, keep=True)
        rs.cleanup_stages()
        assert staging.exists()
        shutil.rmtree(staging)

    def test_an_empty_remote_is_a_clear_error(self, monkeypatch):
        import fuelrod_backup.restore_source as rs
        from fuelrod_backup.config import Config

        monkeypatch.setattr(rs, "rclone_available", lambda: True)
        monkeypatch.setattr(rs, "list_remote", lambda p, e: [])
        cfg = Config()
        cfg.restore_dir = "s3:b/x"
        with pytest.raises(SystemExit):
            rs.stage_remote_root(cfg)

    def test_init_restore_accepts_remotes(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod
        from fuelrod_backup.config import _parse_env_file

        monkeypatch.setattr("fuelrod_backup.storage.list_remotes", lambda: ["s3-backup"])
        f = tmp_path / ".backup"
        res = CliRunner().invoke(cli_mod.app, [
            "init", "restore", "-o", str(f), "--add", "s3-backup:db-backup", "--add", "ghost:x",
            "--add", "S3-BACKUP:db-backup/",
        ])
        assert res.exit_code == 0, res.output
        assert _parse_env_file(f)["RESTORE_DIRS"] == "s3-backup:db-backup | ghost:x"
        assert "no remote named 'ghost'" in res.output.replace("\n", " ")


class TestInitRestorePicker:
    class Q:
        """Scripted prompts: select/text pop from queues; confirm answers a fixed value."""

        class Choice:
            def __init__(self, title, value=None, disabled=None, checked=False):
                self.title, self.value, self.disabled = title, value, disabled

        def __init__(self, selects, texts=(), confirm=False):
            self.selects, self.texts, self._confirm = list(selects), list(texts), confirm
            self.menus = []

        def _a(self, v):
            class A:
                def ask(_s):
                    return v
            return A()

        def select(self, message, choices, default=None):
            self.menus.append((message, [c.title for c in choices], [c.value for c in choices]))
            pick = self.selects.pop(0)
            return self._a(pick(choices) if callable(pick) else pick)

        def text(self, message, default=""):
            return self._a(self.texts.pop(0))

        def confirm(self, message, default=False):
            return self._a(self._confirm)

    def _cfg(self, tmp_path):
        f = tmp_path / ".backup"
        f.write_text(
            f"BASE_DIR={tmp_path}/db\nPUSH_REMOTE=s3-backup:db-backup | D:/OneDrive/Backups\n"
            "PULL_REMOTE=akilimo-bkp:in\n",
            encoding="utf-8",
        )
        return f

    def test_suggests_push_and_pull_places_and_skips_taken_ones(self, tmp_path, monkeypatch):
        from fuelrod_backup.commands.init_focused import _ask_restore_root

        monkeypatch.setattr("fuelrod_backup.storage.rclone_available", lambda: False)
        q = self.Q(["use:s3-backup:db-backup"])
        taken = lambda s: s == "D:/OneDrive/Backups"  # noqa: E731
        assert _ask_restore_root(q, self._cfg(tmp_path), taken) == "s3-backup:db-backup"
        titles = q.menus[0][1]
        assert "s3-backup:db-backup  (push destination)" in titles
        assert "akilimo-bkp:in  (pull source)" in titles
        assert not any("OneDrive" in t for t in titles)  # already a root
        assert any("none configured" in t for t in titles)  # rclone missing: remote option is disabled

    def test_rclone_remote_flow_builds_name_path(self, tmp_path, monkeypatch):
        from fuelrod_backup.commands.init_focused import _ask_restore_root

        monkeypatch.setattr("fuelrod_backup.storage.rclone_available", lambda: True)
        monkeypatch.setattr("fuelrod_backup.storage.list_remotes", lambda: ["s3-backup", "akilimo-bkp"])
        q = self.Q(["remote", "akilimo-bkp"], texts=["/archive/db/"])
        assert _ask_restore_root(q, self._cfg(tmp_path), lambda s: False) == "akilimo-bkp:archive/db"
        assert set(q.menus[1][1]) == {"akilimo-bkp:", "s3-backup:"}

    def test_local_manual_and_cancel(self, tmp_path, monkeypatch):
        from fuelrod_backup.commands.init_focused import _ask_restore_root

        monkeypatch.setattr("fuelrod_backup.storage.rclone_available", lambda: False)
        cfg = self._cfg(tmp_path)
        assert _ask_restore_root(self.Q(["local"], texts=["E:/usb/db"]), cfg, lambda s: False) == "E:/usb/db"
        assert _ask_restore_root(self.Q(["manual"], texts=["gdrive:x"]), cfg, lambda s: False) == "gdrive:x"
        assert _ask_restore_root(self.Q(["cancel"]), cfg, lambda s: False) == ""
        assert _ask_restore_root(self.Q([None]), cfg, lambda s: False) == ""

    def test_menu_adds_a_suggested_remote_and_saves(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod
        import fuelrod_backup.prompt as prompt_mod
        from fuelrod_backup.config import _parse_env_file

        monkeypatch.setattr("fuelrod_backup.storage.rclone_available", lambda: False)
        cfg = self._cfg(tmp_path)
        q = self.Q(["add", "use:s3-backup:db-backup", "done"], confirm=True)
        monkeypatch.setattr(prompt_mod, "select", q.select, raising=False)
        monkeypatch.setattr(prompt_mod, "text", q.text, raising=False)
        monkeypatch.setattr(prompt_mod, "confirm", q.confirm, raising=False)
        monkeypatch.setattr(prompt_mod, "Choice", q.Choice, raising=False)
        res = CliRunner().invoke(cli_mod.app, ["init", "restore", "-o", str(cfg)])
        assert res.exit_code == 0, res.output
        assert _parse_env_file(cfg)["RESTORE_DIRS"] == "s3-backup:db-backup"


class TestIncrementalCheck:
    class Adapter:
        supports_incremental = True
        incremental_kind = "differential"

        def __init__(self, can=True, pending=True, blocker=None, prereqs=(), signature=None):
            self.can, self.pending, self.blocker, self.prereqs = can, pending, blocker, list(prereqs)
            self.signature = signature or {}

        def incremental_blocker(self, db):
            return self.blocker

        def incremental_prerequisites(self):
            return self.prereqs

        def can_incremental(self, db, state):
            return self.can

        def incremental_pending(self, db, state):
            return self.pending

        def table_change_signature(self, db):
            return self.signature

    def _cfg(self, tmp_path, **kw):
        from fuelrod_backup.config import Config

        cfg = Config()
        cfg.base_dir = str(tmp_path)
        cfg.incremental = True
        cfg.incremental_keep = 3
        for k, v in kw.items():
            setattr(cfg, k, v)
        return cfg

    def _chain(self, cfg, db="app", **state):
        import json

        d = Path(cfg.backup_dir) / db
        d.mkdir(parents=True)
        (d / f"{db}_1.bak").write_text("x")
        (d / ".incremental_state.json").write_text(
            json.dumps({"kind": "differential", "base": f"{db}_1.bak", **state}), encoding="utf-8",
        )
        return d

    def _row(self, cfg, adapter, prereq_ok=True, db="app"):
        from fuelrod_backup.incremental_check import check_database

        return check_database(cfg, adapter, db, prereq_ok)

    def test_no_chain_means_a_full_backup_comes_first(self, tmp_path):
        row = self._row(self._cfg(tmp_path), self.Adapter())
        assert (row.status, row.next_run) == ("needs-full", "full") and "no full backup" in row.detail

    def test_ready_increment_or_skip(self, tmp_path):
        cfg = self._cfg(tmp_path)
        self._chain(cfg, chain_depth=1)
        assert self._row(cfg, self.Adapter(pending=True)).next_run == "increment"
        row = self._row(cfg, self.Adapter(pending=False))
        assert row.status == "ready" and row.next_run.startswith("skip") and row.chain_depth == 1

    def test_full_chain_and_invalid_base_need_a_new_full(self, tmp_path):
        cfg = self._cfg(tmp_path)
        self._chain(cfg, chain_depth=3)
        assert "chain is full" in self._row(cfg, self.Adapter()).detail
        cfg2 = self._cfg(tmp_path / "b")
        self._chain(cfg2, chain_depth=0)
        row = self._row(cfg2, self.Adapter(can=False))
        assert row.status == "needs-full" and "no longer be extended" in row.detail

    def test_missing_base_or_broken_state_file(self, tmp_path):
        cfg = self._cfg(tmp_path)
        d = self._chain(cfg)
        (d / "app_1.bak").unlink()
        assert "no longer exists" in self._row(cfg, self.Adapter()).detail
        (d / ".incremental_state.json").write_text("{not json")
        assert "unreadable" in self._row(cfg, self.Adapter()).detail

    def test_blocked_by_prerequisites_or_by_the_database_itself(self, tmp_path):
        cfg = self._cfg(tmp_path)
        assert self._row(cfg, self.Adapter(), prereq_ok=False).status == "blocked"
        row = self._row(cfg, self.Adapter(blocker="no differentials for master"), db="master")
        assert row.status == "blocked" and "master" in row.detail

    def test_excluded_and_disabled(self, tmp_path):
        cfg = self._cfg(tmp_path, incremental_databases=["crm"])
        assert self._row(cfg, self.Adapter()).status == "excluded"
        assert self._row(self._cfg(tmp_path, incremental=False), self.Adapter()).status == "disabled"

    def test_table_kind_counts_changed_tables(self, tmp_path):
        import json

        cfg = self._cfg(tmp_path)
        d = Path(cfg.backup_dir) / "app"
        d.mkdir(parents=True)
        (d / "app_1.dump").write_text("x")
        (d / ".incremental_state.json").write_text(
            json.dumps({"kind": "tables", "base": "app_1.dump", "signature": {"s.a": 1, "s.b": 1}}), encoding="utf-8",
        )
        same = self._row(cfg, self.Adapter(signature={"s.a": 1, "s.b": 1}))
        assert same.next_run.startswith("skip")
        changed = self._row(cfg, self.Adapter(signature={"s.a": 2, "s.b": 1, "s.c": 1}))
        assert changed.next_run == "increment of 2 table(s)"

    def test_engine_report_collects_prerequisites(self, tmp_path):
        from fuelrod_backup.config import DbType
        from fuelrod_backup.incremental_check import check_engine

        cfg = self._cfg(tmp_path, db_type=DbType.MARIADB)
        adapter = self.Adapter(prereqs=[("ok", "mysqlbinlog found", ""), ("fail", "log_bin is OFF", "enable it")])
        report = check_engine(cfg, adapter, ["app"])
        assert [p["status"] for p in report["prerequisites"]] == ["ok", "fail"]
        assert report["databases"][0]["status"] == "blocked"

    def test_adapter_hooks_report_real_prerequisites(self):
        from fuelrod_backup.adapters.mariadb import MariaDbAdapter
        from fuelrod_backup.adapters.mssql import MssqlAdapter
        from fuelrod_backup.config import Config, DbType

        cfg = Config()
        cfg.db_type = DbType.MARIADB
        cfg.mysql_binlog_cmd = "definitely-not-a-binary"
        cfg.use_docker = False
        maria = MariaDbAdapter(cfg)
        maria._query_rows = lambda sql, *a, **k: [{"Variable_name": "log_bin", "Value": "OFF"}]  # noqa: SLF001
        rows = maria.incremental_prerequisites()
        assert [r[0] for r in rows] == ["fail", "fail"]
        assert MssqlAdapter(cfg).incremental_blocker("master") and MssqlAdapter(cfg).incremental_blocker("app") is None

    def test_command_exit_codes(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        cfg = self._cfg(tmp_path, password="x")
        adapter = self.Adapter(prereqs=[("fail", "log_bin is OFF", "")])
        adapter.check_connection = lambda: None
        adapter.list_databases = lambda: ["app"]
        monkeypatch.setattr("fuelrod_backup.commands.incremental._engine_cfgs", lambda *a, **k: [cfg])
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: adapter)
        res = CliRunner().invoke(cli_mod.app, ["incremental-check"])
        assert res.exit_code == 3 and "blocked" in res.output
        adapter.prereqs = [("ok", "fine", "")]
        res = CliRunner().invoke(cli_mod.app, ["incremental-check"])
        assert res.exit_code == 0 and "needs-full" in res.output
        assert CliRunner().invoke(cli_mod.app, ["incremental-check", "--strict"]).exit_code == 3
        from fuelrod_backup.incremental_check import check_engine

        payload = check_engine(cfg, adapter, ["app"])  # what --json emits per engine
        assert set(payload) == {"engine", "supported", "enabled", "listed", "prerequisites", "databases"}
        row_keys = {"database", "applied", "status", "next_run", "detail", "base", "chain_depth", "hints"}
        assert set(payload["databases"][0]) == row_keys


def test_table_pattern_is_schema_qualified_and_quoted():
    from fuelrod_backup.adapters.postgres import _table_pattern

    assert _table_pattern("fuelrod.account_merge_logs") == '"fuelrod"."account_merge_logs"'
    assert _table_pattern('s.we"ird*') == '"s"."we""ird*"'
    assert _table_pattern("plain") == '"plain"'


class TestBinlogCommand:
    def _cfg(self, **kw):
        from fuelrod_backup.config import Config

        cfg = Config()
        cfg.use_docker = False
        for k, v in kw.items():
            setattr(cfg, k, v)
        return cfg

    def test_default_is_mariadb_binlog(self, monkeypatch):
        monkeypatch.setattr("shutil.which", lambda name: f"/usr/bin/{name}")
        cfg = self._cfg()
        assert cfg.mysql_binlog_cmd == "mariadb-binlog" and cfg.binlog_command() == "mariadb-binlog"

    def test_falls_back_to_mysqlbinlog_only_when_default_is_missing(self, monkeypatch):
        monkeypatch.setattr("shutil.which", lambda name: "/usr/bin/mysqlbinlog" if name == "mysqlbinlog" else None)
        assert self._cfg().binlog_command() == "mysqlbinlog"
        monkeypatch.setattr("shutil.which", lambda name: None)
        assert self._cfg().binlog_command() == "mariadb-binlog"  # nothing installed: keep the default for the error

    def test_explicit_command_and_docker_are_used_as_given(self, monkeypatch):
        monkeypatch.setattr("shutil.which", lambda name: None)
        assert self._cfg(mysql_binlog_cmd="/opt/maria/bin/mysqlbinlog").binlog_command() == "/opt/maria/bin/mysqlbinlog"
        assert self._cfg(use_docker=True).binlog_command() == "mariadb-binlog"

    def test_env_var_overrides_the_default(self, tmp_path, monkeypatch, clean_env, no_config_console):
        from fuelrod_backup.config import load_config

        monkeypatch.setenv("MYSQL_BINLOG_CMD", "custom-binlog")
        monkeypatch.setenv("DB_PASSWORD", "x")
        cfg = load_config(None, db_type_override="mariadb")
        assert cfg.mysql_binlog_cmd == "custom-binlog"


class TestIncrementalSchemas:
    class A:
        supports_incremental = True
        incremental_kind = "tables"

        def __init__(self, signature):
            self.signature = signature
            self.dumped = None

        def table_change_signature(self, db):
            return dict(self.signature)

        def backup_tables(self, db, out, tables):
            self.dumped = list(tables)
            out.write_text("x")

        def backup_db(self, db, out, **kw):
            out.write_text("x")

        dump_extension = ".dump"

        def incremental_state_after_full(self, db, dump):
            return {}

    def _cfg(self, tmp_path, schemas):
        from fuelrod_backup.config import Config

        cfg = Config()
        cfg.base_dir = str(tmp_path)
        cfg.incremental = True
        cfg.incremental_schemas = schemas
        cfg.compress = False
        cfg.encrypt = False
        return cfg

    def test_signature_is_limited_to_the_chosen_schemas(self, tmp_path):
        from fuelrod_backup.backup import tracked_signature

        adapter = self.A({"fuelrod.a": 1, "public.b": 2, "archive.c": 3})
        assert set(tracked_signature(adapter, "d", self._cfg(tmp_path, ["fuelrod"]))) == {"fuelrod.a"}
        assert set(tracked_signature(adapter, "d", self._cfg(tmp_path, []))) == {"fuelrod.a", "public.b", "archive.c"}

    def test_increment_ignores_changes_outside_the_chosen_schemas(self, tmp_path):
        from fuelrod_backup.backup import _backup_one

        cfg = self._cfg(tmp_path, ["fuelrod"])
        _backup_one("d", cfg, self.A({"fuelrod.a": 1, "archive.c": 1}))
        changed_elsewhere = self.A({"fuelrod.a": 1, "archive.c": 99})
        assert _backup_one("d", cfg, changed_elsewhere) is None  # nothing in the tracked schema moved
        changed_here = self.A({"fuelrod.a": 2, "archive.c": 99})
        assert _backup_one("d", cfg, changed_here) is not None
        assert changed_here.dumped == ["fuelrod.a"]

    def test_config_and_cli_flag(self, tmp_path, monkeypatch, clean_env, no_config_console):
        from fuelrod_backup.commands.backup_restore import _apply_incremental_dbs
        from fuelrod_backup.config import Config, load_config

        f = tmp_path / ".backup"
        f.write_text('DB_PASSWORD=x\nINCREMENTAL_SCHEMAS=["fuelrod","public"]\n', encoding="utf-8")
        assert load_config(f).incremental_schemas == ["fuelrod", "public"]
        cfg = Config()
        _apply_incremental_dbs(cfg, [], ["archive", "archive"])
        assert cfg.incremental and cfg.incremental_schemas == ["archive"]


def test_check_reports_a_full_postgres_chain_as_needing_a_new_full(tmp_path):
    import json

    from fuelrod_backup.config import Config
    from fuelrod_backup.incremental_check import check_database

    class A:
        incremental_kind = "tables"

        def incremental_blocker(self, db):
            return None

        def table_change_signature(self, db):
            return {"s.t": 2}

    cfg = Config()
    cfg.base_dir = str(tmp_path)
    cfg.incremental = True
    cfg.incremental_keep = 2
    d = Path(cfg.backup_dir) / "app"
    d.mkdir(parents=True)
    (d / "app_1.dump").write_text("x")
    (d / ".incremental_state.json").write_text(
        json.dumps({"kind": "tables", "base": "app_1.dump", "signature": {"s.t": 1}, "chain_depth": 2}),
        encoding="utf-8",
    )
    row = check_database(cfg, A(), "app", True)
    assert row.status == "needs-full" and "chain is full" in row.detail
    cfg.incremental_keep = 5
    assert check_database(cfg, A(), "app", True).status == "ready"


class TestPgDumpSpeed:
    def test_pack_and_unpack_round_trip(self, tmp_path):
        from fuelrod_backup.pgdump_dir import is_packed_directory, pack, unpacked

        folder = tmp_path / "dump"
        folder.mkdir()
        (folder / "toc.dat").write_bytes(b"toc")
        (folder / "1.dat.gz").write_bytes(b"data")
        out = tmp_path / "db_1.dump"
        pack(folder, out)
        assert is_packed_directory(out)
        with unpacked(out) as readable:
            assert readable.is_dir() and (readable / "toc.dat").read_bytes() == b"toc"
            kept = readable
        assert not kept.exists(), "the unpacked copy is removed afterwards"

    def test_custom_format_and_plain_files_are_passed_through(self, tmp_path):
        from fuelrod_backup.pgdump_dir import is_packed_directory, unpacked

        custom = tmp_path / "a.dump"
        custom.write_bytes(b"PGDMP" + b"\0" * 600)
        other = tmp_path / "b.dump"
        other.write_bytes(b"not a tar")
        assert not is_packed_directory(custom) and not is_packed_directory(other)
        assert not is_packed_directory(tmp_path / "missing.dump")
        with unpacked(custom) as readable:
            assert readable == custom

    def test_unpacking_refuses_paths_that_escape_the_folder(self, tmp_path):
        import tarfile

        from fuelrod_backup.pgdump_dir import unpacked

        evil = tmp_path / "evil.dump"
        with tarfile.open(evil, "w") as tar:
            payload = tmp_path / "x"
            payload.write_text("x")
            tar.add(payload, arcname="../escaped.txt")
        with pytest.raises(tarfile.TarError), unpacked(evil):
            pass
        assert not (tmp_path.parent / "escaped.txt").exists()

    def test_config_parsing(self, tmp_path, clean_env, no_config_console):
        from fuelrod_backup.config import load_config

        def load(text):
            f = tmp_path / ".backup"
            f.write_text("DB_PASSWORD=x\n" + text, encoding="utf-8")
            return load_config(f)

        cfg = load("")
        assert (cfg.pg_dump_jobs, cfg.pg_dump_level) == (1, None)
        cfg = load("PG_DUMP_JOBS=4\nPG_DUMP_LEVEL=1\n")
        assert (cfg.pg_dump_jobs, cfg.pg_dump_level) == (4, 1)
        cfg = load("PG_DUMP_JOBS=0\nPG_DUMP_LEVEL=12\n")
        assert (cfg.pg_dump_jobs, cfg.pg_dump_level) == (1, None)
        cfg = load("PG_DUMP_JOBS=abc\nPG_DUMP_LEVEL=0\n")
        assert (cfg.pg_dump_jobs, cfg.pg_dump_level) == (1, 0)

    def _adapter(self, **kw):
        from unittest.mock import MagicMock

        from fuelrod_backup.adapters.postgres import PostgresAdapter
        from fuelrod_backup.config import Config

        cfg = Config()
        cfg.use_docker = False
        for k, v in kw.items():
            setattr(cfg, k, v)
        adapter = PostgresAdapter(cfg)
        adapter._runner = MagicMock()
        return adapter

    def test_single_process_dump_uses_custom_format_and_level(self, tmp_path):
        adapter = self._adapter(pg_dump_level=1)
        adapter.backup_db("app", tmp_path / "app.dump", include_schemas=[], exclude_schemas=[])
        args = adapter._runner.pg_dump.call_args.args
        assert "-Fc" not in args and args[args.index("-F") + 1] == "c" and args[args.index("-Z") + 1] == "1"
        assert "-j" not in args

    def test_parallel_dump_uses_directory_format_and_packs_it(self, tmp_path, monkeypatch):
        adapter = self._adapter(pg_dump_jobs=4)
        packed = []
        monkeypatch.setattr("fuelrod_backup.pgdump_dir.pack", lambda folder, out: packed.append((folder.name, out)))
        out = tmp_path / "app.dump"
        adapter.backup_db("app", out, include_schemas=[], exclude_schemas=[])
        args = adapter._runner.pg_dump.call_args.args
        assert args[args.index("-F") + 1] == "d" and args[args.index("-j") + 1] == "4" and "-f" in args
        assert packed == [("dump", out)]
        assert not list(tmp_path.glob("*.dumpdir")), "the temporary folder is removed"

    def test_parallel_falls_back_in_docker_mode(self, tmp_path):
        adapter = self._adapter(pg_dump_jobs=4, use_docker=True)
        adapter.backup_db("app", tmp_path / "app.dump", include_schemas=[], exclude_schemas=[])
        args = adapter._runner.pg_dump.call_args.args
        assert "-j" not in args and args[args.index("-F") + 1] == "c"

    def test_compression_flag(self):
        assert self._adapter().dump_is_compressed() is True
        assert self._adapter(pg_dump_level=1).dump_is_compressed() is True
        assert self._adapter(pg_dump_level=0).dump_is_compressed() is False

    def test_backup_skips_gzip_for_an_already_compressed_dump(self, tmp_path):
        from unittest.mock import MagicMock

        from fuelrod_backup.backup import _backup_one
        from fuelrod_backup.config import Config, DbType

        def run(precompressed):
            cfg = Config()
            cfg.db_type = DbType.POSTGRES
            cfg.base_dir = str(tmp_path / str(precompressed))
            cfg.compress = True
            a = MagicMock()
            a.supports_incremental = False
            a.dump_extension = ".dump"
            a.dump_is_compressed.return_value = precompressed
            a.backup_db.side_effect = lambda db, out, **kw: out.write_text("x" * 50)
            return _backup_one("app", cfg, a)

        assert run(True).name.endswith(".dump")
        assert run(False).name.endswith(".dump.gz")


class TestPgDumpInitDetection:
    def test_only_asked_for_postgres_in_host_mode(self):
        from fuelrod_backup import settings as st

        jobs, level = st.BY_KEY["PG_DUMP_JOBS"], st.BY_KEY["PG_DUMP_LEVEL"]
        assert st.applies(jobs, {"DB_TYPE": "postgres", "USE_DOCKER": "false"})
        assert not st.applies(jobs, {"DB_TYPE": "postgres", "USE_DOCKER": "true"})
        assert not st.applies(jobs, {"DB_TYPE": "mariadb", "USE_DOCKER": "false"})
        assert st.applies(level, {"DB_TYPE": "postgres", "USE_DOCKER": "true"})
        assert not st.applies(level, {"DB_TYPE": "mssql"})

    def test_suggestions_follow_the_machine(self, monkeypatch):
        from fuelrod_backup import settings as st

        monkeypatch.setattr("os.cpu_count", lambda: 16)
        assert st.suggestion(st.BY_KEY["PG_DUMP_JOBS"])[0] == "8"
        monkeypatch.setattr("os.cpu_count", lambda: 4)
        assert st.suggestion(st.BY_KEY["PG_DUMP_JOBS"])[0] == "2"
        monkeypatch.setattr("os.cpu_count", lambda: 1)
        assert st.suggestion(st.BY_KEY["PG_DUMP_JOBS"]) is None
        assert st.suggestion(st.BY_KEY["PG_DUMP_LEVEL"])[0] == "1"
        assert st.suggestion(st.BY_KEY["KEEP_DAYS"]) is None


class TestExcludeDatabases:
    def _cfg(self, **kw):
        from fuelrod_backup.config import Config

        cfg = Config()
        for k, v in kw.items():
            setattr(cfg, k, v)
        return cfg

    def _adapter(self, names):
        from unittest.mock import MagicMock

        a = MagicMock()
        a.list_databases.return_value = names
        return a

    def test_excluded_databases_are_left_out(self):
        from fuelrod_backup.backup import _resolve_databases

        cfg = self._cfg(exclude_databases=["scratch"])
        assert _resolve_databases(None, cfg, self._adapter(["app", "scratch"])) == (["app"], None)

    def test_exclusion_wins_over_backup_databases(self):
        from fuelrod_backup.backup import _resolve_databases

        cfg = self._cfg(backup_databases=["app", "scratch"], exclude_databases=["scratch"])
        assert _resolve_databases(None, cfg, self._adapter(["app", "scratch", "x"]))[0] == ["app"]

    def test_explicit_db_overrides_config_but_not_cli_exclusion(self):
        from fuelrod_backup.backup import _resolve_databases

        cfg = self._cfg(exclude_databases=["scratch"])
        assert _resolve_databases(["scratch"], cfg, self._adapter([]))[0] == ["scratch"]
        cfg = self._cfg(exclude_databases_cli=["scratch"])
        names, err = _resolve_databases(["app", "scratch"], cfg, self._adapter([]))
        assert names == ["app"] and err is None
        names, err = _resolve_databases(["scratch"], cfg, self._adapter([]))
        assert names == [] and err

    def test_excluding_everything_is_an_error(self):
        from fuelrod_backup.backup import _resolve_databases

        names, err = _resolve_databases(None, self._cfg(exclude_databases=["a"]), self._adapter(["a"]))
        assert names == [] and "excluded" in err

    def test_per_engine_keys_are_loaded(self, tmp_path, clean_env, no_config_console):
        from fuelrod_backup.config import load_config

        f = tmp_path / ".backup"
        f.write_text(
            'DB_PASSWORD=x\nDB_TYPE=postgres\nBACKUP_EXCLUDE_DATABASES=["a"]\nMY_BACKUP_EXCLUDE_DATABASES=["b"]\n',
            encoding="utf-8",
        )
        assert load_config(f).exclude_databases == ["a"]
        assert load_config(f, db_type_override="mariadb").exclude_databases == ["b"]


class TestPerDatabaseSchemas:
    def test_parse_schema_map(self):
        from fuelrod_backup.config import parse_schema_map

        assert parse_schema_map("") == {}
        assert parse_schema_map('{"app":["public","public"],"crm":["sales"]}') == {"app": ["public"], "crm": ["sales"]}
        for bad in ('["x"]', '{"app":"public"}', "{bad"):
            with pytest.raises(ValueError):
                parse_schema_map(bad)

    def test_each_database_uses_its_own_schemas(self):
        from unittest.mock import MagicMock

        from fuelrod_backup.backup import tracked_signature
        from fuelrod_backup.config import Config

        cfg = Config()
        cfg.incremental_schemas = ["shared"]
        cfg.incremental_schema_map = {"app": ["public"]}
        adapter = MagicMock()
        adapter.table_change_signature.return_value = {"public.t": 1, "shared.s": 2, "sales.o": 3}
        assert tracked_signature(adapter, "app", cfg) == {"public.t": 1}
        assert tracked_signature(adapter, "other", cfg) == {"shared.s": 2}
        cfg.incremental_schemas = []
        assert tracked_signature(adapter, "other", cfg) == {"public.t": 1, "shared.s": 2, "sales.o": 3}

    def test_init_asks_for_every_database(self, tmp_path, monkeypatch):
        from types import SimpleNamespace


        class Ask:
            def __init__(self, v):
                self.v = v

            def ask(self):
                return self.v

        asked = []
        schemas = {"app": ["public", "audit"], "crm": ["sales", "hr"]}
        picks = {"app": ["public"], "crm": ["sales", "hr"]}

        def checkbox(message, choices):
            name = message.split(":")[0]
            asked.append(name)
            return Ask(picks[name])

        out = tmp_path / ".backup"
        out.write_text(
            'DB_PASSWORD=x\nINCREMENTAL=true\nINCREMENTAL_DATABASES=["app","crm"]\nINCREMENTAL_SCHEMAS=["old"]\n',
            encoding="utf-8",
        )
        monkeypatch.setattr(
            "fuelrod_backup.adapters.get_adapter",
            lambda c: SimpleNamespace(
                check_connection=lambda: None, list_databases=lambda: ["app", "crm"],
                get_user_schemas=lambda db: schemas[db],
            ),
        )
        q = SimpleNamespace(checkbox=checkbox, Choice=lambda title, checked=False, value=None: title, text=None)
        init_focused._configure_incremental_schemas(q, out, "postgres")
        text = out.read_text(encoding="utf-8")
        assert asked == ["app", "crm"]
        assert 'INCREMENTAL_DB_SCHEMAS={"app":["public"],"crm":["sales","hr"]}' in text
        assert "INCREMENTAL_SCHEMAS=" not in text


class TestReplaceRecentBackups:
    def _make(self, folder, name, age_minutes, stamp=None):
        import os
        import time

        f = folder / name
        f.write_bytes(b"x" * 10)
        m = time.time() - age_minutes * 60
        os.utime(f, (m, m))
        if stamp:
            (folder / f"manifest_{stamp}.txt").write_text("m", encoding="utf-8")
        return f

    def test_parse_duration(self):
        from fuelrod_backup.config import parse_duration

        assert parse_duration("15m") == 900 and parse_duration("90s") == 90 and parse_duration("2h") == 7200
        assert parse_duration("15") == 900 and parse_duration("1d") == 86400 and parse_duration("9d") == 86400
        for off in ("", "0", "off", "No", "false"):
            assert parse_duration(off) == 0
        for bad in ("soon", "15x", "-5m", "1.5h"):
            with pytest.raises(ValueError):
                parse_duration(bad)

    def test_config_is_off_by_default_and_15m_when_enabled(self, tmp_path, clean_env, no_config_console):
        from fuelrod_backup.config import load_config

        def load(text):
            f = tmp_path / ".backup"
            f.write_text("DB_PASSWORD=x\n" + text, encoding="utf-8")
            return load_config(f).replace_window

        assert load("") == 0
        assert load("BACKUP_REPLACE_WINDOW=1h\n") == 0, "the interval alone does not turn it on"
        assert load("BACKUP_REPLACE=true\n") == 900
        assert load("BACKUP_REPLACE=true\nBACKUP_REPLACE_WINDOW=30m\n") == 1800
        assert load("BACKUP_REPLACE=true\nBACKUP_REPLACE_WINDOW=nonsense\n") == 0

    def test_only_recent_full_backups_are_replaced(self, tmp_path):
        from fuelrod_backup.backup import _replace_recent

        new = self._make(tmp_path, "app_20261215_120500.dump", 0)
        recent = self._make(tmp_path, "app_20261215_120000.dump.gz", 5, "20261215_120000")
        old = self._make(tmp_path, "app_20261215_110000.dump", 65, "20261215_110000")
        inc = self._make(tmp_path, "app_20261215_120200_inc.dump", 3)
        removed = _replace_recent(tmp_path, new, 15 * 60, protect=set())
        assert not recent.exists() and not (tmp_path / "manifest_20261215_120000.txt").exists()
        assert new.exists() and old.exists() and inc.exists(), "outside the window, and increments, are kept"
        assert (tmp_path / "manifest_20261215_110000.txt").exists()
        assert {p.name for p in removed} == {recent.name, "manifest_20261215_120000.txt"}

    def test_live_chain_files_and_zero_window_are_left_alone(self, tmp_path):
        from fuelrod_backup.backup import _replace_recent

        new = self._make(tmp_path, "app_20261215_120500.dump", 0)
        base = self._make(tmp_path, "app_20261215_120000.dump", 5)
        assert _replace_recent(tmp_path, new, 900, protect={base.name}) == [] and base.exists()
        assert _replace_recent(tmp_path, new, 0, protect=set()) == [] and base.exists()

    def test_cli_flags(self):
        from types import SimpleNamespace

        from fuelrod_backup.commands.backup_restore import _apply_replace_window

        cfg = SimpleNamespace(replace_window=0)
        _apply_replace_window(cfg, None, None)
        assert cfg.replace_window == 0
        _apply_replace_window(cfg, None, True)
        assert cfg.replace_window == 900
        _apply_replace_window(cfg, "2h", None)
        assert cfg.replace_window == 7200
        _apply_replace_window(cfg, "2h", False)
        assert cfg.replace_window == 0, "--no-replace wins"
        import typer

        with pytest.raises(typer.Exit):
            _apply_replace_window(cfg, "soon", None)

    def test_backup_replaces_a_run_made_minutes_ago(self, tmp_path):
        from unittest.mock import MagicMock

        from fuelrod_backup.backup import _backup_one
        from fuelrod_backup.config import Config, DbType

        cfg = Config()
        cfg.db_type = DbType.POSTGRES
        cfg.base_dir = str(tmp_path)
        cfg.replace_window = 900
        a = MagicMock()
        a.supports_incremental = False
        a.dump_extension = ".dump"
        a.dump_is_compressed.return_value = False
        a.backup_db.side_effect = lambda db, out, **kw: out.write_text("x" * 50)
        first = _backup_one("app", cfg, a)
        import time as _t

        _t.sleep(1.1)  # file names carry a one-second stamp
        second = _backup_one("app", cfg, a)
        files = sorted(p.name for p in (tmp_path / "app").glob("*.dump")) if (tmp_path / "app").exists() else []
        folder = second.parent
        assert second.exists() and not first.exists() and sorted(p.name for p in folder.glob("*.dump")) == [second.name]
        cfg.replace_window = 0
        _t.sleep(1.1)
        third = _backup_one("app", cfg, a)
        assert second.exists() and third.exists() and files is not None


class TestDisabledEngines:
    def _config(self, tmp_path, extra=""):
        f = tmp_path / ".backup"
        f.write_text(
            "BASE_DIR=" + str(tmp_path / "bk").replace("\\", "/") + "\n"
            "PG_USERNAME=u\nPG_PASSWORD=p\nMY_USERNAME=u\nMY_PASSWORD=p\nMS_USERNAME=u\nMS_PASSWORD=p\n" + extra,
            encoding="utf-8",
        )
        return f

    def test_a_disabled_engine_is_left_out_but_its_settings_stay(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_all_configs

        f = self._config(tmp_path, 'DISABLED_ENGINES=["mssql"]\n')
        assert [c.db_type.value for c in load_all_configs(f)] == ["postgres", "mariadb"]
        assert "MS_USERNAME=u" in f.read_text(encoding="utf-8")

    def test_the_environment_wins_over_the_file(self, tmp_path, clean_env, monkeypatch):
        from fuelrod_backup.config import load_all_configs

        f = self._config(tmp_path, 'DISABLED_ENGINES=["mssql"]\n')
        monkeypatch.setenv("DISABLED_ENGINES", '["postgres","mariadb"]')
        assert [c.db_type.value for c in load_all_configs(f)] == ["mssql"]

    def test_every_engine_disabled_stops_with_exit_2(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_all_configs

        f = self._config(tmp_path, 'DISABLED_ENGINES=["postgres","mariadb","mssql"]\n')
        with pytest.raises(SystemExit) as stopped:
            load_all_configs(f)
        assert stopped.value.code == 2

    def test_the_default_db_type_cannot_be_a_disabled_engine_but_db_type_still_can(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config

        f = self._config(tmp_path, 'DB_TYPE=mssql\nDISABLED_ENGINES=["mssql"]\n')
        with pytest.raises(SystemExit) as stopped:
            load_config(f)
        assert stopped.value.code == 2
        assert load_config(f, db_type_override="mssql").db_type.value == "mssql"

    def test_validation_rejects_unknown_engines(self):
        from fuelrod_backup.config import parse_disabled_engines
        from fuelrod_backup.settings import BY_KEY, normalise

        assert parse_disabled_engines('["MSSQL", "mssql"]') == ["mssql"]
        with pytest.raises(ValueError):
            normalise(BY_KEY["DISABLED_ENGINES"], '["oracle"]')

    def test_the_engine_prompt_does_not_offer_disabled_engines(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config
        from fuelrod_backup.engine_select import candidate_engines

        f = self._config(tmp_path, 'DISABLED_ENGINES=["mssql"]\n')
        cfg = load_config(f)
        assert "mssql" not in candidate_engines(cfg, f)


class TestInitReplaceStep:
    cli = __import__("fuelrod_backup.commands.init_prompts", fromlist=["x"])

    class Q:
        def __init__(self, confirm, text):
            self._c, self._t = confirm, text

        def confirm(self, *a, **k):
            return type("A", (), {"ask": lambda s: self._c})()

        def text(self, *a, **k):
            return type("A", (), {"ask": lambda s: self._t})()

    def test_yes_writes_the_flag_and_the_window(self, tmp_path):
        f = tmp_path / ".backup"
        f.write_text("DB_TYPE=postgres\n", encoding="utf-8")
        self.cli._init_replace_window(self.Q(True, "30m"), f)
        text = f.read_text(encoding="utf-8")
        assert "BACKUP_REPLACE=true" in text and "BACKUP_REPLACE_WINDOW=30m" in text and "DB_TYPE=postgres" in text

    def test_a_bad_answer_is_rejected_then_the_default_is_kept(self, tmp_path):
        f = tmp_path / ".backup"
        f.write_text("DB_TYPE=postgres\n", encoding="utf-8")
        self.cli._init_replace_window(self.Q(True, "soon"), f)
        text = f.read_text(encoding="utf-8")
        assert "BACKUP_REPLACE=true" in text and "BACKUP_REPLACE_WINDOW" not in text

    def test_no_leaves_a_fresh_file_alone_and_turns_an_existing_setting_off(self, tmp_path):
        f = tmp_path / ".backup"
        f.write_text("DB_TYPE=postgres\n", encoding="utf-8")
        self.cli._init_replace_window(self.Q(False, ""), f)
        assert f.read_text(encoding="utf-8") == "DB_TYPE=postgres\n"
        f.write_text("BACKUP_REPLACE=true\nBACKUP_REPLACE_WINDOW=20m\n", encoding="utf-8")
        self.cli._init_replace_window(self.Q(False, ""), f)
        assert "BACKUP_REPLACE=false" in f.read_text(encoding="utf-8")


class TestWalPrune:
    SEG = "0000000100000000000000{:02X}"

    def _archive(self, tmp_path, ages_days):
        import os
        import time

        folder = tmp_path / "wal"
        folder.mkdir()
        for i, age in enumerate(ages_days, start=1):
            f = folder / self.SEG.format(i)
            f.write_bytes(b"w" * 100)
            t = time.time() - age * 86400
            os.utime(f, (t, t))
        return folder

    def test_segments_before_the_oldest_wanted_one_go(self, tmp_path):
        from fuelrod_backup.wal import prune

        folder = self._archive(tmp_path, [30, 20, 10, 3, 1])
        plan = prune(folder, 7)
        assert sorted(p.name for p in plan.remove) == [self.SEG.format(1), self.SEG.format(2), self.SEG.format(3)]
        assert sorted(p.name for p in folder.iterdir()) == [self.SEG.format(4), self.SEG.format(5)]
        assert plan.kept == 2 and plan.freed == 300

    def test_the_newest_segment_is_never_removed(self, tmp_path):
        from fuelrod_backup.wal import prune

        folder = self._archive(tmp_path, [50, 40, 30])
        prune(folder, 7)
        assert [p.name for p in folder.iterdir()] == [self.SEG.format(3)]

    def test_dry_run_removes_nothing_and_zero_days_keeps_everything(self, tmp_path):
        from fuelrod_backup.wal import prune

        folder = self._archive(tmp_path, [30, 20, 1])
        assert len(prune(folder, 7, dry_run=True).remove) == 2 and len(list(folder.iterdir())) == 3
        assert prune(folder, 0).remove == [] and len(list(folder.iterdir())) == 3

    def test_only_wal_names_are_touched_and_labels_follow_their_segment(self, tmp_path):
        import os
        import time

        from fuelrod_backup.wal import prune

        folder = self._archive(tmp_path, [30, 20, 1])
        old = time.time() - 40 * 86400
        for name in (
            self.SEG.format(1) + ".00000028.backup", "00000002.history", self.SEG.format(2) + ".partial",
            "notes.txt", "base.dump",
        ):
            (folder / name).write_text("x")
            os.utime(folder / name, (old, old))
        (folder / (self.SEG.format(1) + ".gz")).write_bytes(b"z")
        os.utime(folder / (self.SEG.format(1) + ".gz"), (old, old))
        (folder / "sub").mkdir()
        prune(folder, 7)
        left = sorted(p.name for p in folder.iterdir())
        assert self.SEG.format(1) not in left and self.SEG.format(1) + ".gz" not in left
        assert self.SEG.format(1) + ".00000028.backup" not in left
        for kept in ("00000002.history", self.SEG.format(2) + ".partial", "notes.txt", "base.dump", "sub"):
            assert kept in left

    def test_timelines_are_pruned_independently(self, tmp_path):
        import os
        import time

        from fuelrod_backup.wal import prune

        folder = tmp_path / "wal"
        folder.mkdir()
        for name, age in (("0000000100000000000000AA", 30), ("0000000100000000000000AB", 1),
                          ("0000000200000000000000AC", 30)):
            f = folder / name
            f.write_bytes(b"w")
            t = time.time() - age * 86400
            os.utime(f, (t, t))
        prune(folder, 7)
        assert sorted(p.name for p in folder.iterdir()) == ["0000000100000000000000AB", "0000000200000000000000AC"]

    def test_unsafe_folders_are_refused(self, tmp_path):
        from fuelrod_backup.wal import WalError, check_directory

        (tmp_path / "bk").mkdir()
        with pytest.raises(WalError):
            check_directory("", None)
        with pytest.raises(WalError):
            check_directory(tmp_path / "missing", None)
        with pytest.raises(WalError):
            check_directory("s3:bucket/wal", None)
        with pytest.raises(WalError):
            check_directory(tmp_path / "bk", tmp_path / "bk")
        with pytest.raises(WalError):
            check_directory(tmp_path, tmp_path / "bk")  # contains the backup folder
        assert check_directory(tmp_path / "bk", tmp_path / "elsewhere")

    def test_backup_prunes_by_default_only_for_postgres_with_a_folder(self, tmp_path):
        from fuelrod_backup.wal import prune_after_backup

        folder = self._archive(tmp_path, [30, 20, 1])
        cfg = _cfg(tmp_path / "bk", DbType.POSTGRES)
        cfg.wal_archive_dir = str(folder)
        assert prune_after_backup(cfg) is not None and len(list(folder.iterdir())) == 1
        cfg.wal_archive_dir = ""
        assert prune_after_backup(cfg) is None
        cfg.wal_archive_dir = str(folder)
        cfg.wal_prune = False
        assert prune_after_backup(cfg) is None
        cfg.wal_prune = True
        cfg.db_type = DbType.MARIADB
        assert prune_after_backup(cfg) is None

    def test_the_command_reports_and_dry_run_deletes_nothing(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        from fuelrod_backup import cli

        folder = self._archive(tmp_path, [30, 20, 1])
        cfg = _cfg(tmp_path / "bk", DbType.POSTGRES)
        cfg.wal_archive_dir = str(folder)
        monkeypatch.setattr("fuelrod_backup.commands.maintenance.load_config", lambda *a, **k: cfg)
        result = CliRunner().invoke(cli.app, ["wal-prune", "--dry-run"])
        assert result.exit_code == 0, result.output
        assert "Would remove" in result.output and len(list(folder.iterdir())) == 3
        result = CliRunner().invoke(cli.app, ["wal-prune"])
        assert "Removed" in result.output and len(list(folder.iterdir())) == 1


class TestBareCommandRunsBackup:
    def test_no_command_runs_backup_but_a_command_or_help_does_not(self, monkeypatch):
        from typer.testing import CliRunner

        from fuelrod_backup import cli as cli_mod

        calls = []
        monkeypatch.setattr(cli_mod, "backup", lambda **kw: calls.append(kw))
        runner = CliRunner()
        assert runner.invoke(cli_mod.app, []).exit_code == 0
        assert len(calls) == 1 and calls[0] == {"as_json": False}
        assert runner.invoke(cli_mod.app, ["--help"]).exit_code == 0
        assert runner.invoke(cli_mod.app, ["--version"]).exit_code == 0
        assert len(calls) == 1, "--help and --version never start a backup"
        runner.invoke(cli_mod.app, ["list", "--help"])
        assert len(calls) == 1, "naming another command never starts a backup"


class TestCheckShowsWhatIsApplied:
    def test_rows_say_whether_incremental_is_applied(self, tmp_path):
        from fuelrod_backup.incremental_check import check_engine

        cfg = _cfg(tmp_path, DbType.POSTGRES)
        cfg.incremental_databases = ["app"]
        adapter = type("A", (), {
            "supports_incremental": True, "incremental_kind": "tables",
            "incremental_prerequisites": lambda s: [("ok", "track_counts is on", "")],
            "incremental_blocker": lambda s, db: None,
        })()
        out = check_engine(cfg, adapter, ["app", "crm"])
        rows = {d["database"]: d for d in out["databases"]}
        assert rows["app"]["applied"] is True and rows["crm"]["applied"] is False
        assert rows["crm"]["status"] == "excluded" and out["listed"] == ["app"]

    def test_off_means_nothing_is_applied(self, tmp_path):
        from fuelrod_backup.incremental_check import check_database

        cfg = _cfg(tmp_path, DbType.POSTGRES)
        cfg.incremental = False
        assert check_database(cfg, object(), "app", True).as_dict()["applied"] is False
