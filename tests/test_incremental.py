"""Tests for PostgreSQL incremental backup bookkeeping."""

from __future__ import annotations

import json
import os
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from fuelrod_backup.backup import (
    _backup_one,
    _cleanup_old,
    _load_incremental_state,
    _protected_bases,
    changed_tables,
    incremental_chain,
    prune_incremental,
)
from fuelrod_backup.config import Config, DbType


def _write(path: Path, mtime: int, data: bytes = b"dump") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    os.utime(path, (mtime, mtime))
    return path


def _state(db_dir: Path, state: dict) -> None:
    (db_dir / ".incremental_state.json").write_text(json.dumps(state), encoding="utf-8")


# ──────────────────────────────────────────────────────────────────────────────
#  changed_tables
# ──────────────────────────────────────────────────────────────────────────────

class TestChangedTables:
    def test_new_table_is_included(self):
        assert changed_tables({}, {"users": 10}) == ["users"]

    def test_moved_counter_is_included(self):
        assert changed_tables({"users": 10}, {"users": 42}) == ["users"]

    def test_unchanged_table_is_skipped(self):
        assert changed_tables({"users": 10}, {"users": 10}) == []

    def test_dropped_table_is_not_dumped(self):
        # There is nothing to dump for a vanished table; its rows stay in the base.
        assert changed_tables({"users": 10, "orders": 5}, {"users": 10}) == []

    def test_mixed(self):
        assert changed_tables(
            {"a": 1, "b": 2, "c": 3},
            {"a": 1, "b": 9, "d": 4},
        ) == ["b", "d"]


# ──────────────────────────────────────────────────────────────────────────────
#  State sidecar
# ──────────────────────────────────────────────────────────────────────────────

class TestState:
    def test_missing_state(self, tmp_path):
        assert _load_incremental_state(tmp_path) is None

    def test_valid_state_round_trips(self, tmp_path):
        _write(tmp_path / "app_20260101_000000.dump", 100)
        _state(tmp_path, {"base": "app_20260101_000000.dump", "signature": {"public.t": 1}})
        loaded = _load_incremental_state(tmp_path)
        assert loaded["signature"] == {"public.t": 1}

    def test_corrupt_json_is_ignored(self, tmp_path):
        (tmp_path / ".incremental_state.json").write_text("{not json", encoding="utf-8")
        assert _load_incremental_state(tmp_path) is None

    def test_state_without_signature_is_ignored(self, tmp_path):
        _state(tmp_path, {"base": "app.dump"})
        assert _load_incremental_state(tmp_path) is None

    def test_vanished_base_forces_a_full_dump(self, tmp_path):
        # The increments on disk are worthless without their base.
        _state(tmp_path, {"base": "deleted.dump", "signature": {"public.t": 1}})
        assert _load_incremental_state(tmp_path) is None


# ──────────────────────────────────────────────────────────────────────────────
#  Pruning and chain resolution
# ──────────────────────────────────────────────────────────────────────────────

class TestPruneAndChain:
    def _chain_files(self, tmp_path) -> None:
        _write(tmp_path / "app_20260101_000000.dump", 100)
        for i, ts in enumerate((200, 300, 400)):
            _write(tmp_path / f"app_20260102_00000{i}_inc.dump", ts)

    def test_prune_keeps_newest(self, tmp_path):
        self._chain_files(tmp_path)
        removed = prune_incremental(tmp_path, keep=2)
        assert [p.name for p in removed] == ["app_20260102_000000_inc.dump"]
        assert (tmp_path / "app_20260101_000000.dump").exists()  # base untouched

    def test_prune_never_removes_the_base(self, tmp_path):
        _write(tmp_path / "app_20260101_000000.dump", 100)
        assert prune_incremental(tmp_path, keep=0) == []
        assert (tmp_path / "app_20260101_000000.dump").exists()

    def test_chain_lists_newer_increments_oldest_first(self, tmp_path):
        self._chain_files(tmp_path)
        chain = incremental_chain(tmp_path, tmp_path / "app_20260101_000000.dump")
        assert [p.name for p in chain] == [
            "app_20260102_000000_inc.dump",
            "app_20260102_000001_inc.dump",
            "app_20260102_000002_inc.dump",
        ]

    def test_chain_excludes_older_increments(self, tmp_path):
        self._chain_files(tmp_path)
        base = tmp_path / "app_20260102_000002_inc.dump"
        assert incremental_chain(tmp_path, base) == []

    def test_protected_bases_blocks_age_pruning(self, tmp_path):
        db_dir = tmp_path / "app"
        _write(db_dir / "app_20260101_000000.dump", 1)  # ancient
        _state(db_dir, {"base": "app_20260101_000000.dump", "signature": {}})
        protected = _protected_bases(tmp_path)
        assert protected == {"app_20260101_000000.dump"}
        _cleanup_old(str(tmp_path), days=1, protect=protected)
        assert (db_dir / "app_20260101_000000.dump").exists()


# ──────────────────────────────────────────────────────────────────────────────
#  _backup_one behaviour
# ──────────────────────────────────────────────────────────────────────────────

def _adapter(signature: dict[str, int], *, supports_incremental: bool = True) -> MagicMock:
    a = MagicMock()
    a.supports_incremental = supports_incremental
    a.dump_extension = ".dump"
    a.table_change_signature.side_effect = lambda db: dict(signature)
    a.backup_db.side_effect = lambda db, out, **kw: out.write_bytes(b"full")
    a.backup_tables.side_effect = lambda db, out, tables: out.write_bytes(b"inc")
    return a


def _cfg(tmp_path: Path) -> Config:
    c = Config()
    c.db_type = DbType.POSTGRES
    c.user = "postgres"
    c.password = "pw"
    c.base_dir = str(tmp_path)
    c.incremental = True
    return c


class TestBackupOne:
    def test_first_run_writes_a_full_dump_and_state(self, tmp_path):
        adapter = _adapter({"public.users": 10})
        cfg = _cfg(tmp_path)
        out = _backup_one("app", cfg, adapter)

        assert out is not None and out.name.endswith(".dump") and "_inc" not in out.name
        adapter.backup_tables.assert_not_called()
        state = _load_incremental_state(tmp_path / "postgres" / "app")
        assert state["base"] == out.name
        assert state["signature"] == {"public.users": 10}

    def test_second_run_with_no_changes_writes_nothing(self, tmp_path):
        cfg = _cfg(tmp_path)
        adapter = _adapter({"public.users": 10})
        _backup_one("app", cfg, adapter)

        assert _backup_one("app", cfg, _adapter({"public.users": 10})) is None

    def test_changed_tables_produce_an_increment(self, tmp_path):
        cfg = _cfg(tmp_path)
        base = _backup_one("app", cfg, _adapter({"public.users": 10, "public.orders": 5}))
        adapter = _adapter({"public.users": 10, "public.orders": 9})
        inc = _backup_one("app", cfg, adapter)

        assert inc is not None and "_inc.dump" in inc.name
        adapter.backup_tables.assert_called_once_with("app", inc, ["public.orders"])
        # The base of the chain must not be replaced by the increment.
        state = _load_incremental_state(tmp_path / "postgres" / "app")
        assert state["base"] == base.name

    def test_incremental_disabled_always_takes_a_full_dump(self, tmp_path):
        cfg = _cfg(tmp_path)
        cfg.incremental = False
        _backup_one("app", cfg, _adapter({"public.users": 10}))
        out = _backup_one("app", cfg, _adapter({"public.users": 10}))

        assert out is not None and "_inc" not in out.name

    def test_incremental_off_for_unsupported_engines(self, tmp_path):
        cfg = _cfg(tmp_path)
        adapter = _adapter({}, supports_incremental=False)
        out = _backup_one("app", cfg, adapter)

        assert out is not None and "_inc" not in out.name
        assert _load_incremental_state(tmp_path / "postgres" / "app") is None

    def test_compressed_increment_keeps_its_suffix(self, tmp_path):
        cfg = _cfg(tmp_path)
        cfg.compress = True
        _backup_one("app", cfg, _adapter({"public.users": 10}))
        inc = _backup_one("app", cfg, _adapter({"public.users": 11}))

        assert inc is not None and inc.name.endswith("_inc.dump.gz")

    def test_manifest_records_the_base_and_tables(self, tmp_path):
        cfg = _cfg(tmp_path)
        _backup_one("app", cfg, _adapter({"public.users": 10}))
        _backup_one("app", cfg, _adapter({"public.users": 11}))
        manifest = sorted((tmp_path / "postgres" / "app").glob("manifest_*.txt"))[-1].read_text()

        assert "Mode      : incremental" in manifest
        assert "Tables    : 1 changed" in manifest
        assert "  - public.users" in manifest

    def test_full_chain_starts_a_new_base_and_never_drops_an_increment(self, tmp_path):
        import os
        import time

        cfg = _cfg(tmp_path)
        cfg.incremental_keep = 2
        db_dir = tmp_path / "postgres" / "app"

        first = _backup_one("app", cfg, _adapter({"public.users": 1}))
        os.utime(first, (time.time() - 30, time.time() - 30))
        inc1 = _backup_one("app", cfg, _adapter({"public.users": 2}))
        os.utime(inc1, (time.time() - 20, time.time() - 20))
        inc2 = _backup_one("app", cfg, _adapter({"public.users": 3}))
        assert inc1.name.endswith("_inc.dump") and inc2.name.endswith("_inc.dump")
        assert inc1.exists() and inc2.exists(), "increments inside the limit are all kept"
        assert json.loads((db_dir / ".incremental_state.json").read_text())["chain_depth"] == 2

        os.utime(inc2, (time.time() - 10, time.time() - 10))
        new_base = _backup_one("app", cfg, _adapter({"public.users": 4}))
        assert not new_base.name.endswith("_inc.dump"), "limit reached: a new full backup, not a third increment"
        state = json.loads((db_dir / ".incremental_state.json").read_text())
        assert state["base"] == new_base.name and state["chain_depth"] == 0

    def test_depth_is_restored_for_state_written_without_it(self, tmp_path):
        cfg = _cfg(tmp_path)
        cfg.incremental_keep = 1
        first = _backup_one("app", cfg, _adapter({"public.users": 1}))
        db_dir = first.parent
        state = json.loads((db_dir / ".incremental_state.json").read_text())
        state.pop("chain_depth")
        (db_dir / ".incremental_state.json").write_text(json.dumps(state))
        assert _backup_one("app", cfg, _adapter({"public.users": 2})).name.endswith("_inc.dump")
        assert not _backup_one("app", cfg, _adapter({"public.users": 3})).name.endswith("_inc.dump")

    def test_failed_increment_leaves_no_artifact_behind(self, tmp_path):
        cfg = _cfg(tmp_path)
        _backup_one("app", cfg, _adapter({"app.orders": 1}))
        for m in (tmp_path / "postgres" / "app").glob("manifest_*.txt"):
            m.rename(m.with_name("manifest_20200101_000000.txt"))  # keep it apart from the next run's timestamp
        broken = _adapter({"app.orders": 2})
        broken.backup_tables.side_effect = RuntimeError("pg_dump failed")
        with pytest.raises(RuntimeError):
            _backup_one("app", cfg, broken)
        db_dir = tmp_path / "postgres" / "app"
        assert not list(db_dir.glob("*_inc.*"))
        assert len(list(db_dir.glob("manifest_*.txt"))) == 1

    def test_state_with_bare_table_names_starts_a_new_chain(self, tmp_path):
        db_dir = tmp_path / "app"
        db_dir.mkdir()
        (db_dir / "app_20260101_000000.dump").write_text("x")
        _state(db_dir, {"base": "app_20260101_000000.dump", "signature": {"orders": 1}})
        assert _load_incremental_state(db_dir) is None

    @pytest.mark.parametrize("bad", ["../evil", "a/b", "..\\evil"])
    def test_database_name_is_still_validated(self, tmp_path, bad):
        cfg = _cfg(tmp_path)
        with pytest.raises(SystemExit):
            _backup_one(bad, cfg, _adapter({}))


class TestForceFull:
    """`backup --full`: an incremental database starts a new chain with a full dump."""

    def _chain(self, tmp_path):
        cfg = _cfg(tmp_path)
        base = _backup_one("app", cfg, _adapter({"public.users": 10, "public.orders": 5}))
        inc = _backup_one("app", cfg, _adapter({"public.users": 10, "public.orders": 9}))
        assert base is not None and inc is not None and "_inc" in inc.name
        return cfg, base, inc

    def test_a_full_dump_is_written_even_when_nothing_changed(self, tmp_path):
        cfg = _cfg(tmp_path)
        _backup_one("app", cfg, _adapter({"public.users": 10}))
        assert _backup_one("app", cfg, _adapter({"public.users": 10})) is None  # normally: nothing to do

        cfg.force_full = True
        adapter = _adapter({"public.users": 10})
        out = _backup_one("app", cfg, adapter)

        assert out is not None and "_inc" not in out.name
        adapter.backup_tables.assert_not_called()
        state = _load_incremental_state(tmp_path / "postgres" / "app")
        assert state["base"] == out.name and state["chain_depth"] == 0 and state["increments"] == []

    def test_the_old_chain_is_released_to_normal_retention(self, tmp_path):
        from fuelrod_backup.backup import _active_chain_files

        cfg, base, inc = self._chain(tmp_path)
        folder = tmp_path / "postgres" / "app"
        assert {base.name, inc.name} <= _active_chain_files(tmp_path / "postgres")

        cfg.force_full = True
        new_base = _backup_one("app", cfg, _adapter({"public.users": 10, "public.orders": 9}))

        assert new_base is not None and new_base.name not in (base.name, inc.name)
        assert _load_incremental_state(folder)["base"] == new_base.name
        live = _active_chain_files(tmp_path / "postgres")
        assert new_base.name in live and base.name not in live and inc.name not in live, (
            "the old base and increments stop being protected, so KEEP_DAYS / KEEP_LAST / RETENTION remove them"
        )

    def test_the_next_run_continues_the_new_chain(self, tmp_path):
        cfg, _base, _inc = self._chain(tmp_path)
        cfg.force_full = True
        new_base = _backup_one("app", cfg, _adapter({"public.users": 10, "public.orders": 9}))

        cfg.force_full = False
        nxt = _backup_one("app", cfg, _adapter({"public.users": 10, "public.orders": 12}))

        assert nxt is not None and "_inc" in nxt.name
        assert _load_incremental_state(tmp_path / "postgres" / "app")["base"] == new_base.name

    def test_databases_outside_the_incremental_list_are_untouched(self, tmp_path):
        cfg = _cfg(tmp_path)
        cfg.incremental_databases = ["crm"]
        cfg.force_full = True
        out = _backup_one("app", cfg, _adapter({"public.users": 10}))

        assert out is not None and "_inc" not in out.name
        assert not (tmp_path / "postgres" / "app" / ".incremental_state.json").exists()

    def test_the_dry_run_shows_a_forced_full(self, tmp_path):
        from fuelrod_backup.backup_plan import FULL, INCREMENT, plan_database

        cfg, _base, _inc = self._chain(tmp_path)
        adapter = _adapter({"public.users": 10, "public.orders": 20})
        assert plan_database("app", cfg, adapter).action == INCREMENT

        cfg.force_full = True
        row = plan_database("app", cfg, adapter)
        assert row.action == FULL and "--full" in row.detail

    def test_the_dry_run_keeps_the_reason_for_databases_that_are_not_incremental(self, tmp_path):
        from fuelrod_backup.backup_plan import FULL, plan_database

        cfg = _cfg(tmp_path)
        cfg.incremental_databases = ["crm"]
        cfg.force_full = True
        row = plan_database("app", cfg, _adapter({}))
        assert row.action == FULL and "INCREMENTAL_DATABASES" in row.detail and "--full" not in row.detail



class TestVerifyMissing:
    """`verify --missing`: what is absent from the backups, judged from the files and the server's database list."""

    def _cfg(self, tmp_path):
        cfg = _cfg(tmp_path)
        cfg.push_delete_local = False
        return cfg

    def _adapter(self, *dbs):
        a = _adapter({})
        a.list_databases.return_value = list(dbs)
        return a

    def _check(self, cfg, adapter, **kw):
        from fuelrod_backup.completeness import check_engine

        return check_engine(cfg, adapter, None, **kw)

    def _findings(self, cfg, adapter, **kw):
        found, _note = self._check(cfg, adapter, **kw)
        return {(f.database, f.what): f for f in found}

    def test_a_database_without_any_backup_is_reported(self, tmp_path):
        cfg = self._cfg(tmp_path)
        cfg.incremental = False
        _backup_one("app", cfg, _adapter({}))
        found = self._findings(cfg, self._adapter("app", "crm"))

        assert ("crm", "no backup") in found and found[("crm", "no backup")].severity == "fail"
        assert not [k for k in found if k[0] == "app" and k[1] == "no backup"]

    def test_a_clean_backup_reports_nothing(self, tmp_path):
        cfg = self._cfg(tmp_path)
        cfg.incremental = False
        _backup_one("app", cfg, _adapter({}))
        assert self._check(cfg, self._adapter("app"))[0] == []

    def test_excluded_and_unlisted_databases_are_not_expected(self, tmp_path):
        cfg = self._cfg(tmp_path)
        cfg.incremental = False
        cfg.exclude_databases = ["scratch"]
        cfg.backup_databases = ["app", "scratch"]
        _backup_one("app", cfg, _adapter({}))
        assert self._check(cfg, self._adapter("app", "scratch", "other"))[0] == []

    def test_a_stale_backup_is_a_warning(self, tmp_path):
        import time

        cfg = self._cfg(tmp_path)
        cfg.incremental = False
        out = _backup_one("app", cfg, _adapter({}))
        old = time.time() - 5 * 86400
        os.utime(out, (old, old))
        found = self._findings(cfg, self._adapter("app"))
        assert found[("app", "stale")].severity == "warn" and "5d" in found[("app", "stale")].detail
        assert ("app", "stale") not in self._findings(cfg, self._adapter("app"), max_age=0)

    def test_a_missing_manifest_and_an_empty_file(self, tmp_path):
        cfg = self._cfg(tmp_path)
        cfg.incremental = False
        out = _backup_one("app", cfg, _adapter({}))
        next(out.parent.glob("manifest_*.txt")).unlink()
        out.write_bytes(b"")
        found = self._findings(cfg, self._adapter("app"))
        assert found[("app", "manifest")].severity == "warn"
        assert found[("app", "empty file")].severity == "fail"

    def test_an_incremental_chain_missing_its_base_or_an_increment(self, tmp_path):
        cfg, base, inc = TestForceFull()._chain(tmp_path)
        cfg.push_delete_local = False
        assert not [k for k in self._findings(cfg, self._adapter("app")) if k[1] in ("chain base", "increment")]

        inc.unlink()
        found = self._findings(cfg, self._adapter("app"))
        assert found[("app", "increment")].severity == "fail" and ("app", "chain base") not in found

        _backup_one("app", cfg, _adapter({"public.users": 10, "public.orders": 30}))  # a new increment on the base
        base.unlink()
        found = self._findings(cfg, self._adapter("app"))
        assert found[("app", "chain base")].severity == "fail"

        cfg.push_delete_local = True  # the files may simply have been moved to the destination
        found = self._findings(cfg, self._adapter("app"))
        assert found[("app", "chain base")].severity == "warn" and "pull" in found[("app", "chain base")].detail

    def test_incremental_on_without_a_chain_is_a_warning(self, tmp_path):
        cfg = self._cfg(tmp_path)
        cfg.incremental = False
        _backup_one("app", cfg, _adapter({}))
        cfg.incremental = True
        assert self._findings(cfg, self._adapter("app"))[("app", "chain state")].severity == "warn"

    def test_an_unreachable_server_falls_back_to_the_folders(self, tmp_path):
        cfg = self._cfg(tmp_path)
        cfg.incremental = False
        _backup_one("app", cfg, _adapter({}))
        adapter = _adapter({})
        adapter.list_databases.side_effect = RuntimeError("connection refused")
        found, note = self._check(cfg, adapter)
        assert found == [] and note and "connection refused" in note and "only the files" in note

    def test_the_command_exit_codes(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        from fuelrod_backup import cli

        cfg = self._cfg(tmp_path)
        cfg.incremental = False
        _backup_one("app", cfg, _adapter({}))
        monkeypatch.setattr("fuelrod_backup.commands.status._choose_cfg", lambda *a, **k: cfg)
        adapters = {"dbs": ("app",)}
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: self._adapter(*adapters["dbs"]))

        ok = CliRunner().invoke(cli.app, ["verify", "--missing"])
        assert ok.exit_code == 0 and "Nothing is missing" in ok.output.replace("\n", " "), ok.output

        adapters["dbs"] = ("app", "crm")
        bad = CliRunner().invoke(cli.app, ["verify", "--missing"])
        assert bad.exit_code == 3 and "crm" in bad.output and "no backup" in bad.output

        assert CliRunner().invoke(cli.app, ["verify", "--missing", "--max-age", "soon"]).exit_code == 2

    def test_missing_honours_the_chosen_folder(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        from fuelrod_backup import cli

        cfg = self._cfg(tmp_path / "primary")
        cfg.incremental = False
        (tmp_path / "primary").mkdir()
        other = self._cfg(tmp_path / "other")
        other.incremental = False
        _backup_one("app", other, _adapter({}))  # only the other folder holds a backup
        monkeypatch.setattr("fuelrod_backup.commands.status._choose_cfg", lambda *a, **k: cfg)
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: self._adapter("app"))

        assert CliRunner().invoke(cli.app, ["verify", "--missing"]).exit_code == 3
        ok = CliRunner().invoke(cli.app, ["verify", "--missing", "--dir", str(tmp_path / "other")])
        assert ok.exit_code == 0, ok.output

