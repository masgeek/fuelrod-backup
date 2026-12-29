"""INCREMENTAL_FULL_DAY (weekly full dump) and INCREMENTAL_KEEP_CHAINS (whole chains kept)."""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

from fuelrod_backup import backup
from fuelrod_backup.config import Config

DAY = 86400


def _touch(path: Path, age_days: float, now: float) -> Path:
    path.write_text("x", encoding="utf-8")
    stamp = now - age_days * DAY
    os.utime(path, (stamp, stamp))
    return path


def _chains(db_dir: Path, now: float) -> None:
    """Three chains: Sunday-ish fulls 14, 7 and 0 days old, each with two increments, plus manifests."""
    for n, age in enumerate((14, 7, 0)):
        stamp = datetime.fromtimestamp(now - age * DAY).strftime("%Y%m%d_%H%M%S")
        _touch(db_dir / f"app_{stamp}.dump", age, now)
        _touch(db_dir / f"manifest_{stamp}.txt", age, now)
        for i in (1, 2):
            if age:
                _touch(db_dir / f"app_{n}_{i}_inc.dump", age - i, now)


class TestChains:
    def test_each_increment_belongs_to_the_full_dump_before_it(self, tmp_path):
        now = datetime(2026, 12, 20, 12).timestamp()
        _chains(tmp_path, now)
        chains = backup.list_chains(tmp_path)
        assert [len(incs) for _, incs in chains] == [0, 2, 2]  # newest first
        assert all(inc.stat().st_mtime > base.stat().st_mtime for base, incs in chains for inc in incs)

    def test_a_superseded_chain_restores_with_its_own_increments(self, tmp_path):
        now = datetime(2026, 12, 20, 12).timestamp()
        _chains(tmp_path, now)
        newest = backup.list_chains(tmp_path)[0][0]
        (tmp_path / ".incremental_state.json").write_text(
            json.dumps({"kind": "tables", "signature": {"public.t": 1}, "base": newest.name}), encoding="utf-8",
        )
        older_base, older_incs = backup.list_chains(tmp_path)[1]
        assert backup.incremental_candidates(tmp_path, older_base) == older_incs


class TestRetireChains:
    def test_the_default_keeps_old_full_dumps_and_drops_only_old_increments(self, tmp_path):
        now = datetime(2026, 12, 20, 12).timestamp()
        _chains(tmp_path, now)
        newest = backup.list_chains(tmp_path)[0][0]
        increments = {p.name for p in tmp_path.glob("*_inc.dump")}
        removed = backup.retire_chains(tmp_path, newest, 1)
        assert {p.name for p in removed} == increments
        assert len(list(tmp_path.glob("app_2*.dump"))) == 3  # all three full dumps remain
        assert not list(tmp_path.glob("*_inc.dump"))

    def test_keeping_two_chains_deletes_the_oldest_whole(self, tmp_path):
        now = datetime(2026, 12, 20, 12).timestamp()
        _chains(tmp_path, now)
        oldest_base, oldest_incs = backup.list_chains(tmp_path)[2]
        oldest_stamp = oldest_base.stem.removeprefix("app_")
        removed = backup.retire_chains(tmp_path, backup.list_chains(tmp_path)[0][0], 2)
        assert set(removed) >= {oldest_base, *oldest_incs, tmp_path / f"manifest_{oldest_stamp}.txt"}
        remaining = backup.list_chains(tmp_path)
        assert [len(incs) for _, incs in remaining] == [0, 2]  # the newest chain and the one before it, intact
        assert all(p.exists() for _, incs in remaining for p in incs)

    def test_fewer_chains_than_the_limit_removes_nothing(self, tmp_path):
        now = datetime(2026, 12, 20, 12).timestamp()
        _chains(tmp_path, now)
        assert backup.retire_chains(tmp_path, backup.list_chains(tmp_path)[0][0], 4) == []


class TestRetentionProtectsKeptChains:
    def test_older_chains_are_live_files_while_kept(self, tmp_path):
        now = datetime(2026, 12, 20, 12).timestamp()
        db_dir = tmp_path / "app"
        db_dir.mkdir()
        _chains(db_dir, now)
        newest = backup.list_chains(db_dir)[0][0]
        (db_dir / ".incremental_state.json").write_text(
            json.dumps({"kind": "tables", "signature": {"public.t": 1}, "base": newest.name}), encoding="utf-8",
        )
        one = backup._active_chain_files(tmp_path)
        two = backup._active_chain_files(tmp_path, 2)
        previous_base, previous_incs = backup.list_chains(db_dir)[1]
        assert previous_base.name not in one and previous_base.name in two
        assert {p.name for p in previous_incs} <= two


class TestFullDay:
    @staticmethod
    def _cfg(day: str, keep: int = 5) -> Config:
        cfg = Config()
        cfg.incremental_full_day = day
        cfg.incremental_keep = keep
        return cfg

    @staticmethod
    def _state(when: datetime) -> dict:
        return {"base": "x.dump", "timestamp": when.strftime("%Y%m%d_%H%M%S"), "chain_depth": 1}

    def test_the_weekday_ends_a_chain_taken_before_it(self, tmp_path):
        sunday = datetime(2026, 12, 20, 9)  # a Sunday
        assert sunday.weekday() == 6
        cfg = self._cfg("sunday")
        # Full dump taken the Sunday before: due again today.
        assert backup.full_day_due(cfg, tmp_path, "x.dump", self._state(datetime(2026, 12, 13, 2)), sunday)
        # Full dump already taken earlier today: not due.
        assert not backup.full_day_due(cfg, tmp_path, "x.dump", self._state(datetime(2026, 12, 20, 2)), sunday)

    def test_midweek_the_chain_keeps_growing(self, tmp_path):
        wednesday = datetime(2026, 12, 23, 9)
        cfg = self._cfg("sunday")
        assert not backup.full_day_due(cfg, tmp_path, "x.dump", self._state(datetime(2026, 12, 20, 2)), wednesday)

    def test_a_missed_sunday_makes_monday_the_full_dump(self, tmp_path):
        monday = datetime(2026, 12, 21, 9)
        cfg = self._cfg("sunday")
        assert backup.full_day_due(cfg, tmp_path, "x.dump", self._state(datetime(2026, 12, 13, 2)), monday)

    def test_blank_setting_is_never_due(self, tmp_path):
        cfg = self._cfg("")
        state = self._state(datetime(2026, 1, 1))
        assert not backup.full_day_due(cfg, tmp_path, "x.dump", state, datetime(2026, 12, 20))

    def test_the_weekday_replaces_the_length_cap(self, tmp_path):
        wednesday = datetime(2026, 12, 23, 9)
        state = {**self._state(datetime(2026, 12, 20, 2)), "chain_depth": 9}
        by_length = self._cfg("", keep=3)
        by_day = self._cfg("sunday", keep=3)
        assert "chain is full" in backup.chain_expired(by_length, tmp_path, "x.dump", state, wednesday)
        assert backup.chain_expired(by_day, tmp_path, "x.dump", state, wednesday) == ""


def test_settings_accept_a_weekday_and_a_chain_count(clean_env, tmp_path):
    from fuelrod_backup.config import _load_incremental

    values = {"INCREMENTAL_FULL_DAY": "Sunday", "INCREMENTAL_KEEP_CHAINS": "3"}
    cfg = Config()
    _load_incremental(cfg, lambda key, default="": values.get(key, default))
    assert cfg.incremental_full_day == "sunday" and cfg.incremental_keep_chains == 3
    values.update({"INCREMENTAL_FULL_DAY": "none", "INCREMENTAL_KEEP_CHAINS": "0"})
    _load_incremental(cfg, lambda key, default="": values.get(key, default))
    assert cfg.incremental_full_day == "" and cfg.incremental_keep_chains == 1
