"""run_parallel_backup must not key anything on Config (a mutable, therefore unhashable, dataclass)."""

from __future__ import annotations

import pytest

from fuelrod_backup import backup
from fuelrod_backup.config import Config, DbType


def _cfg(db_type: DbType, tmp_path) -> Config:
    c = Config()
    c.db_type = db_type
    c.use_docker = False
    c.base_dir = str(tmp_path)
    return c


def test_parallel_backup_runs_every_engine_without_hashing_config(monkeypatch, tmp_path):
    seen: list[str] = []

    def fake_engine(cfg, progress, task_id, **_kw):
        seen.append(cfg.db_type.value)
        return cfg.db_type.value, True, ""

    monkeypatch.setattr(backup, "_backup_engine", fake_engine)
    reported: list = []
    monkeypatch.setattr(backup, "_report_parallel", reported.append)

    backup.run_parallel_backup([_cfg(DbType.POSTGRES, tmp_path), _cfg(DbType.MARIADB, tmp_path)])

    assert sorted(seen) == ["mariadb", "postgres"]
    assert sorted(reported[0]) == [("mariadb", True, ""), ("postgres", True, "")]


def test_parallel_backup_reports_a_failing_engine(monkeypatch, tmp_path):
    def fake_engine(cfg, progress, task_id, **_kw):
        ok = cfg.db_type is DbType.POSTGRES
        return cfg.db_type.value, ok, "" if ok else "boom"

    monkeypatch.setattr(backup, "_backup_engine", fake_engine)
    reported: list = []
    monkeypatch.setattr(backup, "_report_parallel", reported.append)

    backup.run_parallel_backup([_cfg(DbType.POSTGRES, tmp_path), _cfg(DbType.MARIADB, tmp_path)])

    assert ("mariadb", False, "boom") in reported[0]


def test_config_is_unhashable():
    """Documents why the progress tasks are tracked by position."""
    with pytest.raises(TypeError):
        hash(Config())
