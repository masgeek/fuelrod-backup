"""Tests for the doctor pre-flight checks."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from fuelrod_backup import doctor
from fuelrod_backup.config import Config, DbType
from fuelrod_backup.doctor import (
    Report,
    check_base_dir,
    check_binaries,
    check_credentials,
    check_retention,
    run_doctor,
)


def _cfg(**kw) -> Config:
    c = Config()
    c.db_type = DbType.POSTGRES
    c.user = "postgres"
    c.password = "secret"
    c.host = "127.0.0.1"
    c.port = 5432
    c.use_docker = False
    c.config_source = Path("C:/config/.backup")
    for k, v in kw.items():
        setattr(c, k, v)
    return c


def _names(report: Report) -> dict[str, str]:
    return {d.name: d.status for d in report.checks}


# ──────────────────────────────────────────────────────────────────────────────
#  Credentials
# ──────────────────────────────────────────────────────────────────────────────

class TestCheckCredentials:
    def test_all_present(self):
        r = Report()
        check_credentials(_cfg(), r)
        assert _names(r)["Credentials"] == "ok"

    @pytest.mark.parametrize("field", ["user", "password", "host", "port"])
    def test_missing_value_fails(self, field):
        r = Report()
        check_credentials(_cfg(**{field: ""}), r)
        diag = r.checks[0]
        assert diag.status == "fail"
        assert diag.hint


# ──────────────────────────────────────────────────────────────────────────────
#  BASE_DIR
# ──────────────────────────────────────────────────────────────────────────────

class TestCheckBaseDir:
    def test_unset_fails(self):
        r = Report()
        check_base_dir(_cfg(base_dir=""), r)
        assert _names(r)["BASE_DIR"] == "fail"

    def test_missing_directory_fails(self, tmp_path):
        r = Report()
        check_base_dir(_cfg(base_dir=str(tmp_path / "nope")), r)
        assert _names(r)["BASE_DIR"] == "fail"

    def test_existing_directory_adds_a_disk_space_check(self, tmp_path):
        r = Report()
        check_base_dir(_cfg(base_dir=str(tmp_path)), r)
        statuses = _names(r)
        assert statuses["BASE_DIR"] == "ok"
        assert statuses["Disk space"] in ("ok", "warn")


# ──────────────────────────────────────────────────────────────────────────────
#  Retention
# ──────────────────────────────────────────────────────────────────────────────

class TestCheckRetention:
    def test_negative_fails(self):
        r = Report()
        check_retention(_cfg(days_to_keep=-1), r)
        assert r.checks[0].status == "fail"

    def test_zero_warns(self):
        r = Report()
        check_retention(_cfg(days_to_keep=0), r)
        assert r.checks[0].status == "warn"

    def test_positive_ok(self):
        r = Report()
        check_retention(_cfg(days_to_keep=30), r)
        assert r.checks[0].status == "ok"


# ──────────────────────────────────────────────────────────────────────────────
#  Binaries
# ──────────────────────────────────────────────────────────────────────────────

class TestCheckBinaries:
    def test_docker_mode_skips_host_lookup(self):
        r = Report()
        check_binaries(_cfg(use_docker=True), r)
        assert r.checks[0].status == "ok"

    def test_missing_pg_dump_fails(self, monkeypatch):
        monkeypatch.setattr(shutil, "which", lambda _: None)
        r = Report()
        check_binaries(_cfg(), r)
        statuses = _names(r)
        assert statuses["Binary: pg_dump"] == "fail"
        assert statuses["Binary: pg_restore"] == "fail"
        assert statuses["Binary: psql"] == "skip"  # optional, never fatal

    def test_present_binaries_ok(self, monkeypatch):
        monkeypatch.setattr(shutil, "which", lambda b: f"/usr/bin/{b}")
        r = Report()
        check_binaries(_cfg(), r)
        assert all(status == "ok" for status in _names(r).values())

    def test_mariadb_binaries_checked(self, monkeypatch):
        monkeypatch.setattr(shutil, "which", lambda b: f"/usr/bin/{b}")
        r = Report()
        check_binaries(_cfg(db_type=DbType.MARIADB), r)
        assert "Binary: mariadb-dump" in _names(r)

    def test_mssql_needs_no_host_binaries(self):
        r = Report()
        check_binaries(_cfg(db_type=DbType.MSSQL), r)
        assert r.checks[0].status == "skip"


# ──────────────────────────────────────────────────────────────────────────────
#  Report aggregation + exit code
# ──────────────────────────────────────────────────────────────────────────────

class TestReport:
    def test_worst_status_wins(self):
        r = Report()
        r.add("a", "ok")
        r.add("b", "warn")
        r.add("c", "skip")
        assert r.worst() == "warn"

    def test_failures_and_warnings_are_separated(self):
        r = Report()
        r.add("a", "fail")
        r.add("b", "warn")
        r.add("c", "ok")
        assert len(r.failures) == 1
        assert len(r.warnings) == 1


class TestRunDoctor:
    def _patch(self, monkeypatch, tmp_path, **kw):
        monkeypatch.setattr(doctor, "check_connection", lambda cfg, report: report.add(
            "Database connection", "ok", "stubbed",
        ))
        monkeypatch.setattr(doctor, "check_docker", lambda cfg, report: None)
        monkeypatch.setattr(doctor, "check_rclone", lambda cfg, report: None)
        monkeypatch.setattr(doctor, "check_n8n_services", lambda cfg, report: None)
        monkeypatch.setattr(shutil, "which", lambda b: f"/usr/bin/{b}")
        kw.setdefault("base_dir", str(tmp_path))
        cfg = _cfg(**kw)
        return run_doctor(cfg)

    def test_clean_environment_exits_zero(self, monkeypatch, tmp_path):
        assert self._patch(monkeypatch, tmp_path) == 0

    def test_missing_base_dir_exits_one(self, monkeypatch, tmp_path):
        assert self._patch(monkeypatch, tmp_path, base_dir=str(tmp_path / "gone")) == 1

    def test_connection_failure_exits_one(self, monkeypatch, tmp_path):
        monkeypatch.setattr(doctor, "check_connection", lambda cfg, report: report.add(
            "Database connection", "fail", "refused",
        ))
        monkeypatch.setattr(doctor, "check_docker", lambda cfg, report: None)
        monkeypatch.setattr(doctor, "check_rclone", lambda cfg, report: None)
        monkeypatch.setattr(doctor, "check_n8n_services", lambda cfg, report: None)
        monkeypatch.setattr(shutil, "which", lambda b: f"/usr/bin/{b}")
        assert run_doctor(_cfg(base_dir=str(tmp_path))) == 1

    def test_skip_connection_omits_the_probe(self, monkeypatch, tmp_path):
        def boom(cfg, report):
            raise AssertionError("connection check must not run")

        monkeypatch.setattr(doctor, "check_connection", boom)
        monkeypatch.setattr(doctor, "check_docker", lambda cfg, report: None)
        monkeypatch.setattr(doctor, "check_rclone", lambda cfg, report: None)
        monkeypatch.setattr(doctor, "check_n8n_services", lambda cfg, report: None)
        monkeypatch.setattr(shutil, "which", lambda b: f"/usr/bin/{b}")
        assert run_doctor(_cfg(base_dir=str(tmp_path)), skip_connection=True) == 0


class TestCheckIncremental:
    def test_disabled_is_skipped(self):
        report = Report()
        doctor.check_incremental(_cfg(incremental=False), report)
        assert _names(report)["Incremental backups"] == "skip"

    def test_non_mariadb_has_no_prerequisites(self):
        report = Report()
        doctor.check_incremental(_cfg(incremental=True), report)
        assert _names(report)["Incremental backups"] == "ok"

    def test_mariadb_missing_binlog_binary_fails(self, monkeypatch):
        monkeypatch.setattr(shutil, "which", lambda _b: None)
        report = Report()
        doctor.check_incremental(
            _cfg(db_type=DbType.MARIADB, incremental=True), report, skip_connection=True
        )
        assert _names(report)["Binary: mariadb-binlog"] == "fail"

    @pytest.mark.parametrize(("value", "status"), [("ON", "ok"), ("OFF", "warn")])
    def test_mariadb_log_bin_state(self, monkeypatch, value, status):
        monkeypatch.setattr(shutil, "which", lambda b: b)

        class _Adapter:
            def _query_rows(self, _sql):
                return [{"Variable_name": "log_bin", "Value": value}]

        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda _c: _Adapter())
        report = Report()
        doctor.check_incremental(_cfg(db_type=DbType.MARIADB, incremental=True), report)
        assert _names(report)["Binary log"] == status


class TestCheckDestinations:
    @staticmethod
    def _proc(code, err=b""):
        import subprocess

        return subprocess.CompletedProcess([], code, b"", err)

    @staticmethod
    def _cfg(**kw):
        from fuelrod_backup.config import Config

        cfg = Config()
        for k, v in kw.items():
            setattr(cfg, k, v)
        return cfg

    def _run(self, monkeypatch, cfg, proc, **kw):
        from fuelrod_backup import doctor

        monkeypatch.setattr(doctor.shutil, "which", lambda _n: "rclone")
        monkeypatch.setattr(doctor, "run_rclone_process", lambda args, timeout, label="": proc)
        report = doctor.Report()
        doctor.check_destinations(cfg, report, **kw)
        return report

    def test_no_destinations_is_a_skip(self, monkeypatch):
        report = self._run(monkeypatch, self._cfg(), self._proc(0))
        assert [c.status for c in report.checks] == ["skip"]

    def test_reachable_destination_is_ok_and_shared_spec_is_tested_once(self, monkeypatch):
        cfg = self._cfg(push_remote="b2:backups", pull_remote="b2:backups")
        report = self._run(monkeypatch, cfg, self._proc(0))
        assert len(report.checks) == 1
        check = report.checks[0]
        assert check.status == "ok" and "sync/push, pull" in check.name

    def test_missing_folder_warns_for_push_but_fails_for_pull(self, monkeypatch):
        push = self._run(monkeypatch, self._cfg(push_remote="b2:new"), self._proc(3))
        assert push.checks[0].status == "warn"
        pull = self._run(monkeypatch, self._cfg(pull_remote="b2:new"), self._proc(3))
        assert pull.checks[0].status == "fail"

    def test_auth_failure_reports_the_last_error_line(self, monkeypatch):
        report = self._run(
            monkeypatch, self._cfg(push_remote="gd:x"), self._proc(1, b"NOTICE: x\nCouldn't login: 403 suspended\n"),
        )
        assert report.checks[0].status == "fail" and "403 suspended" in report.checks[0].detail

    def test_skip_connection_does_not_call_rclone(self, monkeypatch):
        report = self._run(monkeypatch, self._cfg(push_remote="b2:x"), None, skip_connection=True)
        assert report.checks[0].status == "skip"


# ──────────────────────────────────────────────────────────────────────────────
#  Server-aware and backup-state checks
# ──────────────────────────────────────────────────────────────────────────────


class _Adapter:
    supports_incremental = True
    supports_schemas = True
    incremental_kind = "tables"

    def __init__(self, databases=("app",), schemas=("public",), prereqs=(), signature=None):
        self.databases, self.schemas, self.prereqs = list(databases), list(schemas), list(prereqs)
        self.signature = signature or {}

    def check_connection(self):
        return None

    def list_databases(self):
        return self.databases

    def get_user_schemas(self, db):
        return self.schemas

    def incremental_prerequisites(self):
        return self.prereqs

    def incremental_blocker(self, db):
        return None

    def table_change_signature(self, db):
        return dict(self.signature)

    def can_incremental(self, db, state):
        return True

    def incremental_pending(self, db, state):
        return True


@pytest.fixture
def server(monkeypatch):
    def install(adapter):
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda cfg: adapter)
        return adapter
    return install


def _backup(tmp_path, db, name, size, age_days=0.0, engine="postgres"):
    import os
    import time

    d = tmp_path / engine / db
    d.mkdir(parents=True, exist_ok=True)
    f = d / name
    f.write_bytes(b"x" * size)
    t = time.time() - age_days * 86400
    os.utime(f, (t, t))
    return f


class TestBackupState:
    def test_empty_artifacts_are_reported(self, tmp_path):
        _backup(tmp_path, "app", "app_1.dump", 100)
        _backup(tmp_path, "app", "app_2_inc.dump", 0)
        report = Report()
        doctor.check_backup_state(_cfg(base_dir=str(tmp_path)), report)
        row = next(d for d in report.checks if d.name == "Empty backup files")
        assert row.status == "warn" and "app_2_inc.dump" in row.detail

    def test_clean_and_fresh_is_ok(self, tmp_path):
        _backup(tmp_path, "app", "app_1.dump", 100)
        report = Report()
        doctor.check_backup_state(_cfg(base_dir=str(tmp_path)), report)
        assert _names(report) == {"Empty backup files": "ok", "Backup freshness": "ok"}

    def test_stale_database_and_missing_configured_database(self, tmp_path):
        _backup(tmp_path, "old", "old_1.dump", 100, age_days=10)
        report = Report()
        doctor.check_backup_state(_cfg(base_dir=str(tmp_path), backup_databases=["old", "never"]), report)
        names = _names(report)
        assert names["Backup freshness"] == "warn" and names["Backup: never"] == "warn"

    def test_no_backups_is_a_skip(self, tmp_path):
        report = Report()
        doctor.check_backup_state(_cfg(base_dir=str(tmp_path)), report)
        assert _names(report) == {"Existing backups": "skip"}


class TestDiskHeadroom:
    def _run(self, tmp_path, monkeypatch, free):
        import collections

        _backup(tmp_path, "app", "app_1.dump", 1000)
        _backup(tmp_path, "app", "app_2_inc.dump", 5000)  # increments do not count as the full size
        usage = collections.namedtuple("usage", "total used free")
        monkeypatch.setattr(shutil, "disk_usage", lambda p: usage(10_000, 0, free))
        report = Report()
        doctor.check_disk_headroom(_cfg(base_dir=str(tmp_path)), report)
        return _names(report)["Disk headroom"]

    def test_levels(self, tmp_path, monkeypatch):
        assert self._run(tmp_path, monkeypatch, 5000) == "ok"
        assert self._run(tmp_path, monkeypatch, 1500) == "warn"
        assert self._run(tmp_path, monkeypatch, 500) == "fail"


class TestConfiguredNames:
    def test_unknown_names_are_flagged(self, server):
        server(_Adapter(databases=["app"], schemas=["public"]))
        cfg = _cfg(
            backup_databases=["app", "typo"], incremental_databases=["app", "gone"], incremental_schemas=["nope"],
        )
        report = Report()
        doctor.check_config_against_server(cfg, report)
        names = _names(report)
        assert names["BACKUP_DATABASES names"] == "warn" and names["INCREMENTAL_DATABASES names"] == "warn"
        assert names["INCREMENTAL_SCHEMAS names"] == "warn"

    def test_everything_exists(self, server):
        server(_Adapter(databases=["app"], schemas=["public", "fuelrod"]))
        cfg = _cfg(backup_databases=["app"], incremental_databases=["app"], incremental_schemas=["fuelrod"])
        report = Report()
        doctor.check_config_against_server(cfg, report)
        assert _names(report) == {"Configured names": "ok"}

    def test_nothing_configured_adds_no_rows(self, server):
        report = Report()
        doctor.check_config_against_server(_cfg(), report)
        assert report.checks == []

    def test_unreachable_server_is_a_skip_not_a_crash(self, monkeypatch):
        def boom(cfg):
            raise RuntimeError("connection refused")

        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", boom)
        report = Report()
        doctor.check_config_against_server(_cfg(backup_databases=["x"]), report)
        assert _names(report) == {"Configured names": "skip"}


class TestIncrementalChains:
    def test_reports_each_database(self, server, tmp_path):
        server(_Adapter(databases=["app"], prereqs=[("fail", "track_counts is off", "turn it on")]))
        report = Report()
        doctor.check_incremental_chains(_cfg(incremental=True, base_dir=str(tmp_path)), report)
        names = _names(report)
        assert names["Incremental prerequisite"] == "fail"
        assert names["Incremental: app"] == "fail"  # blocked by the failed prerequisite

    def test_no_chain_yet_is_a_warning_not_a_failure(self, server, tmp_path):
        server(_Adapter(databases=["app"], prereqs=[("ok", "track_counts is on", "")]))
        report = Report()
        doctor.check_incremental_chains(_cfg(incremental=True, base_dir=str(tmp_path)), report)
        assert _names(report)["Incremental: app"] == "warn"

    def test_disabled_adds_nothing(self, server):
        report = Report()
        doctor.check_incremental_chains(_cfg(incremental=False), report)
        assert report.checks == []


class TestPgToolVersions:
    def _adapter(self, version_num):
        class R:
            def _query_one(self, q, *a, **k):
                return str(version_num)

        a = _Adapter()
        a._runner = R()
        return a

    def test_older_client_fails_newer_passes(self, server, monkeypatch):
        server(self._adapter(180001))
        monkeypatch.setattr(shutil, "which", lambda b: f"/bin/{b}")
        monkeypatch.setattr(doctor, "_tool_major", lambda b: 16)
        report = Report()
        doctor.check_pg_tool_versions(_cfg(), report)
        assert _names(report) == {"pg_dump version": "fail", "pg_restore version": "fail"}
        monkeypatch.setattr(doctor, "_tool_major", lambda b: 18)
        report = Report()
        doctor.check_pg_tool_versions(_cfg(), report)
        assert set(_names(report).values()) == {"ok"}

    def test_version_parsing(self, monkeypatch):
        import subprocess

        class P:
            stdout = "pg_dump (PostgreSQL) 18.1\n"

        monkeypatch.setattr(subprocess, "run", lambda *a, **k: P())
        assert doctor._tool_major("pg_dump") == 18

    def test_docker_and_other_engines_are_skipped(self):
        report = Report()
        doctor.check_pg_tool_versions(_cfg(use_docker=True), report)
        doctor.check_pg_tool_versions(_cfg(db_type=DbType.MARIADB), report)
        assert report.checks == []


class TestRestoreRoots:
    def test_local_folders(self, tmp_path):
        good = tmp_path / "good"
        (good / "postgres").mkdir(parents=True)
        empty = tmp_path / "empty"
        empty.mkdir()
        cfg = _cfg(base_dir=str(tmp_path / "base"), restore_dirs=[str(good), str(empty), str(tmp_path / "gone")])
        report = Report()
        doctor.check_restore_roots(cfg, report)
        statuses = sorted(d.status for d in report.checks)
        assert statuses == ["ok", "warn", "warn"]

    def test_remote_root(self, monkeypatch):
        monkeypatch.setattr("fuelrod_backup.restore_source.remote_engines", lambda spec, cfg=None: ["postgres"])
        cfg = _cfg(base_dir="C:/base", restore_dirs=["s3-backup:db-backup"])
        report = Report()
        doctor.check_restore_roots(cfg, report)
        assert [d.status for d in report.checks] == ["ok"]
        report = Report()
        doctor.check_restore_roots(cfg, report, skip_connection=True)
        assert [d.status for d in report.checks] == ["skip"]


class TestRcloneOauth:
    def _dump(self, monkeypatch, remotes):
        import json
        import subprocess

        monkeypatch.setattr(shutil, "which", lambda b: "/bin/rclone")
        out = json.dumps(remotes).encode()
        monkeypatch.setattr(
            doctor, "run_rclone_process",
            lambda args, timeout, label="": subprocess.CompletedProcess(args, 0, out, b""),
        )

    def test_shared_client_is_a_warning(self, monkeypatch):
        self._dump(monkeypatch, {"gd": {"type": "drive"}, "own": {"type": "drive", "client_id": "abc"}})
        cfg = _cfg(push_remote="gd:backups", pull_remote="own:backups")
        report = Report()
        doctor.check_rclone_oauth(cfg, report)
        assert _names(report) == {"Google Drive remote gd": "warn", "Google Drive remote own": "ok"}

    def test_service_account_and_non_drive_remotes(self, monkeypatch):
        self._dump(monkeypatch, {"sa": {"type": "drive", "service_account_file": "/k.json"}, "s3": {"type": "s3"}})
        report = Report()
        doctor.check_rclone_oauth(_cfg(push_remote="sa:b", pull_remote="s3:b"), report)
        assert _names(report) == {"Google Drive remote sa": "ok"}

    def test_secrets_never_reach_the_report(self, monkeypatch):
        self._dump(monkeypatch, {"gd": {"type": "drive", "token": "SECRET-TOKEN", "client_secret": "SECRET-CS"}})
        report = Report()
        doctor.check_rclone_oauth(_cfg(push_remote="gd:b"), report)
        assert "SECRET" not in repr(report.checks)


def test_unselected_databases_collapse_into_one_row(server, tmp_path):
    server(_Adapter(databases=["a", "b", "c"], prereqs=[("ok", "fine", "")]))
    report = Report()
    doctor.check_incremental_chains(
        _cfg(incremental=True, incremental_databases=["a"], base_dir=str(tmp_path)), report,
    )
    names = _names(report)
    assert names["Incremental: other databases"] == "skip" and "Incremental: b" not in names
    assert "Incremental: a" in names
