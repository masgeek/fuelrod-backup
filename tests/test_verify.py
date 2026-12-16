"""Tests for backup artifact verification."""

from __future__ import annotations

import gzip
import os
import zipfile
from pathlib import Path

from fuelrod_backup.config import Config, DbType
from fuelrod_backup.verify import (
    check_bak,
    check_sql,
    check_zip,
    classify_artifact,
    discover_artifacts,
    run_verify,
    sha256_file,
    verify_artifact,
)


def _touch(path: Path, data: bytes = b"x", mtime: int | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    if mtime is not None:
        os.utime(path, (mtime, mtime))
    return path


# ──────────────────────────────────────────────────────────────────────────────
#  classify_artifact
# ──────────────────────────────────────────────────────────────────────────────

class TestClassifyArtifact:
    def test_pg_custom(self):
        assert classify_artifact(Path("app.dump")) == "pg_custom"

    def test_pg_custom_gz(self):
        assert classify_artifact(Path("app.dump.gz")) == "pg_custom"

    def test_sql_and_gz(self):
        assert classify_artifact(Path("app.sql")) == "sql"
        assert classify_artifact(Path("app.sql.gz")) == "sql"

    def test_zip_and_bak(self):
        assert classify_artifact(Path("app.zip")) == "zip"
        assert classify_artifact(Path("app.bak")) == "bak"

    def test_encrypted(self):
        assert classify_artifact(Path("app.dump.age")) == "encrypted:age"
        assert classify_artifact(Path("app.sql.gpg")) == "encrypted:gpg"

    def test_unknown(self):
        assert classify_artifact(Path("notes.txt")) == "unknown"


# ──────────────────────────────────────────────────────────────────────────────
#  Per-type checks
# ──────────────────────────────────────────��───────────────────────────────────

class TestCheckSql:
    def test_plain_sql_ok(self, tmp_path):
        f = _touch(tmp_path / "a.sql", b"-- dump\nCREATE TABLE t (id int);\n")
        checks = check_sql(f)
        assert all(c.status == "ok" for c in checks)

    def test_gzip_header_only_by_default(self, tmp_path):
        f = tmp_path / "a.sql.gz"
        f.write_bytes(gzip.compress(b"-- dump\nSELECT 1;\n"))
        statuses = {c.name: c.status for c in check_sql(f)}
        assert statuses["gzip"] == "skip"
        assert statuses["content"] == "ok"

    def test_deep_validates_the_gzip_crc(self, tmp_path):
        f = tmp_path / "a.sql.gz"
        f.write_bytes(gzip.compress(b"-- dump\nSELECT 1;\n"))
        assert any(c.status == "ok" and "uncompressed" in c.detail for c in check_sql(f, deep=True))

    def test_truncated_gzip_fails_in_deep_mode(self, tmp_path):
        f = tmp_path / "a.sql.gz"
        f.write_bytes(gzip.compress(b"SELECT 1;\n")[:-5])  # chop the CRC/ISIZE tail
        assert any(c.status == "fail" for c in check_sql(f, deep=True))

    def test_truncated_gzip_fails_even_from_the_header(self, tmp_path):
        # A payload cut mid-stream breaks the header probe too, so the default
        # (non-deep) pass still catches gross truncation.
        f = tmp_path / "a.sql.gz"
        raw = gzip.compress(b"SELECT 1;\n" * 100)
        f.write_bytes(raw[: len(raw) // 2])
        assert any(c.status == "fail" for c in check_sql(f))

    def test_garbage_payload_fails(self, tmp_path):
        f = _touch(tmp_path / "a.sql.gz", b"\x1f\x8b\x08\x00" + b"garbage" * 40)
        assert any(c.status == "fail" for c in check_sql(f))

    def test_empty_file_fails(self, tmp_path):
        f = _touch(tmp_path / "a.sql", b"")
        assert any(c.status == "fail" for c in check_sql(f))

    def test_non_sql_header_warns(self, tmp_path):
        f = _touch(tmp_path / "a.sql", b"\x89PNG\r\n\x1a\n binary junk")
        assert any(c.status == "warn" for c in check_sql(f))


class TestCheckZip:
    def test_valid_archive_skips_crc_by_default(self, tmp_path):
        f = tmp_path / "a.zip"
        with zipfile.ZipFile(f, "w") as zf:
            zf.writestr("dump.sql", "SELECT 1;\n")
        statuses = {c.name: c.status for c in check_zip(f)}
        assert statuses["readable"] == "ok"
        assert statuses["crc"] == "skip"

    def test_deep_verifies_every_entry(self, tmp_path):
        f = tmp_path / "a.zip"
        with zipfile.ZipFile(f, "w") as zf:
            zf.writestr("dump.sql", "SELECT 1;\n")
        assert all(c.status == "ok" for c in check_zip(f, deep=True))

    def test_deep_detects_corrupt_entry(self, tmp_path):
        f = tmp_path / "a.zip"
        with zipfile.ZipFile(f, "w") as zf:
            zf.writestr("dump.sql", "SELECT 1;\n" * 500)
        raw = bytearray(f.read_bytes())
        raw[len(raw) // 2] ^= 0xFF  # flip a byte inside the compressed payload
        f.write_bytes(bytes(raw))
        assert any(c.status == "fail" for c in check_zip(f, deep=True))

    def test_empty_archive_fails(self, tmp_path):
        f = tmp_path / "a.zip"
        with zipfile.ZipFile(f, "w"):
            pass
        assert any(c.status == "fail" for c in check_zip(f))

    def test_corrupt_archive_fails(self, tmp_path):
        f = _touch(tmp_path / "a.zip", b"PK\x03\x04 not really a zip")
        assert any(c.status == "fail" for c in check_zip(f))


class TestCheckBak:
    def test_valid_header_ok(self, tmp_path):
        f = _touch(tmp_path / "a.bak", b"MICROSOFT\x00\x01payload")
        assert all(c.status == "ok" for c in check_bak(f))

    def test_bad_header_warns(self, tmp_path):
        f = _touch(tmp_path / "a.bak", b"NOPE" * 8)
        assert any(c.status == "warn" for c in check_bak(f))

    def test_empty_fails(self, tmp_path):
        f = _touch(tmp_path / "a.bak", b"")
        assert any(c.status == "fail" for c in check_bak(f))


class TestSha256:
    def test_matches_hashlib(self, tmp_path):
        import hashlib
        data = b"payload" * 1000
        f = _touch(tmp_path / "a.bin", data)
        assert sha256_file(f) == hashlib.sha256(data).hexdigest()


# ──────────────────────────────────────────────────────────────────────────────
#  verify_artifact status aggregation
# ──────────────────────────────────────────────────────────────────────────────

class TestVerifyArtifact:
    def test_good_sql_is_ok(self, tmp_path):
        f = _touch(tmp_path / "a.sql", b"-- dump\nCREATE TABLE t (id int);\n")
        result = verify_artifact(f, None)
        assert result.ok
        assert result.status == "ok"

    def test_corrupt_artifact_fails(self, tmp_path):
        f = _touch(tmp_path / "a.zip", b"PK\x03\x04 broken")
        result = verify_artifact(f, None)
        assert not result.ok
        assert result.status == "fail"

    def test_unknown_type_warns(self, tmp_path):
        f = _touch(tmp_path / "a.txt", b"hello")
        assert verify_artifact(f, None).status == "warn"

    def test_checksum_appends_a_pass(self, tmp_path):
        f = _touch(tmp_path / "a.sql", b"-- dump\nSELECT 1;\n")
        result = verify_artifact(f, None, checksum=True)
        assert "sha256" in {c.name for c in result.checks}


# ──────────────────────────────────────────────────────────────────────────────
#  Discovery
# ──────────────────────────────────────────────────────────────────────────────

class TestDiscoverArtifacts:
    def _tree(self, root: Path) -> None:
        _touch(root / "proj1" / "postgres" / "app" / "a.dump", mtime=100)
        _touch(root / "proj1" / "postgres" / "app" / "b.dump", mtime=300)
        _touch(root / "proj1" / "mariadb" / "app" / "c.sql.gz", mtime=200)
        _touch(root / "proj2" / "postgres" / "other" / "d.dump", mtime=100)

    def test_finds_all(self, tmp_path):
        self._tree(tmp_path)
        assert len(discover_artifacts(tmp_path)) == 4

    def test_filter_by_project(self, tmp_path):
        self._tree(tmp_path)
        names = {p.name for p in discover_artifacts(tmp_path, project="proj1")}
        assert names == {"a.dump", "b.dump", "c.sql.gz"}

    def test_filter_by_engine_and_db(self, tmp_path):
        self._tree(tmp_path)
        names = {p.name for p in discover_artifacts(tmp_path, engine="mariadb", database="app")}
        assert names == {"c.sql.gz"}

    def test_latest_only_keeps_newest_per_database(self, tmp_path):
        self._tree(tmp_path)
        found = discover_artifacts(tmp_path, latest_only=True)
        assert [p.name for p in found] == ["c.sql.gz", "b.dump", "d.dump"]

    def test_missing_base_dir_aborts(self, tmp_path):
        import pytest
        with pytest.raises(SystemExit):
            discover_artifacts(tmp_path / "nope")

    def test_flat_layout_is_still_found(self, tmp_path):
        _touch(tmp_path / "loose" / "backup.sql")
        assert [p.name for p in discover_artifacts(tmp_path)] == ["backup.sql"]


# ──────────────────────────────────────────────────────────────────────────────
#  run_verify exit code
# ──────────────────────────────────────────────────────────────────────────────

def _cfg(base: Path) -> Config:
    c = Config()
    c.db_type = DbType.MARIADB
    c.base_dir = str(base)
    return c


class TestRunVerify:
    def test_zero_when_everything_passes(self, tmp_path):
        _touch(tmp_path / "p" / "mariadb" / "app" / "a.sql", b"-- dump\nSELECT 1;\n")
        assert run_verify(_cfg(tmp_path)) == 0

    def test_three_when_something_fails(self, tmp_path):
        # 3 = EXIT_VERIFY_FAILED, so automation can tell a broken artifact from
        # an operational error (1).
        _touch(tmp_path / "p" / "mariadb" / "app" / "a.sql", b"-- dump\nSELECT 1;\n")
        _touch(tmp_path / "p" / "mariadb" / "app" / "b.zip", b"PK\x03\x04 broken")
        assert run_verify(_cfg(tmp_path)) == 3

    def test_empty_base_is_not_a_failure(self, tmp_path):
        tmp_path.mkdir(exist_ok=True)
        assert run_verify(_cfg(tmp_path)) == 0

    def test_missing_base_dir_setting_aborts(self, tmp_path):
        import pytest
        empty = Config()
        empty.db_type = DbType.MARIADB
        empty.base_dir = ""
        with pytest.raises(SystemExit):
            run_verify(empty)


# ──────────────────────────────────────────────────────────────────────────────
#  Choosing the folder to verify
# ──────────────────────────────────────────────────────────────────────────────

class TestVerifyLocations:
    def _folders(self, tmp_path):
        good, other = tmp_path / "good", tmp_path / "other"
        _touch(good / "p" / "mariadb" / "app" / "a.sql", b"-- dump\nSELECT 1;\n")
        _touch(other / "p" / "mariadb" / "app" / "b.zip", b"PK\x03\x04 broken")
        return good, other

    _NO_PROMPT = object()

    def _run(self, monkeypatch, cfg, args, picked=_NO_PROMPT):
        from typer.testing import CliRunner

        from fuelrod_backup import cli

        monkeypatch.setattr("fuelrod_backup.commands.status.load_config", lambda *a, **k: cfg)
        if picked is not self._NO_PROMPT:
            from fuelrod_backup import prompt as q

            monkeypatch.setattr("fuelrod_backup.commands.common._stdin_is_tty", lambda: True)
            seen = {}

            def select(message, choices, default=None):
                seen["choices"] = [c.value for c in choices]
                seen["default"] = default
                return type("A", (), {"ask": staticmethod(lambda: picked)})()

            def no_checkbox(*a, **k):
                raise AssertionError("the folder prompt must be single-select")

            monkeypatch.setattr(q, "select", select)
            monkeypatch.setattr(q, "checkbox", no_checkbox)
            monkeypatch.setattr(q, "Choice", lambda title, value=None: type("C", (), {"value": value})())
            self.seen = seen
        return CliRunner().invoke(cli.app, ["verify", *args])

    def test_dir_picks_the_folder_and_repeats_check_each_one(self, tmp_path, monkeypatch):
        good, other = self._folders(tmp_path)
        cfg = _cfg(good)
        assert self._run(monkeypatch, cfg, ["--dir", str(other)]).exit_code == 3
        assert self._run(monkeypatch, cfg, ["--dir", str(good)]).exit_code == 0
        both = self._run(monkeypatch, cfg, ["--dir", str(good), "--dir", str(other)])
        flat = "".join(both.output.split())  # the console wraps long paths
        assert both.exit_code == 3 and str(good) in flat and str(other) in flat

    def test_a_missing_folder_is_refused(self, tmp_path, monkeypatch):
        good, _other = self._folders(tmp_path)
        result = self._run(monkeypatch, _cfg(good), ["--dir", str(tmp_path / "nope")])
        assert result.exit_code == 1 and "not found" in result.output

    def test_json_needs_a_single_folder(self, tmp_path, monkeypatch):
        good, other = self._folders(tmp_path)
        monkeypatch.setattr("fuelrod_backup.commands.status._enable_json", lambda *a, **k: None)
        monkeypatch.setattr("fuelrod_backup.commands.common.json_enabled", lambda: True)
        monkeypatch.setattr("fuelrod_backup.commands.status.json_enabled", lambda: True)
        result = self._run(monkeypatch, _cfg(good), ["--json", "--dir", str(good), "--dir", str(other)])
        assert result.exit_code == 2

    def test_a_terminal_run_asks_which_restore_folder_to_verify(self, tmp_path, monkeypatch):
        good, other = self._folders(tmp_path)
        cfg = _cfg(good)
        cfg.restore_dirs = [str(other), "gdrive:backups"]
        result = self._run(monkeypatch, cfg, [], picked=str(other))
        assert result.exit_code == 3, result.output
        assert self.seen["choices"] == [str(good), str(other)], "remotes are never offered"
        assert self.seen["default"] == str(good), "BASE_DIR is preselected"
        assert str(good) not in "".join(result.output.split()), "only the chosen folder is verified"

        result = self._run(monkeypatch, cfg, [], picked=str(good))
        assert result.exit_code == 0

    def test_cancelling_the_folder_prompt_aborts(self, tmp_path, monkeypatch):
        good, other = self._folders(tmp_path)
        cfg = _cfg(good)
        cfg.restore_dirs = [str(other)]
        assert self._run(monkeypatch, cfg, [], picked=None).exit_code == 4

    def test_no_question_without_a_terminal_or_with_dir(self, tmp_path, monkeypatch):
        good, other = self._folders(tmp_path)
        cfg = _cfg(good)
        cfg.restore_dirs = [str(other)]
        monkeypatch.setattr("fuelrod_backup.commands.common._stdin_is_tty", lambda: False)
        assert self._run(monkeypatch, cfg, []).exit_code == 0  # BASE_DIR only


class TestSeveralDatabases:
    """`--db` is repeatable: every named database folder is checked, not just the first."""

    def _tree(self, tmp_path):
        for db in ("app", "crm", "other"):
            _touch(tmp_path / "p" / "mariadb" / db / f"{db}.sql", b"-- dump\nSELECT 1;\n")
        return tmp_path

    def test_discover_accepts_a_list_a_string_or_nothing(self, tmp_path):
        base = self._tree(tmp_path)
        names = lambda **kw: sorted(p.stem for p in discover_artifacts(base, **kw))  # noqa: E731
        assert names(database=["app", "crm"]) == ["app", "crm"]
        assert names(database="app") == ["app"]
        assert names(database=None) == ["app", "crm", "other"]
        assert names(database=[]) == ["app", "crm", "other"]

    def test_the_command_checks_every_named_database(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        from fuelrod_backup import cli

        base = self._tree(tmp_path)
        _touch(base / "p" / "mariadb" / "crm" / "bad.zip", b"PK\x03\x04 broken")
        monkeypatch.setattr("fuelrod_backup.commands.status.load_config", lambda *a, **k: _cfg(base))
        first_only = CliRunner().invoke(cli.app, ["verify", "-d", "app"])
        both = CliRunner().invoke(cli.app, ["verify", "-d", "app", "-d", "crm"])
        assert first_only.exit_code == 0
        assert both.exit_code == 3, "crm is the second --db and holds the broken archive"
        assert "other.sql" not in both.output

    def test_restore_test_picks_every_named_database(self, tmp_path, monkeypatch):
        from fuelrod_backup import restoretest

        base = tmp_path
        monkeypatch.setattr(
            restoretest, "list_backups",
            lambda base_dir, engines, database: [
                type("E", (), {"database": d, "incremental": False, "file": f"{d}.sql"})()
                for d in ("app", "crm", "other")
            ],
        )
        assert sorted(restoretest._newest_full(str(base), "mariadb", ["app", "crm"])) == ["app", "crm"]
        assert sorted(restoretest._newest_full(str(base), "mariadb", "crm")) == ["crm"]
        assert sorted(restoretest._newest_full(str(base), "mariadb", None)) == ["app", "crm", "other"]

