"""incremental-scan: find big schemas, verify them, and plan the config changes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from fuelrod_backup import cli
from fuelrod_backup.config import Config, DbType
from fuelrod_backup.incremental_scan import (
    BELOW,
    CANDIDATE,
    UNSUPPORTED,
    UNVERIFIED,
    plan_changes,
    scan_database,
    scan_engine,
)

MB = 1024 * 1024


class FakeAdapter:
    supports_schema_sizes = True
    supports_incremental = True

    def __init__(self, sizes, tracked=None, blocker=None, prereq="ok", dbs=("app",)):
        self._sizes, self._blocker, self._prereq, self._dbs = sizes, blocker, prereq, list(dbs)
        self._tracked = {"big.t": 1, "public.u": 2} if tracked is None else tracked

    def schema_sizes(self, dbname):
        return self._sizes[dbname] if isinstance(next(iter(self._sizes.values())), dict) else self._sizes

    def incremental_blocker(self, dbname):
        return self._blocker

    def table_change_signature(self, dbname):
        return self._tracked

    def incremental_prerequisites(self):
        return [(self._prereq, "track_counts is on", "")]

    def check_connection(self):
        pass

    def list_databases(self):
        return self._dbs


def _cfg() -> Config:
    cfg = Config()
    cfg.db_type = DbType.POSTGRES
    return cfg


class TestScanDatabase:
    def test_big_schema_is_a_verified_candidate(self):
        adapter = FakeAdapter({"big": 500 * MB, "public": 10 * MB})
        scan = scan_database(_cfg(), adapter, "app", 400 * MB, True)
        assert scan.status == CANDIDATE and scan.candidates == ["big"] and scan.problems == []

    def test_threshold_is_inclusive_and_small_schemas_are_below(self):
        adapter = FakeAdapter({"big": 400 * MB, "tiny": 1})
        assert scan_database(_cfg(), adapter, "app", 400 * MB, True).candidates == ["big"]
        below = scan_database(_cfg(), FakeAdapter({"a": 399 * MB}), "app", 400 * MB, True)
        assert below.status == BELOW and below.candidates == []

    def test_a_missing_prerequisite_or_blocker_blocks_verification(self):
        adapter = FakeAdapter({"big": 500 * MB}, blocker="master cannot take differentials")
        scan = scan_database(_cfg(), adapter, "app", 400 * MB, False)
        assert scan.status == UNVERIFIED
        assert any("prerequisite" in p for p in scan.problems) and any("master" in p for p in scan.problems)

    def test_candidate_schemas_need_tables_with_change_counters(self):
        adapter = FakeAdapter({"big": 500 * MB}, tracked={"public.u": 1})
        scan = scan_database(_cfg(), adapter, "app", 400 * MB, True)
        assert scan.status == UNVERIFIED and "change counters" in scan.problems[0]

    def test_errors_are_reported_per_database(self):
        class Broken(FakeAdapter):
            def schema_sizes(self, dbname):
                raise RuntimeError("permission denied")

        scan = scan_database(_cfg(), Broken({}), "app", 400 * MB, True)
        assert scan.status == UNVERIFIED and "permission denied" in scan.problems[0]

    def test_engines_without_sizes_are_unsupported(self):
        adapter = FakeAdapter({})
        adapter.supports_schema_sizes = False
        assert scan_database(_cfg(), adapter, "app", 1, True).status == UNSUPPORTED


class TestPlanChanges:
    def _results(self, schemas, candidates, status=CANDIDATE, db="app"):
        return [{"engine": "postgres", "databases": [{
            "database": db, "status": status, "candidate_schemas": candidates,
            "schemas": [{"schema": s} for s in schemas],
        }]}]

    def _key(self, engine, base, raw):
        return base

    def test_writes_incremental_the_database_and_its_big_schemas(self):
        changes = plan_changes(self._results(["big", "public"], ["big"]), {}, self._key)
        assert changes["INCREMENTAL"] == "true"
        assert json.loads(changes["INCREMENTAL_DATABASES"]) == ["app"]
        assert json.loads(changes["INCREMENTAL_DB_SCHEMAS"]) == {"app": ["big"]}

    def test_all_schemas_big_needs_no_schema_entry(self):
        changes = plan_changes(self._results(["a", "b"], ["a", "b"]), {}, self._key)
        assert "INCREMENTAL_DB_SCHEMAS" not in changes

    def test_existing_entries_are_kept(self):
        raw = {"INCREMENTAL_DATABASES": '["old"]', "INCREMENTAL_DB_SCHEMAS": '{"old":["x"]}'}
        changes = plan_changes(self._results(["big", "public"], ["big"]), raw, self._key)
        assert json.loads(changes["INCREMENTAL_DATABASES"]) == ["old", "app"]
        assert json.loads(changes["INCREMENTAL_DB_SCHEMAS"]) == {"old": ["x"], "app": ["big"]}

    def test_unverified_or_small_databases_change_nothing(self):
        assert plan_changes(self._results(["big"], ["big"], UNVERIFIED), {}, self._key) == {}
        assert plan_changes(self._results(["a"], [], BELOW), {}, self._key) == {}


def test_scan_engine_reports_prerequisites_and_rows():
    adapter = FakeAdapter({"big": 500 * MB}, prereq="fail")
    result = scan_engine(_cfg(), adapter, ["app"], 400 * MB)
    assert result["engine"] == "postgres" and result["prerequisites"][0]["status"] == "fail"
    assert result["databases"][0]["status"] == UNVERIFIED


class TestCommand:
    @pytest.fixture
    def env(self, tmp_path, monkeypatch):
        config = tmp_path / ".backup"
        config.write_text("DB_TYPE=postgres\nDB_PASSWORD=pw\n# keep me\n", encoding="utf-8")
        adapter = FakeAdapter({"big": 500 * MB, "public": 1 * MB})
        cfg = _cfg()
        cfg.password = "pw"
        monkeypatch.setattr(cli, "_engine_cfgs", lambda *a, **k: [cfg])
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: adapter)
        return config, adapter

    def _run(self, config, *args, input=None):
        from typer.testing import CliRunner

        return CliRunner().invoke(cli.app, ["incremental-scan", "--config", str(config), *args], input=input)

    def test_scan_alone_writes_nothing(self, env):
        config, _ = env
        before = config.read_text(encoding="utf-8")
        result = self._run(config)
        assert result.exit_code == 0 and "candidate" in result.output
        assert config.read_text(encoding="utf-8") == before

    def test_apply_writes_the_verified_candidates_and_keeps_other_lines(self, env):
        config, _ = env
        result = self._run(config, "--apply", "--yes")
        assert result.exit_code == 0, result.output
        text = config.read_text(encoding="utf-8")
        assert "INCREMENTAL=true" in text and '"app"' in text and "# keep me" in text
        assert json.loads(next(
            line.split("=", 1)[1] for line in text.splitlines() if line.startswith("INCREMENTAL_DB_SCHEMAS=")
        )) == {"app": ["big"]}
        assert Path(str(config) + ".bak").is_file()
        again = self._run(config, "--apply", "--yes")
        assert again.exit_code == 0 and "Already configured" in again.output.replace("\n", " ")

    def test_apply_without_yes_and_a_declined_prompt_aborts(self, env, monkeypatch):
        config, _ = env
        monkeypatch.setattr(cli, "_stdin_is_tty", lambda: True)
        before = config.read_text(encoding="utf-8")
        result = self._run(config, "--all", "--apply", input="n\n")
        assert result.exit_code == 4 and config.read_text(encoding="utf-8") == before

    def test_candidates_that_cannot_be_verified_exit_3_and_write_nothing(self, env):
        config, adapter = env
        adapter._blocker = "not possible"
        before = config.read_text(encoding="utf-8")
        result = self._run(config, "--apply", "--yes")
        assert result.exit_code == 3 and config.read_text(encoding="utf-8") == before

    def test_min_size_overrides_the_threshold(self, env):
        config, _ = env
        result = self._run(config, "--min-size", "2G", "--apply", "--yes")
        assert result.exit_code == 0 and "INCREMENTAL=true" not in config.read_text(encoding="utf-8")
        assert self._run(config, "--min-size", "lots").exit_code == 2


def test_min_size_setting_defaults_to_400m_and_is_validated(tmp_path, clean_env, no_config_console):
    from fuelrod_backup.config import load_config

    def load(text):
        f = tmp_path / ".backup"
        f.write_text("DB_PASSWORD=x\n" + text, encoding="utf-8")
        return load_config(f).incremental_min_size

    assert load("") == 400 * MB
    assert load("INCREMENTAL_MIN_SIZE=2G\n") == 2048 * MB
    assert load("INCREMENTAL_MIN_SIZE=lots\n") == 400 * MB


class TestChoosingDatabases:
    def _adapter(self, dbs=("app", "crm", "scratch")):
        return FakeAdapter({"big": 500 * MB}, dbs=dbs)

    def test_default_covers_every_database_not_just_backup_databases(self, monkeypatch):
        cfg = _cfg()
        cfg.backup_databases = ["app"]
        cfg.exclude_databases = ["scratch"]
        monkeypatch.setattr(cli, "_stdin_is_tty", lambda: False)
        assert cli._scan_databases(cfg, self._adapter(), [], False) == ["app", "crm"]

    def test_all_flag_and_json_never_ask(self, monkeypatch):
        monkeypatch.setattr(cli, "_stdin_is_tty", lambda: True)

        def boom(*a, **k):
            raise AssertionError("must not prompt")

        monkeypatch.setattr("fuelrod_backup.prompt.checkbox", boom)
        assert cli._scan_databases(_cfg(), self._adapter(), [], True) == ["app", "crm", "scratch"]

    def test_on_a_terminal_the_user_ticks_the_databases(self, monkeypatch):
        monkeypatch.setattr(cli, "_stdin_is_tty", lambda: True)
        seen = {}

        class Ask:
            def __init__(self, picked):
                self.picked = picked

            def ask(self):
                return self.picked

        def checkbox(message, choices):
            seen["choices"] = [c.value for c in choices]
            seen["checked"] = all(c.checked for c in choices)
            return Ask(["crm"])

        monkeypatch.setattr("fuelrod_backup.prompt.checkbox", checkbox)
        assert cli._scan_databases(_cfg(), self._adapter(), [], False) == ["crm"]
        assert seen["choices"] == ["app", "crm", "scratch"] and seen["checked"]

    def test_cancelling_aborts_and_an_empty_selection_is_an_error(self, monkeypatch):
        import typer

        monkeypatch.setattr(cli, "_stdin_is_tty", lambda: True)

        class Ask:
            def __init__(self, picked):
                self.picked = picked

            def ask(self):
                return self.picked

        monkeypatch.setattr("fuelrod_backup.prompt.checkbox", lambda *a, **k: Ask(None))
        with pytest.raises(typer.Exit) as stopped:
            cli._scan_databases(_cfg(), self._adapter(), [], False)
        assert stopped.value.exit_code == 4
        monkeypatch.setattr("fuelrod_backup.prompt.checkbox", lambda *a, **k: Ask([]))
        with pytest.raises(typer.Exit) as empty:
            cli._scan_databases(_cfg(), self._adapter(), [], False)
        assert empty.value.exit_code == 2

    def test_named_databases_skip_the_question(self, monkeypatch):
        monkeypatch.setattr(cli, "_stdin_is_tty", lambda: True)
        assert cli._scan_databases(_cfg(), self._adapter(), ["crm"], False) == ["crm"]


class TestCommandGroup:
    def test_incremental_group_and_short_forms_reach_the_same_commands(self):
        from typer.testing import CliRunner

        runner = CliRunner()
        for words in (["incremental"], ["inc"]):
            out = runner.invoke(cli.app, words).output
            assert "check" in out and "scan" in out
        for words in (["incremental", "scan"], ["inc", "scan"], ["incremental-scan"],
                      ["incremental", "check"], ["inc", "check"], ["incremental-check"]):
            res = runner.invoke(cli.app, [*words, "--help"])
            assert res.exit_code == 0 and "--db-type" in res.output, words

    def test_only_the_incremental_group_is_listed_in_help(self):
        from typer.testing import CliRunner

        listing = CliRunner().invoke(cli.app, ["--help"]).output
        assert "incremental" in listing and "incremental-check" not in listing and " inc " not in listing
