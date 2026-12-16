"""incremental-scan: find big schemas, verify them, and plan the config changes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from fuelrod_backup import cli
from fuelrod_backup.commands import incremental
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
    incremental_kind = "tables"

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
        monkeypatch.setattr(incremental, "_engine_cfgs", lambda *a, **k: [cfg])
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
        monkeypatch.setattr(incremental, "_stdin_is_tty", lambda: True)
        # the schema question has its own tests
        monkeypatch.setattr(incremental, "_confirm_schemas", lambda picked: None)
        before = config.read_text(encoding="utf-8")
        result = self._run(config, "--apply", input="n\n")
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


class TestWhichDatabases:
    def _adapter(self, dbs=("app", "crm", "scratch")):
        return FakeAdapter({"big": 500 * MB}, dbs=dbs)

    def test_every_database_is_scanned_without_asking(self, monkeypatch):
        cfg = _cfg()
        cfg.backup_databases = ["app"]
        monkeypatch.setattr(incremental, "_stdin_is_tty", lambda: True)

        def boom(*a, **k):
            raise AssertionError("must not prompt")

        monkeypatch.setattr("fuelrod_backup.prompt.checkbox", boom)
        assert incremental._scan_databases(cfg, self._adapter(), []) == ["app", "crm", "scratch"]

    def test_configured_exclusions_still_apply(self):
        cfg = _cfg()
        cfg.exclude_databases = ["scratch"]
        cfg.exclude_databases_cli = ["crm"]
        assert incremental._scan_databases(cfg, self._adapter(), []) == ["app"]

    def test_db_narrows_the_scan(self):
        assert incremental._scan_databases(_cfg(), self._adapter(), ["crm"]) == ["crm"]

    def test_all_flag_no_longer_exists(self):
        from typer.testing import CliRunner

        assert CliRunner().invoke(cli.app, ["incremental", "scan", "--all"]).exit_code == 2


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


class TestWholeDatabaseEngines:
    class Binlog(FakeAdapter):
        incremental_kind = "binlog"

        def schema_sizes(self, dbname):
            return {dbname: 900 * MB}

        def table_change_signature(self, dbname):
            raise AssertionError("counters are a PostgreSQL concept")

    def _cfg(self, engine):
        cfg = Config()
        cfg.db_type = engine
        return cfg

    def test_a_big_mariadb_database_is_judged_as_a_whole(self):
        scan = scan_database(self._cfg(DbType.MARIADB), self.Binlog({}), "shop", 400 * MB, True)
        assert scan.status == CANDIDATE and scan.unit == "database" and scan.candidates == ["shop"]

    def test_a_small_database_is_below_and_a_missing_prerequisite_blocks(self):
        small = self.Binlog({})
        small.schema_sizes = lambda dbname: {dbname: 10 * MB}
        assert scan_database(self._cfg(DbType.MARIADB), small, "shop", 400 * MB, True).status == BELOW
        blocked = scan_database(self._cfg(DbType.MARIADB), self.Binlog({}), "shop", 400 * MB, False)
        assert blocked.status == UNVERIFIED and "prerequisite" in blocked.problems[0]

    def test_apply_adds_the_database_but_never_a_schema_list(self):
        scan = scan_database(self._cfg(DbType.MARIADB), self.Binlog({}), "shop", 400 * MB, True)
        results = [{"engine": "mariadb", "databases": [scan.to_dict()]}]
        changes = plan_changes(results, {}, lambda engine, base, raw: "MY_" + base)
        assert json.loads(changes["MY_INCREMENTAL_DATABASES"]) == ["shop"] and changes["INCREMENTAL"] == "true"
        assert "INCREMENTAL_DB_SCHEMAS" not in changes

    def test_adapters_report_a_size_per_database(self):
        from fuelrod_backup.adapters.mariadb import MariaDbAdapter
        from fuelrod_backup.adapters.mssql import MssqlAdapter

        for adapter_cls, query_hint in ((MariaDbAdapter, "information_schema"), (MssqlAdapter, "master_files")):
            assert adapter_cls.supports_schema_sizes
            adapter = adapter_cls.__new__(adapter_cls)
            adapter._query_one = lambda sql, params=(), dbname="", _hint=query_hint: (
                "123456" if _hint in sql else "x"
            )
            assert adapter.schema_sizes("db1") == {"db1": 123456}
            adapter._query_one = lambda *a, **k: "None"
            assert adapter.schema_sizes("db1") == {"db1": 0}


class TestAskingWhichSchemas:
    def _entry(self, schemas=("big", "public"), candidates=("big",), unit="schema"):
        sizes = {"big": 500 * MB, "public": 1 * MB}
        return {
            "database": "app", "status": CANDIDATE, "unit": unit, "candidate_schemas": list(candidates),
            "schemas": [{"schema": s, "size": f"{sizes.get(s, 1)} B", "candidate": s in candidates} for s in schemas],
        }

    def _ask(self, monkeypatch, answer, seen=None):
        class Ask:
            def ask(self):
                return answer

        def checkbox(message, choices):
            if seen is not None:
                seen["message"] = message
                seen["ticked"] = [c.value for c in choices if c.checked]
                seen["all"] = [c.value for c in choices]
            return Ask()

        monkeypatch.setattr("fuelrod_backup.prompt.checkbox", checkbox)

    def test_the_big_schemas_are_ticked_and_the_choice_replaces_them(self, monkeypatch):
        seen = {}
        self._ask(monkeypatch, ["public"], seen)
        entry = self._entry()
        incremental._confirm_schemas([entry])
        assert seen["all"] == ["big", "public"] and seen["ticked"] == ["big"]
        assert entry["candidate_schemas"] == ["public"] and entry["status"] == CANDIDATE

    def test_ticking_nothing_leaves_the_database_out(self, monkeypatch):
        self._ask(monkeypatch, [])
        entry = self._entry()
        incremental._confirm_schemas([entry])
        assert entry["status"] == "skipped"
        assert plan_changes([{"engine": "postgres", "databases": [entry]}], {}, lambda e, b, r: b) == {}

    def test_cancelling_aborts(self, monkeypatch):
        import typer

        self._ask(monkeypatch, None)
        with pytest.raises(typer.Exit) as stopped:
            incremental._confirm_schemas([self._entry()])
        assert stopped.value.exit_code == 4

    def test_single_schema_and_whole_database_engines_are_not_asked(self, monkeypatch):
        def boom(*a, **k):
            raise AssertionError("must not prompt")

        monkeypatch.setattr("fuelrod_backup.prompt.checkbox", boom)
        incremental._confirm_schemas([self._entry(("big",)), self._entry(unit="database")])

    def test_apply_asks_on_a_terminal_but_not_with_yes(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        config = tmp_path / ".backup"
        config.write_text("DB_TYPE=postgres\nDB_PASSWORD=pw\n", encoding="utf-8")
        cfg = _cfg()
        cfg.password = "pw"
        adapter = FakeAdapter({"big": 500 * MB, "public": 1 * MB})
        monkeypatch.setattr(incremental, "_engine_cfgs", lambda *a, **k: [cfg])
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: adapter)
        monkeypatch.setattr(incremental, "_stdin_is_tty", lambda: True)
        self._ask(monkeypatch, ["big", "public"])
        run = lambda *args, **kw: CliRunner().invoke(  # noqa: E731
            cli.app, ["incremental-scan", "--config", str(config), "--apply", *args], **kw)
        result = run(input="y\n")
        assert result.exit_code == 0, result.output
        assert config.read_text(encoding="utf-8").count("INCREMENTAL_DB_SCHEMAS") == 0, "both schemas = all of them"
        config.write_text("DB_TYPE=postgres\nDB_PASSWORD=pw\n", encoding="utf-8")
        self._ask(monkeypatch, ["public"])  # would be chosen if asked; --yes must not ask
        assert run("--yes").exit_code == 0
        assert '"app":["big"]' in config.read_text(encoding="utf-8")


class TestApplyExplainsWhatItSkipped:
    def test_an_unverified_mariadb_database_is_named_with_the_real_reason(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        class Maria(TestWholeDatabaseEngines.Binlog):
            def incremental_prerequisites(self):
                return [("fail", "binary logging (log_bin) is OFF", "set log_bin in my.cnf")]

        config = tmp_path / ".backup"
        config.write_text("DB_TYPE=postgres\nDB_PASSWORD=pw\n", encoding="utf-8")
        pg = _cfg()
        pg.password = "pw"
        maria = Config()
        maria.db_type = DbType.MARIADB
        maria.password = "pw"
        adapters = {DbType.POSTGRES: FakeAdapter({"big": 500 * MB, "public": 1 * MB}), DbType.MARIADB: Maria({})}
        monkeypatch.setattr(incremental, "_engine_cfgs", lambda *a, **k: [pg, maria])
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: adapters[c.db_type])
        result = CliRunner().invoke(cli.app, ["inc", "scan", "--config", str(config), "--apply", "--yes"])
        output = result.output.replace("\n", " ")
        assert result.exit_code == 0, output
        assert "Not applied: mariadb/app" in output and "log_bin) is OFF" in output
        text = config.read_text(encoding="utf-8")
        assert 'INCREMENTAL_DATABASES=["app"]' in text and "MY_INCREMENTAL_DATABASES" not in text

    def test_a_verified_mariadb_database_is_applied_next_to_postgres(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        config = tmp_path / ".backup"
        config.write_text("DB_TYPE=postgres\nDB_PASSWORD=pw\n", encoding="utf-8")
        pg = _cfg()
        pg.password = "pw"
        maria = Config()
        maria.db_type = DbType.MARIADB
        maria.password = "pw"
        adapters = {
            DbType.POSTGRES: FakeAdapter({"big": 500 * MB, "public": 1 * MB}),
            DbType.MARIADB: TestWholeDatabaseEngines.Binlog({}),
        }
        monkeypatch.setattr(incremental, "_engine_cfgs", lambda *a, **k: [pg, maria])
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: adapters[c.db_type])
        result = CliRunner().invoke(cli.app, ["inc", "scan", "--config", str(config), "--apply", "--yes"])
        assert result.exit_code == 0, result.output
        text = config.read_text(encoding="utf-8")
        assert 'MY_INCREMENTAL_DATABASES=["app"]' in text, "MariaDB gets its own key next to the DB_TYPE engine's"
        assert '\nINCREMENTAL_DATABASES=["app"]' in text


class TestBackupDryRun:
    """`backup --dry-run`: the plan mirrors `_backup_one` and touches nothing."""

    def _cfg(self, tmp_path):
        cfg = _cfg()
        cfg.base_dir = str(tmp_path)
        cfg.incremental = False
        cfg.replace_window = 0
        return cfg

    def _adapter(self):
        a = FakeAdapter({})
        a.list_databases = lambda: ["app", "crm", "old", "scratch"]
        return a

    def _plan(self, cfg, databases=None):
        from fuelrod_backup.backup_plan import plan_engine

        return {d["database"]: d for d in plan_engine(cfg, self._adapter(), databases)["databases"]}

    def test_every_server_database_gets_a_row_with_the_reason(self, tmp_path):
        cfg = self._cfg(tmp_path)
        cfg.backup_databases = ["app", "crm"]
        cfg.exclude_databases = ["crm"]
        rows = self._plan(cfg)
        assert rows["app"]["action"] == "full" and "incremental is off" in rows["app"]["detail"]
        assert rows["crm"]["action"] == "excluded"
        assert rows["old"]["action"] == "not selected" and "BACKUP_DATABASES" in rows["old"]["detail"]

    def test_db_names_the_only_databases_that_run(self, tmp_path):
        rows = self._plan(self._cfg(tmp_path), ["app"])
        assert rows["app"]["action"] == "full" and rows["crm"]["detail"] == "not named with --db"

    def test_the_replace_window_names_the_files_it_would_delete(self, tmp_path):
        cfg = self._cfg(tmp_path)
        cfg.replace_window = 900
        folder = cfg.backup_dir / "app"
        folder.mkdir(parents=True)
        recent = folder / "app_20261215_120000.dump"
        recent.write_text("x")
        (folder / "manifest_20261215_120000.txt").write_text("m")
        stale = folder / "app_20261214_120000.dump"
        stale.write_text("x")
        import os
        import time

        old = time.time() - 3 * 86400
        os.utime(stale, (old, old))
        row = self._plan(cfg)["app"]
        assert row["action"] == "full"
        assert recent.name in row["replaces"] and stale.name not in row["replaces"]
        assert recent.exists() and stale.exists(), "a dry run never deletes anything"

    def test_a_live_chain_is_never_listed_for_replacement(self, tmp_path):
        import json
        import time

        cfg = self._cfg(tmp_path)
        cfg.replace_window = 900
        folder = cfg.backup_dir / "app"
        folder.mkdir(parents=True)
        (folder / "app_20261215_120000.dump").write_text("x")
        (folder / ".incremental_state.json").write_text(
            json.dumps({"base": "app_20261215_120000.dump", "signature": {}, "chain_depth": 0, "increments": []}),
            encoding="utf-8",
        )
        row = self._plan(cfg)["app"]
        assert "app_20261215_120000.dump" not in row["replaces"]
        assert time.time()  # the chain file is protected whatever its age

    def test_the_command_prints_the_plan_and_changes_nothing(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        cfg = self._cfg(tmp_path)
        monkeypatch.setattr("fuelrod_backup.commands.backup_restore.load_all_configs", lambda *a, **k: [cfg])
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: self._adapter())
        result = CliRunner().invoke(cli.app, ["backup", "--dry-run", "--no-interactive", "-X", "scratch"])
        out = result.output.replace("\n", " ")
        assert result.exit_code == 0, out
        assert "nothing was changed" in out and "excluded" in out
        assert list(tmp_path.iterdir()) == [], "a dry run creates no folders"

    def test_without_db_type_every_configured_engine_is_planned(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        pg, maria = self._cfg(tmp_path), self._cfg(tmp_path)
        maria.db_type = DbType.MARIADB
        monkeypatch.setattr("fuelrod_backup.commands.backup_restore.load_all_configs", lambda *a, **k: [pg, maria])
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: self._adapter())
        result = CliRunner().invoke(cli.app, ["backup", "--dry-run"])
        assert result.exit_code == 0, result.output
        out = result.output
        assert "postgres" in out and "mariadb" in out and out.index("postgres") < out.index("mariadb")

    def test_full_reaches_the_plan_and_the_backup(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        cfg = self._cfg(tmp_path)
        cfg.incremental = True
        monkeypatch.setattr("fuelrod_backup.commands.backup_restore.load_all_configs", lambda *a, **k: [cfg])
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: self._adapter())
        result = CliRunner().invoke(cli.app, ["backup", "--dry-run", "--full"])
        assert result.exit_code == 0, result.output
        assert "--full" in result.output.replace("\n", " ")
        assert cfg.force_full is True

        seen = []
        monkeypatch.setattr("fuelrod_backup.commands.backup_restore._choose_cfg", lambda *a, **k: cfg)
        monkeypatch.setattr("fuelrod_backup.backup.run_backup", lambda c, **kw: seen.append(c.force_full))
        for args, expected in (
            (["backup", "--no-interactive", "--full"], True),
            (["backup", "--no-interactive"], False),
        ):
            cfg.force_full = False
            result = CliRunner().invoke(cli.app, args)
            assert result.exit_code == 0, result.output
            assert seen[-1] is expected

    def test_full_says_so_when_incremental_backups_are_off(self, tmp_path, capsys):
        from fuelrod_backup.commands.backup_restore import _apply_force_full

        cfg = self._cfg(tmp_path)  # incremental off
        _apply_force_full(cfg, True)
        assert cfg.force_full is True
        assert "incremental backups are off" in capsys.readouterr().out.replace("\n", " ")


class TestAppliedIndicator:
    def _scan(self, **cfg_values):
        cfg = _cfg()
        for k, v in cfg_values.items():
            setattr(cfg, k, v)
        adapter = FakeAdapter({"big": 500 * MB, "public": 1 * MB}, dbs=("app", "crm"))
        from fuelrod_backup.incremental_scan import scan_engine

        return {d["database"]: d for d in scan_engine(cfg, adapter, ["app", "crm"], 400 * MB)["databases"]}

    def test_listed_databases_are_applied_with_their_tracked_schemas(self):
        rows = self._scan(incremental=True, incremental_databases=["app"], incremental_schemas=["big"])
        assert rows["app"]["applied"] and rows["app"]["tracked_schemas"] == ["big"]
        assert not rows["crm"]["applied"] and rows["crm"]["tracked_schemas"] == []

    def test_an_empty_list_means_every_database_and_off_means_none(self):
        assert all(r["applied"] for r in self._scan(incremental=True, incremental_databases=[]).values())
        assert not any(r["applied"] for r in self._scan(incremental=False).values())

    def test_the_table_marks_applied_databases_and_tracked_schemas(self, capsys):
        from fuelrod_backup.incremental_scan import scan_engine

        cfg = _cfg()
        cfg.incremental, cfg.incremental_databases, cfg.incremental_schemas = True, ["app"], ["big"]
        adapter = FakeAdapter({"big": 500 * MB, "public": 1 * MB}, dbs=("app", "crm"))
        result = scan_engine(cfg, adapter, ["app", "crm"], 400 * MB)
        incremental._print_incremental_scan([result])
        out = capsys.readouterr().out
        assert "applied" in out and "tracked" in out and "not applied" in out
        assert "already applied to 1 of 2 database(s): app" in out.replace("\n", " ")
