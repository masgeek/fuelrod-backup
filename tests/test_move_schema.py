"""move-schema: pre-flight, copy, verification and the guarded drop, with a fake catalog (no server needed)."""

from __future__ import annotations

import subprocess

import pytest

from fuelrod_backup import move_schema as ms
from fuelrod_backup.config import Config, DbType


class FakeAdapter:
    def __init__(self, databases, restore_fails=False):
        self.databases = list(databases)
        self.restore_fails = restore_fails
        self.restored = []

    def list_databases(self):
        return list(self.databases)

    def create_db(self, name, owner=None):
        self.databases.append(name)

    def restore_db(self, dbname, dump_file, *, schemas, no_owner):
        if self.restore_fails:
            raise subprocess.CalledProcessError(1, "pg_restore")
        self.restored.append((dbname, no_owner))


class FakeOps(ms.Ops):
    def __init__(self, schemas, tables, *, fk_out=(), fk_in=(), ext=(), outside=()):
        self.schemas = {k: set(v) for k, v in schemas.items()}  # db -> schemas
        self.data = {k: dict(v) for k, v in tables.items()}  # (db, schema) -> {table: rows}
        self.fk_out, self.fk_in, self.ext, self.outside = list(fk_out), list(fk_in), list(ext), list(outside)
        self.dumped, self.dropped = [], []
        self.copy_on_restore = True

    def schema_exists(self, db, schema):
        return schema in self.schemas.get(db, set())

    def tables(self, db, schema):
        return sorted(self.data.get((db, schema), {}))

    def foreign_keys_out(self, db, schema):
        return self.fk_out

    def foreign_keys_in(self, db, schema):
        return self.fk_in

    def extensions_in(self, db, schema):
        return self.ext

    def row_counts(self, db, schema, tables):
        return {t: self.data[(db, schema)][t] for t in tables}

    def dump_schema(self, cfg, db, schema, out_file):
        self.dumped.append((db, schema))
        out_file.write_bytes(b"dump")

    def outside_dependents(self, db, schema):
        return self.outside

    def drop_cascade(self, db, schema):
        self.dropped.append((db, schema))
        self.schemas.get(db, set()).discard(schema)
        self.data.pop((db, schema), None)

    # rename / extension support
    def schema_is_empty(self, db, schema):
        return not self.data.get((db, schema))

    def functions_naming(self, db, schema):
        return getattr(self, "naming", [])

    def drop_restrict(self, db, schema):
        self.dropped.append((db, schema))
        self.schemas.get(db, set()).discard(schema)

    def create_schema(self, db, schema):
        self.schemas.setdefault(db, set()).add(schema)
        self.created = getattr(self, "created", []) + [("schema", db, schema)]

    def create_extension(self, db, extension, schema):
        self.created = getattr(self, "created", []) + [("ext", db, extension, schema)]

    def restore_into_existing_schema(self, cfg, db, dump, schema, no_owner):
        self.restored_in_place = (db, schema)
        self.schemas.setdefault(db, set()).add(schema)
        self.data[(db, schema)] = dict(self.data[("fuelrod", "workflow")])

    def rename_schema(self, db, old, new):
        self.schemas[db].discard(old)
        self.schemas[db].add(new)
        self.data[(db, new)] = self.data.pop((db, old))


def _cfg(tmp_path):
    c = Config()
    c.db_type = DbType.POSTGRES
    c.use_docker = False
    c.base_dir = str(tmp_path)
    return c


def _world(**kw):
    return FakeOps({"fuelrod": {"workflow"}}, {("fuelrod", "workflow"): {"wf": 5, "run": 20}}, **kw)


def _run(tmp_path, ops=None, adapter=None, **kw):
    ops = ops or _world()
    adapter = adapter or FakeAdapter(["fuelrod"])

    class Restoring(FakeAdapter):
        pass

    real_restore = adapter.restore_db

    def restore(dbname, dump_file, *, schemas, no_owner):
        real_restore(dbname, dump_file, schemas=schemas, no_owner=no_owner)
        if ops.copy_on_restore:
            ops.schemas.setdefault(dbname, set()).add("workflow")
            ops.data[(dbname, "workflow")] = dict(ops.data[("fuelrod", "workflow")])

    adapter.restore_db = restore
    kw.setdefault("create_db", True)
    rep = ms.move_schema(_cfg(tmp_path), adapter, ops, "workflow", "fuelrod", "n8n", say=lambda m: None, **kw)
    return rep, ops, adapter


class TestPreflight:
    def test_a_clean_plan_has_no_problems_and_counts_the_rows(self, tmp_path):
        rep, ops, _ = _run(tmp_path, dry_run=True)
        assert rep.problems == [] and rep.tables == {"run": 20, "wf": 5} and ops.dumped == []

    def test_problems_are_reported_and_nothing_runs(self, tmp_path):
        ops = _world(fk_out=["x -> other.t"], ext=["pgcrypto"])
        rep, ops, adapter = _run(tmp_path, ops=ops, adapter=FakeAdapter(["fuelrod"]))
        assert len(rep.problems) == 1 and any("pgcrypto" in w for w in rep.warnings)
        assert ops.dumped == [] and adapter.restored == []

    def test_unknown_schema_and_missing_target_database(self, tmp_path):
        rep = ms.preflight(_world(), FakeAdapter(["fuelrod"]), "nope", "fuelrod", "n8n", create_db=True)
        assert "does not exist in fuelrod" in rep.problems[0]
        rep = ms.preflight(_world(), FakeAdapter(["fuelrod"]), "workflow", "fuelrod", "n8n", create_db=False)
        assert "--create-db" in rep.problems[0]

    def test_an_existing_target_schema_is_refused_unless_resuming(self, tmp_path):
        ops = FakeOps(
            {"fuelrod": {"workflow"}, "n8n": {"workflow"}},
            {("fuelrod", "workflow"): {"wf": 1}, ("n8n", "workflow"): {"wf": 1}},
        )
        adapter = FakeAdapter(["fuelrod", "n8n"])
        assert "already exists" in ms.preflight(ops, adapter, "workflow", "fuelrod", "n8n", create_db=False).problems[0]
        rep = ms.preflight(ops, adapter, "workflow", "fuelrod", "n8n", create_db=False, resume=True)
        assert rep.problems == [] and "verified instead of copied" in rep.warnings[0]

    def test_same_database_and_bad_names_are_rejected(self, tmp_path):
        same = ms.preflight(_world(), FakeAdapter(["fuelrod"]), "workflow", "fuelrod", "fuelrod", create_db=False)
        assert same.problems
        with pytest.raises(ms.MoveError):
            ms.move_schema(_cfg(tmp_path), FakeAdapter([]), _world(), "work flow;", "fuelrod", "n8n")


class TestTheMove:
    def test_copy_verifies_and_keeps_the_source_by_default(self, tmp_path):
        rep, ops, adapter = _run(tmp_path)
        assert rep.copied and rep.verified and not rep.dropped_source
        assert rep.created_database and "n8n" in adapter.databases and adapter.restored == [("n8n", True)]
        assert ops.dumped == [("fuelrod", "workflow")] and ops.dropped == []
        assert "schema-moves" in rep.safety_dump

    def test_drop_source_runs_after_verification(self, tmp_path):
        rep, ops, _ = _run(tmp_path, drop_source=True)
        assert rep.dropped_source and ops.dropped == [("fuelrod", "workflow")]

    def test_objects_outside_the_schema_stop_the_drop(self, tmp_path):
        rep, ops, _ = _run(tmp_path, ops=_world(outside=["view other.v"]), drop_source=True)
        assert rep.verified and not rep.dropped_source and ops.dropped == []
        assert "view other.v" in rep.warnings[-1]

    def test_declining_the_drop_keeps_the_source(self, tmp_path):
        rep, ops, _ = _run(tmp_path, drop_source=True, confirm_drop=lambda r: False)
        assert not rep.dropped_source and ops.dropped == []

    def test_a_row_count_mismatch_raises_and_drops_nothing(self, tmp_path):
        ops = _world()
        adapter = FakeAdapter(["fuelrod"])
        real = ops.row_counts

        def counts(db, schema, tables):
            out = real(db, schema, tables)
            return {**out, "wf": 4} if db == "n8n" else out

        ops.row_counts = counts
        with pytest.raises(ms.MoveError, match="does not match"):
            _run(tmp_path, ops=ops, adapter=adapter, drop_source=True)
        assert ops.dropped == []

    def test_a_failed_restore_removes_its_partial_copy_and_leaves_the_source(self, tmp_path):
        ops = _world()
        with pytest.raises(ms.MoveError, match="untouched"):
            _run(tmp_path, ops=ops, adapter=FakeAdapter(["fuelrod"], restore_fails=True), drop_source=True)
        assert ops.dropped == [("n8n", "workflow")] and ops.schemas["fuelrod"] == {"workflow"}

    def test_a_failed_safety_dump_stops_before_anything_changes(self, tmp_path):
        ops = _world()

        def boom(*a, **k):
            raise subprocess.CalledProcessError(1, "pg_dump")

        ops.dump_schema = boom
        adapter = FakeAdapter(["fuelrod"])
        with pytest.raises(ms.MoveError, match="nothing was changed"):
            _run(tmp_path, ops=ops, adapter=adapter)
        assert adapter.restored == [] and "n8n" not in adapter.databases

    def test_declining_the_copy_changes_nothing(self, tmp_path):
        with pytest.raises(ms.MoveAborted):
            _run(tmp_path, confirm_copy=lambda r: False)

    def test_keep_owner_is_passed_to_the_restore(self, tmp_path):
        _, _, adapter = _run(tmp_path, keep_owner=True)
        assert adapter.restored == [("n8n", False)]

    def test_resume_verifies_the_existing_copy_instead_of_restoring(self, tmp_path):
        ops = FakeOps(
            {"fuelrod": {"workflow"}, "n8n": {"workflow"}},
            {("fuelrod", "workflow"): {"wf": 5}, ("n8n", "workflow"): {"wf": 5}},
        )
        adapter = FakeAdapter(["fuelrod", "n8n"])
        rep = ms.move_schema(_cfg(tmp_path), adapter, ops, "workflow", "fuelrod", "n8n", resume=True,
                             drop_source=True, say=lambda m: None)
        assert rep.verified and rep.dropped_source and adapter.restored == []

    def test_only_postgres_is_supported(self, tmp_path):
        cfg = _cfg(tmp_path)
        cfg.db_type = DbType.MARIADB
        with pytest.raises(ms.MoveError, match="PostgreSQL only"):
            ms.move_schema(cfg, FakeAdapter([]), _world(), "workflow", "a", "b")


class TestRenameAndExtensions:
    def test_the_schema_arrives_under_the_new_name(self, tmp_path):
        rep, ops, _ = _run(tmp_path, new_name="public")
        assert rep.verified and rep.target_schema == "public"
        assert ops.schemas["n8n"] == {"public"} and ("n8n", "public") in ops.data

    def test_an_empty_schema_of_the_final_name_is_replaced(self, tmp_path):
        ops = FakeOps({"fuelrod": {"workflow"}, "n8n": {"public"}}, {("fuelrod", "workflow"): {"wf": 5}})
        adapter = FakeAdapter(["fuelrod", "n8n"])
        rep, ops, _ = _run(tmp_path, ops=ops, adapter=adapter, create_db=False, new_name="public")
        assert rep.verified and ("n8n", "public") in ops.dropped and ops.schemas["n8n"] == {"public"}

    def test_a_non_empty_schema_of_the_final_name_is_refused(self, tmp_path):
        ops = FakeOps(
            {"fuelrod": {"workflow"}, "n8n": {"public"}},
            {("fuelrod", "workflow"): {"wf": 5}, ("n8n", "public"): {"keep": 1}},
        )
        rep = ms.preflight(ops, FakeAdapter(["fuelrod", "n8n"]), "workflow", "fuelrod", "n8n", create_db=False,
                           new_name="public")
        assert any("not empty" in p for p in rep.problems)

    def test_the_restore_name_must_be_free_in_the_target(self, tmp_path):
        ops = FakeOps(
            {"fuelrod": {"workflow"}, "n8n": {"workflow"}},
            {("fuelrod", "workflow"): {"wf": 5}, ("n8n", "workflow"): {"x": 1}},
        )
        rep = ms.preflight(ops, FakeAdapter(["fuelrod", "n8n"]), "workflow", "fuelrod", "n8n", create_db=False,
                           new_name="public")
        assert any("needs that name" in p for p in rep.problems)

    def test_rename_warnings(self, tmp_path):
        ops = _world()
        ops.naming = ["do_thing"]
        rep = ms.preflight(
            ops, FakeAdapter(["fuelrod"]), "workflow", "fuelrod", "n8n", create_db=True, new_name="public")
        assert any("do_thing" in w for w in rep.warnings) and any("GRANT USAGE" in w for w in rep.warnings)

    def test_a_bad_new_name_is_rejected(self, tmp_path):
        with pytest.raises(ms.MoveError):
            _run(tmp_path, new_name="a b;")

    def test_an_extension_in_the_schema_is_created_in_the_copy_first(self, tmp_path):
        ops = _world(ext=["uuid-ossp"])
        rep, ops, adapter = _run(tmp_path, ops=ops)
        assert rep.verified and ops.restored_in_place == ("n8n", "workflow") and adapter.restored == []
        assert ("ext", "n8n", "uuid-ossp", "workflow") in ops.created

    def test_in_docker_mode_an_extension_in_the_schema_blocks(self, tmp_path):
        ops = _world(ext=["uuid-ossp"])
        cfg = _cfg(tmp_path)
        cfg.use_docker = True
        rep = ms.preflight(ops, FakeAdapter(["fuelrod"]), "workflow", "fuelrod", "n8n", create_db=True,
                           can_recreate_extensions=not cfg.use_docker)
        assert any("host-mode" in p for p in rep.problems)


class TestCommand:
    def test_it_is_registered_and_needs_both_databases_without_a_terminal(self):
        from typer.testing import CliRunner

        from fuelrod_backup import cli

        result = CliRunner().invoke(cli.app, ["move-schema", "--help"])
        assert result.exit_code == 0 and "--from-db" in result.output and "--resume" in result.output


class TestInteractive:
    """On a terminal everything not given is asked for, in order: database, schema, target, keep/drop, confirm."""

    def _run(self, monkeypatch, tmp_path, answers, args=(), text=""):
        from typer.testing import CliRunner

        from fuelrod_backup import cli, prompt
        from fuelrod_backup import move_schema as mod
        from fuelrod_backup.adapters import postgres

        asked, calls = [], {}

        class Runner:
            def schema_sizes(self, db):
                return {"workflow": 5_000_000, "public": 100}

        class Adapter:
            _runner = Runner()

            def __init__(self, cfg):
                pass

            def check_connection(self):
                pass

            def list_databases(self):
                return ["fuelrod", "n8n"]

        class Question:
            def __init__(self, value):
                self.value = value

            def ask(self):
                return self.value

        def fake_select(message, choices=None, **kw):
            asked.append(message)
            return Question(answers.pop(0))

        def fake_move(cfg, adapter, ops, schema, source, target, **kw):
            calls.update(schema=schema, source=source, target=target, **kw)
            return mod.MoveReport(schema, source, target)

        cfg = _cfg(tmp_path)
        monkeypatch.setattr("fuelrod_backup.commands.move_schema.load_config", lambda *a, **k: cfg)
        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", lambda c: Adapter(c))
        monkeypatch.setattr("fuelrod_backup.commands.move_schema._stdin_is_tty", lambda: True)
        monkeypatch.setattr(prompt, "select", fake_select)
        monkeypatch.setattr(prompt, "text", lambda message, **kw: Question(text))
        monkeypatch.setattr(mod, "move_schema", fake_move)
        monkeypatch.setattr(mod, "Ops", lambda runner: None)
        monkeypatch.setattr("typer.confirm", lambda *a, **k: True)
        del postgres
        result = CliRunner().invoke(cli.app, ["move-schema", *args])
        return result, asked, calls

    def test_nothing_given_asks_for_database_schema_target_and_what_to_do_with_the_source(self, monkeypatch, tmp_path):
        result, asked, calls = self._run(monkeypatch, tmp_path, ["fuelrod", "workflow", "n8n", True], text="public")
        assert result.exit_code == 0, result.output
        assert len(asked) == 4 and "which schema" in asked[1].lower() and calls["new_name"] == "public"
        assert (calls["source"], calls["schema"], calls["target"], calls["drop_source"]) == (
            "fuelrod", "workflow", "n8n", True)
        assert calls["create_db"] is False

    def test_only_the_missing_answers_are_asked(self, monkeypatch, tmp_path):
        result, asked, calls = self._run(
            monkeypatch, tmp_path, [False], ["workflow", "--from-db", "fuelrod", "--to-db", "n8n"])
        assert result.exit_code == 0 and len(asked) == 1 and calls["drop_source"] is False

    def test_cancelling_a_prompt_changes_nothing(self, monkeypatch, tmp_path):
        result, _, calls = self._run(monkeypatch, tmp_path, [None])
        assert result.exit_code == 4 and calls == {}

    def test_without_a_terminal_the_schema_is_required(self, monkeypatch, tmp_path):
        from typer.testing import CliRunner

        from fuelrod_backup import cli

        monkeypatch.setattr("fuelrod_backup.commands.move_schema.load_config", lambda *a, **k: _cfg(tmp_path))
        monkeypatch.setattr("fuelrod_backup.commands.move_schema._stdin_is_tty", lambda: False)

        class Adapter:
            def __init__(self, cfg):
                pass

            def check_connection(self):
                pass

            def list_databases(self):
                return ["fuelrod"]

        monkeypatch.setattr("fuelrod_backup.adapters.get_adapter", Adapter)
        result = CliRunner().invoke(cli.app, ["move-schema", "--from-db", "fuelrod", "--to-db", "n8n"])
        assert result.exit_code == 2
