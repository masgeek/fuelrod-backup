"""Incremental chains survive PUSH_DELETE_LOCAL: pushed state files, the manifest's chains section, the push ledger."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from types import SimpleNamespace

from fuelrod_backup import chains, manifest, pushed, storage
from fuelrod_backup.backup import _load_incremental_state, _save_incremental_state
from fuelrod_backup.config import Config
from fuelrod_backup.manifest import RemoteFile
from fuelrod_backup.storage import _collect_files, _confirmed_pushed, _record_push, select_latest
from tests.conftest import patch_rclone


def _db(base: Path, engine="postgres", db="app") -> Path:
    folder = base / engine / db
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def _file(folder: Path, name: str, age_days: float = 0, body: str = "x") -> Path:
    f = folder / name
    f.write_text(body)
    ts = time.time() - age_days * 86400
    os.utime(f, (ts, ts))
    return f


def _state(base_name="app_1.dump", increments=("app_2_inc.dump",), **extra) -> dict:
    return {"kind": "tables", "base": base_name, "signature": {"public.t": 1}, "chain_depth": len(increments),
            "increments": list(increments), **extra}


class TestPushLedger:
    def test_record_and_query(self, tmp_path):
        pushed.record(tmp_path, "s3:bucket/x/", [("postgres/app/a.dump", 10), ("postgres/app/b.dump", 20)])
        assert pushed.is_pushed(tmp_path, "postgres/app/a.dump", 10, "s3:bucket/x")
        assert not pushed.is_pushed(tmp_path, "postgres/app/a.dump", 11, "s3:bucket/x"), "size must still match"
        assert not pushed.is_pushed(tmp_path, "postgres/app/a.dump", 10, "other:dest")
        assert pushed.is_pushed(tmp_path, "postgres/app/b.dump")
        assert pushed.unpushed(tmp_path, [("postgres/app/a.dump", 10), ("postgres/app/c.dump", 5)]) == [
            "postgres/app/c.dump"
        ]

    def test_a_damaged_ledger_reads_as_empty(self, tmp_path):
        (tmp_path / ".pushed.json").write_text("{not json", encoding="utf-8")
        assert pushed.load(tmp_path) == {} and not pushed.is_pushed(tmp_path, "x")
        pushed.record(tmp_path, "d:", [("a/b/c.dump", 1)])
        assert pushed.is_pushed(tmp_path, "a/b/c.dump", 1, "d:")

    def test_the_ledger_is_never_uploaded(self, tmp_path):
        _file(_db(tmp_path), "app_1.dump")
        pushed.record(tmp_path, "d:", [("postgres/app/app_1.dump", 1)])
        (tmp_path / "manifest.json").write_text("{}")
        names = {f.name for f in _collect_files(tmp_path, ["*"])}
        assert names == {"app_1.dump"}

    def test_cleanup_deletes_only_what_the_ledger_confirms(self, tmp_path):
        f = _file(_db(tmp_path), "app_1.dump", body="12345")
        assert not _confirmed_pushed(tmp_path, f, ["s3:b/x"])
        pushed.record(tmp_path, "s3:b/x", [("postgres/app/app_1.dump", 5)])
        assert _confirmed_pushed(tmp_path, f, ["s3:b/x"])
        assert not _confirmed_pushed(tmp_path, f, ["s3:b/x", "d:/other"]), "every destination must have it"
        f.write_text("changed after upload")
        assert not _confirmed_pushed(tmp_path, f, ["s3:b/x"])


class TestChainsInTheManifest:
    def test_chains_section_lists_the_files_of_each_chain(self, tmp_path):
        folder = _db(tmp_path)
        _save_incremental_state(folder, _state())
        found = chains.chains_from_states(tmp_path)
        assert found["postgres/app"]["files"] == ["app_1.dump", "app_2_inc.dump"]
        assert found["postgres/app"]["depth"] == 1 and found["postgres/app"]["generation"] == 1

    def test_write_local_includes_chains_and_old_readers_still_parse(self, tmp_path):
        folder = _db(tmp_path)
        _file(folder, "app_1.dump")
        _save_incremental_state(folder, _state())
        manifest.write_local(tmp_path)
        document = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
        assert "postgres/app" in document["chains"]
        files = manifest.parse(document)
        assert files is not None and [f.path for f in files] == ["postgres/app/app_1.dump"]

    def test_no_chains_means_no_key(self):
        assert "chains" not in manifest.build([RemoteFile("a/b/c.dump", 1, 1.0)])

    def test_malformed_entries_are_ignored(self):
        good = {"base": "b", "files": ["b", "i"]}
        document = {"chains": {"a/b": good, "c/d": {"base": 1}, "e/f": {"base": "x", "files": [1]}, "g": "no"}}
        assert chains.parse_chains(document) == {"a/b": good}
        assert chains.parse_chains({"chains": []}) == {} and chains.parse_chains(None) == {}

    def test_refresh_remote_merges_and_drops_chains_whose_base_is_gone(self, monkeypatch):
        listed = [RemoteFile("postgres/app/app_1.dump", 1, 1.0), RemoteFile("mariadb/shop/shop_1.sql", 1, 1.0)]
        monkeypatch.setattr(manifest, "list_remote", lambda *a, **k: listed)
        published = {}
        monkeypatch.setattr(manifest, "upload_remote", lambda remote, extra, doc: published.update(doc))
        other = {"base": "shop_1.sql", "files": ["shop_1.sql"]}
        monkeypatch.setattr(
            manifest, "read_remote_full", lambda *a, **k: (listed, "fp", {"mariadb/shop": other}),
        )
        mine = {"postgres/app": {"base": "app_1.dump", "files": ["app_1.dump"]},
                "postgres/gone": {"base": "gone_1.dump", "files": ["gone_1.dump"]}}
        document = manifest.refresh_remote("d:", [], mine)
        assert set(document["chains"]) == {"postgres/app", "mariadb/shop"}, "other machines' chains are kept"
        assert published["chains"] == document["chains"]


class TestSelectLatestUsesTheChain:
    def test_chain_names_beat_unreliable_mtimes(self, tmp_path):
        folder = _db(tmp_path)
        files = [_file(folder, n) for n in ("app_1.dump", "app_2_inc.dump", "app_3_inc.dump", "app_0_inc.dump")]
        for f in files:  # a remote that does not keep modification times: everything shares one mtime
            os.utime(f, (1000, 1000))
        chain = {"files": ["app_1.dump", "app_2_inc.dump", "app_3_inc.dump"]}
        names = {f.name for f in select_latest(files, 1, chain)}
        assert {"app_1.dump", "app_2_inc.dump", "app_3_inc.dump"} <= names
        assert "app_0_inc.dump" not in names, "an increment of a stale chain is not part of this one"

    def test_without_a_chain_behaviour_is_unchanged(self, tmp_path):
        folder = _db(tmp_path)
        base = _file(folder, "app_1.dump", 3)
        _file(folder, "app_2_inc.dump", 2)
        newest = _file(folder, "app_3_inc.dump", 1)
        assert {f.name for f in select_latest([*folder.iterdir()], 1)} == {base.name, "app_2_inc.dump", newest.name}


class TestStateSurvivesDeletedBases:
    def test_a_pushed_base_counts_even_when_the_local_copy_is_gone(self, tmp_path):
        folder = _db(tmp_path)
        _save_incremental_state(folder, _state())
        assert _load_incremental_state(folder) is None, "strict by default: restore needs the file itself"
        assert _load_incremental_state(folder, allow_pushed=True) is None, "never pushed"
        pushed.record(tmp_path, "s3:b/x", [("postgres/app/app_1.dump", 1)])
        assert _load_incremental_state(folder, allow_pushed=True)["base"] == "app_1.dump"
        assert _load_incremental_state(folder) is None

    def test_each_save_bumps_the_generation_and_stamps_the_host(self, tmp_path):
        folder = _db(tmp_path)
        _file(folder, "app_1.dump")
        _save_incremental_state(folder, _state())
        _save_incremental_state(folder, _state())
        saved = json.loads((folder / ".incremental_state.json").read_text(encoding="utf-8"))
        assert saved["generation"] == 2 and saved["host"] and saved["updated"] > 0


class TestStateTravelsWithTheBackups:
    def test_a_push_uploads_the_state_next_to_the_dumps(self, tmp_path, monkeypatch):
        folder = _db(tmp_path)
        dump = _file(folder, "app_1.dump")
        _save_incremental_state(folder, _state())
        calls = []
        patch_rclone(monkeypatch, lambda args, timeout=0: (calls.append(args) or (0, "", "")))
        _record_push(tmp_path, "s3:b/x", [dump], [])
        assert pushed.is_pushed(tmp_path, "postgres/app/app_1.dump", 1, "s3:b/x")
        copied = [c for c in calls if c[0] == "copyto"]
        assert len(copied) == 1 and copied[0][2] == "s3:b/x/postgres/app/.incremental_state.json"

    def test_a_failed_upload_of_the_state_does_not_fail_the_push(self, tmp_path, monkeypatch):
        folder = _db(tmp_path)
        dump = _file(folder, "app_1.dump")
        _save_incremental_state(folder, _state())

        def boom(args, timeout=0):
            raise storage.StorageError("network down")

        patch_rclone(monkeypatch, boom)
        _record_push(tmp_path, "s3:b/x", [dump], [])
        assert pushed.is_pushed(tmp_path, "postgres/app/app_1.dump", 1, "s3:b/x")

    def _remote(self, monkeypatch, states: dict, existing: set):
        def fake(args, timeout=0):
            target = args[1]
            if args[0] == "cat":
                found = states.get(target)
                return (0, json.dumps(found), "") if found else (1, "", "not found")
            if args[0] == "lsf":
                return (0, target.rsplit("/", 1)[1], "") if target in existing else (1, "", "")
            return 0, "", ""

        patch_rclone(monkeypatch, fake)

    def test_a_machine_without_local_state_continues_the_remote_chain(self, tmp_path, monkeypatch):
        folder = _db(tmp_path)
        cfg = Config()
        cfg.push_remote = "s3:b/x"
        state = _state(generation=4)
        self._remote(
            monkeypatch,
            {"s3:b/x/postgres/app/.incremental_state.json": state},
            {"s3:b/x/postgres/app/app_1.dump"},
        )
        adopted = chains.adopt_remote_state(cfg, folder)
        assert adopted["base"] == "app_1.dump" and adopted["generation"] == 4
        assert json.loads((folder / ".incremental_state.json").read_text(encoding="utf-8"))["base"] == "app_1.dump"

    def test_a_remote_state_whose_base_was_pruned_is_not_adopted(self, tmp_path, monkeypatch):
        folder = _db(tmp_path)
        cfg = Config()
        cfg.push_remote = "s3:b/x"
        self._remote(monkeypatch, {"s3:b/x/postgres/app/.incremental_state.json": _state()}, set())
        assert chains.adopt_remote_state(cfg, folder) is None
        assert not (folder / ".incremental_state.json").exists()

    def test_the_newest_generation_across_destinations_wins(self, tmp_path, monkeypatch):
        folder = _db(tmp_path)
        cfg = Config()
        cfg.push_remote = "s3:a/x|s3:b/x"
        old, new = _state("old.dump", generation=1), _state("new.dump", generation=7)
        self._remote(
            monkeypatch,
            {"s3:a/x/postgres/app/.incremental_state.json": old, "s3:b/x/postgres/app/.incremental_state.json": new},
            {"s3:a/x/postgres/app/old.dump", "s3:b/x/postgres/app/new.dump"},
        )
        assert chains.adopt_remote_state(cfg, folder)["base"] == "new.dump"

    def test_no_destination_means_nothing_to_adopt(self, tmp_path, monkeypatch):
        patch_rclone(monkeypatch, lambda args, timeout=0: (1, "", ""))
        assert chains.adopt_remote_state(Config(), _db(tmp_path)) is None


def test_pull_context_receives_the_chains():
    from fuelrod_backup.pull import PullContext

    ctx = PullContext(extra=[], args=[], chains={"postgres/app": {"files": ["a"]}})
    assert ctx.chains["postgres/app"]["files"] == ["a"]
    assert SimpleNamespace(**ctx.__dict__).latest == 0


class TestRetentionAndChecksKnowAboutPushedBases:
    def test_a_chain_whose_base_was_pushed_and_deleted_stays_protected(self, tmp_path):
        from fuelrod_backup.backup import _active_chain_files

        folder = _db(tmp_path)
        _file(folder, "app_2_inc.dump")
        _save_incremental_state(folder, _state())
        assert _active_chain_files(tmp_path) == set(), "base not pushed and not on disk: nothing to protect"
        pushed.record(tmp_path, "s3:b/x", [("postgres/app/app_1.dump", 1)])
        assert {"app_1.dump", "app_2_inc.dump"} <= _active_chain_files(tmp_path)

    def test_incremental_check_accepts_a_pushed_base(self, tmp_path):
        from fuelrod_backup.incremental_check import _read_state

        folder = _db(tmp_path)
        _save_incremental_state(folder, _state())
        state, reason = _read_state(folder)
        assert state is None and "no longer exists" in reason
        pushed.record(tmp_path, "s3:b/x", [("postgres/app/app_1.dump", 1)])
        state, reason = _read_state(folder)
        assert state is not None and reason is None
