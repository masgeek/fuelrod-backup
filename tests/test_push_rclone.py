"""Tests for PULL_REMOTE / PUSH_REMOTE, init push and the configurable rclone executable."""

from __future__ import annotations

import shutil
from types import SimpleNamespace

import pytest

from fuelrod_backup import pull, storage
from fuelrod_backup.commands import init_prompts
from fuelrod_backup.config import Config, _load_pull
from fuelrod_backup.storage import run_sync
from tests.conftest import patch_rclone


@pytest.fixture(autouse=True)
def _isolate():
    yield
    storage.use_rclone(None)


class TestRcloneBinary:
    def test_default_and_override(self):
        assert storage.rclone_bin() == "rclone"
        storage.use_rclone('  "D:/tools/rclone.exe" ')
        assert storage.rclone_bin() == "D:/tools/rclone.exe"
        storage.use_rclone("")
        assert storage.rclone_bin() == "rclone"

    def test_availability_follows_configured_binary(self, monkeypatch):
        monkeypatch.setattr(shutil, "which", lambda name: name if name == "D:/tools/rclone.exe" else None)
        assert not storage.rclone_available()
        storage.use_rclone("D:/tools/rclone.exe")
        assert storage.rclone_available()

    def test_pull_and_sync_invoke_the_configured_binary(self, monkeypatch):
        seen = []

        def fake(cmd, **kw):
            seen.append(cmd[0])
            return SimpleNamespace(returncode=0, stdout=b"", stderr=b"")

        monkeypatch.setattr(pull.subprocess, "run", fake)
        monkeypatch.setattr(storage.subprocess, "run", fake)
        storage.use_rclone("D:/tools/rclone.exe")
        pull._lsf_dirs("s3:b", [])
        storage._run_rclone(["version"])
        assert seen == ["D:/tools/rclone.exe", "D:/tools/rclone.exe"]

    def test_rclone_cmd_loaded_from_config_values(self):
        cfg = Config()
        _load_pull(cfg, lambda key, default="": {"RCLONE_CMD": " D:/tools/rclone.exe "}.get(key, default))
        assert cfg.rclone_cmd == "D:/tools/rclone.exe"




def _tree(tmp_path):
    base = tmp_path / "backups"
    (base / "postgres" / "app").mkdir(parents=True)
    (base / "postgres" / "app" / "a.dump").write_text("x")
    return base






def test_rclone_env_keeps_windows_system_vars_but_no_secrets(monkeypatch):
    monkeypatch.setenv("SystemRoot", "C:/Windows")
    monkeypatch.setenv("windir", "C:/Windows")
    monkeypatch.setenv("PGPASSWORD", "canary-" + "value")
    env = storage.rclone_env()
    assert env["SystemRoot"] == "C:/Windows" and env["windir"] == "C:/Windows"
    assert "PGPASSWORD" not in env


class TestConfiguredRemote:
    def test_remote_keys_load(self):
        values = {"PULL_REMOTE": " akilimo-bkp:data ", "PUSH_REMOTE": "offsite:in"}
        cfg = Config()
        _load_pull(cfg, lambda key, default="": values.get(key, default))
        assert (cfg.pull_remote, cfg.push_remote) == ("akilimo-bkp:data", "offsite:in")

    def test_pull_uses_pull_remote_but_remote_flag_wins(self, monkeypatch, tmp_path):
        seen = []
        patch_rclone(monkeypatch, lambda args, timeout=0: (1, "", "object not found"))  # no manifest on the server
        monkeypatch.setattr(pull, "rclone_available", lambda: True)
        monkeypatch.setattr(pull, "discover_jobs", lambda remote_path, *a, **kw: seen.append(remote_path) or [])
        cfg = Config()
        cfg.base_dir = str(tmp_path)
        cfg.pull_remote = "akilimo-bkp:data"
        with pytest.raises(SystemExit):  # no jobs -> exits, but after resolving the remote
            pull.run_pull(cfg)
        with pytest.raises(SystemExit):
            pull.run_pull(cfg, remote="other:x")
        assert seen == ["akilimo-bkp:data", "other:x"]

    def test_push_uses_push_remote(self, tmp_path, monkeypatch):
        cfg = Config()
        cfg.base_dir = str(_tree(tmp_path))
        cfg.push_remote = "offsite:in"
        calls = []
        monkeypatch.setattr(storage, "rclone_available", lambda: True)
        monkeypatch.setattr(storage, "_upload", lambda base, remote, args, n: calls.append(remote))
        patch_rclone(monkeypatch, lambda args, timeout=0: (0, "", ""))
        run_sync(cfg, interactive=False, delete_local=False)
        assert calls == ["offsite:in"]




class TestPushRemote:
    def test_remote_flag_beats_push_remote(self, tmp_path, monkeypatch):
        cfg = Config()
        cfg.base_dir = str(_tree(tmp_path))
        cfg.push_remote = "offsite:in"
        calls = []
        monkeypatch.setattr(storage, "rclone_available", lambda: True)
        monkeypatch.setattr(storage, "_upload", lambda base, remote, args, n: calls.append(remote))
        patch_rclone(monkeypatch, lambda args, timeout=0: (0, "", ""))
        run_sync(cfg, interactive=False, delete_local=False, remote="s3:bucket/x")
        assert calls == ["s3:bucket/x"]

    def test_push_init_saves_push_remote_only(self, tmp_path, monkeypatch):

        monkeypatch.setattr("fuelrod_backup.storage.rclone_available", lambda: False)
        out = tmp_path / ".backup"
        out.write_text("PULL_REMOTE=src:out\n")

        answers = iter(["offsite:incoming", ""])

        class Q:
            def text(self, msg, **kw):
                class A:
                    def ask(_self):
                        return next(answers)
                return A()

            def confirm(self, msg, **kw):
                class A:
                    def ask(_self):
                        return False
                return A()

        init_prompts._save_remote_target(Q(), out, "PUSH")
        text = out.read_text()
        assert "PUSH_REMOTE=offsite:incoming" in text and "PULL_REMOTE=src:out" in text


class TestPushSpeedFlags:
    def _args(self, provider="s3", **cfg_kw):
        from fuelrod_backup.config import Config
        from fuelrod_backup.storage import _speed_args

        cfg = Config()
        for k, v in cfg_kw.items():
            setattr(cfg, k, v)
        return _speed_args(cfg, provider, cfg_kw.pop("bwlimit", None))

    def test_defaults_keep_the_conservative_cap(self):
        args = self._args()
        assert args[args.index("--bwlimit") + 1] == "2M" and args[args.index("--tpslimit") + 1] == "10"

    def test_zero_means_unlimited(self):
        assert self._args(push_bwlimit="0")[1] == "off"
        assert self._args(push_bwlimit="Off")[1] == "off"
        assert self._args(push_bwlimit="10M")[1] == "10M"

    def test_streams_drive_s3_multipart_concurrency(self):
        args = self._args(push_streams=8)
        assert args[args.index("--multi-thread-streams") + 1] == "8"
        assert args[args.index("--s3-upload-concurrency") + 1] == "8"
        assert "--s3-upload-concurrency" not in self._args(provider="sftp", push_streams=8)

    def test_config_parsing_is_clamped(self, tmp_path, clean_env, no_config_console):
        from fuelrod_backup.config import load_config

        f = tmp_path / ".backup"
        f.write_text(
            "DB_PASSWORD=x\nPUSH_BWLIMIT=0\nPUSH_TRANSFERS=0\nPUSH_STREAMS=abc\nPUSH_TPSLIMIT=0\n", encoding="utf-8",
        )
        cfg = load_config(f)
        assert (cfg.push_bwlimit, cfg.push_transfers, cfg.push_streams, cfg.push_tpslimit) == ("0", 1, 4, 0)


class TestInitPushAsksSpeedSettings:
    def test_push_and_pull_extras_include_the_speed_keys(self):
        from fuelrod_backup import settings as st

        push_keys = {"PUSH_BWLIMIT", "PUSH_TPSLIMIT", "PUSH_TRANSFERS", "PUSH_STREAMS", "PUSH_LATEST"}
        assert push_keys <= set(st.INIT_EXTRAS["push"])
        assert {"PULL_LATEST", "PULL_TRANSFERS", "PULL_STREAMS"} <= set(st.INIT_EXTRAS["pull"])

    def test_init_push_prompts_for_them_and_writes_the_answers(self, tmp_path, monkeypatch):
        from types import SimpleNamespace

        from fuelrod_backup import cli as cli_mod

        class Ask:
            def __init__(self, v):
                self.v = v

            def ask(self):
                return self.v

        asked: list[str] = []

        def text(label, default=""):
            asked.append(label)
            return Ask({"PUSH_BWLIMIT": "0", "PUSH_STREAMS": "8"}.get(label.rsplit("(", 1)[-1].rstrip(")"), default))

        q = SimpleNamespace(
            confirm=lambda *a, **k: Ask(True), text=text, select=lambda *a, **k: Ask(None),
            password=lambda *a, **k: Ask(None), checkbox=lambda *a, **k: Ask([]), Choice=lambda *a, **k: None,
        )
        out = tmp_path / ".backup"
        cli_mod._run_extras(q, out, "push", "Push behaviour")
        text_out = out.read_text(encoding="utf-8")
        assert "PUSH_BWLIMIT=0" in text_out and "PUSH_STREAMS=8" in text_out
        assert any("PUSH_TRANSFERS" in a for a in asked) and any("PUSH_TPSLIMIT" in a for a in asked)
