"""PUSH_MAX_TRANSFER and the Drive upload-limit flag: a push stops cleanly instead of flooding a provider."""

from __future__ import annotations

import json
import os

import pytest

from fuelrod_backup import pushed, storage
from fuelrod_backup.config import Config
from fuelrod_backup.storage import (
    UploadStopped,
    _build_transfer_args,
    _limit_args,
    _upload_error,
    _upload_files,
)
from tests.conftest import patch_rclone


def _args(provider="gdrive", **cfg_kw):
    cfg = Config()
    max_transfer = cfg_kw.pop("max_transfer", None)
    for k, v in cfg_kw.items():
        setattr(cfg, k, v)
    return _build_transfer_args(
        cfg, provider, patterns=["*"], schemas=[], use_list=False, force=False,
        bwlimit=None, transfers=None, checkers=None, max_transfer=max_transfer,
    )


class TestLimitFlags:
    def test_drive_upload_limit_is_always_fatal_and_no_cap_by_default(self):
        args = _args()
        assert "--drive-stop-on-upload-limit" in args
        assert "--max-transfer" not in args

    def test_cap_becomes_bytes_with_cautious_cutoff(self):
        args = _args(push_max_transfer="20G")
        assert args[args.index("--max-transfer") + 1] == str(20 * 1024 ** 3)
        assert args[args.index("--cutoff-mode") + 1] == "cautious"

    def test_option_overrides_the_setting_and_zero_turns_the_cap_off(self):
        args = _args(push_max_transfer="20G", max_transfer="1G")
        assert args[args.index("--max-transfer") + 1] == str(1024 ** 3)
        assert "--max-transfer" not in _args(push_max_transfer="20G", max_transfer="0")

    def test_local_destinations_get_no_limits(self):
        args = _args(provider="local", push_max_transfer="20G")
        assert "--max-transfer" not in args and "--drive-stop-on-upload-limit" not in args

    def test_a_bad_cap_is_refused(self):
        with pytest.raises(SystemExit):
            _limit_args(Config(), "lots")

    def test_setting_is_read_from_the_config(self, tmp_path, clean_env):
        from fuelrod_backup.config import load_config

        f = tmp_path / ".backup"
        f.write_text("DB_PASSWORD=x\nPUSH_MAX_TRANSFER=5G\n", encoding="utf-8")
        assert load_config(f).push_max_transfer == "5G"
        f.write_text("DB_PASSWORD=x\nPUSH_MAX_TRANSFER=off\n", encoding="utf-8")
        assert load_config(f).push_max_transfer == ""


class TestExitCodes:
    def test_cap_and_fatal_are_told_apart_from_plain_failures(self):
        assert _upload_error(8, b"max transfer limit reached").capped is True
        fatal = _upload_error(7, b"Fatal error: upload limit")
        assert isinstance(fatal, UploadStopped) and fatal.capped is False
        assert not isinstance(_upload_error(1, b"boom"), UploadStopped)


def _files(tmp_path, n=3):
    out = []
    for i in range(n):
        f = tmp_path / "postgres" / "app" / f"app_{i}.dump"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"x" * (10 + i))
        os.utime(f, (1000 + i, 1000 + i))
        out.append(f)
    return out


class TestPartialUpload:
    def _run(self, monkeypatch, tmp_path, *, capped, remote):
        files = _files(tmp_path)

        def stop(*_a, **_k):
            raise UploadStopped("limit", capped=capped)

        monkeypatch.setattr(storage, "_upload", stop)
        monkeypatch.setattr(storage, "upload_states", lambda *a, **k: None, raising=False)
        patch_rclone(monkeypatch, lambda args, **kw: (0, json.dumps(remote), ""))
        _upload_files(Config(), "gdrive", tmp_path, "gdrive:bk", [], files, False)
        return files

    def test_a_reached_cap_keeps_only_what_arrived_and_does_not_fail(self, monkeypatch, tmp_path):
        remote = [{"Path": "postgres/app/app_0.dump", "Size": 10}, {"Path": "postgres/app/app_1.dump", "Size": 11}]
        files = self._run(monkeypatch, tmp_path, capped=True, remote=remote)
        sizes = [(f"postgres/app/{f.name}", f.stat().st_size) for f in files]
        assert pushed.unpushed(tmp_path, sizes) == ["postgres/app/app_2.dump"]

    def test_a_size_mismatch_is_not_counted_as_uploaded(self, monkeypatch, tmp_path):
        remote = [{"Path": "postgres/app/app_0.dump", "Size": 1}]
        files = self._run(monkeypatch, tmp_path, capped=True, remote=remote)
        sizes = [(f"postgres/app/{f.name}", f.stat().st_size) for f in files]
        assert len(pushed.unpushed(tmp_path, sizes)) == 3

    def test_a_provider_limit_fails_the_push_but_still_records_what_arrived(self, monkeypatch, tmp_path):
        remote = [{"Path": "postgres/app/app_0.dump", "Size": 10}]
        with pytest.raises(SystemExit) as exc:
            self._run(monkeypatch, tmp_path, capped=False, remote=remote)
        assert exc.value.code == 1
        assert pushed.is_pushed(tmp_path, "postgres/app/app_0.dump", 10, "gdrive:bk")
