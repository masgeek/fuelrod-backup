"""`pull` asks which known backup folder to fill, and remembers a new one for restore and purge."""

from __future__ import annotations

from pathlib import Path

import pytest
from typer.testing import CliRunner

from fuelrod_backup import cli
from fuelrod_backup import prompt as q
from fuelrod_backup.commands import transfer
from fuelrod_backup.config import Config


class _Answer:
    def __init__(self, value):
        self.value = value

    def ask(self):
        return self.value


@pytest.fixture
def config_file(tmp_path):
    base, extra = tmp_path / "base", tmp_path / "usb"
    base.mkdir()
    extra.mkdir()
    f = tmp_path / ".backup"
    f.write_text(
        f"DB_TYPE=postgres\nDB_PASSWORD=pw\nBASE_DIR={base}\nRESTORE_DIRS={extra} | s3:bucket/x\n", encoding="utf-8",
    )
    return f


def _cfg(tmp_path, *extra: str) -> Config:
    c = Config()
    c.base_dir = str(tmp_path / "base")
    c.restore_dirs = list(extra)
    return c


class TestDeclinedRemoteDeletion:
    """Answering No to "Delete the pulled files on the server?" only skips the deletion; the pull still runs."""

    def _run(self, monkeypatch, config_file, answer):
        from typer.testing import CliRunner

        import fuelrod_backup.cli as cli_mod

        seen = {}
        monkeypatch.setattr("fuelrod_backup.commands.common._stdin_is_tty", lambda: True)
        monkeypatch.setattr(q, "confirm", lambda *a, **k: _Answer(answer))
        monkeypatch.setattr(transfer, "_choose_pull_dest", lambda cfg: None)  # not the question under test

        def fake_run_pull(cfg, **kw):
            seen.update(kw)
            return 0

        monkeypatch.setattr("fuelrod_backup.pull.run_pull", fake_run_pull)
        result = CliRunner().invoke(cli_mod.app, ["pull", "--delete-remote", "-c", str(config_file)])
        return result, seen

    def test_no_carries_on_without_deleting(self, config_file, monkeypatch):
        result, seen = self._run(monkeypatch, config_file, False)
        assert result.exit_code == 0, result.output
        assert seen["delete_remote"] is False and not seen["yes"]
        assert "Aborted" not in result.output

    def test_yes_deletes(self, config_file, monkeypatch):
        result, seen = self._run(monkeypatch, config_file, True)
        assert result.exit_code == 0, result.output
        assert seen["delete_remote"] is True and seen["yes"] is True

    def test_cancelling_the_question_still_aborts(self, config_file, monkeypatch):
        result, seen = self._run(monkeypatch, config_file, None)
        assert result.exit_code == 4 and not seen


class TestChoosePullDest:
    def test_a_single_root_means_no_question(self, tmp_path, monkeypatch):
        monkeypatch.setattr(q, "select", lambda *a, **k: pytest.fail("must not ask"))
        assert transfer._choose_pull_dest(_cfg(tmp_path)) is None

    def test_remote_roots_are_never_offered(self, tmp_path, monkeypatch):
        monkeypatch.setattr(q, "select", lambda *a, **k: pytest.fail("must not ask"))
        assert transfer._choose_pull_dest(_cfg(tmp_path, "s3:bucket/x")) is None

    def test_picking_another_known_folder(self, tmp_path, monkeypatch):
        usb = str(tmp_path / "usb")
        seen = {}

        def select(message, choices, default=None):
            seen["titles"] = [c.title for c in choices]
            return _Answer(usb)

        monkeypatch.setattr(q, "select", select)
        got = transfer._choose_pull_dest(_cfg(tmp_path, usb, "s3:bucket/x"))
        assert got == Path(usb)
        assert "(BASE_DIR)" in seen["titles"][0] and seen["titles"][-1] == "Another folder…"
        assert not any("s3:" in t for t in seen["titles"])

    def test_the_default_root_keeps_dest_unset(self, tmp_path, monkeypatch):
        cfg = _cfg(tmp_path, str(tmp_path / "usb"))
        monkeypatch.setattr(q, "select", lambda *a, **k: _Answer(cfg.base_dir))
        assert transfer._choose_pull_dest(cfg) is None

    def test_another_folder_asks_for_a_path(self, tmp_path, monkeypatch):
        monkeypatch.setattr(q, "select", lambda *a, **k: _Answer("Another folder…"))
        monkeypatch.setattr(q, "text", lambda *a, **k: _Answer(f'"{tmp_path / "elsewhere"}"'))
        assert transfer._choose_pull_dest(_cfg(tmp_path, str(tmp_path / "usb"))) == tmp_path / "elsewhere"

    def test_cancelling_aborts(self, tmp_path, monkeypatch):
        import typer

        monkeypatch.setattr(q, "select", lambda *a, **k: _Answer(""))
        with pytest.raises(typer.Exit) as exc:
            transfer._choose_pull_dest(_cfg(tmp_path, str(tmp_path / "usb")))
        assert exc.value.exit_code == 4


class TestRememberPullDest:
    def test_a_new_folder_is_added_to_restore_dirs(self, tmp_path, config_file, monkeypatch):
        from fuelrod_backup.config import load_config

        monkeypatch.setattr(q, "confirm", lambda *a, **k: _Answer(True))
        new = tmp_path / "newdisk"
        new.mkdir()
        transfer._remember_pull_dest(load_config(config_file), new, config_file)

        cfg = load_config(config_file)
        assert str(new.resolve()) in cfg.restore_dirs and str(tmp_path / "usb") in cfg.restore_dirs
        assert "DB_PASSWORD=pw" in config_file.read_text(encoding="utf-8")

    def test_declining_changes_nothing(self, tmp_path, config_file, monkeypatch):
        from fuelrod_backup.config import load_config

        monkeypatch.setattr(q, "confirm", lambda *a, **k: _Answer(False))
        before = config_file.read_text(encoding="utf-8")
        transfer._remember_pull_dest(load_config(config_file), tmp_path / "newdisk", config_file)
        assert config_file.read_text(encoding="utf-8") == before

    def test_a_known_folder_is_not_asked_about(self, tmp_path, config_file, monkeypatch):
        from fuelrod_backup.config import load_config

        monkeypatch.setattr(q, "confirm", lambda *a, **k: pytest.fail("must not ask"))
        transfer._remember_pull_dest(load_config(config_file), tmp_path / "usb", config_file)
        transfer._remember_pull_dest(load_config(config_file), tmp_path / "base", config_file)


class TestPullCommand:
    def _run(self, config_file, monkeypatch, args, answer=None, tty=True):
        seen = {}
        monkeypatch.setattr("fuelrod_backup.pull.run_pull", lambda cfg, **kw: seen.setdefault("dest", kw["dest"]) and 0)
        monkeypatch.setattr("fuelrod_backup.commands.common._stdin_is_tty", lambda: tty)
        monkeypatch.setattr(q, "select", lambda *a, **k: _Answer(answer) if answer else pytest.fail("asked"))
        monkeypatch.setattr(q, "confirm", lambda *a, **k: _Answer(False))
        result = CliRunner().invoke(cli.app, ["pull", "--remote", "s3:b/x", "--config", str(config_file), *args])
        return result, seen

    def test_the_chosen_folder_is_the_destination(self, tmp_path, config_file, monkeypatch):
        usb = str(tmp_path / "usb")
        result, seen = self._run(config_file, monkeypatch, [], answer=usb)
        assert result.exit_code == 0, result.output
        assert seen["dest"] == Path(usb)

    def test_dest_given_skips_the_question(self, tmp_path, config_file, monkeypatch):
        result, seen = self._run(config_file, monkeypatch, ["--dest", str(tmp_path / "x")])
        assert result.exit_code == 0, result.output
        assert seen["dest"] == tmp_path / "x"

    def test_no_terminal_and_dry_run_never_ask(self, tmp_path, config_file, monkeypatch):
        result, seen = self._run(config_file, monkeypatch, [], tty=False)
        assert result.exit_code == 0 and seen.get("dest") is None
        result, seen = self._run(config_file, monkeypatch, ["--dry-run"])
        assert result.exit_code == 0 and seen.get("dest") is None
