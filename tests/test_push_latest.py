"""Tests for uploading only the newest N backups per database (push --latest)."""

from __future__ import annotations

import os
import time
from pathlib import Path

from fuelrod_backup import storage
from fuelrod_backup.commands import transfer
from fuelrod_backup.config import Config, _load_pull
from fuelrod_backup.storage import run_sync, select_latest
from tests.conftest import patch_rclone


def _make(db_dir: Path, name: str, age_days: float) -> Path:
    db_dir.mkdir(parents=True, exist_ok=True)
    f = db_dir / name
    f.write_text("x")
    ts = time.time() - age_days * 86400
    os.utime(f, (ts, ts))
    return f


def _names(files):
    return sorted(f.name for f in files)


class TestSelectLatest:
    def test_keeps_newest_n_per_database(self, tmp_path):
        app = tmp_path / "postgres" / "app"
        bill = tmp_path / "postgres" / "billing"
        files = [_make(app, f"app_{i}.dump", age_days=i) for i in range(1, 6)]
        files += [_make(bill, f"billing_{i}.dump", age_days=i) for i in range(1, 3)]
        kept = select_latest(files, 3)
        assert _names(kept) == ["app_1.dump", "app_2.dump", "app_3.dump", "billing_1.dump", "billing_2.dump"]

    def test_manifest_travels_with_its_backup_and_others_are_skipped(self, tmp_path):
        db = tmp_path / "postgres" / "app"
        files = [
            _make(db, "app_20260101_000000.dump", 3),
            _make(db, "app_20260102_000000.dump", 2),
            _make(db, "app_20260103_000000.dump", 1),
            _make(db, "manifest_20260101_000000.txt", 3),
            _make(db, "manifest_20260103_000000.txt", 1),
            _make(db, ".incremental_state.json", 1),
        ]
        kept = select_latest(files, 2)
        assert _names(kept) == [
            "app_20260102_000000.dump", "app_20260103_000000.dump", "manifest_20260103_000000.txt",
        ]

    def test_selected_increment_pulls_in_its_full_base(self, tmp_path):
        db = tmp_path / "postgres" / "app"
        files = [
            _make(db, "app_full_old.dump", 10),
            _make(db, "app_full_base.dump", 5),
            _make(db, "app_a_inc.dump", 3),
            _make(db, "app_b_inc.dump", 2),
            _make(db, "app_c_inc.dump", 1),
        ]
        kept = select_latest(files, 2)
        # The whole chain comes along: every increment since the base is needed to restore, not just the newest two.
        assert _names(kept) == ["app_a_inc.dump", "app_b_inc.dump", "app_c_inc.dump", "app_full_base.dump"]

    def test_newest_full_backup_needs_no_chain(self, tmp_path):
        db = tmp_path / "postgres" / "app"
        files = [
            _make(db, "app_full_old.dump", 10),
            _make(db, "app_a_inc.dump", 8),
            _make(db, "app_full_new.dump", 2),
        ]
        assert _names(select_latest(files, 1)) == ["app_full_new.dump"]

    def test_chain_stops_at_its_own_base(self, tmp_path):
        db = tmp_path / "postgres" / "app"
        files = [
            _make(db, "app_full_1.dump", 10),
            _make(db, "app_x_inc.dump", 9),
            _make(db, "app_full_2.dump", 6),
            _make(db, "app_y_inc.dump", 4),
            _make(db, "app_z_inc.dump", 2),
        ]
        assert _names(select_latest(files, 1)) == ["app_full_2.dump", "app_y_inc.dump", "app_z_inc.dump"]

    def test_encrypted_and_compressed_artifacts_count(self, tmp_path):
        db = tmp_path / "mariadb" / "shop"
        files = [_make(db, f"shop_{i}.sql.gz.age", i) for i in range(1, 5)]
        assert len(select_latest(files, 3)) == 3

    def test_zero_keeps_everything(self, tmp_path):
        db = tmp_path / "postgres" / "app"
        files = [_make(db, f"app_{i}.dump", i) for i in range(1, 6)]
        assert select_latest(files, 0) == files


class TestN8nArchives:
    """n8n volume snapshots (.tar.gz in n8n/<service>/<date>/) used to vanish from every 'newest N' push."""

    def test_snapshots_are_kept_and_counted_per_service_not_per_day(self, tmp_path):
        svc = tmp_path / "n8n" / "n8n"
        files = [
            _make(svc / "2026-12-13", "n8n_hot_backup_20261213_020000.tar.gz", 3),
            _make(svc / "2026-12-14", "n8n_hot_backup_20261214_020000.tar.gz", 2),
            _make(svc / "2026-12-15", "n8n_hot_backup_20261215_020000.tar.gz", 1),
        ]
        assert _names(select_latest(files, 1)) == ["n8n_hot_backup_20261215_020000.tar.gz"]
        assert len(select_latest(files, 2)) == 2

    def test_each_service_keeps_its_own_newest(self, tmp_path):
        files = [
            _make(tmp_path / "n8n" / "n8n" / "2026-12-15", "n8n_hot_backup_20261215_020000.tar.gz", 1),
            _make(tmp_path / "n8n" / "redis" / "2026-12-15", "redis_hot_backup_20261215_020000.tar.gz", 1),
        ]
        assert _names(select_latest(files, 1)) == [f.name for f in sorted(files, key=lambda f: f.name)]


    def test_remote_listings_are_grouped_the_same_way(self):
        from fuelrod_backup.quota import RemoteFile

        remote = [
            RemoteFile(f"n8n/n8n/2026-12-{d}/n8n_hot_backup_202612{d}_020000.tar.gz", 1, float(d)) for d in (13, 14, 15)
        ]
        assert [f.path for f in select_latest(remote, 1)] == [remote[-1].path]


class TestPushLatestUpload:
    def _setup(self, tmp_path, monkeypatch, **cfg_kw):
        base = tmp_path / "backups"
        for i in range(1, 6):
            _make(base / "postgres" / "app", f"app_{i}.dump", i)
        cfg = Config()
        cfg.base_dir = str(base)
        for key, value in cfg_kw.items():
            setattr(cfg, key, value)
        seen = {}

        def fake_upload(base_dir, remote, args, count):
            seen["args"] = list(args)
            seen["count"] = count
            seen["listed"] = None
            if "--files-from" in args:
                seen["listed"] = Path(args[args.index("--files-from") + 1]).read_text().split()

        monkeypatch.setattr(storage, "rclone_available", lambda: True)
        monkeypatch.setattr(storage, "_upload", fake_upload)
        patch_rclone(monkeypatch, lambda args, timeout=0: (0, "", ""))
        return cfg, seen

    def test_default_uploads_only_the_most_recent_backup(self, tmp_path, monkeypatch):
        cfg, seen = self._setup(tmp_path, monkeypatch)
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        assert seen["count"] == 1
        assert seen["listed"] == ["postgres/app/app_1.dump"]
        assert "--include" not in seen["args"]

    def test_latest_flag_overrides_config_and_zero_means_all(self, tmp_path, monkeypatch):
        cfg, seen = self._setup(tmp_path, monkeypatch)
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False, latest=2)
        assert seen["count"] == 2
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False, latest=0, force=True)
        assert seen["count"] == 5 and seen["listed"] is None and "--include" in seen["args"]
        assert "--ignore-existing" not in seen["args"], "--force sends everything again"

    def test_only_uploaded_files_are_deleted_locally(self, tmp_path, monkeypatch):
        cfg, _seen = self._setup(tmp_path, monkeypatch)
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=True)
        left = sorted(p.name for p in (tmp_path / "backups" / "postgres" / "app").iterdir())
        assert left == ["app_2.dump", "app_3.dump", "app_4.dump", "app_5.dump"]

    def test_temp_file_list_is_cleaned_up(self, tmp_path, monkeypatch):
        cfg, seen = self._setup(tmp_path, monkeypatch)
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        listing = Path(seen["args"][seen["args"].index("--files-from") + 1])
        assert not listing.exists()

    def test_config_value_is_loaded(self):
        cfg = Config()
        _load_pull(cfg, lambda key, default="": {"PUSH_LATEST": "5"}.get(key, default))
        assert cfg.push_latest == 5
        _load_pull(cfg, lambda key, default="": {"PUSH_LATEST": "junk"}.get(key, default))
        assert cfg.push_latest == 1


class TestDeleteLocalDefault:
    def test_config_value_is_loaded(self):
        cfg = Config()
        _load_pull(cfg, lambda key, default="": {"PUSH_DELETE_LOCAL": "false"}.get(key, default))
        assert cfg.push_delete_local is False
        _load_pull(cfg, lambda key, default="": {}.get(key, default))
        assert cfg.push_delete_local is True

    def test_keep_local_flag_and_config_decide(self, tmp_path, monkeypatch):

        seen = {}
        monkeypatch.setattr("fuelrod_backup.storage.run_sync", lambda cfg, **kw: seen.update(kw) or 0)
        cfg = Config()
        monkeypatch.setattr("fuelrod_backup.commands.transfer.load_config", lambda *a, **k: cfg)

        def run(keep):
            seen.clear()
            transfer.sync_cmd(
                remote=[], dry_run=False, days=None, include=[], keep_local=keep, list_remotes=False,
                no_interactive=True, transfers=None, checkers=None, since=None, until=None, schema=[],
                latest=None, quota=None, rclone=None, as_json=False, config_file=None,
            )
            return seen["delete_local"]

        assert run(None) is True            # config default
        cfg.push_delete_local = False
        assert run(None) is False           # config says keep
        assert run(False) is True           # --delete-local wins
        assert run(True) is False           # --keep-local wins


class TestNoReupload:
    def test_a_second_push_sends_nothing_and_a_new_file_sends_only_itself(self, tmp_path, monkeypatch):
        cfg, seen = TestPushLatestUpload()._setup(tmp_path, monkeypatch)
        cfg.push_latest = 0
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        assert seen["count"] == 5
        seen["count"] = 0
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        assert seen["count"] == 0, "everything is already in the ledger, so rclone is not even started"
        folder = tmp_path / "backups" / "postgres" / "app"
        (folder / "app_6.dump").write_bytes(b"x" * 10)
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        assert seen["count"] == 1
        assert "--files-from" in seen["args"] and "--include" not in seen["args"]

    def test_force_and_the_setting_turn_it_off(self, tmp_path, monkeypatch):
        cfg, seen = TestPushLatestUpload()._setup(tmp_path, monkeypatch)
        cfg.push_latest = 0
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False, force=True)
        assert seen["count"] == 5 and "--ignore-existing" not in seen["args"]
        cfg.push_skip_uploaded = False
        cfg.push_skip_existing = False
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        assert seen["count"] == 5 and "--ignore-existing" not in seen["args"]

    def test_existing_names_are_ignored_by_rclone_by_default(self, tmp_path, monkeypatch):
        cfg, seen = TestPushLatestUpload()._setup(tmp_path, monkeypatch)
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        assert "--ignore-existing" in seen["args"]

    def test_a_changed_size_is_uploaded_again(self, tmp_path, monkeypatch):
        cfg, seen = TestPushLatestUpload()._setup(tmp_path, monkeypatch)
        cfg.push_latest = 0
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        seen["count"] = 0
        victim = tmp_path / "backups" / "postgres" / "app" / "app_3.dump"
        victim.write_bytes(victim.read_bytes() + b"more")
        run_sync(cfg, interactive=False, remote="s3:b/x", delete_local=False)
        assert seen["count"] == 1
