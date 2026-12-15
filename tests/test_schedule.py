"""Tests for scheduling backup / pull / push jobs."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from fuelrod_backup import schedule as sched


class TestBuildCommand:
    def test_each_job_runs_its_own_command_non_interactively(self):
        cmds = {job: sched.build_command(job, None, None) for job in sched.JOBS}
        assert cmds["backup"][1:3] == ["backup", "--no-interactive"]
        assert cmds["pull"][1] == "pull" and cmds["push"][1:3] == ["push", "--no-interactive"]
        assert cmds["quota"][1] == "quota" and cmds["verify"][1:3] == ["verify", "--latest"]
        assert all("--json" in c for c in cmds.values())

    def test_db_type_only_goes_to_jobs_that_accept_it(self):
        assert "--db-type" in sched.build_command("backup", "mariadb", None)
        assert "--db-type" not in sched.build_command("pull", "mariadb", None)
        assert "--db-type" not in sched.build_command("push", "mariadb", None)

    def test_config_and_extra_arguments(self):
        cmd = sched.build_command("push", None, "C:/cfg/.backup", ["--latest 5", "--keep-local"])
        assert cmd[-5:] == ["--config", "C:/cfg/.backup", "--latest", "5", "--keep-local"]

    def test_quoted_extra_arguments_stay_together(self):
        cmd = sched.build_command("pull", None, None, ["-x '*_inc.*'"])
        assert cmd[-2:] == ["-x", "*_inc.*"]

    def test_unknown_job(self):
        with pytest.raises(ValueError, match="unknown job"):
            sched.build_command("nope", None, None)


class TestRender:
    CMD = ["/usr/bin/fuelrod-backup", "pull", "--json"]

    def test_cron_line_is_tagged_with_the_job(self):
        text, argv = sched.render("pull", "30 3 * * *", self.CMD, "pull.log", windows=False)
        assert argv is None
        assert text == "30 3 * * * /usr/bin/fuelrod-backup pull --json >> pull.log 2>&1 # fuelrod-backup:pull"

    @pytest.mark.parametrize("bad", ["not a cron", "* * *", "a b c d e"])
    def test_invalid_cron(self, bad):
        with pytest.raises(ValueError):
            sched.render("pull", bad, self.CMD, "x.log", windows=False)

    @staticmethod
    def _flags(cron):
        return sched.render("push", cron, TestRender.CMD, "p.log", windows=True)[1]

    def test_windows_daily(self):
        argv = self._flags("0 4 * * *")
        assert argv[argv.index("/SC"):argv.index("/SC") + 4] == ["/SC", "DAILY", "/ST", "04:00"]

    def test_windows_hourly(self):
        argv = self._flags("15 */6 * * *")
        assert argv[argv.index("/SC"):argv.index("/SC") + 6] == ["/SC", "HOURLY", "/MO", "6", "/ST", "00:15"]

    def test_windows_weekly(self):
        argv = self._flags("30 3 * * 1,5")
        assert argv[argv.index("/SC"):argv.index("/SC") + 6] == ["/SC", "WEEKLY", "/D", "MON,FRI", "/ST", "03:30"]

    def test_windows_task_names_per_job(self):
        pull = sched.render("pull", "0 4 * * *", self.CMD, "p.log", windows=True)[1]
        backup = sched.render("backup", "0 4 * * *", self.CMD, "p.log", windows=True)[1]
        assert pull[pull.index("/TN") + 1] == "fuelrod-backup-pull"
        assert backup[backup.index("/TN") + 1] == "fuelrod-backup"

    def test_windows_falls_back_with_a_note_for_unsupported_schedules(self):
        text, argv = sched.render("pull", "0 2,14 * * *", self.CMD, "p.log", windows=True)
        assert "defaulted" in text
        assert argv[argv.index("/SC"):argv.index("/SC") + 4] == ["/SC", "DAILY", "/ST", "02:00"]

    def test_windows_log_path_with_spaces_is_quoted(self):
        text, argv = sched.render("pull", "0 4 * * *", self.CMD, "C:/My Logs/pull.log", windows=True)
        assert 'C:/My Logs/pull.log' in argv[argv.index("/TR") + 1]
        assert '"C:/My Logs/pull.log"' in argv[argv.index("/TR") + 1]

    def test_default_log_is_absolute_and_per_job(self):
        from pathlib import Path

        a, b = sched.default_log("pull"), sched.default_log("push")
        assert Path(a).is_absolute() and a != b and a.endswith("fuelrod-backup-pull.log")


class FakeCrontab:
    def __init__(self, lines=()):
        self.lines = list(lines)

    def __call__(self, cmd, **kw):
        if cmd[:2] == ["crontab", "-l"]:
            return SimpleNamespace(returncode=0, stdout="\n".join(self.lines) + ("\n" if self.lines else ""))
        if cmd[:2] == ["crontab", "-"]:
            self.lines = kw["input"].splitlines()
            return SimpleNamespace(returncode=0, stdout="")
        raise AssertionError(cmd)


@pytest.fixture
def crontab(monkeypatch):
    fake = FakeCrontab(["MAILTO=me@example.com", "5 1 * * * /usr/bin/other-job"])
    monkeypatch.setattr(sched.subprocess, "run", fake)
    return fake


def _line(job, cron="0 1 * * *"):
    return sched.render(job, cron, ["/x/fuelrod-backup", job], f"{job}.log", windows=False)[0]


class TestCron:
    def test_jobs_are_installed_side_by_side_and_other_entries_are_kept(self, crontab):
        for job in ("backup", "pull", "push"):
            sched.install_cron(job, _line(job))
        assert "MAILTO=me@example.com" in crontab.lines and "5 1 * * * /usr/bin/other-job" in crontab.lines
        assert [j.job for j in sched.list_cron()] == ["backup", "pull", "push"]

    def test_reinstalling_a_job_replaces_only_that_job(self, crontab):
        sched.install_cron("pull", _line("pull", "0 1 * * *"))
        sched.install_cron("push", _line("push"))
        sched.install_cron("pull", _line("pull", "30 3 * * *"))
        pulls = [ln for ln in crontab.lines if "# fuelrod-backup:pull" in ln]
        assert len(pulls) == 1 and pulls[0].startswith("30 3 * * *")
        assert any("# fuelrod-backup:push" in ln for ln in crontab.lines)

    def test_the_entry_written_by_the_old_version_counts_as_the_backup_job(self, crontab):
        crontab.lines.append("0 2 * * * /x/fuelrod-backup backup --json >> b.log 2>&1 # fuelrod-backup")
        assert [(j.job, j.when) for j in sched.list_cron()] == [("backup", "0 2 * * *")]
        sched.install_cron("backup", _line("backup"))
        ours = [ln for ln in crontab.lines if "fuelrod-backup" in ln]
        assert len(ours) == 1

    def test_remove_one_job(self, crontab):
        sched.install_cron("pull", _line("pull"))
        sched.install_cron("push", _line("push"))
        assert sched.remove_cron("pull") == 1
        assert [j.job for j in sched.list_cron()] == ["push"]
        assert sched.remove_cron("pull") == 0

    def test_list_reports_when_and_what(self, crontab):
        sched.install_cron("pull", _line("pull", "30 3 * * *"))
        (job,) = sched.list_cron()
        assert job.when == "30 3 * * *" and "pull" in job.command


class TestWindowsTasks:
    CSV = "".join(
        f'"{name}","{when}","Ready"' + chr(10)
        for name, when in [
            (chr(92) + "fuelrod-backup", "25/11/2026 02:00:00"),
            (chr(92) + "fuelrod-backup-pull", "25/11/2026 03:30:00"),
            (chr(92) + "Other task", "1/1/2027 00:00:00"),
        ]
    )

    def test_list_finds_only_our_tasks(self, monkeypatch):
        monkeypatch.setattr(sched.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=0, stdout=self.CSV))
        assert [j.job for j in sched.list_tasks()] == ["backup", "pull"]

    def test_delete_reports_success_and_failure(self, monkeypatch):
        seen = []
        monkeypatch.setattr(
            sched.subprocess, "run", lambda cmd, **k: seen.append(cmd) or SimpleNamespace(returncode=0, stdout=""),
        )
        assert sched.delete_task("pull") is True and seen[0][3] == "fuelrod-backup-pull"
        monkeypatch.setattr(sched.subprocess, "run", lambda cmd, **k: SimpleNamespace(returncode=1, stdout=""))
        assert sched.delete_task("pull") is False


class TestShortCommandName:
    def test_the_scheduled_command_uses_fr_bkp(self, monkeypatch):
        monkeypatch.setattr(sched.shutil, "which", lambda name: "/usr/local/bin/" + name if name == "fr-bkp" else None)
        assert sched.build_command("pull", None, None)[0] == "/usr/local/bin/fr-bkp"

    def test_falls_back_to_the_bare_short_name(self, monkeypatch):
        monkeypatch.setattr(sched.shutil, "which", lambda name: None)
        assert sched.build_command("push", None, None)[0] == "fr-bkp"


class TestPerEngineCommands:
    def test_each_job_selects_the_engine_with_its_own_flag(self):
        assert sched.build_command("backup", None, None, engine="mariadb")[-2:] == ["--db-type", "mariadb"]
        assert sched.build_command("doctor", None, None, engine="mssql")[-2:] == ["--db-type", "mssql"]
        pull = sched.build_command("pull", None, None, engine="postgres")
        assert pull[-2:] == ["--engine", "postgres"]
        verify = sched.build_command("verify", None, None, engine="postgres")
        assert verify[-2:] == ["--engine", "postgres"]

    def test_push_and_quota_have_no_engine_form(self):
        for job in ("push", "quota"):
            assert not sched.per_engine(job)
            cmd = sched.build_command(job, None, None, engine="postgres")
            assert "postgres" not in cmd and "--engine" not in cmd and "--db-type" not in cmd

    def test_engine_goes_before_config_and_extra_arguments(self):
        cmd = sched.build_command("backup", None, "C:/cfg/.backup", ["--keep-days 3"], engine="postgres")
        assert cmd[-6:] == ["--db-type", "postgres", "--config", "C:/cfg/.backup", "--keep-days", "3"]

    def test_default_start_times_are_staggered_per_engine(self):
        assert [sched.default_cron("backup", i) for i in range(3)] == ["0 2 * * *", "10 2 * * *", "20 2 * * *"]
        assert sched.default_cron("pull", 2) == "50 3 * * *"
        assert sched.default_cron("backup", 11) == "50 3 * * *"  # carries into the next hour
        assert sched.default_cron("doctor", 1) == "10 6 * * 1"  # weekday kept
        assert sched.default_cron("push", 0) == "0 4 * * *"

    def test_log_files_are_per_engine(self):
        assert sched.default_log("backup", "postgres").endswith("fuelrod-backup-backup-postgres.log")
        assert sched.default_log("backup") != sched.default_log("backup", "postgres")
        assert sched.engine_log("/var/log/fr.log", "mariadb") == "/var/log/fr-mariadb.log"
        assert sched.engine_log("/var/log/frlog", "mssql") == "/var/log/frlog-mssql"

    def test_entries_are_tagged_and_named_per_engine(self):
        cmd = ["fr-bkp", "backup"]
        line, _ = sched.render("backup", "0 2 * * *", cmd, "b.log", engine="postgres", windows=False)
        assert line.endswith("# fuelrod-backup:backup:postgres")
        argv = sched.render("backup", "0 2 * * *", cmd, "b.log", engine="postgres", windows=True)[1]
        assert argv[argv.index("/TN") + 1] == "fuelrod-backup-backup-postgres"
        argv = sched.render("backup", "0 2 * * *", cmd, "b.log", windows=True)[1]
        assert argv[argv.index("/TN") + 1] == "fuelrod-backup"  # the combined entry keeps its original name


class TestPerEngineCron:
    def _line(self, job, engine, cron="0 2 * * *"):
        return sched.render(job, cron, ["fr-bkp", job], f"{job}.log", engine=engine, windows=False)[0]

    def test_engines_are_installed_side_by_side_and_replaced_independently(self, crontab):
        for i, engine in enumerate(("postgres", "mariadb")):
            sched.install_cron("backup", self._line("backup", engine, f"{i * 10} 2 * * *"), engine)
        sched.install_cron("backup", self._line("backup", "mariadb", "45 2 * * *"), "mariadb")
        jobs = {(j.job, j.engine): j.when for j in sched.list_cron()}
        assert jobs == {("backup", "postgres"): "0 2 * * *", ("backup", "mariadb"): "45 2 * * *"}

    def test_the_combined_entry_is_not_confused_with_an_engine_entry(self, crontab):
        sched.install_cron("backup", self._line("backup", None))
        sched.install_cron("backup", self._line("backup", "postgres"), "postgres")
        assert len(sched.list_cron()) == 2
        sched.install_cron("backup", self._line("backup", None, "30 1 * * *"))  # replaces only the combined one
        assert {(j.engine, j.when) for j in sched.list_cron()} == {("", "30 1 * * *"), ("postgres", "0 2 * * *")}

    def test_removing_one_engine_leaves_the_others(self, crontab):
        for engine in ("postgres", "mariadb"):
            sched.install_cron("backup", self._line("backup", engine), engine)
        assert sched.remove_cron("backup", "postgres") == 1
        assert [j.engine for j in sched.list_cron()] == ["mariadb"]

    def test_removing_a_job_everywhere_takes_the_combined_and_every_engine_entry(self, crontab):
        sched.install_cron("backup", self._line("backup", None))
        for engine in ("postgres", "mariadb"):
            sched.install_cron("backup", self._line("backup", engine), engine)
        sched.install_cron("push", self._line("push", None))
        assert sched.remove_cron("backup", every_engine=True) == 3
        assert [j.job for j in sched.list_cron()] == ["push"]

    def test_windows_tasks_report_job_and_engine(self, monkeypatch):
        names = [
            "fuelrod-backup", "fuelrod-backup-backup-postgres", "fuelrod-backup-pull-mariadb", "fuelrod-backup-push",
        ]
        csv = "".join('"' + chr(92) + n + '","26/11/2026 02:00:00","Ready"' + chr(10) for n in names)
        monkeypatch.setattr(sched.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=0, stdout=csv))
        assert [(j.job, j.engine) for j in sched.list_tasks()] == [
            ("backup", ""), ("backup", "postgres"), ("pull", "mariadb"), ("push", ""),
        ]


class TestScheduleCommand:
    """The CLI generates one entry per configured engine and replaces an old combined entry."""

    @pytest.fixture
    def cli(self, monkeypatch, crontab):
        import fuelrod_backup.cli as cli_mod

        original = sched.render
        monkeypatch.setattr(sched, "render", lambda *a, **kw: original(*a, **{**kw, "windows": False}))
        monkeypatch.setattr(sched, "default_log", lambda job, engine=None: f"/logs/{job}-{engine or 'all'}.log")
        monkeypatch.setattr(sched, "executable", lambda: "fr-bkp")
        monkeypatch.setattr(cli_mod.Path, "mkdir", lambda *a, **k: None)
        remove = sched.remove_job
        monkeypatch.setattr(
            sched, "remove_job", lambda job, engine=None, **kw: remove(job, engine, windows=False, **kw),
        )
        monkeypatch.setattr(sched, "list_jobs", lambda **kw: sched.list_cron())

        def configs(engines):
            monkeypatch.setattr(
                "fuelrod_backup.commands.schedule.load_all_configs",
                lambda config_file=None: [SimpleNamespace(db_type=SimpleNamespace(value=e)) for e in engines],
            )

        return SimpleNamespace(mod=cli_mod, configs=configs)

    def _run(self, cli, **kw):
        defaults = dict(job="backup", cron=None, log_file=None, extra=[], apply=True, list_jobs=False,
                        remove=False, db_type=None, config_file=None)
        cli.mod.schedule_cmd(**{**defaults, **kw})

    def test_one_entry_per_configured_engine_with_staggered_times_and_fr_bkp(self, cli, crontab):
        cli.configs(["postgres", "mariadb", "mssql"])
        self._run(cli)
        entries = {(j.engine): j for j in sched.list_cron()}
        assert set(entries) == {"postgres", "mariadb", "mssql"}
        assert [entries[e].when for e in ("postgres", "mariadb", "mssql")] == ["0 2 * * *", "10 2 * * *", "20 2 * * *"]
        assert all(j.command.startswith("fr-bkp backup --no-interactive --json --db-type") for j in entries.values())

    def test_each_engine_logs_to_its_own_file(self, cli, crontab):
        cli.configs(["postgres", "mariadb"])
        self._run(cli)
        assert any("/logs/backup-postgres.log" in ln for ln in crontab.lines)
        assert any("/logs/backup-mariadb.log" in ln for ln in crontab.lines)

    def test_db_type_limits_it_to_one_engine(self, cli):
        cli.configs(["postgres", "mariadb"])
        self._run(cli, db_type="mariadb")
        assert [j.engine for j in sched.list_cron()] == ["mariadb"]

    def test_an_explicit_cron_is_used_for_every_engine(self, cli):
        cli.configs(["postgres", "mariadb"])
        self._run(cli, cron="15 1 * * *")
        assert {j.when for j in sched.list_cron()} == {"15 1 * * *"}

    def test_a_shared_log_option_gets_the_engine_name(self, cli, crontab):
        cli.configs(["postgres", "mariadb"])
        self._run(cli, log_file="/var/log/fr.log")
        assert any("/var/log/fr-postgres.log" in ln for ln in crontab.lines)
        assert any("/var/log/fr-mariadb.log" in ln for ln in crontab.lines)

    def test_installing_per_engine_entries_replaces_an_old_combined_one(self, cli, crontab):
        sched.install_cron("backup", "0 2 * * * fr-bkp backup >> x 2>&1 # fuelrod-backup:backup")
        cli.configs(["postgres", "mariadb"])
        self._run(cli)
        assert sorted(j.engine for j in sched.list_cron()) == ["mariadb", "postgres"]

    def test_push_stays_a_single_entry(self, cli):
        cli.configs(["postgres", "mariadb"])
        self._run(cli, job="push")
        assert [(j.job, j.engine) for j in sched.list_cron()] == [("push", "")]

    def test_pull_is_split_per_engine_with_the_engine_filter(self, cli, crontab):
        cli.configs(["postgres", "mariadb"])
        self._run(cli, job="pull")
        assert sum("--engine" in ln for ln in crontab.lines) == 2

    def test_print_only_installs_nothing(self, cli, crontab):
        cli.configs(["postgres", "mariadb"])
        self._run(cli, apply=False)
        assert sched.list_cron() == []

    def test_remove_takes_every_engine_entry(self, cli):
        cli.configs(["postgres", "mariadb"])
        self._run(cli)
        self._run(cli, apply=False, remove=True)
        assert sched.list_cron() == []
