"""Interactive scheduling, crontab macros, Windows mappings and Cronitor monitoring."""

from __future__ import annotations

import json
import urllib.error
from types import SimpleNamespace

import pytest

import fuelrod_backup.cli as cli_mod
from fuelrod_backup import cronitor
from fuelrod_backup import schedule as sched
from fuelrod_backup.commands import maintenance, schedule
from tests.test_schedule import FakeCrontab


class TestMacrosAndDescribe:
    @pytest.mark.parametrize("macro,expected", [
        ("@hourly", "0 * * * *"), ("@daily", "0 0 * * *"), ("@midnight", "0 0 * * *"),
        ("@weekly", "0 0 * * 0"), ("@monthly", "0 0 1 * *"), ("@yearly", "0 0 1 1 *"), ("@DAILY", "0 0 * * *"),
    ])
    def test_macros_expand(self, macro, expected):
        assert sched.normalise_cron(macro) == expected

    def test_reboot_is_kept_and_extra_spaces_are_normalised(self):
        assert sched.normalise_cron("@reboot") == "@reboot"
        assert sched.normalise_cron("  0   2  * * * ") == "0 2 * * *"

    @pytest.mark.parametrize("bad", ["", "@sometimes", "0 2 * *", "x y z a b"])
    def test_invalid(self, bad):
        with pytest.raises(ValueError, match="cron"):
            sched.normalise_cron(bad)

    def test_describe_common_shapes(self):
        assert sched.describe("0 2 * * *") == "every day at 02:00"
        assert sched.describe("*/15 * * * *") == "every 15 minutes"
        assert sched.describe("30 */6 * * *") == "every 6 hours (at minute 30)"
        assert sched.describe("30 3 * * 1,5") == "every Mon, Fri at 03:30"
        assert sched.describe("0 4 15 * *") == "on day 15 of every month at 04:00"
        assert sched.describe("@daily") == "every day at 00:00"
        assert sched.describe("@hourly") == "every hour (at minute 00)"
        assert sched.describe("@reboot") == "at every system start"
        assert sched.describe("5 4 * 1,6 *") == "5 4 * 1,6 *"  # unusual shapes are shown as written

    def test_builders(self):
        assert sched.cron_daily(2, 30) == "30 2 * * *"
        assert sched.cron_every_hours(6, 15) == "15 */6 * * *"
        assert sched.cron_every_minutes(10) == "*/10 * * * *"
        assert sched.cron_weekdays(["Fri", "Mon", "Sun"], 3, 0) == "0 3 * * 1,5,0"
        assert sched.cron_monthly(1, 4, 5) == "5 4 1 * *"

    def test_shift_cron(self):
        assert sched.shift_cron("0 2 * * *", 10) == "10 2 * * *"
        assert sched.shift_cron("55 23 * * 1", 10) == "5 0 * * 1"
        assert sched.shift_cron("*/5 * * * *", 10) == "*/5 * * * *"
        assert sched.shift_cron("@reboot", 10) == "@reboot"


class TestWindowsMapping:
    CMD = ["fr-bkp", "backup"]

    def _sc(self, cron):
        argv = sched.render("backup", cron, self.CMD, "b.log", windows=True)[1]
        return argv[argv.index("/SC"):argv.index("/TR")]

    def test_minutes_monthly_reboot_and_macros(self):
        assert self._sc("*/15 * * * *") == ["/SC", "MINUTE", "/MO", "15"]
        assert self._sc("30 4 15 * *") == ["/SC", "MONTHLY", "/D", "15", "/ST", "04:30"]
        assert self._sc("@reboot") == ["/SC", "ONSTART"]
        assert self._sc("@daily") == ["/SC", "DAILY", "/ST", "00:00"]
        assert self._sc("@hourly") == ["/SC", "HOURLY", "/MO", "1", "/ST", "00:00"]

    def test_reboot_in_cron(self):
        line = sched.render("backup", "@reboot", self.CMD, "b.log", windows=False)[0]
        assert line.startswith("@reboot fr-bkp backup")


class TestCronitorModule:
    def test_monitor_keys(self):
        assert cronitor.monitor_key("backup", "postgres") == "fuelrod-backup-backup-postgres"
        assert cronitor.monitor_key("push") == "fuelrod-backup-push"
        assert cronitor.valid_key("fuelrod-backup-pull-mariadb")
        for bad in ("", "has space", "a/b", "-x", "x" * 200):
            assert not cronitor.valid_key(bad)

    def test_ping_url(self):
        url = cronitor.ping_url(
            "API KEY", "my-key", "complete", "https://cronitor.link/", status_code=0, message="ok go",
        )
        assert url.startswith("https://cronitor.link/p/API%20KEY/my-key?")
        assert "state=complete" in url and "status_code=0" in url and "message=ok+go" in url and "host=" in url

    def _urlopen(self, monkeypatch, status=200, error=None):
        seen = []

        class Response:
            def __init__(self, code):
                self.status = code

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        def fake_urlopen(url, timeout=0):
            seen.append(url)
            if error:
                raise error
            return Response(status)

        monkeypatch.setattr(cronitor.urllib.request, "urlopen", fake_urlopen)
        return seen

    def test_ping_success_and_params(self, monkeypatch):
        seen = self._urlopen(monkeypatch)
        assert cronitor.ping("k", "mon", "fail", series="abc", status_code=3, duration=12.34, message="boom") is None
        assert "state=fail" in seen[0] and "series=abc" in seen[0] and "metric=duration%3A12.3" in seen[0]

    def test_ping_reports_errors_instead_of_raising(self, monkeypatch):
        self._urlopen(monkeypatch, status=500)
        assert "HTTP 500" in cronitor.ping("k", "mon", "run")
        self._urlopen(monkeypatch, error=urllib.error.URLError("no network"))
        assert "ping failed" in cronitor.ping("k", "mon", "run")
        assert "invalid" in cronitor.ping("k", "bad key", "run")

    def test_only_http_urls(self):
        assert "scheme" in cronitor.ping("k", "mon", "run", base_url="file:///etc")


class TestBuildCommandMonitored:
    def test_wrapped_command(self):
        cmd = sched.build_command("backup", None, "C:/c/.backup", ["--keep-days 3"], engine="postgres",
                                  monitor_key="fuelrod-backup-backup-postgres")
        assert cmd[1:5] == ["exec", "fuelrod-backup-backup-postgres", "--config", "C:/c/.backup"]
        assert cmd[5] == "--" and cmd[6:8] == ["backup", "--no-interactive"]
        assert cmd[-2:] == ["--keep-days", "3"] and "--db-type" in cmd

    def test_unmonitored_command_is_unchanged(self):
        assert sched.build_command("push", None, None)[1] == "push"


class TestExecCommand:
    @pytest.fixture
    def run(self, monkeypatch):
        pings, ran = [], []
        monkeypatch.setattr(
            cronitor, "ping", lambda api_key, key, state, **kw: pings.append((state, key, kw)) or None,
        )
        cfg = SimpleNamespace(cronitor_api_key="KEY", cronitor_url="https://x.example")
        monkeypatch.setattr("fuelrod_backup.commands.maintenance.load_config", lambda *a, **k: cfg)
        state = {"code": 0}

        def fake_run(cmd, **kw):
            ran.append(cmd)
            return SimpleNamespace(returncode=state["code"])

        monkeypatch.setattr("subprocess.run", fake_run)

        def invoke(*command, code=0, key="mon-1"):
            state["code"] = code
            ctx = SimpleNamespace(args=list(command))
            maintenance.exec_cmd(ctx, key, None)

        return SimpleNamespace(invoke=invoke, pings=pings, ran=ran, cfg=cfg)

    def test_success_pings_run_then_complete(self, run):
        run.invoke("backup", "--db-type", "postgres")
        assert [p[0] for p in run.pings] == ["run", "complete"]
        assert run.ran[0][-3:] == ["backup", "--db-type", "postgres"] and "fuelrod_backup.cli" in run.ran[0]
        assert run.pings[1][2]["status_code"] == 0 and run.pings[1][2]["duration"] >= 0

    def test_failure_pings_fail_and_propagates_the_exit_code(self, run):
        import typer

        with pytest.raises(typer.Exit) as exc:
            run.invoke("backup", code=3)
        assert exc.value.exit_code == 3
        assert [p[0] for p in run.pings] == ["run", "fail"] and run.pings[1][2]["status_code"] == 3

    def test_series_ties_the_pings_together(self, run):
        run.invoke("doctor")
        assert run.pings[0][2]["series"] == run.pings[1][2]["series"]

    def test_without_an_api_key_the_command_still_runs(self, run):
        run.cfg.cronitor_api_key = ""
        run.invoke("doctor")
        assert run.pings == [] and len(run.ran) == 1

    def test_nothing_to_run_and_bad_key_are_usage_errors(self, run):
        import typer

        with pytest.raises((SystemExit, typer.Exit)):
            run.invoke()
        with pytest.raises((SystemExit, typer.Exit)):
            run.invoke("doctor", key="bad key")
        assert run.ran == []


class FakeQ:
    """Scripted prompts: answers are consumed in order, keyed by the kind of prompt."""

    class Choice:
        def __init__(self, title, value=None, checked=False):
            self.title, self.value = title, value

    def __init__(self, script):
        self.script = list(script)
        self.asked = []

    def _next(self, kind, msg):
        self.asked.append((kind, msg))
        expected, value = self.script.pop(0)
        assert expected == kind, f"{kind} prompt {msg!r}, expected a {expected} answer"

        class A:
            def ask(_self):
                return value
        return A()

    def checkbox(self, msg, **kw):
        return self._next("checkbox", msg)

    def select(self, msg, **kw):
        return self._next("select", msg)

    def text(self, msg, **kw):
        return self._next("text", msg)

    def confirm(self, msg, **kw):
        return self._next("confirm", msg)


@pytest.fixture
def wizard_env(monkeypatch):
    crontab = FakeCrontab()
    monkeypatch.setattr(sched.subprocess, "run", crontab)
    original = sched.render
    monkeypatch.setattr(sched, "render", lambda *a, **kw: original(*a, **{**kw, "windows": False}))
    monkeypatch.setattr(sched, "default_log", lambda job, engine=None: f"/logs/{job}-{engine or 'all'}.log")
    monkeypatch.setattr(sched, "executable", lambda: "fr-bkp")
    monkeypatch.setattr(sched, "list_jobs", lambda **kw: sched.list_cron())
    remove = sched.remove_job
    monkeypatch.setattr(sched, "remove_job", lambda job, engine=None, **kw: remove(job, engine, windows=False, **kw))
    monkeypatch.setattr(cli_mod.Path, "mkdir", lambda *a, **k: None)
    engines = ["postgres", "mariadb"]
    monkeypatch.setattr("fuelrod_backup.commands.schedule.load_all_configs",
                        lambda cf=None: [SimpleNamespace(db_type=SimpleNamespace(value=e)) for e in engines])
    cfg = SimpleNamespace(cronitor_api_key="")
    monkeypatch.setattr("fuelrod_backup.commands.schedule.load_config", lambda *a, **k: cfg)
    return SimpleNamespace(crontab=crontab, cfg=cfg)


def _schedule(q, monkeypatch, **kw):
    import fuelrod_backup.prompt as prompt_mod

    for name in ("checkbox", "select", "text", "confirm"):
        monkeypatch.setattr(prompt_mod, name, getattr(q, name), raising=False)
    monkeypatch.setattr(prompt_mod, "Choice", q.Choice, raising=False)
    defaults = dict(job="backup", cron=None, log_file=None, extra=[], interactive=True, cronitor=False,
                    cronitor_key=None, apply=False, list_jobs=False, remove=False, db_type=None, config_file=None)
    schedule.schedule_cmd(**{**defaults, **kw})


class TestInteractiveWizard:
    def test_daily_backup_for_both_engines_staggered_and_installed(self, wizard_env, monkeypatch):
        q = FakeQ([
            ("checkbox", ["backup"]),                    # jobs
            ("checkbox", ["postgres", "mariadb"]),       # engines
            ("select", "daily"), ("text", "01:30"),      # when
            ("confirm", True),                           # stagger
            ("text", "--keep-days 3"),                   # extra options
            ("confirm", True),                           # install now
        ])
        _schedule(q, monkeypatch)
        jobs = {(j.job, j.engine): j.when for j in sched.list_cron()}
        assert jobs == {("backup", "postgres"): "30 1 * * *", ("backup", "mariadb"): "40 1 * * *"}
        assert all("--keep-days 3" in ln for ln in wizard_env.crontab.lines)
        assert not q.script

    def test_every_n_hours_weekdays_monthly_and_custom_macro(self, wizard_env, monkeypatch):
        q = FakeQ([
            ("checkbox", ["push", "quota", "doctor", "verify"]),
            # push: every 6 hours at minute 15
            ("select", "hours"), ("text", "6"), ("text", "15"), ("text", ""),
            # quota: monday and friday at 05:00
            ("select", "weekdays"), ("checkbox", ["Fri", "Mon"]), ("text", "05:00"), ("text", ""),
            # doctor: macro (engines chosen first)
            ("checkbox", ["postgres"]), ("select", "custom"), ("text", "@weekly"), ("text", ""),
            # verify: monthly on day 3
            ("checkbox", ["postgres", "mariadb"]), ("select", "monthly"), ("text", "3"), ("text", "04:00"),
            ("confirm", False), ("text", ""),
            ("confirm", True),
        ])
        _schedule(q, monkeypatch)
        found = {(j.job, j.engine): j.when for j in sched.list_cron()}
        assert found[("push", "")] == "15 */6 * * *"
        assert found[("quota", "")] == "0 5 * * 1,5"
        assert found[("doctor", "postgres")] == "0 0 * * 0"
        assert found[("verify", "postgres")] == found[("verify", "mariadb")] == "0 4 3 * *"  # not staggered: declined

    def test_invalid_answers_are_asked_again(self, wizard_env, monkeypatch):
        q = FakeQ([
            ("checkbox", ["push"]),
            ("select", "daily"), ("text", "25:99"), ("text", "7pm"), ("text", "07:05"),
            ("text", ""),
            ("confirm", False),
        ])
        _schedule(q, monkeypatch)
        assert sched.list_cron() == []  # declined to install: nothing written
        assert not q.script

    def test_custom_expression_is_validated(self, wizard_env, monkeypatch):
        q = FakeQ([
            ("checkbox", ["push"]),
            ("select", "custom"), ("text", "not cron"), ("text", "0 3 * * *"),
            ("text", ""),
            ("confirm", True),
        ])
        _schedule(q, monkeypatch)
        assert [j.when for j in sched.list_cron()] == ["0 3 * * *"]

    def test_default_schedule_and_nothing_selected(self, wizard_env, monkeypatch):
        q = FakeQ([("checkbox", ["push"]), ("select", "default"), ("text", ""), ("confirm", True)])
        _schedule(q, monkeypatch)
        assert [j.when for j in sched.list_cron()] == ["0 4 * * *"]
        _schedule(FakeQ([("checkbox", [])]), monkeypatch)  # nothing selected: no changes, no error

    def test_cronitor_question_is_asked_only_when_an_api_key_is_configured(self, wizard_env, monkeypatch):
        wizard_env.cfg.cronitor_api_key = "KEY"
        q = FakeQ([("checkbox", ["push"]), ("select", "default"), ("text", ""), ("confirm", True), ("confirm", True)])
        _schedule(q, monkeypatch)
        (job,) = sched.list_cron()
        assert "exec fuelrod-backup-push" in job.command


class TestScheduleCronitorFlag:
    def test_cronitor_wraps_each_engine_entry_with_its_own_key(self, wizard_env, monkeypatch):
        wizard_env.cfg.cronitor_api_key = "KEY"
        _schedule(FakeQ([]), monkeypatch, interactive=False, cronitor=True, apply=True)
        commands = {j.engine: j.command for j in sched.list_cron()}
        assert "exec fuelrod-backup-backup-postgres" in commands["postgres"]
        assert "exec fuelrod-backup-backup-mariadb" in commands["mariadb"]
        assert "-- backup --no-interactive --json --db-type mariadb" in commands["mariadb"]

    def test_explicit_key_for_a_single_entry_only(self, wizard_env, monkeypatch):
        _schedule(FakeQ([]), monkeypatch, interactive=False, job="push", cronitor_key="my-push", apply=True)
        assert "exec my-push" in sched.list_cron()[0].command

    def test_explicit_key_with_several_engines_is_rejected(self, wizard_env, monkeypatch):
        import typer

        with pytest.raises((SystemExit, typer.Exit)):
            _schedule(FakeQ([]), monkeypatch, interactive=False, cronitor_key="one-key", apply=True)
        assert sched.list_cron() == []

    def test_bad_key_is_rejected(self, wizard_env, monkeypatch):
        import typer

        with pytest.raises((SystemExit, typer.Exit)):
            _schedule(FakeQ([]), monkeypatch, interactive=False, job="push", cronitor_key="bad key", apply=True)

    def test_json_listing_includes_the_engine(self, wizard_env, monkeypatch):
        _schedule(FakeQ([]), monkeypatch, interactive=False, apply=True)
        assert {j.engine for j in sched.list_cron()} == {"postgres", "mariadb"}
        assert json.dumps([j.__dict__ for j in sched.list_cron()])

