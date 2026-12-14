"""Schedule fr-bkp jobs (backup, pull, push, ...): cron on Linux/macOS, Task Scheduler on Windows.

Each job has its own entry, so a backup at 02:00, a push at 04:00 and a pull at 03:30 can all be
installed side by side, and re-installing one replaces only that one. Jobs that work on one database
engine (backup, verify, doctor, pull) get **one entry per engine** — never a single combined one — so
the engines run, fail and can be changed independently.

Entries are tagged ``# fuelrod-backup:<job>[:<engine>]`` in cron and named
``fuelrod-backup-<job>[-<engine>]`` on Windows (the original combined backup entry,
``# fuelrod-backup`` / task ``fuelrod-backup``, is still recognised as the ``backup`` job). The scheduled
command uses the short executable name ``fr-bkp``.
"""

from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
from dataclasses import dataclass

EXE = "fr-bkp"

# job -> (default cron, command words, flag that selects one engine — None when the job has no per-engine form)
JOBS: dict[str, tuple[str, list[str], str | None]] = {
    "backup": ("0 2 * * *", ["backup", "--no-interactive"], "--db-type"),
    "pull": ("30 3 * * *", ["pull"], "--engine"),
    "push": ("0 4 * * *", ["push", "--no-interactive"], None),
    "quota": ("0 5 * * *", ["quota"], None),
    "verify": ("30 5 * * *", ["verify", "--latest"], "--engine"),
    "doctor": ("0 6 * * 1", ["doctor"], "--db-type"),
}
JOB_HELP = {
    "backup": "dump the databases (and apply retention)",
    "pull": "download backups from the server",
    "push": "upload backups to the off-site destinations",
    "quota": "check the remote size and prune the oldest backups",
    "verify": "check that the backup files are restorable",
    "doctor": "run the pre-flight checks",
}
ENGINES = ("postgres", "mariadb", "mssql")
STAGGER_MINUTES = 10  # default start times of the per-engine entries of one job are this far apart

_CRON_MARK = "# fuelrod-backup"
_DAYS = {"0": "SUN", "7": "SUN", "1": "MON", "2": "TUE", "3": "WED", "4": "THU", "5": "FRI", "6": "SAT"}


MACROS = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
}
REBOOT = "@reboot"
WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_DOW_NUMBER = {"Mon": 1, "Tue": 2, "Wed": 3, "Thu": 4, "Fri": 5, "Sat": 6, "Sun": 0}
_DOW_NAME = {0: "Sun", 1: "Mon", 2: "Tue", 3: "Wed", 4: "Thu", 5: "Fri", 6: "Sat", 7: "Sun"}


def normalise_cron(expr: str) -> str:
    """Expand crontab macros (``@daily`` …); ``@reboot`` is kept. Raises ValueError for anything that is not cron."""
    text = expr.strip()
    if text.lower() == REBOOT:
        return REBOOT
    if text.lower() in MACROS:
        return MACROS[text.lower()]
    if not _cron_ok(text):
        raise ValueError(
            f"invalid cron expression {expr!r}; expected 5 fields (e.g. '0 2 * * *') or a macro "
            f"({', '.join(MACROS)}, {REBOOT})"
        )
    return " ".join(text.split())


def shift_cron(cron: str, minutes: int) -> str:
    """Move a simple ``M H * * *``-style schedule later by *minutes* (other forms are returned unchanged)."""
    if not minutes or cron == REBOOT:
        return cron
    minute, hour, *rest = cron.split()
    if not (minute.isdigit() and hour.isdigit()):
        return cron
    total = (int(hour) * 60 + int(minute) + minutes) % (24 * 60)
    return " ".join([str(total % 60), str(total // 60), *rest])


def cron_daily(hour: int, minute: int) -> str:
    return f"{minute} {hour} * * *"


def cron_every_hours(hours: int, minute: int = 0) -> str:
    return f"{minute} */{hours} * * *"


def cron_every_minutes(minutes: int) -> str:
    return f"*/{minutes} * * * *"


def cron_weekdays(days: list[str], hour: int, minute: int) -> str:
    numbers = sorted({_DOW_NUMBER[d] for d in days}, key=lambda n: (n == 0, n))  # Monday first, Sunday last
    return f"{minute} {hour} * * {','.join(str(n) for n in numbers)}"


def cron_monthly(day: int, hour: int, minute: int) -> str:
    return f"{minute} {hour} {day} * *"


def describe(cron: str) -> str:
    """A plain-language reading of *cron* (the expression itself when it is not one of the common shapes)."""
    try:
        cron = normalise_cron(cron)
    except ValueError:
        return cron
    if cron == REBOOT:
        return "at every system start"
    minute, hour, dom, month, dow = cron.split()
    at = f"{int(hour):02d}:{int(minute):02d}" if hour.isdigit() and minute.isdigit() else ""
    if minute.startswith("*/") and (hour, dom, month, dow) == ("*", "*", "*", "*") and minute[2:].isdigit():
        return f"every {minute[2:]} minutes"
    if hour == "*" and minute.isdigit() and (dom, month, dow) == ("*", "*", "*"):
        return f"every hour (at minute {int(minute):02d})"
    if hour.startswith("*/") and minute.isdigit() and (dom, month, dow) == ("*", "*", "*") and hour[2:].isdigit():
        return f"every {hour[2:]} hours (at minute {int(minute):02d})"
    if at and (dom, month, dow) == ("*", "*", "*"):
        return f"every day at {at}"
    if at and (dom, month) == ("*", "*") and all(d.isdigit() for d in dow.split(",")):
        return f"every {', '.join(_DOW_NAME[int(d)] for d in dow.split(','))} at {at}"
    if at and dom.isdigit() and (month, dow) == ("*", "*"):
        return f"on day {int(dom)} of every month at {at}"
    return cron


def per_engine(job: str) -> bool:
    """True when *job* is scheduled once per database engine."""
    return JOBS[job][2] is not None


def default_cron(job: str, index: int = 0) -> str:
    """The job's default schedule; the *index*-th engine starts STAGGER_MINUTES later than the previous one."""
    return shift_cron(JOBS[job][0], index * STAGGER_MINUTES)


def task_name(job: str, engine: str | None = None) -> str:
    base = "fuelrod-backup" if job == "backup" else f"fuelrod-backup-{job}"
    return f"fuelrod-backup-{job}-{engine}" if engine else base


def cron_mark(job: str, engine: str | None = None) -> str:
    return f"{_CRON_MARK}:{job}" + (f":{engine}" if engine else "")


def _cron_ok(expr: str) -> bool:
    return bool(re.fullmatch(r"[\d*/,\-]+(\s+[\d*/,\-]+){4}", expr.strip()))


def executable() -> str:
    """The short command name, as an absolute path when it is installed (cron has a minimal PATH)."""
    return shutil.which(EXE) or EXE


def build_command(
    job: str,
    db_type: str | None,
    config_file: str | None,
    extra_args: list[str] | None = None,
    engine: str | None = None,
    monitor_key: str | None = None,
) -> list[str]:
    """
    argv for the scheduled run. With *engine* the run is limited to that engine (jobs that support it);
    *db_type* is the older spelling of the same thing. *extra_args* (each may hold several words) is appended.
    """
    if job not in JOBS:
        raise ValueError(f"unknown job {job!r}; choose from: {', '.join(JOBS)}")
    _cron, words, engine_flag = JOBS[job]
    inner = [*words, "--json"]
    chosen = engine or db_type
    if chosen and engine_flag:
        inner += [engine_flag, chosen]
    if config_file:
        inner += ["--config", config_file]
    for extra in extra_args or []:
        inner += shlex.split(extra)
    if monitor_key:  # `exec` reports the run to Cronitor: start, then complete or fail with the exit code
        wrapper = [executable(), "exec", monitor_key]
        return [*wrapper, *(["--config", config_file] if config_file else []), "--", *inner]
    return [executable(), *inner]


def default_log(job: str, engine: str | None = None) -> str:
    """Absolute, so the job logs to the same place whatever folder cron / Task Scheduler starts it in."""
    from .config import user_config_dir

    name = f"fuelrod-backup-{job}" + (f"-{engine}" if engine else "")
    return str(user_config_dir() / "logs" / f"{name}.log")


def engine_log(log_file: str, engine: str) -> str:
    """A user-given --log shared by several engines gets the engine name inserted before its extension."""
    stem, dot, ext = log_file.rpartition(".")
    return f"{stem}-{engine}.{ext}" if dot and "/" not in ext and chr(92) not in ext else f"{log_file}-{engine}"


# ───────────────────────── rendering ─────────────────────────

def _windows_schedule(cron: str) -> tuple[list[str], str]:
    """Map a cron expression to schtasks flags. Supports daily, every-N-hours and weekly; others fall back to daily."""
    if cron == REBOOT:
        return ["/SC", "ONSTART"], ""
    minute, hour, dom, month, dow = cron.split()
    start = f"{int(hour) if hour.isdigit() else 2:02d}:{int(minute) if minute.isdigit() else 0:02d}"
    if minute.startswith("*/") and minute[2:].isdigit() and (hour, dom, month, dow) == ("*", "*", "*", "*"):
        return ["/SC", "MINUTE", "/MO", minute[2:]], ""
    if minute.isdigit() and hour.isdigit() and dom.isdigit() and (month, dow) == ("*", "*"):
        return ["/SC", "MONTHLY", "/D", dom, "/ST", start], ""
    if minute.isdigit() and hour == "*" and (dom, month, dow) == ("*", "*", "*"):
        return ["/SC", "HOURLY", "/MO", "1", "/ST", f"00:{int(minute):02d}"], ""
    if minute.isdigit() and hour.startswith("*/") and hour[2:].isdigit() and (dom, month, dow) == ("*", "*", "*"):
        return ["/SC", "HOURLY", "/MO", hour[2:], "/ST", f"00:{int(minute):02d}"], ""
    if minute.isdigit() and hour.isdigit() and (dom, month) == ("*", "*"):
        if dow == "*":
            return ["/SC", "DAILY", "/ST", start], ""
        days = [_DAYS.get(d) for d in dow.split(",")]
        if all(days):
            return ["/SC", "WEEKLY", "/D", ",".join(days), "/ST", start], ""
    return ["/SC", "DAILY", "/ST", "02:00"], (
        "  (Windows supports every N minutes/hours, daily, weekly, monthly and @reboot here; "
        "defaulted to daily 02:00)\n"
    )


def render(
    job: str,
    cron: str,
    command: list[str],
    log_file: str,
    *,
    engine: str | None = None,
    windows: bool | None = None,
) -> tuple[str, list[str] | None]:
    """Return (text to show or install, installer argv — only on Windows, where it is a schtasks command)."""
    cron = normalise_cron(cron)
    windows = (os.name == "nt") if windows is None else windows

    if windows:
        flags, note = _windows_schedule(cron)
        quoted_log = f'"{log_file}"' if " " in log_file else log_file
        line = subprocess.list2cmdline(command) + f" >> {quoted_log} 2>&1"
        argv = ["schtasks", "/Create", "/TN", task_name(job, engine), *flags, "/TR", f"cmd /c {line}", "/F"]
        return note + subprocess.list2cmdline(argv), argv

    return f"{cron} {shlex.join(command)} >> {shlex.quote(log_file)} 2>&1 {cron_mark(job, engine)}", None


# ───────────────────────── installing / listing / removing ─────────────────────────

@dataclass
class ScheduledJob:
    job: str
    when: str
    command: str
    engine: str = ""


def _owned_by(line: str, job: str, engine: str | None = None) -> bool:
    """True when *line* is the entry of exactly this job (and engine). ``backup`` ≠ ``backup:postgres``."""
    if re.search(rf"{re.escape(cron_mark(job, engine))}\s*$", line):
        return True
    return job == "backup" and not engine and line.rstrip().endswith(_CRON_MARK)  # written by an older version


def _crontab() -> list[str]:
    current = subprocess.run(["crontab", "-l"], capture_output=True, text=True, check=False)  # noqa: S607
    return current.stdout.splitlines()


def _write_crontab(lines: list[str]) -> None:
    subprocess.run(["crontab", "-"], input="\n".join(lines) + "\n", text=True, check=True)  # noqa: S607


def install_cron(job: str, line: str, engine: str | None = None) -> None:
    """Add *line* to the user's crontab, replacing that job's (and engine's) previous entry only."""
    _write_crontab([ln for ln in _crontab() if not _owned_by(ln, job, engine)] + [line])


def remove_cron(job: str, engine: str | None = None, *, every_engine: bool = False) -> int:
    """Remove the entry (or, with *every_engine*, the combined entry and all per-engine ones). Returns how many."""
    lines = _crontab()

    def owned(ln: str) -> bool:
        if every_engine:
            return _owned_by(ln, job) or any(_owned_by(ln, job, e) for e in ENGINES)
        return _owned_by(ln, job, engine)

    kept = [ln for ln in lines if not owned(ln)]
    if len(kept) != len(lines):
        _write_crontab(kept)
    return len(lines) - len(kept)


def list_cron() -> list[ScheduledJob]:
    found = []
    for ln in _crontab():
        m = re.search(r"# fuelrod-backup(?::(\w+)(?::(\w+))?)?\s*$", ln)
        if not m:
            continue
        fields = ln.split(None, 5)
        command = fields[5].rsplit("#", 1)[0].strip() if len(fields) > 5 else ""
        found.append(ScheduledJob(m.group(1) or "backup", " ".join(fields[:5]), command, m.group(2) or ""))
    return found


def list_tasks() -> list[ScheduledJob]:
    """Windows: the fuelrod-backup tasks registered in Task Scheduler."""
    result = subprocess.run(  # noqa: S603, S607
        ["schtasks", "/Query", "/FO", "CSV", "/NH"], capture_output=True, text=True, check=False,
    )
    found = []
    for row in result.stdout.splitlines():
        cells = [c.strip('"') for c in row.split('","')]
        name = cells[0].lstrip(chr(92)) if cells else ""
        if name != "fuelrod-backup" and not name.startswith("fuelrod-backup-"):
            continue
        parts = name.split("-")[2:]  # after "fuelrod-backup"
        engine = parts[-1] if len(parts) >= 2 and parts[-1] in ENGINES else ""
        job = "backup" if name == "fuelrod-backup" else "-".join(parts[:-1] if engine else parts)
        next_run = cells[1] if len(cells) > 1 else ""
        found.append(ScheduledJob(job, next_run, f"next run: {next_run}" if next_run else "", engine))
    return found


def delete_task(job: str, engine: str | None = None) -> bool:
    result = subprocess.run(  # noqa: S603, S607
        ["schtasks", "/Delete", "/TN", task_name(job, engine), "/F"], capture_output=True, text=True, check=False,
    )
    return result.returncode == 0


def list_jobs(*, windows: bool | None = None) -> list[ScheduledJob]:
    return list_tasks() if ((os.name == "nt") if windows is None else windows) else list_cron()


def remove_job(job: str, engine: str | None = None, *, every_engine: bool = False, windows: bool | None = None) -> int:
    """Remove the installed entry(ies) of *job*. Returns how many were removed."""
    if not ((os.name == "nt") if windows is None else windows):
        return remove_cron(job, engine, every_engine=every_engine)
    targets: list[str | None] = [engine]
    if every_engine:
        targets = [None, *ENGINES]
    return sum(1 for e in targets if delete_task(job, e))
