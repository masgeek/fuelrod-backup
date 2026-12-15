"""The schedule command and its interactive wizard."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from ..config import load_all_configs, load_config
from ..notify import EXIT_FAILURE, EXIT_USAGE
from ..output import emit, json_enabled
from .common import (
    _CONFIG_OPT,
    _fail,
    _validate_db_type,
    console,
)


def _schedule_wizard(q, config_file: Path | None) -> list[dict]:
    """Ask what to schedule, for which engines and when. Returns one spec per job (see _schedule_entries)."""
    from .. import schedule as sched

    installed = sched.list_jobs()
    if installed:
        console.print("[bold]Already scheduled:[/]")
        for j in installed:
            console.print(f"  {j.job + ('/' + j.engine if j.engine else ''):<18} {j.when}", soft_wrap=True)
        console.print()

    jobs = q.checkbox(
        "Which jobs do you want to schedule?",
        choices=[q.Choice(f"{name:<7} {sched.JOB_HELP[name]}", value=name) for name in sched.JOBS],
    ).ask() or []
    if not jobs:
        return []

    try:
        configured = list(dict.fromkeys(c.db_type.value for c in load_all_configs(config_file)))
    except SystemExit:
        configured = []
    try:
        cfg = load_config(config_file)
    except SystemExit:
        cfg = None
    monitoring = bool(cfg and cfg.cronitor_api_key)

    specs: list[dict] = []
    for job in jobs:
        console.print()
        console.rule(f"[bold cyan]{job}[/] — {sched.JOB_HELP[job]}")
        engines: list[str | None] = [None]
        if sched.per_engine(job) and configured:
            picked = configured
            if len(configured) > 1:
                picked = q.checkbox(
                    f"Which engines for the {job}? (one entry each)",
                    choices=[q.Choice(e, value=e, checked=True) for e in configured],
                ).ask() or []
            engines = picked or [None]
        cron = _ask_when(q, job)
        stagger = False
        if len(engines) > 1 and cron != sched.REBOOT:
            stagger = bool(q.confirm(
                f"Start the engines {sched.STAGGER_MINUTES} minutes apart instead of all at once?", default=True,
            ).ask())
        extra = (
            q.text(f"Extra options for the {job} (blank for none, e.g. --latest 5)", default="").ask() or ""
        ).strip()
        monitor = False
        if monitoring:
            monitor = bool(q.confirm(f"Monitor the {job} with Cronitor?", default=True).ask())
        specs.append({"job": job, "engines": engines, "cron": cron, "stagger": stagger,
                      "extra": [extra] if extra else [], "monitor": monitor})
    if not monitoring:
        console.print("\n[dim]Tip: set CRONITOR_API_KEY (init --section monitoring) to watch runs in Cronitor.[/]")
    return specs


def _ask_when(q, job: str) -> str | None:
    """Ask for a schedule in plain terms and return a cron expression (None = the job's default)."""
    from .. import schedule as sched

    default = sched.default_cron(job)
    kind = q.select(
        f"When should the {job} run?",
        choices=[
            q.Choice(f"Default — {sched.describe(default)}", value="default"),
            q.Choice("Every day at a time", value="daily"),
            q.Choice("Every N hours", value="hours"),
            q.Choice("Every N minutes", value="minutes"),
            q.Choice("On certain weekdays", value="weekdays"),
            q.Choice("Once a month", value="monthly"),
            q.Choice("Custom cron expression or macro (@daily, @hourly, @reboot, ...)", value="custom"),
        ],
        default="default",
    ).ask()
    if kind in (None, "default"):
        return None
    if kind == "hours":
        hours = _ask_int(q, "Every how many hours?", 6, 1, 23)
        cron = sched.cron_every_hours(hours, _ask_int(q, "At which minute?", 0, 0, 59))
    elif kind == "minutes":
        cron = sched.cron_every_minutes(_ask_int(q, "Every how many minutes?", 15, 1, 59))
    elif kind == "daily":
        hour, minute = _ask_time(q, "At what time? (HH:MM, 24 h)", "02:00")
        cron = sched.cron_daily(hour, minute)
    elif kind == "weekdays":
        days = q.checkbox("On which days?", choices=[q.Choice(d, value=d) for d in sched.WEEKDAYS]).ask() or []
        if not days:
            return None
        hour, minute = _ask_time(q, "At what time? (HH:MM, 24 h)", "02:00")
        cron = sched.cron_weekdays(days, hour, minute)
    elif kind == "monthly":
        day = _ask_int(q, "On which day of the month? (1-28)", 1, 1, 28)
        hour, minute = _ask_time(q, "At what time? (HH:MM, 24 h)", "02:00")
        cron = sched.cron_monthly(day, hour, minute)
    else:
        cron = ""
        for _attempt in range(3):
            raw = q.text("Cron expression (5 fields) or macro", default="0 2 * * *").ask() or ""
            try:
                cron = sched.normalise_cron(raw)
                break
            except ValueError as exc:
                console.print(f"  [red]{exc}[/]")
        else:
            return None
    console.print(f"  [dim]-> {sched.describe(cron)}   ({cron})[/]")
    return cron


def _ask_int(q, label: str, default: int, low: int, high: int) -> int:
    for _attempt in range(3):
        raw = (q.text(label, default=str(default)).ask() or "").strip()
        if raw.isdigit() and low <= int(raw) <= high:
            return int(raw)
        console.print(f"  [red]Enter a number from {low} to {high}.[/]")
    return default


def _ask_time(q, label: str, default: str) -> tuple[int, int]:
    import re

    for _attempt in range(3):
        raw = (q.text(label, default=default).ask() or "").strip()
        m = re.fullmatch(r"(\d{1,2}):(\d{2})", raw)
        if m and int(m.group(1)) < 24 and int(m.group(2)) < 60:
            return int(m.group(1)), int(m.group(2))
        console.print("  [red]Use HH:MM, for example 02:30.[/]")
    hour, minute = default.split(":")
    return int(hour), int(minute)


def _schedule_entries(
    spec: dict, config_file: Path | None, log_file: str | None, monitor_key: str | None = None,
) -> list[tuple]:
    """Entries (engine, text, installer argv, log file) for one job spec; raises ValueError on bad input."""
    from .. import cronitor
    from .. import schedule as sched

    job, engines = spec["job"], spec["engines"]
    if monitor_key and len(engines) > 1:
        raise ValueError("--cronitor-key names one monitor, but this job has one entry per engine; use --cronitor")
    entries = []
    for index, engine in enumerate(engines):
        key = monitor_key or (cronitor.monitor_key(job, engine) if spec.get("monitor") else None)
        if key and not cronitor.valid_key(key):
            raise ValueError(f"invalid Cronitor monitor key {key!r} (letters, digits, '-', '_' and '.')")
        command = sched.build_command(
            job, None, str(config_file.resolve()) if config_file else None, list(spec.get("extra", [])),
            engine=engine, monitor_key=key,
        )
        cron = spec.get("cron")
        if cron is None:
            cron = sched.default_cron(job, index)
        elif spec.get("stagger"):
            cron = sched.shift_cron(sched.normalise_cron(cron), index * sched.STAGGER_MINUTES)
        log = sched.engine_log(log_file, engine) if (log_file and engine and len(engines) > 1) else log_file
        log = log or sched.default_log(job, engine)
        text, argv = sched.render(job, cron, command, log, engine=engine)
        entries.append((engine, text, argv, log))
    return entries


def schedule_cmd(
        job: Annotated[
            str,
            typer.Option("--job", "-j", help="What to schedule: backup, pull, push, quota, verify or doctor."),
        ] = "backup",
        cron: Annotated[
            str | None,
            typer.Option("--cron", help="Cron expression ('0 2 * * *') or macro (@daily, @hourly, @reboot, ...)."),
        ] = None,
        log_file: Annotated[
            str | None, typer.Option("--log", help="File the job appends its output to.")
        ] = None,
        extra: Annotated[
            list[str],
            typer.Option("--arg", "-a", help="Extra option for the job, e.g. --arg '--latest 5' (repeatable)."),
        ] = [],
        interactive: Annotated[
            bool,
            typer.Option("--interactive", "-i", help="Choose jobs, engines and times from a guided wizard."),
        ] = False,
        cronitor: Annotated[
            bool,
            typer.Option("--cronitor", help="Watch every entry with Cronitor (needs CRONITOR_API_KEY)."),
        ] = False,
        cronitor_key: Annotated[
            str | None,
            typer.Option("--cronitor-key", help="Cronitor monitor key for one entry (default: automatic per job)."),
        ] = None,
        apply: Annotated[bool, typer.Option("--apply", help="Install the job instead of only printing it.")] = False,
        list_jobs: Annotated[bool, typer.Option("--list", "-l", help="List the installed jobs.")] = False,
        remove: Annotated[bool, typer.Option("--remove", help="Remove the installed entries for --job.")] = False,
        db_type: Annotated[
            str | None,
            typer.Option("--db-type", "-t", help="Schedule only this engine (default: one per configured engine)."),
        ] = None,
        config_file: Annotated[Path | None, _CONFIG_OPT] = None,
) -> None:
    """Schedule backup, pull, push, quota, verify or doctor runs (cron / Windows Task Scheduler).

    Use --interactive for a guided setup (jobs, engines, frequency, extra options, Cronitor), or pass --job and
    --cron. backup, pull, verify and doctor get **one entry per database engine** (every engine in your config, or
    only --db-type), never one combined entry; the default start times of a job's entries are 10 minutes apart.
    push and quota get a single entry. The installed command uses the short name `fr-bkp`.

    --cronitor wraps each entry in `fr-bkp exec <key> -- ...`, which pings Cronitor on start, completion and failure.
    Each job has its own entry, so they are installed, listed (--list) and removed (--remove) independently.
    Prints the crontab line or schtasks command; --apply installs it.

    Example: fr-bkp schedule --job backup --cron "0 2 * * *" --cronitor --apply
    """
    import subprocess

    from .. import schedule as sched

    if job not in sched.JOBS:
        _fail(f"Unknown job '{job}'. Choose from: {', '.join(sched.JOBS)}", EXIT_USAGE)
    if list_jobs:
        jobs = sched.list_jobs()
        if json_enabled():
            emit({"command": "schedule", "jobs": [j.__dict__ for j in jobs]})
        elif not jobs:
            console.print("[yellow]No fuelrod-backup jobs are scheduled.[/]")
        else:
            for j in jobs:
                label = f"{j.job}/{j.engine}" if j.engine else j.job
                console.print(f"  [bold]{label:<18}[/] {j.when}  [dim]{j.command}[/]", soft_wrap=True)
        return
    _validate_db_type(db_type)
    if remove:
        removed = sched.remove_job(job, db_type, every_engine=db_type is None)
        if not removed:
            _fail(f"No scheduled {job} job was found.", EXIT_FAILURE)
        console.print(f"[green]Removed {removed} scheduled {job} entr{'y' if removed == 1 else 'ies'}.[/]")
        return

    def engines_for(name: str) -> list[str | None]:
        if not sched.per_engine(name):
            return [None]
        if db_type:
            return [db_type]
        return list(dict.fromkeys(c.db_type.value for c in load_all_configs(config_file))) or [None]

    if interactive:
        from .. import prompt as q

        specs = _schedule_wizard(q, config_file)
        if not specs:
            console.print("[yellow]Nothing selected.[/]")
            return
        keys: list[str | None] = [None] * len(specs)
    else:
        specs = [{"job": job, "engines": engines_for(job), "cron": cron, "stagger": False,
                  "extra": list(extra), "monitor": cronitor or bool(cronitor_key)}]
        keys = [cronitor_key]

    entries: list[tuple] = []
    try:
        for spec, key in zip(specs, keys, strict=True):
            entries += [(spec["job"], *e) for e in _schedule_entries(spec, config_file, log_file, key)]
    except ValueError as exc:
        _fail(str(exc), EXIT_USAGE)

    if any("exec" in e[2] for e in entries):
        try:
            if not load_config(config_file).cronitor_api_key:
                console.print("[yellow]Note:[/] CRONITOR_API_KEY is not set, so `exec` cannot ping Cronitor yet "
                              "(fr-bkp init --section monitoring).")
        except SystemExit:
            pass
    for name, engine, text, _argv, _log in entries:
        if len(entries) > 1:
            console.print(f"[bold]{name}{'/' + engine if engine else ''}[/]")
        console.print(text, markup=False, soft_wrap=True)

    if interactive:
        from .. import prompt as q

        apply = bool(q.confirm(f"Install these {len(entries)} entr{'y' if len(entries) == 1 else 'ies'} now?",
                               default=True).ask())
    if not apply:
        console.print()
        console.print("Re-run with --apply to install it.")
        return
    try:
        for name, engine, text, argv, log in entries:
            Path(log).parent.mkdir(parents=True, exist_ok=True)
            if argv:
                subprocess.run(argv, check=True)  # noqa: S603
            else:
                sched.install_cron(name, text, engine)
        for spec in specs:
            if spec["engines"] != [None] and sched.remove_job(spec["job"], None):
                console.print(f"[dim]Replaced the old combined {spec['job']} entry with one entry per engine.[/]")
    except (subprocess.CalledProcessError, OSError) as exc:
        _fail(f"Could not install the schedule: {exc}", EXIT_FAILURE)
    console.print(f"[green]Scheduled {len(entries)} entr{'y' if len(entries) == 1 else 'ies'}.[/]")
