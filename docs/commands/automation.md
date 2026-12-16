# Scheduling, monitoring and notifications

Run backups unattended and hear about the result.

Part of the [fuelrod-backup docs](../../README.md#documentation).

## `schedule`

Schedule runs of `backup`, `pull`, `push`, `quota`, `verify` or `doctor` with cron (Linux/macOS) or Windows Task
Scheduler. The installed command uses the short name `fr-bkp` (as an absolute path when it is installed), always with
`--no-interactive --json`, and an absolute config path. Without `--apply` it only prints the crontab line / `schtasks`
command.

**Interactive:** `fr-bkp schedule --interactive` asks which jobs to schedule, which engines, and when — every day at a
time, every N hours or minutes, on certain weekdays, once a month, or a custom cron expression / macro — shows what
each means in words (`every Mon, Fri at 03:30`), offers to start the engines 10 minutes apart, takes extra options
(`--latest 5`), asks about Cronitor monitoring, and installs the entries after a confirmation.

**One entry per database engine, never a combined one.** `backup`, `pull`, `verify` and `doctor` are scheduled once for
every engine in your config (the `PG_*` / `MY_*` / `MS_*` keys, or just `DB_TYPE`), each with its own log file, so the
engines run, fail and can be changed independently. The default start times of a job's entries are 10 minutes apart
(an explicit `--cron` is used for all of them). `push` and `quota` work on the destinations rather than an engine and get
one entry. Each job has its own entry, so a backup, a push and a pull can all be installed and are replaced independently.

- `--interactive, -i` — the guided wizard described above
- `--job, -j NAME` — `backup` (default), `pull`, `push`, `quota`, `verify`, `doctor`
- `--db-type, -t NAME` — schedule only this engine instead of all configured ones
- `--cron EXPR` — a five-field crontab expression or a macro (`@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`,
  `@reboot`). Defaults per job: backup `0 2 * * *`, pull `30 3 * * *`, push `0 4 * * *`, quota `0 5 * * *`, verify
  `30 5 * * *`, doctor `0 6 * * 1`. On Windows every N minutes/hours, daily, weekly, monthly and `@reboot` schedules
  are supported (anything else falls back to daily 02:00 with a note)
- `--cronitor` / `--cronitor-key KEY` — watch the entries with [Cronitor](https://cronitor.io): each entry is wrapped
  in `fr-bkp exec <monitor-key> -- ...`; the automatic keys are `fuelrod-backup-<job>[-<engine>]`
- `--arg, -a TEXT` — repeatable; extra options for the job, e.g. `--arg "--latest 5"` or
  `--arg "--delete-remote --yes"` (a scheduled pull that deletes on the server needs `--yes`, so it is never implied)
- `--log PATH` — where the job appends its output (default: `logs/fuelrod-backup-<job>-<engine>.log` in your config
  folder; a shared `--log` gets the engine name added before its extension)
- `--apply` — install it (an older combined entry of the same job is replaced by the per-engine ones); `--list` shows the
  installed jobs and engines; `--remove` deletes the entries of `--job` (all engines, or just `--db-type`)

```bash
fr-bkp schedule --interactive
fr-bkp schedule --job backup --cron "0 2 * * *" --apply   # postgres at 02:00, mariadb 02:10, ...
fr-bkp schedule --job backup --db-type mariadb --cron "30 1 * * *" --apply
fr-bkp schedule --job pull   --cron "30 3 * * *" --cronitor --apply
fr-bkp schedule --job push   --cron "@daily" --arg "--latest 3" --apply
fr-bkp schedule --list
```

Order matters if they share data: pull the server's backups first, push to the off-site destinations afterwards.

## `exec` (Cronitor)

`fr-bkp exec <monitor-key> -- <command…>` runs an fr-bkp command and reports it to [Cronitor](https://cronitor.io)
through its telemetry API: a `run` ping when it starts, then `complete` or `fail` with the exit code, the run time and a
short message. Cronitor creates the monitor on the first ping of a new key and alerts you about missed or failed runs.
Set `CRONITOR_API_KEY` (and optionally `CRONITOR_URL`) in the config — `init --section monitoring`. Pings are
best-effort: a Cronitor outage never changes the command's own result or exit code, and with no key the command simply
runs unmonitored. `schedule --cronitor` generates these wrapped entries for you.

```bash
fr-bkp exec fuelrod-backup-backup-postgres -- backup --no-interactive --db-type postgres
```

## Notifications

Set `NOTIFY_ON` to `success`, `failure` or `all`, plus at least one destination:

```bash
NOTIFY_ON=failure
NOTIFY_URL=https://hooks.example.com/fuelrod
NOTIFY_HOOK_FAILURE=/usr/local/bin/backup-alert {status} {command} --summary "{summary}"
```

- The webhook receives one JSON POST (`command`, `status`, `summary`, `exit_code`, `engine`, `base_dir`).
  Only `http`/`https` are accepted.
- Hooks are command templates; `{status}`, `{command}`, `{exit_code}`, `{summary}` and scalar payload
  keys are substituted, and `FUELROD_STATUS` / `FUELROD_COMMAND` / `FUELROD_EXIT_CODE` are exported.
- Notification delivery is best-effort: a failed webhook or hook prints a warning and never changes
  the exit code of the run that triggered it.
- Wired into `backup`, `restore`, `verify` and `doctor`.
