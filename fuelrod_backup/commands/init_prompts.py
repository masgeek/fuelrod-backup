"""Prompts and writers shared by the init wizards (settings, database picker, rclone destinations, tuning)."""

from __future__ import annotations

from pathlib import Path

import typer

from ..config import DbType, load_config
from ..notify import EXIT_ABORTED
from .common import (
    console,
)
from .config_files import _update_config_keys, _write_config


def _init_replace_window(q, output: Path) -> None:
    """Main wizard step: replace an earlier full backup made shortly before a new one (BACKUP_REPLACE[_WINDOW])."""
    from ..config import _parse_env_file
    from ..settings import BY_KEY

    current = _parse_env_file(output) if output.is_file() else {}
    on = current.get("BACKUP_REPLACE", "false").strip().lower() in ("true", "1", "yes", "on")
    console.print()
    console.rule("[bold cyan]Repeated backups[/]")
    if not q.confirm(
        "Replace a database's earlier full backup when a new one is made soon after it? (BACKUP_REPLACE)\n"
        "Never touches incremental chains.",
        default=on,
    ).ask():
        if "BACKUP_REPLACE" in current:
            _update_config_keys(output, {"BACKUP_REPLACE": "false"})
        return
    window = _ask_setting(q, BY_KEY["BACKUP_REPLACE_WINDOW"], current.get("BACKUP_REPLACE_WINDOW"))
    keys = {"BACKUP_REPLACE": "true"}
    if window:
        keys["BACKUP_REPLACE_WINDOW"] = window
    _update_config_keys(output, keys)
    shown = keys.get("BACKUP_REPLACE_WINDOW", "15m")
    console.print(f"  [green]✓[/] Replacing backups made within {shown} of each other")


def _init_generic_remote(q, output: Path, updating: bool, existing_raw: dict[str, str]) -> dict[str, str]:
    """Collect a generic rclone remote string."""
    console.print()
    console.rule("[bold cyan]Off-site Generic Remote[/]")
    ex_remote = existing_raw.get("REMOTE", "")
    remote = q.text(
        "rclone remote spec (REMOTE)\n"
        "Example: 'sftp:user@host:/path' or 'b2:bucket/folder' or '/mnt/backups'",
        default=ex_remote
    ).ask() or ex_remote
    return {"REMOTE": remote} if remote else {}


def _pick_databases(q, setting, current: str | None, db_lookup, title: str | None = None) -> str | None:
    """Choose databases from the live server when reachable, else type them; stored as a JSON list."""
    from ..config import parse_db_list
    from ..settings import format_db_list, normalise

    try:
        selected = parse_db_list(current or "")
    except ValueError:
        selected = []
    available = db_lookup() if db_lookup else None
    label = title or f"{setting.help} ({setting.key})"
    if available:
        # Keep names already in the config even if the server no longer lists them.
        names = available + [d for d in selected if d not in available]
        picked = q.checkbox(
            f"{title or setting.help}\n(none ticked = every database)",
            choices=[q.Choice(n, checked=n in selected) for n in names],
        ).ask()
        return None if picked is None else format_db_list(picked)
    console.print("  [dim]Could not list databases from the server — type names, comma separated.[/]")
    for _attempt in range(3):
        raw = q.text(label, default=format_db_list(selected)).ask()
        if raw is None:
            return None
        try:
            return normalise(setting, raw)
        except ValueError as exc:
            console.print(f"  [red]{exc}[/]")
    return None


def _ask_setting(q, setting, current: str | None, db_lookup=None) -> str | None:
    """Prompt for one setting. Returns the normalised value, or None to leave it untouched."""
    from ..settings import normalise

    if setting.key == "DISABLED_ENGINES":
        from ..config import parse_disabled_engines
        from ..settings import format_db_list

        try:
            off = parse_disabled_engines(current or "")
        except ValueError:
            off = []
        picked = q.checkbox(
            "Which engines should be switched off?\n(settings stay in the file; none ticked = all enabled)",
            choices=[q.Choice(e.value, checked=e.value in off) for e in DbType],
        ).ask()
        return None if picked is None else format_db_list(picked)
    if setting.kind == "jsonlist":
        return _pick_databases(q, setting, current, db_lookup)

    from ..settings import suggestion

    label = f"{setting.help} ({setting.key})"
    shown = current if current is not None else setting.default
    hint = suggestion(setting) if current is None else None
    if hint:  # nothing set yet: offer the value this machine suits as the default
        shown = hint[0]
        console.print(f"  [dim]Suggested for this machine: {hint[0]} — {hint[1]}.[/]")
    if setting.kind == "bool":
        is_on = shown.strip().lower() in ("true", "1", "yes", "on")
        return "true" if q.confirm(label, default=is_on).ask() else "false"
    if setting.kind == "choice":
        picked = q.select(
            label,
            choices=[q.Choice(c or "(none)", value=c) for c in setting.choices],
            default=shown if shown in setting.choices else setting.choices[0],
        ).ask()
        return picked if picked is not None else None
    if setting.kind == "secret":
        value = q.password(f"{label} [blank = keep current]").ask()
        return value or None
    for _attempt in range(3):
        raw = q.text(label, default=shown).ask()
        if raw is None:
            return None
        try:
            return normalise(setting, raw)
        except ValueError as exc:
            console.print(f"  [red]{exc}[/]")
    console.print("  [yellow]Too many invalid answers; keeping the current value.[/]")
    return None


def _run_advanced(
    q, output: Path, sections: list[str] | None,
    only_keys: set[str] | None = None, db_type: str | None = None, title: str | None = None,
) -> None:
    """Walk the advanced setting groups and merge the answers into the config file.

    *title* prints one heading instead of one per group (used by the focused `init <feature>` commands).
    """
    from .. import settings as st
    from ..config import _parse_env_file

    existing_raw = _parse_env_file(output) if output.is_file() else {}
    if sections is None:
        sections = q.checkbox(
            "Which settings do you want to review?",
            choices=[q.Choice(title=title, value=name) for name, title in st.SECTIONS.items()],
        ).ask() or []
        if not sections:
            console.print("[yellow]Nothing selected.[/]")
            return

    def db_lookup() -> list[str] | None:
        """Databases on the configured server, or None when it cannot be reached."""
        from ..adapters import get_adapter

        try:
            cfg = load_config(output, db_type_override=db_type)
            adapter = get_adapter(cfg)
            adapter.check_connection()
            return adapter.list_databases()
        except Exception:  # noqa: BLE001 — unreachable server just means "type the names instead"
            return None

    values = dict(existing_raw)
    changes: dict[str, str] = {}
    removals: set[str] = set()
    if title:
        console.print()
        console.rule(f"[bold cyan]{title}[/]")
    for name in sections:
        if not title:
            console.print()
            console.rule(f"[bold cyan]{st.SECTIONS[name]}[/]")
        for setting in st.in_section(name):
            if only_keys is not None and setting.key not in only_keys:
                continue
            if not st.applies(setting, values):
                continue
            answer = _ask_setting(q, setting, values.get(setting.key), db_lookup)
            if answer is None:
                continue
            present = setting.key in existing_raw
            if answer == "":
                if present:
                    removals.add(setting.key)
                    changes.pop(setting.key, None)
                    values.pop(setting.key, None)
                continue
            if answer == existing_raw.get(setting.key) or (not present and answer == setting.default):
                values[setting.key] = answer
                changes.pop(setting.key, None)
                continue
            changes[setting.key] = answer
            values[setting.key] = answer
            removals.discard(setting.key)

    if not changes and not removals:
        console.print("\n[yellow]No changes.[/]")
        return
    console.print()
    for key, value in changes.items():
        shown = "***" if st.BY_KEY[key].kind == "secret" else value
        console.print(f"  [green]+[/] {key}={shown}")
    for key in sorted(removals):
        console.print(f"  [red]-[/] {key}")
    if not q.confirm(f"Save these changes to {output}?", default=True).ask():
        console.print("[yellow]Aborted.[/]")
        raise typer.Exit(EXIT_ABORTED)
    _write_config(output, [f"{k}={v}" for k, v in changes.items()], True, remove=removals)


def _init_s3_remote(q, output: Path, updating: bool, existing_raw: dict[str, str]) -> dict[str, str]:
    from .. import rclone_config

    console.print()
    console.rule("[bold cyan]Off-site S3 Target[/]")

    ex_remote = existing_raw.get("S3_REMOTE", "s3-backup")
    remote_name = q.text("rclone remote name (S3_REMOTE)", default=ex_remote).ask() or ex_remote

    ex_bucket = existing_raw.get("S3_BUCKET", "")
    bucket = q.text("S3 bucket (S3_BUCKET)", default=ex_bucket).ask() or ex_bucket
    if not bucket:
        console.print("[yellow]Skipping S3 config (bucket required).[/]")
        return {}

    ex_prefix = existing_raw.get("S3_PREFIX", "")
    prefix = q.text("S3 key prefix (S3_PREFIX)", default=ex_prefix).ask() or ex_prefix

    ex_provider = existing_raw.get("S3_PROVIDER", "")
    provider_choice = q.select(
        "S3 provider",
        choices=[q.Choice(label, v) for label, v in rclone_config.S3_PROVIDERS],
        default=ex_provider or "",
    ).ask()
    provider_val = provider_choice.value if hasattr(provider_choice, "value") else provider_choice

    ex_region = existing_raw.get("S3_REGION", "")
    region = q.text("S3 region (S3_REGION)", default=ex_region).ask() or ex_region

    ex_endpoint = existing_raw.get("S3_ENDPOINT", "")
    endpoint = q.text("S3 endpoint (S3_ENDPOINT) [leave blank for AWS]", default=ex_endpoint).ask() or ex_endpoint

    console.print("\n  S3 credentials can be stored in rclone config or .backup file.")
    use_env_auth = q.confirm("Store keys in rclone config? (secrets will NOT be in .backup)", default=True).ask()

    ex_access = existing_raw.get("S3_ACCESS_KEY_ID", "")
    ex_secret = existing_raw.get("S3_SECRET_ACCESS_KEY", "")

    access_key = q.text("Access Key ID (S3_ACCESS_KEY_ID)", default=ex_access).ask() or ex_access
    secret_key = q.password("Secret Access Key (S3_SECRET_ACCESS_KEY)", default=ex_secret).ask() or ex_secret

    try:
        rclone_config.write_remote(
            remote_name,
            "s3",
            rclone_config.s3_options(access_key, secret_key, provider_val, region, endpoint, not use_env_auth)
        )
        console.print(f"[bold green]✓[/] rclone remote {remote_name} configured.")
    except Exception as exc:
        console.print(f"[bold red]✗[/] rclone config failed: {exc}")

    return {
        "S3_REMOTE": remote_name,
        "S3_BUCKET": bucket,
        "S3_PREFIX": prefix,
        "S3_PROVIDER": provider_val,
        "S3_REGION": region,
        "S3_ENDPOINT": endpoint,
        "S3_ACCESS_KEY_ID": access_key,
        "S3_SECRET_ACCESS_KEY": secret_key,
    }


def _init_rclone_target(
    q, existing_raw: dict[str, str], prefix: str, names: list[str], dir_prompt: str, *, must_exist: bool,
    preselected: str | None = None,
) -> dict[str, str]:
    """Collect <prefix>_REMOTE from the rclone remotes already configured on this machine."""
    from ..pull import _lsf_dirs
    from ..storage import StorageError

    ex_name, _, ex_sub = existing_raw.get(f"{prefix}_REMOTE", "").partition(":")
    name = preselected or q.select(
        "rclone remote",
        choices=[q.Choice(f"{n}:", value=n) for n in names],
        default=ex_name if ex_name in names else names[0],
    ).ask()
    if not name:
        return {}
    sub = (q.text(dir_prompt, default=ex_sub).ask() or "").strip().strip("/")
    spec = f"{name}:{sub}"

    if q.confirm("Test the connection now?", default=True).ask():
        try:
            folders = _lsf_dirs(spec, [])
        except StorageError as exc:
            if not must_exist and "not found" in str(exc).lower():
                console.print("  [green]✓ Connected.[/] The directory does not exist yet; it is created on first push.")
            else:
                console.print(f"  [bold red]✗ Connection test failed:[/] {exc}")
                if not q.confirm("Save these settings anyway?", default=False).ask():
                    return {}
        else:
            found = ", ".join(folders) if folders else "no sub-folders"
            console.print(f"  [green]✓ Connected.[/] Top-level folders: [bold]{found}[/]")

    return {f"{prefix}_REMOTE": spec}


def _collect_push_destinations(q, existing_raw: dict[str, str], names: list[str]) -> dict[str, str]:
    """Collect one or several push destinations (rclone remotes and/or local folders) into PUSH_REMOTE."""
    current = [d.strip() for d in existing_raw.get("PUSH_REMOTE", "").split("|") if d.strip()]
    dests: list[str] = []
    if current:
        console.print("  Current destinations: " + ", ".join(current))
        if q.confirm("Keep them?", default=True).ask():
            dests = list(current)

    while True:
        spec = ""
        if names:
            choices = [q.Choice(f"{n}:  (rclone remote)", value=n) for n in names]
            choices.append(q.Choice("A local folder (e.g. a OneDrive or network folder)", value=""))
            pick = q.select("Add a destination", choices=choices, default=names[0]).ask()
            if pick:
                added = _init_rclone_target(
                    q, {}, "PUSH", names, "Path inside the remote to upload into (blank = remote root)",
                    must_exist=False, preselected=pick,
                )
                spec = added.get("PUSH_REMOTE", "")
        if not spec and not (names and pick):
            hint = "Folder path, e.g. D:/OneDrive/Backups" if names else "Destination (folder or rclone name:path)"
            spec = (q.text(f"{hint}, blank to finish", default="").ask() or "").strip()
            if "|" in spec:
                console.print("  [red]A destination cannot contain '|'.[/]")
                spec = ""
            if spec:
                from ..storage import parse_remote

                folder = Path(spec).expanduser()
                if parse_remote(spec).provider == "local" and not folder.is_dir():
                    if q.confirm(f"{folder} does not exist. Create it?", default=True).ask():
                        folder.mkdir(parents=True, exist_ok=True)
                    else:
                        spec = ""
        if spec and spec not in dests:
            dests.append(spec)
        if not q.confirm("Add another destination?", default=False).ask():
            break
    return {"PUSH_REMOTE": "|".join(dests)} if dests else {}


def _collect_pull_source(q, existing_raw: dict[str, str], names: list[str]) -> dict[str, str]:
    """Collect PULL_REMOTE: an rclone remote (S3, SFTP, ...) or a local / network folder that holds the backups."""
    from ..storage import parse_remote

    current = existing_raw.get("PULL_REMOTE", "").strip()
    pick = ""
    if names:
        choices = [q.Choice(f"{n}:  (rclone remote)", value=n) for n in names]
        choices.append(q.Choice("A local or network folder", value=""))
        default = current.partition(":")[0] if current.partition(":")[0] in names else names[0]
        pick = q.select("Pull from", choices=choices, default=default).ask()
        if pick is None:
            return {}
    if pick:
        return _init_rclone_target(
            q, existing_raw, "PULL", names, "Path inside the remote (blank = remote root)",
            must_exist=True, preselected=pick,
        )

    if not names:
        console.print(
            "  [yellow]No rclone remotes found.[/] Enter a folder, or a remote as name:path "
            "(create one with [bold]rclone config[/])."
        )
    spec = (q.text(
        "Folder (e.g. D:/archive/db-backup) or rclone name:path, blank to cancel", default=current,
    ).ask() or "").strip().strip('"')
    if not spec:
        return {}
    if parse_remote(spec).provider == "local":
        folder = Path(spec).expanduser()
        if not folder.is_dir():
            console.print(f"  [yellow]Note:[/] {folder} does not exist right now; pull needs it to exist.")
            if not q.confirm("Save it anyway?", default=False).ask():
                return {}
    return {"PULL_REMOTE": spec}


def _save_remote_target(q, output: Path, prefix: str) -> None:
    from ..config import _parse_env_file
    from ..storage import list_remotes, rclone_available

    pull = prefix == "PULL"
    existing_raw = _parse_env_file(output) if output.is_file() else {}
    title = (
        "Pull source (download backups from an rclone remote or a folder)" if pull
        else "Push target (upload backups to an rclone remote)"
    )
    console.print()
    console.rule(f"[bold cyan]{title}[/]")

    names: list[str] = []
    if rclone_available():
        try:
            names = list_remotes()
        except SystemExit:  # list_remotes exits when rclone cannot list remotes
            names = []

    if pull:
        keys = _collect_pull_source(q, existing_raw, names)
    else:
        keys = _collect_push_destinations(q, existing_raw, names)

    label = "Pull source" if pull else "Push target"
    if not keys:
        console.print()
        console.print(f"[yellow]No {label.lower()} configured.[/]")
        return
    if not output.is_file():
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text("", encoding="utf-8")
    _update_config_keys(output, keys)
    console.print()
    console.print(f"[bold green]✓[/] {label} saved to [bold]{output}[/]")
    verb = "pull" if pull else "push"
    action = "download backups from" if pull else "upload backups to"
    console.print(f"  Run [bold]fuelrod-backup {verb}[/] to {action} it.")


def _save_pull_source(q, output: Path) -> None:
    _save_remote_target(q, output, "PULL")
