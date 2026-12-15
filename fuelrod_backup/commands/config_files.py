"""Config-file writers shared by the init wizards and the incremental commands (merge, never rewrite)."""

from __future__ import annotations

from pathlib import Path

from ..config import DbType
from .common import (
    console,
)


def _update_config_keys(output: Path, keys: dict[str, str], remove: set[str] | None = None) -> None:
    """
    Merge *keys* into the config file at *output* without touching anything else.

    Existing ``KEY=value`` lines (also ``export KEY=value``) are updated in place, new keys are
    appended, and every other line — comments, blank lines, keys this wizard does not manage —
    is kept exactly as it is. Keys named in *remove* are deleted.
    """
    remove = remove or set()
    new_lines: list[str] = []
    set_keys: set[str] = set()

    for line in output.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key = stripped.split("=", 1)[0].removeprefix("export ").strip()
            if key in remove:
                continue
            if key in keys:
                if key not in set_keys:  # a duplicated key keeps only its first line
                    new_lines.append(f"{key}={keys[key]}")
                    set_keys.add(key)
                continue
        new_lines.append(line)

    # Add new keys at the end
    missing = [key for key in keys if key not in set_keys]
    if missing:
        if new_lines and new_lines[-1].strip():
            new_lines.append("")
        new_lines.extend(f"{key}={keys[key]}" for key in missing)

    output.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
    try:
        output.chmod(0o600)
    except OSError:
        pass


def _write_config(output: Path, lines: list[str], updating: bool, remove: set[str] | None = None) -> None:
    """
    Save the wizard's *lines*. A new file is written in full. An existing file is merged instead:
    the wizard's keys are updated in place and everything it does not ask about (NOTIFY_*, RETENTION,
    PULL_REMOTE, PUSH_*, ENCRYPT_*, hooks, comments ...) is preserved. The previous file is kept as
    ``<name>.bak``. Keys in *remove* are deleted (for example an engine you just deselected).
    """
    import shutil

    output.parent.mkdir(parents=True, exist_ok=True)
    if output.is_file() and output.read_text(encoding="utf-8").strip():
        shutil.copy2(output, output.with_name(output.name + ".bak"))
        managed: dict[str, str] = {}
        for line in lines:
            stripped = line.strip()
            if stripped and not stripped.startswith("#") and "=" in stripped:
                key, value = stripped.split("=", 1)
                managed[key.strip()] = value
        _update_config_keys(output, managed, remove)
    else:
        output.write_text("\n".join(lines) + "\n", encoding="utf-8")
        try:
            output.chmod(0o600)
        except OSError:
            pass
    verb = "updated" if updating else "written"
    console.print(f"\n[bold green]✓[/] Config {verb}: [bold]{output}[/]")
    console.print("  [yellow]Note:[/] This file contains a plaintext password — keep it private.")
    console.print(f"\n  Verify with: [bold]fuelrod-backup test --config {output}[/]\n")


def _list_key_for(engine: str, base_key: str, raw: dict[str, str]) -> str:
    """The config key that holds *engine*'s list: PG_/MY_/MS_ form when it has its own keys, else the plain one."""
    from ..config import _ENGINE_PREFIXES, engine_list_key

    prefix = _ENGINE_PREFIXES[DbType(engine)]
    file_engine = (raw.get("DB_TYPE") or "postgres").strip().lower()
    has_own_keys = any(k.startswith(prefix) for k in raw)
    return engine_list_key(base_key, engine) if (has_own_keys or engine != file_engine) else base_key
