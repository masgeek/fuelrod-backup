"""Machine-readable output mode.

When JSON mode is on, every registered Rich console is pointed at a null
stream and commands emit a single structured document on stdout instead of
human-formatted panels. Errors that abort a run are still reported on stderr
via the normal exit-code contract.
"""

from __future__ import annotations

import json
import sys
from typing import Any, NoReturn

from rich.console import Console

_consoles: list[Any] = []
_json_mode = False


class _NullStream:
    """A file-like sink that swallows everything Rich writes."""

    def write(self, text: str) -> int:
        return len(text)

    def flush(self) -> None:
        return None

    def isatty(self) -> bool:
        return False

    def fileno(self) -> int:
        raise OSError("null stream has no file descriptor")


def register(console: Any) -> Any:
    """
    Register a Rich console so JSON mode can silence it.

    Call immediately after creating the module-level console:
        console = Console()
        register(console)
    """
    _consoles.append(console)
    if _json_mode:
        console.file = _NullStream()
    return console


def enable_json(enabled: bool = True) -> None:
    """Switch every registered console between real stdout and the null sink."""
    global _json_mode
    _json_mode = enabled
    for console in _consoles:
        console.file = _NullStream() if enabled else sys.stdout


def json_enabled() -> bool:
    return _json_mode


def emit(payload: dict[str, Any]) -> None:
    """Write one JSON document to stdout."""
    print(json.dumps(payload, indent=2, default=str))


def warn(message: str) -> None:
    """Non-fatal warning on stderr (never corrupts JSON on stdout)."""
    print(f"WARN: {message}", file=sys.stderr)


def error(message: str) -> None:
    """
    Report a fatal message.

    In JSON mode every Rich console is nulled, so errors raised through a
    module console would disappear entirely. They always go to stderr, which
    keeps stdout reserved for the single JSON document.
    """
    print(f"ERROR: {message}", file=sys.stderr)


def die(message: str) -> NoReturn:
    """
    Report a fatal message and exit with the failure code (1).

    Human mode prints a red ERROR line on a Rich console; JSON mode writes to stderr only.
    """
    if _json_mode:
        error(message)
    else:
        _error_console.print(f"[bold red]ERROR:[/] {message}")
    sys.exit(1)


def fail_step(progress, task_id, label: str, message: str) -> NoReturn:
    """Mark a progress-bar step as failed (``✗ <label>``), then :func:`die` with *message*."""
    progress.update(task_id, description=f"[red]✗ {label}[/]", total=1, completed=1)
    die(message)


_error_console = register(Console())
