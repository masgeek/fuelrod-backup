"""Ledger of what `push` has uploaded: ``BASE_DIR/.pushed.json``.

For every destination it records each uploaded file (path relative to BASE_DIR, size, time). It is what lets
local cleanup be exact — a file is deleted after a push only when the ledger says it reached the destination —
and what keeps an incremental chain usable after its base file has been deleted locally (the base is safe on
the destination, so an increment can still be taken on top of it). It is local only and never uploaded.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from collections.abc import Iterable
from pathlib import Path

LEDGER_NAME = ".pushed.json"
VERSION = 1


def _path(base_dir: Path) -> Path:
    return Path(base_dir) / LEDGER_NAME


def load(base_dir: Path) -> dict[str, dict[str, dict]]:
    """``{destination: {relative path: {"size": n, "pushed": ts}}}``; empty when absent or unreadable."""
    try:
        document = json.loads(_path(base_dir).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    destinations = document.get("destinations") if isinstance(document, dict) else None
    if document.get("version") != VERSION or not isinstance(destinations, dict):
        return {}
    return {d: files for d, files in destinations.items() if isinstance(files, dict)}


def _save(base_dir: Path, destinations: dict[str, dict[str, dict]]) -> None:
    target = _path(base_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=target.parent, suffix=".tmp")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump({"version": VERSION, "destinations": destinations}, fh, indent=1)
    os.replace(tmp, target)


def _norm(destination: str) -> str:
    return destination.strip().rstrip("/")


def record(base_dir: Path, destination: str, files: Iterable[tuple[str, int]]) -> None:
    """Note that these ``(relative path, size)`` files were uploaded to *destination*."""
    ledger = load(base_dir)
    entry = ledger.setdefault(_norm(destination), {})
    now = int(time.time())
    for rel, size in files:
        entry[rel] = {"size": int(size), "pushed": now}
    _save(base_dir, ledger)


def is_pushed(base_dir: Path, rel: str, size: int | None = None, destination: str | None = None) -> bool:
    """Whether *rel* reached *destination* (any destination when None), with the same size when given."""
    ledger = load(base_dir)
    places = [ledger.get(_norm(destination), {})] if destination else list(ledger.values())
    return any(
        rel in files and (size is None or files[rel].get("size") == size) for files in places
    )


def unpushed(base_dir: Path, files: Iterable[tuple[str, int]]) -> list[str]:
    """The relative paths among *files* that no destination has received."""
    ledger = load(base_dir)
    return [
        rel for rel, size in files
        if not any(rel in f and f[rel].get("size") == size for f in ledger.values())
    ]
