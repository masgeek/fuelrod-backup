"""Interactive choice of what `pull` downloads: which databases, and which of their backups."""

from __future__ import annotations

import time
from dataclasses import dataclass

from .fileutil import human_size
from .quota import RemoteFile
from .storage import select_latest

# How many files the "pick individual files" list shows per database before it is cut off.
_MAX_PICK_PER_DB = 25


@dataclass
class Selection:
    """What the user chose. ``folders`` are ``engine/database`` labels; None means every folder."""

    folders: set[str] | None = None
    latest: int | None = None
    only: set[str] | None = None  # exact ``engine/database/file`` paths, when individual files were picked
    count: int = 0
    size: int = 0


def _group(files: list[RemoteFile]) -> dict[str, list[RemoteFile]]:
    """Files by their ``engine/database`` folder; a path without such a folder is left out of the picker."""
    groups: dict[str, list[RemoteFile]] = {}
    for f in files:
        parts = f.path.split("/")
        if len(parts) >= 3:
            groups.setdefault(f"{parts[0]}/{parts[1]}", []).append(f)
    return dict(sorted(groups.items()))


def _age(mtime: float) -> str:
    days = (time.time() - mtime) / 86400
    return "today" if days < 1 else f"{days:.0f}d ago"


def _artifacts(files: list[RemoteFile]) -> list[RemoteFile]:
    return [f for f in files if not f.name.startswith("manifest_") and not f.name.startswith(".")]


def choose(files: list[RemoteFile], q) -> Selection | None:
    """
    Ask what to download from *files* (the server's whole listing). Returns None when the user cancels.

    Everything is a plain prompt on top of the listing, so a remote with hundreds of backups can be narrowed
    to the newest one of a few databases in three questions.
    """
    groups = _group(files)
    if not groups:
        return Selection(count=len(files), size=sum(f.size for f in files))

    total = sum(f.size for f in files)
    scope = q.select(
        f"What do you want to pull? ({len(groups)} database folder(s), {len(files)} file(s), {human_size(total)})",
        choices=[
            q.Choice("Everything on the server", value="all"),
            q.Choice("Only some databases…", value="some"),
            q.Choice("Cancel", value="cancel"),
        ],
    ).ask()
    if scope in (None, "cancel"):
        return None

    folders: set[str] | None = None
    if scope == "some":
        picked = q.checkbox(
            "Databases to pull",
            choices=[
                q.Choice(
                    f"{label}  ({len(_artifacts(rows))} backup(s), {human_size(sum(r.size for r in rows))}, "
                    f"newest {_age(max(r.mtime for r in rows))})",
                    value=label, checked=False,
                )
                for label, rows in groups.items()
            ],
        ).ask()
        if not picked:
            return None
        folders = set(picked)
    chosen = {label: rows for label, rows in groups.items() if folders is None or label in folders}

    which = q.select(
        "Which backups of each?",
        choices=[
            q.Choice("The newest one (fastest)", value="1"),
            q.Choice("The newest 3", value="3"),
            q.Choice("All of them", value="all"),
            q.Choice("Let me pick individual files…", value="files"),
            q.Choice("Cancel", value="cancel"),
        ],
    ).ask()
    if which in (None, "cancel"):
        return None

    latest: int | None = None
    only: set[str] | None = None
    if which in ("1", "3"):
        latest = int(which)
        kept = [f for rows in chosen.values() for f in select_latest(rows, latest)]
    elif which == "files":
        choices = []
        for label, rows in chosen.items():
            for f in sorted(_artifacts(rows), key=lambda r: r.mtime, reverse=True)[:_MAX_PICK_PER_DB]:
                label = f"{f.path}  ({human_size(f.size)}, {_age(f.mtime)})"
                choices.append(q.Choice(label, value=f.path, checked=False))
        picked = q.checkbox("Files to pull", choices=choices).ask()
        if not picked:
            return None
        only = set(picked)
        kept = [f for rows in chosen.values() for f in rows if f.path in only]
    else:
        kept = [f for rows in chosen.values() for f in rows]

    selection = Selection(folders=folders, latest=latest, only=only, count=len(kept), size=sum(f.size for f in kept))
    ok = q.confirm(
        f"Pull about {selection.count} file(s), {human_size(selection.size)} (files you already have are skipped)?",
        default=True,
    ).ask()
    return selection if ok else None
