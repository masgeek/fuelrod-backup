"""Small file helpers shared by backup/restore code."""

from __future__ import annotations

import gzip
import shutil
import tempfile
from pathlib import Path


def gunzip_to_temp(src: Path, suffix: str = ".dump") -> Path:
    """Stream-decompress *src* into a temp file and return its path (caller deletes it)."""
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp_file:
        tmp = Path(tmp_file.name)
    try:
        with gzip.open(src, "rb") as f_in, tmp.open("wb") as f_out:
            shutil.copyfileobj(f_in, f_out)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return tmp


# Windows cloud-file attributes: a placeholder whose content downloads from the cloud the first time it is read
# (Google Drive for Desktop "online only", OneDrive "Files On-Demand").
_ONLINE_ONLY = 0x400000 | 0x40000 | 0x1000  # RECALL_ON_DATA_ACCESS | RECALL_ON_OPEN | OFFLINE


def is_online_only(path: Path) -> bool:
    """True when *path* is a cloud placeholder (reading it downloads it first). Always False off Windows."""
    try:
        attrs = getattr(path.stat(), "st_file_attributes", 0)
    except OSError:
        return False
    return bool(attrs & _ONLINE_ONLY)


def human_size(num_bytes: int | float) -> str:
    """Format a byte count as B / KB / MB / GB / TB (1024-based), e.g. ``1.5 GB``."""
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{int(size)} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def find_empty_dirs(root: Path, ignore: frozenset[Path] | set[Path] = frozenset()) -> list[Path]:
    """
    The directories under *root* that :func:`remove_empty_dirs` would delete, without deleting anything.

    Files listed in *ignore* count as already gone, so a preview can include the folders a purge is about to empty.
    """
    import os

    empty: set[Path] = set()
    found: list[Path] = []
    for current, dirs, files in os.walk(root, topdown=False):
        path = Path(current)
        if path == Path(root):
            continue
        if all((path / f) in ignore for f in files) and all((path / d) in empty for d in dirs):
            empty.add(path)
            found.append(path)
    return found


def remove_empty_dirs(root: Path) -> list[Path]:
    """
    Delete directories under *root* that hold nothing (also ones that only held other empty folders).

    *root* itself is never removed. A folder with any file in it — hidden state files included — stays.
    Returns the removed paths, deepest first.
    """
    import os

    removed: list[Path] = []
    for current, _dirs, _files in os.walk(root, topdown=False):
        path = Path(current)
        if path == Path(root):
            continue
        try:
            path.rmdir()  # only succeeds when empty
        except OSError:
            continue
        removed.append(path)
    return removed


def human_file_size(path: Path) -> str:
    """``human_size`` of the file at *path*."""
    return human_size(path.stat().st_size)
