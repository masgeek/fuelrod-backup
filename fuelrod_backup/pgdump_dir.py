"""pg_dump directory-format archives (``-F d -j N``) packed into a single file.

A parallel dump is a folder of per-table files, but everything downstream — retention, push, encryption,
gzip, the catalog — handles one file per backup. The folder is therefore packed into an uncompressed tar
(its table files are already compressed by pg_dump) that keeps the usual ``.dump`` name. Readers tell the
two kinds apart by their first bytes: a custom-format dump starts with ``PGDMP``, a tar has ``ustar`` at
offset 257. ``unpacked()`` hands pg_restore either the file itself or a temporary folder.
"""

from __future__ import annotations

import shutil
import tarfile
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

_CUSTOM_MAGIC = b"PGDMP"


def is_packed_directory(path: Path) -> bool:
    """Whether *path* is a packed directory-format dump rather than a custom-format one."""
    try:
        with path.open("rb") as f:
            head = f.read(512)
    except OSError:
        return False
    return not head.startswith(_CUSTOM_MAGIC) and head[257:262] == b"ustar"


def pack(directory: Path, out_file: Path) -> None:
    """Write the contents of *directory* into *out_file* as an uncompressed tar."""
    with tarfile.open(out_file, "w", format=tarfile.PAX_FORMAT) as tar:
        for child in sorted(directory.iterdir()):
            tar.add(child, arcname=child.name)


@contextmanager
def unpacked(path: Path) -> Iterator[Path]:
    """Yield what pg_restore should be given: *path* itself, or a temporary folder holding the unpacked dump."""
    if not is_packed_directory(path):
        yield path
        return
    tmp = Path(tempfile.mkdtemp(prefix="fuelrod-pgdir-"))
    try:
        with tarfile.open(path, "r") as tar:
            tar.extractall(tmp, filter="data")  # "data": no absolute paths, no links out of the folder
        yield tmp
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
