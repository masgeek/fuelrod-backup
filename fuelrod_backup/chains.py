"""Where each database's incremental chain lives: state files pushed next to the backups, and the manifest summary.

The chain state (``.incremental_state.json``: base, increments, change counters / binlog position / LSN, depth) is
needed to take the next increment, but not the base file itself. Pushing the state with every backup therefore lets
a machine that has deleted its local files (``PUSH_DELETE_LOCAL``), or a replacement machine, carry on with the
chain instead of starting over with a full dump. ``chains_from_states`` builds the same information as a compact
``chains`` section for ``manifest.json``, so ``pull`` knows exactly which files make up each chain.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from collections.abc import Iterable
from pathlib import Path

from .storage import StorageError, _run_rclone

STATE_NAME = ".incremental_state.json"


def _join(remote_path: str, *parts: str) -> str:
    tail = "/".join(parts)
    return remote_path + tail if remote_path.endswith(":") else remote_path.rstrip("/") + "/" + tail


def local_states(base_dir: Path) -> dict[str, dict]:
    """``{"engine/database": state}`` for every readable state file in the backup tree."""
    found: dict[str, dict] = {}
    base = Path(base_dir)
    if not base.is_dir():
        return found
    for path in base.glob(f"*/*/{STATE_NAME}"):
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(state, dict) and state.get("base"):
            found[f"{path.parent.parent.name}/{path.parent.name}"] = state
    return found


def chains_from_states(base_dir: Path) -> dict[str, dict]:
    """The ``chains`` section of manifest.json: ``{"engine/database": {kind, base, files, depth, ...}}``."""
    chains: dict[str, dict] = {}
    for key, state in local_states(base_dir).items():
        base = str(state["base"])
        increments = [str(n) for n in state.get("increments", []) if isinstance(n, str)]
        chains[key] = {
            "kind": str(state.get("kind", "tables")),
            "base": base,
            "files": [base, *increments],
            "depth": int(state.get("chain_depth", len(increments)) or 0),
            "generation": int(state.get("generation", 0) or 0),
            "host": str(state.get("host", "")),
            "updated": int(state.get("updated", time.time())),
        }
    return chains


def parse_chains(document: object) -> dict[str, dict]:
    """The usable entries of a manifest's ``chains`` section (anything malformed is ignored)."""
    raw = document.get("chains") if isinstance(document, dict) else None
    if not isinstance(raw, dict):
        return {}
    chains: dict[str, dict] = {}
    for key, entry in raw.items():
        if (
            isinstance(key, str) and isinstance(entry, dict) and isinstance(entry.get("base"), str)
            and isinstance(entry.get("files"), list) and all(isinstance(f, str) for f in entry["files"])
        ):
            chains[key] = entry
    return chains


def upload_states(base_dir: Path, remote_path: str, extra: list[str], keys: Iterable[str]) -> list[str]:
    """Copy the state file of each ``engine/database`` in *keys* next to its backups on the destination."""
    states = local_states(base_dir)
    done: list[str] = []
    for key in sorted(set(keys)):
        if key not in states:
            continue
        source = Path(base_dir) / key / STATE_NAME
        code, _out, _err = _run_rclone(
            ["copyto", str(source), _join(remote_path, key, STATE_NAME), *extra], timeout=300,
        )
        if code == 0:
            done.append(key)
    return done


def fetch_state(remote_path: str, extra: list[str], key: str) -> dict | None:
    """The state file the destination holds for ``engine/database`` *key*, or None."""
    try:
        code, out, _err = _run_rclone(["cat", _join(remote_path, key, STATE_NAME), *extra], timeout=60)
    except (OSError, StorageError):
        return None
    if code != 0 or not out.strip():
        return None
    try:
        state = json.loads(out)
    except ValueError:
        return None
    return state if isinstance(state, dict) and state.get("base") else None


def base_exists(remote_path: str, extra: list[str], key: str, base: str) -> bool:
    """Whether the chain's base file is on the destination (one small listing)."""
    try:
        code, out, _err = _run_rclone(["lsf", _join(remote_path, key, base), *extra], timeout=60)
    except (OSError, StorageError):
        return False
    return code == 0 and bool(out.strip())


def find_remote_state(cfg, db_dir: Path) -> dict | None:
    """
    The chain state a push destination holds for *db_dir*'s database, provided its base file is still there.

    Read-only: nothing is written locally. The newest generation across destinations wins.
    """
    from .storage import parse_remote, provider_args, resolve_destinations

    key = f"{db_dir.parent.name}/{db_dir.name}"
    best: tuple[int, dict] | None = None
    for dest in resolve_destinations(cfg):
        try:
            extra = provider_args(parse_remote(dest).provider, cfg)
        except ValueError:
            continue
        state = fetch_state(dest, extra, key)
        if state is None or not base_exists(dest, extra, key, str(state["base"])):
            continue
        generation = int(state.get("generation", 0) or 0)
        if best is None or generation > best[0]:
            best = (generation, state)
    return best[1] if best else None


def adopt_remote_state(cfg, db_dir: Path) -> dict | None:
    """No usable local chain state: take the destination's (see ``find_remote_state``) and write it to *db_dir*."""
    state = find_remote_state(cfg, db_dir)
    if state is not None:
        write_state(db_dir, state)
    return state


def write_state(db_dir: Path, state: dict) -> None:
    """Write *state* atomically, so an interrupted run never leaves a half-written sidecar."""
    db_dir.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=db_dir, suffix=".tmp")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=2)
    os.replace(tmp, db_dir / STATE_NAME)
