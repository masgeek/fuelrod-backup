"""List the rclone remotes available on this host and which settings point at each."""

from __future__ import annotations

import subprocess
from dataclasses import asdict, dataclass, field

from .config import Config
from .procenv import minimal_env
from .rclone_config import RcloneConfigError, config_path, remote_types


@dataclass
class RemoteInfo:
    name: str
    type: str = "?"
    used_by: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def _names_from_rclone(rclone: str) -> list[str] | None:
    """Remote names according to the rclone binary (covers env, encrypted and RCLONE_CONFIG remotes)."""
    try:
        result = subprocess.run(  # noqa: S603 — fixed argv, explicit minimal env
            [rclone, "listremotes"], capture_output=True, text=True, timeout=30, check=False, env=minimal_env(),
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    return [line.split(":", 1)[0] for line in result.stdout.splitlines() if line.strip()]


def _remote_of(spec: str) -> str:
    """``name:path`` -> ``name``; a plain local path has no remote."""
    head, sep, _ = spec.partition(":")
    return head if sep and len(head) > 1 else ""  # one letter is a Windows drive, not a remote


def config_references(cfg: Config) -> dict[str, list[str]]:
    """Map remote name -> the config keys that use it."""
    refs: dict[str, list[str]] = {}
    for key, value in (
        ("REMOTE", cfg.remote), ("PUSH_REMOTE", cfg.push_remote),
        ("PULL_REMOTE", cfg.pull_remote), ("S3_REMOTE", cfg.s3_remote),
    ):
        name = _remote_of(value) if key != "S3_REMOTE" else value.strip()
        if name:
            refs.setdefault(name, []).append(key)
    return refs


def collect(cfg: Config, rclone: str | None) -> tuple[list[RemoteInfo], str]:
    """Return (remotes, source) where source says where the names came from."""
    try:
        types = remote_types()
    except RcloneConfigError:
        types = {}
    names = _names_from_rclone(rclone) if rclone else None
    source = "rclone listremotes" if names is not None else f"config file {config_path()}"
    if names is None:
        names = list(types)
    refs = config_references(cfg)
    infos = [RemoteInfo(n, types.get(n, "?"), refs.get(n, [])) for n in names]
    # A configured remote that rclone does not know is worth showing, not hiding.
    known = {i.name for i in infos}
    infos += [RemoteInfo(n, "missing", keys) for n, keys in refs.items() if n not in known]
    return infos, source
