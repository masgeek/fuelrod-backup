"""Cronitor monitoring (https://cronitor.io) for scheduled runs, via its telemetry API.

``fr-bkp exec <monitor-key> -- <command…>`` pings Cronitor when the command starts, then reports
``complete`` or ``fail`` with the exit code, the run time and the last output line — the same idea as the
``cronitor exec`` wrapper, without installing anything. Monitors are created automatically by Cronitor on the
first ping of a new key. Pings are best-effort: a network problem never changes the job's own result.

``schedule --cronitor`` wraps every generated entry in ``exec`` with a monitor key per job and engine
(``fuelrod-backup-<job>[-<engine>]``), so cron / Task Scheduler runs are watched for missed and failed runs.
"""

from __future__ import annotations

import re
import socket
import urllib.error
import urllib.parse
import urllib.request
import uuid

DEFAULT_URL = "https://cronitor.link"
TIMEOUT = 10
_KEY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\-]{0,127}$")


def valid_key(key: str) -> bool:
    return bool(_KEY.match(key))


def monitor_key(job: str, engine: str | None = None) -> str:
    """Default monitor key of a scheduled entry: ``fuelrod-backup-<job>[-<engine>]``."""
    return f"fuelrod-backup-{job}" + (f"-{engine}" if engine else "")


def ping_url(api_key: str, key: str, state: str, base_url: str = DEFAULT_URL, **params: object) -> str:
    """Telemetry URL for *state* (``run`` | ``complete`` | ``fail``)."""
    query = {"state": state, "host": socket.gethostname()}
    query.update({k: str(v) for k, v in params.items() if v not in (None, "")})
    return (
        f"{base_url.rstrip('/')}/p/{urllib.parse.quote(api_key, safe='')}/{urllib.parse.quote(key, safe='')}"
        f"?{urllib.parse.urlencode(query)}"
    )


def ping(
    api_key: str,
    key: str,
    state: str,
    *,
    base_url: str = DEFAULT_URL,
    series: str | None = None,
    status_code: int | None = None,
    duration: float | None = None,
    message: str | None = None,
) -> str | None:
    """Send one ping. Returns an error text, or None when it was delivered."""
    if not valid_key(key):
        return f"invalid Cronitor monitor key {key!r}"
    url = ping_url(
        api_key, key, state, base_url, series=series, status_code=status_code,
        metric=f"duration:{duration:.1f}" if duration is not None else None,
        message=(message or "")[:900],
    )
    if not url.lower().startswith(("http://", "https://")):
        return "unsupported Cronitor URL scheme"
    try:
        with urllib.request.urlopen(url, timeout=TIMEOUT) as response:  # noqa: S310 — scheme checked above
            if response.status >= 400:
                return f"Cronitor returned HTTP {response.status}"
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return f"Cronitor ping failed: {exc}"
    return None


def new_series() -> str:
    """Id that ties the ``run`` ping to its ``complete`` / ``fail`` ping."""
    return uuid.uuid4().hex
