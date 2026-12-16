"""`verify --missing`: is anything absent from the backups? (verify itself asks whether what is there is intact)"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from pathlib import Path

from rich.console import Console
from rich.table import Table

from .config import Config
from .notify import EXIT_OK, EXIT_VERIFY_FAILED
from .output import emit, json_enabled, register
from .verify import _files_in

console = register(Console())

FAIL, WARN = "fail", "warn"
_STAMP = re.compile(r"_(\d{8}_\d{6})")
_STATE_FILE = ".incremental_state.json"
DEFAULT_MAX_AGE = 2 * 86400  # a daily backup that is older than this has been skipped at least once


@dataclass
class Finding:
    database: str
    severity: str  # fail | warn
    what: str  # short label: "no backup", "manifest", "chain base", ...
    detail: str

    def to_dict(self) -> dict:
        return {"database": self.database, "severity": self.severity, "what": self.what, "detail": self.detail}


def _age(seconds: float) -> str:
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds >= size:
            return f"{int(seconds // size)}{unit}"
    return f"{int(seconds)}s"


def check_folder(db: str, db_dir: Path, cfg: Config, *, now: float | None = None,
                 max_age: int = DEFAULT_MAX_AGE) -> list[Finding]:
    """What is absent from one database's backup folder, judged from the files alone."""
    now = time.time() if now is None else now
    if not db_dir.is_dir():
        return [Finding(db, FAIL, "no backup", "there is no backup folder for this database")]
    artifacts = sorted(_files_in(db_dir), key=lambda p: p.stat().st_mtime)
    if not artifacts:
        return [Finding(db, FAIL, "no backup", f"{db_dir.name}/ holds no backup files")]

    found: list[Finding] = []
    newest = artifacts[-1]
    if max_age > 0 and now - newest.stat().st_mtime > max_age:
        age = _age(now - newest.stat().st_mtime)
        found.append(Finding(db, WARN, "stale", f"newest backup {newest.name} is {age} old"))
    for path in artifacts:
        if path.stat().st_size == 0:
            found.append(Finding(db, FAIL, "empty file", f"{path.name} is 0 bytes"))
        stamp = _STAMP.search(path.name)
        if stamp and not (db_dir / f"manifest_{stamp.group(1)}.txt").is_file():
            found.append(Finding(db, WARN, "manifest", f"manifest_{stamp.group(1)}.txt is missing for {path.name}"))
    found.extend(_chain_findings(db, db_dir, cfg))
    return found


def _chain_findings(db: str, db_dir: Path, cfg: Config) -> list[Finding]:
    """An incremental chain needs its base and every increment it lists."""
    state_path = db_dir / _STATE_FILE
    if not state_path.is_file():
        return []
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return [Finding(db, FAIL, "chain state", f"{_STATE_FILE} cannot be read")]
    if not isinstance(state, dict):
        return [Finding(db, FAIL, "chain state", f"{_STATE_FILE} is not a chain record")]
    found: list[Finding] = []
    base = state.get("base")
    if base and not (db_dir / base).is_file():
        # With PUSH_DELETE_LOCAL the base may only live on the destination now; restoring then needs a pull first.
        severity = WARN if cfg.push_delete_local else FAIL
        extra = " (deleted after the push? `pull` it before restoring)" if cfg.push_delete_local else ""
        found.append(Finding(db, severity, "chain base", f"the chain's base {base} is not on disk{extra}"))
    for name in state.get("increments") or []:
        if not (db_dir / name).is_file():
            severity = WARN if cfg.push_delete_local else FAIL
            found.append(Finding(db, severity, "increment", f"increment {name} of the current chain is not on disk"))
    return found


def check_engine(cfg: Config, adapter, databases: list[str] | None, *, now: float | None = None,
                 max_age: int = DEFAULT_MAX_AGE) -> tuple[list[Finding], str | None]:
    """Every database the backup should cover, plus any extra folder; the note says if the server was unreachable."""
    from .backup import _resolve_databases

    root = Path(cfg.backup_dir)
    note: str | None = None
    expected: list[str] = []
    try:
        expected, problem = _resolve_databases(list(databases) if databases else None, cfg, adapter)
        if problem:
            note = problem
    except Exception as exc:  # noqa: BLE001 — without the server we can still judge the files
        first = str(exc).strip().splitlines()[0][:140] if str(exc).strip() else type(exc).__name__
        note = f"could not ask the server which databases exist ({first}); only the files were checked"
        on_disk = sorted(p.name for p in root.iterdir() if p.is_dir()) if root.is_dir() else []
        expected = [d for d in on_disk if not databases or d in databases]

    findings: list[Finding] = []
    for db in expected:
        found = check_folder(db, root / db, cfg, now=now, max_age=max_age)
        if cfg.incremental and (not cfg.incremental_databases or db in cfg.incremental_databases):
            folder = root / db
            if folder.is_dir() and any(_files_in(folder)) and not (folder / _STATE_FILE).is_file():
                found.append(Finding(db, WARN, "chain state", "incremental is on but no chain has been started"))
        findings.extend(found)
    return findings, note


def run_missing(cfg: Config, *, databases: list[str] | None = None, max_age: int = DEFAULT_MAX_AGE) -> int:
    """Print what is missing from the backups. Exit 3 when something is, 0 otherwise (warnings do not fail)."""
    from .adapters import get_adapter

    findings, note = check_engine(cfg, get_adapter(cfg), databases, max_age=max_age)
    failed = [f for f in findings if f.severity == FAIL]
    if json_enabled():
        emit({
            "command": "verify", "mode": "missing", "engine": cfg.db_type.value,
            "status": "fail" if failed else "ok", "note": note,
            "findings": [f.to_dict() for f in findings],
        })
    else:
        if note:
            console.print(f"[yellow]{note}[/]")
        if not findings:
            console.print(f"[green]✓ Nothing is missing from the {cfg.db_type.value} backups.[/]")
        else:
            table = Table(show_header=True, header_style="bold")
            for col in ("", "Database", "Missing", "Detail"):
                table.add_column(col, overflow="fold")
            for f in findings:
                table.add_row("[red]✗[/]" if f.severity == FAIL else "[yellow]![/]", f.database, f.what, f.detail)
            console.print(table)
            console.print(f"  [red]{len(failed)} missing[/]  [yellow]{len(findings) - len(failed)} warning(s)[/]")
    return EXIT_VERIFY_FAILED if failed else EXIT_OK
