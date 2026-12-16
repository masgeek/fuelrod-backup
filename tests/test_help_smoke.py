"""Every command and command group renders --help (catches broken registration after a refactor)."""

from __future__ import annotations

import pytest
import typer.main
from typer.testing import CliRunner

from fuelrod_backup import cli


def _paths():
    """(command path) for every registered command and group, hidden ones included."""
    click_app = typer.main.get_command(cli.app)
    out: list[tuple[str, ...]] = [()]

    def walk(cmd, prefix):
        for name, sub in getattr(cmd, "commands", {}).items():
            out.append((*prefix, name))
            walk(sub, (*prefix, name))

    walk(click_app, ())
    return out


@pytest.mark.parametrize("path", _paths(), ids=lambda p: " ".join(p) or "(root)")
def test_help_renders(path):
    result = CliRunner().invoke(cli.app, [*path, "--help"])
    assert result.exit_code == 0, result.output
    assert "Usage" in result.output


def test_config_discovery_cannot_see_the_developers_files():
    from fuelrod_backup.config import user_config_dir

    assert not (user_config_dir() / ".backup").exists()
