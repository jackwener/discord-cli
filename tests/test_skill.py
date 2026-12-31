from __future__ import annotations

import io
import tarfile

from click.testing import CliRunner

from discord_cli.cli.main import cli


def test_skill_print_show_export():
    runner = CliRunner()
    result = runner.invoke(cli, ["--skill"])
    assert result.exit_code == 0
    assert result.output.startswith("---\nname: discord-cli")

    result = runner.invoke(cli, ["--skill", "show", "references/schema.md"])
    assert result.exit_code == 0 and result.output

    result = runner.invoke(cli, ["--skill", "show", "nope.md"])
    assert result.exit_code == 2

    result = runner.invoke(cli, ["--skill", "export"])
    assert result.exit_code == 0
    with tarfile.open(fileobj=io.BytesIO(result.stdout_bytes)) as tar:
        names = tar.getnames()
    assert "discord-cli/SKILL.md" in names
    assert "discord-cli/references/schema.md" in names


def test_skill_only_at_top_level():
    result = CliRunner().invoke(cli, ["status", "--skill"])
    assert result.exit_code == 2


def test_help_mentions_skill():
    result = CliRunner().invoke(cli, ["--help"])
    assert "--skill" in result.output
    assert "discord --skill export" in result.output

