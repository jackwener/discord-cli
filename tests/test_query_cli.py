from __future__ import annotations

import json

import yaml
from click.testing import CliRunner

from discord_cli.cli import data
from discord_cli.cli.main import cli
from discord_cli.db import MessageDB


def test_default_export_limit_is_200000():
    assert data.DEFAULT_EXPORT_LIMIT == 200_000


def test_recent_command_shows_latest_messages(seeded_db: MessageDB):
    runner = CliRunner()

    result = runner.invoke(cli, ["recent", "-n", "2"])

    assert result.exit_code == 0
    assert "second message" in result.output
    assert "third message" in result.output
    assert "first message" not in result.output


def test_recent_command_supports_json(seeded_db: MessageDB):
    runner = CliRunner()

    result = runner.invoke(cli, ["recent", "-c", "general", "-n", "2", "--json"])

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["ok"] is True
    rows = payload["data"]
    assert [row["msg_id"] for row in rows] == ["100", "101"]
    assert all(row["channel_name"] == "general" for row in rows)


def test_recent_command_auto_yaml_when_stdout_is_not_tty(seeded_db: MessageDB, monkeypatch):
    monkeypatch.setenv("OUTPUT", "auto")
    runner = CliRunner()

    result = runner.invoke(cli, ["recent", "-c", "general", "-n", "2"])

    assert result.exit_code == 0
    payload = yaml.safe_load(result.output)
    assert payload["ok"] is True
    rows = payload["data"]
    assert [row["msg_id"] for row in rows] == ["100", "101"]


def test_timeline_command_supports_json(seeded_db: MessageDB):
    runner = CliRunner()

    result = runner.invoke(cli, ["timeline", "--json"])

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["ok"] is True
    rows = payload["data"]
    assert rows
    assert rows[0]["period"] == "2026-03-10"


def test_recent_command_rejects_ambiguous_channel(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "1",
                    "channel_id": "c-general",
                    "channel_name": "general",
                    "guild_id": "g-1",
                    "guild_name": "Dev",
                    "sender_id": "u-1",
                    "sender_name": "Alice",
                    "content": "hello",
                    "timestamp": "2026-03-10T01:00:00+00:00",
                },
                {
                    "msg_id": "2",
                    "channel_id": "c-general-chat",
                    "channel_name": "general-chat",
                    "guild_id": "g-1",
                    "guild_name": "Dev",
                    "sender_id": "u-2",
                    "sender_name": "Bob",
                    "content": "world",
                    "timestamp": "2026-03-10T02:00:00+00:00",
                },
            ]
        )

    runner = CliRunner()
    result = runner.invoke(cli, ["recent", "-c", "gen"])

    assert result.exit_code != 0
    assert "ambiguous" in result.output


def test_recent_command_rejects_ambiguous_channel_yaml(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))
    monkeypatch.setenv("OUTPUT", "auto")

    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "1",
                    "channel_id": "c-general",
                    "channel_name": "general",
                    "guild_id": "g-1",
                    "guild_name": "Dev",
                    "sender_id": "u-1",
                    "sender_name": "Alice",
                    "content": "hello",
                    "timestamp": "2026-03-10T01:00:00+00:00",
                },
                {
                    "msg_id": "2",
                    "channel_id": "c-general-chat",
                    "channel_name": "general-chat",
                    "guild_id": "g-1",
                    "guild_name": "Dev",
                    "sender_id": "u-2",
                    "sender_name": "Bob",
                    "content": "world",
                    "timestamp": "2026-03-10T02:00:00+00:00",
                },
            ]
        )

    runner = CliRunner()
    result = runner.invoke(cli, ["recent", "-c", "gen", "--yaml"])

    assert result.exit_code != 0
    payload = yaml.safe_load(result.output)
    assert payload["ok"] is False
    assert payload["error"]["code"] == "channel_resolution_error"


def test_export_json_respects_default_limit(seeded_db: MessageDB, tmp_path, monkeypatch):
    monkeypatch.setattr(data, "DEFAULT_EXPORT_LIMIT", 1, raising=False)
    output = tmp_path / "messages.json"

    result = CliRunner().invoke(
        cli,
        ["export", "c-general", "--format", "json", "--output", str(output)],
    )

    assert result.exit_code == 0
    rows = json.loads(output.read_text(encoding="utf-8"))
    assert [row["msg_id"] for row in rows] == ["101"]


def test_export_yaml_respects_default_limit(seeded_db: MessageDB, tmp_path, monkeypatch):
    monkeypatch.setattr(data, "DEFAULT_EXPORT_LIMIT", 1, raising=False)
    output = tmp_path / "messages.yaml"

    result = CliRunner().invoke(
        cli,
        ["export", "c-general", "--format", "yaml", "--output", str(output)],
    )

    assert result.exit_code == 0
    rows = yaml.safe_load(output.read_text(encoding="utf-8"))
    assert [row["msg_id"] for row in rows] == ["101"]


def test_export_text_respects_default_limit(seeded_db: MessageDB, tmp_path, monkeypatch):
    monkeypatch.setattr(data, "DEFAULT_EXPORT_LIMIT", 1, raising=False)
    output = tmp_path / "messages.txt"

    result = CliRunner().invoke(
        cli,
        ["export", "c-general", "--format", "text", "--output", str(output)],
    )

    assert result.exit_code == 0
    content = output.read_text(encoding="utf-8")
    assert "second message" in content
    assert "first message" not in content


def test_export_json_streams_to_stdout(seeded_db: MessageDB):
    result = CliRunner().invoke(cli, ["export", "c-general", "--format", "json"])

    assert result.exit_code == 0
    rows = json.loads(result.stdout)
    assert [row["msg_id"] for row in rows] == ["100", "101"]


def test_export_yaml_streams_to_stdout(seeded_db: MessageDB):
    result = CliRunner().invoke(cli, ["export", "c-general", "--format", "yaml"])

    assert result.exit_code == 0
    rows = yaml.safe_load(result.stdout)
    assert [row["msg_id"] for row in rows] == ["100", "101"]


def test_export_text_streams_to_stdout(seeded_db: MessageDB, monkeypatch):
    monkeypatch.setenv("OUTPUT", "rich")

    result = CliRunner().invoke(cli, ["export", "c-general", "--format", "text"])

    assert result.exit_code == 0
    assert "first message" in result.stdout
    assert "second message" in result.stdout


def test_export_empty_json_keeps_structured_error(seeded_db: MessageDB):
    result = CliRunner().invoke(
        cli,
        ["export", "c-general", "--format", "json", "--hours", "1"],
    )

    assert result.exit_code == 1
    assert json.loads(result.stdout)["error"]["code"] == "no_messages"


def test_export_empty_file_is_not_created(seeded_db: MessageDB, tmp_path):
    output = tmp_path / "messages.json"

    result = CliRunner().invoke(
        cli,
        [
            "export",
            "c-general",
            "--format",
            "json",
            "--hours",
            "1",
            "--output",
            str(output),
        ],
    )

    assert result.exit_code == 0
    assert not output.exists()


def test_status_auto_yaml_when_stdout_is_not_tty(monkeypatch):
    monkeypatch.setenv("OUTPUT", "auto")
    monkeypatch.setenv("DISCORD_TOKEN", "token")

    class FakeResponse:
        status_code = 200

        @staticmethod
        def json():
            return {"id": "u-1", "username": "alice", "global_name": "Alice"}

    monkeypatch.setattr("httpx.get", lambda *args, **kwargs: FakeResponse())
    runner = CliRunner()

    result = runner.invoke(cli, ["status"])

    assert result.exit_code == 0
    payload = yaml.safe_load(result.output)
    assert payload["ok"] is True
    assert payload["schema_version"] == "1"
    assert payload["data"]["authenticated"] is True
    assert payload["data"]["user"]["username"] == "alice"


def test_whoami_auto_yaml_when_stdout_is_not_tty(monkeypatch):
    monkeypatch.setenv("OUTPUT", "auto")

    class FakeClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    async def fake_get_me(client):
        return {
            "id": "u-1",
            "username": "alice",
            "global_name": "Alice",
            "created_at": "2026-03-10T00:00:00+00:00",
        }

    monkeypatch.setattr("discord_cli.client.get_client", lambda: FakeClient())
    monkeypatch.setattr("discord_cli.client.get_me", fake_get_me)
    runner = CliRunner()

    result = runner.invoke(cli, ["whoami"])

    assert result.exit_code == 0
    payload = yaml.safe_load(result.output)
    assert payload["ok"] is True
    assert payload["data"]["user"]["username"] == "alice"
