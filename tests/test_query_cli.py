from __future__ import annotations

import json

from click.testing import CliRunner
import yaml

from discord_cli.cli.main import cli
from discord_cli.db import MessageDB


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


def test_export_stdout_and_expanded_raw_json(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))
    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "2",
                    "channel_id": "c-1",
                    "channel_name": "general",
                    "guild_id": "g-1",
                    "guild_name": "Dev",
                    "sender_id": "u-1",
                    "sender_name": "Alice",
                    "content": "[sticker: wave]",
                    "raw_json": {"stickers": [{"name": "wave"}]},
                    "timestamp": "2026-03-10T01:00:00+00:00",
                }
            ]
        )

    runner = CliRunner()
    res_json = runner.invoke(cli, ["export", "general", "--offline", "-f", "json"])
    assert res_json.exit_code == 0
    rows = json.loads(res_json.output)
    assert isinstance(rows[0]["raw_json"], dict)
    assert rows[0]["raw_json"]["stickers"][0]["name"] == "wave"

    res_text = runner.invoke(cli, ["export", "general", "--offline", "-f", "text"])
    assert res_text.exit_code == 0
    assert "[2026-03-10T01:00:00] Alice: [sticker: wave]" in res_text.output
    assert "\x1b[" not in res_text.output


def test_export_auto_syncs(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))
    import discord_cli.cli.data as data_mod

    async def fake_sync(channel, *, limit):
        assert channel == "c-new"
        assert limit == 25
        with MessageDB() as db:
            db.insert_batch(
                [
                    {
                        "msg_id": "1",
                        "channel_id": "c-new",
                        "channel_name": "news",
                        "sender_id": "u-1",
                        "sender_name": "Alice",
                        "content": "fresh",
                        "timestamp": "2026-03-10T01:00:00+00:00",
                    }
                ]
            )
        return "c-new", 1

    monkeypatch.setattr(data_mod, "sync_channel_and_resolve", fake_sync)
    runner = CliRunner()
    res = runner.invoke(cli, ["export", "c-new", "-n", "25", "-f", "json"])
    assert res.exit_code == 0
    assert json.loads(res.output)[0]["content"] == "fresh"


def test_recent_live_syncs_single_channel(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))
    import discord_cli.cli.query as query_mod

    async def fake_sync(channel, *, limit):
        assert channel == "c-live"
        with MessageDB() as db:
            db.insert_batch(
                [
                    {
                        "msg_id": "1",
                        "channel_id": "c-live",
                        "channel_name": "live-ch",
                        "sender_id": "u-1",
                        "sender_name": "Alice",
                        "content": "live hello",
                        "timestamp": "2026-03-10T01:00:00+00:00",
                    }
                ]
            )
        return "c-live", 1

    monkeypatch.setattr(query_mod, "sync_channel_and_resolve", fake_sync)
    runner = CliRunner()
    res = runner.invoke(cli, ["recent", "-c", "c-live", "--live", "--json"])
    assert res.exit_code == 0
    data = json.loads(res.output)["data"]
    assert data[0]["content"] == "live hello"


def test_format_export_line_rich_styles_sender_reply_and_media():
    from discord_cli.cli.data import _format_export_line_rich

    line = _format_export_line_rich(
        {
            "timestamp": "2026-03-10T01:00:00+00:00",
            "sender_id": "123",
            "sender_name": "Alice",
            "reply_to_msg_id": "99",
            "content": "look\n[sticker: wave]",
        }
    )
    assert line.plain == "[2026-03-10T01:00:00] Alice (↩99): look\n[sticker: wave]"
    assert any(s.style == "dim" for s in line.spans)
    assert any(s.style == "italic yellow" for s in line.spans)
