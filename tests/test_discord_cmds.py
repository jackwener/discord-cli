from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from click.testing import CliRunner

from discord_cli.cli import discord_cmds
from discord_cli.cli.main import cli
from discord_cli.db import MessageDB


def test_tail_fetch_once_enriches_and_stores_messages(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    async def fake_fetch_messages(client, channel_id, *, limit, after=None, before=None):
        assert channel_id == "c-1"
        assert after == "100"
        assert limit == 10
        return [
            {
                "msg_id": "101",
                "channel_id": "c-1",
                "sender_id": "u-1",
                "sender_name": "Alice",
                "content": "hello live",
                "timestamp": datetime(2026, 3, 10, 4, 0, tzinfo=timezone.utc),
            }
        ]

    monkeypatch.setattr(discord_cmds, "fetch_messages", fake_fetch_messages)

    with MessageDB() as db:
        messages, last_id, inserted = asyncio.run(
            discord_cmds._tail_fetch_once(
                object(),
                db,
                "c-1",
                after="100",
                fetch_limit=10,
                context={"channel_name": "general", "guild_name": "Dev", "guild_id": "g-1"},
                store=True,
            )
        )
        stored = db.get_latest(channel_id="c-1", limit=10)

    assert [m["msg_id"] for m in messages] == ["101"]
    assert last_id == "101"
    assert inserted == 1
    assert stored[0]["channel_name"] == "general"
    assert stored[0]["guild_name"] == "Dev"


def test_dc_tail_once_prints_snapshot(seeded_db: MessageDB, monkeypatch):
    class FakeResponse:
        status_code = 200

        @staticmethod
        def json():
            return {"id": "c-general", "name": "general", "guild_id": "g-1"}

    class FakeClient:
        async def get(self, path):
            if path == "/channels/c-general":
                return FakeResponse()
            raise AssertionError(path)

    @asynccontextmanager
    async def fake_get_client():
        yield FakeClient()

    async def fake_get_guild_info(client, guild_id):
        assert guild_id == "g-1"
        return {"id": "g-1", "name": "Dev"}

    async def fake_fetch_messages(client, channel_id, *, limit, after=None, before=None):
        assert channel_id == "c-general"
        assert limit == 2
        return [
            {
                "msg_id": "201",
                "channel_id": "c-general",
                "sender_id": "u-1",
                "sender_name": "Alice",
                "content": "live one",
                "timestamp": datetime(2026, 3, 10, 5, 0, tzinfo=timezone.utc),
            },
            {
                "msg_id": "202",
                "channel_id": "c-general",
                "sender_id": "u-2",
                "sender_name": "Bob",
                "content": "live two",
                "timestamp": datetime(2026, 3, 10, 5, 1, tzinfo=timezone.utc),
            },
        ]

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "get_guild_info", fake_get_guild_info)
    monkeypatch.setattr(discord_cmds, "fetch_messages", fake_fetch_messages)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "tail", "c-general", "--once", "-n", "2", "--no-store"])

    assert result.exit_code == 0
    assert "live one" in result.output
    assert "live two" in result.output
    assert "Watching" not in result.output


def test_dc_sync_all_discovers_channels_from_api(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    class FakeClient:
        pass

    @asynccontextmanager
    async def fake_get_client():
        yield FakeClient()

    async def fake_list_guilds(client):
        assert isinstance(client, FakeClient)
        return [{"id": "g-1", "name": "Dev", "owner": False}]

    async def fake_list_channels(client, guild_id):
        assert guild_id == "g-1"
        return [{"id": "c-1", "name": "general", "type": 0, "position": 1}]

    async def fake_fetch_messages(client, channel_id, *, limit, after=None, before=None):
        assert channel_id == "c-1"
        assert after is None
        return [
            {
                "msg_id": "101",
                "channel_id": "c-1",
                "sender_id": "u-1",
                "sender_name": "Alice",
                "content": "bootstrapped",
                "timestamp": datetime(2026, 3, 10, 5, 0, tzinfo=timezone.utc),
            }
        ]

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "list_guilds", fake_list_guilds)
    monkeypatch.setattr(discord_cmds, "list_channels", fake_list_channels)
    monkeypatch.setattr(discord_cmds, "fetch_messages", fake_fetch_messages)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "sync-all", "-n", "50"])

    assert result.exit_code == 0
    assert "Discovered 1 channels across 1 guilds" in result.output
    assert "+1" in result.output

    with MessageDB() as db:
        stored = db.get_latest(channel_id="c-1", limit=10)

    assert [msg["msg_id"] for msg in stored] == ["101"]
    assert stored[0]["guild_name"] == "Dev"
    assert stored[0]["channel_name"] == "general"


@asynccontextmanager
async def _fake_get_client():
    yield object()


def test_dc_send_writes_and_stores_locally(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    async def fake_send_message(client, channel_id, content, files=None):
        assert channel_id == "c-1"
        assert content == "hello world"
        return {
            "msg_id": "555",
            "channel_id": "c-1",
            "sender_id": "u-me",
            "sender_name": "Me",
            "content": "hello world",
            "timestamp": datetime(2026, 3, 10, 4, 0, tzinfo=timezone.utc),
        }

    monkeypatch.setattr(discord_cmds, "get_client", _fake_get_client)
    monkeypatch.setattr(discord_cmds, "send_message", fake_send_message)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "send", "c-1", "hello world", "--yes"])

    assert result.exit_code == 0
    with MessageDB() as db:
        stored = db.get_latest(channel_id="c-1", limit=10)
    assert [m["msg_id"] for m in stored] == ["555"]
    assert stored[0]["content"] == "hello world"


def test_dc_send_with_file_forwards_attachment(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))
    image = tmp_path / "pic.png"
    image.write_bytes(b"\x89PNG\r\n\x1a\nFAKE")

    captured = {}

    async def fake_send_message(client, channel_id, content, files=None):
        captured["files"] = files
        return {
            "msg_id": "556",
            "channel_id": "c-1",
            "sender_id": "u-me",
            "sender_name": "Me",
            "content": content,
            "timestamp": datetime(2026, 3, 10, 4, 0, tzinfo=timezone.utc),
        }

    monkeypatch.setattr(discord_cmds, "get_client", _fake_get_client)
    monkeypatch.setattr(discord_cmds, "send_message", fake_send_message)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "send", "c-1", "", "--file", str(image), "--yes"])

    assert result.exit_code == 0
    assert captured["files"] is not None
    assert [p.name for p in captured["files"]] == ["pic.png"]


def test_dc_send_rejects_empty_message(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    calls = {"n": 0}

    async def fake_send_message(client, channel_id, content, files=None):
        calls["n"] += 1
        return {}

    monkeypatch.setattr(discord_cmds, "get_client", _fake_get_client)
    monkeypatch.setattr(discord_cmds, "send_message", fake_send_message)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "send", "c-1", "--yes"])

    assert result.exit_code == 1
    assert calls["n"] == 0  # never reached the API


def test_dc_send_refuses_without_yes_when_non_interactive(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    calls = {"n": 0}

    async def fake_send_message(client, channel_id, content, files=None):
        calls["n"] += 1
        return {}

    monkeypatch.setattr(discord_cmds, "get_client", _fake_get_client)
    monkeypatch.setattr(discord_cmds, "send_message", fake_send_message)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "send", "c-1", "hello world"])

    assert result.exit_code == 1
    assert calls["n"] == 0  # never reached the API


def test_dc_delete_removes_local_row(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "777",
                    "channel_id": "c-1",
                    "sender_id": "u-me",
                    "sender_name": "Me",
                    "content": "to be deleted",
                    "timestamp": datetime(2026, 3, 10, 4, 0, tzinfo=timezone.utc),
                }
            ]
        )

    async def fake_delete_message(client, channel_id, message_id):
        assert (channel_id, message_id) == ("c-1", "777")
        return None

    monkeypatch.setattr(discord_cmds, "get_client", _fake_get_client)
    monkeypatch.setattr(discord_cmds, "delete_message", fake_delete_message)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "delete", "c-1", "777", "--yes"])

    assert result.exit_code == 0
    with MessageDB() as db:
        assert db.count(channel_id="c-1") == 0
