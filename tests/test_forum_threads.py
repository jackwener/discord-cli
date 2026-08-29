from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from click.testing import CliRunner

from discord_cli.cli import discord_cmds
from discord_cli.cli.main import cli
from discord_cli.client import (
    FORUM_CHANNEL_TYPE,
    classify_channels,
    list_active_threads,
    partition_search_hits,
    sweep_forum_threads,
)


def test_classify_channels_identifies_forums_and_known_ids():
    channels = [
        {"id": "100", "name": "general", "type": 0},
        {"id": "200", "name": "community-forum", "type": FORUM_CHANNEL_TYPE},
        {"id": "300", "name": "media-showcase", "type": 16},
    ]

    result = classify_channels(channels)

    assert set(result["known"].keys()) == {"100", "200", "300"}
    assert [f["name"] for f in result["forums"]] == ["community-forum", "media-showcase"]


def test_partition_search_hits_separates_thread_hits():
    known = {"100": "general", "200": "forum"}
    hits = [
        {"channel_id": "100", "content": "channel msg"},
        {"channel_id": "9001", "content": "thread post"},
    ]

    parts = partition_search_hits(hits, known)

    assert len(parts["in_channel"]) == 1
    assert parts["in_channel"][0]["channel_id"] == "100"
    assert len(parts["in_thread"]) == 1
    assert parts["in_thread"][0]["channel_id"] == "9001"


def test_list_active_threads_filtering():
    class FakeClient:
        pass

    async def run():
        threads_data = {
            "threads": [
                {
                    "id": "9001",
                    "name": "thread 1",
                    "parent_id": "200",
                    "guild_id": "g-1",
                    "type": 11,
                    "message_count": 5,
                    "member_count": 2,
                    "thread_metadata": {"archived": False, "create_timestamp": "2026-08-01T00:00:00"},
                },
                {
                    "id": "9002",
                    "name": "thread 2",
                    "parent_id": "300",
                    "guild_id": "g-1",
                    "type": 11,
                    "message_count": 10,
                    "member_count": 4,
                    "thread_metadata": {"archived": False, "create_timestamp": "2026-08-02T00:00:00"},
                },
            ]
        }

        async def fake_get(client, path, **params):
            assert path == "/guilds/g-1/threads/active"
            return threads_data

        discord_cmds_module = __import__("discord_cli.client", fromlist=["_get"])
        saved_get = discord_cmds_module._get
        discord_cmds_module._get = fake_get
        try:
            # All threads
            all_t = await list_active_threads(FakeClient(), "g-1")
            assert len(all_t) == 2
            assert all_t[0]["id"] == "9002"  # newer first

            # Filtered by parent forum
            forum_t = await list_active_threads(FakeClient(), "g-1", channel_id="200")
            assert len(forum_t) == 1
            assert forum_t[0]["id"] == "9001"
        finally:
            discord_cmds_module._get = saved_get

    asyncio.run(run())


def test_sweep_forum_threads_report(monkeypatch):
    channels = [
        {"id": "100", "name": "general", "type": 0},
        {"id": "200", "name": "help-forum", "type": FORUM_CHANNEL_TYPE},
    ]

    async def fake_list_channels(client, guild_id):
        return channels

    async def fake_search(client, guild_id, query, limit=25):
        if query == "bug":
            return [
                {"channel_id": "100", "timestamp": "2026-08-01T00:00:00", "content": "general bug"},
                {
                    "channel_id": "9001",
                    "timestamp": "2026-08-05T00:00:00",
                    "content": "thread bug content",
                    "sender_name": "Alice",
                },
            ]
        return []

    client_mod = __import__("discord_cli.client", fromlist=["list_channels", "search_guild_messages"])
    monkeypatch.setattr(client_mod, "list_channels", fake_list_channels)
    monkeypatch.setattr(client_mod, "search_guild_messages", fake_search)

    async def run():
        report = await sweep_forum_threads(object(), "g-1", ["bug", "docs"], limit=25)
        assert report["channel_count"] == 2
        assert len(report["forum_channels"]) == 1
        assert report["threads_discovered"] == 1
        assert report["threads"][0]["thread_id"] == "9001"
        assert report["queries"]["bug"]["hits"] == 2
        assert report["queries"]["bug"]["in_thread"] == 1
        assert "content" not in report["queries"]["bug"]["samples"][0]
        assert "not inactive" in report["note"].lower()

        # With text inclusion
        report_text = await sweep_forum_threads(object(), "g-1", ["bug"], include_text=True)
        assert report_text["queries"]["bug"]["samples"][0]["content"] == "thread bug content"

    asyncio.run(run())


def test_dc_threads_cli(monkeypatch):
    class FakeClient:
        pass

    @asynccontextmanager
    async def fake_get_client():
        yield FakeClient()

    async def fake_resolve_guild_id(client, guild):
        return "g-1"

    async def fake_list_active_threads(client, guild_id, *, channel_id=None):
        return [
            {
                "id": "9001",
                "name": "support thread",
                "parent_id": "200",
                "message_count": 3,
                "create_timestamp": "2026-08-01T12:00:00",
            }
        ]

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "resolve_guild_id", fake_resolve_guild_id)
    monkeypatch.setattr(discord_cmds, "list_active_threads", fake_list_active_threads)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "threads", "g-1"])

    assert result.exit_code == 0
    assert "support thread" in result.output
    assert "9001" in result.output

    # Structured YAML
    yaml_res = runner.invoke(cli, ["dc", "threads", "g-1", "--yaml"])
    assert yaml_res.exit_code == 0
    assert "ok: true" in yaml_res.output
    assert "support thread" in yaml_res.output


def test_dc_sweep_cli(monkeypatch):
    class FakeClient:
        pass

    @asynccontextmanager
    async def fake_get_client():
        yield FakeClient()

    async def fake_resolve_guild_id(client, guild):
        return "g-1"

    async def fake_sweep(client, guild_id, queries, *, limit=25, read_threads=0, include_text=False):
        return {
            "guild_id": guild_id,
            "channel_count": 5,
            "forum_channels": [{"id": "200", "name": "forum"}],
            "threads_discovered": 1,
            "queries": {"release": {"hits": 1, "in_thread": 1, "samples": []}},
            "threads": [{"thread_id": "9001", "hits": 1, "newest": "2026-08-01T00:00:00"}],
            "note": "Forum channels hold no linear messages",
        }

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "resolve_guild_id", fake_resolve_guild_id)
    monkeypatch.setattr(discord_cmds, "sweep_forum_threads", fake_sweep)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "sweep", "g-1", "release"])

    assert result.exit_code == 0
    assert "Forum Sweep Report for Guild g-1" in result.output
    assert "Threads Discovered: 1" in result.output


def test_dc_history_forum_channel_notice(monkeypatch):
    class FakeClient:
        pass

    @asynccontextmanager
    async def fake_get_client():
        yield FakeClient()

    async def fake_fetch_channel_context(client, channel):
        return {
            "channel_name": "help-forum",
            "guild_name": "Dev",
            "guild_id": "g-1",
            "channel_type": FORUM_CHANNEL_TYPE,
            "is_forum": True,
        }

    async def fake_fetch_messages(client, channel, *, limit):
        return []

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "fetch_messages", fake_fetch_messages)
    monkeypatch.setattr(discord_cmds, "_fetch_channel_context", fake_fetch_channel_context)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "history", "200", "-n", "10"])

    assert result.exit_code == 0
    assert "Fetched 0 messages" in result.output
    assert "This channel is a Forum (type 15)" in result.output
