from __future__ import annotations

import asyncio
import json

import httpx

from discord_cli.client import (
    _parse_message,
    delete_message,
    edit_message,
    get_client,
    send_message,
)


def _mock_client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url="https://discord.com/api/v10",
        transport=httpx.MockTransport(handler),
    )


def _base_msg(**overrides) -> dict:
    msg = {
        "id": "101",
        "author": {"id": "u-1", "username": "alice", "global_name": "Alice"},
        "timestamp": "2026-03-10T04:00:00+00:00",
        "content": "",
        "attachments": [],
        "embeds": [],
    }
    msg.update(overrides)
    return msg


def test_parse_message_preserves_attachment_url():
    msg = _base_msg(
        content="check this",
        attachments=[{"filename": "screenshot.png", "url": "https://cdn.example/screenshot.png"}],
    )

    parsed = _parse_message(msg, "c-1")

    assert (
        parsed["content"]
        == "check this\n[attachment: screenshot.png](https://cdn.example/screenshot.png)"
    )


def test_parse_message_falls_back_to_proxy_url():
    msg = _base_msg(
        attachments=[{"filename": "clip.mp4", "proxy_url": "https://media.example/clip.mp4"}],
    )

    parsed = _parse_message(msg, "c-1")

    assert parsed["content"] == "[attachment: clip.mp4](https://media.example/clip.mp4)"


def test_parse_message_attachment_without_url_keeps_placeholder():
    msg = _base_msg(attachments=[{"filename": "ghost.bin"}])

    parsed = _parse_message(msg, "c-1")

    assert parsed["content"] == "[attachment: ghost.bin]"


def _created_message_response(content: str) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "id": "999",
            "channel_id": "c-1",
            "author": {"id": "u-me", "username": "me", "global_name": "Me"},
            "timestamp": "2026-03-10T04:00:00+00:00",
            "content": content,
            "attachments": [],
            "embeds": [],
        },
    )


def test_send_message_posts_content():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return _created_message_response("hi there")

    async def run():
        async with _mock_client(handler) as client:
            return await send_message(client, "c-1", "hi there")

    msg = asyncio.run(run())

    assert seen["method"] == "POST"
    assert seen["path"] == "/api/v10/channels/c-1/messages"
    assert seen["body"] == {"content": "hi there"}
    assert msg["msg_id"] == "999"
    assert msg["sender_name"] == "Me"
    assert msg["content"] == "hi there"


def test_edit_message_patches_content():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return _created_message_response("edited body")

    async def run():
        async with _mock_client(handler) as client:
            return await edit_message(client, "c-1", "999", "edited body")

    msg = asyncio.run(run())

    assert seen["method"] == "PATCH"
    assert seen["path"] == "/api/v10/channels/c-1/messages/999"
    assert seen["body"] == {"content": "edited body"}
    assert msg["content"] == "edited body"


def test_delete_message_returns_none_on_204():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        return httpx.Response(204)

    async def run():
        async with _mock_client(handler) as client:
            return await delete_message(client, "c-1", "999")

    result = asyncio.run(run())

    assert result is None
    assert seen["method"] == "DELETE"
    assert seen["path"] == "/api/v10/channels/c-1/messages/999"


def test_send_message_with_file_uses_multipart(tmp_path):
    image = tmp_path / "pic.png"
    image.write_bytes(b"\x89PNG\r\n\x1a\nFAKEDATA")
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["content_type"] = request.headers.get("content-type", "")
        seen["body"] = request.content
        return _created_message_response("look at this")

    async def run():
        async with _mock_client(handler) as client:
            return await send_message(client, "c-1", "look at this", files=[image])

    msg = asyncio.run(run())

    assert seen["method"] == "POST"
    assert seen["content_type"].startswith("multipart/form-data")
    assert b"payload_json" in seen["body"]
    assert b"pic.png" in seen["body"]
    assert b"\x89PNG" in seen["body"]
    assert msg["content"] == "look at this"


def test_get_client_omits_default_content_type(monkeypatch):
    """A hardcoded application/json default would break multipart uploads."""
    monkeypatch.setenv("DISCORD_TOKEN", "test-token")

    async def run():
        async with get_client() as client:
            return client.headers.get("content-type")

    assert asyncio.run(run()) is None
