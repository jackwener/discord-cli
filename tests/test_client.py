from __future__ import annotations

from discord_cli.client import _parse_message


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
