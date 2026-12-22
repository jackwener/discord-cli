from __future__ import annotations

from datetime import datetime, timedelta, timezone

from discord_cli.db import MessageDB


def test_get_latest_returns_latest_messages_in_chronological_order(seeded_db: MessageDB):
    messages = seeded_db.get_latest(limit=2)

    assert [m["msg_id"] for m in messages] == ["101", "102"]
    assert [m["content"] for m in messages] == ["second message", "third message"]


def test_get_today_uses_provided_timezone(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "1",
                    "channel_id": "c-1",
                    "channel_name": "general",
                    "sender_name": "Alice",
                    "content": "before local midnight",
                    "timestamp": datetime(2026, 3, 9, 15, 59, tzinfo=timezone.utc),
                },
                {
                    "msg_id": "2",
                    "channel_id": "c-1",
                    "channel_name": "general",
                    "sender_name": "Bob",
                    "content": "after local midnight",
                    "timestamp": datetime(2026, 3, 9, 16, 1, tzinfo=timezone.utc),
                },
            ]
        )

        messages = db.get_today(
            tz=timezone(timedelta(hours=8)),
            now=datetime(2026, 3, 10, 4, 0, tzinfo=timezone.utc),
        )

    assert [m["msg_id"] for m in messages] == ["2"]


def test_get_recent_returns_latest_messages_in_chronological_order(seeded_db: MessageDB):
    messages = seeded_db.get_recent(hours=None, limit=2)

    assert [m["msg_id"] for m in messages] == ["101", "102"]


def test_top_senders_groups_by_sender_id_not_name(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "1",
                    "channel_id": "c-1",
                    "channel_name": "general",
                    "sender_id": "u-1",
                    "sender_name": "Alex",
                    "content": "hello",
                    "timestamp": datetime(2026, 3, 10, 1, 0, tzinfo=timezone.utc),
                },
                {
                    "msg_id": "2",
                    "channel_id": "c-1",
                    "channel_name": "general",
                    "sender_id": "u-2",
                    "sender_name": "Alex",
                    "content": "world",
                    "timestamp": datetime(2026, 3, 10, 2, 0, tzinfo=timezone.utc),
                },
            ]
        )

        top = db.top_senders(limit=10)

    assert len(top) == 2
    assert {row["sender_id"] for row in top} == {"u-1", "u-2"}


def test_insert_batch_backfills_reply_content_and_raw_json(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "10",
                    "channel_id": "c-1",
                    "content": "",
                    "timestamp": datetime(2026, 3, 10, 1, 0, tzinfo=timezone.utc),
                }
            ]
        )
        updated = db.insert_batch(
            [
                {
                    "msg_id": "10",
                    "channel_id": "c-1",
                    "content": "[sticker: wave]",
                    "reply_to_msg_id": "9",
                    "raw_json": {"stickers": [{"name": "wave"}]},
                    "timestamp": datetime(2026, 3, 10, 1, 0, tzinfo=timezone.utc),
                }
            ]
        )
        assert updated == 1
        row = db.get_latest(channel_id="c-1", limit=1)[0]
        assert row["content"] == "[sticker: wave]"
        assert row["reply_to_msg_id"] == "9"
        assert '"wave"' in row["raw_json"]


def test_schema_migration_adds_reply_to_msg_id(tmp_path):
    import sqlite3

    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            platform TEXT NOT NULL DEFAULT 'discord',
            guild_id TEXT,
            guild_name TEXT,
            channel_id TEXT NOT NULL,
            channel_name TEXT,
            msg_id TEXT NOT NULL,
            sender_id TEXT,
            sender_name TEXT,
            content TEXT,
            timestamp TEXT NOT NULL,
            raw_json TEXT,
            UNIQUE(platform, channel_id, msg_id)
        )"""
    )
    conn.commit()
    conn.close()

    with MessageDB(db_path=db_path) as db:
        cols = {row[1] for row in db.conn.execute("PRAGMA table_info(messages)").fetchall()}
        assert "reply_to_msg_id" in cols
