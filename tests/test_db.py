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


def test_iter_recent_yields_latest_messages_in_chronological_order(seeded_db: MessageDB):
    messages = list(seeded_db.iter_recent(hours=None, limit=2))

    assert [m["msg_id"] for m in messages] == ["101", "102"]


def test_iter_recent_without_limit_yields_all_messages(seeded_db: MessageDB):
    messages = list(seeded_db.iter_recent(hours=None, limit=None))

    assert [m["msg_id"] for m in messages] == ["100", "101", "102"]


def test_iter_recent_uses_msg_id_to_break_timestamp_ties(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))
    timestamp = "2026-03-10T01:00:00+00:00"

    with MessageDB() as db:
        db.insert_batch(
            [
                {"msg_id": msg_id, "channel_id": "c-1", "content": msg_id, "timestamp": timestamp}
                for msg_id in ["3", "1", "2"]
            ]
        )

        all_messages = list(db.iter_recent(channel_id="c-1", hours=None, limit=None))
        limited_messages = list(db.iter_recent(channel_id="c-1", hours=None, limit=2))

    assert [message["msg_id"] for message in all_messages] == ["1", "2", "3"]
    assert [message["msg_id"] for message in limited_messages] == ["2", "3"]


def test_iter_recent_consumes_cursor_lazily():
    class Cursor:
        def __init__(self):
            self.rows = iter([{"msg_id": "100"}, {"msg_id": "101"}])
            self.consumed = 0

        def __iter__(self):
            return self

        def __next__(self):
            row = next(self.rows)
            self.consumed += 1
            return row

    class Connection:
        def __init__(self):
            self.cursor = Cursor()

        def execute(self, query, params):
            return self.cursor

    db = object.__new__(MessageDB)
    db.conn = Connection()
    messages = db.iter_recent(hours=None, limit=2)

    assert db.conn.cursor.consumed == 0
    assert next(messages)["msg_id"] == "100"
    assert db.conn.cursor.consumed == 1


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
