"""Data commands — export, purge."""

import json
import os
import sys
from collections.abc import Iterable
from itertools import chain
from typing import TextIO

import click
import yaml
from rich.console import Console

from ..db import MessageDB
from ._channels import resolve_channel_id_or_raise
from ._output import default_structured_format, error_payload

console = Console(stderr=True)
DEFAULT_EXPORT_LIMIT = 200_000


def _write_messages(stream: TextIO, messages: Iterable[dict], fmt: str) -> int:
    count = 0

    if fmt == "json":
        stream.write("[")
        for message in messages:
            rendered = json.dumps(message, ensure_ascii=False, indent=2, default=str)
            rendered = "\n".join(f"  {line}" for line in rendered.splitlines())
            stream.write(("\n" if count == 0 else ",\n") + rendered)
            count += 1
        stream.write("\n]" if count else "]")
        return count

    if fmt == "yaml":
        for message in messages:
            stream.write(
                yaml.safe_dump(
                    [message],
                    allow_unicode=True,
                    sort_keys=False,
                    default_flow_style=False,
                )
            )
            count += 1
        return count

    for message in messages:
        timestamp = (message.get("timestamp") or "")[:19]
        sender = message.get("sender_name") or "Unknown"
        text = message.get("content") or ""
        if count:
            stream.write("\n")
        stream.write(f"[{timestamp}] {sender}: {text}")
        count += 1
    return count


@click.group("data", invoke_without_command=True)
def data_group():
    """Data management commands (registered at top-level)."""
    pass


@data_group.command("export")
@click.argument("channel")
@click.option("-f", "--format", "fmt", type=click.Choice(["text", "json", "yaml"]), default="text")
@click.option("-o", "--output", "output_file", help="Output file path")
@click.option("--hours", type=int, help="Only export last N hours")
def export(channel: str, fmt: str, output_file: str | None, hours: int | None):
    """Export messages from CHANNEL to text or JSON."""
    auto_yaml = (
        fmt == "text"
        and output_file is None
        and os.getenv("OUTPUT", "auto").strip().lower() != "rich"
        and not sys.stdout.isatty()
    )
    effective_fmt = "yaml" if auto_yaml else fmt

    with MessageDB() as db:
        channel_id = resolve_channel_id_or_raise(db, channel)
        messages = iter(
            db.iter_recent(
                channel_id=channel_id,
                hours=hours,
                limit=DEFAULT_EXPORT_LIMIT,
            )
        )
        first = next(messages, None)

        if first is None:
            structured_fmt = (
                fmt
                if fmt in {"json", "yaml"}
                else default_structured_format(as_json=False, as_yaml=False)
            )
            if structured_fmt in {"json", "yaml"} and output_file is None:
                click.echo(
                    json.dumps(
                        error_payload("no_messages", f"No messages found for '{channel}'."),
                        ensure_ascii=False,
                        indent=2,
                        default=str,
                    )
                    if structured_fmt == "json"
                    else yaml.safe_dump(
                        error_payload("no_messages", f"No messages found for '{channel}'."),
                        allow_unicode=True,
                        sort_keys=False,
                        default_flow_style=False,
                    )
                )
                raise SystemExit(1) from None
            console.print(f"[yellow]No messages found for '{channel}'.[/yellow]")
            return

        rows = chain((first,), messages)
        if output_file:
            with open(output_file, "w", encoding="utf-8") as stream:
                count = _write_messages(stream, rows, effective_fmt)
            console.print(f"[green]✓[/green] Exported {count} messages to {output_file}")
        else:
            _write_messages(click.get_text_stream("stdout"), rows, effective_fmt)


@data_group.command("purge")
@click.argument("channel")
@click.option("-y", "--yes", is_flag=True, help="Skip confirmation")
def purge(channel: str, yes: bool):
    """Delete all stored messages for CHANNEL."""
    with MessageDB() as db:
        channel_id = resolve_channel_id_or_raise(db, channel)
        if not yes:
            count = db.count(channel_id)
            if not click.confirm(f"Delete {count} messages from channel {channel_id}?"):
                return

        deleted = db.delete_channel(channel_id)

    console.print(f"[green]✓[/green] Deleted {deleted} messages")
