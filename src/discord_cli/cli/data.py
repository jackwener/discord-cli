"""Data commands — export, purge."""

import asyncio
import json
import os
import re
import sys

import click
import yaml
from rich.console import Console
from rich.text import Text

from ..db import ChannelResolutionError, MessageDB
from ._channels import resolve_channel_id_or_raise
from ._output import default_structured_format, emit_error, error_payload
from .discord_cmds import sync_channel_and_resolve

console = Console(stderr=True)

_SENDER_COLORS = (
    "cyan",
    "green",
    "magenta",
    "yellow",
    "blue",
    "bright_cyan",
    "bright_green",
)
_MEDIA_LINE_RE = re.compile(r"^\[(?:attachment|sticker|embed):\s.*\]$")


def _sender_color(msg: dict) -> str:
    key = msg.get("sender_id")
    if key and str(key).isdigit():
        return _SENDER_COLORS[int(key) % len(_SENDER_COLORS)]
    name = msg.get("sender_name") or "Unknown"
    return _SENDER_COLORS[sum(ord(ch) for ch in name) % len(_SENDER_COLORS)]


def _expand_raw_json(msgs: list[dict]) -> list[dict]:
    """Parse JSON-encoded raw_json strings into objects for structured export."""
    expanded: list[dict] = []
    for msg in msgs:
        item = dict(msg)
        raw = item.get("raw_json")
        if isinstance(raw, str):
            try:
                item["raw_json"] = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                pass
        expanded.append(item)
    return expanded


def _format_export_line_rich(msg: dict) -> Text:
    """Format a single exported message with ANSI colors without Rich markup parsing."""
    ts = (msg.get("timestamp") or "")[:19]
    sender = msg.get("sender_name") or "Unknown"
    reply_id = msg.get("reply_to_msg_id")
    text_value = msg.get("content") or ""

    line = Text()
    line.append(f"[{ts}] ", style="dim")
    line.append(sender, style=f"bold {_sender_color(msg)}")
    if reply_id is not None:
        line.append(f" (↩{reply_id})", style="dim")
    line.append(": ")
    for i, part in enumerate(text_value.split("\n")):
        if i > 0:
            line.append("\n")
        if _MEDIA_LINE_RE.match(part):
            line.append(part, style="italic yellow")
        else:
            line.append(part)
    return line


@click.group("data", invoke_without_command=True)
def data_group():
    """Data management commands (registered at top-level)."""


@data_group.command("export")
@click.argument("channel")
@click.option("-f", "--format", "fmt", type=click.Choice(["text", "json", "yaml"]), default="text")
@click.option("-o", "--output", "output_file", help="Output file path")
@click.option("--hours", type=int, help="Only export last N hours")
@click.option("-n", "--limit", type=int, default=None, help="Max messages to fetch/export")
@click.option(
    "--offline",
    "--no-sync",
    "offline",
    is_flag=True,
    help="Read local cache only without syncing from Discord",
)
def export(
    channel: str,
    fmt: str,
    output_file: str | None,
    hours: int | None,
    limit: int | None,
    offline: bool,
):
    """Export messages from CHANNEL (ID or stored name).

    Automatically syncs incrementally from Discord unless --offline is set.
    """
    local_channel_id: str | None = None
    with MessageDB() as db:
        try:
            local_channel_id = db.resolve_channel(channel)["channel_id"]
        except ChannelResolutionError as exc:
            if offline or "ambiguous" in str(exc):
                if emit_error(
                    "channel_resolution_error",
                    str(exc),
                    as_json=fmt == "json",
                    as_yaml=fmt == "yaml",
                ):
                    raise SystemExit(1) from None
                raise click.ClickException(str(exc)) from exc

    channel_id = local_channel_id
    if not offline:
        fetch_limit = limit if limit is not None else 5000
        try:
            channel_id, _ = asyncio.run(sync_channel_and_resolve(channel, limit=fetch_limit))
        except Exception as exc:
            if local_channel_id is not None:
                console.print(
                    f"[yellow]⚠ Could not sync '{channel}' from Discord ({exc}); "
                    "exporting local cache.[/yellow]"
                )
            else:
                if emit_error(
                    "channel_resolution_error",
                    f"Could not find or sync channel '{channel}': {exc}",
                    as_json=fmt == "json",
                    as_yaml=fmt == "yaml",
                ):
                    raise SystemExit(1) from None
                raise click.ClickException(
                    f"Could not find or sync channel '{channel}': {exc}"
                ) from exc

    export_limit = limit if limit is not None else 100000
    assert channel_id is not None
    with MessageDB() as db:
        msgs = db.get_recent(channel_id=channel_id, hours=hours, limit=export_limit)

    if not msgs:
        structured_fmt = (
            fmt
            if fmt in {"json", "yaml"}
            else default_structured_format(as_json=False, as_yaml=False)
        )
        if structured_fmt in {"json", "yaml"} and output_file is None:
            payload = error_payload("no_messages", f"No messages found for '{channel}'.")
            click.echo(
                json.dumps(payload, ensure_ascii=False, indent=2, default=str)
                if structured_fmt == "json"
                else yaml.safe_dump(
                    payload, allow_unicode=True, sort_keys=False, default_flow_style=False
                )
            )
            raise SystemExit(1) from None
        console.print(f"[yellow]No messages found for '{channel}'.[/yellow]")
        return

    if fmt == "json":
        content = json.dumps(_expand_raw_json(msgs), ensure_ascii=False, indent=2, default=str)
    elif fmt == "yaml":
        content = yaml.safe_dump(
            _expand_raw_json(msgs),
            allow_unicode=True,
            sort_keys=False,
            default_flow_style=False,
        )
    else:
        lines = []
        for msg in msgs:
            ts = (msg.get("timestamp") or "")[:19]
            sender = msg.get("sender_name") or "Unknown"
            reply_id = msg.get("reply_to_msg_id")
            reply_suffix = f" (↩{reply_id})" if reply_id is not None else ""
            text = msg.get("content") or ""
            lines.append(f"[{ts}] {sender}{reply_suffix}: {text}")
        content = "\n".join(lines)

    if output_file:
        with open(output_file, "w", encoding="utf-8") as f:
            f.write(content)
        console.print(f"[green]✓[/green] Exported {len(msgs)} messages to {output_file}")
    elif fmt == "text" and sys.stdout.isatty() and not os.getenv("NO_COLOR"):
        stdout_console = Console(markup=False, soft_wrap=True)
        for msg in msgs:
            stdout_console.print(_format_export_line_rich(msg))
    else:
        click.echo(content)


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
