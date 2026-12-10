"""Agent skill bundled with the CLI (`discord --skill`).

The source of truth is ``skills/discord-cli/`` at the repo root. The wheel copies it
into the package as ``discord_cli/_skill/`` (see pyproject ``force-include``), so the
installed CLI and its skill always ship at the same version.
"""

from __future__ import annotations

import io
import tarfile
import time
from pathlib import Path

import click

SKILL_NAME = "discord-cli"

_PACKAGED = Path(__file__).resolve().parent / "_skill"
_SOURCE = Path(__file__).resolve().parents[2] / "skills" / SKILL_NAME

SKILL_HINT = (
    "If a discord-cli skill is already in your context, skip this; otherwise read or "
    "install it, see Skill at the end."
)

SKILL_USAGE = """\b
Skill:
  discord --skill                                     Print SKILL.md
  discord --skill show references/schema.md           Print another skill file
  discord --skill export | tar xf - -C <skills dir>   Install into an agent's skills dir"""

_READ_REFERENCES = (
    "\n> Printed by `discord --skill`. Read files under `references/` with "
    "`discord --skill show references/<file>`.\n"
)

_USAGE_HINT = "Usage: discord --skill | discord --skill show <path> | discord --skill export"


def skill_root() -> Path:
    for root in (_PACKAGED, _SOURCE):
        if (root / "SKILL.md").is_file():
            return root
    raise click.ClickException("Bundled skill not found; reinstall kabi-discord-cli.")


def skill_files() -> dict[str, Path]:
    """Map path relative to the skill root -> file, sorted."""
    root = skill_root()
    return {
        p.relative_to(root).as_posix(): p
        for p in sorted(root.rglob("*"))
        if p.is_file() and not p.name.startswith(".")
    }


def _usage_error(message: str) -> click.UsageError:
    return click.UsageError(f"{message}\n{_USAGE_HINT}")


def _export_tar() -> bytes:
    buf = io.BytesIO()
    now = int(time.time())
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for rel, path in skill_files().items():
            data = path.read_bytes()
            info = tarfile.TarInfo(f"{SKILL_NAME}/{rel}")
            info.size = len(data)
            info.mode = 0o644
            info.mtime = now
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def run_skill(args: list[str]) -> bytes:
    """Handle the arguments after `--skill`; return bytes for stdout."""
    action, *rest = args or [None]
    target = rest[0] if rest else None
    if len(rest) > 1:
        raise _usage_error("Too many arguments for --skill")

    if action is None:
        text = (skill_root() / "SKILL.md").read_text(encoding="utf-8")
        return (text + _READ_REFERENCES).encode()

    if action == "show":
        if target is None:
            raise _usage_error("Missing <path>")
        files = skill_files()
        if target not in files:
            raise click.UsageError(
                f"No {target} in skill. Available: {', '.join(files)}"
            )
        return files[target].read_bytes()

    if action == "export":
        # Only one skill; the name is optional but accepted (Skillflag `--skill export <id>`).
        if target is not None and target != SKILL_NAME:
            raise _usage_error(f"No skill named {target}")
        return _export_tar()

    raise _usage_error(f"Unsupported: --skill {action}")
