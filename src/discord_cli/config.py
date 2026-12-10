"""Configuration management.

Values are read from environment variables. Missing ones are filled from .env files,
highest priority first:

1. ``./.env`` in the current working directory
2. ``.env`` in the source checkout (development only)
3. ``$XDG_CONFIG_HOME/discord-cli/.env`` (default ``~/.config/discord-cli/.env``)
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
APP_NAME = "discord-cli"


def get_config_dir() -> Path:
    """Return the user config directory (not created)."""
    raw = os.environ.get("XDG_CONFIG_HOME", "")
    base = Path(raw).expanduser() if raw else Path.home() / ".config"
    return base / APP_NAME


def get_config_env_path() -> Path:
    """Return the user-level .env path, e.g. ~/.config/discord-cli/.env."""
    return get_config_dir() / ".env"


def _load_env() -> None:
    """Fill unset variables from .env files; earlier files and real env vars win."""
    seen: set[Path] = set()
    for candidate in (Path.cwd() / ".env", _PROJECT_ROOT / ".env", get_config_env_path()):
        resolved = candidate.resolve()
        if resolved in seen or not candidate.is_file():
            continue
        seen.add(resolved)
        load_dotenv(candidate, override=False)


def _default_data_home() -> Path:
    """Return a platform-appropriate base directory for application data."""
    if raw := os.environ.get("XDG_DATA_HOME", ""):
        return Path(raw).expanduser()

    home = Path.home()
    if sys.platform == "darwin":
        return home / "Library" / "Application Support"
    if os.name == "nt":
        local_appdata = os.environ.get("LOCALAPPDATA", "")
        if local_appdata:
            return Path(local_appdata).expanduser()
        return home / "AppData" / "Local"
    return home / ".local" / "share"


def _resolve_env_path(raw: str) -> Path:
    """Resolve user-provided paths relative to the current working directory."""
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = Path.cwd() / path
    return path


_load_env()
API_BASE = "https://discord.com/api/v10"

CHROME_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/133.0.0.0 Safari/537.36"
)
SEC_CH_UA = '"Chromium";v="133", "Not(A:Brand";v="99", "Google Chrome";v="133"'


def get_token() -> str:
    val = os.environ.get("DISCORD_TOKEN", "")
    if not val:
        from .exceptions import NotAuthenticatedError

        raise NotAuthenticatedError(
            "DISCORD_TOKEN not set. Run `discord auth --save` to save it to "
            f"{get_config_env_path()}, or set it in the environment / ./.env."
        )
    return val


def get_data_dir() -> Path:
    """Return data directory, create if not exists."""
    raw = os.environ.get("DATA_DIR", "")
    if raw:
        d = _resolve_env_path(raw)
    else:
        d = _default_data_home() / APP_NAME
    d.mkdir(parents=True, exist_ok=True)
    return d


def get_db_path() -> Path:
    raw = os.environ.get("DB_PATH", "")
    if raw:
        p = _resolve_env_path(raw)
    else:
        p = get_data_dir() / "messages.db"
    p.parent.mkdir(parents=True, exist_ok=True)
    return p
