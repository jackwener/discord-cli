from __future__ import annotations

import os
import stat

from discord_cli.auth import save_token_to_env


def _reload_config(monkeypatch, tmp_path, cwd_env: str | None = None):
    import discord_cli.config as config

    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "cfg"))
    workdir = tmp_path / "work"
    workdir.mkdir()
    if cwd_env is not None:
        (workdir / ".env").write_text(cwd_env)
    monkeypatch.chdir(workdir)
    monkeypatch.setattr(config, "_PROJECT_ROOT", tmp_path / "no-checkout")
    for key in ("DISCORD_TOKEN", "DB_PATH"):
        monkeypatch.delenv(key, raising=False)
    config._load_env()
    return config


def test_token_from_user_config(monkeypatch, tmp_path):
    env = tmp_path / "cfg" / "discord-cli" / ".env"
    env.parent.mkdir(parents=True)
    env.write_text("DISCORD_TOKEN=from-config\nDB_PATH=/x/db\n")
    config = _reload_config(monkeypatch, tmp_path)
    assert config.get_config_env_path() == env
    assert config.get_token() == "from-config"
    assert os.environ["DB_PATH"] == "/x/db"


def test_cwd_env_beats_user_config_but_merges(monkeypatch, tmp_path):
    env = tmp_path / "cfg" / "discord-cli" / ".env"
    env.parent.mkdir(parents=True)
    env.write_text("DISCORD_TOKEN=from-config\nDB_PATH=/x/db\n")
    config = _reload_config(monkeypatch, tmp_path, cwd_env="DISCORD_TOKEN=from-cwd\n")
    assert config.get_token() == "from-cwd"
    assert os.environ["DB_PATH"] == "/x/db"


def test_save_token_defaults_to_user_config(monkeypatch, tmp_path):
    _reload_config(monkeypatch, tmp_path)
    env = tmp_path / "cfg" / "discord-cli" / ".env"
    env.parent.mkdir(parents=True)
    env.write_text("DB_PATH=/x/db\nDISCORD_TOKEN=old\n")
    assert save_token_to_env("new") == env
    assert env.read_text() == "DB_PATH=/x/db\nDISCORD_TOKEN=new\n"
    if os.name != "nt":
        assert stat.S_IMODE(env.stat().st_mode) == 0o600
