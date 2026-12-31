# Changelog

## Unreleased

- Preserve attachment CDN URLs in stored message content so images and files stay retrievable from `export`, `search`, and `recent` output.
- Add write commands `dc send`, `dc edit`, and `dc delete`. Each prints a user-token risk warning, requires confirmation (or `--yes`) and refuses to run unconfirmed in non-interactive sessions, and keeps the local SQLite mirror in sync.
- Support file attachments on `dc send` via repeatable `--file`/`-f` (multipart upload); CONTENT may be empty when sending files only.

## 0.2.3

- Add public-release readiness improvements for documentation, packaging, and CI.
- Add safer channel resolution with ambiguity errors for local query and data commands.
- Add `timeline --json` and make `sync-all` discover channels directly from the Discord API.
- Clarify user-token risk and optional AI installation requirements in the docs.
