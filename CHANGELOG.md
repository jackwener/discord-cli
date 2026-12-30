# Changelog

## Unreleased

- Add `dc threads` command to discover and list active threads in a guild or forum channel.
- Add `dc sweep` command to sweep forum channels by keywords, partitioning thread hits and reporting discovery metrics.
- Distinguish forum channels (`type: 15`) in `dc channels` and provide informative guidance in `dc history` / `dc sync` to prevent misleading zero-message reads.

## 0.2.3

- Add public-release readiness improvements for documentation, packaging, and CI.
- Add safer channel resolution with ambiguity errors for local query and data commands.
- Add `timeline --json` and make `sync-all` discover channels directly from the Discord API.
- Clarify user-token risk and optional AI installation requirements in the docs.
