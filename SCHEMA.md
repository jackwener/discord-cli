# Structured Output Schema

`discord-cli` uses a shared agent-friendly envelope for machine-readable output.

## Success

```yaml
ok: true
schema_version: "1"
data: ...
```

## Error

```yaml
ok: false
schema_version: "1"
error:
  code: channel_resolution_error
  message: Channel 'gen' matches multiple local channels.
```

## Tail JSON Lines

`discord dc tail --jsonl` is a streaming protocol and does not use the success envelope. Each stdout line is one schema version 1 message event:

```json
{"version":1,"type":"message","msg_id":"123","channel_id":"456","sender_id":"789","sender_name":"Alice","content":"Complete message text","timestamp":"2026-03-10T05:00:00+00:00","guild_id":"10","guild_name":"Dev","channel_name":"general"}
```

`guild_id`, `guild_name`, and `channel_name` may be `null`. `content` is the complete Discord message text and may be empty; it excludes attachment and embed placeholders. Diagnostics are written to stderr.

## Notes

- `--yaml` and `--json` both use this envelope
- non-TTY stdout defaults to YAML
- query commands return arrays or dicts under `data`
- `status` returns `data.authenticated` plus `data.user`
- `whoami` returns `data.user`
