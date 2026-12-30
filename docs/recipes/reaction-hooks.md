# Recipe: Zero-Token Emoji Reaction Hooks

Turn any Discord message into a local automation trigger with a single emoji reaction — **zero LLM tokens, zero shell injection, owner-only**.

When the configured `owner` adds a matching emoji in your server, BatonBird extracts readable text from plain messages, Embeds, Components V2 cards, forwarded `message_snapshots`, and attachments, pipes a structured JSON object to your script's `stdin`, and optionally reacts with `ack_emoji` or `fail_emoji`.

## 1. Prerequisites

- BatonBird running (`batonbird init` completed and verified).
- An executable local script (Python, shell, binary, etc.).
- On macOS, if your hook calls Apple apps such as **Reminders**, run `batonbird permissions warmup --apps reminders` once while sitting at the screen so TCC prompts are approved under the frozen `batonbird-shim` identity.

## 2. Example: Save Any Message to Apple Reminders

This repository ships a ready-to-use, stdlib-only script at [`examples/hooks/apple-reminders.py`](../../examples/hooks/apple-reminders.py) that passes arguments directly via `osascript` `argv` (zero shell interpolation). Because Apple Reminders notes are plain text, the script puts `jump_url` on line 1 (directly clickable on iOS/macOS and never truncated by long summaries), followed by a blank line and bounded summary, with `---` and a `[bb:<channel_id>:<message_id>]` anchor pinned at the bottom.

Test it offline first:

```sh
echo '{"emoji":"📌","channel_id":"2","message_id":"3","extracted_title":"Review PR #42","extracted_text":"Check migration safety","jump_url":"https://discord.com/channels/1/2/3"}' \
  | /usr/bin/python3 examples/hooks/apple-reminders.py --list Inbox --dry-run
```

## 3. Configure `daemon.json`

Add a `reaction_hooks` array at the top level of `~/.config/batonbird/daemon.json`:

```json
"reaction_hooks": [
  {
    "emoji": "📌",
    "command": [
      "/usr/bin/python3",
      "/absolute/path/to/batonbird/examples/hooks/apple-reminders.py",
      "--list",
      "Inbox"
    ],
    "ack_emoji": "✅",
    "fail_emoji": "⚠️",
    "timeout_sec": 15
  }
]
```

Notes:
- `command` is executed directly as `argv` with a sanitized environment (`env_clear()`), never through a shell.
- `reaction_hooks` supports hot reload via `batonbird reload` (no daemon restart required).
- For Clone Thread archive/revive automations (e.g. syncing summaries to a tracker), see `lifecycle_hooks` in [`docs/daemon.md`](../daemon.md).

## 4. Payload Fields (`stdin` JSON)

Your script receives a single JSON object including:
- `event`, `emoji`, `guild_id`, `channel_id`, `message_id`, `is_thread`
- `bot_actor`, `clone_id`, `clone_name`, `trust_domain`, `jump_url`
- `content`, `extracted_title`, `extracted_text`
- `embed_title`, `embed_description`, `attachment_names`
- `referenced_title`, `referenced_text` (1-hop reply fallback)

## 5. Verify

1. Run `batonbird --offline-check ~/.config/batonbird/daemon.json`
2. Run `batonbird reload --json` (or restart the daemon if this is your initial setup)
3. React with `📌` on any bot message as the `owner` and confirm `✅` appears.

## Troubleshooting

- **Hook never fires**: only `owner` reactions match `reaction_hooks`. Reactions from delegates or bots are intentionally ignored.
- **`fail_emoji` appears**: check `stdout.log` for sanitized `reaction_hook_failed` entries, or run your script manually with `--dry-run`.
- **macOS `osascript` times out**: run `batonbird permissions warmup --apps reminders` under `batonbird-shim`.
