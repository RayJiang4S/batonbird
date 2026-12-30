# Recipe: High-Accuracy Voice Transcription & Image Metadata

Transcribe Discord voice messages (`voice-message.ogg`) once in the gateway before invoking your AI engine, so **every engine (AGY, Codex, Grok Build, and Desktop App)** understands voice notes accurately without loading raw audio into long-lived session context.

## 1. Prerequisites

- At least one STT backend:
  - **Gemini Interactions API** (`gemini-3.5-transcribe`, `store: false`, inline `audio/ogg`),
  - **OpenAI-compatible `/audio/transcriptions`** endpoint (cloud or local server), or
  - **Local CLI** (for example `whisper-cli`) invoked shell-free.
- API keys stored in **macOS Keychain / Windows Credential Manager** or an environment variable. Plaintext `api_key` fields are rejected by `deny_unknown_fields`.

## 2. Configure `daemon.json`

Store your API key outside the config file first:

```sh
# macOS Keychain example (Windows: Generic Credential "batonbird-media:gemini")
security add-generic-password -s batonbird-media -a gemini -w '<YOUR_API_KEY>'
```

Then add the optional `media` block to `~/.config/batonbird/daemon.json` (providers run top-to-bottom as an ordered fallback chain):

```json
"media": {
  "concurrency": 2,
  "audio": {
    "enabled": true,
    "echo_transcript": "reply_subtext",
    "max_bytes": 15728640,
    "max_duration_secs": 1800,
    "timeout_secs": 30,
    "max_transcript_chars": 12000,
    "providers": [
      {
        "kind": "gemini_interactions",
        "base_url": "https://generativelanguage.googleapis.com",
        "model": "gemini-3.5-transcribe",
        "api_key_secret": { "service": "batonbird-media", "account": "gemini" },
        "mode": "smart",
        "language_codes": ["en-US", "zh-CN"],
        "custom_vocabulary": ["BatonBird", "Codex", "AGY"]
      },
      {
        "kind": "openai_compatible",
        "base_url": "https://api.openai.com/v1",
        "model": "gpt-4o-transcribe",
        "api_key_env": "OPENAI_API_KEY"
      },
      {
        "kind": "cli",
        "command": "/usr/local/bin/whisper-cli",
        "args": ["-f", "{{attachment_path}}"]
      }
    ]
  }
}
```

### `echo_transcript` Modes

- `"reply_subtext"` *(default)*: posts a quiet L3 (`flags: 4096`) reply anchored under the voice message across new turns, queued turns, Clone Threads, and mid-turn `Steer`. Transcripts `<= 500` chars render inline; longer transcripts fold with an interactive Expand/Collapse button backed by a 24h channel-isolated cache (opening ephemeral pagination above `1750` chars / `1950` UTF-16 units).
- `"trace"`: shows a transcript preview inside the Live Trace card only.
- `"off"`: injects the transcript into the model prompt without posting a Discord echo.

## 3. Image Metadata (Always On, Zero Tokens)

No configuration is needed for images. BatonBird inspects up to `64 KiB` of PNG, JPEG, WebP, and GIF headers in pure Rust to attach `WxH` dimensions and flag `[heavy_image]` (`>= 3` images in one turn, `> 2000px`, `> 1 MiB`, or `.heic`/`.heif`). Original local file paths remain preserved so your assistant can choose between direct viewing or offloading heavy batches.

## 4. Verify

```sh
batonbird --offline-check ~/.config/batonbird/daemon.json
batonbird --check         ~/.config/batonbird/daemon.json
batonbird reload --json
```

Send a short voice note in a `private_solo` channel and confirm:
1. A quiet subtext transcript reply appears below your voice note.
2. Your assistant responds to the transcribed request directly.
3. If you stop or misconfigure a provider, BatonBird fails open and hands the raw `.ogg` path to the model instead of dropping the message.
