# Recipe: External Voice & Text Ingress (Apple Shortcuts, Raycast, Tasker)

Send voice notes or quick text from a hardware button (such as iPhone Action Button), Raycast, or Android Tasker straight into your BatonBird Discord channels and active Clone Threads — **zero new dependencies, loopback-only core, strict Blind Drop (`202 Accepted` + `open_url`), and optional side-channel local media retention**.

BatonBird intentionally keeps TLS, public ingress, and identity-aware proxying **outside** the daemon (pair with Cloudflare Tunnel + Cloudflare Access Service Token or your preferred reverse proxy).

## 1. Enable `ingress` and Optional `media.retain_media` in `daemon.json`

Store a random `>= 32`-byte Bearer token in macOS Keychain / Windows Credential Manager (never paste it into chat):

```sh
# macOS example
openssl rand -base64 48 | tr -d '\n' | security add-generic-password -U -s batonbird-ingress -a phone -w "$(cat)"
```

Add the optional `ingress` block (and optional `media.retain_media` / `media.retain_dir`) to `daemon.json`:

```json
{
  "media": {
    "retain_media": true,
    "retain_dir": "/absolute/path/to/retained-media",
    "audio": {
      "enabled": true,
      "providers": [
        {
          "kind": "gemini_interactions",
          "model": "gemini-3.5-transcribe",
          "api_key_secret": { "service": "batonbird-media", "account": "gemini" }
        }
      ]
    }
  },
  "ingress": {
    "enabled": true,
    "listen_addr": "127.0.0.1:18499",
    "max_audio_bytes": 15728640,
    "discord_attach_max_bytes": 9961472,
    "default_wait_route_ms": 4000,
    "echo_audio_attachment": true,
    "limits": {
      "max_requests_per_minute": 6,
      "max_requests_per_hour": 30,
      "max_turns_per_day": 100,
      "max_audio_bytes_per_day": 52428800,
      "soft_warn_percent": 50
    },
    "aliases": {
      "builder": ["Builder", "NickName", "Homophone"]
    },
    "tokens": [
      {
        "id": "phone-personal",
        "token_secret": { "service": "batonbird-ingress", "account": "phone" },
        "default_target": "assistant",
        "allowed_trust_domains": ["personal", "family"],
        "allowed_targets": [],
        "allow_clones": true
      }
    ]
  }
}
```

Notes:
- `listen_addr` is **enforced loopback-only** (`127.0.0.1` or `[::1]`) by both `--offline-check` and startup.
- `ingress.aliases`, `ingress.limits`, `echo_audio_attachment`, `default_wait_route_ms`, and `media.retain_*` hot-reload via `batonbird reload`.
- Each token is strictly scoped to its `allowed_trust_domains` (restricted/shared domains are always rejected) and cannot reach disallowed domains via `target`, `screen_hint`, or `voice_prefix`.

## 2. Routing Order (Zero Extra LLM Calls)

1. **Explicit `target`** — actor key or active clone ID (`403` if unknown or forbidden).
2. **`screen_hint`** — read-only title hint (e.g., local top-12% OCR of the Discord app header; never injected into prompts; ambiguous matches fall through).
3. **`voice_prefix`** — position-0 deterministic match after optional filler words: supports imperative verbs (`tell`/`ask`/`message`/`ping` or Chinese equivalents) or bare alias vocatives; ignores possessive/third-person prose (e.g., `"Builder's..."` stays on default). Cross-domain prefixes are blocked with an owner notice instead of silently misrouting.
4. **`default_target`** — fallback channel validated inside the token's ACL.

Authenticated `202 Accepted` responses return:

```json
{
  "accepted": true,
  "id": "ing-1800000000-1",
  "target": "Builder",
  "route_source": "voice_prefix",
  "open_url": "discord://discord.com/channels/<guild_id>/<channel_or_thread_id>"
}
```

Unauthenticated (`401`) and forbidden (`403`) responses never include `open_url` or target metadata.

## 3. Echo, Original `.m4a` Playback & L1 Mobile Push

- Accepted voice notes post an L3 silent echo (`flags: 4096`) with transcript (`> 500` chars use the expandable button) and attach the original `.m4a` when `<= 9.5 MiB` (falling back gracefully to text-only if larger or if upload fails).
- Bot replies keep `message_reference` pointing at the echo with `replied_user: false` and explicit `allowed_mentions.users: [owner]` (`flags: 0`) so mobile clients still trigger native L1 notifications and badges.

## 4. Public Exposure via Cloudflare Tunnel + Access Service Token

1. Run `cloudflared` pointing `https://ingress.example.com` to `http://127.0.0.1:18499`.
2. Protect the hostname with a **Cloudflare Access Service Auth** policy using a dedicated Service Token (`CF-Access-Client-Id` + `CF-Access-Client-Secret`).
3. Add a Cloudflare WAF rate-limiting rule on `/v1/ingress/*`.

## 5. Client Examples

### Apple Shortcuts (iPhone Action Button)
1. **Record Audio** (finish on tap, AAC `.m4a`).
2. *(Optional)* If frontmost app is Discord: Take Screenshot → Crop top 12% → Extract Text → pass as `screen_hint` (stays on device).
3. **Get Contents of URL**: `POST https://ingress.example.com/v1/ingress/voice`
   - Headers: `Authorization: Bearer <TOKEN>`, `CF-Access-Client-Id: ...`, `CF-Access-Client-Secret: ...`
   - Request Body: **Form** (`audio` = Recorded Audio, `screen_hint` = OCR text, `wait_route_ms` = `4000`)
4. **Open URL** using dictionary value `open_url` (skip if device is locked).

### `curl` / Raycast / Tasker

```sh
curl -fsS -X POST http://127.0.0.1:18499/v1/ingress/text \
  -H "Authorization: Bearer $INGRESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"text":"ask builder check router status","idempotency_key":"req-001"}'
```

## 6. Local-Only Trace & Media Retention (Mechanism, Not Policy)

- Canonical IR lives under `<state_dir>/ir/<actor_id>/` (`batonbird ir search|show|inspect`).
- When `media.retain_media` or `media.retain_dir` is enabled, voice/image attachments from both Discord and External Ingress are asynchronously retained under `<dir>/YYYY-MM-DD/<ts>-<source>-<actor>-<id>.<ext>` (+ `.transcript.json`). On macOS `/Volumes/*`, unmounted drives fail closed without creating fake folders.
- BatonBird never uploads archives to cloud drives automatically; upper-layer user assistants decide whether and how to archive or redact per host policy.
