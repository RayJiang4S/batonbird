# Recipe: External Voice & Text Ingress (Apple Shortcuts, Raycast, Tasker)

Send voice notes or quick text from a hardware button (such as iPhone Action Button), Raycast, or Android Tasker straight into your BatonBird Discord channels and active Clone Threads — **zero new dependencies, loopback-only core, strict Blind Drop (`202 Accepted` + `matched_by` / `in_target_channel` / `deep_link` / `open_url`), and optional side-channel local media retention**.

BatonBird intentionally keeps TLS, public ingress, and identity-aware proxying **outside** the daemon (pair with Cloudflare Tunnel + Cloudflare Access Service Token or your preferred reverse proxy).

## Quick Navigation: Progressive Setup Ladder (Start Small)

Stop at **Level 1** if you just want a fast voice/text drop; add **Level 2** or **Level 3** anytime without breaking existing clients.

| Level | Setup Time & Prerequisites | What you get | Jump to |
| :--- | :--- | :--- | :--- |
| **Level 1 · Minimal Quick Voice & Text** | `~5 min` · `media.audio` STT + loopback `ingress` (+ Cloudflare Tunnel/proxy if mobile) | Action Button / Raycast / `curl` → default channel or spoken `voice_prefix` → silent L3 Owner Webhook echo + L1 Bot push reply (zero screenshots, OCR, or federation) | Sections [1](#1-enable-ingress-and-optional-mediaretain_media-in-daemonjson), [3](#3-echo-original-m4acaf-playback--l1-mobile-push), [4](#4-public-exposure-via-cloudflare-tunnel--access-service-token), [5](#5-client-examples) |
| **Level 2 · Mobile Context-Aware OCR & Live Rename Guard** | `+5 min` · Level 1 + optional Apple Shortcuts top-12% Vision OCR (`screen_header`) | Automatic channel & Clone Thread detection, Strategy Y cross-channel redirects, zero-config `THREAD_UPDATE` / `CHANNEL_UPDATE` live rename sync & silent L3 `-# ⚠️` alerts, `batonbird ingress test-header` dry-run checks, and optional local `media.retain_media` | Sections [2](#2-routing-order-zero-extra-llm-calls), [5](#5-client-examples), [6](#6-local-only-trace--media-retention-mechanism-not-policy), [8](#8-naming-fitness-lint-live-rename-sync--dry-run-header-probing-v0243v0244) |
| **Level 3 · Multi-Host Federated Voice** | `+5 min` · Level 1/2 + `same_owner` Reverse-WSS federation ([guide](multi-node-federation.md)) | One phone button routing straight to remote `PrivateSolo` channels & active remote Clone Threads (`<1s` remote rename sync, `4 MiB` audio cap, strict retention isolation, zero inbound spoke ports) | Section [7](#7-same-owner-federated-voice-ingress) |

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
      "max_requests_per_minute": 20,
      "max_requests_per_hour": 150,
      "max_turns_per_day": 600,
      "max_audio_bytes_per_day": 314572800,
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
- `default_wait_route_ms` (and per-request `wait_route_ms`) defaults to `4000` ms and accepts up to `25000` ms, leaving headroom for 1–2 min audio STT + retries while staying below iOS Shortcuts' ~30s timeout.
- Each token is strictly scoped to its `allowed_trust_domains` (restricted/shared domains are always rejected) and cannot reach disallowed domains via `target`, `screen_header`, or `voice_prefix`.

## 2. Routing Order (Zero Extra LLM Calls)

1. **Explicit `target`** — actor key or active clone ID (`403` if unknown or forbidden).
2. **`screen_header`** *(legacy alias: `screen_hint`)* — optional read-only Discord top-bar OCR text (`<= 256` chars; never injected into prompts). Handles both ASCII `#` and fullwidth `＃` (`U+FF03`), strips emojis, ASCII/fullwidth brackets (`‹`, `›`, `＜`, `＞`, `〈`, `〉`, `《`, `》`), trailing punctuation chrome (`,`, `，`, `.`, `。`, `)`, `）`), and spaced UI separators. For tight channel dividers (`-`/`·`/`•`/`・`/`_`/`.`/`,`/`，`/`。`/`|`/`｜`), it strips only a single leading icon prefix (pure symbol or `<= 2` OCR chars, consuming consecutive separators) and optional `1..=2`-digit `|`/`｜` channel indexes while preserving suffixed channel names intact so `#emoji·name-suffix` never fragments into a bare base name. Then checks:
   - Active unrestricted Clone Threads: exact normalized title match first, then active-clone-only leading OCR icon artifact stripping (space-separated glyphs, glued `1..=2`-char prefixes on `>= 4`-char names, or `1..=3`-char dual-icon prefixes on `>= 8`-char Thread headers), then unique mobile ellipsis-truncated prefix match (`...`/`…`/`.•`/`•.`/`••`, plus single `•` on `>= 10`-char Thread headers; minimum effective prefix length `>= 4` chars). Both explicit multi-line Thread headers (`<title>\n#<parent>`) and implicit mobile no-`#` Thread subtitles (`<title>\n<parent channel>`) are strictly isolated to active clones (recording `parent_channel_hint` for disambiguation) and return a miss rather than degrading to the parent solo route when archived, renamed, or hosted on another node;
   - Active unrestricted `private_solo` routes: exact normalized match against `display_name`, `actor_key`, `lane_key`, cached Discord channel display name, and hot-reloaded `aliases` (with a strictly unique `1..=2`-char glued icon fallback only on explicit `#`/`＃` single-line channel headers for `>= 3`-char targets; never applied to non-`#` lines so server lists fall through safely).
   - Under **Strategy Y**, a unique `screen_header` hit sets the current channel as the default anchor (and timeout fallback for voice requests) without short-circuiting STT:
     - **Bare position-0 vocative** (e.g., `"Builder, check disk"` or optional filler `"hey, Builder, ..."` without command verbs or polite delegation lead-ins): redirects to the named allowed target (`matched_by: "voice_prefix"`, stripping the vocative prefix), returning `in_target_channel: false` when switching to a different channel or `in_target_channel: true` when addressing the channel already on screen. Cross-domain bare vocatives stay fail-closed.
     - **Delegated / verb phrases & ordinary speech** (e.g., `"ask Builder..."`, `"tell Builder..."`, `"go tell Builder..."`, or prose like `"Builder's plan..."`): stays in the current `screen_header` channel (`matched_by: "screen_header"`, `in_target_channel: true`, keeping the full transcript intact).
     - Misses or ambiguities fall through safely to steps 3–4 with `in_target_channel: false`.
3. **`voice_prefix`** *(when `screen_header` is empty or unmatched)* — position-0 deterministic match after optional filler words: supports both imperative verbs (`tell`/`ask`/`message`/`ping` or Chinese equivalents) and bare alias vocatives; ignores possessive/third-person prose (e.g., `"Builder's..."` stays on default). Always returns `in_target_channel: false`. Cross-domain prefixes are blocked with an owner notice instead of silently misrouting.
4. **`default_target`** — fallback channel validated inside the token's ACL.

Authenticated `202 Accepted` responses return:

```json
{
  "accepted": true,
  "id": "ing-1800000000-1",
  "target": "Builder",
  "target_id": "builder",
  "matched_by": "screen_header",
  "route_source": "screen_header",
  "in_target_channel": true,
  "deep_link": "discord://discord.com/channels/<guild_id>/<channel_or_thread_id>",
  "open_url": "discord://discord.com/channels/<guild_id>/<channel_or_thread_id>"
}
```

Unauthenticated (`401`) and forbidden (`403`) responses never include `deep_link`, `open_url`, `matched_by`, `in_target_channel`, or target metadata.

## 3. Echo, Original `.m4a`/`.caf` Playback & L1 Mobile Push

- Accepted voice notes post an L3 silent echo (`flags: 4096`, `allowed_mentions: {"parse":[]}`) via a cached per-channel **`BatonBird Voice Echo`** Channel Webhook displaying the owner's avatar and display name (`<OwnerName> · 快捷语音` / `<OwnerName> · Voice`; uses `?thread_id=` for Clone Threads). When `/v1/ingress/voice` matches a local `screen_header` anchor `S` without an explicit `target`, BatonBird shares the unified `media::placeholder` state machine with native Discord voice: immediate `0ms` typing renewed every `8s`, zero extra webhook calls if STT finishes within `0.8s`, and one temporary L3 placeholder (`-# 🎙️ Transcribing voice…`) updated at most once on the first retry (`-# ⏳ STT rate-limited (429), retrying…` — or posted directly with the retry notice if a retry starts before `0.8s`). It is patched in place (`with_components=true`) with the final transcript and audio attachment when staying on `S`, or deleted cleanly (swallowing `404`) on Strategy Y redirects or fail-closed STT errors. Channels under `403` webhook cooldown emit `typing` keepalive only and skip Bot placeholders. Native Discord voice transcripts authored by the owner reuse the exact same webhook instance, cache, and placeholder state machine (`<OwnerName> · 语音转写` / `<OwnerName> · Voice Transcript`, preserving `> 500`-char expand buttons), while non-owner senders (`trusted_delegates`, shared rooms) strictly stay on Bot `reply`. If `Manage Webhooks` is missing (`403`) or webhook execution fails, BatonBird caches a short cooldown and degrades seamlessly to Bot `reply` (owner-attributed `-# 🎙️ <OwnerName>（快捷语音）` for External Ingress).
- Both webhook and bot echo paths keep transcripts (`> 500` chars use the expandable button on webhook echoes), normalize uploaded filenames to strictly ASCII (`voice-message.<ext>`) so localized iOS names never break multipart uploads, and attach audio up to `<= 9.5 MiB` (falling back gracefully to text-only if larger or if upload fails).
- **STT retry budget, daily quota circuit breaker & local-only raw-audio Fail-Open**: `gemini_interactions` and `openai_compatible` retry transient read-only STT errors (`http_408`/`http_429`/`http_5xx`, `network_error`, `read_failed`) up to 3 times (`[1000ms, 2500ms, 5000ms]` backoff plus capped `<= 8s` numeric `Retry-After`) within total `timeout` and a cumulative `15s` retry sleep budget (`MAX_STT_RETRY_BUDGET`). If `http_429` carries `Retry-After > 60s` (daily quota exhaustion), BatonBird trips the circuit breaker immediately (`http_429_quota:<secs>`, zero retries, `min(retry_after, 3600s)` hard-skip cooldown with hourly auto-reprobe) and shows the rounded reset window in hours/minutes. If STT fails with an eligible transient/quota/provider error on a strictly **local** target, BatonBird saves the raw audio under `<lane_or_clone_state_dir>/attachments/turn-<msg_id>/0-voice-message.<ext>`, posts or in-place `PATCH`es the silent L3 Owner Webhook echo with `voice-message.<ext>` and a subtle Discord `-# ` subtext warning (no separate alert message), delivers the native `[User Attachments]` prompt directly to the assistant (mirroring native Discord voice Fail-Open), archives locally if `media.retain_media` is enabled, and logs `"stt_fallback": true`. Remote targets — including unmatched or domain-filtered remote Thread headers — strictly fail closed with zero writes to personal `retain_dir`, local attachments, or `ingress/tmp/`. Client `4xx` (`400`, `401`, `403`, `404`, `413`, `415`) and size/duration-skipped payloads remain fail-closed.
- Bot replies keep `message_reference` pointing at the echo with `replied_user: false` and explicit `allowed_mentions.users: [owner]` (`flags: 0`) so mobile clients still trigger native L1 notifications and badges.
- Accepts both `Content-Length` and strictly bounded HTTP/1.1 `Transfer-Encoding: chunked` requests (enforcing `max_body` before buffering) and emits sanitized `ingress_rejected` JSONL entries on any `>= 400` response (never logging tokens, headers, or bodies).

## 4. Public Exposure via Cloudflare Tunnel + Access Service Token

1. Run `cloudflared` pointing `https://ingress.example.com` to `http://127.0.0.1:18499`.
2. Protect the hostname with a **Cloudflare Access Service Auth** policy using a dedicated Service Token (`CF-Access-Client-Id` + `CF-Access-Client-Secret`).
3. Add a Cloudflare WAF rate-limiting rule on `/v1/ingress/*`.

## 5. Client Examples

### Apple Shortcuts (iPhone Action Button)
1. **Record Audio** (finish on tap, AAC `.m4a`).
2. *(Optional)* If frontmost app is Discord: Take Screenshot → Crop top 12% → Extract Text → pass as `screen_header` (stays on device).
3. **Get Contents of URL**: `POST https://ingress.example.com/v1/ingress/voice`
   - Headers: `Authorization: Bearer <TOKEN>`, `CF-Access-Client-Id: ...`, `CF-Access-Client-Secret: ...`
   - Request Body: **Form** (`audio` = Recorded Audio, `screen_header` = OCR text, `wait_route_ms` = `4000`)
4. **If** `in_target_channel` is `false` (and device is unlocked), **Open URL** using `deep_link` (or `open_url`). Skip when `in_target_channel` is `true` to avoid redirect flicker.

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

## 7. Same-Owner Federated Voice Ingress

When your daemon connects to a secondary `same_owner` node over the existing Reverse-WSS federation tunnel (e.g., a private workstation with no public inbound exposure), the Hub ingress endpoint can route voice and text turns straight to synced remote `PrivateSolo` routes and active remote Clone Threads via `POST /v1/federation/control/ingress/forward` — with zero shared Bot tokens and no extra transport layer:

```json
{
  "ingress": {
    "aliases": {
      "node-work:workdesk": ["WorkDesk", "Office"]
    },
    "tokens": [
      {
        "id": "phone-personal",
        "token_secret": { "service": "batonbird-ingress", "account": "phone" },
        "default_target": "assistant",
        "allowed_trust_domains": ["personal", "company"],
        "allow_clones": true
      }
    ]
  }
}
```

Key boundaries:
- **Topology sync & hot-reloaded aliases**: `TopologySync` carries each remote `PrivateSolo` route's cached `channel_name` and `ingress_routable` flag (filtering out `PrivateCollab`, `SharedLocked`, and `Shadow` routes as well as older spokes that do not advertise `ingress_routable`). Unqualified aliases attach to remote actors only when no local actor shares the same key; qualified `"node_id:actor_key"` aliases always target the named node and hot-reload via `batonbird reload`.
- **Fail-closed ACLs & single-hop safety**: Tokens must explicitly include the remote trust domain (e.g., `"company"`) in `allowed_trust_domains`; restricted shared domains are always denied. Forwarded RPCs require `SameOwner` peer trust, `forwarded: true && hop == 1`, matching `channel_id`, and `10`-minute idempotency deduplication on the spoke.
- **Bounded audio & strict retention isolation**: The Hub terminates auth, rate limits, and STT, capping forwarded audio at `4 MiB` (`6 MiB` RPC body limit). Oversized payloads downgrade to text-only (`audio_dropped: true`) before entering the tunnel so active WebSocket sessions never disconnect. Audio targeted at a remote node is **never** written into the Hub's personal `media.retain_dir` (even on STT disabled/failed); only the spoke archives received audio locally when its own `media.retain_media` / `media.retain_dir` is enabled.
- **Offline alerts**: If the target remote node is offline or unreachable, the Hub returns `matched_by: "remote_offline"` (without queueing blind retries) and emits an L1 alert to the owner in the token's default channel.

## 8. Naming Fitness Lint, Live Rename Sync & Dry-Run Header Probing (`v0.24.3`–`v0.24.4`)

Naming convention: **Solo bots keep `#emoji·name` and are never warned for a single leading emoji.** Clone Threads prefer plain-text start, `>=4` normalized chars, distinctive prefix first, and no duplicates.

- **Non-blocking `name_warnings[]`**: returned on `batonbird clone spawn`, `batonbird clone rename`, `batonbird reload`, `--offline-check`, and `--check` (omitted when empty; never blocks operator actions).
  - Clone Thread codes: `duplicate_active_clone_name`, `too_short_for_ocr`, `leading_emoji_or_symbol`, `truncated_prefix_collision` (first ~22 display columns / ~11 fullwidth chars on the same parent channel), `solo_or_alias_collision`.
  - Alias-only codes: `alias_empty_or_too_short` (`<2` normalized chars), `duplicate_ingress_alias` (cross-target conflict).
- **Event-driven live rename sync & 0-token L3 alerts (`v0.24.4`, zero privileged intents)**:
  - **`THREAD_UPDATE` (Clone Threads)**: manual renames in Discord Desktop/Mobile atomically update `clones.json` (plus desktop conversation annotations when bound), push `TopologySync` to connected `SameOwner` federation peers within `<1s`, and stay completely silent when clean. When naming risks exist, one silent L3 `-# ⚠️` subtext (`flags: 4096`) is posted in the thread. CLI `batonbird clone rename` arms an expected-value echo guard so it never posts duplicate L3 subtexts (manual renames to a different title remain active).
  - **`GUILD_CREATE` / `CHANNEL_UPDATE` (Solo channels)**: silently hydrates active unrestricted `PrivateSolo` channel display names on startup (`GUILD_CREATE`), updates `ingress_channel_names` + `local_channel_names` + `IngressServerState` live on rename (`CHANNEL_UPDATE`), triggers `<1s` `TopologySync`, and posts one silent L3 `-# ⚠️` subtext strictly on severe conflicts (`solo_channel_too_short` `<2` normalized chars or `solo_channel_collision` against another active solo channel/alias). Single leading `#emoji·name` titles are never warned.
- **Single-source-of-truth dry-run CLI**:
  ```sh
  batonbird ingress test-header "CloneTitle"$'\n'"#parent-channel" --json
  printf '%s\n' "CloneTitle" "#parent-channel" | batonbird ingress test-header --stdin --token phone-personal --json
  ```
  Runs over local IPC (`<5ms`, zero Discord calls, zero LLM tokens) directly against the live daemon's `resolve_screen_header_with_remotes_diag` (including synced `TopologySync` remote routes/clones, hot-reloaded `ingress.aliases`, and discovered `channel_names`). Returns `ok`, `token_id`, `matched`, `target_id`, `target_kind` (`solo|clone|remote_solo|remote_clone`), `channel_id`, `hdr_present`, `hdr_lines`, `hdr_thread`, `hdr_hit`, `hdr_remote_hint`, and `remote_clones_seen`. When `--token` is omitted, defaults to the first configured token.
