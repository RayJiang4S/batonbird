# Changelog

All notable changes to BatonBird are documented here by version tag.

## `v0.24.6`

- **Unified progressive voice UX across native Discord voice & External Voice Ingress (`src/daemon/media/placeholder.rs`, `src/daemon/media/webhook_echo.rs`, `src/daemon/media/mod.rs`, `src/daemon/ingress/dispatch.rs`, `src/daemon/turn.rs`, `src/daemon/clone/turn_exec.rs`, `src/daemon/gateway_loop.rs`, `src/i18n.rs`)**:
  - Extract `VoicePlaceholderHandle` into the shared `media::placeholder` state machine (`Pending -> Posting -> Posted <-> Patching -> Settled`) used by both External Voice Ingress and all 5 native Discord voice paths (headless solo, desktop solo, headless clone, desktop clone, and solo/clone mid-turn `Steer`).
  - Renew `trigger_typing` immediately at `0ms` and every `TYPING_INTERVAL` (`8s`) so long STT retries never go silent after Discord's 10s typing TTL.
  - Keep fast paths (`< 800ms`) at zero extra webhook calls; on slow STT under `echo_transcript: "reply_subtext"` for owner-authored voice messages, post one silent L3 Owner Webhook placeholder (`-# 🎙️ Transcribing voice…`) and update it at most once via `on_retry` (`-# ⏳ STT rate-limited (429), retrying…` / `-# ⏳ Voice transcription busy, retrying…`). When a retry begins before `800ms`, the initial placeholder `POST` renders the retry notice directly (saving a `PATCH`).
  - Settle completed turns in place via `edit_webhook_message` with the final transcript (preserving `> 500`-char expand buttons) or the bilingual Fail-Open raw-audio notice (sending a single silent fallback echo on fast failures or quota trips). Non-owner senders, webhook `403` cooldowns, `off`, and recovery replays preserve strict identity isolation (`typing` keepalive only during STT, Bot silent fallback at settlement).
  - Avoid duplicate `ProgressHandle` transcribing notices on headless solo turns when the Owner Webhook placeholder is active; in `"trace"` mode, emit the single `⏳` retry transition inside `LiveEvent::EphemeralStatus`.
- **Daily STT quota circuit breaker & cumulative retry sleep budget (`src/daemon/media/mod.rs`, `src/daemon/media/gemini.rs`, `src/daemon/media/openai_compat.rs`, `src/i18n.rs`)**:
  - Parse full positive integer `Retry-After` seconds before clamping retry sleep delays (`<= 8s`). When `http_429` arrives with `Retry-After > 60s` (such as exhausted daily quotas returning hours-long windows), immediately trip the circuit breaker with `http_429_quota:<secs>` (zero wasted retries), enter instant Fail-Open (or failover to the next configured provider), emit `media_stt_quota_breaker` JSONL, and place the provider into a bounded hard-skip cooldown (`min(retry_after, 3600s)`) so subsequent voice notes skip immediately while auto-reprobing hourly.
  - Format quota-trip notices bilingually with rounded hours or minutes (`-# ⚠️ Daily STT quota reached (resets in ~Xh); raw audio forwarded to assistant` / Chinese equivalent).
  - Enforce a cumulative `MAX_STT_RETRY_BUDGET` (`15s`) inside `retry_stt_with_budget_and_hooks`: normal backoff schedules (`1s + 2.5s + 5s = 8.5s`) still complete all 4 attempts, while repeated `8s` `Retry-After` throttles stop after one full `8s` sleep to keep worst-case waits under `~18s`.
- **Consistent STT telemetry & RED 4-tuple (`src/daemon/telemetry.rs`, `src/daemon/media/mod.rs`, `src/daemon/cli.rs`)**:
  - Fix native Discord voice preprocessing so `AudioPreprocessOutcome::Failed` calls `record_stt_fail_open()` alongside External Voice Ingress.
  - Add lock-free `stt_ok` (uncached successful transcriptions) and `stt_429` (HTTP 429 encounters) counters, expanding `runtime_stats` to 18 counters and rendering `stt(ok=... retry=... 429=... fail_open=...)` in `batonbird status --stats`.
- **Zero-regression modular splits (Waves 1–3)**:
  - Complete pure mechanical splits of the 5 largest monolithic source files (`src/daemon/ingress/tests/`, `src/daemon/slash/`, `src/daemon/cockpit/`, `src/daemon/clone/`, and `src/daemon/desktop_ipc/`) into cohesive submodules with zero external API, behavior, or dependency changes.

## `v0.24.5`

- **Hardening for concurrent voice ingress, STT failover, bounded maps & topology propagation (`src/daemon/ingress/auth.rs`, `src/daemon/ingress/mod.rs`, `src/daemon/ingress/dispatch.rs`, `src/daemon/media/`, `src/daemon/turn.rs`, `src/daemon/clone.rs`, `src/daemon/image_guard.rs`, `src/daemon/watchdog.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/desktop_ipc.rs`)**:
  - Replace `IdempotencyCache` check-then-insert with atomic two-state `claim_or_get()` (`InProgress` + `Condvar` + RAII abort-on-drop guard), returning `409 Conflict` (`Retry-After: 2`) only on wait timeout and preventing concurrent mobile retries or Hub-to-Spoke forwards from double-dispatching.
  - Scope `MediaSemaphore` strictly around individual HTTP/CLI attempts (releasing slots before retry backoff sleeps). In multi-provider chains, cap `http_429` retries to one `1s` retry before failing over with a 60s per-provider cooldown (`media_stt_provider_fallback`), while single-provider setups keep the full 4-attempt schedule (`[1s, 2.5s, 5s]`).
  - Bound long-lived runtime maps: `ConversationLocks` evicts idle entries on guard drop; `CloneRegistry` prunes idle `cancellers`/`in_flight`/`in_flight_started` entries on archive; `ImageGuardStore::prune_stale` removes archived `clone:*` scopes at startup and during watchdog maintenance (writing disk only when shrunk).
  - Propagate `notify_topology_dirty()` from `handle_reload`, `handle_delivery_set`, and all `CloneRegistry` lifecycle mutators, and guard temp audio paths with `TempAudioCleanupGuard` on spawn failure and spoke retention handoff.
  - Deduplicate `merged_channel_names_snapshot()` onto `DesktopIpcContext`, drop redundant `IngressServerState.channel_names`, simplify `match_solo_targets_for_norms` to reuse `solo_target_candidates`, and report distinct `ingress.echo_audio_attachment` / `ingress.default_wait_route_ms` fields during `batonbird reload`.
- **Human-readable bilingual STT notices, 4 new runtime counters & macOS CI trigger (`src/i18n.rs`, `src/daemon/telemetry.rs`, `src/daemon/cli.rs`, `.github/workflows/macos.yml`)**:
  - Map internal STT codes (`http_429`, `network_error`/`read_failed`/`http_408`, `http_5xx`, `empty_transcript`, etc.) to concise bilingual labels in Fail-Open echo subtexts and fail-closed owner alerts while preserving raw codes in JSONL logs.
  - Extend `runtime_stats` from 12 to 16 lock-free atomic counters (`ingress_accepted`, `stt_retries`, `stt_fail_open`, `live_renames`) across `status --json` and `status --stats`.
  - Enable automatic `macos.yml` CI runs on `push` to `main` (ignoring `**.md` and `docs/**`).
  - Refresh `docs/architecture.md`, `docs/federation.md`, and `docs/daemon.md` to evergreen module layouts and current feature coverage.

## `v0.24.4`

- **Event-driven Gateway rename sync & 0-token live warnings (`src/daemon/clone.rs`, `src/daemon/ingress/lint.rs`, `src/daemon/gateway_loop.rs`, `src/i18n.rs`, `src/daemon_config.rs`, `src/daemon/ingress/mod.rs`)**:
  - Synchronize manual Discord Clone Thread renames directly from `THREAD_UPDATE` into `clones.json` (and desktop conversation annotations when applicable), run the `v0.24.3` naming lint immediately, stay silent when clean, and post one silent L3 `-# ` subtext (`flags: 4096`) when risks exist (short normalized length, leading emoji/symbol, duplicate active name, truncated prefix collision, or solo/alias collision).
  - Add a dedicated `rename_sync_guards` expected-value echo suppression map armed before CLI `handle_clone_rename` PATCH calls so CLI renames (which already return JSON `name_warnings[]`) never trigger duplicate L3 subtexts while manual renames to a different title and Lock/Unlock events remain unaffected.
  - Hydrate active unrestricted `PrivateSolo` channel display names silently from `GUILD_CREATE` and sync live renames via `CHANNEL_UPDATE` (reusing existing `GUILDS` intent with zero privileged intents), overlaying live names inside `IngressServerState::channel_names_snapshot` and alerting strictly on severe routing conflicts (`solo_channel_too_short` `< 2` normalized chars or `solo_channel_collision`). Single leading `#emoji·name` titles are never warned.
- **Sub-second `SameOwner` federation `TopologySync` wakeup (`src/daemon/federation/mod.rs`, `src/daemon/federation/control.rs`, `src/daemon/federation/reverse_tunnel.rs`)**:
  - Add a coalesced atomic `TOPOLOGY_DIRTY_GEN` signal bumped on clone rename/archive/revive and solo channel name updates so connected Reverse-WSS tunnels push `TopologySync` within `<200ms` (instead of waiting for the 5-second periodic digest check), keeping Hub OCR routing immediately aligned after manual remote renames with zero wire-format breakage.

## `v0.24.3`

- **Non-blocking 0-token naming fitness lint (`src/daemon/ingress/lint.rs`, `src/daemon/clone.rs`, `src/daemon/check.rs`, `src/daemon/desktop_ipc.rs`, `src/daemon/cli.rs`)**:
  - Emit structured `name_warnings[]` (omitted when empty via `skip_serializing_if` semantics) on `clone spawn`, `clone rename`, `reload`, `--offline-check`, and `--check` without ever blocking operator actions.
  - Clone Thread checks: `duplicate_active_clone_name` (same `owner_bot` or same `parent_channel`, including synced `same_owner` remote clones), `too_short_for_ocr` (`< 4` normalized chars), `leading_emoji_or_symbol` (non-alphanumeric leading char), `truncated_prefix_collision` (first `~22` display columns / `~11` fullwidth chars colliding on the same parent channel), and `solo_or_alias_collision` (matching a routable solo bot/channel/alias).
  - Solo bots keep `#emoji·name` and are NEVER warned for single leading emojis; `ingress.aliases` is checked solely for `alias_empty_or_too_short` (`< 2` normalized chars) and cross-target `duplicate_ingress_alias`.
  - Add read-only `load_active_clones_readonly` for `--offline-check` and `--check` so disk state is never mutated.
- **Single-source-of-truth dry-run CLI `batonbird ingress test-header` (`src/desktop_pull/ipc.rs`, `src/daemon/desktop_ipc.rs`, `src/daemon/cli.rs`, `src/daemon/mod.rs`, `src/daemon_config.rs`, `src/daemon/federation/mod.rs`, `src/daemon/ingress/mod.rs`)**:
  - Persist discovered Discord channel display names inside `HotDaemonState.ingress_channel_names` (preserved across `reload`).
  - Add `batonbird ingress test-header [<ocr_text>] [--stdin] [--token <id>] [--socket <path>] [--json]` running over local IPC (`<5ms`, zero Discord calls, zero LLM tokens) directly against live `resolve_screen_header_with_remotes_diag`, returning `ok`, `matched`, `target_id`, `target_kind` (`solo|clone|remote_solo|remote_clone`), `channel_id`, `hdr_present`, `hdr_lines`, `hdr_thread`, `hdr_hit`, `hdr_remote_hint`, and `remote_clones_seen` (defaulting to the first configured token when `--token` is omitted, returning structured errors when ingress is disabled or `--token` is missing).

## `v0.24.2`

- **Mobile no-`#` Thread header isolation, active-clone icon OCR stripping & safe diagnostics (`src/daemon/ingress/router.rs`, `src/daemon/ingress/dispatch.rs`, `docs/recipes/external-voice-ingress.md`)**:
  - Detect Discord iOS two-line Thread headers even when the parent channel subtitle lacks a leading `#` (after filtering clock/status-bar lines such as `11:33` + Focus-mode glyph): if the first meaningful line does not start with `#` or match any solo route and a following subtitle line matches a known local or remote `ingress_routable` solo route (allowing a single leading icon/symbol prefix), isolate strictly to active Clone Threads and record `parent_channel_hint` so unmatched Threads never fall back to the parent solo route.
  - Handle real Apple Vision OCR quirks across channel and clone headers: fullwidth hash (`U+FF03`), expanded OCR channel separator variants (`.`, `,`, fullwidth comma/period/pipe) and trailing punctuation chrome, optional `1..=2`-digit leading `|` or fullwidth vertical bar (`U+FF5C`) channel index stripping, `#`-prefixed-only glued `1..=2`-char solo icon fallback (`>= 3`-char targets, strictly unique), `1..=3`-char dual-icon glued prefix stripping for long (`>= 8`-char) Clone Threads, and bullet-dot ellipsis endings (`.•`, `•.`, `••`, and single `•` on `>= 10`-char Thread headers).
  - Add 5 zero-plaintext diagnostic fields (`hdr_present`, `hdr_lines`, `hdr_thread`, `hdr_hit`, `remote_clones_seen`) to `ingress_accepted` JSONL logs for rapid triage without recording OCR text or clone names.
- **STT retry backoff hardening & local-only External Voice Ingress raw-audio Fail-Open (`src/daemon/media/mod.rs`, `src/daemon/media/gemini.rs`, `src/daemon/media/openai_compat.rs`, `src/daemon/ingress/router.rs`, `src/daemon/ingress/dispatch.rs`, `docs/recipes/external-voice-ingress.md`)**:
  - Upgrade `STT_RETRY_BACKOFFS` from `[500ms, 1500ms]` (3 total attempts) to `[1000ms, 2500ms, 5000ms]` (4 total attempts), honor numeric `Retry-After` response seconds capped at `8s` and bounded strictly by total `timeout`, and preserve the exact last failure code (such as `http_429`) when the deadline expires instead of masking it as `network_error`.
  - When STT fails with an eligible transient/provider error (`http_408`/`http_429`/`http_5xx`, `network_error`, `read_failed`, `invalid_json`, `empty_transcript`, `concurrency_timeout`, `cli_*`, `no_providers`, `api_key_missing`) on a strictly **local** External Voice Ingress target, persist raw audio under `<lane_or_clone_state_dir>/attachments/turn-<msg_id>/0-voice-message.<ext>`, post or patch-in-place the silent L3 Owner Webhook echo with `voice-message.<ext>` and a subtle Discord `-# ` subtext fallback notice (no separate alert message; Plan B Bot fallback also renders clean `-# ` lines without `> -#`), dispatch the native `[User Attachments]` prompt (matching Discord native audio Fail-Open), retain the original audio locally if enabled, and tag `ingress_accepted` with `stt_fallback: true`.
  - Track `ScreenHeaderDiag.hdr_remote_hint` for matched and unmatched/filtered remote Thread headers and remote solo channels so remote targets strictly fail closed with zero writes to personal `retain_dir`, local lane attachments, or `ingress/tmp/` whenever STT fails; client `4xx` and `Skipped` payloads remain fail-closed.
  - Raise `MAX_INGRESS_WAIT_ROUTE_MS` from `10_000` to `25_000` ms (keeping `DEFAULT_INGRESS_WAIT_ROUTE_MS` unchanged at `4_000` ms) so 1–2 minute voice notes can wait for STT + retries and still receive `deep_link`/`open_url` below iOS Shortcuts' ~30s timeout.

## `v0.24.1`

- **Zero-token voice ingress placeholder feedback (`src/preview/http.rs`, `src/daemon/ingress/dispatch.rs`, `src/daemon/ingress/mod.rs`)**:
  - When `/v1/ingress/voice` matches a local `screen_header` anchor `S` without an explicit `target`, trigger an immediate `0ms` `POST /channels/{S}/typing` indicator and serialize a `0.8s` deferred timer against STT completion via a mutex-guarded state machine (`Pending`/`Posting`/`Posted`/`Settled`) to eliminate orphan placeholder races.
  - When STT exceeds `0.8s` and the channel webhook is available (not in `403` cooldown), post an L3 silent Owner-branded placeholder (`-# 🎙️ Transcribing voice…` / localized equivalent, `?thread_id=` on Clone Threads), then either `PATCH` it in place (`with_components=true`, ASCII `voice-message.<ext>` attachment, expandable button for `> 500`-char transcripts, text-only/re-send fallback on upload error) when staying on `S`, or silently `DELETE` it (swallowing `404`) on Strategy Y cross-channel redirects or STT failures. Channels under `403` webhook cooldown emit `typing` only and skip Bot placeholders.
- **Same-owner federated voice ingress (`src/daemon/federation/`, `src/daemon/gateway_loop.rs`, `src/daemon/ingress/`)**:
  - Reuse the existing `same_owner` Reverse-WSS control plane with `PATH_CONTROL_INGRESS_FORWARD` (no public spoke exposure, no shared Bot tokens, no new transport layer), raising `TUNNEL_MAX_MESSAGE_BYTES` to `6.5 MiB` with an independent `4 MiB` audio / `6 MiB` RPC body limit and `12s` forward timeout.
  - Sync `RemoteRouteSummary.channel_name` (discovered asynchronously at startup) and `ingress_routable` (strictly active unrestricted `PrivateSolo` routes) in `TopologySync` snapshots, keeping backward compatibility with older spokes via `#[serde(default)]` and filtering non-routable remote routes out of all ingress resolvers.
  - Support qualified `ingress.aliases["node_id:actor_key"]`, `screen_header` OCR matching for remote solo channels and active remote Clone Threads (preserving multi-line thread isolation and leading-icon-only stripping), Strategy Y cross-node redirects, and explicit `node_id:target` routing while enforcing `allowed_trust_domains`, `allow_clones`, and `SameOwner` tier fail-closed checks.
  - Enforce a strict single-hop loop guard (`forwarded: true && hop == 1`), `10`-minute spoke idempotency deduplication, explicit offline/unreachable owner alerts, upfront pre-send payload-size downgrade to text-only (`audio_dropped: true` so oversized audio never disconnects the tunnel), and strict retention isolation (remote-targeted audio is never archived in the Hub's personal `media.retain_dir`, leaving archival solely to the spoke's local retention policy).
- **Ephemeral ingress transcript sidecar hygiene (`src/daemon/media/mod.rs`, `src/daemon/media/retain.rs`, `src/daemon/ingress/dispatch.rs`)**:
  - Skip writing `<audio>.transcript.json` cache sidecars for ephemeral External Voice Ingress STT calls so transient voice transcripts (especially remote/cross-domain turns) never persist under `ingress/tmp/`.
  - Add `remove_temp_media_and_sidecar`, an RAII `TempAudioCleanupGuard` covering all exit paths (including failures, denials, remote forwards, and panics), and `Drop` cancellation for `VoicePlaceholderHandle`.

## `v0.24.0`

- **Optional loopback-only External Voice & Text Ingress (`src/daemon/ingress/`, `src/daemon_config.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/watchdog.rs`)**:
  - Add zero-dependency `POST /v1/ingress/voice` (`multipart/form-data` with UTF-8 fields + raw `audio/*`) and `POST /v1/ingress/text` (`application/json`) behind an optional `ingress` config block defaulting to disabled and strictly constrained to loopback addresses (`127.0.0.1` / `[::1]`).
  - Implement container magic-byte sniffing (`ftyp`/`OggS`/`RIFF+WAVE`/`FORM+AIFF`/`fLaC`/`caff`/`WebM`/`ID3`/AAC/MP3), pre-auth body guards (bounded `Transfer-Encoding: chunked` decoding with conflicting-header rejection, 16 KiB header cap, 4 concurrent conns, 15s I/O timeout, 15 MiB default audio cap), sanitized `ingress_rejected` JSONL telemetry on all `>= 400` responses, constant-time multi-token Bearer auth with per-token `allowed_trust_domains`/`allowed_targets`/`allow_clones`, 10-minute `Idempotency-Key` dedupe, persistent UTC-day budget (`<state_dir>/ingress/budget.json`) with generous high-frequency defaults (`20/min`, `150/hr`, `600 turns/day`, `300 MiB/day`), configurable 50% soft warning and 100% `429` circuit breaker, and consecutive-`401` burst alerts.
  - Add deterministic 0-token 4-tier Strategy Y routing (`explicit target` > read-only `screen_header` / legacy `screen_hint` with fullwidth bracket stripping, leading-icon-only channel stripping that preserves suffixed names, strict multi-line Thread header isolation from parent solo routes, bare-vocative cross-channel redirect that preserves `in_target_channel: true` on same-channel hits, delegated/verb phrases kept on `screen_header`, and STT-timeout fallback to the matched screen channel > position-0 `voice_prefix` with hot-reloaded `ingress.aliases`, longest-first verb suffix stripping, and possessive/third-person prose guards > `default_target`), returning `matched_by`, exact `in_target_channel`, `deep_link`, and `open_url` (`discord://discord.com/channels/<guild>/<channel>`) strictly on authenticated `202 Accepted` responses with optional `wait_route_ms` fast-path fallback.
  - Deliver accepted messages via L3 silent Owner-branded Channel Webhook echoes (`BatonBird Voice Echo` with cached owner avatar/display name, `?thread_id=` support, `allowed_mentions: {"parse":[]}`, ASCII-normalized `voice-message.<ext>` audio attachments up to `9.5 MiB` with text-only fallback, and automatic owner-attributed Bot fallback with 403 cooldown) plus direct internal dispatch (desktop `ping_owner_on_reply` + headless `execute_ingress_headless_turn` / `CloneTurnNotifyMode::ExternalIngress` + mid-turn `Steer`) so Bot replies always trigger native L1 mobile notifications without echo loops.
  - Reuse the same shared `BatonBird Voice Echo` cache (`src/daemon/media/webhook_echo.rs`, embedded in `TranscriptEchoStore`) for native Discord voice transcript echoes (`echo_transcript`) strictly when the sender is the owner (localized `<OwnerName> · Voice Transcript` username, preserving `> 500`-char interactive expand buttons and `?thread_id=` routing), keeping non-owner senders (`trusted_delegates`, `shared_room`/`family_restricted`) on Bot `reply` and gracefully falling back on `403`/cooldown/send failure.
  - Add 1-hour stale temporary audio cleanup in watchdog maintenance, live `--check` credential verification, and bounded transient STT retries in `gemini_interactions` and `openai_compatible` (up to 2 retries with `500ms`/`1500ms` backoff and a fresh HTTP `Agent` per attempt, strictly capped by total `timeout` and never retrying client `4xx` errors except `408`/`429`).
- **Top-level optional side-channel media retention (`src/platform/fs.rs`, `src/daemon/media/retain.rs`, `src/daemon/turn.rs`, `src/daemon/clone.rs`)**:
  - Add hot-reloadable `media.retain_media` and `media.retain_dir` (default disabled, preserving 20-turn / 256 MiB rolling attachment cleanup). Asynchronously retains Discord and ingress voice/image files under `<dir>/YYYY-MM-DD/<ts>-<source>-<actor>-<id>.<ext>` (+ `.transcript.json`) via same-filesystem hard links with atomic `0600` copy fallback.
  - Add `platform::fs::verify_retain_root_mounted` so unmounted macOS `/Volumes/*` roots fail closed without creating shadow directories on the boot volume.
- **Docs & recipe (`docs/recipes/external-voice-ingress.md`, `src/daemon/init.rs`, `skills/batonbird/SKILL.md`, `README.md`, `README.zh-CN.md`)**:
  - Add the 8th optional recipe covering Apple Shortcuts Action Button, optional top-bar `screen_header` OCR, Cloudflare Tunnel + Access Service Token, Raycast/`curl`/Tasker examples, and local-only trace retention boundaries.

## `v0.23.6`

- **Zero-token AGY image pressure sentinel (`src/daemon/image_guard.rs`, `src/daemon_config.rs`, `src/daemon/model_badge.rs`)**:
  - Add a `256 KiB` reverse chunked `transcript.jsonl` scanner (capped at `8 MiB`, carrying partial lines across chunk boundaries and pre-filtering for `"CHECKPOINT"` / `"media"`) that counts all `status == "DONE"` `USER_INPUT.media` and `GENERIC.media` `image/*` items accumulated since the latest `CHECKPOINT` (`status == "DONE"`) across Antigravity Desktop and headless AGY (including `read_file`, `generate_image`, multi-image uploads, and extensionless HEIC while excluding tool errors and non-image media).
  - Add hot-reloadable `media.image_guard` (`enabled=true`, `warn_images=100`, `high_images=200`, `urgent_images=260`, `idle_debounce_secs=900`, `urgent_idle_secs=120`, `auto_compact_headless=true`, `failure_cooldown_secs=3600`, `restart_required = []`) with bounds validation and sanitized `media_audit_json` output.
  - Persist reminder deduplication and circuit-breaker state atomically (`0600`) in `<state_dir>/image-guard-state.json`: `100..199` emits a one-time reminder per `checkpoint_step` (resetting on each new `CHECKPOINT`), while `200+` reminds on every Antigravity Desktop turn (no remote Desktop compact API exists).
  - Extend `BadgeDecoration` with `footer_notice` and `with_footer_notice` so image reminders coexist cleanly with `model_badge`, top `-# ` headers, trailing `-# <@uid>` L1 mentions, and Discord's 2000 UTF-16 limit.
- **Five-gate idle auto-compact for headless AGY (`src/daemon/image_guard.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/turn.rs`, `src/daemon/clone.rs`, `src/daemon/slash_exec.rs`, `src/daemon/telemetry.rs`)**:
  - Add a 30s low-frequency background scanner enforcing 5 safety gates before compacting eligible headless AGY routes and active Clone Threads: idle debounce (`900s`, shortened to `120s` at `>= 260` images), `in_flight == false && queued == 0` with non-blocking `conv_locks.try_lock`, no pending `ask` approval, no open `peer_bus`/`collab` chain, and no active `failure_cooldown_secs` circuit breaker.
  - Re-scan `transcript.jsonl` after locking to avoid racing manual `/compact` or new turns, verify a real new `CHECKPOINT` before emitting one L3 silent (`flags: 4096`) completion receipt, and enter a 60-minute persisted cooldown (degrading to footer reminders) on errors or missing checkpoints.

## `v0.23.5`

- **Hot-reloadable node `display_name` shared across Live Cockpit and `/jobs` (`src/daemon_config.rs`, `src/daemon/cockpit.rs`, `src/daemon/jobs.rs`)**:
  - Add optional `display_name` to `FederationConfig` and `FederationNodeConfig` (control chars mapped to spaces, Markdown control chars stripped, 40-char cap, leading-Emoji dedupe so custom Emoji names never duplicate the default desktop icon).
  - Resolve display labels in 3 tiers (Hub `federation.nodes[].display_name` -> Spoke `NodeTopologySnapshot.display_name` -> `node_id`) while keeping `node_id` as the sole protocol, routing, `custom_id`, and log key; `batonbird reload` hot-reloads both fields with `restart_required = []`.
- **Unified single-channel multi-node Live Cockpit (`src/daemon/cockpit.rs`, `src/daemon/federation/control.rs`, `src/daemon/federation/tests.rs`, `src/discord_interactions.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/slash.rs`)**:
  - Extend `NodeTopologySnapshot`, `RemoteRouteSummary`, and `RemoteCloneSummary` strictly with `#[serde(default)]` fields (`display_name`, `started_epoch`, `stage_note`, `badge_label`, `pending_asks`, `recent_completions`) for seamless backward compatibility with `v0.23.4` spokes.
  - Aggregate top-level KPIs (online, running, pending attention, unread completions), merge `Pending Attention` and `Unread Completions` across local and reachable `same_owner` nodes with node labels and Discord jump links, add remote clear watermarks with best-effort `PATH_CONTROL_COCKPIT_CLEAR_RECENT` fanout on `Mark all read`, and render equal per-node hierarchical running trees (including local `🟢`/`⚠️` online indicator parity).
  - Add owner-only `bb:cockpit_node:<local|node_id>` bottom drill-down buttons (shown only when `same_owner` nodes exist) opening ephemeral Components V2 per-node detail cards within Discord's 40-component / 4000-char caps, and resolve headless route `badge_label` values via `effective_engine_for_route` with `models[0]`/`models[1]` defaults.
- **Mobile-friendly two-line select options (`src/daemon/cockpit.rs`, `src/daemon/jobs.rs`)**:
  - Format `bb:cockpit_browse_clones` with pure assistant display names in `label` and node + idle-clone counts in `description` (single-node and multi-node, EN and ZH).
  - Clean `bb:jobs_dispatch:*` option `label`s by moving friendly node labels out of `[node_id]` prefixes into `description`.

## `v0.23.4`

- **Headless AGY `Orchestrator` planner effort badge (`src/daemon/model_badge.rs`, `src/daemon/turn.rs`, `src/daemon/clone.rs`, `src/daemon/slash_model.rs`)**:
  - Add `format_headless_agy_badge_model` and `format_headless_badge_model` and extend `resolve_headless_executed_badge` with `requested_planner` so headless AGY orchestrators display `Orchestrator (Neon) · <Effort>` / `Orchestrator (Carbon) · <Effort>` derived from the resolved planner (`High` for persistent ACP defaults; dynamic `Low`/`Medium`/`High`/`XHigh` for one-shot CLI turns).
  - Keep Antigravity Desktop orchestrator badges pure (`Orchestrator (Neon)` / `Orchestrator (Carbon)`) with no effort suffix where planner effort is not independently selectable.
  - Reuse `resolve_agy_acp_selection` in headless `turn.rs` and `clone.rs` and align Drift Guard expectations across `clone switch`, `/model`, and engine switches so planner-qualified labels never trigger false drift alerts while real cross-family drift still warns once.

## `v0.23.3`

- **Fix desktop `Orchestrator` silent downgrade lock-in (`src/desktop_pull/transcript.rs`, `src/daemon/desktop_ipc.rs`)**:
  - Switch desktop model reconciliation (`resolve_desktop_effective_model`) to intent-only last-writer-wins: only explicit `<USER_SETTINGS_CHANGE>` records (outside `<USER_REQUEST>`), `/model` overrides, and static `config.desktop_model` are authoritative. Bare `PLANNER_RESPONSE` observations remain read-only telemetry for unconfigured sessions and can never overwrite `config.desktop_model` or feed internal execution sub-models back into `--as-user --model=`.
  - Add `is_orchestrator_exec_submodel` (`gemini-flash-worker-*`, `gemini-helium-*`, `gemini-4-helium-*`, `gemini-4-hydrogen-*`), keep `merge_trace_model` from overwriting active `Orchestrator` labels with planner/executor sub-steps, and scan `PLANNER_RESPONSE` during reverse chunked backscans past the 768 KiB tail window so long `plan_execute` sessions resolve back to `Orchestrator (Neon)` / `Orchestrator (Carbon)` instead of latching onto `gemini-helium-high`.
  - Align desktop route `session rotate` model resolution with `resolve_desktop_effective_model` so rotated sessions do not inherit misattributed sub-models.
- **Compact Discord `model_badge` & always-on Model Drift Guard (`src/daemon/model_badge.rs`, `src/daemon_config.rs`, `src/daemon/turn.rs`, `src/daemon/clone.rs`, `src/daemon/desktop_mirror.rs`, `src/daemon/trace_observer.rs`, `src/daemon/desktop_ipc.rs`, `src/daemon/slash_model.rs`)**:
  - Add hot-reloadable `delivery.model_badge` (default `"always"`) and per-route `routes[].model_badge` (`"always" | "on_change" | "off"`), rendering concise `<Short Name> · <Effort>` labels (`Gemini Neon · High`, `Codex 5.4 · Medium`, `Claude Opus · High`) and clean `Orchestrator (Neon)` / `Orchestrator (Carbon)` labels with no context percentage clutter.
  - Enforce anti-sandwich placement: merge badges inline into existing top `-# ` source headers (`-# 💻 Desktop reply · Orchestrator (Neon)`) or trailing `-# <@uid>` lines (`-# <@uid> · Orchestrator (Neon)`), otherwise append a single `-# <badge>` line on the last segment only.
  - Enable an always-on Model Drift Guard (even when `model_badge` is `"off"`) that warns once per unexpected session-level drift (`> ⚠️ Model changed: ...`) without false-firing on intentional `/model`, `clone switch`, `session rotate --model`, or internal `Orchestrator` sub-steps.

## `v0.23.2`

- **Adaptive `/jobs` `Tier` sub-filter row (`src/daemon/jobs.rs`, `src/discord_interactions.rs`)**:
  - Add `TierFilter { All, T0, T1, T2, Other }` reusing `bb:jobs_sub:tier:<all|t0|t1|t2|other>:<node>:<owner>` and extend `valid_jobs_subfilter` with `"t0" | "t1" | "t2" | "other"`.
  - Render 4 compact buttons with live counts by default (`All`, `T0 (N)`, `T1 (N)`, `T2 (N)`), dynamically appending `Other (N)` as a 5th button only when `Other > 0` or currently selected, while staying well within Discord's 40-component Components V2 budget (28/40 worst case across multi-node + dispatch + pagination).
- **`/jobs` multi-node filter polish (`src/daemon/jobs.rs`)**:
  - Normalize stale `owner` filters back to `"all"` when switching nodes if the previous owner is absent from the target node's active jobs, preventing false empty lists and keeping dropdown defaults accurate.
  - Pin single-filter headings and totals into `header_block` for both `Tier` and `Cadence` views (matching `Recent`) so pagination preserves context across pages.
  - Show `Other` tier counts in both V2 and legacy embed `Overview` summaries whenever `Other > 0`.
- **Docs alignment (`README.md`, `README.zh-CN.md`, `docs/daemon.md`, `docs/recipes/scheduled-jobs.md`, `skills/batonbird/SKILL.md`)**:
  - Update version references to `v0.23.2`, replace stale `Disabled` with `Tier` in the 5-view `/jobs` lists, and document the adaptive `Tier` sub-filters.
- **Test stability (`src/daemon/federation/tests.rs`)**:
  - Replace hardcoded `observed_at` timestamps in `v0220_control_rpc_hides_spawn_clone_sanitizes_jobs_dispatches_and_force_refreshes_quota` with timestamps relative to the current UTC epoch so the fixture no longer expires after 24 hours.

## `v0.23.1`

- **Cooperative cross-platform graceful shutdown IPC (`src/daemon/telemetry.rs`, `src/desktop_pull/ipc.rs`, `src/daemon/desktop_ipc.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/cli.rs`, `src/daemon/mod.rs`)**:
  - Add `batonbird shutdown [--grace <secs>] [--json] [--socket <path>]` (`grace` clamped to `0..=60`, default `12s`) triggering `draining=true` and `STOPPING=true` through the authenticated local IPC socket so Windows upgrades drain and persist `restart-pending.json` symmetrically with macOS `SIGTERM` instead of hard-killing via `TerminateProcess`.
- **Automatic `peer_bus` headless restart recovery (`src/daemon/restart_recovery.rs`, `src/daemon/turn.rs`, `src/daemon/clone.rs`, `src/daemon/peer_bus.rs`, `src/daemon/gateway_loop.rs`)**:
  - Extend `restart-pending.json` backward-compatibly with optional `peer_bus` metadata so interrupted headless lane and clone `dispatch`/`followup` turns auto-replay at most once within 10 minutes with `[SYSTEM_RECOVERY]` anti-duplicate guardrails (suppressing spurious failure escalations during shutdown and surfacing a manual `bb:resume:` button on a second interruption).
  - Unify live dispatch and recovery onto shared `spawn_headless_clone_peer_turn` / `spawn_headless_lane_peer_turn` helpers and skip Discord channel-watermark filtering for synthetic epoch-ms peer-bus IDs.
- **Canonical IR path & Codex extraction fixes (`src/daemon/ir.rs`, `src/daemon/engines/adapter.rs`, `src/daemon/engines/handoff.rs`)**:
  - Replace whitespace splitting in `extract_paths_from_value` with a shell-aware tokenizer preserving quoted spaces, parentheses, Unicode, `\\\n` continuations, `KEY=/path` values, and Windows drive paths while filtering flags and URLs.
  - Fix Codex IR blind spots: parse `compacted.replacement_history`, `CommandExecution`, and `FileChange` items; hash tool summaries with `args_digest` and short previews so distinct `exec` calls do not collapse; strip legacy `[RELAY_AUTO_REPLY]:` / `[CLONE_CTX]` / `[INBOUND |` prefixes; check `~/.codex/archived_sessions` as fallback; and upgrade `trim_events` to drop oldest `ToolSummary` entries before conversation turns.
- **Trust-domain conflict diagnostics (`src/daemon/teleport/rpc.rs`, `src/daemon/teleport/mod.rs`, `src/daemon/cli.rs`)**:
  - Include non-sensitive `source_trust_domain`, `target_trust_domain`, and `allowed_trust_domains` fields in `403 federation_trust_domain_denied` and offline `teleport_trust_domain_mismatch` responses and render them in human CLI output.
- **Unidirectional `desktop_proxy` IR extraction & lossless cold-IR backfill (`src/daemon/teleport/{mod,rpc}.rs`, `src/daemon/desktop_ipc.rs`, `src/desktop_pull/ipc.rs`, `src/daemon/cli.rs`)**:
  - Allow `ir inspect --refresh`, `teleport plan|run|export|backfill` to read `transcript.jsonl` unidirectionally from non-restricted `desktop_proxy` clones (including archived sources) and `local_peers`, keeping bidirectional desktop migration Phase 2 and rejecting `desktop_proxy` or archived clones as backfill targets.
  - Add online `batonbird teleport backfill <src> --to <node> --target-clone <dst> [--allow-degraded] [--json]` (`POST /v1/federation/control/teleport/backfill`) and offline `batonbird teleport import --input <file.bbtp> --attach <dst> [--json]` to idempotently merge historical Canonical IR events into an existing active headless clone's private cold archive without modifying `clones.json`, live sessions, or workspaces.

## `v0.23.0`

- **Desktop auto-reply `reply_gen_advanced` race fix (`src/desktop_pull/hub.rs`, `src/daemon/desktop_ipc.rs`, `src/daemon/desktop_mirror.rs`)**:
  - Stop internal `desktop_auto_reply` delivery, recovery, cancellation, and idle backstop paths from bumping `channel_reply_gen`, keeping `channel_reply_gen` strictly scoped to manual CLI `batonbird reply`/`send` calls (keeping `passive_fold_state` intact for trace card folding).
  - Track a bounded per-channel `(gen, target_msg_id)` ring in `DesktopHub` (`MAX_REPLY_GEN_HISTORY_PER_CHANNEL = 16`) with fail-closed `has_manual_reply_since` matching so targeted manual replies never suppress unrelated queued auto-reply turns, while untargeted sends and wrapped histories fail closed to prevent double-sends.
  - Refresh `turn_start_reply_gen` against live Hub state (`effective_reply_gen`) across every turn boundary and evaluate skip checks via `reply_gen_advanced_for` (preserving synthetic caller-supplied `reply_gen` advances). Add regression test `consecutive_auto_reply_pushes_deliver_both_without_reply_gen_race`.
- **Canonical IR v1 & zero-runtime-tax memory archive (`src/daemon/ir.rs`, `src/daemon/engines/adapter.rs`, `src/daemon/engines/handoff.rs`, `src/daemon/clone.rs`, `src/daemon/cli.rs`)**:
  - Add on-demand Canonical IR v1 extraction across `AGY`, `Codex`, and `Grok Build` through zero-coupling `EngineAdapter` hooks, persisting strictly under `<state_dir>/ir/<safe_actor_id>/` (`0700` dir, `0600` `manifest.json` + `events.ndjson`) with zero workspace writes and zero background turn overhead.
  - Strip prior injected handoff/teleport envelopes during multi-hop switches and merge events chronologically by content-addressed event IDs without duplicate buildup.
  - Add 3-tier hydration prompts (Identity/SOP contract, hot working set, 0-token cold-archive pointer), TTL/cap garbage collection in watchdog maintenance, and `batonbird ir search|show|inspect` CLI commands (blocked on sandbox/restricted domains).
  - Upgrade single-machine cross-engine `clone switch` to persist Canonical IR, set `pending_ir_hydration`, and disclose explicit `L1`/`L2`/`L3` fidelity tiers (`fidelity`, `fidelity_badge`, `fidelity_notice`, `ir_events`, `ir_stripped_envelopes`).
- **Phase 1 headless Clone Thread Teleport (`src/daemon/teleport/`, `src/daemon/federation/`, `src/platform/{secrets,paths}.rs`, `src/daemon/media/mod.rs`)**:
  - Promote already-locked `flate2 = "=1.2.0"` (`rust_backend`, zero new external crates in `Cargo.lock`) and add `platform::secrets::secret_exists` (existence-only check without reading plaintext), `platform::paths::{host_os_name, find_tool_in_path}`, and `media::base64_decode`.
  - Implement content-addressed `.bbtp` bundles (`BBTP\x00\x01`, `gzip` + `AES-256-GCM`, `100 MiB` cap, AAD verified against `bundle_id`/`kdf_mode`, `HKDF-SHA256` online / `PBKDF2-HMAC-SHA256` `600_000` iters offline). Resolve offline passphrases on the CLI side from env (`BATONBIRD_TELEPORT_PASSPHRASE` / `--passphrase-env`) and forward strictly over the local IPC socket.
  - Enforce declarative `.batonbird/teleport.json` Zero-Secret Manifests, `.teleportignore`, `.env` infix/suffix & token-pattern fail-closed secret scanning, symlink-safe relative Layer-C asset extraction, and bare skill-name fallback checks under `${HOME}/.codex/skills` / `${HOME}/.gemini/antigravity/skills`.
  - Add 7 `same_owner`-only `/v1/federation/control/teleport/{preflight,chunk,stage,verify,cutover,rollback,commit}` RPCs enforcing matching `trust_domain` and target-owner resolution (`cross_owner_peer` denied `403`, only `/chunk` exempted to `512 KiB` body cap for `256 KiB` chunks).
  - Add 5-stage `batonbird teleport plan|run|verify|cutover|rollback|commit|export|import|status` lifecycle with `L3` `--allow-degraded` guard, cross-OS compatibility Preflight (`src/daemon/teleport/compat.rs`: path mapping table, Windows CP936/GBK UTF-8 advisory, static POSIX/Windows-only Python import & hardcoded path scanning, and `EngineAdapter::max_input_tokens` budget checks), 4-tier zero-write verification gate (incl. Gate 4 bounded target-OS Python/Node/shell syntax, `importlib.util.find_spec`, `PYTHONUTF8=1` strict UTF-8 output, optional `dry_run`, and hydration budget enforcement), `0600` `teleport-state.json`, monotonic `fencing_epoch` `Standby` single-writer cutover/rollback (deactivating target first, evicting idle pool, cancelling wakes on cutover), automatic pre-cutover unfreeze, and `staged-*.json` GC.
  - Extend `.batonbird/teleport.json` with backward-compatible optional `scripts[]` and `max_hydration_tokens`, and expand `format_teleport_human` to surface cross-OS findings, budget status, and failing Gate 4 checks clearly.
  - Keep `Standby` clones suppressed on `THREAD_UPDATE` and consistent in `clone.rs` and `session rotate`.
- **Docs, recipes & tests (`docs/recipes/teleport-and-ir.md`, `docs/`, `README.md`, `README.zh-CN.md`, `src/daemon/init.rs`, `skills/batonbird/SKILL.md`)**:
  - Add the 7th optional recipe guide (`teleport-and-ir.md`), update `init.rs` (`6 -> 7` recipes), architecture/federation/daemon docs, READMEs, and slim `SKILL.md`.
  - Add unit and end-to-end tests covering multi-hop Canonical IR, `clone switch` fidelity/anti-nesting, `.bbtp` AEAD/tamper/secret checks, `>256 KiB` multi-chunk binary teleport, `--stage-only` -> `verify` -> `cutover`, rollback/commit, offline PBKDF2 export/import, unknown-owner rejection, desktop proxy rejection, and `cross_owner_peer` `403`.

## `v0.22.0`

- **Quota ghost-pool elimination, `quota.disabled_pools` & cross-node force refresh (`src/daemon_config.rs`, `src/daemon/quota.rs`, `src/daemon/federation/control.rs`, `src/daemon/slash.rs`)**:
  - Gate Codex `app-server` quota probing on local auth/session presence or an explicit configured route so stray unlogged-in binaries are hidden without blocking for 5 seconds.
  - Tighten auto-detection for AGY, Codex, and Grok pools and add hot-reloadable `quota.disabled_pools` (`"agy"` / `"codex"` / `"grok"`, excluded from `restart_required`), stripping newly disabled pools immediately from cached snapshots.
  - Support `"force": true` on `PATH_CONTROL_QUOTA` triggered by `ButtonAction::QuotaRefresh` while keeping initial `/quota` renders on fast SWR.
- **Multi-node `/jobs` dashboard & cross-node interaction closure (`src/daemon/jobs.rs`, `src/daemon/pagination.rs`, `src/discord_interactions.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/federation/control.rs`, `src/daemon/slash.rs`)**:
  - Add a `same_owner`-only node switcher (`All` or specific node; `cross_owner_peer` strictly isolated), 5 views (`Overview`, `Issues`, `Cadence`, `Recent`, `Disabled`) with a compact header `Refresh` accessory, dual sub-filters (Cadence: `Frequent` / `Daily` / `Weekly` / `Monthly/Long`; Recent: `Today` / `3d` / `7d` / `Older/New`), 3-color tier dots (`T0` / `T1` / `T2`), and sanitized generic short `engine` tags from job JSON (zero hardcoded vendor names).
  - Extend `PATH_CONTROL_JOBS` with sanitized job entries (omitting `last_log`), add `PATH_CONTROL_JOBS_DISPATCH` for one-click Hub-to-Spoke remote issue dispatch with `trust_domain` enforcement, and hide the local-only `Spawn Clone` button on remote `/status` cards.
  - Maintain backward-compatible `custom_id` parsing for legacy 2-part `/jobs` component interactions and enforce Discord's 40-component V2 budget.
- **Read-only disk observability (`src/platform/fs.rs`, `src/daemon/telemetry.rs`, `src/daemon/federation/mod.rs`)**:
  - Add zero-dependency `platform::fs::disk_free_bytes` (`statvfs` on Unix, `GetDiskFreeSpaceExW` on Windows, walking up to the nearest existing ancestor directory) and expose `disk_free_bytes` in `status --json` and `/v1/federation/health`.
- **Open-source docs overhaul, slim `SKILL.md` & optional recipes (`README.md`, `README.zh-CN.md`, `docs/`, `examples/hooks/apple-reminders.py`, `src/daemon/init.rs`, `skills/batonbird/SKILL.md`)**:
  - Align READMEs, `docs/architecture.md`, `docs/federation.md`, `docs/engine-capabilities.md`, and `docs/daemon.md` to `v0.22.0`, fixing outdated notes on desktop `/model` LWW switching and `--as-user --model=<exact_id>`.
  - Slim `skills/batonbird/SKILL.md` under 14 KB and add the post-init optional recipes menu (also appended to `batonbird init` human/JSON output).
  - Add 6 generic guides under `docs/recipes/` (`reaction-hooks.md`, `voice-transcription.md`, `live-cockpit.md`, `scheduled-jobs.md`, `multi-node-federation.md`, `trusted-delegates.md`) and a stdlib-only argv-safe `examples/hooks/apple-reminders.py` script.

## `v0.21.1`

- **P0 Hub-to-Spoke slash routing fix (`src/daemon/slash.rs`)**:
  - Remove the unrelated local-route fallback arms from `find_target_route` so local matching checks only exact `channel_id` bindings.
  - Unblock `resolve_channel_route_owner` for remote same-owner routes and clones across `/model` (and autocomplete), `/status current`, `/stop`, `/compact`, and `/cmd` (and autocomplete), and enforce fail-closed unbound-channel handling without touching unrelated local assistants.
- **Clone baseline override parity (`src/daemon/overrides.rs`, `src/daemon/clone.rs`, `src/daemon/slash_model.rs`, `src/daemon/slash.rs`)**:
  - Compare `has_active_override` against each route's real baseline (`MODEL` + default planner for AGY, configured baseline for Codex, `desktop_model` for `DesktopPull`) instead of reporting any stored default field as overridden.
  - Skip writing redundant `runtime-overrides.json` entries on default AGY `clone spawn`, reset `CloneRecord.engine` back to AGY after post-reset `sync_override_from_slash` when all active fields are cleared, and prepend `rec.model` in synthesized headless clone `models`.
  - Introduce `effective_override_for_target` so `/status`, `/model`, SWR quota refreshes, and engine confirmation panels read persisted headless `CloneRecord` metadata when no explicit override exists.
- **Preserve current model in `/model` dropdown (`src/daemon/slash_model.rs`)**:
  - Never mark an unrelated `opts[0]` as `"default": true` when `cur_id` is absent from the catalog; instead insert `cur_id` at index `0` (truncating to `24` items before insert to honor Discord's 25-option cap) with localized `Current model` description.
- **Spoke hot desktop route & cold/stale quota refresh (`src/daemon/federation/control.rs`)**:
  - Apply `refresh_hot_desktop_route` during `collect_local_topology_snapshot` so hot-reloaded `desktop_model` values propagate accurately to the Hub.
  - Add bounded `quota_for_control_rpc` SWR/cold-warm helpers for remote `/quota`, `/model` autocomplete, `/status`, `/model`, and model component callbacks, and read `effective_override_for_target` on Spoke model panels and engine switches.
- Add end-to-end Hub+Spoke slash routing tests (desktop route, persistent AGY clone, all 5 commands, autocomplete, unbound fail-closed, hot `desktop_model` topology sync, cold `QuotaStore` warming), dropdown-miss tests, and clone baseline override parity tests.

## `v0.21.0`

- **Scoped read-only channel member lookup (`batonbird members`, `src/preview/http.rs`, `src/desktop_pull/ipc.rs`, `src/daemon/cli.rs`, `src/daemon/desktop_ipc.rs`, `src/daemon/mod.rs`)**:
  - Add `batonbird members <actor> [--channel <id|alias>] [--include-bots] [--refresh] [--json] [--socket <path>]` resolving only the caller's authorized route or clone members (`shared_locked`: `allowed_senders` plus `owner`; `private_solo`/clone: `owner` plus `trusted_delegates`; `private_collab`: `owner` plus `allowed_bots`).
  - Use targeted `GET /guilds/{guild}/members/{uid}` calls with a 300s in-memory cache (`--refresh` bypasses cache, concurrency `<= 4`, capped at `32` lookups, `404` surfaced as `in_guild: false`) so zero privileged `GUILD_MEMBERS` intent is required.
  - Return minimized profile fields (`uid` and `channel_id` as string Snowflakes, `mention`, `username`, `global_name`, `server_nick`, computed `display_name`, role flags, `in_guild`) and fail closed on foreign channels before issuing any Discord REST call.
  - Extend `resolve_desktop_target_route` with the `--channel shared` alias (returning `ambiguous_channel` when an actor owns multiple `shared_locked` routes) and single-route auto-selection when `--channel` is omitted.
- **Multi-user human `--mention` & L1 push fix (`src/lane_runtime.rs`, `src/discord_projection.rs`, `src/preview/http.rs`, `src/gateway/wire/discord.rs`, `src/daemon/turn.rs`, `src/daemon/cli.rs`, `src/daemon/desktop_ipc.rs`)**:
  - Decouple human `--mention` (`mention_users: Vec<u64>`) from peer-bot `--mention-bot <uid>`, fixing the bug where `--mention <non-owner-uid>` was routed through `mention_bot` and silently suppressed with `flags: 4096` (blocking mobile push notifications).
  - Accept repeatable and comma-separated `--mention <owner|uid[,uid...]>` with order-preserving deduplication, hard cap of `10`, and fail-closed route allowlist validation (`mention_target_not_allowed` for unauthorized or configured bot IDs).
  - Preserve L1/L2/L3 hygiene: default `--mention` sends L1 (`flags: 0`), `--badge-only [--mention ...]` sends L2 (`flags: 4096`, defaulting to `owner`), `--silent` strips all human mentions (L3), and `--mention-bot` stays L3 silent for `private_collab` peer handoffs.
  - Apply segment-0 inline `<@uid>` deduplication and UTF-16 budget reservation so tags pushed to continuation segments still receive a single bottom `-# <@missing...>` subtext line on segment 0 while continuations stay silent with `allowed_mentions.parse: []`.
- Update `docs/daemon.md`, `skills/batonbird/SKILL.md`, and add unit tests covering member profile caching/precedence, `members` scoping and `--channel shared` resolution, multi-user CLI parsing, segment-0 mention deduplication, L1/L2/L3 notification flags, and fail-closed mention allowlists.

## `v0.20.8`

- **Resilient Discord interaction callbacks & instant cold `/model` rendering (`src/preview/http.rs`, `src/daemon/slash_model.rs`)**:
  - Retry Discord interaction callback `POST` requests once on a fresh connection pool when attempt 1 fails with a transport/stale-EOF error (no HTTP status) within `1500ms`; never retry HTTP `4xx`/`429`/`5xx` statuses.
  - Emit sanitized `interaction_callback_failed` diagnostics (`op`, `attempts`, `elapsed_ms`, `status`, `discord_code`; zero tokens or bodies) on failed interaction callbacks and `patch_original_v2`.
  - Render cold-cache `/model` panels immediately with the fetching-quota placeholder instead of deferring (`type: 5`), then patch live quota balances in-place in the background.
- **Discord CDN attachment download retries, diagnostics & accurate error copy (`src/lane_runtime.rs`, `src/daemon/clone.rs`, `src/daemon/turn.rs`, `src/daemon/gateway_loop.rs`)**:
  - Retry idempotent Discord CDN attachment `GET` downloads up to 3 times (`400ms -> 1200ms -> 2500ms`) with a fresh `.proxy(None)` agent on transport/timeout/mid-stream errors, HTTP `408`, short `429` (`Retry-After <= 5s`), and `5xx`; fail fast on non-transient `4xx`, limit/budget errors, empty files, and disallowed hosts.
  - Emit sanitized `attachment_download_failed` logs (reason class, HTTP status, attempts, elapsed ms, byte size, voice flag; zero URLs/queries) and attach compact `failures` summaries to `clone_attachment_rejected`, `attachment_rejected`, and `steer_attachment_rejected`.
  - Only show `20 files / 25 MiB / 100 MiB / compress or split` guidance when a limit error actually occurred; pure network failures show a concise resend message instead.
- **Stateless in-place two-step cross-engine switch confirmation (`src/discord_interactions.rs`, `src/daemon/slash_model.rs`, `src/daemon/slash.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/federation/control.rs`)**:
  - Clicking another engine button (`AGY` / `Codex` / `Grok`) on a headless route or clone now swaps in an ephemeral amber confirmation card (`bb:model_eng_ok:` / `bb:model_eng_no:`) previewing the target default model, quota pool, and saved-vs-fresh session handoff impact before persisting any change; same-engine model and effort changes remain one-click.
  - Supported seamlessly across both local routes and remote same-owner federation nodes.
- Add unit tests covering interaction callback stale-EOF retry and `400` fail-fast, CDN attachment retries (`503`/`429`) and `403` fail-fast, limit-vs-network failure notice copy, `bb:model_eng_ok:` / `bb:model_eng_no:` parsing, and cross-engine confirmation card rendering.

## `v0.20.7`

- **Plain Desktop App vs CLI runtime badges (`src/daemon/engines/adapter.rs`, `src/daemon/slash_model.rs`)**:
  - Replace ambiguous runtime labels (`Desktop sync` / `AGY direct` / `Codex direct` / `Grok direct`) with industry-standard `🖥️ Desktop App` (localized in `zh-CN`) and `💎 AGY CLI` / `⚡ Codex CLI` / `🚀 Grok CLI` (appending `· Sandbox` when sandboxed).
- **Minimalist `/model` panel controls (`src/daemon/slash_model.rs`)**:
  - Remove preemptive Orchestrator explanation paragraphs from `/model` cards on both Desktop App and CLI routes (keep explicit one-line guidance when a user actively passes an unsupported effort flag via text command).
  - Label fixed single-effort persistent AGY CLI Orchestrator dropdown items simply as `High` (removing internal `ACP` jargon and slash-separated lists), and update the `zh-CN` default empty-effort fallback for Desktop App Orchestrators to match the concise app-settings wording.
  - Omit the effort button row generically whenever a model exposes `<= 1` selectable effort level (keeping `⚡ Fast` on Codex when applicable).
- Update unit tests in `src/daemon/slash.rs` and `src/daemon/slash_model.rs` for the new badges, clean card descriptions, plain `High` dropdown labels, and single-option effort omission.

## `v0.20.6`

- **Persistent AGY ACP Orchestrator `/model` panel UX (`src/daemon/slash_model.rs`)**:
  - Hide the single non-switchable `[High]` effort button row when a persistent AGY ACP route or clone uses an Orchestrator model, and display an explicit notice explaining that Antigravity ACP does not expose thinking-level selection for Orchestrator (direct models such as `Gemini Neon` / `Carbon` / `Claude Opus 5.5` continue to expose `Low / Medium / High / XHigh`).
  - Label Orchestrator dropdown items as `Default High (ACP)` (localized in `zh-CN`) on persistent AGY ACP routes instead of listing unavailable `low/medium/high/xhigh` efforts (`one-shot` routes keep full effort lists and desktop routes keep `App settings`).
  - Deduplicate the `⏳` in-flight warning when a `/model` action `notice` already includes an in-flight / `/stop` hint.
- Add unit tests covering persistent AGY ACP Orchestrator panel rendering (`ZhCn` & `En`), direct-model effort buttons, dropdown labels, and in-flight notice deduplication.

## `v0.20.5`

- **Hermetic `sidecar install` manifest pinning (`src/daemon/sidecar.rs`)**:
  - Pin `--socket <resolved>` in `sidecar.json` `args` and `env.BATONBIRD_HOME` whenever `BATONBIRD_HOME` (absolute path), `BATONBIRD_DESKTOP_SOCKET`, or explicit `--socket` is set during `batonbird sidecar install`, preventing child sidecars spawned by an older Antigravity `language_server` process from falling back to the wrong default endpoint.
  - Keep default single-home installs minimal (`args: ["sidecar", "run"]`, no `env` block) and append `socket=<path>` to human-readable install output when pinned.
- **Delivery-aware desktop offline watchdog alerts (`src/i18n.rs`, `src/daemon/watchdog.rs`)**:
  - Add `watchdog_desktop_offline_for_delivery` so `delivery: "push"` (Sidecar) routes advise checking the Antigravity client and `batonbird sidecar status` (re-running `sidecar install --enable` if `BATONBIRD_HOME` changed) instead of the legacy `batonbird wait <actor> --replace` command; `pull` alerts remain unchanged.
- **Multi-node `same_owner` Live Cockpit Idle Overview (`src/daemon/cockpit.rs`, `src/discord_interactions.rs`, `src/daemon/gateway_loop.rs`)**:
  - Populate `CockpitSameOwnerNode.idle_groups` from the existing in-memory `TopologyRegistry` (zero new federation wire RPCs) and group local + `same_owner` remote idle channels inside the collapsible Idle drawer when remote same-owner nodes have idle entries (keeping single-node output and `cross_owner_peer` isolation unchanged).
  - Support `<node_id>:<actor>` browse keys in `bb:cockpit_browse_clones` so remote same-owner idle clone directories render clickable thread links ephemerally.
- Add unit tests covering hermetic `sidecar install` pinning, delivery-aware watchdog alert copy, multi-node `same_owner` Idle Overview rendering and `cross_owner_peer` isolation, `<node_id>:<actor>` component parsing, and remote idle clone ephemeral browsing.

## `v0.20.4`

- **Resilient authoritative inbound readback & fail-visible notices (`src/preview/http.rs`, `src/daemon/turn.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/clone.rs`)**:
  - Add `DiscordPreview::fetch_message_resilient` (and `*_diagnosed` wrappers) over `scope_agent` (5s timeout, up to 3 retries on transport/timeout/5xx/malformed-200 plus 1 retry on short 429; never retrying `4xx` denials or writes), keeping optional quote lookups non-blocking via `incoming()`.
  - Route lane turns, `PrivateSolo` mid-turn `Steer`, and clone / desktop-proxy clone authoritative readbacks through `fetch_message_resilient`; emit structured `authoritative_readback_failed` diagnostics and post the transient Discord hiccup notice to the owner on exhausted `Transient` / `RateLimited` failures instead of dropping messages silently.
- **Desktop `PLANNER_RESPONSE ERROR` auto-retry preservation (`src/daemon/desktop_mirror.rs`)**:
  - Keep `CANCELED` / `CANCELLED` settling immediately, while recording `PLANNER_RESPONSE` `ERROR` / `FAILED` messages in `last_turn_error` and restarting the existing 8-second continuous `RUN_STATE_IDLE` backstop so Antigravity auto-retries deliver their subsequent `DONE` response instead of being swallowed (both live and during startup recovery).
- **15m stale-collapse `RUN_STATE_RUNNING` observability & wait-target parity (`src/i18n.rs`, `src/live_trace.rs`, `src/desktop_pull/trace.rs`, `src/desktop_pull/hub.rs`, `src/daemon/trace_observer.rs`)**:
  - Propagate authoritative Sidecar `RUN_STATE_RUNNING` / `RUN_STATE_CANCELLING` status into `DesktopTraceSession` and `PassiveObserverState` so 15-minute zero-step active stale collapse cards clarify that the desktop model is still generating rather than appearing silently dead.
  - Align `desktop_pull/trace.rs` wait-target priority with `trace_observer.rs` so concrete running background-task labels take precedence over anonymous `send_message` markers.
- Add unit tests covering `fetch_message_resilient` retry/4xx/anchor-mismatch paths, live and startup-recovery `PLANNER_RESPONSE ERROR` auto-retry delivery and idle-backstop error reporting, and `RUN_STATE_RUNNING` stale-collapse card rendering.

## `v0.20.3`

- **Passive progress-card lifecycle & wait-target accuracy (`src/daemon/trace_observer.rs`, `src/daemon/desktop_mirror.rs`)**:
  - Reuse `is_explicit_silent_directive` on `PLANNER_RESPONSE` completions so `[NO_MIRROR]` / `[SILENT]` internal coordination turns settle passive progress cards immediately instead of lingering in `Waiting` until the 10-minute stale collapse.
  - Prioritize concrete running background-task labels ahead of anonymous `send_message` (`None`) subagent markers in `format_waiting_label` and `current_wait_target` so stale collapse cards identify the actual background command rather than `"subagent"`.
  - Detect completed synchronous `GENERIC` tool records (`status != "RUNNING"`) and emit `LiveEvent::StepDone` (marking non-zero exits failed) so collapsed diagnostics display `✓` / `✕` instead of leaving finished steps stuck at `▸`.
- **Auto-reply Markdown/link rendering & directive hardening (`src/presentation.rs`, `src/daemon/desktop_mirror.rs`)**:
  - Extend `format_file_link` to rewrite `file://~/`, `file:///~/`, and `file://./` paths produced by `redact_mirror_text` alongside `file:///`, eliminating leaked `[name](file://~/...)` brackets in Discord auto-replies.
  - Add `format_agy_internal_link` to downgrade `conversation://` and `sidecar://` links cleanly to their display label (or short 8-char ID when unlabeled) instead of exposing raw brackets and UUIDs.
  - Replace the delimiter lookup in `extract_links_inline` with parenthesis-aware `scan_url_end` stopping at unmatched `)`, control/bracket characters, and CJK/full-width punctuation so embedded reference links never swallow trailing prose while preserving balanced URL parentheses.
  - Harden `strip_accidental_silent_directives` against bold-wrapped `**[SILENT]**` / `**[NO_MIRROR]**` directives (preserving inline-code mentions, bulleted explanations, and grammatical prose) and apply it defensively inside `send_l1_auto_reply`.
- **Headless-only daemon draining (`src/desktop_pull/ipc.rs`, `src/daemon/cli.rs`, `src/daemon/mod.rs`, `src/daemon/desktop_ipc.rs`)**:
  - Add `batonbird drain --headless-only` (and `DesktopIpcRequest::Drain.headless_only`, defaulting to `false`) so Phase A `--wait-idle` and Phase B drain loops wait only for queued/headless lanes and clones while still reporting external `desktop_in_flight` actors, eliminating self-deadlocks when desktop coordinators upgrade the daemon.
- **Desktop `/model` Orchestrator UX polish (`src/daemon/slash_model.rs`)**:
  - Show an inline bilingual note when a `DesktopPull` lane is on `Orchestrator` explaining that Orchestrator effort is managed inside Antigravity App settings while direct models expose `Low` / `Medium` / `High` / `XHigh` buttons right in Discord; label Orchestrator dropdown descriptions accurately as `App settings` / localized equivalent instead of advertising unsupported effort suffixes; and return an explicit error instead of silently succeeding when `/model effort:...` is passed for a Desktop Orchestrator.
- Add unit tests covering `[NO_MIRROR]` instant settle, background-task wait-target priority, `GENERIC` `StepDone` checkmarks/failures, `file://~/` / `file://./` / `conversation://` rewrites, parenthesis-aware CJK URL boundary extraction, bold directive stripping and end-to-end redact-to-render delivery, `drain --headless-only` CLI/IPC behavior, and Desktop `/model` Orchestrator hints/effort rejection vs. direct-model effort buttons.

## `v0.20.2`

- **Descendant-tree & Job Object liveness sampling (`src/liveness.rs`, `src/platform/{liveness,process}.rs`, `src/platform/process_watch/windows.rs`, `src/process_watch.rs`, `src/daemon/{persistent_watchdog,agy_acp,codex_app_server}.rs`)**:
  - Upgrade macOS (`libproc` `PROC_ALL_PIDS` PPID-descendant BFS + `PGID` union) and Linux (`/proc/<pid>/stat` parser + BFS + `PGID` union) liveness sampling so tools spawned into new sessions/PGIDs (`setsid()` / `setpgid()`) keep healthy long-running commands alive under `child_only_cpu: true`, capped at `256` processes with zero subprocess spawning.
  - Switch `LivenessTracker` to per-PID positive CPU deltas when process lists are present so short-lived compiler/test child exits never mask ongoing CPU activity; preserve `DEFAULT_NO_PROGRESS_SPIN_LIMIT` (`3600s`) and leader-CPU isolation.
  - Read Windows nested Job Object `JobObjectBasicAccountingInformation` (`TotalUserTime + TotalKernelTime`, subtracting leader `GetProcessTimes`) in `sample_process_tree` so persistent and one-shot Windows watchdogs track real monotonic child CPU growth (`monotonic_child_accounting: true`).
  - Reap escaped descendant PGIDs and PIDs during Unix `ProcessTreeHandle::force_kill_tree` (keeping `SIGTERM` graceful shutdown targeted at `-pgid` first and guarding against self-signals).
- **Clearer timeout card diagnostics & copy (`src/live_trace.rs`, `src/lane_runtime.rs`)**:
  - Update `idle_timeout` titles to `⚠️ Stalled & stopped (<d> no output/activity)` (with matching localized zh-CN copy), surface `renewed N×` and inline `Stalled at:` (or `Last step:`) directly inside the visible V2 failure card body (with localized zh-CN labels) while keeping the diagnostic collapsible drawer closed by default, and clarify likely interactive-input / blocking hangs in `failure_notice_in("idle_timeout")`.
- **Desktop orchestrator effort display (`src/daemon/slash_model.rs`)**:
  - Apply `default_planner_for_agy_model` via `format_desktop_model_label` whenever a `DesktopPull` `Orchestrator (Neon / Carbon)` model has no explicit observed effort, restoring unified `Orchestrator (Neon) · high` / `Orchestrator (Carbon) · high` labels matching headless AGY while preserving explicit observed efforts (such as `xhigh`).
- **CI noise fix (`.github/workflows/macos.yml`)**:
  - Trigger hosted `macos-15` CI on `pull_request` and `workflow_dispatch` only (removing `push: tags: ['v*']` to avoid repeated 15-minute runner queue timeout emails on releases).
- Add cross-platform unit tests covering per-PID anti-drop CPU deltas, `monotonic_child_accounting`, `parse_linux_proc_stat`, escaped-PGID (`set -m`) sampling/reaping on Unix, Windows Job Object sampling, V2 failure card inline stalled-step and renewal counts, bilingual `idle_timeout` notices, and desktop orchestrator effort formatting.

## `v0.20.1`

- **Desktop `/model` switching & honest `/status` dual-model/busy reporting (`src/daemon/{desktop_ipc,slash_model,slash,engine_capabilities}.rs`, `src/desktop_pull/hub.rs`)**:
  - Add timestamped bidirectional last-writer-wins (LWW) desktop model resolution (`resolve_desktop_effective_model`, `read_latest_transcript_model_observation`) comparing `runtime-overrides.json` `updated_epoch` against the newest `USER_INPUT.created_at` epoch (ignoring `SYSTEM_MESSAGE` / `PLANNER_RESPONSE` timestamps so background wakeups never overwrite pending overrides). Valid non-tiered transcript observations supersede static `daemon.json` `desktop_model` so UI model switches stick on subsequent Discord pushes, while static `config` rescues fresh or `-tiered-` drifted sessions.
  - Open `/model` on `DesktopPull` lanes for validated Antigravity desktop models (`is_valid_desktop_model`), persisting selections in `runtime-overrides.json` and mirroring desktop-proxy clone changes to `local_peer:<actor>` while keeping cross-engine switching strictly fail-closed (`apply_engine_switch`) and rejecting tiered/non-desktop IDs. Update `AgyDesktop` capability metadata to `model_switch: compensated` (`EFFORTS_FOUR`) and hot-refresh `routes.desktop_model` inside `/status` and `/model` lookups.
  - Display honest dual-model status (and `"overridden"` badge) only when an active override or static config target differs from the latest `transcript.jsonl` run (normalizing `-tiered-` variants via `desktop_models_match`); when a newer desktop `USER_INPUT` wins, display the observed model cleanly without a stale override badge.
  - Expose `sidecar_running` in `DesktopHub::bot_statuses()` and incorporate Sidecar's authoritative `RUN_STATE_RUNNING` / `RUN_STATE_CANCELLING` state (plus `active_trace` on desktop proxy clones) into `/status` busy reporting so `peer_bus` / `one_way_wakeup` turns are never mislabeled Idle.
- **Headless restart auto-recovery (`src/daemon/restart_recovery.rs`, `src/lane_runtime.rs`, `src/i18n.rs`, `src/daemon/{mod,turn,clone,gateway_loop}.rs`, `src/discord_interactions.rs`, `src/preview/http.rs`)**:
  - Persist compact `0600` `restart-pending.json` metadata (including exact `msg_type`) whenever a headless `PrivateSolo` owner/delegate turn or headless clone turn is interrupted by daemon shutdown/restart; clear it on completion, non-restart failure, `/stop` brake, clone archive, or newer inbound messages.
  - On startup catchup, automatically replay interrupted turns within `10` minutes at most once (`replay_count < 1`) with an explicit anti-duplicate `[SYSTEM_RECOVERY]` guardrail prefix and attempt-scoped `entered-rN` phase markers without re-posting voice transcript echoes.
  - On a second restart interruption, collapse the trace card with an owner-only `▶️ Resume` button (`bb:resume:<lane_or_clone_key>:<msg_id>`) using `trace_collapse_v2_with_components` instead of looping indefinitely.
- **Voice transcript echo Option C & full `Steer` coverage (`src/daemon_config.rs`, `src/daemon/media/mod.rs`, `src/preview/http.rs`, `src/discord_interactions.rs`, `src/daemon/{slash,turn,clone,gateway_loop}.rs`)**:
  - Default `media.audio.echo_transcript` to `"reply_subtext"` (accepting `"reply"` / `"smart"` serde aliases alongside `"trace"` and `"off"`).
  - Under `"reply_subtext"`, post an L3 silent reply (`flags: 4096`) anchored under the voice message across all ingress paths including mid-turn `Steer` (emitted strictly inside `SteerOutcome::Steered` to avoid double echoes on queue fallback): `<= 500` chars render 100% inline with zero buttons (falling back if extreme newlines exceed Discord's UTF-16 budget); `> 500` chars render a `400`-char preview with an in-place `Show full transcript` / `Collapse` button (`bb:stt_toggle:<token>:<expand|collapse>`) backed by a bounded channel-isolated 24h `TranscriptEchoStore`; expansions exceeding `1750` chars or `1950` UTF-16 units open an ephemeral paginated `stt` card.
- Add unit tests covering LWW bidirectional `resolve_desktop_as_user_model` sync (including `SYSTEM_MESSAGE` immunity and large-transcript backscan timestamp preservation), `desktop_models_match` and interactive desktop `/model` panel rendering (including stale-override badge clearing), desktop proxy `sidecar_running` busy reporting, `restart_recovery` persistence/classification/guardrails, `bb:resume:` and `bb:stt_toggle:` parsing, Option C echo thresholds/UTF-16 fallback/chunking, and `SttToggle` expand/collapse/pagination/channel isolation.

## `v0.20.0`

- Add pluggable inbound media preprocessing pipeline (`src/daemon/media/{mod,gemini,openai_compat,cli_hook,image_meta}.rs`, `src/daemon_config.rs`, `src/lane_runtime.rs`, `src/daemon/{turn,clone,gateway_loop,check,telemetry}.rs`) with zero new Rust crates and zero non-PAL OS `#[cfg]`:
  - **Voice STT (`media.audio`, disabled by default)**: Add hot-reloadable `DaemonConfig.media` (`concurrency` default `2`, `max_bytes` default `15 MiB`, `max_duration_secs` default `1800`, `timeout_secs` default `30`, `max_transcript_chars` default `12000`, `echo_transcript`: `"trace" | "reply_subtext" | "off"` defaulting to `"trace"`). Support ordered fallback chains across three built-in providers: `gemini_interactions` (Interactions API `POST /v1beta/interactions`, default model `gemini-3.5-transcribe`, `store: false`, inline Base64 `audio/ogg`, `mode: "smart" | "verbatim"`, `language_codes`, `custom_vocabulary`, with compile-time rejection of `custom_vocabulary`/`smart` combined with `diarization`/`word_timestamps`), `openai_compatible` (zero-dependency `multipart/form-data` `POST /audio/transcriptions`), and shell-free `cli` (supervised via `platform::process_watch` with strict placeholder allowlist). Reject plaintext `api_key` fields via `deny_unknown_fields`, load credentials strictly via OS secret refs (`api_key_secret`) or `api_key_env`, and verify existence during live `--check` without printing secrets.
  - **Fail-open ingress convergence & UX**: Converge headless routes, desktop routes, headless clones, desktop-proxy clones, and solo mid-turn `Steer` onto `media::preprocess_downloaded_attachments` strictly after Owner/Delegate authorization and authoritative REST verification. Cache results beside downloaded audio as `<path>.transcript.json` (`0600`) to avoid double transcription on `Steer -> queue` fallback. Trigger typing and Live Trace `EphemeralStatus` (`Transcribing voice...`), support `trace` preview / L3 silent `reply_subtext` / `off` echoing, inject `[VOICE_TRANSCRIPT | ...]` below `[TRUSTED_DELEGATE]` headers instructing engines not to re-read raw audio for normal tasks, promote empty native voice-message `content` into `DesktopQueueItem.content` and Cockpit fallback summaries, run STT locally on the owning Home Node (never forwarding raw audio over Reverse-WSS), and fall back cleanly to the raw `.ogg` path on provider failure (`media_preprocess_failed`).
  - **Zero-token image metadata**: Parse PNG, JPEG, WebP (`VP8 `, `VP8L`, `VP8X`), and GIF headers in pure Rust (reading at most `64 KiB`) to annotate exact `WxH` dimensions and `[heavy_image]` (`>= 3` images, `> 2000px`, `> 1 MiB`, or `.heic`/`.heif`) inside `[User Attachments]` without modifying or pre-captioning images.
  - **Audit & docs**: Expose sanitized `media` summaries (no secret values or full CLI paths) in `--offline-check`, `--check`, and `batonbird status --json`; document `media` configuration examples in `docs/daemon.md` and `skills/batonbird/SKILL.md`.
- Add cross-platform pure-Rust unit tests covering `MediaConfig` validation/hot-reload/audit redaction, pure-Rust PNG/JPEG/WebP/GIF header parsing and heavy-image thresholds, RFC 4648 Base64 encoding, bounded media semaphore concurrency, ordered provider fallback, sidecar cache hits, fail-open behavior, offline `ureq` mock tests for `gemini_interactions` and `openai_compatible`, shell-free `cli` arg expansion/stdout parsing, voice-flag/duration parsing, `[VOICE_TRANSCRIPT]` / `[heavy_image]` prompt formatting, and `status --json` surfacing.

## `v0.19.0`

- Add `trusted_delegates` mention-gated delegate access on `PrivateSolo` routes and active non-restricted Clone Threads (`src/daemon_config.rs`, `src/gateway/audience.rs`, `src/preview/http.rs`, `src/daemon/check.rs`, `src/lane_runtime.rs`, `src/daemon/gateway_loop.rs`, `src/daemon/turn.rs`, `src/daemon/clone.rs`, `src/desktop_pull/{queue,hub}.rs`, `src/daemon/desktop_mirror.rs`, `src/daemon/slash.rs`, `src/daemon/telemetry.rs`, `src/daemon/federation/mod.rs`):
  - **Top-level single-source config**: Add optional `DaemonConfig.trusted_delegates` (default `[]`, cap `MAX_TRUSTED_DELEGATES = 4`, `restart_required` on reload) supporting mutually exclusive `all_private_solo: true` or non-empty `lanes: [...]` targeting non-restricted `PrivateSolo` routes only. Rejects `owner`, `guild`, local/admin/external bot IDs, channel IDs, duplicate entries, and unsafe label characters (`[` / `]` / `|` / control chars), while allowing `guild_owner` when distinct from `owner`.
  - **Explicit mention gate & type-level isolation**: Add `InboundOrigin::SoloDelegate { sender_id }` keeping `owner` mention-free and requiring delegates to explicitly `@self_bot` (verified on both Gateway event and authoritative REST readback; default Replies with Ping ON trigger, Ping-OFF discussion replies stay quiet; bots, webhooks, and edits are rejected). Inject bilingual `[TRUSTED_DELEGATE]` / Chinese delegate speaker headers on headless and desktop turns (including `desktop_reply_mode: "auto"` and desktop-proxy clones), fix delegate attribution in `format_quote_block_with_delegates` and clone desktop queue items, persist `reply_user_id` across `PersistedAutoReplyMeta` / `PendingAutoReply` so `auto` replies mention the delegate instead of the owner, and emit RFC 8693-style dual-principal (`acting_user` / `resource_owner` / optional `delegate_label`) structured audit events across `delegate_turn_started`, `delegate_slash_authorized`, and `delegate_component_authorized`.
  - **Fail-closed audience proof & permissions**: Thread per-route `allowed_delegates` into `AudiencePolicy` and `ScopeCacheKey` (allowing only declared delegate member overwrites while keeping `ADMIN` overwrites and undeclared humans blocked) and verify every configured delegate is a non-bot guild member during live `--check`. Default delegates to `allow_clone_threads: true`, `allow_readonly_slash: true` (`/status`, `/quota`, `/jobs`), `allow_ops_slash: false` (`/stop`, `/compact`, `/model`, `/cmd` plus matching components, opt-in per entry and scoped to delegated routes/clones), queued non-steering turns, and `ClearStaleOnly` Live Cockpit behavior (never clearing Owner unread items or polluting the Owner inbox). Keep `batonbird ask`, `LaneRotate` session rotation, lifecycle/destructive buttons, `reaction_hooks`, `🟥` collab brake, and collab auto-turn resets strictly Owner-only.
  - **Audit surfacing & docs**: Expose `trusted_delegate_count` and `trusted_delegates` in `--offline-check`, `--check`, `batonbird status --json`, and `/v1/federation/health`, document `trusted_delegates` in `docs/daemon.md` and `skills/batonbird/SKILL.md`, and record the standing industry-benchmarking contributor rule in `AGENTS.md`.
- Stabilize offline diagram rendering under parallel load (`src/diagram_render.rs`): replace the fail-immediately CAS slot check with a bounded `Mutex` + `Condvar` semaphore (`MAX_CONCURRENT_RENDERS = 4`, `750ms` release / `15s` debug wait timeout) so burst parallel renders queue cleanly instead of spuriously falling back to raw fences on cold CI runners (observed in Windows tag CI run `52579263335`).
- Add cross-platform pure-Rust unit tests covering bounded concurrent diagram rendering, `trusted_delegates` validation and hot-reload detection, audience overwrite checks and guild member non-bot verification, strict `@Bot` inbound selection and bilingual identity headers, Clone Thread delegate gating and `DelegateDirect` policy, desktop `auto` reply delegate mention and Cockpit isolation, read-only vs ops slash/component authorization, and audit fields.

## `v0.18.0`

- Modularize `src/daemon/federation.rs` into `src/daemon/federation/{mod,auth,leases,transport,direct_http,reverse_tunnel,control}.rs` with zero duplicated transport logic and full backward compatibility for existing `CrossOwnerPeer` dual-host federation:
  - **Layer 1 — Outbound-only `ReverseTunnel` (`src/daemon/federation/reverse_tunnel.rs`, `src/daemon/federation/direct_http.rs`, `src/daemon/federation/transport.rs`)**: Accept authenticated WebSocket upgrades at `GET /v1/federation/tunnel` on the existing single listener port while allowing outbound-only Spoke nodes to leave `listen_addr` empty (zero inbound ports). Reuse existing `tungstenite` + `rustls` + `webpki-roots` dependencies (no new crates), verify upgrades with the unified HMAC-SHA256 `canonical_signing_string` and `NonceCache`, load optional `CF-Access-Client-Id` / `CF-Access-Client-Secret` service-token headers from OS credentials or environment variables (never plaintext in config), multiplex concurrent `Request`/`Response` frames keyed by `req_id`, enforce `25s` application-level `Ping`/`Pong` heartbeats (`65s` timeout), and reconnect with jittered exponential backoff (`1s -> 2s -> 5s -> 15s -> 30s`).
  - **Layer 2 — Trust tiers & split-brain prevention (`src/daemon_config.rs`, `src/daemon/federation/auth.rs`, `src/daemon/federation/control.rs`)**: Add orthogonal `NodeTrustTier::{CrossOwnerPeer, SameOwner}` (default `cross_owner_peer`) and fail-closed `allowed_trust_domains: Vec<String>` (default empty `[]`, rejecting restricted shared domains) to `FederationNodeConfig`. Enforce `1 Bot Token = 1 Home Node` global uniqueness across local and remote Bot IDs, channel IDs, and active clone thread IDs on `TopologySync` ingest; reject conflicting snapshots atomically and emit `federation_topology_conflict`. Keep each home node authoritative for its own persisted state with only sanitized in-memory projections cached on the Hub.
  - **Layer 3 — Control plane, 7 slash commands, Cockpit partitioning & Dead-Man's Switch (`src/daemon/slash.rs`, `src/daemon/slash_exec.rs`, `src/daemon/quota.rs`, `src/daemon/jobs.rs`, `src/daemon/cockpit.rs`, `src/daemon/watchdog.rs`)**: Add a thin `RouteOwner` layer so channel/thread-scoped commands (`/status current`, `/model` command + autocomplete + buttons, `/stop`, `/compact`, `/cmd` command + autocomplete, plus `LaneCompact`/`LaneRotate` actions) proxy transparently to the owning `SameOwner` node (`<= 8s` timeout; fail-closed offline card), while global commands (`/status all`, `/quota`, `/jobs`) fan out concurrently (`3s` per-node timeout; degraded offline banner without blocking local results). Keep single-node and `CrossOwnerPeer`-only Cockpit views unchanged; when `SameOwner` nodes exist, partition the Live Cockpit view by node while preserving the collapsed `CrossOwnerPeer` summary drawer. Add edge-triggered `300s` offline and recovery alerts for `SameOwner` nodes in `watchdog` while retaining `180s` for `CrossOwnerPeer`.
- Strip accidental leading/trailing `[SILENT]` / `[NO_MIRROR]` control directives (and adjacent separators) when `desktop_reply_mode: "auto"` or `UserExplicit` mirroring delivers a direct human reply (falling back to the original text if stripping would empty the reply), clear `async_auto_reply_anchor` when a `DiscordAutoReply` turn has already self-sent so later background completions cannot resurrect replies quoting finished human messages, and honor `[SILENT]` / `[NO_MIRROR]` and listener-heartbeat suppression across all `<SYSTEM_MESSAGE>`-triggered continuations (`SystemWakeup`, `AsyncContinuation`, and `DiscordAutoReply { from_async_wakeup: true }`) (`src/daemon/desktop_mirror.rs`).
- Fix Live Cockpit `recent_completions` lifecycle and attribution defects (`src/daemon/cockpit.rs`, `src/daemon/clone.rs`, `src/daemon/turn.rs`, `src/daemon/peer_bus.rs`, `src/daemon/federation/mod.rs`, `src/daemon/federation/control.rs`, `src/daemon/desktop_mirror.rs`):
  - Normalize desktop-proxy clone entries to the owning bot with `is_clone: true` on write (including `soft_stale` and `desktop_auto_reply` deliveries) and drop writes targeting archived or restricted clones.
  - Clear unread entries immediately on `clone archive` and native Discord `ThreadLock` sync, and self-heal `cockpit.json` on startup and snapshot collection by pruning expired, restricted, non-live, archived, disabled-`local_peer`, orphaned-clone, and unknown-bot entries while persisting normalized records back to disk; mirror the disabled-`local_peer` filter in `collect_local_topology_snapshot` for `SameOwner` multi-node consistency.
  - Add `CockpitCompletionPolicy::{InsertOrRefresh, RefreshExistingOnly, ClearStaleOnly}` so silent machine-to-machine `peer_bus` / federated `notify`, `dispatch`, and `followup` turns only clear `soft_stale` timeouts without creating unread Owner inbox items, `handback` / reply hops refresh only pre-existing `ok: true` entries in-place, `escalate` (including failed escalations) and owner-visible/human turns remain tracked, and clone `NO_REPLY`/`SILENT` responses no longer insert unread items.
- Add cross-platform pure-Rust unit and loopback integration tests covering config validation, Reverse-WSS HMAC handshake / nonce replay / frame multiplexing / heartbeat / reconnect, `CrossOwnerPeer` and `allowed_trust_domains` fail-closed isolation, `1 Bot Token = 1 Home Node` conflict rejection, all 7 slash command proxies and fan-outs, Cockpit single-node preservation, multi-node partitioning, archived/disabled self-healing, desktop-proxy normalization, `CockpitCompletionPolicy` (`peer_bus`/federation/clone), Watchdog `300s` vs `180s` alert thresholds, and accidental `[SILENT]` / `[NO_MIRROR]` stripping.

## `v0.17.1`

- Fix four chained lifecycle defects triggered when a desktop-proxy Clone Thread self-archives (including actors also listed in `local_peers`):
  - **Archive abort & in-flight cleanup (`src/daemon/clone.rs`, `src/desktop_pull/hub.rs`)**: Add `DesktopHub::abort_active_for_archive` and invoke it in both `handle_clone_archive_core` and native Discord `ThreadLock` sync before archiving/queue cleanup so active `DesktopTraceSession`s terminate without issuing failing PATCHes, open cards are deleted when still unlocked, and `in_flight` / `unreplied_human_turns` / `auto_reply_pushes` for that channel are released cleanly.
  - **Permanent error circuit breaker & transient patch backoff (`src/desktop_pull/trace.rs`, `src/daemon/trace_observer.rs`, `src/preview/http.rs`)**: Classify Discord trace PATCH responses into `TracePatchOutcome::{Ok, Permanent, Transient}`; immediately break out of the trace loop on permanent errors (`400` including `50083`, `401`, `403`, `404`), advance `last_patch` with progressive backoff (`5s -> 15s -> 30s -> 60s`) on transient errors (and guard failed initial POST retries), and unconditionally invoke `unregister_global_trace` on every exit path (including `trace_stale_collapsed`, circuit break, and archive abort) so `active-traces.json` never retains zombie cards.
  - **Dead-session eviction in orphan sweep (`src/desktop_pull/hub.rs`)**: Update `sidecar_report_states_with_settled` to evict finished (`!is_active()`) `DesktopTraceSession` entries before the `ORPHAN_IN_FLIGHT_IDLE_GRACE` check so stale sessions can never pin `in_flight` indefinitely.
  - **Structured HTTP error diagnostics (`src/preview/http.rs`, `src/daemon/desktop_mirror.rs`)**: Preserve HTTP `status` and integer Discord error `code` (without leaking raw error bodies) in `trace_op_failed`, `trace_circuit_broken`, `mirror_failed`, and `desktop_auto_reply_*failed` structured logs.
- Add cross-platform pure-Rust regression tests covering HTTP error classification, permanent circuit break and transient backoff on both `DesktopTraceSession` and `PassiveObserverState`, finished-trace eviction during orphan settlement, and desktop `local_peer` self-archive cleanup.

## `v0.17.0`

- Add native Windows single-node runtime support through a cohesive, zero-sprawl platform abstraction layer (`src/platform/{mod,fs,instance,ipc,liveness,log_rotate,paths,process,process_watch,secrets,signals,time}.rs`) plus dedicated platform submodules (`src/daemon/permissions/{mod,windows,unix,macos}.rs`, `src/daemon/grok_pty/{mod,unix}.rs`), leaving core business modules with zero runtime `#[cfg(windows|unix|target_os)]` branches while keeping Unix behavior and the frozen `batonbird-shim` launcher unchanged:
  - **IPC (`src/platform/ipc.rs`, `src/desktop_pull/ipc.rs`)**: Replace direct Unix domain sockets with a cross-platform `IpcListener`/`IpcStream` abstraction backed by Windows Named Pipes (`\\.\pipe\batonbird-<hash>`) with current-user SID SDDL ACLs (`D:P(A;;GA;;;<SID>)`), `PIPE_REJECT_REMOTE_CLIENTS`, and overlapped read/write timeouts. Drop server pipe instances directly with `CloseHandle` (no blocking `FlushFileBuffers`/`DisconnectNamedPipe`) so `ipc_busy` rejections without reading the request never deadlock and preserve buffered responses, verified by a cross-platform regression test.
  - **Secrets & instance locking (`src/platform/secrets.rs`, `src/platform/instance.rs`, `src/daemon/gateway_loop.rs`)**: Support Windows Credential Manager (`CredReadW`/`CredWriteW`/`CredDeleteW` for generic credentials, decoding UTF-8 and UTF-16LE blobs) alongside macOS Keychain, and combine file locking with a per-`state_dir` `Local\BatonBirdDaemon-<hash>` Windows named mutex.
  - **Subprocess safety, Job Objects & liveness (`src/platform/process.rs`, `src/platform/process_watch/`, `src/platform/liveness.rs`, `src/process_watch.rs`, `src/liveness.rs`)**: Replace bare `env_clear()` calls across all daemon adapters, hooks, quota probes, and model catalog probes with `apply_clean_subprocess_env` (preserving essential Windows system variables and routing `TEMP`/`TMP`/`TMPDIR` to private scratch), spawn background processes with `CREATE_NO_WINDOW`, isolate persistent `agy acp` / `codex app-server` trees in nested Windows Job Objects (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` + `TerminateJobObject`), move both POSIX `poll`/`killpg` and Windows channel-timeout backends cleanly under `src/platform/process_watch/{unix,windows}.rs`, and move OS CPU sampling (`libproc` / Windows `GetProcessTimes`) under `src/platform/liveness.rs`.
  - **Private FS, directory sync & log rotation (`src/platform/fs.rs`, `src/platform/log_rotate.rs`)**: Enforce user-SID SDDL file creation, owner SID validation, retrying `MoveFileExW(MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)` atomic replacement, shared `sync_dir`, bounded macOS `/Volumes/*` probes, and centralized `maybe_rotate_stdout_log` / `rotate_file_in_place` across all state/registry stores (`collab.rs`, `lane_runtime.rs`, `desktop_pull/queue.rs`, `daemon/{init,ask,overrides,clone,wake,federation,cockpit,trace_observer,desktop_mirror,sidecar,watchdog,engines/handoff}.rs`).
  - **Signals & local time (`src/platform/signals.rs`, `src/platform/time.rs`)**: Register `SetConsoleCtrlHandler` on Windows for graceful shutdown and convert epoch timestamps bidirectionally via `SystemTimeToTzSpecificLocalTime` and `TzSpecificLocalTimeToSystemTime` (`local_calendar_hms`, `local_date_ymd`, `local_ymd_to_epoch`).
  - **Paths, CLI discovery & Junction safety (`src/platform/paths.rs`, `src/desktop_pull/transcript.rs`, `src/live_trace.rs`, `src/daemon/desktop_mirror.rs`)**: Support `BATONBIRD_HOME` isolation and `USERPROFILE`/`LOCALAPPDATA` resolution, centralize `find_agentapi_binary()`, discover headless `agy.exe` (`%LOCALAPPDATA%\agy\bin\agy.exe`) and official Store `codex.exe` (`%ProgramFiles%\WindowsApps\OpenAI.Codex_*\app\resources\codex.exe`, rejecting GUI `app\Codex.exe` and `codex-app-server.exe`), strip `\\?\` verbatim prefixes, fall back to `%USERPROFILE%\.gemini\antigravity\annotations\<cid>.pbtxt` when `brain/` is junctioned across volumes, and abbreviate Windows `<drive>:\Users\<user>\` paths in trace and mirror redaction.
  - **Sidecar Windows `agentapi.bat` bypass (`src/daemon/sidecar.rs`)**: Parse `.bat`/`.cmd` wrappers directly into `language_server*.exe agentapi ...` with `CREATE_NO_WINDOW` (never invoking `cmd.exe`), support `BATONBIRD_AGENTAPI_BINARY`, and spill oversized payloads (`> 24,000` UTF-16 code units, sourced from `platform::process::MAX_CMDLINE_UTF16_UNITS`) to `<inbox>/msg-<id>.md`.
- Restore cross-platform Discord receipt readback (`api.gateway_after` in `src/gateway/wire/discord.rs` and `src/preview/http.rs`), split `permissions` and `grok_pty` into platform submodule directories, embed standard Windows PE version metadata via `build.rs` + `winres`, unblock pure Rust business unit tests across 31 test modules to run natively on Windows (gating only shell-script, `UnixStream`, `symlink`, `libc`, and POSIX mode assertions), and introduce `.github/workflows/windows.yml` (`windows-latest` format, Clippy, lib tests, release build, PE metadata check, CLI smoke, and zip + SHA-256 artifact).

## `v0.16.6`

- Prevent trailing silent markers (`NO_REPLY` / `SILENT`) from overwriting earlier substantive replies inside the same turn across all four headless engine accumulators (`src/daemon/engines/mod.rs`, `src/daemon/agy_acp.rs`, `src/daemon/codex_app_server.rs`, `src/daemon/engines/codex.rs`, `src/daemon/engines/grok.rs`), while preserving pure `NO_REPLY` turns for silent wakeups.
- Add typed `SplitReplyError::{Empty, NoReply, Oversize, Invalid}` plus `split_reply_typed` / `split_reply_typed_with_first_limit` (`src/discord_projection.rs`, keeping `split_reply_owned*` backward-compatible), and update delivery rejection paths (`src/daemon/turn.rs`, `src/lane_runtime.rs`, `src/daemon/desktop_ipc.rs`) so `NO_REPLY` and empty outputs report `no_reply` / `empty_reply` accurately instead of falsely claiming the reply was oversize.

## `v0.16.5`

- Allow native `codex` routes switched to `ActiveEngine::Agy` via `/model` to fall back to `fallback_agy_ids` / `fallback_agy_executable` in `one_shot` mode instead of returning `runtime_unsupported` (`src/daemon/turn.rs`).
- Document `v0.16.4` backend-verified model telemetry (`lanes[].last_verified_model`, `verified_clone_models`), fail-closed `model_mismatch` verification across all five headless transports, and persistent AGY ACP orchestrator default-planner semantics in `skills/batonbird/SKILL.md`.

## `v0.16.4`

- Harden model, effort, and service-tier consistency fail-closed across all five headless transports (`src/daemon/engines/mod.rs`, `src/daemon/agy_acp.rs`, `src/daemon/codex_app_server.rs`, `src/daemon/engines/codex.rs`, `src/daemon/engines/grok.rs`, `src/daemon/slash_model.rs`, `src/daemon/clone.rs`, `src/daemon/turn.rs`, `src/daemon/slash_exec.rs`):
  - Add shared `verify_observed_engine_model` and `verify_agy_transcript_model` helpers plus bilingual `model_mismatch` failure labels and notices (`src/lane_runtime.rs`, `src/live_trace.rs`).
  - `agy acp`: verify echoed `models.currentModelId` / `configOptions` on `session/set_model` and `session/set_config_option`; stop silently swallowing `thought_level` RPC errors or poisoning the cached thought level; reject non-default custom orchestrator planners on persistent ACP (and hide un-honorable orchestrator effort buttons in `/model` for persistent AGY routes); verify post-turn CLI `transcript.jsonl` `PLANNER_RESPONSE.model` (allowing orchestrator, planner, and `gemini-flash-worker-*` entries).
  - `codex app-server`: track `loaded_model` and `loaded_service_tier` alongside `loaded_thread_id`, verify `model` and `serviceTier` on `thread/start`, `thread/resume`, and `thread/fork`, and re-issue `thread/resume` when `model` or `fast` changes (covering `/cmd review` and `/cmd compact`).
  - `codex exec`: explicitly emit `-c service_tier="default"` when `!fast || restricted` on both fresh and `resume`/`fork` turns so config defaults or prior fast sessions cannot leak, and verify any echoed `model` field.
  - `grok`: capture `system/init` `model` in `ParsedStreamOutcome.observed_model` and fail closed on mismatch against the requested model.
  - Guard clone fallback `model`/`planner`/`effort`/`fast` lookups by `rec.engine == active_engine` so cross-engine switches never leak parameters from a clone's original engine.
- Record backend-verified models in `DaemonTelemetry` (`last_verified_model` per lane and `verified_clone_models` in `batonbird status --json`, `src/daemon/telemetry.rs`).
- Upgrade `HandoffMemoryStore::prune_stale` (`src/daemon/engines/handoff.rs`, `src/daemon/gateway_loop.rs`) to also remove orphaned `handoff/clone-*` files whose clone IDs are no longer active or registered.
- Move `.github/workflows/macos.yml` push triggers from `branches: [main]` to `tags: ['v*']` (keeping `pull_request` and `workflow_dispatch`) to avoid GitHub Actions `macos-15` arm64 runner capacity queue-timeout noise on routine `main` pushes.

## `v0.16.3`

- Prevent silent Antigravity Desktop model drift on Sidecar `agentapi send-message --as-user` pushes (`src/neon.rs`, `src/daemon/sidecar.rs`, `src/desktop_pull/hub.rs`, `src/daemon/desktop_ipc.rs`):
  - Add strict `is_valid_desktop_model` allowlist validation rejecting tier aliases (`pro`/`flash`/`flash_lite`), internal tiered fallback IDs (`*-tiered-*`), whitespace/control chars, and unknown model IDs (which `agentapi` accepts with `rc=0` while silently downgrading to `gemini-4-hydrogen-tiered-high`).
  - Always pair `--as-user` with a validated exact `--model=<id>` in `push_via_agentapi_with_mode` (never omitting `--model`, which reverts Antigravity Desktop to the conversation's creation/default model, and never passing `--title`).
  - Fail closed to non-`--as-user` delivery (preserving the conversation's last model and emitting `sidecar_as_user_model_unresolved_fallback`) whenever a target's model cannot be safely resolved, without arming `PendingAutoReply`.
  - Refresh Sidecar watch targets dynamically via `sidecar_poll_with_resolver` and expose `as_user_models` (`model` + `source`: `config` | `transcript` | `unresolved`) inside `sidecar_status_json()`.
- Add optional hot-reloadable `desktop_model` configuration on `routes[].runtime` (`desktop_pull`) and `local_peers[]` (`src/daemon_config.rs`), validated against `is_valid_desktop_model` and reloaded without restart (`routes.desktop_model` / `local_peers`); fall back to configured `desktop_model` in `/status` before the first transcript line (`src/daemon/slash_model.rs`) and preserve configured or transcript desktop models during `handle_session_rotate` when `--model` is omitted.
- Upgrade `read_latest_transcript_model_info` (`src/desktop_pull/transcript.rs`) to read sibling `annotations/<cid>.pbtxt` top-level `plan_execute:true` (ignoring quoted values and nested brace blocks), invalidate the large-transcript model cache on annotation changes, and recover from drifted `*-tiered-*` `PLANNER_RESPONSE` models back to the user's selected model (including Claude Opus/Sonnet selections).

## `v0.16.2`

- Upgrade cross-engine handoff (`src/daemon/engines/handoff.rs`) to a 4-layer ephemeral, lifecycle-safe design:
  - L0: Persist optional clone `initial_brief` (`<= 1500` chars, backward-compatible with existing `clones.json`) and inject once on fresh session start as `[CLONE_BRIEF]`.
  - L1: Expand rolling overwrite buffer from `6` turns / `2400` chars to `60` turns (compacting turns before the trailing `10` to `120`/`140` chars, keeping trailing `10` high-fidelity at `500`/`600` chars and `6000`-char recent budget + `2500`-char timeline index), condense prompts by stripping transport/attachment boilerplate and compressing quotes after `[current message]`, capture an in-memory 1s-bounded workspace Git snapshot (`[WORKSPACE_GIT_SNAPSHOT]`), use neutral engine-switch wording (no hardcoded `/model`), and auto-clean `handoff/<clone_id>-*` on `clone archive`, native Thread Lock, and daemon startup (`prune_stale`).
  - L2: Include `from`, `target`, `source_session`, and (for non-restricted, non-sandboxed targets) `source_transcript` pointers plus automatic 0-token IR backfill from Codex `rollout-*.jsonl` / AGY `transcript.jsonl` when `recent.json` is sparse, and add read-only `batonbird handoff export <target> [--engine <agy|codex>] [--search <kw>] [--last <n>] [--json]`.
  - L3: Support optional one-shot `handoff/<actor>-summary.md` via `clone switch --handoff <text|->` or fail-open bounded `--handoff-summary` (`45s`, strictly consume-on-success after the target engine's first reply and auto-expired after `24h`).
- Expose top-level `"version"` in `batonbird status --json` so callers and upgrade scripts can directly inspect the running in-memory daemon version.

## `v0.16.1`

- Fix a `desktop_reply_mode: "auto"` silent-swallow bug where natural-language `toolSummary` text (or `grep`/`echo`/comment/heredoc arguments mentioning `batonbird reply` or `batonbird send`) triggered `self_sent_in_turn` and dropped the final assistant reply without emitting any diagnostic log.
- Restrict `self_sent` and `self_wait` detection in `src/desktop_pull/transcript.rs`, `src/daemon/desktop_mirror.rs`, and `src/daemon/trace_observer.rs` strictly to `run_command` `CommandLine` values parsed at shell command-head position (reusing `split_shell_segments_pre_heredoc` with quote-aware comment/background splitting and transparent wrapper skipping such as `env`/`nohup`/`exec`/`command`/`time`/`nice`/`caffeinate`/`stdbuf`/`timeout`).
- Emit structured observability events (`desktop_auto_reply_skipped` with `reason: "self_sent_command" | "reply_gen_advanced" | "reply_gen_and_self_sent"`, and `desktop_auto_reply_recovery_skipped`) whenever an auto-reply turn is suppressed.

## `v0.16.0`

- Add pure-Rust, 100% offline PNG diagram rendering (`src/diagram_render.rs`) backed by `mermaid-svg` (native SVG `<text>`/`<tspan>`, dark theme, CJK width metrics, zero `<foreignObject>`) and `resvg` (with cached `FontdbResolver::system()` and macOS/Linux CJK font fallback chains).
- Render `mermaid` / `mmd` fences and validated 2D ASCII/Unicode box & flow diagrams into high-DPI dark-theme `image/png` attachments (`diagram-1.png`, `diagram-2.png`) with localized inline captions (`en` and `zh-CN`), omitting raw source by default while failing open verbatim on parse errors, timeouts, saturation, or oversized inputs.
- Enforce strict safety caps: `<= 2` rendered diagrams per reply (sharing the `MAX_CODE_ATTACHMENTS = 5` limit with `snippet-*` attachments), `<= 16 KiB` source, `<= 200` Mermaid lines, `3..=120` lines / `16..=160` columns for 2D box/flow diagrams, `<= 2400px` / `<= 6M` pixels / `<= 2 MiB` PNG output, `3s` timeout, and `<= 4` concurrent renders; full overflow `.md` documents keep raw diagram source intact.
- Add optional `delivery.render_diagrams` configuration field (default `true`, backward compatible) and thread it through all outbound delivery paths.

## `v0.15.4`

- Add deterministic 0-token directory and hierarchy tree adaptation (`convert_tree_fences` in `src/presentation.rs`) right after `convert_tables_outside_fences`:
  - Only inspects untagged/`text`/`txt`/`plaintext`/`plain`/`tree`/`ascii` fenced blocks containing `>= 2` Unicode/ASCII tree branches while excluding 2D box/flowchart diagrams (reserved for PNG rendering) and short commentless trees (`<= 36` display columns).
  - Splits inline `#` / `//` / em-dash alignment comments and continuation comment lines, folds single-child commentless directory chains (`projects/reading/`), renders mobile-friendly native nested Markdown lists with directory/file styling and capped indentation depth (`<= 4` visual levels, deep items prefixed with `↳`).
  - Runs before `extract_long_code_blocks` so long annotated directory trees stay readable inline on mobile instead of being stripped into `.txt` attachments.

## `v0.15.3`

- Prevent `batonbird clone switch` and `batonbird clone transport` from aborting active clone turns (`src/daemon/session_pool.rs`, `src/daemon/clone.rs`): add atomic `EngineSessionPool::evict_scope_if_idle`, replace unconditional `evict_scope` calls with `evict_scope_if_idle`, reclaim stale idle pooled handles when entering non-pooled `OneShot`/`Grok` turns, and include backward-compatible `in_flight` and `effective_on` (`"next_turn"` | `"immediate"`) fields in responses.
- Emit sanitized `clone_turn_failed` structured log events on persistent/one-shot clone failures (excluding daemon restart interruptions) so stream/RPC failures stay observable in daemon stdout logs.
- Accept `--json` idempotently across all JSON-returning `batonbird clone` subcommands (`spawn`, `adopt`, `link`, `unlink`, `archive`, `revive`, `mirror`, `delivery`, `transport`, `switch`, `rename`).
- Extend pre-prompt `agy acp` handshake recovery (`src/daemon/agy_acp.rs`) from 1 retry (`1.5s`) to 3 progressive retries (`1.5s`, `4.0s`, `8.0s`) with live `UpstreamRetry`/`UpstreamRecovered` progress events to ride out 10-20s transient proxy/upstream `loadCodeAssist` EOF blips while keeping post-prompt retries strictly disabled (`0`).
- Add an explicit `!item.sender_is_bot` guard at the entry of `DesktopMirrorState::recover_in_flight_auto_reply_on_startup` (`src/daemon/desktop_mirror.rs`).

## `v0.15.2`

- Persist crash-safe `in_flight_auto_reply` write-ahead metadata (`msg_id`, `channel`, `fingerprint`, `prefix_fingerprint`, `matched_user_step`) in `desktop-queue.json` (`src/desktop_pull/queue.rs`, `src/desktop_pull/hub.rs`) and rehydrate unmatched pushes plus unreplied human guards on daemon startup, maintaining 100% backward compatibility with legacy `version: 1` queue files.
- Add `DesktopTraceSession::start_resumed` with `InitialTraceSeed`, initial tail offset, and `adopted_awaiting_data` protection (`src/desktop_pull/trace.rs`), plus `DesktopHub::resume_in_flight_trace`, so mid-turn desktop runs preserve their existing Discord trace card, elapsed time, model, plan steps, and recent tool activity across daemon restarts without blanking the card.
- Add `DesktopMirrorState::recover_in_flight_auto_reply_on_startup` (`src/daemon/desktop_mirror.rs`) using bounded reverse-chunk transcript scanning (`<= 8 MiB`) and fail-closed ownership matching (`matched_user_step`, pre-WAL `last_mirrored_step`, or downtime fingerprint match) to either resume mid-turn `DiscordAutoReply` anchors or deliver a missed `PLANNER_RESPONSE(DONE)` at most once after downtime without hijacking newer local desktop prompts or stale orphans (`> 2h`).
- Expand `reconcile_startup_traces` (`src/daemon/trace_observer.rs`) to include derived-transcript `desktop_pull` routes and active `desktop_actor` Clone Threads, and wire startup recovery deterministically before observer spawning and leftover card cleanup (including manual-mode `in_flight` resumption).

## `v0.15.1`

- Exclude live Components V2 progress cards (`FLAG_IS_COMPONENTS_V2` or `nonce == "bb:p:<original>"`) inside `ReservedReply::reconcile_mode` and `readback_mode` (`src/gateway/wire/discord.rs`) so transient POST readback checks never misclassify a bot's own empty-content progress card as `receipt_content` or hide a missing reply behind a false `has_pair` match.
- Auto-heal orphaned desktop `in_flight` queue records left across daemon restarts (`src/desktop_pull/hub.rs`): when a `desktop_push` actor continuously reports authoritative `reachable && RUN_STATE_IDLE` for `>= 60s` with no active trace, no pending Sidecar push, an `in_flight` age `>= 60s`, and no unexpired matching `auto_reply_pushes` claim, clear the stale `in_flight`, prune matching `unreplied_human_turns`, emit `desktop_orphan_in_flight_settled`, and refresh Live Cockpit.
- Close open `peer_bus` chains involving archived clones on both CLI `clone archive` and native Discord `ThreadLock` (`CollabLedger::close_chains_for_actor`), and filter archived clone chains out of `DesktopIpcRequest::Status` `open_peer_chains`.

## `v0.15.0`

- Split `src/daemon/engines.rs` into pluggable submodules under `src/daemon/engines/` (`adapter.rs`, `handoff.rs`, `codex.rs`, `grok.rs`, `mod.rs`) backed by an object-safe `EngineAdapter` trait and static registry, routing control-plane metadata, badges, default models/efforts, quota pool mapping, model validation, transport lookup, and session extraction through `adapter_for(...)` with zero cross-engine imports between sibling adapters.
- Split monolithic `src/desktop_pull.rs` (`7,803` lines) into cohesive submodules under `src/desktop_pull/` (`mod.rs`, `queue.rs`, `transcript.rs`, `trace.rs`, `hub.rs`, `ipc.rs`, `tests.rs`) while re-exporting all existing public symbols for 100% compatibility.
- Add `IncrementalTranscriptReader` / `TranscriptPollBatch` and unify desktop `transcript.jsonl` tailing inside `passive-obs-<bot>` so `PassiveObserverState` and `DesktopMirrorState` share a single incremental read per 1s tick (eliminating duplicate `open`/`seek`/`read_to_end` calls and removing redundant silent-fold disk re-reads).
- Close all `v0.14.0` review follow-ups: generalize `/compact` session lookup via `EngineAdapter` (removing hardcoded engine-name branches), query the lane's real configured `TransportMode` in `slash_model.rs::build_model_v2_panel_in`, and clarify `AGY one_shot` vs `persistent` `--fork` documentation in `skills/batonbird/SKILL.md`.

## `v0.14.0`

- Add a strongly typed 15-item AI engine capability contract (`src/daemon/engine_capabilities.rs` and `docs/engine-capabilities.md`) classifying every runtime slot across `AGY Headless`, `AGY Desktop`, `Codex Headless`, and `Grok Headless` as `native`, `compensated`, or `unsupported`.
- Decouple shared session pooling into `src/daemon/session_pool.rs` (`EngineSessionPool`), removing all cross-engine references between `codex_app_server.rs` and `agy_acp.rs` (zero `agy_acp` mentions in `codex_app_server.rs`, zero `codex_app_server` mentions in `agy_acp.rs`).
- Drive `/compact`, `/cmd`, `/model` effort/fast controls, and Clone Thread `--fork` validation directly from `EngineCapabilities`, preserving existing runtime behavior while adding clean capability-gated rejection (`fork_unsupported`) for Grok `--fork`.

## `v0.13.4`

- Preserve silent `peer_bus` completion receipts on desktop passive trace cards even when compact transcripts truncate long shell commands:
  - Record authoritative sender-side `peer_bus` outcomes (local and federated, excluding auto-handbacks) directly in `DesktopHub` (`record_peer_send_outcome` / `take_passive_peer_outcomes`, 5-minute TTL, capped at `16` per actor) and merge them into `PassiveObserverState` before collapsing silent cards.
  - Decode truncated JSON-quoted strings (`\n<truncated <N> bytes>`) in `unquote_json_string` (including surrogate-pair `\uXXXX` escapes) without altering normal shell commands starting with a quoted path, so `extract_peer_send_meta` still recovers `batonbird peer send` metadata.
- Add `batonbird cockpit seen <channel_id|actor_key|clone_id|--all> [--json]` (`DesktopIpcRequest::CockpitSeen`) to dismiss a single unread completion entry or clear all unread entries at 0 tokens, updating `mark_channel_seen` to return whether an entry was removed.

## `v0.13.3`

- Flatten the `/quota` Components V2 overview card so all visible quota pools (Gemini, Claude & GPT, Codex, Grok) render directly with progress bars, percentages, reset timestamps, countdowns, and 5h sub-windows separated by thin dividers (removing `type: 24` collapsible drawers and the redundant top badge row while keeping low-pool switch hints, status accent color, footer, and refresh button within the 40-component budget).
- Validate `quota.jobs_dir` as an absolute path without `..` segments (`daemon_quota_config`) and make it hot-reloadable via `batonbird reload` (`reloaded_fields: ["quota.jobs_dir"]`) via `ValidatedDaemon::effective_jobs_dir()`, keeping other `quota` settings restart-scoped.
- Keep Live Cockpit `Unread Completions` fresh on visible headless `PrivateSolo` replies emitted by `local_notify`, terminal `peer_bus` intents (`handback`/`notify`/`escalate`), and federation replies/terminal intents, replacing stale intermediate entries in-place while leaving non-terminal `dispatch`/`followup` worker hops out of the unread inbox (still clearing `soft_stale` observation timeouts).

## `v0.13.2`

- Add deferred segment flip and steer-epoch accumulation (`AgyOutputAccumulator`) for persistent headless `agy acp`:
  - Marks `tool_call`, terminal `tool_call_update` (`completed`/`failed`/`error`/`cancelled`), and non-empty `plan` boundaries without clearing the active segment, rolling prior narration into a fallback only when new non-whitespace `agent_message_chunk` text arrives afterward.
  - Prevents pre-tool background waiting chatter from being concatenated onto final Discord replies (matching AGY one-shot, Codex, and desktop auto-reply behavior) while still streaming live previews to the trace card and preserving final replies emitted before trailing housekeeping tool calls.
  - Commits each `PromptSuperseded` (mid-turn `Steer`) epoch cleanly so multi-epoch steered responses remain joined with `\n\n`.

## `v0.13.1`

- Converge desktop live trace ownership onto a single source of truth and eliminate zombie progress cards:
  - Skips spawning a competing `DesktopTraceSession` for `one_way_wakeup` pushes on desktop routes already managed by `PassiveObserverState`, cleaning up `trace_configs` immediately and extracting strictly sanitized sender/intent metadata from opening `[PEER_BUS | ...]` / `[LOCAL_NOTIFY | ...]` headers without reading message bodies.
  - Hardens `DesktopTraceSession` with zero-leak displacement cleanup (`start_trace_locked` finishes displaced sessions outside the hub lock and forbids `one_way_wakeup` from overwriting active human traces), a non-blocking `Drop` cleanup guard, `lazy_post` self-settlement on `PLANNER_RESPONSE(DONE)`, and `STALE_ACTIVE_TIMEOUT` (`15m`) / `STALE_WAIT_TIMEOUT` (`10m`) timeouts matching `PassiveObserverState`.
  - Replaces the dead `in_flight.filter(one_way_wakeup)` check in `sidecar_report_states_with_settled` with `ActiveTraceMeta.one_way_wakeup` (`RUNNING -> IDLE` transition or `IDLE >= 15s` grace fallback for short turns), and updates `collect_in_flight_details` to pick the newest trace entry via `max_by_key((started_epoch, card_msg_id))`.
  - Adds adaptive trace PATCH throttling (`2.5s` while dirty, `15s` idle heartbeat) across both `DesktopTraceSession` and `PassiveObserverState`.
- Add Sidecar busy-gating and queue safety:
  - Defers `one_way_wakeup` deliveries while the actor reports fresh `RUN_STATE_RUNNING` or `RUN_STATE_CANCELLING` without blocking human follow-ups (no head-of-line blocking) and without gating on `in_flight.is_none()` (avoiding orchestrator wait-for-handback deadlocks), flushing immediately upon `RUN_STATE_IDLE`.
  - Fixes `DesktopQueue::requeue_front` to remove `in_flight` only when `msg_id` matches the item being rolled back.
- Harden `DesktopMirrorState` against mid-turn clobbering, terminal hangs, and `truncated_fields` flush lag:
  - Protects active `DiscordAutoReply`, `UserExplicit`, and `AsyncContinuation` turns from mid-turn `SYSTEM_MESSAGE` noise (including `was canceled with result`, `Background command is still running after`, listener churn, and interleaved wakeups, across both `mirror_enabled: true` and `false`), and extends `extract_finished_task_id` to recognize `was canceled`/`was cancelled`.
  - Settles active `DiscordAutoReply` turns immediately on Rule 1 hard cancellation/restart or abnormal `PLANNER_RESPONSE` statuses (`CANCELED`/`CANCELLED`/`ERROR`/`FAILED`), and adds an `8s` continuous authoritative `RUN_STATE_IDLE` backstop (skipping `ask_question` waits and pending async work) that emits concise sanitized failure notices for unrecovered `ERROR_MESSAGE` entries.
  - Adds a bounded `3 x 50ms` retry inside `lookup_full_transcript_content_with_retry` plus a `256`-character normalized `prefix_fingerprint` fallback on `USER_INPUT` records whose sibling `transcript_full.jsonl` lags behind.

## `v0.13.0`

- Add opt-in Single-Write Bridge (`desktop_reply_mode: "manual" | "auto"`, default `"manual"`) for `desktop_push` routes, active desktop Clone Threads, and `local_peers`:
  - Uses `agentapi send-message --as-user` strictly for human Discord messages (never for `peer_bus` or one-way wakeups), omitting `--title` (forbidden alongside `--as-user`) and `--model` (preserving the conversation's existing model) with a compact first-line source marker.
  - Records a bounded claim-time push-fingerprint ledger (`(actor, step_index, normalized FNV-1a hash)`, 30m TTL, cap `16`/actor) so `desktop_mirror` never echoes injected `USER_EXPLICIT` turns back to Discord and attributes the final `PLANNER_RESPONSE` back to the originating `msg_id` (preserving Plan/Execute Orchestrator transitions and async continuations).
  - Delivers the final desktop reply automatically as L1 (`reply_to`, segment 0 unmuted, continuations `flags: 4096`), completes the hub turn, updates clone watermarks and Live Cockpit completions, suppresses duplicate auto-delivery when the agent already called `batonbird reply`/`send`, and suppresses `unreplied_human_turn` nagging inside `DesktopGuard`.
  - Supports zero-restart hot reload via `batonbird reload` (`routes.desktop_reply_mode` / `local_peers`) and fails closed on restricted domains (`shared_locked`, `family_restricted`, `shared_room`).
- Post a 0-Token L3 silent receipt (`flags: 4096`) to the parent channel on manual Discord `ThreadLock` archive (`apply_native_lock_sync`) instead of waking the owner bot's LLM via `peer_bus`, while keeping `lifecycle_hooks` receipt patching intact and preserving normal `handback` on CLI/agent `batonbird clone archive`.

## `v0.12.3`

- Add pre-prompt idempotent handshake retry and `rpc_error` diagnostics for headless `agy acp`:
  - Retries once with a short backoff (`1.5s`) after evicting a dead session strictly before `session/prompt` is written (`acquire_or_spawn_agy`, `session/fork`, `session/resume`, `session/new`, `sync_model_and_effort`), transparently recovering from transient cold-start `loadCodeAssist: EOF` failures without ever retrying post-prompt errors.
  - Emits sanitized JSON-RPC `error.code` / `error.message` (`agy_rpc_error`) logs and adds bilingual `rpc_error` labels and notices in `live_trace.rs` and `lane_runtime.rs`.
- Reuse `reaction_hooks`'s 0-token rich message extractor inside `format_quote_block_named` so quoting Components V2, Embed, or forwarded snapshot cards exposes readable body text (skipping interactive chrome and pure mention noise) while preserving plain text quotes verbatim.
- Fix desktop `Orchestrator` model detection and `>768 KiB` transcript truncation in `read_latest_transcript_model_info`:
  - Adds a reverse chunked scan (`512 KiB` chunks carrying straddling partial lines) with a bounded `(path, len, mtime, head_64)` cache (`64` entries) when `<USER_SETTINGS_CHANGE>` ages past the `768 KiB` tail window.
  - Detects Antigravity desktop Plan/Execute Orchestrator sessions via engine-injected `SYSTEM_MESSAGE` (`source: "SYSTEM"`, `"Plan mode is off/on"` markers) appearing chronologically after the latest `<USER_SETTINGS_CHANGE>`, upgrading `Gemini Neon` / `Gemini Carbon` to `Orchestrator (Neon)` / `Orchestrator (Carbon)` while preserving exact single-model labels when no switch occurred.

## `v0.12.2`

- Enrich `reaction_hooks` stdin JSON payload with deterministic, 0-token rich text extraction while keeping all existing fields (including raw `content`) backwards compatible:
  - Adds `extracted_title` (UTF-8 safe `<= 100` chars, light Markdown cleanup), `extracted_text` (`<= 8192` bytes across cleaned `content`, `embeds`, Components V2, forwarded `message_snapshots[0].message`, and attachment names while stripping pure `-# <@...>` / `<@...>` mention-noise lines), `embed_title`, `embed_description`, `attachment_names` (cap `20`), `referenced_title`, and `referenced_text` (`<= 2048` bytes).
  - Safely walks Components V2 content nodes (`type: 10`, `9` ignoring `accessory`, `17`, and `24` `label`/`description`/children) with hard limits (`MAX_DEPTH = 8`, `MAX_NODES = 128`, `MAX_TEXT_BYTES = 8192`) while skipping interactive chrome (`type: 1/2/3/14/25/26`).
  - Adds a strict same-channel 1-hop `fetch_message_optional` fallback when `referenced_message` is omitted from single-message GET responses (failing closed on cross-channel references).
- Add optional `fail_emoji: Option<String>` on `ReactionHookSpec` (default `None`, hot-reloadable via `batonbird reload`) to react on hook failures without posting public channel messages.

## `v0.12.1`

- Add native persistent one-shot delayed wake primitive (`batonbird wake add|list|cancel`):
  - Stores records atomically in `<state_dir>/wakes.json` (`0600`) with a pure-Rust strict RFC3339 parser (zero new dependencies), claiming due wakes with `fired_at` persisted before dispatch for at-most-once delivery across restarts.
  - Supports both authorized self-wake (`--to` omitted or equal to `--from`, bypassing `peer_bus` self-send rejection while enforcing non-restricted domains and never auto-reviving archived clones) and cross-actor silent peer wakes (`flags: 4096`).
  - Enforces one-shot guardrails: global pending cap `64`, per-actor cap `8`, delay `30s..=30d`, body `<= 4 KiB`, title `<= 80` chars without control characters, local-only targets, offline catch-up within `24h` (`expired_missed` beyond `24h`), and automatic cancellation on `clone archive` / native Thread Lock.
  - Renders a conditional `Pending One-Shot Wakes` block only inside `/jobs` `Overview` when pending wakes exist (leaving Live Cockpit unchanged).
- Add `last_tool` telemetry and `idle_timeout_schedule` diagnostics in headless `agy acp`: detects native `schedule` tool calls (`rawInput`, `kind`, `name`, `title`), logs `"last_tool"` on `engine_timeout`, and returns bilingual `idle_timeout_schedule` guidance pointing to `batonbird wake add`.
- Clean up idle in-memory `DesktopHub` queues when archiving dynamic desktop clones (without removing on-disk queue directories or queues shared with configured routes, enabled `local_peers`, or other active clones).

## `v0.12.0`

- Add bidirectional Sidecar command channel (`SidecarCommandKind`: `GetConversation`, `CreateConversation`, `UpdateConversation`, `GetConversationMetadata`) piggybacked on `SidecarPoll` (`commands`) with correlated `SidecarCommandResult` callbacks, non-blocking worker execution, loopback-only LS enforcement, zero CSRF token logging, and strict `empty_prompt` / `empty_annotations` fail-closed guards.
- Add `batonbird sidecar metadata <target> [--socket <path>] [--json]` combining live `GetConversation` state with capped `64 KiB` `agentapi get-conversation-metadata` output.
- Support desktop Clone Thread full lifecycle (`batonbird clone spawn --owner <bot> --name "<title>" --desktop [--project-id <id>] [--model <m>] [--mirror-desktop] [--mirror-scope <all|user_only>] --brief -`):
  - Requires a healthy Sidecar up front before creating the Discord thread, inherits `projectId`/`environmentId` from the owner's desktop conversation when omitted, always sends a non-empty bootstrap `prompt` (so subsequent `agentapi send-message` without `--as-user` wakes the session reliably), sets `desktop_delivery: "push"`, and suppresses bootstrap echo in `desktop_mirror`.
  - Asynchronously syncs `UpdateConversation` annotations across desktop clone `rename` (`title`), `archive` / native Thread Lock (`archived: true`), and `revive` / native Thread Unlock (`archived: false`).
- Support lossless desktop session rotation (`batonbird session rotate <route|clone|local_peer> [--model <m>] [--title <t>] [--handoff <text|->] [--archive-old] [--json]`):
  - Rejects busy desktop sessions using `conv_locks`, `in_flight`, `active_trace`, and authoritative Sidecar `RUN_STATE_RUNNING`/`RUN_STATE_CANCELLING` checks.
  - Creates a new conversation with mandatory non-empty bootstrap + handoff prompt, persists the new `desktop_conversation` and `desktop_transcript_path` inside `runtime-overrides.json` (`0600`) or `clones.json` (never modifying `daemon.json`, surviving `/model reset`), optionally archives the old conversation, and hot-rebinds `passive-obs`, `clone-desktop-mirror` (resetting mirror cursors), `context_tokens`, `/model`, `watch_targets`, and `DesktopGuard` without restarting.
- Refine `restart_orphan_notice` wording to a calm resume-ready paused notice and document the fast-upgrade + idempotent resume SOP across `docs/daemon.md` and `skills/batonbird/SKILL.md`.

## `v0.11.6`

- Isolate transient passive-observation timeouts from real engine/delivery failures with a backwards-compatible `soft_stale` flag on `RecentCompletionRecord` (defaulting to `false` when omitted in existing `cockpit.json` state):
  - Only `PassiveObserverState::collapse_stale` marks `soft_stale: true`; all four hard-error sites remain `soft_stale: false`.
  - Add `clear_stale_failure_for_channel` removing strictly `!ok && soft_stale` entries while preserving unread `ok == true` replies and unacknowledged hard errors.
  - Auto-heal `soft_stale` entries on healthy completion signals across `PassiveObserverState` (`finish_silent_active`, silent `fold_gen` close, and fast no-card `ev.turn_finished` without clearing on `explicit_active` handoff), reachable Sidecar `RUN_STATE_RUNNING -> RUN_STATE_IDLE` transitions mapped to live routes and active desktop clones, `finish_trace_session(succeeded == true)`, and headless `NO_REPLY`/`SILENT` exits.
- Upgrade Live Cockpit `Unread Completions` rendering to three-state status icons and fallbacks: completed, quiet observation timeout (warning icon), and hard error.

## `v0.11.5`

- Remove internal watchdog-timer gray receipts (`DeferredTimer`) on silent turns: timer-only silent turns now delete their transient progress card with zero channel residue instead of collapsing into auto-check timer notices.
- Suppress duplicate trace-card relay collapses when a non-`--silent` `batonbird peer send --intent dispatch|followup` already posted `peer_bus`'s own dispatch receipt (`DispatchedWithReceipt`), while keeping single relay receipts when `--silent` suppressed it.

## `v0.11.4`

- Isolate Live Cockpit `Collapsible` (`type: 24`) drawers with stable positive component IDs (`collapsible_with_id` in `components_v2.rs`): `1001` (`Unread Completions`), `1002` (`Idle`), and `1003` (`Federation`). Clearing `Unread Completions` no longer shifts `Idle` to index `0` or inherits its expanded state in Discord clients.
- Render Live Cockpit `Unread Completions` summaries as plain text followed by fixed short jump links (`[Jump](url)` / localized equivalent, or `[View reply](url)` when summary-less) instead of putting dynamic emoji/CJK text inside Markdown link brackets, permanently preventing raw `https://discord.com/channels/...` URL leaks on Discord iOS.

## `v0.11.3`

- Suppress writes to Clone Threads archived mid-turn (e.g. self-archive evicting an active Codex/AGY turn):
  - Re-check `CloneStatus::Archived` in `execute_clone_turn` immediately after the engine turn exits (covering both `Err` and `Ok`/`NO_REPLY`) and again before Discord reply delivery.
  - Use delete-only progress-card cleanup (`api.delete_message` + `unregister_global_trace`, never falling back to `PATCH`/`POST`) and skip error notices, replies, `recent_completions` entries, and `peer_bus` failure handbacks so archived/locked threads are never pushed back into Discord's `Joined` list.
- Add 0-token checkmark-reaction Smart Auto-Read for Live Cockpit: owner reactions using `✅`, `☑️`/`☑`, or `✔️`/`✔` (`MESSAGE_REACTION_ADD`, strictly scoped to `guild` + `owner`; excludes `👍`/`👌`) immediately clear the corresponding channel/thread from `📬 Unread Completions` via `mark_channel_seen` without waking any model or interfering with configured `reaction_hooks`.

## `v0.11.2`

- Add restart-free declarative config hot reload and ephemeral delivery kill switch (daemon never writes back to `daemon.json`):
  - `batonbird reload [--socket <path>] [--json]` re-compiles `daemon.json` fail-closed in memory, atomically applies hot-safe fields (`routes.delivery`, `local_peers`, `lifecycle_hooks`, `reaction_hooks`, `peer_bus`), clears any ephemeral overrides, re-syncs `sidecar.push_actors`, wakes Sidecar immediately, and reports both `reloaded_fields` and structural `restart_required` changes without interrupting active turns.
  - `batonbird delivery set <actor|all> <pull|push> [--socket <path>] [--json]` flips active desktop/local-peer/clone delivery mode strictly in memory (ephemeral override winning over declarative config until restart or next `reload`).
- Upgrade `batonbird drain` and `status --json` for long-running Clone Threads:
  - Add backwards-compatible `in_flight_details` (`id`, `kind`, `name`, `owner_bot`, `engine`, `elapsed_secs`, `current_step`) to `status --json` and `drain --json` responses, backed by a 0-CPU event-driven idle bell (`work_idle_bell`) on lane, clone, and desktop turn completion.
  - Add two-phase `batonbird drain --wait-idle <1..=3600> [--timeout <secs>] [--json]`: keeps `draining: false` so idle bots stay fully responsive while waiting, then atomically latches `draining: true` under `drain_latch` the instant all in-flight counts reach zero (returning `drain_wait_idle_timeout` without freezing intake on wait-idle expiry).
- Add a 10-second `DesktopGuard` startup grace (`uptime_secs < 10`) that softens `requires_waiter` to `false` (reporting `"startup_grace": true`) so `batonbird wait` reconnects immediately after restarts never emit false missing-waiter prompts, while keeping `unreplied_human_turn` enforcement active at all times.

## `v0.11.1`

- Extend Sidecar `watch_targets`, `desktop_push` delivery, startup push registration, and `batonbird hook agy-stop-guard` to cover enabled `local_peers`:
  - Add optional `conversation` and `delivery` (`"pull"` default / `"push"`) fields to `LocalPeerSpec`, with `extract_conversation_id_from_transcript_path` automatically inferring the canonical lowercase conversation UUID from `.../brain/<uuid>/...` when `conversation` is omitted.
  - Validate malformed explicit `local_peers[].conversation` values (`daemon_local_peer_config`) and fail closed when an enabled `delivery: "push"` local peer has no resolvable conversation (`daemon_local_peer_push_missing_conversation`).
  - Let desktop clones bound to `local_peers` (or live desktop routes) inherit effective conversation IDs and push delivery mode cleanly when adopting or toggling `batonbird clone delivery <clone_id> push`.
  - Expose `desktop_push_local_peers` alongside `desktop_push_routes` in `--offline-check` / `--check` JSON summaries.
- Keep `sidecar.push_actors` strictly synchronized across clone lifecycle transitions:
  - `clone archive`, native Discord thread lock, `clone revive`, native unlock, `clone adopt`, and `clone delivery` recompute active push sources (`sync_push_actor_state`), removing archived dynamic clone actors immediately without clobbering still-active `push` routes or `local_peers`.

## `v0.11.0`

- Add optional Antigravity App Sidecar push bridge (`batonbird sidecar install|run|status`) eliminating per-conversation `batonbird wait` processes for `desktop_pull` routes opted into `"delivery": "push"` (or clones switched live via `batonbird clone delivery <clone_id> <pull|push>` or `clone adopt --desktop-delivery push`):
  - Pushes inbound messages through official `agentapi send-message` (never `--as-user`, so Discord/peer payloads stay `SYSTEM_MESSAGE` instead of spoofing `USER_EXPLICIT`), with persistent `claim_next_push`, ACK/requeue exponential backoff (`2s -> 5s -> 15s -> 30s`), stale-push sweeps, and clean exit on daemon version mismatch so Antigravity App restarts the sidecar automatically.
  - Strictly validates loopback-only `ANTIGRAVITY_LS_ADDRESS` (`localhost`, `127.0.0.1`, `[::1]`) and never logs `ANTIGRAVITY_CSRF_TOKEN`.
  - Reports authoritative `ConversationService/GetConversation` `runState` and reachability every 5s into `DesktopHub`, Live Cockpit, and watchdog health checks (`RUN_STATE_RUNNING` prevents false idle/offline alerts).
  - Tags pushed human Discord turns with `[BATONBIRD_DISCORD_INBOUND | ...]` to prevent `desktop_mirror` echoes, suppresses legacy `batonbird wait` cleanly when `desktop_push` is active, turns off `requires_waiter` in `agy-stop-guard` while keeping unreplied-turn checks active, and surfaces `desktop_push_routes` in `--offline-check`/`--check` plus `"sidecar"` status in `status --json`.
- Update `README.md`, `README.zh-CN.md`, `docs/daemon.md`, and `skills/batonbird/SKILL.md` for `desktop_push` and Sidecar setup.

## `v0.10.15`

- Add deterministic, fail-open Antigravity `Stop` hook guard (`batonbird hook agy-stop-guard [--socket <path>]`) backed by a lightweight `DesktopGuard` IPC query on `desktop.sock`:
  - Matches active managed desktop routes and dynamic `desktop_actor` Clone Threads by `conversationId` (case-insensitive); unmanaged conversations, non-`NO_TOOL_CALL` stops, `continuationActive: true` (or `executionNum > 0` when absent), draining daemons, and unreachable sockets all fail open (`{}` with exit code `0`).
  - Blocks turn completion when a managed desktop listener lacks an active `batonbird wait` consumer (with pending queue count when non-empty) or when an owner Discord message claimed by that actor has not been replied to within 15 minutes (one-shot anti-nag, suppressed without consuming when the trailing 64 KiB of the current turn shows active async delegation).
  - Clears unreplied-turn tracking cleanly on successful `batonbird send`/`reply` exit paths and `complete_turn_ex`.
- Document `batonbird hook agy-stop-guard` and `~/.gemini/config/hooks.json` setup across `README.md`, `README.zh-CN.md`, `docs/daemon.md`, and `skills/batonbird/SKILL.md`.

## `v0.10.14`

- Close all 7 outbound Discord push-banner leaks on small private servers (default `All Messages`), ensuring internal machine-to-machine choreography suppresses notifications (`flags: 4096`) on segment 0 as well as continuations:
  - Decouple `peer send --silent` (sender-channel subtext receipt visibility only) from target-channel push suppression via `PeerReplyNotify` (`SuppressPush` for `dispatch`/`followup`/`handback`/`notify` and federation replies; `AllowPush` exclusively for non-reply `escalate`).
  - Replace `execute_clone_turn`'s ambiguous `silent: bool` with typed `CloneTurnNotifyMode`: `OwnerDirect` (L1 reply + L1 failure), `OwnerInteractive` (non-silent standalone for `ask` resolutions and `escalate`), and `BackgroundSilent` (`4096` all segments; `alert_owner_on_failure: true` on `clone spawn` initial brief, `false` on `peer_bus`). Switch native thread lock and `clone archive` auto-handbacks to `silent = true`.
  - Suppress push notifications on bot-initiated collab replies (`deliver_collab_to_home` both `#home` and `#collab` bridge, `deliver_inline_turn`, and `desktop_ipc` bot/collab replies), bot-targeting `notify_collab_held_failure`, and `batonbird send --mention-bot <uid>` (when neither `--mention owner` nor `--badge-only` is set; bare `batonbird send` stays `flags: 0`).
- Document the L1 / L2 / L3 zero-noise notification matrix and clarified `peer send --silent` contract across `README.md`, `README.zh-CN.md`, `docs/daemon.md`, and `skills/batonbird/SKILL.md`.

## `v0.10.13`

- Replace misleading `✅ Completed` receipts on silent non-reply turns with honest 4-state single-line gray footprints (`SilentFinishOutcome` in `live_trace.rs`, `desktop_pull.rs`, and `daemon/trace_observer.rs`): `📤 Relayed to <target>`, `⏳ Deferred (auto-check in <delay>)`, `📨 Replied silently to <target>`, and `☑️ Handled silently` (omitting generic empty silent turns).
- Extract one-shot `schedule(DurationSeconds)` delays (ignoring standing `CronExpression`/`IsDaemon` entries and never reading `Prompt`) and `batonbird peer send` `--to`/`--intent` flags (strictly stopping before heredoc `<<` so message bodies are never scanned) with zero token cost, plus a non-mutating unread transcript peek on early `wait --replace` folds and a final non-blocking drain in `DesktopTraceSession`.
- Remove `record_recent_completion` from `PassiveObserverState::finish_silent_active` so folded silent receipts never pollute Live Cockpit's `Unread Completions` inbox.

## `v0.10.12`

- Make Live Cockpit's `✓ Mark all read` (`bb:cockpit_clear_recent`) button update the card instantly via Discord native `type: 7` (`UPDATE_MESSAGE`) using a pure in-memory `CockpitController::clear_recent_and_render_v2` fast path (zero network probes). Atomically clears `recent_completions`, updates `last_change_epoch` in `cockpit.json`, advances the sync fingerprint (`inline_gen`) to prevent duplicate background `PATCH`es, dismisses stale buttons idempotently even when already empty, and falls back to `DEFERRED_UPDATE_MESSAGE` + `invalidate_sync_cache_and_request_sync` if the inline callback fails.

## `v0.10.11`

- Add generic 0-token Clone Thread `lifecycle_hooks` (`clone_archive` and `clone_revive`) reusing the `env_clear()` sandboxed runner from `reaction_hooks`: fail-closed config validation (`command` absolute without `..`, no control chars, `timeout_sec` in `1..=60` default `15`, unique `(event, command)`), exact stdin JSON payload (`event`, `trigger`: `cli` | `button` | `thread_lock` | `thread_unlock`, `clone_id`, `clone_name`, `owner_bot`, `thread_id`, `parent_channel`, `trust_domain`, `summary`), async non-blocking execution that never blocks Gateway heartbeats or IPC, and optional in-place single-line receipt patching from stdout `{"note": "..."}` or first plain-text line (`<= 80` UTF-8 chars; zero Discord calls when empty). `Close Thread` cold sleep never fires `clone_archive`.
- Surface `lifecycle_hooks_count` in `--offline-check` and `--check` JSON summaries.

## `v0.10.10`

- Fix desktop Antigravity `Orchestrator (Neon / Carbon)` model detection in `read_latest_transcript_model_info`: recognize `gemini-flash-worker-agy` execution turns, parse `<USER_SETTINGS_CHANGE>` `Model Selection` strictly outside `<USER_REQUEST>` (injection-safe), stop misclassifying fixed `Gemini Neon`/`Helium` Plan-Execute turns as Orchestrator, and prevent `gemini-flash-worker-*` from overwriting active Orchestrator labels on live trace cards.
- Preserve readable short session/actor slugs (such as `pod-b4-03`, `<= 20` chars) in `/status` footers while truncating UUIDs and long opaque IDs on safe UTF-8 character boundaries.
- Add `gemini-4-helium` and `gemini-flash-worker-agy` display fallbacks in `model_catalog` and omit fabricated `· high` effort suffixes on desktop-native `Orchestrator (Neon / Carbon)` labels (preserving headless `agy` planner effort labels).

## `v0.10.9`

- Fix persistent Codex (`app-server`) and AGY (`acp`) turns and reviews being killed after 13m30s (`active_wall_limit`) or 60m while actively making progress: decouple `TurnWallPolicy::ProgressDriven` (used by normal turns and `/cmd review`, keeping silence timeouts, retry-loop detection, cancellation, and a 3,600s no-substantive-progress spin guard `stalled_spin_limit`) from `TurnWallPolicy::FixedWall(810s)` (retained exclusively for `/compact`), with virtual-clock regression tests covering 90-minute active runs and silence/spin guards.

## `v0.10.8`

- Simplify silent `peer_bus`, `federation`, and `local_notify` completion footprints to a clean single-line receipt (`-# ✅ Completed · From <actor> · <intent> · <dur>`) using pure deterministic string stripping (0-Token), eliminating truncated message excerpts and ellipses while keeping `header_note` intact for active running cards, failure cards, and Live Cockpit summaries.

## `v0.10.7`

- Rename Live Cockpit's conditional unread-clear button from `Clear read` to `Mark all read` (`✓ Mark all read`), keeping `custom_id = "bb:cockpit_clear_recent"`, owner-only access, and `0` buttons when caught up.
- Add a 1-row native String Select (`bb:cockpit_browse_clones`, owner-only, max `25` options) at the bottom of Live Cockpit's `Idle` collapsible whenever at least one main assistant owns idle clones; selecting an assistant replies ephemerally (`flags: 64`, `<= 1950` chars) with clickable `<#thread_id>` links ordered by recent activity (`created_epoch`, snowflake `watermark`, transcript mtime), leaving zero clutter in the Cockpit channel.
- Strictly separate local work from cross-host federation in Live Cockpit (zero extra network calls): top `Running` KPI and `Running Now` count/list local assistants and local clones only; bottom `Federation` collapsible (collapsed by default) renders a compact 2-line per-node summary (`node_id`, `version`, `bots_online/bots_total`, listener/health alerts, and non-zero load/pending/degraded counts) with zero internal `active_actors` lists.
- Polish 390px mobile layout: drop redundant `**owner_display**` prefixes before `<#main_channel_id>` on main-channel lines (retaining `**owner_display** › 🧬 <#thread_id>` for clones) and remove static `· tap to expand` collapsible subtitles.

## `v0.10.6`

- Fix `ipc_busy` control-plane deadlock when 32+ long-lived `batonbird wait` consumers are attached: raise `MAX_CONCURRENT_IPC_CONNS` from `32` to `256` and introduce split quota `MAX_WAIT_IPC_CONNS = 224` via `spawn_ipc_server_with_split_limits` so at least `32` slots remain guaranteed for `status`, `drain`, `send`, `reply`, `progress`, `peer`, `ask`, and `clone` control commands.
- Fix Live Cockpit Unread Completions links rendering raw URLs when summaries start with `#` or Markdown markers: strip leading `-#`, `#`, `>`, `•`, `-`, `*` iteratively and sanitize `#`, `~`, `|`, and `\` inside `sanitize_markdown_link_label` (and iteratively strip markers in `extract_cockpit_summary`).

## `v0.10.5`

- Fix Codex `app-server` `thread/resume` timing out with `rpc_timeout` on resumed sessions larger than `256 KiB`: pass native `"excludeTurns": true` on `thread/resume`, raise `MAX_LINE_BYTES` from `256 KiB` to `4 MiB`, and switch both Codex `app-server` and AGY `acp` readers to `read_bounded_line_checked` so oversized lines emit structured `rpc_line_overflow` logs and fail idle handshake calls fast instead of silently hanging.
- Prevent silent dropped messages on brief Discord network hiccups: upgrade read-only `send_scope_get` to 3 exponential retries (`1x` / `3x` / `8x` backoff, 4 attempts total on transient failures only; `4xx` / `429` untouched), and send a clear bilingual notice on `SoloOwner` lanes if a transient scope fetch still fails.
- Overhaul long-reply UX: raise default inline delivery threshold (`delivery.max_inline_chars`, configurable `2,000..=50,000`) from `4,500` to `12,000` chars, stop single long code fences from forcing whole-reply attachment truncation (individual large code blocks still extract to `snippet-N.ext`), and upgrade overflow summaries to a `1,500`-char paragraph-safe excerpt with a 0-token Markdown section TOC and prominent attachment notice capped within `1,950` chars.
- Add configurable `peer_bus.clone_to_root_policy` (`owner_only` default / `allowlist` with `allow_clone_to_roots` / `same_domain`) for 1-hop same-domain Clone Thread ↔ Root Bot communication (cross-owner clone-to-clone remains explicit `clone link`, and `family_restricted` / `shared_room` stay permanently locked), surface it in `--offline-check`, and include matching peer-routing guidance in the initial Clone Thread identity prompt.

## `v0.10.4`

- Add opt-in `trusted_admin_bots` (`Vec<Id>`, default `[]`, hard cap `2`, zero relaxation by default) so explicitly pinned coordinator bots holding Discord `Administrator` (`managed: true` + `tags.bot_id` only) can manage guild channels without breaking `PrivateSolo`, `PrivateCollab`, `PrivateCollabThread`, or `Live Cockpit` scope checks.
- Enforce 6 fail-closed invariants across `src/gateway/audience.rs` (non-`@everyone`, `managed == true`, exact `tags.bot_id` match, no non-bot managed tag keys, unique managed role per bot, and immediate canary rejection of any unpinned `ADMIN` role), reject `allow & ADMIN` and extra `VIEW` overwrites unconditionally, keep `@everyone deny VIEW` mandatory, validate member managed-role ownership (allowing pinned admin bots to access their own solo channels), exempt verified pinned managed admin roles from the guild-wide `MANAGE_THREADS` rejection in `private_collab_thread_with_policy_diagnosed` (keeping parent channel overwrites strict), and include canonical sorted `trusted_admin_bots` in `ScopeCacheKey`.
- Route `check_cockpit_scope`, `check_route_scope`, and both `deliver_to_home` checks in `src/daemon/turn.rs` through a single `check::check_solo_channel_scope` helper, emit structured non-sensitive `scope_denied` diagnostics (`ScopeDenyReason` / `ScopeCheckFailure`) in serve logs and `--check` output, and expose `trusted_admin_bots` / `trusted_admin_bot_count` in `--offline-check`, `--check`, `status --json`, and sanitized `/v1/federation/health`.

## `v0.10.3`

- Fix Live Cockpit showing all online bots as offline by adding typed `DaemonTelemetry::bot_online_map` (reading `AtomicBool` directly instead of the mismatched JSON key).
- Fix broken `[<#channel_id>](url)` nested Markdown links in both pending approvals and completed items by rendering `<#channel_id> · [summary](url)` with `sanitize_markdown_link_label`, line-aware `join_lines_within_char_budget` (never slicing URLs mid-link), and 0-token `extract_cockpit_summary` wired into all 4 completion hooks.
- Upgrade Live Cockpit's recent drawer to a persistent Linear-style **Unread Completions** inbox (`24h` TTL, max `12` entries, deduped per channel, persisted atomically in `<state_dir>/cockpit.json` `0600`), add **Smart Auto-Read** (`mark_channel_seen` on Owner inbound messages and `ask` resolutions), and replace the persistent `🔄 Refresh` button with a conditional owner-only `✓ Clear read` (`bb:cockpit_clear_recent`) button (0 buttons when idle & caught up; keeps `bb:cockpit_refresh` compatibility handler).
- Polish 390px mobile copy (hide `0` attention counts on green idle state, hide zero-noise federation fields, remove developer jargon such as `0-Token` / in-place edit hints) and hash business content before attaching the `Updated <t:{epoch}:R>` footer to preserve strict `0 PATCH` steady state.

## `v0.10.2`

- Fix `batonbird wait` multi-restart reconnect exhaustion in `wait_with_reconnect_policy`: introduce `wait_with_reconnect_policy_with_clock` and reset `retry_started` and backoff whenever a prior `wait` held a healthy connection for at least `WAIT_HEALTHY_CONNECTION_RESET` (`5s`), and extend `WAIT_RECONNECT_WINDOW` to `60s`.
- Expose `api_retry_waiters` (actor keys only, zero transcript text/PII) in `OperationalHealthMetrics` and `/v1/federation/health`, distinguishing trailing `>= 3` `ERROR_MESSAGE` retry loops from detached listeners in bilingual Watchdog alerts and Live Cockpit breadcrumbs (`(API retry)`).

## `v0.10.1`

- Add a short-lived **Recently Completed** collapsible drawer inside Live Cockpit (`30m` TTL, max `8` entries, deduped to latest `1` per channel/thread, hidden when empty, placed above Idle & Clones with parent › clone breadcrumbs and jump links, capped at `MAX_RECENT_CHARS = 600`), wired to headless main lanes, headless clones, explicit desktop replies, and surfaced passive background completions/stale collapses while excluding private unmirrored desktop chats and empty wait callbacks.
- Upgrade Live Cockpit `accent_color` to 4 semantic states: Red (`0xE74C3C`) for high-risk `danger` prompts or local/remote faults, Amber (`0xF39C12`) for normal pending prompts (`Pending Input`), Blue (`0x3498DB`) for active work, and Green (`0x2ECC71`) for idle & healthy. Keeps the single `🔄 Refresh` button (no shared filter toggles or context-free approve buttons).
- Persist `AskStore` atomically to `<state_dir>/asks.json` (`0600`) using `expires_epoch`, recovering unexpired pending prompts and resolved anti-replay records across daemon restarts, pruning expired entries automatically, and failing closed on corrupt files.

## `v0.10.0`

- Add opt-in single-message **Live Cockpit** (`cockpit: { enabled, bot, channel, include_federation, debounce_secs, refresh_interval_secs }`): edits one silent Components V2 card in place inside a dedicated `PrivateSolo` channel (0 unread dots, 0 push noise), automatically persists `message_id` in `<state_dir>/cockpit.json` (`0600`), recreates cleanly on `404` without duplicating on transient failures, and enforces fail-closed privacy validation (`cockpit_channel_forbidden` / `cockpit_channel_conflict` / `cockpit_scope`).
- Show active local lanes, clones, and desktop background traces grouped strictly as **main channel → subordinate Clone Threads** (`├`/`└` tree indentation with `<t:{epoch}:R>` native timers and `<#channel_id>` jump links; idle mains show standby count when subordinate clones are running), pending owner `batonbird ask` approvals and faults with parent › clone breadcrumbs, aggregated idle/clone counts, optional sanitized cross-host federation summary (`active_routes` / `active_clones`), and an owner-only `🔄 Refresh` (`bb:cockpit_refresh`) button. Event-driven with debounce coalescing and content-hash deduplication (strictly 0 `PATCH`es when idle and unchanged).
- Extend `/v1/federation/health` with strictly sanitized active metadata counts and actor/lane identifiers (`active_routes`, `active_clones`, `active_count`, `pending_ask_count`, `active_actors`, capped at 16) with zero chat content, titles, or remote links.
- Add `Live Cockpit` setup docs and the **Mute Channel (not Server)** notification hygiene recommendation to `README.md`, `README.zh-CN.md`, `docs/daemon.md`, and `skills/batonbird/SKILL.md` (includes `v0.9.2` `add_thread_member` auto-Joined Clone Threads; Bot `OP 3 Presence` intentionally skipped).

## `v0.9.2`

- Add `DiscordPreview::add_thread_member` (`PUT /channels/{thread}/thread-members/{owner}`) and call it best-effort on `clone spawn` and first-time `clone adopt` so newly created or adopted Clone Threads appear immediately under Joined in Discord's sidebar without mentioning or notifying the owner (errors log a warning without blocking clone creation). Subsequent ordinary turns never re-add the owner, strictly preserving Discord's `Leave Thread` semantics.

## `v0.9.1`

- Exclude all `schedule` tool calls (both one-shot `DurationSeconds` timers and standing `CronExpression` jobs) and `GENERIC` `Task Description: Timer:` / `Cron:` records from active execution tracking, eliminating ghost `LiveTraceCard` progress cards and false 10m stale timeouts.
- Surface concise human-readable background task labels (from `toolSummary` or redacted `Task Description`) in `⏳ Waiting for background task (<label>)…` banners instead of generic waiting copy, and split stale collapses into two honest states: calm slate (`0x64748B`) `⏳` for quiet 10m background waits and amber `⚠️` for 15m stalled active turns.
- Add shared `parse_system_message_envelope` in `desktop_pull` to extract embedded `sender=<id>` and unwrapped `content=` from Antigravity `[Message]` envelopes (fixing `sender=` false `SubagentCallback` triggers in `trace_observer` and missed timer/subagent correlation in `desktop_mirror`).
- Upgrade `desktop_mirror` (`mirror_scope: "all"`) with bounded 0-token correlation maps (32 entries each) to emit semantic wakeup headers (`⏰ Scheduled check · <subject>`, `⚙️ Background task finished · <label>`, `🤖 Subagent reply · <role>`, `🔔 Background notice · from <sender> · <subject>`, and `🔄 Collab wakeup/handback · from <sender> · <subject>`), and support explicit `[SILENT]` / `[NO_MIRROR]` first/last-line opt-out tokens on `SystemWakeup` replies without affecting human desktop replies.

## `v0.9.0`

- Add Components V2 builders for `Section (9)`, `Collapsible (24)`, `Overflow Menu (25)`, and `Menu Action Item (26)`, backed by a recursive 40-component hard budget guard (`enforce_component_budget`), and extend `parse_button_interaction` to route `component_type == 26` clicks through existing `bb:*` owner auth.
- Add P0 smart collapsibles: `batonbird ask` collapses long bodies (`> 280` chars or `> 5` lines) below a short preview so Approve/Reject buttons stay on the first mobile screen; `/quota` expands low/warning/stale/errored pools and collapses healthy ones; `/status all` groups local assistants, active clones, and non-blocking cached federation status (auto-expanding degraded groups); failure and stale-wait `LiveTraceCard` alerts include a default-collapsed diagnostic trace (clean completed turns keep deleting or leaving a 1-line gray receipt).
- Add P1 overflow menus: single-lane `/status` adds a top-right `⋯` menu (`Compact`, Danger `Rotate`, and Danger `Archive` on active clones) plus a default-collapsed active clones list on solo channels; `/model` moves low-frequency `Reset` into a top-right `⋯` menu so Engine buttons stay compact (primary controls like `Stop` and `ask` approvals never hide in menus).
- Widen subtext (`-# `) display limits across 10 sites (`DEFAULT_TASK_SUBJECT_COLS = 96`, `format_notice_with_context` & `concrete_subject` `140`, `summary_context` `120`, failure last step `64`, `ephemeral_status` `100`) so mobile gray summaries remain readable.
- Strip Antigravity desktop XML wrapper tags (`<USER_REQUEST>`, `<ADDITIONAL_METADATA>`, `<USER_SETTINGS_CHANGE>`) in `desktop_mirror` before slash-command and bus-envelope filtering, and leave ordinary prose and XML code blocks untouched.
- Default `mirror_scope` to `"all"` when opt-in `mirror_desktop_turns: true` is enabled on `private_solo` routes or desktop clones (`mirror_desktop_turns` itself stays `false` by default and remains forbidden on restricted/shared surfaces).

## `v0.8.7`

- Add configurable `mirror_scope` (`"user_only"` default, or `"all"`) on `desktop_pull` routes and desktop Clone Threads so opt-in mirroring can stay human-turn-focused or provide full L3-silent visibility across collaboration, subagent, background-task, and scheduled wakeups with compressed 1-line subtext headers.
- Fix `desktop_mirror` dropping async background-task, subagent, and Plan-Execute completion replies after a native desktop `USER_INPUT`, while isolating unrelated `batonbird wait` / peer-bus / cron wakeups in `user_only` mode (with 30m TTL, per-turn cap, still-running heartbeat silence, and listener-ack noise filtering).
- Enable zero-restart dynamic `batonbird clone adopt --desktop-actor <actor> --conversation <uuid> [--transcript <path>] [--mirror-desktop] [--mirror-scope <user_only|all>]` (and `clone mirror <id> on|off [--scope <user_only|all>]`), dynamically registering durable queues in `DesktopHub` and restoring them on daemon startup without editing `daemon.json`.
- Fix the Watchdog `mtime` blindspot by inspecting the bounded tail of `transcript.jsonl` and treating `>= 3` consecutive trailing `ERROR_MESSAGE` records (with no newer `PLANNER_RESPONSE`, `USER_INPUT`, or `GENERIC`) as inactive retry loops.

## `v0.8.6`

- Add a lightweight `↪️` reaction acknowledgment on steered user messages in both solo lanes and Clone Threads so mid-turn follow-ups stay distinguishable even when Discord groups consecutive messages.
- Simplify the steer trace banner wording to drop owner labels (`Steered with follow-up` and localized equivalents).
- Show concrete failure/timeout reasons, silent duration (for `idle_timeout`), and the last observed step on collapsed error trace cards across headless, clone, and slash turns.
- Fix Linux CI portability (`SO_PEERCRED`, portable `libc::tm`, gated macOS-only permission helpers, timezone-independent quota tests), replace deprecated `AtomicUsize::fetch_update` with `compare_exchange_weak`, and split fast `ubuntu-latest` `ci.yml` from `macos.yml`.

## `v0.8.5`

- Stamp millisecond `ts` timestamps onto `super::emit` structured events when running in `--serve` mode (CLI JSON output unchanged).
- Add 12 lock-free `runtime_stats` atomic counters (trace post/edit/delete outcomes, stale/orphan counts, desktop mirror outcomes, and stdout rotation count) exposed in `status --json`, `status --stats`, and `/v1/federation/health`.
- Add safe in-place `stdout.log` rotation (`16 MiB` threshold, keeping one `.1` backup while preserving the open `launchd` fd/inode).

## `v0.8.4`

- Defer `federation.listen_addr` bind failures at cold boot or during Tailscale churn instead of exiting the daemon; retry in the background with exponential backoff (`2s -> 5s -> 15s -> 30s`) and recover cleanly on accept errors.
- Expose `listener_bound`, `last_bind_error`, `bind_attempts`, and `rebind_count` across `status --json`, `federation status --json`, and human-readable CLI output.

## `v0.8.3`

- Stream attachment downloads in 64 KiB chunks with unlink-on-overflow, raising caps to 20 files / 25 MiB per file / 100 MiB per turn and 256 MiB per-lane disk retention.
- Replace silent attachment drops with deterministic 0-token bilingual notices across main lanes and clone threads, and keep prompt guidance engine-agnostic.

## `v0.8.2`

- Add opt-in 0-token desktop turn mirroring (`mirror_desktop_turns`) with built-in secret and local-path redaction, EOF start, and persistent `mirror-cursors.json`.
- Fix parallel `wait`/`reply` trace card races and ignore generic `*-relay wait` and `IsDaemon` listeners in passive observation.
- Add 3s passive anti-flash debounce and 4-cell trace completion behavior (delete on replied turns, 1-line subject receipt on silent tasks, drop empty callbacks, keep error/timeout cards).
- Add `slash_description_prefix` and `readonly_slash_viewers` for multi-host shared Discord servers.

## `v0.8.0` – `v0.8.1`

- Add `batonbird drain` for zero-interruption upgrades (returns HTTP `503` on new inbound federation dispatches and waits for active turns).
- Add bounded `SIGTERM` grace, `grok_pty_probe` config gate, semantic trace card improvements, and safe restart adoption.

## `v0.7.0` – `v0.7.3`

- Ship explicit trace state machine (`Idle -> Active -> Waiting -> Completed / Stale`) and 3-tier Discord red-badge notifications (`replied_user: true`, `--badge-only`, strictly silent L3).
- Preserve explicit `--reply-to` reference and badge semantics after `wait --replace`.
- Centralize federated node health alerts via Pull `GET /v1/federation/health`.
- Detect background `GENERIC DONE` tasks and reap orphan desktop traces.

## `v0.6.0` – `v0.6.4`

- Add optional zero-trust cross-host federation (HMAC-SHA256, nonce anti-replay, directional allowlists, one-shot `reply_token` reply-only leases).
- Surface upstream API retries with amber cards and bounded circuit breakers.
- Support empty AGY conversations, lossless `batonbird session rotate`, and optional `guild_owner` for shared Discord servers.

## `v0.5.0` – `v0.5.2`

- Add `/compact`, engine-filtered dynamic `/cmd`, and `<= 64 KiB` read-only `/status` context token watermarks.
- Tighten mobile trace step density (icon + tail-first detail, 52-column budget) and auto-hide uninstalled engines in `/quota`.

## `v0.1.0`

- Initial public release: single-process multi-bot Rust daemon, AGY/Codex/Grok adapters, Clone Thread lifecycle, local peer bus with Guardrail 2.0, bilingual i18n (`en` / `zh-CN`), Components V2 trace cards, `batonbird init`, and frozen `batonbird-shim` macOS TCC helper.
