# Multi-Bot `batonbird-daemon` (Phase 2.0)

Phase 2.0 extracts shared operational/UX infrastructure into library modules
and introduces the declarative multi-bot `batonbird-daemon`
configuration, validation, interlock, and per-lane serial actor framework
without altering live single-bot operation.

## Shared Modules

- **`src/process_watch.rs` (+ `src/process_watch/diagnostic.rs`)**:
  Process-group watchdog, bounded stderr classification, and macOS
  `ProcessTreeLiveness` renewal.
- **`src/lane_runtime.rs`**:
  Private file/dir guards, Keychain loading, atomic watermarks, turn phase
  reservations, internal-disk `resolve_tmpdir`, bounded 2s `/Volumes/*` TCC
  probes, streaming CDN attachment fetch/pruning (up to 20 files / 25 MiB per
  file / 100 MiB per turn, 64 KiB chunks with unlink-on-overflow, 10s connect /
  30s download timeouts, 20-turn + 256 MiB per-lane retention protecting the
  active turn, 0-Token bilingual notice for attachment-only failures, and
  neutral engine-agnostic bilingual prompt guidance), quote blocks,
  `ProgressHandle` (`LiveTraceCard`), deterministic Discord presentation +
  multipart segment prep, `CollabRoute` builder, inbound/handoff helpers, and
  `legacy_config` conflict guards.

`batonbird-daemon` delegates directly to these shared modules with full
backwards compatibility for single-bot config JSON auto-upgrade.

## `batonbird-daemon` Config Contract (`src/daemon_config.rs`)

- **Schema**: `DaemonConfig::from_json_bytes` parses native `version: 1`
  multi-bot JSON (`bots` + `routes`).
- **`bots[]`**: Independent `actor_key`, numeric `bot` ID, `keychain_service`,
  `keychain_account`, and `enabled` flag.
- **`routes[]`**: Per-lane `lane_key`, `channel`, `bot_actor`, `trust_domain`,
  `mode` (`active` | `shadow` | `disabled`), `surface`, and `runtime`.
  `surface.kind = "private_collab"` defaults `deliver_to_home: true` (full
  trace & multipart delivery land in the bot's home `solo_channel`, bridge
  channel carries only a `<= 380`-char jump-URL receipt; see `docs/collab.md`).
- **Permanent `family_restricted` / `shared_room` hard lock**:
  Restricted domains MUST use `surface.kind = "shared_locked"` with non-empty
  human-only `allowed_senders` (no bot IDs), forbid `private_collab` /
  `private_solo`, and forbid `runtime.kind = "codex"` with `fast: true`.
- **Per-route legacy interlock (`check_daemon_legacy_guard`)**:
  - `disabled` routes are ignored (supports 10-second single-lane rollback back
    to a legacy external relay).
  - Non-disabled `private_solo` / `shared_locked` routes reject ANY enabled
    legacy binding on that channel.
  - Non-disabled `private_collab` routes allow an enabled legacy binding only
    when `binding["agent"]` matches a configured peer that is **not** also live
    on that same channel inside `batonbird` (preventing split-brain) and its
    `bot_token_ref` (if present) does not collide with ANY enabled `batonbird`
    bot's keychain reference.
- **Per-lane serial actor pool (`LanePool`)**:
  One dedicated worker thread and bounded FIFO queue per `lane_key`, isolating
  slow or failed lanes from siblings.
- **Reserved Phase 2 slots**:
  - `codex` (P2.1+): config compiles cleanly; `--serve` fails closed with
    `runtime_slot_reserved_p2_1`.
  - `desktop_pull` (P2.2, e.g. `lead-main`): config compiles cleanly; `--serve`
    fails closed with `runtime_slot_reserved_p2_2`.

## Phase 2.1 — Multi-Bot Live `Agy` `--serve`

- `DaemonRuntimeSpec::Agy` accepts optional `add_dirs` and
  `system_prompt_file` (validated absolute, no `..`, no control chars;
  `/Volumes/*` entries are automatically included in bounded 2s TCC probes).
- `batonbird-daemon --serve` runs one independent TLS Gateway thread per
  enabled bot (separate Keychain credentials and reconnect backoff) feeding a
  `LanePool` of per-lane serial worker threads (isolated
  `<state_dir>/lanes/<lane_key>/` watermarks and turn reservations).
- All migrated `Agy` bots inherit `run_agy_turn` (`ProcessTreeLiveness`,
  `LiveTraceCard` + timestamp summary, `presentation`, multipart replies,
  attachments/quotes, and `deliver_to_home` + lightweight bridge receipt).
- Runtime legacy guard continuously enforces exact per-route interlocks so
  flipping one route to `mode: "disabled"` permits a 10-second single-lane
  rollback back to a legacy external relay without touching sibling bots.

## Commands

```sh
batonbird-daemon --offline-check /path/to/daemon.json
batonbird-daemon --check /path/to/daemon.json
batonbird-daemon --serve /path/to/daemon.json

# Phase 2.2 native zero-dependency desktop CLI (via 0600 Unix socket):
batonbird-daemon wait <bot> [--replace] [--timeout <secs>] [--socket <path>]
batonbird-daemon send <bot> [--channel <id|alias>] [--reply-to <id>] [--react <emoji>] [--mention <owner|uid[,uid...]>]... [--mention-bot <uid>] [--badge-only] [--silent] [--plain] [--stdin|--body -|--text <str>] [--socket <path>]
batonbird-daemon reply <bot> [--channel <id|alias>] [--reply-to <id>] [--react <emoji>] [--mention <owner|uid[,uid...]>]... [--mention-bot <uid>] [--badge-only] [--silent] [--plain] [--stdin|--body -|--text <str>] [--socket <path>]
batonbird-daemon members <actor> [--channel <id|alias>] [--include-bots] [--refresh] [--json] [--socket <path>]
batonbird-daemon progress <bot> --for <msg_id> --text <str> [--socket <path>]
batonbird-daemon status [--json] [--socket <path>]
batonbird-daemon shutdown [--grace <secs>] [--json] [--socket <path>]
```

- **`v0.13.0` Single-Write Bridge (`desktop_reply_mode`) & silent `ThreadLock` receipt**:
  - Optional `desktop_reply_mode: "manual" | "auto"` (default `"manual"`, hot-reloadable via `batonbird reload` on `routes.desktop_reply_mode` and `local_peers`; fails closed on `shared_locked` / `family_restricted` / `shared_room`) enables 0-token single-write Discord symmetry on `desktop_push` conversations.
  - In `auto` mode, human Discord messages push via `agentapi send-message --as-user` (omitting `--title` and `--model`, prefixed with `📱 Discord`; one-way `peer_bus` wakeups stay `SYSTEM_MESSAGE`). A claim-time normalized FNV-1a fingerprint ledger suppresses echo and routes the final `PLANNER_RESPONSE` back to Discord as an L1 reply (`reply_to`, continuations `flags: 4096`) while suppressing duplicate sends and `DesktopGuard` `unreplied_human_turn` prompts.
  - Manual Discord thread locking (`apply_native_lock_sync`) now posts a 0-token L3 silent receipt to the parent channel (still attaching `lifecycle_hooks`) instead of waking the owner bot's LLM; CLI/agent `batonbird clone archive` keeps its normal `handback`.

- **`v0.12.3` runtime resilience & desktop model accuracy**:
  - Desktop `transcript.jsonl` model detection falls back to a cached reverse chunked scan (`512 KiB` chunks carrying straddling partial lines) past `768 KiB` and upgrades `Gemini Neon` / `Gemini Carbon` to `Orchestrator` when native `Plan mode is off/on` `SYSTEM_MESSAGE` transitions appear after the latest `<USER_SETTINGS_CHANGE>`.
  - Headless `agy acp` performs `1` pre-prompt idempotent handshake retry (`1.5s` backoff) on transient `rpc_error`/`rpc_timeout`/`stream` failures and logs sanitized `agy_rpc_error` details; post-prompt failures are never retried.
  - Quoted Components V2, Embed, and forwarded snapshot cards reuse `reaction_hooks`'s 0-token rich message extractor automatically inside `format_quote_block_named` (plain text quotes remain verbatim).

## Phase 2.2 — `desktop_pull` Runtime & 0-Token Transcript `LiveTraceCard`

- **Persistent queue + `0600` Unix socket IPC** (`src/desktop_pull.rs`):
  `desktop_socket` defaults to `<state_dir>/desktop.sock` (CLI resolves
  `BATONBIRD_DESKTOP_SOCKET`, then `~/.local/state/batonbird/desktop.sock`).
  Every accepted connection verifies peer UID via `getpeereid`.
  Inbound messages immediately trigger `Typing...`, persist atomically in
  `<queue_dir>/desktop-queue.json`, deliver immediately to an active `wait`
  consumer (with rollback on disconnect), or posts a silent localized
  offline-queued notice card after `offline_notice_delay_secs` (default `3s`).
- **0-token Antigravity `transcript.jsonl` tailing**:
  Optional `transcript_path` on `runtime.kind = "desktop_pull"` seeks to EOF
  when handed to `wait` (never replaying older turns) and tails newly appended
  `PLANNER_RESPONSE` `tool_calls` (`toolSummary` / `Path` / `query`) into
  `LiveTraceCard`. Self-calls (`batonbird-daemon` / `batonbird`
  `wait`/`reply`/`send`/`progress`) are skipped; `thinking`/`thought`/`reasoning`
  fields are never read or leaked. On `reply`, the card collapses in place to
  the deterministic `-# ` local-timestamp summary. Missing or unreadable
  transcripts degrade gracefully to the elapsed placeholder card.
- **Zero-idle `Condvar` + rolling marker cleanup**:
  `wait` blocks on `Mutex + Condvar` with zero polling; the Unix-socket IPC
  listener uses blocking `accept()` woken cleanly on shutdown via
  `wake_ipc_server`. `transcript.jsonl` tailing runs strictly while an
  `in_flight` task is active, unquotes double-JSON-quoted args, skips
  `batonbird-daemon` / `batonbird` self-calls, and appends the
  captured `model` name to the collapsed `-# ` summary line. Each turn prunes
  `turn-<id>-<phase>` markers via `prune_turn_phase_markers` (keeping up to
  200 newest turns within 7 days).
- **Native Discord interactive buttons (`INTERACTION_CREATE` `type=3`)**:
  - Headless running `LiveTraceCard`s carry a red localized Stop button
    (`bb:stop:<lane>:<msg_id>`, owner-only), cleared when the card collapses.
  - Collab escalation notices carry localized Resume (`+10` turns,
    `bb:collab_resume:<chain_root>`) and Close
    (`bb:collab_close:<chain_root>`) buttons (owner-only, disabled in place
    upon click; text resume / `🟥` remain as fallbacks).
  - Non-owner clicks receive an ephemeral rejection (`flags: 64`).
- **One-way terminal wakeup**:
  Bridge receipts starting with the terminal `[DONE]` marker (or its localized
  `zh-CN` equivalent) preserve `<@initiator_bot>` for a single terminal wakeup
  while still closing the chain in `CollabLedger` to prevent auto-loops.
  `is_terminal_notify` recognizes leading `<@bot>` before terminal done,
  notice, escalation, and failure tags.

### Synthetic 3-Bot Example (`batonbird` + `lead-ops` + `lead-main`)

```json
{
  "version": 1,
  "guild": 100000000000000001,
  "owner": 100000000000000002,
  "state_dir": "/Users/demo/.local/state/batonbird",
  "desktop_socket": "/Users/demo/.local/state/batonbird/desktop.sock",
  "legacy_config": "/Users/demo/.config/legacy-relay/config.json",
  "bots": [
    { "actor_key": "batonbird", "bot": 100000000000000011, "keychain_service": "svc", "keychain_account": "batonbird" },
    { "actor_key": "lead-ops",  "bot": 100000000000000012, "keychain_service": "svc", "keychain_account": "lead-ops" },
    { "actor_key": "lead-main", "bot": 100000000000000013, "keychain_service": "svc", "keychain_account": "lead-main" }
  ],
  "routes": [
    {
      "lane_key": "batonbird-solo",
      "channel": 100000000000000101,
      "bot_actor": "batonbird",
      "surface": { "kind": "private_solo" },
      "runtime": {
        "kind": "agy",
        "cwd": "/Users/demo/Repositories/batonbird",
        "executable": "/opt/homebrew/bin/agy",
        "conversation": "11111111-2222-3333-4444-555555555555",
        "profile": 100000000000000201,
        "worker": 100000000000000202,
        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
      }
    },
    {
      "lane_key": "lead-ops-solo",
      "channel": 100000000000000102,
      "bot_actor": "lead-ops",
      "surface": { "kind": "private_solo" },
      "runtime": {
        "kind": "agy",
        "cwd": "/Users/demo/.local/share/lead-ops-workspace",
        "executable": "/opt/homebrew/bin/agy",
        "conversation": "22222222-3333-4444-5555-666666666666",
        "profile": 100000000000000203,
        "worker": 100000000000000204,
        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
        "add_dirs": ["/Users/demo/notes"],
        "system_prompt_file": "/Users/demo/.local/share/lead-ops-workspace/SYSTEM_RULES.md"
      }
    },
    {
      "lane_key": "lead-main-solo",
      "channel": 100000000000000103,
      "bot_actor": "lead-main",
      "surface": { "kind": "private_solo" },
      "runtime": {
        "kind": "desktop_pull",
        "queue_dir": "/Users/demo/.local/state/batonbird/queues/lead-main",
        "conversation": "33333333-4444-5555-6666-777777777777",
        "transcript_path": "/Users/demo/.gemini/antigravity/brain/33333333-4444-5555-6666-777777777777/.system_generated/logs/transcript.jsonl",
        "workspace_root": "/Users/demo/workspace",
        "offline_notice_delay_secs": 3
      }
    },
    {
      "lane_key": "lead-main-collab",
      "channel": 100000000000000104,
      "bot_actor": "lead-main",
      "surface": { "kind": "private_collab", "peers": ["batonbird"] },
      "runtime": {
        "kind": "desktop_pull",
        "queue_dir": "/Users/demo/.local/state/batonbird/queues/lead-main",
        "conversation": "33333333-4444-5555-6666-777777777777",
        "transcript_path": "/Users/demo/.gemini/antigravity/brain/33333333-4444-5555-6666-777777777777/.system_generated/logs/transcript.jsonl",
        "workspace_root": "/Users/demo/workspace"
      }
    }
  ]
}
```

## Phase 2.3a — `SharedLocked` Live Dispatch, `Agy.sandbox`, and `status`

- **`SharedLocked` live dispatch & `require_mention`**:
  `RouteSurfaceSpec::SharedLocked` adds `#[serde(default)] require_mention: bool`.
  `batonbird-daemon --serve` dispatches `SharedLocked` routes in both `active`
  and `shadow` modes via `select_shared_inbound`: all bots, webhooks, edits,
  and senders outside `allowed_senders` are permanently rejected (zero cross-bot
  collab). When `require_mention: true`, only explicit `@self_bot` mentions or
  replies (`type == 19`) targeting `self_bot` trigger a turn (if the Gateway
  omitted `referenced_message`, `execute_lane_turn` verifies the target
  authoritatively via REST readback before accepting). Replies and authoritative
  readbacks use the verified human `sender_id` instead of assuming `owner`.
- **`Agy.sandbox`**:
  `DaemonRuntimeSpec::Agy` adds `#[serde(default)] sandbox: bool`. When `true`,
  `build_agy_resume_args` passes `--sandbox` instead of `--sandbox=false` to
  satisfy `family_restricted` read-only sandbox requirements.
- **Native read-only health check (`status [--json]`)**:
  `serve()` unconditionally starts the `0600` Unix-socket IPC server at
  `desktop_socket` (default `<state_dir>/desktop.sock`), serving
  `{"op":"status"}` alongside desktop-pull IPC.
  `batonbird-daemon status [--json] [--socket <path>]` reports per-bot online
  state and reconnect counts, per-lane mode/surface/runtime/flags/queue/in-flight
  state, `desktop_pull` consumer online status, uptime, `legacy_guard_ok`,
  `healthy`, and `idle`.

### Synthetic `family_restricted` Shared Route Example

```json
{
  "lane_key": "family-budget",
  "channel": 100000000000000501,
  "bot_actor": "family",
  "trust_domain": "family_restricted",
  "mode": "shadow",
  "surface": {
    "kind": "shared_locked",
    "allowed_senders": [100000000000000002, 100000000000000099],
    "require_mention": true
  },
  "runtime": {
    "kind": "agy",
    "cwd": "/Users/demo/.local/share/family-workspace",
    "executable": "/opt/homebrew/bin/agy",
    "conversation": "44444444-5555-6666-7777-888888888888",
    "profile": 100000000000000205,
    "worker": 100000000000000206,
    "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
    "sandbox": true
  }
}
```

## Phase P2 — Per-Conversation Locks, Collab `held` Wakeup, Module Split & Long-Run Hardening

- **Per-conversation global mutex (`src/daemon/turn.rs`)**:
  `ConversationLocks` serializes execution per `(runtime_kind, conversation_id)`.
  When two lanes share one conversation UUID (e.g. `batonbird-solo` and
  `batonbird-collab`), the second waits cleanly instead of launching a second
  overlapping `agy` CLI process that deadlocks on session locks. Distinct UUIDs
  continue running in parallel.
- **10s cold-start POST timeout & lock-free `guarded()` (`src/preview/http.rs`)**:
  Write POSTs (`send_post` / `send_multipart`) use a dedicated 10s HTTPS agent
  (still strictly 0 automatic retries on writes). `DiscordPreview::guarded()`
  no longer holds `self.cooldown` across network I/O, preventing concurrent
  `trace_patch` and delivery calls from falsely returning `Value::Null`.
- **`deliver_to_home` anchor & mandatory collab `held` wakeup (`src/daemon/turn.rs`)**:
  `deliver_to_home` anchors `prev_home_id` at `home.watermark.max(msg.id)` to
  avoid `receipt_page_full` after prior solo messages. Any post-admission error
  or home/bridge delivery failure on a peer collaboration turn sends a single
  idempotent `<@initiator_bot>` localized failure-notice wakeup to the bridge
  channel (guarded
  by the `held-wakeup-sent` phase marker).
- **Modular `src/daemon/` layout**:
  `src/bin/batonbird-daemon.rs` is reduced to a `<15`-line entrypoint calling
  `batonbird::daemon::main_entry()`. Runtime responsibilities are split across
  `src/daemon/{mod,check,cli,desktop_ipc,gateway_loop,telemetry,turn}.rs`.
- **IPC server hardening (`src/desktop_pull.rs`)**:
  `spawn_ipc_server` applies a 5s first-line read timeout, a 5s write timeout,
  and a 32-connection concurrency cap (returning `{"ok":false,"error":"ipc_busy"}`
  when saturated without spawning unbounded threads).
- **macOS `newsyslog.d` log rotation (10 MB × 5 archives)**:
  Drop the following example into `/etc/newsyslog.d/batonbird.conf` (replace
  `<user>` with your macOS username) so `launchd` stdout/stderr logs never grow
  unbounded:
  ```text
  # logfilename                                          [owner:group] mode count size when flags
  /Users/<user>/Library/Logs/batonbird-daemon.stdout.log <user>:staff  600  5     10240 *   JN
  /Users/<user>/Library/Logs/batonbird-daemon.stderr.log <user>:staff  600  5     10240 *   JN
  ```

### 10-Second Single-Lane Rollback (`lead-main`)

1. Set `"mode": "disabled"` on `lead-main-solo` and `lead-main-collab` (and `"enabled": false` on `lead-main` in `bots[]` if desired).
2. Reload `batonbird-daemon` (`batonbird` and `lead-ops` stay completely unaffected).
3. Re-enable `lead-main`'s legacy binding in `legacy_config`; `check_daemon_legacy_guard` ignores `disabled` routes immediately.
4. Any queued items remain safely persisted in `<queue_dir>/desktop-queue.json`.

`--offline-check` validates `0600` file mode, schema, route/surface invariants,
per-route legacy interlock, active executables, and bounded 2s `/Volumes/*`
probes without reading Keychain or opening network sockets. `--check` adds
per-bot Keychain identity verification and live solo/collab scope checks.

## Minimal 0-Token Ephemeral Slash Commands

Every enabled bot automatically syncs its Guild slash commands once on startup
via Discord Bulk Overwrite (`PUT /applications/{bot}/guilds/{guild}/commands`),
replacing and deleting any stale legacy commands (such as `/hub`, `/switch`, or
old context-menu apps) in a single atomic request.

- **Guild-wide single-entry routing & colored Embed cards (`BotSpec.slash_commands`, all Ephemeral `flags: 64`, owner-only)**:
  - Slash commands can be registered on a single coordinator bot (e.g. `lead-main`) with sibling bots set to `slash_commands: []` to avoid duplicate `/` menus in multi-bot channels; handlers resolve target lanes across ALL `daemon.routes` by `channel_id` (including cross-bot `/stop` cancellers, `runtime-overrides.json`, and `collab_ledger`).
  - `/status [scope: current|all]` — colored Embed card (green/amber/red) with human-readable titles, no internal lane/runtime jargon, inline colored-square 10-block progress bar (`🟩`/`🟨`/`🟥`/`⬜`) with zero-wrap multi-line layout & local-timezone countdown (zero buttons; hides `fast: N/A` for AGY/desktop).
  - `/model` — zero-parameter slash command (`options: []`) that opens a colored Embed card immediately with flat 2-row controls for headless lanes (`Row 1`: `StringSelect` dynamic base models with pool badges & active default; `Row 2`: `Low`/`Medium`/`High`/`XHigh` or Codex `Fast` + Reset Default), updating in place via `type=7`. Desktop lanes stay read-only with zero controls.
  - `/quota` — colored Embed card with zero-wrap multi-line colored-square bars (`🟩`/`🟨`/`🟥`/`⬜`) + single flat 5-button row (Overview | `AGY` | `Codex` | `Grok` | Refresh, active view highlighted blue). Shared 60s TTL cache (`type=5` deferred ephemeral + webhook `PATCH` on miss; Refresh forces refresh). AGY `usage`/`models` reuse `build_sandboxed_command` + internal `TMPDIR` (12s timeout). Codex collects live 0-Token quota via `codex app-server` (5s), falling back to latest `~/.codex/sessions/**/rollout-*.jsonl` and then external JSON caches. Grok collects live 0-Token quota over a native POSIX 120×40 PTY (`libc::openpty`, `quota.grok_executable` or `~/.grok/bin/grok`, 8s timeout with full process-group and session-dir cleanup), falling back to unexpired local JSON caches. Any snapshot with `reset_time < now` or `observed_at` older than 24h is marked stale and omitted from `/model` badges.
  - `/stop` — interrupts active headless turn (including cross-lane) or triggers owner brake (`CollabLedger::trigger_owner_brake`) on collaboration channels; honest notice on `desktop_pull`.
- **Guardrail 2.0 cross-solo refresh**:
  - Verified owner messages in any `PrivateSolo` 1:1 channel call `CollabLedger::refresh_auto_turns_from_solo_owner()`, resetting `auto_turns_since_owner = 0` on non-braked collaboration surfaces without clearing `🟥` brakes, resetting per-chain `hop` counts (`max_hops = 10`), or unfreezing escalated chains.
- **Optional config fields**:
  - `locale` — `"auto"` (default), `"en"`, or `"zh-CN"`. Invalid tags fail closed (`config_locale_invalid`). Interactive commands follow `fixed config > interaction.locale > guild_locale > en`; background output follows `fixed config > BATONBIRD_LOCALE/LC_ALL/LANG > en`.
  - `guild_owner` — optional Discord server owner ID (defaults to `owner` when omitted). Use only in shared servers where the guild creator differs from this host's `owner`. It anchors only the `server.owner_id` check; all inbound auth, slash commands, button approvals, and `Steer` remain strictly bound to `owner`, and channel `permission_overwrites` must still list only `@everyone` (deny `VIEW`), `owner`, and `bot` (do **not** add `guild_owner` to overwrites when `guild_owner != owner`).
  - `trusted_admin_bots` — optional list of explicitly pinned managed-bot administrator IDs (default `[]`, hard cap `2`; zero relaxation by default). Only Discord managed bot roles (`managed: true`, non-`@everyone`, exact `tags.bot_id` match, no non-bot managed tag keys, unique per bot) are pinned—never generic custom role IDs, because Discord's guild role list hides role membership. Any unpinned `ADMIN` role anywhere in the guild still fails closed immediately with structured `scope_denied` diagnostics (both in serve JSON logs and `--check` stderr); channel `permission_overwrites` still forbid `allow & ADMIN` and extra `VIEW` grants, and `@everyone deny VIEW` remains mandatory. External bot IDs outside local `bots` are allowed so secondary hosts in a shared guild can explicitly opt in to the same coordinator bot ID. Safe multi-host enable order: (1) upgrade both daemons via `batonbird drain`, (2) configure `trusted_admin_bots` on every host sharing the guild and reload, (3) enable `Administrator` on the coordinator bot in Discord and run `batonbird --check` on each host. Audit output includes `trusted_admin_bot_count` and `trusted_admin_bots` in `--offline-check`, `--check`, `status --json`, and sanitized `/v1/federation/health`.
  - `notify_replied_user` — optional boolean (default `true`). Controls the 3-tier zero-noise Discord notification matrix (`v0.7.0` / `v0.10.14`):
    - **L1 (Push + Red Badge, `flags: 0` on segment 0)**: direct human replies (`allowed_mentions.replied_user: true`, forced `false` for bot senders, `idx > 0`, and `flags: 4096`), `batonbird ask` cards, `PeerIntent::Escalate` to headless/clone targets, `send`/`reply --mention <owner|uid[,uid...]>` (repeatable or comma-separated, deduplicated in order, capped at `10`, strictly authorized per route surface; appends `-# <@missing...>` on segment 0 only for UIDs not already inline in segment 0; supports `--channel shared` when the actor has exactly one `shared_locked` route), owner-initiated failures (including `clone spawn` initial-brief failure fallback), and escalation cards.
    - **L2 (Silent Red Badge, `flags: 4096` + bottom `-# <@missing...>`)**: `send --badge-only [--mention <owner|uid[,uid...]>]` and `reply --badge-only [--mention <owner|uid[,uid...]>]` (defaults to `owner` when `--mention` is omitted).
    - **L3 (Fully Silent, `flags: 4096` on all segments, zero human mention)**: `peer_bus` & federation `dispatch`/`followup`/`handback`/`notify` replies, `clone spawn` initial brief (on success), native lock / `clone archive` auto-handbacks, bot-initiated collab replies (`#home` + `#collab` bridge + `desktop_ipc` bot replies), bot-targeting `notify_collab_held_failure`, `send --mention-bot <uid>` (kept strictly separate from human `--mention`; bare `batonbird send` stays `flags: 0`), trace cards, Live Cockpit, desktop mirrors, continuations (`idx > 0`), and `--silent` (strips all human mentions).
  - **`members` (scoped zero-intent member lookup, `v0.21.0`)**: `batonbird members <actor> [--channel <id|alias>] [--include-bots] [--refresh] [--json]` resolves only the caller's authorized route/clone members (`shared_locked`: `allowed_senders` + `owner`; `private_solo`/clone: `owner` + `trusted_delegates`; `private_collab`: `owner` + `allowed_bots`) using targeted `GET /guilds/{guild}/members/{uid}` calls with a 300s in-memory cache (`--refresh` bypasses cache). Requires **zero** privileged `GUILD_MEMBERS` intent, returns minimal profile fields with string Snowflakes (`uid`, `mention`, `username`, `global_name`, `server_nick`, `display_name`, role flags, `in_guild`), caps lookups at `32` (`truncated: true` if exceeded), and rejects foreign channels fail-closed before issuing any Discord REST request.
    - **`peer send --silent` semantics**: controls only whether the sender channel omits its `-# 📤 Dispatched to …` subtext receipt; target-channel internal choreography defaults to L3 `4096` regardless of `--silent` (breaking silence only on non-reply `escalate`).
  - `bots[].display_name` — real display name used in reply quote headers (`format_quote_block_named`) and `/status`.
  - `bots[].slash_commands` — subset of `["status", "model", "quota", "stop"]` (defaults to all 4; `[]` clears all commands for a bot).
  - `bots[].slash_description_prefix` — optional prefix (`<= 16` chars, no control characters) prepended to each guild slash command's `description` and `description_localizations` (UTF-8 char-safely clipped to Discord's 100-char limit) to visually distinguish multiple bots in the same server.
  - `bots[].readonly_slash_viewers` — optional allowlist of Discord user IDs (default `[]`, fail-closed; excludes guild ID and configured bot IDs) permitted to invoke strictly read-only ephemeral diagnostic commands (`status`, `quota`, `jobs`) and their read-only view/pagination controls. All mutating commands (`stop`, `model`, `compact`, `cmd`), autocomplete, modals, and mutating controls remain strictly `owner`-only.
  - `quota` — optional `{ agy_executable, grok_executable, grok_cache_path, codex_cache_path, jobs_dir, grok_pty_probe, cache_ttl_secs }` (default TTL `60`, `grok_pty_probe` default `true`; set `grok_pty_probe: false` to disable PTY screen-scraping and use JSON cache fallback only; paths validated absolute with no `..`).
  - `jobs` external JSON contract — `/jobs` is read-only and accepts any directory configured via `quota.jobs_dir` or `BATONBIRD_JOBS_DIR` containing `jobs/*.json` (`{ owner, jobs: [{ id, owner, title, tier, cron, enabled }] }`) and optional `state/last-run.json` (`{ <job_id>: { timestamp, status, rc, log } }`).
  - `reaction_hooks` — optional array of generic 0-token owner-only emoji reaction hooks (`{ emoji, command: ["/abs/script", ...], ack_emoji, fail_emoji, timeout_sec }`, `timeout_sec` in `1..=120`, hot-reloadable via `batonbird reload`). On `MESSAGE_REACTION_ADD` from `owner`, BatonBird feeds both raw legacy fields (`event`, `emoji`, `content`, `jump_url`, `bot_actor`, `clone_id`, `trust_domain`, etc.) and deterministic 0-token rich fields (`extracted_title`, `extracted_text`, `embed_title`, `embed_description`, `attachment_names`, `referenced_title`, `referenced_text`) as JSON on `stdin` with `env_clear()`, posts `ack_emoji` on exit code `0`, posts optional `fail_emoji` on failure (never posting public channel messages), and logs failures to `stderr`. Example uses: Apple Reminders, Notion, Todoist, or custom webhooks.
  - `lifecycle_hooks` — optional array of generic 0-token Clone Thread lifecycle hooks (`{ event: "clone_archive" | "clone_revive", command: ["/abs/script", ...], timeout_sec }`, `timeout_sec` in `1..=60`, default `15`; duplicate `(event, command)` pairs and relative/`..`/control-char paths fail closed). Runs asynchronously on a background thread (never blocking Gateway heartbeats or IPC) after real archive/revive transitions (`trigger`: `"cli"`, `"button"`, `"thread_lock"`, or `"thread_unlock"`; `Close Thread` cold sleep never fires `clone_archive`). Pipes `{ event, trigger, clone_id, clone_name, owner_bot, thread_id, parent_channel, trust_domain, summary }` as JSON on `stdin` via the shared `env_clear()` runner. When exit code is `0`, stdout is parsed for JSON `{"note": "..."}` (or the first non-empty plain-text line), sanitized and UTF-8 clipped to `<= 80` chars, and appended in place (` · <note>`) to the archive card or unlock receipt (zero Discord calls when empty). `--offline-check` and `--check` report `lifecycle_hooks_count`.
  - `delivery.max_inline_chars` — optional inline delivery limit before packaging a full reply into a `.md`/`.diff`/`.txt` attachment (default `12000`, valid range `2000..=50000`). Individual oversized code fences are extracted to `snippet-N.ext` without truncating surrounding prose; full-reply overflow summaries include a paragraph-safe excerpt (up to `1500` chars), a 0-token Markdown heading TOC when `>= 2` sections exist, and a prominent attachment notice capped inside `1950` chars.
  - `peer_bus.clone_to_root_policy` & `peer_bus.allow_clone_to_roots` — optional Clone Thread ↔ non-owner Root Bot routing policy: `"owner_only"` (default), `"allowlist"` (non-empty list of non-restricted local `PrivateSolo` bot keys in `allow_clone_to_roots`), or `"same_domain"` (any same-domain non-restricted `PrivateSolo` root bot in 1 hop). Cross-owner clone-to-clone traffic still requires an explicit bilateral `clone link`, and `family_restricted` / `shared_room` domains remain permanently hard-locked.
  - Codex `app-server` resume & transient Discord scope resilience (`v0.10.5`) — `thread/resume` sends `"excludeTurns": true` and persistent JSON-RPC readers allow `4 MiB` lines with fast `rpc_line_overflow` failure signaling; read-only Discord scope GETs retry transient transport/5xx errors up to 3 times (`1x` / `3x` / `8x` backoff, never retrying `4xx` / `429`) and post a short notice on `SoloOwner` lanes if still unreachable.

## Zero-Interruption Drain & Graceful Reload (`v0.8.0`)

`batonbird drain [--timeout <secs>] [--cancel] [--json]` eliminates the race
window between checking `status --json` (`idle == true`) and running
`launchctl kickstart -k`:

1. **Stage** the new `batonbird-daemon` binary atomically (never overwrite
   `batonbird-shim`).
2. **Drain**: run `batonbird drain --timeout 180`. Intake pauses immediately
   (Gateway skips dispatching without advancing watermarks so Discord messages
   stay eligible for REST catchup; durable `desktop_pull` / `local_peer` queues
   persist new items to `pending` without waking waiters; headless `peer_bus`,
   `notify`, and inbound federation dispatches return `draining` / HTTP `503`),
   while already-running turns finish cleanly. Once `queued`, `in_flight_lanes`,
   `in_flight_clones`, and `desktop_in_flight` all reach `0`, draining stays
   latched and exits `0`. On timeout, draining auto-cancels and triggers REST
   catchup + pending desktop delivery so work resumes automatically.
3. **Restart**: immediately run `launchctl kickstart -k <label>`. Even if a raw
   `SIGTERM` arrives without calling `drain` first, `serve()` latches draining
   and waits up to a bounded `12s` grace window for active work before setting
   `HARD_STOP`.
4. **Rollback / abort**: run `batonbird drain --cancel` to resume intake and
   deliver pending messages immediately.

## Unified Trace Card Lifecycle (`v0.8.1`)

- **Semantic headers & initial phases**: Dispatched/notified turns (`peer_bus`,
  `local_notify`, `federation`) deterministically extract a single-line redacted
  subject (clipped to ~36 display columns) onto the card header note; passive
  `SYSTEM_MESSAGE` turns classify structural trigger types only (never copying
  message body text). Empty initial cards show phase-aware status hints instead
  of generic "Preparing…".
- **Safe hot-restart adoption**: `active-traces.json` persists the redacted
  `header_note`; startup tail scanning restores current-turn `focus`, plan
  steps, and rolling last 3 tool calls while skipping blank placeholder PATCH
  updates until new activity arrives. Failure, stale-wait, and restart-interrupt
  notices always preserve task context.
- **Transient delete-on-silent-success**: Turns that post a visible reply in
  the trace channel collapse to a 1-line gray footer; silent successful turns
  (`NO_REPLY` / `SILENT`, passive background callbacks finishing without
  posting, or unreplied desktop wakeups) delete their transient progress card
  (falling back to a collapsed 1-line summary if `DELETE` fails).

## Desktop Native Turn Mirroring (`v0.8.2` / `v0.8.7` / `v0.9.0` / `v0.9.1`)

- **Opt-in & fail-closed**: Set `"mirror_desktop_turns": true` (and optional
  `"mirror_scope": "all" | "user_only"`, default `"all"` since `v0.9.0`) on a
  `private_solo` `desktop_pull` route (`mirror_desktop_turns` itself defaults to
  `false`), or run `batonbird clone mirror <clone_id> on [--scope <all|user_only>]`
  (or pass `--mirror-desktop [--mirror-scope <all|user_only>]` to `clone adopt`)
  for an active `desktop_actor` Clone Thread. Configuration validation
  permanently rejects `mirror_desktop_turns: true` on `shared_locked`,
  `family_restricted`, `shared_room`, and `private_collab` surfaces.
- **0-token, async-aware, anti-loop**: Unwraps desktop XML envelopes
  (`<USER_REQUEST>`, `<ADDITIONAL_METADATA>`, `<USER_SETTINGS_CHANGE>`) before
  slash-command and bus-envelope filtering, and extracts embedded
  `sender=<id>` / `content=` from Antigravity `[Message]` `SYSTEM_MESSAGE`
  envelopes. In `"all"` mode (default), mirrors native desktop `USER_INPUT`
  turns, attributed async completions, and substantive collaboration,
  subagent, background-task, and scheduled wakeups L3 silent with semantic
  1-line gray subtext headers (filtering listener churn, pure listener-resume
  acks, and `SystemWakeup` replies whose first or last non-empty line carries
  an explicit `[SILENT]` or `[NO_MIRROR]` directive — human `USER_INPUT`
  replies are never suppressed by those tokens). `"user_only"` keeps mirroring
  focused on human `USER_INPUT` turns plus attributed async completions within
  a 30m TTL and 3-reply cap. Looks up sibling `transcript_full.jsonl` by
  `step_index` when `"content"` is truncated, suppresses assistant reply
  mirroring whenever the turn sent via `batonbird reply`/`send` or bumped
  `channel_reply_gen`, starts at EOF (`backfill = 0`) with `0600` persisted
  cursors (`mirror-cursors.json`), scrubs multi-line secrets and local paths,
  and delivers strictly L3 silent (`flags: 4096`, `replied_user: false`).
- **Zero-restart dynamic desktop clones**: Passing `--conversation <uuid>`
  and/or `--transcript <path>` with `clone adopt --desktop-actor <actor>`
  registers the durable queue in `DesktopHub` immediately without editing
  `daemon.json` or restarting the daemon, and persists across restarts.
- **Deterministic Antigravity `Stop` hook guard (`v0.10.15`)**: Wire
  `batonbird hook agy-stop-guard` into `~/.gemini/config/hooks.json` so
  Antigravity blocks accidental turn exits whenever a managed `desktop_pull`
  conversation lacks an active `batonbird wait` consumer or still owes a reply
  to a claimed owner Discord message:

  ```json
  {
    "batonbird-stop-guard": {
      "enabled": true,
      "Stop": [
        {
          "type": "command",
          "command": "batonbird hook agy-stop-guard",
          "timeout": 2
        }
      ]
    }
  }
  ```

  Always exits `0` and fails open (`{}`) on malformed payloads, non-`NO_TOOL_CALL`
  stops, `continuationActive: true` (or `executionNum > 0` when absent, preventing
  retry loops), unmanaged conversations, draining daemons, or unreachable
  sockets (`800ms` IPC timeout). Unreplied-turn checks expire after 15 minutes,
  notify at most once per turn, and stay suppressed without consuming while the
  current turn (trailing 64 KiB of `transcriptPath`) shows pending async work
  (subagent, timer, peer send, or non-`wait` background command).
- **Antigravity App Sidecar push bridge (`v0.11.0`, optional)**: Replace
  per-conversation `batonbird wait` loops with one host-level Antigravity
  Sidecar that pushes queued messages via official `agentapi send-message`
  (never `--as-user`, so `transcript.jsonl` stays `SYSTEM_MESSAGE`) and
  reports authoritative `ConversationService/GetConversation` `runState` back
  to the daemon every 5 seconds:
  - Set `"delivery": "push"` (default `"pull"`) on any `desktop_pull` route or
    enabled `local_peers` entry in `daemon.json` (`local_peers[].conversation`
    is optional when `transcript_path` contains `.../brain/<uuid>/...`, which
    is extracted automatically), pass `--desktop-delivery push` to `clone adopt`,
    or switch an active desktop clone live with
    `batonbird clone delivery <clone_id> push` (clones bound to a `local_peer`
    inherit its resolved conversation UUID).
  - Install and enable the Sidecar:
    `batonbird sidecar install --enable` (writes
    `~/.gemini/config/sidecars/batonbird-bridge/sidecar.json` with
    `restart_policy: "always"` and sets `sidecars.batonbird-bridge.enabled: true`
    in `~/.gemini/config/config.json` preserving mode `0600`).
  - Inspect health: `batonbird sidecar status [--json]` (also included under
    `"sidecar"` in `batonbird status --json`, with `desktop_push_routes` and
    `desktop_push_local_peers` in `--offline-check` / `--check`). Inspect live
    conversation state and metadata with `batonbird sidecar metadata <target>
    [--json]`. Archiving or locking a dynamic `desktop_push` clone removes its
    actor from `sidecar.push_actors` immediately (without disturbing any active
    `push` route or `local_peer`), and reviving/unlocking restores it.
  - **Bidirectional Sidecar command channel & desktop lifecycle (`v0.12.0`)**:
    `SidecarPoll` also carries correlated `SidecarCommandJob` requests
    (`GetConversation`, `CreateConversation`, `UpdateConversation`,
    `GetConversationMetadata`) executed off the poll loop and returned via
    `SidecarCommandResult` (loopback-only LS HTTP, zero CSRF logging, non-empty
    `prompt` enforced fail-closed on every `CreateConversation` so follow-up
    `agentapi send-message` wakeups without `--as-user` start reliably).
    - Spawn a desktop clone directly:
      `batonbird clone spawn --owner <bot> --name "<title>" --desktop [--project-id <id>] [--model <m>] [--mirror-desktop] [--mirror-scope <all|user_only>] --brief -`
      (inherits `projectId`/`environmentId` from the owner's desktop
      conversation when omitted, suppresses the bootstrap prompt in
      `desktop_mirror`, and asynchronously mirrors `rename`, `archive`/lock, and
      `revive`/unlock to `UpdateConversation` annotations).
    - Lossless desktop session rotation (no restart, never mutates
      `daemon.json`):
      `batonbird session rotate <route|clone|local_peer> [--model <m>] [--title <t>] [--handoff <text|->] [--archive-old] [--json]`
      (guards against authoritative `RUN_STATE_RUNNING`, preserves the old
      conversation read-only, persists the new conversation UUID and transcript
      path in `runtime-overrides.json` / `clones.json`, survives `/model reset`,
      and hot-rebinds passive observers, mirror cursors, `watch_targets`,
      `/status`, `/model`, and `DesktopGuard`).
    - Fast-upgrade SOP: snapshot `in_flight_lanes`/`in_flight_clones` (avoid
      irreversible live writes), run a short `drain` (`5–10s`) and controlled
      restart, verify Antigravity desktop conversations remained uninterrupted,
      and send an idempotent resume prompt to any paused headless clone.
      Paused turns render calm resume-ready notices (`restart_orphan_notice`).
  - **Restart-free reload & ephemeral delivery kill switch (`v0.11.2`)**: After
    editing declarative `daemon.json`, run `batonbird reload [--json]` to
    validate fail-closed and atomically apply hot-safe fields
    (`routes.delivery`, `local_peers`, `lifecycle_hooks`, `reaction_hooks`,
    `peer_bus`, `quota.jobs_dir`) with zero turn interruption; structural changes return in
    `restart_required` without pretending to apply. The daemon never writes
    back to `daemon.json`. For instant emergency rollback to `pull`, run
    `batonbird delivery set <actor|all> <pull|push> [--json]` (pure in-memory
    override, cleared on restart or next `reload`).
  - **Zero-freeze drain & startup grace (`v0.11.2`)**: `status --json` and
    `drain --json` include `in_flight_details` (`id`, `kind`, `name`,
    `owner_bot`, `engine`, `elapsed_secs`, `current_step`). Use
    `batonbird drain --wait-idle <secs> [--timeout <secs>] [--json]` to keep
    idle bots accepting traffic until all active turns finish, then latch
    `draining: true` atomically in `0ms`. During the first 10 seconds after
    startup (`uptime_secs < 10`), `DesktopGuard` sets `requires_waiter: false`
    (`"startup_grace": true`) so reconnecting `batonbird wait` clients do not
    trigger false prompts while `unreplied_human_turn` stays strictly enforced.
  - Security & anti-echo: enforces loopback-only `ANTIGRAVITY_LS_ADDRESS`
    (`localhost`, `127.0.0.1`, `[::1]`), never logs `ANTIGRAVITY_CSRF_TOKEN`,
    marks human Discord pushes with `[BATONBIRD_DISCORD_INBOUND | ...]` so
    `desktop_mirror` never echoes them, and keeps `agy-stop-guard` active for
    unreplied human turns while setting `requires_waiter: false` when Sidecar
    push is healthy. On daemon upgrades, the Sidecar exits cleanly on version
    mismatch so Antigravity App restarts it on the new binary automatically.
- **Persistent runtime overrides (`<state_dir>/runtime-overrides.json`, `0600`)**:
  - Headless switches never mutate `daemon.json`. Shared-conversation sibling lanes (e.g. `solo` + `collab`) update together atomically.
  - AGY allowlist covers Gemini (orchestrators + direct models, `--effort`) and Claude 5.5 (`claude-opus-5-5-*`, `claude-sonnet-5-5-*`), always enforcing `useG1Credits: false` (`fast` is honestly reported as `N/A` and ignored).
  - Codex reserves `model`/`effort`/`fast` while permanently blocking `fast: true` on `shared_locked` / restricted domains.
  - Grok allowlist helper (`is_allowed_grok_model`) strictly restricts IDs to `grok-*`.
  - `desktop_pull` lanes stay strictly read-only for `/model` and `/stop`.

## Live Cockpit (`v0.10.0`, optional)

Add a dedicated `PrivateSolo` channel (owner + bot only, never shared with chat
routes) to `daemon.json`:

```json
"cockpit": {
  "enabled": true,
  "bot": "coordinator",
  "channel": 123456789012345678,
  "include_federation": true,
  "debounce_secs": 5,
  "refresh_interval_secs": 60
}
```

- **Fail-closed privacy gate**: compilation rejects restricted/shared route
  channels (`cockpit_channel_forbidden`) and existing route channels
  (`cockpit_channel_conflict`); `--check` and every runtime `POST`/`PATCH`
  verify exact `PrivateSolo` channel permissions (`cockpit_scope`).
- **Self-healing & zero noise**: persists `message_id` in
  `<state_dir>/cockpit.json` (`0600`), recreates automatically on `404`
  (never duplicates on transient errors), edits in place with `0` unread dots,
  and emits `0` `PATCH`es when idle and unchanged.
- **Hierarchical main → clone tree**: groups running work by `owner_bot` with `├`/`└` child indentation for both headless and desktop-proxy Clone Threads (`<t:{epoch}:R>` native timers and `<#channel_id>` / `<#thread_id>` jump links). Standby main channels show how many subordinate clones are busy, pending owner approvals and faults carry `owner › clone` breadcrumbs, and idle clones aggregate per owner inside the collapsed drawer to stay well below Discord's `40`-component / `4000`-char ceiling.
- **Unread Completions inbox & Smart Auto-Read (`v0.10.3` / `v0.10.7` / `v0.11.3` / `v0.13.4`)**: persists up to `12` unread completions (`24h` TTL, 1 per channel/thread) and `last_change_epoch` atomically in `<state_dir>/cockpit.json` (`0600`). Owner replies, resolved `batonbird ask` prompts, and owner checkmark reactions (`✅`, `☑️`/`☑`, `✔️`/`✔`; strictly excluding `👍`/`👌`) auto-clear matching channels at 0 tokens without waking any AI or interfering with `reaction_hooks`. Operators can also dismiss entries via `batonbird cockpit seen <channel_id|actor_key|clone_id|--all> [--json]`. The card keeps `0` buttons when idle and shows an owner-only `✓ Mark all read` (`bb:cockpit_clear_recent`) button only when unread completions exist (`bb:cockpit_refresh` remains handled for legacy cards). Business content is hashed before rendering the `Updated <t:{epoch}:R>` footer to guarantee `0 PATCH`es while unchanged.
- **Idle clone directory & strict local/remote layering (`v0.10.7`)**: when at least one main assistant owns idle clones, the `Idle` collapsible appends a 1-row owner-only String Select (`bb:cockpit_browse_clones`, max `25` options) that replies ephemerally (`flags: 64`, `<= 1950` chars) with clickable `<#thread_id>` links sorted by most recent activity. The top `Running` KPI and `Running Now` section display local work only; the bottom `Federation` collapsible stays collapsed by default and shows a compact 2-line per-node summary (version, online ratio, listener/health alerts, and non-zero counts) without printing internal `active_actors` lists. Main-channel lines omit redundant owner-name prefixes before `<#channel_id>` for compact 390px mobile rendering, and collapsible subtitles omit static `tap to expand` hints.
- **Persistent `batonbird ask` store (`v0.10.1`)**: stores unexpired prompts and anti-replay resolutions atomically in `<state_dir>/asks.json` (`0600`) using `expires_epoch`, pruning expired items and failing closed on corrupt JSON across restarts.
- **Sanitized federation metrics**: `/v1/federation/health` carries only
  `active_routes`, `active_clones`, `active_count`, `pending_ask_count`,
  `api_retry_waiters`, and capped `active_actors` IDs (no remote message
  content, titles, or `<#channel_id>` links).
- **Unread dot vs red badge hygiene**: Discord's `SUPPRESS_NOTIFICATIONS`
  (`4096`) flag still shows unread dots. Mute noisy background/mirror channels
  individually (**Mute Channel**, never **Mute Server**) to hide L3 unread dots
  while keeping 100% of L1 (`replied_user: true`) and L2 (`<@owner>`) numbered
  red badges.

## Persistent One-Shot Delayed Wake (`v0.12.1`)

Use `batonbird wake` instead of holding headless `agy acp --stdio` turns open on
native `schedule` timers (which delay `end_turn` and trip `idle_timeout`, now
reported as `idle_timeout_schedule` with `"last_tool": "schedule"`):

```bash
batonbird wake add --from <src> [--to <dst>] (--at <RFC3339> | --in <secs>) \
  [--intent dispatch|notify] [--title "<label>"] (--stdin | --body "<text|->") \
  [--socket <path>] [--json]
batonbird wake list [--actor <actor>] [--all] [--socket <path>] [--json]
batonbird wake cancel <id> [--socket <path>] [--json]
```

- **At-most-once persistence**: `<state_dir>/wakes.json` (`0600`, atomic write)
  is scanned every `5s`. Due wakes persist `fired_at` before worker dispatch so
  restarts never double-fire.
- **Dual-path authorization**: omitting `--to` (or setting `--to` equal to
  `--from`) executes an authorized self-wake on active non-restricted root bots,
  enabled `local_peers`, or active Clone Threads (`BackgroundSilent {
  alert_owner_on_failure: true }` for headless clones). Cross-actor wakes
  revalidate `authorize_peer_bus_edge` at both creation and fire time and send
  silently (`flags: 4096`).
- **Guardrails**: strictly one-shot (no cron), global pending cap `64`,
  per-`from` cap `8`, delay `30s..=30d` (explicit timezone offset required for
  `--at`), body `<= 4 KiB`, title `<= 80` chars (no control chars), local-only
  (rejects `node:actor`), offline catch-up within `24h` (`expired_missed` after
  `24h`), and automatic cancellation on `clone archive` / native Thread Lock
  (never auto-reviving archived clones).
- **Visibility**: pending wakes appear conditionally at the bottom of `/jobs`
  `Overview` only when non-empty (Live Cockpit stays uncluttered).

## Trusted Delegates (`v0.19.0`)

Keep `PrivateSolo` routes fully intact (mention-free primary owner chat, Clone
Threads, federation, and desktop `auto` replies) while letting up to `4`
verified human co-operators step in explicitly via `@Bot`:

```json
"trusted_delegates": [
  {
    "user": 123456789012345678,
    "label": "CoOperator",
    "all_private_solo": true,
    "allow_clone_threads": true,
    "allow_readonly_slash": true,
    "allow_ops_slash": false
  }
]
```

- **Scope**: specify either `"all_private_solo": true` or a non-empty `"lanes"`
  list targeting non-restricted `PrivateSolo` routes (mutually exclusive;
  changes are marked `restart_required` on `batonbird reload`).
- **Trigger & identity**: the primary `owner` remains mention-free; delegates
  must explicitly mention `@Bot` (default Replies with Ping ON trigger; Ping-OFF
  replies referencing the bot stay quiet). Headless and desktop turns prepend a
  structured delegate speaker header, and `desktop_reply_mode: "auto"` replies
  target and mention the delegate rather than the owner.
- **Boundaries**: `allow_clone_threads` (default `true`) covers active
  non-restricted clones under authorized routes; `allow_readonly_slash`
  (default `true`) grants `/status`, `/quota`, and `/jobs`; `allow_ops_slash`
  (default `false`) opts in `/stop`, `/compact`, `/model`, `/cmd`, and matching
  controls strictly on delegated routes/clones. Delegates never `Steer` an
  active turn, never invoke `LaneRotate` session rotation, never resolve
  `batonbird ask` approvals, never trigger `reaction_hooks`,
  lifecycle/destructive buttons, collab brakes/turn resets, or Live Cockpit Smart
  Auto-Read (`ClearStaleOnly` on replies).
- **Auditing & revocation**: `--offline-check`, `--check` (verifying each
  delegate is a non-bot guild member), `batonbird status --json`, and
  `/v1/federation/health` surface `trusted_delegate_count` and
  `trusted_delegates`. Structured JSONL audit events (`delegate_turn_started`,
  `delegate_slash_authorized`, and `delegate_component_authorized`) record both
  `acting_user` and `resource_owner` (plus optional `delegate_label`). For
  non-`guild_owner` delegates, `AudiencePolicy` permits only declared delegate
  member overwrites on the corresponding `PrivateSolo` channels (still
  forbidding `ADMIN` overwrites and undeclared humans). Removing a delegate
  requires a restart (`restart_required`) and causes `AudiencePolicy` to fail
  closed if stale Discord channel overwrites remain, enforcing synchronized
  config and ACL revocation.

## Inbound Media Preprocessing (`v0.20.0`)

Optional, zero-new-crate voice transcription (`media.audio`, disabled by
default) plus always-on zero-token image metadata (`WxH` + `[heavy_image]`
annotation inside `[User Attachments]`).

```json
"media": {
  "concurrency": 2,
  "audio": {
    "enabled": true,
    "echo_transcript": "trace",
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
        "language_codes": ["zh-CN", "en-US"],
        "custom_vocabulary": ["BatonBird", "AGY", "Codex"]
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

- **Zero vendor lock-in & secrets**: `providers` run in order as a fallback
  chain. Plaintext `api_key` fields are rejected by `deny_unknown_fields`; use
  `api_key_secret` (macOS Keychain / Windows Credential Manager) or
  `api_key_env`. `cli` invokes binaries directly without a shell and only
  expands `{{attachment_path}}`, `{{mime_type}}`, `{{language}}`, and
  `{{max_chars}}`.
- **Validation & hot reload**: `batonbird reload` hot-reloads `media` without
  restarting. `--offline-check` enforces Gemini's official incompatibility
  between `custom_vocabulary`/`smart` and `diarization`/`word_timestamps`, and
  `--check` verifies configured credentials exist without printing them.
- **UX, fail-open & multi-node compatibility**: Downloads and STT execute only
  after Owner/Delegate authorization and authoritative REST readback, locally on
  the owning Home Node (never proxied over Reverse-WSS). `echo_transcript`
  defaults to `"reply_subtext"` (aliases `"reply"`, `"smart"`), posting an L3
  silent `flags: 4096` reply anchored under the voice message across new turns,
  queued turns, clones, and mid-turn `Steer` (`<= 500` chars 100% inline with
  zero buttons; `> 500` chars collapsed to `400` chars with an interactive
  Expand/Collapse button backed by a channel-isolated 24h `TranscriptEchoStore`,
  opening ephemeral `stt` pagination above `1750` chars / `1950` UTF-16 units).
  `"trace"` (Live Trace preview) and `"off"` remain supported. Delegate speaker
  headers always stay above `[VOICE_TRANSCRIPT]`. Provider timeouts/failures
  emit sanitized `media_preprocess_failed` events and fall back cleanly to the
  raw `.ogg` path so messages are never dropped.
- **Zero-token image metadata**: Pure-Rust header parsing reads at most `64 KiB`
  from PNG, JPEG, WebP, and GIF attachments to report pixel dimensions and flag
  `[heavy_image]` (`>= 3` images in one turn, `> 2000px`, `> 1 MiB`, or
  `.heic`/`.heif`) while preserving original local image paths.

## Trace Card Fixes, Link Rendering & Headless-Only Drain (`v0.20.3`)

- **Passive progress-card lifecycle**: `[NO_MIRROR]` / `[SILENT]`
  `PLANNER_RESPONSE` completions settle passive trace cards immediately;
  concrete running background tasks take precedence over anonymous
  `send_message` markers in waiting/stale labels; completed synchronous
  `GENERIC` records emit `LiveEvent::StepDone` (`✓` / `✕`) instead of staying
  at `▸`.
- **Auto-reply link rendering & URL bounds**: `format_file_link` handles
  `file://~/`, `file:///~/`, and `file://./` alongside `file:///`,
  `conversation://` / `sidecar://` links downgrade cleanly to their label or
  short ID, `scan_url_end` stops at unmatched `)` and CJK/full-width
  punctuation while preserving balanced URL parentheses, and
  `strip_accidental_silent_directives` also strips bold-wrapped accidental tags
  without disturbing bulleted or inline-code mentions.
- **Headless-only drain**: `batonbird drain --wait-idle <secs> --headless-only`
  drains queued and daemon-hosted headless lanes/clones without blocking on
  external Antigravity desktop turns (which survive daemon restarts), while
  still reporting `desktop_in_flight` in JSON output.

## Descendant-Tree Liveness & Failure Diagnostics (`v0.20.2`)

- **Cross-platform child-tree liveness**: `sample_process_tree` tracks full
  descendant trees across `setsid()` / `setpgid()` boundaries (macOS `libproc`
  PPID BFS + PGID union, Linux `/proc` stat BFS + PGID union, capped at `256`
  processes) and nested Windows Job Object accounting
  (`JobObjectBasicAccountingInformation` minus leader `GetProcessTimes`).
  `LivenessTracker` uses per-PID positive CPU deltas so short-lived child
  exits never hide real build/test progress, while `child_only_cpu: true`
  still ignores engine housekeeping heartbeats and `force_kill_tree` reaps
  escaped descendant groups/PIDs on timeout.
- **Visible failure diagnostics**: `idle_timeout` V2 cards distinguish stalled
  runs (`no output/activity` / `无输出/无活性`), surface `renewed N×` and
  `Stalled at:` / `最后挂起：` inline above the default-collapsed diagnostic
  drawer, and mention possible interactive input prompts in standalone notices.
- **Desktop orchestrator effort label**: `DesktopPull` `/status` and `/model`
  labels apply `default_planner_for_agy_model` when no explicit effort was
  observed, matching headless AGY (`Orchestrator (Neon) · high`).

## Desktop `/model` & Headless Restart Recovery (`v0.20.1`)

- **Desktop target model switching**: `/model` supports validated Antigravity
  desktop model selection (`is_valid_desktop_model`) on `desktop_pull` lanes and
  desktop-proxy clones, persisting overrides in `runtime-overrides.json` with
  Sidecar uses bidirectional timestamped last-writer-wins (LWW) resolution:
  if a runtime override exists, a valid non-tiered transcript observation wins
  only when its newest `USER_INPUT.created_at` epoch is strictly newer than the
  override's `updated_epoch` (ignoring `SYSTEM_MESSAGE`/`PLANNER_RESPONSE`
  timestamps); otherwise valid non-tiered transcript observations supersede
  static `config.desktop_model` so UI model switches stick, while static
  `config` rescues fresh or `-tiered-` drifted sessions. Cross-engine
  switching remains disabled for desktop lanes. `/status` displays dual target
  vs last-run transcript labels only when an active override or config target
  diverges from the latest run (clearing stale `"overridden"` badges once a
  newer desktop `USER_INPUT` wins) and incorporates Sidecar's authoritative
  `RUN_STATE_RUNNING` / `RUN_STATE_CANCELLING` state.
- **Headless restart auto-recovery**: Interrupted headless `PrivateSolo`
  owner/delegate turns and headless clone turns persist a `0600`
  `restart-pending.json` record (with exact `msg_type`). On startup catchup,
  turns interrupted within 10 minutes are automatically replayed at most once
  with an anti-duplicate `[SYSTEM_RECOVERY]` guardrail prefix (without re-posting
  voice transcript echoes). A second interruption pauses with an owner-only
  `▶️ Resume` button (`bb:resume:<lane_or_clone_key>:<msg_id>`).

## Resilient Inbound Readback & Desktop Auto-Retry (`v0.20.4`)

- **Resilient authoritative readback**: Lane turns, `PrivateSolo` mid-turn
  `Steer`, and clone / desktop-proxy clone verification use
  `DiscordPreview::fetch_message_resilient` (`scope_agent` 5s timeout, up to 3
  retries on transport/timeout/5xx/malformed-200 and 1 retry on short 429;
  never retrying `4xx` denials or writes). Exhausted `Transient` /
  `RateLimited` failures emit `authoritative_readback_failed` and post a
  visible transient-hiccup notice to the owner instead of dropping messages
  silently. Optional quote lookups stay non-blocking via `incoming()`.
- **Desktop `PLANNER_RESPONSE ERROR` auto-retry preservation**: Only
  `CANCELED` / `CANCELLED` settles immediately; `ERROR` / `FAILED` records
  `last_turn_error` and restarts the 8s continuous `RUN_STATE_IDLE` backstop so
  Antigravity auto-retries deliver their subsequent `DONE` response both live
  and during startup recovery.
- **15m stale-collapse `RUN_STATE_RUNNING` observability**: Both
  `DesktopTraceSession` and `PassiveObserverState` propagate Sidecar
  `RUN_STATE_RUNNING` / `RUN_STATE_CANCELLING` so zero-step active 15m stale
  cards explain that the desktop model is still generating. `desktop_pull/trace.rs`
  also matches `trace_observer.rs` wait-target priority (concrete running
  background task labels ahead of anonymous `send_message` markers).

## Hermetic Sidecar Pinning & Multi-Node Idle Overview (`v0.20.5`)

- **Hermetic `sidecar install` pinning**: When `BATONBIRD_HOME` (absolute
  path), `BATONBIRD_DESKTOP_SOCKET`, or explicit `--socket` is supplied to
  `batonbird sidecar install`, the generated `sidecar.json` pins both
  `args: ["sidecar", "run", "--socket", "<path>"]` and `env.BATONBIRD_HOME`
  (when `BATONBIRD_HOME` is set), isolating the child process from stale parent
  environment variables in a long-running Antigravity client. Default
  single-home installs remain minimal (`args: ["sidecar", "run"]`, no `env`).
- **Delivery-aware desktop offline watchdog copy**: Local watchdog offline
  alerts check `desktop_delivery` — `push` routes point operators to the
  Antigravity client and `batonbird sidecar status`, while `pull` routes keep
  the `batonbird wait <actor> --replace` hint.
- **Multi-node `same_owner` Cockpit Idle Overview**: The Live Cockpit Idle
  drawer groups local and `same_owner` remote idle main channels and clone
  threads using the existing in-memory `TopologyRegistry` (zero new wire RPCs).
  Remote idle clone directories are browsable via `<node_id>:<actor>` in
  `bb:cockpit_browse_clones`, while `cross_owner_peer` nodes remain strictly
  confined to the Federation summary drawer.

## Quota Controls, Multi-Node `/jobs` & Disk Observability (`v0.22.0`)

- **Ghost-pool elimination & `quota.disabled_pools`**: Unlogged-in stray CLI
  binaries (for example an unused `codex` executable with no auth file or
  configured Codex route) are skipped without launching `codex app-server`.
  Configure hot-reloadable `"quota": { "disabled_pools": ["codex"] }` (allowed
  values: `"agy"`, `"codex"`, `"grok"`) to hide and skip probes for specific
  pools immediately (`batonbird reload`). Cross-node `/quota` refreshes pass
  `"force": true` on `PATH_CONTROL_QUOTA`.
- **Multi-node `/jobs` dashboard**: Supports `same_owner` node switcher (`All`
  or individual node; `cross_owner_peer` stays isolated), 5 views (`Overview`,
  `Cadence`, `Recent`, `Tier`, `Issues`) with a header `🔄 Refresh`
  accessory, sub-filters (Cadence: `Frequent` / `Daily` / `Weekly` /
  `Monthly/Long`; Recent: `Today` / `3d` / `7d` / `Older/New`; adaptive Tier in
  `v0.23.2`: `All` / `T0 (N)` / `T1 (N)` / `T2 (N)`, plus `Other (N)` when
  present or selected), 3-color tier
  dots (`🟢 T0` / `🔵 T1` / `🟣 T2`), sanitized generic short `engine` tags
  from job JSON (zero hardcoded vendor names), sanitized remote entries (no
  `last_log`), and one-click local/remote issue dispatch
  (`PATH_CONTROL_JOBS_DISPATCH`). Remote `/status` cards omit the local-only
  `Spawn Clone` button.
- **Disk observability**: `status --json` and `/v1/federation/health` expose
  read-only `disk_free_bytes` using native `statvfs` (Unix) and
  `GetDiskFreeSpaceExW` (Windows), walking up to the nearest existing ancestor
  directory.

## Canonical IR v1 & Headless Clone Teleport (`v0.23.0`)

- **Canonical IR v1 (`src/daemon/ir.rs`)**: Extracts normalized conversation
  history, decisions, open tasks, and redacted tool call summaries on demand
  from `AGY`, `Codex`, and `Grok Build` transcripts strictly into
  `<state_dir>/ir/<safe_actor_id>/` (`0700`/`0600`, zero workspace files, zero
  runtime tax). Multi-hop switches strip prior handoff/teleport envelopes and
  deduplicate events chronologically. Queryable at 0 tokens via:
  ```sh
  batonbird ir search <target> --query "<kw>" [--kind <kind>] [--limit <n>] [--json]
  batonbird ir show <target> [--last <n>] [--from-seq <n>] [--to-seq <n>] [--include-tools] [--json]
  batonbird ir inspect <target> [--refresh] [--json]
  ```
- **Explicit fidelity disclosure (`clone switch`)**: Cross-engine switches
  persist Canonical IR and return `fidelity` (`L1`/`L2`/`L3`),
  `fidelity_badge`, `fidelity_notice`, `ir_events`, and
  `ir_stripped_envelopes`, flagging `pending_ir_hydration` for the next turn.
- **5-stage headless Clone Thread Teleport (`src/daemon/teleport/`)**:
  - `batonbird teleport plan|run|verify|cutover|rollback|commit|export|import|status`
  - Uses `.bbtp` (`BBTP\x00\x01`, `gzip` + `AES-256-GCM`, `100 MiB` cap,
    AAD header bound to `bundle_id` and `kdf_mode`, `HKDF-SHA256` online /
    `PBKDF2-HMAC-SHA256` `600_000` iters offline). Offline passphrases are read
    from env on the CLI side (`BATONBIRD_TELEPORT_PASSPHRASE` or
    `--passphrase-env`) and passed strictly over the local IPC socket.
  - Enforces `.batonbird/teleport.json` Zero-Secret Manifests (plus optional
    `scripts[]` and `max_hydration_tokens`), `.teleportignore`,
    symlink-safe Layer-C writes, fail-closed secret scanning, `same_owner` +
    matching `trust_domain` checks, cross-OS Preflight static scanning
    (`fcntl`/`termios`/`pty`/etc. imports, Windows CP936/GBK UTF-8 advisory,
    hardcoded paths, engine input-budget checks), 4-tier zero-write verification
    gates (incl. Gate 4 target-OS Python/Node/shell syntax, `find_spec` import,
    `PYTHONUTF8=1` UTF-8 output, optional `dry_run`, and hydration budget
    enforcement), and `fencing_epoch` single-writer `Standby`
    cutover/soak/rollback.
  - Full guide: [`docs/recipes/teleport-and-ir.md`](recipes/teleport-and-ir.md).

## Optional Voice Ingress, Media Retention, Image Guard & Runtime Counters

- **External Voice Ingress (`src/daemon/ingress/`)**: Opt-in loopback-only HTTP ingress (`POST /v1/ingress/voice` and `/v1/ingress/text`) with two-state `IdempotencyCache` reservation (`InProgress` + `Condvar`), `screen_header` OCR routing (Strategy Y), Owner Webhook echo with 0.8s in-place placeholder updates, `same_owner` forwarding (`PATH_CONTROL_INGRESS_FORWARD`), and `THREAD_UPDATE` / `CHANNEL_UPDATE` live rename sync pushing `TOPOLOGY_DIRTY_GEN` in under 1 second.
  - Hot-reloadable fields report distinct keys: `ingress.aliases`, `ingress.limits`, `ingress.echo_audio_attachment`, and `ingress.default_wait_route_ms`.
- **Media Retention (`media.retain_dir` / `media.retain_days`)**: Optional local archival of raw inbound voice files and sidecar transcripts strictly on the owning node (zero Hub retention for remote/company turns).
- **STT Resilience & Human-Readable Notices**: `MediaSemaphore` slots are held strictly per HTTP/CLI attempt (released during retry sleeps). Multi-provider chains apply a 1× `1s` retry on `http_429` before failing over with a 60s per-provider cooldown (`media_stt_provider_fallback`), while single-provider setups keep the full 4-attempt schedule. Fail-Open subtexts and fail-closed owner alerts map internal codes to concise bilingual labels (`src/i18n.rs`), while JSONL logs preserve raw codes.
- **0-Token Image Guard (`src/daemon/image_guard.rs`)**: Reverse-chunked tail scanner and 5-gate idle auto-`/compact` sentinel for headless lanes/clones, with automatic `prune_stale` cleanup for archived clones at startup and during watchdog maintenance.
- **Node Display Names & Runtime Stats**: Hot-reloadable `federation.display_name` (and per-peer `display_name`) feeds `#cockpit` and `/jobs`. `runtime_stats` exposes 16 lock-free atomic counters (adding `ingress_accepted`, `stt_retries`, `stt_fail_open`, and `live_renames`) in `status --json` and `status --stats`.
