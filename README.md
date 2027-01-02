<div align="center">

<h1>BatonBird</h1>

<p><strong>Run local Codex, Antigravity (AGY), Grok Build, and desktop AI from Discord — with mid-turn Steer, Canonical IR v1, and cross-OS Assistant Teleport in one ~9.8 MB Rust binary.</strong></p>

<p>
  <a href="https://github.com/RayJiang4S/batonbird/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/RayJiang4S/batonbird/ci.yml?style=flat-square&label=CI" alt="CI Status"></a>
  <a href="https://github.com/RayJiang4S/batonbird/releases/latest"><img src="https://img.shields.io/badge/version-v0.24.4-2563EB?style=flat-square" alt="Version v0.24.4"></a>
  <img src="https://img.shields.io/badge/Rust-2024%20edition-DEA584?style=flat-square&logo=rust&logoColor=white" alt="Rust 2024">
  <img src="https://img.shields.io/badge/platform-macOS%20%7C%20Windows%20x64-111827?style=flat-square" alt="macOS and Windows x64">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-10B981?style=flat-square" alt="MIT License"></a>
</p>

<p>
  <strong>English</strong> · <a href="README.zh-CN.md">简体中文</a>
</p>

<p>
  <a href="#quick-start">Quick Start</a> ·
  <a href="#why-batonbird">Why BatonBird</a> ·
  <a href="#assistant-teleport--canonical-ir-v1">Teleport &amp; IR</a> ·
  <a href="#core-capabilities">Features</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#engine-compatibility">Engine Matrix</a> ·
  <a href="#cli-reference">CLI</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

</div>

---

Terminal AI agents are great at your desk and awkward on your phone. BatonBird connects Discord directly to your local AI CLIs (**Codex**, **AGY**, **Grok Build**) and desktop sessions so you can dispatch tasks, follow live progress, steer active turns mid-flight, switch engines with **Canonical IR v1**, migrate Clone Threads across macOS and Windows with **5-stage Assistant Teleport** (including lossless cold-IR `backfill`), and mirror desktop conversations at zero extra token cost.

> **What a turn looks like on your phone**
>
> 1. Message your bot channel (or spawn an isolated Clone Thread).
> 2. Watch a quiet blue Components V2 progress card show tool calls, subagent waits, and elapsed time.
> 3. Send a follow-up while it works — persistent **Codex `app-server`** and **AGY `acp`** sessions absorb it mid-turn via native **Steer** without cancelling progress.
> 4. Get the final reply with a native Discord red badge; the temporary progress card deletes itself automatically to keep chat clean.

<p align="center"><img src="docs/assets/01-live-trace-and-steer.png" alt="BatonBird live Components V2 trace card and mid-turn Steer" width="100%"></p>

---

## Quick Start

### Option 1: AI-Guided Setup (Recommended)

Copy [`skills/batonbird/SKILL.md`](skills/batonbird/SKILL.md) into your AI coding assistant (Codex, Antigravity, Claude Code, or similar) and say:

> "Help me initialize BatonBird"

Your assistant runs `batonbird init --check-env --json`, checks installed CLIs, walks you through Discord Developer Portal setup, asks you to save your bot token in macOS Keychain (secrets stay out of chat), validates your config fail-closed, and brings up your first bot.

### Option 2: 5-Minute Manual Setup

```sh
# 1a. Fast path (Apple Silicon macOS): download prebuilt binaries
mkdir -p ~/.local/share/batonbird/bin ~/.local/bin
curl -fsSL https://github.com/RayJiang4S/batonbird/releases/latest/download/batonbird-v0.24.4-macos-arm64.tar.gz \
  | tar -xz -C /tmp
install -m 755 /tmp/batonbird-v0.24.4-macos-arm64/batonbird-daemon ~/.local/share/batonbird/bin/batonbird-daemon
install -m 755 /tmp/batonbird-v0.24.4-macos-arm64/batonbird-shim   ~/.local/share/batonbird/bin/batonbird-shim
rm -rf /tmp/batonbird-v0.24.4-macos-arm64
ln -sf ~/.local/share/batonbird/bin/batonbird-daemon ~/.local/bin/batonbird

# 1b. Windows x64 (PowerShell): download prebuilt archive
# Invoke-WebRequest -Uri "https://github.com/RayJiang4S/batonbird/releases/latest/download/batonbird-v0.24.4-windows-x86_64.zip" -OutFile "$env:TEMP\batonbird.zip"
# Expand-Archive -Path "$env:TEMP\batonbird.zip" -DestinationPath "$env:LOCALAPPDATA\BatonBird\bin" -Force
# Remove-Item "$env:TEMP\batonbird.zip"

# 1c. Or build from source (~9.8 MB daemon + 484 KB TCC shim)
cargo build --release --bin batonbird-daemon --bin batonbird-shim
cp target/release/batonbird-daemon ~/.local/share/batonbird/bin/batonbird-daemon
cp target/release/batonbird-shim   ~/.local/share/batonbird/bin/batonbird-shim
ln -sf ~/.local/share/batonbird/bin/batonbird-daemon ~/.local/bin/batonbird

# 2. Detect local CLIs and write a 0600 starter config
batonbird init

# 3. Store your Discord Bot token in macOS Keychain
security add-generic-password -s batonbird -a assistant -w '<YOUR_BOT_TOKEN>'

# 4. Fill guild / owner / bot / channel IDs in ~/.config/batonbird/daemon.json, then verify
batonbird --offline-check ~/.config/batonbird/daemon.json
batonbird --check         ~/.config/batonbird/daemon.json

# 5. Start the daemon and try /status, /quota, and /model in Discord
batonbird --serve ~/.config/batonbird/daemon.json
```

---

## Why BatonBird

| Capability | Plain Terminal CLI | Typical Chat-Bot Wrappers | BatonBird (`v0.24.4`) |
| :--- | :--- | :--- | :--- |
| **Runtime footprint** | Local terminal session | Node.js / Python + extra deps | **Single ~9.8 MB Rust binary** (7 crates + `libc`) |
| **Mid-turn `Steer`** | Manual Ctrl-C or wait | Cancels and restarts the turn | **Native `turn/steer`** (`codex app-server`, `agy acp`) |
| **Control-plane token cost** | Prompt-driven status | Burns LLM tokens for status/quota | **7 zero-token ephemeral `/` commands** |
| **Multi-engine hot-swap** | Separate tools & histories | Locked to one CLI | **AGY ↔ Codex ↔ Grok** via **Canonical IR v1** (0 runtime tax + `L1`/`L2`/`L3` fidelity) |
| **Cross-OS Assistant Teleport** | Copy-paste summaries | Unsupported | **5-stage AEAD `.bbtp`**, cross-OS Preflight + 4-tier gate, `fencing_epoch` rollback & cold `backfill` |
| **Zero-downtime upgrades** | Drops running turns | Hard kill / lost context | **`drain --headless-only` + cooperative `shutdown` IPC** (macOS/Windows) + `[SYSTEM_RECOVERY]` auto-replay |
| **Desktop sessions & mirror** | Tied to laptop screen | Unsupported | **Antigravity Sidecar `desktop_push` (no `wait`) + 0-token EOF mirror + lossless rotation** |
| **Parallel task isolation** | Multiple terminal tabs | Shared channel overwrites context | **Clone Threads** with lock/unlock bidirectional sync |
| **Cross-host orchestration** | Manual SSH | Requires exposed webhooks | **Optional Reverse-WSS (`same_owner`) + HMAC-SHA256 Tailscale/LAN federation** |
| **macOS TCC permissions** | Re-prompted per rebuild | Re-prompted per rebuild | **Frozen `batonbird-shim`** keeps grants across upgrades |

---

## Assistant Teleport & Canonical IR v1

Move long-lived Clone Threads across engines (`AGY` / `Codex` / `Grok`) and operating systems (`macOS` ↔ `Windows`) without losing decisions, SOPs, tool evidence, or live progress:

```mermaid
flowchart LR
    S1["1. Plan (L1/L2/L3 · Cross-OS Scan)"] --> S2["2. Quiesce & Pack .bbtp (IR v1 · AEAD)"]
    S2 --> S3["3. Stream (256 KiB / Offline PBKDF2)"]
    S3 --> S4["4. 4-Tier Zero-Write Gate (Budget · Smoke)"]
    S4 --> S5["5. Cutover & Soak (fencing_epoch Rollback)"]
```

```sh
# 1. Read-only cross-OS preflight (L1/L2/L3 fidelity + static compatibility check)
batonbird teleport plan <clone_id> --to <node_id> --engine codex

# 2. Lossless cold-IR backfill into an already-active clone (never rebuilds live session)
batonbird teleport backfill <source_clone_id> --to <node_id> --target-clone <target_clone_id>

# 3. 0-token cold-archive evidence search on the target host
batonbird ir search <target_clone_id> --query "<keyword>"
```

- **Zero-runtime-tax Canonical IR v1**: extracts on demand into private `<state_dir>/ir/<actor_id>/` (`0700`/`0600`, never in `cwd`), stripping nested handoff envelopes across hops and smartly trimming oldest tool summaries before conversation turns (including Codex `compacted.replacement_history`, `CommandExecution`, and `FileChange`).
- **Transparent `L1`/`L2`/`L3` fidelity (no silent downgrades)**: `L2` carries full redacted semantic evidence into a clean target session (clearly excluding desktop sidebar bubbles and vendor-encrypted reasoning/KV cache); `L3` summary fallback fails closed unless `--allow-degraded` is passed.
- **Zero-Secret Manifest & cross-OS Gate 4**: declarative `.batonbird/teleport.json` checks secret **slot existence only** (never plaintext), scans scripts for POSIX/Windows-only imports, encoding pitfalls, hardcoded paths, and engine input budgets, and runs bounded target-OS syntax/import/`PYTHONUTF8=1` smoke probes before cutover.
- **Unidirectional `desktop_proxy` extraction & idempotent `backfill`**: extract Canonical IR read-only from active or archived `desktop_proxy` / `local_peer` transcripts and merge into an existing active headless clone online (`teleport backfill`) or offline (`teleport import --attach`) by deterministic `event_id` without touching `clones.json`, active sessions, or workspaces.

See [`docs/recipes/teleport-and-ir.md`](docs/recipes/teleport-and-ir.md) for full `.batonbird/teleport.json` examples, rollback/commit flows, and air-gapped `.bbtp` exports.

---

## Core Capabilities

### 1. Persistent Multi-Engine Execution & Native Mid-Turn `Steer`
- Adapters for **Codex** (`app-server` persistent transport with `one_shot` fallback to `codex exec --json`), **AGY** (`acp --stdio` persistent transport with `one_shot` fallback), and **Grok Build** (`grok -p --output-format stream-json`).
- **Declarative capability matrix & pluggable adapters (`v0.14.0`–`v0.15.0`)**: a typed 15-item [`EngineCapabilities` contract](docs/engine-capabilities.md) (`native` / `compensated` / `unsupported`) and object-safe `EngineAdapter` registry (`src/daemon/engines/`) drive `/model`, `/compact`, `/cmd`, and Clone `--fork` gating, while `EngineSessionPool` (`src/daemon/session_pool.rs`) keeps sibling engine drivers physically decoupled with zero cross-engine imports. Persistent `agy acp` also uses deferred segment flipping (`v0.13.2`) to drop pre-tool waiting chatter while keeping final replies and multi-epoch `Steer` outputs intact.
- Switch engines live via `/model` or `batonbird clone switch`. BatonBird stores every engine's `session_id` independently in `runtime-overrides.json` (`0600`), persists **Canonical IR v1** for 3-tier hydration (plus 0-token cold-archive lookup via `batonbird ir search|show`), discloses explicit `L1`/`L2`/`L3` fidelity tiers, and resumes the original session intact when you switch back.
- Rotate overgrown contexts safely via `batonbird session rotate <target>` without restarting the daemon or editing `daemon.json` — covering both headless lanes/clones and desktop sessions (`routes`, desktop clones, and `local_peers`) while keeping the previous conversation read-only on disk.

### 2. Zero-Token Mobile Control Plane
Seven owner-only ephemeral slash commands (`flags: 64`) registered on a single coordinator bot so multi-bot channels stay uncluttered (intentionally omitting `/new` to prevent accidental memory wipes):
- `/status [current|all]` — uptime, model, pool health, **0-token context token watermark** (`<= 64 KiB` transcript tail), federation listener state, and a `Spawn Clone` modal button on main solo channels.
- `/quota` — flat Components V2 overview (`v0.13.3`–`v0.22.0`) with 10-block colored progress bars for AGY (Gemini + Claude/GPT), Codex (`app-server`), and Grok (native PTY `/usage`), 5-minute SWR keepalive, `quota.disabled_pools` hot-reloadable pool opt-out, automatic hiding of stray unlogged-in binaries, and cross-node `force: true` refresh.
- `/model` — zero-parameter card for live model, reasoning effort, fast mode, and engine switching on headless lanes (with two-step cross-engine confirmation), plus bidirectional timestamped LWW desktop model switching on `desktop_pull` lanes (`v0.20.1`).
- `/stop` — interrupts active headless turns or engages the collaboration brake.
- `/jobs` — multi-node (`same_owner`) scheduled-jobs dashboard (`quota.jobs_dir` or `BATONBIRD_JOBS_DIR`) with shared hot-reloadable node `display_name` labels, node switcher, cadence/recency/adaptive tier sub-filters (`v0.23.2`), `🟢 T0 / 🔵 T1 / 🟣 T2` tier dots, generic short `engine` tags, sanitized remote entries, one-click local/remote issue dispatch, and pending persistent one-shot wakes (`batonbird wake add|list|cancel`).
- `/compact [focus]` — owner-only native compaction on idle private 1:1 channels and clone threads with before/after context watermarks.
- `/cmd <command> [prompt]` — dynamic autocomplete filtered per active engine.

Supporting mobile polish:
- **4-cell smart Components V2 progress cards (`0x3498DB`)**: explicit `Idle → Active → Waiting → Completed / Stale` state machine with 3s anti-flash debounce on passive wakes; deletes cleanly once a reply lands, folds to a single-line subject receipt on silent background tasks, drops noiseless callbacks, and keeps red/amber cards on errors or 10m timeouts.
- **3-tier zero-noise Discord notifications (`v0.10.14`)**: human replies, `batonbird ask` cards, `escalate`, and owner-facing failure notices alert normally (L1); `send --badge-only` leaves a quiet red icon badge (L2); all internal machine-to-machine choreography (`peer_bus`, federation, Clone Thread spawns/handoffs, bot-triggered collab replies, `send --mention-bot`, trace cards, continuations, and `--silent`) sets `flags: 4096` on every segment out of the box so small private servers stop popping iOS banners. `peer send --silent` controls only the sender-channel `-# 📤 Dispatched to …` receipt.
- **One-tap interactions & lifecycle hooks (`batonbird ask`, `reaction_hooks`, `lifecycle_hooks`)**: owner-only choice buttons/selects and single-use anti-replay approval cards, plus zero-token emoji hooks (`v0.12.2` extracts clean text across `Embed`, Components V2, forwarded `message_snapshots`, and attachments with optional hot-reloadable `fail_emoji`) and Clone Thread archive/revive hooks piping stdin JSON to local scripts (e.g., Reminders, Todoist, webhooks) with optional in-place receipt notes.
- **Streaming attachments (`v0.8.3`)**: up to 20 files / 25 MiB per file / 100 MiB per turn streamed in 64 KiB chunks with unlink-on-overflow, 256 MiB per-lane disk retention, and 0-token bilingual notices when an attachment-only message cannot download.

<p align="center"><img src="docs/assets/02-zero-token-control-plane.png" alt="Zero-token /quota bars, /status context watermark, and 7 slash commands" width="100%"></p>

### 3. Antigravity Sidecar Desktop Push & Zero-Token Mirroring (`v0.8.2`–`v0.15.0`)
- **Unified single-read transcript tailing & reliable receipts (`v0.13.4`–`v0.15.0`)**: a reusable `IncrementalTranscriptReader` inside the modular `src/desktop_pull/` runtime shares one `transcript.jsonl` read pass per 1s tick across `PassiveObserverState` and `DesktopMirrorState` (eliminating duplicate file opens and silent-fold re-reads), while sender-side `peer_bus` outcome tracking and truncated JSON unquoting preserve silent trace receipts even when compact transcripts clip long commands.
- **Official Antigravity Sidecar `desktop_push` (`v0.11.0`–`v0.11.6`)**: opt in with `"delivery": "push"` per route, `local_peer`, or desktop clone (`batonbird clone delivery`) to deliver inbound Discord and peer-bus messages directly via `agentapi send-message` (no `batonbird wait` polling; `peer_bus` and legacy `manual` mode never pass `--as-user`) and report authoritative `GetConversation.runState`. Fail-open `batonbird hook agy-stop-guard` protects `pull` listeners and unreplied owner turns without blocking normal exits.
- **Single-Write Bridge (`desktop_reply_mode: "auto"`, `v0.13.0`–`v0.20.1`)**: opt-in per `desktop_push` route, desktop clone, or `local_peer` (default `"manual"`, hot-reloadable via `batonbird reload`, fail-closed on restricted domains). Uses `agentapi send-message --as-user --model=<exact_id>` (omitting `--title`, prefixed with `📱 Discord`, failing closed when unresolved) strictly for human Discord messages with a claim-time normalized FNV-1a anti-echo fingerprint ledger. The final `PLANNER_RESPONSE` (preserving Orchestrator Plan/Execute transitions and async continuations) auto-delivers to Discord as L1 (`reply_to`, continuations `flags: 4096`) while preventing double-sends and suppressing `DesktopGuard` `unreplied_human_turn` prompts.
- **Bidirectional Sidecar commands, desktop clones & lossless rotation (`v0.12.0`)**: spawn desktop Clone Threads directly (`batonbird clone spawn --desktop --brief -`), inheriting `projectId`/`environmentId`, enforcing non-empty bootstrap prompts so follow-up pushes wake reliably, and asynchronously mirroring `rename`/`archive`/`revive` annotations to `UpdateConversation`. Inspect live state via `batonbird sidecar metadata <target>`, and rotate overgrown desktop sessions losslessly via `batonbird session rotate <target> [--handoff <text|->] [--archive-old]` (persisted in `runtime-overrides.json` / `clones.json`, hot-rebinding observers, mirror cursors, `/status`, `/model`, and `DesktopGuard`).
- **Zero-token EOF turn mirroring**: opt-in `mirror_desktop_turns: true` (`mirror_scope: "user_only" | "all"`) mirrors direct desktop prompts and final assistant replies into Discord as quiet L3 messages with built-in scrubbing for bearer tokens, API keys, PEM blocks, and local filesystem paths, plus `[SILENT]`/`[NO_MIRROR]` wakeup suppression and bootstrap anti-echo. Starts strictly at EOF (`backfill = 0`), persists `mirror-cursors.json` (`0600`), and skips replies already sent via `batonbird reply`/`send`.
- **Automatic `pull` fallback**: `batonbird wait <actor> --replace` reconnects automatically with exponential backoff across daemon restarts; Gateway startup/reconnect REST catchup closes message windows during restarts.

### 4. Isolated Clone Threads & Guardrail 2.0 Peer Bus
- Full Thread lifecycle: `spawn`, `adopt` (existing Threads, Codex/Grok `--fork` sessions, or live desktop proxies), `rename`, `switch`, `link` / `unlink`, `archive` (adds completion prefix, locks Thread, sends owner summary handback), and lossless `revive`.
- Defaults to 7-day auto-archive (`10080` mins; configurable with `--auto-archive <60|1440|4320|10080>`). Bidirectional Discord `THREAD_UPDATE` sync maps `Close Thread` to cold standby, `Lock Thread` to archive + 0-token L3 silent parent receipt (`v0.13.0`, no owner LLM wakeup; `lifecycle_hooks` still patch it, while CLI `clone archive` keeps normal `handback`), and `Unlock` to auto-revive.
- Fast Unix-socket peer bus (`dispatch` / `followup` / `handback` / `escalate` / `notify`) enforces `trust_domain` boundaries (locking `family_restricted` / `shared_room` domains permanently) with Guardrail 2.0 loop breakers (per-chain hop/turn budgets, 60s pairwise rate limit, repeat-output detection, explicit handback deduplication, and owner brake reaction).

### 5. Multi-Host Operations Built for Uptime (`v0.6.0`–`v0.15.0`)
- **Live Cockpit (`v0.10.0`–`v0.23.5`)**: optional single-message Components V2 status card edited in place inside a dedicated private channel (`0` unread dots, `0` push noise, `0` `PATCH`es when idle) displaying 4-state semantic color (Red/Amber/Blue/Green), unified single-channel multi-node (`same_owner`) KPIs, merged pending owner approvals and `24h` / max `12` **Unread Completions** with node `display_name` labels and Discord jump links (remote `Mark all read` sync via `PATH_CONTROL_COCKPIT_CLEAR_RECENT`, Smart Auto-Read, checkmark reactions `✅`/`☑️`/`✔️`, and `batonbird cockpit seen <target|--all>`), equal per-node **main channel → subordinate Clone Threads** running trees (`├`/`└` indentation, headless and desktop proxies included), owner-only `bb:cockpit_node:<local|node_id>` ephemeral drill-down cards when multi-node, isolated collapsible drawer IDs, 3-state `✅`/`⚠️`/`❌` icons with `soft_stale` self-healing, compact idle overview with a mobile-safe two-line String Select (`bb:cockpit_browse_clones`: pure assistant name in `label`, node + idle count in `description`), and deduplicated 390px mobile channel lines.
- **Notification hygiene tip**: because Discord's `SUPPRESS_NOTIFICATIONS` (`4096`) flag still shows unread channel dots, **mute individual background/mirror channels (Mute Channel, never Mute Server)** to hide L3 unread dots while keeping 100% of L1 (`replied_user: true`) and L2 (`<@owner>`) numbered red badges intact.
- **Zero-trust cross-host federation** (optional, disabled by default): connects separate daemons over loopback, RFC1918 LAN, or Tailscale (`100.64/10`) using mutual HMAC-SHA256 signatures, nonce replay protection, directional allowlists, and SHA-256-hashed one-shot `reply_token` reply-only leases ([`docs/federation.md`](docs/federation.md)).
- **Cold-boot & Tailscale rebind resilience (`v0.8.4`)**: if the configured private/Tailscale `listen_addr` is unavailable at boot or drops temporarily, Discord and local IPC keep running while a background listener retries binding with exponential backoff (`2s → 5s → 15s → 30s`). Both `status --json` and `federation status --json` expose `listener_bound`, `last_bind_error`, `bind_attempts`, and `rebind_count`.
- **Restart-free reload, kill switch & zero-interruption upgrades (`v0.11.2` / `v0.13.0` / `v0.23.5`)**: apply safe declarative changes (`routes.delivery`, `routes.desktop_reply_mode`, `federation.display_name`, `federation.nodes[].display_name`, `local_peers`, `lifecycle_hooks`, `reaction_hooks`, `peer_bus`) live via `batonbird reload [--json]` (never writing back to `daemon.json`), flip delivery modes in memory via `batonbird delivery set <actor|all> <pull|push>`, and use two-phase `batonbird drain --wait-idle <secs>` (plus `in_flight_details` in `status --json`) to pause intake cleanly and return HTTP `503` to inbound federation dispatches before restarting.
- **Runtime resilience & accurate model/quote extraction (`v0.12.3`)**: headless `agy acp` performs `1` pre-prompt idempotent handshake retry (`1.5s` backoff) with sanitized `agy_rpc_error` logs (never retrying post-prompt errors); quoted Components V2/Embed/snapshot cards extract clean text automatically at 0 tokens; desktop `transcript.jsonl` model detection backscans past `768 KiB` in cached `512 KiB` chunks and recognizes native Plan/Execute `Orchestrator` transitions.
- **Shared-server & centralized alerting**: optional `guild_owner`, opt-in `trusted_admin_bots` (default `[]`, max `2`; pins Discord `managed: true` + `tags.bot_id` coordinator bots while keeping unpinned `ADMIN` roles strictly fail-closed and audited across `status --json` / `/v1/federation/health`), `readonly_slash_viewers`, `slash_description_prefix`, and Pull-based `watchdog` health polling (`notify_discord: false` on edge hosts, centralized alerts on the ops host).
- **Lightweight observability (`v0.8.5` / `v0.10.5`)**: serve-mode `super::emit` events carry millisecond `ts` timestamps, `status --stats --json` and `/v1/federation/health` expose 12 lock-free `runtime_stats` counters, a safe in-place 16 MiB `stdout.log` rotator preserves open `launchd` file descriptors, read-only Discord scope checks retry transient flakes (`3` backoff retries + explicit owner notice), and long replies stay segmented inline up to `12,000` chars (`delivery.max_inline_chars`) with 0-token section TOCs on overflow.
- **Clone-to-root peer routing (`v0.10.5`)**: optional `peer_bus.clone_to_root_policy` (`owner_only` default, `allowlist` + `allow_clone_to_roots`, or `same_domain`) lets Clone Threads reach same-domain root bots in 1 hop while keeping cross-owner clone-to-clone links explicit (`clone link`) and `family_restricted` / `shared_room` permanently locked.

### 6. Windows Native PAL, Reverse-WSS & External Voice Ingress (`v0.16`–`v0.24.4`)
- **Windows native PAL (`v0.17.0`–`v0.20.5`)**: `src/platform/` abstracts Named Pipes, Job Objects, Credential Manager, `statvfs`/`GetDiskFreeSpaceExW` `disk_free_bytes`, `BATONBIRD_HOME` isolation, and hermetic `sidecar install` `--socket` pinning.
- **Same-owner multi-node Reverse-WSS (`v0.18.0`–`v0.23.5`)**: modular `src/daemon/federation/` connects outbound-only spoke nodes (zero inbound ports) with hot-reloadable node `display_name` labels shared by Live Cockpit and `/jobs`, exact cross-node `/status`, `/model`, `/quota`, `/stop`, `/compact`, `/cmd`, `/jobs` (with sanitized entries & remote issue dispatch), and unified Live Cockpit visibility while isolating `cross_owner_peer` nodes and surfacing non-sensitive `source_trust_domain` / `target_trust_domain` diagnostics on `403` denials.
- **Trusted human delegates (`v0.19.0`)**: optional `trusted_delegates` (max `4`, explicit `@Bot`, speaker-attributed headers, JSONL `acting_user` + `resource_owner` audit trail, zero approval/hook bypass).
- **Inbound voice STT, image metadata & image pressure sentinel (`v0.20.0`–`v0.23.6`)**: optional `media.audio` ordered fallback (`gemini_interactions` / `openai_compatible` / shell-free `cli`) with quiet expandable L3 transcript echoes + always-on zero-token `WxH` / `[heavy_image]` annotations + hot-reloadable `media.image_guard` (`256 KiB` reverse chunked AGY `transcript.jsonl` image counter, one-time `100+` / per-turn Desktop `200+` footer reminders, and 5-gate idle auto-`/compact` for headless AGY with `60m` failure circuit breaker and L3 silent receipts).
- **Scoped member lookup & multi-user `--mention` (`v0.21.0`)**: `batonbird members` resolves authorized route members without privileged `GUILD_MEMBERS` intent; `--mention <owner|uid[,uid...]>` stays L1 push-enabled and decoupled from silent `--mention-bot`.
- **Smooth-upgrade hardening (`v0.20.2`–`v0.23.1`)**: descendant-tree / Job Object liveness across `setsid()`, resilient Discord readback/callback/CDN retries, two-phase `drain --headless-only`, cooperative cross-platform `batonbird shutdown [--grace <secs>]` IPC (parity with macOS `SIGTERM` without `TerminateProcess` hard kills), and `[SYSTEM_RECOVERY]` auto-replay across both human solo turns and local `peer_bus` `dispatch`/`followup` turns.
- **External Voice & Text Ingress + local media retention (`v0.24.0`–`v0.24.4`)**: optional loopback-only `POST /v1/ingress/voice|text` for iPhone Action Button / Raycast / Tasker (container magic-byte checks, persistent daily budgets with 50% soft warning & 100% `429` circuit breaker, 4-tier 0-token routing with aliases and OCR-hardened `screen_header` / mobile no-`#` Thread isolation, `matched_by` / `in_target_channel` / `deep_link` responses up to `25s` wait cap, `0ms` typing + `0.8s` L3 webhook placeholder with in-place `PATCH` or clean `DELETE`, 4-attempt STT backoff with capped `Retry-After` and local-only `-# ` subtext raw-audio Fail-Open, strict remote Fail-Closed isolation, non-blocking `name_warnings` lint, `batonbird ingress test-header` dry-run CLI, event-driven `THREAD_UPDATE` / `CHANNEL_UPDATE` live rename sync with `<1s` federated `TopologySync` and silent L3 `-# ⚠️` warnings, L3 echo with `.m4a` up to `9.5 MiB`, L1 owner-ping replies, ephemeral zero-sidecar-leak cleanup, and optional `same_owner` Reverse-WSS federated ingress), paired with optional side-channel `media.retain_media` / `media.retain_dir` (hard-link first, macOS `/Volumes/*` unmounted guard, zero cloud coupling).

## Optional Recipes

Keep your starter setup minimal, then enable optional workflows whenever you need them:

| Recipe | What it solves | Guide |
| :--- | :--- | :--- |
| **Reaction Hooks** | Zero-token emoji triggers (+ ready-to-run `examples/hooks/apple-reminders.py`) | [`docs/recipes/reaction-hooks.md`](docs/recipes/reaction-hooks.md) |
| **Voice STT & Image Metadata** | High-accuracy Discord voice transcription + `[heavy_image]` tags | [`docs/recipes/voice-transcription.md`](docs/recipes/voice-transcription.md) |
| **Live Cockpit** | Single zero-noise status card with Smart Auto-Read | [`docs/recipes/live-cockpit.md`](docs/recipes/live-cockpit.md) |
| **Scheduled Jobs & Wakes** | Multi-node `/jobs` dashboard + one-shot `batonbird wake` | [`docs/recipes/scheduled-jobs.md`](docs/recipes/scheduled-jobs.md) |
| **Multi-Node Federation** | Same-owner Reverse-WSS (zero inbound ports) & cross-owner peering | [`docs/recipes/multi-node-federation.md`](docs/recipes/multi-node-federation.md) |
| **Trusted Delegates** | Explicit `@Bot` human co-operators with audit attribution | [`docs/recipes/trusted-delegates.md`](docs/recipes/trusted-delegates.md) |
| **Assistant Teleport & Canonical IR** | High-fidelity cross-engine & cross-node Clone migration | [`docs/recipes/teleport-and-ir.md`](docs/recipes/teleport-and-ir.md) |
| **External Voice Ingress & Media Retain** | Loopback webhook for Action Button / Raycast / Tasker + optional local archive | [`docs/recipes/external-voice-ingress.md`](docs/recipes/external-voice-ingress.md) |

## Architecture

```mermaid
flowchart TB
    Discord["Discord (1:1 Channels, Clone Threads, /Slash)"]
    Daemon["batonbird-daemon (Single Rust Process)"]
    Headless["Headless Engines (Codex app-server, AGY acp, Grok -p)"]
    Desktop["Desktop Pull (0600 Queue + Unix Socket + Mirror)"]
    Local["Local Peers (Channel-less Worker Queues)"]
    Peer["Remote batonbird-daemon (Optional Tailscale/LAN)"]

    Discord <-->|"Gateway WSS + REST (TLS)"| Daemon
    Daemon <-->|"Persistent Pipes / One-Shot"| Headless
    Daemon <-->|"IPC + Passive EOF Tail"| Desktop
    Daemon <-->|"Local Peer Bus + Guardrail 2.0"| Local
    Daemon <-->|"HMAC-SHA256 + One-Shot reply_token"| Peer
```

<p align="center"><img src="docs/assets/03-architecture-and-mirror.png" alt="BatonBird single-binary architecture, frozen TCC shim, desktop mirror, and Tailscale federation" width="100%"></p>

See [`docs/architecture.md`](docs/architecture.md) for module-level design (including the modular `src/desktop_pull/` and `src/daemon/engines/` layouts), [`docs/engine-capabilities.md`](docs/engine-capabilities.md) for the 15-item engine contract, [`docs/daemon.md`](docs/daemon.md) for configuration schemas, [`docs/collab.md`](docs/collab.md) for Guardrail 2.0 contracts, and [`docs/federation.md`](docs/federation.md) for the cross-host protocol.

---

## Engine Compatibility

| Mode / Engine | Mid-Turn `Steer` | `/status` Context Watermark | `/compact [focus]` | `/cmd <command> [prompt]` | Desktop Mirroring |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Codex Persistent** (`app-server`) | ✅ `turn/steer` | ✅ `last_token_usage / window` | ✅ `thread/compact/start` | ✅ `review`, `plan` | — |
| **AGY Persistent** (`acp --stdio`) | ✅ Native steer | ✅ `input + cache_read` | ✅ Native `/compact [focus]` | ✅ `goal`, `plan`, `grill-me`, `boost`, `learn` | — |
| **Codex OneShot** (`codex exec`) | ❌ Use `persistent` | ✅ `last_token_usage / window` | ❌ Use `persistent` | ❌ Use `persistent` | — |
| **AGY OneShot** (`agy -p`) | ❌ Use `persistent` | ✅ `input + cache_read` | ✅ Native `/compact [focus]` | ✅ `goal`, `plan`, `grill-me`, `boost`, `learn` | — |
| **Grok Headless** (`grok -p`) | ❌ Queued | ➖ Omitted | ❌ Fail-closed | ❌ Fail-closed | — |
| **Desktop Pull** (`desktop_pull`) | Desktop client | ✅ `input + cache_read` | ❌ Run in desktop UI | ❌ Fail-closed | ✅ Opt-in (`0`-token) |

---

<details>
<summary><strong>macOS Tiered Permissions (click to expand)</strong></summary>

BatonBird follows a least-privilege two-tier permission model on macOS:

- **Tier 1 — Core Runtime (required)**: Store Discord Bot tokens in macOS Keychain and launch `batonbird-daemon` through the frozen **`batonbird-shim`** parent binary (`~/.local/share/batonbird/bin/batonbird-shim`). Keep `batonbird-shim` unchanged during daemon upgrades so its signature preserves macOS TCC grants (Removable Volumes and Full Disk Access). Run `batonbird permissions warmup --open-fda` to copy its path and open Full Disk Access in System Settings.
- **Tier 2 — Native App Automation (on-demand)**: Only when your workflows control Apple apps (`calendar`, `reminders`, `messages`, `chrome`, `finder`, `system-events`, `contacts`), run `batonbird permissions warmup --apps <list>` while at the screen. It executes read-only probes through a temporary `launchd` job owned by `batonbird-shim` so background jobs never stall on hidden OS prompts.

</details>

<details>
<summary><strong>CLI Reference (click to expand)</strong></summary>

```sh
# Initialization, health, drain & permissions
batonbird --version
batonbird init [--output <path>] [--check-env] [--force] [--json]
batonbird status [--json] [--stats]
batonbird drain [--wait-idle <secs>] [--headless-only] [--timeout <secs>] [--cancel] [--json]
batonbird shutdown [--grace <secs>] [--json]
batonbird members <actor> [--channel <id|alias>] [--include-bots] [--refresh] [--json]
batonbird wake add --from <actor> [--to <dst>] (--at <RFC3339> | --in <secs>) [--title "<label>"] (--stdin | --body <text|->)
batonbird reload [--json]
batonbird delivery set <actor|all> <pull|push> [--json]
batonbird cockpit seen <channel_id|actor_key|clone_id|--all> [--json]
batonbird session rotate <bot|lane|clone|local_peer> [--engine <agy|codex|grok>] [--model <m>] [--title <t>] [--handoff <text|->] [--archive-old] [--json]
batonbird permissions check [--config <path>] [--shim <path>] [--json]
batonbird permissions warmup [--shim <path>] [--apps <csv|all>] [--open-fda] [--json]

# Desktop-pull & local-peer consumers
batonbird wait <actor> [--replace] [--timeout <secs>]
batonbird sidecar install [--name <id>] [--socket <path>] [--enable] [--json]
batonbird sidecar run [--socket <path>] [--poll-secs <secs>] [--state-interval <secs>]
batonbird sidecar status [--socket <path>] [--json]
batonbird sidecar metadata <target> [--socket <path>] [--json]
batonbird hook agy-stop-guard [--socket <path>]
batonbird send <actor> [--channel <id|alias>] [--reply-to <id>] [--mention <owner|uid>] [--badge-only] [--silent] [--plain] [--stdin|--text <str>]
batonbird reply <actor> [--channel <id|alias>] [--reply-to <id>] [--badge-only] [--silent] [--plain] [--stdin|--text <str>]
batonbird progress <actor> [--for <msg_id>] --text <str>

# Interactive choice & approval cards
batonbird ask <actor> --title "<title>" [--option "<opt>" ... | --confirm [--danger]] [--body <text|->] [--timeout <secs>]

# Structured local peer bus & optional cross-host federation
batonbird peer send --from <src> --to <dst|node:actor> --intent <dispatch|followup|handback|escalate|notify> [--thread <id>] (--body <text>|--stdin) [--silent]
batonbird federation status [--json]

# Clone Thread lifecycle
batonbird clone spawn --owner <bot> --name "<title>" (--engine <agy|codex|grok> [--effort <e>] | --desktop [--project-id <id>] [--mirror-desktop] [--mirror-scope <all|user_only>]) [--model <m>] [--auto-archive <60|1440|4320|10080>] --brief <text|->
batonbird clone adopt --owner <bot> --name "<title>" [--thread-id <id>] [--auto-archive <60|1440|4320|10080>] (--engine <agy|codex|grok> --session-id <sid> [--fork] | --desktop-actor <actor>) [--mirror-desktop]
batonbird clone delivery <clone_id> <pull|push>
batonbird clone rename <clone_id> --name "<new_title>"
batonbird clone switch <clone_id> --engine <agy|codex|grok> [--model <m>] [--effort <e>]
batonbird clone list [--owner <bot>] [--all]
batonbird clone link <clone_a> <clone_b>
batonbird clone unlink <clone_a> <clone_b>
batonbird clone archive <clone_id> [--summary <text>|--stdin]
batonbird clone revive <clone_id>

# Canonical IR v1 & Phase 1 headless Clone Teleport
batonbird ir search <target> --query "<kw>" [--kind <kind>] [--limit <n>] [--json]
batonbird ir show <target> [--last <n>] [--from-seq <n>] [--to-seq <n>] [--include-tools] [--json]
batonbird ir inspect <target> [--refresh] [--json]
batonbird teleport plan <clone_id> --to <node_id> [--owner <bot>] [--engine <agy|codex|grok>] [--cwd <path>] [--json]
batonbird teleport run <clone_id> --to <node_id> [--stage-only] [--allow-degraded] [--soak-hours 24] [--json]
batonbird teleport verify|rollback|commit <teleport_id> [--json]
batonbird teleport cutover <teleport_id> [--soak-hours 24] [--json]
batonbird teleport status [<teleport_id>] [--json]
batonbird teleport backfill <source_clone_id> --to <node_id> --target-clone <target_clone_id> [--allow-degraded] [--json]
batonbird teleport export <clone_id> --output <file.bbtp> [--passphrase-env <ENV>] [--allow-degraded] [--json]
batonbird teleport import --input <file.bbtp> (--owner <bot> [--activate] | --attach <target_clone_id>) [--cwd <path>] [--json]
```

</details>

---

## Development & Verification

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
TMPDIR=/tmp cargo test -- --test-threads=4
```

The test suite includes **630+ offline unit tests** (macOS/Linux/Windows lib tests + 3 `batonbird-shim` tests) covering protocol state machines, Sidecar bidirectional commands, Reverse-WSS and loopback federation attack/defense cases, Canonical IR v1 and end-to-end Teleport (including `backfill` and `desktop_proxy` extraction), cooperative shutdown IPC, media STT fallback, scoped member lookup, multi-node `/jobs`, streaming attachments, redaction, and safe log rotation.

## Roadmap

- [x] Prebuilt `macos-arm64` & `windows-x86_64` release artifacts
- [ ] Homebrew formula
- [x] Showcase visuals for live trace cards, mid-turn `Steer`, 0-token `/quota` & `/status`, and architecture
- [ ] 20s GIF demo of live mid-turn `Steer`
- [ ] Pluggable desktop transcript observer for Codex desktop `rollout-*.jsonl`
- [ ] Additional community locales (`ja`, `ko`, `de`) via zero-dependency `src/i18n.rs`

## Contributing & License

Pull requests and bug reports are welcome — see [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`CHANGELOG.md`](CHANGELOG.md). Released under the [MIT License](LICENSE).
