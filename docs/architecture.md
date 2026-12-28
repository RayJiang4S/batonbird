# BatonBird V2 Architecture (`v0.15.0`)

BatonBird is a single-process, fail-closed Rust daemon that turns Discord into a transparent, multi-assistant control plane over local AI CLI runtimes and desktop agent sessions.

## System Topology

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

## Key Subsystems

1. **Multi-Bot Gateway Pool & Catchup (`src/daemon/gateway_loop.rs`, `src/daemon_config.rs`)**
   - Manages N bots inside one lightweight Rust process (`batonbird-daemon`).
   - Each bot holds its own Keychain credential, TLS Gateway connection, and backoff loop.
   - Each route (`private_solo`, `private_collab`, `shared_locked`) is isolated with its own watermark, turn markers, and `LaneMode` (`active`, `shadow`, `disabled`).
   - Startup and reconnect trigger a bounded REST catchup scan over active lanes and clone threads to prevent missed messages across restarts.
   - `ConversationLocks` serialize lanes sharing the same `(runtime_kind, conversation_id)` UUID so concurrent triggers never collide on CLI session locks.
   - `batonbird drain` pauses intake, returns HTTP `503` for new inbound federation dispatches, waits for active work to finish, and latches draining for zero-interruption restarts.

2. **Pluggable Engine Adapters & Desktop Runtime (`src/daemon/engine_capabilities.rs`, `src/daemon/engines/`, `src/daemon/session_pool.rs`, `src/daemon/codex_app_server.rs`, `src/daemon/agy_acp.rs`, `src/desktop_pull/`)**
   - Shared control-plane UI and slash gating read the declarative 15-item [`EngineCapabilities` matrix](engine-capabilities.md) (`native` / `compensated` / `unsupported`) and the object-safe `EngineAdapter` registry (`src/daemon/engines/adapter.rs`) instead of hardcoded engine branches.
   - `src/daemon/engines/` isolates `codex.rs`, `grok.rs`, `handoff.rs`, and `adapter.rs` with zero cross-engine imports between sibling adapters; `src/daemon/session_pool.rs` owns `EngineSessionPool` so `agy_acp.rs` and `codex_app_server.rs` remain strictly isolated from each other.
   - `src/desktop_pull/` splits the desktop runtime into cohesive submodules (`queue.rs`, `transcript.rs`, `trace.rs`, `hub.rs`, `ipc.rs`) and exposes `IncrementalTranscriptReader` so `PassiveObserverState` and `DesktopMirrorState` share one incremental `transcript.jsonl` read per tick on each desktop route.
   - **Codex**: Persistent `app-server` transport with native mid-turn `turn/steer`, dynamic model/effort selection, and `thread/compact/start`, plus `one_shot` fallback to `codex exec --json`.
   - **AGY**: Persistent `acp --stdio` transport with native mid-turn steer, `session/resume`, and `session/cancel`, plus `one_shot` fallback to `agy -p` with `ProcessTreeLiveness` renewal.
   - **Grok Build**: `grok -p --output-format stream-json` (`-r` / `--fork-session`, allowlisted `grok-*` models, post-tool text deduplication).
   - **Desktop Pull**: Persistent `0600` FIFO queue over a local Unix socket (`wait --replace`, `send`, `reply`, `progress`). Reconnects automatically across daemon restarts with exponential backoff.
   - **Desktop Turn Mirroring (`src/daemon/desktop_mirror.rs`)**: Opt-in 0-token EOF tailer that mirrors direct desktop user prompts and final replies to Discord with secret/path redaction, persistent `mirror-cursors.json` (`0600`), and self-reply suppression.
   - **Cross-Engine Hot Switching**: Switching a headless lane between AGY, Codex, and Grok persists each engine's `session_id` independently in `runtime-overrides.json` (`0600`). First switch injects bounded handoff context; switching back resumes the original session intact.

3. **Clone Thread Lifecycle (`src/daemon/clone.rs`)**
   - `spawn`: Creates a Discord Thread under the owner bot's main channel (default `10080` mins = 7 days auto-archive), inherits `cwd`, `add_dirs`, `system_prompt_file`, and `trust_domain`, and runs the initial task in an isolated session.
   - `adopt`: Zero-token binding to an existing or new Discord Thread in headless mode (`--engine` + `--session-id`, optional `--fork` for Codex/Grok; AGY `--fork` fails closed) or desktop proxy mode (`--desktop-actor`, optional `--mirror-desktop`).
   - `rename`, `switch`, `link` / `unlink`: Syncs Thread titles (with per-channel 429 cooldown isolation), hot-switches engines preserving all saved `engine_sessions`, and enables explicit same-domain cross-owner links.
   - `archive` / `revive` & Bidirectional `THREAD_UPDATE`: Soft-archives with a completion title prefix, locks Thread, clears bilateral links, and sends summary handback while keeping disk sessions intact for lossless revive.

4. **Local Structured Peer Bus & Guardrail 2.0 (`src/daemon/peer_bus.rs`, `src/collab.rs`)**
   - Routes `dispatch`, `followup`, `handback`, `escalate`, and `notify` over the local Unix socket with zero Discord bridge latency.
   - `trust_domain` isolation enforces fail-closed authorization across personal/work domains and permanently locks `family_restricted` / `shared_room` domains.
   - Guardrail 2.0 applies per-chain `max_hops` and `max_auto_turns`, 60s pairwise rate limits, repeated-output detection, consecutive-error escalation, owner brake reactions, and explicit `handback` deduplication.

5. **Zero-Trust Cross-Host Federation (`src/daemon/federation.rs`)**
   - Optional (disabled by default) private-network HTTP API bound strictly to loopback, RFC1918 LAN, or Tailscale (`100.64/10`).
   - Mutual HMAC-SHA256 authentication, bounded nonce replay protection, directional allowlists, and SHA-256-hashed one-shot `reply_token` reply-only leases.
   - Non-blocking cold-boot bind deferral with background exponential backoff (`2s -> 5s -> 15s -> 30s`), exposing `listener_bound`, `last_bind_error`, `bind_attempts`, and `rebind_count` in status APIs.

6. **Zero-Token UX, Observability & Log Hygiene (`src/daemon/slash.rs`, `src/daemon/telemetry.rs`, `src/daemon/trace_observer.rs`, `src/daemon/watchdog.rs`)**
   - Seven ephemeral (`flags: 64`) owner-only slash commands: `/status`, `/model`, `/quota`, `/stop`, `/jobs`, `/compact`, `/cmd` (supporting `guild_owner`, `readonly_slash_viewers`, and `slash_description_prefix`).
   - Components V2 `LiveTraceCard` state machine (`Idle -> Active -> Waiting -> Completed / Stale`) with 3s passive anti-flash debounce, clean auto-delete on replied turns, and `active-traces.json` (`0600`) restart reconciliation.
   - Serve-mode `super::emit` events carry millisecond `ts` timestamps; `runtime_stats` exposes 12 lock-free atomic counters (trace post/edit/delete outcomes, stale/orphan counts, mirror outcomes, log rotations) across `status --json`, `status --stats`, and `/v1/federation/health`.
   - Safe in-place `stdout.log` rotation (`16 MiB` threshold, retaining `.1` backup while preserving the open `launchd` fd/inode) runs inside the activity-aware watchdog loop.

7. **Zero-Certificate macOS TCC Launcher (`src/bin/batonbird-shim.rs`)**
   - Minimal unchanging parent shell (`~484 KB`) that spawns `batonbird-daemon` without `exec`, keeping macOS TCC Full Disk Access / Removable Volumes grants stable across hot rebuilds of the main binary.
