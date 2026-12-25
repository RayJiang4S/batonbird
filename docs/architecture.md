# BatonBird V2 Architecture

BatonBird (`接力鸟`) is a single-process, fail-closed Rust daemon that turns Discord into a transparent, multi-assistant control plane over local AI CLI runtimes and desktop agent sessions.

## System Topology

```text
                       ┌──────────────────────────────────────────┐
                       │                 Discord                  │
                       │  1:1 Channels · Clone Threads · /Slash   │
                       └────────────────────┬─────────────────────┘
                                            │ Gateway WSS + REST (TLS)
                       ┌────────────────────▼─────────────────────┐
                       │             batonbird-daemon             │
                       │  • Multi-Bot Gateway Pool                │
                       │  • Audience & Trust-Domain Enforcement   │
                       │  • 0-Token Slash Router & Embed Cards    │
                       │  • LiveTraceCard + ActiveTraceRegistry   │
                       │  • Local Peer Bus + Guardrail 2.0        │
                       │  • Clone Thread Registry (clones.json)   │
                       │  • Watchdog (activity-aware + tmp clean) │
                       └──────┬─────────────┬─────────────┬───────┘
                              │             │             │
              ┌───────────────▼──┐  ┌───────▼─────────┐  ┌▼──────────────────┐
              │ Headless Engines │  │  Desktop Pull   │  │   Local Peers     │
              │ • AGY CLI        │  │  • 0600 FIFO    │  │ • Channel-less    │
              │ • Codex CLI      │  │  • Unix Socket  │  │   worker queues   │
              │ • Grok Build CLI │  │  • Passive Tail │  │ • Zero Discord    │
              └──────────────────┘  └─────────────────┘  └───────────────────┘
```

## Key Subsystems

1. **Multi-Bot Gateway Pool (`src/daemon/gateway_loop.rs`, `src/daemon_config.rs`)**
   - Manages N bots inside one lightweight Rust process (`batonbird-daemon`).
   - Each bot holds its own Keychain credential, TLS Gateway connection, and backoff loop.
   - Each route (`private_solo`, `private_collab`, `shared_locked`) is isolated with its own watermark, turn markers, and `LaneMode` (`active`, `shadow`, `disabled`).
   - `ConversationLocks` serialize lanes sharing the same `(runtime_kind, conversation_id)` UUID so concurrent triggers never collide on CLI session locks.

2. **Three Headless Engine Adapters + Desktop Pull (`src/daemon/engines.rs`, `src/desktop_pull.rs`)**
   - **AGY**: Antigravity headless CLI (`--conversation`, `--model`, `--sandbox` when required, `ProcessTreeLiveness` renewal).
   - **Codex**: `codex exec --json` (`resume` / `fork` support, live streaming `item.started`/`item.completed`).
   - **Grok Build**: `grok -p --output-format stream-json` (`-r` / `--fork-session`, allowlisted `grok-*` models, post-tool text deduplication).
   - **Desktop Pull**: Persistent `0600` FIFO queue over a local Unix socket (`wait --replace`, `send`, `reply`, `progress`). Reconnects transparently across daemon restarts with exponential backoff.
   - **Cross-Engine Hot Switching**: Switching a headless lane between AGY, Codex, and Grok persists each engine's own `session_id` independently in `runtime-overrides.json` (`0600`). First switch injects bounded handoff context; switching back resumes the original session seamlessly.

3. **Clone (`分身`) Thread Lifecycle (`src/daemon/clone.rs`)**
   - `spawn`: Creates a Discord Thread under the owner bot's main channel, inherits `cwd`, `add_dirs`, `system_prompt_file`, and `trust_domain`, and runs the initial task in an isolated session.
   - `adopt`: Zero-token binding to an existing Discord Thread (or new Thread) in two modes:
     - Headless session bind (`--engine` + `--session-id`, optional `--fork` for Codex/Grok; AGY `--fork` fails closed).
     - Desktop real-time proxy bind (`--desktop-actor`), routing Thread messages to a desktop/local-peer waiter and replying via the owner bot.
   - `switch`: Hot-switches a headless clone between `agy`, `codex`, and `grok` while preserving all saved `engine_sessions`.
   - `link` / `unlink`: Explicit bilateral links enabling same-domain cross-owner clone collaboration.
   - `archive` / `revive`: Soft-archives (locks Thread, revokes links, sends summary auto-handback to owner) while keeping disk sessions intact for lossless revive.

4. **Local Structured Peer Bus & Guardrail 2.0 (`src/daemon/peer_bus.rs`, `src/collab.rs`)**
   - Routes `dispatch`, `followup`, `handback`, `escalate`, and `notify` over the local Unix socket with zero Discord bridge latency.
   - `trust_domain` isolation enforces fail-closed authorization across personal/work domains and permanently blocks `family_restricted` / `shared_room` domains.
   - Guardrail 2.0 protects against runaway loops: per-chain `max_hops` and `max_auto_turns` (independent `hop=1` dispatches do not exhaust a global counter), 60s pairwise sliding-window frequency breaker, repeated-output detection, consecutive-error escalation, owner `🟥` brake, and explicit `handback` deduplication.

5. **Zero-Token UX & Observability (`src/daemon/slash.rs`, `src/daemon/jobs.rs`, `src/live_trace.rs`, `src/daemon/trace_observer.rs`)**
   - Five ephemeral (`flags: 64`) owner-only slash commands: `/quota`, `/status`, `/model`, `/stop`, `/jobs`.
   - Tech-blue Embed `LiveTraceCard` showing live progress steps and footer heartbeat, collapsing to a single gray subtext summary line on completion.
   - Persistent `active-traces.json` (`0600`) reconciles orphan cards after daemon restart.
   - Passive `transcript.jsonl` observer (`1s stat()`) tracks background wakes while staying silent on direct desktop user prompts.
   - Activity-aware watchdog checks `waiter_online`, `in_flight`, `active_trace`, and transcript `mtime` before alerting, refreshes quota cache every 5 minutes (SWR), and cleans stale empty `.tmp*` / `batonbird-desktop-ipc-timeout-*` directories.

6. **Zero-Certificate macOS TCC Launcher (`src/bin/batonbird-shim.rs`)**
   - An unchanging minimal parent shell that spawns `batonbird-daemon` without `exec`, keeping macOS TCC Full Disk Access / Removable Volumes grants stable across hot rebuilds of the main binary.
