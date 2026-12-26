# BatonBird · 接力鸟

[简体中文](README.zh-CN.md) · [Architecture](docs/architecture.md) · [Daemon](docs/daemon.md) · [Collab](docs/collab.md) · [Federation](docs/federation.md) · [Shim](docs/shim.md) · [Skill](skills/batonbird/SKILL.md) · [MIT](LICENSE)

A compact, fail-closed single-process Rust router that turns Discord into a transparent control plane for local AI CLIs (**AGY**, **Codex**, **Grok Build**) and desktop AI sessions.

```text
                       ┌─────────────────────────────────────────────┐
                       │                   Discord                   │
                       │  1:1 Channels · Clone Threads · /Slash      │
                       └──────────────────────┬──────────────────────┘
                                              │ Gateway WSS + REST (TLS)
                       ┌──────────────────────▼──────────────────────┐
                       │              batonbird-daemon               │
                       │  Multi-Bot Pool · Trust-Domain Isolation    │
                       │  0-Token /Slash · Components V2 Live Trace  │
                       │  Local Peer Bus · Guardrail 2.0 · Watch     │
                       └──────┬───────────────┬──────────────┬───────┘
                              │               │              │
              ┌───────────────▼──┐  ┌─────────▼───────┐  ┌───▼───────────────┐
              │ Headless Engines │  │  Desktop Pull   │  │   Local Peers     │
              │ AGY · Codex ·    │  │  0600 FIFO +    │  │ Channel-less      │
              │ Grok Build CLIs  │  │  Unix Socket    │  │ worker queues     │
              └──────────────────┘  └─────────────────┘  └───────────────────┘
```

## Highlights (V2)

- **Single Rust Daemon, Multi-Bot Routing**: Host multiple Discord bots in one lightweight process with independent Keychain credentials, Gateway TLS connections, per-lane watermarks, and `ConversationLocks` serialization.
- **3 Headless Engines + Hot Switching**: Native adapters for **AGY**, **Codex** (`codex exec --json`), and **Grok Build** (`grok -p --output-format stream-json`). Switch engines live via `/model` or `batonbird clone switch` with bounded handoff memory while keeping each engine's session ID intact.
- **7 Zero-Token Ephemeral Slash Commands** (intentionally no `/new` to avoid clone confusion or accidental memory resets):
  - `/quota` — colored 10-block bars for AGY (Gemini + Claude/GPT), Codex (live `app-server`), and Grok (native POSIX PTY `/usage`) with SWR 5-minute keepalive.
  - `/status [current|all]` — live model, session state, **0-Token context Token watermark** (`<= 64 KiB` read-only transcript tail), uptime, pool balance, and an embedded `🧬 Spawn Clone` modal button on main solo channels.
  - `/model` — zero-parameter Embed card for headless model/effort/engine switching (read-only for desktop lanes).
  - `/stop` — interrupts active turns or triggers owner brake.
  - `/jobs` — multi-dimensional dashboard over local scheduled jobs (`quota.jobs_dir` or `BATONBIRD_JOBS_DIR`) with one-click owner troubleshooting dispatch.
  - `/compact [focus]` — owner-only native session compaction on idle private 1:1 channels and active clone threads, reporting before/after context watermarks.
  - `/cmd <command> [prompt]` — owner-only native engine command runner with per-channel dynamic autocomplete strictly filtered by the active engine.

### Slash Command Engine Compatibility Matrix

| Mode / Engine | `/status` Context Watermark | `/compact [focus]` | `/cmd <command> [prompt]` |
| --- | --- | --- | --- |
| **AGY Headless** (`persistent` / `one_shot`) | ✅ `input + cache_read` | ✅ Native `/compact [focus]` + checkpoint report | ✅ `goal`, `plan`, `grill-me`, `boost`, `learn` |
| **Codex Persistent** (`app-server`) | ✅ `last_token_usage / window` | ✅ Native `thread/compact/start` (`focus` ignored) | ✅ `review` (`uncommittedChanges` / `custom`), `plan` (`collaborationMode`) |
| **Codex OneShot** (`codex exec`) | ✅ `last_token_usage / window` | ❌ Requires `persistent` | ❌ Requires `persistent` |
| **Grok Headless** (`grok -p`) | ➖ Omitted | ❌ Fail-closed (CLI treats as chat) | ❌ Fail-closed |
| **Desktop Pull** (`desktop_pull`) | ✅ `input + cache_read` | ❌ Run in desktop UI | ❌ Fail-closed |
- **Transparent Live Progress Cards (`v0.7.0`)**: Components V2 Live Trace Cards (`0x3498DB`, `IS_COMPONENTS_V2`) with explicit `Idle → Active → Waiting → Completed / Stale` state machine — async subagent/background waits show ephemeral status (`⏳ Waiting for subagent…`), stay on one continuous card across callbacks, accept `batonbird progress <actor> --text "..."` (`--for` optional, routed to explicit or passive cards), and honestly collapse to timed-out subtext after 10m idle instead of faking completion. Restart-safe via `active-traces.json` (`0600`).
- **3-Tier Discord Badge Notifications (`v0.7.0`)**: L1 human reply segment 0 uses native `replied_user: true` (zero `@owner` clutter; toggleable via `notify_replied_user`), while `batonbird ask` (main channels & Clone Threads), failure/escalation cards, and `send --mention owner` use a subtle bottom `-# <@owner>` line; L2 `send --badge-only` pairs `flags: 4096` with `-# <@owner>` for quiet icon badges; L3 progress cards, continuations, and `--silent` stay strictly silent with zero badges.
- **Clone (`分身`) Thread Lifecycle**: `spawn`, `adopt` (existing Threads, headless sessions with `--fork` on Codex/Grok, or desktop proxies), `switch`, `link` / `unlink`, `archive` (adds `✅ ` prefix, locks Thread, sends auto-handback summary), and lossless `revive` (restores clean title). Defaults to 7-day auto-archive (`10080` mins; configurable via `--auto-archive <60|1440|4320|10080>`). Bidirectional Discord `THREAD_UPDATE` sync treats `Close Thread` as cold standby (`Active`), `Lock Thread` as archive + owner handback, and `Unlock` as auto-revive. `batonbird ask`, `--mention owner`, errors, and escalations mention `<@owner>` inside Clone Threads so left threads pop back into Joined.
- **Structured Local Peer Bus & Guardrail 2.0**: Fast Unix-socket inter-agent messaging (`dispatch` / `followup` / `handback` / `escalate` / `notify`) with `trust_domain` isolation, per-chain hop/turn limits (independent tasks never exhaust a global cap), 60s ping-pong breaker, repeated-output detection, explicit `handback` deduplication, and owner `🟥` brake.
- **Mobile Zero-Typing Interactions (V2.3)**: Restrained one-tap `📦 Archive Clone` button on clone completion (`[完结]` / active `handback`), unified `batonbird ask` choice/approval cards (owner-only, one-shot anti-replay, TTL), `/status` native Spawn Clone Modal, and generic 0-token `reaction_hooks` (owner-only emoji → local script stdin JSON → `ack_emoji`, e.g., Apple Reminders / Notion / Todoist / Webhook).
- **Zero-Trust Cross-Host Federation (`v0.6.0`, optional)**: Connect separate daemons over loopback, RFC1918 LAN, or Tailscale (`100.64/10`) with mutual HMAC-SHA256 authentication, nonce replay protection, directional actor allowlists, and one-shot `reply_token` reply-only leases (default disabled; see [`docs/federation.md`](docs/federation.md)).
- **Zero-Certificate macOS TCC Helper**: Optional `batonbird-shim` parent shell preserves macOS Removable Volumes / Full Disk Access grants across hot rebuilds of `batonbird-daemon`.

## Getting Started (Pick One)

### Option 1: AI-Guided Setup (Recommended)

Install [`skills/batonbird/SKILL.md`](skills/batonbird/SKILL.md) into your AI coding assistant (Codex, Antigravity, Claude Code, etc.), then say:

> "Help me initialize BatonBird" (or `帮我初始化 BatonBird`)

Your assistant will run `batonbird init --check-env --json`, walk you through the Discord Developer Portal checklist, store tokens securely in Keychain (never echoing secrets), configure IDs, verify with `--offline-check` / `--check`, and start your first bot.

### Option 2: 5-Minute Manual Quick Start

```sh
# 1. Build release binaries
cargo build --release --bin batonbird-daemon --bin batonbird-shim
mkdir -p ~/.local/share/batonbird/bin ~/.local/bin
cp target/release/batonbird-daemon ~/.local/share/batonbird/bin/batonbird-daemon
cp target/release/batonbird-shim   ~/.local/share/batonbird/bin/batonbird-shim
ln -sf ~/.local/share/batonbird/bin/batonbird-daemon ~/.local/bin/batonbird

# 2. Probe local CLIs and generate a 0600 starter config
batonbird init

# 3. Store your Discord Bot token in macOS Keychain
security add-generic-password -s batonbird -a assistant -w '<YOUR_BOT_TOKEN>'

# 4. Fill guild / owner / bot / channel IDs in ~/.config/batonbird/daemon.json, then verify
batonbird --offline-check ~/.config/batonbird/daemon.json
batonbird --check         ~/.config/batonbird/daemon.json

# 5. Start the daemon and try /status, /quota, and /model in Discord
batonbird --serve ~/.config/batonbird/daemon.json
```

## macOS Tiered Permissions

BatonBird follows a least-privilege two-tier model on macOS:

- **Tier 1 — Core Runtime (required)**: Store your Discord Bot Token in macOS Keychain, and keep workspace/external-volume access working across upgrades by launching `batonbird-daemon` via the frozen **`batonbird-shim`** parent binary (`~/.local/share/batonbird/bin/batonbird-shim`). Never overwrite `batonbird-shim` when upgrading `batonbird-daemon` — its unchanging signature preserves macOS TCC grants (Removable Volumes / Full Disk Access). If your assistant reads protected folders or `/Volumes/*`, grant **Full Disk Access** once to `batonbird-shim` (`batonbird permissions warmup --open-fda` copies its path and opens System Settings).
- **Tier 2 — Native App Automation (on-demand)**: Only if your agent controls Apple apps (`calendar`, `reminders`, `messages`, `chrome`, `finder`, `system-events`, `contacts`), run `batonbird permissions warmup --apps <list>` while looking at the screen. It triggers official macOS Allow dialogs via a temporary one-shot `launchd` job owned by `batonbird-shim` (running purely read-only probes — never modifying data or sending messages) so background tasks never hang on invisible prompts.

## Common CLI Commands

```sh
# Health & initialization
batonbird --version
batonbird init [--output <path>] [--check-env] [--force] [--json]
batonbird status [--json] [--stats]
batonbird permissions check [--config <path>] [--shim <path>] [--json]
batonbird permissions warmup [--shim <path>] [--apps <csv|all>] [--open-fda] [--json]

# Desktop-pull & local-peer consumers
batonbird wait <actor> [--replace] [--timeout <secs>]
batonbird send <actor> [--channel <id|alias>] [--reply-to <id>] [--mention-bot <uid>] [--silent] [--plain] [--stdin|--text <str>]
batonbird reply <actor> [--channel <id|alias>] [--reply-to <id>] [--mention-bot <uid>] [--silent] [--plain] [--stdin|--text <str>]
batonbird progress <actor> --for <msg_id> --text <str>

# Interactive prompts & approvals
batonbird ask <actor> --title "<title>" [--option "<o>" ... | --confirm [--danger]] [--body <text|->] [--timeout <secs>]

# Structured local peer bus & optional cross-host federation
batonbird peer send --from <src> --to <dst|node:actor> --intent <dispatch|followup|handback|escalate|notify> [--thread <id>] (--body <text>|--stdin) [--silent]
batonbird federation status [--json]

# Clone (分身) Thread lifecycle
batonbird clone spawn --owner <bot> --name "<title>" --engine <agy|codex|grok> [--model <m>] [--effort <e>] [--auto-archive <60|1440|4320|10080>] --brief <text|->
batonbird clone adopt --owner <bot> --name "<title>" [--thread-id <id>] [--auto-archive <60|1440|4320|10080>] (--engine <agy|codex|grok> --session-id <sid> [--fork] | --desktop-actor <actor>)
batonbird clone switch <clone_id> --engine <agy|codex|grok> [--model <m>] [--effort <e>]
batonbird clone list [--owner <bot>] [--all]
batonbird clone link <clone_a> <clone_b>
batonbird clone unlink <clone_a> <clone_b>
batonbird clone archive <clone_id> [--summary <text>|--stdin]
batonbird clone revive <clone_id>
```

## Development & Verification

```sh
cargo fmt --check
cargo clippy --offline --all-targets -- -D warnings
cargo test --offline
```

## License

MIT — see [LICENSE](LICENSE).
