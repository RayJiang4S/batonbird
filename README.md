<div align="center">

<h1>BatonBird</h1>

<p><strong>Run local Codex, Antigravity (AGY), Grok Build, and desktop AI from Discord — with mid-turn Steer, 7 zero-token slash commands, and isolated Clone Threads in one ~9.8 MB Rust binary.</strong></p>

<p>
  <a href="https://github.com/RayJiang4S/batonbird/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/RayJiang4S/batonbird/ci.yml?style=flat-square&label=CI" alt="CI Status"></a>
  <a href="https://github.com/RayJiang4S/batonbird/releases/latest"><img src="https://img.shields.io/badge/version-v0.24.5-2563EB?style=flat-square" alt="Version v0.24.5"></a>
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
  <a href="#capability-panorama">Capabilities</a> ·
  <a href="#optional-power-ups">Power-Ups</a> ·
  <a href="#assistant-teleport--canonical-ir-v1">Teleport &amp; IR</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#engine-compatibility">Engine Matrix</a> ·
  <a href="#cli-reference">CLI</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

</div>

---

Terminal AI agents are great at your desk and awkward on your phone. BatonBird connects Discord directly to your local AI CLIs (**Codex**, **AGY**, **Grok Build**) and desktop sessions so you can dispatch tasks, follow live progress, steer active turns mid-flight, isolate work in Clone Threads, and mirror desktop chats — all in a single ~9.8 MB Rust binary you can run in **5 minutes**. **8 optional Power-Ups** (Teleport, Live Cockpit, Reverse-WSS Federation, External Voice Ingress, etc.) ship **disabled by default**, so Day-1 setup stays simple and zero-extra-infra.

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
curl -fsSL https://github.com/RayJiang4S/batonbird/releases/latest/download/batonbird-v0.24.5-macos-arm64.tar.gz \
  | tar -xz -C /tmp
install -m 755 /tmp/batonbird-v0.24.5-macos-arm64/batonbird-daemon ~/.local/share/batonbird/bin/batonbird-daemon
install -m 755 /tmp/batonbird-v0.24.5-macos-arm64/batonbird-shim   ~/.local/share/batonbird/bin/batonbird-shim
rm -rf /tmp/batonbird-v0.24.5-macos-arm64
ln -sf ~/.local/share/batonbird/bin/batonbird-daemon ~/.local/bin/batonbird

# 1b. Windows x64 (PowerShell): download prebuilt archive
# Invoke-WebRequest -Uri "https://github.com/RayJiang4S/batonbird/releases/latest/download/batonbird-v0.24.5-windows-x86_64.zip" -OutFile "$env:TEMP\batonbird.zip"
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

| Capability | Plain Terminal CLI | Typical Chat-Bot Wrappers | BatonBird (`v0.24.5`) |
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

<a id="capability-panorama"></a>

## Capability Panorama: Core vs. Optional Power-Ups

Start with the **5-minute Core** runtime. Everything in Tier 2 is **off by default** — turn on individual Power-Ups only when a real workflow asks for them.

### Tier 1 · Core Out-of-the-Box (5-Minute Setup, Zero Extra Infra)

1. **Multi-Engine Persistent Execution & Native `Steer`**
   - Built-in adapters for **Codex** (`app-server`, with `codex exec --json` fallback), **AGY** (`acp --stdio`, with `one_shot` fallback), and **Grok Build** (`grok -p --output-format stream-json`), backed by a declarative 15-item [`EngineCapabilities` contract](docs/engine-capabilities.md).
   - Switch engines live via `/model` or `batonbird clone switch` while preserving each engine's `session_id` independently in `runtime-overrides.json` (`0600`), and rotate overgrown sessions via `batonbird session rotate <target>` without restarting the daemon.
2. **Zero-Token Mobile Control Plane**
   - **7 owner-only ephemeral slash commands** (`flags: 64`, registered on one coordinator bot; intentionally omitting `/new` to avoid accidental memory wipes): `/status [current|all]`, `/quota`, `/model`, `/stop`, `/jobs`, `/compact [focus]`, and `/cmd <command> [prompt]`.
   - Quiet **Components V2 progress cards** that auto-delete once a reply lands, **3-tier zero-noise notifications** (L1 human push / L2 `--badge-only` / L3 `flags: 4096` machine choreography — mute individual background/mirror channels with **Mute Channel**, never **Mute Server**, to hide L3 unread dots while keeping L1/L2 red badges), streaming attachments (20 files / 25 MiB each / 100 MiB per turn), and one-tap `batonbird ask` approval cards.
   - <p align="center"><img src="docs/assets/02-zero-token-control-plane.png" alt="Zero-token /quota bars, /status context watermark, and 7 slash commands" width="100%"></p>
3. **Isolated Clone Threads & Guardrail 2.0 Local Peer Bus**
   - Full lifecycle (`spawn`, `adopt`, `rename`, `switch`, `link` / `unlink`, `archive`, lossless `revive`) with 7-day default auto-archive and bidirectional Discord `THREAD_UPDATE` sync (`Close` = cold standby, `Lock` = archive + 0-token L3 parent receipt, `Unlock` = auto-revive).
   - Structured Unix-socket peer bus (`dispatch` / `followup` / `handback` / `escalate` / `notify`) with strict `trust_domain` isolation, Guardrail 2.0 loop breakers, and scoped `batonbird members` + L1 multi-user `--mention`.
4. **Desktop Companion & Zero-Token Mirroring**
   - Connects Antigravity desktop conversations via `desktop_pull` (`batonbird wait --replace` auto-reconnect) or official Sidecar `desktop_push` (no polling, optional `desktop_reply_mode: "auto"` single-write bridge, desktop Clone Threads, and lossless desktop rotation).
   - Opt-in `mirror_desktop_turns: true` mirrors direct desktop prompts and final replies to Discord at zero extra token cost, starting strictly at EOF with built-in secret/path redaction.
5. **Single-Binary Cross-Platform Reliability**
   - Frozen **`batonbird-shim`** preserves macOS TCC grants across daemon upgrades; native **Windows PAL** provides Named Pipes, Job Objects, Credential Manager, and `BATONBIRD_HOME` isolation.
   - Smooth upgrades with `drain --headless-only`, cooperative cross-platform `batonbird shutdown [--grace <secs>]`, `[SYSTEM_RECOVERY]` auto-replay, restart-free `batonbird reload`, 16 MiB in-place log rotation, and `status --stats` telemetry.

<a id="optional-power-ups"></a>

### Tier 2 · Optional Power-Ups (Default OFF — Enable Only What You Need)

| Power-Up | What it solves | Setup & Prerequisites | Guide |
| :--- | :--- | :--- | :--- |
| **Emoji Reaction Hooks** | Zero-token emoji triggers (+ `examples/hooks/apple-reminders.py`) | `⚡ Easy · 2 min (local script)` | [`docs/recipes/reaction-hooks.md`](docs/recipes/reaction-hooks.md) |
| **Live Cockpit** | Single zero-noise status card with Smart Auto-Read & multi-node view | `⚡ Easy · 2 min (1 private channel)` | [`docs/recipes/live-cockpit.md`](docs/recipes/live-cockpit.md) |
| **Trusted Human Delegates** | Explicit `@Bot` co-operators with `acting_user` audit trail | `⚡ Easy · 2 min (config only)` | [`docs/recipes/trusted-delegates.md`](docs/recipes/trusted-delegates.md) |
| **Voice STT & Image Pressure Guard** | High-accuracy Discord voice STT, `[heavy_image]` tags & 0-token idle auto-`/compact` | `🔧 Medium · 5 min (STT key / CLI)` | [`docs/recipes/voice-transcription.md`](docs/recipes/voice-transcription.md) |
| **Scheduled `/jobs` & One-Shot Wakes** | Multi-node `/jobs` dashboard & persistent `batonbird wake` | `🔧 Medium · 5 min (jobs dir)` | [`docs/recipes/scheduled-jobs.md`](docs/recipes/scheduled-jobs.md) |
| **Multi-Node Federation** | Zero-inbound-port `same_owner` Reverse-WSS & zero-trust `cross_owner_peer` | `🔧 Medium · 10 min (2nd host + Tailscale/WSS)` | [`docs/recipes/multi-node-federation.md`](docs/recipes/multi-node-federation.md) |
| **Assistant Teleport & Canonical IR v1** | Cross-engine & cross-OS Clone migration (`.bbtp`) + lossless cold-IR `backfill` | `🚀 Advanced · On-demand (cross-engine / 2nd host)` | [`docs/recipes/teleport-and-ir.md`](docs/recipes/teleport-and-ir.md) |
| **External Voice Ingress & Local Media Retain** | Hardware Action Button / Raycast / Tasker voice & text ingress + local archive | `🚀 Advanced · Progressive L1→L3 (STT + proxy/Shortcuts)` | [`docs/recipes/external-voice-ingress.md`](docs/recipes/external-voice-ingress.md) |

---

## Assistant Teleport & Canonical IR v1

*Optional Power-Up — move long-lived Clone Threads across engines (`AGY` / `Codex` / `Grok`) and operating systems (`macOS` ↔ `Windows`) without losing decisions, SOPs, tool evidence, or live progress:*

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

- **Zero-runtime-tax Canonical IR v1**: extracts on demand into private `<state_dir>/ir/<actor_id>/` (`0700`/`0600`, never in `cwd`), stripping nested handoff envelopes and prioritizing conversation turns over oldest tool summaries.
- **Transparent `L1`/`L2`/`L3` fidelity (no silent downgrades)**: `L2` carries full redacted semantic evidence into a clean target session; `L3` summary fallback fails closed unless `--allow-degraded` is passed.
- **Zero-Secret Manifest & cross-OS Gate 4**: `.batonbird/teleport.json` checks secret slot existence only, scans scripts for POSIX/Windows pitfalls and input budgets, and runs zero-write smoke probes before cutover.
- **Unidirectional `desktop_proxy` extraction & idempotent `backfill`**: extract read-only IR from active/archived desktop sessions and merge into an active headless clone without touching active workspaces.

See [`docs/recipes/teleport-and-ir.md`](docs/recipes/teleport-and-ir.md) for `.batonbird/teleport.json` examples, rollback/commit flows, and air-gapped `.bbtp` exports.

### External Voice Ingress *(Optional Power-Up · Progressive L1 → L3)*

*Disabled by default — turn on one level at a time only when you want a hardware voice button (iPhone Action Button, Raycast, or Android Tasker) feeding your Discord channels:*

- **Level 1 · Minimal Quick Voice/Text (`~5 min`)**: loopback-only `POST /v1/ingress/voice|text` + STT + `curl`/Raycast/Action Button → default channel or spoken `voice_prefix` → silent L3 Owner Webhook echo + L1 mobile push reply.
- **Level 2 · Mobile Context-Aware OCR & Live Rename Guard (`+5 min`)**: optional Apple Shortcuts top-12% Vision OCR (`screen_header`) + Strategy Y redirects, zero-config `THREAD_UPDATE` / `CHANNEL_UPDATE` live rename sync with silent L3 `-# ⚠️` conflict hints, `batonbird ingress test-header` dry-run CLI, and optional local `media.retain_media`.
- **Level 3 · Multi-Host Federated Voice (`+5 min`)**: route from one button straight to `same_owner` Reverse-WSS remote channels and active remote Clone Threads (`<1s` rename sync, `4 MiB` audio cap, strict retention isolation, zero public spoke ports).

Follow the progressive ladder in [`docs/recipes/external-voice-ingress.md`](docs/recipes/external-voice-ingress.md). For full release-by-release history, see [`CHANGELOG.md`](CHANGELOG.md).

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

<a id="cli-reference"></a>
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

# External Voice Ingress dry-run header probe (optional)
batonbird ingress test-header [<ocr_text>] [--stdin] [--token <id>] [--json]
```

</details>

---

## Development & Verification

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
TMPDIR=/tmp cargo test -- --test-threads=4
```

The test suite includes **680+ offline unit tests** (684 macOS/Linux/Windows lib tests + 3 `batonbird-shim` tests) covering protocol state machines, Sidecar bidirectional commands, Reverse-WSS and loopback federation attack/defense cases, Canonical IR v1 and end-to-end Teleport (including `backfill` and `desktop_proxy` extraction), cooperative shutdown IPC, media STT fallback, live Gateway rename sync & naming lint, scoped member lookup, multi-node `/jobs`, streaming attachments, redaction, and safe log rotation.

## Roadmap

- [x] Prebuilt `macos-arm64` & `windows-x86_64` release artifacts
- [ ] Homebrew formula
- [x] Showcase visuals for live trace cards, mid-turn `Steer`, 0-token `/quota` & `/status`, and architecture
- [ ] 20s GIF demo of live mid-turn `Steer`
- [ ] Pluggable desktop transcript observer for Codex desktop `rollout-*.jsonl`
- [ ] Additional community locales (`ja`, `ko`, `de`) via zero-dependency `src/i18n.rs`

## Contributing & License

Pull requests and bug reports are welcome — see [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`CHANGELOG.md`](CHANGELOG.md). Released under the [MIT License](LICENSE).
