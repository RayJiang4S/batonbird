---
name: batonbird
description: "Install, initialize, and operate BatonBird V2 assistants, Clone Threads, persistent Steer engines, local peer bus, and optional cross-host federation. Skip ordinary chat and unrelated coding tasks."
---

# BatonBird V2 Operations Guide

Respond in the user's language. Keep tokens, private reasoning, and raw logs out of chat. Never replay a side effect after an uncertain delivery without checking status first.

## 1. Guided Initialization SOP (For New Users)

When the user asks to set up or initialize BatonBird (e.g., "Help me initialize BatonBird"):

1. **Check local environment first (read-only)**:
   Run `batonbird init --check-env --json` (or `cargo build --release --bin batonbird-daemon --bin batonbird-shim` first if `batonbird` is not installed yet).
   Summarize which CLIs were found (`agy`, `codex`, `grok`, `security`, `launchctl`) and the recommended starter engine.
2. **Generate a safe `0600` starter config** (never overwrite an existing config unless the user explicitly asks to reset):
   Run `batonbird init --json` (default `~/.config/batonbird/daemon.json`).
3. **Walk the user through the 5 setup steps clearly**:
   - **Discord Developer Portal**: Create a Bot, enable **Message Content Intent**, generate a token, and invite it to a private server with permissions to read/send messages and manage threads.
   - **macOS Keychain / Windows Credential Manager**: On macOS, have the user run `security add-generic-password -s batonbird -a assistant -w '<TOKEN>'` locally themselves; on Windows, store a Generic Credential named `batonbird:assistant` (or `batonbird/assistant`) — never ask them to paste the token into chat. On Windows, optional `BATONBIRD_HOME` isolates `config/`, `state/`, `tmp/`, `inbox/`, and `jobs/`; run the daemon via Task Scheduler `ONLOGON` in an interactive session (`session >= 1`), not as a Session 0 service. Local IPC uses Windows Named Pipes with current-user SID SDDL ACLs, and `sidecar` parses `agentapi.bat` directly to invoke `language_server*.exe` without `cmd.exe`.
   - **Fill IDs in `daemon.json`**: Replace placeholder `guild`, `owner`, `bot`, `channel`, and optional `conversation` UUID / `cwd` / `quota.jobs_dir`.
   - **Validate fail-closed**: Run `batonbird --offline-check ~/.config/batonbird/daemon.json` first, then `batonbird --check ~/.config/batonbird/daemon.json`.
   - **Start & verify**: Run `batonbird --serve ~/.config/batonbird/daemon.json` (or create a LaunchAgent at `~/Library/LaunchAgents/com.batonbird.daemon.plist`, wrapping with the frozen `batonbird-shim` binary so future `batonbird-daemon` upgrades never drop TCC grants). Ask the user to test `/status`, `/quota`, `/model`, `/compact`, and `/cmd` in Discord.
4. **Tiered macOS permissions (least privilege)**:
   - **Tier 1 (core runtime)**: Run `batonbird permissions check` (read-only) to verify the frozen `batonbird-shim` SHA-256, config workspace / `/Volumes/*` readability, and visible TCC entries. Never overwrite `batonbird-shim` during daemon upgrades. If protected directories or external volumes are needed, run `batonbird permissions warmup --open-fda` to copy `batonbird-shim`'s path and open Full Disk Access in System Settings.
   - **Tier 2 (on-demand Apple app automation)**: Only when the user's workflows actually control native apps (`calendar`, `reminders`, `messages`, `chrome`, `finder`, `system-events`, `contacts`), ask them to sit at the screen and run `batonbird permissions warmup --apps <csv>` (or `--apps all`). Probes run purely read-only through a temporary `launchd` job owned by `batonbird-shim` and clean up automatically so headless jobs never stall on invisible prompts.

## 2. Everyday Operations

- **Health, telemetry & zero-interruption drain**:
  - `batonbird status [--json] [--stats]` (includes `federation` listener state, 12 lock-free `runtime_stats` counters, `v0.16.4` backend-verified model telemetry in `lanes[].last_verified_model` and `verified_clone_models`, and desktop `Orchestrator` / `>768 KiB` reverse-scanned `transcript.jsonl` model detection in `v0.12.3`)
  - Optional **Live Cockpit (`v0.10.0`–`v0.11.3`)**: configure `"cockpit": { "bot", "channel", "include_federation": true, "debounce_secs": 5, "refresh_interval_secs": 60 }` on a dedicated `PrivateSolo` channel to maintain one self-healing, in-place Components V2 status card (`<state_dir>/cockpit.json` `0600`, 0 unread dots, 4-state Red/Amber/Blue/Green accent, persistent `24h`/max-12 **Unread Completions** inbox with Smart Auto-Read on owner replies and owner checkmark reactions `✅`/`☑️`/`✔️` — never `👍`/`👌` — plus conditional `✓ Mark all read` button `bb:cockpit_clear_recent`; `0` buttons when caught up) grouped strictly as local **main channel → subordinate Clone Threads**, with a 1-row `Idle` String Select (`bb:cockpit_browse_clones`, ephemeral clickable directory) and a separate collapsed 2-line federation summary (no internal actor lists). Pending `batonbird ask` prompts persist atomically in `<state_dir>/asks.json` (`0600`) across restarts.
  - **Notification hygiene (`v0.10.14`)**: L1 alerts only for human replies, `batonbird ask`, `escalate`, `send --mention owner`, and owner-facing failures; L2 `send --badge-only` leaves a quiet red badge; L3 internal machine-to-machine choreography (`peer_bus`/federation non-`escalate`, `clone spawn` initial brief on success, lock/archive auto-handbacks, bot-initiated collab replies, `send --mention-bot`, trace cards, mirrors, continuations, `--silent`) sets `flags: 4096` on every segment (bare `batonbird send` remains `flags: 0`). On `peer send`, `--silent` only hides the sender-channel `Dispatched to …` receipt. Mute individual background/mirror channels (**Mute Channel**, never **Mute Server**) to hide L3 unread dots while preserving L1/L2 red badges.
  - `batonbird drain [--wait-idle <secs>] [--timeout <secs>] [--cancel] [--json]` (with `--wait-idle`, keeps idle bots open until active work settles, then latches `draining: true` atomically; `status --json` and `drain --json` expose `in_flight_details` with `elapsed_secs` and `current_step`)
  - `batonbird reload [--json]` (hot-reloads safe declarative fields — `routes.delivery`, `routes.desktop_reply_mode`, `routes.desktop_model`, `local_peers`, `lifecycle_hooks`, `reaction_hooks`, `peer_bus`, `quota.jobs_dir` — in memory without restarting or writing back to `daemon.json`, listing structural edits in `restart_required`)
  - `batonbird delivery set <actor|all> <pull|push> [--json]` (pure in-memory emergency override, cleared on restart or next `reload`)
- **Persistent mid-turn `Steer`**: Codex (`app-server`) and AGY (`acp --stdio`) lanes accept follow-up messages mid-turn without cancelling active work. New headless Codex/AGY clones default to `persistent`; use `--transport one_shot` to opt out. `v0.16.4` enforces fail-closed `model_mismatch` verification across all five headless transports (`agy acp`, `agy one_shot`, `codex app-server`, `codex exec`, `grok`), and persistent AGY ACP orchestrators keep their native default planner.
- **Lossless session rotation (no restart, old session preserved read-only)**:
  - Headless (`agy`/`codex`/`grok`): `batonbird session rotate <bot|lane|clone> [--engine <agy|codex|grok>] [--json]`
  - Desktop (`desktop_pull` route, desktop clone, or enabled `local_peer`, `v0.12.0`): `batonbird session rotate <target> [--model <m>] [--title <t>] [--handoff <text|->] [--archive-old] [--json]` (requires healthy Sidecar, guards against authoritative `RUN_STATE_RUNNING`, creates the replacement conversation with a mandatory non-empty bootstrap/handoff prompt, persists inside `runtime-overrides.json`/`clones.json` without modifying `daemon.json`, and hot-rebinds observers/mirrors/`DesktopGuard`).
- **Discord slash commands (7 total, no `/new`)**: `/status [current|all]` (includes `<= 64 KiB` read-only context Token watermark), `/model`, `/quota`, `/stop`, `/jobs`, `/compact [focus]`, and `/cmd <command> [prompt]`:
  - `AGY headless` (`persistent`/`one_shot`): `/compact [focus]` supported; `/cmd` allows `goal`, `plan`, `grill-me`, `boost`, `learn`.
  - `Codex persistent` (`app-server`): `/compact` calls `thread/compact/start` (ignores custom `focus`); `/cmd` allows `review` (`uncommittedChanges` or `custom`) and `plan` (`collaborationMode`).
  - `Codex one_shot`, `Grok headless`, `desktop_pull`: `/compact` and `/cmd` fail closed (Grok headless treats `/compact` as ordinary chat; desktop users should run them inside the desktop client).
- **macOS permissions**: `batonbird permissions check [--config <path>] [--shim <path>] [--json]`, `batonbird permissions warmup [--shim <path>] [--apps <csv|all>] [--open-fda] [--json]`
- **Desktop / local-peer consumer**:
  - `batonbird wait <actor> --replace` (auto-reconnects cleanly across repeated daemon restarts; `60s` window resets after `5s` healthy hold; exits cleanly with `mode: "desktop_push"` once Sidecar push is enabled for the actor)
  - `batonbird sidecar install [--name <id>] [--enable] [--json]` / `status [--json]` / `metadata <target> [--json]` (Antigravity App Sidecar replacing `batonbird wait` via `agentapi send-message` — never `--as-user` for `peer_bus` / legacy `manual` mode; opt-in `desktop_reply_mode: "auto"` uses `--as-user --model=<exact_id>` strictly for human Discord messages without `--title` and auto-delivers the final desktop reply as L1 with claim-time FNV-1a anti-echo, anti-double-send, and silent `DesktopGuard`; `v0.16.3` resolves exact models in priority order `desktop_model` (optional hot-reloadable config on `desktop_pull` routes / `local_peers`) > `transcript.jsonl` + sibling `annotations/<cid>.pbtxt` (recovering drifted `*-tiered-*` turns), fails closed to non-`--as-user` when unresolved, and exposes `as_user_models` in `sidecar status --json` — reporting authoritative `GetConversation.runState`, and serving bidirectional `GetConversation`/`CreateConversation`/`UpdateConversation`/`GetConversationMetadata` commands; opt in per route or `local_peers` entry with `"delivery": "push"` — `local_peers[].conversation` is auto-extracted from `transcript_path` UUID when omitted — or per clone with `batonbird clone delivery <clone_id> <pull|push>`; archiving/locking a dynamic clone clears it from `sidecar.push_actors` and reviving restores it)
  - `batonbird hook agy-stop-guard [--socket <path>]` (fail-open Antigravity `Stop` hook enforcing active `batonbird wait` on `pull` actors and one-shot unreplied-owner-message checks with `continuationActive` anti-loop protection)
  - `batonbird send <actor> [--channel <id|alias>] [--reply-to <id>] [--mention <owner|uid>] [--badge-only] [--silent] --stdin`
  - `batonbird reply <actor> [--reply-to <id>] [--badge-only] [--silent] --stdin`
  - `batonbird progress <actor> [--for <msg_id>] --text "<step>"` (updates explicit or passive live trace card's ephemeral status line)
  - In `mirror_scope: "all"` desktop sessions, prefix or suffix an internal wakeup-only deferral memo with `[SILENT]` or `[NO_MIRROR]` to keep desktop history without mirroring noise to Discord (never suppresses human desktop replies).
- **Structured local peer bus** (always use single-quoted heredoc `<<'EOF'` + `--stdin` when body contains backticks or `$VAR`):
  - `batonbird peer send --from <src> --to <dst> --intent <dispatch|followup|handback|escalate|notify> [--thread <id>] --stdin`
  - `handback`, `notify`, and `escalate` close the chain and wake the initiator once.
  - Optional `peer_bus.clone_to_root_policy` (`v0.10.5`): `owner_only` (default), `allowlist` (`allow_clone_to_roots`), or `same_domain` enables 1-hop same-domain Clone Thread ↔ Root Bot messaging (cross-owner clone-to-clone still requires explicit `clone link`; `family_restricted` / `shared_room` stay hard-locked). Replies stay segmented inline up to `delivery.max_inline_chars` (default `12000`), with single large code blocks extracted separately and 0-token section TOCs on full overflow.
- **Owner reaction hooks (`reaction_hooks`, `v0.12.2`)**: 0-token JSON stdin payload preserves raw `content` and adds `extracted_title`, `extracted_text` (across Embed, Components V2 skipping interactive chrome, forwarded `message_snapshots`, and attachments), `embed_title`, `embed_description`, `attachment_names`, `referenced_title`, and `referenced_text` (with same-channel 1-hop fallback). Optional `fail_emoji` (default `None`, hot-reloadable via `batonbird reload`) reacts on failure without posting channel text.
- **Persistent one-shot delayed wake (`v0.12.1`)** — **headless `agy acp` clones/lanes must NEVER call native `schedule` for `> 60s` or overnight timers** (it blocks `end_turn` and trips `idle_timeout_schedule`); use `batonbird wake add` instead:
  ```bash
  batonbird wake add --from <actor> [--to <dst>] --in 3600 --title "Check job" --stdin <<'EOF'
  Recheck build status and hand back summary.
  EOF
  batonbird wake list [--actor <actor>] [--all] [--json]
  batonbird wake cancel <id> [--json]
  ```
  - Supports `--at <RFC3339>` (explicit offset required) or `--in <secs>` (`30s..=30d`), caps `64` global / `8` per actor, auto-cancels on `clone archive` / native Thread Lock, and lists conditionally in `/jobs` `Overview`.
- **Zero-trust cross-host federation (`v0.6.0` / `v0.8.4`, optional)**:
  - `batonbird federation status [--json]` (sanitized node reachability/health summary plus `listener_bound`, `last_bind_error`, `bind_attempts`, `rebind_count`)
  - When `--to` is `<remote_node>:<remote_actor>`, `batonbird peer send` routes over the private-network HMAC federation API using directional allowlists and one-shot `reply_token` reply-only leases (`dispatch`/`followup` outbound, single `handback` back; unsolicited reverse calls are rejected `403`). If the configured private/Tailscale `listen_addr` is unavailable at cold boot, the daemon stays online and retries binding in the background (`2s -> 5s -> 15s -> 30s`). See `docs/federation.md`.
- **Interactive prompts & approvals (`batonbird ask`)**:
  - Choice: `batonbird ask <actor> --title "<title>" --option "<opt1>" --option "<opt2>" [...] [--timeout <secs>]` (2–5 buttons, 6–25 select dropdown)
  - High-risk approval: `batonbird ask <actor> --title "<title>" --confirm [--danger] [--body <text|->] [--timeout <secs>]` (owner-only, one-shot anti-replay, wakes `<actor>`)
- **Clone Thread lifecycle**:
  - Spawn fresh (headless): `batonbird clone spawn --owner <bot> --name "<title>" --engine <agy|codex|grok> [--model <m>] [--effort <e>] [--auto-archive <60|1440|4320|10080>] --brief -` (defaults to `10080` = 7 days)
  - Spawn fresh (desktop `v0.12.0`): `batonbird clone spawn --owner <bot> --name "<title>" --desktop [--project-id <id>] [--model <m>] [--mirror-desktop] [--mirror-scope <all|user_only>] --brief -` (always passes a non-empty bootstrap `prompt` to `CreateConversation`, inherits owner `projectId`/`environmentId` when omitted, and asynchronously syncs `rename`/`archive`/`revive` annotations)
  - Rename active clone (syncs Discord Thread title & `clones.json`): `batonbird clone rename <clone_id> --name "<new_title>"`
  - Naming convention: pass a concise `--name` of 4–12 words or a short `<subject> + <action/topic>` phrase, strip filler/prefixes like `[task]` or `clone-`, and never auto-truncate `--brief`.
  - Adopt existing (zero-token):
    - Headless: `batonbird clone adopt --owner <bot> --name "<title>" [--thread-id <id>] [--auto-archive <60|1440|4320|10080>] --engine <agy|codex|grok> --session-id <sid> [--fork]` (AGY `one_shot` and Grok reject `--fork` fail-closed; AGY `persistent` acp uses `session/fork`).
    - Desktop proxy: `batonbird clone adopt --owner <bot> --name "<title>" [--thread-id <id>] [--auto-archive <60|1440|4320|10080>] --desktop-actor <actor> [--conversation <uuid>] [--transcript <path>] [--mirror-desktop] [--mirror-scope <all|user_only>]` (zero-restart dynamic registration when `--conversation` or `--transcript` is supplied; `--mirror-scope` defaults to `all`)
    - Toggle mirroring live: `batonbird clone mirror <clone_id> <on|off> [--scope <all|user_only>]`
  - Discord native Thread controls (bidirectional `THREAD_UPDATE` sync):
    - `Leave Thread`: hides into Active tray; `batonbird ask`, `--mention owner`, errors, and escalations pop it back into Joined.
    - `Close Thread` / auto-archive (`archived: true, locked: false`): cold standby — `clones.json` stays `Active`, send a message to wake.
    - `Lock Thread` (`locked: true`): auto-archives in `clones.json`, adds completion title prefix, clears bilateral links, and posts a 0-token L3 silent receipt to the parent channel (`v0.13.0`, no owner LLM wakeup; `lifecycle_hooks` still patch it). `Unlock` / reopen auto-revives and strips the prefix.
  - Switch engine (preserves all engine sessions): `batonbird clone switch <clone_id> --engine <agy|codex|grok> [--model <m>] [--effort <e>] [--handoff <text|->] [--handoff-summary]`
  - Read-only cross-engine transcript IR export (`v0.16.2`, non-restricted/non-sandbox): `batonbird handoff export <target> [--engine <agy|codex>] [--search <kw>] [--last <n>] [--json]`
  - List / Link / Unlink: `batonbird clone list [--owner <bot>] [--all]`, `link <a> <b>`, `unlink <a> <b>`
  - Archive (sends summary auto-handback, locks Thread, preserves disk sessions; mid-turn self-archive suppresses follow-up replies/error posts and uses delete-only trace cleanup so Discord never re-opens the thread): `batonbird clone archive <clone_id> --stdin`
  - Revive losslessly: `batonbird clone revive <clone_id>`
  - Optional `lifecycle_hooks` (`v0.10.11`): configure `clone_archive` / `clone_revive` hooks (`timeout_sec` in `1..=60`, default `15`) to pipe lifecycle JSON (`event`, `trigger`: `cli` | `button` | `thread_lock` | `thread_unlock`, `clone_id`, `clone_name`, `owner_bot`, `thread_id`, `parent_channel`, `trust_domain`, `summary`) to local scripts asynchronously; non-empty stdout `{"note": "..."}` (or first line, `<= 80` chars) patches the archive/unlock receipt in place. `Close Thread` cold sleep never triggers `clone_archive`.

## 3. Safety & Authority Rules

- `trust_domain` isolation is authoritative: never bypass cross-domain denials or `family_restricted` / `shared_room` locks.
- Admin permissions default to zero relaxation (`trusted_admin_bots: []`). Only opt in up to `2` explicitly pinned Discord managed bot IDs (`managed: true` + `tags.bot_id`) when a coordinator bot must hold guild `Administrator`; every host sharing the guild must explicitly opt in, and any unpinned `ADMIN` role still fails closed with structured `scope_denied` diagnostics. Audit `trusted_admin_bots` in `--offline-check`, `--check`, `status --json`, and `/v1/federation/health`.
- Trusted human delegates default to empty (`trusted_delegates: []`, max `4`, `restart_required` on reload). Each entry scopes either `all_private_solo: true` or non-empty `lanes: [...]` strictly to non-restricted `PrivateSolo` routes without degrading to `SharedLocked`. Delegates must explicitly `@Bot` (Ping-ON Reply triggers; Ping-OFF Reply stays silent), receive speaker-attributed prompt headers (and delegate-targeted `desktop_reply_mode: "auto"` replies), default to `allow_clone_threads: true`, `allow_readonly_slash: true`, and `allow_ops_slash: false`, queue behind active turns (no `Steer`), never clear Owner Live Cockpit unread items (`ClearStaleOnly`), and are permanently excluded from `batonbird ask`, `reaction_hooks`, lifecycle/destructive buttons, and collab resets/brakes. Audit `trusted_delegate_count` / `trusted_delegates` in `--offline-check`, `--check` (live non-bot member check), `status --json`, and `/v1/federation/health`.
- Peer messages over `peer_bus` cannot substitute for direct Owner approval of high-risk actions (production deploys, destructive writes, spending, public posts).
- Report blockers plainly. Confirm a stop, archive, or switch only after the CLI/daemon returns `"ok": true`.
