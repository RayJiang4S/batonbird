---
name: batonbird
description: "Install, initialize, and operate BatonBird V2 assistants, Clone Threads, persistent Steer engines, local peer bus, and optional cross-host federation. Skip ordinary chat and unrelated coding tasks."
---

# BatonBird V2 Operations Guide

Respond in the user's language. Keep tokens, private reasoning, and raw logs out of chat. Never replay a side effect after an uncertain delivery without checking status first.

## 1. Guided Initialization SOP (For New Users)

When asked to set up or initialize BatonBird:

1. **Check local environment (read-only)**: run `batonbird init --check-env --json` and report detected CLIs (`agy`, `codex`, `grok`, `security`, `launchctl`) plus the recommended starter engine.
2. **Generate `0600` starter config**: run `batonbird init --json` (default `~/.config/batonbird/daemon.json`; never overwrite existing configs unless asked).
3. **Walk the user through the 5 setup steps**:
   - **Discord Developer Portal**: create a Bot, enable **Message Content Intent**, invite it to a private server with message + thread permissions.
   - **Secrets (never paste in chat)**: macOS Keychain (`security add-generic-password -s batonbird -a assistant -w '<TOKEN>'`) or Windows Generic Credential (`batonbird:assistant`). On Windows, optional `BATONBIRD_HOME` isolates `config/`, `state/`, `tmp/`, `inbox/`, and `jobs/`; run via Task Scheduler `ONLOGON` in an interactive session (`session >= 1`), not Session 0.
   - **Edit `daemon.json`**: fill `guild`, `owner`, `bot`, `channel`, and optional `conversation` UUID / `cwd` / `quota.jobs_dir`.
   - **Validate fail-closed**: run `batonbird --offline-check <cfg>` then `batonbird --check <cfg>`.
   - **Start & verify**: run `batonbird --serve <cfg>` (on macOS, wrap LaunchAgent with the frozen `batonbird-shim` so upgrades preserve TCC grants). Test `/status`, `/quota`, `/model`, `/jobs`, `/compact`, and `/cmd`.
4. **Post-init optional recipes menu (all OFF by default — mention `⚡ Easy` items first unless the user asks for advanced multi-host or voice workflows)**:
   - `⚡ Easy` (**2 min**):
     - Emoji reaction hooks (+ `examples/hooks/apple-reminders.py`): `docs/recipes/reaction-hooks.md`
     - Zero-noise Live Cockpit status card: `docs/recipes/live-cockpit.md`
     - Trusted human delegates (`@Bot` co-operators): `docs/recipes/trusted-delegates.md`
   - `🔧 Medium` (**5–10 min**):
     - Voice STT & `[heavy_image]` / idle auto-`/compact`: `docs/recipes/voice-transcription.md`
     - Scheduled `/jobs` dashboard & `batonbird wake`: `docs/recipes/scheduled-jobs.md`
     - Multi-node federation (`same_owner` Reverse-WSS / `cross_owner_peer`): `docs/recipes/multi-node-federation.md`
   - `🚀 Advanced` (**on-demand / progressive**):
     - Assistant Teleport & Canonical IR (cross-engine/cross-node migration & lossless cold-IR backfill): `docs/recipes/teleport-and-ir.md`
     - External Voice & Text Ingress (progressive L1→L3 Action Button / Raycast / Tasker loopback webhook + optional local media retention): `docs/recipes/external-voice-ingress.md`
5. **Tiered macOS permissions**: run `batonbird permissions check` (Tier 1; never overwrite `batonbird-shim`; `--open-fda` copies its path). Only run `batonbird permissions warmup --apps <csv|all>` while at the screen if automations drive Apple apps.

## 2. Everyday Operations

- **Health, telemetry & zero-interruption upgrades**:
  - `batonbird status [--json] [--stats]` (exposes `disk_free_bytes`, `federation` listener state, `18` `runtime_stats` counters (`stt_ok`/`stt_retries`/`stt_429`/`stt_fail_open`), `last_verified_model`, and `verified_clone_models`).
  - `batonbird drain [--wait-idle <secs>] [--headless-only] [--timeout <secs>] [--cancel] [--json]` (`--headless-only` ignores external Antigravity desktop turns that survive daemon restarts while still reporting `desktop_in_flight`).
  - `batonbird shutdown [--grace <secs>] [--json] [--socket <path>]` (cooperative IPC stop honoring `0..=60s` grace, default `12s`, and persisting `restart-pending.json` symmetrically with macOS `SIGTERM`).
  - `batonbird reload [--json]` (hot-reloads `delivery.model_badge`, `routes.model_badge`, `routes.delivery`, `routes.desktop_reply_mode`, `routes.desktop_model`, `federation.display_name`, `federation.nodes[].display_name`, `local_peers`, `lifecycle_hooks`, `reaction_hooks`, `peer_bus`, `quota.jobs_dir`, `quota.disabled_pools`, `ingress.aliases`, `ingress.limits`, `ingress.echo_audio_attachment`, `ingress.default_wait_route_ms`, and `media` without restarting or editing `daemon.json`; lists structural edits in `restart_required`).
  - Compact `model_badge` (`always` default | `on_change` | `off`, no context `%`) merges into top `-# ` headers or trailing `-# <@uid>` lines; headless AGY orchestrators include resolved planner effort (`Orchestrator (Neon) · High`), while desktop stays pure. Model Drift Guard stays always-on and alerts once per unexpected model drift.
  - `batonbird delivery set <actor|all> <pull|push> [--json]` (in-memory emergency override).
  - `batonbird cockpit seen <channel_id|actor_key|clone_id|--all> [--json]` (dismiss Live Cockpit unread completions; owner checkmark reactions `✅`/`☑️`/`✔️` also clear items; never `👍`/`👌`). Multi-node (`same_owner`) Live Cockpit unifies KPIs, asks, unread completions (with remote `Mark all read` sync), equal per-node running trees, hot-reloadable node `display_name` (shared with `/jobs`), and owner-only `bb:cockpit_node:*` ephemeral drill-downs.
- **Session rotation (no restart, old session preserved read-only)**:
  - Headless: `batonbird session rotate <bot|lane|clone> [--engine <agy|codex|grok>] [--json]`.
  - Desktop (`desktop_pull`, desktop clone, or `local_peer`): `batonbird session rotate <target> [--model <m>] [--title <t>] [--handoff <text|->] [--archive-old] [--json]` (requires healthy Sidecar and idle `RUN_STATE`).
- **7 owner-only ephemeral slash commands (no `/new`)**:
  - `/status [current|all]` (context watermark; remote `/status` omits local-only `Spawn Clone`).
  - `/quota` (flat V2 bars, 5m SWR, hides stray unlogged-in binaries, honors `quota.disabled_pools`, cross-node `force: true` refresh).
  - `/model` (headless engine switches require two-step confirm; desktop routes support bidirectional timestamped LWW model switches via `USER_INPUT.created_at`; Orchestrator ACP hides non-switchable effort row).
  - `/jobs` (multi-node `same_owner` switcher, 5 views with `🔄 Refresh`, Cadence/Recent/adaptive Tier sub-filters, `🟢 T0 / 🔵 T1 / 🟣 T2` dots, generic short `engine` tags, sanitized remote entries, one-click local/remote issue dispatch, plus conditional pending `wake` items).
  - `/stop`, `/compact [focus]` (AGY headless & Codex persistent), and `/cmd <command> [prompt]` (AGY: `goal`/`plan`/`grill-me`/`boost`/`learn`; Codex persistent: `review`/`plan`).
- **Desktop / Sidecar consumer**:
  - `batonbird wait <actor> --replace` (auto-reconnects across restarts; exits with `mode: "desktop_push"` when Sidecar push is enabled).
  - `batonbird sidecar install [--name <id>] [--socket <path>] [--enable] [--json]` (hermetically pins `--socket` and `env.BATONBIRD_HOME` whenever set), `status [--json]` (includes `as_user_models`), `metadata <target> [--json]`.
  - Opt-in `desktop_reply_mode: "auto"` passes `--as-user --model=<exact_id>` strictly for human Discord messages (fails closed when unresolved), auto-delivers final desktop replies as L1 with FNV-1a anti-echo, and ignores `PLANNER_RESPONSE ERROR` auto-retries until settled.
  - In `mirror_scope: "all"` sessions, tag internal wakeup-only deferral memos with `[SILENT]` or `[NO_MIRROR]` (never suppresses human replies).
  - `batonbird hook agy-stop-guard [--socket <path>]`.
- **Messaging & members**:
  - `batonbird members <actor> [--channel <id|alias>] [--include-bots] [--refresh] [--json]` (route-scoped, zero privileged intent, 300s cache, string Snowflakes, supports `--channel shared`).
  - `batonbird send|reply <actor> [--channel <id|alias>] [--reply-to <id>] [--mention <owner|uid[,uid...]>]... [--mention-bot <uid>] [--badge-only] [--silent] --stdin` (human `--mention` max `10`, L1 `flags: 0`, decoupled from silent `--mention-bot`; `--badge-only` = L2; `--silent` = L3).
  - `batonbird progress <actor> [--for <msg_id>] --text "<step>"`.
  - Notification hygiene: mute noisy background/mirror channels with **Mute Channel** (never **Mute Server**) to hide L3 unread dots while keeping L1/L2 red badges.
- **Structured peer bus** (always use single-quoted heredoc `<<'EOF'` + `--stdin` for backticks/`$VAR`):
  - `batonbird peer send --from <src> --to <dst|node:actor> --intent <dispatch|followup|handback|escalate|notify> [--thread <id>] [--silent] --stdin`
  - `batonbird federation status [--json]` (includes `listener_bound`, `disk_free_bytes`, and sanitized peer health).
  - `peer_bus.clone_to_root_policy`: `owner_only` (default), `allowlist`, or `same_domain` (`family_restricted` / `shared_room` stay hard-locked).
- **Delayed one-shot wakes** — headless `agy acp` lanes/clones must NEVER hold native `schedule` for `> 60s`:
  - `batonbird wake add --from <actor> [--to <dst>] (--at <RFC3339> | --in <secs>) [--title "<label>"] --stdin`
  - `batonbird wake list [--actor <actor>] [--all] [--json]` / `batonbird wake cancel <id> [--json]`
- **Interactive approvals & hooks**:
  - `batonbird ask <actor> --title "<title>" (--option "<opt>" ... | --confirm [--danger]) [--body <text|->] [--timeout <secs>]`
  - `reaction_hooks` (owner-only, `extracted_title`/`extracted_text`/`jump_url` JSON stdin, optional `fail_emoji`) and `lifecycle_hooks` (`clone_archive`/`clone_revive`, optional `{"note": "..."}` receipt patch).
- **Inbound media (`media.audio`, `media.image_guard`, `media.retain_media`)**: optional `media.audio` ordered fallback (`gemini_interactions` / `openai_compatible` / shell-free `cli`), default `echo_transcript: "reply_subtext"` (L3 silent, expandable >500 chars), unified `0ms + 8s` typing keepalive + `0.8s` Owner Webhook placeholder + single `⏳` retry `PATCH` across native Discord voice and External Voice Ingress, `15s` cumulative retry sleep budget, daily quota circuit breaker (`Retry-After > 60s` -> instant Fail-Open + `min(retry_after, 3600s)` cooldown), consistent `stt_ok`/`stt_retries`/`stt_429`/`stt_fail_open` stats, and fail-open to raw `.ogg` path. Always-on `WxH` + `[heavy_image]` image header tags. Hot-reloadable `media.image_guard` (default on) scans AGY `transcript.jsonl` backward in `256 KiB` chunks (up to `8 MiB`): warns once per checkpoint at `100` images, reminds every Desktop turn at `200`, and runs 5-gate idle auto-`/compact` for headless AGY (`15m` idle, or `2m` at `>= 260`) with L3 silent receipt and `60m` failure cooldown. See `docs/recipes/voice-transcription.md`.
- **Local trace retention (opt-in, never auto-synced to cloud drives)**: `<state_dir>/ir/<actor_id>/` holds private Canonical IR history; setting `media.retain_media: true` (with optional `media.retain_dir`) asynchronously retains Discord and External Ingress media + `.transcript.json` under `<dir>/YYYY-MM-DD/` (unmounted `/Volumes/*` fails closed). Upper-layer AI must follow host compliance rules. See `docs/recipes/external-voice-ingress.md`.
- **Clone Thread lifecycle**:
  - `batonbird clone spawn --owner <bot> --name "<title>" (--engine <agy|codex|grok> [--effort <e>] | --desktop [--project-id <id>] [--mirror-desktop] [--mirror-scope <all|user_only>]) [--model <m>] [--auto-archive <60|1440|4320|10080>] --brief -`
  - `batonbird clone adopt --owner <bot> --name "<title>" [--thread-id <id>] (--engine <agy|codex|grok> --session-id <sid> [--fork] | --desktop-actor <actor>) [--mirror-desktop]`
  - `batonbird clone delivery <clone_id> <pull|push>` / `mirror <clone_id> <on|off> [--scope <all|user_only>]` / `rename <clone_id> --name "<title>"` / `switch <clone_id> --engine <agy|codex|grok> [--model <m>] [--effort <e>]` / `list [--owner <bot>] [--all]` / `link <a> <b>` / `unlink <a> <b>` / `archive <clone_id> --stdin` / `revive <clone_id>`
  - `batonbird handoff export <target> [--engine <agy|codex>] [--search <kw>] [--last <n>] [--json]`
  - **Canonical IR v1 & Teleport (`v0.23.1`)**:
    - `batonbird ir search|show|inspect <target> [--refresh]` (0-token private archive under `<state_dir>/ir/`; supports `desktop_proxy` & `local_peers` read-only). `clone switch` persists IR and discloses `L1`/`L2`/`L3` fidelity.
    - `batonbird teleport plan|run|verify|cutover|rollback|commit|status` (`same_owner` only, Zero-Secret `.batonbird/teleport.json` with optional `scripts[]`/`max_hydration_tokens`, cross-OS Preflight + Gate 4 zero-write `PYTHONUTF8=1`/import/budget smoke checks, `--allow-degraded` for `L3`, `fencing_epoch` `Standby` rollback), `backfill <src> --to <node> --target-clone <dst>` (unidirectional `desktop_proxy` or archived source -> existing active headless clone, idempotent), and offline `export|import [--attach <dst>]` (`BATONBIRD_TELEPORT_PASSPHRASE` env). See `docs/recipes/teleport-and-ir.md`.
  - Discord Thread sync: `Close Thread` = cold standby `Active`; `Lock Thread` = archive + 0-token L3 receipt; `Unlock` = lossless revive.
  - Naming fitness (`v0.24.4`): Solo bots keep `#emoji·name`; Clone Threads prefer plain-text start, `>=4` chars, distinctive prefix first, no duplicates — `THREAD_UPDATE`/`CHANNEL_UPDATE` sync live renames (pushing `<1s` `SameOwner` `TopologySync`) with silent L3 `-# ⚠️` warnings only on conflicts (single leading solo emoji never warned); CLI `clone rename` suppresses duplicate echoes. Inspect `name_warnings` or run `batonbird ingress test-header`.
- **Permissions**: `batonbird permissions check|warmup [--shim <path>] [--apps <csv|all>] [--open-fda] [--json]`.

## 3. Safety & Authority Rules

- `trust_domain` isolation is authoritative: never bypass cross-domain denials or `family_restricted` / `shared_room` locks.
- `trusted_admin_bots` defaults to `[]` (max `2`, pinned managed bot IDs only; unpinned `ADMIN` roles fail closed).
- `trusted_delegates` defaults to `[]` (max `4`, `restart_required`, explicit `@Bot`, non-restricted `private_solo` only, JSONL `acting_user` + `resource_owner` audit; delegates never `Steer`, rotate sessions, approve `ask` cards, trigger hooks, or clear Cockpit unread items).
- Peer messages over `peer_bus` or federation never substitute for direct Owner approval of high-risk actions (production deploys, destructive writes, spending, public posts).
- Confirm a stop, archive, or switch only after the CLI/daemon returns `"ok": true`.
