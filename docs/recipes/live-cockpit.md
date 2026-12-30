# Recipe: Zero-Noise Live Cockpit Dashboard

Maintain a single self-healing Components V2 status card in a dedicated private channel — **0 unread dots, 0 push notifications, and 0 `PATCH` calls while idle**.

At a glance from your phone, Live Cockpit shows:
- Semantic 4-state accent color (Red = fault / pending approval, Amber = attention, Blue = running, Green = idle).
- Active **main channel → subordinate Clone Thread** hierarchy with clickable jump links (`<#channel_id>` / `<#thread_id>`) and live timers.
- Persistent `24h` / max `12` **Unread Completions** inbox with Smart Auto-Read (clears when you reply, react with `✅`/`☑️`/`✔️`, or click `✓ Mark all read`).
- Collapsible **Idle** overview covering local and `same_owner` remote nodes, plus a separate collapsed **Federation** health summary.

## 1. Prerequisites

- Create a dedicated private Discord channel visible **only** to your `owner` user and your chosen coordinator `bot`.
- Do **not** bind that channel in `routes` — compilation rejects route conflicts (`cockpit_channel_conflict`) and restricted/shared channels (`cockpit_channel_forbidden`).

## 2. Configure `daemon.json`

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

Key behaviors:
- State persists atomically in `<state_dir>/cockpit.json` (`0600`) and pending `batonbird ask` approvals persist in `<state_dir>/asks.json` (`0600`).
- If the card message is deleted (`404`), BatonBird recreates it automatically without duplicating on transient errors.
- Business content is hashed before rendering the `Updated <t:{epoch}:R>` footer so idle ticks make **0** Discord API edits.

## 3. Notification Hygiene Tip

Discord's `SUPPRESS_NOTIFICATIONS` (`4096`) flag prevents push banners but still renders unread channel dots. On mobile, mute noisy background or mirror channels individually (**Mute Channel**, never **Mute Server**) to hide L3 unread dots while keeping 100% of L1 replies and L2 red mention badges.

## 4. Verify & Operate

```sh
batonbird --offline-check ~/.config/batonbird/daemon.json
batonbird --check         ~/.config/batonbird/daemon.json
# Dismiss an unread completion manually if desired:
batonbird cockpit seen <channel_id|actor_key|clone_id|--all> [--json]
```
