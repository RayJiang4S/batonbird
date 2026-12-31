# Recipe: Scheduled Jobs Dashboard (`/jobs`) & Delayed Wakes

Browse your local and `same_owner` remote scheduled-job JSON inventory directly inside Discord with `/jobs` — zero LLM tokens, triple cadence/recency/adaptive tier sub-filters, tier indicators (`🟢 T0 / 🔵 T1 / 🟣 T2`), generic short `engine` tags, and one-click owner dispatch to investigate failing jobs.

For one-off reminders or delayed follow-ups inside a running assistant, pair `/jobs` with persistent `batonbird wake`.

## 1. Configure `quota.jobs_dir`

Point `quota.jobs_dir` to a directory containing JSON job definitions (hot-reloadable via `batonbird reload`, or overridden via `BATONBIRD_JOBS_DIR`):

```json
"quota": {
  "jobs_dir": "/absolute/path/to/jobs",
  "disabled_pools": []
}
```

### Job JSON Fields Read by `/jobs`

Job definitions live in `<jobs_dir>/jobs/*.json`, each containing an optional file-level `owner` and a `jobs` array:

```json
{
  "owner": "assistant",
  "jobs": [
    {
      "id": "nightly-backup",
      "title": "Nightly backup check",
      "owner": "assistant",
      "enabled": true,
      "tier": "T0",
      "engine": "local-script",
      "cron": "0 3 * * *"
    }
  ]
}
```

Optional run results live in `<jobs_dir>/state/last-run.json`, keyed by job `id`:

```json
{
  "nightly-backup": {
    "status": "ok",
    "timestamp": "2026-12-30T03:00:00Z",
    "rc": 0,
    "log": "/absolute/path/to/local.log"
  }
}
```

Notes:
- `engine` is sanitized to a short alphanumeric/hyphen/underscore label (up to 16 chars) so `/jobs` never hardcodes vendor names.
- Remote `same_owner` federation nodes share only sanitized job entries (`log` paths are stripped) and support one-click remote dispatch when the Hub operator picks a failing job.
- `cross_owner_peer` nodes remain completely isolated and never appear in the `/jobs` node switcher.

## 2. Sub-Filters in Discord `/jobs`

- **Node Switcher** (shown automatically when `same_owner` peers are configured): `All` or a specific node.
- **5 Views**: `Overview`, `Cadence`, `Recent`, `Tier`, `Issues` (plus a compact `🔄 Refresh` header accessory).
- **Cadence sub-filters**: `All`, `Frequent`, `Daily`, `Weekly`, `Monthly/Long`.
- **Recent sub-filters**: `All`, `Today`, `3d`, `7d`, `Older/New`.
- **Tier sub-filters (`v0.23.2`)**: `All`, `🟢 T0 (N)`, `🔵 T1 (N)`, `🟣 T2 (N)` (plus adaptive `⚪ Other (N)` when custom tiers exist or are selected).

## 3. One-Shot Delayed Wakes (`batonbird wake`)

Headless `agy acp` lanes and clones should use `batonbird wake add` instead of long native timers (`> 60s`), which hold `end_turn` open and trip `idle_timeout_schedule`:

```sh
batonbird wake add --from assistant --in 3600 --title "Recheck build" --stdin <<'EOF'
Check the build outcome and send a concise summary.
EOF

batonbird wake list [--actor assistant] [--all] [--json]
batonbird wake cancel <id> [--json]
```

Pending wakes appear automatically at the bottom of `/jobs` → `Overview` while non-empty, and are cancelled automatically if the target Clone Thread is archived or locked.

## 4. Verify

```sh
batonbird reload --json
```

Run `/jobs` in Discord, verify counts and sub-filters, and test `/quota` (tip: set `"quota": { "disabled_pools": ["codex"] }` on hosts where a CLI binary exists without an active login).
