# Zero-Trust Cross-Host Federation

BatonBird supports optional, fail-closed, unidirectional cross-host federation
between independent `batonbird-daemon` nodes over private networks (loopback,
RFC1918 LAN, or Tailscale CGNAT `100.64.0.0/10`).

When `"federation"` is omitted or `"enabled": false`, no HTTP listener starts
and single-host behavior is completely unchanged.

## Security Model

1. **Private-Network Binding Hard Guard**:
   `listen_addr` MUST be a loopback (`127.0.0.0/8`, `::1`), RFC1918
   (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), or Tailscale CGNAT
   (`100.64.0.0/10`) address. Wildcard binds (`0.0.0.0`, `[::]`) and public IPs
   are rejected at config validation (`--offline-check` and startup).
   When a valid private/Tailscale `listen_addr` is not yet assigned at cold boot
   or temporarily drops during network churn, `batonbird-daemon` keeps Discord
   and local IPC running and retries binding in the background with exponential
   backoff (`2s → 5s → 15s → 30s` cap). Both `batonbird status --json` and
   `batonbird federation status --json` expose `listener_bound`,
   `last_bind_error`, `bind_attempts`, and `rebind_count` (and
   `GET /v1/federation/health` includes `rebind_count`).
2. **Mutual HMAC-SHA256 Authentication & Anti-Replay**:
   Every request (`POST /v1/federation/dispatch`, `POST /v1/federation/reply`,
   `GET /v1/federation/health`) carries:
   - `X-BB-Node`: registered peer `node_id` (`[a-z0-9][a-z0-9_-]{0,31}`)
   - `X-BB-Timestamp`: Unix epoch seconds (`|now - ts| <= max_clock_skew_secs`, default `60s`)
   - `X-BB-Nonce`: 16-byte random hex (`32` hex chars; checked against a bounded cache with TTL `>= 2 * max_clock_skew_secs` **after** HMAC verification)
   - `X-BB-Signature`: hex `HMAC-SHA256(secret, "{METHOD}\n{PATH}\n{node}\n{ts}\n{nonce}\n{sha256_hex(body)}")` verified in constant time via `ring::hmac::verify`
   - Any clock skew, unknown node, bad signature, or replayed nonce returns `401 Unauthorized`. Bodies larger than `max_body_bytes` (default `131072`) return `413 Payload Too Large`. Chunked transfer encoding is rejected (`400`).
3. **Directional Actor Allowlists**:
   - Initiator checks `allow_outbound_to: [{ from_actor, to_actor }]` before sending `dispatch` or `followup`.
   - Receiver checks `allow_inbound_from: [{ from_actor, to_actor }]` and rejects unauthorized senders/targets with `403 Forbidden`.
   - Actors in `family_restricted` / `shared_room` domains are permanently forbidden from participating in federation.
4. **One-Shot `reply_token` Reply-Only Leases**:
   - On `dispatch` or `followup`, the initiator generates a 32-byte random `reply_token` via `SystemRandom`, stores **only `SHA-256(reply_token)`** plus binding metadata (`thread_id`, `remote_node`, `expected_remote_actor`, `local_initiator_actor`, `expires_epoch`, `remaining_replies: 1`) in `<state_dir>/federation/leases.json` (`0600`), and sends the token to the receiver.
   - The receiver stores the grant in `<state_dir>/federation/inbound_replies.json` (`0600`) and delivers `[FEDERATED_DISPATCH | from=<node>:<actor> | intent=... | thread=<tid> | reply_only=1]`.
   - When the receiver executes `batonbird peer send --from <self> --to <node>:<actor> --intent handback --thread <tid> --stdin`, it uses that grant against `POST /v1/federation/reply`.
   - The initiator atomically validates the SHA-256 hash, thread, remote node/actor, local target, and expiry, **consumes and deletes the lease immediately**, and wakes the local initiator with `[FEDERATED_REPLY | from=<node>:<actor> | thread=<tid>]`. Any replay or expired token receives `403 Forbidden`.
   - Unsolicited reverse `dispatch`, `notify`, or `escalate` without an allowlist rule fails closed (`403` / local refusal).
5. **Sanitized Health Probe (`GET /v1/federation/health`)**:
   Requires HMAC authentication and returns only:
   ```json
   {
     "ok": true,
     "node_id": "host-b",
     "version": "0.22.0",
     "uptime_secs": 3600,
     "healthy": true,
     "disk_free_bytes": 107374182400,
     "bots_online": 2,
     "bots_total": 2,
     "desktop_waiters_online": 1,
     "desktop_waiters_total": 1,
     "offline_waiters": [],
     "degraded_lanes": []
   }
   ```
   No conversations, messages, file paths, or business payloads are ever exposed.
   `offline_waiters` reuses the daemon's active-trace/transcript check to avoid
   false alarms during busy turns.

   **Centralized Ops Alerting (Pull Model)**:
   Edge hosts can silence local technical alerts in business channels while
   still running tmp cleanup and quota keepalive:
   ```json
   "watchdog": {
     "notify_discord": false
   }
   ```
   The central ops host routes local and federated node health alerts (including
   dead-man unreachable detection after 3 minutes of hysteresis) to a single
   channel:
   ```json
   "watchdog": {
     "notify_discord": true,
     "infra_actor": "ops-bot"
   }
   ```
6. **Authority Boundary**:
   Federated messages never substitute for local Owner approval of high-risk actions (production deploys, destructive writes, spending, public posts).

## Configuration Example

### Host A (Initiator: `lead-main` → `host-b:coordinator`)

```json
"federation": {
  "enabled": true,
  "node_id": "host-a",
  "listen_addr": "100.64.0.10:18790",
  "keychain_service": "batonbird-federation",
  "default_reply_ttl_secs": 1800,
  "max_clock_skew_secs": 60,
  "max_body_bytes": 131072,
  "nodes": [
    {
      "node_id": "host-b",
      "base_url": "http://100.64.0.20:18790",
      "keychain_account": "host-b-shared-secret",
      "allow_outbound_to": [
        { "from_actor": "lead-main", "to_actor": "coordinator" }
      ],
      "allow_inbound_from": []
    }
  ]
}
```

### Host B (Worker: accepts `host-a:lead-main` → `coordinator`, reply-only back)

```json
"federation": {
  "enabled": true,
  "node_id": "host-b",
  "listen_addr": "100.64.0.20:18790",
  "keychain_service": "batonbird-federation",
  "default_reply_ttl_secs": 1800,
  "max_clock_skew_secs": 60,
  "max_body_bytes": 131072,
  "nodes": [
    {
      "node_id": "host-a",
      "base_url": "http://100.64.0.10:18790",
      "keychain_account": "host-a-shared-secret",
      "allow_outbound_to": [],
      "allow_inbound_from": [
        { "from_actor": "lead-main", "to_actor": "coordinator" }
      ]
    }
  ]
}
```

> Note: In test/container environments without macOS Keychain, a node entry may specify `"secret_env": "MY_FED_SECRET"` instead of `"keychain_account"`. Secrets must be at least 16 bytes.

## Zero-Interruption Dual-Host Upgrade SOP (`v0.8.0`)

Upgrading multiple federated hosts without cutting off in-flight work:

1. **Stage binaries atomically** on both hosts (never overwrite `batonbird-shim`).
2. **Host A (primary)** → run `batonbird drain --timeout 180` (pauses intake,
   returns HTTP `503` for new inbound federation dispatches, waits for active
   turns to finish, and latches draining). On exit `0`, run `launchctl kickstart -k`
   and verify `batonbird status --json` reports `healthy: true`.
3. **Host B (peer)** → repeat `batonbird drain --timeout 180` →
   `launchctl kickstart -k` → verify `healthy: true` and `draining: false`.
4. **Verify federation**: run `batonbird federation status` on Host A and confirm
   both nodes report `reachable: true`, `healthy: true`, and the target version.

> Note: When upgrading *from* `v0.7.3` or earlier (before `batonbird drain`
> existed), wait for `batonbird status --json` to show `idle: true` before the
> first restart. Every subsequent upgrade uses `batonbird drain`.

## Same-Owner Multi-Node & Reverse-WSS

Beyond cross-owner peering (`trust_tier: "cross_owner_peer"`, default), nodes owned by the same operator can set `"trust_tier": "same_owner"` to share one unified Discord control plane across macOS and Windows hosts:

- **Modular layout & friendly node names**: `src/daemon/federation/{mod,auth,leases,transport,direct_http,reverse_tunnel,control}.rs` reuses the exact same `canonical_signing_string`, HMAC-SHA256, nonce cache, and SHA-256-hashed one-shot `reply_token` model across both transports. Optional hot-reloadable `federation.display_name` (and per-peer `display_name`) gives unified `/jobs` and `#cockpit` views friendly labels.
- **Event-driven topology sync (`TOPOLOGY_DIRTY_GEN`)**: Clone lifecycle mutations, live `THREAD_UPDATE` / `CHANNEL_UPDATE` renames, and `batonbird reload` bump `TOPOLOGY_DIRTY_GEN` to push Reverse-WSS `TopologySync` updates in under 1 second.
- **Outbound Reverse-WSS (`tunnel_url: "wss://..."`)**: Spoke nodes with **zero inbound ports** dial `wss://<hub>/v1/federation/tunnel` (with optional Cloudflare Access service tokens via Keychain/Credential Manager or env). The Hub multiplexes signed RPC frames down the persistent socket with jittered reconnect backoff.
- **Control-plane RPC endpoints (`same_owner` only; rejected on `cross_owner_peer`)**:
  - `POST /v1/federation/control/status_all` — node topology, online counts, and active clone summaries.
  - `POST /v1/federation/control/quota` — remote quota pools with optional `"force": true` live refresh.
  - `POST /v1/federation/control/jobs` — sanitized scheduled-job entries (omitting `last_log` bodies) for the Hub `/jobs` switcher.
  - `POST /v1/federation/control/jobs_dispatch` — one-click Hub → Spoke dispatch for failing jobs after `trust_domain` re-validation.
  - `POST /v1/federation/control/ingress/forward` (`PATH_CONTROL_INGRESS_FORWARD`) — single-hop (`hop: 1`) `same_owner` voice/text ingress forwarding with two-state idempotency reservation and spoke-only media retention (zero audio retained on Hub for remote turns).
  - `POST /v1/federation/control/slash`, `/component`, `/autocomplete` — exact `channel_id` / `thread_id` proxying for `/status` (hiding local-only `Spawn Clone` on remote nodes), `/model`, `/stop`, `/compact`, and `/cmd`.
  - `POST /v1/federation/control/teleport/{preflight,chunk,stage,verify,cutover,rollback,commit}` — Phase 1 headless Clone Thread Teleport (`same_owner` + matching `trust_domain` only; `cross_owner_peer` returns `403`). Only `/teleport/chunk` allows a `512 KiB` HTTP body ceiling to carry `256 KiB` base64-encoded `.bbtp` chunks (`100 MiB` total cap). See [`docs/recipes/teleport-and-ir.md`](recipes/teleport-and-ir.md).
- **Disk observability**: `/v1/federation/health` includes read-only `disk_free_bytes` (`statvfs` on Unix, `GetDiskFreeSpaceExW` on Windows).

See [`docs/recipes/multi-node-federation.md`](recipes/multi-node-federation.md) for a minimal Hub + Spoke configuration.

## CLI Usage

```sh
# Check federation node health (sanitized summary only)
batonbird federation status [--json]

# Dispatch across hosts (routed automatically when --to contains ':')
batonbird peer send --from lead-main --to host-b:coordinator --intent dispatch --thread t-100 --stdin <<'EOF'
Run read-only check and reply once.
EOF

# One-shot reply back from Host B using the received reply_token grant
batonbird peer send --from coordinator --to host-a:lead-main --intent handback --thread t-100 --stdin <<'EOF'
Check complete: all green.
EOF
```
