# Recipe: Multi-Node Federation (`SameOwner` & `CrossOwnerPeer`)

Connect multiple `batonbird-daemon` hosts (for example a macOS home workstation and a Windows office PC with **zero inbound ports**) over private Tailscale/LAN HTTP or an outbound **Reverse-WSS tunnel**.

See [`docs/federation.md`](../federation.md) for the complete protocol, security invariants, and zero-interruption upgrade SOP.

## 1. Choose the Right Trust Tier

- **`same_owner`** (default for your own hosts): shares one Discord control plane across multiple machines owned by the same operator. Supports remote `/status`, `/model`, `/quota` (including `force: true` refresh), `/stop`, `/compact`, `/cmd`, `/jobs` (with sanitized entries & remote issue dispatch), and Live Cockpit Idle Overview.
- **`cross_owner_peer`**: connects daemons owned by **different** people with strict directional actor allowlists and one-shot `reply_token` reply-only leases. Cross-owner hosts never leak routes, jobs, or Idle Overview items into each other's control plane.

## 2. Generate & Store a Shared Secret

Use at least 16 random bytes (32 bytes recommended) stored in Keychain / Windows Credential Manager (never plaintext in `daemon.json`):

```sh
openssl rand -hex 32
# macOS:
security add-generic-password -s batonbird-federation -a office-pc-secret -w '<SECRET>'
# Windows Generic Credential target: batonbird-federation:office-pc-secret
```

## 3. Minimal Hub + Spoke Example (Outbound Reverse-WSS)

### Hub (`host-hub`, exposed internally via `cloudflared` or reverse proxy)

```json
"federation": {
  "enabled": true,
  "node_id": "host-hub",
  "listen_addr": "127.0.0.1:18790",
  "keychain_service": "batonbird-federation",
  "nodes": [
    {
      "node_id": "host-spoke",
      "trust_tier": "same_owner",
      "keychain_account": "office-pc-secret",
      "allow_outbound_to": [{ "from_actor": "lead", "to_actor": "worker" }],
      "allow_inbound_from": []
    }
  ]
}
```

### Spoke (`host-spoke`, zero inbound ports)

```json
"federation": {
  "enabled": true,
  "node_id": "host-spoke",
  "listen_addr": "",
  "keychain_service": "batonbird-federation",
  "nodes": [
    {
      "node_id": "host-hub",
      "trust_tier": "same_owner",
      "tunnel_url": "wss://federation.example.com/v1/federation/tunnel",
      "keychain_account": "office-pc-secret",
      "allow_outbound_to": [],
      "allow_inbound_from": [{ "from_actor": "lead", "to_actor": "worker" }]
    }
  ]
}
```

If using Cloudflare Access in front of your tunnel, set `cf_access_client_id_account` / `cf_access_client_secret_account` (or env vars) as documented in [`docs/federation.md`](../federation.md).

## 4. Verify & Operate

```sh
batonbird --offline-check ~/.config/batonbird/daemon.json
batonbird federation status --json
```

Confirm both nodes report `reachable: true`, `healthy: true`, and matching versions. Health responses also expose `disk_free_bytes` so monitoring can catch low-disk nodes early.
