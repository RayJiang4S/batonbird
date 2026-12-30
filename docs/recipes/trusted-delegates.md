# Recipe: Trusted Human Delegates (`trusted_delegates`)

Keep `private_solo` routes mention-free for the primary `owner` while letting up to **4** trusted human co-operators step in explicitly via **`@Bot`** — following least-privilege IAM and RFC 8693-style actor attribution (`acting_user` + `resource_owner`).

## 1. Security Model at a Glance

- **Primary `owner`**: unchanged (mention-free chat, full ops, approvals, hooks, and Live Cockpit).
- **Delegates**: must explicitly `@mention` the bot (Discord Replies with **Ping ON** trigger; Ping-OFF replies stay silent). Bot, webhook, and edited messages are rejected.
- **Hard boundaries**: delegates never `Steer` active turns, never rotate sessions, never approve `batonbird ask` cards, never fire `reaction_hooks`, never press destructive/lifecycle buttons, and never clear the owner's Live Cockpit unread inbox.
- **Audit trail**: every delegated turn, slash command, and button click emits structured JSONL audit logs carrying both `acting_user` and `resource_owner` (plus optional `delegate_label`).

## 2. Configure `daemon.json`

Add `trusted_delegates` at the top level (mutually exclusive `all_private_solo: true` vs non-empty `lanes: [...]`):

```json
"trusted_delegates": [
  {
    "user": 123456789012345678,
    "label": "CoOperator",
    "all_private_solo": true,
    "allow_clone_threads": true,
    "allow_readonly_slash": true,
    "allow_ops_slash": false
  }
]
```

Grant the delegate Discord view/send access to the target `private_solo` channel(s) in Discord Server Settings. Restricted/shared domains (`family_restricted`, `shared_room`) are never exposed to `trusted_delegates`.

## 3. Permissions Options

- `allow_clone_threads` *(default `true`)*: allows `@Bot` inside active non-restricted Clone Threads under delegated routes.
- `allow_readonly_slash` *(default `true`)*: enables `/status`, `/quota`, and `/jobs`.
- `allow_ops_slash` *(default `false`)*: opts in `/stop`, `/compact`, `/model`, and `/cmd` strictly on delegated routes/clones.

## 4. Verify & Revoke

```sh
batonbird --offline-check ~/.config/batonbird/daemon.json
batonbird --check         ~/.config/batonbird/daemon.json
batonbird status --json
```

`--check` verifies each declared delegate is a live non-bot guild member. `status --json` and `/v1/federation/health` report `trusted_delegate_count` and `trusted_delegates`.

To revoke access, remove both the Discord channel overwrite and the entry in `trusted_delegates`, then restart the daemon (`trusted_delegates` changes are reported as `restart_required` on `batonbird reload`). If a stale Discord overwrite remains after removal, `AudiencePolicy` fails closed.
