# Visible cross-bot collaboration (Phase 0 offline primitives)

Phase 0 delivers the offline Rust contracts for visible, bounded cross-bot
collaboration on Discord without touching live processes, accounts, or configs.
All regressions use synthetic IDs and local scratch directories.

## Core contracts (`src/collab.rs`)

- **`ActorRef` & `ActorKind` (`Root` | `Clone`)**:
  Decouples logical identity (`actor_key`) from the physical Discord bot ID
  (`transport_bot_id`). Phase 1 activates `Root` only (`parent_actor: None`);
  `Clone` requires a distinct valid `parent_actor` and is reserved for Phase 2/3.
- **`CollabSurface` (five hard-typed variants)**:
  - `PrivateSolo`: existing 1 owner + 1 bot channel (zero regression).
  - `PrivateCollab`: Phase 1 authorized private channel (`allowed_bots.len() >= 2`,
    disjoint IDs, rejects `family_restricted` / `shared_room`).
  - `ParentChildThread`: Phase 2 reserved contract for owner root <-> its own
    clone sharing one physical bot ID. Gateway bot echo is always disabled;
    handoff uses receipt-backed local dispatch.
  - `JointThread`: Phase 3 reserved contract for temporary cross-root threads.
    Enforces `revoke_on_archive == true` and at most one active execution actor
    per physical Discord bot ID.
  - `SharedLocked`: permanently locked against cross-actor auto-collaboration.
- **`CollabPolicy` (explicit directional whitelist)**:
  No implicit mesh. Both `from` and `to` must belong to the same non-restricted
  `trust_domain`, pass surface-specific checks, not appear in `deny_to`, and
  explicitly match `from.allow_to` and `to.allow_from`.
- **Inbound trigger filter (`select_collab_sender`) & envelope (`format_peer_envelope`)**:
  Rejects webhooks, edits, self-echo (`author.id == self_bot`), unwhitelisted
  bots, and unmentioned broadcasts. Peer bot triggers require either an explicit
  mention of `self_bot` or a `type: 19` reply targeting `self_bot`. Messages
  starting with terminal labels (`[NOTICE]` / `[DONE]` in English, or their
  localized `zh-CN` equivalents) or containing the hop-cap notice are
  classified as terminal notifications (`is_notify = true`).
- **Dual-track durable `CollabLedger`**:
  Protected by an exclusive `0600` `collab.lock` and atomically persisted to
  `0600` `collab-ledger.json` across restarts.
  - Track A: reply-chain hop depth (`default max_hops = 3`, hard range `1..=6`).
  - Track B: cumulative auto-turns since the latest owner message
    (`default max_auto_turns = 4`, hard range `1..=8`), blocking unreferenced
    bot-to-bot loops even after restart.
  - Terminal `Notify` closes the chain; owner `🟥` reaction activates
    `brake_active`; a newer owner message resets turn count and clears the brake.
  - `revoke_grant` permanently revokes a `JointThread` `grant_id` even if
    Discord later unarchives the thread.
  - `plan_outbound` allows a single `mention_bot` with `silent = true`
    (`flags: 4096`) only while within budget and policy; once capped, braked,
    revoked, or denied, it strips the mention, disables silent mode, and
    attaches `CAP_REACHED_NOTICE`.

## Audience & projection extensions

- **`src/gateway/audience.rs`**:
  - `private_collab_channel`: keeps `channel(...)` unchanged for `PrivateSolo`;
    for `PrivateCollab` enforces `@everyone` `VIEW` deny, zero `ADMIN` roles,
    and overwrites limited strictly to `owner` and `allowed_bots` (or their
    managed roles).
  - `private_collab_thread`: validates the parent via `private_collab_channel`,
    rejects non-whitelisted `MANAGE_THREADS` (`1 << 34`) grants, requires
    `type == 12`, `archived == false`, `locked == false`, `invitable == false`,
    and checks exact `{owner} ∪ allowed_bots` thread membership.
- **`src/discord_projection.rs`**:
  - `post_collab`: builds replies with `flags: 4096` (when `quiet`) and
    `allowed_mentions.users` limited to at most one non-zero target bot ID.
  - `reply_id_with_flags`: verifies reply receipts with explicit expected
    `flags` (default `reply_id` keeps `expected_flags = 0`).

## Regressions

| Expected behavior | Regression |
| --- | --- |
| Hop chain `1 -> 2 -> 3`, silent handoff, mention stripping at cap, hop 4 blocked. | `collab::tests::dual_track_hop_cap_and_outbound_stripping` |
| Unreferenced peer turns hit `max_auto_turns = 4`, dedup & count survive restart. | `collab::tests::unreferenced_auto_turns_hit_track_b_hard_cap_and_persist` |
| Terminal `Notify` and owner `🟥` brake halt chains across restart until next owner message. | `collab::tests::notify_and_owner_brake_halt_chains_until_next_owner_message` |
| Restricted domains, self-echo, unmentioned broadcasts, and unknown bots fail closed; envelope marks non-owner source. | `collab::tests::restricted_domains_and_untargeted_or_echo_messages_fail_closed` |
| `ParentChildThread` blocks bot echo; `JointThread` enforces `revoke_on_archive`, 1 actor/bot, and permanent grant revocation. | `collab::tests::parent_child_and_joint_thread_contracts_enforce_isolation_and_revocation` |
| Multi-bot `PrivateCollab` channel rejects extra users, admin roles, `< 2` bots, and open `@everyone`. | `gateway::audience::tests::private_collab_channel_admits_only_whitelisted_bots` |
| `PrivateCollab` thread rejects `invitable: true`, archived/locked state, extra members, and non-whitelisted `MANAGE_THREADS`. | `gateway::audience::tests::private_collab_thread_blocks_invitable_archive_and_manage_threads` |
| `post_collab` enforces single-bot mention, stripping on `None`/`0`, and explicit flag receipt verification. | `discord_projection::tests::post_collab_allows_single_bot_mention_and_silent_flags` |

## Phase 1 wiring in `batonbird-daemon`

- **Optional `StandaloneConfig` fields**: `actor_key` (default `"batonbird"`)
  and `collab_channels` (default `[]`; omitted configs keep `PrivateSolo`
  behavior verbatim). Each entry specifies `channel`, `trust_domain` (default
  `"personal"`, rejects `family_restricted` / `shared_room`), non-empty
  `peers: [{ actor_key, bot }]`, and optional `max_hops` / `max_auto_turns`.
- **`--standalone-check` & legacy guard**: Validates all collab routes,
  verifies `legacy_config` has no enabled binding on the solo channel (zero
  relaxation), and on each collab channel allows an enabled legacy binding
  during Phase 1 transition only when `binding["agent"]` matches a configured
  `peers` `actor_key` and `bot_token_ref` (if present) does not collide with
  this bot's own keychain reference (otherwise `legacy_conflict`). Also runs
  fail-closed `DiscordPreview::check_collab_scope` (`audience::private_collab_channel`)
  for each configured collaboration channel.
- **Single Gateway connection, serial worker, isolated state**:
  - Solo channel stays `PrivateSolo` unchanged.
  - Each collab channel maintains its own watermark and turn reservations under
    `<state_dir>/collab/<channel>/` and shares one durable `CollabLedger`
    under `<state_dir>/collab-ledger/`.
  - Peer bot inbound messages pass `select_collab_sender` (explicit mention or
    `type: 19` reply to self), authoritative REST readback
    (`peer_bot_rich_matches`), `verify_peer_target`, and `format_peer_envelope`.
  - Owner `MESSAGE_REACTION_ADD` with `🟥` in a collab channel immediately
    activates `trigger_owner_brake` and cancels any in-flight collab turn on
    that channel; a newer owner message resets counts and clears the brake.
  - Outbound parses first-line terminal labels (`[DONE]` / `[NOTICE]` / hop-cap
    notice, plus localized `zh-CN` equivalents) or leading `@<actor_key>` /
    `<@bot_id>`, applies
    `CollabLedger::plan_outbound`, sends segment 0 via
    `ReservedReply::deliver_collab_checked` and follow-ups via
    `ReservedFollowup::deliver_collab_checked` (both supporting `flags: 4096`
    for silent intermediate hops), strips raw peer `<@bot>` tags and appends
    `CAP_REACHED_NOTICE` on cap/brake/revoke, and records both first and final
    segment IDs for accurate chain tracking.

| Phase 1 regression | Coverage |
| --- | --- |
| `daemon_config::tests::solo_and_collab_channels_coexist_with_config_and_legacy_guard` | Backwards-compatible config, invalid config rejections, legacy conflict check on solo + collab channels, and `check_collab_scope` fail-closed check. |
| `lane_runtime::tests::collab_inbound_envelope_notify_unmentioned_echo_and_non_whitelist` | Explicit `@`, `type: 19` reply to self, terminal `[DONE]`/`[NOTICE]` classification, echo/stranger/unmentioned/webhook/edited rejections, owner `🟥` brake parsing, and envelope format. |
| `lane_runtime::tests::collab_outbound_handoff_hop3_cap_4turn_cap_and_owner_brake_reset` | Handoff parsing, hop 1–2 silent `@bot`, hop 3 stripping + cap notice, closed chain rejection, 4-turn unreferenced cap, and owner brake/reset. |
| `gateway::wire::discord::receipts::collab_silent_reply_and_followup_accept_flags_4096_and_peer_sender` | Silent `flags: 4096` segment 0 + follow-up delivery and `by_id` reconciliation against a verified peer-bot original. |

## Phase 2.0.5 — Bridge Handshake Only (`deliver_to_home`)

By default (`deliver_to_home: true` on `PrivateCollab` routes, opt-out via
`false` for legacy inline mode), each bot performs real work and posts full
output inside its own home (`solo_channel`) while keeping the shared bridge
channel minimal:

- **Home channel (`solo_channel`)**:
  - Hosts the silent `LiveTraceCard` (posted via `trace_post_standalone` with
    `bb:hp:<hex_id>` nonce and a localized collaboration-dispatch provenance
    header naming `<peer>`,
    collapsed on finish to a 0-token local-timestamp summary).
  - Receives the complete, presentation-adapted, multipart output via
    `ReservedHomeSegment` (`bb:h:<hex_id>:<idx>`, `type: 0`, silent
    `flags: 4096` on intermediate hops, `flags: 0` on terminal/capped/failure),
    stripping raw peer `<@bot>` tags.
- **Bridge channel (shared collaboration room)**:
  - After home delivery succeeds, replies once to the triggering bridge message
    with a deterministic 0-token receipt (`<= 380` chars, single segment)
    carrying the exact jump URL `https://discord.com/channels/{guild}/{solo}/{home_first_id}`
    and a 1–2 line extracted summary.
  - Budget handoffs carry single-target `<@peer_bot>` + `flags: 4096`;
    terminal `[DONE]`/`[NOTICE]`, cap/brake, and failures strip `<@bot>` and use
    `flags: 0` (preserving `CAP_REACHED_NOTICE` without truncation).
  - `CollabLedger` (3-hop / 4-turn caps), owner `🟥` brake, and owner reset
    continue to operate strictly against the bridge channel.

| Phase 2.0.5 regression | Coverage |
| --- | --- |
| `gateway::wire::discord::receipts::home_segment_delivery_and_readback_work_cross_channel_with_silent_and_normal_flags` | Cross-channel 2-part `ReservedHomeSegment` delivery (`4096` / `0`), `by_id` readback, and same-channel rejection. |
| `lane_runtime::tests::extract_deterministic_summary_skips_fences_and_picks_conclusion` | Fence/prefix skipping and commit/conclusion extraction. |
| `lane_runtime::tests::format_bridge_receipt_respects_380_char_cap_and_strips_mentions_on_cap_terminal_failure` | Strict `<= 380` char cap, mention stripping on cap/terminal/failure, and preserved `CAP_REACHED_NOTICE`. |
| `daemon_config::tests::collab_deliver_to_home_config_default_true_and_opt_out_false` | Default `true` and opt-out `false`, optional `display_name`, home header, and jump-URL bridge receipt. |

## Phase 2.1 — Independent-Task `auto_turns` Reset

When the owner works mainly in a separate channel, closing independent bridge tasks
with terminal `[DONE]` / `[NOTICE]` markers must not lock the 5th task:

- Inbound `is_notify` (`[DONE]` / `[NOTICE]`) still produces no AI reply, but
  now marks its chain (reply root or message ID) `closed = true` and persists
  the ledger.
- A fresh unreferenced top-level peer dispatch (`reply_to: None`) resets
  `auto_turns_since_owner = 0` only when `!brake_active` **and** every tracked
  chain is already `closed`.
- Single-chain `max_hops = 3`, unclosed-chain `max_auto_turns = 4`, and owner
  `🟥` brake locks (requiring a newer owner message to clear) remain strictly
  unchanged (`collab::tests::notify_closes_chain_and_resets_auto_turns_for_subsequent_independent_tasks`).

## Collab Guardrails 2.0

- **Relaxed default budgets**: `DEFAULT_MAX_HOPS = 10` (range `1..=20`) and
  `DEFAULT_MAX_AUTO_TURNS = 12` (range `1..=24`). Terminal `[DONE]` / `[NOTICE]`
  closure,
  `🟥` brake, and permanent `family_restricted` / `shared_room` hard locks
  remain unchanged.
- **80% soft budget warning**: When `remaining_budget <= 2`
  (`BUDGET_WARNING_THRESHOLD`), the inbound collaboration prompt appends a
  localized budget-warning reminder asking the agent to converge with a
  terminal `[DONE]` marker or escalate blockers to the owner.
- **High-frequency & repeat/error loop breakers**:
  - Pairwise sliding window (`PAIRWISE_WINDOW_SECS = 60`,
    `PAIRWISE_MAX_EVENTS = 6`): `> 6` back-and-forth events between the same
    `(sender, receiver, channel)` pair within 60 seconds escalates the chain.
  - Consecutive repeated normalized output (`REPEAT_OUTPUT_THRESHOLD = 2`,
    SHA-256 prefix over metadata-stripped whitespace-collapsed text — no raw
    content persisted) or consecutive subprocess errors
    (`CONSECUTIVE_ERROR_THRESHOLD = 2`) escalates the chain.
- **Graceful escalation & real-time failure wakeup**:
  - Tripping any guardrail marks the chain `ChainStatus::EscalatedToHuman`,
    freezes auto-triggers (never silently auto-reset by fresh unreferenced
    dispatches), and sends a structured localized escalation wakeup mentioning
    the initiator with reason, home jump URL, latest progress, and resume hints.
  - Subprocess failures (`idle_timeout`, crash, non-zero exit) send an
    immediate localized failure notice/escalation wakeup mentioning the
    initiator so event-driven callers wake up immediately instead of polling.
  - Optional `escalation_channel_id` on `PrivateCollab` routes reserves a
    direct Owner escalation target for Phase 2.2.
- **Owner commands**:
  - Reply containing a localized resume command (`OwnerCollabCommand::ResumeGrant`): unfreezes the
    chain(s), clears pairwise windows, and grants `+10` extra turns/hops
    across restarts.
  - Reply containing `🟥` (`OwnerCollabCommand::HardClose`): cancels active
    execution, closes all chains, and activates the brake lock.
- **Backwards compatibility**: All new `collab-ledger.json` fields use
  `#[serde(default)]`, loading existing `version: 1` ledgers without migration.
- **One-way terminal wakeup (Phase 2.2)**: Bridge receipts starting with the
  terminal `[DONE]` marker retain `<@initiator_bot>` to wake the requester once,
  while closing the chain (`is_notify = true`) so no auto-loop continues.
  `is_terminal_notify` ignores leading `<@bot>` mentions before terminal tags.
