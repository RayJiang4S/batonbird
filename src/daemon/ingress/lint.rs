//! Non-blocking 0-token naming fitness lint for Clone Threads and `ingress.aliases`.
//!
//! Policy:
//! - Solo bots keep `#emoji·name` and are NEVER warned for a single leading emoji.
//! - Clone Threads prefer plain-text start, `>= 4` normalized chars, distinctive prefix first,
//!   and no duplicates within the same `owner_bot` or `parent_channel`.
use super::router::{
    collect_all_routable_solo_targets, normalize_match_key, solo_target_candidates,
};
use crate::{
    collab::is_restricted_shared_domain,
    daemon::{
        clone::{CloneRecord, CloneStatus},
        desktop_ipc::DesktopIpcContext,
        federation::control::SameOwnerNodeProjection,
    },
    daemon_config::{LaneMode, RouteSurfaceSpec, ValidatedDaemon},
    discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
    live_trace::{char_display_width, display_width},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, num::NonZeroU64 as Id, sync::Arc};

/// Approximate mobile Discord Thread header visible column budget (~11 fullwidth CJK chars).
pub(crate) const MOBILE_TRUNCATION_COLS: usize = 22;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamingWarning {
    pub code: String,
    pub scope: String,
    pub target: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conflict_with: Option<String>,
    pub message: String,
}

/// Return the longest prefix of `raw` whose terminal display width does not exceed `max_cols`.
pub(crate) fn take_display_cols(raw: &str, max_cols: usize) -> String {
    let mut out = String::new();
    let mut cols = 0usize;
    for ch in raw.chars() {
        let w = char_display_width(ch);
        if cols + w > max_cols {
            break;
        }
        out.push(ch);
        cols += w;
    }
    out
}

/// Lint a single Clone Thread candidate name against active local clones, synced `same_owner`
/// remote clones, solo routes, channel names, and configured `ingress.aliases`.
/// Advisory only — callers must never block user spawn/rename operations on warnings.
#[allow(clippy::too_many_arguments)]
pub(crate) fn lint_clone_name(
    daemon: &ValidatedDaemon,
    clone_id: &str,
    name: &str,
    owner_bot: &str,
    parent_channel: u64,
    active_local_clones: &[CloneRecord],
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
) -> Vec<NamingWarning> {
    let mut warnings = Vec::new();
    let trimmed = name.trim();
    let norm = normalize_match_key(trimmed);

    // 1. Short normalized names are vulnerable to mobile OCR leading-icon gluing.
    if norm.chars().count() < 4 {
        warnings.push(NamingWarning {
            code: "too_short_for_ocr".to_owned(),
            scope: "clone".to_owned(),
            target: clone_id.to_owned(),
            name: Some(trimmed.to_owned()),
            conflict_with: None,
            message: "Clone Thread name has fewer than 4 normalized characters; prefer >=4 chars for reliable mobile OCR matching.".to_owned(),
        });
    }

    // 2. Leading emoji/symbol stacks with Discord's built-in Thread icon on mobile headers.
    if let Some(first) = trimmed.chars().next()
        && !first.is_alphanumeric()
    {
        warnings.push(NamingWarning {
            code: "leading_emoji_or_symbol".to_owned(),
            scope: "clone".to_owned(),
            target: clone_id.to_owned(),
            name: Some(trimmed.to_owned()),
            conflict_with: None,
            message: "Clone Thread name starts with an emoji or symbol; prefer starting with plain text to avoid double-icon OCR artifacts.".to_owned(),
        });
    }

    // Gather comparable peers: active local clones + synced remote clones.
    struct PeerClone {
        id: String,
        owner_bot: String,
        parent_channel: u64,
        name: String,
    }
    let mut peers: Vec<PeerClone> = active_local_clones
        .iter()
        .filter(|c| c.status == CloneStatus::Active && c.clone_id != clone_id)
        .map(|c| PeerClone {
            id: c.clone_id.clone(),
            owner_bot: c.owner_bot.clone(),
            parent_channel: c.parent_channel,
            name: c.name.clone(),
        })
        .collect();
    for proj in remote_nodes {
        for c in &proj.snapshot.clones {
            let rid = format!("{}:{}", proj.node_id, c.clone_id);
            if rid != clone_id {
                peers.push(PeerClone {
                    id: rid,
                    owner_bot: c.owner_bot.clone(),
                    parent_channel: c.parent_channel,
                    name: c.name.clone(),
                });
            }
        }
    }

    // 3. Duplicate active clone name under the same `owner_bot` or same `parent_channel`.
    if !norm.is_empty() {
        for peer in &peers {
            let same_scope = peer.owner_bot == owner_bot || peer.parent_channel == parent_channel;
            if same_scope && normalize_match_key(&peer.name) == norm {
                warnings.push(NamingWarning {
                    code: "duplicate_active_clone_name".to_owned(),
                    scope: "clone".to_owned(),
                    target: clone_id.to_owned(),
                    name: Some(trimmed.to_owned()),
                    conflict_with: Some(peer.id.clone()),
                    message: format!(
                        "Normalized Clone Thread name duplicates active clone `{}` under the same owner or parent channel.",
                        peer.id
                    ),
                });
            }
        }
    }

    // 4. Mobile truncation prefix collision (~22 display cols / ~11 fullwidth CJK chars)
    //    within the same parent channel.
    if display_width(trimmed) >= MOBILE_TRUNCATION_COLS {
        let pref = normalize_match_key(&take_display_cols(trimmed, MOBILE_TRUNCATION_COLS));
        if pref.chars().count() >= 4 {
            for peer in &peers {
                if peer.parent_channel != parent_channel {
                    continue;
                }
                let peer_trimmed = peer.name.trim();
                let peer_norm = normalize_match_key(peer_trimmed);
                if peer_norm == norm || display_width(peer_trimmed) < MOBILE_TRUNCATION_COLS {
                    continue;
                }
                let peer_pref =
                    normalize_match_key(&take_display_cols(peer_trimmed, MOBILE_TRUNCATION_COLS));
                if peer_pref == pref {
                    warnings.push(NamingWarning {
                        code: "truncated_prefix_collision".to_owned(),
                        scope: "clone".to_owned(),
                        target: clone_id.to_owned(),
                        name: Some(trimmed.to_owned()),
                        conflict_with: Some(peer.id.clone()),
                        message: format!(
                            "First ~{} display columns collide with active clone `{}` in the same parent channel; put the distinctive word first.",
                            MOBILE_TRUNCATION_COLS, peer.id
                        ),
                    });
                }
            }
        }
    }

    // 5. Exact normalized collision with a routable solo bot/channel/alias.
    if norm.chars().count() >= 2 {
        let (all_solo, local_actors) = collect_all_routable_solo_targets(daemon, remote_nodes);
        for solo in &all_solo {
            let hit = solo_target_candidates(solo, &local_actors, aliases, channel_names)
                .into_iter()
                .any(|cand| {
                    let cn = normalize_match_key(&cand);
                    cn.chars().count() >= 2 && cn == norm
                });
            if hit {
                let sid = solo.target_id_for_response();
                warnings.push(NamingWarning {
                    code: "solo_or_alias_collision".to_owned(),
                    scope: "clone".to_owned(),
                    target: clone_id.to_owned(),
                    name: Some(trimmed.to_owned()),
                    conflict_with: Some(sid.clone()),
                    message: format!(
                        "Normalized Clone Thread name collides with solo route or alias `{sid}`."
                    ),
                });
            }
        }
    }

    sort_and_dedupe_warnings(warnings)
}

/// Lint `ingress.aliases` ONLY for empty/too-short entries or cross-target duplicates.
/// Solo bot `#emoji·name` titles and single leading emojis are intentionally never warned.
pub(crate) fn lint_config_aliases(aliases: &BTreeMap<String, Vec<String>>) -> Vec<NamingWarning> {
    let mut warnings = Vec::new();
    let mut seen: BTreeMap<String, String> = BTreeMap::new();
    for (target, list) in aliases {
        for raw in list {
            let trimmed = raw.trim();
            let norm = normalize_match_key(trimmed);
            if norm.chars().count() < 2 {
                warnings.push(NamingWarning {
                    code: "alias_empty_or_too_short".to_owned(),
                    scope: "alias".to_owned(),
                    target: target.clone(),
                    name: Some(trimmed.to_owned()),
                    conflict_with: None,
                    message: "Ingress alias normalizes to fewer than 2 alphanumeric characters."
                        .to_owned(),
                });
                continue;
            }
            if let Some(prev_target) = seen.get(&norm) {
                if prev_target != target {
                    warnings.push(NamingWarning {
                        code: "duplicate_ingress_alias".to_owned(),
                        scope: "alias".to_owned(),
                        target: target.clone(),
                        name: Some(trimmed.to_owned()),
                        conflict_with: Some(prev_target.clone()),
                        message: format!(
                            "Normalized alias `{norm}` conflicts with target `{prev_target}`."
                        ),
                    });
                }
            } else {
                seen.insert(norm, target.clone());
            }
        }
    }
    sort_and_dedupe_warnings(warnings)
}

/// Run full non-blocking lint across `ingress.aliases` and every active local clone.
pub(crate) fn lint_all_names(
    daemon: &ValidatedDaemon,
    active_local_clones: &[CloneRecord],
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
) -> Vec<NamingWarning> {
    let mut warnings = lint_config_aliases(aliases);
    for rec in active_local_clones
        .iter()
        .filter(|c| c.status == CloneStatus::Active)
    {
        warnings.extend(lint_clone_name(
            daemon,
            &rec.clone_id,
            &rec.name,
            &rec.owner_bot,
            rec.parent_channel,
            active_local_clones,
            remote_nodes,
            aliases,
            channel_names,
        ));
    }
    sort_and_dedupe_warnings(warnings)
}

fn sort_and_dedupe_warnings(mut warnings: Vec<NamingWarning>) -> Vec<NamingWarning> {
    warnings.sort_by(|a, b| {
        (
            a.scope.as_str(),
            a.target.as_str(),
            a.code.as_str(),
            a.conflict_with.as_deref().unwrap_or(""),
            a.name.as_deref().unwrap_or(""),
        )
            .cmp(&(
                b.scope.as_str(),
                b.target.as_str(),
                b.code.as_str(),
                b.conflict_with.as_deref().unwrap_or(""),
                b.name.as_deref().unwrap_or(""),
            ))
    });
    warnings.dedup();
    warnings
}

/// Lint a live `PrivateSolo` channel rename strictly for severe routing failures:
/// - Normalized effective length `< 2` (`solo_channel_too_short`)
/// - Exact normalized collision with another active solo channel or alias (`solo_channel_collision`)
///
/// Single leading emojis/symbols (e.g. `#<emoji>·name`), short 2–3 char names, and mobile
/// truncation are intentionally NEVER warned for solo channels.
#[allow(clippy::too_many_arguments)]
pub(crate) fn lint_solo_channel_name(
    daemon: &ValidatedDaemon,
    channel_id: u64,
    actor_key: &str,
    new_name: &str,
    local_node_id: Option<&str>,
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
) -> Vec<NamingWarning> {
    let mut warnings = Vec::new();
    let trimmed = new_name.trim();
    let norm = normalize_match_key(trimmed);
    if norm.chars().count() < 2 {
        warnings.push(NamingWarning {
            code: "solo_channel_too_short".to_owned(),
            scope: "channel".to_owned(),
            target: actor_key.to_owned(),
            name: Some(trimmed.to_owned()),
            conflict_with: None,
            message: "Solo channel name normalizes to fewer than 2 alphanumeric characters."
                .to_owned(),
        });
        return sort_and_dedupe_warnings(warnings);
    }

    let (all_solo, local_actors) = collect_all_routable_solo_targets(daemon, remote_nodes);
    for other in &all_solo {
        if other.channel_id() == channel_id
            || (other.remote_node_id().is_none() && other.actor_or_clone_id() == actor_key)
        {
            continue;
        }
        let hit = solo_target_candidates(other, &local_actors, aliases, channel_names)
            .into_iter()
            .any(|cand| {
                let cn = normalize_match_key(&cand);
                cn.chars().count() >= 2 && cn == norm
            });
        if hit {
            let oid = other.target_id_for_response();
            warnings.push(NamingWarning {
                code: "solo_channel_collision".to_owned(),
                scope: "channel".to_owned(),
                target: actor_key.to_owned(),
                name: Some(trimmed.to_owned()),
                conflict_with: Some(oid.clone()),
                message: format!(
                    "Normalized solo channel name collides with active solo route or alias `{oid}`."
                ),
            });
        }
    }

    let qualified_self = local_node_id.map(|nid| format!("{nid}:{actor_key}"));
    for (alias_target, list) in aliases {
        if alias_target == actor_key || qualified_self.as_deref() == Some(alias_target.as_str()) {
            continue;
        }
        if list.iter().any(|raw| {
            let an = normalize_match_key(raw);
            an.chars().count() >= 2 && an == norm
        }) {
            warnings.push(NamingWarning {
                code: "solo_channel_collision".to_owned(),
                scope: "channel".to_owned(),
                target: actor_key.to_owned(),
                name: Some(trimmed.to_owned()),
                conflict_with: Some(alias_target.clone()),
                message: format!(
                    "Normalized solo channel name collides with configured alias for `{alias_target}`."
                ),
            });
        }
    }

    sort_and_dedupe_warnings(warnings)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelUpdateEvent {
    pub guild_id: u64,
    pub channel_id: u64,
    pub name: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelSyncDecision {
    IgnoredNotManaged,
    IgnoredWrongOwner,
    IgnoredUnchanged,
    SyncedRename,
}

fn sanitize_gateway_channel_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > 100 || trimmed.chars().any(char::is_control)
    {
        return None;
    }
    Some(trimmed.to_owned())
}

pub fn parse_channel_update_event(frame: &Value, expected_guild: Id) -> Option<ChannelUpdateEvent> {
    if frame["t"].as_str() != Some("CHANNEL_UPDATE") {
        return None;
    }
    let d = frame.get("d")?;
    let guild_id = d["guild_id"].as_str()?.parse::<u64>().ok()?;
    if guild_id != expected_guild.get() {
        return None;
    }
    let channel_id = d["id"].as_str()?.parse::<u64>().ok().filter(|id| *id > 0)?;
    let name = sanitize_gateway_channel_name(d["name"].as_str()?)?;
    Some(ChannelUpdateEvent {
        guild_id,
        channel_id,
        name,
    })
}

pub fn parse_guild_create_channel_names(
    frame: &Value,
    expected_guild: Id,
) -> Option<Vec<(u64, String)>> {
    if frame["t"].as_str() != Some("GUILD_CREATE") {
        return None;
    }
    let d = frame.get("d")?;
    let guild_id = d["id"].as_str()?.parse::<u64>().ok()?;
    if guild_id != expected_guild.get() {
        return None;
    }
    let arr = d["channels"].as_array()?;
    let mut out = Vec::new();
    for ch in arr {
        let Some(cid) = ch["id"].as_str().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        if cid == 0 {
            continue;
        }
        if let Some(name) = ch["name"].as_str().and_then(sanitize_gateway_channel_name) {
            out.push((cid, name));
        }
    }
    Some(out)
}

/// Silently hydrate live solo channel display names from `GUILD_CREATE` without emitting warnings.
pub(crate) fn hydrate_guild_channel_names(
    ctx: &Arc<DesktopIpcContext>,
    bot_actor_key: &str,
    channels: &[(u64, String)],
) {
    let mut changed = false;
    for (channel_id, name) in channels {
        let owned = ctx.daemon.routes.iter().any(|r| {
            r.spec.mode == LaneMode::Active
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                && !is_restricted_shared_domain(&r.spec.trust_domain)
                && r.spec.channel.get() == *channel_id
                && r.bot.actor_key == bot_actor_key
        });
        if !owned {
            continue;
        }
        changed |= ctx
            .daemon
            .set_ingress_channel_name(*channel_id, name.clone());
        if let Some(fed) = ctx.federation.as_deref() {
            changed |= fed.update_local_channel_name(*channel_id, name.clone());
        }
    }
    if changed {
        crate::daemon::federation::notify_topology_dirty();
    }
}

fn post_channel_rename_warning(
    ctx: &Arc<DesktopIpcContext>,
    bot_actor_key: &str,
    channel_id: u64,
    notice: &str,
) {
    if let Some(api) = ctx.clients.get(bot_actor_key)
        && let Some(ch) = Id::new(channel_id)
    {
        let _ = api.send_standalone_segment(ch, notice, FLAG_SUPPRESS_NOTIFICATIONS, None, &[]);
    }
}

/// Synchronize a `CHANNEL_UPDATE` rename for an active unrestricted `PrivateSolo` channel,
/// notify connected `SameOwner` federation peers, and emit one silent L3 subtext ONLY on
/// severe conflicts (`solo_channel_too_short` / `solo_channel_collision`).
pub(crate) fn handle_channel_update_sync(
    ctx: &Arc<DesktopIpcContext>,
    bot_actor_key: &str,
    ev: &ChannelUpdateEvent,
) -> ChannelSyncDecision {
    let Some(route) = ctx.daemon.routes.iter().find(|r| {
        r.spec.mode == LaneMode::Active
            && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
            && !is_restricted_shared_domain(&r.spec.trust_domain)
            && r.spec.channel.get() == ev.channel_id
    }) else {
        return ChannelSyncDecision::IgnoredNotManaged;
    };
    if route.bot.actor_key != bot_actor_key {
        return ChannelSyncDecision::IgnoredWrongOwner;
    }

    let mut changed = ctx
        .daemon
        .set_ingress_channel_name(ev.channel_id, ev.name.clone());
    if let Some(fed) = ctx.federation.as_deref() {
        changed |= fed.update_local_channel_name(ev.channel_id, ev.name.clone());
    }
    if !changed {
        return ChannelSyncDecision::IgnoredUnchanged;
    }
    crate::daemon::federation::notify_topology_dirty();

    let remote_nodes = ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let local_node_id = ctx.federation.as_deref().map(|f| f.config.node_id.as_str());
    let aliases = ctx.daemon.hot_ingress_aliases();
    let mut channel_names = ctx.daemon.ingress_channel_names_snapshot();
    if let Some(fed) = ctx.federation.as_deref() {
        channel_names.extend(fed.local_channel_names_snapshot());
    }
    let warnings = lint_solo_channel_name(
        &ctx.daemon,
        ev.channel_id,
        &route.bot.actor_key,
        &ev.name,
        local_node_id,
        &remote_nodes,
        &aliases,
        &channel_names,
    );
    let warning_codes: Vec<String> = warnings.iter().map(|w| w.code.clone()).collect();
    if !warnings.is_empty() {
        let notice =
            crate::i18n::channel_live_rename_warning_subtext(ctx.daemon.default_locale, &warnings);
        #[cfg(test)]
        {
            post_channel_rename_warning(ctx, bot_actor_key, ev.channel_id, &notice);
        }
        #[cfg(not(test))]
        {
            let ctx_bg = Arc::clone(ctx);
            let bot_bg = bot_actor_key.to_owned();
            let ch_id = ev.channel_id;
            let _ = std::thread::Builder::new()
                .name(format!("channel-rename-lint-{bot_bg}"))
                .spawn(move || {
                    post_channel_rename_warning(&ctx_bg, &bot_bg, ch_id, &notice);
                });
        }
    }
    let _ = crate::daemon::emit(json!({
        "channel_renamed_sync": ev.channel_id,
        "bot": bot_actor_key,
        "warnings_count": warnings.len(),
        "warning_codes": warning_codes,
    }));
    ChannelSyncDecision::SyncedRename
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::clone::CloneRecord;
    use crate::daemon::engines::ActiveEngine;
    use crate::daemon::federation::control::{
        NodeTopologySnapshot, RemoteCloneSummary, RemoteRouteSummary,
    };
    use crate::daemon_config::DaemonConfig;
    use serde_json::json;
    use std::collections::BTreeSet;
    use std::path::PathBuf;

    fn mk_daemon() -> ValidatedDaemon {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-lint-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let doc = json!({
            "version": 1,
            "locale": "zh-CN",
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "desktop_socket": dir.join("desktop.sock"),
            "bots": [
                {"actor_key": "alpha", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "beta", "bot": 20, "display_name": "🔧 工匠", "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [
                {
                    "lane_key": "alpha-solo",
                    "channel": 100,
                    "bot_actor": "alpha",
                    "trust_domain": "personal",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-a"), "conversation": "11111111-2222-3333-4444-555555555555"}
                },
                {
                    "lane_key": "beta-solo",
                    "channel": 200,
                    "bot_actor": "beta",
                    "trust_domain": "personal",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-b"), "conversation": "22222222-2222-3333-4444-555555555555"}
                }
            ]
        });
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap()
    }

    fn mk_clone(
        id: &str,
        owner: &str,
        parent: u64,
        name: &str,
        status: CloneStatus,
    ) -> CloneRecord {
        CloneRecord {
            clone_id: id.to_owned(),
            owner_bot: owner.to_owned(),
            parent_channel: parent,
            thread_id: 9000,
            name: name.to_owned(),
            engine: ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: PathBuf::from("/tmp"),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: true,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: 1,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::default(),
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        }
    }

    #[test]
    fn lint_detects_all_five_clone_warnings_and_two_alias_warnings_without_flagging_solo_emoji() {
        let daemon = mk_daemon();
        let aliases = BTreeMap::from([
            ("alpha".to_owned(), vec!["领航员".to_owned()]),
            (
                "beta".to_owned(),
                vec!["工匠".to_owned(), "领航员".to_owned(), "x".to_owned()],
            ),
        ]);
        let channel_names = BTreeMap::from([(200u64, "工匠工坊".to_owned())]);
        let remotes = vec![SameOwnerNodeProjection {
            node_id: "node-b".to_owned(),
            connected: true,
            snapshot: NodeTopologySnapshot {
                node_id: "node-b".to_owned(),
                display_name: None,
                version: "0.24.3".to_owned(),
                bots: Vec::new(),
                routes: vec![RemoteRouteSummary {
                    lane_key: "remote-solo".to_owned(),
                    bot_actor: "rem".to_owned(),
                    channel_id: 500,
                    trust_domain: "company".to_owned(),
                    is_desktop: false,
                    in_flight: false,
                    queued: 0,
                    model_label: "gemini".to_owned(),
                    display_name: "🌐 远端助手".to_owned(),
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                    channel_name: Some("🌐·远端助手".to_owned()),
                    ingress_routable: true,
                }],
                clones: vec![RemoteCloneSummary {
                    clone_id: "r-clone-1".to_owned(),
                    owner_bot: "rem".to_owned(),
                    name: "项目架构评审与自动化验收方案甲".to_owned(),
                    thread_id: 9501,
                    parent_channel: 200,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                }],
                active_routes: 1,
                active_clones: 1,
                pending_ask_count: 0,
                pending_asks: Vec::new(),
                recent_completions: Vec::new(),
                offline_waiters_count: 0,
                degraded_lanes_count: 0,
                updated_epoch: 1,
            },
        }];

        // Alias lint flags short alias & duplicate across targets, never flags solo `#emoji·name`.
        let alias_warns = lint_config_aliases(&aliases);
        assert!(
            alias_warns
                .iter()
                .any(|w| w.code == "alias_empty_or_too_short" && w.target == "beta")
        );
        assert!(alias_warns.iter().any(|w| {
            w.code == "duplicate_ingress_alias"
                && w.target == "beta"
                && w.conflict_with.as_deref() == Some("alpha")
        }));
        assert!(
            !alias_warns
                .iter()
                .any(|w| w.code == "leading_emoji_or_symbol")
        );

        let local = vec![
            mk_clone("c-clean", "alpha", 100, "支付联调验收", CloneStatus::Active),
            mk_clone("c-dup", "alpha", 100, "支付联调验收", CloneStatus::Active),
            mk_clone("c-arch", "alpha", 100, "归档旧任务", CloneStatus::Archived),
            mk_clone(
                "c-long-a",
                "beta",
                200,
                "订单中心稳定性治理专项子任务甲",
                CloneStatus::Active,
            ),
        ];

        // Clean distinctive name against archived clone produces zero warnings.
        let clean = lint_clone_name(
            &daemon,
            "c-new",
            "归档旧任务",
            "alpha",
            100,
            &local,
            &remotes,
            &aliases,
            &channel_names,
        );
        assert!(
            clean.is_empty(),
            "archived clones must not trigger duplicates: {clean:?}"
        );

        // Too short + leading emoji + solo/alias collision.
        let w_bad = lint_clone_name(
            &daemon,
            "c-bad",
            "🧪工匠",
            "beta",
            200,
            &local,
            &remotes,
            &aliases,
            &channel_names,
        );
        let codes: BTreeSet<&str> = w_bad.iter().map(|w| w.code.as_str()).collect();
        assert!(codes.contains("too_short_for_ocr"), "{codes:?}");
        assert!(codes.contains("leading_emoji_or_symbol"), "{codes:?}");
        assert!(codes.contains("solo_or_alias_collision"), "{codes:?}");

        // Duplicate active clone name.
        let w_dup = lint_clone_name(
            &daemon,
            "c-dup2",
            "支付-联调验收",
            "alpha",
            100,
            &local,
            &remotes,
            &aliases,
            &channel_names,
        );
        assert!(
            w_dup
                .iter()
                .any(|w| w.code == "duplicate_active_clone_name"),
            "{w_dup:?}"
        );

        // Truncated 22-column prefix collision against synced remote clone on same parent channel.
        let w_pref = lint_clone_name(
            &daemon,
            "c-pref",
            "项目架构评审与自动化验收方案乙",
            "beta",
            200,
            &local,
            &remotes,
            &aliases,
            &channel_names,
        );
        assert!(
            w_pref.iter().any(|w| {
                w.code == "truncated_prefix_collision"
                    && w.conflict_with.as_deref() == Some("node-b:r-clone-1")
            }),
            "{w_pref:?}"
        );

        // Distinctive prefix first on same parent channel clears truncation collision.
        let w_distinct = lint_clone_name(
            &daemon,
            "c-dist",
            "方案乙·项目架构评审与自动化验收",
            "beta",
            200,
            &local,
            &remotes,
            &aliases,
            &channel_names,
        );
        assert!(w_distinct.is_empty(), "{w_distinct:?}");
    }

    #[test]
    fn parse_channel_update_and_guild_create_validate_guild_and_names() {
        let guild = Id::new(3).unwrap();
        let ch_ok = json!({
            "t": "CHANNEL_UPDATE",
            "d": {"guild_id": "3", "id": "100", "name": "👑·领航员"}
        });
        let ev = parse_channel_update_event(&ch_ok, guild).unwrap();
        assert_eq!(ev.channel_id, 100);
        assert_eq!(ev.name, "👑·领航员");
        assert!(parse_channel_update_event(&ch_ok, Id::new(9).unwrap()).is_none());

        let ch_bad = json!({
            "t": "CHANNEL_UPDATE",
            "d": {"guild_id": "3", "id": "100", "name": "bad\nname"}
        });
        assert!(parse_channel_update_event(&ch_bad, guild).is_none());

        let gc = json!({
            "t": "GUILD_CREATE",
            "d": {
                "id": "3",
                "channels": [
                    {"id": "100", "name": "👑·Alpha"},
                    {"id": "200", "name": "🔧·工匠"},
                    {"id": "0", "name": "skip-zero"},
                    {"id": "300", "name": "   "}
                ]
            }
        });
        let parsed = parse_guild_create_channel_names(&gc, guild).unwrap();
        assert_eq!(
            parsed,
            vec![(100, "👑·Alpha".to_owned()), (200, "🔧·工匠".to_owned())]
        );
        assert!(parse_guild_create_channel_names(&gc, Id::new(9).unwrap()).is_none());
    }

    #[test]
    fn lint_solo_channel_name_allows_single_emoji_and_flags_only_severe_conflicts() {
        let daemon = mk_daemon();
        let aliases = BTreeMap::from([
            ("alpha".to_owned(), vec!["领航员".to_owned()]),
            ("beta".to_owned(), vec!["工坊主".to_owned()]),
        ]);
        let ch_names = BTreeMap::from([(200u64, "🔧·工匠".to_owned())]);

        // Single leading emoji & short 2-char name & own alias are never warned.
        assert!(
            lint_solo_channel_name(
                &daemon,
                100,
                "alpha",
                "👑·领航员",
                None,
                &[],
                &aliases,
                &ch_names,
            )
            .is_empty()
        );
        assert!(
            lint_solo_channel_name(
                &daemon,
                100,
                "alpha",
                "👑·艾a",
                None,
                &[],
                &aliases,
                &ch_names,
            )
            .is_empty()
        );

        // Severe: < 2 normalized chars.
        let too_short = lint_solo_channel_name(
            &daemon,
            100,
            "alpha",
            "👑·x",
            None,
            &[],
            &aliases,
            &ch_names,
        );
        assert_eq!(too_short.len(), 1);
        assert_eq!(too_short[0].code, "solo_channel_too_short");

        // Severe: collides with another active solo channel or alias.
        let col_ch = lint_solo_channel_name(
            &daemon,
            100,
            "alpha",
            "🔧·工匠",
            None,
            &[],
            &aliases,
            &ch_names,
        );
        assert!(
            col_ch.iter().any(|w| w.code == "solo_channel_collision"
                && w.conflict_with.as_deref() == Some("beta")),
            "{col_ch:?}"
        );
        let col_al = lint_solo_channel_name(
            &daemon,
            100,
            "alpha",
            "👑·工坊主",
            None,
            &[],
            &aliases,
            &ch_names,
        );
        assert!(
            col_al.iter().any(|w| w.code == "solo_channel_collision"
                && w.conflict_with.as_deref() == Some("beta")),
            "{col_al:?}"
        );
    }
}
