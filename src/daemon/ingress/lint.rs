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
    daemon::{
        clone::{CloneRecord, CloneStatus},
        federation::control::SameOwnerNodeProjection,
    },
    daemon_config::ValidatedDaemon,
    live_trace::{char_display_width, display_width},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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
}
