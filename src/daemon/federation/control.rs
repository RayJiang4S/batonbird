//! Same-owner multi-node control plane (`Layer 2` & `Layer 3`, `v0.18.0`):
//! - Sanitized `TopologySync` projection registry enforcing `1 Bot Token = 1 Home Node`
//!   and per-node `allowed_trust_domains` fail-closed isolation.
//! - Transparent slash-command, autocomplete, and component button RPC handlers.
//! - Concurrent read-only fan-out helpers for global `/status all`, `/quota`, `/jobs`.
use super::{
    FederationManager,
    auth::{is_domain_allowed_for_node, sha256_hex},
    transport,
};
use crate::{
    daemon::{
        clone::{CloneRegistry, CloneStatus},
        desktop_ipc::DesktopIpcContext,
        jobs,
        quota::{self, QuotaPool, QuotaSnapshot},
        slash, slash_exec,
        slash_model::{self, effective_lane_model_and_pool},
    },
    daemon_config::{DaemonRuntimeSpec, FederationNodeConfig, NodeTrustTier, ValidatedDaemon},
    i18n::Locale,
    live_trace::now_epoch_secs,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, atomic::Ordering},
    thread,
    time::Duration,
};

pub const PATH_CONTROL_SLASH: &str = "/v1/federation/control/slash";
pub const PATH_CONTROL_AUTOCOMPLETE: &str = "/v1/federation/control/autocomplete";
pub const PATH_CONTROL_COMPONENT: &str = "/v1/federation/control/component";
pub const PATH_CONTROL_STATUS_ALL: &str = "/v1/federation/control/status_all";
pub const PATH_CONTROL_QUOTA: &str = "/v1/federation/control/quota";
pub const PATH_CONTROL_JOBS: &str = "/v1/federation/control/jobs";
pub const PATH_CONTROL_JOBS_DISPATCH: &str = "/v1/federation/control/jobs_dispatch";
pub const PATH_CONTROL_COCKPIT_CLEAR_RECENT: &str = "/v1/federation/control/cockpit/clear_recent";
pub const PATH_CONTROL_INGRESS_FORWARD: &str = "/v1/federation/control/ingress/forward";
pub const INGRESS_FORWARD_MAX_AUDIO_BYTES: usize = 4 * 1024 * 1024;
pub const INGRESS_FORWARD_MAX_BODY_BYTES: usize = 6 * 1024 * 1024;

pub(crate) const REMOTE_SLASH_TIMEOUT: Duration = Duration::from_secs(8);
pub(crate) const REMOTE_AUTOCOMPLETE_TIMEOUT: Duration = Duration::from_millis(2200);
pub(crate) const REMOTE_FANOUT_TIMEOUT: Duration = Duration::from_secs(3);
pub(crate) const REMOTE_INGRESS_FORWARD_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RemoteBotSummary {
    pub(crate) actor_key: String,
    pub(crate) bot_id: u64,
    pub(crate) display_name: String,
    pub(crate) online: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RemoteRouteSummary {
    pub(crate) lane_key: String,
    pub(crate) bot_actor: String,
    pub(crate) channel_id: u64,
    pub(crate) trust_domain: String,
    pub(crate) is_desktop: bool,
    pub(crate) in_flight: bool,
    pub(crate) queued: u64,
    pub(crate) model_label: String,
    pub(crate) display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) started_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) stage_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) badge_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) channel_name: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) ingress_routable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RemoteCloneSummary {
    pub(crate) clone_id: String,
    pub(crate) name: String,
    pub(crate) owner_bot: String,
    pub(crate) thread_id: u64,
    pub(crate) parent_channel: u64,
    pub(crate) trust_domain: String,
    pub(crate) engine: String,
    pub(crate) is_desktop_proxy: bool,
    pub(crate) in_flight: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) started_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) stage_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) badge_label: Option<String>,
}

fn default_remote_recent_ok() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RemotePendingAskSummary {
    pub(crate) actor: String,
    pub(crate) owner_display: String,
    pub(crate) channel_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) message_id: Option<u64>,
    #[serde(default)]
    pub(crate) is_clone: bool,
    pub(crate) title: String,
    #[serde(default)]
    pub(crate) danger: bool,
    pub(crate) expires_epoch: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RemoteRecentCompletionSummary {
    pub(crate) owner_bot: String,
    pub(crate) owner_display: String,
    pub(crate) channel_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) message_id: Option<u64>,
    #[serde(default)]
    pub(crate) is_clone: bool,
    #[serde(default = "default_remote_recent_ok")]
    pub(crate) ok: bool,
    #[serde(default)]
    pub(crate) soft_stale: bool,
    pub(crate) ended_epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) summary: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct NodeTopologySnapshot {
    pub(crate) node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) display_name: Option<String>,
    pub(crate) version: String,
    #[serde(default)]
    pub(crate) bots: Vec<RemoteBotSummary>,
    #[serde(default)]
    pub(crate) routes: Vec<RemoteRouteSummary>,
    #[serde(default)]
    pub(crate) clones: Vec<RemoteCloneSummary>,
    #[serde(default)]
    pub(crate) active_routes: u64,
    #[serde(default)]
    pub(crate) active_clones: u64,
    #[serde(default)]
    pub(crate) pending_ask_count: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) pending_asks: Vec<RemotePendingAskSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) recent_completions: Vec<RemoteRecentCompletionSummary>,
    #[serde(default)]
    pub(crate) offline_waiters_count: usize,
    #[serde(default)]
    pub(crate) degraded_lanes_count: usize,
    #[serde(default)]
    pub(crate) updated_epoch: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RemoteOwnerRef {
    pub(crate) node_id: String,
    pub(crate) lane_key: String,
    pub(crate) trust_domain: String,
    pub(crate) online: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TopologyConflict {
    pub(crate) node_id: String,
    pub(crate) kind: &'static str,
    pub(crate) conflict_id: String,
    pub(crate) existing_owner: String,
}

#[derive(Clone, Debug)]
pub(crate) struct SameOwnerNodeProjection {
    pub(crate) node_id: String,
    pub(crate) connected: bool,
    pub(crate) snapshot: NodeTopologySnapshot,
}

#[derive(Default)]
struct TopologyState {
    nodes: BTreeMap<String, SameOwnerNodeProjection>,
    channel_index: BTreeMap<u64, RemoteOwnerRef>,
    lane_index: BTreeMap<String, RemoteOwnerRef>,
    conflicts: BTreeMap<String, TopologyConflict>,
}

impl TopologyState {
    fn rebuild_indices(&mut self) {
        self.channel_index.clear();
        self.lane_index.clear();
        for proj in self.nodes.values() {
            for r in &proj.snapshot.routes {
                let owner = RemoteOwnerRef {
                    node_id: proj.node_id.clone(),
                    lane_key: r.lane_key.clone(),
                    trust_domain: r.trust_domain.clone(),
                    online: proj.connected,
                };
                self.channel_index.insert(r.channel_id, owner.clone());
                self.lane_index.insert(r.lane_key.clone(), owner);
            }
            for c in &proj.snapshot.clones {
                let owner = RemoteOwnerRef {
                    node_id: proj.node_id.clone(),
                    lane_key: c.clone_id.clone(),
                    trust_domain: c.trust_domain.clone(),
                    online: proj.connected,
                };
                self.channel_index.insert(c.thread_id, owner.clone());
                self.lane_index.insert(c.clone_id.clone(), owner);
            }
        }
    }
}

/// In-memory Hub projection cache (`Home-Node Authoritative`).
pub(crate) struct TopologyRegistry {
    state: Mutex<TopologyState>,
}

impl TopologyRegistry {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(TopologyState::default()),
        }
    }

    pub(crate) fn register_snapshot(
        &self,
        local_daemon: &ValidatedDaemon,
        local_clones: &CloneRegistry,
        node_cfg: &FederationNodeConfig,
        snapshot: NodeTopologySnapshot,
    ) -> std::result::Result<(), TopologyConflict> {
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let record_conflict = |st: &mut TopologyState, conflict: TopologyConflict| {
            st.conflicts
                .insert(conflict.node_id.clone(), conflict.clone());
            conflict
        };
        if node_cfg.trust_tier != NodeTrustTier::SameOwner {
            return Err(record_conflict(
                &mut st,
                TopologyConflict {
                    node_id: node_cfg.node_id.clone(),
                    kind: "trust_tier_forbidden",
                    conflict_id: node_cfg.node_id.clone(),
                    existing_owner: "local".to_owned(),
                },
            ));
        }
        if snapshot.node_id != node_cfg.node_id {
            return Err(record_conflict(
                &mut st,
                TopologyConflict {
                    node_id: node_cfg.node_id.clone(),
                    kind: "trust_tier_forbidden",
                    conflict_id: snapshot.node_id,
                    existing_owner: node_cfg.node_id.clone(),
                },
            ));
        }
        if node_cfg.allowed_trust_domains.is_empty() {
            return Err(record_conflict(
                &mut st,
                TopologyConflict {
                    node_id: node_cfg.node_id.clone(),
                    kind: "trust_domain_denied",
                    conflict_id: "*".to_owned(),
                    existing_owner: "policy".to_owned(),
                },
            ));
        }
        for r in &snapshot.routes {
            if !is_domain_allowed_for_node(node_cfg, &r.trust_domain) {
                return Err(record_conflict(
                    &mut st,
                    TopologyConflict {
                        node_id: node_cfg.node_id.clone(),
                        kind: "trust_domain_denied",
                        conflict_id: r.trust_domain.clone(),
                        existing_owner: "policy".to_owned(),
                    },
                ));
            }
        }
        for c in &snapshot.clones {
            if !is_domain_allowed_for_node(node_cfg, &c.trust_domain) {
                return Err(record_conflict(
                    &mut st,
                    TopologyConflict {
                        node_id: node_cfg.node_id.clone(),
                        kind: "trust_domain_denied",
                        conflict_id: c.trust_domain.clone(),
                        existing_owner: "policy".to_owned(),
                    },
                ));
            }
        }

        // Enforce `1 Bot Token = 1 Home Node` across local daemon + all other remote nodes.
        for b in &snapshot.bots {
            if local_daemon
                .bots
                .values()
                .any(|lb| lb.bot.get() == b.bot_id)
            {
                return Err(record_conflict(
                    &mut st,
                    TopologyConflict {
                        node_id: node_cfg.node_id.clone(),
                        kind: "bot_id_conflict",
                        conflict_id: b.bot_id.to_string(),
                        existing_owner: "local".to_owned(),
                    },
                ));
            }
            let dup_owner = st.nodes.iter().find_map(|(other_id, proj)| {
                (other_id != &node_cfg.node_id
                    && proj.snapshot.bots.iter().any(|ob| ob.bot_id == b.bot_id))
                .then(|| other_id.clone())
            });
            if let Some(existing_owner) = dup_owner {
                return Err(record_conflict(
                    &mut st,
                    TopologyConflict {
                        node_id: node_cfg.node_id.clone(),
                        kind: "bot_id_conflict",
                        conflict_id: b.bot_id.to_string(),
                        existing_owner,
                    },
                ));
            }
        }

        // Enforce global uniqueness on Discord channel IDs and active clone thread IDs.
        let incoming_channels = snapshot
            .routes
            .iter()
            .map(|r| r.channel_id)
            .chain(snapshot.clones.iter().map(|c| c.thread_id));
        for ch_id in incoming_channels {
            if local_daemon
                .routes
                .iter()
                .any(|lr| lr.spec.channel.get() == ch_id)
                || local_clones
                    .find_by_thread_id(ch_id)
                    .is_some_and(|c| c.status == CloneStatus::Active)
            {
                return Err(record_conflict(
                    &mut st,
                    TopologyConflict {
                        node_id: node_cfg.node_id.clone(),
                        kind: "channel_id_conflict",
                        conflict_id: ch_id.to_string(),
                        existing_owner: "local".to_owned(),
                    },
                ));
            }
            let dup_owner = st.nodes.iter().find_map(|(other_id, proj)| {
                if other_id == &node_cfg.node_id {
                    return None;
                }
                let hit = proj.snapshot.routes.iter().any(|r| r.channel_id == ch_id)
                    || proj.snapshot.clones.iter().any(|c| c.thread_id == ch_id);
                hit.then(|| other_id.clone())
            });
            if let Some(existing_owner) = dup_owner {
                return Err(record_conflict(
                    &mut st,
                    TopologyConflict {
                        node_id: node_cfg.node_id.clone(),
                        kind: "channel_id_conflict",
                        conflict_id: ch_id.to_string(),
                        existing_owner,
                    },
                ));
            }
        }

        st.conflicts.remove(&node_cfg.node_id);
        st.nodes.insert(
            node_cfg.node_id.clone(),
            SameOwnerNodeProjection {
                node_id: node_cfg.node_id.clone(),
                connected: true,
                snapshot,
            },
        );
        st.rebuild_indices();
        Ok(())
    }

    pub(crate) fn mark_node_disconnected(&self, node_id: &str) {
        if let Ok(mut st) = self.state.lock()
            && let Some(proj) = st.nodes.get_mut(node_id)
        {
            proj.connected = false;
            st.rebuild_indices();
        }
    }

    pub(crate) fn resolve_channel_owner(&self, channel_id: u64) -> Option<RemoteOwnerRef> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.channel_index.get(&channel_id).cloned())
    }

    pub(crate) fn resolve_lane_owner(&self, lane_key: &str) -> Option<RemoteOwnerRef> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.lane_index.get(lane_key).cloned())
    }

    pub(crate) fn same_owner_snapshots(&self) -> Vec<SameOwnerNodeProjection> {
        self.state
            .lock()
            .ok()
            .map(|st| st.nodes.values().cloned().collect())
            .unwrap_or_default()
    }

    pub(crate) fn conflict_for(&self, node_id: &str) -> Option<TopologyConflict> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.conflicts.get(node_id).cloned())
    }

    #[cfg(test)]
    pub(crate) fn conflicts(&self) -> BTreeMap<String, TopologyConflict> {
        self.state
            .lock()
            .ok()
            .map(|st| st.conflicts.clone())
            .unwrap_or_default()
    }
}

pub(crate) fn compute_topology_digest(snap: &NodeTopologySnapshot) -> String {
    let mut normalized = snap.clone();
    normalized.updated_epoch = 0;
    let bytes = serde_json::to_vec(&normalized).unwrap_or_default();
    sha256_hex(&bytes)
}

/// Build a strictly sanitized `TopologySync` snapshot filtered to `peer.allowed_trust_domains`.
pub(crate) fn collect_local_topology_snapshot(
    ctx: &DesktopIpcContext,
    fed: &FederationManager,
    peer: &FederationNodeConfig,
) -> NodeTopologySnapshot {
    let tel_snap = ctx
        .telemetry
        .snapshot(&ctx.daemon, ctx.hub.as_deref(), &ctx.socket_path);
    let catalog = ctx.model_catalog.cached_agy();
    let trace_reg = crate::daemon::trace_observer::global_trace_registry();
    let ops = crate::daemon::watchdog::collect_operational_health_with_work(
        &ctx.daemon,
        ctx.hub.as_deref(),
        &ctx.telemetry,
        Some(&ctx.clones),
        Some(&ctx.ask_store),
        trace_reg.as_deref(),
    );

    let trace_entries = trace_reg.as_deref().map(|r| r.list()).unwrap_or_default();
    let hub_statuses = ctx
        .hub
        .as_ref()
        .map(|h| h.bot_statuses())
        .unwrap_or_default();
    let hub_busy_actors: std::collections::BTreeSet<String> = hub_statuses
        .iter()
        .filter_map(|st| {
            let bot = st["bot"].as_str()?;
            let is_busy = !st["in_flight"].is_null()
                || st["active_trace"].as_bool().unwrap_or(false)
                || st["run_state"].as_str() == Some("RUN_STATE_RUNNING");
            is_busy.then(|| bot.to_owned())
        })
        .collect();

    let mut allowed_bots = std::collections::BTreeSet::new();
    let mut routes = Vec::new();
    for r in &ctx.daemon.routes {
        if !r.spec.mode.is_live() || !is_domain_allowed_for_node(peer, &r.spec.trust_domain) {
            continue;
        }
        allowed_bots.insert(r.bot.actor_key.clone());
        let lane_tel = tel_snap["lanes"].as_array().and_then(|arr| {
            arr.iter()
                .find(|l| l["lane_key"].as_str() == Some(&r.spec.lane_key))
        });
        let ov = ctx.overrides.get(&r.spec.lane_key);
        let hot_route = slash::refresh_hot_desktop_route(&ctx.daemon, r);
        let (_, model_label, _, _, _) = effective_lane_model_and_pool(
            &hot_route,
            ov.as_ref(),
            &catalog,
            ctx.daemon.default_locale,
        );
        let is_desktop = matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. });
        let trace_match = trace_entries.iter().find(|e| {
            e.channel_id == r.spec.channel.get()
                && ctx.clones.find_by_thread_id(e.channel_id).is_none()
        });
        let started_epoch = trace_match
            .filter(|e| e.started_epoch > 0)
            .map(|e| e.started_epoch);
        let stage_note = trace_match
            .and_then(|e| e.header_note.as_deref())
            .and_then(|n| crate::daemon::cockpit::sanitize_note_text(n, 48));
        let in_flight = lane_tel.is_some_and(|l| l["in_flight"] == true)
            || trace_match.is_some()
            || (is_desktop && hub_busy_actors.contains(&r.bot.actor_key));
        let badge_label = match &hot_route.spec.runtime {
            DaemonRuntimeSpec::DesktopPull { desktop_model, .. } => {
                let eff_m = ov
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .filter(|m| crate::neon::is_valid_desktop_model(m))
                    .or(desktop_model.as_deref());
                eff_m.and_then(|m| crate::daemon::model_badge::format_agy_badge_model(m, None))
            }
            DaemonRuntimeSpec::Agy { models, .. } => {
                let eff_engine =
                    crate::daemon::overrides::effective_engine_for_route(&hot_route, ov.as_ref());
                let eff_m = ov
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .unwrap_or_else(|| {
                        if eff_engine == crate::daemon::engines::ActiveEngine::Agy {
                            models
                                .first()
                                .map(|s| s.as_str())
                                .filter(|s| !s.trim().is_empty())
                                .unwrap_or(crate::neon::MODEL)
                        } else {
                            eff_engine.adapter().default_model()
                        }
                    });
                let eff_p = if eff_engine == crate::daemon::engines::ActiveEngine::Agy {
                    ov.as_ref().and_then(|o| o.planner.as_deref()).or_else(|| {
                        models
                            .get(1)
                            .map(|s| s.as_str())
                            .filter(|s| !s.trim().is_empty())
                    })
                } else {
                    None
                };
                let eff_e = ov.as_ref().and_then(|o| o.effort.as_deref());
                crate::daemon::model_badge::format_headless_badge_model(
                    eff_engine, eff_m, eff_p, eff_e,
                )
            }
            DaemonRuntimeSpec::Codex { model, effort, .. } => {
                let eff_engine =
                    crate::daemon::overrides::effective_engine_for_route(&hot_route, ov.as_ref());
                let eff_m = ov
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .unwrap_or_else(|| {
                        if eff_engine == crate::daemon::engines::ActiveEngine::Codex {
                            model.as_str()
                        } else {
                            eff_engine.adapter().default_model()
                        }
                    });
                let eff_p = if eff_engine == crate::daemon::engines::ActiveEngine::Agy {
                    ov.as_ref().and_then(|o| o.planner.as_deref())
                } else {
                    None
                };
                let eff_e = ov.as_ref().and_then(|o| o.effort.as_deref()).or_else(|| {
                    (eff_engine == crate::daemon::engines::ActiveEngine::Codex)
                        .then_some(effort.as_str())
                });
                crate::daemon::model_badge::format_headless_badge_model(
                    eff_engine, eff_m, eff_p, eff_e,
                )
            }
        };
        routes.push(RemoteRouteSummary {
            lane_key: r.spec.lane_key.clone(),
            bot_actor: r.bot.actor_key.clone(),
            channel_id: r.spec.channel.get(),
            trust_domain: r.spec.trust_domain.clone(),
            is_desktop,
            in_flight,
            queued: lane_tel.and_then(|l| l["queued"].as_u64()).unwrap_or(0),
            model_label: crate::live_trace::shorten_long_paths_in_text(&model_label),
            display_name: slash::human_bot_title(&r.bot),
            started_epoch,
            stage_note,
            badge_label,
            channel_name: fed.local_channel_name(r.spec.channel.get()).or_else(|| {
                ctx.daemon
                    .ingress_channel_names_snapshot()
                    .remove(&r.spec.channel.get())
            }),
            ingress_routable: r.spec.mode == crate::daemon_config::LaneMode::Active
                && matches!(
                    r.spec.surface,
                    crate::daemon_config::RouteSurfaceSpec::PrivateSolo
                )
                && !crate::collab::is_restricted_shared_domain(&r.spec.trust_domain),
        });
    }

    let mut clones = Vec::new();
    for c in ctx.clones.list(None, false) {
        let proxy_peer_disabled = c
            .desktop_actor
            .as_deref()
            .is_some_and(|da| ctx.daemon.hot_local_peer(da).is_some_and(|lp| !lp.enabled));
        if c.status != CloneStatus::Active
            || !is_domain_allowed_for_node(peer, &c.trust_domain)
            || proxy_peer_disabled
        {
            continue;
        }
        allowed_bots.insert(c.owner_bot.clone());
        let is_desktop_proxy = c.desktop_actor.is_some();
        let ov = ctx.overrides.get(&c.clone_id);
        let eff_engine = ov.as_ref().and_then(|o| o.engine).unwrap_or(c.engine);
        let engine = if is_desktop_proxy {
            "desktop".to_owned()
        } else {
            eff_engine.as_str().to_owned()
        };
        let trace_match = trace_entries
            .iter()
            .find(|e| e.channel_id == c.thread_id || e.actor_key == c.clone_id);
        let started_epoch = trace_match
            .filter(|e| e.started_epoch > 0)
            .map(|e| e.started_epoch);
        let stage_note = trace_match
            .and_then(|e| e.header_note.as_deref())
            .and_then(|n| crate::daemon::cockpit::sanitize_note_text(n, 48));
        let in_flight = ctx.clones.is_in_flight(&c.clone_id)
            || trace_match.is_some()
            || c.desktop_actor
                .as_deref()
                .is_some_and(|da| hub_busy_actors.contains(da));
        let badge_label = if is_desktop_proxy {
            let eff_m = ov
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                .or(c.model.as_deref());
            eff_m.and_then(|m| crate::daemon::model_badge::format_agy_badge_model(m, None))
        } else {
            let eff_m = ov
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .or(c.model.as_deref())
                .unwrap_or_else(|| eff_engine.adapter().default_model());
            let eff_p = ov
                .as_ref()
                .and_then(|o| o.planner.as_deref())
                .or(c.planner.as_deref());
            let eff_e = ov
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .or(c.effort.as_deref());
            crate::daemon::model_badge::format_headless_badge_model(eff_engine, eff_m, eff_p, eff_e)
        };
        clones.push(RemoteCloneSummary {
            clone_id: c.clone_id.clone(),
            name: c.name.clone(),
            owner_bot: c.owner_bot.clone(),
            thread_id: c.thread_id,
            parent_channel: c.parent_channel,
            trust_domain: c.trust_domain.clone(),
            engine,
            is_desktop_proxy,
            in_flight,
            started_epoch,
            stage_note,
            badge_label,
        });
    }

    let pending_asks: Vec<RemotePendingAskSummary> = ctx
        .ask_store
        .list_pending(std::time::Instant::now())
        .into_iter()
        .filter_map(|ask| {
            if let Some(rec) = ctx.clones.find_by_thread_id(ask.channel_id) {
                if !is_domain_allowed_for_node(peer, &rec.trust_domain) {
                    return None;
                }
                let title =
                    crate::daemon::cockpit::sanitize_note_text(&ask.title, 56).unwrap_or_default();
                return Some(RemotePendingAskSummary {
                    actor: ask.actor,
                    owner_display: ctx.daemon.actor_display_name(&rec.owner_bot),
                    channel_id: ask.channel_id,
                    message_id: ask.message_id,
                    is_clone: true,
                    title,
                    danger: ask.danger,
                    expires_epoch: ask.expires_epoch,
                });
            }
            let route = ctx.daemon.routes.iter().find(|r| {
                r.spec.mode.is_live()
                    && (r.spec.channel.get() == ask.channel_id
                        || r.spec.lane_key == ask.actor
                        || r.bot.actor_key == ask.actor)
            });
            let domain = route
                .map(|r| r.spec.trust_domain.as_str())
                .or_else(|| ctx.daemon.actor_trust_domain(&ask.actor))?;
            if !is_domain_allowed_for_node(peer, domain) {
                return None;
            }
            let owner_bot = route
                .map(|r| r.bot.actor_key.as_str())
                .unwrap_or(ask.actor.as_str());
            let owner_display = ctx.daemon.actor_display_name(owner_bot);
            let title =
                crate::daemon::cockpit::sanitize_note_text(&ask.title, 56).unwrap_or_default();
            Some(RemotePendingAskSummary {
                actor: ask.actor,
                owner_display,
                channel_id: ask.channel_id,
                message_id: ask.message_id,
                is_clone: false,
                title,
                danger: ask.danger,
                expires_epoch: ask.expires_epoch,
            })
        })
        .take(12)
        .collect();

    let recent_completions: Vec<RemoteRecentCompletionSummary> =
        crate::daemon::cockpit::snapshot_recent_completions(&ctx.daemon, &ctx.clones)
            .into_iter()
            .filter_map(|it| {
                let domain = if it.is_clone {
                    ctx.clones
                        .find_by_thread_id(it.channel_id)
                        .map(|r| r.trust_domain)
                } else {
                    ctx.daemon
                        .routes
                        .iter()
                        .find(|r| r.spec.mode.is_live() && r.spec.channel.get() == it.channel_id)
                        .map(|r| r.spec.trust_domain.clone())
                        .or_else(|| {
                            ctx.daemon
                                .actor_trust_domain(&it.owner_bot)
                                .map(str::to_owned)
                        })
                }?;
                if !is_domain_allowed_for_node(peer, &domain) {
                    return None;
                }
                let summary = it
                    .summary
                    .as_deref()
                    .and_then(|s| crate::daemon::cockpit::sanitize_note_text(s, 48));
                Some(RemoteRecentCompletionSummary {
                    owner_bot: it.owner_bot,
                    owner_display: it.owner_display,
                    channel_id: it.channel_id,
                    message_id: it.message_id,
                    is_clone: it.is_clone,
                    ok: it.ok,
                    soft_stale: it.soft_stale,
                    ended_epoch: it.ended_epoch,
                    summary,
                })
            })
            .take(12)
            .collect();

    let mut bots = Vec::new();
    for actor_key in allowed_bots {
        let Some(bot) = ctx.daemon.bots.get(&actor_key) else {
            continue;
        };
        let online = tel_snap["bots"]
            .as_array()
            .and_then(|arr| {
                arr.iter()
                    .find(|b| b["actor_key"].as_str() == Some(&actor_key))
            })
            .is_some_and(|b| b["online"] == true);
        bots.push(RemoteBotSummary {
            actor_key: actor_key.clone(),
            bot_id: bot.bot.get(),
            display_name: slash::human_bot_title(bot),
            online,
        });
    }

    NodeTopologySnapshot {
        node_id: fed.config.node_id.clone(),
        display_name: ctx.daemon.hot_local_node_display_name(),
        version: crate::daemon::VERSION.to_owned(),
        bots,
        active_routes: routes.iter().filter(|r| r.in_flight).count() as u64,
        active_clones: clones.iter().filter(|c| c.in_flight).count() as u64,
        routes,
        clones,
        pending_ask_count: ops.pending_ask_count as u64,
        pending_asks,
        recent_completions,
        offline_waiters_count: ops.offline_waiters.len(),
        degraded_lanes_count: ops.degraded_lanes.len(),
        updated_epoch: now_epoch_secs(),
    }
}

fn parse_locale(raw: Option<&str>, default: Locale) -> Locale {
    match raw.unwrap_or("") {
        "en" => Locale::En,
        "zh-CN" | "zh_cn" | "zh" => Locale::ZhCn,
        _ => default,
    }
}

fn target_trust_domain(target: &slash_exec::ExactSlashTarget) -> &str {
    match target {
        slash_exec::ExactSlashTarget::Route(r) => &r.spec.trust_domain,
        slash_exec::ExactSlashTarget::Clone(c) => &c.trust_domain,
    }
}

fn node_footer_text(node_id: &str, locale: Locale) -> String {
    match locale {
        Locale::En => format!("Node {node_id} · 0-Token · Only visible to you"),
        Locale::ZhCn => format!("节点 {node_id} · 0-Token · 仅自己可见"),
    }
}

fn tag_card_node_footer(mut card: Value, node_id: &str, locale: Locale) -> Value {
    let tag = match locale {
        Locale::En => format!(" · node `{node_id}`"),
        Locale::ZhCn => format!(" · 节点 `{node_id}`"),
    };
    if let Some(top) = card.as_array_mut()
        && let Some(container) = top.iter_mut().find(|v| v["type"].as_u64() == Some(17))
        && let Some(arr) = container
            .get_mut("components")
            .and_then(Value::as_array_mut)
        && let Some(last) = arr.iter_mut().rev().find(|item| item["type"] == 10)
        && let Some(content) = last.get("content").and_then(Value::as_str)
        && content.starts_with("-# ")
        && !content.contains(&format!("`{node_id}`"))
    {
        let updated = format!("{content}{tag}");
        last["content"] = Value::String(updated);
    }
    card
}

fn is_control_path(path: &str) -> bool {
    path.starts_with("/v1/federation/control/")
}

pub(crate) fn is_control_endpoint(path: &str) -> bool {
    is_control_path(path)
}

fn serialize_quota_pools(snap: &QuotaSnapshot, now_epoch: i64, locale: Locale) -> Vec<Value> {
    let mut pools = Vec::new();
    for p in [
        QuotaPool::Gemini,
        QuotaPool::Claude,
        QuotaPool::Codex,
        QuotaPool::Grok,
    ] {
        let visible = match p {
            QuotaPool::Gemini | QuotaPool::Claude => snap.has_agy(),
            QuotaPool::Codex => snap.has_codex(),
            QuotaPool::Grok => snap.has_grok(),
        };
        if !visible {
            continue;
        }
        pools.push(json!({
            "pool": p.as_str(),
            "section": quota::format_pool_section_with_heading_in(snap, p, now_epoch, locale),
        }));
    }
    pools
}

fn owner_allowed_for_peer(
    ctx: &DesktopIpcContext,
    peer_cfg: &FederationNodeConfig,
    owner: &str,
) -> bool {
    let matched_routes: Vec<_> = ctx
        .daemon
        .routes
        .iter()
        .filter(|r| r.spec.bot_actor == owner)
        .collect();
    if matched_routes.is_empty() {
        return true;
    }
    matched_routes
        .iter()
        .any(|r| is_domain_allowed_for_node(peer_cfg, &r.spec.trust_domain))
}

fn build_remote_jobs_summary(
    ctx: &DesktopIpcContext,
    fed: &FederationManager,
    peer_cfg: &FederationNodeConfig,
    locale: Locale,
) -> Value {
    let jobs_dir = ctx
        .daemon
        .effective_jobs_dir()
        .or_else(jobs::default_scheduled_jobs_dir);
    let snap = jobs::load_jobs_snapshot(jobs_dir.as_deref());
    let allowed_entries: Vec<&jobs::JobEntry> = snap
        .entries
        .iter()
        .filter(|j| owner_allowed_for_peer(ctx, peer_cfg, &j.owner))
        .collect();
    let active: Vec<&jobs::JobEntry> = allowed_entries
        .iter()
        .copied()
        .filter(|j| j.enabled)
        .collect();
    let disabled_count = allowed_entries.iter().filter(|j| !j.enabled).count();
    let failed_count = active
        .iter()
        .filter(|j| j.health == jobs::JobHealth::Failed)
        .count();
    let blocked_count = active
        .iter()
        .filter(|j| j.health == jobs::JobHealth::Blocked)
        .count();
    let pending_wakes_count = ctx.wakes.list_pending(None).len();
    let issue_lines: Vec<String> = active
        .iter()
        .filter(|j| j.health.is_issue())
        .take(6)
        .map(|j| jobs::format_job_line(j, true, Some(&ctx.daemon), locale))
        .collect();
    // Sanitized entries omit local log file paths and raw prompts.
    let entries: Vec<Value> = allowed_entries
        .iter()
        .map(|j| {
            json!({
                "id": j.id,
                "owner": j.owner,
                "owner_label": jobs::owner_display_label_in(&j.owner, Some(&ctx.daemon), locale),
                "title": j.title,
                "tier": j.tier.as_str(),
                "engine": j.engine,
                "cron": j.cron,
                "enabled": j.enabled,
                "last_status": j.last_status,
                "last_time_short": j.last_time_short,
                "last_run_epoch": j.last_run_epoch,
                "health": j.health.as_str(),
            })
        })
        .collect();
    json!({
        "ok": true,
        "node_id": fed.config.node_id,
        "display_name": ctx.daemon.hot_local_node_display_name(),
        "source_missing": snap.source_missing,
        "active_count": active.len(),
        "disabled_count": disabled_count,
        "failed_count": failed_count,
        "blocked_count": blocked_count,
        "pending_wakes_count": pending_wakes_count,
        "issue_lines": issue_lines,
        "entries": entries,
    })
}

fn is_lane_busy_local(ctx: &DesktopIpcContext, lane_key: &str) -> bool {
    ctx.telemetry
        .lanes
        .get(lane_key)
        .is_some_and(crate::daemon::telemetry::LaneTelemetry::is_in_flight)
        || ctx.clones.is_in_flight(lane_key)
}

fn handle_remote_stop(
    ctx: &DesktopIpcContext,
    target: &slash_exec::ExactSlashTarget,
    locale: Locale,
) -> Value {
    let reply = match target {
        slash_exec::ExactSlashTarget::Route(r)
            if matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) =>
        {
            let busy = ctx
                .hub
                .as_ref()
                .and_then(|h| h.in_flight(&r.bot.actor_key))
                .is_some();
            if busy {
                locale
                    .pick(
                        "Desktop session is busy; stop it in the Antigravity desktop UI (queue head kept safe).",
                        "桌面会话正在运行中，请在 Antigravity 客户端 UI 点击停止（已保留队头安全）。",
                    )
                    .to_owned()
            } else {
                locale
                    .pick("Desktop lane is idle.", "当前桌面车道空闲，无需停止。")
                    .to_owned()
            }
        }
        slash_exec::ExactSlashTarget::Route(r)
            if matches!(
                r.spec.surface,
                crate::daemon_config::RouteSurfaceSpec::PrivateCollab { .. }
            ) =>
        {
            for route in &ctx.daemon.routes {
                if route.spec.mode.is_live()
                    && route.spec.channel.get() == r.spec.channel.get()
                    && let Some(lc) = ctx.lane_contexts.get(&route.spec.lane_key)
                {
                    lc.active_cancelled.store(true, Ordering::Release);
                }
            }
            locale
                .pick(
                    "⏹ Collaboration brake engaged; stop signal sent.",
                    "⏹ 已触发协作频道急刹并请求中断在途任务。",
                )
                .to_owned()
        }
        _ => {
            if let Some(lc) = ctx.lane_contexts.get(target.lane_key()) {
                lc.active_cancelled.store(true, Ordering::Release);
            } else if target.is_clone() {
                ctx.clones.cancel(target.lane_key());
            }
            let in_flight = is_lane_busy_local(ctx, target.lane_key());
            let title = match target {
                slash_exec::ExactSlashTarget::Route(r) => slash::human_bot_title(&r.bot),
                slash_exec::ExactSlashTarget::Clone(c) => format!("🧬 {}", c.name),
            };
            if in_flight {
                match locale {
                    Locale::En => {
                        format!("⏹ Stop signal sent to **{title}**; interrupting safely…")
                    }
                    Locale::ZhCn => {
                        format!("⏹ 已向 **{title}** 发送停止信号，正在安全中断…")
                    }
                }
            } else {
                match locale {
                    Locale::En => format!("**{title}** is currently idle."),
                    Locale::ZhCn => format!("当前 **{title}** 空闲（已置位取消标记防护）。"),
                }
            }
        }
    };
    crate::components_v2::status_notice_card(
        quota::COLOR_AMBER,
        locale.pick("⏹ Control", "⏹ 任务控制"),
        &reply,
        locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
    )
}

fn quota_for_control_rpc(
    fed: &FederationManager,
    cold_wait: Option<Duration>,
) -> Option<QuotaSnapshot> {
    quota_for_control_rpc_with_force(fed, cold_wait, false)
}

fn quota_for_control_rpc_with_force(
    fed: &FederationManager,
    cold_wait: Option<Duration>,
    force: bool,
) -> Option<QuotaSnapshot> {
    let store = fed.quota_store()?;
    if force {
        let store_bg = Arc::clone(&store);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let _ = thread::Builder::new()
            .name("fed-quota-force".to_owned())
            .spawn(move || {
                let snap = store_bg.force_refresh();
                let _ = tx.send(snap);
            });
        return match cold_wait {
            Some(wait) => rx
                .recv_timeout(wait)
                .ok()
                .or_else(|| store.cached_latest().map(|(s, _)| s)),
            None => store.cached_latest().map(|(s, _)| s),
        };
    }
    if let Some((snap, fresh)) = store.cached_latest() {
        if !fresh {
            let store_bg = Arc::clone(&store);
            let _ = thread::Builder::new()
                .name("fed-quota-swr".to_owned())
                .spawn(move || {
                    let _ = store_bg.get_or_refresh();
                });
        }
        return Some(snap);
    }
    let store_bg = Arc::clone(&store);
    if let Some(wait) = cold_wait {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let _ = thread::Builder::new()
            .name("fed-quota-cold".to_owned())
            .spawn(move || {
                let snap = store_bg.get_or_refresh();
                let _ = tx.send(snap);
            });
        rx.recv_timeout(wait).ok()
    } else {
        let _ = thread::Builder::new()
            .name("fed-quota-cold".to_owned())
            .spawn(move || {
                let _ = store_bg.get_or_refresh();
            });
        None
    }
}

/// Spoke-side handler for all `/v1/federation/control/*` RPCs.
pub(crate) fn handle_control_rpc(
    ctx: &Arc<DesktopIpcContext>,
    fed: &Arc<FederationManager>,
    sender_node: &str,
    path: &str,
    body: &Value,
) -> (u16, Value) {
    let Some(peer_cfg) = fed.node_config(sender_node) else {
        return (403, json!({"ok": false, "error": "unknown_node"}));
    };
    if peer_cfg.trust_tier != NodeTrustTier::SameOwner {
        return (
            403,
            json!({"ok": false, "error": "federation_control_forbidden"}),
        );
    }
    if peer_cfg.allowed_trust_domains.is_empty() {
        return (
            403,
            json!({"ok": false, "error": "federation_trust_domain_denied"}),
        );
    }
    let locale = parse_locale(body["locale"].as_str(), ctx.daemon.default_locale);

    if crate::daemon::teleport::rpc::is_teleport_control_endpoint(path) {
        return crate::daemon::teleport::rpc::handle_teleport_control_rpc(
            ctx, fed, peer_cfg, path, body,
        );
    }

    match path {
        PATH_CONTROL_STATUS_ALL => {
            let snap = collect_local_topology_snapshot(ctx, fed, peer_cfg);
            let (uptime_secs, healthy, _, _) = ctx.telemetry.health_summary(&ctx.daemon);
            let bots_online = snap.bots.iter().filter(|b| b.online).count();
            let bots_total = snap.bots.len();
            let assistants: Vec<Value> = snap
                .routes
                .iter()
                .map(|r| {
                    json!({
                        "lane_key": r.lane_key,
                        "display_name": r.display_name,
                        "channel_id": r.channel_id,
                        "in_flight": r.in_flight,
                        "queued": r.queued,
                        "model_label": r.model_label,
                    })
                })
                .collect();
            let clones: Vec<Value> = snap
                .clones
                .iter()
                .map(|c| {
                    json!({
                        "clone_id": c.clone_id,
                        "name": c.name,
                        "owner_bot": c.owner_bot,
                        "thread_id": c.thread_id,
                        "engine": c.engine,
                        "in_flight": c.in_flight,
                    })
                })
                .collect();
            (
                200,
                json!({
                    "ok": true,
                    "node_id": fed.config.node_id,
                    "version": crate::daemon::VERSION,
                    "uptime_secs": uptime_secs,
                    "healthy": healthy && bots_online == bots_total,
                    "bots_online": bots_online,
                    "bots_total": bots_total,
                    "assistants": assistants,
                    "active_clones": clones,
                }),
            )
        }
        PATH_CONTROL_QUOTA => {
            let now_epoch = now_epoch_secs();
            let force = body["force"].as_bool().unwrap_or(false);
            let snap =
                quota_for_control_rpc_with_force(fed, Some(Duration::from_millis(2500)), force);
            match snap {
                Some(q) => (
                    200,
                    json!({
                        "ok": true,
                        "node_id": fed.config.node_id,
                        "fetched_epoch": q.fetched_epoch,
                        "agy_error": q.agy_error,
                        "pools": serialize_quota_pools(&q, now_epoch, locale),
                    }),
                ),
                None => (
                    200,
                    json!({
                        "ok": true,
                        "node_id": fed.config.node_id,
                        "fetched_epoch": 0,
                        "pools": [],
                    }),
                ),
            }
        }
        PATH_CONTROL_JOBS => (200, build_remote_jobs_summary(ctx, fed, peer_cfg, locale)),
        PATH_CONTROL_COCKPIT_CLEAR_RECENT => {
            let cleared = crate::daemon::cockpit::clear_recent_completions();
            (200, json!({"ok": true, "cleared": cleared}))
        }
        PATH_CONTROL_INGRESS_FORWARD => {
            crate::daemon::ingress::dispatch::handle_federated_ingress_forward(
                ctx,
                fed,
                peer_cfg,
                sender_node,
                body,
                locale,
            )
        }
        PATH_CONTROL_JOBS_DISPATCH => {
            let Some(job_id) = body["job_id"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.len() <= 100)
            else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let jobs_dir = ctx
                .daemon
                .effective_jobs_dir()
                .or_else(jobs::default_scheduled_jobs_dir);
            let snap = jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let Some(job) = snap.entries.iter().find(|j| j.id == job_id) else {
                return (404, json!({"ok": false, "error": "job_not_found"}));
            };
            if !owner_allowed_for_peer(ctx, peer_cfg, &job.owner) {
                return (
                    403,
                    json!({"ok": false, "error": "federation_trust_domain_denied"}),
                );
            }
            if !job.health.is_issue() {
                let msg = match locale {
                    Locale::En => format!(
                        "ℹ️ Job **{}** (`{}`) on `{}` is already healthy; no dispatch needed.",
                        job.title, job.id, fed.config.node_id
                    ),
                    Locale::ZhCn => format!(
                        "ℹ️ 节点 `{}` 任务「{}」（`{}`）已恢复正常，无需派发排查。",
                        fed.config.node_id, job.title, job.id
                    ),
                };
                return (
                    200,
                    json!({"ok": true, "dispatched": false, "message": msg}),
                );
            }
            let Some(ch_id) = slash::find_owner_solo_channel(&ctx.daemon, &job.owner) else {
                let msg = match locale {
                    Locale::En => format!(
                        "⚠️ Owner `{}` on `{}` is not connected to BatonBird.",
                        job.owner, fed.config.node_id
                    ),
                    Locale::ZhCn => format!(
                        "⚠️ 节点 `{}` 负责人 `{}` 尚未接入接力鸟，无法自动派发。",
                        fed.config.node_id, job.owner
                    ),
                };
                return (
                    404,
                    json!({"ok": false, "error": "owner_not_found", "message": msg}),
                );
            };
            let owner_label = jobs::owner_display_label_in(&job.owner, Some(&ctx.daemon), locale);
            let cooldown_key = format!("{}:{}", fed.config.node_id, job.id);
            if let Some(rem) = slash::check_jobs_dispatch_cooldown(&cooldown_key) {
                let msg = match locale {
                    Locale::En => format!(
                        "⏳ Job **{}** on `{}` was just dispatched to {owner_label} ({rem}s cooldown left). Updates will appear in <#{ch_id}>.",
                        job.title, fed.config.node_id
                    ),
                    Locale::ZhCn => format!(
                        "⏳ 节点 `{}` 任务「{}」刚刚已派给 {owner_label} 排查（冷却还剩 {rem}s），进展会出现在 <#{ch_id}>。",
                        fed.config.node_id, job.title
                    ),
                };
                return (
                    200,
                    json!({"ok": true, "dispatched": false, "cooldown_secs": rem, "message": msg}),
                );
            }
            let prompt = jobs::build_job_troubleshoot_prompt_in(job, locale);
            let resp = crate::daemon::desktop_ipc::handle_desktop_ipc(
                ctx,
                crate::desktop_pull::DesktopIpcRequest::Notify {
                    bot: job.owner.clone(),
                    from: Some("jobs-panel".to_owned()),
                    text: prompt,
                    silent: false,
                },
            );
            if resp["ok"] == true {
                let suffix = if resp["mode"] == "desktop_pull" && resp["delivered_now"] == false {
                    locale.pick(
                        " (desktop session busy or offline; safely queued)",
                        "（桌面会话忙碌或离线，已安全入队）",
                    )
                } else {
                    ""
                };
                let msg = match locale {
                    Locale::En => format!(
                        "✅ Dispatched **{}** (`{}`) on `{}` to {owner_label}; updates will appear in <#{ch_id}>!{suffix}",
                        job.title, job.id, fed.config.node_id
                    ),
                    Locale::ZhCn => format!(
                        "✅ 已派节点 `{}` 的 {owner_label} 排查「{}」（`{}`），进展会出现在 <#{ch_id}>！{suffix}",
                        fed.config.node_id, job.title, job.id
                    ),
                };
                (200, json!({"ok": true, "dispatched": true, "message": msg}))
            } else {
                let err = resp["error"].as_str().unwrap_or("dispatch_failed");
                (500, json!({"ok": false, "error": err}))
            }
        }
        PATH_CONTROL_AUTOCOMPLETE => {
            let Some(channel_id) = body["channel_id"].as_u64() else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let command = body["command"].as_str().unwrap_or("");
            let focused = body["focused"].as_str().unwrap_or("");
            let Some(target) = slash_exec::find_exact_target_for_channel(
                &ctx.daemon,
                Some(&ctx.clones),
                channel_id,
            ) else {
                return (404, json!({"ok": false, "error": "target_not_found"}));
            };
            if !is_domain_allowed_for_node(peer_cfg, target_trust_domain(&target)) {
                return (
                    403,
                    json!({"ok": false, "error": "federation_trust_domain_denied"}),
                );
            }
            let choices = match command {
                "model" => {
                    let live_routes: Vec<_> = ctx
                        .daemon
                        .routes
                        .iter()
                        .filter(|r| r.spec.mode.is_live())
                        .cloned()
                        .collect();
                    let quota = quota_for_control_rpc(fed, None);
                    let catalog = ctx.model_catalog.cached_agy();
                    slash::find_target_route_or_clone(
                        &ctx.daemon,
                        &live_routes,
                        Some(&ctx.clones),
                        channel_id,
                    )
                    .map(|r| {
                        slash_model::build_model_autocomplete_choices_in(
                            &r,
                            &catalog,
                            focused,
                            quota.as_ref(),
                            locale,
                        )
                    })
                    .unwrap_or_default()
                }
                "cmd" => slash_exec::build_cmd_autocomplete_choices(
                    &ctx.daemon,
                    Some(&ctx.clones),
                    &ctx.overrides,
                    channel_id,
                    focused,
                    locale,
                ),
                _ => Vec::new(),
            };
            (200, json!({"ok": true, "choices": choices}))
        }
        PATH_CONTROL_SLASH => {
            let Some(channel_id) = body["channel_id"].as_u64() else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let command = body["command"].as_str().unwrap_or("");
            let is_owner = body["is_owner"].as_bool().unwrap_or(false);
            let options = &body["options"];
            let Some(exact_target) = slash_exec::find_exact_target_for_channel(
                &ctx.daemon,
                Some(&ctx.clones),
                channel_id,
            ) else {
                return (404, json!({"ok": false, "error": "target_not_found"}));
            };
            if !is_domain_allowed_for_node(peer_cfg, target_trust_domain(&exact_target)) {
                return (
                    403,
                    json!({"ok": false, "error": "federation_trust_domain_denied"}),
                );
            }
            let live_routes: Vec<_> = ctx
                .daemon
                .routes
                .iter()
                .filter(|r| r.spec.mode.is_live())
                .cloned()
                .collect();
            let card = match command {
                "status" => {
                    // Hide local-only `Spawn Clone` button on remote `/status` cards so Hub users
                    // never hit an unreachable `bb:clone_modal:<remote_actor>` error.
                    let _ = is_owner;
                    let rows = json!([]);
                    let quota = quota_for_control_rpc(fed, Some(Duration::from_millis(2500)));
                    let v2 = slash::build_status_v2_panel_in(
                        &ctx.daemon,
                        &live_routes,
                        Some(&ctx.clones),
                        &ctx.telemetry,
                        ctx.hub.as_ref(),
                        &ctx.overrides,
                        &ctx.model_catalog,
                        &ctx.socket_path,
                        channel_id,
                        "current",
                        quota.as_ref(),
                        now_epoch_secs(),
                        locale,
                        is_owner,
                        &rows,
                        None,
                    );
                    tag_card_node_footer(v2, &fed.config.node_id, locale)
                }
                "model" => {
                    let Some(target) = slash::find_target_route_or_clone(
                        &ctx.daemon,
                        &live_routes,
                        Some(&ctx.clones),
                        channel_id,
                    ) else {
                        return (404, json!({"ok": false, "error": "target_not_found"}));
                    };
                    let in_flight = is_lane_busy_local(ctx, &target.spec.lane_key);
                    let catalog = ctx.model_catalog.cached_agy();
                    let model_arg = options["model"].as_str();
                    let effort_arg = options["effort"].as_str();
                    let fast_arg = options["fast"].as_bool();
                    let notice = (model_arg.is_some()
                        || effort_arg.is_some()
                        || fast_arg.is_some())
                    .then(|| {
                        let msg = slash_model::apply_model_command(
                            &ctx.daemon,
                            &target,
                            &ctx.overrides,
                            &catalog,
                            in_flight,
                            model_arg,
                            effort_arg,
                            fast_arg,
                        );
                        slash::sync_clone_override(
                            Some(&ctx.clones),
                            &ctx.overrides,
                            &target.spec.lane_key,
                        );
                        msg
                    });
                    let quota = quota_for_control_rpc(fed, Some(Duration::from_millis(2500)));
                    let updated_ov = crate::daemon::overrides::effective_override_for_target(
                        &ctx.overrides,
                        Some(&ctx.clones),
                        &target.spec.lane_key,
                    );
                    let v2 = slash_model::build_model_v2_panel_in(
                        &target,
                        updated_ov.as_ref(),
                        &ctx.model_catalog,
                        quota.as_ref(),
                        in_flight,
                        notice.as_deref(),
                        now_epoch_secs(),
                        locale,
                    );
                    tag_card_node_footer(v2, &fed.config.node_id, locale)
                }
                "stop" => {
                    let v2 = handle_remote_stop(ctx, &exact_target, locale);
                    tag_card_node_footer(v2, &fed.config.node_id, locale)
                }
                "compact" => {
                    let focus_arg = options["focus"].as_str();
                    let in_flight = is_lane_busy_local(ctx, exact_target.lane_key());
                    match slash_exec::validate_compact_request(
                        Some(&exact_target),
                        &ctx.overrides,
                        in_flight,
                        focus_arg,
                        locale,
                    ) {
                        Ok(plan) => {
                            slash_exec::spawn_remote_compact(
                                Arc::clone(ctx),
                                exact_target,
                                plan,
                                locale,
                            );
                            let msg = match locale {
                                Locale::En => format!(
                                    "🗜️ Context compaction started on node `{}`. Progress and result will post in this channel.",
                                    fed.config.node_id
                                ),
                                Locale::ZhCn => format!(
                                    "🗜️ 已在节点 `{}` 启动上下文压缩，进度与结果将直接发在本频道。",
                                    fed.config.node_id
                                ),
                            };
                            crate::components_v2::status_notice_card(
                                quota::COLOR_GREEN,
                                locale.pick("🗜️ Compaction Started", "🗜️ 已启动压缩"),
                                &msg,
                                &node_footer_text(&fed.config.node_id, locale),
                            )
                        }
                        Err(msg) => crate::components_v2::status_notice_card(
                            quota::COLOR_AMBER,
                            locale.pick("⚠️ Cannot Compact", "⚠️ 无法压缩"),
                            &msg,
                            &node_footer_text(&fed.config.node_id, locale),
                        ),
                    }
                }
                "cmd" => {
                    let raw_cmd = options["command"].as_str().unwrap_or("");
                    let raw_prompt = options["prompt"].as_str();
                    let in_flight = is_lane_busy_local(ctx, exact_target.lane_key());
                    match slash_exec::validate_cmd_request(
                        Some(&exact_target),
                        &ctx.overrides,
                        in_flight,
                        raw_cmd,
                        raw_prompt,
                        locale,
                    ) {
                        Ok(plan) => {
                            let cmd_name = plan.command.clone();
                            slash_exec::spawn_remote_cmd(
                                Arc::clone(ctx),
                                exact_target,
                                plan,
                                locale,
                            );
                            let msg = match locale {
                                Locale::En => format!(
                                    "⚡ Running `/{cmd_name}` on node `{}`. Output will post in this channel.",
                                    fed.config.node_id
                                ),
                                Locale::ZhCn => format!(
                                    "⚡ 已在节点 `{}` 启动 `/{cmd_name}`，结果将直接发在本频道。",
                                    fed.config.node_id
                                ),
                            };
                            crate::components_v2::status_notice_card(
                                quota::COLOR_GREEN,
                                locale.pick("⚡ Command Started", "⚡ 已启动命令"),
                                &msg,
                                &node_footer_text(&fed.config.node_id, locale),
                            )
                        }
                        Err(msg) => crate::components_v2::status_notice_card(
                            quota::COLOR_AMBER,
                            locale.pick("⚠️ Cannot Run Command", "⚠️ 无法执行命令"),
                            &msg,
                            &node_footer_text(&fed.config.node_id, locale),
                        ),
                    }
                }
                _ => return (400, json!({"ok": false, "error": "unsupported_command"})),
            };
            (200, json!({"ok": true, "v2_payload": card}))
        }
        PATH_CONTROL_COMPONENT => {
            let action = body["action"].as_str().unwrap_or("");
            let lane_key = body["lane_key"].as_str().unwrap_or("");
            let value = body["value"].as_str().unwrap_or("");
            if lane_key.is_empty() {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            }
            let exact_target = ctx
                .daemon
                .routes
                .iter()
                .find(|r| r.spec.mode.is_live() && r.spec.lane_key == lane_key)
                .cloned()
                .map(|r| slash_exec::ExactSlashTarget::Route(Box::new(r)))
                .or_else(|| {
                    ctx.clones
                        .get(lane_key)
                        .map(|c| slash_exec::ExactSlashTarget::Clone(Box::new(c)))
                });
            let Some(exact_target) = exact_target else {
                return (404, json!({"ok": false, "error": "target_not_found"}));
            };
            if !is_domain_allowed_for_node(peer_cfg, target_trust_domain(&exact_target)) {
                return (
                    403,
                    json!({"ok": false, "error": "federation_trust_domain_denied"}),
                );
            }
            let (update_message, card) = match action {
                "lane_rotate" => {
                    let res = crate::daemon::desktop_ipc::handle_session_rotate(
                        ctx, lane_key, None, None, None, None, false,
                    );
                    let card = if res["ok"] == true {
                        let msg = match locale {
                            Locale::En => format!(
                                "✅ Session rotated for `{lane_key}` on node `{}`.",
                                fed.config.node_id
                            ),
                            Locale::ZhCn => format!(
                                "✅ 已在节点 `{}` 为 `{lane_key}` 完成无损会话轮转。",
                                fed.config.node_id
                            ),
                        };
                        crate::components_v2::status_notice_card(
                            quota::COLOR_GREEN,
                            locale.pick("🔄 Session Rotated", "🔄 会话已轮转"),
                            &msg,
                            &node_footer_text(&fed.config.node_id, locale),
                        )
                    } else {
                        let err = res["error"].as_str().unwrap_or("rotate_failed");
                        let msg = match locale {
                            Locale::En => format!("⚠️ Failed to rotate `{lane_key}`: `{err}`"),
                            Locale::ZhCn => format!("⚠️ `{lane_key}` 会话轮转失败：`{err}`"),
                        };
                        crate::components_v2::status_notice_card(
                            quota::COLOR_RED,
                            locale.pick("⚠️ Rotate Failed", "⚠️ 轮转失败"),
                            &msg,
                            &node_footer_text(&fed.config.node_id, locale),
                        )
                    };
                    (false, card)
                }
                "lane_compact" => {
                    let in_flight = is_lane_busy_local(ctx, lane_key);
                    let card = match slash_exec::validate_compact_request(
                        Some(&exact_target),
                        &ctx.overrides,
                        in_flight,
                        None,
                        locale,
                    ) {
                        Ok(plan) => {
                            slash_exec::spawn_remote_compact(
                                Arc::clone(ctx),
                                exact_target,
                                plan,
                                locale,
                            );
                            let msg = match locale {
                                Locale::En => format!(
                                    "🗜️ Compaction started on node `{}`. Output will post in the channel.",
                                    fed.config.node_id
                                ),
                                Locale::ZhCn => format!(
                                    "🗜️ 已在节点 `{}` 启动压缩，结果将直接发在对应频道。",
                                    fed.config.node_id
                                ),
                            };
                            crate::components_v2::status_notice_card(
                                quota::COLOR_GREEN,
                                locale.pick("🗜️ Compaction Started", "🗜️ 已启动压缩"),
                                &msg,
                                &node_footer_text(&fed.config.node_id, locale),
                            )
                        }
                        Err(msg) => crate::components_v2::status_notice_card(
                            quota::COLOR_AMBER,
                            locale.pick("⚠️ Cannot Compact", "⚠️ 无法压缩"),
                            &msg,
                            &node_footer_text(&fed.config.node_id, locale),
                        ),
                    };
                    (false, card)
                }
                "model_engine"
                | "model_engine_confirm"
                | "model_engine_cancel"
                | "model_select"
                | "model_effort"
                | "model_reset"
                | "model_fast_toggle" => {
                    let Some(target) = slash::find_route_or_clone_by_lane_key(
                        &ctx.daemon,
                        Some(&ctx.clones),
                        lane_key,
                    ) else {
                        return (404, json!({"ok": false, "error": "target_not_found"}));
                    };
                    let in_flight = is_lane_busy_local(ctx, &target.spec.lane_key);
                    let catalog = ctx.model_catalog.cached_agy();
                    let notice = match action {
                        "model_engine" => {
                            let Some(eng) = crate::daemon::engines::ActiveEngine::parse(value)
                            else {
                                return (400, json!({"ok": false, "error": "unsupported_engine"}));
                            };
                            let cur_ov = crate::daemon::overrides::effective_override_for_target(
                                &ctx.overrides,
                                Some(&ctx.clones),
                                &target.spec.lane_key,
                            );
                            let cur_eng = crate::daemon::overrides::effective_engine_for_route(
                                &target,
                                cur_ov.as_ref(),
                            );
                            if !matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
                                && eng != cur_eng
                            {
                                let quota =
                                    quota_for_control_rpc(fed, Some(Duration::from_millis(2500)));
                                let confirm_v2 = slash_model::build_engine_switch_confirm_v2_in(
                                    &target,
                                    cur_ov.as_ref(),
                                    quota.as_ref(),
                                    cur_eng,
                                    eng,
                                    in_flight,
                                    locale,
                                );
                                return (
                                    200,
                                    json!({
                                        "ok": true,
                                        "update_message": true,
                                        "v2_payload": tag_card_node_footer(
                                            confirm_v2,
                                            &fed.config.node_id,
                                            locale,
                                        ),
                                    }),
                                );
                            }
                            Some(slash_model::apply_engine_switch(
                                &ctx.daemon,
                                &target,
                                &ctx.overrides,
                                in_flight,
                                eng,
                            ))
                        }
                        "model_engine_confirm" => {
                            let Some(eng) = crate::daemon::engines::ActiveEngine::parse(value)
                            else {
                                return (400, json!({"ok": false, "error": "unsupported_engine"}));
                            };
                            Some(slash_model::apply_engine_switch(
                                &ctx.daemon,
                                &target,
                                &ctx.overrides,
                                in_flight,
                                eng,
                            ))
                        }
                        "model_engine_cancel" => None,
                        "model_select" => Some(slash_model::apply_model_command(
                            &ctx.daemon,
                            &target,
                            &ctx.overrides,
                            &catalog,
                            in_flight,
                            Some(value),
                            None,
                            None,
                        )),
                        "model_effort" => Some(slash_model::apply_model_command(
                            &ctx.daemon,
                            &target,
                            &ctx.overrides,
                            &catalog,
                            in_flight,
                            None,
                            Some(value),
                            None,
                        )),
                        "model_reset" => Some(slash_model::apply_model_command(
                            &ctx.daemon,
                            &target,
                            &ctx.overrides,
                            &catalog,
                            in_flight,
                            Some("reset"),
                            None,
                            None,
                        )),
                        _ => {
                            let cur_fast = ctx
                                .overrides
                                .get(&target.spec.lane_key)
                                .and_then(|o| o.fast)
                                .unwrap_or(match &target.spec.runtime {
                                    DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                                    _ => false,
                                });
                            Some(slash_model::apply_model_command(
                                &ctx.daemon,
                                &target,
                                &ctx.overrides,
                                &catalog,
                                in_flight,
                                None,
                                None,
                                Some(!cur_fast),
                            ))
                        }
                    };
                    if notice.is_some() {
                        slash::sync_clone_override(
                            Some(&ctx.clones),
                            &ctx.overrides,
                            &target.spec.lane_key,
                        );
                    }
                    let quota = quota_for_control_rpc(fed, Some(Duration::from_millis(2500)));
                    let updated_ov = crate::daemon::overrides::effective_override_for_target(
                        &ctx.overrides,
                        Some(&ctx.clones),
                        &target.spec.lane_key,
                    );
                    let v2 = slash_model::build_model_v2_panel_in(
                        &target,
                        updated_ov.as_ref(),
                        &ctx.model_catalog,
                        quota.as_ref(),
                        in_flight,
                        notice.as_deref(),
                        now_epoch_secs(),
                        locale,
                    );
                    (true, tag_card_node_footer(v2, &fed.config.node_id, locale))
                }
                _ => return (400, json!({"ok": false, "error": "unsupported_action"})),
            };
            (
                200,
                json!({
                    "ok": true,
                    "update_message": update_message,
                    "v2_payload": card,
                }),
            )
        }
        _ => (404, json!({"ok": false, "error": "not_found"})),
    }
}

/// Hub helper: concurrently call a read-only control endpoint on every configured
/// `SameOwner` peer (`<= 3s` per-node timeout). Offline or timed-out nodes return
/// `Err(reason)` without blocking local rendering or other healthy nodes.
pub(crate) fn fanout_same_owner_readonly(
    fed: &FederationManager,
    path: &str,
    body: &Value,
    timeout: Duration,
) -> Vec<(String, std::result::Result<Value, String>)> {
    let nodes: Vec<FederationNodeConfig> = fed.same_owner_nodes().into_iter().cloned().collect();
    if nodes.is_empty() {
        return Vec::new();
    }
    thread::scope(|s| {
        let handles: Vec<_> = nodes
            .iter()
            .map(|n| {
                s.spawn(move || {
                    let res = transport::send_rpc(fed, n, "POST", path, body, timeout)
                        .map_err(str::to_owned)
                        .and_then(|resp| {
                            if resp.status == 200 && resp.body["ok"] == true {
                                Ok(resp.body)
                            } else {
                                Err(resp.body["error"]
                                    .as_str()
                                    .unwrap_or("remote_control_error")
                                    .to_owned())
                            }
                        });
                    (n.node_id.clone(), res)
                })
            })
            .collect();
        handles.into_iter().filter_map(|h| h.join().ok()).collect()
    })
}
