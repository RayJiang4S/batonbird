use super::super::ask::AskStore;
use super::super::ask::PendingAskSummary;
use super::super::clone::CloneRegistry;
use super::super::clone::CloneStatus;
use super::super::federation::FederationManager;
use super::super::telemetry::DaemonTelemetry;
use super::super::trace_observer::ActiveTraceRegistry;
use super::super::watchdog::collect_operational_health_with_work;
use super::MAX_NOTE_COLS;
use super::render::{combine_stage_and_model_note, format_friendly_remote_model_label};
use super::state::{
    persist_global_recent, prune_and_collect_recent_items_from_ring, recent_completions_ring,
    remote_cleared_before,
};
use crate::daemon_config::RouteSurfaceSpec;
use crate::daemon_config::ValidatedDaemon;
use crate::desktop_pull::DesktopHub;
use crate::live_trace::clip_by_display_width;
use crate::live_trace::now_epoch_secs;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRunningClone {
    pub(crate) clone_id: String,
    pub(crate) thread_id: u64,
    pub(crate) runtime_tag: String,
    pub(crate) is_desktop_proxy: bool,
    pub(crate) started_epoch: Option<i64>,
    pub(crate) note: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRunningGroup {
    pub(crate) owner_bot: String,
    pub(crate) owner_display: String,
    pub(crate) main_channel_id: Option<u64>,
    pub(crate) owner_online: bool,
    pub(crate) main_running: bool,
    pub(crate) main_started_epoch: Option<i64>,
    pub(crate) main_note: Option<String>,
    pub(crate) active_clones: Vec<CockpitRunningClone>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitAttentionAsk {
    pub(crate) ask: PendingAskSummary,
    pub(crate) owner_display: String,
    pub(crate) is_clone: bool,
    pub(crate) node_label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitFaultItem {
    pub(crate) key: String,
    pub(crate) owner_display: String,
    pub(crate) channel_id: Option<u64>,
    pub(crate) is_clone: bool,
    pub(crate) api_retry: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitIdleClone {
    pub(crate) clone_id: String,
    pub(crate) thread_id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitIdleGroup {
    pub(crate) owner_bot: String,
    pub(crate) owner_display: String,
    pub(crate) main_channel_id: Option<u64>,
    pub(crate) owner_online: bool,
    pub(crate) main_busy: bool,
    pub(crate) idle_clones: Vec<CockpitIdleClone>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRemoteNode {
    pub(crate) node_id: String,
    pub(crate) reachable: bool,
    pub(crate) healthy: bool,
    pub(crate) version: String,
    pub(crate) bots_online: u64,
    pub(crate) bots_total: u64,
    pub(crate) desktop_online: u64,
    pub(crate) desktop_total: u64,
    pub(crate) active_routes: u64,
    pub(crate) active_clones: u64,
    pub(crate) active_count: u64,
    pub(crate) pending_ask_count: u64,
    pub(crate) offline_waiters_count: usize,
    pub(crate) api_retry_waiters_count: usize,
    pub(crate) degraded_lanes_count: usize,
    pub(crate) error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRecentItem {
    pub(crate) owner_bot: String,
    pub(crate) owner_display: String,
    pub(crate) channel_id: u64,
    pub(crate) message_id: Option<u64>,
    pub(crate) is_clone: bool,
    pub(crate) ok: bool,
    pub(crate) soft_stale: bool,
    pub(crate) ended_epoch: i64,
    pub(crate) summary: Option<String>,
    pub(crate) node_label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRemoteRunningRoute {
    pub(crate) channel_id: u64,
    pub(crate) display_name: String,
    pub(crate) model_label: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRemoteRunningClone {
    pub(crate) thread_id: u64,
    pub(crate) name: String,
    pub(crate) engine: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitSameOwnerNode {
    pub(crate) node_id: String,
    pub(crate) display_label: String,
    pub(crate) reachable: bool,
    pub(crate) healthy: bool,
    pub(crate) version: String,
    pub(crate) bots_online: u64,
    pub(crate) bots_total: u64,
    pub(crate) active_routes: Vec<CockpitRemoteRunningRoute>,
    pub(crate) active_clones: Vec<CockpitRemoteRunningClone>,
    pub(crate) running_groups: Vec<CockpitRunningGroup>,
    pub(crate) pending_ask_count: u64,
    pub(crate) pending_asks: Vec<CockpitAttentionAsk>,
    pub(crate) recent_completions: Vec<CockpitRecentItem>,
    pub(crate) offline_waiters_count: usize,
    pub(crate) degraded_lanes_count: usize,
    pub(crate) idle_groups: Vec<CockpitIdleGroup>,
    pub(crate) topology_conflict: Option<String>,
    pub(crate) error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CockpitSnapshot {
    pub(crate) guild_id: u64,
    pub(crate) local_node_label: String,
    pub(crate) bots_online: usize,
    pub(crate) bots_total: usize,
    pub(crate) running_groups: Vec<CockpitRunningGroup>,
    pub(crate) pending_asks: Vec<CockpitAttentionAsk>,
    pub(crate) offline_waiters: Vec<CockpitFaultItem>,
    pub(crate) degraded_lanes: Vec<CockpitFaultItem>,
    pub(crate) recent_completions: Vec<CockpitRecentItem>,
    pub(crate) idle_groups: Vec<CockpitIdleGroup>,
    pub(crate) federation_enabled: bool,
    pub(crate) federation_listener_bound: bool,
    pub(crate) same_owner_nodes: Vec<CockpitSameOwnerNode>,
    pub(crate) remote_nodes: Vec<CockpitRemoteNode>,
}

pub(super) fn sanitize_note(raw: &str, max_cols: usize) -> Option<String> {
    let stripped = raw.trim().strip_prefix("-# ").unwrap_or(raw.trim()).trim();
    let single: String = stripped
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let clipped = clip_by_display_width(&single, max_cols);
    (!clipped.trim().is_empty()).then_some(clipped)
}

pub(super) fn clip_chars_with_ellipsis(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = text.chars().take(keep).collect();
    out.push('…');
    out
}

fn merge_earlier_epoch(dst: &mut Option<i64>, incoming: Option<i64>) {
    match (*dst, incoming) {
        (None, Some(ep)) => *dst = Some(ep),
        (Some(cur), Some(ep)) if ep < cur => *dst = Some(ep),
        _ => {}
    }
}

fn merge_note(dst: &mut Option<String>, incoming: Option<String>) {
    if dst.is_none() && incoming.is_some() {
        *dst = incoming;
    }
}

pub(super) fn resolve_clone_for_entry(
    clones: &CloneRegistry,
    channel_id: u64,
    actor_key: &str,
) -> Option<super::super::clone::CloneRecord> {
    clones
        .find_by_thread_id(channel_id)
        .or_else(|| clones.get(actor_key))
        .or_else(|| {
            clones
                .find_active_by_desktop_actor(actor_key)
                .into_iter()
                .next()
        })
}

fn ensure_running_group<'a>(
    groups: &'a mut BTreeMap<String, CockpitRunningGroup>,
    daemon: &ValidatedDaemon,
    bot_solo_channel: &BTreeMap<String, u64>,
    bot_online_map: &BTreeMap<String, bool>,
    owner_bot: &str,
    fallback_channel: Option<u64>,
) -> &'a mut CockpitRunningGroup {
    groups
        .entry(owner_bot.to_owned())
        .or_insert_with(|| CockpitRunningGroup {
            owner_bot: owner_bot.to_owned(),
            owner_display: daemon.actor_display_name(owner_bot),
            main_channel_id: bot_solo_channel
                .get(owner_bot)
                .copied()
                .or(fallback_channel),
            owner_online: bot_online_map.get(owner_bot).copied().unwrap_or(false),
            main_running: false,
            main_started_epoch: None,
            main_note: None,
            active_clones: Vec::new(),
        })
}

fn upsert_running_clone(
    group: &mut CockpitRunningGroup,
    rec: &super::super::clone::CloneRecord,
    started_epoch: Option<i64>,
    note: Option<String>,
) {
    let is_desktop_proxy = rec.desktop_actor.is_some();
    let runtime_tag = if is_desktop_proxy {
        "desktop".to_owned()
    } else {
        rec.engine.as_str().to_owned()
    };
    if let Some(existing) = group
        .active_clones
        .iter_mut()
        .find(|c| c.clone_id == rec.clone_id)
    {
        merge_earlier_epoch(&mut existing.started_epoch, started_epoch);
        merge_note(&mut existing.note, note);
        return;
    }
    group.active_clones.push(CockpitRunningClone {
        clone_id: rec.clone_id.clone(),
        thread_id: rec.thread_id,
        runtime_tag,
        is_desktop_proxy,
        started_epoch,
        note,
    });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_cockpit_snapshot(
    daemon: &ValidatedDaemon,
    hub: Option<&DesktopHub>,
    telemetry: &DaemonTelemetry,
    clones: &CloneRegistry,
    ask_store: &AskStore,
    trace_registry: &ActiveTraceRegistry,
    federation: Option<&FederationManager>,
    include_federation: bool,
    now: Instant,
) -> CockpitSnapshot {
    let (_, _, bots_online, bots_total) = telemetry.health_summary(daemon);
    let (_, in_flight_lanes, in_flight_clones, _) =
        telemetry.active_work_summary(daemon, clones, hub);
    let ops = collect_operational_health_with_work(
        daemon,
        hub,
        telemetry,
        Some(clones),
        Some(ask_store),
        Some(trace_registry),
    );

    let bot_order: BTreeMap<String, usize> = daemon
        .config
        .bots
        .iter()
        .enumerate()
        .map(|(i, b)| (b.actor_key.clone(), i))
        .collect();

    let mut bot_solo_channel: BTreeMap<String, u64> = BTreeMap::new();
    for route in &daemon.routes {
        if route.spec.mode.is_live() && matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
        {
            bot_solo_channel
                .entry(route.bot.actor_key.clone())
                .or_insert_with(|| route.spec.channel.get());
        }
    }

    let bot_online_map = telemetry.bot_online_map();

    let mut groups_map: BTreeMap<String, CockpitRunningGroup> = BTreeMap::new();
    let mut busy_main_bots: BTreeSet<String> = BTreeSet::new();
    let mut busy_clone_ids: BTreeSet<String> = BTreeSet::new();

    // 1. Live trace cards (match clones FIRST so subordinate threads never flatten as top-level owners).
    for entry in trace_registry.list() {
        if entry.channel_id == 0 {
            continue;
        }
        let started_epoch = (entry.started_epoch > 0).then_some(entry.started_epoch);
        let note = entry
            .header_note
            .as_deref()
            .and_then(|n| sanitize_note(n, MAX_NOTE_COLS));
        if let Some(rec) = resolve_clone_for_entry(clones, entry.channel_id, &entry.actor_key) {
            busy_clone_ids.insert(rec.clone_id.clone());
            let grp = ensure_running_group(
                &mut groups_map,
                daemon,
                &bot_solo_channel,
                &bot_online_map,
                &rec.owner_bot,
                Some(rec.parent_channel),
            );
            upsert_running_clone(grp, &rec, started_epoch, note);
        } else {
            let route = daemon.routes.iter().find(|r| {
                r.spec.mode.is_live()
                    && (r.spec.channel.get() == entry.channel_id
                        || r.spec.lane_key == entry.actor_key
                        || r.bot.actor_key == entry.actor_key)
            });
            let owner_bot = route
                .map(|r| r.bot.actor_key.clone())
                .unwrap_or_else(|| entry.actor_key.clone());
            let fallback_ch = route
                .map(|r| r.spec.channel.get())
                .or(Some(entry.channel_id));
            busy_main_bots.insert(owner_bot.clone());
            let grp = ensure_running_group(
                &mut groups_map,
                daemon,
                &bot_solo_channel,
                &bot_online_map,
                &owner_bot,
                fallback_ch,
            );
            grp.main_running = true;
            merge_earlier_epoch(&mut grp.main_started_epoch, started_epoch);
            merge_note(&mut grp.main_note, note);
        }
    }

    // 2. Headless in-flight lanes.
    for lane_key in in_flight_lanes {
        if let Some(route) = daemon.routes.iter().find(|r| r.spec.lane_key == lane_key) {
            let owner = route.bot.actor_key.clone();
            busy_main_bots.insert(owner.clone());
            let grp = ensure_running_group(
                &mut groups_map,
                daemon,
                &bot_solo_channel,
                &bot_online_map,
                &owner,
                Some(route.spec.channel.get()),
            );
            grp.main_running = true;
        }
    }

    // 3. Headless in-flight clones.
    for cid in in_flight_clones {
        if let Some(rec) = clones.get(&cid) {
            busy_clone_ids.insert(rec.clone_id.clone());
            let grp = ensure_running_group(
                &mut groups_map,
                daemon,
                &bot_solo_channel,
                &bot_online_map,
                &rec.owner_bot,
                Some(rec.parent_channel),
            );
            upsert_running_clone(grp, &rec, None, None);
        }
    }

    // 4. DesktopHub active bots & desktop-proxy clones.
    if let Some(hub) = hub {
        for st in hub.bot_statuses() {
            let Some(bot) = st["bot"].as_str() else {
                continue;
            };
            let is_busy = !st["in_flight"].is_null()
                || st["active_trace"].as_bool().unwrap_or(false)
                || st["run_state"].as_str() == Some("RUN_STATE_RUNNING");
            if !is_busy {
                continue;
            }
            if let Some(solo_ch) = bot_solo_channel.get(bot).copied() {
                busy_main_bots.insert(bot.to_owned());
                let grp = ensure_running_group(
                    &mut groups_map,
                    daemon,
                    &bot_solo_channel,
                    &bot_online_map,
                    bot,
                    Some(solo_ch),
                );
                grp.main_running = true;
            } else {
                for rec in clones.find_active_by_desktop_actor(bot) {
                    busy_clone_ids.insert(rec.clone_id.clone());
                    let grp = ensure_running_group(
                        &mut groups_map,
                        daemon,
                        &bot_solo_channel,
                        &bot_online_map,
                        &rec.owner_bot,
                        Some(rec.parent_channel),
                    );
                    upsert_running_clone(grp, &rec, None, None);
                }
            }
        }
    }

    let mut running_groups: Vec<CockpitRunningGroup> = groups_map
        .into_values()
        .map(|mut g| {
            g.active_clones.sort_by_key(|c| {
                (
                    c.started_epoch.is_none(),
                    c.started_epoch.unwrap_or(i64::MAX),
                    c.thread_id,
                )
            });
            g
        })
        .collect();
    running_groups.sort_by(|a, b| {
        let oa = bot_order.get(&a.owner_bot).copied().unwrap_or(usize::MAX);
        let ob = bot_order.get(&b.owner_bot).copied().unwrap_or(usize::MAX);
        (oa, &a.owner_bot).cmp(&(ob, &b.owner_bot))
    });

    // Enrich pending asks with parent › clone breadcrumbs.
    let pending_asks: Vec<CockpitAttentionAsk> = ask_store
        .list_pending(now)
        .into_iter()
        .map(|ask| {
            if let Some(rec) = resolve_clone_for_entry(clones, ask.channel_id, &ask.actor) {
                CockpitAttentionAsk {
                    ask,
                    owner_display: daemon.actor_display_name(&rec.owner_bot),
                    is_clone: true,
                    node_label: None,
                }
            } else {
                let owner_bot = daemon
                    .routes
                    .iter()
                    .find(|r| {
                        r.spec.mode.is_live()
                            && (r.spec.channel.get() == ask.channel_id
                                || r.spec.lane_key == ask.actor
                                || r.bot.actor_key == ask.actor)
                    })
                    .map(|r| r.bot.actor_key.clone())
                    .unwrap_or_else(|| ask.actor.clone());
                CockpitAttentionAsk {
                    ask,
                    owner_display: daemon.actor_display_name(&owner_bot),
                    is_clone: false,
                    node_label: None,
                }
            }
        })
        .collect();

    let api_retry_set: BTreeSet<String> = ops.api_retry_waiters.into_iter().collect();

    // Enrich degraded lanes and offline desktop waiters with owner attribution.
    let degraded_lanes: Vec<CockpitFaultItem> = ops
        .degraded_lanes
        .into_iter()
        .map(|key| {
            if let Some(route) = daemon.routes.iter().find(|r| r.spec.lane_key == key) {
                CockpitFaultItem {
                    key,
                    owner_display: daemon.actor_display_name(&route.bot.actor_key),
                    channel_id: Some(route.spec.channel.get()),
                    is_clone: false,
                    api_retry: false,
                }
            } else if let Some(rec) = clones.get(&key) {
                CockpitFaultItem {
                    key,
                    owner_display: daemon.actor_display_name(&rec.owner_bot),
                    channel_id: Some(rec.thread_id),
                    is_clone: true,
                    api_retry: false,
                }
            } else {
                let owner_display = daemon.actor_display_name(&key);
                CockpitFaultItem {
                    key,
                    owner_display,
                    channel_id: None,
                    is_clone: false,
                    api_retry: false,
                }
            }
        })
        .collect();

    let offline_waiters: Vec<CockpitFaultItem> = ops
        .offline_waiters
        .into_iter()
        .map(|key| {
            let api_retry = api_retry_set.contains(&key);
            if let Some(ch) = bot_solo_channel.get(&key).copied() {
                CockpitFaultItem {
                    owner_display: daemon.actor_display_name(&key),
                    key,
                    channel_id: Some(ch),
                    is_clone: false,
                    api_retry,
                }
            } else if let Some(rec) = clones.find_active_by_desktop_actor(&key).into_iter().next() {
                CockpitFaultItem {
                    key,
                    owner_display: daemon.actor_display_name(&rec.owner_bot),
                    channel_id: Some(rec.thread_id),
                    is_clone: true,
                    api_retry,
                }
            } else {
                let owner_display = daemon.actor_display_name(&key);
                CockpitFaultItem {
                    key,
                    owner_display,
                    channel_id: None,
                    is_clone: false,
                    api_retry,
                }
            }
        })
        .collect();

    // Aggregate idle main channels + idle subordinate clones strictly by owner_bot.
    let mut idle_map: BTreeMap<String, CockpitIdleGroup> = BTreeMap::new();
    for (owner_bot, ch) in &bot_solo_channel {
        idle_map.insert(
            owner_bot.clone(),
            CockpitIdleGroup {
                owner_bot: owner_bot.clone(),
                owner_display: daemon.actor_display_name(owner_bot),
                main_channel_id: Some(*ch),
                owner_online: bot_online_map.get(owner_bot).copied().unwrap_or(false),
                main_busy: busy_main_bots.contains(owner_bot),
                idle_clones: Vec::new(),
            },
        );
    }
    for rec in clones.list(None, false) {
        if rec.status != CloneStatus::Active || busy_clone_ids.contains(&rec.clone_id) {
            continue;
        }
        let owner_bot = rec.owner_bot.clone();
        let grp = idle_map
            .entry(owner_bot.clone())
            .or_insert_with(|| CockpitIdleGroup {
                owner_bot: owner_bot.clone(),
                owner_display: daemon.actor_display_name(&owner_bot),
                main_channel_id: bot_solo_channel
                    .get(&owner_bot)
                    .copied()
                    .or(Some(rec.parent_channel)),
                owner_online: bot_online_map.get(&owner_bot).copied().unwrap_or(true),
                main_busy: busy_main_bots.contains(&owner_bot),
                idle_clones: Vec::new(),
            });
        grp.idle_clones.push(CockpitIdleClone {
            clone_id: rec.clone_id,
            thread_id: rec.thread_id,
        });
    }
    let mut idle_groups: Vec<CockpitIdleGroup> = idle_map
        .into_values()
        .filter(|g| !g.main_busy || !g.idle_clones.is_empty())
        .map(|mut g| {
            g.idle_clones.sort_by_key(|c| c.thread_id);
            g
        })
        .collect();
    idle_groups.sort_by(|a, b| {
        let oa = bot_order.get(&a.owner_bot).copied().unwrap_or(usize::MAX);
        let ob = bot_order.get(&b.owner_bot).copied().unwrap_or(usize::MAX);
        (oa, &a.owner_bot).cmp(&(ob, &b.owner_bot))
    });

    let mut federation_enabled = false;
    let mut federation_listener_bound = true;
    let mut same_owner_nodes = Vec::new();
    let mut remote_nodes = Vec::new();
    if include_federation && let Some(fed) = federation {
        let sum = fed.cached_status_summary();
        federation_enabled = sum["enabled"].as_bool().unwrap_or(false);
        federation_listener_bound = sum["listener_bound"].as_bool().unwrap_or(true);
        let mut probed_by_id: BTreeMap<String, &Value> = BTreeMap::new();
        if let Some(arr) = sum["nodes"].as_array() {
            for n in arr {
                let Some(node_id) = n["node_id"].as_str() else {
                    continue;
                };
                probed_by_id.insert(node_id.to_owned(), n);
                if n["trust_tier"].as_str() == Some("same_owner") {
                    continue;
                }
                remote_nodes.push(CockpitRemoteNode {
                    node_id: node_id.to_owned(),
                    reachable: n["reachable"].as_bool().unwrap_or(false),
                    healthy: n["healthy"].as_bool().unwrap_or(false),
                    version: n["version"].as_str().unwrap_or("").to_owned(),
                    bots_online: n["bots_online"].as_u64().unwrap_or(0),
                    bots_total: n["bots_total"].as_u64().unwrap_or(0),
                    desktop_online: n["desktop_waiters_online"].as_u64().unwrap_or(0),
                    desktop_total: n["desktop_waiters_total"].as_u64().unwrap_or(0),
                    active_routes: n["active_routes"].as_u64().unwrap_or(0),
                    active_clones: n["active_clones"].as_u64().unwrap_or(0),
                    active_count: n["active_count"].as_u64().unwrap_or(0),
                    pending_ask_count: n["pending_ask_count"].as_u64().unwrap_or(0),
                    offline_waiters_count: n["offline_waiters"].as_array().map_or(0, Vec::len),
                    api_retry_waiters_count: n["api_retry_waiters"].as_array().map_or(0, Vec::len),
                    degraded_lanes_count: n["degraded_lanes"].as_array().map_or(0, Vec::len),
                    error: n["error"].as_str().map(str::to_owned),
                });
            }
        }
        let topo_by_id: BTreeMap<String, _> = fed
            .topology
            .same_owner_snapshots()
            .into_iter()
            .map(|p| (p.node_id.clone(), p))
            .collect();
        for cfg_node in fed.same_owner_nodes() {
            let probed = probed_by_id.get(&cfg_node.node_id).copied();
            let topo = topo_by_id.get(&cfg_node.node_id);
            let conflict = fed
                .topology
                .conflict_for(&cfg_node.node_id)
                .map(|c| format!("{}:{}", c.kind, c.conflict_id));
            let reachable = probed
                .and_then(|n| n["reachable"].as_bool())
                .or_else(|| topo.map(|t| t.connected))
                .unwrap_or_else(|| fed.tunnels.has_session(&cfg_node.node_id));
            let bots_online = probed
                .and_then(|n| n["bots_online"].as_u64())
                .or_else(|| {
                    topo.map(|t| t.snapshot.bots.iter().filter(|b| b.online).count() as u64)
                })
                .unwrap_or(0);
            let bots_total = probed
                .and_then(|n| n["bots_total"].as_u64())
                .or_else(|| topo.map(|t| t.snapshot.bots.len() as u64))
                .unwrap_or(0);
            let healthy = probed
                .and_then(|n| n["healthy"].as_bool())
                .unwrap_or(reachable && conflict.is_none());
            let version = probed
                .and_then(|n| n["version"].as_str())
                .or_else(|| topo.map(|t| t.snapshot.version.as_str()))
                .unwrap_or("")
                .to_owned();
            let active_routes = topo
                .map(|t| {
                    t.snapshot
                        .routes
                        .iter()
                        .filter(|r| r.in_flight)
                        .map(|r| CockpitRemoteRunningRoute {
                            channel_id: r.channel_id,
                            display_name: r.display_name.clone(),
                            model_label: r.model_label.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            let active_clones = topo
                .map(|t| {
                    t.snapshot
                        .clones
                        .iter()
                        .filter(|c| c.in_flight)
                        .map(|c| CockpitRemoteRunningClone {
                            thread_id: c.thread_id,
                            name: c.name.clone(),
                            engine: c.engine.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            let pending_ask_count = probed
                .and_then(|n| n["pending_ask_count"].as_u64())
                .or_else(|| topo.map(|t| t.snapshot.pending_ask_count))
                .unwrap_or(0);
            let offline_waiters_count = probed
                .and_then(|n| n["offline_waiters"].as_array().map(Vec::len))
                .or_else(|| topo.map(|t| t.snapshot.offline_waiters_count))
                .unwrap_or(0);
            let degraded_lanes_count = probed
                .and_then(|n| n["degraded_lanes"].as_array().map(Vec::len))
                .or_else(|| topo.map(|t| t.snapshot.degraded_lanes_count))
                .unwrap_or(0);
            let error = probed
                .and_then(|n| n["error"].as_str().map(str::to_owned))
                .or_else(|| (!reachable).then(|| "tunnel_disconnected".to_owned()));
            let remote_idle_groups: Vec<CockpitIdleGroup> = topo
                .map(|t| {
                    let bot_online: BTreeMap<&str, bool> = t
                        .snapshot
                        .bots
                        .iter()
                        .map(|b| (b.actor_key.as_str(), b.online))
                        .collect();
                    let bot_display: BTreeMap<&str, &str> = t
                        .snapshot
                        .bots
                        .iter()
                        .map(|b| (b.actor_key.as_str(), b.display_name.as_str()))
                        .collect();
                    let mut map: BTreeMap<String, CockpitIdleGroup> = BTreeMap::new();
                    for r in &t.snapshot.routes {
                        let entry =
                            map.entry(r.bot_actor.clone())
                                .or_insert_with(|| CockpitIdleGroup {
                                    owner_bot: r.bot_actor.clone(),
                                    owner_display: bot_display
                                        .get(r.bot_actor.as_str())
                                        .copied()
                                        .unwrap_or(&r.display_name)
                                        .to_owned(),
                                    main_channel_id: Some(r.channel_id),
                                    owner_online: reachable
                                        && bot_online
                                            .get(r.bot_actor.as_str())
                                            .copied()
                                            .unwrap_or(true),
                                    main_busy: r.in_flight,
                                    idle_clones: Vec::new(),
                                });
                        entry.main_busy |= r.in_flight;
                        if entry.main_channel_id.is_none() {
                            entry.main_channel_id = Some(r.channel_id);
                        }
                    }
                    for c in t.snapshot.clones.iter().filter(|c| !c.in_flight) {
                        let entry =
                            map.entry(c.owner_bot.clone())
                                .or_insert_with(|| CockpitIdleGroup {
                                    owner_bot: c.owner_bot.clone(),
                                    owner_display: bot_display
                                        .get(c.owner_bot.as_str())
                                        .copied()
                                        .unwrap_or(&c.owner_bot)
                                        .to_owned(),
                                    main_channel_id: Some(c.parent_channel),
                                    owner_online: reachable
                                        && bot_online
                                            .get(c.owner_bot.as_str())
                                            .copied()
                                            .unwrap_or(true),
                                    main_busy: false,
                                    idle_clones: Vec::new(),
                                });
                        entry.idle_clones.push(CockpitIdleClone {
                            clone_id: c.clone_id.clone(),
                            thread_id: c.thread_id,
                        });
                    }
                    map.into_values()
                        .filter(|g| !g.main_busy || !g.idle_clones.is_empty())
                        .map(|mut g| {
                            g.idle_clones.sort_by_key(|c| c.thread_id);
                            g
                        })
                        .collect()
                })
                .unwrap_or_default();
            let display_label = daemon.node_display_label_with_remote(
                &cfg_node.node_id,
                topo.and_then(|t| t.snapshot.display_name.as_deref()),
            );
            let cleared_before = remote_cleared_before(&cfg_node.node_id);
            let remote_running_groups: Vec<CockpitRunningGroup> = topo
                .map(|t| {
                    let bot_online: BTreeMap<&str, bool> = t
                        .snapshot
                        .bots
                        .iter()
                        .map(|b| (b.actor_key.as_str(), b.online))
                        .collect();
                    let bot_display: BTreeMap<&str, &str> = t
                        .snapshot
                        .bots
                        .iter()
                        .map(|b| (b.actor_key.as_str(), b.display_name.as_str()))
                        .collect();
                    let mut map: BTreeMap<String, CockpitRunningGroup> = BTreeMap::new();
                    for r in t.snapshot.routes.iter().filter(|r| r.in_flight) {
                        let friendly_model = format_friendly_remote_model_label(
                            r.badge_label.as_deref(),
                            &r.model_label,
                        );
                        let combined_note = combine_stage_and_model_note(
                            r.stage_note.as_deref(),
                            friendly_model.as_deref(),
                        );
                        let entry =
                            map.entry(r.bot_actor.clone())
                                .or_insert_with(|| CockpitRunningGroup {
                                    owner_bot: r.bot_actor.clone(),
                                    owner_display: bot_display
                                        .get(r.bot_actor.as_str())
                                        .copied()
                                        .unwrap_or(&r.display_name)
                                        .to_owned(),
                                    main_channel_id: Some(r.channel_id),
                                    owner_online: reachable
                                        && bot_online
                                            .get(r.bot_actor.as_str())
                                            .copied()
                                            .unwrap_or(true),
                                    main_running: false,
                                    main_started_epoch: None,
                                    main_note: None,
                                    active_clones: Vec::new(),
                                });
                        entry.main_running = true;
                        merge_earlier_epoch(&mut entry.main_started_epoch, r.started_epoch);
                        merge_note(&mut entry.main_note, combined_note);
                        if entry.main_channel_id.is_none() {
                            entry.main_channel_id = Some(r.channel_id);
                        }
                    }
                    for c in t.snapshot.clones.iter().filter(|c| c.in_flight) {
                        let friendly_model =
                            format_friendly_remote_model_label(c.badge_label.as_deref(), "");
                        let combined_note = combine_stage_and_model_note(
                            c.stage_note.as_deref(),
                            friendly_model.as_deref(),
                        );
                        let entry =
                            map.entry(c.owner_bot.clone())
                                .or_insert_with(|| CockpitRunningGroup {
                                    owner_bot: c.owner_bot.clone(),
                                    owner_display: bot_display
                                        .get(c.owner_bot.as_str())
                                        .copied()
                                        .unwrap_or(&c.owner_bot)
                                        .to_owned(),
                                    main_channel_id: Some(c.parent_channel),
                                    owner_online: reachable
                                        && bot_online
                                            .get(c.owner_bot.as_str())
                                            .copied()
                                            .unwrap_or(true),
                                    main_running: false,
                                    main_started_epoch: None,
                                    main_note: None,
                                    active_clones: Vec::new(),
                                });
                        if entry.main_channel_id.is_none() {
                            entry.main_channel_id = Some(c.parent_channel);
                        }
                        entry.active_clones.push(CockpitRunningClone {
                            clone_id: c.clone_id.clone(),
                            thread_id: c.thread_id,
                            runtime_tag: c.engine.clone(),
                            is_desktop_proxy: c.is_desktop_proxy,
                            started_epoch: c.started_epoch,
                            note: combined_note,
                        });
                    }
                    let mut out: Vec<CockpitRunningGroup> = map
                        .into_values()
                        .map(|mut g| {
                            g.active_clones.sort_by_key(|c| {
                                (
                                    c.started_epoch.is_none(),
                                    c.started_epoch.unwrap_or(i64::MAX),
                                    c.thread_id,
                                )
                            });
                            g
                        })
                        .collect();
                    out.sort_by(|a, b| a.owner_bot.cmp(&b.owner_bot));
                    out
                })
                .unwrap_or_default();
            let remote_pending_asks: Vec<CockpitAttentionAsk> = topo
                .filter(|_| reachable)
                .map(|t| {
                    t.snapshot
                        .pending_asks
                        .iter()
                        .map(|a| CockpitAttentionAsk {
                            ask: PendingAskSummary {
                                channel_id: a.channel_id,
                                message_id: a.message_id,
                                actor: a.actor.clone(),
                                title: a.title.clone(),
                                danger: a.danger,
                                expires_epoch: a.expires_epoch,
                            },
                            owner_display: a.owner_display.clone(),
                            is_clone: a.is_clone,
                            node_label: Some(display_label.clone()),
                        })
                        .collect()
                })
                .unwrap_or_default();
            let remote_recent_completions: Vec<CockpitRecentItem> = topo
                .filter(|_| reachable)
                .map(|t| {
                    t.snapshot
                        .recent_completions
                        .iter()
                        .filter(|r| r.ended_epoch > cleared_before)
                        .map(|r| CockpitRecentItem {
                            owner_bot: r.owner_bot.clone(),
                            owner_display: r.owner_display.clone(),
                            channel_id: r.channel_id,
                            message_id: r.message_id,
                            is_clone: r.is_clone,
                            ok: r.ok,
                            soft_stale: r.soft_stale,
                            ended_epoch: r.ended_epoch,
                            summary: r.summary.clone(),
                            node_label: Some(display_label.clone()),
                        })
                        .collect()
                })
                .unwrap_or_default();
            same_owner_nodes.push(CockpitSameOwnerNode {
                node_id: cfg_node.node_id.clone(),
                display_label,
                reachable,
                healthy,
                version,
                bots_online,
                bots_total,
                active_routes,
                active_clones,
                running_groups: remote_running_groups,
                pending_ask_count,
                pending_asks: remote_pending_asks,
                recent_completions: remote_recent_completions,
                offline_waiters_count,
                degraded_lanes_count,
                idle_groups: remote_idle_groups,
                topology_conflict: conflict,
                error,
            });
        }
    }

    let (recent_completions, pruned_to_persist) = recent_completions_ring()
        .lock()
        .map(|mut ring| {
            let (items, mutated) = prune_and_collect_recent_items_from_ring(
                &mut ring,
                daemon,
                clones,
                now_epoch_secs(),
            );
            let persisted = mutated.then(|| ring.iter().cloned().collect::<Vec<_>>());
            (items, persisted)
        })
        .unwrap_or_default();
    if let Some(items) = pruned_to_persist {
        persist_global_recent(&items);
    }

    CockpitSnapshot {
        guild_id: daemon.config.guild.get(),
        local_node_label: daemon.local_node_display_label(daemon.default_locale),
        bots_online,
        bots_total,
        running_groups,
        pending_asks,
        offline_waiters,
        degraded_lanes,
        recent_completions,
        idle_groups,
        federation_enabled,
        federation_listener_bound,
        same_owner_nodes,
        remote_nodes,
    }
}
