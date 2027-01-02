use super::DesktopIpcContext;
use crate::daemon_config::DaemonRuntimeSpec;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

pub(super) fn handle_reload(ctx: &Arc<DesktopIpcContext>) -> Value {
    let Some(path) = ctx.daemon.config_path().map(std::path::Path::to_path_buf) else {
        return json!({"ok": false, "error": "reload_config_path_missing"});
    };
    let fresh = match super::super::check::load_and_compile(&path) {
        Ok(d) => d,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let report = ctx.daemon.apply_hot_reload(&fresh);
    if let Some(hub) = ctx.hub.as_ref() {
        for lp in ctx.daemon.hot_enabled_local_peers() {
            let _ = hub.ensure_queue(&lp.actor_key, &lp.queue_dir);
        }
        let mut sync_actors: std::collections::BTreeSet<String> =
            report.touched_actors.iter().cloned().collect();
        for rec in ctx.clones.list(None, false) {
            if rec.status == super::super::clone::CloneStatus::Active
                && let Some(actor) = rec.desktop_actor
            {
                sync_actors.insert(actor);
            }
        }
        for actor in &sync_actors {
            super::super::clone::sync_push_actor_state(ctx, actor);
        }
        hub.notify_sidecar();
    }
    let _ = super::super::emit(json!({
        "config_reloaded": true,
        "reloaded_fields": report.reloaded_fields,
        "restart_required": report.restart_required,
        "cleared_ephemeral_count": report.cleared_ephemeral_count,
    }));
    super::super::cockpit::notify_cockpit_dirty();
    super::super::federation::notify_topology_dirty();
    let push_actors = ctx
        .hub
        .as_ref()
        .map(|h| h.sidecar_status_json()["push_actors"].clone())
        .unwrap_or_else(|| json!([]));
    let active_local = ctx.clones.list(None, false);
    let remote_nodes = ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let aliases = ctx.daemon.hot_ingress_aliases();
    let channel_names = ctx.merged_channel_names_snapshot();
    let name_warnings = super::super::ingress::lint::lint_all_names(
        &ctx.daemon,
        &active_local,
        &remote_nodes,
        &aliases,
        &channel_names,
    );
    let mut resp = json!({
        "ok": true,
        "reloaded": true,
        "config_path": path,
        "reloaded_fields": report.reloaded_fields,
        "restart_required": report.restart_required,
        "cleared_ephemeral_count": report.cleared_ephemeral_count,
        "push_actors": push_actors,
    });
    if !name_warnings.is_empty() {
        resp["name_warnings"] = json!(name_warnings);
    }
    resp
}

pub(crate) fn handle_ingress_test_header(
    ctx: &DesktopIpcContext,
    header: &str,
    token_id_opt: Option<&str>,
) -> Value {
    use super::super::ingress::router::{
        ResolvedIngressTarget, resolve_screen_header_with_remotes_diag,
    };
    let Some(ingress_cfg) = ctx.daemon.config.ingress.as_ref().filter(|c| c.enabled) else {
        return json!({"ok": false, "error": "ingress_disabled"});
    };
    let token = match token_id_opt.map(str::trim).filter(|s| !s.is_empty()) {
        Some(tid) => match ingress_cfg.tokens.iter().find(|t| t.id == tid) {
            Some(t) => t,
            None => {
                return json!({
                    "ok": false,
                    "error": "ingress_token_not_found",
                    "token_id": tid,
                });
            }
        },
        None => match ingress_cfg.tokens.first() {
            Some(t) => t,
            None => return json!({"ok": false, "error": "ingress_tokens_empty"}),
        },
    };
    let remote_nodes = ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let aliases = ctx.daemon.hot_ingress_aliases();
    let channel_names = ctx.merged_channel_names_snapshot();
    let (hit, diag) = resolve_screen_header_with_remotes_diag(
        &ctx.daemon,
        &ctx.clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        token,
        header,
    );
    let target_kind = hit.as_ref().map(|t| match t {
        ResolvedIngressTarget::SoloRoute { .. } => "solo",
        ResolvedIngressTarget::ActiveClone { .. } => "clone",
        ResolvedIngressTarget::RemoteSoloRoute { .. } => "remote_solo",
        ResolvedIngressTarget::RemoteClone { .. } => "remote_clone",
    });
    json!({
        "ok": true,
        "token_id": token.id,
        "matched": hit.is_some(),
        "target_id": hit.as_ref().map(|t| t.target_id_for_response()),
        "target_kind": target_kind,
        "channel_id": hit.as_ref().map(|t| t.channel_id().to_string()),
        "hdr_present": diag.hdr_present,
        "hdr_lines": diag.hdr_lines,
        "hdr_thread": diag.hdr_thread,
        "hdr_hit": diag.hdr_hit,
        "hdr_remote_hint": diag.hdr_remote_hint,
        "remote_clones_seen": diag.remote_clones_seen,
    })
}

pub(super) fn handle_delivery_set(
    ctx: &Arc<DesktopIpcContext>,
    target_raw: &str,
    delivery_raw: &str,
) -> Value {
    let target = target_raw.trim();
    if target.is_empty() {
        return json!({"ok": false, "error": "missing_target"});
    }
    let Some(mode) = crate::daemon_config::DesktopDeliveryMode::parse(delivery_raw) else {
        return json!({"ok": false, "error": "bad_desktop_delivery"});
    };
    let mut candidates: BTreeMap<String, bool> = BTreeMap::new();
    for route in &ctx.daemon.routes {
        if route.spec.mode == crate::daemon_config::LaneMode::Active
            && let DaemonRuntimeSpec::DesktopPull { conversation, .. } = &route.spec.runtime
        {
            let entry = candidates
                .entry(route.bot.actor_key.clone())
                .or_insert(false);
            *entry |= !conversation.trim().is_empty();
        }
    }
    for lp in ctx.daemon.hot_enabled_local_peers() {
        let entry = candidates.entry(lp.actor_key.clone()).or_insert(false);
        *entry |= lp.effective_conversation().is_some();
    }
    for rec in ctx.clones.list(None, false) {
        if rec.status == super::super::clone::CloneStatus::Active
            && let Some(ref actor) = rec.desktop_actor
        {
            let entry = candidates.entry(actor.clone()).or_insert(false);
            *entry |= super::super::clone::effective_clone_desktop_conversation(&ctx.daemon, &rec)
                .is_some();
        }
    }

    let mut updated_actors = Vec::new();
    let mut skipped_actors = Vec::new();
    if target == "all" {
        for (actor, has_conv) in candidates {
            if mode == crate::daemon_config::DesktopDeliveryMode::Push && !has_conv {
                skipped_actors.push(actor);
                continue;
            }
            ctx.daemon.set_ephemeral_delivery(&actor, mode);
            updated_actors.push(actor);
        }
    } else {
        let Some(&has_conv) = candidates.get(target) else {
            return json!({"ok": false, "error": "delivery_actor_unknown"});
        };
        if mode == crate::daemon_config::DesktopDeliveryMode::Push && !has_conv {
            return json!({"ok": false, "error": "missing_desktop_conversation"});
        }
        ctx.daemon.set_ephemeral_delivery(target, mode);
        updated_actors.push(target.to_owned());
    }
    for actor in &updated_actors {
        super::super::clone::sync_push_actor_state(ctx, actor);
    }
    if let Some(hub) = ctx.hub.as_ref() {
        hub.notify_sidecar();
    }
    super::super::cockpit::notify_cockpit_dirty();
    super::super::federation::notify_topology_dirty();
    let push_actors = ctx
        .hub
        .as_ref()
        .map(|h| h.sidecar_status_json()["push_actors"].clone())
        .unwrap_or_else(|| json!([]));
    json!({
        "ok": true,
        "ephemeral": true,
        "target": target,
        "delivery": mode.as_str(),
        "updated_actors": updated_actors,
        "skipped_actors": skipped_actors,
        "push_actors": push_actors,
    })
}

pub(super) fn collect_in_flight_details(ctx: &DesktopIpcContext) -> Vec<Value> {
    let now_epoch = crate::live_trace::now_epoch_secs();
    let trace_entries = super::super::trace_observer::global_trace_registry()
        .map(|r| r.list())
        .unwrap_or_default();
    let mut out = Vec::new();
    for route in &ctx.daemon.routes {
        let Some(lt) = ctx.telemetry.lanes.get(&route.spec.lane_key) else {
            continue;
        };
        if !lt.is_in_flight() {
            continue;
        }
        let trace = trace_entries
            .iter()
            .filter(|e| {
                e.channel_id == route.spec.channel.get()
                    || e.actor_key == route.spec.lane_key
                    || e.actor_key == route.bot.actor_key
            })
            .max_by_key(|e| (e.started_epoch, e.card_msg_id));
        let started_epoch = lt
            .in_flight_started_epoch()
            .or_else(|| trace.map(|e| e.started_epoch));
        let elapsed_secs = started_epoch
            .map(|s| now_epoch.saturating_sub(s).max(0) as u64)
            .unwrap_or(0);
        let engine = ctx
            .overrides
            .get(&route.spec.lane_key)
            .and_then(|o| o.engine)
            .map(|e| e.as_str())
            .unwrap_or_else(|| match &route.spec.runtime {
                DaemonRuntimeSpec::Agy { .. } => "agy",
                DaemonRuntimeSpec::Codex { .. } => "codex",
                DaemonRuntimeSpec::DesktopPull { .. } => "desktop_pull",
            });
        out.push(json!({
            "id": route.spec.lane_key,
            "kind": "lane",
            "name": ctx.daemon.actor_display_name(&route.bot.actor_key),
            "owner_bot": route.bot.actor_key,
            "engine": engine,
            "elapsed_secs": elapsed_secs,
            "current_step": trace.and_then(|e| e.header_note.clone()),
        }));
    }
    for clone_id in ctx.clones.in_flight_ids() {
        let rec = ctx.clones.get(&clone_id);
        let trace = trace_entries
            .iter()
            .filter(|e| {
                rec.as_ref().is_some_and(|r| e.channel_id == r.thread_id) || e.actor_key == clone_id
            })
            .max_by_key(|e| (e.started_epoch, e.card_msg_id));
        let started_epoch = ctx
            .clones
            .in_flight_started_epoch(&clone_id)
            .or_else(|| trace.map(|e| e.started_epoch));
        let elapsed_secs = started_epoch
            .map(|s| now_epoch.saturating_sub(s).max(0) as u64)
            .unwrap_or(0);
        let engine = ctx
            .overrides
            .get(&clone_id)
            .and_then(|o| o.engine)
            .or_else(|| rec.as_ref().map(|r| r.engine))
            .map(|e| e.as_str())
            .unwrap_or("unknown");
        out.push(json!({
            "id": clone_id,
            "kind": "clone",
            "name": rec.as_ref().map(|r| r.name.clone()).unwrap_or_else(|| clone_id.clone()),
            "owner_bot": rec.as_ref().map(|r| r.owner_bot.clone()).unwrap_or_default(),
            "engine": engine,
            "elapsed_secs": elapsed_secs,
            "current_step": trace.and_then(|e| e.header_note.clone()),
        }));
    }
    if let Some(hub) = ctx.hub.as_ref() {
        for item in hub.in_flight_items() {
            let trace = trace_entries
                .iter()
                .filter(|e| {
                    (item.trace_channel != 0 && e.channel_id == item.trace_channel)
                        || e.actor_key == item.bot
                })
                .max_by_key(|e| (e.started_epoch, e.card_msg_id));
            let elapsed_secs = now_epoch.saturating_sub(item.received_epoch).max(0) as u64;
            out.push(json!({
                "id": item.bot,
                "kind": "desktop",
                "name": ctx.daemon.actor_display_name(&item.bot),
                "owner_bot": item.bot,
                "engine": "desktop_pull",
                "elapsed_secs": elapsed_secs,
                "current_step": trace.and_then(|e| e.header_note.clone()),
            }));
        }
    }
    out
}

pub(super) fn handle_drain(
    ctx: &Arc<DesktopIpcContext>,
    timeout_secs: Option<u64>,
    wait_idle_secs: Option<u64>,
    cancel: bool,
    headless_only: bool,
) -> Value {
    if cancel {
        ctx.telemetry.set_draining(false);
        ctx.telemetry.bump_resume_catchup();
        if let Some(hub) = ctx.hub.as_ref() {
            hub.set_draining(false);
            hub.deliver_pending_on_undrain();
        }
        let _ = super::super::emit(json!({"draining": false, "reason": "cancelled"}));
        return json!({
            "ok": true,
            "draining": false,
            "cancelled": true,
            "in_flight_details": [],
        });
    }
    let start = std::time::Instant::now();
    // Phase A (zero-freeze): keep `draining = false` while waiting for active work to settle,
    // then atomically latch `draining = true` under `drain_latch` the instant all counts hit 0.
    if let Some(wait_secs) = wait_idle_secs {
        let wait_limit = Duration::from_secs(wait_secs.clamp(1, 3600));
        let mut latched = false;
        while !latched {
            let idle_gen = super::super::telemetry::work_idle_gen();
            let snapshot = {
                let _latch = ctx.telemetry.lock_drain_latch();
                let (queued, lanes, clones_busy, desktop_busy) =
                    ctx.telemetry
                        .active_work_summary(&ctx.daemon, &ctx.clones, ctx.hub.as_deref());
                if queued == 0
                    && lanes.is_empty()
                    && clones_busy.is_empty()
                    && (headless_only || desktop_busy.is_empty())
                {
                    ctx.telemetry.set_draining(true);
                    if let Some(hub) = ctx.hub.as_ref() {
                        hub.set_draining(true);
                    }
                    latched = true;
                    None
                } else {
                    Some((queued, lanes, clones_busy, desktop_busy))
                }
            };
            if latched {
                break;
            }
            if let Some((queued, lanes, clones_busy, desktop_busy)) = snapshot
                && (start.elapsed() >= wait_limit
                    || ctx.stopping.load(std::sync::atomic::Ordering::Acquire))
            {
                let waited_ms = start.elapsed().as_millis() as u64;
                let details = collect_in_flight_details(ctx);
                let _ = super::super::emit(json!({
                    "drained": false,
                    "reason": "wait_idle_timeout",
                    "headless_only": headless_only,
                    "in_flight_lanes": lanes,
                    "in_flight_clones": clones_busy,
                    "desktop_in_flight": desktop_busy,
                }));
                return json!({
                    "ok": false,
                    "drained": false,
                    "draining": ctx.telemetry.is_draining(),
                    "headless_only": headless_only,
                    "error": "drain_wait_idle_timeout",
                    "waited_ms": waited_ms,
                    "queued": queued,
                    "in_flight_lanes": lanes,
                    "in_flight_clones": clones_busy,
                    "desktop_in_flight": desktop_busy,
                    "in_flight_details": details,
                });
            }
            super::super::telemetry::wait_work_idle_signal(idle_gen, Duration::from_millis(250));
        }
        let (queued, lanes, clones_busy, desktop_busy) =
            ctx.telemetry
                .active_work_summary(&ctx.daemon, &ctx.clones, ctx.hub.as_deref());
        if queued == 0
            && lanes.is_empty()
            && clones_busy.is_empty()
            && (headless_only || desktop_busy.is_empty())
        {
            let waited_ms = start.elapsed().as_millis() as u64;
            let _ = super::super::emit(json!({
                "drained": true,
                "waited_ms": waited_ms,
                "wait_idle": true,
                "headless_only": headless_only,
            }));
            return json!({
                "ok": true,
                "drained": true,
                "draining": true,
                "headless_only": headless_only,
                "waited_ms": waited_ms,
                "queued": 0,
                "in_flight_lanes": [],
                "in_flight_clones": [],
                "desktop_in_flight": desktop_busy,
                "in_flight_details": [],
            });
        }
    }
    let limit = Duration::from_secs(timeout_secs.unwrap_or(180).clamp(1, 600));
    ctx.telemetry.set_draining(true);
    if let Some(hub) = ctx.hub.as_ref() {
        hub.set_draining(true);
    }
    let _ = super::super::emit(json!({
        "draining": true,
        "timeout_secs": limit.as_secs(),
        "headless_only": headless_only,
    }));
    let phase_b_start = std::time::Instant::now();
    loop {
        let idle_gen = super::super::telemetry::work_idle_gen();
        let (queued, lanes, clones_busy, desktop_busy) =
            ctx.telemetry
                .active_work_summary(&ctx.daemon, &ctx.clones, ctx.hub.as_deref());
        if queued == 0
            && lanes.is_empty()
            && clones_busy.is_empty()
            && (headless_only || desktop_busy.is_empty())
        {
            let waited_ms = start.elapsed().as_millis() as u64;
            let _ = super::super::emit(json!({
                "drained": true,
                "waited_ms": waited_ms,
                "headless_only": headless_only,
            }));
            return json!({
                "ok": true,
                "drained": true,
                "draining": true,
                "headless_only": headless_only,
                "waited_ms": waited_ms,
                "queued": 0,
                "in_flight_lanes": [],
                "in_flight_clones": [],
                "desktop_in_flight": desktop_busy,
                "in_flight_details": [],
            });
        }
        if phase_b_start.elapsed() >= limit
            || ctx.stopping.load(std::sync::atomic::Ordering::Acquire)
        {
            let waited_ms = start.elapsed().as_millis() as u64;
            let details = collect_in_flight_details(ctx);
            if !ctx.stopping.load(std::sync::atomic::Ordering::Acquire) {
                ctx.telemetry.set_draining(false);
                ctx.telemetry.bump_resume_catchup();
                if let Some(hub) = ctx.hub.as_ref() {
                    hub.set_draining(false);
                    hub.deliver_pending_on_undrain();
                }
            }
            let _ = super::super::emit(json!({
                "drained": false,
                "reason": "timeout",
                "headless_only": headless_only,
                "in_flight_lanes": lanes,
                "in_flight_clones": clones_busy,
                "desktop_in_flight": desktop_busy,
            }));
            return json!({
                "ok": false,
                "drained": false,
                "draining": ctx.telemetry.is_draining(),
                "headless_only": headless_only,
                "error": "drain_timeout",
                "waited_ms": waited_ms,
                "queued": queued,
                "in_flight_lanes": lanes,
                "in_flight_clones": clones_busy,
                "desktop_in_flight": desktop_busy,
                "in_flight_details": details,
            });
        }
        super::super::telemetry::wait_work_idle_signal(idle_gen, Duration::from_millis(200));
    }
}

pub(super) fn handle_shutdown(ctx: &Arc<DesktopIpcContext>, grace_secs: Option<u64>) -> Value {
    let effective_grace = grace_secs.unwrap_or(12).clamp(0, 60);
    ctx.telemetry.request_shutdown(effective_grace);
    if let Some(hub) = ctx.hub.as_ref() {
        hub.set_draining(true);
    }
    let _ = super::super::emit(json!({
        "shutdown_requested": "ipc",
        "grace_secs": effective_grace,
    }));
    json!({
        "ok": true,
        "stopping": true,
        "draining": true,
        "grace_secs": effective_grace,
    })
}
