use super::super::overrides::RuntimeOverridesStore;
use super::super::quota::COLOR_RED;
use super::super::telemetry::DaemonTelemetry;
use super::auth::SlashContext;
use crate::daemon_config::CompiledRoute;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::daemon_config::RouteSurfaceSpec;
use crate::daemon_config::ValidatedDaemon;
use crate::i18n::Locale;
use crate::live_trace::now_epoch_secs;
use serde_json::Value;
use serde_json::json;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::time::Instant;

/// Exact local route lookup for slash commands and panels:
/// 1. Exact `channel_id` in caller bot's `live_routes`;
/// 2. Exact `channel_id` in any live route across `daemon.routes` (allows single-entry
///    coordinator bots to operate sibling local channels);
/// 3. Exact `channel_id` in any route across `daemon.routes`.
///
/// Never falls back to an unrelated local route so federation routing and unbound
/// channels fail closed.
pub(super) fn find_target_route<'a>(
    daemon: &'a ValidatedDaemon,
    live_routes: &'a [CompiledRoute],
    channel_id: u64,
) -> Option<&'a CompiledRoute> {
    live_routes
        .iter()
        .find(|r| r.spec.channel.get() == channel_id)
        .or_else(|| {
            daemon
                .routes
                .iter()
                .find(|r| r.spec.mode.is_live() && r.spec.channel.get() == channel_id)
        })
        .or_else(|| {
            daemon
                .routes
                .iter()
                .find(|r| r.spec.channel.get() == channel_id)
        })
}

pub(super) const JOBS_DISPATCH_COOLDOWN: Duration = Duration::from_secs(30);
pub(super) static JOBS_DISPATCH_COOLDOWNS: std::sync::OnceLock<
    Mutex<std::collections::HashMap<String, Instant>>,
> = std::sync::OnceLock::new();

pub(super) fn check_and_record_jobs_cooldown(
    map: &mut std::collections::HashMap<String, Instant>,
    job_id: &str,
    now: Instant,
    window: Duration,
) -> Option<u64> {
    if map.len() > 64 {
        map.retain(|_, ts| now.saturating_duration_since(*ts) < window);
    }
    if let Some(prev) = map.get(job_id) {
        let elapsed = now.saturating_duration_since(*prev);
        if elapsed < window {
            return Some(window.saturating_sub(elapsed).as_secs().max(1));
        }
    }
    map.insert(job_id.to_owned(), now);
    None
}

pub(crate) fn check_jobs_dispatch_cooldown(key: &str) -> Option<u64> {
    let cooldowns =
        JOBS_DISPATCH_COOLDOWNS.get_or_init(|| Mutex::new(std::collections::HashMap::new()));
    let mut map = cooldowns.lock().ok()?;
    check_and_record_jobs_cooldown(&mut map, key, Instant::now(), JOBS_DISPATCH_COOLDOWN)
}

pub(crate) fn find_owner_solo_channel(daemon: &ValidatedDaemon, owner_actor: &str) -> Option<u64> {
    daemon
        .routes
        .iter()
        .find(|r| {
            r.spec.bot_actor == owner_actor
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
        })
        .or_else(|| {
            daemon
                .routes
                .iter()
                .find(|r| r.spec.bot_actor == owner_actor)
        })
        .map(|r| r.spec.channel.get())
}

pub(crate) fn find_target_route_or_clone(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    channel_id: u64,
) -> Option<CompiledRoute> {
    if let Some(reg) = clones
        && let Some(rec) = reg.find_by_thread_id(channel_id)
        && let Some(synth) = super::super::clone::synthesize_compiled_route(daemon, &rec)
    {
        return Some(synth);
    }
    find_target_route(daemon, live_routes, channel_id).map(|r| refresh_hot_desktop_route(daemon, r))
}

pub(crate) fn find_route_or_clone_by_lane_key(
    daemon: &ValidatedDaemon,
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    lane_key: &str,
) -> Option<CompiledRoute> {
    if let Some(r) = find_route_by_lane_key(daemon, lane_key) {
        return Some(refresh_hot_desktop_route(daemon, r));
    }
    let reg = clones?;
    let rec = reg.get(lane_key)?;
    super::super::clone::synthesize_compiled_route(daemon, &rec)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RouteOwner {
    Local,
    RemoteNode {
        node_id: String,
        #[allow(dead_code)]
        lane_key: String,
        online: bool,
    },
}

pub(crate) fn resolve_channel_route_owner(
    ctx: &SlashContext<'_>,
    channel_id: u64,
) -> Option<RouteOwner> {
    if find_target_route_or_clone(ctx.daemon, ctx.live_routes, ctx.clones, channel_id).is_some() {
        return Some(RouteOwner::Local);
    }
    let owner = ctx
        .ipc_ctx
        .and_then(|c| c.federation.as_ref())
        .and_then(|f| f.topology.resolve_channel_owner(channel_id))?;
    Some(RouteOwner::RemoteNode {
        node_id: owner.node_id,
        lane_key: owner.lane_key,
        online: owner.online,
    })
}

pub(crate) fn resolve_lane_route_owner(
    ctx: &SlashContext<'_>,
    lane_key: &str,
) -> Option<RouteOwner> {
    if find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, lane_key).is_some() {
        return Some(RouteOwner::Local);
    }
    let owner = ctx
        .ipc_ctx
        .and_then(|c| c.federation.as_ref())
        .and_then(|f| f.topology.resolve_lane_owner(lane_key))?;
    Some(RouteOwner::RemoteNode {
        node_id: owner.node_id,
        lane_key: owner.lane_key,
        online: owner.online,
    })
}

pub(super) fn locale_wire_str(locale: Locale) -> &'static str {
    match locale {
        Locale::En => "en",
        Locale::ZhCn => "zh-CN",
    }
}

pub(super) fn remote_offline_notice_card(node_id: &str, reason: &str, locale: Locale) -> Value {
    let body = match locale {
        Locale::En => format!(
            "🔴 Remote node `{node_id}` is currently offline or unreachable (`{reason}`). Action rejected fail-closed."
        ),
        Locale::ZhCn => format!(
            "🔴 远端节点 `{node_id}` 当前离线或超时（`{reason}`），已按 fail-closed 原则拦截，未执行任何操作。"
        ),
    };
    crate::components_v2::status_notice_card(
        COLOR_RED,
        locale.pick("🔴 Remote Node Offline", "🔴 远端节点离线"),
        &body,
        locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn proxy_remote_slash_command(
    ctx: &SlashContext<'_>,
    node_id: &str,
    online: bool,
    command: &str,
    channel_id: u64,
    interaction_id: &str,
    application_id: &str,
    token: &str,
    is_owner: bool,
    options: Value,
    locale: Locale,
) {
    if !online {
        let card = remote_offline_notice_card(node_id, "tunnel_disconnected", locale);
        let _ = ctx
            .api
            .respond_interaction_ephemeral_v2(interaction_id, token, &card);
        return;
    }
    let Some(fed) = ctx.ipc_ctx.and_then(|c| c.federation.clone()) else {
        let card = remote_offline_notice_card(node_id, "federation_unavailable", locale);
        let _ = ctx
            .api
            .respond_interaction_ephemeral_v2(interaction_id, token, &card);
        return;
    };
    if !ctx
        .api
        .respond_interaction_deferred_ephemeral(interaction_id, token)
    {
        return;
    }
    let api = Arc::clone(ctx.api);
    let node_owned = node_id.to_owned();
    let app_id = application_id.to_owned();
    let tok = token.to_owned();
    let req_body = json!({
        "command": command,
        "channel_id": channel_id,
        "locale": locale_wire_str(locale),
        "is_owner": is_owner,
        "options": options,
        "interaction_id": interaction_id,
    });
    let _ = thread::Builder::new()
        .name("fed-slash-proxy".to_owned())
        .spawn(move || {
            let v2 = match fed.call_remote_control(
                &node_owned,
                super::super::federation::control::PATH_CONTROL_SLASH,
                &req_body,
                super::super::federation::control::REMOTE_SLASH_TIMEOUT,
            ) {
                Ok(resp) => resp.get("v2_payload").cloned().unwrap_or_else(|| {
                    remote_offline_notice_card(&node_owned, "bad_response", locale)
                }),
                Err(err) => remote_offline_notice_card(&node_owned, &err, locale),
            };
            let _ = api.patch_interaction_original_v2(&app_id, &tok, &v2);
        });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn proxy_remote_component(
    ctx: &SlashContext<'_>,
    node_id: &str,
    online: bool,
    action: &str,
    lane_key: &str,
    value: &str,
    interaction_id: &str,
    application_id: &str,
    token: &str,
    update_existing: bool,
    locale: Locale,
) {
    if !online {
        let card = remote_offline_notice_card(node_id, "tunnel_disconnected", locale);
        let _ = ctx
            .api
            .respond_interaction_ephemeral_v2(interaction_id, token, &card);
        return;
    }
    let Some(fed) = ctx.ipc_ctx.and_then(|c| c.federation.clone()) else {
        let card = remote_offline_notice_card(node_id, "federation_unavailable", locale);
        let _ = ctx
            .api
            .respond_interaction_ephemeral_v2(interaction_id, token, &card);
        return;
    };
    let acked = if update_existing {
        ctx.api
            .respond_interaction_deferred_update(interaction_id, token)
    } else {
        ctx.api
            .respond_interaction_deferred_ephemeral(interaction_id, token)
    };
    if !acked {
        return;
    }
    let api = Arc::clone(ctx.api);
    let node_owned = node_id.to_owned();
    let app_id = application_id.to_owned();
    let tok = token.to_owned();
    let req_body = json!({
        "action": action,
        "lane_key": lane_key,
        "value": value,
        "locale": locale_wire_str(locale),
    });
    let _ = thread::Builder::new()
        .name("fed-comp-proxy".to_owned())
        .spawn(move || {
            let v2 = match fed.call_remote_control(
                &node_owned,
                super::super::federation::control::PATH_CONTROL_COMPONENT,
                &req_body,
                super::super::federation::control::REMOTE_SLASH_TIMEOUT,
            ) {
                Ok(resp) => resp.get("v2_payload").cloned().unwrap_or_else(|| {
                    remote_offline_notice_card(&node_owned, "bad_response", locale)
                }),
                Err(err) => remote_offline_notice_card(&node_owned, &err, locale),
            };
            let _ = api.patch_interaction_original_v2(&app_id, &tok, &v2);
        });
}

pub(super) fn has_same_owner_nodes(ctx: &SlashContext<'_>) -> bool {
    ctx.ipc_ctx
        .and_then(|c| c.federation.as_ref())
        .is_some_and(|f| !f.same_owner_nodes().is_empty())
}

pub(super) fn lane_in_flight(
    telemetry: &DaemonTelemetry,
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    lane_key: &str,
) -> bool {
    telemetry
        .lanes
        .get(lane_key)
        .is_some_and(super::super::telemetry::LaneTelemetry::is_in_flight)
        || clones.is_some_and(|reg| reg.is_in_flight(lane_key))
}

pub(crate) fn sync_clone_override(
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    overrides: &RuntimeOverridesStore,
    lane_key: &str,
) {
    if let Some(reg) = clones
        && let Some(rec) = reg.get(lane_key)
    {
        let ov = overrides.get(lane_key);
        let _ = reg.sync_override_from_slash(lane_key, ov.clone());
        if let Some(ref actor) = rec.desktop_actor {
            let lp_key = super::super::overrides::local_peer_override_key(actor);
            if let Some(o) = ov.filter(|x| x.model.is_some()) {
                let mut lp_ov = overrides.get(&lp_key).unwrap_or_default();
                lp_ov.model = o.model;
                lp_ov.updated_epoch = now_epoch_secs();
                let _ = overrides.set_for_lanes(&[lp_key], lp_ov);
            } else {
                let _ = overrides.reset_for_lanes(&[lp_key]);
            }
        }
    }
}

pub(crate) fn refresh_hot_desktop_route(
    daemon: &ValidatedDaemon,
    route: &CompiledRoute,
) -> CompiledRoute {
    let mut cloned = route.clone();
    if let DaemonRuntimeSpec::DesktopPull {
        ref mut desktop_model,
        ..
    } = cloned.spec.runtime
    {
        *desktop_model =
            daemon.effective_route_desktop_model(&cloned.spec.lane_key, desktop_model.as_deref());
    }
    cloned
}

pub(crate) fn find_route_by_lane_key<'a>(
    daemon: &'a ValidatedDaemon,
    lane_key: &str,
) -> Option<&'a CompiledRoute> {
    daemon.routes.iter().find(|r| r.spec.lane_key == lane_key)
}
