use super::super::engines::ActiveEngine;
use super::super::quota::COLOR_AMBER;
use super::super::quota::COLOR_GREEN;
use super::super::quota::COLOR_RED;
use super::super::quota::QuotaView;
use super::super::quota::build_quota_embed_in;
use super::super::quota::build_quota_view_components_for_snapshot_in;
use super::super::slash_model::apply_engine_switch;
use super::super::slash_model::apply_model_command;
use super::super::slash_model::build_engine_switch_confirm_v2_in;
use super::super::slash_model::respond_model_panel_with_swr_in;
use super::auth::SlashContext;
use super::auth::build_delegate_interaction_audit_event;
use super::auth::button_action_audit_tag;
use super::auth::is_component_interaction_authorized_for_daemon;
use super::auth::ops_component_lane_key;
use super::routing::JOBS_DISPATCH_COOLDOWN;
use super::routing::JOBS_DISPATCH_COOLDOWNS;
use super::routing::RouteOwner;
use super::routing::check_and_record_jobs_cooldown;
use super::routing::find_owner_solo_channel;
use super::routing::find_route_or_clone_by_lane_key;
use super::routing::has_same_owner_nodes;
use super::routing::lane_in_flight;
use super::routing::locale_wire_str;
use super::routing::proxy_remote_component;
use super::routing::remote_offline_notice_card;
use super::routing::resolve_lane_route_owner;
use super::routing::sync_clone_override;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::i18n::Locale;
use crate::lane_runtime::ButtonAction;
use crate::lane_runtime::ParsedButtonInteraction;
use crate::live_trace::now_epoch_secs;
use serde_json::Value;
use serde_json::json;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::time::Instant;

pub(crate) fn handle_component_interaction(
    ctx: &SlashContext<'_>,
    parsed: ParsedButtonInteraction,
) {
    let locale = ctx
        .daemon
        .locale_setting
        .resolve_interaction(parsed.locale.as_deref(), parsed.guild_locale.as_deref());
    if !is_component_interaction_authorized_for_daemon(
        ctx.daemon,
        ctx.clones.map(std::sync::Arc::as_ref),
        ctx.readonly_slash_viewers,
        &parsed,
    ) {
        let _ = ctx.api.respond_interaction_ephemeral(
            &parsed.interaction_id,
            &parsed.token,
            locale.pick("Owner only.", "仅限主人操作此按钮。"),
        );
        return;
    }
    if !parsed.is_owner {
        let access = if ops_component_lane_key(&parsed.action).is_some() {
            "ops"
        } else {
            "readonly"
        };
        let _ = super::super::emit(build_delegate_interaction_audit_event(
            "delegate_component_authorized",
            button_action_audit_tag(&parsed.action),
            access,
            parsed.user_id,
            ctx.daemon.config.owner,
            parsed.channel_id,
            ctx.daemon.delegate_label(parsed.user_id),
        ));
    }
    match parsed.action {
        ButtonAction::QuotaView { view } => {
            let qv = QuotaView::parse(&view);
            if let Some(cached) = ctx.quota_store.cached_if_fresh() {
                let embed = build_quota_embed_in(&cached, qv, locale);
                let comps = build_quota_view_components_for_snapshot_in(&cached, qv, false, locale);
                let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                let _ = ctx.api.respond_interaction_update_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                );
                return;
            }
            if !ctx
                .api
                .respond_interaction_deferred_update(&parsed.interaction_id, &parsed.token)
            {
                return;
            }
            let api = Arc::clone(ctx.api);
            let store = Arc::clone(ctx.quota_store);
            let app_id = parsed.application_id;
            let token = parsed.token;
            let _ = thread::Builder::new()
                .name("quota-view-refresh".to_owned())
                .spawn(move || {
                    let snap = store.get_or_refresh();
                    let embed = build_quota_embed_in(&snap, qv, locale);
                    let comps =
                        build_quota_view_components_for_snapshot_in(&snap, qv, false, locale);
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                });
        }
        ButtonAction::QuotaRefresh { view } => {
            let qv = QuotaView::parse(&view);
            if !ctx
                .api
                .respond_interaction_deferred_update(&parsed.interaction_id, &parsed.token)
            {
                return;
            }
            let api = Arc::clone(ctx.api);
            let store = Arc::clone(ctx.quota_store);
            let fed_opt = ctx.ipc_ctx.and_then(|c| c.federation.clone());
            let app_id = parsed.application_id;
            let token = parsed.token;
            let _ = thread::Builder::new()
                .name("quota-btn-refresh".to_owned())
                .spawn(move || {
                    let remote_quotas = if qv == QuotaView::Overview {
                        fed_opt
                            .as_ref()
                            .filter(|f| !f.same_owner_nodes().is_empty())
                            .map(|f| {
                                f.fanout_same_owner_readonly(
                                    super::super::federation::control::PATH_CONTROL_QUOTA,
                                    &json!({ "locale": locale_wire_str(locale), "force": true }),
                                    super::super::federation::control::REMOTE_FANOUT_TIMEOUT,
                                )
                            })
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    let snap = store.force_refresh();
                    let v2 = if qv == QuotaView::Overview {
                        super::super::quota::build_quota_v2_panel_with_remote_at_in(
                            &snap,
                            &remote_quotas,
                            now_epoch_secs(),
                            locale,
                        )
                    } else {
                        let embed = build_quota_embed_in(&snap, qv, locale);
                        let comps =
                            build_quota_view_components_for_snapshot_in(&snap, qv, false, locale);
                        crate::components_v2::embed_to_v2_components(&embed, &comps)
                    };
                    let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                });
        }
        ButtonAction::LaneCompact { lane_key } => {
            super::super::slash_exec::handle_compact_button(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &lane_key,
                locale,
            );
        }
        ButtonAction::LaneRotate { lane_key } => {
            if let Some(RouteOwner::RemoteNode {
                node_id, online, ..
            }) = resolve_lane_route_owner(ctx, &lane_key)
            {
                proxy_remote_component(
                    ctx,
                    &node_id,
                    online,
                    "lane_rotate",
                    &lane_key,
                    "",
                    &parsed.interaction_id,
                    &parsed.application_id,
                    &parsed.token,
                    false,
                    locale,
                );
                return;
            }
            let Some(ipc_ctx) = ctx.ipc_ctx else {
                let card = crate::components_v2::status_notice_card(
                    COLOR_RED,
                    locale.pick("⚠️ Unavailable", "⚠️ 暂不可用"),
                    locale.pick("Runtime IPC context unavailable.", "运行时上下文暂不可用。"),
                    locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                );
                let _ = ctx.api.respond_interaction_ephemeral_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    &card,
                );
                return;
            };
            let res = super::super::desktop_ipc::handle_session_rotate(
                ipc_ctx, &lane_key, None, None, None, None, false,
            );
            let card = if res["ok"] == true {
                let msg = match locale {
                    Locale::En => format!(
                        "✅ Session rotated for `{lane_key}`. Next message starts fresh (old history preserved on disk)."
                    ),
                    Locale::ZhCn => format!(
                        "✅ 已为 `{lane_key}` 完成无损会话轮转，下一条消息启用全新会话（旧历史保留在磁盘）。"
                    ),
                };
                crate::components_v2::status_notice_card(
                    COLOR_GREEN,
                    locale.pick("🔄 Session Rotated", "🔄 会话已轮转"),
                    &msg,
                    locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                )
            } else {
                let err = res["error"].as_str().unwrap_or("rotate_failed");
                let msg = match locale {
                    Locale::En => format!("⚠️ Failed to rotate `{lane_key}`: `{err}`"),
                    Locale::ZhCn => format!("⚠️ `{lane_key}` 会话轮转失败：`{err}`"),
                };
                crate::components_v2::status_notice_card(
                    COLOR_RED,
                    locale.pick("⚠️ Rotate Failed", "⚠️ 轮转失败"),
                    &msg,
                    locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                )
            };
            let _ = ctx.api.respond_interaction_ephemeral_v2(
                &parsed.interaction_id,
                &parsed.token,
                &card,
            );
        }
        ButtonAction::ModelEngine { lane_key, engine } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                if let Some(RouteOwner::RemoteNode {
                    node_id, online, ..
                }) = resolve_lane_route_owner(ctx, &lane_key)
                {
                    proxy_remote_component(
                        ctx,
                        &node_id,
                        online,
                        "model_engine",
                        &lane_key,
                        &engine,
                        &parsed.interaction_id,
                        &parsed.application_id,
                        &parsed.token,
                        true,
                        locale,
                    );
                    return;
                }
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Target lane not found.", "未找到目标车道。"),
                );
                return;
            };
            let Some(new_eng) = ActiveEngine::parse(&engine) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Unsupported engine.", "不支持的引擎标识。"),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let cur_ov = super::super::overrides::effective_override_for_target(
                ctx.overrides,
                ctx.clones,
                &target.spec.lane_key,
            );
            let cur_eng =
                super::super::overrides::effective_engine_for_route(&target, cur_ov.as_ref());
            if !matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
                && new_eng != cur_eng
            {
                let quota = ctx.quota_store.cached_latest().map(|(q, _)| q);
                let confirm_v2 = build_engine_switch_confirm_v2_in(
                    &target,
                    cur_ov.as_ref(),
                    quota.as_ref(),
                    cur_eng,
                    new_eng,
                    in_flight,
                    locale,
                );
                let _ = ctx.api.respond_interaction_update_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &confirm_v2,
                );
                return;
            }
            let notice =
                apply_engine_switch(ctx.daemon, &target, ctx.overrides, in_flight, new_eng);
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelEngineConfirm { lane_key, engine } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                if let Some(RouteOwner::RemoteNode {
                    node_id, online, ..
                }) = resolve_lane_route_owner(ctx, &lane_key)
                {
                    proxy_remote_component(
                        ctx,
                        &node_id,
                        online,
                        "model_engine_confirm",
                        &lane_key,
                        &engine,
                        &parsed.interaction_id,
                        &parsed.application_id,
                        &parsed.token,
                        true,
                        locale,
                    );
                    return;
                }
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Target lane not found.", "未找到目标车道。"),
                );
                return;
            };
            let Some(new_eng) = ActiveEngine::parse(&engine) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Unsupported engine.", "不支持的引擎标识。"),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let notice =
                apply_engine_switch(ctx.daemon, &target, ctx.overrides, in_flight, new_eng);
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelEngineCancel { lane_key } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                if let Some(RouteOwner::RemoteNode {
                    node_id, online, ..
                }) = resolve_lane_route_owner(ctx, &lane_key)
                {
                    proxy_remote_component(
                        ctx,
                        &node_id,
                        online,
                        "model_engine_cancel",
                        &lane_key,
                        "",
                        &parsed.interaction_id,
                        &parsed.application_id,
                        &parsed.token,
                        true,
                        locale,
                    );
                    return;
                }
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Target lane not found.", "未找到目标车道。"),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                None,
                true,
                locale,
            );
        }
        ButtonAction::ModelSelect { lane_key, value } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                if let Some(RouteOwner::RemoteNode {
                    node_id, online, ..
                }) = resolve_lane_route_owner(ctx, &lane_key)
                {
                    proxy_remote_component(
                        ctx,
                        &node_id,
                        online,
                        "model_select",
                        &lane_key,
                        &value,
                        &parsed.interaction_id,
                        &parsed.application_id,
                        &parsed.token,
                        true,
                        locale,
                    );
                    return;
                }
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Target lane not found.", "未找到目标车道。"),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let notice = apply_model_command(
                ctx.daemon,
                &target,
                ctx.overrides,
                &catalog,
                in_flight,
                Some(&value),
                None,
                None,
            );
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelEffort { lane_key, effort } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                if let Some(RouteOwner::RemoteNode {
                    node_id, online, ..
                }) = resolve_lane_route_owner(ctx, &lane_key)
                {
                    proxy_remote_component(
                        ctx,
                        &node_id,
                        online,
                        "model_effort",
                        &lane_key,
                        &effort,
                        &parsed.interaction_id,
                        &parsed.application_id,
                        &parsed.token,
                        true,
                        locale,
                    );
                    return;
                }
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Target lane not found.", "未找到目标车道。"),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let notice = apply_model_command(
                ctx.daemon,
                &target,
                ctx.overrides,
                &catalog,
                in_flight,
                None,
                Some(&effort),
                None,
            );
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelReset { lane_key } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                if let Some(RouteOwner::RemoteNode {
                    node_id, online, ..
                }) = resolve_lane_route_owner(ctx, &lane_key)
                {
                    proxy_remote_component(
                        ctx,
                        &node_id,
                        online,
                        "model_reset",
                        &lane_key,
                        "reset",
                        &parsed.interaction_id,
                        &parsed.application_id,
                        &parsed.token,
                        true,
                        locale,
                    );
                    return;
                }
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Target lane not found.", "未找到目标车道。"),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let notice = apply_model_command(
                ctx.daemon,
                &target,
                ctx.overrides,
                &catalog,
                in_flight,
                Some("reset"),
                None,
                None,
            );
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelFastToggle { lane_key } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                if let Some(RouteOwner::RemoteNode {
                    node_id, online, ..
                }) = resolve_lane_route_owner(ctx, &lane_key)
                {
                    proxy_remote_component(
                        ctx,
                        &node_id,
                        online,
                        "model_fast_toggle",
                        &lane_key,
                        "",
                        &parsed.interaction_id,
                        &parsed.application_id,
                        &parsed.token,
                        true,
                        locale,
                    );
                    return;
                }
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Target lane not found.", "未找到目标车道。"),
                );
                return;
            };
            let current_fast = ctx
                .overrides
                .get(&target.spec.lane_key)
                .and_then(|o| o.fast)
                .unwrap_or(match &target.spec.runtime {
                    DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                    _ => false,
                });
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let notice = apply_model_command(
                ctx.daemon,
                &target,
                ctx.overrides,
                &catalog,
                in_flight,
                None,
                None,
                Some(!current_fast),
            );
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::JobsNode { .. }
        | ButtonAction::JobsOwner { .. }
        | ButtonAction::JobsView { .. }
        | ButtonAction::JobsSubfilter { .. }
        | ButtonAction::JobsRefresh { .. } => {
            let (jv, sub, node_scope, owner_val) = match parsed.action {
                ButtonAction::JobsNode {
                    view,
                    subfilter,
                    node,
                    owner,
                } => (
                    super::super::jobs::JobsView::parse(&view),
                    subfilter,
                    node,
                    owner,
                ),
                ButtonAction::JobsOwner {
                    view,
                    subfilter,
                    node,
                    owner,
                } => (
                    super::super::jobs::JobsView::parse(&view),
                    subfilter,
                    node,
                    owner,
                ),
                ButtonAction::JobsView { view, node, owner } => (
                    super::super::jobs::JobsView::parse(&view),
                    "all".to_owned(),
                    node,
                    owner,
                ),
                ButtonAction::JobsSubfilter {
                    view,
                    subfilter,
                    node,
                    owner,
                } => (
                    super::super::jobs::JobsView::parse(&view),
                    subfilter,
                    node,
                    owner,
                ),
                ButtonAction::JobsRefresh {
                    view,
                    subfilter,
                    node,
                    owner,
                } => (
                    super::super::jobs::JobsView::parse(&view),
                    subfilter,
                    node,
                    owner,
                ),
                _ => unreachable!(),
            };
            if has_same_owner_nodes(ctx) {
                if !ctx
                    .api
                    .respond_interaction_deferred_update(&parsed.interaction_id, &parsed.token)
                {
                    return;
                }
                let api = Arc::clone(ctx.api);
                let daemon = Arc::clone(ctx.daemon);
                let pagination = Arc::clone(ctx.pagination);
                let wakes = ctx
                    .ipc_ctx
                    .map(|c| c.wakes.list_pending(None))
                    .unwrap_or_default();
                let fed_opt = ctx.ipc_ctx.and_then(|c| c.federation.clone());
                let app_id = parsed.application_id;
                let token = parsed.token;
                let _ = thread::Builder::new()
                    .name("jobs-btn-fanout".to_owned())
                    .spawn(move || {
                        let remote_res = fed_opt
                            .as_ref()
                            .map(|f| {
                                f.fanout_same_owner_readonly(
                                    super::super::federation::control::PATH_CONTROL_JOBS,
                                    &json!({ "locale": locale_wire_str(locale) }),
                                    super::super::federation::control::REMOTE_FANOUT_TIMEOUT,
                                )
                            })
                            .unwrap_or_default();
                        let remote_nodes: Vec<super::super::jobs::RemoteNodeJobs> = remote_res
                            .iter()
                            .map(|(nid, res)| super::super::jobs::parse_remote_node_jobs(nid, res))
                            .collect();
                        let jobs_dir = daemon
                            .effective_jobs_dir()
                            .or_else(super::super::jobs::default_scheduled_jobs_dir);
                        let snap = super::super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
                        let v2 = super::super::jobs::build_jobs_v2_dashboard_in(
                            &snap,
                            &remote_nodes,
                            &node_scope,
                            jv,
                            &sub,
                            &owner_val,
                            now_epoch_secs(),
                            Some(&daemon),
                            locale,
                            Some(&pagination),
                            &wakes,
                        );
                        let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                    });
                return;
            }
            let jobs_dir = ctx
                .daemon
                .effective_jobs_dir()
                .or_else(super::super::jobs::default_scheduled_jobs_dir);
            let snap = super::super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let pending_wakes = ctx
                .ipc_ctx
                .map(|c| c.wakes.list_pending(None))
                .unwrap_or_default();
            let v2 = super::super::jobs::build_jobs_v2_dashboard_in(
                &snap,
                &[],
                "all",
                jv,
                &sub,
                &owner_val,
                now_epoch_secs(),
                Some(ctx.daemon),
                locale,
                Some(ctx.pagination),
                &pending_wakes,
            );
            let _ = ctx.api.respond_interaction_update_v2(
                &parsed.interaction_id,
                &parsed.token,
                crate::components_v2::FLAG_EPHEMERAL,
                &v2,
            );
        }
        ButtonAction::PageTurn {
            namespace,
            token,
            page,
        } => {
            if let Some(v2) = ctx.pagination.render_page(&namespace, &token, page) {
                let _ = ctx.api.respond_interaction_update_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                );
            } else {
                let expired = crate::components_v2::status_notice_card(
                    COLOR_AMBER,
                    locale.pick("⏳ Expired", "⏳ 已过期"),
                    crate::i18n::pagination_expired_notice(locale),
                    locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                );
                let _ = ctx.api.respond_interaction_ephemeral_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    &expired,
                );
            }
        }
        ButtonAction::JobsDispatch {
            view: _,
            subfilter: _,
            node: _,
            owner: _,
            target_node,
            job_id,
        } => {
            if let Some(remote_node) = target_node.as_deref().filter(|n| *n != "local") {
                let Some(fed) = ctx.ipc_ctx.and_then(|c| c.federation.clone()) else {
                    let _ = ctx.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        locale.pick(
                            "⚠️ Federation is not enabled on this host.",
                            "⚠️ 当前主机未启用联邦通道，无法跨机派发。",
                        ),
                    );
                    return;
                };
                if !ctx
                    .api
                    .respond_interaction_deferred_ephemeral(&parsed.interaction_id, &parsed.token)
                {
                    return;
                }
                let api = Arc::clone(ctx.api);
                let node_owned = remote_node.to_owned();
                let jid_owned = job_id.clone();
                let app_id = parsed.application_id;
                let token = parsed.token;
                let _ = thread::Builder::new()
                    .name("jobs-remote-dispatch".to_owned())
                    .spawn(move || {
                        let card = match fed.call_remote_control(
                            &node_owned,
                            super::super::federation::control::PATH_CONTROL_JOBS_DISPATCH,
                            &json!({ "job_id": jid_owned, "locale": locale_wire_str(locale) }),
                            super::super::federation::control::REMOTE_SLASH_TIMEOUT,
                        ) {
                            Ok(resp) => {
                                let msg = resp["message"].as_str().unwrap_or(locale.pick(
                                    "✅ Dispatched to remote node.",
                                    "✅ 已派发至远端节点。",
                                ));
                                crate::components_v2::status_notice_card(
                                    COLOR_GREEN,
                                    locale.pick("🔧 Remote Job Dispatch", "🔧 跨机任务派发"),
                                    msg,
                                    locale.pick(
                                        "0-Token · Only visible to you",
                                        "0-Token · 仅自己可见",
                                    ),
                                )
                            }
                            Err(err) => remote_offline_notice_card(&node_owned, &err, locale),
                        };
                        let _ = api.patch_interaction_original_v2(&app_id, &token, &card);
                    });
                return;
            }
            let jobs_dir = ctx
                .daemon
                .effective_jobs_dir()
                .or_else(super::super::jobs::default_scheduled_jobs_dir);
            let snap = super::super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let Some(job) = snap.entries.iter().find(|j| j.id == job_id) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    &match locale {
                        Locale::En => format!(
                            "⚠️ Scheduled job `{job_id}` not found. Click **Refresh** first."
                        ),
                        Locale::ZhCn => {
                            format!("⚠️ 未找到定时任务 `{job_id}`，请先点击「🔄 刷新」。")
                        }
                    },
                );
                return;
            };
            if !job.health.is_issue() {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    &match locale {
                        Locale::En => format!(
                            "ℹ️ Job **{}** (`{}`) is already healthy; no dispatch needed.",
                            job.title, job.id
                        ),
                        Locale::ZhCn => format!(
                            "ℹ️ 任务「{}」（`{}`）当前已恢复正常，无需派发排查。",
                            job.title, job.id
                        ),
                    },
                );
                return;
            }
            let Some(ch_id) = find_owner_solo_channel(ctx.daemon, &job.owner) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    &match locale {
                        Locale::En => format!(
                            "⚠️ Owner `{}` for job **{}** is not connected to BatonBird.",
                            job.owner, job.title
                        ),
                        Locale::ZhCn => format!(
                            "⚠️ 任务「{}」归属负责人 `{}` 尚未接入接力鸟，无法自动派发。",
                            job.title, job.owner
                        ),
                    },
                );
                return;
            };
            let owner_label =
                super::super::jobs::owner_display_label_in(&job.owner, Some(ctx.daemon), locale);
            let cooldowns = JOBS_DISPATCH_COOLDOWNS
                .get_or_init(|| Mutex::new(std::collections::HashMap::new()));
            if let Ok(mut map) = cooldowns.lock()
                && let Some(rem) = check_and_record_jobs_cooldown(
                    &mut map,
                    &job.id,
                    Instant::now(),
                    JOBS_DISPATCH_COOLDOWN,
                )
            {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    &match locale {
                        Locale::En => format!(
                            "⏳ Job **{}** was just dispatched to {owner_label} ({rem}s cooldown left). Progress will appear in <#{ch_id}>.",
                            job.title
                        ),
                        Locale::ZhCn => format!(
                            "⏳ 任务「{}」刚刚已派给 {owner_label} 排查（冷却还剩 {rem}s），进展会直接出现在 <#{ch_id}>，无需重复点击。",
                            job.title
                        ),
                    },
                );
                return;
            }
            let prompt = super::super::jobs::build_job_troubleshoot_prompt_in(job, locale);
            let req = crate::desktop_pull::DesktopIpcRequest::Notify {
                bot: job.owner.clone(),
                from: Some("jobs-panel".to_owned()),
                text: prompt,
                silent: false,
            };
            match crate::desktop_pull::ipc_call_with_timeout(
                ctx.socket_path,
                &req,
                Duration::from_secs(2),
            ) {
                Ok(resp) if resp["ok"] == true => {
                    let suffix = if resp["mode"] == "desktop_pull" && resp["delivered_now"] == false
                    {
                        locale.pick(
                            " (desktop session busy or offline; safely queued)",
                            "（桌面会话当前忙碌或离线，已安全入队，恢复后自动投递）",
                        )
                    } else {
                        ""
                    };
                    let msg = match locale {
                        Locale::En => format!(
                            "✅ Dispatched **{}** (`{}`) to {owner_label}; updates will appear in <#{ch_id}>!{suffix}",
                            job.title, job.id
                        ),
                        Locale::ZhCn => format!(
                            "✅ 已派 {owner_label} 排查「{}」（`{}`），进展会直接出现在 <#{ch_id}>！{suffix}",
                            job.title, job.id
                        ),
                    };
                    let _ = ctx.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        &msg,
                    );
                    let _ = super::super::emit(json!({
                        "jobs_dispatch": job.id,
                        "owner": job.owner,
                        "channel": ch_id,
                        "ok": true,
                    }));
                }
                Ok(resp) => {
                    if let Ok(mut map) = cooldowns.lock() {
                        map.remove(&job.id);
                    }
                    let err = resp["error"].as_str().unwrap_or("notify_failed");
                    let _ = ctx.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        &format!(
                            "❌ 派发「{}」给 {owner_label} 失败（{err}），请稍后重试。",
                            job.title
                        ),
                    );
                }
                Err(reason) => {
                    if let Ok(mut map) = cooldowns.lock() {
                        map.remove(&job.id);
                    }
                    let _ = ctx.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        &format!(
                            "❌ 派发「{}」给 {owner_label} 失败（{reason}），请稍后重试。",
                            job.title
                        ),
                    );
                }
            }
        }
        ButtonAction::SttToggle { token, expand } => {
            let Some(entry) = ctx.echo_store.get_for_channel(&token, parsed.channel_id) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick(
                        "⏳ This transcript cache has expired; check the original voice message or history.",
                        "⏳ 该转写缓存已过期，请查看原语音或历史记录。",
                    ),
                );
                return;
            };
            if !expand {
                let (content, comps) =
                    super::super::media::format_echo_collapsed_message(&entry, &token);
                let _ = ctx.api.respond_interaction_update(
                    &parsed.interaction_id,
                    &parsed.token,
                    Some(&content),
                    &Value::Array(comps),
                );
            } else {
                let (expanded_content, expanded_comps) =
                    super::super::media::format_echo_expanded_message(&entry, &token);
                if entry.full_text.chars().count()
                    <= super::super::media::TRANSCRIPT_EXPAND_INLINE_MAX_CHARS
                    && expanded_content.encode_utf16().count() <= 1950
                {
                    let _ = ctx.api.respond_interaction_update(
                        &parsed.interaction_id,
                        &parsed.token,
                        Some(&expanded_content),
                        &Value::Array(expanded_comps),
                    );
                } else {
                    let chunks = super::super::media::split_transcript_chunks(
                        &entry.full_text,
                        super::super::media::TRANSCRIPT_PAGE_CHUNK_CHARS,
                    );
                    let total_chars = entry.full_text.chars().count();
                    let title = match entry.locale {
                        Locale::En => format!("🎙️ Full Voice Transcript ({total_chars} chars)"),
                        Locale::ZhCn => format!("🎙️ 完整语音转写（共 {total_chars} 字）"),
                    };
                    let footer = entry
                        .locale
                        .pick("0-Token · Only visible to you", "0-Token · 仅自己可见")
                        .to_owned();
                    let session = super::super::pagination::PagedCardSession::new(
                        "stt",
                        title,
                        0x3498DB,
                        None,
                        chunks,
                        1,
                        Some(footer),
                        Vec::new(),
                        entry.locale,
                    );
                    let tok = ctx.pagination.register(session);
                    if let Some(v2) = ctx.pagination.render_page("stt", &tok, 1) {
                        let _ = ctx.api.respond_interaction_ephemeral_v2(
                            &parsed.interaction_id,
                            &parsed.token,
                            &v2,
                        );
                    }
                }
            }
        }
        _ => {}
    }
}
