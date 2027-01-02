use super::super::quota::COLOR_AMBER;
use super::super::slash_model::apply_model_command;
use super::super::slash_model::build_model_autocomplete_choices_in;
use super::super::slash_model::respond_model_panel_with_swr_in;
use super::ParsedSlashInteraction;
use super::SlashInteractionKind;
use super::auth::SlashContext;
use super::auth::build_delegate_interaction_audit_event;
use super::auth::is_ops_slash_command;
use super::auth::is_slash_interaction_authorized_for_ctx;
use super::human_bot_title;
use super::routing::RouteOwner;
use super::routing::find_target_route_or_clone;
use super::routing::has_same_owner_nodes;
use super::routing::lane_in_flight;
use super::routing::locale_wire_str;
use super::routing::proxy_remote_slash_command;
use super::routing::resolve_channel_route_owner;
use super::routing::sync_clone_override;
use super::status_panel::build_status_v2_panel_in;
use super::status_panel::build_status_v2_panel_with_remote_in;
use super::status_panel::spawn_status_quota_refresh;
use super::status_panel::status_action_rows_in;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::daemon_config::RouteSurfaceSpec;
use crate::i18n::Locale;
use crate::live_trace::now_epoch_secs;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;

pub(crate) fn handle_slash_interaction(ctx: &SlashContext<'_>, parsed: ParsedSlashInteraction) {
    let locale = ctx
        .daemon
        .locale_setting
        .resolve_interaction(parsed.locale.as_deref(), parsed.guild_locale.as_deref());
    if !is_slash_interaction_authorized_for_ctx(ctx, &parsed) {
        match parsed.kind {
            SlashInteractionKind::Command => {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick(
                        "Only the owner can use this slash command.",
                        "仅限 Owner 使用此斜线命令。",
                    ),
                );
            }
            SlashInteractionKind::Autocomplete => {
                let _ = ctx.api.respond_interaction_autocomplete(
                    &parsed.interaction_id,
                    &parsed.token,
                    &[],
                );
            }
        }
        return;
    }
    if !parsed.is_owner
        && parsed.kind == SlashInteractionKind::Command
        && let Some(uid) = parsed.user_id
    {
        let access = if is_ops_slash_command(&parsed.command_name) {
            "ops"
        } else {
            "readonly"
        };
        let _ = super::super::emit(build_delegate_interaction_audit_event(
            "delegate_slash_authorized",
            &parsed.command_name,
            access,
            uid,
            ctx.daemon.config.owner,
            parsed.channel_id,
            ctx.daemon.delegate_label(uid),
        ));
    }

    if parsed.kind == SlashInteractionKind::Autocomplete {
        let choices = if parsed.command_name == "model" {
            let quota = ctx.quota_store.cached_latest().map(|(s, _)| s);
            let catalog = ctx.model_catalog.cached_agy();
            if let Some(local) = find_target_route_or_clone(
                ctx.daemon,
                ctx.live_routes,
                ctx.clones,
                parsed.channel_id,
            ) {
                build_model_autocomplete_choices_in(
                    &local,
                    &catalog,
                    &parsed.focused_value,
                    quota.as_ref(),
                    locale,
                )
            } else if let Some(RouteOwner::RemoteNode {
                node_id,
                online: true,
                ..
            }) = resolve_channel_route_owner(ctx, parsed.channel_id)
                && let Some(fed) = ctx.ipc_ctx.and_then(|c| c.federation.as_ref())
            {
                fed.call_remote_control(
                    &node_id,
                    super::super::federation::control::PATH_CONTROL_AUTOCOMPLETE,
                    &json!({
                        "command": "model",
                        "channel_id": parsed.channel_id,
                        "focused": parsed.focused_value,
                        "locale": locale_wire_str(locale),
                    }),
                    super::super::federation::control::REMOTE_AUTOCOMPLETE_TIMEOUT,
                )
                .ok()
                .and_then(|resp| resp["choices"].as_array().cloned())
                .unwrap_or_default()
            } else {
                Vec::new()
            }
        } else if parsed.command_name == "cmd" {
            if super::super::slash_exec::find_exact_target_for_channel(
                ctx.daemon,
                ctx.clones,
                parsed.channel_id,
            )
            .is_some()
            {
                super::super::slash_exec::build_cmd_autocomplete_choices(
                    ctx.daemon,
                    ctx.clones,
                    ctx.overrides,
                    parsed.channel_id,
                    &parsed.focused_value,
                    locale,
                )
            } else if let Some(RouteOwner::RemoteNode {
                node_id, online, ..
            }) = resolve_channel_route_owner(ctx, parsed.channel_id)
            {
                if online
                    && let Some(fed) = ctx.ipc_ctx.and_then(|c| c.federation.as_ref())
                    && let Ok(resp) = fed.call_remote_control(
                        &node_id,
                        super::super::federation::control::PATH_CONTROL_AUTOCOMPLETE,
                        &json!({
                            "command": "cmd",
                            "channel_id": parsed.channel_id,
                            "focused": parsed.focused_value,
                            "locale": locale_wire_str(locale),
                        }),
                        super::super::federation::control::REMOTE_AUTOCOMPLETE_TIMEOUT,
                    )
                    && let Some(choices) = resp["choices"].as_array()
                {
                    choices.clone()
                } else {
                    vec![json!({
                        "name": locale.pick("Remote node offline", "远端节点离线"),
                        "value": "__unsupported__"
                    })]
                }
            } else {
                super::super::slash_exec::build_cmd_autocomplete_choices(
                    ctx.daemon,
                    ctx.clones,
                    ctx.overrides,
                    parsed.channel_id,
                    &parsed.focused_value,
                    locale,
                )
            }
        } else {
            Vec::new()
        };
        let _ = ctx.api.respond_interaction_autocomplete(
            &parsed.interaction_id,
            &parsed.token,
            &choices,
        );
        return;
    }

    match parsed.command_name.as_str() {
        "status" => {
            let scope = parsed
                .string_options
                .get("scope")
                .map(String::as_str)
                .unwrap_or("current");
            if scope != "all"
                && let Some(RouteOwner::RemoteNode {
                    node_id, online, ..
                }) = resolve_channel_route_owner(ctx, parsed.channel_id)
            {
                proxy_remote_slash_command(
                    ctx,
                    &node_id,
                    online,
                    "status",
                    parsed.channel_id,
                    &parsed.interaction_id,
                    &parsed.application_id,
                    &parsed.token,
                    parsed.is_owner,
                    json!({ "scope": scope }),
                    locale,
                );
                return;
            }
            if scope == "all" && has_same_owner_nodes(ctx) {
                if !ctx
                    .api
                    .respond_interaction_deferred_ephemeral(&parsed.interaction_id, &parsed.token)
                {
                    return;
                }
                let api = Arc::clone(ctx.api);
                let daemon = Arc::clone(ctx.daemon);
                let live_routes = ctx.live_routes.to_vec();
                let clones_bg = ctx.clones.cloned();
                let telemetry = Arc::clone(ctx.telemetry);
                let desktop_hub = ctx.desktop_hub.cloned();
                let overrides = Arc::clone(ctx.overrides);
                let quota_store = Arc::clone(ctx.quota_store);
                let model_catalog = Arc::clone(ctx.model_catalog);
                let fed_opt = ctx.ipc_ctx.and_then(|c| c.federation.clone());
                let socket_path = ctx.socket_path.to_path_buf();
                let ch_id = parsed.channel_id;
                let is_owner = parsed.is_owner;
                let app_id = parsed.application_id;
                let tok = parsed.token;
                let _ = thread::Builder::new()
                    .name("status-all-fanout".to_owned())
                    .spawn(move || {
                        let remote_status = fed_opt
                            .as_ref()
                            .map(|f| {
                                f.fanout_same_owner_readonly(
                                    super::super::federation::control::PATH_CONTROL_STATUS_ALL,
                                    &json!({ "locale": locale_wire_str(locale) }),
                                    super::super::federation::control::REMOTE_FANOUT_TIMEOUT,
                                )
                            })
                            .unwrap_or_default();
                        let fed_summary = fed_opt.as_ref().map(|f| f.cached_status_summary());
                        let quota = quota_store
                            .cached_latest()
                            .map(|(q, _)| q)
                            .unwrap_or_else(|| quota_store.get_or_refresh());
                        let v2 = build_status_v2_panel_with_remote_in(
                            &daemon,
                            &live_routes,
                            clones_bg.as_ref(),
                            &telemetry,
                            desktop_hub.as_ref(),
                            &overrides,
                            &model_catalog,
                            &socket_path,
                            ch_id,
                            "all",
                            Some(&quota),
                            now_epoch_secs(),
                            locale,
                            is_owner,
                            &json!([]),
                            fed_summary.as_ref(),
                            &remote_status,
                        );
                        let _ = api.patch_interaction_original_v2(&app_id, &tok, &v2);
                    });
                return;
            }
            let status_rows = if parsed.is_owner {
                status_action_rows_in(
                    ctx.daemon,
                    ctx.live_routes,
                    ctx.clones,
                    parsed.channel_id,
                    scope,
                    locale,
                )
            } else {
                json!([])
            };
            let fed_summary = ctx
                .ipc_ctx
                .and_then(|c| c.federation.as_ref())
                .map(|f| f.cached_status_summary());
            match ctx.quota_store.cached_latest() {
                Some((snap, true)) => {
                    let v2 = build_status_v2_panel_in(
                        ctx.daemon,
                        ctx.live_routes,
                        ctx.clones,
                        ctx.telemetry,
                        ctx.desktop_hub,
                        ctx.overrides,
                        ctx.model_catalog,
                        ctx.socket_path,
                        parsed.channel_id,
                        scope,
                        Some(&snap),
                        now_epoch_secs(),
                        locale,
                        parsed.is_owner,
                        &status_rows,
                        fed_summary.as_ref(),
                    );
                    let _ = ctx.api.respond_interaction_ephemeral_v2(
                        &parsed.interaction_id,
                        &parsed.token,
                        &v2,
                    );
                }
                Some((stale, false)) => {
                    let v2 = build_status_v2_panel_in(
                        ctx.daemon,
                        ctx.live_routes,
                        ctx.clones,
                        ctx.telemetry,
                        ctx.desktop_hub,
                        ctx.overrides,
                        ctx.model_catalog,
                        ctx.socket_path,
                        parsed.channel_id,
                        scope,
                        Some(&stale),
                        now_epoch_secs(),
                        locale,
                        parsed.is_owner,
                        &status_rows,
                        fed_summary.as_ref(),
                    );
                    if !ctx.api.respond_interaction_ephemeral_v2(
                        &parsed.interaction_id,
                        &parsed.token,
                        &v2,
                    ) {
                        return;
                    }
                    spawn_status_quota_refresh(
                        ctx,
                        "status-quota-swr",
                        parsed.channel_id,
                        scope,
                        status_rows,
                        &parsed.application_id,
                        &parsed.token,
                        locale,
                        parsed.is_owner,
                    );
                }
                None => {
                    if !ctx.api.respond_interaction_deferred_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                    ) {
                        return;
                    }
                    spawn_status_quota_refresh(
                        ctx,
                        "status-quota-cold",
                        parsed.channel_id,
                        scope,
                        status_rows,
                        &parsed.application_id,
                        &parsed.token,
                        locale,
                        parsed.is_owner,
                    );
                }
            }
        }
        "model" => {
            if let Some(RouteOwner::RemoteNode {
                node_id, online, ..
            }) = resolve_channel_route_owner(ctx, parsed.channel_id)
            {
                proxy_remote_slash_command(
                    ctx,
                    &node_id,
                    online,
                    "model",
                    parsed.channel_id,
                    &parsed.interaction_id,
                    &parsed.application_id,
                    &parsed.token,
                    parsed.is_owner,
                    json!({
                        "model": parsed.string_options.get("model"),
                        "effort": parsed.string_options.get("effort"),
                        "fast": parsed.bool_options.get("fast"),
                    }),
                    locale,
                );
                return;
            }
            let Some(target) = find_target_route_or_clone(
                ctx.daemon,
                ctx.live_routes,
                ctx.clones,
                parsed.channel_id,
            ) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick(
                        "No active assistant is bound to this channel.",
                        "当前频道未绑定活跃负责人。",
                    ),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let model_arg = parsed.string_options.get("model").map(String::as_str);
            let effort_arg = parsed.string_options.get("effort").map(String::as_str);
            let fast_arg = parsed.bool_options.get("fast").copied();
            let notice =
                (model_arg.is_some() || effort_arg.is_some() || fast_arg.is_some()).then(|| {
                    let msg = apply_model_command(
                        ctx.daemon,
                        &target,
                        ctx.overrides,
                        &catalog,
                        in_flight,
                        model_arg,
                        effort_arg,
                        fast_arg,
                    );
                    sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
                    msg
                });
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                notice.as_deref(),
                false,
                locale,
            );
        }
        "quota" => {
            if has_same_owner_nodes(ctx) {
                if !ctx
                    .api
                    .respond_interaction_deferred_ephemeral(&parsed.interaction_id, &parsed.token)
                {
                    return;
                }
                let api = Arc::clone(ctx.api);
                let store = Arc::clone(ctx.quota_store);
                let fed_opt = ctx.ipc_ctx.and_then(|c| c.federation.clone());
                let app_id = parsed.application_id;
                let token = parsed.token;
                let _ = thread::Builder::new()
                    .name("quota-fanout".to_owned())
                    .spawn(move || {
                        let remote_quotas = fed_opt
                            .as_ref()
                            .map(|f| {
                                f.fanout_same_owner_readonly(
                                    super::super::federation::control::PATH_CONTROL_QUOTA,
                                    &json!({ "locale": locale_wire_str(locale) }),
                                    super::super::federation::control::REMOTE_FANOUT_TIMEOUT,
                                )
                            })
                            .unwrap_or_default();
                        let snap = store
                            .cached_if_fresh()
                            .unwrap_or_else(|| store.get_or_refresh());
                        let v2 = super::super::quota::build_quota_v2_panel_with_remote_at_in(
                            &snap,
                            &remote_quotas,
                            now_epoch_secs(),
                            locale,
                        );
                        let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                    });
                return;
            }
            if let Some(cached) = ctx.quota_store.cached_if_fresh() {
                let v2 = super::super::quota::build_quota_v2_panel_in(&cached, locale);
                let _ = ctx.api.respond_interaction_ephemeral_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    &v2,
                );
                return;
            }
            if !ctx
                .api
                .respond_interaction_deferred_ephemeral(&parsed.interaction_id, &parsed.token)
            {
                return;
            }
            let api = Arc::clone(ctx.api);
            let store = Arc::clone(ctx.quota_store);
            let app_id = parsed.application_id;
            let token = parsed.token;
            let _ = thread::Builder::new()
                .name("quota-refresh".to_owned())
                .spawn(move || {
                    let snap = store.get_or_refresh();
                    let v2 = super::super::quota::build_quota_v2_panel_in(&snap, locale);
                    let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                });
        }
        "stop" => {
            if let Some(RouteOwner::RemoteNode {
                node_id, online, ..
            }) = resolve_channel_route_owner(ctx, parsed.channel_id)
            {
                proxy_remote_slash_command(
                    ctx,
                    &node_id,
                    online,
                    "stop",
                    parsed.channel_id,
                    &parsed.interaction_id,
                    &parsed.application_id,
                    &parsed.token,
                    parsed.is_owner,
                    json!({}),
                    locale,
                );
                return;
            }
            let Some(target) = find_target_route_or_clone(
                ctx.daemon,
                ctx.live_routes,
                ctx.clones,
                parsed.channel_id,
            ) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick(
                        "No active assistant is bound to this channel.",
                        "当前频道未绑定活跃负责人。",
                    ),
                );
                return;
            };
            let reply = if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
                let busy = ctx
                    .desktop_hub
                    .and_then(|h| h.in_flight(&target.bot.actor_key))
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
            } else if matches!(target.spec.surface, RouteSurfaceSpec::PrivateCollab { .. }) {
                if let Some(ledger_m) = ctx.collab_ledger
                    && let Ok(mut ledger) = ledger_m.lock()
                    && let Ok(msg_id) = parsed.interaction_id.parse::<u64>()
                {
                    let _ = ledger.trigger_owner_brake(parsed.channel_id, msg_id, "/stop");
                }
                for r in &ctx.daemon.routes {
                    if r.spec.mode.is_live()
                        && r.spec.channel.get() == parsed.channel_id
                        && let Some(flag) = ctx.cancellers.get(&r.spec.lane_key)
                    {
                        flag.store(true, Ordering::Release);
                    }
                }
                locale
                    .pick(
                        "⏹ Collaboration brake engaged; stop signal sent.",
                        "⏹ 已触发协作频道急刹并请求中断在途任务。",
                    )
                    .to_owned()
            } else {
                if let Some(flag) = ctx.cancellers.get(&target.spec.lane_key) {
                    flag.store(true, Ordering::Release);
                } else if let Some(reg) = ctx.clones {
                    reg.cancel(&target.spec.lane_key);
                }
                let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
                let title = human_bot_title(&target.bot);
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
            };
            let stop_v2 = crate::components_v2::status_notice_card(
                COLOR_AMBER,
                locale.pick("⏹ Control", "⏹ 任务控制"),
                &reply,
                locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
            );
            let _ = ctx.api.respond_interaction_ephemeral_v2(
                &parsed.interaction_id,
                &parsed.token,
                &stop_v2,
            );
        }
        "jobs" => {
            if has_same_owner_nodes(ctx) {
                if !ctx
                    .api
                    .respond_interaction_deferred_ephemeral(&parsed.interaction_id, &parsed.token)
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
                    .name("jobs-fanout".to_owned())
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
                            "all",
                            super::super::jobs::JobsView::Overview,
                            "all",
                            "all",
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
            let v2 = super::super::jobs::build_jobs_v2_panel_with_wakes_in(
                &snap,
                super::super::jobs::JobsView::Overview,
                "all",
                Some(ctx.daemon),
                locale,
                Some(ctx.pagination),
                &pending_wakes,
            );
            let _ = ctx.api.respond_interaction_ephemeral_v2(
                &parsed.interaction_id,
                &parsed.token,
                &v2,
            );
        }
        "compact" => {
            super::super::slash_exec::handle_compact_slash(ctx, parsed, locale);
        }
        "cmd" => {
            super::super::slash_exec::handle_cmd_slash(ctx, parsed, locale);
        }
        _ => {
            let _ = ctx.api.respond_interaction_ephemeral(
                &parsed.interaction_id,
                &parsed.token,
                locale.pick("Unknown command.", "未识别的命令。"),
            );
        }
    }
}
