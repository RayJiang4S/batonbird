use super::super::model_catalog::ModelCatalogStore;
use super::super::overrides::RuntimeOverridesStore;
use super::super::overrides::has_active_override;
use super::super::quota::COLOR_AMBER;
use super::super::quota::COLOR_GREEN;
use super::super::quota::COLOR_RED;
use super::super::quota::LOW_QUOTA_PCT;
use super::super::quota::QuotaPool;
use super::super::quota::QuotaSnapshot;
use super::super::quota::WARN_QUOTA_PCT;
use super::super::quota::alternate_healthy_pool_hint_in;
use super::super::quota::format_pool_badge;
use super::super::quota::format_pool_detail_value_in;
use super::super::quota::is_pool_low;
use super::super::quota::pool_min_pct;
use super::super::slash_model::effective_lane_model_and_pool;
use super::super::telemetry::DaemonTelemetry;
use super::auth::SlashContext;
use super::human_bot_title;
use super::routing::find_target_route;
use super::routing::find_target_route_or_clone;
use super::routing::lane_in_flight;
use super::routing::refresh_hot_desktop_route;
use crate::collab::is_restricted_shared_domain;
use crate::daemon_config::CompiledRoute;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::daemon_config::RouteSurfaceSpec;
use crate::daemon_config::ValidatedDaemon;
use crate::desktop_pull::DesktopHub;
use crate::i18n::Locale;
use crate::live_trace::now_epoch_secs;
use serde_json::Value;
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::thread;

pub(crate) fn status_action_rows_in(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    channel_id: u64,
    scope: &str,
    locale: Locale,
) -> Value {
    if scope != "current" {
        return json!([]);
    }
    if clones.is_some_and(|reg| reg.find_by_thread_id(channel_id).is_some()) {
        return json!([]);
    }
    let Some(route) = find_target_route(daemon, live_routes, channel_id) else {
        return json!([]);
    };
    if !matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
        || is_restricted_shared_domain(&route.spec.trust_domain)
    {
        return json!([]);
    }
    json!([{
        "type": 1,
        "components": [{
            "type": 2,
            "style": 2,
            "label": crate::i18n::spawn_clone_button_label(locale),
            "custom_id": format!("bb:clone_modal:{}", route.bot.actor_key)
        }]
    }])
}

#[cfg(test)]
pub(crate) fn build_status_embed_at(
    ctx: &SlashContext<'_>,
    channel_id: u64,
    scope: &str,
    now_epoch: i64,
) -> Value {
    let quota = ctx.quota_store.cached_latest().map(|(s, _)| s);
    build_status_embed_with_quota(
        ctx.daemon,
        ctx.live_routes,
        ctx.clones,
        ctx.telemetry,
        ctx.desktop_hub,
        ctx.overrides,
        ctx.model_catalog,
        ctx.socket_path,
        channel_id,
        scope,
        quota.as_ref(),
        now_epoch,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_status_embed_with_quota(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    telemetry: &DaemonTelemetry,
    desktop_hub: Option<&Arc<DesktopHub>>,
    overrides: &RuntimeOverridesStore,
    model_catalog: &ModelCatalogStore,
    socket_path: &Path,
    channel_id: u64,
    scope: &str,
    quota: Option<&QuotaSnapshot>,
    now_epoch: i64,
) -> Value {
    build_status_embed_with_quota_in(
        daemon,
        live_routes,
        clones,
        telemetry,
        desktop_hub,
        overrides,
        model_catalog,
        socket_path,
        channel_id,
        scope,
        quota,
        now_epoch,
        Locale::ZhCn,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_status_embed_with_quota_in(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    telemetry: &DaemonTelemetry,
    desktop_hub: Option<&Arc<DesktopHub>>,
    overrides: &RuntimeOverridesStore,
    model_catalog: &ModelCatalogStore,
    socket_path: &Path,
    channel_id: u64,
    scope: &str,
    quota: Option<&QuotaSnapshot>,
    now_epoch: i64,
    locale: Locale,
) -> Value {
    let snap = telemetry.snapshot(daemon, desktop_hub.map(Arc::as_ref), socket_path);
    let catalog = model_catalog.cached_agy();

    if scope == "all" {
        let uptime = snap["uptime_secs"].as_u64().unwrap_or(0);
        let healthy = snap["healthy"] == true;
        let idle = snap["idle"] == true;
        let mut seen_bots = std::collections::BTreeSet::new();
        let mut bot_lines = Vec::new();
        for route in &daemon.routes {
            if !seen_bots.insert(route.bot.actor_key.clone()) {
                continue;
            }
            let bot_online = snap["bots"]
                .as_array()
                .and_then(|arr| {
                    arr.iter()
                        .find(|b| b["actor_key"].as_str() == Some(&route.bot.actor_key))
                })
                .is_some_and(|b| b["online"] == true);
            let lane_busy = snap["lanes"]
                .as_array()
                .and_then(|arr| {
                    arr.iter().find(|l| {
                        l["bot"].as_str() == Some(&route.bot.actor_key)
                            && (l["in_flight"] == true || l["queued"].as_u64().unwrap_or(0) > 0)
                    })
                })
                .is_some();
            let dot = if !bot_online {
                "🔴"
            } else if lane_busy {
                "🟡"
            } else {
                "🟢"
            };
            let state_text = if !bot_online {
                locale.pick("Offline", "离线")
            } else if lane_busy {
                locale.pick("Running", "执行中")
            } else {
                locale.pick("Idle", "空闲")
            };
            let ov = overrides.get(&route.spec.lane_key);
            let hot_route = refresh_hot_desktop_route(daemon, route);
            let (_, model_label, _, _, _) =
                effective_lane_model_and_pool(&hot_route, ov.as_ref(), &catalog, locale);
            bot_lines.push(format!(
                "{dot} **{}** · {state_text} · `{model_label}`",
                human_bot_title(&route.bot)
            ));
        }
        let color = if !healthy {
            COLOR_RED
        } else if !idle {
            COLOR_AMBER
        } else {
            COLOR_GREEN
        };
        let mut desc = match locale {
            Locale::En => format!(
                "Status: {} · Uptime {}\n\n{}",
                if healthy {
                    "All healthy"
                } else {
                    "Offline member detected"
                },
                locale.format_uptime(uptime),
                bot_lines.join("\n")
            ),
            Locale::ZhCn => format!(
                "运行状态：{} · 已持续运行 {}\n\n{}",
                if healthy {
                    "全部正常"
                } else {
                    "存在离线成员"
                },
                locale.format_uptime(uptime),
                bot_lines.join("\n")
            ),
        };
        if let Some(q) = quota {
            let badges: Vec<String> = [
                QuotaPool::Gemini,
                QuotaPool::Claude,
                QuotaPool::Codex,
                QuotaPool::Grok,
            ]
            .into_iter()
            .filter_map(|p| {
                let b = format_pool_badge(q, p)?;
                let w = if is_pool_low(q, p) { " ⚠️" } else { "" };
                Some(format!("{b}{w}"))
            })
            .collect();
            if !badges.is_empty() {
                desc.push_str(&match locale {
                    Locale::En => format!("\n\nQuota: {}", badges.join(" ")),
                    Locale::ZhCn => format!("\n\n额度速览：{}", badges.join(" ")),
                });
            }
        }
        return json!({
            "title": locale.pick("📡 All Assistants Overview", "📡 全机运行总览"),
            "color": color,
            "description": crate::live_trace::shorten_long_paths_in_text(&desc),
            "footer": {"text": locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见")}
        });
    }

    let Some(target_owned) = find_target_route_or_clone(daemon, live_routes, clones, channel_id)
    else {
        return json!({
            "title": locale.pick("⚪ No Assistant Bound", "⚪ 未找到绑定负责人"),
            "color": COLOR_AMBER,
            "description": locale.pick(
                "No active assistant is bound to this channel.",
                "当前频道暂未绑定活跃负责人。"
            ),
            "footer": {"text": locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见")}
        });
    };
    let target = &refresh_hot_desktop_route(daemon, &target_owned);
    let ov = super::super::overrides::effective_override_for_target(
        overrides,
        clones,
        &target.spec.lane_key,
    );
    let lane_tel = snap["lanes"]
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .find(|l| l["lane_key"].as_str() == Some(&target.spec.lane_key))
        })
        .cloned()
        .unwrap_or(Value::Null);
    let bot_online = snap["bots"]
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .find(|b| b["actor_key"].as_str() == Some(&target.bot.actor_key))
        })
        .is_some_and(|b| b["online"] == true);
    let queued = lane_tel["queued"].as_u64().unwrap_or(0);
    let desktop_main_running = matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
        && desktop_hub.is_some_and(|h| {
            h.bot_statuses().into_iter().any(|s| {
                s["bot"].as_str() == Some(target.bot.actor_key.as_str())
                    && s["sidecar_running"] == true
            })
        });
    let in_flight = lane_tel["in_flight"] == true
        || lane_in_flight(telemetry, clones, &target.spec.lane_key)
        || desktop_main_running;
    let (rt_desc, model_label, conv_short, pool, fast_opt) =
        effective_lane_model_and_pool(target, ov.as_ref(), &catalog, locale);

    let desktop_proxy_actor = clones
        .and_then(|reg| reg.get(&target.spec.lane_key))
        .and_then(|rec| rec.desktop_actor);
    let status_val = if let Some(ref actor) = desktop_proxy_actor {
        let st = desktop_hub.and_then(|h| {
            h.bot_statuses()
                .into_iter()
                .find(|s| s["bot"].as_str() == Some(actor.as_str()))
        });
        let consumer_online = st
            .as_ref()
            .is_some_and(|s| s["waiter_online"].as_bool() == Some(true));
        let busy = st.as_ref().is_some_and(|s| {
            !s["in_flight"].is_null() || s["sidecar_running"] == true || s["active_trace"] == true
        });
        if !consumer_online {
            match locale {
                Locale::En => format!("🔴 Desktop proxy offline (`batonbird wait {actor}`)"),
                Locale::ZhCn => format!("🔴 桌面代理离线（`batonbird wait {actor}`）"),
            }
        } else if busy {
            match locale {
                Locale::En => format!("🟡 Desktop proxy online · Running (`{actor}`)"),
                Locale::ZhCn => format!("🟡 桌面代理在线 · 执行中（`{actor}`）"),
            }
        } else {
            match locale {
                Locale::En => format!("🟢 Desktop proxy online · Idle (`{actor}`)"),
                Locale::ZhCn => format!("🟢 桌面代理在线 · 空闲（`{actor}`）"),
            }
        }
    } else if !bot_online {
        match locale {
            Locale::En => format!("🔴 Offline ({rt_desc})"),
            Locale::ZhCn => format!("🔴 离线（{rt_desc}）"),
        }
    } else if in_flight {
        match locale {
            Locale::En => format!("🟡 Online · Running ({rt_desc})"),
            Locale::ZhCn => format!("🟡 在线 · 执行中（{rt_desc}）"),
        }
    } else if queued > 0 {
        match locale {
            Locale::En => format!("🟡 Online · {queued} queued ({rt_desc})"),
            Locale::ZhCn => format!("🟡 在线 · 排队 {queued} 条（{rt_desc}）"),
        }
    } else {
        match locale {
            Locale::En => format!("🟢 Online · Idle ({rt_desc})"),
            Locale::ZhCn => format!("🟢 在线 · 空闲（{rt_desc}）"),
        }
    };
    let mut model_val = if has_active_override(target, ov.as_ref()) {
        format!("`{model_label}` · {}", locale.pick("overridden", "已切换"))
    } else {
        format!("`{model_label}`")
    };
    if let Some(fast) = fast_opt {
        model_val.push_str(&format!(
            "\n⚡ Fast: {}",
            if fast {
                locale.pick("On", "开启")
            } else {
                locale.pick("Off", "关闭")
            }
        ));
    }
    let pool_val = match quota {
        Some(q) => {
            let mut txt = format_pool_detail_value_in(q, pool, now_epoch, locale);
            if let Some(hint) = alternate_healthy_pool_hint_in(q, pool, locale) {
                txt.push_str(&format!("\n⚠️ {hint}"));
            }
            txt
        }
        None => locale
            .pick("⚪ Fetching live quota…", "⚪ 正在获取实时额度…")
            .to_owned(),
    };
    let p_min = quota.and_then(|q| pool_min_pct(q, pool));
    let color = if !bot_online || p_min.is_some_and(|m| m < LOW_QUOTA_PCT) {
        COLOR_RED
    } else if in_flight || queued > 0 || p_min.is_some_and(|m| m < WARN_QUOTA_PCT) {
        COLOR_AMBER
    } else {
        COLOR_GREEN
    };
    let footer_text = match (conv_short, locale) {
        (Some(cid), Locale::En) => format!("Session {cid} · 0-Token · Only visible to you"),
        (None, Locale::En) => "0-Token · Only visible to you".to_owned(),
        (Some(cid), Locale::ZhCn) => format!("会话 {cid} · 0-Token · 仅自己可见"),
        (None, Locale::ZhCn) => "0-Token · 仅自己可见".to_owned(),
    };
    let clone_rec = clones.and_then(|reg| reg.get(&target.spec.lane_key));
    let ctx_usage = super::super::context_tokens::resolve_target_context_tokens(
        target,
        ov.as_ref(),
        clone_rec.as_ref(),
    );
    let status_val = crate::live_trace::shorten_long_paths_in_text(&status_val);
    let pool_val = crate::live_trace::shorten_long_paths_in_text(&pool_val);
    let mut fields = vec![
        json!({"name": locale.pick("Status", "运行状态"), "value": status_val, "inline": true}),
        json!({"name": locale.pick("Model", "当前模型"), "value": model_val, "inline": true}),
    ];
    if let Some(usage) = ctx_usage {
        let mut val = format!("`{}`", usage.format_compact());
        if usage.post_checkpoint {
            val.push_str(locale.pick(" · compacted", " · 已压缩"));
        }
        fields.push(json!({
            "name": locale.pick("Context", "上下文水位"),
            "value": val,
            "inline": true
        }));
    }
    fields.push(json!({
        "name": locale.pick("Quota Pool", "所属额度池"),
        "value": pool_val,
        "inline": false
    }));
    json!({
        "title": match locale {
            Locale::En => format!("{} · Status", human_bot_title(&target.bot)),
            Locale::ZhCn => format!("{} · 运行状态", human_bot_title(&target.bot)),
        },
        "color": color,
        "fields": fields,
        "footer": {"text": footer_text}
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_status_v2_panel_in(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    telemetry: &DaemonTelemetry,
    desktop_hub: Option<&Arc<DesktopHub>>,
    overrides: &RuntimeOverridesStore,
    model_catalog: &ModelCatalogStore,
    socket_path: &Path,
    channel_id: u64,
    scope: &str,
    quota: Option<&QuotaSnapshot>,
    now_epoch: i64,
    locale: Locale,
    is_owner: bool,
    status_rows: &Value,
    federation_summary: Option<&Value>,
) -> Value {
    build_status_v2_panel_with_remote_in(
        daemon,
        live_routes,
        clones,
        telemetry,
        desktop_hub,
        overrides,
        model_catalog,
        socket_path,
        channel_id,
        scope,
        quota,
        now_epoch,
        locale,
        is_owner,
        status_rows,
        federation_summary,
        &[],
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_status_v2_panel_with_remote_in(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::super::clone::CloneRegistry>>,
    telemetry: &DaemonTelemetry,
    desktop_hub: Option<&Arc<DesktopHub>>,
    overrides: &RuntimeOverridesStore,
    model_catalog: &ModelCatalogStore,
    socket_path: &Path,
    channel_id: u64,
    scope: &str,
    quota: Option<&QuotaSnapshot>,
    now_epoch: i64,
    locale: Locale,
    is_owner: bool,
    status_rows: &Value,
    federation_summary: Option<&Value>,
    remote_same_owner_status: &[(String, std::result::Result<Value, String>)],
) -> Value {
    let embed = build_status_embed_with_quota_in(
        daemon,
        live_routes,
        clones,
        telemetry,
        desktop_hub,
        overrides,
        model_catalog,
        socket_path,
        channel_id,
        scope,
        quota,
        now_epoch,
        locale,
    );
    let color = embed["color"].as_u64().unwrap_or(COLOR_GREEN as u64) as u32;
    let title = embed["title"].as_str().unwrap_or("");
    let footer = embed.pointer("/footer/text").and_then(Value::as_str);
    let rows = status_rows.as_array().map(Vec::as_slice).unwrap_or(&[]);

    if scope == "all" {
        let snap = telemetry.snapshot(daemon, desktop_hub.map(Arc::as_ref), socket_path);
        let catalog = model_catalog.cached_agy();
        let uptime = snap["uptime_secs"].as_u64().unwrap_or(0);
        let healthy = snap["healthy"] == true;
        let mut head_lines = vec![match locale {
            Locale::En => format!(
                "{} · Uptime {}",
                if healthy {
                    "🟢 All local healthy"
                } else {
                    "🔴 Offline member detected"
                },
                locale.format_uptime(uptime)
            ),
            Locale::ZhCn => format!(
                "{} · 已持续运行 {}",
                if healthy {
                    "🟢 本机全部正常"
                } else {
                    "🔴 存在离线成员"
                },
                locale.format_uptime(uptime)
            ),
        }];
        if let Some(q) = quota {
            let badges: Vec<String> = [
                QuotaPool::Gemini,
                QuotaPool::Claude,
                QuotaPool::Codex,
                QuotaPool::Grok,
            ]
            .into_iter()
            .filter_map(|p| {
                let b = format_pool_badge(q, p)?;
                let w = if is_pool_low(q, p) { " ⚠️" } else { "" };
                Some(format!("{b}{w}"))
            })
            .collect();
            if !badges.is_empty() {
                head_lines.push(badges.join(" "));
            }
        }

        let mut seen_bots = std::collections::BTreeSet::new();
        let mut bot_lines = Vec::new();
        let mut local_online = 0usize;
        let mut local_total = 0usize;
        for route in &daemon.routes {
            if !seen_bots.insert(route.bot.actor_key.clone()) {
                continue;
            }
            local_total += 1;
            let bot_online = snap["bots"]
                .as_array()
                .and_then(|arr| {
                    arr.iter()
                        .find(|b| b["actor_key"].as_str() == Some(&route.bot.actor_key))
                })
                .is_some_and(|b| b["online"] == true);
            if bot_online {
                local_online += 1;
            }
            let lane_busy = snap["lanes"]
                .as_array()
                .and_then(|arr| {
                    arr.iter().find(|l| {
                        l["bot"].as_str() == Some(&route.bot.actor_key)
                            && (l["in_flight"] == true || l["queued"].as_u64().unwrap_or(0) > 0)
                    })
                })
                .is_some();
            let dot = if !bot_online {
                "🔴"
            } else if lane_busy {
                "🟡"
            } else {
                "🟢"
            };
            let state_text = if !bot_online {
                locale.pick("Offline", "离线")
            } else if lane_busy {
                locale.pick("Running", "执行中")
            } else {
                locale.pick("Idle", "空闲")
            };
            let ov = overrides.get(&route.spec.lane_key);
            let hot_route = refresh_hot_desktop_route(daemon, route);
            let (_, model_label, _, _, _) =
                effective_lane_model_and_pool(&hot_route, ov.as_ref(), &catalog, locale);
            bot_lines.push(format!(
                "{dot} **{}** · {state_text} · `{model_label}`",
                human_bot_title(&route.bot)
            ));
        }

        let mut coll_items = vec![crate::components_v2::CollapsibleItem {
            label: match locale {
                Locale::En => format!("🖥️ Local Assistants · {local_online}/{local_total} online"),
                Locale::ZhCn => format!("🖥️ 本机主力 · {local_online}/{local_total} 在线"),
            },
            description: None,
            expanded: local_online < local_total,
            components: vec![crate::components_v2::text_display(
                crate::live_trace::shorten_long_paths_in_text(&bot_lines.join("\n")),
            )],
        }];

        if let Some(reg) = clones {
            let active = reg.list(None, false);
            if !active.is_empty() {
                let total_clones = active.len();
                let mut c_lines: Vec<String> = active
                    .iter()
                    .take(12)
                    .map(|c| {
                        let mode = if c.desktop_actor.is_some() {
                            "desktop"
                        } else {
                            c.engine.as_str()
                        };
                        format!(
                            "• **{}** <#{}> · `{}` · `{mode}`",
                            c.name, c.thread_id, c.owner_bot
                        )
                    })
                    .collect();
                if total_clones > 12 {
                    c_lines.push(match locale {
                        Locale::En => format!("-# …and {} more", total_clones - 12),
                        Locale::ZhCn => format!("-# …另有 {} 个活跃分身", total_clones - 12),
                    });
                }
                coll_items.push(crate::components_v2::CollapsibleItem {
                    label: match locale {
                        Locale::En => format!("🧬 Active Clones · {total_clones}"),
                        Locale::ZhCn => format!("🧬 活跃分身 · {total_clones} 个"),
                    },
                    description: None,
                    expanded: false,
                    components: vec![crate::components_v2::text_display(c_lines.join("\n"))],
                });
            }
        }

        for (node_id, res) in remote_same_owner_status {
            match res {
                Ok(body) => {
                    let online = body["bots_online"].as_u64().unwrap_or(0);
                    let total = body["bots_total"].as_u64().unwrap_or(0);
                    let up = body["uptime_secs"].as_u64().unwrap_or(0);
                    let mut lines = vec![match locale {
                        Locale::En => format!("Uptime {}", locale.format_uptime(up)),
                        Locale::ZhCn => format!("已持续运行 {}", locale.format_uptime(up)),
                    }];
                    if let Some(arr) = body["assistants"].as_array() {
                        for a in arr.iter().take(10) {
                            let name = a["display_name"].as_str().unwrap_or("-");
                            let model = a["model_label"].as_str().unwrap_or("-");
                            let busy = a["in_flight"] == true;
                            let dot = if busy { "🟡" } else { "🟢" };
                            let st = if busy {
                                locale.pick("Running", "执行中")
                            } else {
                                locale.pick("Idle", "空闲")
                            };
                            lines.push(format!("{dot} **{name}** · {st} · `{model}`"));
                        }
                    }
                    if let Some(arr) = body["active_clones"].as_array()
                        && !arr.is_empty()
                    {
                        lines.push(match locale {
                            Locale::En => format!("🧬 {} active clone(s)", arr.len()),
                            Locale::ZhCn => format!("🧬 活跃分身 {} 个", arr.len()),
                        });
                    }
                    coll_items.push(crate::components_v2::CollapsibleItem {
                        label: match locale {
                            Locale::En => format!("🖥️ Node `{node_id}` · {online}/{total} online"),
                            Locale::ZhCn => format!("🖥️ 节点 `{node_id}` · {online}/{total} 在线"),
                        },
                        description: None,
                        expanded: online < total,
                        components: vec![crate::components_v2::text_display(lines.join("\n"))],
                    });
                }
                Err(err) => {
                    coll_items.push(crate::components_v2::CollapsibleItem {
                        label: match locale {
                            Locale::En => format!("🔴 Node `{node_id}` · offline/timeout"),
                            Locale::ZhCn => format!("🔴 节点 `{node_id}` · 离线/超时"),
                        },
                        description: None,
                        expanded: true,
                        components: vec![crate::components_v2::text_display(format!("`{err}`"))],
                    });
                }
            }
        }

        if let Some(fed) = federation_summary
            && fed["enabled"] == true
        {
            let nodes: Vec<Value> = fed["nodes"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter(|n| {
                            remote_same_owner_status.is_empty()
                                || n["trust_tier"].as_str() != Some("same_owner")
                        })
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            let show_fed_drawer = !nodes.is_empty()
                || remote_same_owner_status.is_empty()
                || fed["listener_bound"] == false;
            if show_fed_drawer {
                let probed_epoch = fed["probed_epoch"].as_i64().unwrap_or(0);
                let configured = if remote_same_owner_status.is_empty() {
                    fed["configured_nodes"]
                        .as_u64()
                        .unwrap_or(nodes.len() as u64) as usize
                } else {
                    nodes.len()
                };
                let bound = fed["listener_bound"].as_bool().unwrap_or(false);
                let healthy_nodes = nodes
                    .iter()
                    .filter(|n| n["reachable"] == true && n["healthy"] == true)
                    .count();
                let mut fed_lines = vec![match (locale, bound) {
                    (Locale::En, true) => "Listener: 🟢 bound".to_owned(),
                    (Locale::En, false) => "Listener: 🔴 unbound (retrying)".to_owned(),
                    (Locale::ZhCn, true) => "本机监听：🟢 已绑定".to_owned(),
                    (Locale::ZhCn, false) => "本机监听：🔴 未绑定（退避重连中）".to_owned(),
                }];
                if nodes.is_empty() && probed_epoch == 0 {
                    fed_lines.push(
                        locale
                            .pick("⏳ Pending first health probe.", "⏳ 待首次健康巡检。")
                            .to_owned(),
                    );
                } else {
                    for n in &nodes {
                        let nid = n["node_id"].as_str().unwrap_or("-");
                        let ok = n["reachable"] == true && n["healthy"] == true;
                        let ver = n["version"].as_str().unwrap_or("-");
                        let dot = if ok { "🟢" } else { "🔴" };
                        if ok {
                            fed_lines.push(format!("{dot} `{nid}` · `v{ver}`"));
                        } else {
                            let err = n["error"].as_str().unwrap_or("unreachable");
                            fed_lines.push(format!("{dot} `{nid}` · `{err}`"));
                        }
                    }
                }
                let any_degraded = !bound || (probed_epoch > 0 && healthy_nodes < configured);
                coll_items.push(crate::components_v2::CollapsibleItem {
                    label: match (locale, probed_epoch > 0) {
                        (Locale::En, true) => {
                            format!("🌐 Federation · {healthy_nodes}/{configured} healthy")
                        }
                        (Locale::En, false) => {
                            format!("🌐 Federation · {configured} node(s) · pending probe")
                        }
                        (Locale::ZhCn, true) => {
                            format!("🌐 跨机联邦 · {healthy_nodes}/{configured} 正常")
                        }
                        (Locale::ZhCn, false) => {
                            format!("🌐 跨机联邦 · {configured} 节点 · 待巡检")
                        }
                    },
                    description: None,
                    expanded: any_degraded,
                    components: vec![crate::components_v2::text_display(fed_lines.join("\n"))],
                });
            }
        }

        let extra = crate::components_v2::collapsible(coll_items)
            .into_iter()
            .collect();
        return crate::components_v2::card_container_v2(
            color,
            None,
            title,
            &head_lines.join("\n\n"),
            None,
            extra,
            footer,
            rows,
        );
    }

    // Single-lane `/status`: attach Overflow Menu + collapsible active clone list.
    let mut body_parts = Vec::new();
    if let Some(desc) = embed["description"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        body_parts.push(desc.to_owned());
    }
    if let Some(fields) = embed["fields"].as_array() {
        for field in fields {
            let name = field["name"].as_str().unwrap_or("").trim();
            let val = field["value"].as_str().unwrap_or("").trim();
            if !name.is_empty() || !val.is_empty() {
                body_parts.push(if name.is_empty() {
                    val.to_owned()
                } else {
                    format!("**{name}**\n{val}")
                });
            }
        }
    }

    let mut header_accessory = None;
    let mut extra_blocks = Vec::new();
    if let Some(target) = find_target_route_or_clone(daemon, live_routes, clones, channel_id) {
        let is_restricted = is_restricted_shared_domain(&target.spec.trust_domain)
            || matches!(target.spec.surface, RouteSurfaceSpec::SharedLocked { .. });
        let is_desktop = matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. });
        let clone_rec = clones.and_then(|reg| reg.get(&target.spec.lane_key));

        if is_owner && !is_restricted {
            let mut ops_items = Vec::new();
            if !is_desktop {
                ops_items.push(crate::components_v2::MenuActionItem {
                    style: crate::components_v2::OVERFLOW_STYLE_DEFAULT,
                    label: locale
                        .pick("🧹 Compact context (/compact)", "🧹 压缩上下文 (/compact)")
                        .to_owned(),
                    description: Some(
                        locale
                            .pick(
                                "Summarize long history to free context",
                                "压缩长对话释放上下文",
                            )
                            .to_owned(),
                    ),
                    custom_id: Some(format!("bb:lane_compact:{}", target.spec.lane_key)),
                    url: None,
                    disabled: false,
                });
                ops_items.push(crate::components_v2::MenuActionItem {
                    style: crate::components_v2::OVERFLOW_STYLE_DANGER,
                    label: locale
                        .pick("🔄 Rotate session", "🔄 无损轮转会话")
                        .to_owned(),
                    description: Some(
                        locale
                            .pick(
                                "Start a fresh session (keeps old file)",
                                "换新会话（保留旧历史）",
                            )
                            .to_owned(),
                    ),
                    custom_id: Some(format!("bb:lane_rotate:{}", target.spec.lane_key)),
                    url: None,
                    disabled: false,
                });
            }
            if let Some(ref c) = clone_rec
                && c.status == super::super::clone::CloneStatus::Active
            {
                ops_items.push(crate::components_v2::MenuActionItem {
                    style: crate::components_v2::OVERFLOW_STYLE_DANGER,
                    label: locale.pick("📦 Archive clone", "📦 归档分身").to_owned(),
                    description: Some(
                        locale
                            .pick(
                                "Soft-archive & lock this thread",
                                "软归档并锁定话题（可复活）",
                            )
                            .to_owned(),
                    ),
                    custom_id: Some(format!("bb:clone_arch:{}", c.clone_id)),
                    url: None,
                    disabled: false,
                });
            }
            if !ops_items.is_empty() {
                header_accessory = crate::components_v2::overflow_menu(vec![
                    crate::components_v2::MenuActionGroup {
                        label: Some(locale.pick("Maintenance", "运维操作").to_owned()),
                        items: ops_items,
                    },
                ]);
            }
        }

        if clone_rec.is_none()
            && matches!(target.spec.surface, RouteSurfaceSpec::PrivateSolo)
            && !is_restricted
            && let Some(reg) = clones
        {
            let owned = reg.list(Some(&target.bot.actor_key), false);
            if !owned.is_empty() {
                let n = owned.len();
                let mut lines: Vec<String> = owned
                    .iter()
                    .take(12)
                    .map(|c| {
                        let mode = if c.desktop_actor.is_some() {
                            "desktop"
                        } else {
                            c.engine.as_str()
                        };
                        format!("• **{}** <#{}> · `{mode}`", c.name, c.thread_id)
                    })
                    .collect();
                if n > 12 {
                    lines.push(match locale {
                        Locale::En => format!("-# …and {} more", n - 12),
                        Locale::ZhCn => format!("-# …另有 {} 个", n - 12),
                    });
                }
                if let Some(coll) =
                    crate::components_v2::collapsible(vec![crate::components_v2::CollapsibleItem {
                        label: match locale {
                            Locale::En => format!("🧬 Active Clones ({n})"),
                            Locale::ZhCn => format!("🧬 名下活跃分身 ({n})"),
                        },
                        description: Some(
                            locale
                                .pick("Tap to jump to threads", "点击展开直达分身话题")
                                .to_owned(),
                        ),
                        expanded: false,
                        components: vec![crate::components_v2::text_display(lines.join("\n"))],
                    }])
                {
                    extra_blocks.push(coll);
                }
            }
        }
    }

    crate::components_v2::card_container_v2(
        color,
        None,
        title,
        &body_parts.join("\n\n"),
        header_accessory,
        extra_blocks,
        footer,
        rows,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_status_quota_refresh(
    ctx: &SlashContext<'_>,
    thread_name: &str,
    channel_id: u64,
    scope: &str,
    status_rows: Value,
    application_id: &str,
    token: &str,
    locale: Locale,
    is_owner: bool,
) {
    let api = Arc::clone(ctx.api);
    let daemon = Arc::clone(ctx.daemon);
    let live_routes = ctx.live_routes.to_vec();
    let clones_bg = ctx.clones.cloned();
    let telemetry = Arc::clone(ctx.telemetry);
    let desktop_hub = ctx.desktop_hub.cloned();
    let overrides = Arc::clone(ctx.overrides);
    let quota_store = Arc::clone(ctx.quota_store);
    let model_catalog = Arc::clone(ctx.model_catalog);
    let fed_summary = ctx
        .ipc_ctx
        .and_then(|c| c.federation.as_ref())
        .map(|f| f.cached_status_summary());
    let socket_path = ctx.socket_path.to_path_buf();
    let scope_owned = scope.to_owned();
    let app_id = application_id.to_owned();
    let tok = token.to_owned();
    let _ = thread::Builder::new()
        .name(thread_name.to_owned())
        .spawn(move || {
            let fresh = quota_store.get_or_refresh();
            let fresh_v2 = build_status_v2_panel_in(
                &daemon,
                &live_routes,
                clones_bg.as_ref(),
                &telemetry,
                desktop_hub.as_ref(),
                &overrides,
                &model_catalog,
                &socket_path,
                channel_id,
                &scope_owned,
                Some(&fresh),
                now_epoch_secs(),
                locale,
                is_owner,
                &status_rows,
                fed_summary.as_ref(),
            );
            let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
        });
}
