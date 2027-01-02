use super::{DesktopIpcContext, resolve_desktop_target_route};
use crate::daemon_config::DaemonRuntimeSpec;
use crate::daemon_config::RouteSurfaceSpec;
use crate::desktop_pull::DesktopQueueItem;
use crate::lane_runtime::Result;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

/// Intent-only last-writer-wins (LWW) desktop model resolver.
///
/// Precedence (prevents internal Orchestrator execution sub-models such as
/// `gemini-helium-high` observed in `PLANNER_RESPONSE` from overwriting
/// `config.desktop_model` or `/model` overrides and locking the session down):
/// 1. If a valid runtime `/model` override exists, an **explicit**
///    `<USER_SETTINGS_CHANGE>` transcript selection wins only when its
///    `created_at` epoch is strictly newer than the override's `updated_epoch`.
/// 2. Otherwise, an explicit `<USER_SETTINGS_CHANGE>` transcript selection
///    beats static `config.desktop_model`.
/// 3. Otherwise, static `config.desktop_model` stays authoritative (even when
///    `PLANNER_RESPONSE` reports a sub-model or `-tiered-` fallback).
/// 4. Only for bare sessions with no override, no explicit settings change, and
///    no static `config.desktop_model`, falls back to valid telemetry
///    `PLANNER_RESPONSE` observations.
/// 5. Otherwise, returns `(None, "unresolved")`.
pub(crate) fn resolve_desktop_effective_model(
    override_model: Option<(&str, i64)>,
    config_model: Option<&str>,
    observed: Option<&crate::desktop_pull::TranscriptModelObservation>,
) -> (Option<String>, &'static str) {
    let valid_ov = override_model
        .map(|(m, ep)| (m.trim(), ep))
        .filter(|(m, _)| crate::neon::is_valid_desktop_model(m));
    let valid_explicit_tr = observed.and_then(|o| {
        if !o.from_explicit_user_setting {
            return None;
        }
        let m = o.info.model.trim();
        let ep = o.last_settings_change_epoch.or(o.last_user_input_epoch);
        crate::neon::is_valid_desktop_model(m).then_some((m, ep))
    });
    let valid_telemetry_tr = observed.and_then(|o| {
        let m = o.info.model.trim();
        crate::neon::is_valid_desktop_model(m).then_some(m)
    });
    let valid_cfg = config_model
        .map(str::trim)
        .filter(|m| crate::neon::is_valid_desktop_model(m));

    if let Some((ov_m, ov_ep)) = valid_ov {
        if let Some((tr_m, Some(tr_ep))) = valid_explicit_tr
            && tr_ep > ov_ep
        {
            return (Some(tr_m.to_owned()), "transcript");
        }
        return (Some(ov_m.to_owned()), "override");
    }
    if let Some((tr_m, _)) = valid_explicit_tr {
        return (Some(tr_m.to_owned()), "transcript");
    }
    if let Some(cfg_m) = valid_cfg {
        return (Some(cfg_m.to_owned()), "config");
    }
    if let Some(tr_m) = valid_telemetry_tr {
        return (Some(tr_m.to_owned()), "transcript");
    }
    (None, "unresolved")
}

pub(super) fn resolve_desktop_as_user_model(
    override_model: Option<(String, i64)>,
    config_model: Option<String>,
    transcript_path: Option<&std::path::Path>,
    conversation_id: &str,
) -> (Option<String>, String) {
    let derived_tp = transcript_path
        .map(std::path::Path::to_path_buf)
        .or_else(|| {
            crate::platform::paths::user_home_dir().and_then(|h| {
                super::super::context_tokens::agy_desktop_transcript_path(&h, conversation_id)
            })
        });
    let observed = derived_tp
        .filter(|tp| tp.exists())
        .and_then(|tp| crate::desktop_pull::read_latest_transcript_model_observation(&tp));
    let (m, src) = resolve_desktop_effective_model(
        override_model.as_ref().map(|(m, ep)| (m.as_str(), *ep)),
        config_model.as_deref(),
        observed.as_ref(),
    );
    (m, src.to_owned())
}

pub(super) fn collect_sidecar_watch_targets(
    ctx: &DesktopIpcContext,
) -> Vec<crate::desktop_pull::SidecarWatchTarget> {
    use crate::daemon_config::DesktopDeliveryMode;
    type WatchMergeEntry = (
        DesktopDeliveryMode,
        bool,
        Option<(String, i64)>, // override_model + updated_epoch
        Option<String>,        // config_model
        Option<PathBuf>,
    );
    let mut merged: BTreeMap<(String, String), WatchMergeEntry> = BTreeMap::new();
    let mut record = |actor: String,
                      conv: String,
                      delivery: DesktopDeliveryMode,
                      as_user: bool,
                      override_model: Option<(String, i64)>,
                      config_model: Option<String>,
                      transcript_path: Option<PathBuf>| {
        if conv.trim().is_empty() {
            return;
        }
        let clean_ov = override_model
            .map(|(m, ep)| (m.trim().to_owned(), ep))
            .filter(|(m, _)| crate::neon::is_valid_desktop_model(m));
        let clean_cfg = config_model
            .as_deref()
            .map(str::trim)
            .filter(|m| crate::neon::is_valid_desktop_model(m))
            .map(str::to_owned);
        let entry = merged.entry((actor, conv)).or_insert((
            DesktopDeliveryMode::Pull,
            false,
            None,
            None,
            None,
        ));
        if delivery == DesktopDeliveryMode::Push {
            entry.0 = DesktopDeliveryMode::Push;
        }
        if as_user {
            entry.1 = true;
        }
        if let Some(ov) = clean_ov
            && entry.2.as_ref().is_none_or(|(_, ep)| ov.1 > *ep)
        {
            entry.2 = Some(ov);
        }
        if entry.3.is_none() && clean_cfg.is_some() {
            entry.3 = clean_cfg;
        }
        if entry.4.is_none() && transcript_path.is_some() {
            entry.4 = transcript_path;
        }
    };
    for route in &ctx.daemon.routes {
        if !route.spec.mode.is_live() {
            continue;
        }
        if let DaemonRuntimeSpec::DesktopPull {
            delivery,
            desktop_reply_mode,
            desktop_model,
            ..
        } = &route.spec.runtime
        {
            let ov = ctx.overrides.get(&route.spec.lane_key);
            if let Some(conv) =
                super::super::overrides::effective_route_desktop_conversation(route, ov.as_ref())
            {
                let eff = ctx.daemon.effective_route_delivery(
                    &route.spec.lane_key,
                    &route.bot.actor_key,
                    *delivery,
                );
                let eff_reply = ctx
                    .daemon
                    .effective_route_reply_mode(&route.spec.lane_key, *desktop_reply_mode);
                let ov_model = ov.as_ref().and_then(|o| {
                    o.model
                        .as_deref()
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(|m| (m.to_owned(), o.updated_epoch))
                });
                let cfg_model = ctx
                    .daemon
                    .effective_route_desktop_model(&route.spec.lane_key, desktop_model.as_deref());
                let eff_tp = super::super::overrides::effective_route_desktop_transcript_path(
                    route,
                    ov.as_ref(),
                );
                let as_user = eff == DesktopDeliveryMode::Push
                    && eff_reply == crate::daemon_config::DesktopReplyMode::Auto
                    && matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
                    && !crate::collab::is_restricted_shared_domain(&route.spec.trust_domain);
                record(
                    route.bot.actor_key.clone(),
                    conv,
                    eff,
                    as_user,
                    ov_model,
                    cfg_model,
                    eff_tp,
                );
            }
        }
    }
    for lp in ctx.daemon.hot_enabled_local_peers() {
        let ov = ctx
            .overrides
            .get(&super::super::overrides::local_peer_override_key(
                &lp.actor_key,
            ));
        if let Some(conv) =
            super::super::overrides::effective_local_peer_desktop_conversation(&lp, ov.as_ref())
        {
            let eff = ctx
                .daemon
                .effective_local_peer_delivery(&lp.actor_key, lp.delivery);
            let eff_reply = ctx
                .daemon
                .effective_local_peer_reply_mode(&lp.actor_key, lp.desktop_reply_mode);
            let ov_model = ov.as_ref().and_then(|o| {
                o.model
                    .as_deref()
                    .filter(|m| crate::neon::is_valid_desktop_model(m))
                    .map(|m| (m.to_owned(), o.updated_epoch))
            });
            let cfg_model = ctx
                .daemon
                .effective_local_peer_desktop_model(&lp.actor_key, lp.desktop_model.as_deref());
            let eff_tp = super::super::overrides::effective_local_peer_desktop_transcript_path(
                &lp,
                ov.as_ref(),
            );
            let as_user = eff == DesktopDeliveryMode::Push
                && eff_reply == crate::daemon_config::DesktopReplyMode::Auto
                && !crate::collab::is_restricted_shared_domain(&lp.trust_domain);
            record(
                lp.actor_key,
                conv,
                eff,
                as_user,
                ov_model,
                cfg_model,
                eff_tp,
            );
        }
    }
    for rec in ctx.clones.list(None, false) {
        if rec.status != super::super::clone::CloneStatus::Active {
            continue;
        }
        if let (Some(actor), Some(conv)) = (
            rec.desktop_actor.as_deref(),
            super::super::clone::effective_clone_desktop_conversation_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                &rec,
            ),
        ) {
            let eff = super::super::clone::effective_clone_desktop_delivery(&ctx.daemon, &rec);
            let eff_reply =
                super::super::clone::effective_clone_desktop_reply_mode(&ctx.daemon, &rec);
            let as_user = eff == DesktopDeliveryMode::Push
                && eff_reply == crate::daemon_config::DesktopReplyMode::Auto
                && !crate::collab::is_restricted_shared_domain(&rec.trust_domain);
            let ov_model = ctx
                .overrides
                .get(&rec.clone_id)
                .and_then(|o| {
                    o.model
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(|m| (m, o.updated_epoch))
                })
                .or_else(|| {
                    ctx.overrides
                        .get(&super::super::overrides::local_peer_override_key(actor))
                        .and_then(|o| {
                            o.model
                                .filter(|m| crate::neon::is_valid_desktop_model(m))
                                .map(|m| (m, o.updated_epoch))
                        })
                });
            let cfg_model = rec
                .model
                .as_deref()
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                .map(str::to_owned)
                .or_else(|| {
                    ctx.daemon
                        .hot_local_peer(actor)
                        .and_then(|lp| lp.desktop_model)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                });
            let eff_tp = super::super::clone::resolve_clone_desktop_meta_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                &rec,
            )
            .and_then(|(_, tp, _)| tp)
            .or_else(|| rec.desktop_transcript_path.clone());
            record(
                actor.to_owned(),
                conv,
                eff,
                as_user,
                ov_model,
                cfg_model,
                eff_tp,
            );
        }
    }
    merged
        .into_iter()
        .map(
            |(
                (actor, conversation_id),
                (delivery, as_user_human, override_model, config_model, transcript_path),
            )| {
                let final_delivery = ctx.daemon.ephemeral_delivery(&actor).unwrap_or(delivery);
                let effective_as_user =
                    final_delivery == DesktopDeliveryMode::Push && as_user_human;
                let (as_user_model, as_user_model_source) = if effective_as_user {
                    let (m, src) = resolve_desktop_as_user_model(
                        override_model,
                        config_model,
                        transcript_path.as_deref(),
                        &conversation_id,
                    );
                    (m, Some(src))
                } else {
                    (None, None)
                };
                crate::desktop_pull::SidecarWatchTarget {
                    actor,
                    conversation_id,
                    delivery: final_delivery.as_str().to_owned(),
                    as_user_human: effective_as_user,
                    as_user_model,
                    as_user_model_source,
                }
            },
        )
        .collect()
}

pub(super) const DESKTOP_GUARD_STARTUP_GRACE_SECS: u64 = 10;

pub(super) fn handle_desktop_guard(
    ctx: &DesktopIpcContext,
    conversation_id: &str,
    has_pending_async: bool,
) -> Value {
    let cid = conversation_id.trim();
    if cid.is_empty() {
        return json!({"ok": true, "managed": false});
    }
    let Some(hub) = ctx.hub.as_ref() else {
        return json!({"ok": true, "managed": false});
    };
    let target = ctx
        .daemon
        .routes
        .iter()
        .find_map(|r| {
            if !r.spec.mode.is_live() {
                return None;
            }
            match &r.spec.runtime {
                DaemonRuntimeSpec::DesktopPull {
                    delivery,
                    desktop_reply_mode,
                    ..
                } => {
                    let ov = ctx.overrides.get(&r.spec.lane_key);
                    let conv = super::super::overrides::effective_route_desktop_conversation(
                        r,
                        ov.as_ref(),
                    )?;
                    conv.eq_ignore_ascii_case(cid).then(|| {
                        (
                            r.bot.actor_key.clone(),
                            false,
                            ctx.daemon.effective_route_delivery(
                                &r.spec.lane_key,
                                &r.bot.actor_key,
                                *delivery,
                            ),
                            ctx.daemon
                                .effective_route_reply_mode(&r.spec.lane_key, *desktop_reply_mode),
                        )
                    })
                }
                _ => None,
            }
        })
        .or_else(|| {
            ctx.clones.list(None, false).into_iter().find_map(|c| {
                if c.status != super::super::clone::CloneStatus::Active {
                    return None;
                }
                let actor = c.desktop_actor.as_ref()?;
                let conv =
                    super::super::clone::effective_clone_desktop_conversation_with_overrides(
                        &ctx.daemon,
                        Some(&ctx.overrides),
                        &c,
                    )?;
                conv.eq_ignore_ascii_case(cid).then(|| {
                    (
                        actor.clone(),
                        true,
                        super::super::clone::effective_clone_desktop_delivery(&ctx.daemon, &c),
                        super::super::clone::effective_clone_desktop_reply_mode(&ctx.daemon, &c),
                    )
                })
            })
        })
        .or_else(|| {
            ctx.daemon
                .hot_enabled_local_peers()
                .into_iter()
                .find_map(|lp| {
                    let ov = ctx
                        .overrides
                        .get(&super::super::overrides::local_peer_override_key(
                            &lp.actor_key,
                        ));
                    let conv = super::super::overrides::effective_local_peer_desktop_conversation(
                        &lp,
                        ov.as_ref(),
                    )?;
                    let eff = ctx
                        .daemon
                        .effective_local_peer_delivery(&lp.actor_key, lp.delivery);
                    let eff_reply = ctx
                        .daemon
                        .effective_local_peer_reply_mode(&lp.actor_key, lp.desktop_reply_mode);
                    conv.eq_ignore_ascii_case(cid)
                        .then_some((lp.actor_key, false, eff, eff_reply))
                })
        });
    let Some((actor, is_clone, delivery, reply_mode)) = target else {
        return json!({"ok": true, "managed": false});
    };
    let st = hub.inspect_desktop_guard(
        &actor,
        has_pending_async,
        crate::live_trace::now_epoch_secs(),
    );
    let startup_grace = ctx.telemetry.uptime_secs() < DESKTOP_GUARD_STARTUP_GRACE_SECS;
    let requires_waiter = !startup_grace
        && delivery == crate::daemon_config::DesktopDeliveryMode::Pull
        && !(hub.is_push_actor(&actor) && hub.is_sidecar_healthy());
    let auto_reply_active = delivery == crate::daemon_config::DesktopDeliveryMode::Push
        && reply_mode == crate::daemon_config::DesktopReplyMode::Auto;
    let unreplied_human_turn = if auto_reply_active {
        None
    } else {
        st.unreplied_human_turn.map(|(msg_id, channel)| {
            json!({
                "msg_id": msg_id,
                "channel": channel,
            })
        })
    };
    json!({
        "ok": true,
        "managed": true,
        "draining": st.draining,
        "startup_grace": startup_grace,
        "actor": actor,
        "is_clone": is_clone,
        "delivery": delivery.as_str(),
        "desktop_reply_mode": reply_mode.as_str(),
        "locale": ctx.daemon.default_locale.code(),
        "requires_waiter": requires_waiter,
        "has_waiter": st.has_waiter,
        "pending_count": st.pending_count,
        "unreplied_human_turn": unreplied_human_turn,
    })
}

pub(super) fn handle_local_notify(
    ctx: &DesktopIpcContext,
    bot: &str,
    from_opt: Option<&str>,
    text: &str,
    silent: bool,
) -> Result<Value> {
    handle_local_notify_with_header(ctx, bot, from_opt, text, silent, None)
}

pub(crate) fn handle_local_notify_with_header(
    ctx: &DesktopIpcContext,
    bot: &str,
    from_opt: Option<&str>,
    text: &str,
    silent: bool,
    header_override: Option<String>,
) -> Result<Value> {
    if text.trim().is_empty() {
        return Err("missing_text");
    }
    let route = resolve_desktop_target_route(&ctx.daemon, bot, Some("solo"), None)?;
    let from = from_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("local-sentinel");
    let now_epoch = crate::live_trace::now_epoch_secs();
    let synthetic_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(now_epoch.max(1) as u64);

    match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull {
            transcript_path,
            workspace_root,
            ..
        } => {
            let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
            let api = ctx.clients.get(bot).cloned().ok_or("desktop_bot_unknown")?;
            let header_note = if let Some(h) = header_override {
                h
            } else {
                let base_header = if from == "jobs-panel" {
                    ctx.daemon
                        .default_locale
                        .pick(
                            "-# 🔧 Dispatched from `/jobs` troubleshooting panel",
                            "-# 🔧 来自 `/jobs` 一键排查派发",
                        )
                        .to_owned()
                } else {
                    match ctx.daemon.default_locale {
                        crate::i18n::Locale::En => format!("-# 🔔 Wakeup from {from}"),
                        crate::i18n::Locale::ZhCn => format!("-# 🔔 来自 {from} 唤醒"),
                    }
                };
                let subject = crate::live_trace::extract_task_subject(
                    text,
                    workspace_root.as_deref(),
                    crate::live_trace::DEFAULT_TASK_SUBJECT_COLS,
                );
                crate::live_trace::compose_header_note(&base_header, subject.as_deref())
            };
            let item = DesktopQueueItem {
                seq: 0,
                bot: bot.to_owned(),
                lane_key: route.spec.lane_key.clone(),
                guild: ctx.daemon.config.guild.get(),
                channel: route.spec.channel.get(),
                channel_alias: Some("solo".to_owned()),
                msg_id: synthetic_id,
                reference_id: None,
                sender_id: ctx.daemon.config.owner.get(),
                sender_is_bot: false,
                sender_actor: Some(from.to_owned()),
                sender_label: from.to_owned(),
                content: text.to_owned(),
                prompt: format!("[LOCAL_NOTIFY | from={from}]\n\n{text}"),
                is_collab: false,
                deliver_to_home: false,
                chain_root: synthetic_id,
                hop: 0,
                effective_max_hops: 0,
                one_way_wakeup: true,
                received_epoch: now_epoch,
                trace_channel: route.spec.channel.get(),
                trace_card_id: None,
                offline_notified: true,
                ping_owner_on_reply: false,
            };
            let eff_transcript = super::super::overrides::effective_route_desktop_transcript_path(
                route,
                ctx.overrides.get(&route.spec.lane_key).as_ref(),
            )
            .or_else(|| transcript_path.clone());
            let delivered_now = hub.enqueue_local_notify_traced(
                item,
                api,
                eff_transcript,
                workspace_root.clone(),
                Some(header_note),
            )?;
            Ok(json!({
                "ok": true,
                "bot": bot,
                "mode": "desktop_pull",
                "delivered_now": delivered_now,
                "notify_id": synthetic_id,
            }))
        }
        DaemonRuntimeSpec::Agy { .. } | DaemonRuntimeSpec::Codex { .. } => {
            if ctx.telemetry.is_draining() {
                return Err("draining");
            }
            let lane_ctx = ctx
                .lane_contexts
                .get(&route.spec.lane_key)
                .cloned()
                .ok_or("lane_context_missing")?;
            let tel = Arc::clone(&ctx.telemetry);
            let queued_guard = tel.enter_queued(&route.spec.lane_key);
            let from_owned = from.to_owned();
            let text_owned = text.to_owned();
            let bot_owned = bot.to_owned();
            let _ = std::thread::Builder::new()
                .name(format!("local-notify-{bot}"))
                .spawn(move || {
                    let lane_key = lane_ctx.route.spec.lane_key.clone();
                    let res = super::super::turn::execute_local_notify_agy_with_header(
                        &lane_ctx,
                        &tel,
                        Some(queued_guard),
                        synthetic_id,
                        &from_owned,
                        &text_owned,
                        silent,
                        header_override,
                    );
                    tel.record_turn_result(&lane_key, res.is_ok());
                    if let Err(reason) = res {
                        let _ = super::super::emit(json!({
                            "local_notify_failed": synthetic_id,
                            "bot": bot_owned,
                            "lane": lane_key,
                            "stage": reason,
                        }));
                    }
                })
                .map_err(|_| "notify_spawn_failed")?;
            Ok(json!({
                "ok": true,
                "bot": bot,
                "mode": "headless",
                "dispatched": true,
                "notify_id": synthetic_id,
            }))
        }
    }
}
