use super::DesktopIpcContext;
use super::sidecar::resolve_desktop_effective_model;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::daemon_config::RouteSurfaceSpec;
use serde_json::Value;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

fn resolve_sidecar_metadata_conversation(
    ctx: &DesktopIpcContext,
    target_raw: &str,
) -> Option<String> {
    let target = target_raw.trim();
    if target.is_empty() {
        return None;
    }
    if target.len() == 36
        && target.as_bytes().get(8).copied() == Some(b'-')
        && crate::neon::NeonRoot::valid_id(target)
    {
        return Some(target.to_owned());
    }
    if let Some(rec) = ctx
        .clones
        .get(target)
        .filter(|r| {
            r.status == super::super::clone::CloneStatus::Active && r.desktop_actor.is_some()
        })
        .or_else(|| {
            ctx.clones
                .find_active_by_desktop_actor(target)
                .into_iter()
                .next()
        })
        && let Some(conv) = super::super::clone::effective_clone_desktop_conversation_with_overrides(
            &ctx.daemon,
            Some(&ctx.overrides),
            &rec,
        )
    {
        return Some(conv);
    }
    if let Some(route) = ctx
        .daemon
        .routes
        .iter()
        .find(|r| {
            r.spec.mode.is_live()
                && matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
                && r.spec.lane_key == target
        })
        .or_else(|| {
            ctx.daemon.routes.iter().find(|r| {
                r.spec.mode.is_live()
                    && matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
                    && r.bot.actor_key == target
            })
        })
    {
        let ov = ctx.overrides.get(&route.spec.lane_key);
        if let Some(conv) =
            super::super::overrides::effective_route_desktop_conversation(route, ov.as_ref())
        {
            return Some(conv);
        }
    }
    if let Some(lp) = ctx.daemon.hot_local_peer(target).filter(|p| p.enabled) {
        let ov = ctx
            .overrides
            .get(&super::super::overrides::local_peer_override_key(
                &lp.actor_key,
            ));
        return super::super::overrides::effective_local_peer_desktop_conversation(
            &lp,
            ov.as_ref(),
        );
    }
    None
}

pub(crate) fn handle_sidecar_metadata(ctx: &Arc<DesktopIpcContext>, target: &str) -> Value {
    let Some(hub) = ctx.hub.as_ref() else {
        return json!({"ok": false, "error": "desktop_hub_missing"});
    };
    if !hub.is_sidecar_healthy() {
        return json!({"ok": false, "error": "sidecar_offline"});
    }
    let Some(conversation_id) = resolve_sidecar_metadata_conversation(ctx, target) else {
        return json!({"ok": false, "error": "conversation_not_found"});
    };
    let conv = match hub.execute_sidecar_command(
        crate::desktop_pull::SidecarCommandKind::GetConversation {
            conversation_id: conversation_id.clone(),
        },
        Duration::from_secs(10),
    ) {
        Ok(v) => v,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let meta = match hub.execute_sidecar_command(
        crate::desktop_pull::SidecarCommandKind::GetConversationMetadata {
            conversation_id: conversation_id.clone(),
        },
        Duration::from_secs(10),
    ) {
        Ok(v) => v,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    json!({
        "ok": true,
        "target": target.trim(),
        "conversation_id": conversation_id,
        "conversation": conv,
        "metadata": meta,
    })
}

enum DesktopRotateTarget {
    Route {
        lane_key: String,
        siblings: Vec<String>,
        actor: String,
        display_name: String,
        old_conv: String,
        old_tp: Option<PathBuf>,
        configured_model: Option<String>,
    },
    Clone {
        clone_id: String,
        actor: String,
        display_name: String,
        old_conv: String,
        old_tp: Option<PathBuf>,
        configured_model: Option<String>,
    },
    LocalPeer {
        actor: String,
        display_name: String,
        old_conv: String,
        old_tp: Option<PathBuf>,
        configured_model: Option<String>,
    },
}

fn rotate_desktop_target(
    ctx: &Arc<DesktopIpcContext>,
    target: DesktopRotateTarget,
    engine_arg: Option<&str>,
    model_opt: Option<&str>,
    title_opt: Option<&str>,
    handoff_opt: Option<&str>,
    archive_old: bool,
) -> Value {
    if engine_arg.is_some_and(|s| !s.trim().is_empty()) {
        return json!({"ok": false, "error": "desktop_engine_fixed"});
    }
    let Some(hub) = ctx.hub.as_ref() else {
        return json!({"ok": false, "error": "desktop_hub_missing"});
    };
    if !hub.is_sidecar_healthy() {
        return json!({"ok": false, "error": "sidecar_offline"});
    }
    let (lock_scope, lock_key, actor, display_name, old_conv, old_tp, configured_model) =
        match &target {
            DesktopRotateTarget::Route {
                actor,
                display_name,
                old_conv,
                old_tp,
                configured_model,
                ..
            } => (
                "bot",
                actor.clone(),
                actor.clone(),
                display_name.clone(),
                old_conv.clone(),
                old_tp.clone(),
                configured_model.clone(),
            ),
            DesktopRotateTarget::Clone {
                clone_id,
                actor,
                display_name,
                old_conv,
                old_tp,
                configured_model,
            } => (
                "clone",
                clone_id.clone(),
                actor.clone(),
                display_name.clone(),
                old_conv.clone(),
                old_tp.clone(),
                configured_model.clone(),
            ),
            DesktopRotateTarget::LocalPeer {
                actor,
                display_name,
                old_conv,
                old_tp,
                configured_model,
            } => (
                "local_peer",
                actor.clone(),
                actor.clone(),
                display_name.clone(),
                old_conv.clone(),
                old_tp.clone(),
                configured_model.clone(),
            ),
        };
    let Some(_lock_guard) = ctx.conv_locks.try_lock(lock_scope, &lock_key) else {
        return json!({"ok": false, "error": "session_busy"});
    };
    if hub.in_flight(&actor).is_some()
        || hub.has_active_trace(&actor)
        || hub.is_actor_running_authoritative(&actor)
    {
        return json!({"ok": false, "error": "session_busy"});
    }

    let prev_info = hub
        .execute_sidecar_command(
            crate::desktop_pull::SidecarCommandKind::GetConversation {
                conversation_id: old_conv.to_owned(),
            },
            Duration::from_secs(6),
        )
        .ok();
    let project_id = prev_info
        .as_ref()
        .and_then(|v| v.get("project_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let environment_id = prev_info
        .as_ref()
        .and_then(|v| v.get("environment_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let existing_title = prev_info
        .as_ref()
        .and_then(|v| v.get("title"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned);
    let new_title = title_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or(existing_title)
        .unwrap_or_else(|| display_name.to_owned());

    let mut prompt = format!(
        "{} | kind=session_rotate | actor={actor} | previous={old_conv}]\n\
This is a lossless session rotation for BatonBird desktop actor `{actor}`. \
Previous conversation `{old_conv}` is preserved read-only",
        super::super::sidecar::BOOTSTRAP_PROMPT_MARKER
    );
    if let Some(ref tp) = old_tp {
        prompt.push_str(&format!(" at `{}`", tp.display()));
    }
    prompt.push_str(".\n");
    if let Some(handoff) = handoff_opt.map(str::trim).filter(|s| !s.is_empty()) {
        prompt.push_str("\n**Handoff Notes**\n");
        prompt.push_str(handoff);
        prompt.push('\n');
    }
    prompt.push_str(
        "\nAcknowledge silently by replying `[SILENT]` and finish this turn directly without running `batonbird wait`.",
    );

    let effective_create_model = model_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            configured_model
                .as_deref()
                .map(str::trim)
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                .map(str::to_owned)
        });
    let rotate_expected_label = effective_create_model
        .as_deref()
        .and_then(|m| super::super::model_badge::format_agy_badge_model(m, None));
    let rotate_had_explicit_model = model_opt.is_some_and(|s| !s.trim().is_empty());

    let created = match hub.execute_sidecar_command(
        crate::desktop_pull::SidecarCommandKind::CreateConversation {
            project_id,
            environment_id,
            title: Some(new_title.clone()),
            tags: vec![
                "batonbird".to_owned(),
                "rotated".to_owned(),
                format!("actor:{actor}"),
            ],
            model: effective_create_model,
            prompt,
        },
        Duration::from_secs(25),
    ) {
        Ok(v) => v,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let Some(new_conv_id) = created
        .get("conversation_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| crate::neon::NeonRoot::valid_id(s))
        .map(str::to_owned)
    else {
        return json!({"ok": false, "error": "desktop_conversation_create_failed"});
    };
    let new_tp = crate::platform::paths::user_home_dir()
        .and_then(|h| super::super::context_tokens::agy_desktop_transcript_path(&h, &new_conv_id));

    let persist_res = match &target {
        DesktopRotateTarget::Route { siblings, .. } => {
            ctx.overrides
                .set_desktop_conversation(siblings, &new_conv_id, new_tp.clone())
        }
        DesktopRotateTarget::Clone { clone_id, .. } => ctx
            .clones
            .rotate_desktop_conversation(clone_id, &new_conv_id, new_tp.clone())
            .map(|(p, _)| p),
        DesktopRotateTarget::LocalPeer { actor, .. } => ctx.overrides.set_desktop_conversation(
            &[super::super::overrides::local_peer_override_key(actor)],
            &new_conv_id,
            new_tp.clone(),
        ),
    };
    if let Err(e) = persist_res {
        return json!({"ok": false, "error": e});
    }

    let old_conversation_archived = if archive_old {
        hub.execute_sidecar_command(
            crate::desktop_pull::SidecarCommandKind::UpdateConversation {
                conversation_id: old_conv.to_owned(),
                title: None,
                archived: Some(true),
            },
            Duration::from_secs(6),
        )
        .is_ok()
    } else {
        false
    };
    hub.notify_sidecar();

    match target {
        DesktopRotateTarget::Route {
            lane_key, actor, ..
        } => {
            if rotate_had_explicit_model {
                super::super::model_badge::record_intentional_switch(
                    &format!("route:{lane_key}"),
                    rotate_expected_label.as_deref(),
                );
            }
            let _ = super::super::emit(json!({
                "session_rotated": lane_key,
                "bot": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "old_conversation_archived": old_conversation_archived,
            }));
            json!({
                "ok": true,
                "kind": "desktop_route",
                "lane_key": lane_key,
                "bot": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "title": new_title,
                "transcript_path": new_tp,
                "next_turn_fresh": false,
                "old_session_preserved": true,
                "old_conversation_archived": old_conversation_archived,
            })
        }
        DesktopRotateTarget::Clone {
            clone_id, actor, ..
        } => {
            if rotate_had_explicit_model {
                super::super::model_badge::record_intentional_switch(
                    &format!("clone:{clone_id}"),
                    rotate_expected_label.as_deref(),
                );
            }
            let _ = super::super::emit(json!({
                "session_rotated": clone_id,
                "clone_id": clone_id,
                "actor": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "old_conversation_archived": old_conversation_archived,
            }));
            json!({
                "ok": true,
                "kind": "desktop_clone",
                "clone_id": clone_id,
                "actor": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "title": new_title,
                "transcript_path": new_tp,
                "next_turn_fresh": false,
                "old_session_preserved": true,
                "old_conversation_archived": old_conversation_archived,
            })
        }
        DesktopRotateTarget::LocalPeer { actor, .. } => {
            let _ = super::super::emit(json!({
                "session_rotated": actor,
                "actor": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "old_conversation_archived": old_conversation_archived,
            }));
            json!({
                "ok": true,
                "kind": "desktop_local_peer",
                "actor": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "title": new_title,
                "transcript_path": new_tp,
                "next_turn_fresh": false,
                "old_session_preserved": true,
                "old_conversation_archived": old_conversation_archived,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_session_rotate(
    ctx: &Arc<DesktopIpcContext>,
    target_raw: &str,
    engine_arg: Option<&str>,
    model_opt: Option<&str>,
    title_opt: Option<&str>,
    handoff_opt: Option<&str>,
    archive_old: bool,
) -> Value {
    let target = target_raw.trim();
    if target.is_empty() {
        return json!({"ok": false, "error": "missing_target"});
    }
    let parsed_engine = match engine_arg.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => match super::super::engines::ActiveEngine::parse(raw) {
            Some(e) => Some(e),
            None => return json!({"ok": false, "error": "invalid_engine"}),
        },
        None => None,
    };

    // Match live routes first: exact lane_key, or bot_actor preferring PrivateSolo.
    let matched_route = ctx
        .daemon
        .routes
        .iter()
        .find(|r| r.spec.mode.is_live() && r.spec.lane_key == target)
        .or_else(|| {
            ctx.daemon
                .routes
                .iter()
                .find(|r| {
                    r.spec.mode.is_live()
                        && r.bot.actor_key == target
                        && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                })
                .or_else(|| {
                    ctx.daemon
                        .routes
                        .iter()
                        .find(|r| r.spec.mode.is_live() && r.bot.actor_key == target)
                })
        });

    if let Some(route) = matched_route {
        if let DaemonRuntimeSpec::DesktopPull { desktop_model, .. } = &route.spec.runtime {
            let ov = ctx.overrides.get(&route.spec.lane_key);
            let Some(old_conv) =
                super::super::overrides::effective_route_desktop_conversation(route, ov.as_ref())
            else {
                return json!({"ok": false, "error": "desktop_missing_conversation"});
            };
            let old_tp = super::super::overrides::effective_route_desktop_transcript_path(
                route,
                ov.as_ref(),
            );
            let siblings = super::super::overrides::sibling_lane_keys(&ctx.daemon, route);
            let display_name = ctx.daemon.actor_display_name(&route.bot.actor_key);
            let configured_model = {
                let ov_model = ov.as_ref().and_then(|o| {
                    o.model
                        .as_deref()
                        .map(str::trim)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(|m| (m, o.updated_epoch))
                });
                let cfg_model = ctx
                    .daemon
                    .effective_route_desktop_model(&route.spec.lane_key, desktop_model.as_deref());
                let old_obs = old_tp
                    .as_deref()
                    .and_then(crate::desktop_pull::read_latest_transcript_model_observation);
                resolve_desktop_effective_model(ov_model, cfg_model.as_deref(), old_obs.as_ref()).0
            };
            return rotate_desktop_target(
                ctx,
                DesktopRotateTarget::Route {
                    lane_key: route.spec.lane_key.clone(),
                    siblings,
                    actor: route.bot.actor_key.clone(),
                    display_name,
                    old_conv,
                    old_tp,
                    configured_model,
                },
                engine_arg,
                model_opt,
                title_opt,
                handoff_opt,
                archive_old,
            );
        }
        if archive_old || handoff_opt.is_some() {
            return json!({"ok": false, "error": "desktop_only_flag"});
        }
        let ov = ctx.overrides.get(&route.spec.lane_key);
        let active_engine = parsed_engine.unwrap_or_else(|| {
            super::super::overrides::effective_engine_for_route(route, ov.as_ref())
        });
        let Some(_lock_guard) = ctx.conv_locks.try_lock("bot", &route.bot.actor_key) else {
            return json!({"ok": false, "error": "session_busy"});
        };
        if ctx
            .telemetry
            .lanes
            .get(&route.spec.lane_key)
            .is_some_and(super::super::telemetry::LaneTelemetry::is_in_flight)
        {
            return json!({"ok": false, "error": "session_busy"});
        }
        let configured_prev = if ov
            .as_ref()
            .is_some_and(|o| o.fresh_engines.contains(active_engine.as_str()))
        {
            None
        } else {
            match (active_engine, &route.spec.runtime) {
                (
                    super::super::engines::ActiveEngine::Agy,
                    DaemonRuntimeSpec::Agy { conversation, .. },
                ) => super::super::overrides::clean_session_id(conversation).map(str::to_owned),
                (
                    super::super::engines::ActiveEngine::Codex,
                    DaemonRuntimeSpec::Codex {
                        session_id: Some(s),
                        ..
                    },
                ) => super::super::overrides::clean_session_id(s).map(str::to_owned),
                _ => None,
            }
        };
        let siblings = super::super::overrides::sibling_lane_keys(&ctx.daemon, route);
        ctx.session_pool.evict_scope(&route.bot.actor_key);
        let ov_prev = match ctx
            .overrides
            .rotate_engine_session(&siblings, active_engine)
        {
            Ok(prev) => prev,
            Err(e) => return json!({"ok": false, "error": e}),
        };
        let previous_session_id = ov_prev.or(configured_prev);
        let _ = super::super::emit(json!({
            "session_rotated": route.spec.lane_key,
            "bot": route.bot.actor_key,
            "engine": active_engine.as_str(),
            "previous_session_id": previous_session_id,
        }));
        return json!({
            "ok": true,
            "kind": "route",
            "lane_key": route.spec.lane_key,
            "bot": route.bot.actor_key,
            "engine": active_engine.as_str(),
            "previous_session_id": previous_session_id,
            "next_turn_fresh": true,
            "old_session_preserved": true,
        });
    }

    if let Some(clone) = ctx.clones.get(target) {
        if clone.status == super::super::clone::CloneStatus::Archived {
            return json!({"ok": false, "error": "clone_archived"});
        }
        if clone.status == super::super::clone::CloneStatus::Standby {
            return json!({"ok": false, "error": "clone_standby"});
        }
        if let Some(ref actor) = clone.desktop_actor {
            let Some(old_conv) =
                super::super::clone::effective_clone_desktop_conversation_with_overrides(
                    &ctx.daemon,
                    Some(&ctx.overrides),
                    &clone,
                )
            else {
                return json!({"ok": false, "error": "desktop_missing_conversation"});
            };
            let old_tp = super::super::clone::resolve_clone_desktop_meta_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                &clone,
            )
            .and_then(|(_, tp, _)| tp);
            let configured_model = {
                let ov = ctx.overrides.get(&clone.clone_id);
                let ov_model = ov.as_ref().and_then(|o| {
                    o.model
                        .as_deref()
                        .map(str::trim)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(|m| (m, o.updated_epoch))
                });
                let cfg_model = clone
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
                let old_obs = old_tp
                    .as_deref()
                    .and_then(crate::desktop_pull::read_latest_transcript_model_observation);
                resolve_desktop_effective_model(ov_model, cfg_model.as_deref(), old_obs.as_ref()).0
            };
            return rotate_desktop_target(
                ctx,
                DesktopRotateTarget::Clone {
                    clone_id: clone.clone_id.clone(),
                    actor: actor.clone(),
                    display_name: clone.name.clone(),
                    old_conv,
                    old_tp,
                    configured_model,
                },
                engine_arg,
                model_opt,
                title_opt,
                handoff_opt,
                archive_old,
            );
        }
        if archive_old || handoff_opt.is_some() {
            return json!({"ok": false, "error": "desktop_only_flag"});
        }
        if ctx.clones.is_in_flight(&clone.clone_id) {
            return json!({"ok": false, "error": "session_busy"});
        }
        let Some(_lock_guard) = ctx.conv_locks.try_lock("clone", &clone.clone_id) else {
            return json!({"ok": false, "error": "session_busy"});
        };
        let ov = ctx.overrides.get(&clone.clone_id);
        let active_engine = parsed_engine
            .or_else(|| ov.as_ref().and_then(|o| o.engine))
            .unwrap_or(clone.engine);
        ctx.session_pool.evict_scope(&clone.clone_id);
        let clone_prev = match ctx
            .clones
            .clear_engine_session(&clone.clone_id, active_engine)
        {
            Ok(prev) => prev,
            Err(e) => return json!({"ok": false, "error": e}),
        };
        let ov_prev = match ctx
            .overrides
            .rotate_engine_session(std::slice::from_ref(&clone.clone_id), active_engine)
        {
            Ok(prev) => prev,
            Err(e) => return json!({"ok": false, "error": e}),
        };
        let previous_session_id = ov_prev.or(clone_prev);
        let _ = super::super::emit(json!({
            "session_rotated": clone.clone_id,
            "clone_id": clone.clone_id,
            "engine": active_engine.as_str(),
            "previous_session_id": previous_session_id,
        }));
        return json!({
            "ok": true,
            "kind": "clone",
            "clone_id": clone.clone_id,
            "engine": active_engine.as_str(),
            "previous_session_id": previous_session_id,
            "next_turn_fresh": true,
            "old_session_preserved": true,
        });
    }

    if let Some(lp) = ctx.daemon.hot_local_peer(target).filter(|p| p.enabled) {
        let ov = ctx
            .overrides
            .get(&super::super::overrides::local_peer_override_key(
                &lp.actor_key,
            ));
        let Some(old_conv) =
            super::super::overrides::effective_local_peer_desktop_conversation(&lp, ov.as_ref())
        else {
            return json!({"ok": false, "error": "desktop_missing_conversation"});
        };
        let old_tp =
            super::super::overrides::effective_local_peer_desktop_transcript_path(&lp, ov.as_ref());
        let display_name = lp
            .display_name
            .clone()
            .unwrap_or_else(|| lp.actor_key.clone());
        let configured_model = {
            let ov_model = ov.as_ref().and_then(|o| {
                o.model
                    .as_deref()
                    .map(str::trim)
                    .filter(|m| crate::neon::is_valid_desktop_model(m))
                    .map(|m| (m, o.updated_epoch))
            });
            let cfg_model = ctx
                .daemon
                .effective_local_peer_desktop_model(&lp.actor_key, lp.desktop_model.as_deref());
            let old_obs = old_tp
                .as_deref()
                .and_then(crate::desktop_pull::read_latest_transcript_model_observation);
            resolve_desktop_effective_model(ov_model, cfg_model.as_deref(), old_obs.as_ref()).0
        };
        return rotate_desktop_target(
            ctx,
            DesktopRotateTarget::LocalPeer {
                actor: lp.actor_key,
                display_name,
                old_conv,
                old_tp,
                configured_model,
            },
            engine_arg,
            model_opt,
            title_opt,
            handoff_opt,
            archive_old,
        );
    }

    json!({"ok": false, "error": "session_target_unknown"})
}
