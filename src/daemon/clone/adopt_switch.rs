use super::super::desktop_ipc::DesktopIpcContext;
use super::super::engines;
use super::super::engines::ActiveEngine;
use super::super::engines::CodexTurnSpec;
use super::super::engines::DEFAULT_CODEX_EFFORT;
use super::super::engines::DEFAULT_CODEX_MODEL;
use super::super::engines::DEFAULT_GROK_EFFORT;
use super::super::engines::DEFAULT_GROK_MODEL;
use super::super::engines::GrokTurnSpec;
use super::super::overrides::LaneRuntimeOverride;
use super::super::turn::LaneContext;
use super::DEFAULT_THREAD_AUTO_ARCHIVE_MINS;
use super::context::effective_clone_desktop_conversation;
use super::context::fallback_agy_executable;
use super::context::fallback_agy_ids;
use super::context::inherit_owner_context;
use super::context::is_valid_dynamic_desktop_actor;
use super::context::resolve_actor_conversation;
use super::context::resolve_desktop_actor_meta;
use super::context::sync_push_actor_state;
use super::context::synthesize_compiled_route;
use super::is_valid_auto_archive_mins;
use super::registry::CloneRecord;
use super::registry::CloneStatus;
use super::registry::resolve_clone_transport;
use super::spawn_ops::add_owner_to_clone_thread;
use super::strip_archived_title_prefix;
use super::turn_exec::clone_state_dir;
use crate::collab::is_restricted_shared_domain;
use crate::lane_runtime::AgyTurnSpec;
use crate::lane_runtime::Result;
use crate::lane_runtime::ensure_private_dir;
use crate::lane_runtime::run_agy_turn_with_session;
use crate::live_trace::now_epoch_secs;
use crate::neon::MODEL;
use crate::neon::default_planner_for_agy_model;
use crate::neon::is_valid_effort;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroU64 as Id;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_clone_adopt(
    ctx: &Arc<DesktopIpcContext>,
    owner: &str,
    name: &str,
    thread_id_opt: Option<u64>,
    cwd_opt: Option<&Path>,
    trust_domain_opt: Option<&str>,
    slug_opt: Option<&str>,
    engine_opt: Option<&str>,
    session_id_opt: Option<&str>,
    model_opt: Option<&str>,
    effort_opt: Option<&str>,
    fork: bool,
    desktop_actor_opt: Option<&str>,
    desktop_conversation_opt: Option<&str>,
    desktop_transcript_opt: Option<&Path>,
    auto_archive_mins_opt: Option<u32>,
    transport_opt: Option<&str>,
    mirror_desktop_turns: bool,
    mirror_scope_opt: Option<&str>,
    desktop_delivery_opt: Option<&str>,
) -> Value {
    let res: Result<Value> = (|| {
        let owner = owner.trim();
        let name = strip_archived_title_prefix(name);
        if name.is_empty() || name.chars().count() > 100 || name.chars().any(char::is_control) {
            return Err("clone_name_invalid");
        }
        let auto_archive_mins = match auto_archive_mins_opt {
            Some(v) if !is_valid_auto_archive_mins(v) => return Err("bad_auto_archive"),
            Some(v) => v,
            None => DEFAULT_THREAD_AUTO_ARCHIVE_MINS,
        };
        let explicit_transport = match transport_opt {
            Some(raw) => {
                Some(crate::daemon_config::TransportMode::parse(raw).ok_or("bad_transport")?)
            }
            None => None,
        };
        let inherited = inherit_owner_context(&ctx.daemon, owner)?;
        let trust_domain = trust_domain_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&inherited.trust_domain)
            .to_owned();
        if is_restricted_shared_domain(&trust_domain) {
            return Err("clone_domain_restricted");
        }
        let cwd = match cwd_opt {
            Some(p) => {
                if !p.is_absolute()
                    || p.components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                {
                    return Err("clone_cwd_invalid");
                }
                p.to_path_buf()
            }
            None => inherited.cwd,
        };

        let desktop_actor = desktop_actor_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let has_headless = engine_opt.is_some() || session_id_opt.is_some() || fork;
        if desktop_actor.is_some() && has_headless {
            return Err("adopt_mode_conflict");
        }
        if desktop_actor.is_none() && engine_opt.is_none() {
            return Err("missing_adopt_mode");
        }
        if mirror_desktop_turns && desktop_actor.is_none() {
            return Err("clone_mirror_requires_desktop_actor");
        }
        let mirror_scope = match mirror_scope_opt {
            Some(raw) => {
                if desktop_actor.is_none() {
                    return Err("clone_mirror_requires_desktop_actor");
                }
                crate::daemon_config::MirrorScope::parse(raw).ok_or("bad_mirror_scope")?
            }
            None => crate::daemon_config::MirrorScope::default(),
        };
        let desktop_delivery = match desktop_delivery_opt {
            Some(raw) => {
                if desktop_actor.is_none() {
                    return Err("clone_delivery_requires_desktop_actor");
                }
                crate::daemon_config::DesktopDeliveryMode::parse(raw)
                    .ok_or("bad_desktop_delivery")?
            }
            None => crate::daemon_config::DesktopDeliveryMode::default(),
        };
        let desktop_conversation = match desktop_conversation_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(conv) => {
                if desktop_actor.is_none() {
                    return Err("clone_mirror_requires_desktop_actor");
                }
                if !crate::neon::NeonRoot::valid_id(conv) {
                    return Err("clone_conversation_invalid");
                }
                Some(conv.to_owned())
            }
            None => None,
        };
        let desktop_transcript_path = match desktop_transcript_opt {
            Some(p) => {
                if desktop_actor.is_none() {
                    return Err("clone_mirror_requires_desktop_actor");
                }
                if !p.is_absolute()
                    || p.components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                {
                    return Err("clone_transcript_invalid");
                }
                Some(p.to_path_buf())
            }
            None => None,
        };

        let (
            mode_label,
            engine,
            model,
            planner,
            effort,
            engine_sessions,
            pending_fork,
            effective_transport,
        ) = if let Some(ref actor) = desktop_actor {
            if let Some((q_dir, _, _)) = resolve_desktop_actor_meta(&ctx.daemon, actor) {
                if let Some(hub) = ctx.hub.as_ref() {
                    hub.ensure_queue(actor, &q_dir)?;
                }
            } else {
                if desktop_conversation.is_none() && desktop_transcript_path.is_none() {
                    return Err("clone_desktop_actor_unknown");
                }
                if !is_valid_dynamic_desktop_actor(actor) {
                    return Err("clone_desktop_actor_invalid");
                }
                if ctx.daemon.bots.contains_key(actor)
                    || ctx.daemon.routes.iter().any(|r| r.spec.lane_key == *actor)
                    || !ctx.clones.find_active_by_desktop_actor(actor).is_empty()
                {
                    return Err("clone_desktop_actor_conflict");
                }
                let q_dir = ctx.daemon.config.state_dir.join("queues").join(actor);
                let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
                hub.ensure_queue(actor, &q_dir)?;
            }
            if desktop_delivery == crate::daemon_config::DesktopDeliveryMode::Push
                && resolve_actor_conversation(
                    &ctx.daemon,
                    actor,
                    desktop_conversation.as_deref(),
                    desktop_transcript_path.as_deref(),
                )
                .is_none()
            {
                return Err("clone_missing_desktop_conversation");
            }
            (
                "desktop_proxy",
                ActiveEngine::Agy,
                None,
                None,
                None,
                BTreeMap::new(),
                false,
                resolve_clone_transport(ActiveEngine::Agy, true, explicit_transport),
            )
        } else {
            let eng = ActiveEngine::parse(engine_opt.ok_or("clone_engine_invalid")?)
                .ok_or("clone_engine_invalid")?;
            let eff_transport = resolve_clone_transport(eng, false, explicit_transport);
            let caps = eng.capabilities(
                eff_transport.unwrap_or(crate::daemon_config::TransportMode::OneShot),
            );
            if fork && !caps.supports_fork() {
                return Err(if eng == ActiveEngine::Agy {
                    "fork_unsupported_for_agy"
                } else {
                    "fork_unsupported"
                });
            }
            let sid = session_id_opt
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                .ok_or("missing_session_id")?;
            if eng == ActiveEngine::Agy && !crate::neon::NeonRoot::valid_id(sid) {
                return Err("clone_session_id_invalid");
            }
            if let Some(e) = effort_opt
                && !is_valid_effort(e)
            {
                return Err("clone_effort_invalid");
            }
            if eng == ActiveEngine::Grok
                && let Some(m) = model_opt
                && !crate::neon::is_allowed_grok_model(m.trim())
            {
                return Err("grok_model_not_allowed");
            }
            let (m, p, e) = match eng {
                ActiveEngine::Agy => {
                    let m = model_opt
                        .map(str::to_owned)
                        .unwrap_or_else(|| MODEL.to_owned());
                    let p = default_planner_for_agy_model(&m).map(str::to_owned);
                    (Some(m), p, None)
                }
                ActiveEngine::Codex => (
                    Some(
                        model_opt
                            .map(str::to_owned)
                            .unwrap_or_else(|| DEFAULT_CODEX_MODEL.to_owned()),
                    ),
                    None,
                    Some(
                        effort_opt
                            .map(str::to_owned)
                            .unwrap_or_else(|| DEFAULT_CODEX_EFFORT.to_owned()),
                    ),
                ),
                ActiveEngine::Grok => (
                    Some(
                        model_opt
                            .map(str::to_owned)
                            .unwrap_or_else(|| DEFAULT_GROK_MODEL.to_owned()),
                    ),
                    None,
                    Some(
                        effort_opt
                            .map(str::to_owned)
                            .unwrap_or_else(|| DEFAULT_GROK_EFFORT.to_owned()),
                    ),
                ),
            };
            let mut sessions = BTreeMap::new();
            sessions.insert(eng.as_str().to_owned(), sid.to_owned());
            let p_fork = fork
                && (matches!(eng, ActiveEngine::Codex | ActiveEngine::Grok)
                    || (eng == ActiveEngine::Agy
                        && eff_transport == Some(crate::daemon_config::TransportMode::Persistent)));
            ("headless", eng, m, p, e, sessions, p_fork, eff_transport)
        };

        let clone_id = match slug_opt {
            Some(slug) => {
                ctx.clones
                    .validate_custom_slug(&ctx.daemon, slug, desktop_actor.as_deref())?
            }
            None => ctx.clones.generate_clone_id(&ctx.daemon, owner),
        };

        let api = ctx.clients.get(owner).cloned();
        let (thread_id, created_thread) = match thread_id_opt {
            Some(raw_tid) => {
                let tid = Id::new(raw_tid).ok_or("clone_thread_invalid")?;
                if ctx.clones.find_active_by_thread_id(tid.get()).is_some() {
                    return Err("clone_thread_already_bound");
                }
                if let Some(ref client) = api {
                    let _ = client.modify_thread_state(tid, false, false);
                    if let Some(mins) = auto_archive_mins_opt {
                        let _ = client.update_thread_auto_archive(tid, mins);
                    }
                    add_owner_to_clone_thread(client, tid, ctx.daemon.config.owner, "adopt");
                }
                (tid, false)
            }
            None => {
                let client = api.as_ref().ok_or("clone_owner_offline")?;
                let tid = client
                    .create_thread(inherited.parent_channel, &name, auto_archive_mins)
                    .ok_or("discord_thread_create_failed")?;
                add_owner_to_clone_thread(client, tid, ctx.daemon.config.owner, "adopt");
                (tid, true)
            }
        };

        let rec = CloneRecord {
            clone_id: clone_id.clone(),
            owner_bot: owner.to_owned(),
            parent_channel: inherited.parent_channel.get(),
            thread_id: thread_id.get(),
            name: name.to_owned(),
            engine,
            model: model.clone(),
            planner: planner.clone(),
            effort: effort.clone(),
            fast: None,
            trust_domain,
            status: CloneStatus::Active,
            engine_sessions: engine_sessions.clone(),
            last_active_engine: (!engine_sessions.is_empty()).then_some(engine),
            cwd,
            add_dirs: inherited.add_dirs,
            system_prompt_file: inherited.system_prompt_file,
            sandbox: inherited.sandbox,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: now_epoch_secs(),
            archived_epoch: None,
            watermark: thread_id.get(),
            desktop_actor: desktop_actor.clone(),
            desktop_conversation,
            desktop_transcript_path,
            pending_fork,
            transport: effective_transport,
            mirror_desktop_turns,
            mirror_scope,
            desktop_delivery,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        ctx.clones.insert(rec.clone())?;
        if let Some(ref actor) = desktop_actor {
            sync_push_actor_state(ctx, actor);
        }
        if desktop_actor.is_none() {
            let _ = ctx.overrides.set_for_lanes(
                std::slice::from_ref(&clone_id),
                LaneRuntimeOverride {
                    engine: Some(engine),
                    model,
                    planner,
                    effort,
                    fast: None,
                    engine_sessions,
                    fresh_engines: std::collections::BTreeSet::new(),
                    last_active_engine: Some(engine),
                    updated_epoch: now_epoch_secs(),
                    ..LaneRuntimeOverride::default()
                },
            );
        }

        // Zero-token adopt: never kick off an empty AI turn on bind.
        Ok(json!({
            "ok": true,
            "mode": mode_label,
            "created_thread": created_thread,
            "clone": rec,
            "thread_url": crate::lane_runtime::discord_jump_url(ctx.daemon.config.guild, thread_id, thread_id),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

/// Toggle `desktop_delivery` (`pull` | `push`) for an active `desktop_actor` Clone Thread
/// with zero daemon restart.
pub(crate) fn handle_clone_desktop_delivery(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    delivery_raw: &str,
) -> Value {
    let res: Result<Value> = (|| {
        let mode = crate::daemon_config::DesktopDeliveryMode::parse(delivery_raw)
            .ok_or("bad_desktop_delivery")?;
        let (updated, actor) = {
            let mut state = ctx.clones.state.lock().map_err(|_| "clone_lock")?;
            let rec = state.clones.get_mut(clone_id).ok_or("clone_not_found")?;
            if rec.status != CloneStatus::Active {
                return Err("clone_archived");
            }
            let actor = rec
                .desktop_actor
                .clone()
                .ok_or("clone_delivery_requires_desktop_actor")?;
            if mode == crate::daemon_config::DesktopDeliveryMode::Push
                && effective_clone_desktop_conversation(&ctx.daemon, rec).is_none()
            {
                return Err("clone_missing_desktop_conversation");
            }
            rec.desktop_delivery = mode;
            let updated = rec.clone();
            ctx.clones.persist_locked(&state)?;
            (updated, actor)
        };
        sync_push_actor_state(ctx, &actor);
        Ok(json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "desktop_actor": actor,
            "desktop_delivery": updated.desktop_delivery.as_str(),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

/// Toggle `mirror_desktop_turns` (and optional `mirror_scope`) for an existing `desktop_actor` Clone Thread.
pub(crate) fn handle_clone_mirror(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    enabled: bool,
    scope_opt: Option<&str>,
) -> Value {
    let res: Result<Value> = (|| {
        let parsed_scope = match scope_opt {
            Some(raw) => {
                Some(crate::daemon_config::MirrorScope::parse(raw).ok_or("bad_mirror_scope")?)
            }
            None => None,
        };
        let mut state = ctx.clones.state.lock().map_err(|_| "clone_lock")?;
        let rec = state.clones.get_mut(clone_id).ok_or("clone_not_found")?;
        if (enabled || parsed_scope.is_some()) && rec.desktop_actor.is_none() {
            return Err("clone_mirror_requires_desktop_actor");
        }
        if enabled && is_restricted_shared_domain(&rec.trust_domain) {
            return Err("clone_domain_restricted");
        }
        rec.mirror_desktop_turns = enabled;
        if let Some(sc) = parsed_scope {
            rec.mirror_scope = sc;
        }
        let updated = rec.clone();
        ctx.clones.persist_locked(&state)?;
        Ok(json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "mirror_desktop_turns": updated.mirror_desktop_turns,
            "mirror_scope": updated.mirror_scope.as_str(),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

fn generate_handoff_summary_best_effort(
    ctx: &DesktopIpcContext,
    rec: &CloneRecord,
    prev_engine: ActiveEngine,
    seeded: &LaneRuntimeOverride,
) -> Option<String> {
    let sid = seeded
        .engine_sessions
        .get(prev_engine.as_str())
        .or_else(|| rec.engine_sessions.get(prev_engine.as_str()))
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let state_dir = clone_state_dir(&ctx.daemon, &rec.clone_id);
    if ensure_private_dir(&state_dir).is_err() {
        return None;
    }
    let prompt = "Produce a concise one-shot handoff summary (<= 2500 chars) for the next AI engine taking over this task. \
                  Cover strictly: (1) Goal & constraints, (2) Completed work & verified evidence, \
                  (3) Key decisions & dead ends avoided, (4) Modified files / current state, (5) Immediate next steps. \
                  Read-only: do NOT edit files or run mutating commands.";
    let running = Arc::new(AtomicBool::new(true));
    let running_wd = Arc::clone(&running);
    let _ = thread::Builder::new()
        .name("bb-handoff-sum-wd".to_owned())
        .spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(45);
            while running_wd.load(Ordering::Acquire) && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(200));
            }
            running_wd.store(false, Ordering::Release);
        });
    let check_running = || running.load(Ordering::Acquire);
    let out = match prev_engine {
        ActiveEngine::Codex => {
            let exe = engines::resolve_codex_executable(None);
            let model = seeded
                .model
                .as_deref()
                .or(rec.model.as_deref())
                .unwrap_or(DEFAULT_CODEX_MODEL);
            let effort = seeded
                .effort
                .as_deref()
                .or(rec.effort.as_deref())
                .unwrap_or(DEFAULT_CODEX_EFFORT);
            let spec = CodexTurnSpec {
                executable: &exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                codex_home: None,
                model,
                effort,
                fast: false,
                sandbox: true,
                restricted: false,
                session_id: Some(sid),
                fork_session: false,
            };
            engines::run_codex_turn(&spec, prompt, None, &check_running, || {})
                .ok()
                .map(|o| o.text)
        }
        ActiveEngine::Agy => {
            let route = synthesize_compiled_route(&ctx.daemon, rec)?;
            let bot_id = route.bot.bot;
            let (profile, worker, models) = fallback_agy_ids(&ctx.daemon, bot_id);
            let agy_exe = fallback_agy_executable(&ctx.daemon);
            let dynamic_models = ctx.model_catalog.all_agy_raw_ids();
            let thread_ch = Id::new(rec.thread_id)?;
            let synth_id = Id::new(now_epoch_secs().max(1) as u64)?;
            let spec = AgyTurnSpec {
                guild: ctx.daemon.config.guild,
                owner: ctx.daemon.config.owner,
                bot: bot_id,
                channel: thread_ch,
                profile,
                worker,
                conversation: sid,
                models: &models,
                executable: &agy_exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                system_prompt_file: None,
                sandbox: true,
                model_override: seeded.model.as_deref().or(rec.model.as_deref()),
                planner_override: seeded.planner.as_deref().or(rec.planner.as_deref()),
                effort_override: seeded.effort.as_deref().or(rec.effort.as_deref()),
                dynamic_models: &dynamic_models,
            };
            run_agy_turn_with_session(&spec, synth_id, prompt, false, None, &check_running, || {})
                .ok()
                .map(|(t, _)| t)
        }
        ActiveEngine::Grok => {
            let exe = engines::resolve_grok_executable(None);
            let model = seeded
                .model
                .as_deref()
                .or(rec.model.as_deref())
                .unwrap_or(DEFAULT_GROK_MODEL);
            let effort = seeded
                .effort
                .as_deref()
                .or(rec.effort.as_deref())
                .unwrap_or(DEFAULT_GROK_EFFORT);
            let spec = GrokTurnSpec {
                executable: &exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                model,
                effort,
                sandbox: true,
                restricted: false,
                session_id: Some(sid),
                fork_session: false,
            };
            engines::run_grok_turn(&spec, prompt, None, &check_running, || {})
                .ok()
                .map(|o| o.text)
        }
    };
    running.store(false, Ordering::Release);
    out.map(|t| t.trim().to_owned()).filter(|t| !t.is_empty())
}

#[cfg(test)]
pub(crate) fn handle_clone_switch(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    engine_raw: &str,
    model_opt: Option<&str>,
    effort_opt: Option<&str>,
) -> Value {
    handle_clone_switch_ex(
        ctx, clone_id, engine_raw, model_opt, effort_opt, None, false,
    )
}

pub(crate) fn handle_clone_switch_ex(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    engine_raw: &str,
    model_opt: Option<&str>,
    effort_opt: Option<&str>,
    handoff_text: Option<&str>,
    handoff_summary: bool,
) -> Value {
    let res: Result<Value> = (|| {
        let cid = clone_id.trim();
        let rec = ctx.clones.get(cid).ok_or("clone_not_found")?;
        if rec.status != CloneStatus::Active {
            return Err("clone_archived");
        }
        if rec.desktop_actor.is_some() {
            return Err("clone_desktop_proxy_unsupported");
        }
        let new_engine = ActiveEngine::parse(engine_raw).ok_or("clone_engine_invalid")?;
        if let Some(e) = effort_opt
            && !is_valid_effort(e)
        {
            return Err("clone_effort_invalid");
        }
        if new_engine == ActiveEngine::Grok
            && let Some(m) = model_opt
            && !crate::neon::is_allowed_grok_model(m.trim())
        {
            return Err("grok_model_not_allowed");
        }
        if new_engine == ActiveEngine::Agy
            && rec.transport == Some(crate::daemon_config::TransportMode::Persistent)
            && (model_opt.is_some() || effort_opt.is_some())
        {
            let catalog = ctx.model_catalog.cached_agy();
            let cur_ov = ctx.overrides.get(cid);
            let cur_m = cur_ov
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.model.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Agy)
                        .then_some(rec.model.as_deref())
                        .flatten()
                });
            let cur_p = cur_ov
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.planner.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Agy)
                        .then_some(rec.planner.as_deref())
                        .flatten()
                });
            if let Ok(resolved) = catalog.resolve_selection_in(
                model_opt,
                effort_opt,
                cur_m,
                cur_p,
                ctx.daemon.default_locale,
            ) && crate::neon::is_agy_orchestrator(&resolved.cli_model)
                && resolved.planner.as_deref()
                    != crate::neon::default_planner_for_agy_model(&resolved.cli_model)
            {
                return Err("acp_custom_orchestrator_planner_unsupported");
            }
        }
        let target = synthesize_compiled_route(&ctx.daemon, &rec).ok_or("clone_route_invalid")?;

        // Seed overrides store from persisted CloneRecord so switching a freshly
        // spawned/adopted Codex or Grok clone accurately preserves prev_engine and sessions.
        let mut seeded = ctx
            .overrides
            .get(cid)
            .unwrap_or_else(|| LaneRuntimeOverride {
                engine: Some(rec.engine),
                model: rec.model.clone(),
                planner: rec.planner.clone(),
                effort: rec.effort.clone(),
                fast: rec.fast,
                engine_sessions: rec.engine_sessions.clone(),
                fresh_engines: std::collections::BTreeSet::new(),
                last_active_engine: rec.last_active_engine,
                updated_epoch: now_epoch_secs(),
                ..LaneRuntimeOverride::default()
            });
        let mut dirty = ctx.overrides.get(cid).is_none();
        if seeded.engine.is_none() {
            seeded.engine = Some(rec.engine);
            dirty = true;
        }
        for (k, v) in &rec.engine_sessions {
            if !seeded.engine_sessions.contains_key(k) {
                seeded.engine_sessions.insert(k.clone(), v.clone());
                dirty = true;
            }
        }
        if dirty {
            ctx.overrides
                .set_for_lanes(&[cid.to_owned()], seeded.clone())
                .map_err(|_| "override_write_failed")?;
        }

        let prev_engine = seeded.engine.unwrap_or(rec.engine);
        let prev_model = seeded.model.clone().or_else(|| rec.model.clone());
        let prev_effort = seeded.effort.clone().or_else(|| rec.effort.clone());
        let in_flight = ctx.clones.is_in_flight(cid);
        let mut handoff_summary_saved = false;
        let mut handoff_summary_generated = false;
        if let Some(txt) = handoff_text.map(str::trim).filter(|s| !s.is_empty()) {
            engines::HandoffMemoryStore::save_summary(&ctx.daemon.config.state_dir, cid, txt)?;
            handoff_summary_saved = true;
        } else if handoff_summary
            && prev_engine != new_engine
            && !in_flight
            && let Some(summary) =
                generate_handoff_summary_best_effort(ctx, &rec, prev_engine, &seeded)
            && engines::HandoffMemoryStore::save_summary(
                &ctx.daemon.config.state_dir,
                cid,
                &summary,
            )
            .is_ok()
        {
            handoff_summary_saved = true;
            handoff_summary_generated = true;
        }
        let mut notices = Vec::new();
        let mut ir_fidelity: Option<super::super::ir::FidelityLevel> = None;
        let mut ir_events_count: Option<usize> = None;
        let mut ir_stripped_envelopes: Option<usize> = None;
        if prev_engine != new_engine {
            let prev_sid = seeded
                .engine_sessions
                .get(prev_engine.as_str())
                .map(String::as_str);
            let local_node = ctx
                .federation
                .as_ref()
                .map(|f| f.config.node_id.as_str())
                .unwrap_or("local");
            if !(rec.sandbox || crate::collab::is_restricted_shared_domain(&rec.trust_domain))
                && let Ok((manifest, evs)) = super::super::ir::build_and_persist_canonical_ir(
                    &super::super::ir::IrBuildInput {
                        state_dir: &ctx.daemon.config.state_dir,
                        actor_id: cid,
                        display_name: &rec.name,
                        owner_bot: &rec.owner_bot,
                        trust_domain: &rec.trust_domain,
                        source_node: local_node,
                        source_engine: prev_engine,
                        source_session_id: prev_sid,
                        target_engine: new_engine,
                        target_node: local_node,
                        model: model_opt.or(prev_model.as_deref()),
                        effort: effort_opt.or(prev_effort.as_deref()),
                        transport: rec.transport.map(|t| t.as_str()),
                        cwd: &rec.cwd,
                        codex_home: None,
                        system_prompt_file: rec.system_prompt_file.as_deref(),
                        initial_brief: rec.initial_brief.as_deref(),
                        fencing_epoch: rec.fencing_epoch,
                        restricted_or_sandbox: false,
                        explicit_transcript: None,
                    },
                )
            {
                ir_fidelity = Some(manifest.fidelity);
                ir_events_count = Some(evs.len());
                ir_stripped_envelopes = Some(manifest.stripped_handoff_envelopes);
                ctx.clones.set_pending_ir_hydration(cid, true);
            }
            ctx.session_pool.evict_scope_if_idle(cid);
            notices.push(super::super::slash_model::apply_engine_switch(
                &ctx.daemon,
                &target,
                &ctx.overrides,
                in_flight,
                new_engine,
            ));
            if let Some(fid) = ir_fidelity {
                let loc = ctx.daemon.default_locale;
                notices.push(format!(
                    "{}: {} — {}",
                    loc.pick("Fidelity", "保真等级"),
                    fid.badge(loc),
                    fid.explanation(loc)
                ));
            }
        }
        if model_opt.is_some() || effort_opt.is_some() {
            let catalog = ctx.model_catalog.cached_agy();
            notices.push(super::super::slash_model::apply_model_command(
                &ctx.daemon,
                &target,
                &ctx.overrides,
                &catalog,
                in_flight,
                model_opt,
                effort_opt,
                None,
            ));
        }
        if notices.is_empty() {
            notices.push(format!(
                "当前已处于 {} {} 引擎。",
                new_engine.icon(),
                new_engine.display_name()
            ));
        }
        ctx.clones
            .sync_override_from_slash(cid, ctx.overrides.get(cid))?;
        let updated = ctx.clones.get(cid).ok_or("clone_not_found")?;
        if prev_engine != new_engine || model_opt.is_some() || effort_opt.is_some() {
            let expected_label = updated.model.as_deref().and_then(|m| {
                super::super::model_badge::format_headless_badge_model(
                    updated.engine,
                    m,
                    updated.planner.as_deref(),
                    updated.effort.as_deref(),
                )
            });
            super::super::model_badge::record_intentional_switch(
                &format!("clone:{cid}"),
                expected_label.as_deref(),
            );
        }
        Ok(json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "previous_engine": prev_engine.as_str(),
            "previous_model": prev_model,
            "previous_effort": prev_effort,
            "engine": updated.engine.as_str(),
            "model": updated.model,
            "planner": updated.planner,
            "effort": updated.effort,
            "engine_sessions": updated.engine_sessions,
            "in_flight": in_flight,
            "effective_on": if in_flight { "next_turn" } else { "immediate" },
            "handoff_summary_saved": handoff_summary_saved,
            "handoff_summary_generated": handoff_summary_generated,
            "fidelity": ir_fidelity.map(super::super::ir::FidelityLevel::as_str),
            "fidelity_badge": ir_fidelity.map(|f| f.badge(ctx.daemon.default_locale)),
            "fidelity_notice": ir_fidelity.map(|f| f.explanation(ctx.daemon.default_locale)),
            "ir_events": ir_events_count,
            "ir_stripped_envelopes": ir_stripped_envelopes,
            "notice": notices.join("\n"),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_clone_transport(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    transport_raw: &str,
) -> Value {
    let res: Result<Value> = (|| {
        let cid = clone_id.trim();
        let mode =
            crate::daemon_config::TransportMode::parse(transport_raw).ok_or("bad_transport")?;
        let in_flight = ctx.clones.is_in_flight(cid);
        let updated = ctx.clones.set_transport(cid, mode)?;
        if mode == crate::daemon_config::TransportMode::OneShot {
            ctx.session_pool.evict_scope_if_idle(cid);
        }
        Ok(json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "transport": mode.as_str(),
            "in_flight": in_flight,
            "effective_on": if in_flight { "next_turn" } else { "immediate" },
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

// Keep unused imports clean in case of feature/test builds.
#[allow(dead_code)]
fn _keep_lane_ctx(_: &LaneContext) {}
