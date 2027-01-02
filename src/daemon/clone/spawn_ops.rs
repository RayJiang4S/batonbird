use super::super::desktop_ipc::DesktopIpcContext;
use super::super::engines::ActiveEngine;
use super::super::engines::DEFAULT_CODEX_EFFORT;
use super::super::engines::DEFAULT_CODEX_MODEL;
use super::super::engines::DEFAULT_GROK_EFFORT;
use super::super::engines::DEFAULT_GROK_MODEL;
use super::super::overrides::LaneRuntimeOverride;
use super::DEFAULT_THREAD_AUTO_ARCHIVE_MINS;
use super::context::effective_clone_desktop_conversation_with_overrides;
use super::context::inherit_owner_context;
use super::context::resolve_actor_conversation_with_overrides;
use super::context::sync_push_actor_state;
use super::is_valid_auto_archive_mins;
use super::registry::CloneRecord;
use super::registry::CloneStatus;
use super::registry::clone_name_warnings_for;
use super::registry::resolve_clone_transport;
use super::strip_archived_title_prefix;
use super::sync_archive::archive_and_rename_thread;
use super::turn_exec::CloneTurnNotifyMode;
use super::turn_exec::execute_clone_turn;
use crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;
use crate::lane_runtime::Result;
use crate::live_trace::now_epoch_secs;
use crate::neon::MODEL;
use crate::neon::default_planner_for_agy_model;
use crate::neon::is_valid_effort;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroU64 as Id;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

pub(super) fn add_owner_to_clone_thread(
    api: &DiscordPreview,
    thread_id: Id,
    owner_id: Id,
    op: &str,
) {
    if let Err(err) = api.add_thread_member(thread_id, owner_id) {
        let _ = super::super::emit(json!({
            "clone_thread_member_warn": true,
            "op": op,
            "thread_id": thread_id.get(),
            "owner": owner_id.get(),
            "error": err,
        }));
    }
}

pub(super) fn sync_desktop_conversation_annotations_async(
    ctx: &Arc<DesktopIpcContext>,
    rec: &CloneRecord,
    title: Option<String>,
    archived: Option<bool>,
) {
    if rec.desktop_actor.is_none() || (title.is_none() && archived.is_none()) {
        return;
    }
    let Some(hub) = ctx.hub.as_ref().cloned() else {
        return;
    };
    if !hub.is_sidecar_healthy() {
        return;
    }
    let Some(conversation_id) =
        effective_clone_desktop_conversation_with_overrides(&ctx.daemon, Some(&ctx.overrides), rec)
    else {
        return;
    };
    let clone_id = rec.clone_id.clone();
    let _ = thread::Builder::new()
        .name(format!("desktop-sync-{clone_id}"))
        .spawn(move || {
            let cmd = crate::desktop_pull::SidecarCommandKind::UpdateConversation {
                conversation_id: conversation_id.clone(),
                title,
                archived,
            };
            match hub.execute_sidecar_command(cmd, Duration::from_secs(10)) {
                Ok(_) => {
                    let _ = super::super::emit(json!({
                        "desktop_conv_sync_ok": clone_id,
                        "conversation_id": conversation_id,
                    }));
                }
                Err(err) => {
                    let _ = super::super::emit(json!({
                        "desktop_conv_sync_warn": clone_id,
                        "conversation_id": conversation_id,
                        "error": err,
                    }));
                }
            }
        });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_clone_spawn(
    ctx: &Arc<DesktopIpcContext>,
    owner: &str,
    name: &str,
    engine_raw: &str,
    model_opt: Option<&str>,
    effort_opt: Option<&str>,
    auto_archive_mins_opt: Option<u32>,
    transport_opt: Option<&str>,
    desktop: bool,
    project_id_opt: Option<&str>,
    mirror_desktop_turns: bool,
    mirror_scope_opt: Option<&str>,
    brief: &str,
) -> Value {
    let res: Result<Value> = (|| {
        let owner = owner.trim();
        let name = strip_archived_title_prefix(name);
        let brief = brief.trim();
        if name.is_empty() || name.chars().count() > 100 || name.chars().any(char::is_control) {
            return Err("clone_name_invalid");
        }
        if brief.is_empty() {
            return Err("missing_brief");
        }
        let auto_archive_mins = match auto_archive_mins_opt {
            Some(v) if !is_valid_auto_archive_mins(v) => return Err("bad_auto_archive"),
            Some(v) => v,
            None => DEFAULT_THREAD_AUTO_ARCHIVE_MINS,
        };
        if desktop {
            if effort_opt.is_some() || transport_opt.is_some() {
                return Err("desktop_spawn_flag_conflict");
            }
            let mirror_scope = match mirror_scope_opt {
                Some(raw) => {
                    crate::daemon_config::MirrorScope::parse(raw).ok_or("bad_mirror_scope")?
                }
                None => crate::daemon_config::MirrorScope::default(),
            };
            let clean_project_opt = match project_id_opt.map(str::trim).filter(|s| !s.is_empty()) {
                Some(pid) => {
                    if pid.len() > 128 || pid.chars().any(char::is_control) {
                        return Err("bad_project_id");
                    }
                    Some(pid.to_owned())
                }
                None => None,
            };
            let inherited = inherit_owner_context(&ctx.daemon, owner)?;
            let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
            if !hub.is_sidecar_healthy() {
                return Err("sidecar_offline");
            }
            let api = ctx
                .clients
                .get(owner)
                .cloned()
                .ok_or("clone_owner_offline")?;

            // Inherit projectId / environmentId from owner's desktop conversation when omitted.
            let (project_id, environment_id) = if let Some(pid) = clean_project_opt {
                (Some(pid), None)
            } else if let Some(owner_conv) = resolve_actor_conversation_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                owner,
                None,
                None,
            ) {
                match hub.execute_sidecar_command(
                    crate::desktop_pull::SidecarCommandKind::GetConversation {
                        conversation_id: owner_conv,
                    },
                    Duration::from_secs(6),
                ) {
                    Ok(info) => (
                        info.get("project_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned),
                        info.get("environment_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned),
                    ),
                    Err(_) => (None, None),
                }
            } else {
                (None, None)
            };

            let clone_id = ctx.clones.generate_clone_id(&ctx.daemon, owner);
            let thread_id = api
                .create_thread(inherited.parent_channel, &name, auto_archive_mins)
                .ok_or("discord_thread_create_failed")?;
            add_owner_to_clone_thread(&api, thread_id, ctx.daemon.config.owner, "spawn");

            let owner_label = ctx.daemon.actor_display_name(owner);
            let intro = match ctx.daemon.default_locale {
                crate::i18n::Locale::En => format!(
                    "-# 🧬 Desktop clone spawned · `{clone_id}` · owner {owner_label} · desktop_push\n**Brief**\n{brief}"
                ),
                crate::i18n::Locale::ZhCn => format!(
                    "-# 🧬 桌面分身已孵化 · `{clone_id}` · 归属 {owner_label} · desktop_push\n**派单背景**\n{brief}"
                ),
            };
            let first_msg = api.send_standalone_segment(
                thread_id,
                &intro,
                FLAG_SUPPRESS_NOTIFICATIONS,
                None,
                &[],
            );
            let trigger_id = first_msg.map(Id::get).unwrap_or(thread_id.get());

            // Finding #2 invariant: CreateConversation MUST carry a non-empty prompt so
            // subsequent agentapi send-message (without --as-user) wakes the session reliably.
            let bootstrap_prompt = format!(
                "{} | kind=clone_spawn | clone={clone_id} | owner={owner} | thread={thread_id}]\n\
You are BatonBird desktop clone `{clone_id}` (owner `{owner}`, Discord thread `{thread_id}`). \
Delivery mode is `desktop_push`: reply via `batonbird send {clone_id} --stdin` or \
`batonbird reply {clone_id} --reply-to <msg_id> --stdin`, and finish turns directly without running `batonbird wait`.\n\n\
**Brief**\n{brief}",
                super::super::sidecar::BOOTSTRAP_PROMPT_MARKER
            );
            let created = match hub.execute_sidecar_command(
                crate::desktop_pull::SidecarCommandKind::CreateConversation {
                    project_id: project_id.clone(),
                    environment_id: environment_id.clone(),
                    title: Some(name.clone()),
                    tags: vec![
                        "batonbird".to_owned(),
                        format!("owner:{owner}"),
                        format!("clone:{clone_id}"),
                    ],
                    model: model_opt.map(str::to_owned),
                    prompt: bootstrap_prompt,
                },
                Duration::from_secs(25),
            ) {
                Ok(v) => v,
                Err(_) => {
                    let _ = archive_and_rename_thread(&api, thread_id, &name, None);
                    return Err("desktop_conversation_create_failed");
                }
            };
            let conv_id = created
                .get("conversation_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| crate::neon::NeonRoot::valid_id(s))
                .ok_or("desktop_conversation_create_failed")?
                .to_owned();
            let resolved_project_id = created
                .get("project_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or(project_id);
            let desktop_transcript_path = crate::platform::paths::user_home_dir().and_then(|h| {
                super::super::context_tokens::agy_desktop_transcript_path(&h, &conv_id)
            });
            let q_dir = ctx.daemon.config.state_dir.join("queues").join(&clone_id);
            hub.ensure_queue(&clone_id, &q_dir)?;

            let initial_brief = Some(crate::live_trace::redact_and_clip(
                brief,
                Some(&inherited.cwd),
                1500,
            ));
            let rec = CloneRecord {
                clone_id: clone_id.clone(),
                owner_bot: owner.to_owned(),
                parent_channel: inherited.parent_channel.get(),
                thread_id: thread_id.get(),
                name: name.to_owned(),
                engine: ActiveEngine::Agy,
                model: model_opt.map(str::to_owned),
                planner: None,
                effort: None,
                fast: None,
                trust_domain: inherited.trust_domain,
                status: CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: inherited.cwd,
                add_dirs: inherited.add_dirs,
                system_prompt_file: inherited.system_prompt_file,
                sandbox: inherited.sandbox,
                linked_clones: BTreeSet::new(),
                linked_roots: BTreeSet::new(),
                created_epoch: now_epoch_secs(),
                archived_epoch: None,
                watermark: trigger_id,
                desktop_actor: Some(clone_id.clone()),
                desktop_conversation: Some(conv_id.clone()),
                desktop_transcript_path,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns,
                mirror_scope,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Push,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            };
            ctx.clones.insert(rec.clone())?;
            sync_push_actor_state(ctx, &clone_id);
            hub.notify_sidecar();
            let name_warnings = clone_name_warnings_for(ctx, &rec);
            let mut resp = json!({
                "ok": true,
                "mode": "desktop_push",
                "clone": rec,
                "conversation_id": conv_id,
                "project_id": resolved_project_id,
                "thread_url": crate::lane_runtime::discord_jump_url(ctx.daemon.config.guild, thread_id, thread_id),
            });
            if !name_warnings.is_empty() {
                resp["name_warnings"] = json!(name_warnings);
            }
            return Ok(resp);
        }
        let explicit_transport = match transport_opt {
            Some(raw) => {
                Some(crate::daemon_config::TransportMode::parse(raw).ok_or("bad_transport")?)
            }
            None => None,
        };
        let engine = ActiveEngine::parse(engine_raw).ok_or("clone_engine_invalid")?;
        let transport = resolve_clone_transport(engine, false, explicit_transport);
        if let Some(e) = effort_opt
            && !is_valid_effort(e)
        {
            return Err("clone_effort_invalid");
        }
        if engine == ActiveEngine::Grok
            && let Some(m) = model_opt
            && !crate::neon::is_allowed_grok_model(m.trim())
        {
            return Err("grok_model_not_allowed");
        }
        let inherited = inherit_owner_context(&ctx.daemon, owner)?;
        let api = ctx
            .clients
            .get(owner)
            .cloned()
            .ok_or("clone_owner_offline")?;
        let thread_id = api
            .create_thread(inherited.parent_channel, &name, auto_archive_mins)
            .ok_or("discord_thread_create_failed")?;
        add_owner_to_clone_thread(&api, thread_id, ctx.daemon.config.owner, "spawn");
        let clone_id = ctx.clones.generate_clone_id(&ctx.daemon, owner);
        let (model, planner, effort) = match engine {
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
        let initial_brief = Some(crate::live_trace::redact_and_clip(
            brief,
            Some(&inherited.cwd),
            1500,
        ));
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
            trust_domain: inherited.trust_domain,
            status: CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: inherited.cwd,
            add_dirs: inherited.add_dirs,
            system_prompt_file: inherited.system_prompt_file,
            sandbox: inherited.sandbox,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: now_epoch_secs(),
            archived_epoch: None,
            watermark: thread_id.get(),
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::default(),
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        ctx.clones.insert(rec.clone())?;
        let differs_from_agy_baseline = engine != ActiveEngine::Agy
            || model.as_deref() != Some(MODEL)
            || planner.as_deref() != default_planner_for_agy_model(MODEL)
            || effort.is_some();
        if differs_from_agy_baseline {
            let _ = ctx.overrides.set_for_lanes(
                std::slice::from_ref(&clone_id),
                LaneRuntimeOverride {
                    engine: Some(engine),
                    model,
                    planner,
                    effort,
                    fast: None,
                    engine_sessions: BTreeMap::new(),
                    fresh_engines: std::collections::BTreeSet::new(),
                    last_active_engine: None,
                    updated_epoch: now_epoch_secs(),
                    ..LaneRuntimeOverride::default()
                },
            );
        }

        let owner_label = ctx.daemon.actor_display_name(owner);
        let intro = match ctx.daemon.default_locale {
            crate::i18n::Locale::En => format!(
                "-# 🧬 Clone spawned · `{clone_id}` · owner {owner_label} · {} {}\n**Brief**\n{brief}",
                engine.icon(),
                engine.display_name(),
            ),
            crate::i18n::Locale::ZhCn => format!(
                "-# 🧬 分身已孵化 · `{clone_id}` · 归属 {owner_label} · {} {}\n**派单背景**\n{brief}",
                engine.icon(),
                engine.display_name(),
            ),
        };
        let first_msg =
            api.send_standalone_segment(thread_id, &intro, FLAG_SUPPRESS_NOTIFICATIONS, None, &[]);
        let trigger_id = first_msg.map(Id::get).unwrap_or(thread_id.get());
        ctx.clones.update_watermark(&clone_id, trigger_id);

        // Kick off first isolated execution turn visibly in the new Thread.
        let daemon_bg = Arc::clone(&ctx.daemon);
        let clones_bg = Arc::clone(&ctx.clones);
        let conv_bg = Arc::clone(&ctx.conv_locks);
        let ov_bg = Arc::clone(&ctx.overrides);
        let cat_bg = Arc::clone(&ctx.model_catalog);
        let sp_bg = Arc::clone(&ctx.session_pool);
        let live_bg = Arc::clone(&ctx.live);
        let cid_bg = clone_id.clone();
        let brief_bg = brief.to_owned();
        let hdr_bg = match ctx.daemon.default_locale {
            crate::i18n::Locale::En => format!("-# From {owner_label} · dispatch"),
            crate::i18n::Locale::ZhCn => format!("-# 来自 {owner_label} 派单"),
        };
        let _ = thread::Builder::new()
            .name(format!("clone-spawn-{clone_id}"))
            .spawn(move || {
                let _ = execute_clone_turn(
                    &daemon_bg,
                    &clones_bg,
                    &api,
                    &conv_bg,
                    &ov_bg,
                    &cat_bg,
                    &sp_bg,
                    &live_bg,
                    &cid_bg,
                    trigger_id,
                    &brief_bg,
                    Some(hdr_bg),
                    CloneTurnNotifyMode::BackgroundSilent {
                        alert_owner_on_failure: true,
                    },
                );
            });

        let name_warnings = clone_name_warnings_for(ctx, &rec);
        let mut resp = json!({
            "ok": true,
            "clone": rec,
            "thread_url": crate::lane_runtime::discord_jump_url(ctx.daemon.config.guild, thread_id, thread_id),
        });
        if !name_warnings.is_empty() {
            resp["name_warnings"] = json!(name_warnings);
        }
        Ok(resp)
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_clone_list(
    ctx: &DesktopIpcContext,
    owner_filter: Option<&str>,
    include_archived: bool,
) -> Value {
    let clones = ctx.clones.list(owner_filter, include_archived);
    json!({
        "ok": true,
        "count": clones.len(),
        "clones": clones,
    })
}

pub(crate) fn handle_clone_link(ctx: &DesktopIpcContext, clone_a: &str, clone_b: &str) -> Value {
    ctx.clones
        .link_peer(&ctx.daemon, clone_a.trim(), clone_b.trim())
        .map(|_| {
            json!({
                "ok": true,
                "linked": [clone_a.trim(), clone_b.trim()],
            })
        })
        .unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_clone_unlink(ctx: &DesktopIpcContext, clone_a: &str, clone_b: &str) -> Value {
    ctx.clones
        .unlink(clone_a.trim(), clone_b.trim())
        .map(|removed| {
            json!({
                "ok": true,
                "unlinked": [clone_a.trim(), clone_b.trim()],
                "removed": removed,
            })
        })
        .unwrap_or_else(|e| json!({"ok": false, "error": e}))
}
