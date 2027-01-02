use super::super::desktop_ipc::DesktopIpcContext;
use super::MAX_CLONE_ID_LEN;
use super::PLACEHOLDER_AGY_CONV_ID;
use super::registry::CloneRecord;
use super::registry::CloneRegistry;
use super::registry::CloneStatus;
use crate::collab::is_restricted_shared_domain;
use crate::daemon_config::CompiledRoute;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::daemon_config::LaneMode;
use crate::daemon_config::RouteSpec;
use crate::daemon_config::RouteSurfaceSpec;
use crate::daemon_config::ValidatedDaemon;
use crate::lane_runtime::InboundMessage;
use crate::lane_runtime::InboundOrigin;
use crate::lane_runtime::Result;
use crate::lane_runtime::verify_explicit_bot_mention;
use crate::neon::MODEL;
use crate::neon::PLANNER;
use serde_json::Value;
use std::num::NonZeroU64 as Id;
use std::path::Path;
use std::path::PathBuf;

pub struct InheritedCloneContext {
    pub parent_channel: Id,
    pub trust_domain: String,
    pub cwd: PathBuf,
    pub add_dirs: Vec<PathBuf>,
    pub system_prompt_file: Option<PathBuf>,
    pub sandbox: bool,
    pub agy_executable: PathBuf,
    pub profile: Id,
    pub worker: Id,
    pub models: Vec<String>,
}

pub(crate) fn fallback_agy_executable(daemon: &ValidatedDaemon) -> PathBuf {
    if let Some(exe) = daemon.config.quota.agy_executable.clone()
        && exe.is_file()
    {
        return exe;
    }
    if let Some(exe) = daemon.routes.iter().find_map(|r| match &r.spec.runtime {
        DaemonRuntimeSpec::Agy { executable, .. } => Some(executable.clone()),
        _ => None,
    }) {
        return exe;
    }
    crate::platform::paths::find_agy_binary().unwrap_or_else(|| PathBuf::from("agy"))
}

pub(crate) fn fallback_agy_ids(
    daemon: &ValidatedDaemon,
    owner_bot_id: Id,
) -> (Id, Id, Vec<String>) {
    if let Some((profile, worker, models)) =
        daemon.routes.iter().find_map(|r| match &r.spec.runtime {
            DaemonRuntimeSpec::Agy {
                profile,
                worker,
                models,
                ..
            } => Some((*profile, *worker, models.clone())),
            _ => None,
        })
    {
        return (profile, worker, models);
    }
    (
        owner_bot_id,
        Id::MIN,
        vec![MODEL.to_owned(), PLANNER.to_owned()],
    )
}

pub fn inherit_owner_context(
    daemon: &ValidatedDaemon,
    owner_bot: &str,
) -> Result<InheritedCloneContext> {
    let route = daemon
        .routes
        .iter()
        .find(|r| {
            r.spec.mode.is_live()
                && r.bot.actor_key == owner_bot
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
        })
        .ok_or("clone_owner_unknown")?;
    if is_restricted_shared_domain(&route.spec.trust_domain) {
        return Err("clone_domain_restricted");
    }
    let agy_executable = fallback_agy_executable(daemon);
    let (fb_profile, fb_worker, fb_models) = fallback_agy_ids(daemon, route.bot.bot);
    match &route.spec.runtime {
        DaemonRuntimeSpec::Agy {
            cwd,
            executable,
            profile,
            worker,
            models,
            add_dirs,
            system_prompt_file,
            sandbox,
            ..
        } => Ok(InheritedCloneContext {
            parent_channel: route.spec.channel,
            trust_domain: route.spec.trust_domain.clone(),
            cwd: cwd.clone(),
            add_dirs: add_dirs.clone(),
            system_prompt_file: system_prompt_file.clone(),
            sandbox: *sandbox,
            agy_executable: executable.clone(),
            profile: *profile,
            worker: *worker,
            models: models.clone(),
        }),
        DaemonRuntimeSpec::Codex { cwd, .. } => Ok(InheritedCloneContext {
            parent_channel: route.spec.channel,
            trust_domain: route.spec.trust_domain.clone(),
            cwd: cwd.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            agy_executable,
            profile: fb_profile,
            worker: fb_worker,
            models: fb_models,
        }),
        DaemonRuntimeSpec::DesktopPull { workspace_root, .. } => {
            let cwd = workspace_root
                .clone()
                .filter(|p| p.is_dir())
                .or_else(crate::platform::paths::user_home_dir)
                .unwrap_or_else(std::env::temp_dir);
            let sys_rules = cwd.join("SYSTEM_RULES.md");
            Ok(InheritedCloneContext {
                parent_channel: route.spec.channel,
                trust_domain: route.spec.trust_domain.clone(),
                cwd,
                add_dirs: Vec::new(),
                system_prompt_file: sys_rules.is_file().then_some(sys_rules),
                sandbox: false,
                agy_executable,
                profile: fb_profile,
                worker: fb_worker,
                models: fb_models,
            })
        }
    }
}

pub(super) fn is_valid_dynamic_desktop_actor(actor: &str) -> bool {
    let b = actor.as_bytes();
    !b.is_empty()
        && b.len() <= MAX_CLONE_ID_LEN
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-' || *c == b'_')
}

pub(crate) fn resolve_clone_desktop_meta(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> Option<(PathBuf, Option<PathBuf>, Option<PathBuf>)> {
    resolve_clone_desktop_meta_with_overrides(daemon, None, rec)
}

pub(crate) fn resolve_clone_desktop_meta_with_overrides(
    daemon: &ValidatedDaemon,
    overrides: Option<&super::super::overrides::RuntimeOverridesStore>,
    rec: &CloneRecord,
) -> Option<(PathBuf, Option<PathBuf>, Option<PathBuf>)> {
    let actor = rec.desktop_actor.as_deref()?;
    if let Some((q, tp, ws)) = resolve_desktop_actor_meta(daemon, actor) {
        let ov_tp = overrides.and_then(|store| {
            if let Some(lp) = daemon.hot_local_peer(actor).filter(|p| p.enabled) {
                let ov = store.get(&super::super::overrides::local_peer_override_key(actor));
                return ov
                    .as_ref()
                    .filter(|o| o.desktop_conversation.is_some())
                    .and_then(|o| {
                        super::super::overrides::effective_local_peer_desktop_transcript_path(
                            &lp,
                            Some(o),
                        )
                    });
            }
            daemon.routes.iter().find_map(|r| {
                if !r.spec.mode.is_live() || r.bot.actor_key != actor {
                    return None;
                }
                let ov = store.get(&r.spec.lane_key)?;
                ov.desktop_conversation.as_ref()?;
                super::super::overrides::effective_route_desktop_transcript_path(r, Some(&ov))
            })
        });
        return Some((
            q,
            rec.desktop_transcript_path.clone().or(ov_tp).or(tp),
            ws.or_else(|| Some(rec.cwd.clone())),
        ));
    }
    let fallback_tp = rec.desktop_transcript_path.clone().or_else(|| {
        let conv = rec.desktop_conversation.as_deref()?;
        let home = crate::platform::paths::user_home_dir()?;
        super::super::context_tokens::agy_desktop_transcript_path(&home, conv)
    });
    Some((
        daemon.config.state_dir.join("queues").join(actor),
        fallback_tp,
        Some(rec.cwd.clone()),
    ))
}

pub(crate) fn resolve_actor_conversation(
    daemon: &ValidatedDaemon,
    actor: &str,
    explicit_conv: Option<&str>,
    explicit_transcript: Option<&Path>,
) -> Option<String> {
    resolve_actor_conversation_with_overrides(
        daemon,
        None,
        actor,
        explicit_conv,
        explicit_transcript,
    )
}

pub(crate) fn resolve_actor_conversation_with_overrides(
    daemon: &ValidatedDaemon,
    overrides: Option<&super::super::overrides::RuntimeOverridesStore>,
    actor: &str,
    explicit_conv: Option<&str>,
    explicit_transcript: Option<&Path>,
) -> Option<String> {
    if let Some(conv) = explicit_conv.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(conv.to_owned());
    }
    if let Some(tp) = explicit_transcript
        && let Some(conv) = crate::daemon_config::extract_conversation_id_from_transcript_path(tp)
    {
        return Some(conv);
    }
    if let Some(lp) = daemon.hot_local_peer(actor)
        && lp.enabled
    {
        let ov =
            overrides.and_then(|s| s.get(&super::super::overrides::local_peer_override_key(actor)));
        if let Some(conv) =
            super::super::overrides::effective_local_peer_desktop_conversation(&lp, ov.as_ref())
        {
            return Some(conv);
        }
    }
    daemon.routes.iter().find_map(|r| {
        if !r.spec.mode.is_live() || r.bot.actor_key != actor {
            return None;
        }
        let ov = overrides.and_then(|s| s.get(&r.spec.lane_key));
        super::super::overrides::effective_route_desktop_conversation(r, ov.as_ref())
    })
}

pub(crate) fn effective_clone_desktop_conversation(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> Option<String> {
    effective_clone_desktop_conversation_with_overrides(daemon, None, rec)
}

pub(crate) fn effective_clone_desktop_conversation_with_overrides(
    daemon: &ValidatedDaemon,
    overrides: Option<&super::super::overrides::RuntimeOverridesStore>,
    rec: &CloneRecord,
) -> Option<String> {
    let actor = rec.desktop_actor.as_deref()?;
    resolve_actor_conversation_with_overrides(
        daemon,
        overrides,
        actor,
        rec.desktop_conversation.as_deref(),
        rec.desktop_transcript_path.as_deref(),
    )
}

pub(crate) fn effective_clone_desktop_delivery(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> crate::daemon_config::DesktopDeliveryMode {
    use crate::daemon_config::DesktopDeliveryMode;
    let Some(actor) = rec.desktop_actor.as_deref() else {
        return rec.desktop_delivery;
    };
    if let Some(ov) = daemon.ephemeral_delivery(actor) {
        return ov;
    }
    if rec.desktop_delivery == DesktopDeliveryMode::Push {
        return DesktopDeliveryMode::Push;
    }
    if daemon
        .hot_local_peer(actor)
        .is_some_and(|lp| lp.enabled && lp.delivery == DesktopDeliveryMode::Push)
    {
        return DesktopDeliveryMode::Push;
    }
    if daemon.routes.iter().any(|r| {
        r.spec.mode == crate::daemon_config::LaneMode::Active
            && r.bot.actor_key == actor
            && matches!(
                r.spec.runtime,
                DaemonRuntimeSpec::DesktopPull { delivery, .. }
                    if daemon.effective_route_delivery(&r.spec.lane_key, actor, delivery)
                        == DesktopDeliveryMode::Push
            )
    }) {
        return DesktopDeliveryMode::Push;
    }
    DesktopDeliveryMode::Pull
}

pub(crate) fn effective_clone_desktop_reply_mode(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> crate::daemon_config::DesktopReplyMode {
    use crate::daemon_config::DesktopReplyMode;
    if crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
        return DesktopReplyMode::Manual;
    }
    if rec.desktop_reply_mode == DesktopReplyMode::Auto {
        return DesktopReplyMode::Auto;
    }
    if let Some(actor) = rec.desktop_actor.as_deref()
        && daemon
            .hot_local_peer(actor)
            .is_some_and(|lp| lp.enabled && lp.desktop_reply_mode == DesktopReplyMode::Auto)
    {
        return DesktopReplyMode::Auto;
    }
    DesktopReplyMode::Manual
}

fn actor_has_active_push_source(ctx: &DesktopIpcContext, actor: &str) -> bool {
    use crate::daemon_config::DesktopDeliveryMode;
    if let Some(ov) = ctx.daemon.ephemeral_delivery(actor) {
        return ov == DesktopDeliveryMode::Push;
    }
    if ctx.daemon.routes.iter().any(|r| {
        r.spec.mode == crate::daemon_config::LaneMode::Active
            && r.bot.actor_key == actor
            && matches!(
                r.spec.runtime,
                DaemonRuntimeSpec::DesktopPull { delivery, .. }
                    if ctx.daemon.effective_route_delivery(&r.spec.lane_key, actor, delivery)
                        == DesktopDeliveryMode::Push
            )
    }) {
        return true;
    }
    if ctx
        .daemon
        .hot_local_peer(actor)
        .is_some_and(|lp| lp.enabled && lp.delivery == DesktopDeliveryMode::Push)
    {
        return true;
    }
    ctx.clones
        .find_active_by_desktop_actor(actor)
        .into_iter()
        .any(|c| c.desktop_delivery == DesktopDeliveryMode::Push)
}

pub(crate) fn sync_push_actor_state(ctx: &DesktopIpcContext, actor: &str) {
    if let Some(hub) = ctx.hub.as_ref() {
        hub.set_push_actor(actor, actor_has_active_push_source(ctx, actor));
    }
}

pub(crate) fn resolve_desktop_actor_meta(
    daemon: &ValidatedDaemon,
    actor: &str,
) -> Option<(PathBuf, Option<PathBuf>, Option<PathBuf>)> {
    if let Some(lp) = daemon.hot_local_peer(actor)
        && lp.enabled
    {
        return Some((
            lp.queue_dir.clone(),
            lp.transcript_path.clone(),
            lp.workspace_root.clone(),
        ));
    }
    daemon.routes.iter().find_map(|r| {
        if !r.spec.mode.is_live() || r.bot.actor_key != actor {
            return None;
        }
        match &r.spec.runtime {
            DaemonRuntimeSpec::DesktopPull {
                queue_dir,
                transcript_path,
                workspace_root,
                ..
            } => Some((
                queue_dir.clone(),
                transcript_path.clone(),
                workspace_root.clone(),
            )),
            _ => None,
        }
    })
}

/// Build a synthetic `CompiledRoute` so existing `/status`, `/model`, and `/stop`
/// handlers work unchanged inside Clone Threads.
pub fn synthesize_compiled_route(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> Option<CompiledRoute> {
    let mut bot = daemon.bots.get(&rec.owner_bot)?.clone();
    bot.display_name = Some(format!("🧬 {}", rec.name));
    let thread_id = Id::new(rec.thread_id)?;
    let runtime = if let Some(ref actor) = rec.desktop_actor {
        let (queue_dir, transcript_path, ws_opt) = resolve_clone_desktop_meta(daemon, rec)
            .unwrap_or_else(|| {
                (
                    daemon.config.state_dir.join("queues").join(actor),
                    None,
                    Some(rec.cwd.clone()),
                )
            });
        DaemonRuntimeSpec::DesktopPull {
            queue_dir,
            conversation: rec
                .desktop_conversation
                .clone()
                .unwrap_or_else(|| actor.clone()),
            transcript_path,
            workspace_root: ws_opt.or_else(|| Some(rec.cwd.clone())),
            offline_notice_delay_secs: None,
            mirror_desktop_turns: rec.mirror_desktop_turns,
            mirror_scope: rec.mirror_scope,
            delivery: rec.desktop_delivery,
            desktop_reply_mode: rec.desktop_reply_mode,
            desktop_model: rec
                .model
                .as_deref()
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                .map(str::to_owned)
                .or_else(|| {
                    daemon
                        .hot_local_peer(actor)
                        .and_then(|lp| lp.desktop_model)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                }),
        }
    } else {
        let (profile, worker, mut models) = fallback_agy_ids(daemon, bot.bot);
        if let Some(m) = rec
            .model
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
            && !models.iter().any(|existing| existing == m)
        {
            models.insert(0, m.to_owned());
        }
        let agy_exe = fallback_agy_executable(daemon);
        let conv = rec
            .engine_sessions
            .get("agy")
            .cloned()
            .unwrap_or_else(|| PLACEHOLDER_AGY_CONV_ID.to_owned());
        DaemonRuntimeSpec::Agy {
            cwd: rec.cwd.clone(),
            executable: agy_exe,
            conversation: conv,
            profile,
            worker,
            models,
            add_dirs: rec.add_dirs.clone(),
            system_prompt_file: rec.system_prompt_file.clone(),
            sandbox: rec.sandbox,
            transport: rec
                .transport
                .unwrap_or(crate::daemon_config::TransportMode::OneShot),
        }
    };
    let spec = RouteSpec {
        lane_key: rec.clone_id.clone(),
        channel: thread_id,
        bot_actor: rec.owner_bot.clone(),
        trust_domain: rec.trust_domain.clone(),
        mode: if rec.status == CloneStatus::Active {
            LaneMode::Active
        } else {
            LaneMode::Disabled
        },
        model_badge: None,
        surface: RouteSurfaceSpec::PrivateSolo,
        runtime,
    };
    Some(CompiledRoute {
        spec,
        bot,
        collab: None,
    })
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn build_clone_identity_prompt(
    rec: &CloneRecord,
    owner_label: &str,
    locale: crate::i18n::Locale,
) -> String {
    build_clone_identity_prompt_with_policy(
        rec,
        owner_label,
        crate::daemon_config::CloneToRootPolicy::OwnerOnly,
        &[],
        locale,
    )
}

pub fn build_clone_identity_prompt_with_policy(
    rec: &CloneRecord,
    owner_label: &str,
    policy: crate::daemon_config::CloneToRootPolicy,
    allow_roots: &[String],
    locale: crate::i18n::Locale,
) -> String {
    use crate::daemon_config::CloneToRootPolicy;
    let peer_line = match (locale, policy) {
        (crate::i18n::Locale::En, CloneToRootPolicy::OwnerOnly) => format!(
            "Peer routing: you can directly contact your owner (`{}`) and sibling clones; contacting other root bots or foreign clones requires your owner or an explicit `clone link`.",
            rec.owner_bot
        ),
        (crate::i18n::Locale::ZhCn, CloneToRootPolicy::OwnerOnly) => format!(
            "协作路由：你可以直连本尊（`{}`）和同本尊兄弟分身；联系其他本尊或异本尊分身需经本尊转交或先建 `clone link`。",
            rec.owner_bot
        ),
        (crate::i18n::Locale::En, CloneToRootPolicy::Allowlist) => format!(
            "Peer routing: you can directly contact your owner (`{}`), sibling clones, and allowlisted same-domain root bots ({}); contacting foreign clones requires an explicit `clone link`.",
            rec.owner_bot,
            allow_roots.join(", ")
        ),
        (crate::i18n::Locale::ZhCn, CloneToRootPolicy::Allowlist) => format!(
            "协作路由：你可以直连本尊（`{}`）、同本尊兄弟分身及同域白名单本尊（{}）；联系异本尊分身仍需显式 `clone link`。",
            rec.owner_bot,
            allow_roots.join("、")
        ),
        (crate::i18n::Locale::En, CloneToRootPolicy::SameDomain) => {
            "Peer routing: you can directly contact any same-domain non-restricted root bot in 1 hop; contacting foreign clones still requires an explicit `clone link`."
                .to_owned()
        }
        (crate::i18n::Locale::ZhCn, CloneToRootPolicy::SameDomain) => {
            "协作路由：你可以 1 跳直连同域内任意非受限本尊（如反馈或跨助理咨询）；联系其他本尊名下的分身仍需显式 `clone link`。"
                .to_owned()
        }
    };
    match locale {
        crate::i18n::Locale::En => format!(
            "[CLONE_CONTEXT | clone_id={} | owner={}({}) | name={}]\n\
             You are an independent Clone Thread spawned by {} (`{}`) for \"{}\".\n\
             You inherit the same workspace (`{}`), extra directories, and system rules, with an isolated context.\n\
             {peer_line}\n\
             Before archiving, summarize clearly: (1) core results and evidence; (2) pitfalls encountered; (3) reusable skill or workflow improvements for your owner.",
            rec.clone_id,
            rec.owner_bot,
            owner_label,
            rec.name,
            owner_label,
            rec.owner_bot,
            rec.name,
            rec.cwd.display()
        ),
        crate::i18n::Locale::ZhCn => format!(
            "[CLONE_CONTEXT | clone_id={} | owner={}({}) | name={}]\n\
             你是 {}（`{}`）针对「{}」孵化的独立分身（Clone Thread）。\n\
             你继承了本尊同等级的工作目录（`{}`）、附加目录与系统守则权限，上下文与本尊完全独立。\n\
             {peer_line}\n\
             在结案回收前，请务必清晰总结：① 核心成果与证据；② 遇到的踩坑；③ 可沉淀的 Skill / 流程优化建议，供本尊吸收复盘。",
            rec.clone_id,
            rec.owner_bot,
            owner_label,
            rec.name,
            owner_label,
            rec.owner_bot,
            rec.name,
            rec.cwd.display()
        ),
    }
}

/// Match an owner or authorized `trusted_delegates` (`@self_bot`) `MESSAGE_CREATE`
/// frame targeting an active Clone Thread owned by `bot_actor`.
pub fn select_clone_thread_inbound(
    frame: &Value,
    clones: &CloneRegistry,
    guild: Id,
    owner: Id,
    bot_actor: &str,
) -> Option<(CloneRecord, InboundMessage)> {
    select_clone_thread_inbound_inner(frame, None, clones, guild, owner, None, bot_actor)
}

pub fn select_clone_thread_inbound_with_delegates(
    frame: &Value,
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    guild: Id,
    owner: Id,
    bot_id: Id,
    bot_actor: &str,
) -> Option<(CloneRecord, InboundMessage)> {
    select_clone_thread_inbound_inner(
        frame,
        Some(daemon),
        clones,
        guild,
        owner,
        Some(bot_id),
        bot_actor,
    )
}

fn select_clone_thread_inbound_inner(
    frame: &Value,
    daemon: Option<&ValidatedDaemon>,
    clones: &CloneRegistry,
    guild: Id,
    owner: Id,
    bot_id: Option<Id>,
    bot_actor: &str,
) -> Option<(CloneRecord, InboundMessage)> {
    if frame["t"] != "MESSAGE_CREATE" {
        return None;
    }
    let d = &frame["d"];
    if d["guild_id"].as_str()?.parse::<u64>().ok()? != guild.get() {
        return None;
    }
    let ch_id = d["channel_id"].as_str()?.parse::<u64>().ok()?;
    let rec = clones.find_active_by_thread_id(ch_id)?;
    if rec.owner_bot != bot_actor {
        return None;
    }
    if d["author"]["bot"] == true
        || d.get("webhook_id").is_some()
        || !d["edited_timestamp"].is_null()
    {
        return None;
    }
    let author_id = d["author"]["id"].as_str()?.parse::<Id>().ok()?;
    let origin = if author_id == owner {
        InboundOrigin::SoloOwner
    } else if let (Some(dm), Some(bid)) = (daemon, bot_id)
        && dm.is_delegate_for_clone(author_id.get(), &rec.owner_bot, &rec.trust_domain)
        && verify_explicit_bot_mention(d, bid)
    {
        InboundOrigin::SoloDelegate {
            sender_id: author_id,
        }
    } else {
        return None;
    };
    let msg_id = d["id"].as_str()?.parse::<u64>().ok()?;
    if msg_id <= rec.watermark.max(rec.thread_id) {
        return None;
    }
    let content = d["content"].as_str().unwrap_or("").to_owned();
    let msg_type = d["type"].as_u64().unwrap_or(0);
    let reference_id = d
        .pointer("/message_reference/message_id")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<Id>().ok());
    let msg_flags = d["flags"].as_u64().unwrap_or(0);
    let attachments: Vec<crate::lane_runtime::AttachmentMeta> = d["attachments"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    crate::lane_runtime::parse_attachment_meta_with_msg_flags(item, msg_flags)
                })
                .collect()
        })
        .unwrap_or_default();
    if content.trim().is_empty() && attachments.is_empty() {
        return None;
    }
    let msg = InboundMessage {
        channel: Id::new(ch_id)?,
        id: Id::new(msg_id)?,
        content,
        msg_type,
        reference_id,
        attachments,
        origin,
        recovery_replay_attempt: 0,
    };
    Some((rec, msg))
}
