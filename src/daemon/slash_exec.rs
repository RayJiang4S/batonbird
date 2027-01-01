//! Owner-only `/compact` and dynamic per-engine `/cmd` execution handlers.
//!
//! Strictly fail-closed across surfaces, `trust_domain`, transport mode,
//! engine allowlists, and active turn concurrency (`ConversationLocks::try_lock`).
use super::{
    clone::{
        CloneRecord, CloneStatus, PLACEHOLDER_AGY_CONV_ID, clone_state_dir,
        fallback_agy_executable, fallback_agy_ids, synthesize_compiled_route,
    },
    codex_app_server::{CodexReviewTarget, CodexTurnMode},
    context_tokens,
    engines::{
        self, ActiveEngine, CodexTurnSpec, DEFAULT_CODEX_EFFORT, DEFAULT_CODEX_MODEL,
        EngineTurnOutput,
    },
    overrides::{
        RuntimeOverridesStore, clean_session_id, default_engine_for_route,
        effective_engine_for_route, sibling_lane_keys,
    },
    quota::{COLOR_AMBER, COLOR_GREEN, COLOR_RED},
    slash::{ParsedSlashInteraction, SlashContext},
    turn::{bump_watermark, send_standalone_with_overflow_fallback},
};
use crate::{
    collab::is_restricted_shared_domain,
    daemon_config::{
        CompiledRoute, DaemonRuntimeSpec, LaneMode, RouteSurfaceSpec, TransportMode,
        ValidatedDaemon,
    },
    i18n::Locale,
    lane_runtime::{
        AgyTurnSpec, ProgressHandle, ensure_private_dir, failure_notice_in,
        run_agy_turn_with_session_ext,
    },
    presentation::{RenderContext, render_for_discord_delivery_with_options},
};
use serde_json::{Value, json};
use std::{
    num::NonZeroU64 as Id,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};

const UNSUPPORTED_CMD_VALUE: &str = "__unsupported__";

#[derive(Clone, Debug)]
pub(crate) enum ExactSlashTarget {
    Route(Box<CompiledRoute>),
    Clone(Box<CloneRecord>),
}

impl ExactSlashTarget {
    pub(crate) fn channel_id(&self) -> u64 {
        match self {
            Self::Route(r) => r.spec.channel.get(),
            Self::Clone(c) => c.thread_id,
        }
    }

    pub(crate) fn lane_key(&self) -> &str {
        match self {
            Self::Route(r) => &r.spec.lane_key,
            Self::Clone(c) => &c.clone_id,
        }
    }

    pub(crate) fn bot_actor(&self) -> &str {
        match self {
            Self::Route(r) => &r.bot.actor_key,
            Self::Clone(c) => &c.owner_bot,
        }
    }

    pub(crate) fn is_clone(&self) -> bool {
        matches!(self, Self::Clone(_))
    }

    fn as_clone(&self) -> Option<&CloneRecord> {
        match self {
            Self::Clone(c) => Some(c),
            Self::Route(_) => None,
        }
    }

    fn display_name(&self, daemon: &ValidatedDaemon) -> String {
        match self {
            Self::Route(r) => r
                .bot
                .display_name
                .clone()
                .unwrap_or_else(|| r.bot.actor_key.clone()),
            Self::Clone(c) => daemon
                .bots
                .get(&c.owner_bot)
                .map(|_| format!("🧬 {}", c.name))
                .unwrap_or_else(|| c.name.clone()),
        }
    }
}

pub(crate) fn find_exact_target_for_channel(
    daemon: &ValidatedDaemon,
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    channel_id: u64,
) -> Option<ExactSlashTarget> {
    if let Some(reg) = clones
        && let Some(rec) = reg.find_by_thread_id(channel_id)
    {
        return Some(ExactSlashTarget::Clone(Box::new(rec)));
    }
    daemon
        .routes
        .iter()
        .find(|r| r.spec.channel.get() == channel_id)
        .cloned()
        .map(|r| ExactSlashTarget::Route(Box::new(r)))
}

fn target_engine_and_transport(
    target: &ExactSlashTarget,
    overrides: &RuntimeOverridesStore,
) -> Option<(ActiveEngine, TransportMode)> {
    let ov = overrides.get(target.lane_key());
    match target {
        ExactSlashTarget::Route(r) => match &r.spec.runtime {
            DaemonRuntimeSpec::DesktopPull { .. } => None,
            DaemonRuntimeSpec::Agy { transport, .. }
            | DaemonRuntimeSpec::Codex { transport, .. } => {
                let eng = effective_engine_for_route(r, ov.as_ref());
                let eff_transport = if eng == default_engine_for_route(r) {
                    *transport
                } else {
                    TransportMode::OneShot
                };
                Some((eng, eff_transport))
            }
        },
        ExactSlashTarget::Clone(c) => {
            if c.desktop_actor.is_some() {
                return None;
            }
            let eng = ov.as_ref().and_then(|o| o.engine).unwrap_or(c.engine);
            let transport = c.transport.unwrap_or(TransportMode::OneShot);
            Some((eng, transport))
        }
    }
}

fn is_target_busy(
    ctx: &SlashContext<'_>,
    ipc_ctx: &super::desktop_ipc::DesktopIpcContext,
    target: &ExactSlashTarget,
) -> bool {
    if ctx
        .telemetry
        .lanes
        .get(target.lane_key())
        .is_some_and(super::telemetry::LaneTelemetry::is_in_flight)
    {
        return true;
    }
    if ctx
        .clones
        .is_some_and(|r| r.is_in_flight(target.lane_key()))
    {
        return true;
    }
    if let ExactSlashTarget::Route(r) = target {
        for sib in sibling_lane_keys(ctx.daemon, r) {
            if ctx
                .telemetry
                .lanes
                .get(&sib)
                .is_some_and(super::telemetry::LaneTelemetry::is_in_flight)
            {
                return true;
            }
        }
    }
    let scope_id = if target.is_clone() {
        target.lane_key()
    } else {
        target.bot_actor()
    };
    ipc_ctx.session_pool.has_active_turn(scope_id)
}

fn unsupported_choice(locale: Locale, reason_en: &str, reason_zh: &str) -> Vec<Value> {
    vec![json!({
        "name": locale.pick(reason_en, reason_zh),
        "value": UNSUPPORTED_CMD_VALUE
    })]
}

pub(crate) fn build_cmd_autocomplete_choices(
    daemon: &ValidatedDaemon,
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    overrides: &RuntimeOverridesStore,
    channel_id: u64,
    focused: &str,
    locale: Locale,
) -> Vec<Value> {
    let Some(target) = find_exact_target_for_channel(daemon, clones, channel_id) else {
        return unsupported_choice(
            locale,
            "No active assistant bound to this channel",
            "当前频道未绑定活跃负责人",
        );
    };
    match &target {
        ExactSlashTarget::Clone(c) if c.status != CloneStatus::Active => {
            return unsupported_choice(locale, "This clone is archived", "当前分身已归档");
        }
        ExactSlashTarget::Clone(c) if is_restricted_shared_domain(&c.trust_domain) => {
            return unsupported_choice(
                locale,
                "Disabled in restricted domains",
                "受限安全域禁用 /cmd",
            );
        }
        ExactSlashTarget::Route(r)
            if r.spec.mode != LaneMode::Active
                || !matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                || is_restricted_shared_domain(&r.spec.trust_domain) =>
        {
            return unsupported_choice(
                locale,
                "Only allowed in private solo channels",
                "仅限私人 1:1 主频道或活跃分身使用",
            );
        }
        _ => {}
    }
    let Some((engine, transport)) = target_engine_and_transport(&target, overrides) else {
        return unsupported_choice(
            locale,
            "Desktop sessions do not support /cmd",
            "桌面会话暂不支持 /cmd",
        );
    };
    let caps = engine.capabilities(transport);
    if !caps.supports_cmd() {
        return match engine {
            ActiveEngine::Grok => unsupported_choice(
                locale,
                "Grok headless does not support /cmd",
                "Grok 无头模式暂不支持 /cmd",
            ),
            ActiveEngine::Codex => unsupported_choice(
                locale,
                "Codex /cmd requires persistent transport",
                "Codex /cmd 需启用 persistent 长连接模式",
            ),
            _ => unsupported_choice(
                locale,
                "This engine does not support /cmd",
                "当前引擎暂不支持 /cmd",
            ),
        };
    }
    let q = focused.trim().to_ascii_lowercase();
    let mut choices = Vec::new();
    for spec in caps.native_commands {
        if !q.is_empty() && !spec.name.contains(&q) {
            continue;
        }
        choices.push(json!({
            "name": locale.pick(spec.desc_en, spec.desc_zh),
            "value": spec.name,
        }));
    }
    choices.truncate(25);
    choices
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CompactPlan {
    pub(crate) engine: ActiveEngine,
    pub(crate) transport: TransportMode,
    pub(crate) session_id: String,
    pub(crate) focus: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CmdPlan {
    pub(crate) engine: ActiveEngine,
    pub(crate) transport: TransportMode,
    pub(crate) command: String,
    pub(crate) prompt: String,
}

fn check_target_surface_and_busy(
    target: &ExactSlashTarget,
    in_flight: bool,
    locale: Locale,
) -> std::result::Result<(), String> {
    match target {
        ExactSlashTarget::Clone(c) => {
            if c.status != CloneStatus::Active {
                return Err(locale
                    .pick(
                        "This clone is archived. Revive it before running this command.",
                        "当前分身已归档，请先复活后再执行此命令。",
                    )
                    .to_owned());
            }
            if is_restricted_shared_domain(&c.trust_domain) {
                return Err(locale
                    .pick(
                        "This command is disabled in restricted domains.",
                        "受限/共享安全域禁止执行此命令。",
                    )
                    .to_owned());
            }
        }
        ExactSlashTarget::Route(r) => {
            if r.spec.mode != LaneMode::Active {
                return Err(locale
                    .pick("This lane is not active.", "当前车道未处于活跃模式。")
                    .to_owned());
            }
            if is_restricted_shared_domain(&r.spec.trust_domain)
                || !matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
            {
                return Err(locale
                    .pick(
                        "This command is only available in private 1:1 channels or active clone threads.",
                        "此命令仅限私人 1:1 主频道或活跃分身线程使用。",
                    )
                    .to_owned());
            }
        }
    }
    if in_flight {
        return Err(locale
            .pick(
                "A turn is currently running on this channel. Wait for it to finish or run `/stop` first.",
                "当前频道正在执行任务，请等待完成或先敲 `/stop`。",
            )
            .to_owned());
    }
    Ok(())
}

pub(crate) fn validate_compact_request(
    target: Option<&ExactSlashTarget>,
    overrides: &RuntimeOverridesStore,
    in_flight: bool,
    focus_raw: Option<&str>,
    locale: Locale,
) -> std::result::Result<CompactPlan, String> {
    let Some(target) = target else {
        return Err(locale
            .pick(
                "No assistant is bound to this channel.",
                "当前频道未绑定活跃负责人。",
            )
            .to_owned());
    };
    check_target_surface_and_busy(target, in_flight, locale)?;
    let Some((engine, transport)) = target_engine_and_transport(target, overrides) else {
        return Err(locale
            .pick(
                "Desktop sessions cannot be compacted remotely. Run `/compact` directly in Antigravity Desktop.",
                "桌面会话不支持远程压缩，请前往 Antigravity 桌面端直接输入 `/compact`。",
            )
            .to_owned());
    };
    let ov = overrides.get(target.lane_key());
    let focus = focus_raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let caps = engine.capabilities(transport);
    if !caps.supports_compact() {
        return Err(match engine {
            ActiveEngine::Grok => locale
                .pick(
                    "Grok headless does not support native `/compact` (it treats `/compact` as an ordinary chat prompt). Refused fail-closed.",
                    "Grok 无头模式暂不支持原生 `/compact`（会把 `/compact` 当普通聊天发给模型），已拒绝执行。",
                )
                .to_owned(),
            ActiveEngine::Codex => locale
                .pick(
                    "Codex `/compact` requires `persistent` (`app-server`) transport; current lane is `one_shot`.",
                    "Codex `/compact` 需要 `persistent`（`app-server`）长连接模式；当前车道为 `one_shot`。",
                )
                .to_owned(),
            _ => locale
                .pick(
                    "This engine does not support native `/compact`.",
                    "当前引擎暂不支持原生 `/compact`。",
                )
                .to_owned(),
        });
    }
    let adapter = engine.adapter();
    let eng_key = adapter.id();
    let eng_fresh = ov
        .as_ref()
        .is_some_and(|o| o.fresh_engines.contains(eng_key));
    let sid = if eng_fresh {
        None
    } else {
        ov.as_ref()
            .and_then(|o| o.engine_sessions.get(eng_key).cloned())
            .or_else(|| match target {
                ExactSlashTarget::Clone(c) => c.engine_sessions.get(eng_key).cloned(),
                ExactSlashTarget::Route(r) => adapter
                    .configured_session_id(&r.spec.runtime)
                    .map(str::to_owned),
            })
            .and_then(|s| clean_session_id(&s).map(str::to_owned))
    }
    .ok_or_else(|| {
        let label = adapter.display_name();
        match locale {
            Locale::En => format!(
                "No {label} session exists yet on this channel. Send at least one message first."
            ),
            Locale::ZhCn => {
                format!("当前频道还没有可压缩的 {label} 会话，请先发送一条消息。")
            }
        }
    })?;
    Ok(CompactPlan {
        engine,
        transport,
        session_id: sid,
        focus,
    })
}

pub(crate) fn validate_cmd_request(
    target: Option<&ExactSlashTarget>,
    overrides: &RuntimeOverridesStore,
    in_flight: bool,
    raw_command: &str,
    raw_prompt: Option<&str>,
    locale: Locale,
) -> std::result::Result<CmdPlan, String> {
    let Some(target) = target else {
        return Err(locale
            .pick(
                "No assistant is bound to this channel.",
                "当前频道未绑定活跃负责人。",
            )
            .to_owned());
    };
    check_target_surface_and_busy(target, in_flight, locale)?;
    let Some((engine, transport)) = target_engine_and_transport(target, overrides) else {
        return Err(locale
            .pick(
                "Desktop sessions do not support `/cmd`. Run slash commands directly in Antigravity Desktop.",
                "桌面会话暂不支持 `/cmd`，请前往 Antigravity 桌面端直接输入。",
            )
            .to_owned());
    };
    let caps = engine.capabilities(transport);
    if !caps.supports_cmd() {
        return Err(match engine {
            ActiveEngine::Grok => locale
                .pick(
                    "Grok headless does not support `/cmd`.",
                    "Grok 无头模式暂不支持 `/cmd`。",
                )
                .to_owned(),
            ActiveEngine::Codex => locale
                .pick(
                    "Codex `/cmd` requires `persistent` (`app-server`) transport; current lane is `one_shot`.",
                    "Codex `/cmd` 需要 `persistent`（`app-server`）长连接模式；当前车道为 `one_shot`。",
                )
                .to_owned(),
            _ => locale
                .pick(
                    "This engine does not support `/cmd`.",
                    "当前引擎暂不支持 `/cmd`。",
                )
                .to_owned(),
        });
    }
    let command = raw_command
        .trim()
        .trim_start_matches('/')
        .to_ascii_lowercase();
    if command.is_empty() || command == UNSUPPORTED_CMD_VALUE {
        return Err(locale
            .pick(
                "No supported `/cmd` action selected for this engine.",
                "当前引擎没有可执行的目标命令。",
            )
            .to_owned());
    }
    let specs = caps.native_commands;
    let Some(spec) = specs.iter().find(|s| s.name == command) else {
        let valid: Vec<&str> = specs.iter().map(|s| s.name).collect();
        return Err(match locale {
            Locale::En => format!(
                "Command `/{command}` is not allowed on **{}** (supported: {}).",
                engine.display_name(),
                valid.join(", ")
            ),
            Locale::ZhCn => format!(
                "引擎 **{}** 不支持命令 `/{command}`（可选：{}）。",
                engine.display_name(),
                valid.join("、")
            ),
        });
    };
    let prompt = raw_prompt.unwrap_or("").trim().to_owned();
    if spec.requires_prompt && prompt.is_empty() {
        return Err(match locale {
            Locale::En => format!("`/{command}` requires a non-empty `prompt` argument."),
            Locale::ZhCn => format!("`/{command}` 需要填写 `prompt` 参数说明。"),
        });
    }
    Ok(CmdPlan {
        engine,
        transport,
        command,
        prompt,
    })
}

fn respond_error_card(
    api: &crate::preview::DiscordPreview,
    interaction_id: &str,
    token: &str,
    msg: &str,
    locale: Locale,
) {
    let card = crate::components_v2::status_notice_card(
        COLOR_AMBER,
        locale.pick("⚠️ Cannot Run Command", "⚠️ 无法执行命令"),
        msg,
        locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
    );
    let _ = api.respond_interaction_ephemeral_v2(interaction_id, token, &card);
}

fn patch_notice_card(
    api: &crate::preview::DiscordPreview,
    app_id: &str,
    token: &str,
    color: u32,
    title: &str,
    body: &str,
    locale: Locale,
) {
    let card = crate::components_v2::status_notice_card(
        color,
        title,
        body,
        locale.pick("Only visible to you", "仅自己可见"),
    );
    let _ = api.patch_interaction_original_v2(app_id, token, &card);
}

struct ResetBoolGuard(Arc<AtomicBool>);

impl Drop for ResetBoolGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn build_target_route_for_tokens(
    daemon: &ValidatedDaemon,
    target: &ExactSlashTarget,
) -> Option<CompiledRoute> {
    match target {
        ExactSlashTarget::Route(r) => Some((**r).clone()),
        ExactSlashTarget::Clone(c) => synthesize_compiled_route(daemon, c),
    }
}

pub(crate) fn resolve_target_context(
    daemon: &ValidatedDaemon,
    target: &ExactSlashTarget,
    overrides: &RuntimeOverridesStore,
) -> Option<context_tokens::ContextTokenUsage> {
    let route = build_target_route_for_tokens(daemon, target)?;
    let ov = overrides.get(target.lane_key());
    context_tokens::resolve_target_context_tokens(&route, ov.as_ref(), target.as_clone())
}

struct TargetExecEnv {
    cwd: PathBuf,
    add_dirs: Vec<PathBuf>,
    system_prompt_file: Option<PathBuf>,
    sandbox: bool,
    state_dir: PathBuf,
}

fn resolve_target_exec_env(
    daemon: &ValidatedDaemon,
    target: &ExactSlashTarget,
) -> Option<TargetExecEnv> {
    match target {
        ExactSlashTarget::Clone(c) => Some(TargetExecEnv {
            cwd: c.cwd.clone(),
            add_dirs: c.add_dirs.clone(),
            system_prompt_file: c.system_prompt_file.clone(),
            sandbox: c.sandbox,
            state_dir: clone_state_dir(daemon, &c.clone_id),
        }),
        ExactSlashTarget::Route(r) => {
            let state_dir = daemon.config.state_dir.join("lanes").join(&r.spec.lane_key);
            match &r.spec.runtime {
                DaemonRuntimeSpec::Agy {
                    cwd,
                    add_dirs,
                    system_prompt_file,
                    sandbox,
                    ..
                } => Some(TargetExecEnv {
                    cwd: cwd.clone(),
                    add_dirs: add_dirs.clone(),
                    system_prompt_file: system_prompt_file.clone(),
                    sandbox: *sandbox,
                    state_dir,
                }),
                DaemonRuntimeSpec::Codex { cwd, .. } => Some(TargetExecEnv {
                    cwd: cwd.clone(),
                    add_dirs: Vec::new(),
                    system_prompt_file: None,
                    sandbox: false,
                    state_dir,
                }),
                DaemonRuntimeSpec::DesktopPull { .. } => None,
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_agy_for_slash(
    daemon: &ValidatedDaemon,
    target: &ExactSlashTarget,
    overrides: &RuntimeOverridesStore,
    model_catalog: &super::model_catalog::ModelCatalogStore,
    session_pool: &super::session_pool::EngineSessionPool,
    transport: TransportMode,
    existing_sid: Option<&str>,
    prompt: &str,
    msg_id: Id,
    progress_tx: Option<std::sync::mpsc::SyncSender<crate::live_trace::LiveEvent>>,
    running: &dyn Fn() -> bool,
    allow_empty: bool,
    max_wall: Option<std::time::Duration>,
) -> crate::lane_runtime::Result<EngineTurnOutput> {
    let env = resolve_target_exec_env(daemon, target).ok_or("runtime_unsupported")?;
    ensure_private_dir(&env.state_dir)?;
    let bot_id = daemon
        .bots
        .get(target.bot_actor())
        .map(|b| b.bot)
        .ok_or("clone_owner_unknown")?;
    let channel = Id::new(target.channel_id()).ok_or("bad_channel")?;
    let ov = overrides.get(target.lane_key());
    let dynamic_models = model_catalog.all_agy_raw_ids();
    let (exe, profile, worker, models, def_conv) = match target {
        ExactSlashTarget::Route(r) => match &r.spec.runtime {
            DaemonRuntimeSpec::Agy {
                executable,
                profile,
                worker,
                models,
                conversation,
                ..
            } => (
                executable.clone(),
                *profile,
                *worker,
                models.clone(),
                conversation.clone(),
            ),
            _ => {
                let (p, w, m) = fallback_agy_ids(daemon, bot_id);
                (
                    fallback_agy_executable(daemon),
                    p,
                    w,
                    m,
                    PLACEHOLDER_AGY_CONV_ID.to_owned(),
                )
            }
        },
        ExactSlashTarget::Clone(_) => {
            let (p, w, m) = fallback_agy_ids(daemon, bot_id);
            (
                fallback_agy_executable(daemon),
                p,
                w,
                m,
                PLACEHOLDER_AGY_CONV_ID.to_owned(),
            )
        }
    };
    let agy_ov = ov
        .as_ref()
        .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy));
    let clone_rec = target.as_clone().filter(|c| c.engine == ActiveEngine::Agy);
    let model_override = agy_ov
        .and_then(|o| o.model.as_deref())
        .or_else(|| clone_rec.and_then(|c| c.model.as_deref()));
    let planner_override = agy_ov
        .and_then(|o| o.planner.as_deref())
        .or_else(|| clone_rec.and_then(|c| c.planner.as_deref()));
    let effort_override = agy_ov
        .and_then(|o| o.effort.as_deref())
        .or_else(|| clone_rec.and_then(|c| c.effort.as_deref()));
    let conv_str = existing_sid
        .and_then(clean_session_id)
        .or_else(|| clean_session_id(&def_conv))
        .unwrap_or(PLACEHOLDER_AGY_CONV_ID);
    let spec = AgyTurnSpec {
        guild: daemon.config.guild,
        owner: daemon.config.owner,
        bot: bot_id,
        channel,
        profile,
        worker,
        conversation: conv_str,
        models: &models,
        executable: &exe,
        cwd: &env.cwd,
        state_dir: &env.state_dir,
        add_dirs: &env.add_dirs,
        system_prompt_file: env.system_prompt_file.as_deref(),
        sandbox: env.sandbox,
        model_override,
        planner_override,
        effort_override,
        dynamic_models: &dynamic_models,
    };
    let scope_id = if target.is_clone() {
        target.lane_key()
    } else {
        target.bot_actor()
    };
    match transport {
        TransportMode::Persistent => {
            let sys_append = if existing_sid.is_none() {
                crate::lane_runtime::load_system_prompt_prefix(env.system_prompt_file.as_deref())?
            } else {
                None
            };
            session_pool.run_agy_turn_with_max_wall(
                scope_id,
                &spec,
                false,
                prompt,
                existing_sid,
                false,
                sys_append.as_deref(),
                progress_tx,
                running,
                || {},
                max_wall,
            )
        }
        TransportMode::OneShot => {
            let (text, conv_id) = run_agy_turn_with_session_ext(
                &spec,
                msg_id,
                prompt,
                existing_sid.is_none(),
                progress_tx,
                running,
                || {},
                allow_empty,
            )?;
            let observed_model = crate::lane_runtime::resolve_agy_acp_selection(&spec)
                .ok()
                .map(|r| r.model);
            Ok(EngineTurnOutput {
                text,
                session_id: Some(conv_id),
                observed_model,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_codex_spec_for_slash<'a>(
    daemon: &'a ValidatedDaemon,
    target: &'a ExactSlashTarget,
    overrides: &RuntimeOverridesStore,
    exe: &'a PathBuf,
    cwd: &'a PathBuf,
    add_dirs: &'a [PathBuf],
    state_dir: &'a PathBuf,
    codex_home: Option<&'a std::path::Path>,
    sandbox: bool,
    existing_sid: Option<&'a str>,
) -> (String, String, bool, CodexTurnSpec<'a>) {
    let _ = daemon;
    let ov = overrides.get(target.lane_key());
    let clone_rec = target
        .as_clone()
        .filter(|c| c.engine == ActiveEngine::Codex);
    let (def_m, def_e, def_f) = match target {
        ExactSlashTarget::Route(r) => match &r.spec.runtime {
            DaemonRuntimeSpec::Codex {
                model,
                effort,
                fast,
                ..
            } => (model.as_str(), effort.as_str(), *fast),
            _ => (DEFAULT_CODEX_MODEL, DEFAULT_CODEX_EFFORT, false),
        },
        ExactSlashTarget::Clone(_) => (DEFAULT_CODEX_MODEL, DEFAULT_CODEX_EFFORT, false),
    };
    let model = ov
        .as_ref()
        .and_then(|o| o.model.clone())
        .or_else(|| clone_rec.and_then(|c| c.model.clone()))
        .unwrap_or_else(|| def_m.to_owned());
    let effort = ov
        .as_ref()
        .and_then(|o| o.effort.clone())
        .or_else(|| clone_rec.and_then(|c| c.effort.clone()))
        .unwrap_or_else(|| def_e.to_owned());
    let fast = ov
        .as_ref()
        .and_then(|o| o.fast)
        .or_else(|| clone_rec.and_then(|c| c.fast))
        .unwrap_or(def_f);
    let spec = CodexTurnSpec {
        executable: exe,
        cwd,
        state_dir,
        add_dirs,
        codex_home,
        model: "", // filled by caller with references to returned String
        effort: "",
        fast,
        sandbox,
        restricted: false,
        session_id: existing_sid,
        fork_session: false,
    };
    (model, effort, fast, spec)
}

fn format_compact_summary_body(
    engine: ActiveEngine,
    focus: Option<&str>,
    before: Option<&context_tokens::ContextTokenUsage>,
    after: Option<&context_tokens::ContextTokenUsage>,
    codex_tokens: Option<(u64, u64)>,
    locale: Locale,
) -> String {
    let mut lines = Vec::new();
    match locale {
        Locale::En => lines.push(format!(
            "✅ Native `/compact` completed on **{}**.",
            engine.display_name()
        )),
        Locale::ZhCn => lines.push(format!(
            "✅ 已在 **{}** 上完成原生 `/compact`。",
            engine.display_name()
        )),
    }
    match (before, after) {
        (Some(b), Some(a)) if engine == ActiveEngine::Agy && a.post_checkpoint => {
            let ck = a
                .checkpoint_output_tokens
                .map(context_tokens::format_token_count)
                .unwrap_or_else(|| "?".to_owned());
            lines.push(match locale {
                Locale::En => format!(
                    "• Before: `{}`\n• After: checkpoint saved (summary `{ck}` tokens; exact context count updates on the next turn)",
                    b.format_compact()
                ),
                Locale::ZhCn => format!(
                    "• 压缩前：`{}`\n• 压缩后：已写入 checkpoint（摘要 `{ck}` tokens；精确上下文水位将在下一轮对话后刷新）",
                    b.format_compact()
                ),
            });
        }
        (Some(b), Some(a)) => {
            lines.push(match locale {
                Locale::En => format!(
                    "• Before: `{}`\n• After: `{}`",
                    b.format_compact(),
                    a.format_compact()
                ),
                Locale::ZhCn => format!(
                    "• 压缩前：`{}`\n• 压缩后：`{}`",
                    b.format_compact(),
                    a.format_compact()
                ),
            });
        }
        (Some(b), None) => {
            if let Some((used, win)) = codex_tokens {
                let after_u = context_tokens::ContextTokenUsage {
                    used_tokens: used,
                    window_tokens: win,
                    model: None,
                    post_checkpoint: false,
                    checkpoint_output_tokens: None,
                };
                lines.push(match locale {
                    Locale::En => format!(
                        "• Before: `{}`\n• After: `{}`",
                        b.format_compact(),
                        after_u.format_compact()
                    ),
                    Locale::ZhCn => format!(
                        "• 压缩前：`{}`\n• 压缩后：`{}`",
                        b.format_compact(),
                        after_u.format_compact()
                    ),
                });
            } else {
                lines.push(match locale {
                    Locale::En => format!("• Before: `{}`", b.format_compact()),
                    Locale::ZhCn => format!("• 压缩前：`{}`", b.format_compact()),
                });
            }
        }
        (None, Some(a)) => {
            lines.push(match locale {
                Locale::En => format!("• After: `{}`", a.format_compact()),
                Locale::ZhCn => format!("• 压缩后：`{}`", a.format_compact()),
            });
        }
        (None, None) => {
            if let Some((used, win)) = codex_tokens {
                let after_u = context_tokens::ContextTokenUsage {
                    used_tokens: used,
                    window_tokens: win,
                    model: None,
                    post_checkpoint: false,
                    checkpoint_output_tokens: None,
                };
                lines.push(match locale {
                    Locale::En => format!("• Reported after: `{}`", after_u.format_compact()),
                    Locale::ZhCn => format!("• 压缩后报告：`{}`", after_u.format_compact()),
                });
            }
        }
    }
    if engine == ActiveEngine::Codex && focus.is_some() {
        lines.push(
            locale
                .pick(
                    "• Note: Codex native `thread/compact/start` ignores custom `focus` text.",
                    "• 说明：Codex 原生 `thread/compact/start` 忽略自定义 `focus` 保留说明。",
                )
                .to_owned(),
        );
    }
    lines.join("\n")
}

fn notify_slash_or_channel(
    patch_target: Option<&(Arc<crate::preview::DiscordPreview>, String, String)>,
    channel_api: &crate::preview::DiscordPreview,
    channel: Id,
    color: u32,
    title: &str,
    body: &str,
    locale: Locale,
) {
    if let Some((slash_api, app_id, tok)) = patch_target {
        patch_notice_card(slash_api, app_id, tok, color, title, body, locale);
        return;
    }
    let card = crate::components_v2::status_notice_card(
        color,
        title,
        body,
        locale.pick("Remote node command result", "远端节点命令结果"),
    );
    let _ = channel_api.send_standalone_v2(channel, &card, true);
}

pub(crate) fn handle_compact_slash(
    ctx: &SlashContext<'_>,
    parsed: ParsedSlashInteraction,
    locale: Locale,
) {
    let target = find_exact_target_for_channel(ctx.daemon, ctx.clones, parsed.channel_id);
    let focus_arg = parsed.string_options.get("focus").map(String::as_str);
    if target.is_none()
        && let Some(super::slash::RouteOwner::RemoteNode {
            node_id, online, ..
        }) = super::slash::resolve_channel_route_owner(ctx, parsed.channel_id)
    {
        super::slash::proxy_remote_slash_command(
            ctx,
            &node_id,
            online,
            "compact",
            parsed.channel_id,
            &parsed.interaction_id,
            &parsed.application_id,
            &parsed.token,
            parsed.is_owner,
            json!({ "focus": focus_arg }),
            locale,
        );
        return;
    }
    handle_compact_for_target(
        ctx,
        &parsed.interaction_id,
        &parsed.application_id,
        &parsed.token,
        target,
        focus_arg,
        locale,
    );
}

pub(crate) fn handle_compact_button(
    ctx: &SlashContext<'_>,
    interaction_id: &str,
    application_id: &str,
    token: &str,
    lane_key: &str,
    locale: Locale,
) {
    let target = ctx
        .daemon
        .routes
        .iter()
        .find(|r| r.spec.mode.is_live() && r.spec.lane_key == lane_key)
        .cloned()
        .map(|r| ExactSlashTarget::Route(Box::new(r)))
        .or_else(|| {
            ctx.clones
                .and_then(|reg| reg.get(lane_key))
                .map(|c| ExactSlashTarget::Clone(Box::new(c)))
        });
    if target.is_none()
        && let Some(super::slash::RouteOwner::RemoteNode {
            node_id, online, ..
        }) = super::slash::resolve_lane_route_owner(ctx, lane_key)
    {
        super::slash::proxy_remote_component(
            ctx,
            &node_id,
            online,
            "lane_compact",
            lane_key,
            "",
            interaction_id,
            application_id,
            token,
            false,
            locale,
        );
        return;
    }
    handle_compact_for_target(
        ctx,
        interaction_id,
        application_id,
        token,
        target,
        None,
        locale,
    );
}

pub(crate) fn spawn_remote_compact(
    ipc_ctx: Arc<super::desktop_ipc::DesktopIpcContext>,
    target: ExactSlashTarget,
    plan: CompactPlan,
    locale: Locale,
) {
    let Some(target_api) = ipc_ctx.clients.get(target.bot_actor()).cloned() else {
        return;
    };
    let synth_id = Id::new(super::peer_bus::next_local_msg_id()).unwrap_or(Id::MIN);
    spawn_compact_worker(ipc_ctx, target, plan, target_api, None, synth_id, locale);
}

pub(crate) fn spawn_remote_cmd(
    ipc_ctx: Arc<super::desktop_ipc::DesktopIpcContext>,
    target: ExactSlashTarget,
    plan: CmdPlan,
    locale: Locale,
) {
    let Some(target_api) = ipc_ctx.clients.get(target.bot_actor()).cloned() else {
        return;
    };
    let synth_id = Id::new(super::peer_bus::next_local_msg_id()).unwrap_or(Id::MIN);
    spawn_cmd_worker(ipc_ctx, target, plan, target_api, None, synth_id, locale);
}

fn handle_compact_for_target(
    ctx: &SlashContext<'_>,
    interaction_id: &str,
    application_id: &str,
    token: &str,
    target: Option<ExactSlashTarget>,
    focus_arg: Option<&str>,
    locale: Locale,
) {
    let Some(ipc_ctx) = ctx.ipc_ctx else {
        respond_error_card(
            ctx.api,
            interaction_id,
            token,
            locale.pick("Runtime IPC context unavailable.", "运行时上下文暂不可用。"),
            locale,
        );
        return;
    };
    let in_flight = target
        .as_ref()
        .is_some_and(|t| is_target_busy(ctx, ipc_ctx, t));
    let plan = match validate_compact_request(
        target.as_ref(),
        ctx.overrides,
        in_flight,
        focus_arg,
        locale,
    ) {
        Ok(p) => p,
        Err(msg) => {
            respond_error_card(ctx.api, interaction_id, token, &msg, locale);
            return;
        }
    };
    let Some(target) = target else {
        return;
    };
    if !ctx
        .api
        .respond_interaction_deferred_ephemeral(interaction_id, token)
    {
        return;
    }

    let slash_api = Arc::clone(ctx.api);
    let target_api = ipc_ctx
        .clients
        .get(target.bot_actor())
        .cloned()
        .unwrap_or_else(|| Arc::clone(ctx.api));
    let synth_id = interaction_id
        .parse::<u64>()
        .ok()
        .and_then(Id::new)
        .unwrap_or(Id::MIN);
    spawn_compact_worker(
        Arc::clone(ipc_ctx),
        target,
        plan,
        target_api,
        Some((slash_api, application_id.to_owned(), token.to_owned())),
        synth_id,
        locale,
    );
}

fn spawn_compact_worker(
    ipc_ctx: Arc<super::desktop_ipc::DesktopIpcContext>,
    target: ExactSlashTarget,
    plan: CompactPlan,
    target_api: Arc<crate::preview::DiscordPreview>,
    patch_target: Option<(Arc<crate::preview::DiscordPreview>, String, String)>,
    synth_id: Id,
    locale: Locale,
) {
    let daemon = Arc::clone(&ipc_ctx.daemon);
    let conv_locks = Arc::clone(&ipc_ctx.conv_locks);
    let telemetry = Arc::clone(&ipc_ctx.telemetry);
    let clones = Arc::clone(&ipc_ctx.clones);
    let overrides = Arc::clone(&ipc_ctx.overrides);
    let model_catalog = Arc::clone(&ipc_ctx.model_catalog);
    let session_pool = Arc::clone(&ipc_ctx.session_pool);
    let live = Arc::clone(&ipc_ctx.live);
    let cancel_flag = if target.is_clone() {
        clones.canceller_for(target.lane_key())
    } else {
        ipc_ctx
            .lane_contexts
            .get(target.lane_key())
            .map(|lc| Arc::clone(&lc.active_cancelled))
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)))
    };

    let _ = thread::Builder::new()
        .name("slash-compact".to_owned())
        .spawn(move || {
            let Some(target_ch) = Id::new(target.channel_id()) else {
                if let Some((ref api, ref app_id, ref tok)) = patch_target {
                    patch_notice_card(
                        api,
                        app_id,
                        tok,
                        COLOR_RED,
                        locale.pick("❌ Failed", "❌ 执行失败"),
                        "invalid_channel",
                        locale,
                    );
                }
                return;
            };
            let (lock_kind, lock_key) = if target.is_clone() {
                ("clone", target.lane_key())
            } else {
                ("bot", target.bot_actor())
            };
            let Some(_conv_guard) = conv_locks.try_lock(lock_kind, lock_key) else {
                notify_slash_or_channel(
                    patch_target.as_ref(),
                    &target_api,
                    target_ch,
                    COLOR_AMBER,
                    locale.pick("⏳ Busy", "⏳ 当前繁忙"),
                    locale.pick(
                        "Another turn is currently running on this session. Wait or `/stop` first.",
                        "当前会话正在执行其他任务，请等待完成或先敲 `/stop`。",
                    ),
                    locale,
                );
                return;
            };
            let _route_guard = if !target.is_clone() {
                telemetry
                    .lanes
                    .get(target.lane_key())
                    .map(|l| l.enter_in_flight())
            } else {
                None
            };
            let _clone_guard = if target.is_clone() {
                Some(clones.enter_in_flight(target.lane_key()))
            } else {
                None
            };
            cancel_flag.store(false, Ordering::Release);
            let _cancel_guard = ResetBoolGuard(Arc::clone(&cancel_flag));

            let before = resolve_target_context(&daemon, &target, &overrides);
            let ws_root = resolve_target_exec_env(&daemon, &target).map(|e| e.cwd);
            let progress = ProgressHandle::start_standalone_with_stop(
                Arc::clone(&target_api),
                target_ch,
                synth_id,
                ws_root,
                Some("-# 🗜️ `/compact`".to_owned()),
                Some(target.lane_key().to_owned()),
            );
            let running = || {
                live.load(Ordering::Acquire)
                    && !super::is_hard_stopping()
                    && !cancel_flag.load(Ordering::Acquire)
            };

            let mut codex_tokens: Option<(u64, u64)> = None;
            let result = match plan.engine {
                ActiveEngine::Agy => {
                    let prompt = match plan.focus.as_deref() {
                        Some(f) => format!("/compact {f}"),
                        None => "/compact".to_owned(),
                    };
                    run_agy_for_slash(
                        &daemon,
                        &target,
                        &overrides,
                        &model_catalog,
                        &session_pool,
                        plan.transport,
                        Some(&plan.session_id),
                        &prompt,
                        synth_id,
                        progress.sender(),
                        &running,
                        true,
                        Some(super::persistent_watchdog::COMPACT_MAX_WALL),
                    )
                    .map(|_| ())
                }
                ActiveEngine::Codex => {
                    let Some(env) = resolve_target_exec_env(&daemon, &target) else {
                        let card = progress.finish(false);
                        if let Some((c, ref s)) = card {
                            let _ = target_api.trace_collapse_v2(target_ch, synth_id, c, s);
                        }
                        notify_slash_or_channel(
                            patch_target.as_ref(),
                            &target_api,
                            target_ch,
                            COLOR_RED,
                            locale.pick("❌ Compact Failed", "❌ 压缩失败"),
                            "runtime_unsupported",
                            locale,
                        );
                        return;
                    };
                    let cfg_exe = match &target {
                        ExactSlashTarget::Route(r) => match &r.spec.runtime {
                            DaemonRuntimeSpec::Codex { executable, .. } => {
                                Some(executable.as_path())
                            }
                            _ => None,
                        },
                        _ => None,
                    };
                    let cfg_home = match &target {
                        ExactSlashTarget::Route(r) => match &r.spec.runtime {
                            DaemonRuntimeSpec::Codex { codex_home, .. } => {
                                Some(codex_home.as_path())
                            }
                            _ => None,
                        },
                        _ => None,
                    };
                    let exe = engines::resolve_codex_executable(cfg_exe);
                    let (model, effort, _, mut spec) = build_codex_spec_for_slash(
                        &daemon,
                        &target,
                        &overrides,
                        &exe,
                        &env.cwd,
                        &env.add_dirs,
                        &env.state_dir,
                        cfg_home,
                        env.sandbox,
                        Some(&plan.session_id),
                    );
                    spec.model = &model;
                    spec.effort = &effort;
                    let scope_id = if target.is_clone() {
                        target.lane_key()
                    } else {
                        target.bot_actor()
                    };
                    session_pool
                        .run_codex_compact(scope_id, &spec, progress.sender(), &running, || {})
                        .map(|out| {
                            codex_tokens = out.last_tokens;
                        })
                }
                ActiveEngine::Grok => Err("grok_unsupported"),
            };

            let progress_card = progress.finish_err(result.as_ref().err().copied());
            if let Some((card, ref summary)) = progress_card {
                if result.is_ok() {
                    let _ = target_api.trace_delete_or_collapse_v2_by_id(target_ch, card, summary);
                } else {
                    let _ = target_api.trace_collapse_v2(target_ch, synth_id, card, summary);
                }
            }
            match result {
                Ok(()) => {
                    let after = resolve_target_context(&daemon, &target, &overrides);
                    let body = format_compact_summary_body(
                        plan.engine,
                        plan.focus.as_deref(),
                        before.as_ref(),
                        after.as_ref(),
                        codex_tokens,
                        locale,
                    );
                    notify_slash_or_channel(
                        patch_target.as_ref(),
                        &target_api,
                        target_ch,
                        COLOR_GREEN,
                        locale.pick("🗜️ Context Compacted", "🗜️ 上下文已压缩"),
                        &body,
                        locale,
                    );
                }
                Err(reason) => {
                    let mapped = if reason == "active_wall_limit" {
                        "compact_timeout"
                    } else {
                        reason
                    };
                    notify_slash_or_channel(
                        patch_target.as_ref(),
                        &target_api,
                        target_ch,
                        COLOR_RED,
                        locale.pick("❌ Compact Failed", "❌ 压缩失败"),
                        &format!("{}\n(`{mapped}`)", failure_notice_in(mapped, locale)),
                        locale,
                    );
                }
            }
        });
}

pub(crate) fn handle_cmd_slash(
    ctx: &SlashContext<'_>,
    parsed: ParsedSlashInteraction,
    locale: Locale,
) {
    let Some(ipc_ctx) = ctx.ipc_ctx else {
        respond_error_card(
            ctx.api,
            &parsed.interaction_id,
            &parsed.token,
            locale.pick("Runtime IPC context unavailable.", "运行时上下文暂不可用。"),
            locale,
        );
        return;
    };
    let target = find_exact_target_for_channel(ctx.daemon, ctx.clones, parsed.channel_id);
    let raw_cmd = parsed
        .string_options
        .get("command")
        .map(String::as_str)
        .unwrap_or("");
    let raw_prompt = parsed.string_options.get("prompt").map(String::as_str);
    if target.is_none()
        && let Some(super::slash::RouteOwner::RemoteNode {
            node_id, online, ..
        }) = super::slash::resolve_channel_route_owner(ctx, parsed.channel_id)
    {
        super::slash::proxy_remote_slash_command(
            ctx,
            &node_id,
            online,
            "cmd",
            parsed.channel_id,
            &parsed.interaction_id,
            &parsed.application_id,
            &parsed.token,
            parsed.is_owner,
            json!({ "command": raw_cmd, "prompt": raw_prompt }),
            locale,
        );
        return;
    }
    let in_flight = target
        .as_ref()
        .is_some_and(|t| is_target_busy(ctx, ipc_ctx, t));
    let plan = match validate_cmd_request(
        target.as_ref(),
        ctx.overrides,
        in_flight,
        raw_cmd,
        raw_prompt,
        locale,
    ) {
        Ok(p) => p,
        Err(msg) => {
            respond_error_card(ctx.api, &parsed.interaction_id, &parsed.token, &msg, locale);
            return;
        }
    };
    let Some(target) = target else {
        return;
    };
    if !ctx
        .api
        .respond_interaction_deferred_ephemeral(&parsed.interaction_id, &parsed.token)
    {
        return;
    }

    let slash_api = Arc::clone(ctx.api);
    let target_api = ipc_ctx
        .clients
        .get(target.bot_actor())
        .cloned()
        .unwrap_or_else(|| Arc::clone(ctx.api));
    let synth_id = parsed
        .interaction_id
        .parse::<u64>()
        .ok()
        .and_then(Id::new)
        .unwrap_or(Id::MIN);
    spawn_cmd_worker(
        Arc::clone(ipc_ctx),
        target,
        plan,
        target_api,
        Some((slash_api, parsed.application_id, parsed.token)),
        synth_id,
        locale,
    );
}

fn spawn_cmd_worker(
    ipc_ctx: Arc<super::desktop_ipc::DesktopIpcContext>,
    target: ExactSlashTarget,
    plan: CmdPlan,
    target_api: Arc<crate::preview::DiscordPreview>,
    patch_target: Option<(Arc<crate::preview::DiscordPreview>, String, String)>,
    synth_id: Id,
    locale: Locale,
) {
    let daemon = Arc::clone(&ipc_ctx.daemon);
    let conv_locks = Arc::clone(&ipc_ctx.conv_locks);
    let telemetry = Arc::clone(&ipc_ctx.telemetry);
    let clones = Arc::clone(&ipc_ctx.clones);
    let overrides = Arc::clone(&ipc_ctx.overrides);
    let model_catalog = Arc::clone(&ipc_ctx.model_catalog);
    let session_pool = Arc::clone(&ipc_ctx.session_pool);
    let live = Arc::clone(&ipc_ctx.live);
    let lane_ctx_opt = ipc_ctx.lane_contexts.get(target.lane_key()).cloned();
    let cancel_flag = if target.is_clone() {
        clones.canceller_for(target.lane_key())
    } else {
        lane_ctx_opt
            .as_ref()
            .map(|lc| Arc::clone(&lc.active_cancelled))
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)))
    };

    let _ = thread::Builder::new()
        .name("slash-cmd".to_owned())
        .spawn(move || {
            let Some(target_ch) = Id::new(target.channel_id()) else {
                if let Some((ref api, ref app_id, ref tok)) = patch_target {
                    patch_notice_card(
                        api,
                        app_id,
                        tok,
                        COLOR_RED,
                        locale.pick("❌ Failed", "❌ 执行失败"),
                        "invalid_channel",
                        locale,
                    );
                }
                return;
            };
            let (lock_kind, lock_key) = if target.is_clone() {
                ("clone", target.lane_key())
            } else {
                ("bot", target.bot_actor())
            };
            let Some(_conv_guard) = conv_locks.try_lock(lock_kind, lock_key) else {
                notify_slash_or_channel(
                    patch_target.as_ref(),
                    &target_api,
                    target_ch,
                    COLOR_AMBER,
                    locale.pick("⏳ Busy", "⏳ 当前繁忙"),
                    locale.pick(
                        "Another turn is currently running on this session. Wait or `/stop` first.",
                        "当前会话正在执行其他任务，请等待完成或先敲 `/stop`。",
                    ),
                    locale,
                );
                return;
            };
            let _route_guard = if !target.is_clone() {
                telemetry
                    .lanes
                    .get(target.lane_key())
                    .map(|l| l.enter_in_flight())
            } else {
                None
            };
            let _clone_guard = if target.is_clone() {
                Some(clones.enter_in_flight(target.lane_key()))
            } else {
                None
            };
            cancel_flag.store(false, Ordering::Release);
            let _cancel_guard = ResetBoolGuard(Arc::clone(&cancel_flag));

            let ws_root = resolve_target_exec_env(&daemon, &target).map(|e| e.cwd);
            let header = format!("-# ⚡ `/cmd {}`", plan.command);
            let progress = ProgressHandle::start_standalone_with_stop(
                Arc::clone(&target_api),
                target_ch,
                synth_id,
                ws_root.clone(),
                Some(header),
                Some(target.lane_key().to_owned()),
            );
            let running = || {
                live.load(Ordering::Acquire)
                    && !super::is_hard_stopping()
                    && !cancel_flag.load(Ordering::Acquire)
            };
            let ov = overrides.get(target.lane_key());
            let run_res: crate::lane_runtime::Result<EngineTurnOutput> = match plan.engine {
                ActiveEngine::Agy => {
                    let agy_fresh = ov.as_ref().is_some_and(|o| o.fresh_engines.contains("agy"));
                    let existing_sid = if agy_fresh {
                        None
                    } else {
                        ov.as_ref()
                            .and_then(|o| o.engine_sessions.get("agy").cloned())
                            .or_else(|| match &target {
                                ExactSlashTarget::Clone(c) => c.engine_sessions.get("agy").cloned(),
                                ExactSlashTarget::Route(r) => match &r.spec.runtime {
                                    DaemonRuntimeSpec::Agy { conversation, .. } => {
                                        Some(conversation.clone())
                                    }
                                    _ => None,
                                },
                            })
                            .filter(|s| !s.trim().is_empty() && s != PLACEHOLDER_AGY_CONV_ID)
                    };
                    let wire_prompt = if plan.prompt.is_empty() {
                        format!("/{}", plan.command)
                    } else {
                        format!("/{} {}", plan.command, plan.prompt)
                    };
                    run_agy_for_slash(
                        &daemon,
                        &target,
                        &overrides,
                        &model_catalog,
                        &session_pool,
                        plan.transport,
                        existing_sid.as_deref(),
                        &wire_prompt,
                        synth_id,
                        progress.sender(),
                        &running,
                        false,
                        None,
                    )
                }
                ActiveEngine::Codex => {
                    let Some(env) = resolve_target_exec_env(&daemon, &target) else {
                        let card = progress.finish(false);
                        if let Some((c, ref s)) = card {
                            let _ = target_api.trace_collapse_v2(target_ch, synth_id, c, s);
                        }
                        notify_slash_or_channel(
                            patch_target.as_ref(),
                            &target_api,
                            target_ch,
                            COLOR_RED,
                            locale.pick("❌ Command Failed", "❌ 命令执行失败"),
                            "runtime_unsupported",
                            locale,
                        );
                        return;
                    };
                    let existing_sid = ov
                        .as_ref()
                        .and_then(|o| o.engine_sessions.get("codex").cloned())
                        .or_else(|| match &target {
                            ExactSlashTarget::Clone(c) => c.engine_sessions.get("codex").cloned(),
                            ExactSlashTarget::Route(r) => match &r.spec.runtime {
                                DaemonRuntimeSpec::Codex { session_id, .. } => session_id.clone(),
                                _ => None,
                            },
                        })
                        .filter(|s| !s.trim().is_empty());
                    let cfg_exe = match &target {
                        ExactSlashTarget::Route(r) => match &r.spec.runtime {
                            DaemonRuntimeSpec::Codex { executable, .. } => {
                                Some(executable.as_path())
                            }
                            _ => None,
                        },
                        _ => None,
                    };
                    let cfg_home = match &target {
                        ExactSlashTarget::Route(r) => match &r.spec.runtime {
                            DaemonRuntimeSpec::Codex { codex_home, .. } => {
                                Some(codex_home.as_path())
                            }
                            _ => None,
                        },
                        _ => None,
                    };
                    let exe = engines::resolve_codex_executable(cfg_exe);
                    let (model, effort, _, mut spec) = build_codex_spec_for_slash(
                        &daemon,
                        &target,
                        &overrides,
                        &exe,
                        &env.cwd,
                        &env.add_dirs,
                        &env.state_dir,
                        cfg_home,
                        env.sandbox,
                        existing_sid.as_deref(),
                    );
                    spec.model = &model;
                    spec.effort = &effort;
                    let scope_id = if target.is_clone() {
                        target.lane_key()
                    } else {
                        target.bot_actor()
                    };
                    if plan.command == "review" {
                        let rev_target = if plan.prompt.is_empty() {
                            CodexReviewTarget::UncommittedChanges
                        } else {
                            CodexReviewTarget::Custom(plan.prompt.clone())
                        };
                        session_pool.run_codex_review(
                            scope_id,
                            &spec,
                            rev_target,
                            None,
                            progress.sender(),
                            &running,
                            || {},
                        )
                    } else {
                        session_pool.run_codex_turn_with_mode(
                            scope_id,
                            &spec,
                            &plan.prompt,
                            None,
                            CodexTurnMode::Plan,
                            progress.sender(),
                            &running,
                            || {},
                        )
                    }
                }
                ActiveEngine::Grok => Err("grok_unsupported"),
            };

            let progress_card = progress.finish_err(run_res.as_ref().err().copied());
            if let Some((card, ref summary)) = progress_card {
                if run_res.is_ok() {
                    let _ = target_api.trace_delete_or_collapse_v2_by_id(target_ch, card, summary);
                } else {
                    let _ = target_api.trace_collapse_v2(target_ch, synth_id, card, summary);
                }
            }
            let out = match run_res {
                Ok(o) => o,
                Err(reason) => {
                    notify_slash_or_channel(
                        patch_target.as_ref(),
                        &target_api,
                        target_ch,
                        COLOR_RED,
                        locale.pick("❌ Command Failed", "❌ 命令执行失败"),
                        &format!("{}\n(`{reason}`)", failure_notice_in(reason, locale)),
                        locale,
                    );
                    return;
                }
            };

            if let ExactSlashTarget::Clone(ref c) = target {
                let _ = clones.update_session_and_engine(
                    &c.clone_id,
                    plan.engine,
                    out.session_id.as_deref(),
                );
                let _ = overrides.record_engine_session(
                    std::slice::from_ref(&c.clone_id),
                    plan.engine,
                    out.session_id.as_deref(),
                );
            } else if let ExactSlashTarget::Route(ref r) = target {
                let siblings = sibling_lane_keys(&daemon, r);
                let _ = overrides.record_engine_session(
                    &siblings,
                    plan.engine,
                    out.session_id.as_deref(),
                );
            }
            let label = format!("/cmd {} {}", plan.command, plan.prompt);
            engines::record_handoff_turn(
                &daemon.config.state_dir,
                if target.is_clone() {
                    target.lane_key()
                } else {
                    target.bot_actor()
                },
                plan.engine,
                label.trim(),
                &out.text,
            );

            let trimmed = out.text.trim();
            if !trimmed.is_empty() {
                let home_dir = crate::platform::paths::user_home_dir();
                let delivery = render_for_discord_delivery_with_options(
                    trimmed,
                    &RenderContext {
                        engine: plan.engine.render_engine(),
                        workspace_root: ws_root.as_deref(),
                        home_dir: home_dir.as_deref(),
                    },
                    locale,
                    daemon.config.delivery.max_inline_chars,
                    daemon.config.delivery.render_diagrams,
                );
                match send_standalone_with_overflow_fallback(
                    &target_api,
                    target_ch,
                    &delivery,
                    0,
                    None,
                ) {
                    Ok(sent) => {
                        if let Some(last) = sent.last() {
                            if let ExactSlashTarget::Clone(ref c) = target {
                                clones.update_watermark(&c.clone_id, last.get());
                            } else if let Some(ref lc) = lane_ctx_opt {
                                bump_watermark(&lc.watermark, &lc.state_dir, *last);
                            }
                        }
                    }
                    Err(e) => {
                        notify_slash_or_channel(
                            patch_target.as_ref(),
                            &target_api,
                            target_ch,
                            COLOR_RED,
                            locale.pick("❌ Delivery Failed", "❌ 投递失败"),
                            &format!("`{e}`"),
                            locale,
                        );
                        return;
                    }
                }
            }
            if let Some((ref slash_api, ref app_id, ref tok)) = patch_target {
                let display = target.display_name(&daemon);
                patch_notice_card(
                    slash_api,
                    app_id,
                    tok,
                    COLOR_GREEN,
                    locale.pick("⚡ Command Completed", "⚡ 命令已执行"),
                    &match locale {
                        Locale::En => format!(
                            "✅ Ran `/{}` on **{display}** (<#{target_ch}>).",
                            plan.command
                        ),
                        Locale::ZhCn => format!(
                            "✅ 已在 **{display}**（<#{target_ch}>）执行 `/{}`。",
                            plan.command
                        ),
                    },
                    locale,
                );
            }
        });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        daemon::overrides::{LaneRuntimeOverride, RuntimeOverridesStore},
        daemon_config::{DaemonConfig, ValidatedDaemon},
    };
    use std::fs;

    fn sample_daemon(dir: &std::path::Path) -> ValidatedDaemon {
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key":"agybot","bot":12,"keychain_service":"s","keychain_account":"a"},
                {"actor_key":"cxp","bot":13,"keychain_service":"s","keychain_account":"b"},
                {"actor_key":"cxo","bot":14,"keychain_service":"s","keychain_account":"c"},
                {"actor_key":"desk","bot":15,"keychain_service":"s","keychain_account":"d"}
            ],
            "routes": [
                {
                    "lane_key":"agy-solo","channel":101,"bot_actor":"agybot",
                    "surface":{"kind":"private_solo"},
                    "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-4-neon-high"],"transport":"persistent"}
                },
                {
                    "lane_key":"agy-collab","channel":102,"bot_actor":"agybot",
                    "surface":{"kind":"private_collab","peers":["cxp"]},
                    "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-4-neon-high"]}
                },
                {
                    "lane_key":"cxp-solo","channel":201,"bot_actor":"cxp",
                    "surface":{"kind":"private_solo"},
                    "runtime":{"kind":"codex","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"codex_home":dir.join("cxp"),"session_id":"tid-123","model":"gpt-6.3-astra","effort":"low","transport":"persistent"}
                },
                {
                    "lane_key":"cxo-solo","channel":202,"bot_actor":"cxo",
                    "surface":{"kind":"private_solo"},
                    "runtime":{"kind":"codex","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"codex_home":dir.join("cxo"),"session_id":"tid-456","model":"gpt-6.3-astra","effort":"low","transport":"one_shot"}
                },
                {
                    "lane_key":"desk-solo","channel":301,"bot_actor":"desk",
                    "surface":{"kind":"private_solo"},
                    "runtime":{"kind":"desktop_pull","queue_dir":dir.join("q"),"conversation":"aaaa-bbbb"}
                },
                {
                    "lane_key":"fam-solo","channel":401,"bot_actor":"agybot",
                    "trust_domain":"family_restricted",
                    "surface":{"kind":"shared_locked","allowed_senders":[1]},
                    "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-4-neon-high"]}
                }
            ]
        });
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn autocomplete_filters_strictly_by_engine_and_domain() {
        let dir = std::env::temp_dir().join(format!("batonbird-cmd-ac-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let d = sample_daemon(&dir);
        let ov = RuntimeOverridesStore::open(&d.config.state_dir);

        // AGY solo -> 5 allowed commands
        let agy_c = build_cmd_autocomplete_choices(&d, None, &ov, 101, "", Locale::En);
        let agy_vals: Vec<&str> = agy_c.iter().map(|v| v["value"].as_str().unwrap()).collect();
        assert_eq!(agy_vals, vec!["goal", "plan", "grill-me", "boost", "learn"]);

        // Codex persistent -> review, plan
        let cx_c = build_cmd_autocomplete_choices(&d, None, &ov, 201, "", Locale::En);
        let cx_vals: Vec<&str> = cx_c.iter().map(|v| v["value"].as_str().unwrap()).collect();
        assert_eq!(cx_vals, vec!["review", "plan"]);

        // Codex one_shot, desktop, collab, restricted, unbound -> single hint item
        for ch in [202u64, 301, 102, 401, 9999] {
            let res = build_cmd_autocomplete_choices(&d, None, &ov, ch, "", Locale::En);
            assert_eq!(res.len(), 1, "ch={ch}");
            assert_eq!(res[0]["value"], UNSUPPORTED_CMD_VALUE, "ch={ch}");
        }

        // Grok override on AGY solo -> unsupported hint
        ov.set_for_lanes(
            &["agy-solo".to_owned()],
            LaneRuntimeOverride {
                engine: Some(ActiveEngine::Grok),
                ..Default::default()
            },
        )
        .unwrap();
        let grok_c = build_cmd_autocomplete_choices(&d, None, &ov, 101, "", Locale::ZhCn);
        assert_eq!(grok_c.len(), 1);
        assert_eq!(grok_c[0]["value"], UNSUPPORTED_CMD_VALUE);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn compact_and_cmd_validators_enforce_all_guardrails() {
        let dir = std::env::temp_dir().join(format!("batonbird-cmd-val-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let d = sample_daemon(&dir);
        let ov = RuntimeOverridesStore::open(&d.config.state_dir);

        let agy_t = find_exact_target_for_channel(&d, None, 101);
        assert!(
            validate_compact_request(agy_t.as_ref(), &ov, false, Some("keep x"), Locale::En)
                .is_ok()
        );
        assert!(validate_compact_request(agy_t.as_ref(), &ov, true, None, Locale::En).is_err());

        // Codex persistent accepts compact; one_shot rejects
        let cxp_t = find_exact_target_for_channel(&d, None, 201);
        let cxo_t = find_exact_target_for_channel(&d, None, 202);
        assert!(validate_compact_request(cxp_t.as_ref(), &ov, false, None, Locale::En).is_ok());
        assert!(validate_compact_request(cxo_t.as_ref(), &ov, false, None, Locale::En).is_err());

        // Desktop, collab, restricted, unbound reject compact
        for ch in [301u64, 102, 401, 9999] {
            let t = find_exact_target_for_channel(&d, None, ch);
            assert!(
                validate_compact_request(t.as_ref(), &ov, false, None, Locale::En).is_err(),
                "ch={ch}"
            );
        }

        // /cmd allowlist + required prompt rules
        assert!(
            validate_cmd_request(agy_t.as_ref(), &ov, false, "plan", Some(""), Locale::En).is_err()
        );
        assert!(
            validate_cmd_request(
                agy_t.as_ref(),
                &ov,
                false,
                "plan",
                Some("outline"),
                Locale::En
            )
            .is_ok()
        );
        assert!(
            validate_cmd_request(agy_t.as_ref(), &ov, false, "learn", None, Locale::En).is_ok()
        );
        assert!(
            validate_cmd_request(agy_t.as_ref(), &ov, false, "review", None, Locale::En).is_err()
        );
        assert!(
            validate_cmd_request(cxp_t.as_ref(), &ov, false, "review", None, Locale::En).is_ok()
        );
        assert!(
            validate_cmd_request(cxp_t.as_ref(), &ov, false, "plan", None, Locale::En).is_err()
        );
        assert!(
            validate_cmd_request(
                cxp_t.as_ref(),
                &ov,
                false,
                "plan",
                Some("steps"),
                Locale::En
            )
            .is_ok()
        );
        assert!(
            validate_cmd_request(cxp_t.as_ref(), &ov, false, "goal", Some("x"), Locale::En)
                .is_err()
        );

        // Cross-engine override on a persistent AGY Route switches transport to OneShot,
        // so Codex /compact and /cmd fail closed until explicitly configured as persistent.
        ov.set_for_lanes(
            &["agy-solo".to_owned()],
            LaneRuntimeOverride {
                engine: Some(ActiveEngine::Codex),
                engine_sessions: std::iter::once(("codex".to_owned(), "tid-ov".to_owned()))
                    .collect(),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(validate_compact_request(agy_t.as_ref(), &ov, false, None, Locale::En).is_err());
        assert!(
            validate_cmd_request(agy_t.as_ref(), &ov, false, "review", None, Locale::En).is_err()
        );

        // Grok fails closed for both /compact and /cmd
        ov.set_for_lanes(
            &["agy-solo".to_owned()],
            LaneRuntimeOverride {
                engine: Some(ActiveEngine::Grok),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(validate_compact_request(agy_t.as_ref(), &ov, false, None, Locale::En).is_err());
        assert!(
            validate_cmd_request(agy_t.as_ref(), &ov, false, "plan", Some("x"), Locale::En)
                .is_err()
        );

        // Rotated AGY route (fresh_engines contains "agy") refuses /compact fail-closed until first turn.
        let ov_rot = super::super::overrides::RuntimeOverridesStore::open(&dir.join("rot-ov"));
        ov_rot
            .rotate_engine_session(&["agy-solo".to_owned()], ActiveEngine::Agy)
            .unwrap();
        assert!(
            validate_compact_request(agy_t.as_ref(), &ov_rot, false, None, Locale::En).is_err()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// Opt-in live sandbox verification against real AGY and Codex CLIs.
    /// Run with:
    /// `BATONBIRD_LIVE_VERIFY_DIR=/path/to/scratch BATONBIRD_LIVE_AGY_BIN=/path/to/agy BATONBIRD_LIVE_CODEX_BIN=codex cargo test --offline --lib live_cross_engine_v31_sandbox -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn live_cross_engine_v31_sandbox() {
        use std::process::Command;

        let root = PathBuf::from(
            std::env::var("BATONBIRD_LIVE_VERIFY_DIR").expect("BATONBIRD_LIVE_VERIFY_DIR"),
        );
        let agy_bin = PathBuf::from(
            std::env::var("BATONBIRD_LIVE_AGY_BIN").unwrap_or_else(|_| "agy".to_owned()),
        );
        let codex_bin = PathBuf::from(
            std::env::var("BATONBIRD_LIVE_CODEX_BIN").unwrap_or_else(|_| "codex".to_owned()),
        );
        let codex_model = std::env::var("BATONBIRD_LIVE_CODEX_MODEL")
            .unwrap_or_else(|_| DEFAULT_CODEX_MODEL.to_owned());
        let home = PathBuf::from(std::env::var("HOME").expect("HOME"));

        let agy_dir = root.join("agy");
        let codex_dir = root.join("codex");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&agy_dir).unwrap();
        fs::create_dir_all(&codex_dir).unwrap();

        let pool = super::super::session_pool::EngineSessionPool::new();

        // 1. Live AGY ACP: turn 1 -> read tokens -> /compact -> checkpoint -> follow-up -> /plan
        let agy_models = vec!["gemini-4-neon-high".to_owned()];
        let agy_spec = AgyTurnSpec {
            guild: Id::new(1).unwrap(),
            owner: Id::new(2).unwrap(),
            bot: Id::new(3).unwrap(),
            channel: Id::new(4).unwrap(),
            profile: Id::new(5).unwrap(),
            worker: Id::new(6).unwrap(),
            conversation: PLACEHOLDER_AGY_CONV_ID,
            models: &agy_models,
            executable: &agy_bin,
            cwd: &agy_dir,
            state_dir: &agy_dir,
            add_dirs: &[],
            system_prompt_file: None,
            sandbox: true,
            model_override: Some("gemini-4-neon-high"),
            planner_override: None,
            effort_override: None,
            dynamic_models: &agy_models,
        };
        let a1 = pool
            .run_agy_turn(
                "live-agy",
                &agy_spec,
                false,
                "Remember codeword DELTA-77. Reply ONLY 'OK'.",
                None,
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .expect("agy turn 1");
        let agy_sid = a1.session_id.expect("agy sid");
        let agy_brain = home.join(".gemini/antigravity-cli/brain").join(&agy_sid);
        let agy_tx = agy_brain.join(".system_generated/logs/transcript.jsonl");
        let before_agy =
            context_tokens::read_agy_transcript_tokens(&agy_tx).expect("agy before compact tokens");
        println!(
            "LIVE_AGY_T1 sid={agy_sid} reply={:?} tokens={}",
            a1.text,
            before_agy.format_compact()
        );

        let ac = pool
            .run_agy_turn(
                "live-agy",
                &agy_spec,
                false,
                "/compact",
                Some(&agy_sid),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .expect("agy compact");
        let after_agy =
            context_tokens::read_agy_transcript_tokens(&agy_tx).expect("agy after compact tokens");
        println!(
            "LIVE_AGY_COMPACT reply={:?} post_checkpoint={} ck_out={:?}",
            ac.text, after_agy.post_checkpoint, after_agy.checkpoint_output_tokens
        );
        assert!(
            after_agy.post_checkpoint,
            "expected CHECKPOINT after /compact"
        );

        let a2 = pool
            .run_agy_turn(
                "live-agy",
                &agy_spec,
                false,
                "What was the codeword? Reply in 3 words.",
                Some(&agy_sid),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .expect("agy post-compact follow-up");
        let after_a2 = context_tokens::read_agy_transcript_tokens(&agy_tx).unwrap();
        println!(
            "LIVE_AGY_FOLLOWUP reply={:?} tokens={} post_checkpoint={}",
            a2.text,
            after_a2.format_compact(),
            after_a2.post_checkpoint
        );
        assert!(
            a2.text.contains("DELTA-77"),
            "agy should retain codeword after /compact: {}",
            a2.text
        );
        assert!(!after_a2.post_checkpoint);

        let ap = pool
            .run_agy_turn(
                "live-agy",
                &agy_spec,
                false,
                "/plan Write a 2-bullet plan to say hello. Do not execute anything.",
                Some(&agy_sid),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .expect("agy /plan");
        println!("LIVE_AGY_PLAN reply={:?}", ap.text);
        assert!(!ap.text.trim().is_empty());

        // 2. Live Codex app-server: git init -> turn 1 -> tokens -> compact -> follow-up -> review -> plan -> reset
        assert!(
            Command::new("git")
                .args(["init", "-q"])
                .current_dir(&codex_dir)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["config", "user.email", "test@example.com"])
                .current_dir(&codex_dir)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["config", "user.name", "Test"])
                .current_dir(&codex_dir)
                .status()
                .unwrap()
                .success()
        );
        fs::write(
            codex_dir.join("calc.py"),
            "def add(a, b):\n    return a + b\n",
        )
        .unwrap();
        assert!(
            Command::new("git")
                .args(["add", "calc.py"])
                .current_dir(&codex_dir)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["commit", "-q", "-m", "init"])
                .current_dir(&codex_dir)
                .status()
                .unwrap()
                .success()
        );

        let cx_spec = CodexTurnSpec {
            executable: &codex_bin,
            cwd: &codex_dir,
            state_dir: &codex_dir,
            add_dirs: &[],
            codex_home: None,
            model: &codex_model,
            effort: "low",
            fast: false,
            sandbox: true,
            restricted: false,
            session_id: None,
            fork_session: false,
        };
        let c1 = pool
            .run_codex_turn(
                "live-cx",
                &cx_spec,
                "Remember codeword GAMMA-55. Reply ONLY 'OK'.",
                None,
                None,
                &|| true,
                || {},
            )
            .expect("codex turn 1");
        let cx_sid = c1.session_id.expect("codex sid");
        let cx_sessions = home.join(".codex/sessions");
        let before_cx = context_tokens::read_codex_session_tokens(&cx_sessions, &cx_sid);
        println!(
            "LIVE_CODEX_T1 sid={cx_sid} reply={:?} tokens={:?}",
            c1.text,
            before_cx
                .as_ref()
                .map(context_tokens::ContextTokenUsage::format_compact)
        );

        let cx_spec_s = CodexTurnSpec {
            session_id: Some(&cx_sid),
            ..cx_spec
        };
        let cmp = pool
            .run_codex_compact("live-cx", &cx_spec_s, None, &|| true, || {})
            .expect("codex compact");
        let after_cx = context_tokens::read_codex_session_tokens(&cx_sessions, &cx_sid);
        println!(
            "LIVE_CODEX_COMPACT rpc_tokens={:?} rollout_tokens={:?}",
            cmp.last_tokens,
            after_cx
                .as_ref()
                .map(context_tokens::ContextTokenUsage::format_compact)
        );

        let c2 = pool
            .run_codex_turn(
                "live-cx",
                &cx_spec_s,
                "What was the codeword? Reply in 3 words.",
                None,
                None,
                &|| true,
                || {},
            )
            .expect("codex follow-up");
        println!("LIVE_CODEX_FOLLOWUP reply={:?}", c2.text);
        assert!(
            c2.text.contains("GAMMA-55"),
            "codex should retain codeword after compact: {}",
            c2.text
        );

        fs::write(
            codex_dir.join("calc.py"),
            "def add(a, b):\n    return a - b  # regression bug\n",
        )
        .unwrap();
        let rev = pool
            .run_codex_review(
                "live-cx",
                &cx_spec_s,
                CodexReviewTarget::UncommittedChanges,
                None,
                None,
                &|| true,
                || {},
            )
            .expect("codex review");
        println!("LIVE_CODEX_REVIEW reply={:?}", rev.text);
        assert!(
            !rev.text.trim().is_empty()
                && (rev.text.contains("subtract")
                    || rev.text.contains("a - b")
                    || rev.text.contains("add")),
            "expected review to flag bug: {}",
            rev.text
        );

        let plan = pool
            .run_codex_turn_with_mode(
                "live-cx",
                &cx_spec_s,
                "Make a 2-step plan to add a README file. Keep it under 40 words.",
                None,
                CodexTurnMode::Plan,
                None,
                &|| true,
                || {},
            )
            .expect("codex plan");
        println!("LIVE_CODEX_PLAN reply={:?}", plan.text);
        assert!(!plan.text.trim().is_empty());

        let back = pool
            .run_codex_turn(
                "live-cx",
                &cx_spec_s,
                "Reply ONLY 'RESET_OK'.",
                None,
                None,
                &|| true,
                || {},
            )
            .expect("codex back to default");
        println!("LIVE_CODEX_RESET reply={:?}", back.text);
        assert!(back.text.contains("RESET_OK"));

        pool.shutdown_all();
        let _ = fs::remove_dir_all(&agy_brain);
        let _ = fs::remove_dir_all(&root);
        fn remove_rollouts(dir: &std::path::Path, tid: &str, depth: usize) {
            if depth == 0 {
                return;
            }
            if let Ok(entries) = fs::read_dir(dir) {
                for e in entries.flatten() {
                    let p = e.path();
                    if p.is_dir() {
                        remove_rollouts(&p, tid, depth - 1);
                    } else if p
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("rollout-") && n.contains(tid))
                    {
                        let _ = fs::remove_file(&p);
                    }
                }
            }
        }
        remove_rollouts(&cx_sessions, &cx_sid, 4);
    }
}
