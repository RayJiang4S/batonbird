//! Minimal 0-Token Ephemeral Discord slash commands (`/status`, `/model`,
//! `/quota`, `/stop`), startup Guild Bulk Overwrite definitions, persistent
//! `<state_dir>/runtime-overrides.json`, and shared 60s TTL quota cache.
use super::{
    clone::CloneRegistry,
    engines::ActiveEngine,
    model_catalog::ModelCatalogStore,
    slash_model::{effective_lane_model_and_pool, respond_model_panel_with_swr_in},
    telemetry::DaemonTelemetry,
};
use crate::{
    collab::{CollabLedger, is_restricted_shared_domain},
    daemon_config::{
        BotSpec, CompiledRoute, DaemonRuntimeSpec, RouteSurfaceSpec, SlashCommandKind,
        ValidatedDaemon,
    },
    desktop_pull::DesktopHub,
    i18n::Locale,
    lane_runtime::{ButtonAction, ParsedButtonInteraction},
    live_trace::now_epoch_secs,
    preview::DiscordPreview,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    num::NonZeroU64 as Id,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

pub use super::overrides::{
    LaneRuntimeOverride, RuntimeOverridesStore, default_engine_for_route,
    effective_engine_for_route, has_active_override,
};
pub use super::quota::{
    COLOR_AMBER, COLOR_GREEN, COLOR_RED, QUOTA_REFRESH_CUSTOM_ID, QuotaBucket, QuotaPool,
    QuotaSnapshot, QuotaStore, QuotaView, alternate_healthy_pool_hint,
    alternate_healthy_pool_hint_in, build_quota_embed, build_quota_embed_at,
    build_quota_embed_at_in, build_quota_embed_in, build_quota_refresh_components,
    build_quota_view_components, build_quota_view_components_for_snapshot,
    build_quota_view_components_for_snapshot_in, build_quota_view_components_in,
    format_local_compact_reset, format_local_mmdd_hhmm, format_local_slash_mmdd_hhmm,
    format_pool_badge, format_progress_bar, format_quota_card, format_quota_card_at,
    format_window_label, format_zh_countdown, is_pool_low, is_snapshot_stale, parse_agy_usage_json,
    parse_codex_app_server_response, parse_codex_cache_json, parse_codex_rollout_line,
    parse_grok_cache_json, parse_iso8601_utc_epoch, pool_for_model, read_codex_rollout_quota,
};
use super::quota::{LOW_QUOTA_PCT, WARN_QUOTA_PCT, format_pool_detail_value_in, pool_min_pct};
use super::slash_model::build_engine_switch_confirm_v2_in;
pub use super::slash_model::{
    apply_engine_switch, apply_model_command, build_model_autocomplete_choices,
    build_model_autocomplete_choices_in, build_model_panel, build_model_panel_in,
    build_model_v2_panel_in, validate_grok_model_switch,
};

pub(crate) fn human_bot_title(bot: &BotSpec) -> String {
    if let Some(name) = bot
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return name.to_owned();
    }
    match bot.actor_key.as_str() {
        "batonbird" => "🐦 接力鸟".to_owned(),
        other => other.to_owned(),
    }
}

const DISCORD_COMMAND_DESCRIPTION_MAX_CHARS: usize = 100;

fn clip_discord_description(prefix: &str, base: &str) -> String {
    let full = format!("{prefix}{base}");
    if full.chars().count() <= DISCORD_COMMAND_DESCRIPTION_MAX_CHARS {
        return full;
    }
    let mut clipped: String = full
        .chars()
        .take(DISCORD_COMMAND_DESCRIPTION_MAX_CHARS - 1)
        .collect();
    clipped.push('…');
    clipped
}

/// Build Discord Guild application command definitions for `sync_guild_commands`.
/// Primary descriptions use concise English; `description_localizations` and
/// `name_localizations` supply `zh-CN` and `zh-TW` natively for Discord clients.
pub fn build_guild_command_defs(cmds: &[SlashCommandKind]) -> Vec<Value> {
    build_guild_command_defs_with_prefix(cmds, None)
}

/// Build Discord Guild application command definitions with an optional prefix
/// prepended to each command's top-level `description` and `description_localizations`,
/// clipped safely on UTF-8 character boundaries to Discord's 100-character limit.
pub fn build_guild_command_defs_with_prefix(
    cmds: &[SlashCommandKind],
    prefix: Option<&str>,
) -> Vec<Value> {
    let mut defs: Vec<Value> = cmds
        .iter()
        .map(|cmd| match cmd {
            SlashCommandKind::Status => json!({
                "name": "status",
                "type": 1,
                "description": "0-Token live status and quota summary for this channel or all assistants",
                "description_localizations": {
                    "zh-CN": "0-Token 查看当前车道或全机运行状态与额度摘要",
                    "zh-TW": "0-Token 查看目前車道或全機執行狀態與額度摘要"
                },
                "options": [
                    {
                        "name": "scope",
                        "description": "Scope (defaults to current channel)",
                        "description_localizations": {
                            "zh-CN": "查看范围（默认当前频道）",
                            "zh-TW": "查看範圍（預設目前頻道）"
                        },
                        "type": 3,
                        "required": false,
                        "choices": [
                            {
                                "name": "current - This channel",
                                "name_localizations": {
                                    "zh-CN": "current - 当前频道",
                                    "zh-TW": "current - 目前頻道"
                                },
                                "value": "current"
                            },
                            {
                                "name": "all - All assistants",
                                "name_localizations": {
                                    "zh-CN": "all - 全机总览",
                                    "zh-TW": "all - 全機總覽"
                                },
                                "value": "all"
                            }
                        ]
                    }
                ]
            }),
            SlashCommandKind::Model => json!({
                "name": "model",
                "type": 1,
                "description": "Open model, effort, and engine selector (live for headless and desktop AGY models)",
                "description_localizations": {
                    "zh-CN": "打开当前频道模型与思考强度选型卡（无头热切，桌面可切目标模型）",
                    "zh-TW": "開啟目前頻道模型與思考強度選型卡（無頭熱切，桌面可切目標模型）"
                }
            }),
            SlashCommandKind::Quota => json!({
                "name": "quota",
                "type": 1,
                "description": "0-Token live quota balances and reset countdowns for AGY, Codex, and Grok",
                "description_localizations": {
                    "zh-CN": "0-Token 查看 AGY / Grok / Codex 实时额度余量与重置时间",
                    "zh-TW": "0-Token 查看 AGY / Grok / Codex 即時額度餘量與重設時間"
                }
            }),
            SlashCommandKind::Stop => json!({
                "name": "stop",
                "type": 1,
                "description": "Safely interrupt the active headless turn or trigger collab channel brake",
                "description_localizations": {
                    "zh-CN": "立即安全中断当前无头任务或触发协作频道急刹",
                    "zh-TW": "立即安全中斷目前無頭任務或觸發協作頻道急煞"
                }
            }),
            SlashCommandKind::Jobs => json!({
                "name": "jobs",
                "type": 1,
                "description": "0-Token scheduled jobs dashboard (by assistant, cadence, tier, or issues)",
                "description_localizations": {
                    "zh-CN": "0-Token 查看全机自动化定时任务多维看板（按助理/周期/档位/异常）",
                    "zh-TW": "0-Token 查看全機自動化排程任務多維看板（按助理/週期/檔位/異常）"
                }
            }),
            SlashCommandKind::Compact => json!({
                "name": "compact",
                "type": 1,
                "description": "Compact the current session context natively (owner-only, idle session)",
                "description_localizations": {
                    "zh-CN": "原生压缩当前会话上下文（仅主人，需会话空闲）",
                    "zh-TW": "原生壓縮目前工作階段上下文（僅主人，需工作階段空閒）"
                },
                "options": [
                    {
                        "name": "focus",
                        "description": "Optional note on what to preserve (supported on AGY; ignored by Codex)",
                        "description_localizations": {
                            "zh-CN": "可选保留说明（AGY 支持；Codex 原生压缩会忽略）",
                            "zh-TW": "可選保留說明（AGY 支援；Codex 原生壓縮會忽略）"
                        },
                        "type": 3,
                        "required": false
                    }
                ]
            }),
            SlashCommandKind::Cmd => json!({
                "name": "cmd",
                "type": 1,
                "description": "Run a native engine command (candidates dynamically match this channel's engine)",
                "description_localizations": {
                    "zh-CN": "执行当前引擎原生命令（候选列表随当前频道引擎动态切换）",
                    "zh-TW": "執行目前引擎原生命令（候選清單隨目前頻道引擎動態切換）"
                },
                "options": [
                    {
                        "name": "command",
                        "description": "Native command for the current engine",
                        "description_localizations": {
                            "zh-CN": "当前引擎支持的原生命令",
                            "zh-TW": "目前引擎支援的原生命令"
                        },
                        "type": 3,
                        "required": true,
                        "autocomplete": true
                    },
                    {
                        "name": "prompt",
                        "description": "Optional or required prompt depending on the command",
                        "description_localizations": {
                            "zh-CN": "命令说明或指令（视命令而定是否必填）",
                            "zh-TW": "命令說明或指令（視命令而定是否必填）"
                        },
                        "type": 3,
                        "required": false
                    }
                ]
            }),
        })
        .collect();
    if let Some(p) = prefix.filter(|s| !s.is_empty()) {
        for def in &mut defs {
            if let Some(desc) = def.get("description").and_then(Value::as_str) {
                let updated = clip_discord_description(p, desc);
                def["description"] = Value::String(updated);
            }
            if let Some(locs) = def
                .get_mut("description_localizations")
                .and_then(Value::as_object_mut)
            {
                for val in locs.values_mut() {
                    if let Some(desc) = val.as_str() {
                        *val = Value::String(clip_discord_description(p, desc));
                    }
                }
            }
        }
    }
    defs
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlashInteractionKind {
    Command,
    Autocomplete,
}

#[derive(Clone, Debug)]
pub struct ParsedSlashInteraction {
    pub kind: SlashInteractionKind,
    pub interaction_id: String,
    pub application_id: String,
    pub token: String,
    pub channel_id: u64,
    pub user_id: Option<u64>,
    pub is_owner: bool,
    pub locale: Option<String>,
    pub guild_locale: Option<String>,
    pub command_name: String,
    pub string_options: BTreeMap<String, String>,
    pub bool_options: BTreeMap<String, bool>,
    pub focused_value: String,
}

pub fn parse_slash_interaction(
    frame: &Value,
    guild: Id,
    owner: Id,
) -> Option<ParsedSlashInteraction> {
    if frame["op"] != 0 || frame["t"] != "INTERACTION_CREATE" {
        return None;
    }
    let d = &frame["d"];
    let kind = match d["type"].as_u64()? {
        2 => SlashInteractionKind::Command,
        4 => SlashInteractionKind::Autocomplete,
        _ => return None,
    };
    if d["guild_id"].as_str() != Some(guild.to_string().as_str()) {
        return None;
    }
    let interaction_id = d["id"].as_str()?.to_owned();
    let application_id = d["application_id"].as_str()?.to_owned();
    let token = d["token"].as_str()?.to_owned();
    let channel_id = d["channel_id"].as_str()?.parse::<u64>().ok()?;
    let actor = d
        .pointer("/member/user")
        .or_else(|| d.get("user"))
        .filter(|v| v.is_object())?;
    let user_id = (actor["bot"] != true)
        .then(|| actor["id"].as_str().and_then(|s| s.parse::<u64>().ok()))
        .flatten();
    let is_owner = user_id == Some(owner.get());
    let command_name = d["data"]["name"].as_str()?.to_owned();

    let mut string_options = BTreeMap::new();
    let mut bool_options = BTreeMap::new();
    let mut focused_value = String::new();
    if let Some(opts) = d["data"]["options"].as_array() {
        for opt in opts {
            let Some(name) = opt["name"].as_str() else {
                continue;
            };
            if let Some(s) = opt["value"].as_str() {
                string_options.insert(name.to_owned(), s.to_owned());
                if opt["focused"] == true {
                    focused_value = s.to_owned();
                }
            } else if let Some(b) = opt["value"].as_bool() {
                bool_options.insert(name.to_owned(), b);
            }
        }
    }
    Some(ParsedSlashInteraction {
        kind,
        interaction_id,
        application_id,
        token,
        channel_id,
        user_id,
        is_owner,
        locale: d["locale"].as_str().map(str::to_owned),
        guild_locale: d["guild_locale"].as_str().map(str::to_owned),
        command_name,
        string_options,
        bool_options,
        focused_value,
    })
}

pub(crate) struct SlashContext<'a> {
    pub(crate) daemon: &'a Arc<ValidatedDaemon>,
    pub(crate) api: &'a Arc<DiscordPreview>,
    pub(crate) live_routes: &'a [CompiledRoute],
    pub(crate) cancellers: &'a BTreeMap<String, Arc<AtomicBool>>,
    pub(crate) collab_ledger: Option<&'a Arc<Mutex<CollabLedger>>>,
    pub(crate) desktop_hub: Option<&'a Arc<DesktopHub>>,
    pub(crate) telemetry: &'a Arc<DaemonTelemetry>,
    pub(crate) overrides: &'a Arc<RuntimeOverridesStore>,
    pub(crate) quota_store: &'a Arc<QuotaStore>,
    pub(crate) model_catalog: &'a Arc<ModelCatalogStore>,
    pub(crate) pagination: &'a Arc<super::pagination::PaginationStore>,
    pub(crate) echo_store: &'a Arc<super::media::TranscriptEchoStore>,
    pub(crate) clones: Option<&'a Arc<super::clone::CloneRegistry>>,
    pub(crate) ipc_ctx: Option<&'a Arc<super::desktop_ipc::DesktopIpcContext>>,
    pub(crate) socket_path: &'a Path,
    pub(crate) readonly_slash_viewers: &'a [Id],
}

pub(crate) fn is_readonly_slash_command(command_name: &str) -> bool {
    matches!(command_name, "status" | "quota" | "jobs")
}

pub(crate) fn is_ops_slash_command(command_name: &str) -> bool {
    matches!(command_name, "stop" | "compact" | "model" | "cmd")
}

pub(crate) fn is_channel_delegated_for_ops(
    daemon: &ValidatedDaemon,
    clones: Option<&CloneRegistry>,
    user_id: u64,
    channel_id: u64,
) -> bool {
    if let Some(c) = clones.and_then(|reg| reg.find_active_by_thread_id(channel_id)) {
        return daemon.is_delegate_ops_slash_allowed_for_clone(
            user_id,
            &c.owner_bot,
            &c.trust_domain,
        );
    }
    daemon
        .routes
        .iter()
        .find(|r| r.spec.mode.is_live() && r.spec.channel.get() == channel_id)
        .is_some_and(|r| daemon.is_delegate_ops_slash_allowed_for_route(user_id, r))
}

pub(crate) fn is_lane_key_delegated_for_ops(
    daemon: &ValidatedDaemon,
    clones: Option<&CloneRegistry>,
    user_id: u64,
    lane_key: &str,
) -> bool {
    if let Some(c) = clones
        .and_then(|reg| reg.get(lane_key))
        .filter(|c| c.status == crate::daemon::clone::CloneStatus::Active)
    {
        return daemon.is_delegate_ops_slash_allowed_for_clone(
            user_id,
            &c.owner_bot,
            &c.trust_domain,
        );
    }
    daemon
        .routes
        .iter()
        .find(|r| r.spec.mode.is_live() && r.spec.lane_key == lane_key)
        .is_some_and(|r| daemon.is_delegate_ops_slash_allowed_for_route(user_id, r))
}

#[cfg(test)]
pub(crate) fn is_slash_interaction_authorized(
    parsed: &ParsedSlashInteraction,
    readonly_viewers: &[Id],
) -> bool {
    if parsed.is_owner {
        return true;
    }
    if parsed.kind != SlashInteractionKind::Command {
        return false;
    }
    parsed.user_id.is_some_and(|uid| {
        is_readonly_slash_command(&parsed.command_name)
            && readonly_viewers.iter().any(|v| v.get() == uid)
    })
}

pub(crate) fn is_slash_interaction_authorized_for_ctx(
    ctx: &SlashContext<'_>,
    parsed: &ParsedSlashInteraction,
) -> bool {
    if parsed.is_owner {
        return true;
    }
    let Some(uid) = parsed.user_id else {
        return false;
    };
    if parsed.kind == SlashInteractionKind::Command
        && is_readonly_slash_command(&parsed.command_name)
    {
        return ctx.readonly_slash_viewers.iter().any(|v| v.get() == uid)
            || ctx.daemon.is_delegate_readonly_slash_allowed(uid);
    }
    if is_ops_slash_command(&parsed.command_name) {
        return is_channel_delegated_for_ops(
            ctx.daemon,
            ctx.clones.map(std::sync::Arc::as_ref),
            uid,
            parsed.channel_id,
        );
    }
    false
}

pub(crate) fn is_readonly_component_action(action: &ButtonAction) -> bool {
    match action {
        ButtonAction::QuotaView { .. }
        | ButtonAction::QuotaRefresh { .. }
        | ButtonAction::JobsNode { .. }
        | ButtonAction::JobsOwner { .. }
        | ButtonAction::JobsView { .. }
        | ButtonAction::JobsSubfilter { .. }
        | ButtonAction::JobsRefresh { .. } => true,
        ButtonAction::PageTurn { namespace, .. } => namespace == "jobs" || namespace == "stt",
        ButtonAction::SttToggle { .. } => true,
        ButtonAction::ResumeInterrupted { .. } => false,
        ButtonAction::StopTurn { .. }
        | ButtonAction::CollabResume { .. }
        | ButtonAction::CollabClose { .. }
        | ButtonAction::ModelSelect { .. }
        | ButtonAction::ModelEngine { .. }
        | ButtonAction::ModelEngineConfirm { .. }
        | ButtonAction::ModelEngineCancel { .. }
        | ButtonAction::ModelEffort { .. }
        | ButtonAction::ModelReset { .. }
        | ButtonAction::ModelFastToggle { .. }
        | ButtonAction::LaneCompact { .. }
        | ButtonAction::LaneRotate { .. }
        | ButtonAction::JobsDispatch { .. }
        | ButtonAction::CloneArchive { .. }
        | ButtonAction::OpenCloneModal { .. }
        | ButtonAction::AskAnswer { .. }
        | ButtonAction::CockpitRefresh
        | ButtonAction::CockpitClearRecent
        | ButtonAction::CockpitBrowseClones { .. }
        | ButtonAction::CockpitNodeDetail { .. } => false,
    }
}

pub(crate) fn ops_component_lane_key(action: &ButtonAction) -> Option<&str> {
    match action {
        ButtonAction::StopTurn { lane_key, .. }
        | ButtonAction::ModelSelect { lane_key, .. }
        | ButtonAction::ModelEngine { lane_key, .. }
        | ButtonAction::ModelEngineConfirm { lane_key, .. }
        | ButtonAction::ModelEngineCancel { lane_key }
        | ButtonAction::ModelEffort { lane_key, .. }
        | ButtonAction::ModelReset { lane_key }
        | ButtonAction::ModelFastToggle { lane_key }
        | ButtonAction::LaneCompact { lane_key } => Some(lane_key.as_str()),
        _ => None,
    }
}

fn button_action_audit_tag(action: &ButtonAction) -> &'static str {
    match action {
        ButtonAction::StopTurn { .. } => "stop_turn",
        ButtonAction::CollabResume { .. } => "collab_resume",
        ButtonAction::CollabClose { .. } => "collab_close",
        ButtonAction::QuotaView { .. } => "quota_view",
        ButtonAction::QuotaRefresh { .. } => "quota_refresh",
        ButtonAction::ModelSelect { .. } => "model_select",
        ButtonAction::ModelEngine { .. } => "model_engine",
        ButtonAction::ModelEngineConfirm { .. } => "model_engine_confirm",
        ButtonAction::ModelEngineCancel { .. } => "model_engine_cancel",
        ButtonAction::ModelEffort { .. } => "model_effort",
        ButtonAction::ModelReset { .. } => "model_reset",
        ButtonAction::ModelFastToggle { .. } => "model_fast_toggle",
        ButtonAction::LaneCompact { .. } => "lane_compact",
        ButtonAction::LaneRotate { .. } => "lane_rotate",
        ButtonAction::JobsNode { .. } => "jobs_node",
        ButtonAction::JobsOwner { .. } => "jobs_owner",
        ButtonAction::JobsView { .. } => "jobs_view",
        ButtonAction::JobsSubfilter { .. } => "jobs_sub",
        ButtonAction::JobsRefresh { .. } => "jobs_refresh",
        ButtonAction::JobsDispatch { .. } => "jobs_dispatch",
        ButtonAction::PageTurn { .. } => "page_turn",
        ButtonAction::CockpitRefresh => "cockpit_refresh",
        ButtonAction::CockpitClearRecent => "cockpit_clear_recent",
        ButtonAction::CockpitBrowseClones { .. } => "cockpit_browse_clones",
        ButtonAction::CockpitNodeDetail { .. } => "cockpit_node_detail",
        ButtonAction::CloneArchive { .. } => "clone_archive",
        ButtonAction::OpenCloneModal { .. } => "open_clone_modal",
        ButtonAction::AskAnswer { .. } => "ask_answer",
        ButtonAction::ResumeInterrupted { .. } => "resume_interrupted",
        ButtonAction::SttToggle { .. } => "stt_toggle",
    }
}

fn build_delegate_interaction_audit_event(
    kind_field: &str,
    target: &str,
    access: &str,
    acting_user: u64,
    resource_owner: Id,
    channel_id: u64,
    delegate_label: Option<&str>,
) -> Value {
    let mut evt = json!({
        kind_field: target,
        "access": access,
        "acting_user": acting_user,
        "resource_owner": resource_owner,
        "channel": channel_id,
    });
    if let Some(lbl) = delegate_label {
        evt["delegate_label"] = json!(lbl);
    }
    evt
}

#[cfg(test)]
pub(crate) fn is_component_interaction_authorized(
    parsed: &ParsedButtonInteraction,
    readonly_viewers: &[Id],
) -> bool {
    parsed.is_owner
        || (is_readonly_component_action(&parsed.action)
            && readonly_viewers.iter().any(|v| v.get() == parsed.user_id))
}

pub(crate) fn is_component_interaction_authorized_for_daemon(
    daemon: &ValidatedDaemon,
    clones: Option<&CloneRegistry>,
    readonly_viewers: &[Id],
    parsed: &ParsedButtonInteraction,
) -> bool {
    if parsed.is_owner {
        return true;
    }
    if is_readonly_component_action(&parsed.action) {
        return readonly_viewers.iter().any(|v| v.get() == parsed.user_id)
            || daemon.is_delegate_readonly_slash_allowed(parsed.user_id);
    }
    if let Some(lane_key) = ops_component_lane_key(&parsed.action) {
        return is_lane_key_delegated_for_ops(daemon, clones, parsed.user_id, lane_key);
    }
    false
}

/// Exact local route lookup for slash commands and panels:
/// 1. Exact `channel_id` in caller bot's `live_routes`;
/// 2. Exact `channel_id` in any live route across `daemon.routes` (allows single-entry
///    coordinator bots to operate sibling local channels);
/// 3. Exact `channel_id` in any route across `daemon.routes`.
///
/// Never falls back to an unrelated local route so federation routing and unbound
/// channels fail closed.
fn find_target_route<'a>(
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

const JOBS_DISPATCH_COOLDOWN: Duration = Duration::from_secs(30);
static JOBS_DISPATCH_COOLDOWNS: std::sync::OnceLock<
    Mutex<std::collections::HashMap<String, Instant>>,
> = std::sync::OnceLock::new();

fn check_and_record_jobs_cooldown(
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
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    channel_id: u64,
) -> Option<CompiledRoute> {
    if let Some(reg) = clones
        && let Some(rec) = reg.find_by_thread_id(channel_id)
        && let Some(synth) = super::clone::synthesize_compiled_route(daemon, &rec)
    {
        return Some(synth);
    }
    find_target_route(daemon, live_routes, channel_id).map(|r| refresh_hot_desktop_route(daemon, r))
}

pub(crate) fn find_route_or_clone_by_lane_key(
    daemon: &ValidatedDaemon,
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    lane_key: &str,
) -> Option<CompiledRoute> {
    if let Some(r) = find_route_by_lane_key(daemon, lane_key) {
        return Some(refresh_hot_desktop_route(daemon, r));
    }
    let reg = clones?;
    let rec = reg.get(lane_key)?;
    super::clone::synthesize_compiled_route(daemon, &rec)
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

fn locale_wire_str(locale: Locale) -> &'static str {
    match locale {
        Locale::En => "en",
        Locale::ZhCn => "zh-CN",
    }
}

fn remote_offline_notice_card(node_id: &str, reason: &str, locale: Locale) -> Value {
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
                super::federation::control::PATH_CONTROL_SLASH,
                &req_body,
                super::federation::control::REMOTE_SLASH_TIMEOUT,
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
                super::federation::control::PATH_CONTROL_COMPONENT,
                &req_body,
                super::federation::control::REMOTE_SLASH_TIMEOUT,
            ) {
                Ok(resp) => resp.get("v2_payload").cloned().unwrap_or_else(|| {
                    remote_offline_notice_card(&node_owned, "bad_response", locale)
                }),
                Err(err) => remote_offline_notice_card(&node_owned, &err, locale),
            };
            let _ = api.patch_interaction_original_v2(&app_id, &tok, &v2);
        });
}

fn has_same_owner_nodes(ctx: &SlashContext<'_>) -> bool {
    ctx.ipc_ctx
        .and_then(|c| c.federation.as_ref())
        .is_some_and(|f| !f.same_owner_nodes().is_empty())
}

fn lane_in_flight(
    telemetry: &DaemonTelemetry,
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    lane_key: &str,
) -> bool {
    telemetry
        .lanes
        .get(lane_key)
        .is_some_and(super::telemetry::LaneTelemetry::is_in_flight)
        || clones.is_some_and(|reg| reg.is_in_flight(lane_key))
}

pub(crate) fn sync_clone_override(
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    overrides: &RuntimeOverridesStore,
    lane_key: &str,
) {
    if let Some(reg) = clones
        && let Some(rec) = reg.get(lane_key)
    {
        let ov = overrides.get(lane_key);
        let _ = reg.sync_override_from_slash(lane_key, ov.clone());
        if let Some(ref actor) = rec.desktop_actor {
            let lp_key = super::overrides::local_peer_override_key(actor);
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

pub(crate) fn status_action_rows_in(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::clone::CloneRegistry>>,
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
    clones: Option<&Arc<super::clone::CloneRegistry>>,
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
    clones: Option<&Arc<super::clone::CloneRegistry>>,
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
    let ov =
        super::overrides::effective_override_for_target(overrides, clones, &target.spec.lane_key);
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
    let ctx_usage = super::context_tokens::resolve_target_context_tokens(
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
    clones: Option<&Arc<super::clone::CloneRegistry>>,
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
    clones: Option<&Arc<super::clone::CloneRegistry>>,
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
                && c.status == super::clone::CloneStatus::Active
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
fn spawn_status_quota_refresh(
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
        let _ = super::emit(build_delegate_interaction_audit_event(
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
                    super::federation::control::PATH_CONTROL_AUTOCOMPLETE,
                    &json!({
                        "command": "model",
                        "channel_id": parsed.channel_id,
                        "focused": parsed.focused_value,
                        "locale": locale_wire_str(locale),
                    }),
                    super::federation::control::REMOTE_AUTOCOMPLETE_TIMEOUT,
                )
                .ok()
                .and_then(|resp| resp["choices"].as_array().cloned())
                .unwrap_or_default()
            } else {
                Vec::new()
            }
        } else if parsed.command_name == "cmd" {
            if super::slash_exec::find_exact_target_for_channel(
                ctx.daemon,
                ctx.clones,
                parsed.channel_id,
            )
            .is_some()
            {
                super::slash_exec::build_cmd_autocomplete_choices(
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
                        super::federation::control::PATH_CONTROL_AUTOCOMPLETE,
                        &json!({
                            "command": "cmd",
                            "channel_id": parsed.channel_id,
                            "focused": parsed.focused_value,
                            "locale": locale_wire_str(locale),
                        }),
                        super::federation::control::REMOTE_AUTOCOMPLETE_TIMEOUT,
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
                super::slash_exec::build_cmd_autocomplete_choices(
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
                                    super::federation::control::PATH_CONTROL_STATUS_ALL,
                                    &json!({ "locale": locale_wire_str(locale) }),
                                    super::federation::control::REMOTE_FANOUT_TIMEOUT,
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
                                    super::federation::control::PATH_CONTROL_QUOTA,
                                    &json!({ "locale": locale_wire_str(locale) }),
                                    super::federation::control::REMOTE_FANOUT_TIMEOUT,
                                )
                            })
                            .unwrap_or_default();
                        let snap = store
                            .cached_if_fresh()
                            .unwrap_or_else(|| store.get_or_refresh());
                        let v2 = super::quota::build_quota_v2_panel_with_remote_at_in(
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
                let v2 = super::quota::build_quota_v2_panel_in(&cached, locale);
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
                    let v2 = super::quota::build_quota_v2_panel_in(&snap, locale);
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
                                    super::federation::control::PATH_CONTROL_JOBS,
                                    &json!({ "locale": locale_wire_str(locale) }),
                                    super::federation::control::REMOTE_FANOUT_TIMEOUT,
                                )
                            })
                            .unwrap_or_default();
                        let remote_nodes: Vec<super::jobs::RemoteNodeJobs> = remote_res
                            .iter()
                            .map(|(nid, res)| super::jobs::parse_remote_node_jobs(nid, res))
                            .collect();
                        let jobs_dir = daemon
                            .effective_jobs_dir()
                            .or_else(super::jobs::default_scheduled_jobs_dir);
                        let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
                        let v2 = super::jobs::build_jobs_v2_dashboard_in(
                            &snap,
                            &remote_nodes,
                            "all",
                            super::jobs::JobsView::Overview,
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
                .or_else(super::jobs::default_scheduled_jobs_dir);
            let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let pending_wakes = ctx
                .ipc_ctx
                .map(|c| c.wakes.list_pending(None))
                .unwrap_or_default();
            let v2 = super::jobs::build_jobs_v2_panel_with_wakes_in(
                &snap,
                super::jobs::JobsView::Overview,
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
            super::slash_exec::handle_compact_slash(ctx, parsed, locale);
        }
        "cmd" => {
            super::slash_exec::handle_cmd_slash(ctx, parsed, locale);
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
        let _ = super::emit(build_delegate_interaction_audit_event(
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
                                    super::federation::control::PATH_CONTROL_QUOTA,
                                    &json!({ "locale": locale_wire_str(locale), "force": true }),
                                    super::federation::control::REMOTE_FANOUT_TIMEOUT,
                                )
                            })
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    let snap = store.force_refresh();
                    let v2 = if qv == QuotaView::Overview {
                        super::quota::build_quota_v2_panel_with_remote_at_in(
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
            super::slash_exec::handle_compact_button(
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
            let res = super::desktop_ipc::handle_session_rotate(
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
            let cur_ov = super::overrides::effective_override_for_target(
                ctx.overrides,
                ctx.clones,
                &target.spec.lane_key,
            );
            let cur_eng = super::overrides::effective_engine_for_route(&target, cur_ov.as_ref());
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
                } => (super::jobs::JobsView::parse(&view), subfilter, node, owner),
                ButtonAction::JobsOwner {
                    view,
                    subfilter,
                    node,
                    owner,
                } => (super::jobs::JobsView::parse(&view), subfilter, node, owner),
                ButtonAction::JobsView { view, node, owner } => (
                    super::jobs::JobsView::parse(&view),
                    "all".to_owned(),
                    node,
                    owner,
                ),
                ButtonAction::JobsSubfilter {
                    view,
                    subfilter,
                    node,
                    owner,
                } => (super::jobs::JobsView::parse(&view), subfilter, node, owner),
                ButtonAction::JobsRefresh {
                    view,
                    subfilter,
                    node,
                    owner,
                } => (super::jobs::JobsView::parse(&view), subfilter, node, owner),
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
                                    super::federation::control::PATH_CONTROL_JOBS,
                                    &json!({ "locale": locale_wire_str(locale) }),
                                    super::federation::control::REMOTE_FANOUT_TIMEOUT,
                                )
                            })
                            .unwrap_or_default();
                        let remote_nodes: Vec<super::jobs::RemoteNodeJobs> = remote_res
                            .iter()
                            .map(|(nid, res)| super::jobs::parse_remote_node_jobs(nid, res))
                            .collect();
                        let jobs_dir = daemon
                            .effective_jobs_dir()
                            .or_else(super::jobs::default_scheduled_jobs_dir);
                        let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
                        let v2 = super::jobs::build_jobs_v2_dashboard_in(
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
                .or_else(super::jobs::default_scheduled_jobs_dir);
            let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let pending_wakes = ctx
                .ipc_ctx
                .map(|c| c.wakes.list_pending(None))
                .unwrap_or_default();
            let v2 = super::jobs::build_jobs_v2_dashboard_in(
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
                            super::federation::control::PATH_CONTROL_JOBS_DISPATCH,
                            &json!({ "job_id": jid_owned, "locale": locale_wire_str(locale) }),
                            super::federation::control::REMOTE_SLASH_TIMEOUT,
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
                .or_else(super::jobs::default_scheduled_jobs_dir);
            let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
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
                super::jobs::owner_display_label_in(&job.owner, Some(ctx.daemon), locale);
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
            let prompt = super::jobs::build_job_troubleshoot_prompt_in(job, locale);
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
                    let _ = super::emit(json!({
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
                let (content, comps) = super::media::format_echo_collapsed_message(&entry, &token);
                let _ = ctx.api.respond_interaction_update(
                    &parsed.interaction_id,
                    &parsed.token,
                    Some(&content),
                    &Value::Array(comps),
                );
            } else {
                let (expanded_content, expanded_comps) =
                    super::media::format_echo_expanded_message(&entry, &token);
                if entry.full_text.chars().count()
                    <= super::media::TRANSCRIPT_EXPAND_INLINE_MAX_CHARS
                    && expanded_content.encode_utf16().count() <= 1950
                {
                    let _ = ctx.api.respond_interaction_update(
                        &parsed.interaction_id,
                        &parsed.token,
                        Some(&expanded_content),
                        &Value::Array(expanded_comps),
                    );
                } else {
                    let chunks = super::media::split_transcript_chunks(
                        &entry.full_text,
                        super::media::TRANSCRIPT_PAGE_CHUNK_CHARS,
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
                    let session = super::pagination::PagedCardSession::new(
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        daemon_config::{DaemonConfig, default_slash_commands},
        neon::MODEL,
    };
    use std::{fs, io::Read};
    #[cfg(unix)]
    use std::{
        io::{BufRead, BufReader, Write},
        path::PathBuf,
    };

    pub(crate) fn sample_daemon(dir: &Path) -> ValidatedDaemon {
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key":"batonbird","display_name":"接力鸟","bot":2,"keychain_service":"s","keychain_account":"b"},
                {"actor_key":"lead-main","display_name":"主控助理","bot":40,"keychain_service":"s","keychain_account":"a"}
            ],
            "routes": [
                {
                    "lane_key":"batonbird-solo",
                    "channel":100,
                    "bot_actor":"batonbird",
                    "surface":{"kind":"private_solo"},
                    "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
                },
                {
                    "lane_key":"batonbird-collab",
                    "channel":500,
                    "bot_actor":"batonbird",
                    "surface":{"kind":"private_collab","peers":["lead-main"]},
                    "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
                },
                {
                    "lane_key":"lead-main-solo",
                    "channel":200,
                    "bot_actor":"lead-main",
                    "surface":{"kind":"private_solo"},
                    "runtime":{"kind":"desktop_pull","queue_dir":dir.join("q"),"conversation":"aaaa-bbbb","transcript_path":dir.join("transcript.jsonl")}
                },
                {
                    "lane_key":"family-codex",
                    "channel":300,
                    "bot_actor":"batonbird",
                    "trust_domain":"family_restricted",
                    "surface":{"kind":"shared_locked","allowed_senders":[1]},
                    "runtime":{"kind":"codex","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"codex_home":dir.join("cx"),"model":"gpt-5-codex","effort":"medium","fast":false}
                }
            ]
        });
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn command_defs_match_seven_minimal_ephemeral_commands() {
        let defs = build_guild_command_defs(&default_slash_commands());
        let names: Vec<&str> = defs.iter().map(|d| d["name"].as_str().unwrap()).collect();
        assert_eq!(
            names,
            vec!["status", "model", "quota", "stop", "jobs", "compact", "cmd"]
        );
        assert!(defs[1].get("options").is_none());
        assert_eq!(defs[6]["options"][0]["autocomplete"], true);
        assert!(build_guild_command_defs(&[]).is_empty());

        let all_defs = build_guild_command_defs(&[
            SlashCommandKind::Status,
            SlashCommandKind::Model,
            SlashCommandKind::Quota,
            SlashCommandKind::Stop,
            SlashCommandKind::Jobs,
            SlashCommandKind::Compact,
            SlashCommandKind::Cmd,
        ]);
        for def in &all_defs {
            let desc = def["description"].as_str().unwrap();
            assert!(
                desc.is_ascii(),
                "primary description should be English: {desc}"
            );
            assert!(def["description_localizations"]["zh-CN"].as_str().is_some());
            assert!(def["description_localizations"]["zh-TW"].as_str().is_some());
        }
        let choices = all_defs[0]["options"][0]["choices"].as_array().unwrap();
        assert_eq!(choices.len(), 2);
        assert!(choices[0]["name_localizations"]["zh-CN"].as_str().is_some());
        assert!(choices[1]["name_localizations"]["zh-TW"].as_str().is_some());
    }

    #[test]
    fn parse_slash_interaction_distinguishes_owner_and_autocomplete() {
        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();
        let cmd_frame = json!({
            "op": 0,
            "t": "INTERACTION_CREATE",
            "d": {
                "id": "555",
                "application_id": "2",
                "token": "tok_ok",
                "type": 2,
                "guild_id": "3",
                "channel_id": "100",
                "member": {"user": {"id": "1", "bot": false}},
                "data": {
                    "name": "model",
                    "options": [
                        {"name": "model", "value": "claude-opus-5-5"},
                        {"name": "fast", "value": false}
                    ]
                }
            }
        });
        let p = parse_slash_interaction(&cmd_frame, guild, owner).unwrap();
        assert_eq!(p.kind, SlashInteractionKind::Command);
        assert!(p.is_owner);
        assert_eq!(p.command_name, "model");
        assert_eq!(
            p.string_options.get("model").map(String::as_str),
            Some("claude-opus-5-5")
        );
        assert_eq!(p.bool_options.get("fast").copied(), Some(false));

        let auto_frame = json!({
            "op": 0,
            "t": "INTERACTION_CREATE",
            "d": {
                "id": "556",
                "application_id": "2",
                "token": "tok_auto",
                "type": 4,
                "guild_id": "3",
                "channel_id": "100",
                "member": {"user": {"id": "99", "bot": false}},
                "data": {
                    "name": "model",
                    "options": [{"name": "model", "value": "cla", "focused": true}]
                }
            }
        });
        let a = parse_slash_interaction(&auto_frame, guild, owner).unwrap();
        assert_eq!(a.kind, SlashInteractionKind::Autocomplete);
        assert!(!a.is_owner);
        assert_eq!(a.focused_value, "cla");
    }

    #[test]
    fn status_command_formats_desktop_transcript_model_and_cached_quota_footer() {
        let dir = std::env::temp_dir().join(format!("batonbird-slash-stat-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("transcript.jsonl"),
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        )
        .unwrap();
        let daemon = Arc::new(sample_daemon(&dir));
        let store = Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir));
        let quota_store = Arc::new(QuotaStore::new(
            Duration::from_secs(60),
            None,
            dir.join("missing-grok.json"),
            dir.join("missing-codex.json"),
        ));
        quota_store.seed_cache_for_test(QuotaSnapshot {
            fetched_epoch: now_epoch_secs(),
            agy_gemini_5h: Some(QuotaBucket {
                remaining_pct: 10,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 77,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            agy_claude_5h: Some(QuotaBucket {
                remaining_pct: 100,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_claude_weekly: Some(QuotaBucket {
                remaining_pct: 100,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            ..QuotaSnapshot::default()
        });
        let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(1200), None));
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let live_routes: Vec<CompiledRoute> = daemon
            .routes
            .iter()
            .filter(|r| r.bot.actor_key == "lead-main")
            .cloned()
            .collect();
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture({
                    struct Me;
                    impl ureq::middleware::Middleware for Me {
                        fn handle(
                            &self,
                            _req: ureq::http::Request<ureq::SendBody>,
                            _: ureq::middleware::MiddlewareNext,
                        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error>
                        {
                            let body = json!({"id":"40","bot":true}).to_string();
                            Ok(ureq::http::Response::builder()
                                .status(200)
                                .body(ureq::Body::builder().data(body.into_bytes()))?)
                        }
                    }
                    Me
                }),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let cancellers = BTreeMap::new();
        let pagination = Arc::new(super::super::pagination::PaginationStore::new());
        let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
        let sock = dir.join("d.sock");
        let ctx = SlashContext {
            daemon: &daemon,
            api: &api,
            live_routes: &live_routes,
            cancellers: &cancellers,
            collab_ledger: None,
            desktop_hub: None,
            telemetry: &telemetry,
            overrides: &store,
            quota_store: &quota_store,
            model_catalog: &model_catalog,
            pagination: &pagination,
            echo_store: &echo_store,
            clones: None,
            ipc_ctx: None,
            socket_path: &sock,
            readonly_slash_viewers: &[],
        };
        let cur = build_status_embed_at(&ctx, 200, "current", now_epoch_secs());
        assert_eq!(cur["title"], "主控助理 · 运行状态");
        assert_eq!(cur["color"], COLOR_RED);
        let cur_s = cur.to_string();
        assert!(cur_s.contains("🖥️ 桌面端"));
        assert!(cur_s.contains("Gemini Neon · high"));
        assert!(!cur_s.contains("DesktopPull"));
        assert!(!cur_s.contains("lead-main-solo"));
        assert!(!cur_s.contains("fast"));
        assert!(cur_s.contains("Claude 池余量充足"));
        assert!(
            cur["footer"]["text"]
                .as_str()
                .unwrap()
                .contains("0-Token · 仅自己可见")
        );

        // Cross-bot single-entry lookup: `lead-main` in channel 100 resolves `batonbird-solo`!
        let cross = build_status_embed_at(&ctx, 100, "current", now_epoch_secs());
        assert_eq!(cross["title"], "接力鸟 · 运行状态");
        assert!(cross.to_string().contains("Orchestrator (Neon) · high"));
        assert!(!cross.to_string().contains("planner"));
        assert!(!cross.to_string().contains("fast"));

        let all = build_status_embed_at(&ctx, 200, "all", now_epoch_secs());
        assert_eq!(all["title"], "📡 全机运行总览");
        assert!(all["description"].as_str().unwrap().contains("接力鸟"));
        assert!(all["description"].as_str().unwrap().contains("主控助理"));
        assert!(
            !all["description"]
                .as_str()
                .unwrap()
                .contains("batonbird-solo")
        );

        // Quota embed views & 5-button single row.
        let q_snap = quota_store.cached_if_fresh().unwrap();
        let q_ov = build_quota_embed_at(&q_snap, QuotaView::Overview, now_epoch_secs());
        assert_eq!(q_ov["title"], "📊 实时额度总览");
        assert_eq!(q_ov["color"], COLOR_RED);
        let q_desc = q_ov["description"].as_str().unwrap();
        assert!(q_desc.contains("💎 Gemini（AGY）"));
        assert!(q_desc.contains("🟠 Claude & GPT（AGY）"));
        assert!(!q_desc.contains("⚡ Codex"));
        assert!(!q_desc.contains("🚀 Grok"));
        let q_comps = build_quota_view_components(QuotaView::Codex, false);
        let q_btns = q_comps[0]["components"].as_array().unwrap();
        assert_eq!(q_btns.len(), 5);
        assert_eq!(q_btns[2]["style"], 1);
        assert_eq!(q_btns[4]["custom_id"], "bb:quota_refresh:codex");
        let q_codex = build_quota_embed_at(&q_snap, QuotaView::Codex, now_epoch_secs());
        assert_eq!(q_codex["title"], "⚡ Codex 额度详情");

        // Model panel: headless AGY has 3 rows (Engine+Reset / Select / Effort); DesktopPull has 0 controls.
        let bb_solo = find_target_route(&daemon, &live_routes, 100).unwrap();
        assert_eq!(bb_solo.spec.lane_key, "batonbird-solo");
        let (m_embed, m_comps) = build_model_panel(
            bb_solo,
            None,
            &model_catalog,
            Some(&q_snap),
            false,
            None,
            now_epoch_secs(),
        );
        assert_eq!(m_embed["title"], "接力鸟 · 模型配置");
        assert_eq!(m_comps.as_array().unwrap().len(), 3);
        let eng_btns = m_comps[0]["components"].as_array().unwrap();
        assert_eq!(eng_btns.len(), 3);
        assert!(
            eng_btns
                .iter()
                .any(|b| b["label"] == "💎 AGY" && b["style"] == 1)
        );
        let m_v2 = build_model_v2_panel_in(
            bb_solo,
            None,
            &model_catalog,
            Some(&q_snap),
            false,
            None,
            now_epoch_secs(),
            Locale::ZhCn,
        );
        assert_eq!(m_v2[0]["components"][0]["type"], 9);
        let reset_item = &m_v2[0]["components"][0]["accessory"]["groups"][0]["components"][0];
        assert_eq!(reset_item["type"], 26);
        assert_eq!(reset_item["label"], "🔄 恢复默认");
        assert_eq!(reset_item["disabled"], true);
        assert_eq!(m_comps[1]["components"][0]["type"], 3);
        let opts = m_comps[1]["components"][0]["options"].as_array().unwrap();
        assert!(
            opts.iter()
                .any(|o| o["value"] == MODEL && o["default"] == true)
        );
        let eff_btns = m_comps[2]["components"].as_array().unwrap();
        assert!(
            eff_btns
                .iter()
                .any(|b| b["label"] == "High" && b["style"] == 1)
        );

        let desktop_route = find_target_route(&daemon, &live_routes, 200).unwrap();
        let (_, d_comps) = build_model_panel(
            desktop_route,
            None,
            &model_catalog,
            Some(&q_snap),
            false,
            None,
            now_epoch_secs(),
        );
        assert!(
            d_comps.to_string().contains("bb:model_sel:lead-main-solo"),
            "desktop model panel should expose Select row, got {d_comps}"
        );

        let codex_route = find_route_by_lane_key(&daemon, "family-codex").unwrap();
        let (_, c_comps) = build_model_panel(
            codex_route,
            None,
            &model_catalog,
            Some(&q_snap),
            false,
            None,
            now_epoch_secs(),
        );
        let c_btns = c_comps[2]["components"].as_array().unwrap();
        assert!(
            c_btns
                .iter()
                .any(|b| b["label"] == "⚡ Fast" && b["disabled"] == true)
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn jobs_dispatch_cooldown_blocks_within_window_and_allows_after() {
        let mut map = std::collections::HashMap::new();
        let t0 = Instant::now();
        let w = Duration::from_secs(30);
        assert_eq!(
            check_and_record_jobs_cooldown(&mut map, "job-a", t0, w),
            None
        );
        assert!(
            check_and_record_jobs_cooldown(&mut map, "job-a", t0 + Duration::from_secs(5), w)
                .is_some()
        );
        assert_eq!(
            check_and_record_jobs_cooldown(&mut map, "job-b", t0 + Duration::from_secs(5), w),
            None
        );
        assert_eq!(
            check_and_record_jobs_cooldown(&mut map, "job-a", t0 + Duration::from_secs(31), w),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    fn jobs_dispatch_component_sends_notify_and_replies_ephemeral() {
        let unique = format!(
            "bb-jdisp-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = PathBuf::from("/tmp").join(unique);
        let jobs_dir = dir.join("sj");
        fs::create_dir_all(jobs_dir.join("jobs")).unwrap();
        fs::create_dir_all(jobs_dir.join("state")).unwrap();
        let job_id = format!("batonbird-test-job-{}", std::process::id());
        fs::write(
            jobs_dir.join("jobs/batonbird.json"),
            format!(
                r#"{{"owner":"batonbird","jobs":[{{"id":"{job_id}","owner":"batonbird","title":"接力鸟测试告警","tier":"T0","cron":"0 9 * * *","enabled":true}}]}}"#
            ),
        )
        .unwrap();
        fs::write(
            jobs_dir.join("state/last-run.json"),
            format!(
                r#"{{"{job_id}":{{"timestamp":"2026-12-25 22:00:00+08:00","status":"FAILED","rc":2,"log":"/tmp/test-job.log"}}}}"#
            ),
        )
        .unwrap();

        let mut daemon = sample_daemon(&dir);
        daemon.config.quota.jobs_dir = Some(jobs_dir.clone());
        daemon.hot.write().unwrap().jobs_dir = Some(jobs_dir);
        let daemon = Arc::new(daemon);
        let live_routes: Vec<CompiledRoute> = daemon.routes.clone();
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let store = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
        let quota_store = Arc::new(QuotaStore::new(
            Duration::from_secs(60),
            None,
            dir.join("missing-grok.json"),
            dir.join("missing-codex.json"),
        ));
        let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(1200), None));

        let captured_ephemeral = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured_ephemeral_srv = Arc::clone(&captured_ephemeral);
        struct CaptureMw(Arc<Mutex<Vec<String>>>);
        impl ureq::middleware::Middleware for CaptureMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                if path.ends_with("/callback") {
                    let mut buf = Vec::new();
                    let _ = req.into_body().into_reader().read_to_end(&mut buf);
                    self.0
                        .lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&buf).into_owned());
                }
                let body = json!({"id":"40","bot":true}).to_string();
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(body.into_bytes()))?)
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(CaptureMw(captured_ephemeral_srv)),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        );

        let captured_notify = Arc::new(Mutex::new(None::<Value>));
        let captured_notify_srv = Arc::clone(&captured_notify);
        let sock = dir.join("d.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        let srv = thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut line = String::new();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let _ = reader.read_line(&mut line);
                if let Ok(val) = serde_json::from_str::<Value>(line.trim()) {
                    *captured_notify_srv.lock().unwrap() = Some(val);
                }
                let _ = stream.write_all(
                    br#"{"ok":true,"bot":"batonbird","mode":"headless_agy","dispatched":true}"#,
                );
                let _ = stream.write_all(b"\n");
                let _ = stream.flush();
            }
        });

        let cancellers = BTreeMap::new();
        let pagination = Arc::new(super::super::pagination::PaginationStore::new());
        let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
        let ctx = SlashContext {
            daemon: &daemon,
            api: &api,
            live_routes: &live_routes,
            cancellers: &cancellers,
            collab_ledger: None,
            desktop_hub: None,
            telemetry: &telemetry,
            overrides: &store,
            quota_store: &quota_store,
            model_catalog: &model_catalog,
            pagination: &pagination,
            echo_store: &echo_store,
            clones: None,
            ipc_ctx: None,
            socket_path: &sock,
            readonly_slash_viewers: &[],
        };
        let parsed = ParsedButtonInteraction {
            interaction_id: "555".to_owned(),
            application_id: "40".to_owned(),
            token: "tok".to_owned(),
            guild_id: 3,
            channel_id: 200,
            message_id: 999,
            user_id: 1,
            is_owner: true,
            locale: None,
            guild_locale: None,
            message_flags: 0,
            original_content: String::new(),
            action: ButtonAction::JobsDispatch {
                view: "overview".to_owned(),
                subfilter: "all".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
                target_node: None,
                job_id: job_id.clone(),
            },
        };
        handle_component_interaction(&ctx, parsed);
        let _ = srv.join();

        let notify = captured_notify
            .lock()
            .unwrap()
            .clone()
            .expect("notify sent");
        assert_eq!(notify["op"], "notify");
        assert_eq!(notify["bot"], "batonbird");
        assert_eq!(notify["from"], "jobs-panel");
        let text = notify["text"].as_str().unwrap();
        assert!(text.contains(&job_id));
        assert!(text.contains("接力鸟测试告警"));
        assert!(text.contains("FAILED"));
        assert!(text.contains("2026-12-25 22:00:00+08:00"));
        assert!(text.contains("/tmp/test-job.log"));
        let callbacks = captured_ephemeral.lock().unwrap();
        assert_eq!(callbacks.len(), 1);
        assert!(callbacks[0].contains("接力鸟"));
        assert!(callbacks[0].contains("<#100>"));
        drop(callbacks);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn slash_lookup_and_model_switch_resolve_clone_threads() {
        use super::super::clone::{CloneRecord, CloneRegistry, CloneStatus};

        let dir = std::env::temp_dir().join(format!(
            "batonbird-slash-clone-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let cfg = crate::daemon_config::DaemonConfig::from_json_bytes(
            &serde_json::to_vec(&json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": dir.join("state"),
                "bots": [
                    {"actor_key": "lead-main", "bot": 40, "display_name": "主控助理", "keychain_service": "s", "keychain_account": "a"}
                ],
                "routes": [
                    {
                        "lane_key": "lead-main-solo",
                        "channel": 200,
                        "bot_actor": "lead-main",
                        "surface": {"kind": "private_solo"},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": dir.join("q"),
                            "conversation": "11111111-2222-3333-4444-555555555555"
                        }
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let daemon = Arc::new(ValidatedDaemon::compile(cfg).unwrap());
        let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
        clones
            .insert(CloneRecord {
                clone_id: "clone-lead-main-deadbeef".to_owned(),
                owner_bot: "lead-main".to_owned(),
                parent_channel: 200,
                thread_id: 9999,
                name: "排障分身".to_owned(),
                engine: ActiveEngine::Agy,
                model: Some(MODEL.to_owned()),
                planner: Some(crate::neon::PLANNER.to_owned()),
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
                status: CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: std::collections::BTreeSet::new(),
                linked_roots: std::collections::BTreeSet::new(),
                created_epoch: 100,
                archived_epoch: None,
                watermark: 9999,
                desktop_actor: None,
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::default(),
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();
        let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
        let resolved = find_target_route_or_clone(&daemon, &daemon.routes, Some(&clones), 9999)
            .expect("clone thread resolved");
        assert_eq!(resolved.spec.lane_key, "clone-lead-main-deadbeef");

        let msg = apply_engine_switch(&daemon, &resolved, &overrides, false, ActiveEngine::Codex);
        assert!(msg.contains("Codex"));
        sync_clone_override(Some(&clones), &overrides, "clone-lead-main-deadbeef");
        assert_eq!(
            clones.get("clone-lead-main-deadbeef").unwrap().engine,
            ActiveEngine::Codex
        );
        assert!(!clones.cancel("clone-lead-main-deadbeef"));
        let cancel_flag = clones.canceller_for("clone-lead-main-deadbeef");
        assert!(clones.cancel("clone-lead-main-deadbeef"));
        assert!(cancel_flag.load(Ordering::Acquire));

        // /status embeds [🧬 Spawn Clone] only on main solo channel (not `all`, not clone thread).
        let main_rows = status_action_rows_in(
            &daemon,
            &daemon.routes,
            Some(&clones),
            200,
            "current",
            Locale::En,
        );
        assert_eq!(
            main_rows[0]["components"][0]["custom_id"],
            "bb:clone_modal:lead-main"
        );
        assert_eq!(
            status_action_rows_in(
                &daemon,
                &daemon.routes,
                Some(&clones),
                200,
                "all",
                Locale::En
            ),
            json!([])
        );
        assert_eq!(
            status_action_rows_in(
                &daemon,
                &daemon.routes,
                Some(&clones),
                9999,
                "current",
                Locale::En
            ),
            json!([])
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn bilingual_panels_render_en_and_zh_cn() {
        let now = 1_798_200_000i64;
        let snap = QuotaSnapshot {
            fetched_epoch: now - 5,
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 80,
                reset_time: None,
                reset_epoch: Some(now + 7200),
                window_mins: Some(10_080),
            }),
            ..Default::default()
        };
        let en_q = build_quota_embed_at_in(&snap, QuotaView::Overview, now, Locale::En);
        assert_eq!(en_q["title"], "📊 Live Quota Overview");
        assert!(en_q["description"].as_str().unwrap().contains("Resets "));
        assert!(
            en_q["footer"]["text"]
                .as_str()
                .unwrap()
                .contains("Cached 5s")
        );
        let en_btns = build_quota_view_components_in(QuotaView::Overview, false, Locale::En);
        assert_eq!(en_btns[0]["components"][0]["label"], "Overview");
        assert_eq!(en_btns[0]["components"][4]["label"], "🔄 Refresh");

        let zh_q = build_quota_embed_at_in(&snap, QuotaView::Overview, now, Locale::ZhCn);
        assert_eq!(zh_q["title"], "📊 实时额度总览");
        assert!(zh_q["description"].as_str().unwrap().contains("重置"));
        let zh_btns = build_quota_view_components_in(QuotaView::Overview, false, Locale::ZhCn);
        assert_eq!(zh_btns[0]["components"][0]["label"], "总览");
        assert_eq!(zh_btns[0]["components"][4]["label"], "🔄 刷新");

        // Verify /jobs bilingual panel
        let jsnap = super::super::jobs::JobsSnapshot {
            entries: vec![],
            source_missing: true,
        };
        let (en_j, en_jc) = super::super::jobs::build_jobs_panel_in(
            &jsnap,
            super::super::jobs::JobsView::Overview,
            "all",
            None,
            Locale::En,
        );
        assert!(en_j["title"].as_str().unwrap().contains("Scheduled Jobs"));
        assert_eq!(en_jc[1]["components"][0]["label"], "📊 Overview");

        let (zh_j, zh_jc) = super::super::jobs::build_jobs_panel_in(
            &jsnap,
            super::super::jobs::JobsView::Overview,
            "all",
            None,
            Locale::ZhCn,
        );
        assert!(zh_j["title"].as_str().unwrap().contains("自动化任务看板"));
        assert_eq!(zh_jc[1]["components"][0]["label"], "📊 总览");
    }

    #[test]
    fn guild_command_defs_apply_prefix_and_truncate_utf8_safely() {
        let prefix = "◆ [B] ";
        let defs = build_guild_command_defs_with_prefix(&default_slash_commands(), Some(prefix));
        assert_eq!(defs.len(), 7);
        for def in &defs {
            let desc = def["description"].as_str().unwrap();
            assert!(desc.starts_with(prefix), "missing prefix in: {desc}");
            assert!(
                desc.chars().count() <= DISCORD_COMMAND_DESCRIPTION_MAX_CHARS,
                "description exceeds 100 chars: {desc}"
            );
            for loc in ["zh-CN", "zh-TW"] {
                let localized = def["description_localizations"][loc].as_str().unwrap();
                assert!(
                    localized.starts_with(prefix),
                    "missing prefix in {loc}: {localized}"
                );
                assert!(
                    localized.chars().count() <= DISCORD_COMMAND_DESCRIPTION_MAX_CHARS,
                    "{loc} description exceeds 100 chars: {localized}"
                );
            }
        }
        // Option descriptions stay untouched.
        let status_opt_desc = defs[0]["options"][0]["description"].as_str().unwrap();
        assert!(!status_opt_desc.starts_with(prefix));

        // Explicit multi-byte UTF-8 >100-char clipping preserves valid UTF-8 and trailing ellipsis.
        let long_base = format!("{}{}", "中文描述".repeat(25), "abcdefghijklmnopqrstuvwxyz");
        let clipped = clip_discord_description("◆ [B] ", &long_base);
        assert_eq!(
            clipped.chars().count(),
            DISCORD_COMMAND_DESCRIPTION_MAX_CHARS
        );
        assert!(clipped.starts_with("◆ [B] "));
        assert!(clipped.ends_with('…'));
    }

    #[test]
    fn readonly_slash_viewers_allow_diagnostic_commands_and_reject_mutations() {
        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();
        let viewer = Id::new(99).unwrap();
        let viewers = [viewer];

        let make_frame = |typ: u64, user_id: &str, is_bot: bool, name: &str| {
            json!({
                "op": 0,
                "t": "INTERACTION_CREATE",
                "d": {
                    "id": "700",
                    "application_id": "40",
                    "token": "tok_ro",
                    "type": typ,
                    "guild_id": "3",
                    "channel_id": "200",
                    "locale": "en-US",
                    "member": {"user": {"id": user_id, "bot": is_bot}},
                    "data": {"name": name}
                }
            })
        };

        for cmd in ["status", "quota", "jobs"] {
            let p_viewer =
                parse_slash_interaction(&make_frame(2, "99", false, cmd), guild, owner).unwrap();
            assert!(!p_viewer.is_owner);
            assert_eq!(p_viewer.user_id, Some(99));
            assert!(is_slash_interaction_authorized(&p_viewer, &viewers));

            let p_stranger =
                parse_slash_interaction(&make_frame(2, "88", false, cmd), guild, owner).unwrap();
            assert!(!is_slash_interaction_authorized(&p_stranger, &viewers));

            let p_bot =
                parse_slash_interaction(&make_frame(2, "99", true, cmd), guild, owner).unwrap();
            assert_eq!(p_bot.user_id, None);
            assert!(!is_slash_interaction_authorized(&p_bot, &viewers));

            let p_owner =
                parse_slash_interaction(&make_frame(2, "1", false, cmd), guild, owner).unwrap();
            assert!(is_slash_interaction_authorized(&p_owner, &viewers));
        }

        for cmd in ["stop", "model", "compact", "cmd"] {
            let p_viewer =
                parse_slash_interaction(&make_frame(2, "99", false, cmd), guild, owner).unwrap();
            assert!(!is_slash_interaction_authorized(&p_viewer, &viewers));
            let p_owner =
                parse_slash_interaction(&make_frame(2, "1", false, cmd), guild, owner).unwrap();
            assert!(is_slash_interaction_authorized(&p_owner, &viewers));
        }
        for cmd in ["model", "cmd"] {
            let p_auto =
                parse_slash_interaction(&make_frame(4, "99", false, cmd), guild, owner).unwrap();
            assert!(!is_slash_interaction_authorized(&p_auto, &viewers));
        }

        // Read-only vs mutating component action checks.
        let readonly_actions = [
            ButtonAction::QuotaView {
                view: "overview".to_owned(),
            },
            ButtonAction::QuotaRefresh {
                view: "agy".to_owned(),
            },
            ButtonAction::JobsNode {
                view: "overview".to_owned(),
                subfilter: "all".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
            },
            ButtonAction::JobsOwner {
                view: "overview".to_owned(),
                subfilter: "all".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
            },
            ButtonAction::JobsView {
                view: "cadence".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
            },
            ButtonAction::JobsSubfilter {
                view: "recent".to_owned(),
                subfilter: "today".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
            },
            ButtonAction::JobsRefresh {
                view: "tier".to_owned(),
                subfilter: "all".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
            },
            ButtonAction::PageTurn {
                namespace: "jobs".to_owned(),
                token: "tok".to_owned(),
                page: 1,
            },
        ];
        for action in readonly_actions {
            let p = ParsedButtonInteraction {
                interaction_id: "1".to_owned(),
                application_id: "40".to_owned(),
                token: "tok".to_owned(),
                guild_id: 3,
                channel_id: 200,
                message_id: 1,
                user_id: 99,
                is_owner: false,
                locale: None,
                guild_locale: None,
                message_flags: 0,
                original_content: String::new(),
                action,
            };
            assert!(is_component_interaction_authorized(&p, &viewers));
        }

        let mutating_actions = [
            ButtonAction::StopTurn {
                lane_key: "l".to_owned(),
                msg_id: 1,
            },
            ButtonAction::CollabResume { chain_root: 1 },
            ButtonAction::CollabClose { chain_root: 1 },
            ButtonAction::ModelSelect {
                lane_key: "l".to_owned(),
                value: "m".to_owned(),
            },
            ButtonAction::ModelEngine {
                lane_key: "l".to_owned(),
                engine: "codex".to_owned(),
            },
            ButtonAction::ModelEngineConfirm {
                lane_key: "l".to_owned(),
                engine: "codex".to_owned(),
            },
            ButtonAction::ModelEngineCancel {
                lane_key: "l".to_owned(),
            },
            ButtonAction::ModelEffort {
                lane_key: "l".to_owned(),
                effort: "high".to_owned(),
            },
            ButtonAction::ModelReset {
                lane_key: "l".to_owned(),
            },
            ButtonAction::ModelFastToggle {
                lane_key: "l".to_owned(),
            },
            ButtonAction::JobsDispatch {
                view: "overview".to_owned(),
                subfilter: "all".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
                target_node: None,
                job_id: "j1".to_owned(),
            },
            ButtonAction::CloneArchive {
                clone_id: "c1".to_owned(),
            },
            ButtonAction::OpenCloneModal {
                owner_bot: "b1".to_owned(),
            },
            ButtonAction::AskAnswer {
                token: "t1".to_owned(),
                value: "0".to_owned(),
            },
            ButtonAction::PageTurn {
                namespace: "other".to_owned(),
                token: "tok".to_owned(),
                page: 1,
            },
        ];
        for action in mutating_actions {
            let p_viewer = ParsedButtonInteraction {
                interaction_id: "1".to_owned(),
                application_id: "40".to_owned(),
                token: "tok".to_owned(),
                guild_id: 3,
                channel_id: 200,
                message_id: 1,
                user_id: 99,
                is_owner: false,
                locale: None,
                guild_locale: None,
                message_flags: 0,
                original_content: String::new(),
                action: action.clone(),
            };
            assert!(!is_component_interaction_authorized(&p_viewer, &viewers));
            let p_owner = ParsedButtonInteraction {
                user_id: 1,
                is_owner: true,
                action,
                ..p_viewer
            };
            assert!(is_component_interaction_authorized(&p_owner, &viewers));
        }

        // End-to-end handler assertions: status returns ephemeral V2 without spawn-clone button;
        // stop/autocomplete/JobsDispatch are rejected fail-closed.
        let dir = std::env::temp_dir().join(format!(
            "batonbird-ro-viewer-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = Arc::new(sample_daemon(&dir));
        let live_routes = daemon.routes.clone();
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let store = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
        let quota_store = Arc::new(QuotaStore::new(
            Duration::from_secs(60),
            None,
            dir.join("missing-grok.json"),
            dir.join("missing-codex.json"),
        ));
        quota_store.seed_cache_for_test(QuotaSnapshot {
            fetched_epoch: now_epoch_secs(),
            ..QuotaSnapshot::default()
        });
        let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(1200), None));
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let captured_mw = Arc::clone(&captured);
        struct CaptureJsonMw(Arc<Mutex<Vec<Value>>>);
        impl ureq::middleware::Middleware for CaptureJsonMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                if req.uri().path().ends_with("/callback") {
                    let mut buf = Vec::new();
                    let _ = req.into_body().into_reader().read_to_end(&mut buf);
                    if let Ok(v) = serde_json::from_slice::<Value>(&buf) {
                        self.0.lock().unwrap().push(v);
                    }
                }
                let body = json!({"id":"40","bot":true}).to_string();
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(body.into_bytes()))?)
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(CaptureJsonMw(captured_mw)),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let cancellers = BTreeMap::new();
        let pagination = Arc::new(super::super::pagination::PaginationStore::new());
        let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
        let sock = dir.join("d.sock");
        let ctx = SlashContext {
            daemon: &daemon,
            api: &api,
            live_routes: &live_routes,
            cancellers: &cancellers,
            collab_ledger: None,
            desktop_hub: None,
            telemetry: &telemetry,
            overrides: &store,
            quota_store: &quota_store,
            model_catalog: &model_catalog,
            pagination: &pagination,
            echo_store: &echo_store,
            clones: None,
            ipc_ctx: None,
            socket_path: &sock,
            readonly_slash_viewers: &viewers,
        };

        let status_parsed =
            parse_slash_interaction(&make_frame(2, "99", false, "status"), guild, owner).unwrap();
        handle_slash_interaction(&ctx, status_parsed);

        let stop_parsed =
            parse_slash_interaction(&make_frame(2, "99", false, "stop"), guild, owner).unwrap();
        handle_slash_interaction(&ctx, stop_parsed);

        let auto_parsed =
            parse_slash_interaction(&make_frame(4, "99", false, "model"), guild, owner).unwrap();
        handle_slash_interaction(&ctx, auto_parsed);

        let dispatch_btn = ParsedButtonInteraction {
            interaction_id: "701".to_owned(),
            application_id: "40".to_owned(),
            token: "tok_btn".to_owned(),
            guild_id: 3,
            channel_id: 200,
            message_id: 1,
            user_id: 99,
            is_owner: false,
            locale: Some("en-US".to_owned()),
            guild_locale: None,
            message_flags: 0,
            original_content: String::new(),
            action: ButtonAction::JobsDispatch {
                view: "overview".to_owned(),
                subfilter: "all".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
                target_node: None,
                job_id: "j1".to_owned(),
            },
        };
        handle_component_interaction(&ctx, dispatch_btn);

        let calls = captured.lock().unwrap();
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[0]["type"], 4);
        assert_ne!(calls[0]["data"]["flags"].as_u64().unwrap() & 64, 0);
        assert!(!calls[0].to_string().contains("bb:clone_modal:"));

        assert_eq!(calls[1]["type"], 4);
        assert_eq!(calls[1]["data"]["flags"], 64);
        assert!(
            calls[1]["data"]["content"]
                .as_str()
                .unwrap()
                .contains("Only the owner")
        );

        assert_eq!(calls[2]["type"], 8);
        assert_eq!(calls[2]["data"]["choices"], json!([]));

        assert_eq!(calls[3]["type"], 4);
        assert_eq!(calls[3]["data"]["flags"], 64);
        assert!(
            calls[3]["data"]["content"]
                .as_str()
                .unwrap()
                .contains("Owner only")
        );
        drop(calls);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn status_v2_panels_add_collapsibles_overflow_menu_and_guard_mutating_actions() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-slash-v090-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let daemon = Arc::new(sample_daemon(&dir));
        let live_routes: Vec<CompiledRoute> = daemon
            .routes
            .iter()
            .filter(|r| r.spec.mode.is_live())
            .cloned()
            .collect();
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
        let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(60), None));
        let fed_summary = json!({
            "enabled": true,
            "node_id": "host-a",
            "listener_bound": true,
            "probed_epoch": 1_700_000_000,
            "configured_nodes": 1,
            "nodes": [{"node_id": "host-b", "reachable": false, "healthy": false, "error": "timeout"}]
        });
        let all_v2 = build_status_v2_panel_in(
            &daemon,
            &live_routes,
            None,
            &telemetry,
            None,
            &overrides,
            &model_catalog,
            &dir.join("d.sock"),
            100,
            "all",
            None,
            1_700_000_000,
            Locale::En,
            true,
            &json!([]),
            Some(&fed_summary),
        );
        assert!(
            crate::components_v2::count_v2_components(&all_v2)
                <= crate::components_v2::MAX_V2_COMPONENTS
        );
        let coll = all_v2[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == 24)
            .expect("expected /status all collapsible");
        let items = coll["items"].as_array().unwrap();
        assert_eq!(items[0]["expanded"], true, "offline local bots auto-expand");
        assert_eq!(
            items[1]["expanded"], true,
            "degraded federation auto-expands"
        );

        // Single-lane owner headless status exposes top-right Overflow Menu with Compact + Rotate.
        let cur_v2 = build_status_v2_panel_in(
            &daemon,
            &live_routes,
            None,
            &telemetry,
            None,
            &overrides,
            &model_catalog,
            &dir.join("d.sock"),
            100,
            "current",
            None,
            1_700_000_000,
            Locale::En,
            true,
            &json!([]),
            None,
        );
        assert_eq!(cur_v2[0]["components"][0]["type"], 9);
        let menu_items = cur_v2[0]["components"][0]["accessory"]["groups"][0]["components"]
            .as_array()
            .unwrap();
        assert_eq!(menu_items[0]["custom_id"], "bb:lane_compact:batonbird-solo");
        assert_eq!(menu_items[1]["custom_id"], "bb:lane_rotate:batonbird-solo");
        assert_eq!(menu_items[1]["style"], 2);

        // Readonly viewers cannot execute LaneCompact or LaneRotate.
        assert!(!is_readonly_component_action(&ButtonAction::LaneCompact {
            lane_key: "batonbird-solo".to_owned(),
        }));
        assert!(!is_readonly_component_action(&ButtonAction::LaneRotate {
            lane_key: "batonbird-solo".to_owned(),
        }));
        assert!(!is_readonly_component_action(&ButtonAction::CockpitRefresh));
        assert!(!is_readonly_component_action(
            &ButtonAction::CockpitClearRecent
        ));
        assert!(!is_readonly_component_action(
            &ButtonAction::CockpitBrowseClones {
                owner_bot: "ops".to_owned(),
            }
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn trusted_delegates_slash_and_component_auth_enforces_readonly_ops_and_owner_locks() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-slash-del-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "trusted_delegates": [
                {"user": 77, "lanes": ["a-solo"], "allow_readonly_slash": true, "allow_ops_slash": false},
                {"user": 78, "lanes": ["a-solo"], "allow_readonly_slash": true, "allow_ops_slash": true}
            ],
            "bots": [
                {"actor_key": "a", "bot": 10, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "b", "bot": 11, "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [
                {
                    "lane_key": "a-solo",
                    "channel": 100,
                    "bot_actor": "a",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("qa"),
                        "conversation": "11111111-1111-1111-1111-111111111111"
                    }
                },
                {
                    "lane_key": "b-solo",
                    "channel": 101,
                    "bot_actor": "b",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("qb"),
                        "conversation": "22222222-2222-2222-2222-222222222222"
                    }
                }
            ]
        });
        let daemon = ValidatedDaemon::compile(
            crate::daemon_config::DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
                .unwrap(),
        )
        .unwrap();

        let mk_slash =
            |uid: u64, ch: u64, cmd: &str, kind: SlashInteractionKind| ParsedSlashInteraction {
                interaction_id: "1".to_owned(),
                application_id: "2".to_owned(),
                token: "tok".to_owned(),
                channel_id: ch,
                user_id: Some(uid),
                is_owner: uid == 1,
                kind,
                command_name: cmd.to_owned(),
                string_options: std::collections::BTreeMap::new(),
                bool_options: std::collections::BTreeMap::new(),
                focused_value: String::new(),
                locale: None,
                guild_locale: None,
            };
        let mk_btn = |uid: u64, ch: u64, action: ButtonAction| ParsedButtonInteraction {
            interaction_id: "1".to_owned(),
            application_id: "2".to_owned(),
            token: "tok".to_owned(),
            guild_id: 3,
            channel_id: ch,
            message_id: 9,
            user_id: uid,
            is_owner: uid == 1,
            locale: None,
            guild_locale: None,
            message_flags: 0,
            original_content: String::new(),
            action,
        };

        let ctx_stub = |uid: u64, ch: u64, cmd: &str, kind: SlashInteractionKind| {
            let p = mk_slash(uid, ch, cmd, kind);
            if p.is_owner {
                return true;
            }
            let Some(u) = p.user_id else {
                return false;
            };
            if p.kind == SlashInteractionKind::Command && is_readonly_slash_command(&p.command_name)
            {
                return daemon.is_delegate_readonly_slash_allowed(u);
            }
            if is_ops_slash_command(&p.command_name) {
                return is_channel_delegated_for_ops(&daemon, None, u, p.channel_id);
            }
            false
        };

        // Read-only delegate (77): allowed status/quota/jobs, denied stop/model/compact/cmd.
        assert!(ctx_stub(77, 100, "status", SlashInteractionKind::Command));
        assert!(ctx_stub(77, 100, "quota", SlashInteractionKind::Command));
        assert!(ctx_stub(77, 100, "jobs", SlashInteractionKind::Command));
        assert!(!ctx_stub(77, 100, "stop", SlashInteractionKind::Command));
        assert!(!ctx_stub(77, 100, "model", SlashInteractionKind::Command));
        assert!(!ctx_stub(
            77,
            100,
            "model",
            SlashInteractionKind::Autocomplete
        ));

        // Ops delegate (78): allowed ops on delegated lane a-solo (100), denied on b-solo (101).
        assert!(ctx_stub(78, 100, "stop", SlashInteractionKind::Command));
        assert!(ctx_stub(78, 100, "model", SlashInteractionKind::Command));
        assert!(ctx_stub(
            78,
            100,
            "model",
            SlashInteractionKind::Autocomplete
        ));
        assert!(ctx_stub(78, 100, "compact", SlashInteractionKind::Command));
        assert!(ctx_stub(78, 100, "cmd", SlashInteractionKind::Command));
        assert!(!ctx_stub(78, 101, "stop", SlashInteractionKind::Command));
        assert!(!ctx_stub(78, 101, "model", SlashInteractionKind::Command));

        // Component buttons: ops delegate allowed StopTurn/ModelSelect on a-solo, denied on b-solo.
        assert!(is_component_interaction_authorized_for_daemon(
            &daemon,
            None,
            &[],
            &mk_btn(
                78,
                100,
                ButtonAction::StopTurn {
                    lane_key: "a-solo".to_owned(),
                    msg_id: 5
                }
            )
        ));
        assert!(!is_component_interaction_authorized_for_daemon(
            &daemon,
            None,
            &[],
            &mk_btn(
                78,
                101,
                ButtonAction::StopTurn {
                    lane_key: "b-solo".to_owned(),
                    msg_id: 5
                }
            )
        ));
        assert!(!is_component_interaction_authorized_for_daemon(
            &daemon,
            None,
            &[],
            &mk_btn(
                77,
                100,
                ButtonAction::StopTurn {
                    lane_key: "a-solo".to_owned(),
                    msg_id: 5
                }
            )
        ));

        // High-risk / lifecycle / rotation / cockpit actions remain permanently Owner-only even for ops delegate.
        for locked in [
            ButtonAction::LaneRotate {
                lane_key: "a-solo".to_owned(),
            },
            ButtonAction::AskAnswer {
                token: "t".to_owned(),
                value: "yes".to_owned(),
            },
            ButtonAction::CloneArchive {
                clone_id: "c1".to_owned(),
            },
            ButtonAction::OpenCloneModal {
                owner_bot: "a".to_owned(),
            },
            ButtonAction::CockpitClearRecent,
            ButtonAction::JobsDispatch {
                view: "overview".to_owned(),
                subfilter: "all".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
                target_node: None,
                job_id: "j1".to_owned(),
            },
        ] {
            assert!(!is_component_interaction_authorized_for_daemon(
                &daemon,
                None,
                &[],
                &mk_btn(78, 100, locked.clone())
            ));
            assert!(is_component_interaction_authorized_for_daemon(
                &daemon,
                None,
                &[],
                &mk_btn(1, 100, locked)
            ));
        }

        // RFC 8693 dual-principal audit event shapes.
        let slash_evt = build_delegate_interaction_audit_event(
            "delegate_slash_authorized",
            "stop",
            "ops",
            78,
            Id::new(1).unwrap(),
            100,
            Some("OpsHelper"),
        );
        assert_eq!(slash_evt["delegate_slash_authorized"], "stop");
        assert_eq!(slash_evt["access"], "ops");
        assert_eq!(slash_evt["acting_user"], 78);
        assert_eq!(slash_evt["resource_owner"], 1);
        assert_eq!(slash_evt["channel"], 100);
        assert_eq!(slash_evt["delegate_label"], "OpsHelper");

        let comp_evt = build_delegate_interaction_audit_event(
            "delegate_component_authorized",
            button_action_audit_tag(&ButtonAction::StopTurn {
                lane_key: "a-solo".to_owned(),
                msg_id: 5,
            }),
            "ops",
            78,
            Id::new(1).unwrap(),
            100,
            None,
        );
        assert_eq!(comp_evt["delegate_component_authorized"], "stop_turn");
        assert_eq!(comp_evt["access"], "ops");
        assert_eq!(comp_evt["acting_user"], 78);
        assert_eq!(comp_evt["resource_owner"], 1);
        assert_eq!(comp_evt["channel"], 100);
        assert!(comp_evt.get("delegate_label").is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stt_toggle_expands_collapses_paginates_and_enforces_channel_isolation() {
        let dir = std::env::temp_dir().join(format!("bb-stt-toggle-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let daemon = Arc::new(sample_daemon(&dir));
        let live_routes = daemon.routes.clone();
        let store = Arc::new(RuntimeOverridesStore::open(&dir));
        let quota_store = Arc::new(QuotaStore::new(
            Duration::from_secs(60),
            None,
            dir.join("missing-grok.json"),
            dir.join("missing-codex.json"),
        ));
        let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(60), None));
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let pagination = Arc::new(super::super::pagination::PaginationStore::new());
        let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
        let calls: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        struct CapCbMw(Arc<Mutex<Vec<(String, String)>>>);
        impl ureq::middleware::Middleware for CapCbMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let method = req.method().to_string();
                let path = req.uri().path().to_owned();
                if path.ends_with("/callback") {
                    let mut buf = Vec::new();
                    let _ = req.into_body().into_reader().read_to_end(&mut buf);
                    self.0.lock().unwrap().push((
                        format!("{method} {path}"),
                        String::from_utf8_lossy(&buf).into_owned(),
                    ));
                }
                let body = json!({"id":"40","bot":true}).to_string();
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(body.into_bytes()))?)
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(CapCbMw(Arc::clone(&calls))),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let cancellers = BTreeMap::new();
        let sock = dir.join("d.sock");
        let ctx = SlashContext {
            daemon: &daemon,
            api: &api,
            live_routes: &live_routes,
            cancellers: &cancellers,
            collab_ledger: None,
            desktop_hub: None,
            telemetry: &telemetry,
            overrides: &store,
            quota_store: &quota_store,
            model_catalog: &model_catalog,
            pagination: &pagination,
            echo_store: &echo_store,
            clones: None,
            ipc_ctx: None,
            socket_path: &sock,
            readonly_slash_viewers: &[],
        };

        let med_text = "甲".repeat(600);
        let med_tok = echo_store.insert(200, med_text.clone(), Some(35), false, Locale::ZhCn);
        let mk_btn = |ch: u64, tok: &str, expand: bool| ParsedButtonInteraction {
            interaction_id: "555".to_owned(),
            application_id: "40".to_owned(),
            token: "itok".to_owned(),
            guild_id: 3,
            channel_id: ch,
            message_id: 999,
            message_flags: 0,
            original_content: String::new(),
            user_id: 1,
            is_owner: true,
            locale: None,
            guild_locale: None,
            action: ButtonAction::SttToggle {
                token: tok.to_owned(),
                expand,
            },
        };

        // Cross-channel click is rejected with expired notice.
        handle_component_interaction(&ctx, mk_btn(999, &med_tok, true));
        let rej_body = calls.lock().unwrap().last().unwrap().1.clone();
        assert!(
            rej_body.contains("expired") || rej_body.contains("过期"),
            "got {rej_body}"
        );

        // Same-channel expand updates in-place with full text + collapse button.
        handle_component_interaction(&ctx, mk_btn(200, &med_tok, true));
        let exp_body = calls.lock().unwrap().last().unwrap().1.clone();
        assert!(exp_body.contains("\"type\":7"));
        assert!(exp_body.contains(&format!("bb:stt_toggle:{med_tok}:collapse")));
        assert!(exp_body.contains(&med_text));

        // Collapse restores preview + expand button.
        handle_component_interaction(&ctx, mk_btn(200, &med_tok, false));
        let col_body = calls.lock().unwrap().last().unwrap().1.clone();
        assert!(col_body.contains(&format!("bb:stt_toggle:{med_tok}:expand")));

        // Oversized (> 1750 chars) opens ephemeral paginated V2 card (`stt` namespace).
        let big_text = "乙".repeat(2200);
        let big_tok = echo_store.insert(200, big_text, Some(180), true, Locale::En);
        handle_component_interaction(&ctx, mk_btn(200, &big_tok, true));
        let big_body = calls.lock().unwrap().last().unwrap().1.clone();
        assert!(big_body.contains("bb:page:stt:"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn status_desktop_proxy_reports_running_when_sidecar_run_state_active() {
        let dir =
            std::env::temp_dir().join(format!("bb-status-sidecar-busy-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let daemon = Arc::new(sample_daemon(&dir));
        let clones = Arc::new(CloneRegistry::open(&dir).unwrap());
        let now_ep = now_epoch_secs();
        let rec = super::super::clone::CloneRecord {
            clone_id: "clone-lead-1".to_owned(),
            owner_bot: "lead-main".to_owned(),
            parent_channel: 200,
            thread_id: 201,
            name: "Desktop Proxy Task".to_owned(),
            engine: ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status: super::super::clone::CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: std::collections::BTreeSet::new(),
            linked_roots: std::collections::BTreeSet::new(),
            created_epoch: now_ep,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: Some("proxy-a".to_owned()),
            desktop_conversation: Some("eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee".to_owned()),
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: true,
            mirror_scope: crate::daemon_config::MirrorScope::All,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Push,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Auto,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        clones.insert(rec).unwrap();

        let mut queues = BTreeMap::new();
        queues.insert(
            "proxy-a".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q")).unwrap(),
        );
        let hub = Arc::new(DesktopHub::new(queues));
        hub.set_push_actor("proxy-a", true);
        let stop = AtomicBool::new(false);
        let _ = hub.sidecar_poll(&[], Locale::ZhCn, Duration::ZERO, Some("0.20.1"), &stop);
        let _ = hub.sidecar_report_states(vec![crate::desktop_pull::SidecarConvState {
            actor: "proxy-a".to_owned(),
            conversation_id: "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee".to_owned(),
            run_state: "RUN_STATE_RUNNING".to_owned(),
            reachable: true,
            update_time: None,
        }]);
        let store = Arc::new(RuntimeOverridesStore::open(&dir));
        let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(60), None));
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let sock = dir.join("d.sock");
        let embed = build_status_embed_with_quota_in(
            &daemon,
            &daemon.routes,
            Some(&clones),
            &telemetry,
            Some(&hub),
            &store,
            &model_catalog,
            &sock,
            201,
            "current",
            None,
            now_ep,
            Locale::ZhCn,
        );
        assert!(embed.to_string().contains("执行中"), "got {embed}");
        let _ = fs::remove_dir_all(&dir);
    }
}
