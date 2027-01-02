//! Minimal 0-Token Ephemeral Discord slash commands (`/status`, `/model`,
//! `/quota`, `/stop`), startup Guild Bulk Overwrite definitions, persistent
//! `<state_dir>/runtime-overrides.json`, and shared 60s TTL quota cache.
use crate::daemon_config::{BotSpec, SlashCommandKind};
use serde_json::{Value, json};
use std::{collections::BTreeMap, num::NonZeroU64 as Id};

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
pub use super::slash_model::{
    apply_engine_switch, apply_model_command, build_model_autocomplete_choices,
    build_model_autocomplete_choices_in, build_model_panel, build_model_panel_in,
    build_model_v2_panel_in, validate_grok_model_switch,
};

mod auth;
mod component_handler;
mod routing;
mod slash_handler;
mod status_panel;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) use auth::{SlashContext, is_component_interaction_authorized_for_daemon};
#[cfg(test)]
pub(crate) use auth::{
    is_channel_delegated_for_ops, is_component_interaction_authorized,
    is_readonly_component_action, is_readonly_slash_command, is_slash_interaction_authorized,
};
pub(crate) use component_handler::handle_component_interaction;
#[cfg(test)]
pub(crate) use routing::find_route_by_lane_key;
pub(crate) use routing::{
    RouteOwner, check_jobs_dispatch_cooldown, find_owner_solo_channel,
    find_route_or_clone_by_lane_key, find_target_route_or_clone, proxy_remote_component,
    proxy_remote_slash_command, refresh_hot_desktop_route, resolve_channel_route_owner,
    resolve_lane_route_owner, sync_clone_override,
};
pub(crate) use slash_handler::handle_slash_interaction;
pub(crate) use status_panel::build_status_v2_panel_in;
#[cfg(test)]
pub(crate) use status_panel::{
    build_status_embed_at, build_status_embed_with_quota_in, build_status_v2_panel_with_remote_in,
    status_action_rows_in,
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
