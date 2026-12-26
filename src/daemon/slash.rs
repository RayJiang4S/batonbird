//! Minimal 0-Token Ephemeral Discord slash commands (`/status`, `/model`,
//! `/quota`, `/stop`), startup Guild Bulk Overwrite definitions, persistent
//! `<state_dir>/runtime-overrides.json`, and shared 60s TTL quota cache.
use super::{
    engines::{
        ActiveEngine, DEFAULT_CODEX_EFFORT, DEFAULT_CODEX_MODEL, DEFAULT_GROK_EFFORT,
        DEFAULT_GROK_MODEL,
    },
    model_catalog::{AgyModelCatalog, ModelCatalogStore, ModelGroup},
    telemetry::DaemonTelemetry,
};
use crate::{
    collab::{CollabLedger, is_restricted_shared_domain},
    daemon_config::{
        BotSpec, CompiledRoute, DaemonRuntimeSpec, RouteSurfaceSpec, SlashCommandKind,
        ValidatedDaemon,
    },
    desktop_pull::{DesktopHub, read_latest_transcript_model_info},
    i18n::Locale,
    lane_runtime::{ButtonAction, ParsedButtonInteraction, Result, ensure_private_dir},
    live_trace::now_epoch_secs,
    neon::{MODEL, default_planner_for_agy_model, is_allowed_grok_model, is_valid_effort},
    preview::DiscordPreview,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    num::NonZeroU64 as Id,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const MAX_DISCORD_CHOICE_NAME: usize = 100;
const OVERRIDES_FILE: &str = "runtime-overrides.json";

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
use super::quota::{
    LOW_QUOTA_PCT, WARN_QUOTA_PCT, format_pool_detail_value_in, pool_color, pool_min_pct,
};

fn human_bot_title(bot: &BotSpec) -> String {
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

pub(crate) fn clean_session_id(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    (!trimmed.is_empty() && trimmed != super::clone::PLACEHOLDER_AGY_CONV_ID).then_some(trimmed)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneRuntimeOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<ActiveEngine>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fast: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub engine_sessions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub fresh_engines: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_active_engine: Option<ActiveEngine>,
    pub updated_epoch: i64,
}

/// Persistent `0600` per-lane runtime override store kept strictly separate
/// from declarative `daemon.json`.
pub struct RuntimeOverridesStore {
    path: PathBuf,
    state: Mutex<BTreeMap<String, LaneRuntimeOverride>>,
}

impl RuntimeOverridesStore {
    pub fn open(state_dir: &Path) -> Self {
        let path = state_dir.join(OVERRIDES_FILE);
        let state = if path.exists() {
            fs::read(&path)
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .unwrap_or_default()
        } else {
            BTreeMap::new()
        };
        Self {
            path,
            state: Mutex::new(state),
        }
    }

    pub fn get(&self, lane_key: &str) -> Option<LaneRuntimeOverride> {
        self.state.lock().ok()?.get(lane_key).cloned()
    }

    pub fn set_for_lanes(&self, lane_keys: &[String], mut ov: LaneRuntimeOverride) -> Result<()> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        // Preserve per-engine sessions, fresh markers & last_active_engine if caller constructed a fresh struct.
        if let Some(existing) = lane_keys.first().and_then(|k| map.get(k)) {
            if ov.engine_sessions.is_empty() && !existing.engine_sessions.is_empty() {
                ov.engine_sessions = existing.engine_sessions.clone();
            }
            if ov.fresh_engines.is_empty() && !existing.fresh_engines.is_empty() {
                ov.fresh_engines = existing.fresh_engines.clone();
            }
            if ov.last_active_engine.is_none() {
                ov.last_active_engine = existing.last_active_engine;
            }
        }
        for k in lane_keys {
            map.insert(k.clone(), ov.clone());
        }
        self.persist_locked(&map)
    }

    /// Persist a single engine's session ID and mark it as `last_active_engine`
    /// without disturbing other engines' saved sessions or active model overrides.
    pub fn record_engine_session(
        &self,
        lane_keys: &[String],
        engine: ActiveEngine,
        session_id: Option<&str>,
    ) -> Result<()> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        let now = now_epoch_secs();
        let clean_sid = session_id.map(str::trim).filter(|s| !s.is_empty());
        for k in lane_keys {
            let entry = map.entry(k.clone()).or_insert_with(|| LaneRuntimeOverride {
                updated_epoch: now,
                ..LaneRuntimeOverride::default()
            });
            if let Some(sid) = clean_sid {
                entry
                    .engine_sessions
                    .insert(engine.as_str().to_owned(), sid.to_owned());
                entry.fresh_engines.remove(engine.as_str());
            }
            entry.last_active_engine = Some(engine);
            entry.updated_epoch = now;
        }
        self.persist_locked(&map)
    }

    /// Mark `engine` to start a fresh clean session on the next turn while
    /// preserving all other engines' saved sessions and active model overrides.
    /// Returns the previously recorded override session ID if one existed.
    pub fn rotate_engine_session(
        &self,
        lane_keys: &[String],
        engine: ActiveEngine,
    ) -> Result<Option<String>> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        let now = now_epoch_secs();
        let eng_key = engine.as_str();
        let mut prev_sid = None;
        for k in lane_keys {
            let entry = map.entry(k.clone()).or_insert_with(|| LaneRuntimeOverride {
                updated_epoch: now,
                ..LaneRuntimeOverride::default()
            });
            if let Some(old) = entry.engine_sessions.remove(eng_key)
                && prev_sid.is_none()
            {
                prev_sid = Some(old);
            }
            entry.fresh_engines.insert(eng_key.to_owned());
            entry.updated_epoch = now;
        }
        self.persist_locked(&map)?;
        Ok(prev_sid)
    }

    /// Reset active engine/model/effort/fast overrides to route defaults while
    /// preserving saved `engine_sessions` and `fresh_engines` markers.
    pub fn reset_for_lanes(&self, lane_keys: &[String]) -> Result<bool> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        let mut changed = false;
        let now = now_epoch_secs();
        for k in lane_keys {
            let Some(existing) = map.get(k).cloned() else {
                continue;
            };
            let had_active = existing.engine.is_some()
                || existing.model.is_some()
                || existing.planner.is_some()
                || existing.effort.is_some()
                || existing.fast.is_some();
            if !had_active {
                continue;
            }
            changed = true;
            if existing.engine_sessions.is_empty() && existing.fresh_engines.is_empty() {
                map.remove(k);
            } else {
                map.insert(
                    k.clone(),
                    LaneRuntimeOverride {
                        engine: None,
                        model: None,
                        planner: None,
                        effort: None,
                        fast: None,
                        engine_sessions: existing.engine_sessions,
                        fresh_engines: existing.fresh_engines,
                        last_active_engine: existing.last_active_engine,
                        updated_epoch: now,
                    },
                );
            }
        }
        if changed {
            self.persist_locked(&map)?;
        }
        Ok(changed)
    }

    fn persist_locked(&self, map: &BTreeMap<String, LaneRuntimeOverride>) -> Result<()> {
        let parent = self.path.parent().ok_or("override_path")?;
        ensure_private_dir(parent)?;
        let bytes = serde_json::to_vec_pretty(map).map_err(|_| "override_encode")?;
        let tmp = parent.join(format!(
            ".{OVERRIDES_FILE}.{}.{}.tmp",
            std::process::id(),
            now_epoch_secs()
        ));
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|_| "override_write")?;
            file.write_all(&bytes).map_err(|_| "override_write")?;
            file.write_all(b"\n").map_err(|_| "override_write")?;
            file.sync_all().map_err(|_| "override_write")?;
        }
        fs::rename(&tmp, &self.path).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            "override_rename"
        })
    }
}

/// Build Discord Guild application command definitions for `sync_guild_commands`.
/// Primary descriptions use concise English; `description_localizations` and
/// `name_localizations` supply `zh-CN` and `zh-TW` natively for Discord clients.
pub fn build_guild_command_defs(cmds: &[SlashCommandKind]) -> Vec<Value> {
    cmds.iter()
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
                "description": "Open model, effort, and engine selector (live for headless, read-only for desktop)",
                "description_localizations": {
                    "zh-CN": "打开当前频道模型与思考强度选型卡（无头热切，桌面只读）",
                    "zh-TW": "開啟目前頻道模型與思考強度選型卡（無頭熱切，桌面唯讀）"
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
        .collect()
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
    let is_owner = actor["bot"] != true && actor["id"].as_str() == Some(owner.to_string().as_str());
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
    pub(crate) clones: Option<&'a Arc<super::clone::CloneRegistry>>,
    pub(crate) ipc_ctx: Option<&'a Arc<super::desktop_ipc::DesktopIpcContext>>,
    pub(crate) socket_path: &'a Path,
}

fn split_trailing_badge(s: &str, max_chars: usize) -> Option<(&str, &str)> {
    // 1. Trailing `[...]` badge (with optional warning marker), preceded by space.
    let without_warn = s.strip_suffix(" ⚠️").unwrap_or(s);
    if without_warn.ends_with(']')
        && let Some(open) = without_warn.rfind(" [")
    {
        let tail = &s[open..];
        if open > 0 && tail.chars().count() * 2 <= max_chars {
            return Some((s[..open].trim_end(), tail));
        }
    }
    // 2. Trailing `（...）` or `(...)` badge (e.g. `（当前）`, ` (current)`).
    for (open_ch, close_ch) in [('（', '）'), ('(', ')')] {
        if s.ends_with(close_ch)
            && let Some(open_idx) = s.rfind(open_ch)
        {
            let start_idx = if open_idx > 0 && s[..open_idx].ends_with(' ') {
                open_idx - 1
            } else {
                open_idx
            };
            let tail = &s[start_idx..];
            if start_idx > 0 && tail.chars().count() * 2 <= max_chars {
                return Some((s[..start_idx].trim_end(), tail));
            }
        }
    }
    // 3. Trailing ` · <suffix>` (e.g. ` · low/medium/high/xhigh`).
    if let Some(sep_idx) = s.rfind(" · ") {
        let tail = &s[sep_idx..];
        if sep_idx > 0 && tail.chars().count() * 2 <= max_chars {
            return Some((s[..sep_idx].trim_end(), tail));
        }
    }
    None
}

/// Truncate Discord option/choice labels while preserving trailing badges such
/// as `（当前）`, `(current)`, `[Gemini 71%/79%] ⚠️`, or ` · low/medium/high`.
pub(crate) fn truncate_choice_name_with_limit(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    if max_chars <= 1 {
        return "…".to_owned();
    }
    if let Some((head, tail)) = split_trailing_badge(s, max_chars) {
        let tail_len = tail.chars().count();
        if tail_len + 2 <= max_chars {
            let head_budget = max_chars - tail_len - 1;
            let kept: String = head.chars().take(head_budget).collect();
            return format!("{}…{tail}", kept.trim_end());
        }
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

fn truncate_choice_name(s: &str) -> String {
    truncate_choice_name_with_limit(s, MAX_DISCORD_CHOICE_NAME)
}

/// Full-guild single-entry route lookup:
/// 1. Exact `channel_id` in caller bot's `live_routes`;
/// 2. Exact `channel_id` in any live route across `daemon.routes` (allows single-entry
///    `lead-main` to operate every sibling bot's channel);
/// 3. Exact `channel_id` in any route across `daemon.routes`;
/// 4. Fallback to caller's `PrivateSolo` or first route.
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
        .or_else(|| {
            live_routes
                .iter()
                .find(|r| matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo))
        })
        .or_else(|| live_routes.first())
        .or_else(|| daemon.routes.first())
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

fn find_owner_solo_channel(daemon: &ValidatedDaemon, owner_actor: &str) -> Option<u64> {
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

fn find_target_route_or_clone(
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
    find_target_route(daemon, live_routes, channel_id).cloned()
}

fn find_route_or_clone_by_lane_key(
    daemon: &ValidatedDaemon,
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    lane_key: &str,
) -> Option<CompiledRoute> {
    if let Some(r) = find_route_by_lane_key(daemon, lane_key) {
        return Some(r.clone());
    }
    let reg = clones?;
    let rec = reg.get(lane_key)?;
    super::clone::synthesize_compiled_route(daemon, &rec)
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

fn sync_clone_override(
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    overrides: &RuntimeOverridesStore,
    lane_key: &str,
) {
    if let Some(reg) = clones
        && reg.get(lane_key).is_some()
    {
        let _ = reg.sync_override_from_slash(lane_key, overrides.get(lane_key));
    }
}

fn find_route_by_lane_key<'a>(
    daemon: &'a ValidatedDaemon,
    lane_key: &str,
) -> Option<&'a CompiledRoute> {
    daemon.routes.iter().find(|r| r.spec.lane_key == lane_key)
}

pub fn default_engine_for_route(route: &CompiledRoute) -> ActiveEngine {
    match &route.spec.runtime {
        DaemonRuntimeSpec::Codex { .. } => ActiveEngine::Codex,
        _ => ActiveEngine::Agy,
    }
}

pub fn effective_engine_for_route(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
) -> ActiveEngine {
    ov.and_then(|o| o.engine)
        .unwrap_or_else(|| default_engine_for_route(route))
}

pub fn has_active_override(route: &CompiledRoute, ov: Option<&LaneRuntimeOverride>) -> bool {
    let Some(o) = ov else {
        return false;
    };
    let default_eng = default_engine_for_route(route);
    o.engine.is_some_and(|e| e != default_eng)
        || o.model.is_some()
        || o.planner.is_some()
        || o.effort.is_some()
        || o.fast.is_some()
}

pub(crate) fn sibling_lane_keys(daemon: &ValidatedDaemon, target: &CompiledRoute) -> Vec<String> {
    let target_conv = match &target.spec.runtime {
        DaemonRuntimeSpec::Agy { conversation, .. } => {
            clean_session_id(conversation).map(|s| ("agy", s))
        }
        DaemonRuntimeSpec::Codex {
            session_id: Some(s),
            ..
        } => clean_session_id(s).map(|s| ("codex", s)),
        _ => None,
    };
    let Some((kind, conv)) = target_conv else {
        return vec![target.spec.lane_key.clone()];
    };
    let siblings: Vec<String> = daemon
        .routes
        .iter()
        .filter(|r| {
            r.bot.actor_key == target.bot.actor_key
                && match (&r.spec.runtime, kind) {
                    (DaemonRuntimeSpec::Agy { conversation, .. }, "agy") => conversation == conv,
                    (
                        DaemonRuntimeSpec::Codex {
                            session_id: Some(s),
                            ..
                        },
                        "codex",
                    ) => s == conv,
                    _ => false,
                }
        })
        .map(|r| r.spec.lane_key.clone())
        .collect();
    if siblings.is_empty() {
        vec![target.spec.lane_key.clone()]
    } else {
        siblings
    }
}

pub fn build_model_autocomplete_choices(
    route: &CompiledRoute,
    catalog: &AgyModelCatalog,
    focused: &str,
    cached_quota: Option<&QuotaSnapshot>,
) -> Vec<Value> {
    build_model_autocomplete_choices_in(route, catalog, focused, cached_quota, Locale::ZhCn)
}

pub fn build_model_autocomplete_choices_in(
    route: &CompiledRoute,
    catalog: &AgyModelCatalog,
    focused: &str,
    cached_quota: Option<&QuotaSnapshot>,
    locale: Locale,
) -> Vec<Value> {
    let q = focused.trim().to_ascii_lowercase();
    let mut choices = Vec::new();
    match &route.spec.runtime {
        DaemonRuntimeSpec::Agy { .. } => {
            for group in &catalog.groups {
                if !q.is_empty()
                    && !group.base_id.to_ascii_lowercase().contains(&q)
                    && !group.display_name.to_ascii_lowercase().contains(&q)
                {
                    continue;
                }
                let badge = cached_quota
                    .and_then(|s| {
                        let b = format_pool_badge(s, group.pool)?;
                        let warn = if is_pool_low(s, group.pool) {
                            " ⚠️"
                        } else {
                            ""
                        };
                        Some(format!(" {b}{warn}"))
                    })
                    .unwrap_or_default();
                let name = truncate_choice_name(&format!("{}{badge}", group.display_name));
                choices.push(json!({"name": name, "value": group.base_id}));
            }
            if q.is_empty() || "reset".contains(&q) || "恢复".contains(&q) {
                choices.push(json!({
                    "name": locale.pick("reset (restore baseline)", "reset（恢复默认基线）"),
                    "value": "reset"
                }));
            }
        }
        DaemonRuntimeSpec::Codex { model, .. } => {
            let badge = cached_quota
                .and_then(|s| {
                    let b = format_pool_badge(s, QuotaPool::Codex)?;
                    let warn = if is_pool_low(s, QuotaPool::Codex) {
                        " ⚠️"
                    } else {
                        ""
                    };
                    Some(format!(" {b}{warn}"))
                })
                .unwrap_or_default();
            if q.is_empty() || model.to_ascii_lowercase().contains(&q) {
                choices.push(json!({
                    "name": truncate_choice_name(&format!("{model}{badge}")),
                    "value": model,
                }));
            }
            if q.is_empty() || "reset".contains(&q) {
                choices.push(json!({
                    "name": locale.pick("reset (restore baseline)", "reset（恢复默认基线）"),
                    "value": "reset"
                }));
            }
        }
        DaemonRuntimeSpec::DesktopPull { .. } => {
            choices.push(json!({
                "name": locale.pick(
                    "Desktop session is read-only (switch in Antigravity client)",
                    "桌面会话只读（请在 Antigravity 客户端切换）"
                ),
                "value": "readonly"
            }));
        }
    }
    choices.truncate(25);
    choices
}

fn short_id(id: &str) -> &str {
    if id.len() > 8 { &id[..8] } else { id }
}

fn effective_lane_model_and_pool(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    catalog: &AgyModelCatalog,
    locale: Locale,
) -> (String, String, Option<String>, QuotaPool, Option<bool>) {
    match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull {
            conversation,
            transcript_path,
            ..
        } => {
            let raw_model = transcript_path
                .as_deref()
                .and_then(read_latest_transcript_model_info);
            let (label, pool) = match raw_model {
                Some(info) => {
                    let pool = pool_for_model(&info.model, "desktop_pull");
                    (
                        catalog.format_effective_label(&info.model, None, info.effort.as_deref()),
                        pool,
                    )
                }
                None => (
                    locale.pick("Syncing session…", "等待会话同步").to_owned(),
                    QuotaPool::Gemini,
                ),
            };
            (
                locale.pick("Desktop sync", "桌面协同").to_owned(),
                label,
                Some(short_id(conversation).to_owned()),
                pool,
                None,
            )
        }
        DaemonRuntimeSpec::Agy {
            conversation,
            sandbox,
            ..
        } => {
            let eng = effective_engine_for_route(route, ov);
            match eng {
                ActiveEngine::Agy => {
                    let model = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
                    let planner = ov
                        .and_then(|o| o.planner.as_deref())
                        .or_else(|| default_planner_for_agy_model(model));
                    let label = catalog.format_effective_label(
                        model,
                        planner,
                        ov.and_then(|o| o.effort.as_deref()),
                    );
                    let rt_desc = if *sandbox {
                        locale.pick("💎 AGY sandbox", "💎 AGY 沙箱")
                    } else {
                        locale.pick("💎 AGY direct", "💎 AGY 直连")
                    };
                    (
                        rt_desc.to_owned(),
                        label,
                        Some(short_id(conversation).to_owned()),
                        pool_for_model(model, "agy"),
                        None,
                    )
                }
                ActiveEngine::Codex => {
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(DEFAULT_CODEX_MODEL);
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(DEFAULT_CODEX_EFFORT);
                    let eff_fast = ov.and_then(|o| o.fast).unwrap_or(false);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("codex"))
                        .map(|s| short_id(s).to_owned());
                    let rt_desc = if *sandbox {
                        locale.pick("⚡ Codex sandbox", "⚡ Codex 沙箱")
                    } else {
                        locale.pick("⚡ Codex direct", "⚡ Codex 直连")
                    };
                    (
                        rt_desc.to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        QuotaPool::Codex,
                        Some(eff_fast),
                    )
                }
                ActiveEngine::Grok => {
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(DEFAULT_GROK_MODEL);
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(DEFAULT_GROK_EFFORT);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("grok"))
                        .map(|s| short_id(s).to_owned());
                    let rt_desc = if *sandbox {
                        locale.pick("🚀 Grok sandbox", "🚀 Grok 沙箱")
                    } else {
                        locale.pick("🚀 Grok direct", "🚀 Grok 直连")
                    };
                    (
                        rt_desc.to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        QuotaPool::Grok,
                        None,
                    )
                }
            }
        }
        DaemonRuntimeSpec::Codex {
            model,
            effort,
            fast,
            session_id,
            ..
        } => {
            let eng = effective_engine_for_route(route, ov);
            match eng {
                ActiveEngine::Codex => {
                    let eff_model = ov.and_then(|o| o.model.as_deref()).unwrap_or(model);
                    let eff_effort = ov.and_then(|o| o.effort.as_deref()).unwrap_or(effort);
                    let eff_fast = ov.and_then(|o| o.fast).unwrap_or(*fast);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("codex"))
                        .map(String::as_str)
                        .or(session_id.as_deref())
                        .map(|s| short_id(s).to_owned());
                    (
                        locale.pick("⚡ Codex direct", "⚡ Codex 直连").to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        QuotaPool::Codex,
                        Some(eff_fast),
                    )
                }
                ActiveEngine::Agy => {
                    let eff_model = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
                    let planner = ov
                        .and_then(|o| o.planner.as_deref())
                        .or_else(|| default_planner_for_agy_model(eff_model));
                    let label = catalog.format_effective_label(
                        eff_model,
                        planner,
                        ov.and_then(|o| o.effort.as_deref()),
                    );
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("agy"))
                        .map(|s| short_id(s).to_owned());
                    (
                        locale.pick("💎 AGY direct", "💎 AGY 直连").to_owned(),
                        label,
                        sid,
                        pool_for_model(eff_model, "agy"),
                        None,
                    )
                }
                ActiveEngine::Grok => {
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(DEFAULT_GROK_MODEL);
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(DEFAULT_GROK_EFFORT);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("grok"))
                        .map(|s| short_id(s).to_owned());
                    (
                        locale.pick("🚀 Grok direct", "🚀 Grok 直连").to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        QuotaPool::Grok,
                        None,
                    )
                }
            }
        }
    }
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
            let (_, model_label, _, _, _) =
                effective_lane_model_and_pool(route, ov.as_ref(), &catalog, locale);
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
    let target = &target_owned;
    let ov = overrides.get(&target.spec.lane_key);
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
    let in_flight =
        lane_tel["in_flight"] == true || lane_in_flight(telemetry, clones, &target.spec.lane_key);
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
        let busy = st.as_ref().is_some_and(|s| !s["in_flight"].is_null());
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

fn default_model_and_effort_for_engine(
    route: &CompiledRoute,
    engine: ActiveEngine,
) -> (String, String) {
    match engine {
        ActiveEngine::Agy => (MODEL.to_owned(), "high".to_owned()),
        ActiveEngine::Codex => match &route.spec.runtime {
            DaemonRuntimeSpec::Codex { model, effort, .. } => (model.clone(), effort.clone()),
            _ => (
                DEFAULT_CODEX_MODEL.to_owned(),
                DEFAULT_CODEX_EFFORT.to_owned(),
            ),
        },
        ActiveEngine::Grok => (
            DEFAULT_GROK_MODEL.to_owned(),
            DEFAULT_GROK_EFFORT.to_owned(),
        ),
    }
}

fn saved_sessions_summary(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
) -> Option<String> {
    let sessions = ov.map(|o| &o.engine_sessions);
    let agy_fresh = ov.is_some_and(|o| o.fresh_engines.contains("agy"));
    let codex_fresh = ov.is_some_and(|o| o.fresh_engines.contains("codex"));
    let has_agy_saved = !agy_fresh
        && (match &route.spec.runtime {
            DaemonRuntimeSpec::Agy { conversation, .. } => clean_session_id(conversation).is_some(),
            _ => false,
        } || sessions.is_some_and(|m| m.contains_key("agy")));
    let has_codex_saved = !codex_fresh
        && (match &route.spec.runtime {
            DaemonRuntimeSpec::Codex {
                session_id: Some(s),
                ..
            } => clean_session_id(s).is_some(),
            _ => false,
        } || sessions.is_some_and(|m| m.contains_key("codex")));
    let has_grok_saved = sessions.is_some_and(|m| m.contains_key("grok"));
    let extra_count =
        usize::from(has_agy_saved) + usize::from(has_codex_saved) + usize::from(has_grok_saved);
    if extra_count < 2 {
        return None;
    }
    let mut parts = Vec::new();
    if has_agy_saved {
        parts.push("AGY ✅");
    }
    if has_codex_saved {
        parts.push("Codex ✅");
    }
    if has_grok_saved {
        parts.push("Grok ✅");
    }
    Some(format!(
        "-# 会话保留：{}（切回无缝续聊）",
        parts.join(" · ")
    ))
}

fn build_engine_row_in(
    target: &CompiledRoute,
    active_engine: ActiveEngine,
    has_override: bool,
    locale: Locale,
) -> Value {
    let eng_btn = |eng: ActiveEngine, label: &str| {
        json!({
            "type": 2,
            "style": if active_engine == eng { 1 } else { 2 },
            "label": label,
            "custom_id": format!("bb:model_eng:{}:{}", target.spec.lane_key, eng.as_str())
        })
    };
    json!({
        "type": 1,
        "components": [
            eng_btn(ActiveEngine::Agy, "💎 AGY"),
            eng_btn(ActiveEngine::Codex, "⚡ Codex"),
            eng_btn(ActiveEngine::Grok, "🚀 Grok"),
            {
                "type": 2,
                "style": 2,
                "label": locale.pick("Reset", "恢复默认"),
                "custom_id": format!("bb:model_reset:{}", target.spec.lane_key),
                "disabled": !has_override
            }
        ]
    })
}

fn build_catalog_select_options(
    models: &[ModelGroup],
    cur_id: &str,
    quota: Option<&QuotaSnapshot>,
) -> Vec<Value> {
    let mut opts: Vec<Value> = models
        .iter()
        .take(25)
        .map(|g| {
            let desc = quota
                .and_then(|q| {
                    let b = format_pool_badge(q, g.pool)?;
                    Some(truncate_choice_name(&format!(
                        "{b} · {}",
                        g.efforts.join("/")
                    )))
                })
                .unwrap_or_else(|| truncate_choice_name(&format!("档位：{}", g.efforts.join("/"))));
            json!({
                "label": truncate_choice_name(&g.display_name),
                "value": g.base_id,
                "description": desc,
                "default": g.base_id == cur_id
            })
        })
        .collect();
    if opts.is_empty() {
        opts.push(json!({
            "label": truncate_choice_name(cur_id),
            "value": cur_id,
            "description": "当前模型",
            "default": true
        }));
    } else if !opts.iter().any(|o| o["default"] == true)
        && let Some(first) = opts.first_mut()
    {
        first["default"] = json!(true);
    }
    opts
}

/// Build single-layer colored Embed card + flat 3-row controls for `/model`.
/// Row 1: Engine buttons (`💎 AGY` / `⚡ Codex` / `🚀 Grok` + `恢复默认`).
/// Row 2: `StringSelect` (active engine's dynamic model catalog + pool badge).
/// Row 3: Effort buttons (plus `⚡ Fast` on Codex).
/// DesktopPull lanes return zero controls (read-only).
#[allow(clippy::too_many_arguments)]
pub fn build_model_panel(
    target: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    model_catalog: &ModelCatalogStore,
    quota: Option<&QuotaSnapshot>,
    in_flight: bool,
    notice: Option<&str>,
    now_epoch: i64,
) -> (Value, Value) {
    build_model_panel_in(
        target,
        ov,
        model_catalog,
        quota,
        in_flight,
        notice,
        now_epoch,
        Locale::ZhCn,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_model_panel_in(
    target: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    model_catalog: &ModelCatalogStore,
    quota: Option<&QuotaSnapshot>,
    in_flight: bool,
    notice: Option<&str>,
    now_epoch: i64,
    locale: Locale,
) -> (Value, Value) {
    let catalog = model_catalog.cached_agy();
    let (rt_desc, model_label, _, pool, fast_opt) =
        effective_lane_model_and_pool(target, ov, &catalog, locale);
    let override_active = has_active_override(target, ov);
    let title = match locale {
        Locale::En => format!("{} · Model Settings", human_bot_title(&target.bot)),
        Locale::ZhCn => format!("{} · 模型配置", human_bot_title(&target.bot)),
    };
    let mut model_val = if override_active {
        format!(
            "{rt_desc}\n`{model_label}` · {}",
            locale.pick("overridden", "已切换")
        )
    } else {
        format!(
            "{rt_desc}\n`{model_label}` · {}",
            locale.pick("default", "默认")
        )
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
    let color = if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        pool_color(quota, pool)
    } else if in_flight {
        COLOR_AMBER
    } else {
        pool_color(quota, pool)
    };

    let mut desc_parts = Vec::new();
    if let Some(n) = notice.filter(|s| !s.trim().is_empty()) {
        desc_parts.push(n.to_owned());
    }
    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        desc_parts.push(
            locale
                .pick(
                    "Desktop sessions are managed directly in the Antigravity client; switch models in the desktop UI.",
                    "桌面协同会话由 Antigravity 客户端直接管理，请在桌面端切换模型。",
                )
                .to_owned(),
        );
    } else {
        if let Some(sess_line) = saved_sessions_summary(target, ov) {
            desc_parts.push(sess_line);
        }
        if in_flight {
            desc_parts.push(
                locale
                    .pick(
                        "⏳ A turn is currently running; use `/stop` to apply immediately.",
                        "⏳ 当前正在执行中，如需立即生效可先敲 `/stop`。",
                    )
                    .to_owned(),
            );
        }
    }
    let mut embed = json!({
        "title": title,
        "color": color,
        "fields": [
            {"name": locale.pick("Engine / Model", "当前引擎 / 模型"), "value": model_val, "inline": true},
            {"name": locale.pick("Quota Pool", "所属额度池"), "value": pool_val, "inline": false}
        ],
        "footer": {"text": locale.pick(
            "Applies on next message · Saved sessions kept intact · Only visible to you",
            "切换后下一条消息生效 · 原引擎会话保留不删 · 仅自己可见"
        )}
    });
    if !desc_parts.is_empty() {
        embed["description"] = json!(desc_parts.join("\n"));
    }

    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        return (embed, json!([]));
    }

    let active_engine = effective_engine_for_route(target, ov);
    let row1 = build_engine_row_in(target, active_engine, override_active, locale);
    let (row2, row3) = match active_engine {
        ActiveEngine::Agy => {
            let cur_cli = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
            let cur_planner = ov
                .and_then(|o| o.planner.as_deref())
                .or_else(|| default_planner_for_agy_model(cur_cli));
            let (cur_base, cur_eff) = if crate::neon::is_agy_orchestrator(cur_cli) {
                let eff = cur_planner
                    .and_then(|p| super::model_catalog::split_model_effort_suffix(p).1)
                    .unwrap_or("high");
                (cur_cli, eff)
            } else {
                let (b, e) = super::model_catalog::split_model_effort_suffix(cur_cli);
                (b, e.unwrap_or("high"))
            };
            let options = build_catalog_select_options(&catalog.groups, cur_base, quota);
            let supported = catalog
                .find_group(cur_base)
                .map(|g| g.efforts.as_slice())
                .unwrap_or(&[]);
            let mut eff_btns = Vec::new();
            for (eff, label) in [
                ("low", "Low"),
                ("medium", "Medium"),
                ("high", "High"),
                ("xhigh", "XHigh"),
            ] {
                if !supported.is_empty() && !supported.iter().any(|e| e == eff) {
                    continue;
                }
                eff_btns.push(json!({
                    "type": 2,
                    "style": if cur_eff == eff { 1 } else { 2 },
                    "label": label,
                    "custom_id": format!("bb:model_eff:{}:{eff}", target.spec.lane_key)
                }));
            }
            (
                json!({
                    "type": 1,
                    "components": [{
                        "type": 3,
                        "custom_id": format!("bb:model_sel:{}", target.spec.lane_key),
                        "placeholder": locale.pick("Select AGY model…", "选择 AGY 模型..."),
                        "options": options
                    }]
                }),
                json!({"type": 1, "components": eff_btns}),
            )
        }
        ActiveEngine::Codex => {
            let (def_m, def_e) = default_model_and_effort_for_engine(target, ActiveEngine::Codex);
            let cur_m = ov.and_then(|o| o.model.as_deref()).unwrap_or(&def_m);
            let cur_e = ov.and_then(|o| o.effort.as_deref()).unwrap_or(&def_e);
            let cur_f = ov
                .and_then(|o| o.fast)
                .unwrap_or(match &target.spec.runtime {
                    DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                    _ => false,
                });
            let restricted = is_restricted_shared_domain(&target.spec.trust_domain)
                || matches!(target.spec.surface, RouteSurfaceSpec::SharedLocked { .. });
            let codex_models = model_catalog.cached_codex();
            let options = build_catalog_select_options(&codex_models, cur_m, quota);
            let mut eff_btns = Vec::new();
            for (eff, label) in [
                ("low", "Low"),
                ("medium", "Medium"),
                ("high", "High"),
                ("xhigh", "XHigh"),
            ] {
                eff_btns.push(json!({
                    "type": 2,
                    "style": if cur_e == eff { 1 } else { 2 },
                    "label": label,
                    "custom_id": format!("bb:model_eff:{}:{eff}", target.spec.lane_key)
                }));
            }
            eff_btns.push(json!({
                "type": 2,
                "style": if cur_f { 1 } else { 2 },
                "label": "⚡ Fast",
                "custom_id": format!("bb:model_fast:{}", target.spec.lane_key),
                "disabled": restricted
            }));
            (
                json!({
                    "type": 1,
                    "components": [{
                        "type": 3,
                        "custom_id": format!("bb:model_sel:{}", target.spec.lane_key),
                        "placeholder": locale.pick("Select Codex model…", "选择 Codex 模型..."),
                        "options": options
                    }]
                }),
                json!({"type": 1, "components": eff_btns}),
            )
        }
        ActiveEngine::Grok => {
            let cur_m = ov
                .and_then(|o| o.model.as_deref())
                .unwrap_or(DEFAULT_GROK_MODEL);
            let cur_e = ov
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(DEFAULT_GROK_EFFORT);
            let grok_models = model_catalog.cached_grok();
            let options = build_catalog_select_options(&grok_models, cur_m, quota);
            let mut eff_btns = Vec::new();
            for (eff, label) in [("low", "Low"), ("medium", "Medium"), ("high", "High")] {
                eff_btns.push(json!({
                    "type": 2,
                    "style": if cur_e == eff { 1 } else { 2 },
                    "label": label,
                    "custom_id": format!("bb:model_eff:{}:{eff}", target.spec.lane_key)
                }));
            }
            (
                json!({
                    "type": 1,
                    "components": [{
                        "type": 3,
                        "custom_id": format!("bb:model_sel:{}", target.spec.lane_key),
                        "placeholder": locale.pick("Select Grok model…", "选择 Grok 模型..."),
                        "options": options
                    }]
                }),
                json!({"type": 1, "components": eff_btns}),
            )
        }
    };
    (embed, json!([row1, row2, row3]))
}

pub fn apply_engine_switch(
    daemon: &ValidatedDaemon,
    target: &CompiledRoute,
    overrides: &RuntimeOverridesStore,
    in_flight: bool,
    new_engine: ActiveEngine,
) -> String {
    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        return format!(
            "桌面车道 `{}` 不支持跨引擎热切，请在 Antigravity 客户端 UI 操作。",
            target.spec.lane_key
        );
    }
    let siblings = sibling_lane_keys(daemon, target);
    let current = overrides.get(&target.spec.lane_key);
    let prev_engine = effective_engine_for_route(target, current.as_ref());
    if prev_engine == new_engine {
        return format!(
            "当前已处于 {} {} 引擎。",
            new_engine.icon(),
            new_engine.display_name()
        );
    }
    let (def_model, def_effort) = default_model_and_effort_for_engine(target, new_engine);
    let (model, planner, effort) = match new_engine {
        ActiveEngine::Agy => (
            Some(def_model.clone()),
            default_planner_for_agy_model(&def_model).map(str::to_owned),
            None,
        ),
        ActiveEngine::Codex | ActiveEngine::Grok => {
            (Some(def_model.clone()), None, Some(def_effort.clone()))
        }
    };
    let next = LaneRuntimeOverride {
        engine: Some(new_engine),
        model,
        planner,
        effort,
        fast: None,
        engine_sessions: current
            .as_ref()
            .map(|c| c.engine_sessions.clone())
            .unwrap_or_default(),
        fresh_engines: current
            .as_ref()
            .map(|c| c.fresh_engines.clone())
            .unwrap_or_default(),
        last_active_engine: current.and_then(|c| c.last_active_engine),
        updated_epoch: now_epoch_secs(),
    };
    if overrides.set_for_lanes(&siblings, next).is_err() {
        return "写入 `runtime-overrides.json` 失败。".to_owned();
    }
    let busy_note = if in_flight {
        "\n- ⏳ 当前车道正在执行中，如需立即生效可先敲 `/stop`。"
    } else {
        ""
    };
    format!(
        "✅ 已切换引擎：{} {} → {} {}（默认 `{def_model} · {def_effort}`；原引擎会话已完整保留，切回可无缝续聊）{busy_note}\n-# 同步 {} 条共享会话车道 · 已写入 `runtime-overrides.json`（0600）",
        prev_engine.icon(),
        prev_engine.display_name(),
        new_engine.icon(),
        new_engine.display_name(),
        siblings.len()
    )
}

#[allow(clippy::too_many_arguments)]
pub fn apply_model_command(
    daemon: &ValidatedDaemon,
    target: &CompiledRoute,
    overrides: &RuntimeOverridesStore,
    catalog: &AgyModelCatalog,
    in_flight: bool,
    model_arg: Option<&str>,
    effort_arg: Option<&str>,
    fast_arg: Option<bool>,
) -> String {
    let siblings = sibling_lane_keys(daemon, target);
    let current = overrides.get(&target.spec.lane_key);
    let no_args = model_arg.is_none() && effort_arg.is_none() && fast_arg.is_none();
    let busy_note = if in_flight {
        "\n- ⏳ 当前车道正在执行中，如需立即生效可先敲 `/stop` 中断当前回合。"
    } else {
        ""
    };

    if no_args {
        return match &target.spec.runtime {
            DaemonRuntimeSpec::Agy { .. } => {
                let model = current
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .unwrap_or(MODEL);
                let planner = current
                    .as_ref()
                    .and_then(|o| o.planner.as_deref())
                    .or_else(|| default_planner_for_agy_model(model));
                let label = catalog.format_effective_label(
                    model,
                    planner,
                    current.as_ref().and_then(|o| o.effort.as_deref()),
                );
                let names: Vec<&str> = catalog
                    .groups
                    .iter()
                    .map(|g| g.display_name.as_str())
                    .collect();
                format!(
                    "**当前 AGY 车道配置** (`{}`)\n- 模型：`{label}` | fast：`N/A`\n- 可选：{}\n-# 恢复默认敲 `/model reset`",
                    target.spec.lane_key,
                    names.join("、")
                )
            }
            DaemonRuntimeSpec::Codex {
                model,
                effort,
                fast,
                ..
            } => {
                let m = current
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .unwrap_or(model);
                let e = current
                    .as_ref()
                    .and_then(|o| o.effort.as_deref())
                    .unwrap_or(effort);
                let f = current.as_ref().and_then(|o| o.fast).unwrap_or(*fast);
                format!(
                    "**当前 Codex 车道配置** (`{}`)\n- 模型：`{m} · {e}` | fast：`{f}`",
                    target.spec.lane_key
                )
            }
            DaemonRuntimeSpec::DesktopPull {
                transcript_path, ..
            } => {
                let latest = transcript_path
                    .as_deref()
                    .and_then(read_latest_transcript_model_info)
                    .map(|info| {
                        catalog.format_effective_label(&info.model, None, info.effort.as_deref())
                    })
                    .unwrap_or_else(|| "未知".to_owned());
                format!(
                    "**当前桌面车道为只读** (`{}`)\n- 最新 transcript 模型：`{latest}`\n- 如需切换模型，请直接在 Antigravity 客户端 UI 操作。",
                    target.spec.lane_key
                )
            }
        };
    }

    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        return format!(
            "桌面车道 `{}` 不支持远程热切模型，请在 Antigravity 客户端 UI 中切换。",
            target.spec.lane_key
        );
    }

    let active_engine = effective_engine_for_route(target, current.as_ref());
    if model_arg.is_some_and(|m| m.trim().eq_ignore_ascii_case("reset")) {
        let (_, before_label, _, _, _) =
            effective_lane_model_and_pool(target, current.as_ref(), catalog, daemon.default_locale);
        let (_, baseline_label, _, _, _) =
            effective_lane_model_and_pool(target, None, catalog, daemon.default_locale);
        return match overrides.reset_for_lanes(&siblings) {
            Ok(true) => format!(
                "✅ 已切换：{before_label} → {baseline_label}（已恢复默认，下一条消息生效）{busy_note}"
            ),
            Ok(false) => format!(
                "当前 `{}` 已处于默认基线 `{baseline_label}`。",
                target.spec.lane_key
            ),
            Err(_) => "写入覆盖状态失败，请检查 state_dir 权限。".to_owned(),
        };
    }

    if let Some(e) = effort_arg
        && !is_valid_effort(e)
    {
        return format!("不支持的 effort `{e}`（可选：none/low/medium/high/xhigh/max）。");
    }

    match active_engine {
        ActiveEngine::Agy => {
            let cur_m = current
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.model.as_deref());
            let cur_p = current
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.planner.as_deref());
            let before_label = catalog.format_effective_label(
                cur_m.unwrap_or(MODEL),
                cur_p.or_else(|| default_planner_for_agy_model(cur_m.unwrap_or(MODEL))),
                current.as_ref().and_then(|o| o.effort.as_deref()),
            );
            let fast_note = if fast_arg.is_some() {
                "\n- ⚠️ AGY 无独立 `fast` 布尔开关，已忽略 `fast` 参数（可改用 `effort` 或低延迟模型）。"
            } else {
                ""
            };
            if model_arg.is_none() && effort_arg.is_none() {
                return format!("未产生有效变更{fast_note}");
            }
            let resolved = match catalog.resolve_selection_in(
                model_arg,
                effort_arg,
                cur_m,
                cur_p,
                daemon.default_locale,
            ) {
                Ok(r) => r,
                Err(msg) => return msg,
            };
            let preserved_engine = current.as_ref().and_then(|o| o.engine);
            let preserved_sessions = current
                .as_ref()
                .map(|o| o.engine_sessions.clone())
                .unwrap_or_default();
            let preserved_last = current.as_ref().and_then(|o| o.last_active_engine);
            // Store `effort: None` so suffixed normal models and orchestrators never emit `--effort`.
            let next = LaneRuntimeOverride {
                engine: preserved_engine,
                model: Some(resolved.cli_model),
                planner: resolved.planner,
                effort: None,
                fast: None,
                engine_sessions: preserved_sessions,
                fresh_engines: current
                    .as_ref()
                    .map(|o| o.fresh_engines.clone())
                    .unwrap_or_default(),
                last_active_engine: preserved_last,
                updated_epoch: now_epoch_secs(),
            };
            if overrides.set_for_lanes(&siblings, next).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            format!(
                "✅ 已切换：{before_label} → {}（下一条消息生效；恢复默认敲 /model reset）{busy_note}{fast_note}\n-# 同步 {} 条共享会话车道 · 已写入 `runtime-overrides.json`（0600），未改 `daemon.json`",
                resolved.display_label,
                siblings.len()
            )
        }
        ActiveEngine::Codex => {
            let (def_m, def_e) = default_model_and_effort_for_engine(target, ActiveEngine::Codex);
            let def_f = match &target.spec.runtime {
                DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                _ => false,
            };
            let restricted = is_restricted_shared_domain(&target.spec.trust_domain)
                || matches!(target.spec.surface, RouteSurfaceSpec::SharedLocked { .. });
            if restricted && fast_arg == Some(true) {
                return "受限/共享车道永久禁止开启 `fast: true`。".to_owned();
            }
            let before_m = current
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .unwrap_or(&def_m);
            let before_e = current
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(&def_e);
            let before_label = format!("{before_m} · {before_e}");
            let mut next = current.unwrap_or_default();
            if let Some(raw) = model_arg {
                let trimmed = raw.trim();
                if trimmed.is_empty()
                    || trimmed.starts_with('-')
                    || trimmed.chars().any(char::is_control)
                {
                    return "非法模型名称。".to_owned();
                }
                next.model = Some(trimmed.to_owned());
            }
            if let Some(e) = effort_arg {
                next.effort = Some(e.to_owned());
            }
            if let Some(f) = fast_arg {
                next.fast = Some(f);
            }
            next.updated_epoch = now_epoch_secs();
            if overrides.set_for_lanes(&siblings, next.clone()).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            let m = next.model.as_deref().unwrap_or(&def_m);
            let e = next.effort.as_deref().unwrap_or(&def_e);
            let f = next.fast.unwrap_or(def_f);
            format!(
                "✅ 已切换：{before_label} → {m} · {e}（fast={f}，下一条消息生效；恢复默认敲 /model reset）{busy_note}"
            )
        }
        ActiveEngine::Grok => {
            let before_m = current
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .unwrap_or(DEFAULT_GROK_MODEL);
            let before_e = current
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(DEFAULT_GROK_EFFORT);
            let before_label = format!("{before_m} · {before_e}");
            let mut next = current.unwrap_or_default();
            next.engine = Some(ActiveEngine::Grok);
            next.planner = None;
            next.fast = None;
            if let Some(raw) = model_arg {
                let trimmed = raw.trim();
                if validate_grok_model_switch(trimmed).is_err() {
                    return format!("Grok 仅允许 `grok-*` 模型（已拦截 `{trimmed}` 防额外扣费）。");
                }
                next.model = Some(trimmed.to_owned());
            }
            if let Some(e) = effort_arg {
                next.effort = Some(e.to_owned());
            }
            next.updated_epoch = now_epoch_secs();
            if overrides.set_for_lanes(&siblings, next.clone()).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            let m = next.model.as_deref().unwrap_or(DEFAULT_GROK_MODEL);
            let e = next.effort.as_deref().unwrap_or(DEFAULT_GROK_EFFORT);
            format!(
                "✅ 已切换：{before_label} → {m} · {e}（下一条消息生效；恢复默认敲 /model reset）{busy_note}"
            )
        }
    }
}

pub fn validate_grok_model_switch(model: &str) -> Result<()> {
    if is_allowed_grok_model(model.trim()) {
        Ok(())
    } else {
        Err("grok_model_not_allowed")
    }
}

#[allow(clippy::too_many_arguments)]
fn respond_model_panel_with_swr_in(
    ctx: &SlashContext<'_>,
    interaction_id: &str,
    application_id: &str,
    token: &str,
    target: &CompiledRoute,
    in_flight: bool,
    notice: Option<&str>,
    is_component_update: bool,
    locale: Locale,
) {
    let cached = ctx.quota_store.cached_latest();
    let updated_ov = ctx.overrides.get(&target.spec.lane_key);
    match cached {
        Some((snap, true)) => {
            let (embed, comps) = build_model_panel_in(
                target,
                updated_ov.as_ref(),
                ctx.model_catalog,
                Some(&snap),
                in_flight,
                notice,
                now_epoch_secs(),
                locale,
            );
            let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
            if is_component_update {
                let _ = ctx.api.respond_interaction_update_v2(
                    interaction_id,
                    token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                );
            } else {
                let _ = ctx
                    .api
                    .respond_interaction_ephemeral_v2(interaction_id, token, &v2);
            }
        }
        Some((stale, false)) => {
            let (embed, comps) = build_model_panel_in(
                target,
                updated_ov.as_ref(),
                ctx.model_catalog,
                Some(&stale),
                in_flight,
                notice,
                now_epoch_secs(),
                locale,
            );
            let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
            let sent = if is_component_update {
                ctx.api.respond_interaction_update_v2(
                    interaction_id,
                    token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                )
            } else {
                ctx.api
                    .respond_interaction_ephemeral_v2(interaction_id, token, &v2)
            };
            if !sent {
                return;
            }
            let api = Arc::clone(ctx.api);
            let quota_store = Arc::clone(ctx.quota_store);
            let overrides = Arc::clone(ctx.overrides);
            let catalog = Arc::clone(ctx.model_catalog);
            let target_owned = target.clone();
            let notice_owned = notice.map(str::to_owned);
            let app_id = application_id.to_owned();
            let tok = token.to_owned();
            let _ = thread::Builder::new()
                .name("model-quota-swr".to_owned())
                .spawn(move || {
                    let fresh = quota_store.get_or_refresh();
                    let latest_ov = overrides.get(&target_owned.spec.lane_key);
                    let (fresh_embed, fresh_comps) = build_model_panel_in(
                        &target_owned,
                        latest_ov.as_ref(),
                        &catalog,
                        Some(&fresh),
                        in_flight,
                        notice_owned.as_deref(),
                        now_epoch_secs(),
                        locale,
                    );
                    let fresh_v2 =
                        crate::components_v2::embed_to_v2_components(&fresh_embed, &fresh_comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
                });
        }
        None => {
            let deferred = if is_component_update {
                ctx.api
                    .respond_interaction_deferred_update(interaction_id, token)
            } else {
                ctx.api
                    .respond_interaction_deferred_ephemeral(interaction_id, token)
            };
            if !deferred {
                return;
            }
            let api = Arc::clone(ctx.api);
            let quota_store = Arc::clone(ctx.quota_store);
            let overrides = Arc::clone(ctx.overrides);
            let catalog = Arc::clone(ctx.model_catalog);
            let target_owned = target.clone();
            let notice_owned = notice.map(str::to_owned);
            let app_id = application_id.to_owned();
            let tok = token.to_owned();
            let _ = thread::Builder::new()
                .name("model-quota-cold".to_owned())
                .spawn(move || {
                    let fresh = quota_store.get_or_refresh();
                    let latest_ov = overrides.get(&target_owned.spec.lane_key);
                    let (fresh_embed, fresh_comps) = build_model_panel_in(
                        &target_owned,
                        latest_ov.as_ref(),
                        &catalog,
                        Some(&fresh),
                        in_flight,
                        notice_owned.as_deref(),
                        now_epoch_secs(),
                        locale,
                    );
                    let fresh_v2 =
                        crate::components_v2::embed_to_v2_components(&fresh_embed, &fresh_comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
                });
        }
    }
}

pub(crate) fn handle_slash_interaction(ctx: &SlashContext<'_>, parsed: ParsedSlashInteraction) {
    let locale = ctx
        .daemon
        .locale_setting
        .resolve_interaction(parsed.locale.as_deref(), parsed.guild_locale.as_deref());
    if !parsed.is_owner {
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

    if parsed.kind == SlashInteractionKind::Autocomplete {
        let choices = if parsed.command_name == "model" {
            let quota = ctx.quota_store.cached_latest().map(|(s, _)| s);
            let catalog = ctx.model_catalog.cached_agy();
            find_target_route_or_clone(ctx.daemon, ctx.live_routes, ctx.clones, parsed.channel_id)
                .map(|r| {
                    build_model_autocomplete_choices_in(
                        &r,
                        &catalog,
                        &parsed.focused_value,
                        quota.as_ref(),
                        locale,
                    )
                })
                .unwrap_or_default()
        } else if parsed.command_name == "cmd" {
            super::slash_exec::build_cmd_autocomplete_choices(
                ctx.daemon,
                ctx.clones,
                ctx.overrides,
                parsed.channel_id,
                &parsed.focused_value,
                locale,
            )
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
            let status_rows = status_action_rows_in(
                ctx.daemon,
                ctx.live_routes,
                ctx.clones,
                parsed.channel_id,
                scope,
                locale,
            );
            match ctx.quota_store.cached_latest() {
                Some((snap, true)) => {
                    let embed = build_status_embed_with_quota_in(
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
                    );
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &status_rows);
                    let _ = ctx.api.respond_interaction_ephemeral_v2(
                        &parsed.interaction_id,
                        &parsed.token,
                        &v2,
                    );
                }
                Some((stale, false)) => {
                    let embed = build_status_embed_with_quota_in(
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
                    );
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &status_rows);
                    if !ctx.api.respond_interaction_ephemeral_v2(
                        &parsed.interaction_id,
                        &parsed.token,
                        &v2,
                    ) {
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
                    let socket_path = ctx.socket_path.to_path_buf();
                    let ch_id = parsed.channel_id;
                    let scope_owned = scope.to_owned();
                    let app_id = parsed.application_id;
                    let tok = parsed.token;
                    let _ = thread::Builder::new()
                        .name("status-quota-swr".to_owned())
                        .spawn(move || {
                            let fresh = quota_store.get_or_refresh();
                            let fresh_embed = build_status_embed_with_quota_in(
                                &daemon,
                                &live_routes,
                                clones_bg.as_ref(),
                                &telemetry,
                                desktop_hub.as_ref(),
                                &overrides,
                                &model_catalog,
                                &socket_path,
                                ch_id,
                                &scope_owned,
                                Some(&fresh),
                                now_epoch_secs(),
                                locale,
                            );
                            let fresh_v2 = crate::components_v2::embed_to_v2_components(
                                &fresh_embed,
                                &status_rows,
                            );
                            let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
                        });
                }
                None => {
                    if !ctx.api.respond_interaction_deferred_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                    ) {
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
                    let socket_path = ctx.socket_path.to_path_buf();
                    let ch_id = parsed.channel_id;
                    let scope_owned = scope.to_owned();
                    let app_id = parsed.application_id;
                    let tok = parsed.token;
                    let _ = thread::Builder::new()
                        .name("status-quota-cold".to_owned())
                        .spawn(move || {
                            let fresh = quota_store.get_or_refresh();
                            let fresh_embed = build_status_embed_with_quota_in(
                                &daemon,
                                &live_routes,
                                clones_bg.as_ref(),
                                &telemetry,
                                desktop_hub.as_ref(),
                                &overrides,
                                &model_catalog,
                                &socket_path,
                                ch_id,
                                &scope_owned,
                                Some(&fresh),
                                now_epoch_secs(),
                                locale,
                            );
                            let fresh_v2 = crate::components_v2::embed_to_v2_components(
                                &fresh_embed,
                                &status_rows,
                            );
                            let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
                        });
                }
            }
        }
        "model" => {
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
            if let Some(cached) = ctx.quota_store.cached_if_fresh() {
                let comps = build_quota_view_components_for_snapshot_in(
                    &cached,
                    QuotaView::Overview,
                    false,
                    locale,
                );
                let embed = build_quota_embed_in(&cached, QuotaView::Overview, locale);
                let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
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
                    let embed = build_quota_embed_in(&snap, QuotaView::Overview, locale);
                    let comps = build_quota_view_components_for_snapshot_in(
                        &snap,
                        QuotaView::Overview,
                        false,
                        locale,
                    );
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                });
        }
        "stop" => {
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
            let jobs_dir = ctx
                .daemon
                .config
                .quota
                .jobs_dir
                .clone()
                .or_else(super::jobs::default_scheduled_jobs_dir);
            let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let v2 = super::jobs::build_jobs_v2_panel_in(
                &snap,
                super::jobs::JobsView::Overview,
                "all",
                Some(ctx.daemon),
                locale,
                Some(ctx.pagination),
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
            let app_id = parsed.application_id;
            let token = parsed.token;
            let _ = thread::Builder::new()
                .name("quota-btn-refresh".to_owned())
                .spawn(move || {
                    let snap = store.force_refresh();
                    let embed = build_quota_embed_in(&snap, qv, locale);
                    let comps =
                        build_quota_view_components_for_snapshot_in(&snap, qv, false, locale);
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                });
        }
        ButtonAction::ModelEngine { lane_key, engine } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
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
        ButtonAction::ModelSelect { lane_key, value } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    "未找到目标车道。",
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
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    "未找到目标车道。",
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
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    "未找到目标车道。",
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
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    "未找到目标车道。",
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
        ButtonAction::JobsOwner { view, owner }
        | ButtonAction::JobsView { view, owner }
        | ButtonAction::JobsRefresh { view, owner } => {
            let jobs_dir = ctx
                .daemon
                .config
                .quota
                .jobs_dir
                .clone()
                .or_else(super::jobs::default_scheduled_jobs_dir);
            let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let jv = super::jobs::JobsView::parse(&view);
            let v2 = super::jobs::build_jobs_v2_panel_in(
                &snap,
                jv,
                &owner,
                Some(ctx.daemon),
                locale,
                Some(ctx.pagination),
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
            owner: _,
            job_id,
        } => {
            let jobs_dir = ctx
                .daemon
                .config
                .quota
                .jobs_dir
                .clone()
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
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::{DaemonConfig, default_slash_commands};
    use std::io::{BufRead, BufReader, Read};
    use std::os::unix::fs::PermissionsExt;

    fn sample_daemon(dir: &Path) -> ValidatedDaemon {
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
                    "runtime":{"kind":"agy","cwd":dir,"executable":"/usr/bin/true","conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
                },
                {
                    "lane_key":"batonbird-collab",
                    "channel":500,
                    "bot_actor":"batonbird",
                    "surface":{"kind":"private_collab","peers":["lead-main"]},
                    "runtime":{"kind":"agy","cwd":dir,"executable":"/usr/bin/true","conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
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
                    "runtime":{"kind":"codex","cwd":dir,"executable":"/usr/bin/true","codex_home":dir.join("cx"),"model":"gpt-5-codex","effort":"medium","fast":false}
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
    fn runtime_overrides_persist_0600_and_model_switch_rules_enforce_guardrails() {
        let dir = std::env::temp_dir().join(format!("batonbird-slash-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = sample_daemon(&dir);
        let store = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let catalog = crate::daemon::model_catalog::fallback_agy_catalog();

        let solo = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "batonbird-solo")
            .unwrap();
        let msg = apply_model_command(
            &daemon,
            solo,
            &store,
            &catalog,
            true,
            Some("claude-opus-5-5"),
            Some("medium"),
            Some(true),
        );
        assert!(msg.contains("已切换：Orchestrator (Neon) · high → Claude Opus 5.5 · medium（下一条消息生效；恢复默认敲 /model reset）"));
        assert!(msg.contains("`/stop`"));
        assert!(msg.contains("已忽略 `fast`"));
        assert!(msg.contains("同步 2 条共享会话车道"));

        let ov_path = daemon.config.state_dir.join(OVERRIDES_FILE);
        let mode = fs::metadata(&ov_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let reloaded = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let solo_ov = reloaded.get("batonbird-solo").unwrap();
        assert_eq!(solo_ov.model.as_deref(), Some("claude-opus-5-5-medium"));
        assert_eq!(solo_ov.planner, None);
        assert_eq!(solo_ov.effort, None);
        assert!(solo_ov.fast.is_none());
        assert_eq!(
            reloaded.get("batonbird-collab").unwrap().model.as_deref(),
            Some("claude-opus-5-5-medium")
        );

        // Orchestrator effort switches planner strength without setting `effort`.
        let orch_msg = apply_model_command(
            &daemon,
            solo,
            &reloaded,
            &catalog,
            false,
            Some("gemini-pro-orchestrator-neon"),
            Some("xhigh"),
            None,
        );
        assert!(
            orch_msg.contains("已切换：Claude Opus 5.5 · medium → Orchestrator (Neon) · xhigh")
        );
        let orch_ov = reloaded.get("batonbird-solo").unwrap();
        assert_eq!(
            orch_ov.model.as_deref(),
            Some("gemini-pro-orchestrator-neon")
        );
        assert_eq!(orch_ov.planner.as_deref(), Some("gemini-4-neon-xhigh"));
        assert_eq!(orch_ov.effort, None);

        // Reset restores both sibling lanes with before -> after diff.
        let reset_msg = apply_model_command(
            &daemon,
            solo,
            &reloaded,
            &catalog,
            false,
            Some("reset"),
            None,
            None,
        );
        assert!(
            reset_msg.contains("已切换：Orchestrator (Neon) · xhigh → Orchestrator (Neon) · high")
        );
        assert!(reloaded.get("batonbird-solo").is_none());
        assert!(reloaded.get("batonbird-collab").is_none());

        // DesktopPull is strictly read-only.
        let desktop = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "lead-main-solo")
            .unwrap();
        let desk_msg = apply_model_command(
            &daemon,
            desktop,
            &reloaded,
            &catalog,
            false,
            Some("neon"),
            None,
            None,
        );
        assert!(desk_msg.contains("不支持远程热切"));

        // SharedLocked Codex rejects fast=true.
        let codex = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "family-codex")
            .unwrap();
        let fast_err = apply_model_command(
            &daemon,
            codex,
            &reloaded,
            &catalog,
            false,
            None,
            None,
            Some(true),
        );
        assert!(fast_err.contains("禁止开启 `fast: true`"));

        // Grok allowlist strictly enforces grok-* prefix.
        assert!(validate_grok_model_switch("grok-4.7-build-fast").is_ok());
        assert!(validate_grok_model_switch("claude-opus-5-5").is_err());

        // Grouped autocomplete returns 8 base models + reset with pool badges & low-quota warning.
        let snap = QuotaSnapshot {
            fetched_epoch: now_epoch_secs(),
            agy_gemini_5h: Some(QuotaBucket {
                remaining_pct: 12,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 79,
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
        };
        let choices = build_model_autocomplete_choices(solo, &catalog, "", Some(&snap));
        assert_eq!(choices.len(), 9);
        assert!(choices.iter().any(|c| {
            c["name"]
                .as_str()
                .is_some_and(|n| n.contains("Orchestrator (Neon) [Gemini 12%/79%] ⚠️"))
        }));
        assert!(choices.iter().any(|c| {
            c["name"]
                .as_str()
                .is_some_and(|n| n.contains("Claude Opus 5.5 [Claude 100%/100%]"))
        }));
        assert!(
            choices
                .iter()
                .all(|c| c["name"].as_str().unwrap().chars().count() <= MAX_DISCORD_CHOICE_NAME)
        );
        let card = format_quota_card(&snap);
        assert!(card.contains("**12%** ⚠️"));
        assert!(card.contains("Claude 池余量充足"));
        let _ = fs::remove_dir_all(&dir);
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
            clones: None,
            ipc_ctx: None,
            socket_path: &sock,
        };
        let cur = build_status_embed_at(&ctx, 200, "current", now_epoch_secs());
        assert_eq!(cur["title"], "主控助理 · 运行状态");
        assert_eq!(cur["color"], COLOR_RED);
        let cur_s = cur.to_string();
        assert!(cur_s.contains("桌面协同"));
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
        assert_eq!(eng_btns.len(), 4);
        assert!(
            eng_btns
                .iter()
                .any(|b| b["label"] == "💎 AGY" && b["style"] == 1)
        );
        assert!(
            eng_btns
                .iter()
                .any(|b| b["label"] == "恢复默认" && b["disabled"] == true)
        );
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
        assert_eq!(d_comps, json!([]));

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
    fn cross_engine_switching_persists_separate_sessions_and_survives_reset() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-cross-eng-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = sample_daemon(&dir);
        let store = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let solo = find_route_by_lane_key(&daemon, "batonbird-solo").unwrap();
        let siblings = sibling_lane_keys(&daemon, solo);
        assert_eq!(siblings.len(), 2);

        // Save AGY session, switch to Codex, save Codex session, switch to Grok, save Grok session.
        store
            .record_engine_session(&siblings, ActiveEngine::Agy, Some("agy-sess-1"))
            .unwrap();
        let msg_codex = apply_engine_switch(&daemon, solo, &store, false, ActiveEngine::Codex);
        assert!(msg_codex.contains("AGY → ⚡ Codex"));
        store
            .record_engine_session(&siblings, ActiveEngine::Codex, Some("codex-sess-2"))
            .unwrap();

        let msg_grok = apply_engine_switch(&daemon, solo, &store, false, ActiveEngine::Grok);
        assert!(msg_grok.contains("Codex → 🚀 Grok"));
        store
            .record_engine_session(&siblings, ActiveEngine::Grok, Some("grok-sess-3"))
            .unwrap();

        let model_catalog = ModelCatalogStore::new(Duration::from_secs(1200), None);
        let grok_ov = store.get("batonbird-solo").unwrap();
        let (g_embed, g_comps) = build_model_panel(
            solo,
            Some(&grok_ov),
            &model_catalog,
            None,
            false,
            None,
            now_epoch_secs(),
        );
        assert!(
            g_embed["description"]
                .as_str()
                .unwrap()
                .contains("AGY ✅ · Codex ✅ · Grok ✅")
        );
        assert_eq!(g_comps.as_array().unwrap().len(), 3);
        assert!(
            g_comps[0]["components"]
                .as_array()
                .unwrap()
                .iter()
                .any(|b| b["label"] == "🚀 Grok" && b["style"] == 1)
        );
        let bad_grok = apply_model_command(
            &daemon,
            solo,
            &store,
            &model_catalog.cached_agy(),
            false,
            Some("claude-opus-5-5"),
            None,
            None,
        );
        assert!(bad_grok.contains("grok-*"));

        // Reset restores default AGY engine while keeping all 3 engine_sessions intact!
        let _ = apply_model_command(
            &daemon,
            solo,
            &store,
            &model_catalog.cached_agy(),
            false,
            Some("reset"),
            None,
            None,
        );
        let after_reset = store.get("batonbird-solo").unwrap();
        assert_eq!(after_reset.engine, None);
        assert_eq!(after_reset.model, None);
        assert_eq!(
            after_reset.engine_sessions.get("agy").map(String::as_str),
            Some("agy-sess-1")
        );
        assert_eq!(
            after_reset.engine_sessions.get("codex").map(String::as_str),
            Some("codex-sess-2")
        );
        assert_eq!(
            after_reset.engine_sessions.get("grok").map(String::as_str),
            Some("grok-sess-3")
        );
        assert_eq!(after_reset.last_active_engine, Some(ActiveEngine::Grok));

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
        daemon.config.quota.jobs_dir = Some(jobs_dir);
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
            clones: None,
            ipc_ctx: None,
            socket_path: &sock,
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
                owner: "all".to_owned(),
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
                pending_fork: false,
                transport: None,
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
    fn truncate_choice_name_preserves_trailing_badges() {
        let zh_cur = truncate_choice_name_with_limit(
            "Super Long Model Display Name For Mobile Dropdown（当前）",
            28,
        );
        assert!(zh_cur.ends_with("（当前）"), "got: {zh_cur}");
        assert!(zh_cur.contains('…'));
        assert!(zh_cur.chars().count() <= 28);

        let en_cur = truncate_choice_name_with_limit(
            "Super Long Model Display Name For Mobile Dropdown (current)",
            30,
        );
        assert!(en_cur.ends_with(" (current)"), "got: {en_cur}");
        assert!(en_cur.contains('…'));
        assert!(en_cur.chars().count() <= 30);

        let quota_badge = truncate_choice_name_with_limit(
            "Super Long Orchestrator Model Name [Gemini 12%/79%] ⚠️",
            44,
        );
        assert!(
            quota_badge.ends_with(" [Gemini 12%/79%] ⚠️"),
            "got: {quota_badge}"
        );
        assert!(quota_badge.contains('…'));
        assert!(quota_badge.chars().count() <= 44);

        let effort_tail = truncate_choice_name_with_limit(
            "[Gemini 71%/79%] Extra Verbose Pool Details · low/medium/high",
            40,
        );
        assert!(
            effort_tail.ends_with(" · low/medium/high"),
            "got: {effort_tail}"
        );
        assert!(effort_tail.contains('…'));
        assert!(effort_tail.chars().count() <= 40);

        assert_eq!(
            truncate_choice_name_with_limit("Short（当前）", 40),
            "Short（当前）"
        );
    }

    #[test]
    fn runtime_overrides_rotate_marks_fresh_preserves_other_engines_and_clears_on_record() {
        let dir = std::env::temp_dir().join(format!("batonbird-rot-ov-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let store = RuntimeOverridesStore::open(&dir);
        let lanes = vec!["bot-a-solo".to_owned()];
        store
            .record_engine_session(&lanes, ActiveEngine::Agy, Some("old-agy-uuid"))
            .unwrap();
        store
            .record_engine_session(&lanes, ActiveEngine::Codex, Some("old-codex-tid"))
            .unwrap();

        let prev = store
            .rotate_engine_session(&lanes, ActiveEngine::Agy)
            .unwrap();
        assert_eq!(prev.as_deref(), Some("old-agy-uuid"));

        // Reopen from disk to prove 0600 persistence.
        let reopened = RuntimeOverridesStore::open(&dir);
        let ov = reopened.get("bot-a-solo").unwrap();
        assert!(ov.fresh_engines.contains("agy"));
        assert!(!ov.engine_sessions.contains_key("agy"));
        assert_eq!(
            ov.engine_sessions.get("codex").map(String::as_str),
            Some("old-codex-tid")
        );

        // Recording the newly minted session clears fresh_engines automatically.
        reopened
            .record_engine_session(&lanes, ActiveEngine::Agy, Some("new-agy-uuid"))
            .unwrap();
        let after = reopened.get("bot-a-solo").unwrap();
        assert!(!after.fresh_engines.contains("agy"));
        assert_eq!(
            after.engine_sessions.get("agy").map(String::as_str),
            Some("new-agy-uuid")
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
