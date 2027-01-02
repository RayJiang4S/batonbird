//! Zero-dependency bilingual internationalization (`en` + `zh-CN`).
//!
//! Resolution precedence:
//! - Interactive slash commands & components:
//!   explicit config `locale` (when not `"auto"`) -> `interaction.locale`
//!   -> `interaction.guild_locale` -> `Locale::En`.
//! - Background / proactive messages (`LiveTraceCard`, watchdog, escalation,
//!   queued notices, clone lifecycle):
//!   explicit config `locale` (when not `"auto"`) -> `BATONBIRD_LOCALE`
//!   -> `LC_ALL` -> `LANG` -> `Locale::En`.
//!
//! Adding a new locale later (e.g. `Ja`, `De`, `Ko`) only requires adding an
//! enum variant and filling the exhaustive `match` arms — missing translations
//! are caught at compile time with zero runtime panics.
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Locale {
    #[default]
    En,
    ZhCn,
}

impl Locale {
    /// Parse a BCP-47 / POSIX locale tag (case-insensitive, `_` treated as `-`).
    /// Any `zh*` tag maps to `Locale::ZhCn`; everything else falls back to `Locale::En`.
    pub fn parse_tag(raw: &str) -> Self {
        let normalized = raw.trim().to_ascii_lowercase().replace('_', "-");
        let base = normalized.split('.').next().unwrap_or("");
        if base == "zh" || base.starts_with("zh-") {
            Self::ZhCn
        } else {
            Self::En
        }
    }

    /// Infer background locale from `BATONBIRD_LOCALE`, `LC_ALL`, or `LANG`.
    /// Ignores empty values, `"C"`, `"POSIX"`, and `"auto"`. Defaults to `Locale::En`.
    pub fn from_env() -> Self {
        for key in ["BATONBIRD_LOCALE", "LC_ALL", "LANG"] {
            if let Some(val) = std::env::var(key).ok().and_then(|s| {
                let t = s.trim();
                (!t.is_empty()
                    && !t.eq_ignore_ascii_case("c")
                    && !t.eq_ignore_ascii_case("posix")
                    && !t.eq_ignore_ascii_case("auto"))
                .then(|| t.to_owned())
            }) {
                return Self::parse_tag(&val);
            }
        }
        Self::En
    }

    pub fn code(self) -> &'static str {
        match self {
            Self::En => "en",
            Self::ZhCn => "zh-CN",
        }
    }

    /// Compile-time exhaustive selector between English and Simplified Chinese.
    #[inline]
    pub fn pick<'a>(self, en: &'a str, zh: &'a str) -> &'a str {
        match self {
            Self::En => en,
            Self::ZhCn => zh,
        }
    }

    pub fn format_countdown(self, secs_left: i64) -> String {
        if secs_left <= 0 {
            return self.pick("soon", "即将重置").to_owned();
        }
        let mins = secs_left / 60;
        let hours = mins / 60;
        let days = hours / 24;
        let rem_h = hours % 24;
        let rem_m = mins % 60;
        match self {
            Self::En => {
                if days > 0 {
                    format!("in {days}d {rem_h}h")
                } else if hours > 0 {
                    format!("in {hours}h {rem_m}m")
                } else {
                    format!("in {}m", rem_m.max(1))
                }
            }
            Self::ZhCn => {
                if days > 0 {
                    format!("还剩 {days}天{rem_h}小时")
                } else if hours > 0 {
                    format!("还剩 {hours}小时{rem_m}分")
                } else {
                    format!("还剩 {}分", rem_m.max(1))
                }
            }
        }
    }

    pub fn format_uptime(self, secs: u64) -> String {
        let days = secs / 86_400;
        let hours = (secs % 86_400) / 3600;
        let mins = (secs % 3600) / 60;
        match self {
            Self::En => {
                if days > 0 {
                    format!("{days}d {hours}h")
                } else if hours > 0 {
                    format!("{hours}h {mins}m")
                } else {
                    format!("{}m", mins.max(1))
                }
            }
            Self::ZhCn => {
                if days > 0 {
                    format!("{days}天{hours}小时")
                } else if hours > 0 {
                    format!("{hours}小时{mins}分")
                } else {
                    format!("{}分", mins.max(1))
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LocaleSetting {
    #[default]
    Auto,
    Fixed(Locale),
}

impl LocaleSetting {
    /// Strict config parser for `daemon.json` `"locale"`.
    /// Accepts `"auto"`, `"en"`/`"en-US"`/`"en-GB"`, and `"zh-CN"`/`"zh"`/`"zh-TW"`.
    /// Rejects any unknown tag fail-closed with `"config_locale_invalid"`.
    pub fn parse_config(raw: &str) -> Result<Self, &'static str> {
        let normalized = raw.trim().to_ascii_lowercase().replace('_', "-");
        match normalized.as_str() {
            "auto" => Ok(Self::Auto),
            "en" | "en-us" | "en-gb" => Ok(Self::Fixed(Locale::En)),
            "zh" | "zh-cn" | "zh-tw" => Ok(Self::Fixed(Locale::ZhCn)),
            _ => Err("config_locale_invalid"),
        }
    }

    /// Resolve locale for an interactive Discord command or component:
    /// fixed config > `interaction.locale` > `interaction.guild_locale` > `Locale::En`.
    pub fn resolve_interaction(
        self,
        interaction_locale: Option<&str>,
        guild_locale: Option<&str>,
    ) -> Locale {
        match self {
            Self::Fixed(loc) => loc,
            Self::Auto => interaction_locale
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| guild_locale.map(str::trim).filter(|s| !s.is_empty()))
                .map(Locale::parse_tag)
                .unwrap_or(Locale::En),
        }
    }

    /// Resolve locale for background/proactive output:
    /// fixed config > `BATONBIRD_LOCALE`/`LC_ALL`/`LANG` > `Locale::En`.
    pub fn resolve_background(self) -> Locale {
        match self {
            Self::Fixed(loc) => loc,
            Self::Auto => Locale::from_env(),
        }
    }
}

static PROCESS_LOCALE: AtomicU8 = AtomicU8::new(0);

/// Initialize the process-wide default background locale (called by `serve()`).
pub fn set_process_locale(locale: Locale) {
    let v = match locale {
        Locale::En => 0,
        Locale::ZhCn => 1,
    };
    PROCESS_LOCALE.store(v, Ordering::Release);
}

/// Read the process-wide default background locale (defaults to `Locale::En`).
pub fn process_locale() -> Locale {
    match PROCESS_LOCALE.load(Ordering::Acquire) {
        1 => Locale::ZhCn,
        _ => Locale::En,
    }
}

// ---------------------------------------------------------------------------
// Shared domain UI strings
// ---------------------------------------------------------------------------

pub fn offline_queued_notice(locale: Locale) -> &'static str {
    locale.pick(
        "-# 📥 Desktop session is offline; message queued and will run when back online.",
        "-# 📥 桌面会话暂离线，消息已安全入队，上线后自动处理。",
    )
}

pub fn busy_queued_notice(locale: Locale) -> &'static str {
    locale.pick(
        "-# 📥 Desktop session is busy with another task; message queued and will run automatically.",
        "-# 📥 桌面会话正在处理其他任务，消息已排队，完成后自动接续。",
    )
}

pub fn restart_orphan_notice(locale: Locale) -> &'static str {
    locale.pick(
        "-# 🔄 Daemon restarted; turn paused (ready to resume).",
        "-# 🔄 后台服务已重启，本轮执行暂停（可随时继续）",
    )
}

pub fn restart_auto_resuming_notice(locale: Locale) -> &'static str {
    locale.pick(
        "-# 🔄 Service restarting — will auto-resume once ready…",
        "-# 🔄 后台服务重启中，服务就绪后将自动续跑…",
    )
}

pub fn restart_paused_duplicate_guard_notice(locale: Locale) -> &'static str {
    locale.pick(
        "-# 🔄 Service restarted again; paused to prevent duplicate actions.",
        "-# 🔄 后台服务再次重启，本轮已暂停以防重复执行",
    )
}

pub fn resume_interrupted_button_label(locale: Locale) -> &'static str {
    locale.pick("▶️ Resume", "▶️ 继续执行")
}

pub fn resumed_interrupted_notice(locale: Locale) -> &'static str {
    locale.pick("-# ▶️ Re-queued to resume", "-# ▶️ 已重新入队继续执行")
}

pub fn stop_button_label(locale: Locale) -> &'static str {
    locale.pick("⏹ Stop", "⏹ 停止")
}

pub fn resume_button_label(locale: Locale) -> &'static str {
    locale.pick("▶️ Resume +10", "▶️ 继续 +10轮")
}

pub fn steer_injected_label(locale: Locale) -> &'static str {
    locale.pick("↪️ Steered with follow-up", "↪️ 已融入新指令")
}

pub fn upstream_retry_banner(locale: Locale, attempt: u32, reason: &str) -> String {
    match locale {
        Locale::En => {
            if reason.is_empty() {
                format!("⚠️ Retrying upstream API (attempt {attempt})")
            } else {
                format!("⚠️ Retrying upstream API (attempt {attempt}) · {reason}")
            }
        }
        Locale::ZhCn => {
            if reason.is_empty() {
                format!("⚠️ 云端 API 重试中（第 {attempt} 次）")
            } else {
                format!("⚠️ 云端 API 重试中（第 {attempt} 次）· {reason}")
            }
        }
    }
}

pub fn final_summary_retries(locale: Locale, count: u32) -> String {
    match locale {
        Locale::En => {
            if count == 1 {
                "1 retry".to_owned()
            } else {
                format!("{count} retries")
            }
        }
        Locale::ZhCn => format!("重试 {count} 次"),
    }
}

pub fn close_button_label(locale: Locale) -> &'static str {
    locale.pick("⏹ Close", "⏹ 结案")
}

pub fn diagram_attached_caption(locale: Locale, idx: usize) -> String {
    match locale {
        Locale::En => format!("-# 🖼️ Diagram {idx} (tap to zoom)"),
        Locale::ZhCn => format!("-# 🖼️ 架构图 {idx}（点击全屏缩放）"),
    }
}

pub fn clone_native_lock_handback(locale: Locale, name: &str, clone_id: &str) -> String {
    match locale {
        Locale::En => {
            format!("Clone \"{name}\" (`{clone_id}`) was archived via native Discord thread lock.")
        }
        Locale::ZhCn => {
            format!("分身「{name}」（`{clone_id}`）已通过 Discord 原生锁定归档。")
        }
    }
}

pub fn clone_native_unlock_notice(locale: Locale, name: &str, clone_id: &str) -> String {
    match locale {
        Locale::En => format!(
            "-# 🔄 Clone \"{name}\" (`{clone_id}`) was automatically revived via native Discord unlock. Previous session context is intact — you can continue chatting."
        ),
        Locale::ZhCn => format!(
            "-# 🔄 已通过 Discord 原生解锁自动复活分身「{name}」（`{clone_id}`），原会话上下文已恢复，可直接继续对话。"
        ),
    }
}

pub(crate) fn clone_live_rename_warning_subtext(
    locale: Locale,
    warnings: &[crate::daemon::ingress::lint::NamingWarning],
) -> String {
    let mut reasons: Vec<&str> = Vec::new();
    for w in warnings {
        let label = match (locale, w.code.as_str()) {
            (Locale::ZhCn, "too_short_for_ocr") => "有效字数过短（<4 字）",
            (Locale::En, "too_short_for_ocr") => "too short (<4 normalized chars)",
            (Locale::ZhCn, "leading_emoji_or_symbol") => "开头含 Emoji 或符号",
            (Locale::En, "leading_emoji_or_symbol") => "starts with an emoji or symbol",
            (Locale::ZhCn, "duplicate_active_clone_name") => "与活跃分身重名",
            (Locale::En, "duplicate_active_clone_name") => "duplicates an active clone",
            (Locale::ZhCn, "truncated_prefix_collision") => "前 11 字前缀与同频道分身冲突",
            (Locale::En, "truncated_prefix_collision") => {
                "truncated prefix collides with another clone in this channel"
            }
            (Locale::ZhCn, "solo_or_alias_collision") => "与本尊频道或别名冲突",
            (Locale::En, "solo_or_alias_collision") => "collides with a solo route or alias",
            (_, other) => other,
        };
        if !reasons.contains(&label) {
            reasons.push(label);
        }
    }
    match locale {
        Locale::ZhCn => format!(
            "-# ⚠️ 分身新名称已同步，但可能影响语音 OCR 识别（{}）；建议纯文字开头、≥4 字、差异词前置且不重名。",
            reasons.join("、")
        ),
        Locale::En => format!(
            "-# ⚠️ Clone title synced, but may degrade voice OCR routing ({}); prefer plain-text start, >=4 chars, distinctive prefix first, and no duplicates.",
            reasons.join("; ")
        ),
    }
}

/// Parse a quota circuit-breaker error code (`http_429_quota` or `http_429_quota:<secs>`)
/// and return the estimated reset delay in seconds (`0` when no reset hint was supplied).
pub fn parse_stt_quota_reset_secs(reason: &str) -> Option<u64> {
    let trimmed = reason.trim();
    if trimmed == "http_429_quota" {
        return Some(0);
    }
    trimmed
        .strip_prefix("http_429_quota:")
        .and_then(|s| s.parse::<u64>().ok())
}

fn format_quota_reset_hint(secs: u64, locale: Locale) -> Option<String> {
    if secs == 0 {
        return None;
    }
    if secs >= 3600 {
        let hours = ((secs + 1800) / 3600).max(1);
        return Some(match locale {
            Locale::ZhCn => format!("约 {hours} 小时后重置"),
            Locale::En => format!("resets in ~{hours}h"),
        });
    }
    let mins = secs.div_ceil(60).max(1);
    Some(match locale {
        Locale::ZhCn => format!("约 {mins} 分钟后重置"),
        Locale::En => format!("resets in ~{mins}m"),
    })
}

/// Map internal STT error codes to concise, human-readable bilingual labels while preserving
/// compact diagnostic error codes so operators can still spot the root cause quickly.
pub fn human_stt_error_label(reason: &str, locale: Locale) -> String {
    let trimmed = reason.trim();
    if let Some(secs) = parse_stt_quota_reset_secs(trimmed) {
        return match (locale, format_quota_reset_hint(secs, locale)) {
            (Locale::ZhCn, Some(hint)) => format!("语音转写今日额度已用完（{hint}）"),
            (Locale::En, Some(hint)) => format!("Daily STT quota reached ({hint})"),
            (Locale::ZhCn, None) => "语音转写今日额度已用完".to_owned(),
            (Locale::En, None) => "Daily STT quota reached".to_owned(),
        };
    }
    match (locale, trimmed) {
        (Locale::ZhCn, "http_429") => "语音接口限流繁忙（429）".to_owned(),
        (Locale::En, "http_429") => "STT rate-limited (429)".to_owned(),
        (Locale::ZhCn, "network_error" | "read_failed" | "http_408") => "网络波动或超时".to_owned(),
        (Locale::En, "network_error" | "read_failed" | "http_408") => "network timeout".to_owned(),
        (Locale::ZhCn, "empty_transcript") => "未识别到清晰人声".to_owned(),
        (Locale::En, "empty_transcript") => "no speech detected".to_owned(),
        (Locale::ZhCn, "concurrency_timeout") => "语音转写排队超时".to_owned(),
        (Locale::En, "concurrency_timeout") => "STT queue timeout".to_owned(),
        (Locale::ZhCn, "api_key_missing" | "secret_missing") => "语音密钥未配置".to_owned(),
        (Locale::En, "api_key_missing" | "secret_missing") => "STT API key missing".to_owned(),
        (Locale::ZhCn, "no_providers") => "未配置语音转写服务".to_owned(),
        (Locale::En, "no_providers") => "no STT provider configured".to_owned(),
        _ if trimmed
            .strip_prefix("http_")
            .and_then(|s| s.parse::<u16>().ok())
            .is_some_and(|c| (500..=599).contains(&c)) =>
        {
            match locale {
                Locale::ZhCn => "语音服务暂时异常（5xx）".to_owned(),
                Locale::En => "STT service error (5xx)".to_owned(),
            }
        }
        _ => match locale {
            Locale::ZhCn => format!("语音服务异常（{trimmed}）"),
            Locale::En => format!("STT error ({trimmed})"),
        },
    }
}

pub fn stt_fail_open_echo_subtext(reason: &str, locale: Locale) -> String {
    let label = human_stt_error_label(reason, locale);
    match locale {
        Locale::ZhCn => format!("-# ⚠️ {label}，已直传原声给助手处理"),
        Locale::En => format!("-# ⚠️ {label}; raw audio forwarded to assistant"),
    }
}

pub fn stt_fail_closed_owner_alert(reason: &str, locale: Locale) -> String {
    let label = human_stt_error_label(reason, locale);
    match locale {
        Locale::ZhCn => format!("⚠️ {label}，未派发任务。"),
        Locale::En => format!("⚠️ {label}; turn skipped."),
    }
}

pub fn stt_retrying_ephemeral_status(reason: &str, locale: Locale) -> String {
    match (locale, reason.trim() == "http_429") {
        (Locale::ZhCn, true) => "⏳ 语音接口限流繁忙（429），正在重试…".to_owned(),
        (Locale::En, true) => "⏳ STT rate-limited (429), retrying…".to_owned(),
        (Locale::ZhCn, false) => "⏳ 语音转写繁忙，正在重试…".to_owned(),
        (Locale::En, false) => "⏳ Voice transcription busy, retrying…".to_owned(),
    }
}

pub fn stt_retrying_placeholder_subtext(reason: &str, locale: Locale) -> String {
    format!("-# {}", stt_retrying_ephemeral_status(reason, locale))
}

pub(crate) fn channel_live_rename_warning_subtext(
    locale: Locale,
    warnings: &[crate::daemon::ingress::lint::NamingWarning],
) -> String {
    let mut reasons: Vec<&str> = Vec::new();
    for w in warnings {
        let label = match (locale, w.code.as_str()) {
            (Locale::ZhCn, "solo_channel_too_short") => "归一化有效字符不足 2 字",
            (Locale::En, "solo_channel_too_short") => "fewer than 2 normalized characters",
            (Locale::ZhCn, "solo_channel_collision") => "与另一活跃频道或别名重名冲突",
            (Locale::En, "solo_channel_collision") => {
                "collides with another active solo channel or alias"
            }
            (_, other) => other,
        };
        if !reasons.contains(&label) {
            reasons.push(label);
        }
    }
    match locale {
        Locale::ZhCn => format!(
            "-# ⚠️ 频道新名称已同步，但存在严重路由冲突（{}）；建议保留 ≥2 字可区分名称（可保留 `#emoji·名字` 风格）。",
            reasons.join("、")
        ),
        Locale::En => format!(
            "-# ⚠️ Channel title synced, but has a severe routing conflict ({}); use a distinctive >=2-char name (single leading `#emoji·name` is fine).",
            reasons.join("; ")
        ),
    }
}

pub fn watchdog_desktop_recovered(locale: Locale, label: &str, bot: &str) -> String {
    match locale {
        Locale::En => {
            format!("✅ **Desktop listener recovered**: {label} (`{bot}`) is back online.")
        }
        Locale::ZhCn => format!("✅ **桌面监听已恢复**：{label}（`{bot}`）已重新上线。"),
    }
}

pub fn watchdog_desktop_offline(locale: Locale, label: &str, bot: &str, mins: i64) -> String {
    match locale {
        Locale::En => format!(
            "⚠️ **Desktop listener offline**: {label} (`{bot}`) has been offline for ~{mins}m. Check the desktop session and re-attach `batonbird wait {bot} --replace`."
        ),
        Locale::ZhCn => format!(
            "⚠️ **桌面监听掉线告警**：{label}（`{bot}`）已离线约 {mins} 分钟，请检查对应桌面窗口并重新挂载 `batonbird wait {bot} --replace`。"
        ),
    }
}

pub fn watchdog_desktop_offline_for_delivery(
    locale: Locale,
    label: &str,
    bot: &str,
    mins: i64,
    is_push: bool,
) -> String {
    if is_push {
        match locale {
            Locale::En => format!(
                "⚠️ **Desktop Sidecar listener offline**: {label} (`{bot}`) has been offline for ~{mins}m. Check that the Antigravity client is running and run `batonbird sidecar status` (re-run `batonbird sidecar install --enable` if `BATONBIRD_HOME` changed)."
            ),
            Locale::ZhCn => format!(
                "⚠️ **桌面 Sidecar 监听掉线告警**：{label}（`{bot}`）已离线约 {mins} 分钟，请检查 Antigravity 客户端是否在线并运行 `batonbird sidecar status`（如修改过 `BATONBIRD_HOME` 请重跑 `batonbird sidecar install --enable`）。"
            ),
        }
    } else {
        watchdog_desktop_offline(locale, label, bot, mins)
    }
}

pub fn watchdog_headless_failures(locale: Locale, lane_key: &str, streak: u64) -> String {
    match locale {
        Locale::En => format!(
            "🚨 **Headless lane failing**: `{lane_key}` failed {streak} times in a row. Check engine logs or run `/status`."
        ),
        Locale::ZhCn => format!(
            "🚨 **无头车道连续失败**：`{lane_key}` 已连续失败 {streak} 次，请排查对应引擎日志或运行 `/status`。"
        ),
    }
}

pub fn watchdog_quota_redline(locale: Locale, pool_name: &str, pct: u8) -> String {
    match locale {
        Locale::En => format!(
            "⚠️ **Quota low**: **{pool_name}** is down to **{pct}%**. Check `/quota` or switch to a healthier pool with `/model`."
        ),
        Locale::ZhCn => format!(
            "⚠️ **额度红线提醒**：**{pool_name}** 余量已降至 **{pct}%**，建议打开 `/quota` 或用 `/model` 切至健康池分流。"
        ),
    }
}

pub fn watchdog_quota_recovered(locale: Locale, pool_name: &str, pct: u8) -> String {
    match locale {
        Locale::En => format!("✅ **Quota reset**: **{pool_name}** is back at **{pct}%**."),
        Locale::ZhCn => format!("✅ **额度已重置满血**：**{pool_name}** 当前余量 **{pct}%**。"),
    }
}

pub fn watchdog_remote_node_down(locale: Locale, node_id: &str, detail: &str, mins: i64) -> String {
    match locale {
        Locale::En => format!(
            "🚨 **Remote node alert**: `{node_id}` has been unreachable/degraded for ~{mins}m ({detail}). Run `batonbird federation status` to inspect."
        ),
        Locale::ZhCn => format!(
            "🚨 **远端节点异常**：`{node_id}` 已失联或降级约 {mins} 分钟（{detail}），请运行 `batonbird federation status` 排查。"
        ),
    }
}

pub fn watchdog_remote_node_recovered(locale: Locale, node_id: &str) -> String {
    match locale {
        Locale::En => {
            format!("✅ **Remote node recovered**: `{node_id}` is reachable and healthy.")
        }
        Locale::ZhCn => format!("✅ **远端节点已恢复**：`{node_id}` 已重新连通并健康运行。"),
    }
}

pub fn watchdog_remote_desktop_offline(
    locale: Locale,
    node_id: &str,
    actors: &str,
    mins: i64,
) -> String {
    match locale {
        Locale::En => format!(
            "⚠️ **Remote desktop listener offline**: `{node_id}` waiter(s) `{actors}` offline for ~{mins}m."
        ),
        Locale::ZhCn => format!(
            "⚠️ **远端桌面监听掉线**：`{node_id}` 的 `{actors}` 已离线约 {mins} 分钟，请检查对应桌面监听挂载。"
        ),
    }
}

pub fn watchdog_remote_desktop_offline_detailed(
    locale: Locale,
    node_id: &str,
    details: &str,
    mins: i64,
) -> String {
    match locale {
        Locale::En => format!(
            "⚠️ **Remote desktop listener offline**: `{node_id}` offline for ~{mins}m — {details}."
        ),
        Locale::ZhCn => {
            format!("⚠️ **远端桌面监听掉线**：`{node_id}` 已离线约 {mins} 分钟 — {details}。")
        }
    }
}

pub fn watchdog_remote_desktop_recovered(locale: Locale, node_id: &str) -> String {
    match locale {
        Locale::En => format!(
            "✅ **Remote desktop listener recovered**: all waiters on `{node_id}` are back online."
        ),
        Locale::ZhCn => format!("✅ **远端桌面监听已恢复**：`{node_id}` 全部桌面监听已恢复在线。"),
    }
}

pub fn watchdog_remote_lanes_degraded(
    locale: Locale,
    node_id: &str,
    lanes: &str,
    mins: i64,
) -> String {
    match locale {
        Locale::En => format!(
            "🚨 **Remote lanes degraded**: `{node_id}` lane(s) `{lanes}` failing repeatedly for ~{mins}m."
        ),
        Locale::ZhCn => format!(
            "🚨 **远端车道连续失败**：`{node_id}` 的 `{lanes}` 已持续异常约 {mins} 分钟，请排查。"
        ),
    }
}

pub fn watchdog_remote_lanes_recovered(locale: Locale, node_id: &str) -> String {
    match locale {
        Locale::En => {
            format!("✅ **Remote lanes recovered**: `{node_id}` lanes are healthy again.")
        }
        Locale::ZhCn => format!("✅ **远端车道已恢复**：`{node_id}` 全部车道已恢复正常。"),
    }
}

/// Leading semantic emoji icon for known cross-engine tools; returns `None`
/// for empty or unknown future tool names.
pub fn semantic_tool_icon(raw_tool: &str) -> Option<&'static str> {
    let trimmed = raw_tool.trim();
    if trimmed.is_empty() {
        return None;
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "read" | "read_file" | "view_file" | "glob" | "grep" | "find_by_name" | "grep_search"
        | "list_dir" => Some("📖"),
        "edit"
        | "edit_file"
        | "write_file"
        | "write"
        | "file_change"
        | "replace_file_content"
        | "multi_replace_file_content" => Some("✏️"),
        "execute" | "run_command" | "command_execution" | "bash" | "shell" | "other" => Some("⚙️"),
        "search" => Some("🔎"),
        "fetch" | "search_web" | "websearch" | "webfetch" | "web_search" | "web_fetch"
        | "x_keyword_search" | "x_semantic_search" => Some("🌐"),
        "think" | "thinking" | "reasoning" | "update_focus" | "update_steps" | "todo_list"
        | "todowrite" => Some("🧠"),
        "invoke_subagent" | "send_message" | "spawn_subagent" | "peer_send" => Some("🤝"),
        "steer" => Some("↪️"),
        _ => None,
    }
}

/// Fail-safe cross-engine semantic tool label (AGY, Codex, Grok Build).
/// Never panics or rejects unknown future tool names; falls back to `🔧 <raw>`.
pub fn semantic_tool_label(raw_tool: &str, locale: Locale) -> String {
    let trimmed = raw_tool.trim();
    if trimmed.is_empty() {
        return locale.pick("🔧 Working", "🔧 处理中").to_owned();
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "read" => locale.pick("📖 Reading", "📖 阅读文件").to_owned(),
        "read_file" | "view_file" | "glob" | "grep" | "find_by_name" | "grep_search"
        | "list_dir" => locale.pick("📖 Reading files", "📖 阅读文件").to_owned(),
        "edit" => locale.pick("✏️ Editing", "✏️ 编辑文件").to_owned(),
        "edit_file"
        | "write_file"
        | "write"
        | "file_change"
        | "replace_file_content"
        | "multi_replace_file_content" => locale.pick("✏️ Editing code", "✏️ 编辑代码").to_owned(),
        "execute" | "run_command" | "command_execution" | "bash" | "shell" => {
            locale.pick("⚙️ Running command", "⚙️ 执行命令").to_owned()
        }
        "search" => locale.pick("🔎 Searching", "🔎 检索信息").to_owned(),
        "fetch" => locale.pick("🌐 Fetching", "🌐 抓取网页").to_owned(),
        "search_web" | "websearch" | "webfetch" | "web_search" | "web_fetch"
        | "x_keyword_search" | "x_semantic_search" => {
            locale.pick("🌐 Searching web", "🌐 检索信息").to_owned()
        }
        "think" => locale.pick("🧠 Thinking", "🧠 思考规划").to_owned(),
        "thinking" | "reasoning" | "update_focus" | "update_steps" | "todo_list" | "todowrite" => {
            locale.pick("🧠 Planning", "🧠 思考规划").to_owned()
        }
        "other" => locale.pick("⚙️ Working", "⚙️ 处理任务").to_owned(),
        "invoke_subagent" | "send_message" | "spawn_subagent" | "peer_send" => {
            locale.pick("🤝 Collaborating", "🤝 协同处理").to_owned()
        }
        "steer" => steer_injected_label(locale).to_owned(),
        _ => format!("🔧 {trimmed}"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PassiveTriggerKind {
    PeerBus,
    LocalNotify,
    SubagentCallback,
    BackgroundTaskCallback,
    ScheduledTrigger,
    GenericSystem,
}

pub fn trace_initial_phase(locale: Locale, has_header: bool, adopted: bool) -> &'static str {
    if adopted {
        locale.pick(
            "▸ Resumed progress tracking, awaiting next step…",
            "▸ 已恢复进度追踪，等待下一步…",
        )
    } else if has_header {
        locale.pick(
            "▸ Reviewing dispatch and planning steps…",
            "▸ 正在解析任务并规划步骤…",
        )
    } else {
        locale.pick(
            "▸ Understanding request and planning…",
            "▸ 正在理解请求并规划步骤…",
        )
    }
}

pub fn passive_trigger_header(locale: Locale, kind: PassiveTriggerKind) -> &'static str {
    match kind {
        PassiveTriggerKind::PeerBus => locale.pick("-# 📨 Peer bus task", "-# 📨 总线协作任务"),
        PassiveTriggerKind::LocalNotify => {
            locale.pick("-# 🔔 Background notification", "-# 🔔 后台通知触发")
        }
        PassiveTriggerKind::SubagentCallback => {
            locale.pick("-# 🔁 Subagent callback", "-# 🔁 子代理回传处理")
        }
        PassiveTriggerKind::BackgroundTaskCallback => {
            locale.pick("-# ⚙️ Background task callback", "-# ⚙️ 后台任务回调")
        }
        PassiveTriggerKind::ScheduledTrigger => {
            locale.pick("-# ⏱️ Scheduled task", "-# ⏱️ 定时任务触发")
        }
        PassiveTriggerKind::GenericSystem => locale.pick("-# ⚙️ Background task", "-# ⚙️ 后台任务"),
    }
}

pub fn passive_peer_bus_header(locale: Locale, sender: &str, intent: Option<&str>) -> String {
    let Some(clean) = sanitize_header_sender_capped(sender, 32) else {
        return passive_trigger_header(locale, PassiveTriggerKind::PeerBus).to_owned();
    };
    let intent_key = intent.map(|s| s.trim().to_ascii_lowercase());
    match locale {
        Locale::ZhCn => {
            let action = match intent_key.as_deref() {
                Some("dispatch") => "派单",
                Some("followup") => "跟进",
                Some("handback") => "回执",
                Some("escalate") => "升级",
                Some("notify") => "通知",
                _ => "协作",
            };
            format!("-# 📨 来自 {clean} {action}")
        }
        Locale::En => {
            let action = match intent_key.as_deref() {
                Some("dispatch") => "dispatch",
                Some("followup") => "follow-up",
                Some("handback") => "handback",
                Some("escalate") => "escalation",
                Some("notify") => "notice",
                _ => "collab",
            };
            format!("-# 📨 From {clean} · {action}")
        }
    }
}

pub fn passive_local_notify_header(locale: Locale, sender: &str) -> String {
    let Some(clean) = sanitize_header_sender_capped(sender, 32) else {
        return passive_trigger_header(locale, PassiveTriggerKind::LocalNotify).to_owned();
    };
    match locale {
        Locale::ZhCn => format!("-# 🔔 来自 {clean} 通知"),
        Locale::En => format!("-# 🔔 Notice from {clean}"),
    }
}

pub fn desktop_auto_reply_cancelled_notice(locale: Locale) -> &'static str {
    locale.pick(
        "⚠️ Desktop turn was cancelled or interrupted before replying.",
        "⚠️ 桌面会话在回复前已被取消或中断。",
    )
}

pub fn desktop_auto_reply_error_notice(locale: Locale, reason: &str) -> String {
    let clean: String = reason
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(120)
        .collect();
    if clean.is_empty() {
        return locale
            .pick(
                "⚠️ Desktop turn ended with an error before replying.",
                "⚠️ 桌面会话在回复前因异常终止。",
            )
            .to_owned();
    }
    match locale {
        Locale::En => format!("⚠️ Desktop turn ended with an error before replying: {clean}"),
        Locale::ZhCn => format!("⚠️ 桌面会话在回复前因异常终止：{clean}"),
    }
}

pub fn is_generic_passive_trigger_header(header: &str) -> bool {
    let trimmed = header.trim();
    const ALL_KINDS: [PassiveTriggerKind; 6] = [
        PassiveTriggerKind::PeerBus,
        PassiveTriggerKind::LocalNotify,
        PassiveTriggerKind::SubagentCallback,
        PassiveTriggerKind::BackgroundTaskCallback,
        PassiveTriggerKind::ScheduledTrigger,
        PassiveTriggerKind::GenericSystem,
    ];
    for loc in [Locale::En, Locale::ZhCn] {
        for kind in ALL_KINDS {
            if passive_trigger_header(loc, kind) == trimmed {
                return true;
            }
        }
    }
    false
}

pub fn adopted_finished_notice(locale: Locale) -> &'static str {
    locale.pick(
        "-# ✅ Completed (finished during restart)",
        "-# ✅ 已完成（重启期间已收尾）",
    )
}

pub fn mirror_desktop_prompt_header(locale: Locale) -> &'static str {
    locale.pick("-# 💻 Desktop prompt", "-# 💻 桌面端提问")
}

pub fn mirror_desktop_reply_header(locale: Locale) -> &'static str {
    locale.pick("-# 💻 Desktop reply", "-# 💻 桌面端回复")
}

fn sanitize_header_sender_capped(raw: &str, max_chars: usize) -> Option<String> {
    let clean: String = raw
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if clean.is_empty() {
        return None;
    }
    let truncated: String = clean.chars().take(max_chars).collect();
    Some(truncated)
}

fn sanitize_header_sender(raw: &str) -> Option<String> {
    sanitize_header_sender_capped(raw, 40)
}

pub fn mirror_collab_wakeup_header(
    locale: Locale,
    sender: Option<&str>,
    is_handback: bool,
) -> String {
    mirror_collab_wakeup_header_with_subject(locale, sender, is_handback, None)
}

pub fn mirror_collab_wakeup_header_with_subject(
    locale: Locale,
    sender: Option<&str>,
    is_handback: bool,
    subject: Option<&str>,
) -> String {
    let clean = sender.and_then(sanitize_header_sender);
    let mut hdr = match (locale, is_handback, clean) {
        (Locale::En, true, Some(s)) => format!("-# 🔄 Collab handback · from {s}"),
        (Locale::En, false, Some(s)) => format!("-# 🔄 Collab wakeup · from {s}"),
        (Locale::En, true, None) => "-# 🔄 Collab handback".to_owned(),
        (Locale::En, false, None) => "-# 🔄 Collab wakeup".to_owned(),
        (Locale::ZhCn, true, Some(s)) => format!("-# 🔄 协作回传 · 来自 {s}"),
        (Locale::ZhCn, false, Some(s)) => format!("-# 🔄 协作唤醒 · 来自 {s}"),
        (Locale::ZhCn, true, None) => "-# 🔄 协作回传".to_owned(),
        (Locale::ZhCn, false, None) => "-# 🔄 协作唤醒".to_owned(),
    };
    if let Some(subj) = subject.and_then(sanitize_header_subject) {
        hdr.push_str(&format!(" · {subj}"));
    }
    hdr
}

fn sanitize_header_subject(raw: &str) -> Option<String> {
    let clean: String = raw
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if clean.is_empty() {
        return None;
    }
    let truncated: String = clean.chars().take(72).collect();
    Some(truncated)
}

pub fn mirror_local_notify_header(
    locale: Locale,
    sender: Option<&str>,
    subject: Option<&str>,
) -> String {
    let clean_sender = sender.and_then(sanitize_header_sender);
    let mut hdr = match (locale, clean_sender) {
        (Locale::En, Some(s)) => format!("-# 🔔 Background notice · from {s}"),
        (Locale::En, None) => "-# 🔔 Background notice".to_owned(),
        (Locale::ZhCn, Some(s)) => format!("-# 🔔 后台通知 · 来自 {s}"),
        (Locale::ZhCn, None) => "-# 🔔 后台通知".to_owned(),
    };
    if let Some(subj) = subject.and_then(sanitize_header_subject) {
        hdr.push_str(&format!(" · {subj}"));
    }
    hdr
}

pub fn mirror_bg_task_header(locale: Locale) -> &'static str {
    locale.pick("-# ⚙️ Background task finished", "-# ⚙️ 后台任务完成")
}

pub fn mirror_bg_task_header_with_label(locale: Locale, label: Option<&str>) -> String {
    let clean = label.and_then(sanitize_header_subject);
    match (locale, clean) {
        (Locale::En, Some(l)) => format!("-# ⚙️ Background task finished · {l}"),
        (Locale::ZhCn, Some(l)) => format!("-# ⚙️ 后台任务完成 · {l}"),
        _ => mirror_bg_task_header(locale).to_owned(),
    }
}

pub fn mirror_subagent_wakeup_header(locale: Locale, role: Option<&str>) -> String {
    let clean = role.and_then(sanitize_header_sender);
    match (locale, clean) {
        (Locale::En, Some(r)) => format!("-# 🤖 Subagent reply · {r}"),
        (Locale::En, None) => "-# 🤖 Subagent reply".to_owned(),
        (Locale::ZhCn, Some(r)) => format!("-# 🤖 子代理回传 · {r}"),
        (Locale::ZhCn, None) => "-# 🤖 子代理回传".to_owned(),
    }
}

pub fn mirror_scheduled_wakeup_header(locale: Locale) -> &'static str {
    locale.pick("-# ⏰ Scheduled wakeup", "-# ⏰ 定时唤醒")
}

pub fn mirror_scheduled_wakeup_header_with_subject(
    locale: Locale,
    subject: Option<&str>,
) -> String {
    let clean = subject.and_then(sanitize_header_subject);
    match (locale, clean) {
        (Locale::En, Some(s)) => format!("-# ⏰ Scheduled check · {s}"),
        (Locale::ZhCn, Some(s)) => format!("-# ⏰ 定时巡检 · {s}"),
        _ => mirror_scheduled_wakeup_header(locale).to_owned(),
    }
}

pub fn mirror_system_wakeup_header(locale: Locale) -> &'static str {
    locale.pick("-# 🔄 System wakeup", "-# 🔄 系统唤醒")
}

pub fn waiting_subagent_single(locale: Locale, label: Option<&str>) -> String {
    let clean = label.map(str::trim).filter(|s| !s.is_empty());
    match (locale, clean) {
        (Locale::En, Some(lbl)) => format!("⏳ Waiting for subagent ({lbl})…"),
        (Locale::En, None) => "⏳ Waiting for subagent…".to_owned(),
        (Locale::ZhCn, Some(lbl)) => format!("⏳ 等待子代理（{lbl}）返回…"),
        (Locale::ZhCn, None) => "⏳ 等待子代理返回…".to_owned(),
    }
}

pub fn waiting_subagent_multi(locale: Locale, count: usize) -> String {
    match locale {
        Locale::En => format!("⏳ Waiting for {count} subagents…"),
        Locale::ZhCn => format!("⏳ 等待 {count} 个子代理返回…"),
    }
}

pub fn waiting_background_task(locale: Locale) -> &'static str {
    locale.pick("⏳ Waiting for background task…", "⏳ 等待后台任务返回…")
}

pub fn waiting_background_task_detail(locale: Locale, label: Option<&str>) -> String {
    let clean: Option<String> = label.and_then(|raw| {
        let s: String = raw
            .chars()
            .filter(|c| !c.is_control())
            .collect::<String>()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        (!s.is_empty()).then(|| s.chars().take(48).collect())
    });
    match (locale, clean) {
        (Locale::En, Some(lbl)) => format!("⏳ Waiting for background task ({lbl})…"),
        (Locale::ZhCn, Some(lbl)) => format!("⏳ 等待后台任务（{lbl}）返回…"),
        _ => waiting_background_task(locale).to_owned(),
    }
}

pub fn stale_wait_quiet_notice(locale: Locale) -> &'static str {
    locale.pick(
        "-# ⏳ Background wait quiet for 10m — card collapsed (completion still notifies)",
        "-# ⏳ 后台等待静默超 10m，进度卡已收起（完成后仍会通知）",
    )
}

pub fn stale_active_stalled_notice(locale: Locale) -> &'static str {
    locale.pick(
        "-# ⚠️ No new activity for 15m — card collapsed",
        "-# ⚠️ 任务超 15m 无新进展，进度卡已收起",
    )
}

pub fn stale_desktop_model_running_hint(locale: Locale) -> &'static str {
    locale.pick(
        "Desktop model still generating (RUN_STATE_RUNNING)",
        "桌面模型仍在生成（RUN_STATE_RUNNING），暂无新步骤",
    )
}

pub fn stale_timeout_collapsed_notice(locale: Locale) -> &'static str {
    stale_wait_quiet_notice(locale)
}

pub fn transient_scope_error_notice(locale: Locale) -> &'static str {
    locale.pick(
        "⚠️ Temporary Discord network hiccup while verifying this channel — your last message wasn't executed; please resend.",
        "⚠️ 与 Discord 瞬时通信波动，本条消息未执行，请重发。",
    )
}

pub fn overflow_attached_notice(locale: Locale, char_count: usize) -> String {
    match locale {
        Locale::En => format!(
            "📎 **Full output attached ({char_count} chars — open the attachment above for the complete text).**"
        ),
        Locale::ZhCn => format!(
            "📎 **完整内容过长（共 {char_count} 字），已打包在上方附件中，点击展开阅读全文。**"
        ),
    }
}

pub fn overflow_toc_line(locale: Locale, headings: &[String]) -> String {
    let joined = headings.join(" · ");
    match locale {
        Locale::En => format!("📑 **{} sections in full doc**: {joined}", headings.len()),
        Locale::ZhCn => format!("📑 **全文共 {} 节**：{joined}", headings.len()),
    }
}

pub fn sources_bar_prefix(locale: Locale, count: usize) -> String {
    match locale {
        Locale::En => format!("-# 🔗 Sources ({count}): "),
        Locale::ZhCn => format!("-# 🔗 参考来源 ({count}): "),
    }
}

pub fn pagination_labels(
    locale: Locale,
    page: usize,
    total: usize,
) -> (&'static str, String, &'static str) {
    match locale {
        Locale::En => ("◀ Prev", format!("Page {page}/{total}"), "Next ▶"),
        Locale::ZhCn => ("◀ 上一页", format!("第 {page}/{total} 页"), "下一页 ▶"),
    }
}

pub fn pagination_expired_notice(locale: Locale) -> &'static str {
    locale.pick(
        "⏳ This pagination session expired. Please run the command again.",
        "⏳ 翻页会话已过期，请重新执行命令。",
    )
}

pub fn archive_clone_button_label(locale: Locale) -> &'static str {
    locale.pick("📦 Archive Clone", "📦 软归档回收")
}

pub fn archived_clone_button_label(locale: Locale) -> &'static str {
    locale.pick("📦 Archived", "📦 已软归档")
}

pub fn spawn_clone_button_label(locale: Locale) -> &'static str {
    locale.pick("🧬 Spawn Clone", "🧬 新建分身")
}

pub fn approve_button_label(locale: Locale) -> &'static str {
    locale.pick("✅ Approve", "✅ 批准")
}

pub fn reject_button_label(locale: Locale) -> &'static str {
    locale.pick("❌ Reject", "❌ 拒绝")
}

pub fn ask_select_placeholder(locale: Locale) -> &'static str {
    locale.pick("Choose an option…", "请选择一个方案…")
}

pub fn ask_expired_notice(locale: Locale) -> &'static str {
    locale.pick("⏳ This prompt has expired.", "⏳ 此交互请求已过期失效。")
}

pub fn ask_already_resolved_notice(locale: Locale, choice: &str) -> String {
    match locale {
        Locale::En => format!("ℹ️ Already answered: {choice}"),
        Locale::ZhCn => format!("ℹ️ 此请求已处理：{choice}"),
    }
}

pub fn owner_only_notice(locale: Locale) -> &'static str {
    locale.pick("Owner only.", "仅限主人操作。")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semantic_tool_label_maps_all_three_engines_and_falls_back_safely() {
        for (raw, en, zh) in [
            ("read_file", "📖 Reading files", "📖 阅读文件"),
            ("view_file", "📖 Reading files", "📖 阅读文件"),
            ("Read", "📖 Reading", "📖 阅读文件"),
            ("read", "📖 Reading", "📖 阅读文件"),
            ("edit", "✏️ Editing", "✏️ 编辑文件"),
            ("execute", "⚙️ Running command", "⚙️ 执行命令"),
            ("search", "🔎 Searching", "🔎 检索信息"),
            ("fetch", "🌐 Fetching", "🌐 抓取网页"),
            ("think", "🧠 Thinking", "🧠 思考规划"),
            ("other", "⚙️ Working", "⚙️ 处理任务"),
            ("Glob", "📖 Reading files", "📖 阅读文件"),
            ("grep_search", "📖 Reading files", "📖 阅读文件"),
            ("list_dir", "📖 Reading files", "📖 阅读文件"),
            ("edit_file", "✏️ Editing code", "✏️ 编辑代码"),
            ("Write", "✏️ Editing code", "✏️ 编辑代码"),
            ("file_change", "✏️ Editing code", "✏️ 编辑代码"),
            (
                "multi_replace_file_content",
                "✏️ Editing code",
                "✏️ 编辑代码",
            ),
            ("run_command", "⚙️ Running command", "⚙️ 执行命令"),
            ("command_execution", "⚙️ Running command", "⚙️ 执行命令"),
            ("Bash", "⚙️ Running command", "⚙️ 执行命令"),
            ("shell", "⚙️ Running command", "⚙️ 执行命令"),
            ("search_web", "🌐 Searching web", "🌐 检索信息"),
            ("WebFetch", "🌐 Searching web", "🌐 检索信息"),
            ("x_semantic_search", "🌐 Searching web", "🌐 检索信息"),
            ("thinking", "🧠 Planning", "🧠 思考规划"),
            ("reasoning", "🧠 Planning", "🧠 思考规划"),
            ("TodoWrite", "🧠 Planning", "🧠 思考规划"),
            ("update_steps", "🧠 Planning", "🧠 思考规划"),
            ("invoke_subagent", "🤝 Collaborating", "🤝 协同处理"),
            ("peer_send", "🤝 Collaborating", "🤝 协同处理"),
            (
                "quantum_future_tool",
                "🔧 quantum_future_tool",
                "🔧 quantum_future_tool",
            ),
            ("  ", "🔧 Working", "🔧 处理中"),
        ] {
            assert_eq!(semantic_tool_label(raw, Locale::En), en, "en for {raw}");
            assert_eq!(semantic_tool_label(raw, Locale::ZhCn), zh, "zh for {raw}");
            if matches!(raw.trim(), "" | "quantum_future_tool") {
                assert_eq!(semantic_tool_icon(raw), None, "icon for {raw}");
            } else {
                assert_eq!(
                    semantic_tool_icon(raw),
                    en.split_whitespace().next(),
                    "icon for {raw}"
                );
            }
        }
        assert!(adopted_finished_notice(Locale::En).contains("restart"));
        assert!(adopted_finished_notice(Locale::ZhCn).contains("重启"));
        assert_eq!(
            mirror_desktop_prompt_header(Locale::En),
            "-# 💻 Desktop prompt"
        );
        assert_eq!(
            mirror_desktop_prompt_header(Locale::ZhCn),
            "-# 💻 桌面端提问"
        );
        assert_eq!(
            mirror_desktop_reply_header(Locale::En),
            "-# 💻 Desktop reply"
        );
        assert_eq!(
            mirror_desktop_reply_header(Locale::ZhCn),
            "-# 💻 桌面端回复"
        );
        assert!(
            !mirror_desktop_prompt_header(Locale::En)
                .chars()
                .any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
        );
        assert!(
            !mirror_desktop_reply_header(Locale::En)
                .chars()
                .any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
        );
        assert_eq!(
            mirror_collab_wakeup_header(Locale::En, Some("Peer Bot"), false),
            "-# 🔄 Collab wakeup · from Peer Bot"
        );
        assert_eq!(
            mirror_collab_wakeup_header(Locale::En, Some("Peer Bot"), true),
            "-# 🔄 Collab handback · from Peer Bot"
        );
        assert_eq!(
            mirror_collab_wakeup_header(Locale::ZhCn, Some("助手B"), false),
            "-# 🔄 协作唤醒 · 来自 助手B"
        );
        assert_eq!(
            mirror_collab_wakeup_header(Locale::ZhCn, Some("助手B"), true),
            "-# 🔄 协作回传 · 来自 助手B"
        );
        assert_eq!(
            mirror_collab_wakeup_header(Locale::En, None, false),
            "-# 🔄 Collab wakeup"
        );
        for en in [
            mirror_collab_wakeup_header(Locale::En, Some("Peer Bot"), false),
            mirror_collab_wakeup_header(Locale::En, Some("Peer Bot"), true),
            mirror_bg_task_header(Locale::En).to_owned(),
            mirror_scheduled_wakeup_header(Locale::En).to_owned(),
            mirror_system_wakeup_header(Locale::En).to_owned(),
        ] {
            assert!(
                !en.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)),
                "unexpected CJK in English header: {en}"
            );
        }
        assert_eq!(
            overflow_attached_notice(Locale::En, 5120),
            "📎 **Full output attached (5120 chars — open the attachment above for the complete text).**"
        );
        assert_eq!(
            overflow_attached_notice(Locale::ZhCn, 5120),
            "📎 **完整内容过长（共 5120 字），已打包在上方附件中，点击展开阅读全文。**"
        );
        assert!(
            overflow_toc_line(Locale::En, &["Overview".to_owned(), "Details".to_owned()])
                .contains("2 sections in full doc")
        );
        assert!(
            overflow_toc_line(Locale::ZhCn, &["概览".to_owned(), "细节".to_owned()])
                .contains("全文共 2 节")
        );
        assert!(
            !transient_scope_error_notice(Locale::En)
                .chars()
                .any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
        );
        assert!(transient_scope_error_notice(Locale::ZhCn).contains("请重发"));
        assert_eq!(sources_bar_prefix(Locale::En, 4), "-# 🔗 Sources (4): ");
        assert_eq!(sources_bar_prefix(Locale::ZhCn, 4), "-# 🔗 参考来源 (4): ");
        assert_eq!(
            pagination_labels(Locale::En, 2, 5),
            ("◀ Prev", "Page 2/5".to_owned(), "Next ▶")
        );
        assert_eq!(
            pagination_labels(Locale::ZhCn, 2, 5),
            ("◀ 上一页", "第 2/5 页".to_owned(), "下一页 ▶")
        );
        assert!(pagination_expired_notice(Locale::En).contains("expired"));
        assert!(pagination_expired_notice(Locale::ZhCn).contains("过期"));
        assert_eq!(archive_clone_button_label(Locale::En), "📦 Archive Clone");
        assert_eq!(archive_clone_button_label(Locale::ZhCn), "📦 软归档回收");
        assert_eq!(archived_clone_button_label(Locale::En), "📦 Archived");
        assert_eq!(spawn_clone_button_label(Locale::En), "🧬 Spawn Clone");
        assert_eq!(approve_button_label(Locale::ZhCn), "✅ 批准");
        assert_eq!(reject_button_label(Locale::En), "❌ Reject");
        assert!(ask_already_resolved_notice(Locale::En, "A").contains("Already answered: A"));
        assert!(ask_already_resolved_notice(Locale::ZhCn, "A").contains("已处理：A"));
    }

    #[test]
    fn parse_tag_maps_chinese_and_defaults_english() {
        assert_eq!(Locale::parse_tag("zh-CN"), Locale::ZhCn);
        assert_eq!(Locale::parse_tag("zh-TW"), Locale::ZhCn);
        assert_eq!(Locale::parse_tag("zh"), Locale::ZhCn);
        assert_eq!(Locale::parse_tag("zh_CN.UTF-8"), Locale::ZhCn);
        assert_eq!(Locale::parse_tag("en-US"), Locale::En);
        assert_eq!(Locale::parse_tag("en"), Locale::En);
        assert_eq!(Locale::parse_tag("ja-JP"), Locale::En);
        assert_eq!(Locale::parse_tag(""), Locale::En);
    }

    #[test]
    fn locale_setting_validates_config_and_enforces_three_tier_precedence() {
        assert_eq!(LocaleSetting::parse_config("auto"), Ok(LocaleSetting::Auto));
        assert_eq!(
            LocaleSetting::parse_config("en"),
            Ok(LocaleSetting::Fixed(Locale::En))
        );
        assert_eq!(
            LocaleSetting::parse_config("zh-CN"),
            Ok(LocaleSetting::Fixed(Locale::ZhCn))
        );
        assert_eq!(
            LocaleSetting::parse_config("zh-TW"),
            Ok(LocaleSetting::Fixed(Locale::ZhCn))
        );
        assert_eq!(
            LocaleSetting::parse_config("klingon"),
            Err("config_locale_invalid")
        );

        // Fixed config always wins over interaction and guild locales.
        assert_eq!(
            LocaleSetting::Fixed(Locale::En).resolve_interaction(Some("zh-CN"), Some("zh-TW")),
            Locale::En
        );
        assert_eq!(
            LocaleSetting::Fixed(Locale::ZhCn).resolve_interaction(Some("en-US"), Some("en-GB")),
            Locale::ZhCn
        );

        // Auto falls back: interaction.locale -> guild_locale -> En.
        assert_eq!(
            LocaleSetting::Auto.resolve_interaction(Some("zh-CN"), Some("en-US")),
            Locale::ZhCn
        );
        assert_eq!(
            LocaleSetting::Auto.resolve_interaction(Some("en-US"), Some("zh-CN")),
            Locale::En
        );
        assert_eq!(
            LocaleSetting::Auto.resolve_interaction(None, Some("zh-TW")),
            Locale::ZhCn
        );
        assert_eq!(
            LocaleSetting::Auto.resolve_interaction(Some(""), Some("")),
            Locale::En
        );
        assert_eq!(
            LocaleSetting::Auto.resolve_interaction(None, None),
            Locale::En
        );

        // Background fixed config wins unconditionally.
        assert_eq!(
            LocaleSetting::Fixed(Locale::ZhCn).resolve_background(),
            Locale::ZhCn
        );
        assert_eq!(
            LocaleSetting::Fixed(Locale::En).resolve_background(),
            Locale::En
        );
    }

    #[test]
    fn bilingual_helpers_cover_en_and_zh_cn() {
        assert_eq!(Locale::En.code(), "en");
        assert_eq!(Locale::ZhCn.code(), "zh-CN");
        assert!(Locale::En.format_countdown(3600).contains("1h"));
        assert!(Locale::ZhCn.format_countdown(3600).contains("1小时"));
        assert!(Locale::En.format_uptime(90_000).contains("1d"));
        assert!(Locale::ZhCn.format_uptime(90_000).contains("1天"));
        assert!(offline_queued_notice(Locale::En).contains("offline"));
        assert!(offline_queued_notice(Locale::ZhCn).contains("离线"));
        assert_eq!(stop_button_label(Locale::En), "⏹ Stop");
        assert_eq!(stop_button_label(Locale::ZhCn), "⏹ 停止");
        assert!(steer_injected_label(Locale::En).contains("↪️"));
        assert!(steer_injected_label(Locale::ZhCn).contains("↪️"));
        assert_eq!(
            upstream_retry_banner(Locale::En, 2, "stream idle timeout (5m0s)"),
            "⚠️ Retrying upstream API (attempt 2) · stream idle timeout (5m0s)"
        );
        assert_eq!(
            upstream_retry_banner(Locale::En, 1, ""),
            "⚠️ Retrying upstream API (attempt 1)"
        );
        assert_eq!(
            upstream_retry_banner(Locale::ZhCn, 3, "stream idle timeout (5m0s)"),
            "⚠️ 云端 API 重试中（第 3 次）· stream idle timeout (5m0s)"
        );
        assert_eq!(
            upstream_retry_banner(Locale::ZhCn, 1, ""),
            "⚠️ 云端 API 重试中（第 1 次）"
        );
        assert_eq!(final_summary_retries(Locale::En, 1), "1 retry");
        assert_eq!(final_summary_retries(Locale::En, 4), "4 retries");
        assert_eq!(final_summary_retries(Locale::ZhCn, 4), "重试 4 次");
        assert_eq!(
            semantic_tool_label("steer", Locale::ZhCn),
            "↪️ 已融入新指令"
        );
        assert!(watchdog_desktop_offline(Locale::En, "Bot", "b", 5).contains("~5m"));
        assert!(watchdog_desktop_offline(Locale::ZhCn, "Bot", "b", 5).contains("5 分钟"));
        for loc in [Locale::En, Locale::ZhCn] {
            let push_msg = watchdog_desktop_offline_for_delivery(loc, "Bot", "b", 5, true);
            assert!(push_msg.contains("batonbird sidecar status"), "{push_msg}");
            assert!(!push_msg.contains("batonbird wait"), "{push_msg}");
            let pull_msg = watchdog_desktop_offline_for_delivery(loc, "Bot", "b", 5, false);
            assert!(
                pull_msg.contains("batonbird wait b --replace"),
                "{pull_msg}"
            );
        }
        assert!(watchdog_quota_redline(Locale::En, "Codex", 10).contains("10%"));
        assert!(watchdog_quota_redline(Locale::ZhCn, "Codex", 10).contains("额度红线"));
        for en_msg in [
            watchdog_remote_node_down(Locale::En, "host-b", "timeout", 3),
            watchdog_remote_node_recovered(Locale::En, "host-b"),
            watchdog_remote_desktop_offline(Locale::En, "host-b", "lead", 4),
            watchdog_remote_desktop_recovered(Locale::En, "host-b"),
            watchdog_remote_lanes_degraded(Locale::En, "host-b", "worker-solo", 3),
            watchdog_remote_lanes_recovered(Locale::En, "host-b"),
        ] {
            assert!(
                !en_msg
                    .chars()
                    .any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)),
                "unexpected CJK in en remote watchdog msg: {en_msg}"
            );
        }
        assert!(
            watchdog_remote_node_down(Locale::ZhCn, "host-b", "timeout", 3)
                .contains("远端节点异常")
        );
        assert!(
            watchdog_remote_desktop_offline(Locale::ZhCn, "host-b", "lead", 4)
                .contains("远端桌面监听掉线")
        );
        assert!(
            watchdog_remote_lanes_degraded(Locale::ZhCn, "host-b", "w-solo", 3)
                .contains("远端车道连续失败")
        );
        assert!(
            clone_native_lock_handback(Locale::En, "API", "clone-1").contains("native Discord")
        );
        assert!(
            clone_native_lock_handback(Locale::ZhCn, "API", "clone-1").contains("原生锁定归档")
        );
        assert!(
            clone_native_unlock_notice(Locale::En, "API", "clone-1")
                .contains("automatically revived")
        );
        assert!(
            clone_native_unlock_notice(Locale::ZhCn, "API", "clone-1").contains("自动复活分身")
        );
        let cw = vec![
            crate::daemon::ingress::lint::NamingWarning {
                code: "too_short_for_ocr".to_owned(),
                scope: "clone".to_owned(),
                target: "c1".to_owned(),
                name: Some("🚀短".to_owned()),
                conflict_with: None,
                message: String::new(),
            },
            crate::daemon::ingress::lint::NamingWarning {
                code: "leading_emoji_or_symbol".to_owned(),
                scope: "clone".to_owned(),
                target: "c1".to_owned(),
                name: Some("🚀短".to_owned()),
                conflict_with: None,
                message: String::new(),
            },
            crate::daemon::ingress::lint::NamingWarning {
                code: "too_short_for_ocr".to_owned(),
                scope: "clone".to_owned(),
                target: "c1".to_owned(),
                name: Some("🚀短".to_owned()),
                conflict_with: None,
                message: String::new(),
            },
        ];
        let cw_zh = clone_live_rename_warning_subtext(Locale::ZhCn, &cw);
        assert!(cw_zh.starts_with("-# ⚠️ "));
        assert_eq!(cw_zh.matches("有效字数过短").count(), 1);
        assert!(cw_zh.contains("开头含 Emoji 或符号"));
        let cw_en = clone_live_rename_warning_subtext(Locale::En, &cw);
        assert!(cw_en.starts_with("-# ⚠️ "));
        assert_eq!(cw_en.matches("too short").count(), 1);
        assert!(cw_en.contains("starts with an emoji or symbol"));

        let chw = vec![crate::daemon::ingress::lint::NamingWarning {
            code: "solo_channel_collision".to_owned(),
            scope: "channel".to_owned(),
            target: "alpha".to_owned(),
            name: Some("🔧·工匠".to_owned()),
            conflict_with: Some("beta".to_owned()),
            message: String::new(),
        }];
        let chw_zh = channel_live_rename_warning_subtext(Locale::ZhCn, &chw);
        assert!(chw_zh.starts_with("-# ⚠️ "));
        assert!(chw_zh.contains("重名冲突"));
        assert!(chw_zh.contains("#emoji·名字"));
        let chw_en = channel_live_rename_warning_subtext(Locale::En, &chw);
        assert!(chw_en.starts_with("-# ⚠️ "));
        assert!(chw_en.contains("routing conflict"));
        assert!(chw_en.contains("#emoji·name"));
        assert_eq!(
            waiting_subagent_single(Locale::En, Some("Browser")),
            "⏳ Waiting for subagent (Browser)…"
        );
        assert_eq!(
            waiting_subagent_single(Locale::ZhCn, Some("Browser")),
            "⏳ 等待子代理（Browser）返回…"
        );
        assert_eq!(
            waiting_subagent_single(Locale::ZhCn, None),
            "⏳ 等待子代理返回…"
        );
        assert_eq!(
            waiting_subagent_multi(Locale::En, 3),
            "⏳ Waiting for 3 subagents…"
        );
        assert_eq!(
            waiting_subagent_multi(Locale::ZhCn, 3),
            "⏳ 等待 3 个子代理返回…"
        );
        assert!(waiting_background_task(Locale::En).contains("background"));
        assert!(waiting_background_task(Locale::ZhCn).contains("后台任务"));
        assert_eq!(
            waiting_background_task_detail(Locale::En, Some("upload batch")),
            "⏳ Waiting for background task (upload batch)…"
        );
        assert_eq!(
            waiting_background_task_detail(Locale::ZhCn, Some("上传批次")),
            "⏳ 等待后台任务（上传批次）返回…"
        );
        assert!(stale_wait_quiet_notice(Locale::En).contains("quiet for 10m"));
        assert!(stale_wait_quiet_notice(Locale::ZhCn).contains("静默超 10m"));
        assert!(stale_active_stalled_notice(Locale::En).contains("15m"));
        assert!(stale_active_stalled_notice(Locale::ZhCn).contains("15m"));
        assert!(stale_timeout_collapsed_notice(Locale::En).contains("collapsed"));
        assert!(stale_timeout_collapsed_notice(Locale::ZhCn).contains("已收起"));
        assert!(mirror_scheduled_wakeup_header(Locale::En).contains("⏰"));
        assert!(
            mirror_scheduled_wakeup_header_with_subject(Locale::ZhCn, Some("检查 CI"))
                .contains("⏰ 定时巡检 · 检查 CI")
        );
        assert!(
            mirror_local_notify_header(Locale::ZhCn, Some("sentry"), Some("告警"))
                .contains("🔔 后台通知 · 来自 sentry · 告警")
        );
        assert!(
            mirror_bg_task_header_with_label(Locale::En, Some("cargo build"))
                .contains("cargo build")
        );
        assert!(
            mirror_subagent_wakeup_header(Locale::ZhCn, Some("Browser"))
                .contains("🤖 子代理回传 · Browser")
        );
        assert!(trace_initial_phase(Locale::En, false, true).contains("Resumed"));
        assert!(trace_initial_phase(Locale::ZhCn, false, true).contains("恢复进度追踪"));
        assert!(trace_initial_phase(Locale::En, true, false).contains("dispatch"));
        assert!(trace_initial_phase(Locale::ZhCn, true, false).contains("解析任务"));
        assert!(trace_initial_phase(Locale::En, false, false).contains("Understanding"));
        assert!(trace_initial_phase(Locale::ZhCn, false, false).contains("理解请求"));
        for kind in [
            PassiveTriggerKind::PeerBus,
            PassiveTriggerKind::LocalNotify,
            PassiveTriggerKind::SubagentCallback,
            PassiveTriggerKind::BackgroundTaskCallback,
            PassiveTriggerKind::ScheduledTrigger,
            PassiveTriggerKind::GenericSystem,
        ] {
            let en_h = passive_trigger_header(Locale::En, kind);
            let zh_h = passive_trigger_header(Locale::ZhCn, kind);
            assert!(en_h.starts_with("-# "));
            assert!(zh_h.starts_with("-# "));
            assert!(
                !en_h.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)),
                "unexpected CJK in en passive trigger header: {en_h}"
            );
        }
    }

    #[test]
    fn human_stt_notices_map_known_and_unknown_codes_bilingually() {
        assert_eq!(
            stt_fail_open_echo_subtext("http_429", Locale::ZhCn),
            "-# ⚠️ 语音接口限流繁忙（429），已直传原声给助手处理"
        );
        assert_eq!(
            stt_fail_open_echo_subtext("http_429", Locale::En),
            "-# ⚠️ STT rate-limited (429); raw audio forwarded to assistant"
        );
        assert_eq!(
            human_stt_error_label("network_error", Locale::ZhCn),
            "网络波动或超时"
        );
        assert_eq!(
            human_stt_error_label("read_failed", Locale::En),
            "network timeout"
        );
        assert_eq!(
            human_stt_error_label("http_408", Locale::En),
            "network timeout"
        );
        assert_eq!(
            human_stt_error_label("http_503", Locale::ZhCn),
            "语音服务暂时异常（5xx）"
        );
        assert_eq!(
            human_stt_error_label("http_502", Locale::En),
            "STT service error (5xx)"
        );
        assert_eq!(
            human_stt_error_label("empty_transcript", Locale::ZhCn),
            "未识别到清晰人声"
        );
        assert_eq!(
            human_stt_error_label("empty_transcript", Locale::En),
            "no speech detected"
        );
        assert_eq!(
            stt_fail_closed_owner_alert("weird_err", Locale::ZhCn),
            "⚠️ 语音服务异常（weird_err），未派发任务。"
        );
        assert_eq!(
            stt_fail_closed_owner_alert("weird_err", Locale::En),
            "⚠️ STT error (weird_err); turn skipped."
        );
        assert_eq!(parse_stt_quota_reset_secs("http_429"), None);
        assert_eq!(parse_stt_quota_reset_secs("http_429_quota"), Some(0));
        assert_eq!(
            parse_stt_quota_reset_secs("http_429_quota:18580"),
            Some(18580)
        );
        assert_eq!(
            stt_fail_open_echo_subtext("http_429_quota:18580", Locale::ZhCn),
            "-# ⚠️ 语音转写今日额度已用完（约 5 小时后重置），已直传原声给助手处理"
        );
        assert_eq!(
            stt_fail_open_echo_subtext("http_429_quota:1800", Locale::ZhCn),
            "-# ⚠️ 语音转写今日额度已用完（约 30 分钟后重置），已直传原声给助手处理"
        );
        assert_eq!(
            stt_fail_open_echo_subtext("http_429_quota:18580", Locale::En),
            "-# ⚠️ Daily STT quota reached (resets in ~5h); raw audio forwarded to assistant"
        );
        assert_eq!(
            stt_fail_open_echo_subtext("http_429_quota:1800", Locale::En),
            "-# ⚠️ Daily STT quota reached (resets in ~30m); raw audio forwarded to assistant"
        );
        assert_eq!(
            stt_fail_open_echo_subtext("http_429_quota", Locale::ZhCn),
            "-# ⚠️ 语音转写今日额度已用完，已直传原声给助手处理"
        );
        assert_eq!(
            stt_fail_open_echo_subtext("http_429_quota", Locale::En),
            "-# ⚠️ Daily STT quota reached; raw audio forwarded to assistant"
        );
        assert_eq!(
            stt_retrying_placeholder_subtext("http_429", Locale::ZhCn),
            "-# ⏳ 语音接口限流繁忙（429），正在重试…"
        );
        assert_eq!(
            stt_retrying_placeholder_subtext("http_429", Locale::En),
            "-# ⏳ STT rate-limited (429), retrying…"
        );
        assert_eq!(
            stt_retrying_placeholder_subtext("network_error", Locale::ZhCn),
            "-# ⏳ 语音转写繁忙，正在重试…"
        );
        assert_eq!(
            stt_retrying_placeholder_subtext("network_error", Locale::En),
            "-# ⏳ Voice transcription busy, retrying…"
        );
        assert_eq!(
            stt_retrying_ephemeral_status("http_429", Locale::ZhCn),
            "⏳ 语音接口限流繁忙（429），正在重试…"
        );
    }
}
