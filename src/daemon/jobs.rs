//! Zero-token `/jobs` multi-dimensional Discord Embed dashboard reading
//! `Scheduled-Jobs/jobs/*.json` and `state/last-run.json` directly from disk.
use super::quota::{COLOR_AMBER, COLOR_GREEN, COLOR_RED};
use crate::{daemon_config::ValidatedDaemon, i18n::Locale};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::Read,
    path::{Path, PathBuf},
};

const MAX_JOB_FILE_BYTES: u64 = 512 * 1024;
const MAX_EMBED_DESC_CHARS: usize = 3800;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobsView {
    Overview,
    Cadence,
    Recent,
    Tier,
    Issues,
}

impl JobsView {
    pub fn parse(raw: &str) -> Self {
        match raw {
            "cadence" => Self::Cadence,
            "recent" => Self::Recent,
            "tier" => Self::Tier,
            "issues" => Self::Issues,
            _ => Self::Overview,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Overview => "overview",
            Self::Cadence => "cadence",
            Self::Recent => "recent",
            Self::Tier => "tier",
            Self::Issues => "issues",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CadenceFilter {
    All,
    Realtime,
    Daily,
    Weekly,
    MonthlyLong,
}

impl CadenceFilter {
    pub fn parse(raw: &str) -> Self {
        match raw {
            "rt" => Self::Realtime,
            "day" => Self::Daily,
            "wk" => Self::Weekly,
            "mo" => Self::MonthlyLong,
            _ => Self::All,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Realtime => "rt",
            Self::Daily => "day",
            Self::Weekly => "wk",
            Self::MonthlyLong => "mo",
        }
    }

    pub fn matches(self, c: JobCadence) -> bool {
        match self {
            Self::All => true,
            Self::Realtime => c == JobCadence::Realtime,
            Self::Daily => c == JobCadence::Daily,
            Self::Weekly => c == JobCadence::Weekly,
            Self::MonthlyLong => matches!(c, JobCadence::Monthly | JobCadence::LongTerm),
        }
    }

    fn label_in(self, locale: Locale) -> &'static str {
        match (self, locale) {
            (Self::All, Locale::En) => "All",
            (Self::Realtime, Locale::En) => "⚡ Frequent",
            (Self::Daily, Locale::En) => "📅 Daily",
            (Self::Weekly, Locale::En) => "📆 Weekly",
            (Self::MonthlyLong, Locale::En) => "🗓️ Mo/Long",
            (Self::All, Locale::ZhCn) => "全部",
            (Self::Realtime, Locale::ZhCn) => "⚡ 高频",
            (Self::Daily, Locale::ZhCn) => "📅 每日",
            (Self::Weekly, Locale::ZhCn) => "📆 每周",
            (Self::MonthlyLong, Locale::ZhCn) => "🗓️ 月/长期",
        }
    }

    fn heading_in(self, locale: Locale) -> &'static str {
        match self {
            Self::All => "",
            Self::Realtime => JobCadence::Realtime.heading_in(locale),
            Self::Daily => JobCadence::Daily.heading_in(locale),
            Self::Weekly => JobCadence::Weekly.heading_in(locale),
            Self::MonthlyLong => locale.pick("🗓️ Monthly / Long-Term", "🗓️ 每月 / 长期"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecentFilter {
    All,
    Today,
    ThreeDays,
    Week,
    Older,
}

impl RecentFilter {
    pub fn parse(raw: &str) -> Self {
        match raw {
            "today" => Self::Today,
            "3d" => Self::ThreeDays,
            "7d" => Self::Week,
            "old" => Self::Older,
            _ => Self::All,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Today => "today",
            Self::ThreeDays => "3d",
            Self::Week => "7d",
            Self::Older => "old",
        }
    }

    pub fn matches(self, last_run_epoch: Option<i64>, now_epoch: i64) -> bool {
        let Some(ep) = last_run_epoch else {
            return matches!(self, Self::All | Self::Older);
        };
        let age = now_epoch.saturating_sub(ep);
        match self {
            Self::All => true,
            Self::Today => age <= 24 * 3600,
            Self::ThreeDays => age <= 72 * 3600,
            Self::Week => age <= 7 * 24 * 3600,
            Self::Older => age > 7 * 24 * 3600,
        }
    }

    fn label_in(self, locale: Locale) -> &'static str {
        match (self, locale) {
            (Self::All, Locale::En) => "All",
            (Self::Today, Locale::En) => "Today",
            (Self::ThreeDays, Locale::En) => "3d",
            (Self::Week, Locale::En) => "7d",
            (Self::Older, Locale::En) => "Older/New",
            (Self::All, Locale::ZhCn) => "全部",
            (Self::Today, Locale::ZhCn) => "今天",
            (Self::ThreeDays, Locale::ZhCn) => "近3天",
            (Self::Week, Locale::ZhCn) => "本周",
            (Self::Older, Locale::ZhCn) => "更早/未跑",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TierFilter {
    All,
    T0,
    T1,
    T2,
    Other,
}

impl TierFilter {
    pub fn parse(raw: &str) -> Self {
        match raw {
            "t0" => Self::T0,
            "t1" => Self::T1,
            "t2" => Self::T2,
            "other" => Self::Other,
            _ => Self::All,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::T0 => "t0",
            Self::T1 => "t1",
            Self::T2 => "t2",
            Self::Other => "other",
        }
    }

    pub fn target_tier(self) -> Option<JobTier> {
        match self {
            Self::All => None,
            Self::T0 => Some(JobTier::T0),
            Self::T1 => Some(JobTier::T1),
            Self::T2 => Some(JobTier::T2),
            Self::Other => Some(JobTier::Other),
        }
    }

    #[cfg(test)]
    pub fn matches(self, t: JobTier) -> bool {
        self.target_tier().is_none_or(|target| target == t)
    }

    fn button_label_in(self, count: usize, locale: Locale) -> String {
        match (self, locale) {
            (Self::All, Locale::En) => "All".to_owned(),
            (Self::All, Locale::ZhCn) => "全部".to_owned(),
            (Self::T0, _) => format!("🟢 T0 ({count})"),
            (Self::T1, _) => format!("🔵 T1 ({count})"),
            (Self::T2, _) => format!("🟣 T2 ({count})"),
            (Self::Other, Locale::En) => format!("⚪ Other ({count})"),
            (Self::Other, Locale::ZhCn) => format!("⚪ 其他 ({count})"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum JobTier {
    T0,
    T1,
    T2,
    Other,
}

impl JobTier {
    fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_uppercase().as_str() {
            "T0" => Self::T0,
            "T1" => Self::T1,
            "T2" => Self::T2,
            _ => Self::Other,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::T0 => "T0",
            Self::T1 => "T1",
            Self::T2 => "T2",
            Self::Other => "Other",
        }
    }

    fn dot(self) -> &'static str {
        match self {
            Self::T0 => "🟢",
            Self::T1 => "🔵",
            Self::T2 => "🟣",
            Self::Other => "⚪",
        }
    }

    fn heading_in(self, locale: Locale) -> &'static str {
        match (self, locale) {
            (Self::T0, Locale::En) => "🟢 T0 Zero-Token Local Sentinels",
            (Self::T1, Locale::En) => "🔵 T1 Lightweight Model Jobs",
            (Self::T2, Locale::En) => "🟣 T2 Deep Strong-Model Jobs",
            (Self::Other, Locale::En) => "⚪ Other Tiers",
            (Self::T0, Locale::ZhCn) => "🟢 T0 零 Token 本地哨兵",
            (Self::T1, Locale::ZhCn) => "🔵 T1 轻量模型任务",
            (Self::T2, Locale::ZhCn) => "🟣 T2 强模型深度任务",
            (Self::Other, Locale::ZhCn) => "⚪ 其他档位",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum JobCadence {
    Realtime,
    Daily,
    Weekly,
    Monthly,
    LongTerm,
}

impl JobCadence {
    fn classify(cron: &str) -> Self {
        let parts: Vec<&str> = cron.split_whitespace().collect();
        if parts.len() < 5 {
            return Self::Daily;
        }
        let (min_f, hour_f, dom_f, mon_f, dow_f) =
            (parts[0], parts[1], parts[2], parts[3], parts[4]);
        // Specific month(s) -> annual / semi-annual / one-shot reminder
        if mon_f != "*" {
            return Self::LongTerm;
        }
        // Specific day(s) of month -> monthly / semi-monthly
        if dom_f != "*" {
            return Self::Monthly;
        }
        // High-frequency: minute step/range or multiple hours (>2 times/day) or hourly step
        let many_hours = hour_f == "*"
            || hour_f.contains('/')
            || hour_f.contains('-')
            || hour_f.split(',').count() >= 3;
        if min_f.contains('/') || min_f.contains('-') || min_f == "*" || many_hours {
            return Self::Realtime;
        }
        // Specific day(s) of week -> weekly (unless Mon-Fri daily weekday patrol)
        if dow_f != "*" && dow_f != "1-5" && dow_f != "0-6" {
            return Self::Weekly;
        }
        Self::Daily
    }

    fn short_label_in(self, locale: Locale) -> &'static str {
        match (self, locale) {
            (Self::Realtime, Locale::En) => "Frequent",
            (Self::Daily, Locale::En) => "Daily",
            (Self::Weekly, Locale::En) => "Weekly",
            (Self::Monthly, Locale::En) => "Monthly",
            (Self::LongTerm, Locale::En) => "Long-term",
            (Self::Realtime, Locale::ZhCn) => "高频",
            (Self::Daily, Locale::ZhCn) => "每日",
            (Self::Weekly, Locale::ZhCn) => "每周",
            (Self::Monthly, Locale::ZhCn) => "每月",
            (Self::LongTerm, Locale::ZhCn) => "长期/一次",
        }
    }

    fn heading_in(self, locale: Locale) -> &'static str {
        match (self, locale) {
            (Self::Realtime, Locale::En) => "⚡ High-Frequency Watches",
            (Self::Daily, Locale::En) => "📅 Daily",
            (Self::Weekly, Locale::En) => "📆 Weekly",
            (Self::Monthly, Locale::En) => "🗓️ Monthly / Bi-weekly",
            (Self::LongTerm, Locale::En) => "🎯 Annual / One-off",
            (Self::Realtime, Locale::ZhCn) => "⚡ 短期 / 高频盯盘",
            (Self::Daily, Locale::ZhCn) => "📅 每日运行",
            (Self::Weekly, Locale::ZhCn) => "📆 每周运行",
            (Self::Monthly, Locale::ZhCn) => "🗓️ 每月 / 半月",
            (Self::LongTerm, Locale::ZhCn) => "🎯 长期 / 年度 / 一次性",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobNature {
    Watch,
    Brief,
    Audit,
    Remind,
}

impl JobNature {
    fn classify(id: &str, title: &str, cadence: JobCadence, tier: JobTier) -> Self {
        let combined = format!("{} {}", id.to_ascii_lowercase(), title);
        if cadence == JobCadence::LongTerm
            || combined.contains("reminder")
            || combined.contains("checkin")
            || combined.contains("expiry")
            || combined.contains("提醒")
            || combined.contains("值机")
            || combined.contains("到期")
            || combined.contains("记忆胶囊")
            || combined.contains("年度")
        {
            return Self::Remind;
        }
        if combined.contains("brief")
            || combined.contains("digest")
            || combined.contains("pulse")
            || combined.contains("radar")
            || combined.contains("news")
            || combined.contains("report")
            || combined.contains("daily")
            || combined.contains("rollup")
            || combined.contains("早报")
            || combined.contains("周报")
            || combined.contains("日报")
            || combined.contains("简报")
            || combined.contains("快扫")
            || combined.contains("雷达")
            || combined.contains("资讯")
            || combined.contains("汇总")
        {
            return Self::Brief;
        }
        if tier == JobTier::T2
            || combined.contains("review")
            || combined.contains("audit")
            || combined.contains("assets")
            || combined.contains("bundle")
            || combined.contains("bills")
            || combined.contains("深检")
            || combined.contains("盘点")
            || combined.contains("复盘")
            || combined.contains("账单")
            || combined.contains("周审")
        {
            return Self::Audit;
        }
        Self::Watch
    }

    fn label_in(self, locale: Locale) -> &'static str {
        match (self, locale) {
            (Self::Watch, Locale::En) => "Watch",
            (Self::Brief, Locale::En) => "Brief",
            (Self::Audit, Locale::En) => "Audit",
            (Self::Remind, Locale::En) => "Remind",
            (Self::Watch, Locale::ZhCn) => "盯盘",
            (Self::Brief, Locale::ZhCn) => "简报",
            (Self::Audit, Locale::ZhCn) => "深检",
            (Self::Remind, Locale::ZhCn) => "提醒",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobHealth {
    Ok,
    Blocked,
    Failed,
    Pending,
}

impl JobHealth {
    fn from_last(status: Option<&str>, rc: Option<i64>) -> Self {
        let s = status.unwrap_or("").trim().to_ascii_uppercase();
        if s.is_empty() {
            return Self::Pending;
        }
        if s.contains("FAIL") || s.contains("ERR") || s.contains("TIMEOUT") {
            return Self::Failed;
        }
        if s.contains("BLOCK") || s.contains("WARN") {
            return Self::Blocked;
        }
        if rc.is_some_and(|code| code != 0) {
            return Self::Failed;
        }
        Self::Ok
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Blocked => "blocked",
            Self::Failed => "failed",
            Self::Pending => "pending",
        }
    }

    pub fn is_issue(self) -> bool {
        matches!(self, Self::Blocked | Self::Failed)
    }
}

pub(crate) fn sanitize_engine_tag(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 18 {
        return None;
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return None;
    }
    Some(trimmed.to_owned())
}

pub(crate) fn parse_job_timestamp_epoch(ts: &str) -> Option<i64> {
    let trimmed = ts.trim();
    let normalized = if trimmed.len() >= 19 && trimmed.as_bytes().get(10) == Some(&b' ') {
        format!("{}T{}", &trimmed[..10], &trimmed[11..])
    } else {
        trimmed.to_owned()
    };
    super::quota::parse_iso8601_utc_epoch(&normalized)
}

#[derive(Clone, Debug)]
pub struct JobEntry {
    pub id: String,
    pub owner: String,
    pub title: String,
    pub tier: JobTier,
    pub engine: Option<String>,
    pub cadence: JobCadence,
    pub nature: JobNature,
    pub enabled: bool,
    pub cron: String,
    pub last_status: Option<String>,
    pub last_timestamp: Option<String>,
    pub last_time_short: Option<String>,
    pub last_run_epoch: Option<i64>,
    pub last_rc: Option<i64>,
    pub last_log: Option<String>,
    pub health: JobHealth,
    pub node_id: Option<String>,
    pub owner_label_override: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct RemoteNodeJobs {
    pub node_id: String,
    pub display_name: Option<String>,
    pub online: bool,
    pub error: Option<String>,
    pub source_missing: bool,
    pub entries: Vec<JobEntry>,
    pub disabled_count: usize,
    pub pending_wakes_count: usize,
}

fn resolve_remote_node_label(
    daemon: Option<&ValidatedDaemon>,
    node_id: &str,
    remote_display: Option<&str>,
) -> String {
    match daemon {
        Some(d) => d.node_display_label_with_remote(node_id, remote_display),
        None => crate::daemon_config::format_node_display_label(remote_display, node_id),
    }
}

fn resolve_local_node_label(daemon: Option<&ValidatedDaemon>, locale: Locale) -> String {
    match daemon {
        Some(d) => d.local_node_display_label(locale),
        None => locale.pick("🖥️ Local Node", "🖥️ 本机节点").to_owned(),
    }
}

pub fn parse_remote_node_jobs(
    node_id: &str,
    res: &std::result::Result<Value, String>,
) -> RemoteNodeJobs {
    match res {
        Ok(body) => {
            let source_missing = body["source_missing"] == true;
            let display_name = body["display_name"]
                .as_str()
                .and_then(crate::daemon_config::sanitize_node_display_name);
            let disabled_count = body["disabled_count"].as_u64().unwrap_or(0) as usize;
            let pending_wakes_count = body["pending_wakes_count"].as_u64().unwrap_or(0) as usize;
            let mut entries = Vec::new();
            if let Some(arr) = body["entries"].as_array() {
                for item in arr {
                    let Some(id) = item["id"].as_str().filter(|s| !s.is_empty()) else {
                        continue;
                    };
                    let owner = item["owner"].as_str().unwrap_or("").trim().to_owned();
                    let title = clean_title(item["title"].as_str().unwrap_or(""), id);
                    let tier = JobTier::parse(item["tier"].as_str().unwrap_or(""));
                    let engine = item["engine"].as_str().and_then(sanitize_engine_tag);
                    let cron = item["cron"].as_str().unwrap_or("").to_owned();
                    let cadence = JobCadence::classify(&cron);
                    let nature = JobNature::classify(id, &title, cadence, tier);
                    let enabled = item["enabled"].as_bool().unwrap_or(true);
                    let last_status = item["last_status"].as_str().map(str::to_owned);
                    let last_time_short = item["last_time_short"].as_str().map(str::to_owned);
                    let last_run_epoch = item["last_run_epoch"].as_i64();
                    let health = match item["health"].as_str().unwrap_or("") {
                        "failed" => JobHealth::Failed,
                        "blocked" => JobHealth::Blocked,
                        "ok" => JobHealth::Ok,
                        "pending" => JobHealth::Pending,
                        _ => JobHealth::from_last(last_status.as_deref(), None),
                    };
                    let owner_label_override = item["owner_label"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    entries.push(JobEntry {
                        id: id.to_owned(),
                        owner,
                        title,
                        tier,
                        engine,
                        cadence,
                        nature,
                        enabled,
                        cron,
                        last_status,
                        last_timestamp: None,
                        last_time_short,
                        last_run_epoch,
                        last_rc: None,
                        last_log: None,
                        health,
                        node_id: Some(node_id.to_owned()),
                        owner_label_override,
                    });
                }
            }
            RemoteNodeJobs {
                node_id: node_id.to_owned(),
                display_name,
                online: true,
                error: None,
                source_missing,
                entries,
                disabled_count,
                pending_wakes_count,
            }
        }
        Err(err) => RemoteNodeJobs {
            node_id: node_id.to_owned(),
            online: false,
            error: Some(err.clone()),
            ..RemoteNodeJobs::default()
        },
    }
}

struct LastRunInfo {
    status: Option<String>,
    timestamp_raw: Option<String>,
    time_short: Option<String>,
    run_epoch: Option<i64>,
    rc: Option<i64>,
    log: Option<String>,
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    let mut out: String = s.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

pub fn build_job_troubleshoot_prompt(job: &JobEntry) -> String {
    build_job_troubleshoot_prompt_in(job, Locale::ZhCn)
}

pub fn build_job_troubleshoot_prompt_in(job: &JobEntry, locale: Locale) -> String {
    let status = job.last_status.as_deref().unwrap_or("UNKNOWN");
    let rc_part = job
        .last_rc
        .map(|code| match locale {
            Locale::En => format!(" (rc={code})"),
            Locale::ZhCn => format!("（rc={code}）"),
        })
        .unwrap_or_default();
    let ts = job
        .last_timestamp
        .as_deref()
        .or(job.last_time_short.as_deref())
        .unwrap_or(locale.pick("not recorded", "未记录"));
    let log = job
        .last_log
        .as_deref()
        .unwrap_or(locale.pick("not recorded", "未记录"));
    match locale {
        Locale::En => format!(
            "The owner clicked \"Dispatch to Owner\" in `/jobs`. Please run a read-only investigation and report back in your main channel:\n\
             - Job ID: `{}`\n\
             - Title: {}\n\
             - Status: `{}`{}\n\
             - Last run: `{}`\n\
             - Log path: `{}`\n\n\
             Inspect the log and state read-only first (do not run risky writes, re-send alerts, or edit live config without approval), then concisely report root cause, impact, and suggested next step.",
            job.id, job.title, status, rc_part, ts, log
        ),
        Locale::ZhCn => format!(
            "主人刚刚在 `/jobs` 看板点击了「一键派对应负责人排查」，请你先做只读排查并在当前主频道直接汇报：\n\
             - 任务 ID：`{}`\n\
             - 任务名称：{}\n\
             - 当前状态：`{}`{}\n\
             - 上次运行时间：`{}`\n\
             - 日志路径：`{}`\n\n\
             请先只读查看该日志与相关状态（不要在未经确认前执行高风险写操作、重发或修改线上配置），然后简洁汇报根因、当前影响与建议下一步动作。",
            job.id, job.title, status, rc_part, ts, log
        ),
    }
}

#[derive(Clone, Debug, Default)]
pub struct JobsSnapshot {
    pub entries: Vec<JobEntry>,
    pub source_missing: bool,
}

pub fn default_scheduled_jobs_dir() -> Option<PathBuf> {
    if let Some(env_dir) = std::env::var_os("BATONBIRD_JOBS_DIR") {
        let p = PathBuf::from(env_dir);
        if p.is_dir() {
            return Some(p);
        }
    }
    if let Some(bb_home) = crate::platform::paths::batonbird_home() {
        let p = bb_home.join("jobs");
        if p.is_dir() {
            return Some(p);
        }
    }
    let home = crate::platform::paths::user_home_dir()?;
    let p = home.join(".local/share/batonbird/jobs");
    p.is_dir().then_some(p)
}

fn read_bounded_json(path: &Path) -> Option<Value> {
    let f = fs::File::open(path).ok()?;
    let mut buf = String::new();
    f.take(MAX_JOB_FILE_BYTES).read_to_string(&mut buf).ok()?;
    serde_json::from_str(&buf).ok()
}

fn short_timestamp(ts: &str) -> String {
    // e.g. "2026-12-25 22:50:05+08:00" -> "12-25 22:50"
    let t = ts.trim();
    if t.len() >= 16 && t.as_bytes().get(4) == Some(&b'-') && t.as_bytes().get(7) == Some(&b'-') {
        return t[5..16].to_owned();
    }
    t.chars().take(16).collect()
}

fn clean_title(raw_title: &str, id: &str) -> String {
    let trimmed = raw_title.trim();
    let base = if trimmed.is_empty() { id } else { trimmed };
    // Drop verbose parenthetical suffix if title is long so mobile lines stay crisp.
    let short = if base.chars().count() > 22 {
        base.split(['（', '('])
            .next()
            .map(str::trim)
            .filter(|s| s.chars().count() >= 4)
            .unwrap_or(base)
    } else {
        base
    };
    if short.chars().count() <= 24 {
        short.to_owned()
    } else {
        let mut out: String = short.chars().take(23).collect();
        out.push('…');
        out
    }
}

fn normalize_owner_key(raw: &str) -> String {
    raw.trim().to_owned()
}

pub fn owner_display_label(owner: &str, daemon: Option<&ValidatedDaemon>) -> String {
    owner_display_label_in(owner, daemon, Locale::ZhCn)
}

pub fn owner_display_label_in(
    owner: &str,
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
) -> String {
    if owner == "all" {
        return locale.pick("All Assistants", "全部助理").to_owned();
    }
    if let Some(name) = daemon
        .and_then(|d| d.bots.get(owner))
        .and_then(|b| b.display_name.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return name.to_owned();
    }
    if owner == "batonbird" {
        locale.pick("🐦 BatonBird", "🐦 接力鸟").to_owned()
    } else {
        format!("🤖 {owner}")
    }
}

fn collect_ordered_owners<'a>(
    snap: &'a JobsSnapshot,
    daemon: Option<&'a ValidatedDaemon>,
) -> Vec<&'a str> {
    let mut ordered: Vec<&'a str> = Vec::new();
    let mut seen: std::collections::BTreeSet<&'a str> = std::collections::BTreeSet::new();
    if let Some(d) = daemon {
        for bot in &d.config.bots {
            let key = bot.actor_key.as_str();
            if seen.insert(key) {
                ordered.push(key);
            }
        }
    }
    let mut extras: Vec<&'a str> = snap
        .entries
        .iter()
        .map(|j| j.owner.as_str())
        .filter(|k| !seen.contains(k))
        .collect();
    extras.sort_unstable();
    extras.dedup();
    ordered.extend(extras);
    ordered
}

pub fn load_jobs_snapshot(jobs_dir: Option<&Path>) -> JobsSnapshot {
    let Some(dir) = jobs_dir else {
        return JobsSnapshot {
            entries: Vec::new(),
            source_missing: true,
        };
    };
    let jobs_sub = dir.join("jobs");
    let Ok(read_dir) = fs::read_dir(&jobs_sub) else {
        return JobsSnapshot {
            entries: Vec::new(),
            source_missing: true,
        };
    };

    let last_run_map: HashMap<String, LastRunInfo> =
        read_bounded_json(&dir.join("state/last-run.json"))
            .and_then(|v| v.as_object().cloned())
            .map(|obj| {
                obj.into_iter()
                    .map(|(k, v)| {
                        let status = v["status"].as_str().map(str::to_owned);
                        let timestamp_raw = v["timestamp"].as_str().map(str::to_owned);
                        let time_short = timestamp_raw.as_deref().map(short_timestamp);
                        let run_epoch =
                            timestamp_raw.as_deref().and_then(parse_job_timestamp_epoch);
                        let rc = v["rc"].as_i64();
                        let log = v["log"]
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        (
                            k,
                            LastRunInfo {
                                status,
                                timestamp_raw,
                                time_short,
                                run_epoch,
                                rc,
                                log,
                            },
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();

    let mut file_paths: Vec<PathBuf> = read_dir
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("json"))
        .collect();
    file_paths.sort();

    let mut entries = Vec::new();
    for path in file_paths {
        let Some(val) = read_bounded_json(&path) else {
            continue;
        };
        let file_owner = val["owner"].as_str().unwrap_or("");
        let Some(arr) = val["jobs"].as_array() else {
            continue;
        };
        for item in arr {
            let Some(id) = item["id"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let owner = normalize_owner_key(item["owner"].as_str().unwrap_or(file_owner));
            let title = clean_title(item["title"].as_str().unwrap_or(""), id);
            let tier = JobTier::parse(item["tier"].as_str().unwrap_or(""));
            let engine = item["engine"].as_str().and_then(sanitize_engine_tag);
            let cron = item["cron"].as_str().unwrap_or("").to_owned();
            let cadence = JobCadence::classify(&cron);
            let nature =
                JobNature::classify(id, item["title"].as_str().unwrap_or(""), cadence, tier);
            let enabled = item["enabled"].as_bool().unwrap_or(true);
            let info = last_run_map.get(id);
            let last_status = info.and_then(|i| i.status.clone());
            let last_timestamp = info.and_then(|i| i.timestamp_raw.clone());
            let last_time_short = info.and_then(|i| i.time_short.clone());
            let last_run_epoch = info.and_then(|i| i.run_epoch);
            let last_rc = info.and_then(|i| i.rc);
            let last_log = info.and_then(|i| i.log.clone());
            let health = JobHealth::from_last(last_status.as_deref(), last_rc);
            entries.push(JobEntry {
                id: id.to_owned(),
                owner,
                title,
                tier,
                engine,
                cadence,
                nature,
                enabled,
                cron,
                last_status,
                last_timestamp,
                last_time_short,
                last_run_epoch,
                last_rc,
                last_log,
                health,
                node_id: None,
                owner_label_override: None,
            });
        }
    }

    JobsSnapshot {
        entries,
        source_missing: false,
    }
}

pub(crate) fn format_job_line(
    j: &JobEntry,
    show_owner: bool,
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
) -> String {
    format_job_line_with_node(j, show_owner, false, daemon, locale)
}

pub(crate) fn format_job_line_with_node(
    j: &JobEntry,
    show_owner: bool,
    show_node: bool,
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
) -> String {
    let time_part = j
        .last_time_short
        .as_deref()
        .map(|t| format!("`{t}`"))
        .unwrap_or_else(|| locale.pick("`pending`", "`待触发`").to_owned());
    let status_suffix = match j.health {
        JobHealth::Failed => locale.pick(" ❌failed", " ❌失败"),
        JobHealth::Blocked => locale.pick(" ⚠️blocked", " ⚠️阻塞"),
        JobHealth::Ok => " ✅",
        JobHealth::Pending => " ⏳",
    };
    let owner_tag = if show_owner {
        let lbl = j
            .owner_label_override
            .clone()
            .unwrap_or_else(|| owner_display_label_in(&j.owner, daemon, locale));
        format!(" · {lbl}")
    } else {
        String::new()
    };
    let node_tag = if show_node {
        match j.node_id.as_deref() {
            Some(nid) => {
                let lbl = daemon
                    .map(|d| d.node_display_label(nid))
                    .unwrap_or_else(|| crate::daemon_config::format_node_display_label(None, nid));
                format!(" · {lbl}")
            }
            None => format!(" · {}", resolve_local_node_label(daemon, locale)),
        }
    } else {
        String::new()
    };
    let engine_tag = j
        .engine
        .as_deref()
        .map(|e| format!(" · `{e}`"))
        .unwrap_or_default();
    format!(
        "{} `{}` **{}**{}{}{} · {} · {}{}",
        j.tier.dot(),
        j.nature.label_in(locale),
        j.title,
        owner_tag,
        node_tag,
        engine_tag,
        j.cadence.short_label_in(locale),
        time_part,
        status_suffix
    )
}

fn append_bounded_lines(out: &mut String, lines: &[String], max_items: usize, locale: Locale) {
    let mut shown = 0usize;
    for line in lines.iter().take(max_items) {
        if out.len() + line.len() + 40 > MAX_EMBED_DESC_CHARS {
            break;
        }
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(line);
        shown += 1;
    }
    if lines.len() > shown {
        let rem = lines.len() - shown;
        let msg = match locale {
            Locale::En => format!("\n-# …{rem} more hidden; filter by assistant or view"),
            Locale::ZhCn => format!("\n-# …其余 {rem} 项已折叠，可按助理或维度筛选查看"),
        };
        out.push_str(&msg);
    }
}

pub fn build_jobs_panel(
    snap: &JobsSnapshot,
    view: JobsView,
    owner_filter: &str,
    daemon: Option<&ValidatedDaemon>,
) -> (Value, Value) {
    build_jobs_panel_in(snap, view, owner_filter, daemon, Locale::ZhCn)
}

pub fn build_jobs_panel_in(
    snap: &JobsSnapshot,
    view: JobsView,
    owner_filter: &str,
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
) -> (Value, Value) {
    build_jobs_panel_with_wakes_in(snap, view, owner_filter, daemon, locale, &[])
}

fn filter_pending_wakes<'a>(
    pending_wakes: &'a [super::wake::WakeRecord],
    owner: &str,
) -> Vec<&'a super::wake::WakeRecord> {
    pending_wakes
        .iter()
        .filter(|w| w.status == super::wake::WakeStatus::Pending)
        .filter(|w| owner == "all" || w.to == owner || w.from == owner)
        .collect()
}

fn clip_wake_label(raw: &str, max_chars: usize) -> String {
    let single: String = raw
        .chars()
        .map(|c| {
            if c == '\n' || c == '\r' || c == '\t' {
                ' '
            } else {
                c
            }
        })
        .collect();
    let trimmed = single.split_whitespace().collect::<Vec<_>>().join(" ");
    if trimmed.chars().count() <= max_chars {
        return trimmed;
    }
    let mut clipped: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    clipped.push('…');
    clipped
}

fn append_pending_wakes_block(
    desc: &mut String,
    wakes: &[&super::wake::WakeRecord],
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
) {
    if wakes.is_empty() {
        return;
    }
    if !desc.is_empty() {
        desc.push_str("\n\n");
    }
    desc.push_str(&match locale {
        Locale::En => format!("⏰ **Pending One-Shot Wakes ({})**", wakes.len()),
        Locale::ZhCn => format!("⏰ **待触发一次性唤醒（{}）**", wakes.len()),
    });
    let lines: Vec<String> = wakes
        .iter()
        .map(|w| {
            let label = w
                .title
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&w.body);
            let snippet = clip_wake_label(label, 48);
            let to_label = owner_display_label_in(&w.to, daemon, locale);
            if w.from == w.to {
                format!(
                    "• {to_label} · {snippet} · <t:{}:R> (`{}`)",
                    w.fire_at, w.id
                )
            } else {
                let from_label = owner_display_label_in(&w.from, daemon, locale);
                format!(
                    "• {from_label} → {to_label} · {snippet} · <t:{}:R> (`{}`)",
                    w.fire_at, w.id
                )
            }
        })
        .collect();
    append_bounded_lines(desc, &lines, 8, locale);
}

pub fn build_jobs_panel_with_wakes_in(
    snap: &JobsSnapshot,
    view: JobsView,
    owner_filter: &str,
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
    pending_wakes: &[super::wake::WakeRecord],
) -> (Value, Value) {
    let owner = if owner_filter.is_empty() {
        "all"
    } else {
        owner_filter
    };
    let active: Vec<&JobEntry> = snap
        .entries
        .iter()
        .filter(|j| j.enabled && (owner == "all" || j.owner == owner))
        .collect();
    let disabled_count = snap
        .entries
        .iter()
        .filter(|j| !j.enabled && (owner == "all" || j.owner == owner))
        .count();

    let failed: Vec<&JobEntry> = active
        .iter()
        .copied()
        .filter(|j| j.health == JobHealth::Failed)
        .collect();
    let blocked: Vec<&JobEntry> = active
        .iter()
        .copied()
        .filter(|j| j.health == JobHealth::Blocked)
        .collect();
    let issues: Vec<&JobEntry> = active
        .iter()
        .copied()
        .filter(|j| j.health.is_issue())
        .collect();

    let color = if snap.source_missing || !failed.is_empty() {
        COLOR_RED
    } else if !blocked.is_empty() {
        COLOR_AMBER
    } else {
        COLOR_GREEN
    };

    let scope_title = if owner == "all" {
        locale.pick("All", "全盘").to_owned()
    } else {
        owner_display_label_in(owner, daemon, locale)
    };
    let ordered_owners = collect_ordered_owners(snap, daemon);
    let view_name = match (view, locale) {
        (JobsView::Overview, Locale::En) => "Overview",
        (JobsView::Cadence, Locale::En) => "Cadence",
        (JobsView::Recent, Locale::En) => "Recent",
        (JobsView::Tier, Locale::En) => "Tier",
        (JobsView::Issues, Locale::En) => "Issues",
        (JobsView::Overview, Locale::ZhCn) => "总览",
        (JobsView::Cadence, Locale::ZhCn) => "按周期",
        (JobsView::Recent, Locale::ZhCn) => "最近运行",
        (JobsView::Tier, Locale::ZhCn) => "按档位",
        (JobsView::Issues, Locale::ZhCn) => "异常项",
    };
    let title = match locale {
        Locale::En => format!("⏰ Scheduled Jobs · {scope_title} ({view_name})"),
        Locale::ZhCn => format!("⏰ 自动化任务看板 · {scope_title}（{view_name}）"),
    };

    let scoped_wakes = filter_pending_wakes(pending_wakes, owner);
    let mut desc = String::new();
    if snap.source_missing {
        desc.push_str(locale.pick(
            "⚪ Jobs directory not found (configure `quota.jobs_dir` in `daemon.json` or set `BATONBIRD_JOBS_DIR`).",
            "⚪ 未找到定时任务目录（请在 daemon.json 配置 quota.jobs_dir 或设置 BATONBIRD_JOBS_DIR）。",
        ));
        if view == JobsView::Overview {
            append_pending_wakes_block(&mut desc, &scoped_wakes, daemon, locale);
        }
    } else if active.is_empty() {
        desc.push_str(&match locale {
            Locale::En => format!("No active jobs in this filter ({disabled_count} disabled)."),
            Locale::ZhCn => format!("当前筛选范围暂无运行中任务（已停用 {disabled_count} 项）。"),
        });
        if view == JobsView::Overview {
            append_pending_wakes_block(&mut desc, &scoped_wakes, daemon, locale);
        }
    } else {
        match view {
            JobsView::Overview => {
                let mut t0 = 0usize;
                let mut t1 = 0usize;
                let mut t2 = 0usize;
                let mut t_other = 0usize;
                let mut c_rt = 0usize;
                let mut c_day = 0usize;
                let mut c_wk = 0usize;
                let mut c_mo = 0usize;
                let mut c_lt = 0usize;
                let mut by_owner: BTreeMap<&str, usize> = BTreeMap::new();
                for j in &active {
                    match j.tier {
                        JobTier::T0 => t0 += 1,
                        JobTier::T1 => t1 += 1,
                        JobTier::T2 => t2 += 1,
                        JobTier::Other => t_other += 1,
                    }
                    match j.cadence {
                        JobCadence::Realtime => c_rt += 1,
                        JobCadence::Daily => c_day += 1,
                        JobCadence::Weekly => c_wk += 1,
                        JobCadence::Monthly => c_mo += 1,
                        JobCadence::LongTerm => c_lt += 1,
                    }
                    *by_owner.entry(j.owner.as_str()).or_insert(0) += 1;
                }
                let other_tier_part = if t_other > 0 {
                    match locale {
                        Locale::En => format!(" · ⚪ Other `{t_other}`"),
                        Locale::ZhCn => format!(" · ⚪ 其他 `{t_other}`"),
                    }
                } else {
                    String::new()
                };
                desc.push_str(&match locale {
                    Locale::En => format!(
                        "**Active `{}`** · Disabled `{disabled_count}`\n\
                         **By tier**: 🟢 T0 `{t0}` · 🔵 T1 `{t1}` · 🟣 T2 `{t2}`{other_tier_part}\n\
                         **By cadence**: ⚡ Frequent `{c_rt}` · 📅 Daily `{c_day}` · 📆 Weekly `{c_wk}` · 🗓️ Monthly/Long `{}`",
                        active.len(),
                        c_mo + c_lt
                    ),
                    Locale::ZhCn => format!(
                        "**运行中 `{}` 项** · 已停用 `{disabled_count}` 项\n\
                         **按档位**：🟢 T0 零 Token `{t0}` · 🔵 T1 轻量 `{t1}` · 🟣 T2 强模型 `{t2}`{other_tier_part}\n\
                         **按周期**：⚡ 高频 `{c_rt}` · 📅 每日 `{c_day}` · 📆 每周 `{c_wk}` · 🗓️ 月/长期 `{}`",
                        active.len(),
                        c_mo + c_lt
                    ),
                });

                if issues.is_empty() {
                    desc.push_str(locale.pick(
                        "\n\n✅ **All healthy, 0 issues**",
                        "\n\n✅ **全盘健康，0 项异常**",
                    ));
                } else {
                    desc.push_str(&match locale {
                        Locale::En => format!("\n\n🚨 **Issues ({})**", issues.len()),
                        Locale::ZhCn => format!("\n\n🚨 **异常置顶（{} 项）**", issues.len()),
                    });
                    let issue_lines: Vec<String> = issues
                        .iter()
                        .map(|j| format_job_line(j, owner == "all", daemon, locale))
                        .collect();
                    append_bounded_lines(&mut desc, &issue_lines, 10, locale);
                }

                if owner == "all" {
                    let mut owner_parts = Vec::new();
                    for &k in &ordered_owners {
                        if let Some(&cnt) = by_owner.get(k) {
                            owner_parts.push(format!(
                                "{} `{cnt}`",
                                owner_display_label_in(k, daemon, locale)
                            ));
                        }
                    }
                    if !owner_parts.is_empty() {
                        desc.push_str(
                            locale.pick("\n\n**By assistant**\n", "\n\n**按助理分布**\n"),
                        );
                        desc.push_str(&owner_parts.join(" · "));
                    }
                } else {
                    desc.push_str(locale.pick("\n\n**Jobs**", "\n\n**任务明细**"));
                    let lines: Vec<String> = active
                        .iter()
                        .map(|j| format_job_line(j, false, daemon, locale))
                        .collect();
                    append_bounded_lines(&mut desc, &lines, 24, locale);
                }
                append_pending_wakes_block(&mut desc, &scoped_wakes, daemon, locale);
            }
            JobsView::Cadence => {
                for cad in [
                    JobCadence::Realtime,
                    JobCadence::Daily,
                    JobCadence::Weekly,
                    JobCadence::Monthly,
                    JobCadence::LongTerm,
                ] {
                    let group: Vec<String> = active
                        .iter()
                        .filter(|j| j.cadence == cad)
                        .map(|j| format_job_line(j, owner == "all", daemon, locale))
                        .collect();
                    if group.is_empty() {
                        continue;
                    }
                    if !desc.is_empty() {
                        desc.push_str("\n\n");
                    }
                    desc.push_str(&match locale {
                        Locale::En => format!("**{} ({})**", cad.heading_in(locale), group.len()),
                        Locale::ZhCn => {
                            format!("**{}（{}）**", cad.heading_in(locale), group.len())
                        }
                    });
                    let cap = if owner == "all" { 6 } else { 15 };
                    append_bounded_lines(&mut desc, &group, cap, locale);
                }
            }
            JobsView::Recent => {
                let mut sorted: Vec<&JobEntry> = active.clone();
                sorted.sort_by_key(|j| std::cmp::Reverse(j.last_run_epoch.unwrap_or(i64::MIN)));
                let lines: Vec<String> = sorted
                    .iter()
                    .map(|j| format_job_line(j, owner == "all", daemon, locale))
                    .collect();
                append_bounded_lines(&mut desc, &lines, 20, locale);
            }
            JobsView::Tier => {
                for tier in [JobTier::T0, JobTier::T1, JobTier::T2, JobTier::Other] {
                    let group: Vec<String> = active
                        .iter()
                        .filter(|j| j.tier == tier)
                        .map(|j| format_job_line(j, owner == "all", daemon, locale))
                        .collect();
                    if group.is_empty() {
                        continue;
                    }
                    if !desc.is_empty() {
                        desc.push_str("\n\n");
                    }
                    desc.push_str(&match locale {
                        Locale::En => format!("**{} ({})**", tier.heading_in(locale), group.len()),
                        Locale::ZhCn => {
                            format!("**{}（{}）**", tier.heading_in(locale), group.len())
                        }
                    });
                    let cap = if owner == "all" { 8 } else { 16 };
                    append_bounded_lines(&mut desc, &group, cap, locale);
                }
            }
            JobsView::Issues => {
                if issues.is_empty() {
                    desc.push_str(locale.pick(
                        "✅ **0 failed or blocked jobs in this filter!**",
                        "✅ **当前筛选范围 0 项失败或阻塞，全部健康！**",
                    ));
                } else {
                    desc.push_str(&match locale {
                        Locale::En => format!("🚨 **Open issues ({})**", issues.len()),
                        Locale::ZhCn => format!("🚨 **待关注异常（{} 项）**", issues.len()),
                    });
                    let lines: Vec<String> = issues
                        .iter()
                        .map(|j| format_job_line(j, owner == "all", daemon, locale))
                        .collect();
                    append_bounded_lines(&mut desc, &lines, 20, locale);
                }
            }
        }
    }

    let footer_text = if issues.is_empty() {
        locale.pick(
            "0-Token read-only dashboard · 🟢T0 🔵T1 🟣T2 · Chat to pause or edit",
            "0-Token 只读看板 · 🟢T0零Token 🔵T1轻量 🟣T2强模型 · 需停改请直接对话",
        )
    } else {
        locale.pick(
            "0-Token dashboard · Dispatch issues directly to their owner · 🟢T0 🔵T1 🟣T2",
            "0-Token 看板 · 异常项可一键派对应负责人排查 · 🟢T0 🔵T1 🟣T2",
        )
    };
    let embed = json!({
        "title": title,
        "color": color,
        "description": desc,
        "footer": {
            "text": footer_text
        }
    });

    // Row 1: Owner StringSelect (preserves active view in custom_id).
    let mut owner_counts: HashMap<&str, usize> = HashMap::new();
    let mut total_enabled = 0usize;
    for j in &snap.entries {
        if j.enabled {
            total_enabled += 1;
            *owner_counts.entry(j.owner.as_str()).or_insert(0) += 1;
        }
    }
    let mut select_options = vec![json!({
        "label": locale.pick("All Assistants", "全部助理（全盘）"),
        "value": "all",
        "description": match locale {
            Locale::En => format!("{total_enabled} active"),
            Locale::ZhCn => format!("运行中 {total_enabled} 项"),
        },
        "default": owner == "all"
    })];
    for &k in &ordered_owners {
        let cnt = owner_counts.get(k).copied().unwrap_or(0);
        if cnt == 0 && owner != k {
            continue;
        }
        select_options.push(json!({
            "label": owner_display_label_in(k, daemon, locale),
            "value": k,
            "description": match locale {
                Locale::En => format!("{cnt} active"),
                Locale::ZhCn => format!("运行中 {cnt} 项"),
            },
            "default": owner == k
        }));
    }

    // Row 2: 5 view/refresh buttons (preserve owner filter in custom_id).
    let btn = |target: JobsView, label: &str| {
        let style = if target == view { 1 } else { 2 };
        json!({
            "type": 2,
            "style": style,
            "label": label,
            "custom_id": format!("bb:jobs_view:{}:{owner}", target.as_str())
        })
    };
    let issues_label = if issues.is_empty() {
        locale.pick("🚨 Issues", "🚨 仅看异常").to_owned()
    } else {
        match locale {
            Locale::En => format!("🚨 Issues ({})", issues.len()),
            Locale::ZhCn => format!("🚨 异常({})", issues.len()),
        }
    };
    let mut component_rows = vec![
        json!({
            "type": 1,
            "components": [{
                "type": 3,
                "custom_id": format!("bb:jobs_owner:{}", view.as_str()),
                "placeholder": locale.pick("Filter jobs by assistant…", "按助理筛选定时任务…"),
                "options": select_options
            }]
        }),
        json!({
            "type": 1,
            "components": [
                btn(JobsView::Overview, locale.pick("📊 Overview", "📊 总览")),
                btn(JobsView::Cadence, locale.pick("⏱ Cadence", "⏱ 按周期")),
                btn(JobsView::Recent, locale.pick("🕒 Recent", "🕒 最近")),
                btn(JobsView::Tier, locale.pick("🏷 Tier", "🏷 按档位")),
                btn(JobsView::Issues, &issues_label),
            ]
        }),
    ];

    if !issues.is_empty() {
        let dispatch_options: Vec<Value> = issues
            .iter()
            .filter(|j| {
                !j.id.is_empty()
                    && j.id.len() <= 100
                    && j.id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            })
            .take(25)
            .map(|j| {
                let icon = if j.health == JobHealth::Failed {
                    "❌"
                } else {
                    "⚠️"
                };
                let label = truncate_chars(&format!("{icon} {}", j.title), 100);
                let description = truncate_chars(
                    &match locale {
                        Locale::En => format!(
                            "Assign to {} · {} · {}",
                            owner_display_label_in(&j.owner, daemon, locale),
                            j.last_status.as_deref().unwrap_or("ISSUE"),
                            j.last_time_short.as_deref().unwrap_or("pending")
                        ),
                        Locale::ZhCn => format!(
                            "派给 {} · {} · {}",
                            owner_display_label_in(&j.owner, daemon, locale),
                            j.last_status.as_deref().unwrap_or("ISSUE"),
                            j.last_time_short.as_deref().unwrap_or("待触发")
                        ),
                    },
                    100,
                );
                json!({
                    "label": label,
                    "value": j.id,
                    "description": description
                })
            })
            .collect();
        if !dispatch_options.is_empty() {
            component_rows.push(json!({
                "type": 1,
                "components": [{
                    "type": 3,
                    "custom_id": format!("bb:jobs_dispatch:{}:{owner}", view.as_str()),
                    "placeholder": locale.pick(
                        "🔧 Dispatch an issue to its owner…",
                        "🔧 一键派对应负责人排查异常任务…"
                    ),
                    "options": dispatch_options
                }]
            }));
        }
    }
    let components = Value::Array(component_rows);

    (embed, components)
}

pub const JOBS_PAGE_SIZE: usize = 10;

/// Build a Components V2 `/jobs` dashboard card backed by `PaginationStore`
/// whenever the active list exceeds `JOBS_PAGE_SIZE` items.
pub fn build_jobs_v2_panel_in(
    snap: &JobsSnapshot,
    view: JobsView,
    owner_filter: &str,
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
    pagination: Option<&super::pagination::PaginationStore>,
) -> Value {
    build_jobs_v2_panel_with_wakes_in(snap, view, owner_filter, daemon, locale, pagination, &[])
}

pub fn build_jobs_v2_panel_with_wakes_in(
    snap: &JobsSnapshot,
    view: JobsView,
    owner_filter: &str,
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
    pagination: Option<&super::pagination::PaginationStore>,
    pending_wakes: &[super::wake::WakeRecord],
) -> Value {
    build_jobs_v2_dashboard_in(
        snap,
        &[],
        "all",
        view,
        "all",
        owner_filter,
        crate::live_trace::now_epoch_secs(),
        daemon,
        locale,
        pagination,
        pending_wakes,
    )
}

/// Multi-node Components V2 `/jobs` dashboard supporting SameOwner node scope
/// switching, dual sub-filters (Cadence & Recent time windows), generic short
/// `engine` tags with 3-color tier dots, remote issue dispatch, and pagination.
#[allow(clippy::too_many_arguments)]
pub fn build_jobs_v2_dashboard_in(
    local_snap: &JobsSnapshot,
    remote_nodes: &[RemoteNodeJobs],
    node_scope_raw: &str,
    view: JobsView,
    subfilter_raw: &str,
    owner_filter: &str,
    now_epoch: i64,
    daemon: Option<&ValidatedDaemon>,
    locale: Locale,
    pagination: Option<&super::pagination::PaginationStore>,
    pending_wakes: &[super::wake::WakeRecord],
) -> Value {
    let has_remotes = !remote_nodes.is_empty();
    let node_scope = if !has_remotes || node_scope_raw.is_empty() {
        "all"
    } else if node_scope_raw == "all"
        || node_scope_raw == "local"
        || remote_nodes.iter().any(|n| n.node_id == node_scope_raw)
    {
        node_scope_raw
    } else {
        "all"
    };
    let owner = if owner_filter.is_empty() {
        "all"
    } else {
        owner_filter
    };
    let subfilter = match view {
        JobsView::Cadence => CadenceFilter::parse(subfilter_raw).as_str(),
        JobsView::Recent => RecentFilter::parse(subfilter_raw).as_str(),
        JobsView::Tier => TierFilter::parse(subfilter_raw).as_str(),
        _ => "all",
    };

    let include_local = node_scope == "all" || node_scope == "local";
    let mut scoped_entries: Vec<&JobEntry> = Vec::new();
    let mut disabled_total = 0usize;
    let mut source_missing = false;
    let mut offline_nodes: Vec<(&str, &str)> = Vec::new();
    let mut missing_nodes: Vec<&str> = Vec::new();
    let mut remote_wakes_total = 0usize;

    if include_local {
        if local_snap.source_missing {
            source_missing = true;
        } else {
            for j in &local_snap.entries {
                if j.enabled {
                    scoped_entries.push(j);
                } else {
                    disabled_total += 1;
                }
            }
        }
    }
    for rn in remote_nodes {
        if node_scope != "all" && node_scope != rn.node_id {
            continue;
        }
        if !rn.online {
            offline_nodes.push((
                rn.node_id.as_str(),
                rn.error.as_deref().unwrap_or("offline"),
            ));
            continue;
        }
        if rn.source_missing {
            missing_nodes.push(rn.node_id.as_str());
            continue;
        }
        disabled_total += rn.disabled_count;
        remote_wakes_total += rn.pending_wakes_count;
        for j in &rn.entries {
            if j.enabled {
                scoped_entries.push(j);
            }
        }
    }

    // Build owner options scoped to selected node(s).
    let mut owner_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut owner_labels: BTreeMap<String, String> = BTreeMap::new();
    for j in &scoped_entries {
        *owner_counts.entry(j.owner.clone()).or_insert(0) += 1;
        owner_labels.entry(j.owner.clone()).or_insert_with(|| {
            j.owner_label_override
                .clone()
                .unwrap_or_else(|| owner_display_label_in(&j.owner, daemon, locale))
        });
    }
    let total_node_active = scoped_entries.len();
    let owner = if owner != "all" && !owner_counts.contains_key(owner) {
        "all"
    } else {
        owner
    };
    let active: Vec<&JobEntry> = scoped_entries
        .into_iter()
        .filter(|j| owner == "all" || j.owner == owner)
        .collect();
    let (mut t0_count, mut t1_count, mut t2_count, mut t_other_count) =
        (0usize, 0usize, 0usize, 0usize);
    for j in &active {
        match j.tier {
            JobTier::T0 => t0_count += 1,
            JobTier::T1 => t1_count += 1,
            JobTier::T2 => t2_count += 1,
            JobTier::Other => t_other_count += 1,
        }
    }
    let show_node_tag = has_remotes && node_scope == "all";
    let show_owner_tag = owner == "all";

    let failed_count = active
        .iter()
        .filter(|j| j.health == JobHealth::Failed)
        .count();
    let blocked_count = active
        .iter()
        .filter(|j| j.health == JobHealth::Blocked)
        .count();
    let issues: Vec<&JobEntry> = active
        .iter()
        .copied()
        .filter(|j| j.health.is_issue())
        .collect();

    let color = if failed_count > 0
        || !offline_nodes.is_empty()
        || (include_local && node_scope == "local" && source_missing)
    {
        COLOR_RED
    } else if blocked_count > 0 {
        COLOR_AMBER
    } else {
        COLOR_GREEN
    };

    let node_title_label = match node_scope {
        "all" if has_remotes => locale.pick("All Nodes", "全部节点").to_owned(),
        "local" => locale.pick("Local Node", "本机").to_owned(),
        "all" => String::new(),
        other => format!("`{other}`"),
    };
    let owner_title_label = if owner == "all" {
        locale.pick("All", "全盘").to_owned()
    } else {
        owner_labels
            .get(owner)
            .cloned()
            .unwrap_or_else(|| owner_display_label_in(owner, daemon, locale))
    };
    let view_name = match (view, locale) {
        (JobsView::Overview, Locale::En) => "Overview",
        (JobsView::Cadence, Locale::En) => "Cadence",
        (JobsView::Recent, Locale::En) => "Recent",
        (JobsView::Tier, Locale::En) => "Tier",
        (JobsView::Issues, Locale::En) => "Issues",
        (JobsView::Overview, Locale::ZhCn) => "总览",
        (JobsView::Cadence, Locale::ZhCn) => "按频率",
        (JobsView::Recent, Locale::ZhCn) => "最近运行",
        (JobsView::Tier, Locale::ZhCn) => "按档位",
        (JobsView::Issues, Locale::ZhCn) => "异常项",
    };
    let scope_part = if node_title_label.is_empty() {
        owner_title_label
    } else if owner == "all" {
        node_title_label
    } else {
        format!("{node_title_label} · {owner_title_label}")
    };
    let title = match locale {
        Locale::En => format!("⏰ Scheduled Jobs · {scope_part} ({view_name})"),
        Locale::ZhCn => format!("⏰ 自动化任务看板 · {scope_part}（{view_name}）"),
    };

    let refresh_btn = json!({
        "type": 2,
        "style": 2,
        "label": locale.pick("🔄 Refresh", "🔄 刷新"),
        "custom_id": format!("bb:jobs_refresh:{}:{subfilter}:{node_scope}:{owner}", view.as_str())
    });

    let remote_node_labels: BTreeMap<String, String> = remote_nodes
        .iter()
        .map(|rn| {
            (
                rn.node_id.clone(),
                resolve_remote_node_label(daemon, &rn.node_id, rn.display_name.as_deref()),
            )
        })
        .collect();
    let format_line_with_friendly_node =
        |j: &JobEntry, show_owner_col: bool, show_node_col: bool| -> String {
            let base = format_job_line_with_node(j, show_owner_col, false, daemon, locale);
            if !show_node_col {
                return base;
            }
            let node_lbl = match j.node_id.as_deref() {
                Some(nid) => remote_node_labels
                    .get(nid)
                    .cloned()
                    .unwrap_or_else(|| resolve_remote_node_label(daemon, nid, None)),
                None => resolve_local_node_label(daemon, locale),
            };
            let engine_part = j
                .engine
                .as_deref()
                .map(|e| format!(" · `{e}`"))
                .unwrap_or_default();
            let marker = format!("{engine_part} · {}", j.cadence.short_label_in(locale));
            if let Some(pos) = base.find(&marker) {
                let mut out = String::with_capacity(base.len() + node_lbl.len() + 4);
                out.push_str(&base[..pos]);
                out.push_str(" · ");
                out.push_str(&node_lbl);
                out.push_str(&base[pos..]);
                out
            } else {
                format!("{base} · {node_lbl}")
            }
        };

    // Build interactive action rows (strictly <= 40 V2 components total).
    let mut rows: Vec<Value> = Vec::new();
    if has_remotes {
        let mut node_opts = Vec::new();
        let all_active_count = local_snap.entries.iter().filter(|j| j.enabled).count()
            + remote_nodes
                .iter()
                .filter(|n| n.online && !n.source_missing)
                .map(|n| n.entries.iter().filter(|j| j.enabled).count())
                .sum::<usize>();
        let local_active_count = local_snap.entries.iter().filter(|j| j.enabled).count();
        node_opts.push(json!({
            "label": locale.pick("🌐 All Nodes", "🌐 全部同主人节点"),
            "value": "all",
            "description": match locale {
                Locale::En => format!("{all_active_count} active across {} node(s)", remote_nodes.len() + 1),
                Locale::ZhCn => format!("共 {} 个节点 · 运行中 {all_active_count} 项", remote_nodes.len() + 1),
            },
            "default": node_scope == "all"
        }));
        node_opts.push(json!({
            "label": truncate_chars(&resolve_local_node_label(daemon, locale), 100),
            "value": "local",
            "description": if local_snap.source_missing {
                locale.pick("No jobs directory", "未配置任务目录").to_owned()
            } else {
                match locale {
                    Locale::En => format!("{local_active_count} active"),
                    Locale::ZhCn => format!("运行中 {local_active_count} 项"),
                }
            },
            "default": node_scope == "local"
        }));
        for rn in remote_nodes {
            if node_opts.len() >= 25 {
                break;
            }
            let desc = if !rn.online {
                locale.pick("Offline / timeout", "离线或超时").to_owned()
            } else if rn.source_missing {
                locale
                    .pick("No jobs directory", "未配置任务目录")
                    .to_owned()
            } else {
                let act = rn.entries.iter().filter(|j| j.enabled).count();
                let iss = rn
                    .entries
                    .iter()
                    .filter(|j| j.enabled && j.health.is_issue())
                    .count();
                match locale {
                    Locale::En => {
                        if iss > 0 {
                            format!("{act} active · {iss} issue(s)")
                        } else {
                            format!("{act} active")
                        }
                    }
                    Locale::ZhCn => {
                        if iss > 0 {
                            format!("运行中 {act} 项 · 异常 {iss} 项")
                        } else {
                            format!("运行中 {act} 项")
                        }
                    }
                }
            };
            let base_label = remote_node_labels
                .get(&rn.node_id)
                .cloned()
                .unwrap_or_else(|| {
                    resolve_remote_node_label(daemon, &rn.node_id, rn.display_name.as_deref())
                });
            let opt_label = if !rn.online {
                format!(
                    "🔴 {}",
                    crate::daemon_config::strip_default_node_icon(&base_label)
                )
            } else {
                base_label
            };
            node_opts.push(json!({
                "label": truncate_chars(&opt_label, 100),
                "value": rn.node_id,
                "description": truncate_chars(&desc, 100),
                "default": node_scope == rn.node_id
            }));
        }
        let node_cid = format!("bb:jobs_node:{}:{subfilter}:{owner}", view.as_str());
        if node_cid.len() <= 100 {
            rows.push(json!({
                "type": 1,
                "components": [{
                    "type": 3,
                    "custom_id": node_cid,
                    "placeholder": locale.pick("Switch node scope…", "切换节点范围…"),
                    "options": node_opts
                }]
            }));
        }
    }

    // Owner StringSelect.
    let mut owner_opts = vec![json!({
        "label": locale.pick("All Assistants", "全部助理（全盘）"),
        "value": "all",
        "description": match locale {
            Locale::En => format!("{total_node_active} active"),
            Locale::ZhCn => format!("运行中 {total_node_active} 项"),
        },
        "default": owner == "all"
    })];
    let mut ordered_keys: Vec<String> = owner_counts.keys().cloned().collect();
    ordered_keys.sort();
    for k in ordered_keys {
        if owner_opts.len() >= 25 {
            break;
        }
        let cnt = owner_counts.get(&k).copied().unwrap_or(0);
        let lbl = owner_labels
            .get(&k)
            .cloned()
            .unwrap_or_else(|| owner_display_label_in(&k, daemon, locale));
        owner_opts.push(json!({
            "label": truncate_chars(&lbl, 100),
            "value": k,
            "description": match locale {
                Locale::En => format!("{cnt} active"),
                Locale::ZhCn => format!("运行中 {cnt} 项"),
            },
            "default": owner == k
        }));
    }
    let owner_cid = format!("bb:jobs_owner:{}:{subfilter}:{node_scope}", view.as_str());
    if owner_cid.len() <= 100 {
        rows.push(json!({
            "type": 1,
            "components": [{
                "type": 3,
                "custom_id": owner_cid,
                "placeholder": locale.pick("Filter jobs by assistant…", "按助理筛选定时任务…"),
                "options": owner_opts
            }]
        }));
    }

    // 5 View buttons (Refresh lives in card header accessory).
    let view_btn = |target: JobsView, label: &str| {
        json!({
            "type": 2,
            "style": if target == view { 1 } else { 2 },
            "label": label,
            "custom_id": format!("bb:jobs_view:{}:{node_scope}:{owner}", target.as_str())
        })
    };
    let issues_label = if issues.is_empty() {
        locale.pick("🚨 Issues", "🚨 异常").to_owned()
    } else {
        match locale {
            Locale::En => format!("🚨 Issues ({})", issues.len()),
            Locale::ZhCn => format!("🚨 异常({})", issues.len()),
        }
    };
    rows.push(json!({
        "type": 1,
        "components": [
            view_btn(JobsView::Overview, locale.pick("📊 Overview", "📊 总览")),
            view_btn(JobsView::Cadence, locale.pick("⏱ Cadence", "⏱ 频率")),
            view_btn(JobsView::Recent, locale.pick("🕒 Recent", "🕒 最近")),
            view_btn(JobsView::Tier, locale.pick("🏷 Tier", "🏷 档位")),
            view_btn(JobsView::Issues, &issues_label),
        ]
    }));

    // Dual secondary sub-filter rows (Cadence & Recent).
    if view == JobsView::Cadence {
        let cf = CadenceFilter::parse(subfilter);
        let btns: Vec<Value> = [
            CadenceFilter::All,
            CadenceFilter::Realtime,
            CadenceFilter::Daily,
            CadenceFilter::Weekly,
            CadenceFilter::MonthlyLong,
        ]
        .into_iter()
        .map(|item| {
            json!({
                "type": 2,
                "style": if item == cf { 1 } else { 2 },
                "label": item.label_in(locale),
                "custom_id": format!("bb:jobs_sub:cadence:{}:{node_scope}:{owner}", item.as_str())
            })
        })
        .collect();
        rows.push(json!({ "type": 1, "components": btns }));
    } else if view == JobsView::Recent {
        let rf = RecentFilter::parse(subfilter);
        let btns: Vec<Value> = [
            RecentFilter::All,
            RecentFilter::Today,
            RecentFilter::ThreeDays,
            RecentFilter::Week,
            RecentFilter::Older,
        ]
        .into_iter()
        .map(|item| {
            json!({
                "type": 2,
                "style": if item == rf { 1 } else { 2 },
                "label": item.label_in(locale),
                "custom_id": format!("bb:jobs_sub:recent:{}:{node_scope}:{owner}", item.as_str())
            })
        })
        .collect();
        rows.push(json!({ "type": 1, "components": btns }));
    } else if view == JobsView::Tier {
        let tf = TierFilter::parse(subfilter);
        let mut items = vec![
            (TierFilter::All, active.len()),
            (TierFilter::T0, t0_count),
            (TierFilter::T1, t1_count),
            (TierFilter::T2, t2_count),
        ];
        if t_other_count > 0 || tf == TierFilter::Other {
            items.push((TierFilter::Other, t_other_count));
        }
        let btns: Vec<Value> = items
            .into_iter()
            .map(|(item, cnt)| {
                json!({
                    "type": 2,
                    "style": if item == tf { 1 } else { 2 },
                    "label": item.button_label_in(cnt, locale),
                    "custom_id": format!("bb:jobs_sub:tier:{}:{node_scope}:{owner}", item.as_str())
                })
            })
            .collect();
        rows.push(json!({ "type": 1, "components": btns }));
    }

    // Issue Dispatch Select (local `<job_id>` + remote `<node_id>:<job_id>`).
    if !issues.is_empty() {
        let dispatch_cid = format!(
            "bb:jobs_dispatch:{}:{subfilter}:{node_scope}:{owner}",
            view.as_str()
        );
        if dispatch_cid.len() <= 100 {
            let dispatch_options: Vec<Value> = issues
                .iter()
                .filter(|j| {
                    !j.id.is_empty()
                        && j.id.len() <= 100
                        && j.id
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
                })
                .take(25)
                .filter_map(|j| {
                    let val = match j.node_id.as_deref() {
                        Some(nid) => format!("{nid}:{}", j.id),
                        None => j.id.clone(),
                    };
                    if val.len() > 100 {
                        return None;
                    }
                    let icon = if j.health == JobHealth::Failed {
                        "❌"
                    } else {
                        "⚠️"
                    };
                    let owner_lbl = j
                        .owner_label_override
                        .clone()
                        .unwrap_or_else(|| owner_display_label_in(&j.owner, daemon, locale));
                    let node_desc_prefix = if let Some(nid) = j.node_id.as_deref() {
                        let node_lbl = remote_node_labels
                            .get(nid)
                            .cloned()
                            .unwrap_or_else(|| resolve_remote_node_label(daemon, nid, None));
                        format!("{node_lbl} · ")
                    } else if !remote_nodes.is_empty() && node_scope == "all" {
                        format!("{} · ", resolve_local_node_label(daemon, locale))
                    } else {
                        String::new()
                    };
                    let label = truncate_chars(&format!("{icon} {}", j.title), 100);
                    let description = truncate_chars(
                        &match locale {
                            Locale::En => format!(
                                "{node_desc_prefix}Assign to {owner_lbl} · {} · {}",
                                j.last_status.as_deref().unwrap_or("ISSUE"),
                                j.last_time_short.as_deref().unwrap_or("pending")
                            ),
                            Locale::ZhCn => format!(
                                "{node_desc_prefix}派给 {owner_lbl} · {} · {}",
                                j.last_status.as_deref().unwrap_or("ISSUE"),
                                j.last_time_short.as_deref().unwrap_or("待触发")
                            ),
                        },
                        100,
                    );
                    Some(json!({
                        "label": label,
                        "value": val,
                        "description": description
                    }))
                })
                .collect();
            if !dispatch_options.is_empty() {
                rows.push(json!({
                    "type": 1,
                    "components": [{
                        "type": 3,
                        "custom_id": dispatch_cid,
                        "placeholder": locale.pick(
                            "🔧 Dispatch an issue to its owner…",
                            "🔧 一键派对应负责人排查异常任务…"
                        ),
                        "options": dispatch_options
                    }]
                }));
            }
        }
    }

    let footer = if issues.is_empty() {
        locale.pick(
            "0-Token read-only dashboard · 🟢T0 🔵T1 🟣T2 · Chat to pause or edit",
            "0-Token 只读看板 · 🟢T0零Token 🔵T1轻量 🟣T2强模型 · 需停改请直接对话",
        )
    } else {
        locale.pick(
            "0-Token dashboard · Dispatch issues to their owner · 🟢T0 🔵T1 🟣T2",
            "0-Token 看板 · 异常项可一键派对应负责人排查 · 🟢T0 🔵T1 🟣T2",
        )
    };

    // Offline / missing notes banner when relevant.
    let mut status_notes: Vec<String> = Vec::new();
    for (nid, err) in &offline_nodes {
        let lbl = remote_node_labels
            .get(*nid)
            .cloned()
            .unwrap_or_else(|| resolve_remote_node_label(daemon, nid, None));
        let lbl_bare = crate::daemon_config::strip_default_node_icon(&lbl);
        status_notes.push(match locale {
            Locale::En => format!("🔴 {lbl_bare} offline/timeout (`{err}`)"),
            Locale::ZhCn => format!("🔴 {lbl_bare} 离线或超时（`{err}`）"),
        });
    }
    for nid in &missing_nodes {
        let lbl = remote_node_labels
            .get(*nid)
            .cloned()
            .unwrap_or_else(|| resolve_remote_node_label(daemon, nid, None));
        status_notes.push(match locale {
            Locale::En => format!("⚪ {lbl} has no scheduler directory configured"),
            Locale::ZhCn => format!("⚪ {lbl} 未配置调度任务目录"),
        });
    }

    let (header_block, paged_lines): (Option<String>, Vec<String>) = if active.is_empty() {
        let mut msg = if source_missing && remote_nodes.is_empty() {
            locale
                .pick(
                    "⚪ Jobs directory not found (configure `quota.jobs_dir` in `daemon.json` or set `BATONBIRD_JOBS_DIR`).",
                    "⚪ 未找到定时任务目录（请在 daemon.json 配置 quota.jobs_dir 或设置 BATONBIRD_JOBS_DIR）。",
                )
                .to_owned()
        } else {
            match locale {
                Locale::En => format!("No active jobs in this filter ({disabled_total} disabled)."),
                Locale::ZhCn => {
                    format!("当前筛选范围暂无运行中任务（已停用 {disabled_total} 项）。")
                }
            }
        };
        if !status_notes.is_empty() {
            msg.push_str("\n\n");
            msg.push_str(&status_notes.join("\n"));
        }
        if view == JobsView::Overview && include_local {
            let scoped_wakes = filter_pending_wakes(pending_wakes, owner);
            append_pending_wakes_block(&mut msg, &scoped_wakes, daemon, locale);
        }
        (Some(msg), Vec::new())
    } else {
        match view {
            JobsView::Overview => {
                let (mut c_rt, mut c_day, mut c_wk, mut c_mo) = (0usize, 0usize, 0usize, 0usize);
                let mut by_owner: BTreeMap<String, usize> = BTreeMap::new();
                for j in &active {
                    match j.cadence {
                        JobCadence::Realtime => c_rt += 1,
                        JobCadence::Daily => c_day += 1,
                        JobCadence::Weekly => c_wk += 1,
                        JobCadence::Monthly | JobCadence::LongTerm => c_mo += 1,
                    }
                    *by_owner.entry(j.owner.clone()).or_insert(0) += 1;
                }
                let other_tier_part = if t_other_count > 0 {
                    match locale {
                        Locale::En => format!(" · ⚪ Other `{t_other_count}`"),
                        Locale::ZhCn => format!(" · ⚪ 其他 `{t_other_count}`"),
                    }
                } else {
                    String::new()
                };
                let mut hdr = match locale {
                    Locale::En => format!(
                        "**Active `{}`** · Disabled `{disabled_total}`\n\
                         **By tier**: 🟢 T0 `{t0_count}` · 🔵 T1 `{t1_count}` · 🟣 T2 `{t2_count}`{other_tier_part}\n\
                         **By cadence**: ⚡ Frequent `{c_rt}` · 📅 Daily `{c_day}` · 📆 Weekly `{c_wk}` · 🗓️ Mo/Long `{c_mo}`",
                        active.len()
                    ),
                    Locale::ZhCn => format!(
                        "**运行中 `{}` 项** · 已停用 `{disabled_total}` 项\n\
                         **按档位**：🟢 T0 零 Token `{t0_count}` · 🔵 T1 轻量 `{t1_count}` · 🟣 T2 强模型 `{t2_count}`{other_tier_part}\n\
                         **按频率**：⚡ 高频 `{c_rt}` · 📅 每日 `{c_day}` · 📆 每周 `{c_wk}` · 🗓️ 月/长期 `{c_mo}`",
                        active.len()
                    ),
                };
                if !status_notes.is_empty() {
                    hdr.push_str("\n\n");
                    hdr.push_str(&status_notes.join("\n"));
                }
                if issues.is_empty() {
                    hdr.push_str(locale.pick(
                        "\n\n✅ **All healthy, 0 issues**",
                        "\n\n✅ **全盘健康，0 项异常**",
                    ));
                } else {
                    hdr.push_str(&match locale {
                        Locale::En => format!("\n\n🚨 **Issues ({})**", issues.len()),
                        Locale::ZhCn => format!("\n\n🚨 **异常置顶（{} 项）**", issues.len()),
                    });
                    let issue_lines: Vec<String> = issues
                        .iter()
                        .map(|j| format_line_with_friendly_node(j, show_owner_tag, show_node_tag))
                        .collect();
                    append_bounded_lines(&mut hdr, &issue_lines, 10, locale);
                }
                if owner == "all" {
                    let parts: Vec<String> = by_owner
                        .iter()
                        .map(|(k, cnt)| {
                            let lbl = owner_labels
                                .get(k)
                                .cloned()
                                .unwrap_or_else(|| owner_display_label_in(k, daemon, locale));
                            format!("{lbl} `{cnt}`")
                        })
                        .collect();
                    if !parts.is_empty() {
                        hdr.push_str(locale.pick("\n\n**By assistant**\n", "\n\n**按助理分布**\n"));
                        hdr.push_str(&parts.join(" · "));
                    }
                    if has_remotes && node_scope == "all" {
                        let mut node_parts = Vec::new();
                        if include_local && !local_snap.source_missing {
                            let lc = local_snap.entries.iter().filter(|j| j.enabled).count();
                            let l_lbl = resolve_local_node_label(daemon, locale);
                            node_parts.push(format!("{l_lbl} `{lc}`"));
                        }
                        for rn in remote_nodes {
                            if rn.online && !rn.source_missing {
                                let rc = rn.entries.iter().filter(|j| j.enabled).count();
                                let r_lbl = remote_node_labels
                                    .get(&rn.node_id)
                                    .cloned()
                                    .unwrap_or_else(|| {
                                        resolve_remote_node_label(
                                            daemon,
                                            &rn.node_id,
                                            rn.display_name.as_deref(),
                                        )
                                    });
                                node_parts.push(format!("{r_lbl} `{rc}`"));
                            }
                        }
                        if !node_parts.is_empty() {
                            hdr.push_str(locale.pick("\n\n**By node**\n", "\n\n**按节点分布**\n"));
                            hdr.push_str(&node_parts.join(" · "));
                        }
                    }
                    if include_local {
                        let scoped_wakes = filter_pending_wakes(pending_wakes, owner);
                        append_pending_wakes_block(&mut hdr, &scoped_wakes, daemon, locale);
                    }
                    if remote_wakes_total > 0 {
                        hdr.push_str(&match locale {
                            Locale::En => {
                                format!("\n-# Remote pending wakes: `{remote_wakes_total}`")
                            }
                            Locale::ZhCn => {
                                format!("\n-# 远端节点待触发唤醒：`{remote_wakes_total}`")
                            }
                        });
                    }
                    (Some(hdr), Vec::new())
                } else {
                    if include_local {
                        let scoped_wakes = filter_pending_wakes(pending_wakes, owner);
                        append_pending_wakes_block(&mut hdr, &scoped_wakes, daemon, locale);
                    }
                    let lines: Vec<String> = active
                        .iter()
                        .map(|j| format_line_with_friendly_node(j, false, show_node_tag))
                        .collect();
                    (Some(hdr), lines)
                }
            }
            JobsView::Cadence => {
                let cf = CadenceFilter::parse(subfilter);
                let mut lines = Vec::new();
                for cad in [
                    JobCadence::Realtime,
                    JobCadence::Daily,
                    JobCadence::Weekly,
                    JobCadence::Monthly,
                    JobCadence::LongTerm,
                ] {
                    if !cf.matches(cad) {
                        continue;
                    }
                    let group: Vec<&JobEntry> = active
                        .iter()
                        .copied()
                        .filter(|j| j.cadence == cad)
                        .collect();
                    if group.is_empty() {
                        continue;
                    }
                    if cf == CadenceFilter::All {
                        lines.push(match locale {
                            Locale::En => {
                                format!("**{} ({})**", cad.heading_in(locale), group.len())
                            }
                            Locale::ZhCn => {
                                format!("**{}（{}）**", cad.heading_in(locale), group.len())
                            }
                        });
                    }
                    for j in group {
                        lines.push(format_line_with_friendly_node(
                            j,
                            show_owner_tag,
                            show_node_tag,
                        ));
                    }
                }
                let hdr = if lines.is_empty() {
                    let mut msg = locale
                        .pick(
                            "No active jobs match this cadence filter.",
                            "当前频率筛选下暂无运行中任务。",
                        )
                        .to_owned();
                    if !status_notes.is_empty() {
                        msg.push_str("\n\n");
                        msg.push_str(&status_notes.join("\n"));
                    }
                    Some(msg)
                } else if cf != CadenceFilter::All {
                    let mut h = match locale {
                        Locale::En => {
                            format!("**{} · `{}` job(s)**", cf.heading_in(locale), lines.len())
                        }
                        Locale::ZhCn => {
                            format!("**{} · `{}` 项**", cf.heading_in(locale), lines.len())
                        }
                    };
                    if !status_notes.is_empty() {
                        h.push('\n');
                        h.push_str(&status_notes.join("\n"));
                    }
                    Some(h)
                } else if !status_notes.is_empty() {
                    Some(status_notes.join("\n"))
                } else {
                    None
                };
                (hdr, lines)
            }
            JobsView::Recent => {
                let rf = RecentFilter::parse(subfilter);
                let mut filtered: Vec<&JobEntry> = active
                    .iter()
                    .copied()
                    .filter(|j| rf.matches(j.last_run_epoch, now_epoch))
                    .collect();
                filtered.sort_by_key(|j| std::cmp::Reverse(j.last_run_epoch.unwrap_or(i64::MIN)));
                let lines: Vec<String> = filtered
                    .iter()
                    .map(|j| format_line_with_friendly_node(j, show_owner_tag, show_node_tag))
                    .collect();
                let hdr = if lines.is_empty() {
                    Some(
                        locale
                            .pick(
                                "No active jobs ran in this time window.",
                                "该时间窗口内暂无任务运行记录。",
                            )
                            .to_owned(),
                    )
                } else {
                    let mut h = match locale {
                        Locale::En => format!(
                            "**{} · `{}` job(s)** (newest first)",
                            rf.label_in(locale),
                            filtered.len()
                        ),
                        Locale::ZhCn => format!(
                            "**{} · `{}` 项**（按最近运行倒序）",
                            rf.label_in(locale),
                            filtered.len()
                        ),
                    };
                    if !status_notes.is_empty() {
                        h.push('\n');
                        h.push_str(&status_notes.join("\n"));
                    }
                    Some(h)
                };
                (hdr, lines)
            }
            JobsView::Tier => {
                let tf = TierFilter::parse(subfilter);
                if let Some(target) = tf.target_tier() {
                    let lines: Vec<String> = active
                        .iter()
                        .copied()
                        .filter(|j| j.tier == target)
                        .map(|j| {
                            format_job_line_with_node(
                                j,
                                show_owner_tag,
                                show_node_tag,
                                daemon,
                                locale,
                            )
                        })
                        .collect();
                    let hdr = if lines.is_empty() {
                        let mut msg = locale
                            .pick(
                                "No active jobs match this tier filter.",
                                "当前档位筛选下暂无运行中任务。",
                            )
                            .to_owned();
                        if !status_notes.is_empty() {
                            msg.push_str("\n\n");
                            msg.push_str(&status_notes.join("\n"));
                        }
                        Some(msg)
                    } else {
                        let mut h = match locale {
                            Locale::En => format!(
                                "**{} · `{}` job(s)**",
                                target.heading_in(locale),
                                lines.len()
                            ),
                            Locale::ZhCn => {
                                format!("**{} · `{}` 项**", target.heading_in(locale), lines.len())
                            }
                        };
                        if !status_notes.is_empty() {
                            h.push('\n');
                            h.push_str(&status_notes.join("\n"));
                        }
                        Some(h)
                    };
                    (hdr, lines)
                } else {
                    let mut lines = Vec::new();
                    for tier in [JobTier::T0, JobTier::T1, JobTier::T2, JobTier::Other] {
                        let group: Vec<&JobEntry> =
                            active.iter().copied().filter(|j| j.tier == tier).collect();
                        if group.is_empty() {
                            continue;
                        }
                        lines.push(match locale {
                            Locale::En => {
                                format!("**{} ({})**", tier.heading_in(locale), group.len())
                            }
                            Locale::ZhCn => {
                                format!("**{}（{}）**", tier.heading_in(locale), group.len())
                            }
                        });
                        for j in group {
                            lines.push(format_line_with_friendly_node(
                                j,
                                show_owner_tag,
                                show_node_tag,
                            ));
                        }
                    }
                    let hdr = (!status_notes.is_empty()).then(|| status_notes.join("\n"));
                    (hdr, lines)
                }
            }
            JobsView::Issues => {
                if issues.is_empty() {
                    let mut msg = locale
                        .pick(
                            "✅ **0 failed or blocked jobs in this filter!**",
                            "✅ **当前筛选范围 0 项失败或阻塞，全部健康！**",
                        )
                        .to_owned();
                    if !status_notes.is_empty() {
                        msg.push_str("\n\n");
                        msg.push_str(&status_notes.join("\n"));
                    }
                    (Some(msg), Vec::new())
                } else {
                    let mut h = match locale {
                        Locale::En => format!("🚨 **Open issues ({})**", issues.len()),
                        Locale::ZhCn => format!("🚨 **待关注异常（{} 项）**", issues.len()),
                    };
                    if !status_notes.is_empty() {
                        h.push('\n');
                        h.push_str(&status_notes.join("\n"));
                    }
                    let lines: Vec<String> = issues
                        .iter()
                        .map(|j| {
                            format_job_line_with_node(
                                j,
                                show_owner_tag,
                                show_node_tag,
                                daemon,
                                locale,
                            )
                        })
                        .collect();
                    (Some(h), lines)
                }
            }
        }
    };

    if let Some(store) = pagination
        && paged_lines.len() > JOBS_PAGE_SIZE
    {
        let session = super::pagination::PagedCardSession::new(
            "jobs",
            title.clone(),
            color,
            header_block.clone(),
            paged_lines.clone(),
            JOBS_PAGE_SIZE,
            Some(footer.to_owned()),
            rows.clone(),
            locale,
        )
        .with_header_accessory(Some(refresh_btn.clone()));
        let token = store.register(session);
        if let Some(card) = store.render_page("jobs", &token, 1) {
            return card;
        }
    }

    let mut body_parts = Vec::new();
    if let Some(ref hdr) = header_block
        && !hdr.trim().is_empty()
    {
        body_parts.push(hdr.trim().to_owned());
    }
    if !paged_lines.is_empty() {
        let mut list_buf = String::new();
        append_bounded_lines(&mut list_buf, &paged_lines, 30, locale);
        if !list_buf.is_empty() {
            body_parts.push(list_buf);
        }
    }
    crate::components_v2::card_container_v2(
        color,
        None,
        &title,
        &body_parts.join("\n\n"),
        Some(refresh_btn),
        Vec::new(),
        Some(footer),
        &rows,
    )
}

/// Append sanitized read-only `SameOwner` remote node job summaries onto a `/jobs`
/// Components V2 card without modifying single-node output when `remote_jobs` is empty.
pub fn append_remote_jobs_sections_to_v2(
    mut v2: Value,
    remote_jobs: &[(String, std::result::Result<Value, String>)],
    locale: Locale,
) -> Value {
    if remote_jobs.is_empty() {
        return v2;
    }
    let mut lines = Vec::new();
    for (node_id, res) in remote_jobs {
        match res {
            Ok(body) => {
                let raw_disp = body["display_name"].as_str();
                let node_lbl = crate::daemon_config::format_node_display_label(raw_disp, node_id);
                let node_hdr = crate::daemon_config::format_bold_node_heading(&node_lbl);
                if body["source_missing"] == true {
                    lines.push(match locale {
                        Locale::En => {
                            format!("{node_hdr} · ⚪ no scheduler directory configured")
                        }
                        Locale::ZhCn => {
                            format!("{node_hdr} · ⚪ 未配置调度任务目录")
                        }
                    });
                    continue;
                }
                let active = body["active_count"].as_u64().unwrap_or(0);
                let disabled = body["disabled_count"].as_u64().unwrap_or(0);
                let failed = body["failed_count"].as_u64().unwrap_or(0);
                let blocked = body["blocked_count"].as_u64().unwrap_or(0);
                let wakes = body["pending_wakes_count"].as_u64().unwrap_or(0);
                let dot = if failed > 0 {
                    "🔴"
                } else if blocked > 0 {
                    "⚠️"
                } else {
                    "🟢"
                };
                let mut hdr = match locale {
                    Locale::En => format!(
                        "{dot} {node_hdr} · active `{active}` · disabled `{disabled}` · failed `{failed}` · blocked `{blocked}`"
                    ),
                    Locale::ZhCn => format!(
                        "{dot} {node_hdr} · 运行中 `{active}` · 停用 `{disabled}` · 失败 `{failed}` · 阻塞 `{blocked}`"
                    ),
                };
                if wakes > 0 {
                    hdr.push_str(&match locale {
                        Locale::En => format!(" · wakes `{wakes}`"),
                        Locale::ZhCn => format!(" · 唤醒 `{wakes}`"),
                    });
                }
                lines.push(hdr);
                if let Some(issues) = body["issue_lines"].as_array() {
                    for line in issues.iter().take(4).filter_map(Value::as_str) {
                        lines.push(format!("  {line}"));
                    }
                }
            }
            Err(err) => {
                lines.push(match locale {
                    Locale::En => format!("🔴 **Node `{node_id}`** · offline/timeout (`{err}`)"),
                    Locale::ZhCn => format!("🔴 **节点 `{node_id}`** · 离线或超时（`{err}`）"),
                });
            }
        }
    }
    if let Some(top) = v2.as_array_mut()
        && let Some(container) = top.iter_mut().find(|v| v["type"].as_u64() == Some(17))
        && let Some(inner) = container
            .get_mut("components")
            .and_then(Value::as_array_mut)
    {
        let insert_idx = inner
            .iter()
            .position(|item| {
                item["type"] == 1
                    || item
                        .get("content")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.starts_with("-# "))
            })
            .unwrap_or(inner.len());
        let block = crate::components_v2::text_display(lines.join("\n"));
        inner.insert(insert_idx, crate::components_v2::separator(true));
        inner.insert(insert_idx + 1, block);
    }
    v2
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_cadence_nature_and_renders_colored_jobs_panel() {
        assert_eq!(
            JobCadence::classify("*/5 17-22 * * 1-5"),
            JobCadence::Realtime
        );
        assert_eq!(JobCadence::classify("23 9 * * *"), JobCadence::Daily);
        assert_eq!(JobCadence::classify("0 10 * * 6"), JobCadence::Weekly);
        assert_eq!(JobCadence::classify("30 9 1 * *"), JobCadence::Monthly);
        assert_eq!(JobCadence::classify("0 19 3 1 *"), JobCadence::LongTerm);

        let dir = std::env::temp_dir().join(format!("batonbird-jobs-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("jobs")).unwrap();
        fs::create_dir_all(dir.join("state")).unwrap();
        fs::write(
            dir.join("jobs/lead-main.json"),
            r#"{"owner":"lead-main","jobs":[
                {"id":"lead-main-morning-brief","owner":"lead-main","title":"每日早报（全源汇总）","tier":"T1","cron":"23 9 * * *","enabled":true},
                {"id":"lead-main-milestone-reminder","owner":"lead-main","title":"项目里程碑提醒","tier":"T0","cron":"0 19 3 1 *","enabled":true}
            ]}"#,
        )
        .unwrap();
        fs::write(
            dir.join("jobs/lead-work.json"),
            r#"{"owner":"lead-work","jobs":[
                {"id":"ops-bug-watch","owner":"lead-work","title":"研发缺陷监控","tier":"T0","cron":"12 9-21/2 * * 1-5","enabled":true},
                {"id":"ops-disabled","owner":"lead-work","title":"停用任务","tier":"T0","cron":"0 9 * * *","enabled":false}
            ]}"#,
        )
        .unwrap();
        fs::write(
            dir.join("state/last-run.json"),
            r#"{
                "lead-main-morning-brief":{"timestamp":"2026-12-25 09:34:07+08:00","status":"REPORT","rc":0,"log":"/tmp/logs/morning.log"},
                "ops-bug-watch":{"timestamp":"2026-12-25 21:12:00+08:00","status":"BLOCKED","rc":0,"log":"/tmp/logs/bug.log"}
            }"#,
        )
        .unwrap();

        let snap = load_jobs_snapshot(Some(&dir));
        let _ = fs::remove_dir_all(&dir);
        assert!(!snap.source_missing);
        assert_eq!(snap.entries.len(), 4);

        let watch = snap
            .entries
            .iter()
            .find(|j| j.id == "ops-bug-watch")
            .unwrap();
        assert_eq!(
            watch.last_timestamp.as_deref(),
            Some("2026-12-25 21:12:00+08:00")
        );
        assert_eq!(watch.last_rc, Some(0));
        assert_eq!(watch.last_log.as_deref(), Some("/tmp/logs/bug.log"));
        let prompt = build_job_troubleshoot_prompt(watch);
        assert!(prompt.contains("ops-bug-watch"));
        assert!(prompt.contains("研发缺陷监控"));
        assert!(prompt.contains("BLOCKED"));
        assert!(prompt.contains("2026-12-25 21:12:00+08:00"));
        assert!(prompt.contains("/tmp/logs/bug.log"));

        let (embed, comps) = build_jobs_panel(&snap, JobsView::Overview, "all", None);
        assert_eq!(embed["color"].as_u64(), Some(u64::from(COLOR_AMBER)));
        let desc = embed["description"].as_str().unwrap();
        assert!(desc.contains("运行中 `3` 项"));
        assert!(desc.contains("异常置顶（1 项）"));
        assert!(desc.contains("研发缺陷监控"));
        let rows = comps.as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[2]["components"][0]["custom_id"],
            "bb:jobs_dispatch:overview:all"
        );
        assert_eq!(
            rows[2]["components"][0]["options"][0]["value"],
            "ops-bug-watch"
        );

        let (cad_embed, cad_comps) = build_jobs_panel(&snap, JobsView::Cadence, "lead-main", None);
        let cad_desc = cad_embed["description"].as_str().unwrap();
        assert!(cad_desc.contains("`简报`"));
        assert!(cad_desc.contains("`提醒`"));
        assert!(cad_desc.contains("项目里程碑提醒"));
        // No issues under `lead-main`, so row 3 (dispatch select) must be omitted.
        assert_eq!(cad_comps.as_array().unwrap().len(), 2);
    }

    #[test]
    fn jobs_v2_panel_paginates_long_lists_without_truncation() {
        let entries: Vec<JobEntry> = (1..=25)
            .map(|i| JobEntry {
                id: format!("job-{i:02}"),
                owner: "lead-main".to_owned(),
                title: format!("Task {i:02}"),
                tier: JobTier::T0,
                engine: Some("local-script".to_owned()),
                cadence: JobCadence::Daily,
                nature: JobNature::Watch,
                enabled: true,
                cron: "0 9 * * *".to_owned(),
                last_status: Some("OK".to_owned()),
                last_timestamp: None,
                last_time_short: Some("12-25 09:00".to_owned()),
                last_run_epoch: Some(1_800_000_000),
                last_rc: Some(0),
                last_log: None,
                health: JobHealth::Ok,
                node_id: None,
                owner_label_override: None,
            })
            .collect();
        let snap = JobsSnapshot {
            entries,
            source_missing: false,
        };
        let store = super::super::pagination::PaginationStore::new();
        let v2 = build_jobs_v2_panel_in(
            &snap,
            JobsView::Overview,
            "lead-main",
            None,
            Locale::En,
            Some(&store),
        );
        let container_children = v2[0]["components"].as_array().unwrap();
        // Header is now Section (9) with header accessory Refresh button; body is TextDisplay inside Section or directly after.
        let body = container_children[0]["components"][0]["content"]
            .as_str()
            .unwrap();
        assert!(body.contains("Task 01"), "body={body}");
        assert!(body.contains("Task 10"), "body={body}");
        assert!(!body.contains("Task 11"), "body={body}");

        let nav_row = container_children.last().unwrap()["components"]
            .as_array()
            .unwrap();
        assert_eq!(nav_row[1]["label"], "Page 1/3");
        let next_cid = nav_row[2]["custom_id"].as_str().unwrap();
        let token = next_cid.split(':').nth(3).unwrap();

        let page3 = store.render_page("jobs", token, 3).unwrap();
        let body3 = page3[0]["components"][0]["components"][0]["content"]
            .as_str()
            .unwrap();
        assert!(body3.contains("Task 21"), "body3={body3}");
        assert!(body3.contains("Task 25"), "body3={body3}");
        assert!(!body3.contains("Task 20"), "body3={body3}");
    }

    #[test]
    fn jobs_dashboard_supports_multi_node_dual_subfilters_engine_tags_and_budget() {
        let now = 1_800_000_000i64;
        let local_snap = JobsSnapshot {
            entries: vec![
                JobEntry {
                    id: "loc-rt".to_owned(),
                    owner: "bot-a".to_owned(),
                    title: "Local Watcher".to_owned(),
                    tier: JobTier::T0,
                    engine: Some("local-script".to_owned()),
                    cadence: JobCadence::Realtime,
                    nature: JobNature::Watch,
                    enabled: true,
                    cron: "*/5 * * * *".to_owned(),
                    last_status: Some("OK".to_owned()),
                    last_timestamp: None,
                    last_time_short: Some("12-30 09:00".to_owned()),
                    last_run_epoch: Some(now - 3600),
                    last_rc: Some(0),
                    last_log: None,
                    health: JobHealth::Ok,
                    node_id: None,
                    owner_label_override: None,
                },
                JobEntry {
                    id: "loc-wk".to_owned(),
                    owner: "bot-a".to_owned(),
                    title: "Weekly Digest".to_owned(),
                    tier: JobTier::T1,
                    engine: Some("lite-cli".to_owned()),
                    cadence: JobCadence::Weekly,
                    nature: JobNature::Brief,
                    enabled: true,
                    cron: "0 9 * * 1".to_owned(),
                    last_status: Some("OK".to_owned()),
                    last_timestamp: None,
                    last_time_short: Some("12-25 09:00".to_owned()),
                    last_run_epoch: Some(now - 5 * 24 * 3600),
                    last_rc: Some(0),
                    last_log: None,
                    health: JobHealth::Ok,
                    node_id: None,
                    owner_label_override: None,
                },
            ],
            source_missing: false,
        };
        let remote = parse_remote_node_jobs(
            "node-b",
            &Ok(json!({
                "ok": true,
                "source_missing": false,
                "disabled_count": 1,
                "pending_wakes_count": 2,
                "entries": [{
                    "id": "rem-err",
                    "owner": "worker-b",
                    "owner_label": "Worker B",
                    "title": "Remote Sync",
                    "tier": "T1",
                    "engine": "custom-cli",
                    "cron": "0 8 * * *",
                    "enabled": true,
                    "last_status": "FAILED",
                    "last_time_short": "12-30 08:00",
                    "last_run_epoch": now - 2 * 24 * 3600,
                    "health": "failed"
                }]
            })),
        );
        let store = super::super::pagination::PaginationStore::new();

        // Cadence view filtered to weekly hides realtime & daily items.
        let cad = build_jobs_v2_dashboard_in(
            &local_snap,
            std::slice::from_ref(&remote),
            "all",
            JobsView::Cadence,
            "wk",
            "all",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        assert!(
            crate::components_v2::count_v2_components(&cad)
                <= crate::components_v2::MAX_V2_COMPONENTS
        );
        let cad_s = cad.to_string();
        assert!(cad_s.contains("Weekly Digest"), "{cad_s}");
        assert!(cad_s.contains("`lite-cli`"), "{cad_s}");
        assert!(!cad_s.contains("Local Watcher"), "{cad_s}");
        assert!(cad_s.contains("bb:jobs_node:cadence:wk:all"), "{cad_s}");
        assert!(cad_s.contains("bb:jobs_sub:cadence:rt:all:all"), "{cad_s}");

        // Recent view filtered to `3d` shows `Local Watcher` (1h) and `Remote Sync` (2d), not `Weekly Digest` (5d).
        let rec = build_jobs_v2_dashboard_in(
            &local_snap,
            std::slice::from_ref(&remote),
            "all",
            JobsView::Recent,
            "3d",
            "all",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        assert!(
            crate::components_v2::count_v2_components(&rec)
                <= crate::components_v2::MAX_V2_COMPONENTS
        );
        let rec_s = rec.to_string();
        assert!(rec_s.contains("Local Watcher"), "{rec_s}");
        assert!(rec_s.contains("Remote Sync"), "{rec_s}");
        assert!(rec_s.contains("`custom-cli`"), "{rec_s}");
        assert!(rec_s.contains("🔵"), "{rec_s}");
        assert!(!rec_s.contains("Weekly Digest"), "{rec_s}");
        // Remote issue encodes `<node_id>:<job_id>` for cross-node dispatch.
        assert!(rec_s.contains("\"value\":\"node-b:rem-err\""), "{rec_s}");
        assert!(
            rec_s.contains("bb:jobs_sub:recent:today:all:all"),
            "{rec_s}"
        );

        // Node scope `node-b` excludes local items.
        let scoped = build_jobs_v2_dashboard_in(
            &local_snap,
            std::slice::from_ref(&remote),
            "node-b",
            JobsView::Overview,
            "all",
            "all",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        let sc_s = scoped.to_string();
        assert!(sc_s.contains("Remote Sync"), "{sc_s}");
        assert!(!sc_s.contains("Local Watcher"), "{sc_s}");

        // `sanitize_engine_tag` strips invalid/overlong engine tags safely.
        assert_eq!(
            sanitize_engine_tag("my-engine_1.0"),
            Some("my-engine_1.0".to_owned())
        );
        assert_eq!(sanitize_engine_tag("bad engine!"), None);
        assert_eq!(sanitize_engine_tag("a".repeat(25).as_str()), None);
    }

    #[test]
    fn overview_renders_pending_wakes_only_when_non_empty_and_filters_by_owner() {
        let snap = JobsSnapshot {
            entries: vec![JobEntry {
                id: "j1".to_owned(),
                owner: "lead-main".to_owned(),
                title: "Morning brief".to_owned(),
                tier: JobTier::T1,
                engine: None,
                cron: "0 9 * * *".to_owned(),
                cadence: JobCadence::Daily,
                nature: JobNature::Brief,
                enabled: true,
                last_status: Some("REPORT".to_owned()),
                last_timestamp: None,
                last_time_short: None,
                last_run_epoch: None,
                last_rc: Some(0),
                last_log: None,
                health: JobHealth::Ok,
                node_id: None,
                owner_label_override: None,
            }],
            source_missing: false,
        };
        let (empty_embed, _) =
            build_jobs_panel_with_wakes_in(&snap, JobsView::Overview, "all", None, Locale::En, &[]);
        let empty_desc = empty_embed["description"].as_str().unwrap();
        assert!(!empty_desc.contains("Pending One-Shot Wakes"));

        let wakes = vec![
            super::super::wake::WakeRecord {
                id: "w-1".to_owned(),
                from: "lead-main".to_owned(),
                to: "lead-main".to_owned(),
                intent: "dispatch".to_owned(),
                title: Some("Follow up CI".to_owned()),
                body: "check ci".to_owned(),
                created_at: 1_800_000_000,
                fire_at: 1_800_003_600,
                status: super::super::wake::WakeStatus::Pending,
                fired_at: None,
                cancelled_at: None,
                note: None,
            },
            super::super::wake::WakeRecord {
                id: "w-2".to_owned(),
                from: "lead-work".to_owned(),
                to: "bot-b".to_owned(),
                intent: "notify".to_owned(),
                title: None,
                body: "ping other team".to_owned(),
                created_at: 1_800_000_000,
                fire_at: 1_800_007_200,
                status: super::super::wake::WakeStatus::Pending,
                fired_at: None,
                cancelled_at: None,
                note: None,
            },
        ];

        let (all_en, _) = build_jobs_panel_with_wakes_in(
            &snap,
            JobsView::Overview,
            "all",
            None,
            Locale::En,
            &wakes,
        );
        let desc_en = all_en["description"].as_str().unwrap();
        assert!(desc_en.contains("Pending One-Shot Wakes (2)"));
        assert!(desc_en.contains("Follow up CI"));
        assert!(desc_en.contains("<t:1800003600:R>"));
        assert!(desc_en.contains("`w-1`"));
        assert!(desc_en.contains("→"));
        assert!(desc_en.contains("`w-2`"));

        let (scoped_zh, _) = build_jobs_panel_with_wakes_in(
            &snap,
            JobsView::Overview,
            "lead-main",
            None,
            Locale::ZhCn,
            &wakes,
        );
        let desc_zh = scoped_zh["description"].as_str().unwrap();
        assert!(desc_zh.contains("待触发一次性唤醒（1）"));
        assert!(desc_zh.contains("`w-1`"));
        assert!(!desc_zh.contains("`w-2`"));

        // Non-overview views omit the wake block
        let (cad_en, _) = build_jobs_panel_with_wakes_in(
            &snap,
            JobsView::Cadence,
            "all",
            None,
            Locale::En,
            &wakes,
        );
        assert!(
            !cad_en["description"]
                .as_str()
                .unwrap()
                .contains("Pending One-Shot Wakes")
        );
    }

    #[test]
    fn jobs_tier_subfilter_adaptive_buttons_sticky_header_and_overview_other() {
        let now = 1_800_000_000i64;
        let mk = |id: &str, owner: &str, tier: JobTier, health: JobHealth| JobEntry {
            id: id.to_owned(),
            owner: owner.to_owned(),
            title: format!("Job {id}"),
            tier,
            engine: Some("local-script".to_owned()),
            cadence: JobCadence::Daily,
            nature: JobNature::Watch,
            enabled: true,
            cron: "0 9 * * *".to_owned(),
            last_status: Some(if health == JobHealth::Failed {
                "FAILED".to_owned()
            } else {
                "OK".to_owned()
            }),
            last_timestamp: None,
            last_time_short: Some("12-30 09:00".to_owned()),
            last_run_epoch: Some(now - 600),
            last_rc: Some(i64::from(health == JobHealth::Failed)),
            last_log: None,
            health,
            node_id: None,
            owner_label_override: None,
        };

        // 1. Default without `Other` tier: 4 adaptive buttons with live counts.
        let mut entries: Vec<JobEntry> = (1..=12)
            .map(|i| mk(&format!("t0-{i:02}"), "bot-a", JobTier::T0, JobHealth::Ok))
            .collect();
        entries.push(mk("t1-01", "bot-a", JobTier::T1, JobHealth::Ok));
        let snap_no_other = JobsSnapshot {
            entries: entries.clone(),
            source_missing: false,
        };
        let store = super::super::pagination::PaginationStore::new();
        let tier_card = build_jobs_v2_dashboard_in(
            &snap_no_other,
            &[],
            "all",
            JobsView::Tier,
            "t0",
            "all",
            now,
            None,
            Locale::ZhCn,
            Some(&store),
            &[],
        );
        let tier_rows: Vec<&Value> = tier_card[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["type"] == 1)
            .collect();
        let tier_btns = tier_rows[2]["components"].as_array().unwrap();
        assert_eq!(tier_btns.len(), 4);
        assert_eq!(tier_btns[0]["label"], "全部");
        assert_eq!(tier_btns[0]["style"], 2);
        assert_eq!(tier_btns[1]["label"], "🟢 T0 (12)");
        assert_eq!(tier_btns[1]["style"], 1);
        assert_eq!(tier_btns[1]["custom_id"], "bb:jobs_sub:tier:t0:all:all");
        assert_eq!(tier_btns[2]["label"], "🔵 T1 (1)");
        assert_eq!(tier_btns[3]["label"], "🟣 T2 (0)");

        // Sticky header persists on page 2 with exact 10/2 split (no header counted as list item).
        let body1 = tier_card[0]["components"][0]["components"][0]["content"]
            .as_str()
            .unwrap();
        assert!(body1.contains("**🟢 T0 零 Token 本地哨兵 · `12` 项**"));
        assert!(body1.contains("Job t0-10"));
        assert!(!body1.contains("Job t0-11"));
        let nav_row = tier_rows.last().unwrap()["components"].as_array().unwrap();
        assert_eq!(nav_row[1]["label"], "第 1/2 页");
        let tok = nav_row[2]["custom_id"]
            .as_str()
            .unwrap()
            .split(':')
            .nth(3)
            .unwrap();
        let page2 = store.render_page("jobs", tok, 2).unwrap();
        let body2 = page2[0]["components"][0]["components"][0]["content"]
            .as_str()
            .unwrap();
        assert!(body2.contains("**🟢 T0 零 Token 本地哨兵 · `12` 项**"));
        assert!(body2.contains("Job t0-11"));
        assert!(body2.contains("Job t0-12"));
        assert!(!body2.contains("Job t0-10"));

        // Empty selected tier shows dedicated empty-state message.
        let empty_t2 = build_jobs_v2_dashboard_in(
            &snap_no_other,
            &[],
            "all",
            JobsView::Tier,
            "t2",
            "all",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        assert!(
            empty_t2
                .to_string()
                .contains("No active jobs match this tier filter.")
        );

        // Selecting `other` even with 0 items keeps the 5th button visible so user sees active state.
        let sel_empty_other = build_jobs_v2_dashboard_in(
            &snap_no_other,
            &[],
            "all",
            JobsView::Tier,
            "other",
            "all",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        let sel_rows: Vec<&Value> = sel_empty_other[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["type"] == 1)
            .collect();
        let sel_btns = sel_rows[2]["components"].as_array().unwrap();
        assert_eq!(sel_btns.len(), 5);
        assert_eq!(sel_btns[4]["label"], "⚪ Other (0)");
        assert_eq!(sel_btns[4]["style"], 1);

        // 2. With `Other > 0`, multi-node, issue dispatch, and pagination: 5th button appears and stays <= 40 V2 components.
        entries.push(mk("oth-01", "bot-a", JobTier::Other, JobHealth::Failed));
        let snap_with_other = JobsSnapshot {
            entries,
            source_missing: false,
        };
        let remote = parse_remote_node_jobs(
            "node-b",
            &Ok(json!({
                "ok": true,
                "source_missing": false,
                "disabled_count": 0,
                "pending_wakes_count": 0,
                "entries": [{
                    "id": "rem-01",
                    "owner": "worker-b",
                    "owner_label": "Worker B",
                    "title": "Remote Job",
                    "tier": "T1",
                    "cron": "0 9 * * *",
                    "enabled": true,
                    "health": "ok"
                }]
            })),
        );
        let full_card = build_jobs_v2_dashboard_in(
            &snap_with_other,
            std::slice::from_ref(&remote),
            "all",
            JobsView::Tier,
            "t0",
            "all",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        let full_count = crate::components_v2::count_v2_components(&full_card);
        assert!(
            full_count <= crate::components_v2::MAX_V2_COMPONENTS,
            "expected <= 40 components, got {full_count}"
        );
        let full_rows: Vec<&Value> = full_card[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["type"] == 1)
            .collect();
        assert_eq!(full_rows.len(), 6);
        assert_eq!(full_rows[3]["components"].as_array().unwrap().len(), 5);
        assert_eq!(full_rows[3]["components"][4]["label"], "⚪ Other (1)");

        // 3. Overview displays `Other` count in both V2 and legacy embed when > 0.
        let ov_v2 = build_jobs_v2_dashboard_in(
            &snap_with_other,
            &[],
            "all",
            JobsView::Overview,
            "all",
            "all",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        assert!(ov_v2.to_string().contains("⚪ Other `1`"));
        let (ov_embed, _) = build_jobs_panel_with_wakes_in(
            &snap_with_other,
            JobsView::Overview,
            "all",
            None,
            Locale::ZhCn,
            &[],
        );
        assert!(
            ov_embed["description"]
                .as_str()
                .unwrap()
                .contains("⚪ 其他 `1`")
        );

        // `TierFilter::matches` sanity check.
        assert!(TierFilter::All.matches(JobTier::Other));
        assert!(TierFilter::T0.matches(JobTier::T0));
        assert!(!TierFilter::T0.matches(JobTier::T1));
        assert!(TierFilter::Other.matches(JobTier::Other));
    }

    #[test]
    fn jobs_node_switch_normalizes_orphan_owner_and_cadence_single_filter_pins_header() {
        let now = 1_800_000_000i64;
        let entries: Vec<JobEntry> = (1..=11)
            .map(|i| JobEntry {
                id: format!("loc-{i:02}"),
                owner: "local-bot".to_owned(),
                title: format!("Daily {i:02}"),
                tier: JobTier::T0,
                engine: None,
                cadence: JobCadence::Daily,
                nature: JobNature::Watch,
                enabled: true,
                cron: "0 9 * * *".to_owned(),
                last_status: Some("OK".to_owned()),
                last_timestamp: None,
                last_time_short: Some("12-30 09:00".to_owned()),
                last_run_epoch: Some(now - 3600),
                last_rc: Some(0),
                last_log: None,
                health: JobHealth::Ok,
                node_id: None,
                owner_label_override: None,
            })
            .collect();
        let local_snap = JobsSnapshot {
            entries,
            source_missing: false,
        };
        let remote = parse_remote_node_jobs(
            "node-b",
            &Ok(json!({
                "ok": true,
                "source_missing": false,
                "disabled_count": 0,
                "pending_wakes_count": 0,
                "entries": [{
                    "id": "rem-1",
                    "owner": "remote-bot",
                    "owner_label": "Remote Bot",
                    "title": "Remote Daily",
                    "tier": "T1",
                    "cron": "0 8 * * *",
                    "enabled": true,
                    "health": "ok"
                }]
            })),
        );
        let store = super::super::pagination::PaginationStore::new();

        // Switching to `node-b` with stale `local-bot` resets owner to `all`.
        let switched = build_jobs_v2_dashboard_in(
            &local_snap,
            std::slice::from_ref(&remote),
            "node-b",
            JobsView::Overview,
            "all",
            "local-bot",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        let s = switched.to_string();
        assert!(s.contains("**Active `1`**"), "{s}");
        assert!(s.contains("Remote Bot `1`"), "{s}");
        assert!(!s.contains("No active jobs in this filter"), "{s}");
        assert!(s.contains("bb:jobs_view:overview:node-b:all"), "{s}");
        assert!(s.contains("bb:jobs_refresh:overview:all:node-b:all"), "{s}");
        let rows: Vec<&Value> = switched[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["type"] == 1)
            .collect();
        let owner_opts = rows[1]["components"][0]["options"].as_array().unwrap();
        assert_eq!(owner_opts[0]["value"], "all");
        assert_eq!(owner_opts[0]["default"], true);

        let switched_tier = build_jobs_v2_dashboard_in(
            &local_snap,
            std::slice::from_ref(&remote),
            "node-b",
            JobsView::Tier,
            "t1",
            "local-bot",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        let st = switched_tier.to_string();
        assert!(st.contains("Remote Daily"), "{st}");
        assert!(st.contains("bb:jobs_sub:tier:t1:node-b:all"), "{st}");

        // Single-filter `Cadence` pins heading in header_block across pages.
        let cad = build_jobs_v2_dashboard_in(
            &local_snap,
            &[],
            "all",
            JobsView::Cadence,
            "day",
            "all",
            now,
            None,
            Locale::En,
            Some(&store),
            &[],
        );
        let cad_body1 = cad[0]["components"][0]["components"][0]["content"]
            .as_str()
            .unwrap();
        assert!(cad_body1.contains("**📅 Daily · `11` job(s)**"));
        assert!(cad_body1.contains("Daily 10"));
        assert!(!cad_body1.contains("Daily 11"));
        let cad_rows: Vec<&Value> = cad[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["type"] == 1)
            .collect();
        let tok = cad_rows.last().unwrap()["components"][2]["custom_id"]
            .as_str()
            .unwrap()
            .split(':')
            .nth(3)
            .unwrap();
        let cad_p2 = store.render_page("jobs", tok, 2).unwrap();
        let cad_body2 = cad_p2[0]["components"][0]["components"][0]["content"]
            .as_str()
            .unwrap();
        assert!(cad_body2.contains("**📅 Daily · `11` job(s)**"));
        assert!(cad_body2.contains("Daily 11"));
        assert!(!cad_body2.contains("Daily 10"));
    }

    #[test]
    fn jobs_v2_renders_friendly_node_display_names_with_emoji_dedupe() {
        let now = 1_700_000_000i64;
        let local_snap = JobsSnapshot {
            source_missing: false,
            entries: vec![JobEntry {
                id: "local-1".to_owned(),
                owner: "ops".to_owned(),
                title: "Local Check".to_owned(),
                tier: JobTier::T0,
                engine: None,
                cadence: JobCadence::Daily,
                nature: JobNature::Watch,
                enabled: true,
                cron: "0 9 * * *".to_owned(),
                last_status: Some("ok".to_owned()),
                last_timestamp: None,
                last_time_short: Some("09:00".to_owned()),
                last_run_epoch: Some(now - 60),
                last_rc: Some(0),
                last_log: None,
                health: JobHealth::Ok,
                node_id: None,
                owner_label_override: None,
            }],
        };
        let remote = parse_remote_node_jobs(
            "work-win",
            &Ok(json!({
                "ok": true,
                "node_id": "work-win",
                "display_name": "🏢 Work PC",
                "source_missing": false,
                "disabled_count": 0,
                "pending_wakes_count": 0,
                "entries": [{
                    "id": "win-1",
                    "owner": "win-ops",
                    "title": "Build Audit",
                    "tier": "t1",
                    "engine": "agy",
                    "cron": "0 10 * * *",
                    "enabled": true,
                    "last_status": "failed",
                    "last_time_short": "10:00",
                    "last_run_epoch": now - 30,
                    "health": "failed"
                }]
            })),
        );
        assert_eq!(remote.display_name.as_deref(), Some("🏢 Work PC"));

        let v2 = build_jobs_v2_dashboard_in(
            &local_snap,
            &[remote],
            "all",
            JobsView::Overview,
            "all",
            "all",
            now,
            None,
            Locale::ZhCn,
            None,
            &[],
        );
        let s = v2.to_string();
        assert!(s.contains("🏢 Work PC"), "missing friendly name: {s}");
        assert!(!s.contains("🖥️ 🏢"), "duplicate icon found: {s}");
        assert!(
            s.contains("\"value\":\"work-win\""),
            "raw node_id value lost: {s}"
        );
        assert!(
            s.contains("work-win:win-1"),
            "dispatch payload must keep raw node_id: {s}"
        );
        let dispatch_opt = v2[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|c| c["components"].as_array())
            .flatten()
            .find(|c| {
                c["custom_id"]
                    .as_str()
                    .is_some_and(|cid| cid.starts_with("bb:jobs_dispatch:"))
            })
            .expect("missing bb:jobs_dispatch select")["options"][0]
            .clone();
        assert_eq!(dispatch_opt["label"], "❌ Build Audit");
        assert_eq!(dispatch_opt["value"], "work-win:win-1");
        assert!(
            dispatch_opt["description"]
                .as_str()
                .unwrap()
                .starts_with("🏢 Work PC · 派给 "),
            "unexpected dispatch description: {dispatch_opt}"
        );

        let appended = append_remote_jobs_sections_to_v2(
            json!([{"type": 17, "components": [{"type": 10, "content": "-# footer"}]}]),
            &[(
                "work-win".to_owned(),
                Ok(json!({
                    "display_name": "🏢 Work PC",
                    "source_missing": false,
                    "active_count": 1,
                    "disabled_count": 0,
                    "failed_count": 0,
                    "blocked_count": 0,
                    "pending_wakes_count": 0,
                })),
            )],
            Locale::ZhCn,
        )
        .to_string();
        assert!(appended.contains("🏢 **Work PC**"), "{appended}");
        assert!(!appended.contains("🖥️ 🏢"), "{appended}");
    }
}
