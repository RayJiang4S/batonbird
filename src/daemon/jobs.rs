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
    Tier,
    Issues,
}

impl JobsView {
    pub fn parse(raw: &str) -> Self {
        match raw {
            "cadence" => Self::Cadence,
            "tier" => Self::Tier,
            "issues" => Self::Issues,
            _ => Self::Overview,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Overview => "overview",
            Self::Cadence => "cadence",
            Self::Tier => "tier",
            Self::Issues => "issues",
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

    pub fn is_issue(self) -> bool {
        matches!(self, Self::Blocked | Self::Failed)
    }
}

struct LastRunInfo {
    status: Option<String>,
    timestamp_raw: Option<String>,
    time_short: Option<String>,
    rc: Option<i64>,
    log: Option<String>,
}

#[derive(Clone, Debug)]
pub struct JobEntry {
    pub id: String,
    pub owner: String,
    pub title: String,
    pub tier: JobTier,
    pub cadence: JobCadence,
    pub nature: JobNature,
    pub enabled: bool,
    pub cron: String,
    pub last_status: Option<String>,
    pub last_timestamp: Option<String>,
    pub last_time_short: Option<String>,
    pub last_rc: Option<i64>,
    pub last_log: Option<String>,
    pub health: JobHealth,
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
            let cron = item["cron"].as_str().unwrap_or("").to_owned();
            let cadence = JobCadence::classify(&cron);
            let nature =
                JobNature::classify(id, item["title"].as_str().unwrap_or(""), cadence, tier);
            let enabled = item["enabled"].as_bool().unwrap_or(true);
            let info = last_run_map.get(id);
            let last_status = info.and_then(|i| i.status.clone());
            let last_timestamp = info.and_then(|i| i.timestamp_raw.clone());
            let last_time_short = info.and_then(|i| i.time_short.clone());
            let last_rc = info.and_then(|i| i.rc);
            let last_log = info.and_then(|i| i.log.clone());
            let health = JobHealth::from_last(last_status.as_deref(), last_rc);
            entries.push(JobEntry {
                id: id.to_owned(),
                owner,
                title,
                tier,
                cadence,
                nature,
                enabled,
                cron,
                last_status,
                last_timestamp,
                last_time_short,
                last_rc,
                last_log,
                health,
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
        format!(" · {}", owner_display_label_in(&j.owner, daemon, locale))
    } else {
        String::new()
    };
    format!(
        "{} `{}` **{}**{} · {} · {}{}",
        j.tier.dot(),
        j.nature.label_in(locale),
        j.title,
        owner_tag,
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
        (JobsView::Tier, Locale::En) => "Tier",
        (JobsView::Issues, Locale::En) => "Issues",
        (JobsView::Overview, Locale::ZhCn) => "总览",
        (JobsView::Cadence, Locale::ZhCn) => "按周期",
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
                        JobTier::Other => {}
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
                desc.push_str(&match locale {
                    Locale::En => format!(
                        "**Active `{}`** · Disabled `{disabled_count}`\n\
                         **By tier**: 🟢 T0 `{t0}` · 🔵 T1 `{t1}` · 🟣 T2 `{t2}`\n\
                         **By cadence**: ⚡ Frequent `{c_rt}` · 📅 Daily `{c_day}` · 📆 Weekly `{c_wk}` · 🗓️ Monthly/Long `{}`",
                        active.len(),
                        c_mo + c_lt
                    ),
                    Locale::ZhCn => format!(
                        "**运行中 `{}` 项** · 已停用 `{disabled_count}` 项\n\
                         **按档位**：🟢 T0 零 Token `{t0}` · 🔵 T1 轻量 `{t1}` · 🟣 T2 强模型 `{t2}`\n\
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
                btn(JobsView::Tier, locale.pick("🏷 Tier", "🏷 按档位")),
                btn(JobsView::Issues, &issues_label),
                {
                    "type": 2,
                    "style": 2,
                    "label": locale.pick("🔄 Refresh", "🔄 刷新"),
                    "custom_id": format!("bb:jobs_refresh:{}:{owner}", view.as_str())
                }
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
    let (embed, components) =
        build_jobs_panel_with_wakes_in(snap, view, owner_filter, daemon, locale, pending_wakes);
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

    if snap.source_missing || active.is_empty() {
        return crate::components_v2::embed_to_v2_components(&embed, &components);
    }

    let (header_block, paged_lines): (Option<String>, Vec<String>) = match view {
        JobsView::Overview if owner != "all" => {
            let mut t0 = 0usize;
            let mut t1 = 0usize;
            let mut t2 = 0usize;
            for j in &active {
                match j.tier {
                    JobTier::T0 => t0 += 1,
                    JobTier::T1 => t1 += 1,
                    JobTier::T2 => t2 += 1,
                    JobTier::Other => {}
                }
            }
            let mut hdr = match locale {
                Locale::En => format!(
                    "**Active `{}`** · Disabled `{disabled_count}`\n**By tier**: 🟢 T0 `{t0}` · 🔵 T1 `{t1}` · 🟣 T2 `{t2}`",
                    active.len()
                ),
                Locale::ZhCn => format!(
                    "**运行中 `{}` 项** · 已停用 `{disabled_count}` 项\n**按档位**：🟢 T0 零 Token `{t0}` · 🔵 T1 轻量 `{t1}` · 🟣 T2 强模型 `{t2}`",
                    active.len()
                ),
            };
            let scoped_wakes = filter_pending_wakes(pending_wakes, owner);
            append_pending_wakes_block(&mut hdr, &scoped_wakes, daemon, locale);
            let lines = active
                .iter()
                .map(|j| format_job_line(j, false, daemon, locale))
                .collect();
            (Some(hdr), lines)
        }
        JobsView::Cadence => {
            let mut lines = Vec::new();
            for cad in [
                JobCadence::Realtime,
                JobCadence::Daily,
                JobCadence::Weekly,
                JobCadence::Monthly,
                JobCadence::LongTerm,
            ] {
                let group: Vec<&JobEntry> = active
                    .iter()
                    .copied()
                    .filter(|j| j.cadence == cad)
                    .collect();
                if group.is_empty() {
                    continue;
                }
                lines.push(match locale {
                    Locale::En => format!("**{} ({})**", cad.heading_in(locale), group.len()),
                    Locale::ZhCn => format!("**{}（{}）**", cad.heading_in(locale), group.len()),
                });
                for j in group {
                    lines.push(format_job_line(j, owner == "all", daemon, locale));
                }
            }
            (None, lines)
        }
        JobsView::Tier => {
            let mut lines = Vec::new();
            for tier in [JobTier::T0, JobTier::T1, JobTier::T2, JobTier::Other] {
                let group: Vec<&JobEntry> =
                    active.iter().copied().filter(|j| j.tier == tier).collect();
                if group.is_empty() {
                    continue;
                }
                lines.push(match locale {
                    Locale::En => format!("**{} ({})**", tier.heading_in(locale), group.len()),
                    Locale::ZhCn => format!("**{}（{}）**", tier.heading_in(locale), group.len()),
                });
                for j in group {
                    lines.push(format_job_line(j, owner == "all", daemon, locale));
                }
            }
            (None, lines)
        }
        JobsView::Issues => {
            let issues: Vec<&JobEntry> = active
                .iter()
                .copied()
                .filter(|j| j.health.is_issue())
                .collect();
            let lines = issues
                .iter()
                .map(|j| format_job_line(j, owner == "all", daemon, locale))
                .collect();
            (None, lines)
        }
        JobsView::Overview => {
            return crate::components_v2::embed_to_v2_components(&embed, &components);
        }
    };

    let Some(store) = pagination else {
        return crate::components_v2::embed_to_v2_components(&embed, &components);
    };
    if paged_lines.len() <= JOBS_PAGE_SIZE {
        return crate::components_v2::embed_to_v2_components(&embed, &components);
    }

    let title = embed["title"].as_str().unwrap_or("").to_owned();
    let color = embed["color"].as_u64().unwrap_or(u64::from(COLOR_GREEN)) as u32;
    let footer = embed
        .pointer("/footer/text")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let extra_rows = components.as_array().cloned().unwrap_or_default();
    let session = super::pagination::PagedCardSession::new(
        "jobs",
        title,
        color,
        header_block,
        paged_lines,
        JOBS_PAGE_SIZE,
        footer,
        extra_rows,
        locale,
    );
    let token = store.register(session);
    store
        .render_page("jobs", &token, 1)
        .unwrap_or_else(|| crate::components_v2::embed_to_v2_components(&embed, &components))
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
                if body["source_missing"] == true {
                    lines.push(match locale {
                        Locale::En => {
                            format!(
                                "**🖥️ Node `{node_id}`** · ⚪ no scheduler directory configured"
                            )
                        }
                        Locale::ZhCn => {
                            format!("**🖥️ 节点 `{node_id}`** · ⚪ 未配置调度任务目录")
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
                        "{dot} **Node `{node_id}`** · active `{active}` · disabled `{disabled}` · failed `{failed}` · blocked `{blocked}`"
                    ),
                    Locale::ZhCn => format!(
                        "{dot} **节点 `{node_id}`** · 运行中 `{active}` · 停用 `{disabled}` · 失败 `{failed}` · 阻塞 `{blocked}`"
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
                cadence: JobCadence::Daily,
                nature: JobNature::Watch,
                enabled: true,
                cron: "0 9 * * *".to_owned(),
                last_status: Some("OK".to_owned()),
                last_timestamp: None,
                last_time_short: Some("12-25 09:00".to_owned()),
                last_rc: Some(0),
                last_log: None,
                health: JobHealth::Ok,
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
        let body = container_children[0]["content"].as_str().unwrap();
        assert!(body.contains("Task 01"));
        assert!(body.contains("Task 10"));
        assert!(!body.contains("Task 11"));

        let nav_row = container_children.last().unwrap()["components"]
            .as_array()
            .unwrap();
        assert_eq!(nav_row[1]["label"], "Page 1/3");
        let next_cid = nav_row[2]["custom_id"].as_str().unwrap();
        let token = next_cid.split(':').nth(3).unwrap();

        let page3 = store.render_page("jobs", token, 3).unwrap();
        let body3 = page3[0]["components"][0]["content"].as_str().unwrap();
        assert!(body3.contains("Task 21"));
        assert!(body3.contains("Task 25"));
        assert!(!body3.contains("Task 20"));
    }

    #[test]
    fn overview_renders_pending_wakes_only_when_non_empty_and_filters_by_owner() {
        let snap = JobsSnapshot {
            entries: vec![JobEntry {
                id: "j1".to_owned(),
                owner: "lead-main".to_owned(),
                title: "Morning brief".to_owned(),
                tier: JobTier::T1,
                cron: "0 9 * * *".to_owned(),
                cadence: JobCadence::Daily,
                nature: JobNature::Brief,
                enabled: true,
                last_status: Some("REPORT".to_owned()),
                last_timestamp: None,
                last_time_short: None,
                last_rc: Some(0),
                last_log: None,
                health: JobHealth::Ok,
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
}
