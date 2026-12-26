//! Native three-layer real-time execution trace card and deterministic
//! local-timestamp final summary (0 tokens).
use crate::i18n::Locale;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const TRACE_EMBED_COLOR: u32 = 0x3498DB;
const MAX_TRACE_STEPS_RENDER: usize = 7;
const MAX_TRACE_STEPS_WITH_PLAN: usize = 4;
const MAX_SHORT_TRACE_STEPS: usize = 3;
const MAX_PLAN_STEPS: usize = 12;
const MAX_PLAN_STEPS_RENDER: usize = 10;
const MAX_FOCUS_CHARS: usize = 96;
const MAX_PLAN_TITLE_CHARS: usize = 42;
const MAX_FOOTER_ITEM_CHARS: usize = 42;
const MAX_DETAIL_CHARS: usize = 96;
const MAX_PREVIEW_CHARS: usize = 220;
const MAX_RENDER_UTF16: usize = 1800;

/// Normalized task-list item across AGY (`update_steps`), Codex (`todo_list`),
/// and Grok Build (`TodoWrite`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanStep {
    pub title: String,
    pub status: String,
}

/// Normalized native execution event from any engine adapter (AGY, Codex, Grok).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveEvent {
    StepStart {
        step_index: Option<u64>,
        kind: String,
        detail: Option<String>,
    },
    StepDone {
        step_index: Option<u64>,
        ok: bool,
    },
    SubprocessAlive {
        cmd: String,
        renewed: bool,
    },
    StreamPreview {
        text: String,
    },
    ModelInfo {
        model: String,
    },
    FocusUpdate {
        focus: String,
    },
    StepsUpdate {
        steps: Vec<PlanStep>,
    },
    SteerInjected {
        excerpt: Option<String>,
    },
}

#[derive(Clone, Debug)]
struct TraceStep {
    index: Option<u64>,
    kind: String,
    detail: String,
    started_at: Instant,
    finished_at: Option<Instant>,
    ok: Option<bool>,
}

fn current_epoch_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn redact_secrets(input: &str) -> String {
    let mut out = input.to_owned();
    for prefix in ["Bearer ", "Bot "] {
        while let Some(pos) = out.find(prefix) {
            let start = pos + prefix.len();
            let rest = &out[start..];
            let end_offset = rest
                .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | ')'))
                .unwrap_or(rest.len());
            if rest[..end_offset].starts_with("[REDACTED]") {
                break;
            }
            if end_offset > 0 {
                out.replace_range(start..start + end_offset, "[REDACTED]");
            } else {
                break;
            }
        }
    }
    for key in ["token=", "api_key=", "apikey=", "password=", "secret="] {
        let mut search_from = 0;
        loop {
            let lower = out[search_from..].to_ascii_lowercase();
            let Some(rel) = lower.find(key) else {
                break;
            };
            let start = search_from + rel + key.len();
            let rest = &out[start..];
            let end_offset = rest
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, '&' | '"' | '\'' | ',' | ';' | ')')
                })
                .unwrap_or(rest.len());
            if end_offset == 0 || rest[..end_offset].starts_with("[REDACTED]") {
                search_from = start + end_offset;
                continue;
            }
            out.replace_range(start..start + end_offset, "[REDACTED]");
            search_from = start + "[REDACTED]".len();
        }
    }
    for marker in ["sk-", "ghp_", "gho_", "AIza", "xoxb-", "xoxp-"] {
        let mut search_from = 0;
        while let Some(rel) = out[search_from..].find(marker) {
            let start = search_from + rel;
            let rest = &out[start..];
            let end_offset = rest
                .find(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '-' | '_' | '.'))
                .unwrap_or(rest.len());
            if end_offset >= marker.len() + 6 {
                out.replace_range(start..start + end_offset, "[REDACTED]");
                search_from = start + "[REDACTED]".len();
            } else {
                search_from = start + marker.len();
            }
        }
    }
    out
}

/// Redact likely credentials, shorten `workspace_root` prefixes, collapse
/// whitespace/control chars, and clip cleanly to `max_chars`.
pub fn redact_and_clip(raw: &str, workspace_root: Option<&Path>, max_chars: usize) -> String {
    let mut text = redact_secrets(raw);
    if let Some(root) = workspace_root
        && let Some(root_str) = root.to_str()
        && !root_str.is_empty()
    {
        let with_slash = if root_str.ends_with('/') {
            root_str.to_owned()
        } else {
            format!("{root_str}/")
        };
        text = text.replace(&with_slash, "");
        if text == root_str {
            text = ".".to_owned();
        }
    }
    let mut cleaned = String::with_capacity(text.len().min(max_chars.saturating_mul(4)));
    let mut prev_space = false;
    for ch in text.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_space && !cleaned.is_empty() {
                cleaned.push(' ');
                prev_space = true;
            }
        } else {
            cleaned.push(ch);
            prev_space = false;
        }
    }
    let trimmed = cleaned.trim();
    let count = trimmed.chars().count();
    if count <= max_chars {
        return trimmed.to_owned();
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = trimmed.chars().take(keep).collect();
    out.push('…');
    out
}

pub fn format_duration_compact(d: Duration) -> String {
    let total = d.as_secs();
    let hours = total / 3600;
    let mins = (total % 3600) / 60;
    let secs = total % 60;
    if hours > 0 {
        format!("{hours}h{mins:02}m{secs:02}s")
    } else if mins > 0 {
        format!("{mins}m{secs:02}s")
    } else {
        format!("{secs}s")
    }
}

fn format_mm_ss(d: Duration) -> String {
    let total = d.as_secs();
    format!("{:02}:{:02}", total / 60, total % 60)
}

#[cfg(unix)]
fn local_tm(epoch_secs: i64) -> Option<(i32, i32, i32, i32, i32)> {
    let t = epoch_secs as libc::time_t;
    let mut tm = std::mem::MaybeUninit::<libc::tm>::zeroed();
    // SAFETY: valid pointers; `localtime_r` writes into thread-local buffer `tm`.
    let res = unsafe { libc::localtime_r(&t, tm.as_mut_ptr()) };
    if res.is_null() {
        return None;
    }
    // SAFETY: initialized by `localtime_r`.
    let tm = unsafe { tm.assume_init() };
    Some((tm.tm_mon + 1, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec))
}

#[cfg(not(unix))]
fn local_tm(_epoch_secs: i64) -> Option<(i32, i32, i32, i32, i32)> {
    None
}

/// Format exact local start → end timestamps (e.g. `12-25 13:22:35 → 13:28:23`).
pub fn format_local_timestamp_pair(start_epoch: i64, end_epoch: i64) -> String {
    match (local_tm(start_epoch), local_tm(end_epoch)) {
        (Some((sm, sd, sh, smin, ssec)), Some((em, ed, eh, emin, esec))) => {
            if (sm, sd) == (em, ed) {
                format!("{sm:02}-{sd:02} {sh:02}:{smin:02}:{ssec:02} → {eh:02}:{emin:02}:{esec:02}")
            } else {
                format!(
                    "{sm:02}-{sd:02} {sh:02}:{smin:02}:{ssec:02} → {em:02}-{ed:02} {eh:02}:{emin:02}:{esec:02}"
                )
            }
        }
        _ => format!("{start_epoch} → {end_epoch}"),
    }
}

fn step_label(kind: &str, detail: &str) -> String {
    if !detail.is_empty() {
        return detail.to_owned();
    }
    kind.to_owned()
}

/// Format a tool step using the fail-safe cross-engine semantic label,
/// appending concise detail without repeating the leading raw tool name.
pub fn format_step_display(kind: &str, detail: &str, locale: Locale) -> String {
    let semantic = crate::i18n::semantic_tool_label(kind, locale);
    let trimmed = detail.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case(kind.trim()) {
        return semantic;
    }
    let stripped = kind
        .trim()
        .is_empty()
        .then_some(trimmed)
        .or_else(|| {
            let k = kind.trim();
            let k_len = k.len();
            if trimmed.len() > k_len
                && trimmed.is_char_boundary(k_len)
                && trimmed[..k_len].eq_ignore_ascii_case(k)
                && trimmed[k_len..].starts_with(|c: char| c.is_whitespace() || c == ':')
            {
                Some(trimmed[k_len..].trim_start_matches(|c: char| c.is_whitespace() || c == ':'))
            } else {
                None
            }
        })
        .unwrap_or(trimmed);
    if stripped.is_empty() {
        semantic
    } else {
        format!("{semantic} · {stripped}")
    }
}

fn clip_utf16(mut text: String, max_units: usize) -> String {
    if text.encode_utf16().count() <= max_units {
        return text;
    }
    let mut units = 0;
    let mut cut = 0;
    for (i, ch) in text.char_indices() {
        let next = units + ch.len_utf16();
        if next + 1 > max_units {
            break;
        }
        units = next;
        cut = i + ch.len_utf8();
    }
    text.truncate(cut);
    text.push('…');
    text
}

fn to_subtext(line: &str) -> String {
    if line.starts_with("-# ") {
        line.to_owned()
    } else {
        format!("-# {line}")
    }
}

/// Three-layer live trace state for a single turn.
pub struct LiveTraceCard {
    workspace_root: Option<PathBuf>,
    header_note: Option<String>,
    #[allow(dead_code)]
    started_epoch: i64,
    started_at: Instant,
    focus: Option<String>,
    plan_steps: Vec<PlanStep>,
    steer_events: Vec<String>,
    steps: Vec<TraceStep>,
    active_subprocess: Option<(String, bool)>,
    renew_count: u32,
    model_name: Option<String>,
    preview_tail: String,
    locale: Locale,
    dirty: bool,
}

fn plan_step_symbol(status: &str) -> &'static str {
    match status.trim().to_ascii_lowercase().as_str() {
        "done" | "completed" => "✓",
        "in_progress" | "running" | "active" => "▸",
        "failed" | "error" => "✕",
        "skipped" => "·",
        _ => "○",
    }
}

fn plan_step_is_active(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "in_progress" | "running" | "active"
    )
}

fn plan_done_count(steps: &[PlanStep]) -> usize {
    steps
        .iter()
        .filter(|s| {
            matches!(
                s.status.trim().to_ascii_lowercase().as_str(),
                "done" | "completed"
            )
        })
        .count()
}

impl LiveTraceCard {
    pub fn new(workspace_root: Option<PathBuf>) -> Self {
        Self::with_start(workspace_root, current_epoch_secs(), Instant::now())
    }

    pub fn with_start(
        workspace_root: Option<PathBuf>,
        #[allow(dead_code)] started_epoch: i64,
        started_at: Instant,
    ) -> Self {
        Self {
            workspace_root,
            header_note: None,
            started_epoch,
            started_at,
            focus: None,
            plan_steps: Vec::new(),
            steer_events: Vec::new(),
            steps: Vec::new(),
            active_subprocess: None,
            renew_count: 0,
            model_name: None,
            preview_tail: String::new(),
            locale: Locale::ZhCn,
            dirty: true,
        }
    }

    pub fn with_locale(mut self, locale: Locale) -> Self {
        self.locale = locale;
        self.dirty = true;
        self
    }

    /// True once at least one real tool call, focus line, or plan step arrived.
    pub fn has_meaningful_activity(&self) -> bool {
        !self.steps.is_empty()
            || self.focus.is_some()
            || !self.plan_steps.is_empty()
            || !self.steer_events.is_empty()
    }

    /// Attach an optional first-line provenance header (e.g. home-channel
    /// display of a collaboration dispatch from a bridge channel).
    pub fn with_header_note(mut self, note: Option<String>) -> Self {
        self.header_note = note.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty());
        self.dirty = true;
        self
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub fn mark_clean(&mut self) {
        self.dirty = false;
    }

    pub fn step_count(&self) -> usize {
        self.steps.len()
    }

    pub fn apply(&mut self, event: LiveEvent, now: Instant) {
        match event {
            LiveEvent::StepStart {
                step_index,
                kind,
                detail,
            } => {
                let is_response = kind == "agent_response";
                if is_response && let Some(ref text) = detail {
                    self.append_preview(text);
                }
                let cleaned_detail = detail
                    .as_deref()
                    .filter(|_| !is_response)
                    .map(|d| redact_and_clip(d, self.workspace_root.as_deref(), MAX_DETAIL_CHARS))
                    .unwrap_or_default();
                if let Some(last) = self.steps.last_mut()
                    && step_index.is_some()
                    && last.index == step_index
                    && last.kind == kind
                {
                    if last.detail.is_empty() && !cleaned_detail.is_empty() {
                        last.detail = cleaned_detail;
                        self.dirty = true;
                    }
                    return;
                }
                if let Some(prev) = self.steps.last_mut()
                    && prev.finished_at.is_none()
                {
                    prev.finished_at = Some(now);
                    if prev.ok.is_none() {
                        prev.ok = Some(true);
                    }
                }
                self.steps.push(TraceStep {
                    index: step_index,
                    kind,
                    detail: cleaned_detail,
                    started_at: now,
                    finished_at: None,
                    ok: None,
                });
                self.dirty = true;
            }
            LiveEvent::StepDone { step_index, ok } => {
                let target = if let Some(idx) = step_index {
                    self.steps.iter_mut().rev().find(|s| s.index == Some(idx))
                } else {
                    self.steps.last_mut()
                };
                if let Some(step) = target {
                    step.finished_at = Some(now);
                    step.ok = Some(ok);
                    self.dirty = true;
                }
            }
            LiveEvent::SubprocessAlive { cmd, renewed } => {
                let cleaned =
                    redact_and_clip(&cmd, self.workspace_root.as_deref(), MAX_DETAIL_CHARS);
                if renewed {
                    self.renew_count = self.renew_count.saturating_add(1);
                }
                self.active_subprocess = Some((cleaned, renewed));
                self.dirty = true;
            }
            LiveEvent::StreamPreview { text } => {
                self.append_preview(&text);
            }
            LiveEvent::ModelInfo { model } => {
                let cleaned = redact_and_clip(&model, None, 40);
                if !cleaned.is_empty() && self.model_name.as_deref() != Some(&cleaned) {
                    self.model_name = Some(cleaned);
                    self.dirty = true;
                }
            }
            LiveEvent::FocusUpdate { focus } => {
                let cleaned =
                    redact_and_clip(&focus, self.workspace_root.as_deref(), MAX_FOCUS_CHARS);
                if !cleaned.is_empty() && self.focus.as_deref() != Some(&cleaned) {
                    self.focus = Some(cleaned);
                    self.dirty = true;
                }
            }
            LiveEvent::StepsUpdate { steps } => {
                let cleaned: Vec<PlanStep> = steps
                    .into_iter()
                    .filter_map(|s| {
                        let title = redact_and_clip(
                            &s.title,
                            self.workspace_root.as_deref(),
                            MAX_PLAN_TITLE_CHARS,
                        );
                        if title.is_empty() {
                            return None;
                        }
                        Some(PlanStep {
                            title,
                            status: s.status.trim().to_ascii_lowercase(),
                        })
                    })
                    .take(MAX_PLAN_STEPS)
                    .collect();
                if !cleaned.is_empty() && self.plan_steps != cleaned {
                    self.plan_steps = cleaned;
                    self.dirty = true;
                }
            }
            LiveEvent::SteerInjected { excerpt } => {
                let cleaned_detail = excerpt
                    .as_deref()
                    .map(|d| redact_and_clip(d, self.workspace_root.as_deref(), 56))
                    .filter(|s| !s.is_empty())
                    .unwrap_or_default();
                self.steer_events.push(cleaned_detail);
                if self.steer_events.len() > 3 {
                    let drain = self.steer_events.len() - 3;
                    self.steer_events.drain(..drain);
                }
                self.dirty = true;
            }
        }
    }

    fn append_preview(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let redacted = redact_and_clip(text, self.workspace_root.as_deref(), MAX_PREVIEW_CHARS);
        if redacted.is_empty() {
            return;
        }
        let combined = if self.preview_tail.is_empty() {
            redacted
        } else if text.starts_with(' ') || text.starts_with('\n') {
            format!("{} {redacted}", self.preview_tail)
        } else {
            format!("{}{redacted}", self.preview_tail)
        };
        let chars: Vec<char> = combined.chars().collect();
        self.preview_tail = if chars.len() > MAX_PREVIEW_CHARS {
            let tail: String = chars[chars.len() - (MAX_PREVIEW_CHARS - 1)..]
                .iter()
                .collect();
            format!("…{tail}")
        } else {
            combined
        };
        self.dirty = true;
    }

    /// Render the sleek three-section blue-bar Discord Embed while running:
    /// - `content`: empty or 1-line gray subtext provenance (`-# ...`)
    /// - `embed.title`: `⚙️ 执行中 · 进度 done/total` (or `⚙️ 执行中`)
    /// - `embed.description`: clean checklist (with restrained `✓`/`▸`/`○`/`✕`) or latest 3 raw actions
    /// - `embed.footer.text`: live heartbeat + total step count + elapsed time
    pub fn render_running_embed(&self, now: Instant) -> (String, Value) {
        let content = self
            .header_note
            .as_deref()
            .map(to_subtext)
            .unwrap_or_default();
        let elapsed = format_duration_compact(now.saturating_duration_since(self.started_at));
        let title = if !self.plan_steps.is_empty() {
            let done = plan_done_count(&self.plan_steps);
            match self.locale {
                Locale::En => format!("⚙️ Running · Progress {done}/{}", self.plan_steps.len()),
                Locale::ZhCn => format!("⚙️ 执行中 · 进度 {done}/{}", self.plan_steps.len()),
            }
        } else {
            self.locale.pick("⚙️ Running", "⚙️ 执行中").to_owned()
        };

        let mut desc_lines = Vec::new();
        if let Some(ref focus) = self.focus {
            desc_lines.push(format!("*{focus}*"));
        }

        if !self.plan_steps.is_empty() {
            for ps in self.plan_steps.iter().take(MAX_PLAN_STEPS_RENDER) {
                let sym = plan_step_symbol(&ps.status);
                if plan_step_is_active(&ps.status) {
                    desc_lines.push(format!("{sym} **{}**", ps.title));
                } else {
                    desc_lines.push(format!("{sym} {}", ps.title));
                }
            }
            if self.plan_steps.len() > MAX_PLAN_STEPS_RENDER {
                let rem = self.plan_steps.len() - MAX_PLAN_STEPS_RENDER;
                desc_lines.push(match self.locale {
                    Locale::En => format!("…{rem} more"),
                    Locale::ZhCn => format!("…另有 {rem} 项"),
                });
            }
        } else if !self.steps.is_empty() {
            let total = self.steps.len();
            let start = total.saturating_sub(MAX_SHORT_TRACE_STEPS);
            for step in &self.steps[start..] {
                let sym = match step.ok {
                    Some(true) => "✓",
                    Some(false) => "✕",
                    None => "▸",
                };
                let dur_end = step.finished_at.unwrap_or(now);
                let dur =
                    format_duration_compact(dur_end.saturating_duration_since(step.started_at));
                let raw = format_step_display(&step.kind, &step.detail, self.locale);
                let label = redact_and_clip(&raw, None, MAX_PLAN_TITLE_CHARS);
                if step.ok.is_none() {
                    desc_lines.push(format!("{sym} **{label}** ({dur})"));
                } else {
                    desc_lines.push(format!("{sym} {label} ({dur})"));
                }
            }
        } else if self.steer_events.is_empty() {
            desc_lines.push(self.locale.pick("▸ Preparing…", "▸ 准备中…").to_owned());
        }

        // Always keep steer banners pinned regardless of whether `plan_steps` exists.
        for steer in &self.steer_events {
            let label = crate::i18n::steer_injected_label(self.locale);
            if steer.is_empty() {
                desc_lines.push(label.to_owned());
            } else {
                desc_lines.push(format!("{label} · {steer}"));
            }
        }

        let count = self.steps.len();
        let current_hb = if let Some((cmd, renewed)) = &self.active_subprocess {
            let short = redact_and_clip(cmd, None, MAX_FOOTER_ITEM_CHARS);
            if *renewed {
                Some(format!("{short} · {}", self.locale.pick("renewed", "续期")))
            } else {
                Some(short)
            }
        } else {
            self.steps.last().map(|step| {
                let dur_end = step.finished_at.unwrap_or(now);
                let dur =
                    format_duration_compact(dur_end.saturating_duration_since(step.started_at));
                let raw = format_step_display(&step.kind, &step.detail, self.locale);
                let short = redact_and_clip(&raw, None, MAX_FOOTER_ITEM_CHARS);
                format!("{short} ({dur})")
            })
        };
        let footer_text = match (self.locale, current_hb, count > 0) {
            (Locale::En, Some(hb), true) => {
                format!("Current: {hb} · {count} steps · Elapsed {elapsed}")
            }
            (Locale::En, Some(hb), false) => format!("Current: {hb} · Elapsed {elapsed}"),
            (Locale::En, None, true) => format!("{count} steps · Elapsed {elapsed}"),
            (Locale::En, None, false) => format!("Elapsed {elapsed}"),
            (Locale::ZhCn, Some(hb), true) => {
                format!("当前：{hb} · 累计 {count} 步 · 耗时 {elapsed}")
            }
            (Locale::ZhCn, Some(hb), false) => format!("当前：{hb} · 耗时 {elapsed}"),
            (Locale::ZhCn, None, true) => format!("累计 {count} 步 · 耗时 {elapsed}"),
            (Locale::ZhCn, None, false) => format!("耗时 {elapsed}"),
        };

        let embed = json!({
            "title": title,
            "color": TRACE_EMBED_COLOR,
            "description": clip_utf16(desc_lines.join("\n"), MAX_RENDER_UTF16),
            "footer": {"text": clip_utf16(footer_text, 200)},
        });
        (content, embed)
    }

    /// Render the running trace card using Discord Components V2 (`Type 17` Container).
    pub fn render_running_v2(&self, now: Instant, action_rows: &[Value]) -> Value {
        let (content, embed) = self.render_running_embed(now);
        let header_note = (!content.is_empty()).then_some(content.as_str());
        let title = embed["title"].as_str().unwrap_or("");
        let body = embed["description"].as_str().unwrap_or("");
        let footer = embed.pointer("/footer/text").and_then(Value::as_str);
        crate::components_v2::card_container(
            TRACE_EMBED_COLOR,
            header_note,
            title,
            body,
            footer,
            action_rows,
        )
    }

    /// Render the collapsed 1-line gray subtext as a bare Components V2 Text Display.
    pub fn render_final_v2(&self, ended_epoch: i64, now: Instant, succeeded: bool) -> Value {
        let summary = self.render_final_summary(ended_epoch, now, succeeded);
        crate::components_v2::collapsed_subtext(&summary)
    }

    /// Render the two-layer running trace panel (`<= 1800` UTF-16 units).
    /// Upper layer shows native focus & step checklist only when present;
    /// lower layer rolls recent raw event names (4 with plan, 7 without).
    pub fn render_running(&self, now: Instant) -> String {
        let elapsed = format_duration_compact(now.saturating_duration_since(self.started_at));
        let mut header = match self.locale {
            Locale::En => format!("🔄 Running · Elapsed {elapsed}"),
            Locale::ZhCn => format!("🔄 执行中 · 已耗时 {elapsed}"),
        };
        if let Some((cmd, renewed)) = &self.active_subprocess {
            if *renewed {
                header.push_str(&match self.locale {
                    Locale::En => format!(" (active: {cmd} · renewed)"),
                    Locale::ZhCn => format!("（活跃：{cmd} · 活跃续期）"),
                });
            } else {
                header.push_str(&match self.locale {
                    Locale::En => format!(" (active: {cmd})"),
                    Locale::ZhCn => format!("（活跃：{cmd}）"),
                });
            }
        }
        let mut lines = Vec::new();
        if let Some(note) = &self.header_note {
            lines.push(note.clone());
        }
        lines.push(header);

        let has_plan = self.focus.is_some() || !self.plan_steps.is_empty();
        if let Some(ref focus) = self.focus {
            lines.push(format!("🎯 {focus}"));
        }
        if !self.plan_steps.is_empty() {
            let done = plan_done_count(&self.plan_steps);
            let total_plan = self.plan_steps.len();
            lines.push(format!("进度（{done}/{total_plan}）"));
            for ps in self.plan_steps.iter().take(MAX_PLAN_STEPS_RENDER) {
                lines.push(format!("{} {}", plan_step_symbol(&ps.status), ps.title));
            }
            if total_plan > MAX_PLAN_STEPS_RENDER {
                lines.push(format!(
                    "-# …另有 {} 项步骤",
                    total_plan - MAX_PLAN_STEPS_RENDER
                ));
            }
        }

        let total = self.steps.len();
        if total > 0 {
            let cap = if has_plan {
                MAX_TRACE_STEPS_WITH_PLAN
            } else {
                MAX_TRACE_STEPS_RENDER
            };
            let start = total.saturating_sub(cap);
            if start > 0 {
                lines.push(format!("… 已完成前 {start} 步"));
            }
            for step in &self.steps[start..] {
                let icon = match step.ok {
                    Some(true) => "✓",
                    Some(false) => "✕",
                    None => "▸",
                };
                let offset =
                    format_mm_ss(step.started_at.saturating_duration_since(self.started_at));
                let dur_end = step.finished_at.unwrap_or(now);
                let dur =
                    format_duration_compact(dur_end.saturating_duration_since(step.started_at));
                let label = step_label(&step.kind, &step.detail);
                lines.push(format!("{icon} `{offset}` {label}（{dur}）"));
            }
        }

        if !self.steer_events.is_empty() {
            for steer in &self.steer_events {
                let label = crate::i18n::steer_injected_label(self.locale);
                if steer.is_empty() {
                    lines.push(label.to_owned());
                } else {
                    lines.push(format!("{label} · {steer}"));
                }
            }
        }

        if !self.preview_tail.is_empty() {
            lines.push(format!("💬 {}", self.preview_tail));
        }

        clip_utf16(lines.join("\n"), MAX_RENDER_UTF16)
    }

    /// Render the collapsed single-line deterministic subtext summary (0 tokens).
    /// Always returns 1 clean gray subtext line (`-# ...`), clearing any Embed bloat.
    pub fn render_final_summary(&self, _ended_epoch: i64, now: Instant, succeeded: bool) -> String {
        let status = match (self.locale, succeeded) {
            (Locale::En, true) => "✅ Completed",
            (Locale::En, false) => "⚠️ Failed",
            (Locale::ZhCn, true) => "✅ 已完成",
            (Locale::ZhCn, false) => "⚠️ 执行异常",
        };
        let dur = format_duration_compact(now.saturating_duration_since(self.started_at));
        let count = self.steps.len();
        let progress_part = if !self.plan_steps.is_empty() {
            let done = plan_done_count(&self.plan_steps);
            format!(" {done}/{}", self.plan_steps.len())
        } else if count > 0 {
            match self.locale {
                Locale::En => format!(" · {count} steps"),
                Locale::ZhCn => format!(" · {count} 步"),
            }
        } else {
            String::new()
        };
        let mut line = match self.locale {
            Locale::En => format!("{status}{progress_part} · {dur}"),
            Locale::ZhCn => format!("{status}{progress_part} · 耗时 {dur}"),
        };
        if let Some(ref model) = self.model_name {
            line.push_str(&format!(" · {model}"));
        }
        if self.renew_count > 0 {
            match self.locale {
                Locale::En => line.push_str(&format!(" · renewed {}×", self.renew_count)),
                Locale::ZhCn => line.push_str(&format!(" · 续期 {} 次", self.renew_count)),
            }
        }
        clip_utf16(to_subtext(&line), MAX_RENDER_UTF16)
    }
}

pub fn now_epoch_secs() -> i64 {
    current_epoch_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_tokens_and_shortens_workspace_paths() {
        let root = Path::new("/tmp/ws/project");
        let raw = "read /tmp/ws/project/src/collab.rs with Bearer abc123xyz token=secret99 and sk-1234567890abcdef";
        let out = redact_and_clip(raw, Some(root), 120);
        assert!(out.contains("src/collab.rs"));
        assert!(!out.contains("abc123xyz"));
        assert!(!out.contains("secret99"));
        assert!(!out.contains("sk-1234567890abcdef"));
        assert!(out.contains("[REDACTED]"));
    }

    #[test]
    fn live_trace_renders_bilingual_en_and_zh_cn() {
        let t0 = Instant::now();
        let mut en_card =
            LiveTraceCard::with_start(None, 1_798_176_155, t0).with_locale(Locale::En);
        en_card.apply(
            LiveEvent::StepsUpdate {
                steps: vec![
                    PlanStep {
                        title: "Check".to_owned(),
                        status: "done".to_owned(),
                    },
                    PlanStep {
                        title: "Build".to_owned(),
                        status: "in_progress".to_owned(),
                    },
                ],
            },
            t0 + Duration::from_secs(2),
        );
        let (_, en_embed) = en_card.render_running_embed(t0 + Duration::from_secs(5));
        assert_eq!(en_embed["title"], "⚙️ Running · Progress 1/2");
        assert!(
            en_embed["footer"]["text"]
                .as_str()
                .unwrap()
                .contains("Elapsed")
        );
        let en_done =
            en_card.render_final_summary(1_798_176_160, t0 + Duration::from_secs(5), true);
        assert!(en_done.starts_with("-# ✅ Completed 1/2"));

        let zh_card = en_card.with_locale(Locale::ZhCn);
        let (_, zh_embed) = zh_card.render_running_embed(t0 + Duration::from_secs(5));
        assert_eq!(zh_embed["title"], "⚙️ 执行中 · 进度 1/2");
        assert!(
            zh_embed["footer"]["text"]
                .as_str()
                .unwrap()
                .contains("耗时")
        );
        let zh_done =
            zh_card.render_final_summary(1_798_176_160, t0 + Duration::from_secs(5), true);
        assert!(zh_done.starts_with("-# ✅ 已完成 1/2"));

        // Steer events appear cleanly under checklist in both locales.
        let mut steer_card = zh_card;
        steer_card.apply(
            LiveEvent::SteerInjected {
                excerpt: Some("also check docs".to_owned()),
            },
            t0 + Duration::from_secs(6),
        );
        let (_, s_zh) = steer_card.render_running_embed(t0 + Duration::from_secs(7));
        assert!(
            s_zh["description"]
                .as_str()
                .unwrap()
                .contains("↪️ 已融入主人新指令 · also check docs")
        );
        let steer_en = steer_card.with_locale(Locale::En);
        let (_, s_en) = steer_en.render_running_embed(t0 + Duration::from_secs(7));
        assert!(
            s_en["description"]
                .as_str()
                .unwrap()
                .contains("↪️ Steered with owner follow-up · also check docs")
        );
    }

    #[test]
    fn steer_banner_stays_pinned_without_plan_steps_after_many_tool_calls() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::with_start(None, 1_798_176_155, t0).with_locale(Locale::ZhCn);
        card.apply(
            LiveEvent::SteerInjected {
                excerpt: Some("补查 6 张附图".to_owned()),
            },
            t0 + Duration::from_secs(1),
        );
        for i in 1..=6u64 {
            card.apply(
                LiveEvent::StepStart {
                    step_index: Some(i),
                    kind: "execute".to_owned(),
                    detail: Some(format!("cmd-{i}")),
                },
                t0 + Duration::from_secs(1 + i),
            );
            card.apply(
                LiveEvent::StepDone {
                    step_index: Some(i),
                    ok: true,
                },
                t0 + Duration::from_secs(2 + i),
            );
        }
        assert_eq!(card.step_count(), 6);
        let (_, embed) = card.render_running_embed(t0 + Duration::from_secs(10));
        let desc = embed["description"].as_str().unwrap();
        assert_eq!(
            desc.matches("↪️ 已融入主人新指令 · 补查 6 张附图").count(),
            1
        );
        assert!(desc.contains("cmd-6"));
        assert!(!desc.contains("cmd-1"));
        let v2 = card.render_running_v2(t0 + Duration::from_secs(10), &[]);
        let v2_str = serde_json::to_string(&v2).unwrap();
        assert!(v2_str.contains("↪️ 已融入主人新指令 · 补查 6 张附图"));
        let plain = card.render_running(t0 + Duration::from_secs(10));
        assert!(plain.contains("↪️ 已融入主人新指令 · 补查 6 张附图"));
    }

    #[test]
    fn three_layer_running_panel_and_deterministic_timestamp_summary() {
        let t0 = Instant::now();
        let start_epoch = 1_798_176_155; // deterministic synthetic epoch
        let mut card = LiveTraceCard::with_start(Some(PathBuf::from("/ws")), start_epoch, t0);

        for i in 0..9u64 {
            card.apply(
                LiveEvent::StepStart {
                    step_index: Some(i),
                    kind: "tool_call".to_owned(),
                    detail: Some(format!("run_command step-{i} /ws/src/f{i}.rs")),
                },
                t0 + Duration::from_secs(i * 3),
            );
        }
        card.apply(
            LiveEvent::StepDone {
                step_index: Some(8),
                ok: false,
            },
            t0 + Duration::from_secs(30),
        );
        card.apply(
            LiveEvent::SubprocessAlive {
                cmd: "cargo test".to_owned(),
                renewed: true,
            },
            t0 + Duration::from_secs(40),
        );
        card.apply(
            LiveEvent::StreamPreview {
                text: "正在汇总测试结果…".to_owned(),
            },
            t0 + Duration::from_secs(41),
        );

        let running = card.render_running(t0 + Duration::from_secs(42));
        assert!(running.contains("🔄 执行中 · 已耗时 42s"));
        assert!(running.contains("活跃：cargo test · 活跃续期"));
        assert!(running.contains("… 已完成前 2 步"));
        assert!(running.contains("✕"));
        assert!(running.contains("💬 正在汇总测试结果…"));
        assert!(running.encode_utf16().count() <= MAX_RENDER_UTF16);

        let summary =
            card.render_final_summary(start_epoch + 348, t0 + Duration::from_secs(348), true);
        assert_eq!(summary.lines().count(), 1);
        assert_eq!(summary, "-# ✅ 已完成 · 9 步 · 耗时 5m48s · 续期 1 次");
    }

    #[test]
    fn header_note_renders_in_running_embed_and_collapses_to_single_line() {
        let t0 = Instant::now();
        let card = LiveTraceCard::with_start(None, 1_798_176_155, t0)
            .with_header_note(Some("来自 👑 主控助理 派单".to_owned()));
        let (content, embed) = card.render_running_embed(t0 + Duration::from_secs(5));
        assert_eq!(content, "-# 来自 👑 主控助理 派单");
        assert_eq!(embed["color"], TRACE_EMBED_COLOR);
        assert_eq!(embed["title"], "⚙️ 执行中");
        assert_eq!(embed["description"], "▸ 准备中…");
        assert_eq!(embed["footer"]["text"], "耗时 5s");
        let summary = card.render_final_summary(1_798_176_165, t0 + Duration::from_secs(10), true);
        assert_eq!(summary, "-# ✅ 已完成 · 耗时 10s");

        let prefixed = LiveTraceCard::with_start(None, 1_798_176_155, t0)
            .with_header_note(Some("-# 来自 👑 主控助理 派单".to_owned()));
        let (p_content, _) = prefixed.render_running_embed(t0 + Duration::from_secs(5));
        assert_eq!(p_content, "-# 来自 👑 主控助理 派单");
        assert!(!p_content.contains("-# -# "));
    }

    #[test]
    fn model_info_appends_to_collapsed_summary_line() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::with_start(None, 1_798_176_155, t0);
        card.apply(
            LiveEvent::ModelInfo {
                model: "gemini-4-neon-high".to_owned(),
            },
            t0 + Duration::from_secs(1),
        );
        let summary = card.render_final_summary(1_798_176_165, t0 + Duration::from_secs(10), true);
        assert_eq!(summary, "-# ✅ 已完成 · 耗时 10s · gemini-4-neon-high");
    }

    #[test]
    fn semantic_status_covers_all_three_engines_and_unknown_tool_fallback() {
        let t0 = Instant::now();
        let mut en_card =
            LiveTraceCard::with_start(None, 1_798_176_155, t0).with_locale(Locale::En);
        for (idx, (kind, detail)) in [
            ("read_file", "read_file src/main.rs"),
            ("command_execution", "cargo test"),
            ("Bash", "Bash ls -la"),
            ("quantum_future_tool", "quantum_future_tool --probe"),
        ]
        .into_iter()
        .enumerate()
        {
            en_card.apply(
                LiveEvent::StepStart {
                    step_index: Some(idx as u64 + 1),
                    kind: kind.to_owned(),
                    detail: Some(detail.to_owned()),
                },
                t0 + Duration::from_secs(idx as u64),
            );
        }
        let (_, en_embed) = en_card.render_running_embed(t0 + Duration::from_secs(5));
        let desc = en_embed["description"].as_str().unwrap();
        assert!(desc.contains("⚙️ Running command · cargo test"));
        assert!(desc.contains("⚙️ Running command · ls -la"));
        assert!(desc.contains("🔧 quantum_future_tool · --probe"));
        assert_eq!(
            format_step_display("edit_file", "edit_file src/lib.rs", Locale::ZhCn),
            "✏️ 编辑代码 · src/lib.rs"
        );
        assert_eq!(
            format_step_display("thinking", "", Locale::ZhCn),
            "🧠 思考规划"
        );
        assert_eq!(
            format_step_display("WebSearch", "rust discord", Locale::En),
            "🌐 Searching web · rust discord"
        );
        assert_eq!(
            format_step_display("invoke_subagent", "", Locale::En),
            "🤝 Collaborating"
        );
        assert_eq!(
            format_step_display("mystery_op", "mystery_op", Locale::ZhCn),
            "🔧 mystery_op"
        );

        let summary =
            en_card.render_final_summary(1_798_176_160, t0 + Duration::from_secs(5), true);
        assert_eq!(summary, "-# ✅ Completed · 4 steps · 5s");
    }

    #[test]
    fn live_trace_v2_card_and_collapse_payloads() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::with_start(None, 1_798_176_155, t0)
            .with_locale(Locale::ZhCn)
            .with_header_note(Some("来自 👑 主控助理 派单".to_owned()));
        card.apply(
            LiveEvent::StepStart {
                step_index: Some(1),
                kind: "read_file".to_owned(),
                detail: Some("read_file src/lib.rs".to_owned()),
            },
            t0 + Duration::from_secs(1),
        );
        let stop_row = json!({
            "type": 1,
            "components": [{"type": 2, "style": 4, "label": "⏹ 停止", "custom_id": "bb:stop:lane:1"}]
        });
        let v2 = card.render_running_v2(t0 + Duration::from_secs(4), &[stop_row]);
        let top = v2.as_array().unwrap();
        assert_eq!(top.len(), 2);
        assert_eq!(top[0]["type"], 10);
        assert_eq!(top[1]["type"], 17);
        assert_eq!(top[1]["accent_color"], TRACE_EMBED_COLOR);
        let inner = top[1]["components"].as_array().unwrap();
        assert!(
            inner[0]["content"]
                .as_str()
                .unwrap()
                .contains("📖 阅读文件 · src/lib.rs")
        );
        assert_eq!(inner[1]["type"], 14);
        assert_eq!(inner[2]["type"], 10);
        assert_eq!(inner[3]["type"], 1);

        let collapsed = card.render_final_v2(1_798_176_165, t0 + Duration::from_secs(10), true);
        let c_arr = collapsed.as_array().unwrap();
        assert_eq!(c_arr.len(), 1);
        assert_eq!(c_arr[0]["type"], 10);
        assert!(
            c_arr[0]["content"]
                .as_str()
                .unwrap()
                .starts_with("-# ✅ 已完成")
        );
    }

    #[test]
    fn embed_card_three_sections_with_plan_omits_raw_rows_and_colorful_emojis() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::with_start(None, 1_798_176_155, t0);
        assert!(!card.has_meaningful_activity());
        card.apply(
            LiveEvent::FocusUpdate {
                focus: "打磨蓝色 Embed 进度卡".to_owned(),
            },
            t0 + Duration::from_secs(1),
        );
        card.apply(
            LiveEvent::StepsUpdate {
                steps: vec![
                    PlanStep {
                        title: "Add blue embed renderer".to_owned(),
                        status: "done".to_owned(),
                    },
                    PlanStep {
                        title:
                            "Wire auto collapse with a very long title exceeding forty two chars"
                                .to_owned(),
                        status: "in_progress".to_owned(),
                    },
                    PlanStep {
                        title: "Failed check".to_owned(),
                        status: "failed".to_owned(),
                    },
                    PlanStep {
                        title: "Release deploy".to_owned(),
                        status: "pending".to_owned(),
                    },
                ],
            },
            t0 + Duration::from_secs(2),
        );
        for i in 0..6u64 {
            card.apply(
                LiveEvent::StepStart {
                    step_index: Some(i),
                    kind: "read_file".to_owned(),
                    detail: Some(format!("read_file file-{i}.rs")),
                },
                t0 + Duration::from_secs(3 + i),
            );
        }
        assert!(card.has_meaningful_activity());
        let (_, embed) = card.render_running_embed(t0 + Duration::from_secs(12));
        assert_eq!(embed["color"], TRACE_EMBED_COLOR);
        assert_eq!(embed["title"], "⚙️ 执行中 · 进度 1/4");
        let desc = embed["description"].as_str().unwrap();
        assert!(desc.contains("*打磨蓝色 Embed 进度卡*"));
        assert!(desc.contains("✓ Add blue embed renderer"));
        assert!(desc.contains("▸ **Wire auto collapse"));
        assert!(desc.contains("✕ Failed check"));
        assert!(desc.contains("○ Release deploy"));
        for banned in ["✅", "⬜", "🔄", "⏳", "📋", "file-5.rs"] {
            assert!(!desc.contains(banned), "unexpected token in desc: {banned}");
        }
        let footer = embed["footer"]["text"].as_str().unwrap();
        assert!(footer.contains("当前：📖 阅读文件 · file-5.rs"));
        assert!(footer.contains("累计 6 步"));
        assert!(footer.contains("耗时 12s"));

        let summary = card.render_final_summary(1_798_176_175, t0 + Duration::from_secs(20), true);
        assert_eq!(summary, "-# ✅ 已完成 1/4 · 耗时 20s");
    }

    #[test]
    fn embed_card_short_task_caps_at_three_actions() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::with_start(None, 1_798_176_155, t0);
        for i in 0..5u64 {
            card.apply(
                LiveEvent::StepStart {
                    step_index: Some(i),
                    kind: "run_command".to_owned(),
                    detail: Some(format!("run_command cmd-{i}")),
                },
                t0 + Duration::from_secs(i * 2),
            );
        }
        let (_, embed) = card.render_running_embed(t0 + Duration::from_secs(12));
        let desc = embed["description"].as_str().unwrap();
        assert!(!desc.contains("cmd-0"));
        assert!(!desc.contains("cmd-1"));
        assert!(desc.contains("cmd-2"));
        assert!(desc.contains("cmd-3"));
        assert!(desc.contains("cmd-4"));
        assert_eq!(desc.lines().count(), 3);
    }
}
