//! Native three-layer real-time execution trace card and deterministic
//! local-timestamp final summary (0 tokens).
use crate::i18n::Locale;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const TRACE_EMBED_COLOR: u32 = 0x3498DB;
pub const TRACE_RETRY_EMBED_COLOR: u32 = 0xF39C12;
pub const TRACE_WAITING_COLLAPSE_COLOR: u32 = 0x64748B;
const MAX_RETRY_REASON_COLS: usize = 44;
const MAX_TRACE_STEPS_RENDER: usize = 7;
const MAX_TRACE_STEPS_WITH_PLAN: usize = 4;
const MAX_SHORT_TRACE_STEPS: usize = 3;
const MAX_PLAN_STEPS: usize = 12;
const MAX_PLAN_STEPS_RENDER: usize = 10;
const MAX_FOCUS_CHARS: usize = 96;
const MAX_PLAN_TITLE_COLS: usize = 38;
const MAX_STEP_LINE_COLS: usize = 52;
const MAX_FOOTER_ITEM_COLS: usize = 36;
const MAX_SINGLE_FILENAME_COLS: usize = 24;
const MAX_FILE_DETAIL_COLS: usize = 24;
const MAX_DETAIL_CHARS: usize = 256;
const MAX_PREVIEW_CHARS: usize = 220;
const MAX_RENDER_UTF16: usize = 1800;
pub const DEFAULT_TASK_SUBJECT_COLS: usize = 96;
const MAX_CONTEXT_NOTICE_COLS: usize = 140;
const MAX_CONCRETE_SUBJECT_COLS: usize = 140;
const MAX_SUMMARY_CONTEXT_COLS: usize = 120;
const MAX_FAILURE_LAST_STEP_COLS: usize = 64;
const MAX_EPHEMERAL_STATUS_COLS: usize = 100;

/// Normalized silent-turn outcome rendered as an honest 1-line gray receipt
/// (never claims `✅ Completed` on non-reply background/relay turns).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum SilentFinishOutcome {
    /// Non-`--silent` `dispatch`/`followup` where `peer_bus` already posted its own receipt.
    DispatchedWithReceipt,
    RelayedTo {
        target: String,
    },
    RepliedSilentlyTo {
        target: String,
    },
    DeferredTimer {
        secs: u64,
    },
    #[default]
    HandledSilently,
}

impl SilentFinishOutcome {
    pub fn rank(&self) -> u8 {
        match self {
            Self::DispatchedWithReceipt => 4,
            Self::RelayedTo { .. } => 3,
            Self::RepliedSilentlyTo { .. } => 2,
            Self::DeferredTimer { .. } => 1,
            Self::HandledSilently => 0,
        }
    }

    pub fn merge(&mut self, candidate: Self) {
        if candidate.rank() > self.rank()
            || (candidate.rank() == self.rank() && candidate.rank() > 0)
        {
            *self = candidate;
        }
    }
}

pub fn format_timer_delay(secs: u64) -> String {
    if secs < 60 {
        return format!("{secs}s");
    }
    if secs < 3600 {
        let m = secs / 60;
        let s = secs % 60;
        return if s == 0 {
            format!("{m}m")
        } else {
            format!("{m}m{s}s")
        };
    }
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if m == 0 && s == 0 {
        format!("{h}h")
    } else if s == 0 {
        format!("{h}h{m}m")
    } else {
        format!("{h}h{m}m{s}s")
    }
}

fn sanitize_outcome_target(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|ch| {
            if ch.is_control() || matches!(ch, '\r' | '\n' | '`') {
                ' '
            } else {
                ch
            }
        })
        .collect();
    let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    let clipped = clip_by_display_width(&collapsed, 28);
    (!clipped.trim().is_empty()).then_some(clipped)
}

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
    UpstreamRetry {
        attempt: Option<u32>,
        reason: String,
    },
    UpstreamRecovered,
    EphemeralStatus {
        text: Option<String>,
    },
}

fn parse_leading_u32(s: &str) -> Option<u32> {
    let digits_len = s.bytes().take_while(|b| b.is_ascii_digit()).count();
    if digits_len == 0 {
        return None;
    }
    s[..digits_len].parse::<u32>().ok().filter(|&n| n > 0)
}

fn extract_retry_attempt(text: &str) -> Option<u32> {
    let lower = text.to_ascii_lowercase();
    if let Some(pos) = lower.find("(attempt ")
        && let Some(n) = parse_leading_u32(&lower[pos + "(attempt ".len()..])
    {
        return Some(n);
    }
    if let Some(pos) = lower.find("attempt ")
        && let Some(n) = parse_leading_u32(&lower[pos + "attempt ".len()..])
    {
        return Some(n);
    }
    for marker in ["reconnecting... ", "reconnecting "] {
        if let Some(pos) = lower.find(marker) {
            let rest = &lower[pos + marker.len()..];
            let digits_len = rest.bytes().take_while(|b| b.is_ascii_digit()).count();
            if digits_len > 0
                && rest[digits_len..].starts_with('/')
                && let Some(n) = rest[..digits_len].parse::<u32>().ok().filter(|&v| v > 0)
            {
                return Some(n);
            }
        }
    }
    None
}

fn strip_retry_wrapper_prefix(text: &str) -> &str {
    let trimmed = text.trim_start();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("api error (attempt ")
        && let Some(after_paren) = trimmed.find("):")
    {
        return trimmed[after_paren + 2..].trim_start();
    }
    for prefix in [
        "api error:",
        "request failed:",
        "stream disconnected before completion:",
    ] {
        if lower.starts_with(prefix) {
            return trimmed[prefix.len()..].trim_start();
        }
    }
    trimmed
}

/// Parse an upstream API retry/timeout message into `(attempt, clean_reason)`.
/// Redacts secrets first, strips noisy wrapper prefixes/suffixes, and clips
/// the resulting reason for compact mobile display.
pub fn parse_upstream_retry_error(raw: &str) -> (Option<u32>, String) {
    let redacted = redact_and_clip(raw, None, 160);
    let attempt = extract_retry_attempt(&redacted);
    let mut reason = redacted.as_str();
    for _ in 0..3 {
        let next = strip_retry_wrapper_prefix(reason);
        if next == reason {
            break;
        }
        reason = next;
    }
    let lower = reason.to_ascii_lowercase();
    if lower.contains("timeout")
        && lower.ends_with(": context deadline exceeded")
        && let Some(cut) = lower.rfind(": context deadline exceeded")
    {
        reason = reason[..cut].trim_end();
    }
    (
        attempt,
        clip_by_display_width(reason.trim(), MAX_RETRY_REASON_COLS),
    )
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

fn local_tm(epoch_secs: i64) -> Option<(i32, i32, i32, i32, i32)> {
    let (_y, mon, mday, hour, min, sec) = crate::platform::time::local_calendar_hms(epoch_secs)?;
    Some((mon, mday, hour, min, sec))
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

/// Approximate terminal/mobile display width for one Unicode scalar value.
/// CJK ideographs, fullwidth forms, and common emoji count as 2 columns;
/// variation selectors, ZWJ, and combining marks count as 0.
pub fn char_display_width(ch: char) -> usize {
    let cp = ch as u32;
    if matches!(cp, 0xFE0E | 0xFE0F | 0x200D) || (0x0300..=0x036F).contains(&cp) {
        return 0;
    }
    if (0x1100..=0x115F).contains(&cp)
        || (0x2300..=0x23FF).contains(&cp)
        || (0x2600..=0x27BF).contains(&cp)
        || (0x2E80..=0x33FF).contains(&cp)
        || (0x3400..=0x4DBF).contains(&cp)
        || (0x4E00..=0x9FFF).contains(&cp)
        || (0xAC00..=0xD7AF).contains(&cp)
        || (0xF900..=0xFAFF).contains(&cp)
        || (0xFF01..=0xFF60).contains(&cp)
        || (0xFFE0..=0xFFE6).contains(&cp)
        || (0x1F300..=0x1FAFF).contains(&cp)
        || (0x20000..=0x2FA1F).contains(&cp)
    {
        return 2;
    }
    1
}

/// Total approximate display column width of `s`.
pub fn display_width(s: &str) -> usize {
    s.chars().map(char_display_width).sum()
}

/// Clip `s` to at most `max_cols` display columns, appending `'…'` if clipped.
pub fn clip_by_display_width(s: &str, max_cols: usize) -> String {
    if display_width(s) <= max_cols {
        return s.to_owned();
    }
    if max_cols == 0 {
        return String::new();
    }
    if max_cols == 1 {
        return "…".to_owned();
    }
    let limit = max_cols - 1;
    let mut used = 0usize;
    let mut out = String::new();
    for ch in s.chars() {
        let w = char_display_width(ch);
        if used + w > limit {
            break;
        }
        out.push(ch);
        used += w;
    }
    let trimmed = out.trim_end();
    format!("{trimmed}…")
}

/// Middle-ellipsis truncation for a single filename preserving both its prefix
/// and extension (e.g. `very_long_…_name.rs`) within `max_cols` display columns.
pub fn middle_ellipsis_filename(name: &str, max_cols: usize) -> String {
    if display_width(name) <= max_cols {
        return name.to_owned();
    }
    if max_cols <= 2 {
        return clip_by_display_width(name, max_cols);
    }
    let budget = max_cols - 1;
    let ext_cols = name
        .rfind('.')
        .filter(|&idx| idx > 0)
        .map(|idx| display_width(&name[idx..]))
        .filter(|&w| w <= 8 && w + 3 <= max_cols);
    let tail_budget = match ext_cols {
        Some(ew) => ((budget * 42) / 100)
            .max(ew + 2)
            .min(budget.saturating_sub(2)),
        None => ((budget * 40) / 100).max(2).min(budget.saturating_sub(2)),
    };
    let head_budget = budget.saturating_sub(tail_budget);

    let mut head = String::new();
    let mut head_used = 0usize;
    for ch in name.chars() {
        let w = char_display_width(ch);
        if head_used + w > head_budget {
            break;
        }
        head.push(ch);
        head_used += w;
    }

    let mut tail_rev = Vec::new();
    let mut tail_used = 0usize;
    for ch in name.chars().rev() {
        let w = char_display_width(ch);
        if tail_used + w > tail_budget {
            break;
        }
        tail_rev.push(ch);
        tail_used += w;
    }
    tail_rev.reverse();
    let tail: String = tail_rev.into_iter().collect();
    format!("{head}…{tail}")
}

fn is_home_user_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')
}

/// Replace `/Users/<user>/`, `/home/<user>/`, and Windows `<drive>:\Users\<user>\`
/// prefixes with `~/`, skipping URLs.
pub fn abbreviate_home_paths(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < bytes.len() {
        let rest = &text[i..];
        let unix_prefix_len = if rest.starts_with("/Users/") {
            Some(7)
        } else if rest.starts_with("/home/") {
            Some(6)
        } else {
            None
        };
        if let Some(plen) = unix_prefix_len {
            let prev_is_scheme = i >= 2 && &bytes[i - 2..i] == b":/"
                || (i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b':'));
            if !prev_is_scheme {
                let after = &bytes[i + plen..];
                let mut ulen = 0usize;
                while ulen < after.len() && is_home_user_char(after[ulen]) {
                    ulen += 1;
                }
                if ulen > 0 && ulen < after.len() && after[ulen] == b'/' {
                    out.push_str("~/");
                    i += plen + ulen + 1;
                    continue;
                }
            }
        }
        // Match Windows `<drive>:\Users\<user>\` or `<drive>:/Users/<user>/`.
        if bytes.len() - i >= 10
            && bytes[i].is_ascii_alphabetic()
            && bytes[i + 1] == b':'
            && (bytes[i + 2] == b'\\' || bytes[i + 2] == b'/')
            && bytes[i + 3..i + 8].eq_ignore_ascii_case(b"users")
            && (bytes[i + 8] == b'\\' || bytes[i + 8] == b'/')
        {
            let prev_is_ident =
                i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'/');
            if !prev_is_ident {
                let sep = bytes[i + 8];
                let after = &bytes[i + 9..];
                let mut ulen = 0usize;
                while ulen < after.len() && is_home_user_char(after[ulen]) {
                    ulen += 1;
                }
                if ulen > 0
                    && ulen < after.len()
                    && (after[ulen] == sep || after[ulen] == b'/' || after[ulen] == b'\\')
                {
                    out.push_str("~/");
                    i += 9 + ulen + 1;
                    continue;
                }
            }
        }
        let Some(ch) = rest.chars().next() else {
            break;
        };
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn shorten_single_long_token(tok: &str) -> String {
    if tok.contains("://") || display_width(tok) <= 40 {
        return tok.to_owned();
    }
    if let Some(rest) = tok.strip_prefix("~/") {
        let segs: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
        if segs.len() >= 3 {
            let file = middle_ellipsis_filename(segs[segs.len() - 1], MAX_SINGLE_FILENAME_COLS);
            let parent = segs[segs.len() - 2];
            let suffix = if rest.ends_with('/') { "/" } else { "" };
            return format!("~/…/{parent}/{file}{suffix}");
        }
    } else if let Some(rest) = tok.strip_prefix('/') {
        let segs: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
        if segs.len() >= 4 {
            let file = middle_ellipsis_filename(segs[segs.len() - 1], MAX_SINGLE_FILENAME_COLS);
            let parent = segs[segs.len() - 2];
            let suffix = if rest.ends_with('/') { "/" } else { "" };
            return format!("…/{parent}/{file}{suffix}");
        }
    }
    tok.to_owned()
}

/// Abbreviate `/Users/<user>/` and `/home/<user>/` to `~/` and compact overly
/// long absolute paths (`> 40` cols) down to `~/…/<parent>/<file>` or
/// `…/<parent>/<file>`, leaving `http(s)://` URLs verbatim.
pub fn shorten_long_paths_in_text(text: &str) -> String {
    let homed = abbreviate_home_paths(text);
    let mut out = String::with_capacity(homed.len());
    let mut chars = homed.char_indices().peekable();
    let is_delim = |c: char| {
        c.is_whitespace() || matches!(c, '`' | '"' | '\'' | '(' | ')' | '[' | ']' | ',' | ';')
    };
    while let Some((start, ch)) = chars.next() {
        if is_delim(ch) {
            out.push(ch);
            continue;
        }
        let mut end = start + ch.len_utf8();
        while let Some(&(next_i, next_ch)) = chars.peek() {
            if is_delim(next_ch) {
                break;
            }
            chars.next();
            end = next_i + next_ch.len_utf8();
        }
        let tok = &homed[start..end];
        out.push_str(&shorten_single_long_token(tok));
    }
    out
}

fn is_file_step_kind(kind: &str) -> bool {
    matches!(
        kind.trim().to_ascii_lowercase().as_str(),
        "read"
            | "edit"
            | "read_file"
            | "view_file"
            | "edit_file"
            | "write_file"
            | "write"
            | "file_change"
            | "replace_file_content"
            | "multi_replace_file_content"
            | "list_dir"
            | "glob"
    )
}

fn is_command_step_kind(kind: &str) -> bool {
    matches!(
        kind.trim().to_ascii_lowercase().as_str(),
        "execute" | "run_command" | "command_execution" | "bash" | "shell"
    )
}

fn format_single_file_path(raw: &str, workspace_root: Option<&Path>) -> String {
    let mut s = raw
        .trim()
        .trim_matches(|c| matches!(c, '`' | '"' | '\''))
        .trim();
    loop {
        let lower = s.to_ascii_lowercase();
        let matched = ["file", "read", "edit", "write", "view"]
            .iter()
            .find_map(|p| {
                let len = p.len();
                if lower.len() > len && lower.starts_with(p) {
                    let after = &s[len..];
                    if after.starts_with([' ', ':']) {
                        return Some(after.trim_start_matches([' ', ':', '\t']));
                    }
                }
                None
            });
        if let Some(rest) = matched {
            s = rest.trim_matches(|c| matches!(c, '`' | '"' | '\'')).trim();
            continue;
        }
        if let Some(rest) = s.strip_prefix("file://") {
            s = rest.trim();
            continue;
        }
        break;
    }
    let mut owned = s.to_owned();
    if let Some(root) = workspace_root
        && let Some(root_str) = root.to_str()
        && !root_str.is_empty()
    {
        let with_slash = if root_str.ends_with('/') {
            root_str.to_owned()
        } else {
            format!("{root_str}/")
        };
        if let Some(rel) = owned.strip_prefix(&with_slash) {
            owned = rel.to_owned();
        } else if owned == root_str {
            return ".".to_owned();
        }
    }
    let homed = abbreviate_home_paths(&owned);
    let cleaned = homed.strip_prefix("~/").unwrap_or(&homed);
    let mut stack: Vec<&str> = Vec::new();
    for seg in cleaned.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                stack.pop();
            }
            other => stack.push(other),
        }
    }
    let Some(&file) = stack.last() else {
        return cleaned.to_owned();
    };
    let file_short = middle_ellipsis_filename(file, MAX_SINGLE_FILENAME_COLS);
    if stack.len() >= 2 {
        let parent = stack[stack.len() - 2];
        let candidate = format!("{parent}/{file_short}");
        if display_width(&candidate) <= MAX_FILE_DETAIL_COLS {
            return candidate;
        }
    }
    file_short
}

/// Tail-first formatter for file steps: strips redundant prefixes (`File `,
/// `Read `, etc.), `../` jumps, and home/workspace prefixes, keeping
/// `<parent>/<file>` or a middle-ellipsized filename.
pub fn format_file_step_detail(raw: &str, workspace_root: Option<&Path>) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.contains(", ") {
        return trimmed
            .split(", ")
            .map(|part| format_single_file_path(part, workspace_root))
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(", ");
    }
    format_single_file_path(trimmed, workspace_root)
}

fn consume_shell_arg(s: &str) -> Option<&str> {
    let trimmed = s.trim_start();
    if let Some(quote) = trimmed.chars().next().filter(|&c| c == '"' || c == '\'') {
        let rest = &trimmed[1..];
        let mut escaped = false;
        for (i, ch) in rest.char_indices() {
            if escaped {
                escaped = false;
                continue;
            }
            if ch == '\\' && quote == '"' {
                escaped = true;
                continue;
            }
            if ch == quote {
                return Some(&rest[i + 1..]);
            }
        }
        None
    } else {
        let end = trimmed
            .find(|c: char| c.is_whitespace() || matches!(c, '&' | ';'))
            .unwrap_or(trimmed.len());
        (end > 0).then_some(&trimmed[end..])
    }
}

fn strip_matching_outer_quotes(s: &str) -> &str {
    let trimmed = s.trim();
    let mut chars = trimmed.chars();
    let Some(first) = chars.next().filter(|&c| c == '\'' || c == '"') else {
        return trimmed;
    };
    if trimmed.len() < 2 || !trimmed.ends_with(first) {
        return trimmed;
    }
    let inner = &trimmed[1..trimmed.len() - 1];
    let mut escaped = false;
    for ch in inner.chars() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' && first == '"' {
            escaped = true;
            continue;
        }
        if ch == first {
            return trimmed;
        }
    }
    inner.trim()
}

fn strip_shell_wrapper(s: &str) -> Option<&str> {
    let trimmed = s.trim_start();
    let end_tok = trimmed.find(char::is_whitespace)?;
    let exe = &trimmed[..end_tok];
    let base = exe.rsplit('/').next().unwrap_or(exe);
    if !matches!(base, "zsh" | "bash" | "sh" | "fish") {
        return None;
    }
    let after_exe = trimmed[end_tok..].trim_start();
    let flag_end = after_exe
        .find(char::is_whitespace)
        .unwrap_or(after_exe.len());
    let flag = &after_exe[..flag_end];
    if !matches!(flag, "-c" | "-lc" | "-ic" | "-cl" | "-ci") {
        return None;
    }
    let body = strip_matching_outer_quotes(after_exe[flag_end..].trim_start());
    (!body.is_empty()).then_some(body)
}

fn strip_leading_cd(s: &str) -> Option<&str> {
    let trimmed = s.trim_start();
    let after_cd = trimmed.strip_prefix("cd")?;
    if !after_cd.starts_with(char::is_whitespace) {
        return None;
    }
    let after_arg = consume_shell_arg(after_cd)?.trim_start();
    let rest = if let Some(r) = after_arg.strip_prefix("&&") {
        r.trim_start()
    } else {
        let r = after_arg.strip_prefix(';')?;
        r.trim_start()
    };
    (!rest.is_empty()).then_some(rest)
}

fn strip_leading_env_wrapper(s: &str) -> Option<&str> {
    let trimmed = s.trim_start();
    let after_env = trimmed.strip_prefix("env")?;
    if !after_env.starts_with(char::is_whitespace) {
        return None;
    }
    let mut rest = after_env.trim_start();
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix("-i")
            && r.starts_with(char::is_whitespace)
        {
            rest = r.trim_start();
            continue;
        }
        if let Some(r) = rest.strip_prefix("-u")
            && r.starts_with(char::is_whitespace)
        {
            if let Some(after_var) = consume_shell_arg(r) {
                rest = after_var.trim_start();
                continue;
            }
            return None;
        }
        break;
    }
    (!rest.is_empty()).then_some(rest)
}

fn strip_leading_env_assignment(s: &str) -> Option<&str> {
    let trimmed = s.trim_start();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty() || !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return None;
    }
    let mut eq_idx = 1usize;
    while eq_idx < bytes.len() && (bytes[eq_idx].is_ascii_alphanumeric() || bytes[eq_idx] == b'_') {
        eq_idx += 1;
    }
    if eq_idx >= bytes.len() || bytes[eq_idx] != b'=' {
        return None;
    }
    let after_eq = &trimmed[eq_idx + 1..];
    let after_val = if after_eq.starts_with(['"', '\'']) {
        consume_shell_arg(after_eq)?
    } else {
        let end = after_eq.find(char::is_whitespace)?;
        &after_eq[end..]
    };
    let rest = after_val.trim_start();
    (!rest.is_empty()).then_some(rest)
}

/// Strip leading shell boilerplate (`cd <dir> &&`, `TMPDIR=...`, `env`,
/// `zsh -c`) and abbreviate remaining home directory prefixes to `~/`.
pub fn format_command_step_detail(raw: &str) -> String {
    let mut cur = raw.trim();
    for _ in 0..8 {
        if let Some(next) = strip_shell_wrapper(cur)
            .or_else(|| strip_leading_cd(cur))
            .or_else(|| strip_leading_env_wrapper(cur))
            .or_else(|| strip_leading_env_assignment(cur))
        {
            cur = next;
        } else {
            break;
        }
    }
    abbreviate_home_paths(cur)
}

fn step_label(kind: &str, detail: &str) -> String {
    if !detail.is_empty() {
        return detail.to_owned();
    }
    kind.to_owned()
}

/// Format a tool step compactly as `<icon> <detail>` when specific detail is
/// present (saving mobile width), falling back to the full semantic label when
/// `detail` is empty or identical to `kind`.
pub fn format_step_display(kind: &str, detail: &str, locale: Locale) -> String {
    let semantic = crate::i18n::semantic_tool_label(kind, locale);
    let trimmed = detail.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case(kind.trim()) {
        return semantic;
    }
    let known_icon = crate::i18n::semantic_tool_icon(kind);
    let stripped = if known_icon.is_some() {
        kind.trim()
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
                    Some(
                        trimmed[k_len..]
                            .trim_start_matches(|c: char| c.is_whitespace() || c == ':'),
                    )
                } else {
                    None
                }
            })
            .unwrap_or(trimmed)
    } else {
        trimmed
    };
    let formatted = if is_file_step_kind(kind) {
        format_file_step_detail(stripped, None)
    } else if is_command_step_kind(kind) {
        format_command_step_detail(stripped)
    } else {
        stripped.to_owned()
    };
    if formatted.is_empty() {
        semantic
    } else {
        let icon = known_icon.unwrap_or_else(|| semantic.split_whitespace().next().unwrap_or("🔧"));
        format!("{icon} {formatted}")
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

fn strip_leading_mention(line: &str) -> &str {
    let mut s = line.trim_start();
    while s.starts_with("<@") {
        let Some(end) = s.find('>') else {
            break;
        };
        let inner = &s[2..end];
        let digits = inner
            .strip_prefix('!')
            .or_else(|| inner.strip_prefix('&'))
            .unwrap_or(inner);
        if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
            s = s[end + 1..].trim_start();
        } else {
            break;
        }
    }
    s
}

fn strip_list_or_heading_prefix(line: &str) -> &str {
    let mut s = strip_leading_mention(line);
    // Strip leading Markdown heading markers (`# `, `## `, ...).
    let hashes = s.bytes().take_while(|b| *b == b'#').count();
    if hashes > 0 {
        let rest = &s[hashes..];
        if rest.starts_with(' ') {
            s = rest.trim_start();
        }
    }
    // Strip leading quote marker (`> `).
    while let Some(rest) = s.strip_prefix("> ").or_else(|| s.strip_prefix('>')) {
        if rest.is_empty() {
            break;
        }
        s = rest.trim_start();
    }
    // Strip bullet list prefixes.
    for prefix in ["- ", "* ", "• ", "+ "] {
        if let Some(rest) = s.strip_prefix(prefix) {
            s = rest.trim_start();
            break;
        }
    }
    // Strip simple numbered list prefix like `1. ` or `2) `.
    let digit_len = s.bytes().take_while(|b| b.is_ascii_digit()).count();
    if digit_len > 0 && digit_len <= 3 {
        let after_digits = &s[digit_len..];
        if let Some(rest) = after_digits
            .strip_prefix(". ")
            .or_else(|| after_digits.strip_prefix(") "))
            .or_else(|| after_digits.strip_prefix("、"))
        {
            s = rest.trim_start();
        }
    }
    strip_leading_mention(s).trim()
}

fn unwrap_outer_wrappers(line: &str) -> &str {
    let mut s = line.trim();
    loop {
        if let Some(inner) = s.strip_prefix("**").and_then(|r| r.strip_suffix("**")) {
            s = inner.trim();
        } else if let Some(inner) = s.strip_prefix('`').and_then(|r| r.strip_suffix('`')) {
            s = inner.trim();
        } else if let Some(inner) = s.strip_prefix('【').and_then(|r| r.strip_suffix('】')) {
            s = inner.trim();
        } else {
            break;
        }
    }
    s
}

/// Extract a single-line, redacted, deterministic task subject from a prompt/dispatch body.
/// Skips envelope headers, notice/delivery hints, code fences, and dividers.
pub fn extract_task_subject(
    raw: &str,
    workspace_root: Option<&Path>,
    max_cols: usize,
) -> Option<String> {
    let mut in_fence = false;
    for raw_line in raw.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }
        if trimmed.starts_with("<!--")
            || trimmed.starts_with("[PEER_BUS")
            || trimmed.starts_with("[LOCAL_NOTIFY")
            || trimmed.starts_with("[引用消息")
            || trimmed.starts_with("[用户附件]")
            || trimmed.starts_with("[当前消息]")
            || trimmed.starts_with("（提示：")
            || trimmed.starts_with("（投递说明：")
            || trimmed.starts_with("(Notice:")
            || trimmed.starts_with("(Delivery:")
        {
            continue;
        }
        // Skip pure Markdown divider lines (`---`, `===`, `***`).
        if trimmed.len() >= 3
            && trimmed
                .chars()
                .all(|c| matches!(c, '-' | '=' | '*' | '_' | ' '))
        {
            continue;
        }
        let cleaned = unwrap_outer_wrappers(strip_list_or_heading_prefix(trimmed));
        if cleaned.is_empty() {
            continue;
        }
        let redacted =
            redact_and_clip(cleaned, workspace_root, max_cols.saturating_mul(2).max(160));
        let clipped = clip_by_display_width(redacted.trim(), max_cols);
        if !clipped.trim().is_empty() {
            return Some(clipped);
        }
    }
    None
}

/// Compose a subtext provenance header line, optionally appending a concise task subject.
pub fn compose_header_note(base: &str, subject: Option<&str>) -> String {
    let base_sub = to_subtext(base.trim());
    let Some(subj) = subject.map(str::trim).filter(|s| !s.is_empty()) else {
        return base_sub;
    };
    if base_sub.contains(subj) {
        return base_sub;
    }
    format!("{base_sub} · {subj}")
}

/// Append cleaned provenance context (`header_note` without `-# `) to a collapse notice.
pub fn format_notice_with_context(notice: &str, header_note: Option<&str>) -> String {
    let Some(ctx) = header_note
        .map(|h| h.trim().strip_prefix("-# ").unwrap_or(h.trim()).trim())
        .filter(|s| !s.is_empty())
    else {
        return notice.to_owned();
    };
    let clipped_ctx = clip_by_display_width(ctx, MAX_CONTEXT_NOTICE_COLS);
    clip_utf16(format!("{notice} · {clipped_ctx}"), MAX_RENDER_UTF16)
}

/// Three-layer live trace state for a single turn.
pub struct LiveTraceCard {
    workspace_root: Option<PathBuf>,
    header_note: Option<String>,
    header_is_generic: bool,
    adopted: bool,
    prior_steps_count: usize,
    #[allow(dead_code)]
    started_epoch: i64,
    started_at: Instant,
    last_event_at: Instant,
    focus: Option<String>,
    plan_steps: Vec<PlanStep>,
    steer_events: Vec<String>,
    active_retry: Option<(u32, String)>,
    retry_count: u32,
    ephemeral_status: Option<String>,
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

fn strip_provenance_subject_excerpt(header: &str) -> &str {
    let h = header
        .trim()
        .strip_prefix("-# ")
        .unwrap_or(header.trim())
        .trim();
    const SEP: &str = " · ";
    if h.starts_with("From ") || h.starts_with("🌐 From ") {
        for marker in [
            " · dispatch · ",
            " · follow-up · ",
            " · handback · ",
            " · escalation · ",
            " · notice · ",
            " · reply · ",
        ] {
            if let Some(idx) = h.find(marker) {
                return &h[..idx + marker.len() - SEP.len()];
            }
        }
        if let Some((first, rest)) = h.split_once(SEP)
            && let Some((second, _)) = rest.split_once(SEP)
        {
            return &h[..first.len() + SEP.len() + second.len()];
        }
        return h;
    }
    if h.starts_with("来自 ") || h.starts_with("🌐 来自 ") {
        for suffix in [
            " 派单 · ",
            " 追问 · ",
            " 回执 · ",
            " 升级 · ",
            " 通知 · ",
            " 回传 · ",
        ] {
            if let Some(idx) = h.find(suffix) {
                return &h[..idx + suffix.len() - SEP.len()];
            }
        }
        return h.split_once(SEP).map_or(h, |(prefix, _)| prefix);
    }
    if h.starts_with("🔔 来自 ")
        || h.starts_with("🔧 来自 ")
        || h.starts_with("🔔 Wakeup from ")
        || h.starts_with("🔔 Local sentinel wakeup from ")
        || h.starts_with("🔧 Dispatched from ")
    {
        for suffix in [
            " 后台哨兵唤醒 · ",
            " 唤醒 · ",
            " 一键排查派发 · ",
            " troubleshooting panel · ",
        ] {
            if let Some(idx) = h.find(suffix) {
                return &h[..idx + suffix.len() - SEP.len()];
            }
        }
        return h.split_once(SEP).map_or(h, |(prefix, _)| prefix);
    }
    h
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
            header_is_generic: false,
            adopted: false,
            prior_steps_count: 0,
            started_epoch,
            started_at,
            last_event_at: started_at,
            focus: None,
            plan_steps: Vec::new(),
            steer_events: Vec::new(),
            active_retry: None,
            retry_count: 0,
            ephemeral_status: None,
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

    /// True once at least one real tool call, focus line, plan step, or ephemeral status arrived.
    pub fn has_meaningful_activity(&self) -> bool {
        !self.steps.is_empty()
            || self.focus.is_some()
            || !self.plan_steps.is_empty()
            || !self.steer_events.is_empty()
            || self.ephemeral_status.is_some()
    }

    /// Attach an optional first-line provenance header (e.g. home-channel
    /// display of a collaboration dispatch from a bridge channel).
    pub fn with_header_note(mut self, note: Option<String>) -> Self {
        self.header_note = note.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty());
        self.dirty = true;
        self
    }

    /// Mark `header_note` as a generic passive trigger placeholder (e.g.
    /// `-# ⚙️ Background task`) so silent completion receipts only surface if
    /// concrete task metadata (`focus` / `plan_steps`) is present.
    pub fn with_generic_header(mut self, generic: bool) -> Self {
        self.header_is_generic = generic;
        self
    }

    pub fn concrete_subject(&self) -> Option<String> {
        let from_header = (!self.header_is_generic)
            .then_some(self.header_note.as_deref())
            .flatten()
            .map(strip_provenance_subject_excerpt)
            .filter(|s| !s.is_empty());
        let raw = from_header
            .or_else(|| {
                self.focus
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| {
                self.plan_steps
                    .first()
                    .map(|s| s.title.trim())
                    .filter(|s| !s.is_empty())
            })?;
        let clipped = clip_by_display_width(raw, MAX_CONCRETE_SUBJECT_COLS);
        (!clipped.trim().is_empty()).then_some(clipped)
    }

    /// Render a concise 1-line gray subtext receipt for clean silent turns
    /// using honest 4-state semantics (no step/model noise, never `✅ Completed`).
    pub fn render_silent_outcome_summary(
        &self,
        now: Instant,
        outcome: &SilentFinishOutcome,
    ) -> Option<String> {
        let subj = self.concrete_subject();
        let dur = format_duration_compact(now.saturating_duration_since(self.started_at));
        let line = match outcome {
            SilentFinishOutcome::DispatchedWithReceipt
            | SilentFinishOutcome::DeferredTimer { .. } => return None,
            SilentFinishOutcome::RelayedTo { target } => {
                if let Some(t) = sanitize_outcome_target(target) {
                    match (self.locale, subj.as_deref()) {
                        (Locale::En, Some(s)) => format!("📤 Relayed to {t} · {s} · {dur}"),
                        (Locale::En, None) => format!("📤 Relayed to {t} · {dur}"),
                        (Locale::ZhCn, Some(s)) => {
                            format!("📤 已转交 {t} 跟进 · {s} · 耗时 {dur}")
                        }
                        (Locale::ZhCn, None) => format!("📤 已转交 {t} 跟进 · 耗时 {dur}"),
                    }
                } else {
                    let s = subj?;
                    match self.locale {
                        Locale::En => format!("☑️ Handled silently · {s} · {dur}"),
                        Locale::ZhCn => format!("☑️ 已静默处理 · {s} · 耗时 {dur}"),
                    }
                }
            }
            SilentFinishOutcome::RepliedSilentlyTo { target } => {
                if let Some(t) = sanitize_outcome_target(target) {
                    match (self.locale, subj.as_deref()) {
                        (Locale::En, Some(s)) => {
                            format!("📨 Replied silently to {t} · {s} · {dur}")
                        }
                        (Locale::En, None) => format!("📨 Replied silently to {t} · {dur}"),
                        (Locale::ZhCn, Some(s)) => {
                            format!("📨 已静默回传 {t} · {s} · 耗时 {dur}")
                        }
                        (Locale::ZhCn, None) => format!("📨 已静默回传 {t} · 耗时 {dur}"),
                    }
                } else {
                    let s = subj?;
                    match self.locale {
                        Locale::En => format!("☑️ Handled silently · {s} · {dur}"),
                        Locale::ZhCn => format!("☑️ 已静默处理 · {s} · 耗时 {dur}"),
                    }
                }
            }
            SilentFinishOutcome::HandledSilently => {
                let s = subj?;
                match self.locale {
                    Locale::En => format!("☑️ Handled silently · {s} · {dur}"),
                    Locale::ZhCn => format!("☑️ 已静默处理 · {s} · 耗时 {dur}"),
                }
            }
        };
        Some(clip_utf16(to_subtext(&line), MAX_RENDER_UTF16))
    }

    /// Render a concise 1-line gray subtext receipt for clean silent turns
    /// ONLY when a concrete readable subject exists (no step/model noise).
    pub fn render_silent_completed_summary(&self, now: Instant) -> Option<String> {
        self.render_silent_outcome_summary(now, &SilentFinishOutcome::HandledSilently)
    }

    pub fn with_adopted(mut self, adopted: bool) -> Self {
        self.adopted = adopted;
        self.dirty = true;
        self
    }

    pub fn with_prior_steps(mut self, count: usize) -> Self {
        self.prior_steps_count = count;
        self.dirty = true;
        self
    }

    pub fn header_note(&self) -> Option<&str> {
        self.header_note.as_deref()
    }

    fn summary_context(&self) -> Option<String> {
        let raw = self
            .header_note
            .as_deref()
            .map(|h| h.trim().strip_prefix("-# ").unwrap_or(h.trim()).trim())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                self.focus
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })?;
        let clipped = clip_by_display_width(raw, MAX_SUMMARY_CONTEXT_COLS);
        (!clipped.trim().is_empty()).then_some(clipped)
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

    pub fn has_steps(&self) -> bool {
        !self.steps.is_empty()
    }

    pub fn apply(&mut self, event: LiveEvent, now: Instant) {
        self.last_event_at = now;
        match event {
            LiveEvent::StepStart {
                step_index,
                kind,
                detail,
            } => {
                let is_response = kind == "agent_response";
                self.ephemeral_status = None;
                if self.active_retry.take().is_some() {
                    self.dirty = true;
                }
                if is_response && let Some(ref text) = detail {
                    self.append_preview(text);
                }
                let cleaned_detail = detail
                    .as_deref()
                    .filter(|_| !is_response)
                    .map(|d| {
                        let base =
                            redact_and_clip(d, self.workspace_root.as_deref(), MAX_DETAIL_CHARS);
                        if is_file_step_kind(&kind) {
                            format_file_step_detail(&base, self.workspace_root.as_deref())
                        } else if is_command_step_kind(&kind) {
                            format_command_step_detail(&base)
                        } else {
                            base
                        }
                    })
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
                if self.active_retry.take().is_some() {
                    self.dirty = true;
                }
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
                let raw = redact_and_clip(&cmd, self.workspace_root.as_deref(), MAX_DETAIL_CHARS);
                let cleaned = format_command_step_detail(&raw);
                if renewed {
                    self.renew_count = self.renew_count.saturating_add(1);
                }
                self.active_subprocess = Some((cleaned, renewed));
                self.dirty = true;
            }
            LiveEvent::StreamPreview { text } => {
                self.ephemeral_status = None;
                if self.active_retry.take().is_some() {
                    self.dirty = true;
                }
                self.append_preview(&text);
            }
            LiveEvent::ModelInfo { model } => {
                let cleaned = redact_and_clip(&model, None, 40);
                if !cleaned.is_empty() {
                    let merged = crate::desktop_pull::merge_trace_model(
                        self.model_name.as_deref(),
                        &cleaned,
                    );
                    if self.model_name.as_deref() != Some(merged.as_str()) {
                        self.model_name = Some(merged);
                        self.dirty = true;
                    }
                }
            }
            LiveEvent::FocusUpdate { focus } => {
                self.ephemeral_status = None;
                if self.active_retry.take().is_some() {
                    self.dirty = true;
                }
                let cleaned =
                    redact_and_clip(&focus, self.workspace_root.as_deref(), MAX_FOCUS_CHARS);
                if !cleaned.is_empty() && self.focus.as_deref() != Some(&cleaned) {
                    self.focus = Some(cleaned);
                    self.dirty = true;
                }
            }
            LiveEvent::StepsUpdate { steps } => {
                self.ephemeral_status = None;
                if self.active_retry.take().is_some() {
                    self.dirty = true;
                }
                let cleaned: Vec<PlanStep> = steps
                    .into_iter()
                    .filter_map(|s| {
                        let redacted = redact_and_clip(
                            &s.title,
                            self.workspace_root.as_deref(),
                            MAX_DETAIL_CHARS,
                        );
                        let title = clip_by_display_width(&redacted, MAX_PLAN_TITLE_COLS);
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
            LiveEvent::UpstreamRetry { attempt, reason } => {
                self.ephemeral_status = None;
                let (parsed_attempt, cleaned_reason) = parse_upstream_retry_error(&reason);
                self.retry_count = self.retry_count.saturating_add(1);
                let num = attempt
                    .filter(|&n| n > 0)
                    .or(parsed_attempt.filter(|&n| n > 0))
                    .unwrap_or(self.retry_count);
                self.active_retry = Some((num, cleaned_reason));
                self.dirty = true;
            }
            LiveEvent::UpstreamRecovered => {
                if self.active_retry.take().is_some() {
                    self.dirty = true;
                }
            }
            LiveEvent::EphemeralStatus { text } => {
                let next = text
                    .as_deref()
                    .map(|t| redact_and_clip(t, self.workspace_root.as_deref(), MAX_FOCUS_CHARS))
                    .filter(|s| !s.is_empty());
                if self.ephemeral_status != next {
                    self.ephemeral_status = next;
                    self.dirty = true;
                }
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
                let label = clip_by_display_width(&raw, MAX_STEP_LINE_COLS);
                if step.ok.is_none() {
                    desc_lines.push(format!("{sym} **{label}** ({dur})"));
                } else {
                    desc_lines.push(format!("{sym} {label} ({dur})"));
                }
            }
        } else if self.steer_events.is_empty()
            && self.active_retry.is_none()
            && self.ephemeral_status.is_none()
        {
            desc_lines.push(
                crate::i18n::trace_initial_phase(
                    self.locale,
                    self.header_note.is_some(),
                    self.adopted,
                )
                .to_owned(),
            );
        }

        if let Some(ref eph) = self.ephemeral_status {
            desc_lines.push(clip_by_display_width(eph, MAX_EPHEMERAL_STATUS_COLS));
        }

        if let Some((attempt, ref reason)) = self.active_retry {
            desc_lines.push(crate::i18n::upstream_retry_banner(
                self.locale,
                attempt,
                reason,
            ));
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

        let count = self.prior_steps_count.saturating_add(self.steps.len());
        let current_hb = if let Some((cmd, renewed)) = &self.active_subprocess {
            let short = clip_by_display_width(cmd, MAX_FOOTER_ITEM_COLS);
            if *renewed {
                Some(format!("{short} · {}", self.locale.pick("renewed", "续期")))
            } else {
                Some(short)
            }
        } else if !self.plan_steps.is_empty() {
            // Only repeat the latest raw step in the footer when the checklist above hides it.
            self.steps.last().map(|step| {
                let dur_end = step.finished_at.unwrap_or(now);
                let dur =
                    format_duration_compact(dur_end.saturating_duration_since(step.started_at));
                let raw = format_step_display(&step.kind, &step.detail, self.locale);
                let short = clip_by_display_width(&raw, MAX_FOOTER_ITEM_COLS);
                format!("{short} ({dur})")
            })
        } else {
            None
        };
        let footer_text = match (self.locale, current_hb, count > 0) {
            (Locale::En, Some(hb), true) => {
                format!("Current: {hb} · {count} steps · {elapsed}")
            }
            (Locale::En, Some(hb), false) => format!("Current: {hb} · {elapsed}"),
            (Locale::En, None, true) => format!("{count} steps · {elapsed}"),
            (Locale::En, None, false) => format!("Elapsed {elapsed}"),
            (Locale::ZhCn, Some(hb), true) => {
                format!("当前：{hb} · 累计 {count} 步 · 耗时 {elapsed}")
            }
            (Locale::ZhCn, Some(hb), false) => format!("当前：{hb} · 耗时 {elapsed}"),
            (Locale::ZhCn, None, true) => format!("累计 {count} 步 · 耗时 {elapsed}"),
            (Locale::ZhCn, None, false) => format!("耗时 {elapsed}"),
        };

        let color = if self.active_retry.is_some() {
            TRACE_RETRY_EMBED_COLOR
        } else {
            TRACE_EMBED_COLOR
        };
        let embed = json!({
            "title": title,
            "color": color,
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
        let color = if self.active_retry.is_some() {
            TRACE_RETRY_EMBED_COLOR
        } else {
            TRACE_EMBED_COLOR
        };
        crate::components_v2::card_container(color, header_note, title, body, footer, action_rows)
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
            lines.push(match self.locale {
                Locale::En => format!("Progress ({done}/{total_plan})"),
                Locale::ZhCn => format!("进度（{done}/{total_plan}）"),
            });
            for ps in self.plan_steps.iter().take(MAX_PLAN_STEPS_RENDER) {
                lines.push(format!("{} {}", plan_step_symbol(&ps.status), ps.title));
            }
            if total_plan > MAX_PLAN_STEPS_RENDER {
                lines.push(match self.locale {
                    Locale::En => {
                        format!("-# …and {} more steps", total_plan - MAX_PLAN_STEPS_RENDER)
                    }
                    Locale::ZhCn => {
                        format!("-# …另有 {} 项步骤", total_plan - MAX_PLAN_STEPS_RENDER)
                    }
                });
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
                lines.push(match self.locale {
                    Locale::En => format!("… {start} earlier steps completed"),
                    Locale::ZhCn => format!("… 已完成前 {start} 步"),
                });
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
                lines.push(match self.locale {
                    Locale::En => format!("{icon} `{offset}` {label} ({dur})"),
                    Locale::ZhCn => format!("{icon} `{offset}` {label}（{dur}）"),
                });
            }
        }

        if let Some(ref eph) = self.ephemeral_status {
            lines.push(clip_by_display_width(eph, MAX_EPHEMERAL_STATUS_COLS));
        }

        if let Some((attempt, ref reason)) = self.active_retry {
            lines.push(crate::i18n::upstream_retry_banner(
                self.locale,
                attempt,
                reason,
            ));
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
    pub fn render_final_summary(&self, ended_epoch: i64, now: Instant, succeeded: bool) -> String {
        if !succeeded {
            return self.render_failure_summary(ended_epoch, now, None);
        }
        let status = match self.locale {
            Locale::En => "✅ Completed",
            Locale::ZhCn => "✅ 已完成",
        };
        let dur = format_duration_compact(now.saturating_duration_since(self.started_at));
        let count = self.prior_steps_count.saturating_add(self.steps.len());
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
        if self.retry_count > 0 {
            line.push_str(&format!(
                " · {}",
                crate::i18n::final_summary_retries(self.locale, self.retry_count)
            ));
        }
        clip_utf16(to_subtext(&line), MAX_RENDER_UTF16)
    }

    /// Render a single-line failure summary including concrete error/timeout
    /// reason, silent duration (for `idle_timeout`), and last observed step.
    pub fn render_failure_summary(
        &self,
        _ended_epoch: i64,
        now: Instant,
        reason: Option<&str>,
    ) -> String {
        let silent = now.saturating_duration_since(self.last_event_at);
        let status = failure_status_label(self.locale, reason, silent);
        let dur = format_duration_compact(now.saturating_duration_since(self.started_at));
        let count = self.prior_steps_count.saturating_add(self.steps.len());
        let ctx_part = self
            .summary_context()
            .map(|c| format!(" · {c}"))
            .unwrap_or_default();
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
        let last_step_part = self
            .steps
            .last()
            .map(|step| {
                let raw = format_step_display(&step.kind, &step.detail, self.locale);
                let short = clip_by_display_width(&raw, MAX_FAILURE_LAST_STEP_COLS);
                match self.locale {
                    Locale::En => format!(" · last: {short}"),
                    Locale::ZhCn => format!(" · 最后：{short}"),
                }
            })
            .unwrap_or_default();
        let mut line = match self.locale {
            Locale::En => format!("{status}{ctx_part}{progress_part}{last_step_part} · {dur}"),
            Locale::ZhCn => {
                format!("{status}{ctx_part}{progress_part}{last_step_part} · 耗时 {dur}")
            }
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
        if self.retry_count > 0 {
            line.push_str(&format!(
                " · {}",
                crate::i18n::final_summary_retries(self.locale, self.retry_count)
            ));
        }
        clip_utf16(to_subtext(&line), MAX_RENDER_UTF16)
    }

    /// Render an honest collapsed subtext line when a background wait exceeds
    /// the stale timeout — never claims completion.
    pub fn render_stale_summary(&self, now: Instant) -> String {
        self.render_stale_summary_with_mode(now, true, None)
    }

    pub fn render_stale_summary_with_mode(
        &self,
        now: Instant,
        is_waiting: bool,
        wait_target: Option<&str>,
    ) -> String {
        let mut line = if is_waiting {
            crate::i18n::stale_wait_quiet_notice(self.locale).to_owned()
        } else {
            crate::i18n::stale_active_stalled_notice(self.locale).to_owned()
        };
        if let Some(ctx) = self.summary_context() {
            line.push_str(&format!(" · {ctx}"));
        }
        let target = wait_target
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| clip_by_display_width(s, MAX_FAILURE_LAST_STEP_COLS))
            .or_else(|| {
                self.steps.last().map(|step| {
                    let raw = format_step_display(&step.kind, &step.detail, self.locale);
                    clip_by_display_width(&raw, MAX_FAILURE_LAST_STEP_COLS)
                })
            });
        if let Some(t) = target {
            line.push_str(&format!(" · {t}"));
        }
        let dur = format_duration_compact(now.saturating_duration_since(self.started_at));
        match self.locale {
            Locale::En => line.push_str(&format!(" · {dur}")),
            Locale::ZhCn => line.push_str(&format!(" · 耗时 {dur}")),
        }
        clip_utf16(line, MAX_RENDER_UTF16)
    }

    fn build_diagnostic_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let Some(ref f) = self.focus
            && !f.trim().is_empty()
        {
            lines.push(match self.locale {
                Locale::En => format!("**Focus**: {}", clip_by_display_width(f.trim(), 120)),
                Locale::ZhCn => format!("**当前聚焦**：{}", clip_by_display_width(f.trim(), 120)),
            });
        }
        if !self.plan_steps.is_empty() {
            let done = plan_done_count(&self.plan_steps);
            lines.push(match self.locale {
                Locale::En => format!("**Plan**: {done}/{} completed", self.plan_steps.len()),
                Locale::ZhCn => format!("**计划进度**：{done}/{} 已完成", self.plan_steps.len()),
            });
        }
        let start = self.steps.len().saturating_sub(8);
        for step in &self.steps[start..] {
            let icon = match step.ok {
                Some(true) => "✓",
                Some(false) => "✕",
                None => "▸",
            };
            let raw = format_step_display(&step.kind, &step.detail, self.locale);
            let detail = clip_by_display_width(&raw, 80);
            let dur = format_duration_compact(
                step.finished_at
                    .unwrap_or(self.last_event_at)
                    .saturating_duration_since(step.started_at),
            );
            lines.push(format!("{icon} {detail} ({dur})"));
        }
        lines
    }

    /// Build a compact Components V2 alert card with a default-collapsed
    /// diagnostic trajectory when steps/focus/plan exist; otherwise returns
    /// a bare 1-line subtext notice.
    pub fn render_failure_v2_card(
        &self,
        ended_epoch: i64,
        now: Instant,
        reason: Option<&str>,
    ) -> Value {
        if self.steps.is_empty() && self.plan_steps.is_empty() && self.focus.is_none() {
            return crate::components_v2::collapsed_subtext(&self.render_failure_summary(
                ended_epoch,
                now,
                reason,
            ));
        }
        let silent = now.saturating_duration_since(self.last_event_at);
        let status = failure_status_label(self.locale, reason, silent);
        let dur = format_duration_compact(now.saturating_duration_since(self.started_at));
        let count = self.prior_steps_count.saturating_add(self.steps.len());
        let mut meta = Vec::new();
        if let Some(ctx) = self.summary_context() {
            meta.push(ctx);
        }
        if let Some(ref model) = self.model_name {
            meta.push(model.clone());
        }
        if self.renew_count > 0 {
            meta.push(match self.locale {
                Locale::En => format!("renewed {}×", self.renew_count),
                Locale::ZhCn => format!("续期 {} 次", self.renew_count),
            });
        }
        if self.retry_count > 0 {
            meta.push(crate::i18n::final_summary_retries(
                self.locale,
                self.retry_count,
            ));
        }
        let mut body = if meta.is_empty() {
            match self.locale {
                Locale::En => format!("Elapsed {dur}"),
                Locale::ZhCn => format!("总耗时 {dur}"),
            }
        } else {
            format!("{} · {dur}", meta.join(" · "))
        };
        if let Some(step) = self.steps.last() {
            let raw = format_step_display(&step.kind, &step.detail, self.locale);
            let short = clip_by_display_width(&raw, MAX_FAILURE_LAST_STEP_COLS);
            let is_stall = matches!(
                reason.map(str::trim),
                Some(
                    "idle_timeout"
                        | "idle_timeout_schedule"
                        | "kernel_io_hang"
                        | "stalled_spin_limit"
                )
            );
            let step_line = match (self.locale, is_stall) {
                (Locale::En, true) => format!("Stalled at: {short}"),
                (Locale::ZhCn, true) => format!("最后挂起：{short}"),
                (Locale::En, false) => format!("Last step: {short}"),
                (Locale::ZhCn, false) => format!("最后步骤：{short}"),
            };
            body.push('\n');
            body.push_str(&step_line);
        }
        let diag_label = match self.locale {
            Locale::En => format!("🔍 Execution trace & diagnostics ({count} steps · {dur})"),
            Locale::ZhCn => format!("🔍 执行轨迹与诊断（最近 {count} 步 · 耗时 {dur}）"),
        };
        let diag_body = self.build_diagnostic_lines().join("\n");
        let extra =
            crate::components_v2::collapsible(vec![crate::components_v2::CollapsibleItem {
                label: diag_label,
                description: Some(
                    self.locale
                        .pick("Tap to expand · 0-Token", "点击展开查看明细 · 0-Token")
                        .to_owned(),
                ),
                expanded: false,
                components: vec![crate::components_v2::text_display(diag_body)],
            }])
            .into_iter()
            .collect();
        crate::components_v2::card_container_v2(
            0xE74C3C,
            None,
            &status,
            &body,
            None,
            extra,
            None,
            &[],
        )
    }

    /// Build a compact Components V2 stale-wait card with a
    /// default-collapsed diagnostic trajectory when metadata exists.
    pub fn render_stale_v2_card(&self, now: Instant) -> Value {
        self.render_stale_v2_card_with_mode(now, true, None)
    }

    pub fn render_stale_v2_card_with_mode(
        &self,
        now: Instant,
        is_waiting: bool,
        wait_target: Option<&str>,
    ) -> Value {
        let clean_target = wait_target
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| clip_by_display_width(s, MAX_FAILURE_LAST_STEP_COLS));
        if self.steps.is_empty()
            && self.plan_steps.is_empty()
            && self.focus.is_none()
            && clean_target.is_none()
        {
            return crate::components_v2::collapsed_subtext(&self.render_stale_summary_with_mode(
                now,
                is_waiting,
                wait_target,
            ));
        }
        let base_notice = if is_waiting {
            crate::i18n::stale_wait_quiet_notice(self.locale)
        } else {
            crate::i18n::stale_active_stalled_notice(self.locale)
        };
        let title = base_notice.strip_prefix("-# ").unwrap_or(base_notice);
        let accent = if is_waiting {
            TRACE_WAITING_COLLAPSE_COLOR
        } else {
            TRACE_RETRY_EMBED_COLOR
        };
        let dur = format_duration_compact(now.saturating_duration_since(self.started_at));
        let count = self.prior_steps_count.saturating_add(self.steps.len());
        let mut parts = Vec::new();
        if let Some(ctx) = self.summary_context() {
            parts.push(ctx);
        }
        if let Some(t) = clean_target.or_else(|| {
            self.steps.last().map(|step| {
                let raw = format_step_display(&step.kind, &step.detail, self.locale);
                clip_by_display_width(&raw, MAX_FAILURE_LAST_STEP_COLS)
            })
        }) {
            parts.push(t);
        }
        parts.push(dur.clone());
        let body = parts.join(" · ");
        let diag_lines = self.build_diagnostic_lines();
        let extra = if diag_lines.is_empty() {
            Vec::new()
        } else {
            let diag_label = match self.locale {
                Locale::En => format!("🔍 Execution trace & diagnostics ({count} steps · {dur})"),
                Locale::ZhCn => format!("🔍 执行轨迹与诊断（最近 {count} 步 · 耗时 {dur}）"),
            };
            crate::components_v2::collapsible(vec![crate::components_v2::CollapsibleItem {
                label: diag_label,
                description: Some(
                    self.locale
                        .pick("Tap to expand · 0-Token", "点击展开查看明细 · 0-Token")
                        .to_owned(),
                ),
                expanded: false,
                components: vec![crate::components_v2::text_display(diag_lines.join("\n"))],
            }])
            .into_iter()
            .collect()
        };
        crate::components_v2::card_container_v2(accent, None, title, &body, None, extra, None, &[])
    }
}

fn failure_status_label(locale: Locale, reason: Option<&str>, silent: Duration) -> String {
    match reason.map(str::trim).filter(|s| !s.is_empty()) {
        Some("idle_timeout") => {
            if silent.as_secs() >= 1 {
                let d = format_duration_compact(silent);
                match locale {
                    Locale::En => format!("⚠️ Stalled & stopped ({d} no output/activity)"),
                    Locale::ZhCn => format!("⚠️ 执行静默超时（{d} 无输出/无活性）"),
                }
            } else {
                locale
                    .pick(
                        "⚠️ Stalled & stopped (no output/activity)",
                        "⚠️ 执行静默超时（无输出/无活性）",
                    )
                    .to_owned()
            }
        }
        Some("idle_timeout_schedule") => locale
            .pick(
                "Stopped: idle timeout while waiting on native schedule (use batonbird wake)",
                "已停止：无头会话挂了原生 schedule 定时器导致超时（请改用 batonbird wake）",
            )
            .to_owned(),
        Some("first_timeout") => locale
            .pick("⚠️ First-step timeout", "⚠️ 首步超时")
            .to_owned(),
        Some("api_retry_loop") => locale
            .pick("⚠️ Upstream API retry limit", "⚠️ 上游接口持续失败")
            .to_owned(),
        Some("kernel_io_hang") => locale
            .pick("⚠️ Subprocess I/O hang", "⚠️ 子进程 I/O 挂起")
            .to_owned(),
        Some("active_wall_limit") => locale
            .pick("⚠️ Max runtime reached", "⚠️ 达总时长上限")
            .to_owned(),
        Some("stalled_spin_limit") => locale
            .pick(
                "⚠️ Stopped (no progress / spin limit)",
                "⚠️ 已中止（长时间无实质进展）",
            )
            .to_owned(),
        Some("rpc_error") => locale
            .pick("⚠️ Engine RPC error", "⚠️ 引擎接口调用失败（rpc_error）")
            .to_owned(),
        Some("model_mismatch") => locale
            .pick("⚠️ Model mismatch", "⚠️ 模型不一致已熔断（model_mismatch）")
            .to_owned(),
        Some("compact_timeout") => locale
            .pick("⚠️ Compaction timeout", "⚠️ 压缩超时")
            .to_owned(),
        Some("cancelled") => locale.pick("⚠️ Cancelled", "⚠️ 已中止").to_owned(),
        Some(other) => match locale {
            Locale::En => format!("⚠️ Failed ({other})"),
            Locale::ZhCn => format!("⚠️ 执行异常（{other}）"),
        },
        None => locale.pick("⚠️ Failed", "⚠️ 执行异常").to_owned(),
    }
}

pub fn now_epoch_secs() -> i64 {
    current_epoch_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn abbreviates_windows_home_paths() {
        assert_eq!(
            abbreviate_home_paths(r"Read C:\Users\alice\docs\notes.md and D:/Users/bob/app.rs"),
            r"Read ~/docs\notes.md and ~/app.rs"
        );
    }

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
                .contains("↪️ 已融入新指令 · also check docs")
        );
        let steer_en = steer_card.with_locale(Locale::En);
        let (_, s_en) = steer_en.render_running_embed(t0 + Duration::from_secs(7));
        assert!(
            s_en["description"]
                .as_str()
                .unwrap()
                .contains("↪️ Steered with follow-up · also check docs")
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
        assert_eq!(desc.matches("↪️ 已融入新指令 · 补查 6 张附图").count(), 1);
        assert!(desc.contains("cmd-6"));
        assert!(!desc.contains("cmd-1"));
        let v2 = card.render_running_v2(t0 + Duration::from_secs(10), &[]);
        let v2_str = serde_json::to_string(&v2).unwrap();
        assert!(v2_str.contains("↪️ 已融入新指令 · 补查 6 张附图"));
        let plain = card.render_running(t0 + Duration::from_secs(10));
        assert!(plain.contains("↪️ 已融入新指令 · 补查 6 张附图"));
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
        assert_eq!(embed["description"], "▸ 正在解析任务并规划步骤…");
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
        assert!(desc.contains("⚙️ cargo test"));
        assert!(desc.contains("⚙️ ls -la"));
        assert!(desc.contains("🔧 quantum_future_tool --probe"));
        assert_eq!(
            format_step_display("edit_file", "edit_file src/lib.rs", Locale::ZhCn),
            "✏️ src/lib.rs"
        );
        assert_eq!(
            format_step_display(
                "run_command",
                "Read-only SSH audit of worker-mac-mini",
                Locale::ZhCn
            ),
            "⚙️ Read-only SSH audit of worker-mac-mini"
        );
        assert!(
            !format_step_display(
                "run_command",
                "Read-only SSH audit of worker-mac-mini",
                Locale::ZhCn
            )
            .contains("执行命令 · ")
        );
        assert_eq!(
            format_step_display("run_command", "", Locale::ZhCn),
            "⚙️ 执行命令"
        );
        assert_eq!(
            format_step_display("read_file", "", Locale::ZhCn),
            "📖 阅读文件"
        );
        assert_eq!(
            format_step_display("run_command", "run_command", Locale::En),
            "⚙️ Running command"
        );
        assert_eq!(
            format_step_display("thinking", "", Locale::ZhCn),
            "🧠 思考规划"
        );
        assert_eq!(
            format_step_display("WebSearch", "rust discord", Locale::En),
            "🌐 rust discord"
        );
        assert_eq!(
            format_step_display("invoke_subagent", "", Locale::En),
            "🤝 Collaborating"
        );
        assert_eq!(
            format_step_display("mystery_op", "mystery_op", Locale::ZhCn),
            "🔧 mystery_op"
        );

        let mut ssh_card =
            LiveTraceCard::with_start(None, 1_798_176_155, t0).with_locale(Locale::ZhCn);
        ssh_card.apply(
            LiveEvent::StepStart {
                step_index: Some(1),
                kind: "run_command".to_owned(),
                detail: Some("Read-only SSH audit of worker-mac-mini".to_owned()),
            },
            t0 + Duration::from_secs(1),
        );
        let (_, ssh_embed) = ssh_card.render_running_embed(t0 + Duration::from_secs(3));
        let ssh_desc = ssh_embed["description"].as_str().unwrap();
        assert!(
            ssh_desc.contains("⚙️ Read-only SSH audit of worker-mac-mini"),
            "got: {ssh_desc}"
        );
        assert!(!ssh_desc.contains("执行命令 · "), "got: {ssh_desc}");
        assert!(!ssh_desc.contains('…'), "got: {ssh_desc}");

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
                .contains("📖 src/lib.rs")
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
        assert!(footer.contains("当前：📖 file-5.rs"));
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

    #[test]
    fn file_paths_format_tail_first_with_cjk_and_middle_ellipsis() {
        assert_eq!(
            format_file_step_detail(
                "File ../../../../../Repositories/proj/src/daemon/slash_exec.rs",
                None
            ),
            "daemon/slash_exec.rs"
        );
        assert_eq!(
            format_file_step_detail("Read /Users/alice/Repositories/proj/docs/guide.md", None),
            "docs/guide.md"
        );
        assert_eq!(
            format_file_step_detail("Edit src/lib.rs", None),
            "src/lib.rs"
        );
        assert_eq!(
            format_file_step_detail("/Users/alice/文档/工作记录/季度汇报方案.md", None),
            "工作记录/季度汇报方案.md"
        );
        let long_ascii = middle_ellipsis_filename("very_long_configuration_handler.rs", 24);
        assert!(display_width(&long_ascii) <= 24, "got: {long_ascii}");
        assert!(long_ascii.starts_with("very_long"), "got: {long_ascii}");
        assert!(long_ascii.contains('…'), "got: {long_ascii}");
        assert!(long_ascii.ends_with(".rs"), "got: {long_ascii}");

        let long_cjk = middle_ellipsis_filename("超级无敌非常非常长的重要产品需求说明文档.md", 24);
        assert!(display_width(&long_cjk) <= 24, "got: {long_cjk}");
        assert!(long_cjk.contains('…'), "got: {long_cjk}");
        assert!(long_cjk.ends_with(".md"), "got: {long_cjk}");

        let mut card = LiveTraceCard::new(None).with_locale(Locale::ZhCn);
        card.apply(
            LiveEvent::StepStart {
                step_index: Some(1),
                kind: "read_file".to_owned(),
                detail: Some(
                    "File ../../../../../Repositories/proj/src/daemon/slash_exec.rs".to_owned(),
                ),
            },
            Instant::now(),
        );
        let (_, embed) = card.render_running_embed(Instant::now());
        let desc = embed["description"].as_str().unwrap();
        assert!(desc.contains("daemon/slash_exec.rs"), "got: {desc}");
        assert!(!desc.contains("../"), "got: {desc}");
    }

    #[test]
    fn command_steps_strip_boilerplate_and_abbreviate_home() {
        assert_eq!(
            format_command_step_detail(
                "cd /Users/alice/Repositories/proj && TMPDIR=/tmp cargo test --offline"
            ),
            "cargo test --offline"
        );
        assert_eq!(
            format_command_step_detail(
                "/bin/zsh -lc 'cd \"/Users/alice/My App\"; env FOO=1 git commit -m \"ok\"'"
            ),
            "git commit -m \"ok\""
        );
        assert_eq!(
            format_command_step_detail("cat /Users/alice/docs/a.md"),
            "cat ~/docs/a.md"
        );
        assert_eq!(
            format_command_step_detail(
                "env -i -u BAD TMPDIR=/tmp /bin/sh -c 'ls -la /home/bob/ws'"
            ),
            "ls -la ~/ws"
        );
    }

    #[test]
    fn running_embed_dedups_footer_when_steps_visible_and_clips_cjk_width() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::with_start(None, 1_798_176_155, t0).with_locale(Locale::ZhCn);
        card.apply(
            LiveEvent::StepStart {
                step_index: Some(1),
                kind: "execute".to_owned(),
                detail: Some(
                    "cd /Users/alice/Repositories/proj && TMPDIR=/tmp 这是一段非常非常长并且超过五十二个显示列的中文宽字符命令输出测试参数".to_owned(),
                ),
            },
            t0 + Duration::from_secs(1),
        );
        let (_, embed) = card.render_running_embed(t0 + Duration::from_secs(5));
        assert_eq!(embed["footer"]["text"], "累计 1 步 · 耗时 5s");
        let desc = embed["description"].as_str().unwrap();
        assert!(!desc.contains("cd "), "got: {desc}");
        // Strip leading `▸ **` and trailing `** (4s)` to measure the rendered step label width.
        let inner = desc
            .strip_prefix("▸ **")
            .and_then(|s| s.rsplit_once("** ("))
            .map(|(l, _)| l)
            .unwrap();
        assert!(inner.ends_with('…'), "expected clipping: {inner}");
        assert!(
            display_width(inner) <= MAX_STEP_LINE_COLS,
            "width {} > {MAX_STEP_LINE_COLS}: {inner}",
            display_width(inner)
        );

        let en_embed = card
            .with_locale(Locale::En)
            .render_running_embed(t0 + Duration::from_secs(5))
            .1;
        assert_eq!(en_embed["footer"]["text"], "1 steps · 5s");

        // Subprocess heartbeat still appears in the footer when active.
        let mut sub_card =
            LiveTraceCard::with_start(None, 1_798_176_155, t0).with_locale(Locale::ZhCn);
        sub_card.apply(
            LiveEvent::StepStart {
                step_index: Some(1),
                kind: "execute".to_owned(),
                detail: Some("cargo test".to_owned()),
            },
            t0 + Duration::from_secs(1),
        );
        sub_card.apply(
            LiveEvent::SubprocessAlive {
                cmd: "cd /Users/alice/ws && cargo test --offline".to_owned(),
                renewed: true,
            },
            t0 + Duration::from_secs(3),
        );
        let (_, sub_embed) = sub_card.render_running_embed(t0 + Duration::from_secs(5));
        let sub_footer = sub_embed["footer"]["text"].as_str().unwrap();
        assert!(
            sub_footer.contains("当前：cargo test --offline · 续期"),
            "got: {sub_footer}"
        );
    }

    #[test]
    fn parse_upstream_retry_error_normalizes_and_redacts() {
        assert_eq!(
            parse_upstream_retry_error(
                "API error (attempt 2): request failed: stream idle timeout (5m0s): context deadline exceeded"
            ),
            (Some(2), "stream idle timeout (5m0s)".to_owned())
        );
        let (codex_attempt, codex_reason) = parse_upstream_retry_error(
            "stream disconnected before completion: websocket closed by server before response.completed",
        );
        assert_eq!(codex_attempt, None);
        assert!(codex_reason.starts_with("websocket closed"));
        assert!(display_width(&codex_reason) <= MAX_RETRY_REASON_COLS);
        assert_eq!(
            parse_upstream_retry_error("Reconnecting... 3/5 (42s)").0,
            Some(3)
        );
        let (sec_attempt, sec_reason) =
            parse_upstream_retry_error("API error (attempt 1): Bearer supersecret99 failed");
        assert_eq!(sec_attempt, Some(1));
        assert!(!sec_reason.contains("supersecret99"));
        assert!(sec_reason.contains("[REDACTED]"));
    }

    #[test]
    fn live_trace_shows_amber_retry_banner_recovers_and_summarizes_retries() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::with_start(None, 1_798_176_155, t0).with_locale(Locale::ZhCn);
        let clean_done =
            card.render_final_summary(1_798_176_160, t0 + Duration::from_secs(5), true);
        assert!(!clean_done.contains("重试"));

        card.apply(
            LiveEvent::UpstreamRetry {
                attempt: Some(2),
                reason: "API error (attempt 2): request failed: stream idle timeout (5m0s): context deadline exceeded".to_owned(),
            },
            t0 + Duration::from_secs(30),
        );
        let (_, zh_embed) = card.render_running_embed(t0 + Duration::from_secs(31));
        assert_eq!(zh_embed["color"], TRACE_RETRY_EMBED_COLOR);
        let zh_desc = zh_embed["description"].as_str().unwrap();
        assert!(zh_desc.contains("云端 API 重试中（第 2 次）"));
        assert!(zh_desc.contains("stream idle timeout (5m0s)"));
        assert!(!zh_desc.contains("准备中"));
        let zh_v2 = card.render_running_v2(t0 + Duration::from_secs(31), &[]);
        assert_eq!(zh_v2[0]["accent_color"], TRACE_RETRY_EMBED_COLOR);

        let en_card = card.with_locale(Locale::En);
        let (_, en_embed) = en_card.render_running_embed(t0 + Duration::from_secs(31));
        assert_eq!(en_embed["color"], TRACE_RETRY_EMBED_COLOR);
        assert!(
            en_embed["description"]
                .as_str()
                .unwrap()
                .contains("Retrying upstream API (attempt 2)")
        );

        let mut card = en_card.with_locale(Locale::ZhCn);
        card.apply(LiveEvent::UpstreamRecovered, t0 + Duration::from_secs(40));
        let (_, rec_embed) = card.render_running_embed(t0 + Duration::from_secs(41));
        assert_eq!(rec_embed["color"], TRACE_EMBED_COLOR);
        assert!(
            !rec_embed["description"]
                .as_str()
                .unwrap()
                .contains("重试中")
        );

        // StepStart also clears active retry banner and preserves cumulative retry count.
        card.apply(
            LiveEvent::UpstreamRetry {
                attempt: None,
                reason: "Reconnecting... 3/5".to_owned(),
            },
            t0 + Duration::from_secs(50),
        );
        card.apply(
            LiveEvent::StepStart {
                step_index: Some(1),
                kind: "read_file".to_owned(),
                detail: Some("src/main.rs".to_owned()),
            },
            t0 + Duration::from_secs(55),
        );
        let (_, step_embed) = card.render_running_embed(t0 + Duration::from_secs(56));
        assert_eq!(step_embed["color"], TRACE_EMBED_COLOR);
        let zh_final = card.render_final_summary(1_798_176_220, t0 + Duration::from_secs(60), true);
        assert!(zh_final.contains("重试 2 次"), "got: {zh_final}");
        let en_final = card.with_locale(Locale::En).render_final_summary(
            1_798_176_220,
            t0 + Duration::from_secs(60),
            true,
        );
        assert!(en_final.contains("2 retries"), "got: {en_final}");
    }

    #[test]
    fn render_running_en_mode_emits_no_cjk_plan_or_step_headers() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::new(None).with_locale(Locale::En);
        let plan_steps = (1..=9)
            .map(|i| PlanStep {
                title: format!("step {i}"),
                status: if i <= 2 {
                    "done".to_owned()
                } else {
                    "pending".to_owned()
                },
            })
            .collect();
        card.apply(LiveEvent::StepsUpdate { steps: plan_steps }, t0);
        for i in 1..=6u64 {
            card.apply(
                LiveEvent::StepStart {
                    step_index: Some(i),
                    kind: "read_file".to_owned(),
                    detail: Some(format!("src/f{i}.rs")),
                },
                t0 + Duration::from_secs(i),
            );
            card.apply(
                LiveEvent::StepDone {
                    step_index: Some(i),
                    ok: true,
                },
                t0 + Duration::from_secs(i + 1),
            );
        }
        let en = card.render_running(t0 + Duration::from_secs(10));
        assert!(en.contains("Progress (2/9)"), "got: {en}");
        assert!(
            !en.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)),
            "unexpected CJK in en render_running: {en}"
        );
    }

    #[test]
    fn extract_task_subject_skips_envelopes_strips_markup_redacts_and_clips() {
        let raw = "\
[PEER_BUS | from=alpha | intent=dispatch]
（提示：内部总线消息）
（投递说明：自动回发）

---
```
code header ignored
```
<!-- comment ignored -->
### <@123456> 【双机同步 v0.8.1 与进度卡优化】 token=supersecret123
second line";
        let subj = extract_task_subject(raw, None, 36).unwrap();
        assert!(!subj.contains("PEER_BUS"));
        assert!(!subj.contains("supersecret123"));
        assert!(!subj.contains("<@123456>"));
        assert!(!subj.starts_with("###"));
        assert!(subj.contains("双机同步"));
        assert!(display_width(&subj) <= 36);

        let en = extract_task_subject(
            "[LOCAL_NOTIFY | from=watch]\n(Notice: handle directly)\n\n- **Deploy release check**",
            None,
            36,
        )
        .unwrap();
        assert_eq!(en, "Deploy release check");

        assert!(extract_task_subject("[PEER_BUS]\n(Delivery: auto)\n\n   ", None, 36).is_none());
        assert_eq!(
            compose_header_note("-# From Alpha · dispatch", Some("Sync v0.8.1")),
            "-# From Alpha · dispatch · Sync v0.8.1"
        );
        assert_eq!(
            compose_header_note("-# From Alpha · Sync v0.8.1", Some("Sync v0.8.1")),
            "-# From Alpha · Sync v0.8.1"
        );
        assert_eq!(
            format_notice_with_context("-# ⚠️ Interrupted", Some("-# From Alpha · Sync v0.8.1")),
            "-# ⚠️ Interrupted · From Alpha · Sync v0.8.1"
        );
        assert_eq!(
            format_notice_with_context("-# ⚠️ Interrupted", None),
            "-# ⚠️ Interrupted"
        );
    }

    #[test]
    fn initial_phase_prior_steps_and_failure_stale_summaries_preserve_context() {
        let t0 = Instant::now();
        let blank = LiveTraceCard::with_start(None, 100, t0).with_locale(Locale::ZhCn);
        let (_, blank_emb) = blank.render_running_embed(t0 + Duration::from_secs(1));
        assert!(
            blank_emb["description"]
                .as_str()
                .unwrap()
                .contains("正在理解请求")
        );

        let dispatched = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::En)
            .with_header_note(Some("-# From Alpha · Sync v0.8.1".to_owned()))
            .with_prior_steps(4);
        let (_, disp_emb) = dispatched.render_running_embed(t0 + Duration::from_secs(2));
        assert!(
            disp_emb["description"]
                .as_str()
                .unwrap()
                .contains("Reviewing dispatch")
        );
        assert!(
            disp_emb["footer"]["text"]
                .as_str()
                .unwrap()
                .contains("4 steps")
        );

        let adopted = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::ZhCn)
            .with_adopted(true)
            .with_header_note(Some("-# 📨 总线协作任务".to_owned()))
            .with_prior_steps(2);
        let (_, ad_emb) = adopted.render_running_embed(t0 + Duration::from_secs(2));
        assert!(
            ad_emb["description"]
                .as_str()
                .unwrap()
                .contains("已恢复进度追踪")
        );
        assert!(ad_emb["footer"]["text"].as_str().unwrap().contains("2 步"));

        let fail = dispatched.render_final_summary(110, t0 + Duration::from_secs(10), false);
        assert!(fail.contains("From Alpha · Sync v0.8.1"), "got: {fail}");
        assert!(fail.contains("4 steps"), "got: {fail}");

        let stale = dispatched.render_stale_summary(t0 + Duration::from_secs(30));
        assert!(stale.contains("From Alpha · Sync v0.8.1"), "got: {stale}");
        assert!(stale.contains("⏳"), "got: {stale}");
        assert!(!stale.contains("4 steps"), "got: {stale}");
        let active_stale =
            dispatched.render_stale_summary_with_mode(t0 + Duration::from_secs(900), false, None);
        assert!(active_stale.contains("⚠️"), "got: {active_stale}");
        assert!(active_stale.contains("15m"), "got: {active_stale}");
    }

    #[test]
    fn silent_completed_summary_requires_concrete_subject_and_omits_noise() {
        let t0 = Instant::now();

        let zh = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::ZhCn)
            .with_header_note(Some("-# 来自 Alpha 派单 · 同步文档".to_owned()))
            .with_prior_steps(5);
        assert_eq!(zh.header_note(), Some("-# 来自 Alpha 派单 · 同步文档"));
        let zh_s = zh
            .render_silent_completed_summary(t0 + Duration::from_secs(12))
            .unwrap();
        assert_eq!(zh_s, "-# ☑️ 已静默处理 · 来自 Alpha 派单 · 耗时 12s");
        assert!(!zh_s.contains("同步文档"));
        assert!(!zh_s.contains("5 步"));

        let zh_long = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::ZhCn)
            .with_header_note(Some(
                "-# 来自 🐦 Bot 回执 · 发布包原子暂存及文档更新已完成并推送到远端…".to_owned(),
            ));
        let zh_long_s = zh_long
            .render_silent_completed_summary(t0 + Duration::from_secs(33))
            .unwrap();
        assert_eq!(zh_long_s, "-# ☑️ 已静默处理 · 来自 🐦 Bot 回执 · 耗时 33s");
        assert!(!zh_long_s.contains('…'));
        assert!(!zh_long_s.contains("..."));

        for intent in ["dispatch", "follow-up", "handback", "escalation", "notice"] {
            let card = LiveTraceCard::with_start(None, 100, t0)
                .with_locale(Locale::En)
                .with_header_note(Some(format!(
                    "-# From Alpha · {intent} · Very long message excerpt truncated…"
                )));
            let s = card
                .render_silent_completed_summary(t0 + Duration::from_secs(9))
                .unwrap();
            assert_eq!(
                s,
                format!("-# ☑️ Handled silently · From Alpha · {intent} · 9s")
            );
            assert!(!s.contains("Very long"));
            assert!(!s.contains('…'));
            assert!(!s.contains("..."));
        }

        // Display names containing ` · ` remain intact while body excerpts are stripped.
        let zh_dot = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::ZhCn)
            .with_header_note(Some("-# 来自 👑 · Lead 派单 · Long excerpt…".to_owned()));
        assert_eq!(
            zh_dot
                .render_silent_completed_summary(t0 + Duration::from_secs(5))
                .unwrap(),
            "-# ☑️ 已静默处理 · 来自 👑 · Lead 派单 · 耗时 5s"
        );
        let en_dot = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::En)
            .with_header_note(Some(
                "-# From 👑 · Lead · handback · Long excerpt…".to_owned(),
            ));
        assert_eq!(
            en_dot
                .render_silent_completed_summary(t0 + Duration::from_secs(5))
                .unwrap(),
            "-# ☑️ Handled silently · From 👑 · Lead · handback · 5s"
        );

        // Federated and local_notify / `/jobs` headers keep provenance only.
        for (locale, hdr, expected) in [
            (
                Locale::ZhCn,
                "-# 🌐 来自 node-a:ops 回传 · 长摘要内容…",
                "-# ☑️ 已静默处理 · 🌐 来自 node-a:ops 回传 · 耗时 7s",
            ),
            (
                Locale::En,
                "-# 🌐 From node-a:ops · reply · Long remote summary…",
                "-# ☑️ Handled silently · 🌐 From node-a:ops · reply · 7s",
            ),
            (
                Locale::ZhCn,
                "-# 🔔 来自 watch 唤醒 · 检查队列滞留告警…",
                "-# ☑️ 已静默处理 · 🔔 来自 watch 唤醒 · 耗时 7s",
            ),
            (
                Locale::En,
                "-# 🔔 Wakeup from watch · Check stalled queue…",
                "-# ☑️ Handled silently · 🔔 Wakeup from watch · 7s",
            ),
            (
                Locale::ZhCn,
                "-# 🔧 来自 `/jobs` 一键排查派发 · 巡检异常任务…",
                "-# ☑️ 已静默处理 · 🔧 来自 `/jobs` 一键排查派发 · 耗时 7s",
            ),
            (
                Locale::En,
                "-# 🔧 Dispatched from `/jobs` troubleshooting panel · Inspect failing job…",
                "-# ☑️ Handled silently · 🔧 Dispatched from `/jobs` troubleshooting panel · 7s",
            ),
        ] {
            let card = LiveTraceCard::with_start(None, 100, t0)
                .with_locale(locale)
                .with_header_note(Some(hdr.to_owned()));
            let out = card
                .render_silent_completed_summary(t0 + Duration::from_secs(7))
                .unwrap();
            assert_eq!(out, expected);
            assert!(!out.contains('…'));
        }

        let mut en = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::En)
            .with_header_note(Some("-# ⚙️ Background task".to_owned()))
            .with_generic_header(true);
        en.apply(
            LiveEvent::ModelInfo {
                model: "test-model".to_owned(),
            },
            t0,
        );
        assert!(
            en.render_silent_completed_summary(t0 + Duration::from_secs(4))
                .is_none(),
            "generic header without focus/plan_steps must return None"
        );

        en.apply(
            LiveEvent::FocusUpdate {
                focus: "Verify release checksum".to_owned(),
            },
            t0,
        );
        let en_focus = en
            .render_silent_completed_summary(t0 + Duration::from_secs(4))
            .unwrap();
        assert_eq!(
            en_focus,
            "-# ☑️ Handled silently · Verify release checksum · 4s"
        );
        assert!(!en_focus.contains("test-model"));

        let mut plan_only = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::ZhCn)
            .with_header_note(Some("-# ⏱️ 定时任务触发".to_owned()))
            .with_generic_header(true);
        plan_only.apply(
            LiveEvent::StepsUpdate {
                steps: vec![PlanStep {
                    title: "巡检队列健康".to_owned(),
                    status: "done".to_owned(),
                }],
            },
            t0,
        );
        let plan_s = plan_only
            .render_silent_completed_summary(t0 + Duration::from_secs(8))
            .unwrap();
        assert_eq!(plan_s, "-# ☑️ 已静默处理 · 巡检队列健康 · 耗时 8s");
    }

    #[test]
    fn silent_outcome_summary_renders_all_four_states_and_priority() {
        assert_eq!(format_timer_delay(45), "45s");
        assert_eq!(format_timer_delay(180), "3m");
        assert_eq!(format_timer_delay(900), "15m");
        assert_eq!(format_timer_delay(90), "1m30s");
        assert_eq!(format_timer_delay(3600), "1h");
        assert_eq!(format_timer_delay(5400), "1h30m");

        let mut outcome = SilentFinishOutcome::HandledSilently;
        outcome.merge(SilentFinishOutcome::DeferredTimer { secs: 900 });
        assert_eq!(outcome, SilentFinishOutcome::DeferredTimer { secs: 900 });
        outcome.merge(SilentFinishOutcome::RepliedSilentlyTo {
            target: "Alpha".to_owned(),
        });
        assert_eq!(
            outcome,
            SilentFinishOutcome::RepliedSilentlyTo {
                target: "Alpha".to_owned()
            }
        );
        // Lower rank (`DeferredTimer`) never overwrites `RepliedSilentlyTo`.
        outcome.merge(SilentFinishOutcome::DeferredTimer { secs: 60 });
        assert_eq!(
            outcome,
            SilentFinishOutcome::RepliedSilentlyTo {
                target: "Alpha".to_owned()
            }
        );
        outcome.merge(SilentFinishOutcome::RelayedTo {
            target: "Beta".to_owned(),
        });
        assert_eq!(
            outcome,
            SilentFinishOutcome::RelayedTo {
                target: "Beta".to_owned()
            }
        );
        // Lower rank never overwrites higher rank.
        outcome.merge(SilentFinishOutcome::DeferredTimer { secs: 60 });
        assert_eq!(
            outcome,
            SilentFinishOutcome::RelayedTo {
                target: "Beta".to_owned()
            }
        );
        // Same rank updates to latest target.
        outcome.merge(SilentFinishOutcome::RelayedTo {
            target: "Gamma".to_owned(),
        });
        assert_eq!(
            outcome,
            SilentFinishOutcome::RelayedTo {
                target: "Gamma".to_owned()
            }
        );
        // `DispatchedWithReceipt` outranks `RelayedTo`.
        outcome.merge(SilentFinishOutcome::DispatchedWithReceipt);
        assert_eq!(outcome, SilentFinishOutcome::DispatchedWithReceipt);
        outcome.merge(SilentFinishOutcome::RelayedTo {
            target: "Delta".to_owned(),
        });
        assert_eq!(outcome, SilentFinishOutcome::DispatchedWithReceipt);

        let t0 = Instant::now();
        let zh_with = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::ZhCn)
            .with_header_note(Some("-# 来自 🐦 Bot 回执 · 忽略长文".to_owned()));
        let zh_bare = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::ZhCn)
            .with_header_note(Some("-# ⚙️ 后台任务".to_owned()))
            .with_generic_header(true);
        let en_with = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::En)
            .with_header_note(Some("-# From Alpha · handback · long body".to_owned()));
        let en_bare = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::En)
            .with_header_note(Some("-# ⚙️ Background task".to_owned()))
            .with_generic_header(true);

        let relayed = SilentFinishOutcome::RelayedTo {
            target: "Ops`bot\n!".to_owned(),
        };
        assert_eq!(
            zh_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(12), &relayed)
                .unwrap(),
            "-# 📤 已转交 Ops bot ! 跟进 · 来自 🐦 Bot 回执 · 耗时 12s"
        );
        assert_eq!(
            zh_bare
                .render_silent_outcome_summary(t0 + Duration::from_secs(12), &relayed)
                .unwrap(),
            "-# 📤 已转交 Ops bot ! 跟进 · 耗时 12s"
        );
        assert_eq!(
            en_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(12), &relayed)
                .unwrap(),
            "-# 📤 Relayed to Ops bot ! · From Alpha · handback · 12s"
        );
        assert_eq!(
            en_bare
                .render_silent_outcome_summary(t0 + Duration::from_secs(12), &relayed)
                .unwrap(),
            "-# 📤 Relayed to Ops bot ! · 12s"
        );

        let deferred = SilentFinishOutcome::DeferredTimer { secs: 900 };
        assert!(
            zh_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(27), &deferred)
                .is_none()
        );
        assert!(
            zh_bare
                .render_silent_outcome_summary(t0 + Duration::from_secs(27), &deferred)
                .is_none()
        );
        assert!(
            en_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(27), &deferred)
                .is_none()
        );
        assert!(
            en_bare
                .render_silent_outcome_summary(t0 + Duration::from_secs(27), &deferred)
                .is_none()
        );
        let dispatched = SilentFinishOutcome::DispatchedWithReceipt;
        assert!(
            zh_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(10), &dispatched)
                .is_none()
        );
        assert!(
            en_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(10), &dispatched)
                .is_none()
        );

        let replied = SilentFinishOutcome::RepliedSilentlyTo {
            target: "Lead".to_owned(),
        };
        assert_eq!(
            zh_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(8), &replied)
                .unwrap(),
            "-# 📨 已静默回传 Lead · 来自 🐦 Bot 回执 · 耗时 8s"
        );
        assert_eq!(
            zh_bare
                .render_silent_outcome_summary(t0 + Duration::from_secs(8), &replied)
                .unwrap(),
            "-# 📨 已静默回传 Lead · 耗时 8s"
        );
        assert_eq!(
            en_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(8), &replied)
                .unwrap(),
            "-# 📨 Replied silently to Lead · From Alpha · handback · 8s"
        );
        assert_eq!(
            en_bare
                .render_silent_outcome_summary(t0 + Duration::from_secs(8), &replied)
                .unwrap(),
            "-# 📨 Replied silently to Lead · 8s"
        );

        let handled = SilentFinishOutcome::HandledSilently;
        assert_eq!(
            zh_with
                .render_silent_outcome_summary(t0 + Duration::from_secs(5), &handled)
                .unwrap(),
            "-# ☑️ 已静默处理 · 来自 🐦 Bot 回执 · 耗时 5s"
        );
        assert!(
            zh_bare
                .render_silent_outcome_summary(t0 + Duration::from_secs(5), &handled)
                .is_none()
        );
        assert!(
            en_bare
                .render_silent_outcome_summary(t0 + Duration::from_secs(5), &handled)
                .is_none()
        );
    }

    #[test]
    fn failure_summary_surfaces_reason_silent_duration_and_last_step() {
        let t0 = Instant::now();
        let mut zh = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::ZhCn)
            .with_header_note(Some("-# 来自 Alpha 回传 · 同步 CI".to_owned()));
        zh.apply(
            LiveEvent::StepStart {
                step_index: Some(1),
                kind: "execute".to_owned(),
                detail: Some("gh run watch 51990030937".to_owned()),
            },
            t0 + Duration::from_secs(226),
        );
        let idle_zh =
            zh.render_failure_summary(926, t0 + Duration::from_secs(826), Some("idle_timeout"));
        assert!(
            idle_zh.starts_with("-# ⚠️ 执行静默超时（10m00s 无输出/无活性）"),
            "got: {idle_zh}"
        );
        assert!(
            idle_zh.contains("来自 Alpha 回传 · 同步 CI"),
            "got: {idle_zh}"
        );
        assert!(idle_zh.contains("最后："), "got: {idle_zh}");
        assert!(idle_zh.contains("gh run watch"), "got: {idle_zh}");

        let mut en = LiveTraceCard::with_start(None, 100, t0)
            .with_locale(Locale::En)
            .with_header_note(Some("-# From Alpha handback · Sync CI".to_owned()));
        en.apply(
            LiveEvent::StepStart {
                step_index: Some(1),
                kind: "execute".to_owned(),
                detail: Some("gh run watch 51990030937".to_owned()),
            },
            t0 + Duration::from_secs(226),
        );

        let idle_en =
            en.render_failure_summary(926, t0 + Duration::from_secs(826), Some("idle_timeout"));
        assert!(
            idle_en.starts_with("-# ⚠️ Stalled & stopped (10m00s no output/activity)"),
            "got: {idle_en}"
        );
        assert!(idle_en.contains("last:"), "got: {idle_en}");

        let first_zh =
            zh.render_failure_summary(180, t0 + Duration::from_secs(180), Some("first_timeout"));
        assert!(first_zh.starts_with("-# ⚠️ 首步超时"), "got: {first_zh}");
        let first_en =
            en.render_failure_summary(180, t0 + Duration::from_secs(180), Some("first_timeout"));
        assert!(
            first_en.starts_with("-# ⚠️ First-step timeout"),
            "got: {first_en}"
        );

        let retry_zh =
            zh.render_failure_summary(200, t0 + Duration::from_secs(200), Some("api_retry_loop"));
        assert!(
            retry_zh.starts_with("-# ⚠️ 上游接口持续失败"),
            "got: {retry_zh}"
        );
        let retry_en =
            en.render_failure_summary(200, t0 + Duration::from_secs(200), Some("api_retry_loop"));
        assert!(
            retry_en.starts_with("-# ⚠️ Upstream API retry limit"),
            "got: {retry_en}"
        );
        let spin_zh = zh.render_failure_summary(
            3600,
            t0 + Duration::from_secs(3600),
            Some("stalled_spin_limit"),
        );
        assert!(
            spin_zh.starts_with("-# ⚠️ 已中止（长时间无实质进展）"),
            "got: {spin_zh}"
        );
        let spin_en = en.render_failure_summary(
            3600,
            t0 + Duration::from_secs(3600),
            Some("stalled_spin_limit"),
        );
        assert!(
            spin_en.starts_with("-# ⚠️ Stopped (no progress / spin limit)"),
            "got: {spin_en}"
        );
        let wall_zh = zh.render_failure_summary(
            810,
            t0 + Duration::from_secs(810),
            Some("active_wall_limit"),
        );
        assert!(wall_zh.starts_with("-# ⚠️ 达总时长上限"), "got: {wall_zh}");

        let empty_zh = LiveTraceCard::with_start(None, 100, t0).with_locale(Locale::ZhCn);
        assert_eq!(
            empty_zh.render_final_summary(112, t0 + Duration::from_secs(12), false),
            "-# ⚠️ 执行异常 · 耗时 12s"
        );
        let empty_en = LiveTraceCard::with_start(None, 100, t0).with_locale(Locale::En);
        assert_eq!(
            empty_en.render_final_summary(112, t0 + Duration::from_secs(12), false),
            "-# ⚠️ Failed · 12s"
        );

        // Diagnostic V2 cards stay flat when empty and use default-collapsed Collapsible (24) when populated.
        let flat_fail = empty_en.render_failure_v2_card(112, t0 + Duration::from_secs(12), None);
        assert_eq!(flat_fail.as_array().unwrap().len(), 1);
        assert_eq!(flat_fail[0]["type"], 10);

        let diag_fail =
            en.render_failure_v2_card(926, t0 + Duration::from_secs(826), Some("idle_timeout"));
        assert_eq!(diag_fail[0]["type"], 17);
        assert_eq!(diag_fail[0]["accent_color"], 0xE74C3C);
        let diag_fail_str = diag_fail[0]["components"][0]["content"].as_str().unwrap();
        assert!(
            diag_fail_str.contains("Stalled & stopped (10m00s no output/activity)"),
            "got: {diag_fail_str}"
        );
        assert!(
            diag_fail_str.contains("Stalled at:") && diag_fail_str.contains("gh run watch"),
            "got: {diag_fail_str}"
        );
        let fail_coll = diag_fail[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == 24)
            .expect("expected failure diagnostic collapsible");
        assert_eq!(fail_coll["items"][0]["expanded"], false);

        zh.apply(
            LiveEvent::SubprocessAlive {
                cmd: "cargo build".to_owned(),
                renewed: true,
            },
            t0 + Duration::from_secs(300),
        );
        let diag_fail_zh =
            zh.render_failure_v2_card(926, t0 + Duration::from_secs(900), Some("idle_timeout"));
        let diag_fail_zh_str = diag_fail_zh[0]["components"][0]["content"]
            .as_str()
            .unwrap();
        assert!(
            diag_fail_zh_str.contains("执行静默超时（10m00s 无输出/无活性）"),
            "got: {diag_fail_zh_str}"
        );
        assert!(
            diag_fail_zh_str.contains("续期 1 次"),
            "got: {diag_fail_zh_str}"
        );
        assert!(
            diag_fail_zh_str.contains("最后挂起："),
            "got: {diag_fail_zh_str}"
        );

        let diag_stale = en.render_stale_v2_card(t0 + Duration::from_secs(600));
        assert_eq!(diag_stale[0]["type"], 17);
        assert_eq!(diag_stale[0]["accent_color"], TRACE_WAITING_COLLAPSE_COLOR);
        assert!(
            crate::components_v2::count_v2_components(&diag_stale)
                <= crate::components_v2::MAX_V2_COMPONENTS
        );

        let diag_active =
            en.render_stale_v2_card_with_mode(t0 + Duration::from_secs(900), false, None);
        assert_eq!(diag_active[0]["type"], 17);
        assert_eq!(diag_active[0]["accent_color"], TRACE_RETRY_EMBED_COLOR);
        assert!(
            diag_active[0]["components"][0]["content"]
                .as_str()
                .unwrap()
                .contains("⚠️")
        );

        // Widened subtext retains long subjects without premature 56-column truncation.
        let long_ctx = "-# From Lead · Complete desktop_mirror async attribution and mirror_scope rollout check";
        let notice = format_notice_with_context("-# ✅ Done", Some(long_ctx));
        assert!(
            notice.contains("mirror_scope rollout check"),
            "got: {notice}"
        );
    }

    #[test]
    fn orchestrator_worker_model_does_not_overwrite_active_orchestrator() {
        let t0 = Instant::now();
        let mut card = LiveTraceCard::with_start(None, 100, t0).with_locale(Locale::En);
        card.apply(
            LiveEvent::ModelInfo {
                model: crate::neon::CARBON_ORCHESTRATOR.to_owned(),
            },
            t0,
        );
        card.apply(
            LiveEvent::ModelInfo {
                model: "gemini-flash-worker-agy".to_owned(),
            },
            t0 + Duration::from_secs(1),
        );
        assert_eq!(
            card.model_name.as_deref(),
            Some(crate::neon::CARBON_ORCHESTRATOR)
        );

        let mut worker_first = LiveTraceCard::with_start(None, 100, t0).with_locale(Locale::En);
        worker_first.apply(
            LiveEvent::ModelInfo {
                model: "gemini-flash-worker-agy".to_owned(),
            },
            t0,
        );
        assert_eq!(worker_first.model_name.as_deref(), Some(crate::neon::MODEL));
    }

    #[test]
    fn failure_status_label_handles_idle_timeout_schedule() {
        let en = failure_status_label(
            Locale::En,
            Some("idle_timeout_schedule"),
            Duration::from_secs(600),
        );
        assert!(en.contains("schedule"));
        assert!(en.contains("batonbird wake"));
        let zh = failure_status_label(
            Locale::ZhCn,
            Some("idle_timeout_schedule"),
            Duration::from_secs(600),
        );
        assert!(zh.contains("schedule"));
        assert!(zh.contains("batonbird wake"));

        assert!(
            failure_status_label(Locale::En, Some("rpc_error"), Duration::ZERO)
                .contains("Engine RPC error")
        );
        assert!(
            failure_status_label(Locale::ZhCn, Some("rpc_error"), Duration::ZERO)
                .contains("rpc_error")
        );
        assert_eq!(
            failure_status_label(Locale::En, Some("model_mismatch"), Duration::ZERO),
            "⚠️ Model mismatch"
        );
        assert!(
            failure_status_label(Locale::ZhCn, Some("model_mismatch"), Duration::ZERO)
                .contains("model_mismatch")
        );
    }
}
