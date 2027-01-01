//! Zero-token Antigravity `transcript.jsonl` parsing, error-streak checks,
//! orchestrator model detection, and reusable incremental tail reading.
use crate::live_trace::{PlanStep, SilentFinishOutcome};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, SystemTime},
};

pub(super) const TRANSCRIPT_ACTIVE_WINDOW: Duration = Duration::from_secs(60);
pub(super) const TRANSCRIPT_ERROR_TAIL_BYTES: u64 = 16 * 1024;
pub(crate) const CONSECUTIVE_ERROR_THRESHOLD: usize = 3;

/// Count trailing consecutive `ERROR_MESSAGE` entries in the bounded tail of
/// `path`, stopping at the first newer `PLANNER_RESPONSE`, `USER_INPUT`, or
/// `GENERIC` record.
pub(crate) fn transcript_tail_error_streak(path: &Path) -> usize {
    let Ok(mut file) = File::open(path) else {
        return 0;
    };
    let Ok(meta) = file.metadata() else {
        return 0;
    };
    let len = meta.len();
    if len == 0 {
        return 0;
    }
    let start = len.saturating_sub(TRANSCRIPT_ERROR_TAIL_BYTES);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return 0;
    }
    let mut buf = Vec::new();
    if file
        .take(TRANSCRIPT_ERROR_TAIL_BYTES)
        .read_to_end(&mut buf)
        .is_err()
    {
        return 0;
    }
    let text = String::from_utf8_lossy(&buf);
    let lines: Vec<&str> = text.lines().collect();
    let mut consecutive_errors = 0usize;
    for (idx, line) in lines.iter().enumerate().rev() {
        if start > 0 && idx == 0 {
            continue;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        match val["type"].as_str() {
            Some("ERROR_MESSAGE") => {
                consecutive_errors += 1;
            }
            Some("PLANNER_RESPONSE" | "USER_INPUT" | "GENERIC") => {
                break;
            }
            _ => {}
        }
    }
    consecutive_errors
}

/// Return `true` when the trailing complete JSONL records in `path` end with
/// at least `threshold` consecutive `ERROR_MESSAGE` entries and no subsequent
/// `PLANNER_RESPONSE`, `USER_INPUT`, or `GENERIC` record. Bounded tail read.
pub(crate) fn transcript_tail_has_error_loop(path: &Path, threshold: usize) -> bool {
    threshold > 0 && transcript_tail_error_streak(path) >= threshold
}

pub(crate) fn is_transcript_recently_active(path: Option<&Path>, max_age: Duration) -> bool {
    let Some(p) = path else {
        return false;
    };
    let recent = fs::metadata(p)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.elapsed().ok())
        .is_some_and(|age| age <= max_age);
    recent && !transcript_tail_has_error_loop(p, CONSECUTIVE_ERROR_THRESHOLD)
}

/// Unwrap up to two layers of JSON string quoting (e.g. `"\"Run tests\""` -> `Run tests`).
pub(super) fn unquote_truncated_json_string(raw: &str) -> Option<String> {
    if !raw.starts_with('"') || !raw.ends_with(" bytes>") {
        return None;
    }
    let marker = raw.rfind("\n<truncated ")?;
    let digits = &raw[marker + "\n<truncated ".len()..raw.len() - " bytes>".len()];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let body = &raw[1..marker];
    let mut out = String::with_capacity(body.len());
    let mut chars = body.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => break,
            '\\' => match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('/') => out.push('/'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('b') => out.push('\u{0008}'),
                Some('f') => out.push('\u{000C}'),
                Some('u') => {
                    let mut hex = String::with_capacity(4);
                    for _ in 0..4 {
                        match chars.next() {
                            Some(h) if h.is_ascii_hexdigit() => hex.push(h),
                            _ => return Some(out),
                        }
                    }
                    let Ok(code) = u16::from_str_radix(&hex, 16) else {
                        break;
                    };
                    if (0xD800..=0xDBFF).contains(&code) {
                        let mut look = chars.clone();
                        if look.next() == Some('\\') && look.next() == Some('u') {
                            let mut low_hex = String::with_capacity(4);
                            let mut ok = true;
                            for _ in 0..4 {
                                match look.next() {
                                    Some(h) if h.is_ascii_hexdigit() => low_hex.push(h),
                                    _ => {
                                        ok = false;
                                        break;
                                    }
                                }
                            }
                            if ok
                                && let Ok(low) = u16::from_str_radix(&low_hex, 16)
                                && (0xDC00..=0xDFFF).contains(&low)
                            {
                                let scalar = 0x10000
                                    + (((u32::from(code) - 0xD800) << 10)
                                        | (u32::from(low) - 0xDC00));
                                if let Some(c) = char::from_u32(scalar) {
                                    out.push(c);
                                    chars = look;
                                }
                            }
                        }
                    } else if let Some(c) = char::from_u32(u32::from(code)) {
                        out.push(c);
                    }
                }
                None => break,
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
            },
            c => out.push(c),
        }
    }
    Some(out.trim().to_owned())
}

pub fn unquote_json_string(raw: &str) -> String {
    let mut cur = raw.trim().to_owned();
    for _ in 0..2 {
        if cur.len() >= 2 && cur.starts_with('"') && cur.ends_with('"') {
            match serde_json::from_str::<String>(&cur) {
                Ok(unquoted) => cur = unquoted.trim().to_owned(),
                Err(_) => break,
            }
        } else if let Some(unquoted) = unquote_truncated_json_string(&cur) {
            cur = unquoted;
            break;
        } else {
            break;
        }
    }
    cur
}

pub(crate) fn arg_is_true(val: &Value) -> bool {
    val.as_bool() == Some(true)
        || val
            .as_str()
            .is_some_and(|s| unquote_json_string(s).eq_ignore_ascii_case("true"))
}

fn is_env_assignment(tok: &str) -> bool {
    let Some((k, _)) = tok.split_once('=') else {
        return false;
    };
    !k.is_empty()
        && !k.starts_with(|c: char| c.is_ascii_digit())
        && k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn segment_batonbird_subcommand(seg: &str) -> Option<&'static str> {
    let tokens = tokenize_shell_words(seg);
    let mut idx = 0usize;
    while idx < tokens.len() {
        let raw_tok = tokens[idx].as_str();
        if matches!(
            raw_tok,
            "(" | "{" | "!" | "then" | "do" | "else" | "if" | "elif" | "while" | "until"
        ) {
            idx += 1;
            continue;
        }
        if is_env_assignment(raw_tok) {
            idx += 1;
            continue;
        }
        let cleaned = raw_tok
            .trim_start_matches(['(', '{', '!'])
            .trim_end_matches([')', '}']);
        let head = cleaned
            .rsplit('/')
            .next()
            .unwrap_or(cleaned)
            .to_ascii_lowercase();
        match head.as_str() {
            "env" => {
                idx += 1;
                while idx < tokens.len() {
                    let arg = tokens[idx].as_str();
                    if arg == "--" {
                        idx += 1;
                        break;
                    }
                    if matches!(arg, "-u" | "-C") {
                        idx += 2;
                        continue;
                    }
                    if arg.starts_with('-') || is_env_assignment(arg) {
                        idx += 1;
                        continue;
                    }
                    break;
                }
            }
            "nohup" => {
                idx += 1;
            }
            "exec" => {
                idx += 1;
                while idx < tokens.len() {
                    let arg = tokens[idx].as_str();
                    if arg == "--" {
                        idx += 1;
                        break;
                    }
                    if arg == "-a" {
                        idx += 2;
                        continue;
                    }
                    if arg.starts_with('-') {
                        idx += 1;
                        continue;
                    }
                    break;
                }
            }
            "command" => {
                idx += 1;
                while idx < tokens.len() {
                    let arg = tokens[idx].as_str();
                    if arg == "--" {
                        idx += 1;
                        break;
                    }
                    if matches!(arg, "-v" | "-V") {
                        return None;
                    }
                    if arg.starts_with('-') {
                        idx += 1;
                        continue;
                    }
                    break;
                }
            }
            "time" => {
                idx += 1;
                while idx < tokens.len() {
                    let arg = tokens[idx].as_str();
                    if arg == "--" {
                        idx += 1;
                        break;
                    }
                    if arg.starts_with('-') {
                        idx += 1;
                        continue;
                    }
                    break;
                }
            }
            "nice" => {
                idx += 1;
                if let Some(arg) = tokens.get(idx).map(String::as_str) {
                    if arg == "-n" {
                        idx += 2;
                    } else if arg.starts_with('-') {
                        idx += 1;
                    }
                }
            }
            "caffeinate" => {
                idx += 1;
                while idx < tokens.len() {
                    let arg = tokens[idx].as_str();
                    if matches!(arg, "-w" | "-t") {
                        idx += 2;
                        continue;
                    }
                    if arg.starts_with('-') {
                        idx += 1;
                        continue;
                    }
                    break;
                }
            }
            "stdbuf" => {
                idx += 1;
                while idx < tokens.len() {
                    let arg = tokens[idx].as_str();
                    if matches!(arg, "-i" | "-o" | "-e") {
                        idx += 2;
                        continue;
                    }
                    if arg.starts_with('-') {
                        idx += 1;
                        continue;
                    }
                    break;
                }
            }
            "timeout" | "gtimeout" => {
                idx += 1;
                while idx < tokens.len() {
                    let arg = tokens[idx].as_str();
                    if matches!(arg, "-s" | "-k" | "--signal" | "--kill-after") {
                        idx += 2;
                        continue;
                    }
                    if arg.starts_with('-') {
                        idx += 1;
                        continue;
                    }
                    break;
                }
                if idx < tokens.len() {
                    idx += 1;
                }
            }
            _ => break,
        }
    }
    let tok = tokens.get(idx)?.as_str();
    let cleaned = tok
        .trim_start_matches(['(', '{', '!'])
        .trim_end_matches([')', '}']);
    let base = cleaned
        .rsplit('/')
        .next()
        .unwrap_or(cleaned)
        .to_ascii_lowercase();
    let is_batonbird = matches!(base.as_str(), "batonbird" | "batonbird-daemon");
    let is_generic_relay = base == "relay" || base.ends_with("-relay");
    if !is_batonbird && !is_generic_relay {
        return None;
    }
    let mut j = idx + 1;
    let mut skipped = 0;
    while j < tokens.len() && skipped < 3 {
        let arg = tokens[j].trim_end_matches([')', '}']).to_ascii_lowercase();
        if matches!(arg.as_str(), "--socket" | "-s") {
            j += 2;
            skipped += 1;
            continue;
        }
        if arg.starts_with("--") {
            j += 1;
            skipped += 1;
            continue;
        }
        return match arg.as_str() {
            "wait" => Some("wait"),
            "reply" if is_batonbird => Some("reply"),
            "send" if is_batonbird => Some("send"),
            "progress" if is_batonbird => Some("progress"),
            _ => None,
        };
    }
    None
}

fn batonbird_subcommands(raw: &str) -> Vec<&'static str> {
    split_shell_segments_pre_heredoc(raw)
        .into_iter()
        .filter_map(|seg| segment_batonbird_subcommand(&seg))
        .collect()
}

pub(crate) fn is_self_relay_command_str(raw: &str) -> bool {
    !batonbird_subcommands(raw).is_empty()
}

pub(crate) fn is_self_wait_command_str(raw: &str) -> bool {
    batonbird_subcommands(raw).contains(&"wait")
}

pub(crate) fn is_self_reply_or_send_command_str(raw: &str) -> bool {
    batonbird_subcommands(raw)
        .iter()
        .any(|s| matches!(*s, "reply" | "send"))
}

fn is_self_relay_call(name: &str, cmdline: &str) -> bool {
    let n = name.to_ascii_lowercase();
    is_self_relay_command_str(cmdline) || (n.contains("relay") && n.contains("wait"))
}

pub type ActorDisplayResolver = Arc<dyn Fn(&str) -> String + Send + Sync>;

/// Safe metadata parsed from one Antigravity `transcript.jsonl` line.
/// Never reads `thinking`/`thought`/`reasoning`/`content`/`response`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TranscriptRecord {
    pub model: Option<String>,
    pub focus: Option<String>,
    pub steps: Option<Vec<PlanStep>>,
    pub tool_calls: Vec<(String, String)>,
    pub api_retry: Option<(Option<u32>, String)>,
    pub has_progress: bool,
    pub subagent_waits: Vec<Option<String>>,
    pub has_non_self_run_command: bool,
    pub last_non_self_cmd_label: Option<String>,
    pub has_self_wait: bool,
    pub has_self_reply_or_send: bool,
    pub generic_background_running: bool,
    pub generic_background_explicit: bool,
    pub generic_background_label: Option<String>,
    pub scheduled_timer_secs: Option<u64>,
    pub peer_sends: Vec<(String, String, bool)>,
    pub turn_finished: bool,
}

pub(super) fn extract_one_shot_schedule_secs(args: &Value) -> Option<u64> {
    if arg_is_true(&args["IsDaemon"]) {
        return None;
    }
    if args["CronExpression"]
        .as_str()
        .map(unquote_json_string)
        .is_some_and(|s| !s.trim().is_empty())
    {
        return None;
    }
    // Strictly read DurationSeconds only — never touch Prompt.
    let v = &args["DurationSeconds"];
    let secs = v
        .as_u64()
        .or_else(|| {
            v.as_f64()
                .filter(|f| f.is_finite() && *f > 0.0)
                .map(|f| f as u64)
        })
        .or_else(|| {
            v.as_str()
                .map(unquote_json_string)
                .and_then(|s| s.trim().parse::<u64>().ok())
        })?;
    (secs > 0).then_some(secs)
}

fn split_shell_segments_pre_heredoc(cmdline: &str) -> Vec<String> {
    let mut header = String::new();
    for line in cmdline.lines() {
        let mut in_single = false;
        let mut in_double = false;
        let mut escaped = false;
        let mut prev: Option<char> = None;
        let mut hit_heredoc = false;
        let mut cut_at = line.len();
        let mut iter = line.char_indices().peekable();
        while let Some((idx, ch)) = iter.next() {
            if escaped {
                escaped = false;
                prev = Some(ch);
                continue;
            }
            match ch {
                '\\' if !in_single => {
                    escaped = true;
                    prev = Some(ch);
                    continue;
                }
                '\'' if !in_double => in_single = !in_single,
                '"' if !in_single => in_double = !in_double,
                '#' if !in_single
                    && !in_double
                    && (prev.is_none()
                        || prev.is_some_and(|p| {
                            p.is_whitespace() || matches!(p, ';' | '&' | '|')
                        })) =>
                {
                    cut_at = idx;
                    break;
                }
                '<' if !in_single && !in_double && iter.peek().is_some_and(|&(_, n)| n == '<') => {
                    cut_at = idx;
                    hit_heredoc = true;
                    break;
                }
                _ => {}
            }
            prev = Some(ch);
        }
        let trimmed_end = line[..cut_at].trim_end();
        if hit_heredoc {
            header.push_str(trimmed_end);
            break;
        }
        if let Some(cont) = trimmed_end.strip_suffix('\\') {
            header.push_str(cont);
            header.push(' ');
        } else {
            header.push_str(trimmed_end);
            header.push(';');
        }
    }
    let mut segments = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut prev: Option<char> = None;
    let mut chars = header.chars().peekable();
    while let Some(ch) = chars.next() {
        if escaped {
            cur.push(ch);
            escaped = false;
            prev = Some(ch);
            continue;
        }
        match ch {
            '\\' if !in_single => {
                cur.push(ch);
                escaped = true;
            }
            '\'' if !in_double => {
                in_single = !in_single;
                cur.push(ch);
            }
            '"' if !in_single => {
                in_double = !in_double;
                cur.push(ch);
            }
            ';' if !in_single && !in_double => {
                if !cur.trim().is_empty() {
                    segments.push(std::mem::take(&mut cur));
                }
            }
            '&' if !in_single && !in_double => {
                if chars.peek() == Some(&'&') {
                    let _ = chars.next();
                    if !cur.trim().is_empty() {
                        segments.push(std::mem::take(&mut cur));
                    }
                    prev = Some('&');
                    continue;
                } else if !matches!(prev, Some('>' | '<')) && chars.peek() != Some(&'>') {
                    if !cur.trim().is_empty() {
                        segments.push(std::mem::take(&mut cur));
                    }
                } else {
                    cur.push(ch);
                }
            }
            '|' if !in_single && !in_double => {
                if chars.peek() == Some(&'|') {
                    let _ = chars.next();
                }
                if !cur.trim().is_empty() {
                    segments.push(std::mem::take(&mut cur));
                }
            }
            _ => cur.push(ch),
        }
        prev = Some(ch);
    }
    if !cur.trim().is_empty() {
        segments.push(cur);
    }
    segments
}

fn tokenize_shell_words(seg: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut started = false;
    for ch in seg.chars() {
        match ch {
            '\'' if !in_double => {
                in_single = !in_single;
                started = true;
            }
            '"' if !in_single => {
                in_double = !in_double;
                started = true;
            }
            c if c.is_whitespace() && !in_single && !in_double => {
                if started {
                    words.push(std::mem::take(&mut cur));
                    started = false;
                }
            }
            c => {
                cur.push(c);
                started = true;
            }
        }
    }
    if started {
        words.push(cur);
    }
    words
}

fn is_valid_peer_target_token(raw: &str) -> bool {
    !raw.is_empty()
        && raw.chars().count() <= 64
        && !raw.starts_with('-')
        && !raw.starts_with('$')
        && !raw.chars().any(|c| c.is_control() || c.is_whitespace())
}

fn normalize_peer_intent_token(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "dispatch" => Some("dispatch"),
        "followup" | "follow-up" => Some("followup"),
        "handback" => Some("handback"),
        "notify" => Some("notify"),
        "escalate" => Some("escalate"),
        _ => None,
    }
}

/// Extract `(to, intent, is_silent)` tuples from `batonbird peer send` CLI invocations.
/// Strictly stops before any heredoc `<<` so stdin message bodies are never scanned.
pub(crate) fn extract_peer_send_meta(cmdline: &str) -> Vec<(String, String, bool)> {
    let mut out = Vec::new();
    for seg in split_shell_segments_pre_heredoc(cmdline) {
        let tokens = tokenize_shell_words(&seg);
        let Some(cmd_idx) = tokens.iter().position(|t| {
            let base = t.rsplit('/').next().unwrap_or(t);
            matches!(base, "batonbird" | "batonbird-daemon")
        }) else {
            continue;
        };
        let mut j = cmd_idx + 1;
        let mut skipped = 0;
        while j < tokens.len() && skipped < 3 {
            let arg = tokens[j].as_str();
            if matches!(arg, "--socket" | "-s") {
                j += 2;
                skipped += 1;
                continue;
            }
            if arg.starts_with("--") {
                j += 1;
                skipped += 1;
                continue;
            }
            break;
        }
        if tokens.get(j).map(String::as_str) != Some("peer")
            || tokens.get(j + 1).map(String::as_str) != Some("send")
        {
            continue;
        }
        let mut to: Option<String> = None;
        let mut intent: Option<&'static str> = None;
        let mut is_silent = false;
        let mut k = j + 2;
        while k < tokens.len() {
            let tok = tokens[k].as_str();
            if tok == "--silent" {
                is_silent = true;
                k += 1;
                continue;
            }
            if tok == "--to" {
                if let Some(val) = tokens.get(k + 1)
                    && is_valid_peer_target_token(val)
                {
                    to = Some(val.clone());
                }
                k += 2;
                continue;
            }
            if let Some(val) = tok.strip_prefix("--to=") {
                if is_valid_peer_target_token(val) {
                    to = Some(val.to_owned());
                }
                k += 1;
                continue;
            }
            if tok == "--intent" {
                if let Some(val) = tokens.get(k + 1) {
                    intent = normalize_peer_intent_token(val);
                }
                k += 2;
                continue;
            }
            if let Some(val) = tok.strip_prefix("--intent=") {
                intent = normalize_peer_intent_token(val);
                k += 1;
                continue;
            }
            if matches!(
                tok,
                "--from" | "--thread" | "--body" | "--text" | "--socket" | "-s"
            ) {
                k += 2;
                continue;
            }
            k += 1;
        }
        if let (Some(target), Some(kind)) = (to, intent) {
            out.push((target, kind.to_owned(), is_silent));
        }
    }
    out
}

pub(crate) fn apply_silent_outcome_from_record(
    outcome: &mut SilentFinishOutcome,
    peer_sends: &[(String, String, bool)],
    scheduled_timer_secs: Option<u64>,
) {
    for (to_actor, intent, is_silent) in peer_sends {
        match intent.as_str() {
            "dispatch" | "followup" => {
                if *is_silent {
                    outcome.merge(SilentFinishOutcome::RelayedTo {
                        target: to_actor.clone(),
                    });
                } else {
                    outcome.merge(SilentFinishOutcome::DispatchedWithReceipt);
                }
            }
            "handback" | "notify" | "escalate" => {
                outcome.merge(SilentFinishOutcome::RepliedSilentlyTo {
                    target: to_actor.clone(),
                });
            }
            _ => {}
        }
    }
    if let Some(secs) = scheduled_timer_secs {
        outcome.merge(SilentFinishOutcome::DeferredTimer { secs });
    }
}

pub(crate) fn resolve_silent_outcome(
    outcome: &SilentFinishOutcome,
    resolver: Option<&ActorDisplayResolver>,
) -> SilentFinishOutcome {
    match outcome {
        SilentFinishOutcome::RelayedTo { target } => SilentFinishOutcome::RelayedTo {
            target: resolver.map_or_else(|| target.clone(), |f| f(target)),
        },
        SilentFinishOutcome::RepliedSilentlyTo { target } => {
            SilentFinishOutcome::RepliedSilentlyTo {
                target: resolver.map_or_else(|| target.clone(), |f| f(target)),
            }
        }
        other => other.clone(),
    }
}

/// Extracted `sender` and unwrapped `body` from a `SYSTEM_MESSAGE` record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ParsedSystemMessage {
    pub sender: String,
    pub body: String,
}

pub(crate) fn is_uuid_like(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 36 {
        return false;
    }
    for (i, &ch) in b.iter().enumerate() {
        if matches!(i, 8 | 13 | 18 | 23) {
            if ch != b'-' {
                return false;
            }
        } else if !ch.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

/// Parse Antigravity `SYSTEM_MESSAGE` records where top-level `"sender"` is
/// often `null` and the real `sender=... content=...` envelope lives inside
/// `content` after `[Message]`.
pub(crate) fn parse_system_message_envelope(val: &Value) -> ParsedSystemMessage {
    let top_sender = val["sender"].as_str().unwrap_or("").trim();
    let raw = val["content"].as_str().unwrap_or("");
    let mut env_sender = None;
    let mut env_body = None;
    if let Some(msg_pos) = raw.find("[Message] ") {
        let after = &raw[msg_pos + "[Message] ".len()..];
        if let Some(c_pos) = after.find("content=") {
            let header = &after[..c_pos];
            for tok in header.split_whitespace() {
                if let Some(s) = tok.strip_prefix("sender=") {
                    let clean = s.trim();
                    if !clean.is_empty() {
                        env_sender = Some(clean.to_owned());
                    }
                    break;
                }
            }
            let body_raw = after[c_pos + "content=".len()..].trim();
            let stripped = body_raw
                .strip_suffix("</SYSTEM_MESSAGE>")
                .unwrap_or(body_raw)
                .trim();
            env_body = Some(stripped.to_owned());
        }
    }
    let sender = if !top_sender.is_empty() {
        top_sender.to_owned()
    } else {
        env_sender.unwrap_or_default()
    };
    let body = env_body.unwrap_or_else(|| raw.trim().to_owned());
    ParsedSystemMessage { sender, body }
}

pub(super) fn parse_steps_arg(val: &Value) -> Option<Vec<PlanStep>> {
    let parsed_owned;
    let arr = if let Some(a) = val.as_array() {
        Some(a)
    } else if let Some(s) = val.as_str() {
        let trimmed = s.trim();
        let unquoted = unquote_json_string(trimmed);
        parsed_owned = serde_json::from_str::<Value>(trimmed)
            .ok()
            .or_else(|| serde_json::from_str::<Value>(&unquoted).ok());
        parsed_owned.as_ref().and_then(Value::as_array)
    } else {
        None
    }?;
    let steps: Vec<PlanStep> = arr
        .iter()
        .filter_map(|it| {
            let title = it["title"]
                .as_str()
                .or_else(|| it["content"].as_str())
                .or_else(|| it["text"].as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())?;
            let status = it["status"]
                .as_str()
                .unwrap_or("pending")
                .trim()
                .to_ascii_lowercase();
            Some(PlanStep {
                title: title.to_owned(),
                status,
            })
        })
        .collect();
    (!steps.is_empty()).then_some(steps)
}

const BACKGROUND_TASK_MARKER: &str = "Tool is running as a background task with task id:";

pub(crate) fn extract_generic_task_description(content: &str) -> Option<String> {
    content
        .lines()
        .find_map(|l| l.trim().strip_prefix("Task Description:"))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

pub(crate) fn is_passive_schedule_description(desc: &str) -> bool {
    let low = desc.trim().to_ascii_lowercase();
    low.starts_with("timer:") || low.starts_with("cron:")
}

pub(crate) fn extract_schedule_task_label(desc: &str) -> Option<String> {
    let trimmed = desc.trim();
    if trimmed.is_empty() {
        return None;
    }
    let raw = trimmed
        .split_once("Prompt:")
        .map(|(_, p)| p.trim())
        .filter(|p| !p.is_empty())
        .unwrap_or(trimmed);
    let clean = crate::live_trace::redact_and_clip(raw, None, 64);
    (!clean.trim().is_empty()).then_some(clean)
}

fn extract_background_task_label(val: &Value) -> Option<String> {
    let content = val["content"].as_str().unwrap_or("");
    let desc = extract_generic_task_description(content)?;
    if is_self_relay_command_str(&desc)
        || is_self_wait_command_str(&desc)
        || is_passive_schedule_description(&desc)
    {
        return None;
    }
    let redacted = crate::live_trace::redact_and_clip(&desc, None, 48);
    let cleaned = crate::live_trace::format_command_step_detail(&redacted);
    (!cleaned.trim().is_empty()).then_some(cleaned)
}

pub(crate) fn classify_generic_background_task(val: &Value) -> (bool, bool) {
    let status_running = val["status"].as_str() == Some("RUNNING");
    let content = val["content"].as_str().unwrap_or("");
    let has_bg_marker = content.contains(BACKGROUND_TASK_MARKER);
    if !status_running && !has_bg_marker {
        return (false, false);
    }
    if let Some(desc) = extract_generic_task_description(content)
        && (is_self_relay_command_str(&desc) || is_passive_schedule_description(&desc))
    {
        return (false, false);
    }
    if content.lines().any(|l| {
        let t = l.trim();
        let cand = t
            .strip_prefix("Task Description:")
            .or_else(|| t.strip_prefix("CommandLine:"))
            .unwrap_or(t)
            .trim();
        is_self_wait_command_str(cand)
    }) {
        return (false, false);
    }
    (true, has_bg_marker)
}

/// Parse `model`, native `update_focus`/`update_steps`, and safe `tool_calls`
/// summaries from a `PLANNER_RESPONSE` line.
pub fn parse_transcript_record(line: &str) -> TranscriptRecord {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return TranscriptRecord::default();
    }
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        return TranscriptRecord::default();
    };
    if val["type"].as_str() == Some("ERROR_MESSAGE") {
        let raw_err = val["error"].as_str().unwrap_or("");
        return TranscriptRecord {
            api_retry: Some(crate::live_trace::parse_upstream_retry_error(raw_err)),
            ..TranscriptRecord::default()
        };
    }
    if val["type"].as_str() == Some("GENERIC") {
        let (running, explicit) = classify_generic_background_task(&val);
        return TranscriptRecord {
            generic_background_running: running,
            generic_background_explicit: explicit,
            generic_background_label: running
                .then(|| extract_background_task_label(&val))
                .flatten(),
            ..TranscriptRecord::default()
        };
    }
    if val["type"].as_str() != Some("PLANNER_RESPONSE") {
        return TranscriptRecord::default();
    }
    let model = val["model"]
        .as_str()
        .map(unquote_json_string)
        .filter(|s| !s.is_empty());
    let mut focus = None;
    let mut steps = None;
    let mut tool_calls = Vec::new();
    let mut subagent_waits = Vec::new();
    let mut has_non_self_run_command = false;
    let mut last_non_self_cmd_label = None;
    let mut has_self_wait = false;
    let mut has_self_reply_or_send = false;
    let mut scheduled_timer_secs = None;
    let mut peer_sends = Vec::new();
    if let Some(calls) = val["tool_calls"].as_array() {
        for call in calls {
            let Some(name) = call["name"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let args = &call["args"];
            if name == "update_focus" {
                if let Some(f) = args["focus"]
                    .as_str()
                    .map(unquote_json_string)
                    .filter(|s| !s.is_empty())
                {
                    focus = Some(f);
                }
                continue;
            }
            if name == "update_steps" {
                if let Some(parsed) = parse_steps_arg(&args["steps"]) {
                    steps = Some(parsed);
                }
                continue;
            }
            if name == "invoke_subagent" {
                // Strictly extract safe metadata (`Role`/`TypeName`) — never read `Prompt`.
                let label = args["Role"]
                    .as_str()
                    .or_else(|| args["TypeName"].as_str())
                    .map(unquote_json_string)
                    .filter(|s| !s.is_empty());
                let detail = label.clone().unwrap_or_else(|| "subagent".to_owned());
                tool_calls.push((name.to_owned(), detail));
                subagent_waits.push(label);
                continue;
            }
            if name == "send_message" {
                // Strictly extract safe `Recipient` prefix — never read `Message`.
                let short_id = args["Recipient"]
                    .as_str()
                    .map(unquote_json_string)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.chars().take(8).collect::<String>())
                    .unwrap_or_else(|| "subagent".to_owned());
                tool_calls.push((name.to_owned(), short_id));
                subagent_waits.push(None);
                continue;
            }
            if name == "schedule" {
                // Both one-shot timers (`DurationSeconds`) and standing crons are
                // passive durable sleeps, never active execution steps. Capture only
                // one-shot delay metadata (never Prompt or standing crons).
                if let Some(secs) = extract_one_shot_schedule_secs(args) {
                    scheduled_timer_secs = Some(secs);
                }
                continue;
            }
            if name == "run_command" && arg_is_true(&args["IsDaemon"]) {
                has_self_wait = true;
                continue;
            }
            let cmdline = args["CommandLine"]
                .as_str()
                .map(unquote_json_string)
                .unwrap_or_default();
            if name == "run_command" && !cmdline.is_empty() {
                peer_sends.extend(extract_peer_send_meta(&cmdline));
            }
            let raw_detail = args["toolSummary"]
                .as_str()
                .or_else(|| args["Path"].as_str())
                .or_else(|| args["query"].as_str())
                .unwrap_or(name);
            let detail = unquote_json_string(raw_detail);
            let effective_detail = if detail.is_empty() {
                name.to_owned()
            } else {
                detail
            };
            if name == "run_command" || !cmdline.is_empty() {
                if is_self_wait_command_str(&cmdline) {
                    has_self_wait = true;
                }
                if is_self_reply_or_send_command_str(&cmdline) {
                    has_self_reply_or_send = true;
                }
            }
            if is_self_relay_call(name, &cmdline) {
                continue;
            }
            if name == "run_command" {
                has_non_self_run_command = true;
                let summary_label = args["toolSummary"]
                    .as_str()
                    .map(unquote_json_string)
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty() && s != "run_command");
                let cmd_label = summary_label.or_else(|| {
                    (!cmdline.trim().is_empty()).then(|| {
                        let red = crate::live_trace::redact_and_clip(&cmdline, None, 48);
                        crate::live_trace::format_command_step_detail(&red)
                    })
                });
                if cmd_label.as_deref().is_some_and(|s| !s.is_empty()) {
                    last_non_self_cmd_label = cmd_label;
                }
            }
            tool_calls.push((name.to_owned(), effective_detail));
        }
    }
    let raw_calls = val["tool_calls"].as_array();
    let raw_count = raw_calls.map_or(0, Vec::len);
    let has_self_call = raw_calls.is_some_and(|calls| {
        calls.iter().any(|c| {
            let cmdline = c["args"]["CommandLine"]
                .as_str()
                .map(unquote_json_string)
                .unwrap_or_default();
            c["name"].as_str() == Some("schedule")
                || is_self_relay_command_str(&cmdline)
                || arg_is_true(&c["args"]["IsDaemon"])
        })
    });
    let status_done = matches!(val["status"].as_str(), None | Some("DONE"));
    let has_plan_meta = focus.is_some() || steps.is_some();
    let turn_finished = (status_done && raw_count == 0 && !has_plan_meta)
        || (status_done && has_self_call && tool_calls.is_empty() && !has_plan_meta);
    TranscriptRecord {
        model,
        focus,
        steps,
        tool_calls,
        api_retry: None,
        has_progress: true,
        subagent_waits,
        has_non_self_run_command,
        last_non_self_cmd_label,
        has_self_wait,
        has_self_reply_or_send,
        generic_background_running: false,
        generic_background_explicit: false,
        generic_background_label: None,
        scheduled_timer_secs,
        peer_sends,
        turn_finished,
    }
}

/// Extract safe tool-call summaries from one Antigravity `transcript.jsonl` line.
/// Strictly ignores `thinking`/`thought`/`reasoning`/`content`/`response` fields
/// and skips self-calls (`batonbird-daemon` / `batonbird`).
pub fn parse_transcript_line(line: &str) -> Vec<(String, String)> {
    parse_transcript_record(line).tool_calls
}

/// Detected model and optional effort from an Antigravity `transcript.jsonl`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TranscriptModelInfo {
    pub model: String,
    pub effort: Option<String>,
}

/// Detected model paired with the Unix epoch of the newest `USER_INPUT`
/// record (`created_at`) and whether the selection came from an explicit
/// Antigravity Desktop `<USER_SETTINGS_CHANGE>` record outside `<USER_REQUEST>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TranscriptModelObservation {
    pub info: TranscriptModelInfo,
    pub last_user_input_epoch: Option<i64>,
    pub from_explicit_user_setting: bool,
    pub last_settings_change_epoch: Option<i64>,
}

pub(super) fn strip_model_effort_suffix(model: &str) -> &str {
    for eff in crate::neon::VALID_EFFORTS {
        if let Some(base) = model
            .strip_suffix(eff)
            .and_then(|rest| rest.strip_suffix('-'))
            && !base.is_empty()
        {
            return base;
        }
    }
    model
}

pub(super) fn extract_model_effort_suffix(model: &str) -> Option<String> {
    let base = strip_model_effort_suffix(model);
    if base.len() < model.len() {
        let eff = &model[base.len() + 1..];
        return Some(eff.to_owned());
    }
    None
}

/// Returns true for Antigravity desktop `Orchestrator` execution worker models
/// such as `gemini-flash-worker-agy`.
pub(crate) fn is_orchestrator_worker_model(model: &str) -> bool {
    let lower = model.trim().to_ascii_lowercase();
    lower == "gemini-flash-worker-agy" || lower.starts_with("gemini-flash-worker-")
}

/// Returns true for models that Antigravity `Orchestrator` may dispatch as
/// internal execution sub-steps (`gemini-flash-worker-*`, `gemini-helium-*`,
/// `gemini-4-helium-*`, `gemini-4-hydrogen-*`). Only treated as Orchestrator
/// sub-steps when paired with an active Orchestrator or `plan_execute` signal.
pub(crate) fn is_orchestrator_exec_submodel(model: &str) -> bool {
    let lower = model.trim().to_ascii_lowercase();
    is_orchestrator_worker_model(&lower)
        || lower == "gemini-helium"
        || lower.starts_with("gemini-helium-")
        || lower == "gemini-4-helium"
        || lower.starts_with("gemini-4-helium-")
        || lower == "gemini-4-hydrogen"
        || lower.starts_with("gemini-4-hydrogen-")
}

/// Merge an incoming live-trace model name against the currently recorded one
/// so `gemini-flash-worker-*` execution turns and internal Orchestrator
/// planner/executor steps never overwrite an active `Orchestrator (Neon / Carbon)`
/// label (and normalize worker-only streams to `Orchestrator (Neon)`).
pub(crate) fn merge_trace_model(current: Option<&str>, incoming: &str) -> String {
    let trimmed = incoming.trim();
    if is_orchestrator_worker_model(trimmed) {
        if let Some(cur) = current
            && crate::neon::is_agy_orchestrator(cur)
        {
            return cur.to_owned();
        }
        return crate::neon::MODEL.to_owned();
    }
    if let Some(cur) = current
        && crate::neon::is_agy_orchestrator(cur)
        && (is_orchestrator_exec_submodel(trimmed) || is_desktop_planner_candidate(trimmed))
    {
        return cur.to_owned();
    }
    trimmed.to_owned()
}

fn is_gemini_plan_exec_family(model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    lower.starts_with("gemini-4-neon")
        || lower.starts_with("gemini-neon")
        || lower.starts_with("gemini-4-carbon")
        || lower.starts_with("gemini-carbon")
        || lower.starts_with("gemini-helium")
        || lower.starts_with("gemini-4-helium")
        || lower.starts_with("gemini-4-hydrogen")
}

pub(super) fn model_family(model: &str) -> String {
    let lower = model.trim().to_ascii_lowercase();
    let without_eff = strip_model_effort_suffix(&lower);
    let clean = without_eff.strip_suffix("-tiered").unwrap_or(without_eff);
    if clean.starts_with("claude-opus-") {
        "claude-opus".to_owned()
    } else if clean.starts_with("claude-sonnet-") {
        "claude-sonnet".to_owned()
    } else if clean.starts_with("claude-") {
        "claude".to_owned()
    } else if clean.starts_with("gemini-") {
        "gemini".to_owned()
    } else {
        clean.to_owned()
    }
}

pub(super) fn same_model_family(a: &str, b: &str) -> bool {
    model_family(a) == model_family(b)
}

/// Strictly return the portion of a `USER_INPUT` string AFTER the outer
/// `</USER_REQUEST>` closing tag so any `<USER_SETTINGS_CHANGE>` pasted inside
/// a user prompt (including fake closing tags) can never be trusted.
fn strip_user_request_for_settings(content: &str) -> &str {
    const OPEN: &str = "<USER_REQUEST>";
    const CLOSE: &str = "</USER_REQUEST>";
    let trimmed = content.trim_start();
    if !trimmed.starts_with(OPEN) {
        return "";
    }
    let Some(end) = trimmed.rfind(CLOSE) else {
        return "";
    };
    &trimmed[end + CLOSE.len()..]
}

pub(super) fn map_ui_model_selection_label(label: &str) -> Option<TranscriptModelInfo> {
    let trimmed = label.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "orchestrator (neon)" => {
            return Some(TranscriptModelInfo {
                model: crate::neon::MODEL.to_owned(),
                effort: None,
            });
        }
        "orchestrator (carbon)" => {
            return Some(TranscriptModelInfo {
                model: crate::neon::CARBON_ORCHESTRATOR.to_owned(),
                effort: None,
            });
        }
        _ => {}
    }
    let (base_label, effort) = if let Some(inner_start) = lower.rfind('(')
        && lower.ends_with(')')
        && inner_start < lower.len() - 1
    {
        let candidate = lower[inner_start + 1..lower.len() - 1].trim();
        if crate::neon::VALID_EFFORTS.contains(&candidate) {
            (lower[..inner_start].trim(), Some(candidate))
        } else {
            (lower.as_str(), None)
        }
    } else {
        (lower.as_str(), None)
    };
    let base = match base_label {
        "gemini neon" | "gemini 4 neon" => "gemini-4-neon",
        "gemini carbon" | "gemini 4 carbon" => "gemini-4-carbon",
        "gemini helium" | "gemini 4 helium" => "gemini-helium",
        "gemini hydrogen" | "gemini 4 hydrogen" => "gemini-4-hydrogen",
        "claude opus 5.5" => "claude-opus-5-5",
        "claude sonnet 5.5" => "claude-sonnet-5-5",
        "claude opus 4.6" => "claude-opus-4-6",
        "claude sonnet 4.6" => "claude-sonnet-4-6",
        _ => return None,
    };
    Some(TranscriptModelInfo {
        model: match effort {
            Some(e) => format!("{base}-{e}"),
            None => base.to_owned(),
        },
        effort: effort.map(str::to_owned),
    })
}

pub(super) fn parse_user_settings_model_selection(content: &str) -> Option<TranscriptModelInfo> {
    const TAG_OPEN: &str = "<USER_SETTINGS_CHANGE>";
    const TAG_CLOSE: &str = "</USER_SETTINGS_CHANGE>";
    const PREFIX: &str = "The user changed setting `Model Selection` from ";
    let mut rest = strip_user_request_for_settings(content);
    if rest.is_empty() || !rest.contains(TAG_OPEN) {
        return None;
    }
    let mut last_parsed: Option<TranscriptModelInfo> = None;
    while let Some(open_idx) = rest.find(TAG_OPEN) {
        let after_open = &rest[open_idx + TAG_OPEN.len()..];
        let Some(close_idx) = after_open.find(TAG_CLOSE) else {
            break;
        };
        let body = &after_open[..close_idx];
        rest = &after_open[close_idx + TAG_CLOSE.len()..];
        let mut scan = body;
        while let Some(pref_idx) = scan.find(PREFIX) {
            let after_pref = &scan[pref_idx + PREFIX.len()..];
            let Some(to_idx) = after_pref.find(" to ") else {
                break;
            };
            let after_to = &after_pref[to_idx + 4..];
            let end_idx = [". ", ".\n", ".\r", "\n", "\r"]
                .into_iter()
                .filter_map(|sep| after_to.find(sep))
                .min()
                .unwrap_or(after_to.len());
            let raw_label = after_to[..end_idx].trim().trim_end_matches('.').trim();
            if let Some(info) = map_ui_model_selection_label(raw_label) {
                last_parsed = Some(info);
            }
            scan = &after_to[end_idx..];
        }
    }
    last_parsed
}

pub(super) const MODEL_TAIL_WINDOW_BYTES: u64 = 768 * 1024;
const MODEL_BACKSCAN_CHUNK_BYTES: u64 = 512 * 1024;
const MAX_MODEL_CACHE_ENTRIES: usize = 64;

fn is_tiered_fallback_model(model: &str) -> bool {
    model.to_ascii_lowercase().contains("-tiered-")
}

pub(super) fn sibling_annotation_path_with_home(
    transcript_path: &Path,
    home_dir: Option<&Path>,
) -> Option<PathBuf> {
    // Expected layout: <root>/brain/<cid>/.system_generated/logs/transcript.jsonl
    let logs_dir = transcript_path.parent()?;
    let sys_dir = logs_dir.parent()?;
    let cid_dir = sys_dir.parent()?;
    let cid = cid_dir.file_name()?.to_str()?.trim();
    if !crate::neon::NeonRoot::valid_id(cid) {
        return None;
    }
    let brain_dir = cid_dir.parent()?;
    if brain_dir.file_name()?.to_str()? != "brain" {
        return None;
    }
    let root_dir = brain_dir.parent()?;
    let lexical = root_dir.join("annotations").join(format!("{cid}.pbtxt"));
    if lexical.exists() {
        return Some(lexical);
    }
    // Windows NTFS Junction fallback: when `brain/` is redirected to another volume
    // while `annotations/` remains under `%USERPROFILE%\.gemini\antigravity\annotations`.
    if let Some(home) = home_dir {
        let fallback = home
            .join(".gemini")
            .join("antigravity")
            .join("annotations")
            .join(format!("{cid}.pbtxt"));
        if fallback.exists() {
            return Some(fallback);
        }
    }
    Some(lexical)
}

fn sibling_annotation_path(transcript_path: &Path) -> Option<PathBuf> {
    let home = crate::platform::paths::user_home_dir();
    sibling_annotation_path_with_home(transcript_path, home.as_deref())
}

/// Parse top-level `plan_execute:true` from Antigravity text-proto annotation
/// files while skipping quoted string values and nested `{...}` blocks so
/// `title:"plan_execute:true"` cannot spoof the flag.
pub(super) fn parse_annotation_plan_execute_str(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let mut i = 0usize;
    let mut brace_depth = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' {
                        i = (i + 2).min(bytes.len());
                    } else if bytes[i] == b'"' {
                        i += 1;
                        break;
                    } else {
                        i += 1;
                    }
                }
            }
            b'{' => {
                brace_depth += 1;
                i += 1;
            }
            b'}' => {
                brace_depth = brace_depth.saturating_sub(1);
                i += 1;
            }
            b if brace_depth == 0 && (b.is_ascii_alphabetic() || b == b'_') => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let ident = &raw[start..i];
                if ident == "plan_execute" {
                    let mut j = i;
                    while j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
                        j += 1;
                    }
                    if j < bytes.len() && bytes[j] == b':' {
                        j += 1;
                        while j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
                            j += 1;
                        }
                        if bytes[j..].starts_with(b"true") {
                            let end = j + 4;
                            let next_is_ident = bytes
                                .get(end)
                                .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_');
                            if !next_is_ident {
                                return true;
                            }
                        }
                    }
                }
            }
            _ => {
                i += 1;
            }
        }
    }
    false
}

const MAX_ANNOTATION_READ_BYTES: u64 = 64 * 1024;

fn read_annotation_plan_execute_with_sig(
    transcript_path: &Path,
) -> (Option<bool>, Option<(u64, Option<SystemTime>)>) {
    let Some(ann_path) = sibling_annotation_path(transcript_path) else {
        return (None, None);
    };
    let Ok(meta) = fs::metadata(&ann_path) else {
        return (None, None);
    };
    let sig = Some((meta.len(), meta.modified().ok()));
    let Ok(file) = File::open(&ann_path) else {
        return (None, None);
    };
    let mut buf = Vec::new();
    if file
        .take(MAX_ANNOTATION_READ_BYTES)
        .read_to_end(&mut buf)
        .is_err()
    {
        return (None, None);
    }
    let text = String::from_utf8_lossy(&buf);
    (Some(parse_annotation_plan_execute_str(&text)), sig)
}

#[derive(Clone, Debug)]
struct LargeTranscriptModelCacheEntry {
    len: u64,
    modified: Option<SystemTime>,
    head_64: [u8; 64],
    ann_sig: Option<(u64, Option<SystemTime>)>,
    result: Option<TranscriptModelObservation>,
}

static LARGE_TRANSCRIPT_MODEL_CACHE: OnceLock<
    Mutex<BTreeMap<PathBuf, LargeTranscriptModelCacheEntry>>,
> = OnceLock::new();

fn read_file_head_64(file: &mut File) -> Option<[u8; 64]> {
    let mut head = [0u8; 64];
    file.seek(SeekFrom::Start(0)).ok()?;
    let n = file.read(&mut head).ok()?;
    if n == 0 {
        return None;
    }
    Some(head)
}

pub(super) fn is_desktop_plan_execute_system_message(val: &Value) -> bool {
    if val["type"].as_str() != Some("SYSTEM_MESSAGE") {
        return false;
    }
    if !val["source"].as_str().is_none_or(|s| s == "SYSTEM") {
        return false;
    }
    let Some(content) = val["content"].as_str() else {
        return false;
    };
    content.contains("Plan mode is off: this turn runs on the execution model")
        || content.contains("Plan mode is on: this turn runs on the planning model")
}

pub(crate) fn is_desktop_planner_candidate(model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    lower.starts_with("gemini-4-neon")
        || lower.starts_with("gemini-neon")
        || lower.starts_with("gemini-4-carbon")
        || lower.starts_with("gemini-carbon")
}

pub(super) fn upgrade_desktop_orchestrator(
    info: TranscriptModelInfo,
    saw_plan_exec: bool,
) -> TranscriptModelInfo {
    if !saw_plan_exec || crate::neon::is_agy_orchestrator(&info.model) {
        return info;
    }
    let lower = info.model.to_ascii_lowercase();
    let eff = info.effort.or_else(|| extract_model_effort_suffix(&lower));
    if lower.starts_with("gemini-4-neon") || lower.starts_with("gemini-neon") {
        TranscriptModelInfo {
            model: crate::neon::MODEL.to_owned(),
            effort: eff,
        }
    } else if lower.starts_with("gemini-4-carbon") || lower.starts_with("gemini-carbon") {
        TranscriptModelInfo {
            model: crate::neon::CARBON_ORCHESTRATOR.to_owned(),
            effort: eff,
        }
    } else {
        TranscriptModelInfo {
            model: info.model,
            effort: eff,
        }
    }
}

/// Read the latest effective model, effort, and newest `USER_INPUT.created_at`
/// epoch from an Antigravity `transcript.jsonl` using a bounded 768 KiB tail
/// scan plus reverse chunked fallback for large files when
/// `<USER_SETTINGS_CHANGE>` ages past the tail.
///
/// Only `USER_INPUT` timestamps are recorded (never `SYSTEM_MESSAGE` or
/// `PLANNER_RESPONSE`) so background wakeups cannot masquerade as a newer user
/// model choice in last-writer-wins sync.
pub fn read_latest_transcript_model_observation(path: &Path) -> Option<TranscriptModelObservation> {
    let (ann_plan_exec, ann_sig) = read_annotation_plan_execute_with_sig(path);
    let mut file = File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    let len = meta.len();
    let modified = meta.modified().ok();
    let is_large = len > MODEL_TAIL_WINDOW_BYTES;
    let head_64 = if is_large {
        let h = read_file_head_64(&mut file)?;
        let cache = LARGE_TRANSCRIPT_MODEL_CACHE.get_or_init(|| Mutex::new(BTreeMap::new()));
        if let Ok(guard) = cache.lock()
            && let Some(entry) = guard.get(path)
            && entry.len == len
            && entry.modified == modified
            && entry.head_64 == h
            && entry.ann_sig == ann_sig
        {
            return entry.result.clone();
        }
        Some(h)
    } else {
        None
    };

    let start = len.saturating_sub(MODEL_TAIL_WINDOW_BYTES);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::new();
    Read::by_ref(&mut file)
        .take(MODEL_TAIL_WINDOW_BYTES)
        .read_to_end(&mut buf)
        .ok()?;
    let (mut carry, text) = if start > 0 {
        if let Some(idx) = buf.iter().position(|&b| b == b'\n') {
            (
                buf[..idx].to_vec(),
                String::from_utf8_lossy(&buf[idx + 1..]).into_owned(),
            )
        } else {
            (buf, String::new())
        }
    } else {
        (Vec::new(), String::from_utf8_lossy(&buf).into_owned())
    };

    let mut latest_planner_model: Option<String> = None;
    let mut nearest_orchestrator: Option<String> = None;
    let mut nearest_desktop_planner: Option<String> = None;
    let mut latest_settings: Option<(TranscriptModelInfo, bool /*after_latest_planner*/)> = None;
    let mut latest_settings_epoch: Option<i64> = None;
    let mut saw_latest_user_input = false;
    let mut last_user_input_epoch: Option<i64> = None;
    let mut saw_plan_exec_after_settings = false;

    for line in text.lines().rev() {
        let trimmed = line.trim();
        if trimmed.is_empty()
            || (!trimmed.contains("PLANNER_RESPONSE")
                && !trimmed.contains("USER_SETTINGS_CHANGE")
                && !trimmed.contains("Plan mode is ")
                && !(!saw_latest_user_input && trimmed.contains("\"USER_INPUT\"")))
        {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        match val["type"].as_str() {
            Some("PLANNER_RESPONSE") => {
                let model = val["model"]
                    .as_str()
                    .map(unquote_json_string)
                    .filter(|s| !s.is_empty());
                let Some(m) = model else {
                    continue;
                };
                if latest_planner_model.is_none() {
                    latest_planner_model = Some(m.clone());
                }
                if nearest_orchestrator.is_none() && crate::neon::is_agy_orchestrator(&m) {
                    nearest_orchestrator = Some(m.clone());
                }
                if nearest_desktop_planner.is_none() && is_desktop_planner_candidate(&m) {
                    nearest_desktop_planner = Some(m);
                }
            }
            Some("SYSTEM_MESSAGE") if latest_settings.is_none() => {
                if !saw_plan_exec_after_settings && is_desktop_plan_execute_system_message(&val) {
                    saw_plan_exec_after_settings = true;
                }
            }
            Some("USER_INPUT") => {
                let ui_epoch = val["created_at"]
                    .as_str()
                    .and_then(crate::daemon::quota::parse_iso8601_utc_epoch);
                if !saw_latest_user_input {
                    saw_latest_user_input = true;
                    last_user_input_epoch = ui_epoch;
                }
                if latest_settings.is_none()
                    && let Some(content) = val["content"].as_str()
                    && let Some(info) = parse_user_settings_model_selection(content)
                {
                    latest_settings = Some((info, latest_planner_model.is_none()));
                    latest_settings_epoch = ui_epoch;
                }
            }
            _ => {}
        }
        if let Some(ref latest) = latest_planner_model
            && latest_settings.is_some()
            && saw_latest_user_input
            && (!is_orchestrator_worker_model(latest) || nearest_orchestrator.is_some())
        {
            break;
        }
    }

    // Reverse chunked fallback when `<USER_SETTINGS_CHANGE>` or the Orchestrator planner
    // step aged out of the 768 KiB tail.
    if start > 0
        && latest_settings.is_none()
        && let Some(ref latest) = latest_planner_model
        && !crate::neon::is_agy_orchestrator(latest)
        && (is_gemini_plan_exec_family(latest)
            || is_orchestrator_exec_submodel(latest)
            || is_tiered_fallback_model(latest))
    {
        let mut cursor = start;
        while cursor > 0 && latest_settings.is_none() {
            let chunk_start = cursor.saturating_sub(MODEL_BACKSCAN_CHUNK_BYTES);
            let chunk_len = cursor - chunk_start;
            if file.seek(SeekFrom::Start(chunk_start)).is_err() {
                break;
            }
            let mut chunk = Vec::with_capacity(chunk_len as usize + carry.len());
            if Read::by_ref(&mut file)
                .take(chunk_len)
                .read_to_end(&mut chunk)
                .is_err()
            {
                break;
            }
            if !carry.is_empty() {
                chunk.extend_from_slice(&carry);
                carry.clear();
            }
            let inspect_slice: &[u8] = if chunk_start > 0 {
                if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                    carry = chunk[..pos].to_vec();
                    &chunk[pos + 1..]
                } else {
                    carry = chunk;
                    cursor = chunk_start;
                    continue;
                }
            } else {
                &chunk[..]
            };
            for raw_line in inspect_slice.split(|&b| b == b'\n').rev() {
                let line_str = String::from_utf8_lossy(raw_line);
                let trimmed = line_str.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let has_settings = trimmed.contains("USER_SETTINGS_CHANGE");
                let has_plan_mode =
                    !saw_plan_exec_after_settings && trimmed.contains("Plan mode is ");
                let has_user_input = !saw_latest_user_input && trimmed.contains("\"USER_INPUT\"");
                let has_planner = (nearest_orchestrator.is_none()
                    || nearest_desktop_planner.is_none())
                    && trimmed.contains("PLANNER_RESPONSE");
                if !has_settings && !has_plan_mode && !has_user_input && !has_planner {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                if has_planner
                    && val["type"].as_str() == Some("PLANNER_RESPONSE")
                    && let Some(m) = val["model"]
                        .as_str()
                        .map(unquote_json_string)
                        .filter(|s| !s.is_empty())
                {
                    if nearest_orchestrator.is_none() && crate::neon::is_agy_orchestrator(&m) {
                        nearest_orchestrator = Some(m.clone());
                    }
                    if nearest_desktop_planner.is_none() && is_desktop_planner_candidate(&m) {
                        nearest_desktop_planner = Some(m);
                    }
                }
                if has_plan_mode && is_desktop_plan_execute_system_message(&val) {
                    saw_plan_exec_after_settings = true;
                }
                if val["type"].as_str() == Some("USER_INPUT") {
                    let ui_epoch = val["created_at"]
                        .as_str()
                        .and_then(crate::daemon::quota::parse_iso8601_utc_epoch);
                    if !saw_latest_user_input {
                        saw_latest_user_input = true;
                        last_user_input_epoch = ui_epoch;
                    }
                    if has_settings
                        && let Some(content) = val["content"].as_str()
                        && let Some(info) = parse_user_settings_model_selection(content)
                    {
                        latest_settings = Some((info, false));
                        latest_settings_epoch = ui_epoch;
                        break;
                    }
                }
            }
            cursor = chunk_start;
        }
    }

    let effective_plan_exec = ann_plan_exec.unwrap_or(saw_plan_exec_after_settings);

    let resolved: Option<(TranscriptModelInfo, bool)> = if let Some((sel, true)) = latest_settings {
        Some((
            upgrade_desktop_orchestrator(sel, ann_plan_exec.unwrap_or(false)),
            true,
        ))
    } else if let Some(latest) = latest_planner_model {
        if crate::neon::is_agy_orchestrator(&latest) {
            Some((
                TranscriptModelInfo {
                    model: latest,
                    effort: None,
                },
                false,
            ))
        } else if is_orchestrator_worker_model(&latest) {
            let resolved = nearest_orchestrator
                .or_else(|| {
                    latest_settings.as_ref().and_then(|(s, _)| {
                        crate::neon::is_agy_orchestrator(&s.model).then(|| s.model.clone())
                    })
                })
                .unwrap_or_else(|| crate::neon::MODEL.to_owned());
            Some((
                TranscriptModelInfo {
                    model: resolved,
                    effort: None,
                },
                false,
            ))
        } else if let Some((sel, false)) = latest_settings
            && ((is_gemini_plan_exec_family(&latest)
                && (is_gemini_plan_exec_family(&sel.model)
                    || crate::neon::is_agy_orchestrator(&sel.model)))
                || is_tiered_fallback_model(&latest)
                || same_model_family(&sel.model, &latest))
        {
            Some((upgrade_desktop_orchestrator(sel, effective_plan_exec), true))
        } else if effective_plan_exec
            && (is_gemini_plan_exec_family(&latest) || is_orchestrator_exec_submodel(&latest))
        {
            let info = if let Some(orch) = nearest_orchestrator {
                TranscriptModelInfo {
                    model: orch,
                    effort: None,
                }
            } else if let Some(planner) = nearest_desktop_planner {
                let eff = extract_model_effort_suffix(&planner.to_ascii_lowercase());
                upgrade_desktop_orchestrator(
                    TranscriptModelInfo {
                        model: planner,
                        effort: eff,
                    },
                    true,
                )
            } else if is_orchestrator_exec_submodel(&latest) {
                TranscriptModelInfo {
                    model: crate::neon::MODEL.to_owned(),
                    effort: None,
                }
            } else {
                let eff = extract_model_effort_suffix(&latest.to_ascii_lowercase());
                upgrade_desktop_orchestrator(
                    TranscriptModelInfo {
                        model: latest,
                        effort: eff,
                    },
                    true,
                )
            };
            Some((info, false))
        } else {
            Some((
                TranscriptModelInfo {
                    effort: extract_model_effort_suffix(&latest.to_ascii_lowercase()),
                    model: latest,
                },
                false,
            ))
        }
    } else {
        None
    };

    let result = resolved.map(
        |(info, from_explicit_user_setting)| TranscriptModelObservation {
            info,
            last_user_input_epoch,
            from_explicit_user_setting,
            last_settings_change_epoch: from_explicit_user_setting
                .then_some(latest_settings_epoch)
                .flatten(),
        },
    );

    if let Some(h) = head_64 {
        let cache = LARGE_TRANSCRIPT_MODEL_CACHE.get_or_init(|| Mutex::new(BTreeMap::new()));
        if let Ok(mut guard) = cache.lock() {
            if guard.len() >= MAX_MODEL_CACHE_ENTRIES && !guard.contains_key(path) {
                guard.clear();
            }
            guard.insert(
                path.to_path_buf(),
                LargeTranscriptModelCacheEntry {
                    len,
                    modified,
                    head_64: h,
                    ann_sig,
                    result: result.clone(),
                },
            );
        }
    }

    result
}

/// Read the latest effective model and effort from an Antigravity
/// `transcript.jsonl` using a bounded 768 KiB tail scan plus reverse chunked
/// fallback for large files when `<USER_SETTINGS_CHANGE>` ages past the tail.
/// Recognizes both CLI `Orchestrator (Neon / Carbon)` / `gemini-flash-worker-*`
/// turns and desktop Plan/Execute Orchestrator sessions signaled by native
/// `SYSTEM_MESSAGE` (`Plan mode is off/on`) transitions after the latest
/// `<USER_SETTINGS_CHANGE>`, while preserving exact single-model labels when
/// no transition occurred.
pub fn read_latest_transcript_model_info(path: &Path) -> Option<TranscriptModelInfo> {
    read_latest_transcript_model_observation(path).map(|obs| obs.info)
}

/// Read the latest `model` recorded in an Antigravity `transcript.jsonl` using
/// a bounded tail scan. Never reads or exposes `thinking` content.
pub fn read_latest_transcript_model(path: &Path) -> Option<String> {
    read_latest_transcript_model_info(path).map(|info| info.model)
}

/// Output of a single incremental read pass over a JSONL transcript file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TranscriptPollBatch {
    pub(crate) lines: Vec<String>,
    pub(crate) offset: u64,
    pub(crate) bytes_read: u64,
    pub(crate) truncated: bool,
}

/// Reusable incremental tail reader for `transcript.jsonl`.
/// Handles file-size checks, truncation reset (`len < offset`), seeking, and
/// incomplete trailing-line buffering so multiple consumers can share one read.
#[derive(Clone, Debug)]
pub(crate) struct IncrementalTranscriptReader {
    path: PathBuf,
    offset: u64,
    partial: String,
}

impl IncrementalTranscriptReader {
    pub(crate) fn new(path: PathBuf, initial_offset: u64) -> Self {
        Self {
            path,
            offset: initial_offset,
            partial: String::new(),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    #[cfg(test)]
    pub(crate) fn partial(&self) -> &str {
        &self.partial
    }

    pub(crate) fn sync_offset(&mut self, offset: u64) {
        if offset != self.offset {
            self.offset = offset;
            self.partial.clear();
        }
    }

    pub(crate) fn poll(&mut self) -> TranscriptPollBatch {
        let mut batch = TranscriptPollBatch {
            offset: self.offset,
            ..TranscriptPollBatch::default()
        };
        let Ok(meta) = fs::metadata(&self.path) else {
            return batch;
        };
        let len = meta.len();
        if len < self.offset {
            self.offset = 0;
            self.partial.clear();
            batch.truncated = true;
            batch.offset = 0;
        }
        if len > self.offset
            && let Ok(mut file) = File::open(&self.path)
            && file.seek(SeekFrom::Start(self.offset)).is_ok()
        {
            let mut buf = Vec::new();
            if let Ok(read_n) = file.read_to_end(&mut buf)
                && read_n > 0
            {
                self.offset = self.offset.saturating_add(read_n as u64);
                batch.offset = self.offset;
                batch.bytes_read = read_n as u64;
                self.partial.push_str(&String::from_utf8_lossy(&buf));
            }
        }
        while let Some(nl) = self.partial.find('\n') {
            batch.lines.push(self.partial.drain(..=nl).collect());
        }
        batch
    }
}
