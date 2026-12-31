//! Canonical Intermediate Representation (`Canonical IR v1`) for high-fidelity
//! cross-engine switching and cross-node Teleport migration.
//!
//! Design invariants:
//! - **Zero runtime tax**: never accumulates background copies during normal chat;
//!   extracts on demand from native engine transcripts when `switch` or `teleport` runs.
//! - **Private storage only**: lives strictly under `<state_dir>/ir/<safe_actor_id>/`
//!   (`0700` dir / `0600` files), never inside an assistant's workspace (`cwd`).
//! - **Multi-hop anti-nesting**: strips previously injected handoff/teleport envelopes
//!   and merges new events chronologically into one deduplicated cold archive.
//! - **OTel GenAI + ACP aligned**: preserves identity/SOP contracts, decision/task
//!   ledgers, tool call summaries (`tool_name`, `args_digest`, `target_paths`, `exit_ok`),
//!   and full redacted NDJSON evidence searchable at 0 tokens via `batonbird ir`.
use super::{
    desktop_mirror::redact_mirror_text,
    engines::{
        ActiveEngine, HandoffMemoryStore, HandoffTurn, handoff::condense_handoff_user_prompt,
    },
    federation::auth::sha256_hex,
};
use crate::{
    i18n::Locale,
    lane_runtime::{Result, ensure_private_dir},
    live_trace::{now_epoch_secs, redact_and_clip},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const IR_SCHEMA_VERSION: u32 = 1;
pub const MAX_IR_EVENTS_PER_ACTOR: usize = 2_000;
pub const MAX_IR_NDJSON_BYTES: u64 = 10 * 1024 * 1024;
pub const MAX_IR_ACTOR_DIRS: usize = 64;
pub const IR_ARCHIVE_TTL_SECS: i64 = 30 * 24 * 3600;
const MAX_TRANSCRIPT_SCAN_BYTES: u64 = 64 * 1024 * 1024;
const MAX_IR_EVENT_TEXT_CHARS: usize = 4_000;
const MAX_IR_TOOL_ARGS_CHARS: usize = 240;
const MAX_IR_LEDGER_ENTRIES: usize = 24;
const MAX_IR_LINEAGE_HOPS: usize = 32;
const MAX_IR_HYDRATE_CONTRACT_CHARS: usize = 8_000;
const MAX_IR_HYDRATE_HOT_CHARS: usize = 16_000;
const MAX_IR_HYDRATE_RECENT_TURNS: usize = 12;
const GIT_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(1);

/// Explicit fidelity tier surfaced on `teleport plan`, `clone switch`, and receipts
/// so silent downgrades are impossible.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FidelityLevel {
    #[serde(rename = "L1")]
    L1NativeResume,
    #[serde(rename = "L2")]
    #[default]
    L2SemanticIr,
    #[serde(rename = "L3")]
    L3SummaryFallback,
}

impl FidelityLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::L1NativeResume => "L1",
            Self::L2SemanticIr => "L2",
            Self::L3SummaryFallback => "L3",
        }
    }

    pub fn requires_degraded_ack(self) -> bool {
        self == Self::L3SummaryFallback
    }

    pub fn badge(self, locale: Locale) -> &'static str {
        match (self, locale) {
            (Self::L1NativeResume, Locale::En) => "L1 Native Resume",
            (Self::L1NativeResume, Locale::ZhCn) => "L1 原生续跑",
            (Self::L2SemanticIr, Locale::En) => "L2 Semantic High-Fidelity IR",
            (Self::L2SemanticIr, Locale::ZhCn) => "L2 语义全保真 IR",
            (Self::L3SummaryFallback, Locale::En) => "L3 Degraded Summary Fallback",
            (Self::L3SummaryFallback, Locale::ZhCn) => "L3 摘要兜底降级",
        }
    }

    pub fn explanation(self, locale: Locale) -> &'static str {
        match (self, locale) {
            (Self::L1NativeResume, Locale::En) => {
                "Resumes the native engine session directly (same OS/account acceleration; Phase 2)."
            }
            (Self::L1NativeResume, Locale::ZhCn) => {
                "直接续跑原生引擎会话（同系统同账号加速层，Phase 2 挂载）。"
            }
            (Self::L2SemanticIr, Locale::En) => {
                "Starts a clean session on the target runtime hydrated from Canonical IR v1. Old desktop sidebar bubbles, vendor-encrypted reasoning tokens, and cloud KV cache are not carried, while memory, SOP, constraints, tool summaries, and full redacted history evidence remain intact."
            }
            (Self::L2SemanticIr, Locale::ZhCn) => {
                "目标端为干净新会话，不含旧桌面侧边栏历史气泡与厂商加密思维链/云端缓存，但记忆、SOP、约束契约、工具摘要与全量脱敏历史证据链完整保留。"
            }
            (Self::L3SummaryFallback, Locale::En) => {
                "WARNING: Source native transcript is missing or unreadable; falling back to brief/recent excerpts only. Explicit confirmation (--allow-degraded) is required."
            }
            (Self::L3SummaryFallback, Locale::ZhCn) => {
                "告警：源端缺失完整原始轨迹，只能以简介/近期摘录兜底降级；必须显式确认（--allow-degraded）才可继续跃迁。"
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IrEventKind {
    UserMessage,
    AssistantMessage,
    ToolSummary,
    Decision,
    SystemNote,
}

impl IrEventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UserMessage => "user_message",
            Self::AssistantMessage => "assistant_message",
            Self::ToolSummary => "tool_summary",
            Self::Decision => "decision",
            Self::SystemNote => "system_note",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "user" | "user_message" => Some(Self::UserMessage),
            "assistant" | "assistant_message" => Some(Self::AssistantMessage),
            "tool" | "tool_summary" => Some(Self::ToolSummary),
            "decision" => Some(Self::Decision),
            "system" | "system_note" => Some(Self::SystemNote),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IrEvent {
    pub seq: u64,
    pub event_id: String,
    pub epoch: i64,
    pub engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub kind: IrEventKind,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_ok: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IrLedgerEntry {
    pub seq: u64,
    pub epoch: i64,
    pub text: String,
    pub source_engine: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IrGitSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub head_commits: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dirty_files: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IrLineageHop {
    pub epoch: i64,
    pub from_node: String,
    pub to_node: String,
    pub from_engine: String,
    pub to_engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    pub fidelity: FidelityLevel,
    pub fencing_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalIrManifest {
    pub schema_version: u32,
    pub actor_id: String,
    pub display_name: String,
    pub owner_bot: String,
    pub trust_domain: String,
    pub source_node: String,
    pub source_engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    pub cwd_logical: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt_excerpt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_brief: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hard_rules: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<IrLedgerEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open_tasks: Vec<IrLedgerEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub facts: Vec<IrLedgerEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_git: Option<IrGitSnapshot>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub path_mappings: BTreeMap<String, String>,
    pub fidelity: FidelityLevel,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fidelity_notes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lineage: Vec<IrLineageHop>,
    pub total_events: usize,
    pub total_turns: usize,
    pub tool_calls: usize,
    pub merged_from_prior_ir: bool,
    pub stripped_handoff_envelopes: usize,
    pub updated_epoch: i64,
}

/// Safe directory component derived from an actor/clone ID (prevents traversal).
pub fn sanitize_ir_actor_id(actor_id: &str) -> String {
    let cleaned: String = actor_id
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(64)
        .collect();
    if cleaned.is_empty() {
        "actor".to_owned()
    } else {
        cleaned
    }
}

pub(crate) fn compute_ir_event_id(
    kind: IrEventKind,
    text: &str,
    tool_name: Option<&str>,
    target_paths: &[String],
) -> String {
    compute_ir_event_id_with_args(kind, text, tool_name, target_paths, None)
}

pub(crate) fn compute_ir_event_id_with_args(
    kind: IrEventKind,
    text: &str,
    tool_name: Option<&str>,
    target_paths: &[String],
    args_digest: Option<&str>,
) -> String {
    let norm_text: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut material = if let Some(args) = args_digest.filter(|s| !s.is_empty()) {
        format!(
            "{}|{}|{}|{}|{}",
            kind.as_str(),
            tool_name.unwrap_or(""),
            target_paths.join(","),
            args,
            norm_text
        )
    } else {
        format!(
            "{}|{}|{}|{}",
            kind.as_str(),
            tool_name.unwrap_or(""),
            target_paths.join(","),
            norm_text
        )
    };
    if material.len() > 8192 {
        let mut end = 8192;
        while end > 0 && !material.is_char_boundary(end) {
            end -= 1;
        }
        material.truncate(end);
    }
    sha256_hex(material.as_bytes())[..24].to_owned()
}

fn redact_ir_text(raw: &str, max_chars: usize) -> String {
    let home = crate::platform::paths::user_home_dir();
    let redacted = redact_mirror_text(raw, None, home.as_deref());
    redact_and_clip(redacted.trim(), None, max_chars)
}

const ENVELOPE_MARKERS: &[&str] = &[
    "[CROSS_ENGINE_HANDOFF",
    "[SESSION_HANDOFF",
    "[TELEPORT_HYDRATE",
    "[CANONICAL_IR_CONTEXT",
    "[CLONE_BRIEF]",
    "[HANDOFF_SUMMARY]",
    "[WORKSPACE_GIT_SNAPSHOT]",
    "[EARLIER_TIMELINE]",
    "[RECENT_TURNS]",
    "[HOT_WORKING_SET]",
    "[COLD_IR_ARCHIVE]",
    "[IDENTITY_CONTRACT]",
];

const TRAILING_PROMPT_MARKERS: &[&str] = &[
    "[CURRENT_MESSAGE]",
    "[当前消息]",
    "[Current Message]",
    "[/CROSS_ENGINE_HANDOFF]",
    "[/SESSION_HANDOFF]",
    "[/TELEPORT_HYDRATE]",
    "--- END HANDOFF ---",
    "--- END TELEPORT ---",
    "--- END CANONICAL IR ---",
];

/// Strip previously injected handoff/teleport envelopes from a user turn so
/// multi-hop switches/teleports (`Mac -> Win -> Mac`) never nest stale headers.
pub fn strip_injected_handoff_envelopes(raw: &str) -> (String, usize) {
    let mut text = raw.trim().to_owned();
    let mut stripped = 0usize;

    for _ in 0..8 {
        let trimmed = text.trim_start();
        if let Some(after) = trimmed.strip_prefix("<USER_REQUEST>") {
            text = after
                .split_once("</USER_REQUEST>")
                .map(|(b, _)| b)
                .unwrap_or(after)
                .trim()
                .to_owned();
            continue;
        }
        if let Some((before, _)) = trimmed.split_once("<ADDITIONAL_METADATA>") {
            text = before.trim().to_owned();
            continue;
        }
        let starts_with_envelope = ENVELOPE_MARKERS.iter().any(|m| trimmed.starts_with(m));
        if !starts_with_envelope {
            break;
        }
        stripped += 1;
        // Prefer an explicit end delimiter separating the injected envelope from the real prompt.
        let mut found_cut = None;
        for marker in TRAILING_PROMPT_MARKERS {
            if let Some(idx) = trimmed.find(marker) {
                let after = idx + marker.len();
                found_cut = match found_cut {
                    Some(prev) if prev <= after => Some(prev),
                    _ => Some(after),
                };
            }
        }
        if let Some(cut) = found_cut {
            text = trimmed[cut..].trim().to_owned();
            continue;
        }
        // Fallback: drop the leading bracketed block up to the next blank line if followed by
        // real user prose that doesn't itself start with another envelope header/bullet.
        let mut lines = trimmed.lines();
        let _ = lines.next();
        let mut kept = Vec::new();
        let mut in_body = false;
        for line in lines {
            let lt = line.trim();
            if !in_body {
                if lt.is_empty() {
                    continue;
                }
                if lt.starts_with('（')
                    || lt.starts_with('(')
                    || lt.starts_with("- ")
                    || lt.starts_with("  ")
                    || ENVELOPE_MARKERS.iter().any(|m| lt.starts_with(m))
                {
                    continue;
                }
                in_body = true;
            }
            kept.push(line);
        }
        text = kept.join("\n").trim().to_owned();
        if text.is_empty() {
            break;
        }
    }
    (text, stripped)
}

/// Tokenize a shell command while respecting single/double quotes, POSIX
/// line continuations (`\\\n`), escaped spaces outside quotes, and preserving
/// Windows backslash path separators (e.g. `D:\Work\My Project\app.py`).
fn tokenize_shell_command_words(cmd: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = cmd.chars().peekable();
    while let Some(ch) = chars.next() {
        if in_single {
            if ch == '\'' {
                in_single = false;
            } else {
                cur.push(ch);
            }
            continue;
        }
        if in_double {
            match ch {
                '"' => in_double = false,
                '\\' => match chars.peek().copied() {
                    Some('\n') => {
                        chars.next();
                    }
                    Some('\r') => {
                        chars.next();
                        if chars.peek() == Some(&'\n') {
                            chars.next();
                        }
                    }
                    Some(next @ ('"' | '\\' | '$' | '`')) => {
                        cur.push(next);
                        chars.next();
                    }
                    _ => cur.push('\\'),
                },
                _ => cur.push(ch),
            }
            continue;
        }
        match ch {
            '\'' => in_single = true,
            '"' => in_double = true,
            '\\' => match chars.peek().copied() {
                Some('\n') => {
                    chars.next();
                    if !cur.is_empty() {
                        tokens.push(std::mem::take(&mut cur));
                    }
                }
                Some('\r') => {
                    chars.next();
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    if !cur.is_empty() {
                        tokens.push(std::mem::take(&mut cur));
                    }
                }
                Some(next) if next.is_whitespace() || matches!(next, '\'' | '"') => {
                    cur.push(next);
                    chars.next();
                }
                _ => cur.push('\\'),
            },
            c if c.is_whitespace() => {
                if !cur.is_empty() {
                    tokens.push(std::mem::take(&mut cur));
                }
            }
            _ => cur.push(ch),
        }
    }
    if !cur.is_empty() {
        tokens.push(cur);
    }
    tokens
}

fn is_candidate_path_token(raw: &str) -> bool {
    if raw.len() < 3 || raw.len() > 240 {
        return false;
    }
    if raw.contains('\n') || raw.contains('\r') || raw.starts_with('-') {
        return false;
    }
    let lower = raw.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") || lower.starts_with("file://")
    {
        return false;
    }
    if raw.chars().all(|c| matches!(c, '\\' | '/' | '.')) {
        return false;
    }
    if raw.starts_with('(') && !raw.contains(":\\") && !raw.starts_with('/') {
        return false;
    }
    let has_windows_drive = raw.len() >= 3
        && raw.as_bytes()[0].is_ascii_alphabetic()
        && raw.as_bytes()[1] == b':'
        && matches!(raw.as_bytes()[2], b'\\' | b'/');
    has_windows_drive || raw.contains('/') || raw.contains('\\')
}

fn extract_paths_from_value(val: &Value) -> Vec<String> {
    let mut paths = BTreeSet::new();
    let keys = [
        "path",
        "Path",
        "file_path",
        "TargetFile",
        "cwd",
        "directory",
        "SearchPath",
        "AbsolutePath",
    ];
    if let Some(obj) = val.as_object() {
        for k in keys {
            if let Some(s) = obj.get(k).and_then(Value::as_str) {
                let trimmed = s.trim();
                if !trimmed.is_empty() && trimmed.len() <= 240 {
                    paths.insert(redact_ir_text(trimmed, 180));
                }
            }
        }
        if let Some(cmd) = obj
            .get("command")
            .or_else(|| obj.get("CommandLine"))
            .and_then(Value::as_str)
        {
            for tok in tokenize_shell_command_words(cmd) {
                if paths.len() >= 6 {
                    break;
                }
                let trimmed = tok
                    .trim_matches(|c: char| matches!(c, '\'' | '"' | ';' | ',' | '|' | '&'))
                    .trim_end_matches(|c: char| c == '\\' && tok.len() <= 2);
                let candidate = if let Some((lhs, rhs)) = trimmed.split_once('=')
                    && (lhs.starts_with('-')
                        || lhs.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
                {
                    rhs.trim_matches(|c: char| matches!(c, '\'' | '"'))
                } else {
                    trimmed
                };
                if is_candidate_path_token(candidate) {
                    paths.insert(redact_ir_text(candidate, 180));
                }
            }
        }
    }
    paths.into_iter().take(6).collect()
}

fn compact_tool_args_preview(raw: &str, max_chars: usize) -> String {
    let single_line: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    redact_ir_text(&single_line, max_chars)
}

#[allow(clippy::too_many_arguments)]
fn make_tool_summary_event(
    seq: u64,
    epoch: i64,
    engine: ActiveEngine,
    session_id: &str,
    tool_name: &str,
    args_val: Option<&Value>,
    args_raw: Option<&str>,
    exit_ok: Option<bool>,
) -> IrEvent {
    let name = tool_name.trim().chars().take(64).collect::<String>();
    let target_paths = args_val.map(extract_paths_from_value).unwrap_or_default();
    let args_digest = args_val
        .map(|v| redact_ir_text(&v.to_string(), MAX_IR_TOOL_ARGS_CHARS))
        .or_else(|| args_raw.map(|s| redact_ir_text(s, MAX_IR_TOOL_ARGS_CHARS)))
        .filter(|s| !s.is_empty());
    let status_tag = match exit_ok {
        Some(true) => "ok",
        Some(false) => "err",
        None => "call",
    };
    let text = if !target_paths.is_empty() {
        format!("{name}({}) [{status_tag}]", target_paths.join(", "))
    } else if let Some(ref digest) = args_digest {
        let preview = compact_tool_args_preview(digest, 120);
        if preview.is_empty() {
            format!("{name} [{status_tag}]")
        } else {
            format!("{name}({preview}) [{status_tag}]")
        }
    } else {
        format!("{name} [{status_tag}]")
    };
    let event_id = compute_ir_event_id_with_args(
        IrEventKind::ToolSummary,
        &text,
        Some(&name),
        &target_paths,
        args_digest.as_deref(),
    );
    IrEvent {
        seq,
        event_id,
        epoch,
        engine: engine.as_str().to_owned(),
        session_id: (!session_id.is_empty()).then(|| session_id.to_owned()),
        kind: IrEventKind::ToolSummary,
        text,
        tool_name: Some(name),
        args_digest,
        target_paths,
        exit_ok,
        attachments: Vec::new(),
    }
}

fn make_text_event(
    seq: u64,
    epoch: i64,
    engine: ActiveEngine,
    session_id: &str,
    kind: IrEventKind,
    text: &str,
) -> Option<IrEvent> {
    let clean = redact_ir_text(text, MAX_IR_EVENT_TEXT_CHARS);
    if clean.is_empty() {
        return None;
    }
    let event_id = compute_ir_event_id(kind, &clean, None, &[]);
    Some(IrEvent {
        seq,
        event_id,
        epoch,
        engine: engine.as_str().to_owned(),
        session_id: (!session_id.is_empty()).then(|| session_id.to_owned()),
        kind,
        text: clean,
        tool_name: None,
        args_digest: None,
        target_paths: Vec::new(),
        exit_ok: None,
        attachments: Vec::new(),
    })
}

fn open_bounded_tail_reader(path: &Path) -> Option<BufReader<File>> {
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let mut skipped = false;
    if len > MAX_TRANSCRIPT_SCAN_BYTES {
        let start = len - MAX_TRANSCRIPT_SCAN_BYTES;
        if file.seek(SeekFrom::Start(start)).is_ok() {
            skipped = true;
        }
    }
    let mut reader = BufReader::new(file);
    if skipped {
        let mut discard = String::new();
        let _ = reader.read_line(&mut discard);
    }
    Some(reader)
}

fn parse_epoch_from_value(val: &Value) -> i64 {
    for key in ["created_at", "timestamp"] {
        if let Some(s) = val.get(key).and_then(Value::as_str)
            && let Some(ep) = super::quota::parse_iso8601_utc_epoch(s)
        {
            return ep;
        }
        if let Some(n) = val.get(key).and_then(Value::as_i64) {
            return if n > 10_000_000_000 { n / 1000 } else { n };
        }
    }
    0
}

/// Extract Canonical IR events from an AGY `transcript.jsonl` on demand.
pub fn extract_agy_ir_events(path: &Path, session_id: &str) -> (Vec<IrEvent>, usize) {
    let Some(mut reader) = open_bounded_tail_reader(path) else {
        return (Vec::new(), 0);
    };
    let mut events = Vec::new();
    let mut stripped_total = 0usize;
    let mut seq = 1u64;
    let mut line = String::new();
    loop {
        line.clear();
        let Ok(n) = reader.read_line(&mut line) else {
            break;
        };
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty()
            || (!trimmed.contains("USER_INPUT")
                && !trimmed.contains("PLANNER_RESPONSE")
                && !trimmed.contains("GENERIC"))
        {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let epoch = parse_epoch_from_value(&val);
        match val.get("type").and_then(Value::as_str) {
            Some("USER_INPUT") => {
                if let Some(content) = val.get("content").and_then(Value::as_str) {
                    let (clean, stripped) = strip_injected_handoff_envelopes(content);
                    stripped_total += stripped;
                    let condensed = condense_handoff_user_prompt(&clean, MAX_IR_EVENT_TEXT_CHARS);
                    if let Some(ev) = make_text_event(
                        seq,
                        epoch,
                        ActiveEngine::Agy,
                        session_id,
                        IrEventKind::UserMessage,
                        &condensed,
                    ) {
                        seq += 1;
                        events.push(ev);
                    }
                }
            }
            Some("PLANNER_RESPONSE") => {
                if let Some(calls) = val.get("tool_calls").and_then(Value::as_array) {
                    for tc in calls {
                        let name = tc
                            .get("name")
                            .or_else(|| tc.get("tool"))
                            .and_then(Value::as_str)
                            .unwrap_or("tool");
                        let args_val = tc.get("args").or_else(|| tc.get("arguments"));
                        events.push(make_tool_summary_event(
                            seq,
                            epoch,
                            ActiveEngine::Agy,
                            session_id,
                            name,
                            args_val,
                            None,
                            None,
                        ));
                        seq += 1;
                    }
                }
                let done = val.get("status").and_then(Value::as_str) == Some("DONE");
                let no_tools = val
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .is_none_or(Vec::is_empty);
                if done
                    && no_tools
                    && let Some(content) = val.get("content").and_then(Value::as_str)
                    && let Some(ev) = make_text_event(
                        seq,
                        epoch,
                        ActiveEngine::Agy,
                        session_id,
                        IrEventKind::AssistantMessage,
                        content,
                    )
                {
                    seq += 1;
                    events.push(ev);
                }
            }
            Some("GENERIC") => {
                let status = val.get("status").and_then(Value::as_str).unwrap_or("");
                if !status.is_empty() && status != "RUNNING" {
                    let ok = if status == "ERROR" || status == "FAILED" {
                        Some(false)
                    } else if status == "DONE" {
                        Some(true)
                    } else {
                        None
                    };
                    if let Some(content) = val.get("content").and_then(Value::as_str)
                        && let Some(first) = content.lines().next()
                        && let Some(ev) = make_tool_summary_event_from_text(
                            seq,
                            epoch,
                            ActiveEngine::Agy,
                            session_id,
                            first,
                            ok,
                        )
                    {
                        seq += 1;
                        events.push(ev);
                    }
                }
            }
            _ => {}
        }
    }
    (trim_events(events), stripped_total)
}

fn make_tool_summary_event_from_text(
    seq: u64,
    epoch: i64,
    engine: ActiveEngine,
    session_id: &str,
    line: &str,
    exit_ok: Option<bool>,
) -> Option<IrEvent> {
    let clean = redact_ir_text(line, MAX_IR_TOOL_ARGS_CHARS);
    if clean.is_empty() {
        return None;
    }
    let name = clean
        .split([' ', ':', '('])
        .next()
        .unwrap_or("step")
        .chars()
        .take(48)
        .collect::<String>();
    let event_id = compute_ir_event_id(IrEventKind::ToolSummary, &clean, Some(&name), &[]);
    Some(IrEvent {
        seq,
        event_id,
        epoch,
        engine: engine.as_str().to_owned(),
        session_id: (!session_id.is_empty()).then(|| session_id.to_owned()),
        kind: IrEventKind::ToolSummary,
        text: clean,
        tool_name: Some(name),
        args_digest: None,
        target_paths: Vec::new(),
        exit_ok,
        attachments: Vec::new(),
    })
}

fn is_codex_injected_context(text: &str) -> bool {
    let t = text.trim_start();
    t.starts_with("# AGENTS.md instructions")
        || t.starts_with("<environment_context>")
        || t.starts_with("<heartbeat>")
        || t.starts_with("<permissions")
        || t.starts_with("<command_sessions>")
        || t.starts_with("<turn_aborted>")
}

fn quote_shell_arg_for_ir(s: &str) -> String {
    if s.chars().any(|c| c.is_whitespace()) {
        format!("\"{}\"", s.replace('"', "\\\""))
    } else {
        s.to_owned()
    }
}

fn join_text_parts(arr: &[Value]) -> String {
    let mut parts = Vec::new();
    for item in arr {
        if let Some(s) = item.get("text").and_then(Value::as_str)
            && !s.trim().is_empty()
        {
            parts.push(s.trim());
        }
    }
    parts.join("\n")
}

/// Extract Canonical IR events from a Codex `rollout-*.jsonl` on demand.
pub fn extract_codex_ir_events(path: &Path, session_id: &str) -> (Vec<IrEvent>, usize) {
    let Some(mut reader) = open_bounded_tail_reader(path) else {
        return (Vec::new(), 0);
    };
    let mut events = Vec::new();
    let mut stripped_total = 0usize;
    let mut seq = 1u64;
    let mut pending_assistant: Option<(i64, String)> = None;
    let mut line = String::new();
    loop {
        line.clear();
        let Ok(n) = reader.read_line(&mut line) else {
            break;
        };
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !trimmed.contains("UserMessage")
            && !trimmed.contains("task_complete")
            && !trimmed.contains("response_item")
            && !trimmed.contains("\"compacted\"")
            && !trimmed.contains("CommandExecution")
            && !trimmed.contains("FileChange")
        {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let epoch = parse_epoch_from_value(&val);
        match val.get("type").and_then(Value::as_str) {
            Some("compacted") => {
                if let Some(msg) = val
                    .pointer("/payload/message")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    && let Some(ev) = make_text_event(
                        seq,
                        epoch,
                        ActiveEngine::Codex,
                        session_id,
                        IrEventKind::SystemNote,
                        msg,
                    )
                {
                    seq += 1;
                    events.push(ev);
                }
                if let Some(rh) = val
                    .pointer("/payload/replacement_history")
                    .and_then(Value::as_array)
                {
                    for item in rh {
                        match item.get("type").and_then(Value::as_str) {
                            Some("message") => {
                                let role = item.get("role").and_then(Value::as_str).unwrap_or("");
                                let Some(arr) = item.get("content").and_then(Value::as_array)
                                else {
                                    continue;
                                };
                                let raw = join_text_parts(arr);
                                if raw.is_empty() || is_codex_injected_context(&raw) {
                                    continue;
                                }
                                if role == "user" {
                                    let (clean, stripped) = strip_injected_handoff_envelopes(&raw);
                                    stripped_total += stripped;
                                    let condensed = condense_handoff_user_prompt(
                                        &clean,
                                        MAX_IR_EVENT_TEXT_CHARS,
                                    );
                                    if let Some(ev) = make_text_event(
                                        seq,
                                        epoch,
                                        ActiveEngine::Codex,
                                        session_id,
                                        IrEventKind::UserMessage,
                                        &condensed,
                                    ) {
                                        seq += 1;
                                        events.push(ev);
                                    }
                                } else if role == "assistant"
                                    && let Some(ev) = make_text_event(
                                        seq,
                                        epoch,
                                        ActiveEngine::Codex,
                                        session_id,
                                        IrEventKind::AssistantMessage,
                                        &raw,
                                    )
                                {
                                    seq += 1;
                                    events.push(ev);
                                }
                            }
                            Some("custom_tool_call" | "function_call") => {
                                let name =
                                    item.get("name").and_then(Value::as_str).unwrap_or("tool");
                                let args_str = item
                                    .get("input")
                                    .or_else(|| item.get("arguments"))
                                    .and_then(Value::as_str);
                                let args_val =
                                    args_str.and_then(|s| serde_json::from_str::<Value>(s).ok());
                                events.push(make_tool_summary_event(
                                    seq,
                                    epoch,
                                    ActiveEngine::Codex,
                                    session_id,
                                    name,
                                    args_val.as_ref(),
                                    args_str,
                                    None,
                                ));
                                seq += 1;
                            }
                            _ => {}
                        }
                    }
                }
            }
            Some("event_msg") => {
                let pt = val
                    .pointer("/payload/type")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if pt == "item_completed" {
                    let item_type = val
                        .pointer("/payload/item/type")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if item_type == "UserMessage"
                        && let Some(arr) = val
                            .pointer("/payload/item/content")
                            .and_then(Value::as_array)
                    {
                        let raw = join_text_parts(arr);
                        if !raw.is_empty() && !is_codex_injected_context(&raw) {
                            if let Some((ae, at)) = pending_assistant.take()
                                && let Some(ev) = make_text_event(
                                    seq,
                                    ae,
                                    ActiveEngine::Codex,
                                    session_id,
                                    IrEventKind::AssistantMessage,
                                    &at,
                                )
                            {
                                seq += 1;
                                events.push(ev);
                            }
                            let (clean, stripped) = strip_injected_handoff_envelopes(&raw);
                            stripped_total += stripped;
                            let condensed =
                                condense_handoff_user_prompt(&clean, MAX_IR_EVENT_TEXT_CHARS);
                            if let Some(ev) = make_text_event(
                                seq,
                                epoch,
                                ActiveEngine::Codex,
                                session_id,
                                IrEventKind::UserMessage,
                                &condensed,
                            ) {
                                seq += 1;
                                events.push(ev);
                            }
                        }
                    } else if item_type == "CommandExecution" {
                        let cmd_str = match val.pointer("/payload/item/command") {
                            Some(Value::Array(arr)) => arr
                                .iter()
                                .filter_map(Value::as_str)
                                .map(quote_shell_arg_for_ir)
                                .collect::<Vec<_>>()
                                .join(" "),
                            Some(Value::String(s)) => s.clone(),
                            _ => String::new(),
                        };
                        let cwd_opt = val
                            .pointer("/payload/item/cwd")
                            .and_then(Value::as_str)
                            .map(|s| s.strip_prefix("file://").unwrap_or(s));
                        let exit_ok = val
                            .pointer("/payload/item/exit_code")
                            .and_then(Value::as_i64)
                            .map(|c| c == 0);
                        let mut args_obj = serde_json::Map::new();
                        if !cmd_str.is_empty() {
                            args_obj.insert("command".to_owned(), Value::String(cmd_str));
                        }
                        if let Some(cwd) = cwd_opt {
                            args_obj.insert("cwd".to_owned(), Value::String(cwd.to_owned()));
                        }
                        let args_val = Value::Object(args_obj);
                        events.push(make_tool_summary_event(
                            seq,
                            epoch,
                            ActiveEngine::Codex,
                            session_id,
                            "CommandExecution",
                            Some(&args_val),
                            None,
                            exit_ok,
                        ));
                        seq += 1;
                    } else if item_type == "FileChange" {
                        let mut target_paths = Vec::new();
                        if let Some(obj) = val
                            .pointer("/payload/item/changes")
                            .and_then(Value::as_object)
                        {
                            for k in obj.keys().take(6) {
                                target_paths.push(redact_ir_text(k, 180));
                            }
                        }
                        let text = if target_paths.is_empty() {
                            "FileChange [ok]".to_owned()
                        } else {
                            format!("FileChange({}) [ok]", target_paths.join(", "))
                        };
                        let event_id = compute_ir_event_id(
                            IrEventKind::ToolSummary,
                            &text,
                            Some("FileChange"),
                            &target_paths,
                        );
                        events.push(IrEvent {
                            seq,
                            event_id,
                            epoch,
                            engine: ActiveEngine::Codex.as_str().to_owned(),
                            session_id: (!session_id.is_empty()).then(|| session_id.to_owned()),
                            kind: IrEventKind::ToolSummary,
                            text,
                            tool_name: Some("FileChange".to_owned()),
                            args_digest: None,
                            target_paths,
                            exit_ok: Some(true),
                            attachments: Vec::new(),
                        });
                        seq += 1;
                    }
                } else if pt == "task_complete"
                    && let Some(msg) = val
                        .pointer("/payload/last_agent_message")
                        .and_then(Value::as_str)
                {
                    pending_assistant = None;
                    if let Some(ev) = make_text_event(
                        seq,
                        epoch,
                        ActiveEngine::Codex,
                        session_id,
                        IrEventKind::AssistantMessage,
                        msg,
                    ) {
                        seq += 1;
                        events.push(ev);
                    }
                }
            }
            Some("response_item") => {
                let pt = val
                    .pointer("/payload/type")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                match pt {
                    "message" => {
                        if val.pointer("/payload/role").and_then(Value::as_str) == Some("assistant")
                            && val.pointer("/payload/status").and_then(Value::as_str)
                                == Some("completed")
                            && let Some(arr) =
                                val.pointer("/payload/content").and_then(Value::as_array)
                        {
                            let txt = join_text_parts(arr);
                            if !txt.is_empty() {
                                pending_assistant = Some((epoch, txt));
                            }
                        }
                    }
                    "custom_tool_call" | "function_call" => {
                        let name = val
                            .pointer("/payload/name")
                            .and_then(Value::as_str)
                            .unwrap_or("tool");
                        let args_str = val
                            .pointer("/payload/input")
                            .or_else(|| val.pointer("/payload/arguments"))
                            .and_then(Value::as_str);
                        let args_val = args_str.and_then(|s| serde_json::from_str::<Value>(s).ok());
                        events.push(make_tool_summary_event(
                            seq,
                            epoch,
                            ActiveEngine::Codex,
                            session_id,
                            name,
                            args_val.as_ref(),
                            args_str,
                            None,
                        ));
                        seq += 1;
                    }
                    "custom_tool_call_output" | "function_call_output" => {
                        let is_err = val
                            .pointer("/payload/output")
                            .and_then(Value::as_str)
                            .is_some_and(|s| {
                                s.contains("\"exit_code\":1")
                                    || s.contains("Process exited with code 1")
                            });
                        if let Some(last) = events
                            .iter_mut()
                            .rev()
                            .find(|e| e.kind == IrEventKind::ToolSummary && e.exit_ok.is_none())
                        {
                            last.exit_ok = Some(!is_err);
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    if let Some((ae, at)) = pending_assistant.take()
        && let Some(ev) = make_text_event(
            seq,
            ae,
            ActiveEngine::Codex,
            session_id,
            IrEventKind::AssistantMessage,
            &at,
        )
    {
        events.push(ev);
    }
    (trim_events(events), stripped_total)
}

fn percent_encode_cwd_for_grok(cwd: &Path) -> String {
    let raw = cwd.to_string_lossy();
    let mut out = String::with_capacity(raw.len() * 2);
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Resolve a Grok Build session transcript (`updates.jsonl` preferred, `chat_history.jsonl` fallback).
pub fn resolve_grok_session_transcript_path(
    session_id: &str,
    cwd: Option<&Path>,
) -> Option<PathBuf> {
    let sid = session_id.trim();
    if sid.is_empty()
        || sid
            .chars()
            .any(|c| matches!(c, '/' | '\\') || c.is_control())
        || sid.contains("..")
    {
        return None;
    }
    let home = crate::platform::paths::user_home_dir()?;
    let sessions_root = home.join(".grok").join("sessions");
    if let Some(c) = cwd {
        let dir = sessions_root.join(percent_encode_cwd_for_grok(c)).join(sid);
        for name in ["updates.jsonl", "chat_history.jsonl"] {
            let p = dir.join(name);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    // Bounded fallback scan when cwd moved or was omitted.
    let entries = fs::read_dir(&sessions_root).ok()?;
    for (idx, ent) in entries.flatten().enumerate() {
        if idx >= 128 {
            break;
        }
        let dir = ent.path().join(sid);
        for name in ["updates.jsonl", "chat_history.jsonl"] {
            let p = dir.join(name);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

/// Extract Canonical IR events from a Grok `updates.jsonl` (ACP events) or `chat_history.jsonl`.
pub fn extract_grok_ir_events(path: &Path, session_id: &str) -> (Vec<IrEvent>, usize) {
    let Some(mut reader) = open_bounded_tail_reader(path) else {
        return (Vec::new(), 0);
    };
    let mut events = Vec::new();
    let mut stripped_total = 0usize;
    let mut seq = 1u64;
    let mut user_buf = String::new();
    let mut user_epoch = 0i64;
    let mut agent_buf = String::new();
    let mut agent_epoch = 0i64;
    let mut line = String::new();

    let flush_user = |events: &mut Vec<IrEvent>,
                      seq: &mut u64,
                      stripped_total: &mut usize,
                      buf: &mut String,
                      epoch: i64| {
        if buf.trim().is_empty() {
            buf.clear();
            return;
        }
        let raw = std::mem::take(buf);
        let (clean, stripped) = strip_injected_handoff_envelopes(&raw);
        *stripped_total += stripped;
        let condensed = condense_handoff_user_prompt(&clean, MAX_IR_EVENT_TEXT_CHARS);
        if let Some(ev) = make_text_event(
            *seq,
            epoch,
            ActiveEngine::Grok,
            session_id,
            IrEventKind::UserMessage,
            &condensed,
        ) {
            *seq += 1;
            events.push(ev);
        }
    };
    let flush_agent = |events: &mut Vec<IrEvent>, seq: &mut u64, buf: &mut String, epoch: i64| {
        if buf.trim().is_empty() {
            buf.clear();
            return;
        }
        let raw = std::mem::take(buf);
        if let Some(ev) = make_text_event(
            *seq,
            epoch,
            ActiveEngine::Grok,
            session_id,
            IrEventKind::AssistantMessage,
            &raw,
        ) {
            *seq += 1;
            events.push(ev);
        }
    };

    loop {
        line.clear();
        let Ok(n) = reader.read_line(&mut line) else {
            break;
        };
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let epoch = parse_epoch_from_value(&val);

        // ACP `updates.jsonl` format (`session/update`).
        if let Some(upd) = val.pointer("/params/update")
            && let Some(kind) = upd.get("sessionUpdate").and_then(Value::as_str)
        {
            match kind {
                "user_message_chunk" => {
                    flush_agent(&mut events, &mut seq, &mut agent_buf, agent_epoch);
                    if let Some(txt) = upd.pointer("/content/text").and_then(Value::as_str) {
                        if user_buf.is_empty() {
                            user_epoch = epoch;
                        }
                        user_buf.push_str(txt);
                    }
                }
                "agent_message_chunk" => {
                    flush_user(
                        &mut events,
                        &mut seq,
                        &mut stripped_total,
                        &mut user_buf,
                        user_epoch,
                    );
                    if let Some(txt) = upd.pointer("/content/text").and_then(Value::as_str) {
                        if agent_buf.is_empty() {
                            agent_epoch = epoch;
                        }
                        agent_buf.push_str(txt);
                    }
                }
                "tool_call" => {
                    flush_user(
                        &mut events,
                        &mut seq,
                        &mut stripped_total,
                        &mut user_buf,
                        user_epoch,
                    );
                    flush_agent(&mut events, &mut seq, &mut agent_buf, agent_epoch);
                    let name = upd
                        .get("title")
                        .or_else(|| upd.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("tool");
                    let args_val = upd.get("rawInput");
                    events.push(make_tool_summary_event(
                        seq,
                        epoch,
                        ActiveEngine::Grok,
                        session_id,
                        name,
                        args_val,
                        None,
                        None,
                    ));
                    seq += 1;
                }
                "tool_call_update" => {
                    let status = upd.get("status").and_then(Value::as_str).unwrap_or("");
                    if matches!(status, "completed" | "failed" | "error") {
                        let ok = status == "completed";
                        if let Some(last) = events
                            .iter_mut()
                            .rev()
                            .find(|e| e.kind == IrEventKind::ToolSummary && e.exit_ok.is_none())
                        {
                            last.exit_ok = Some(ok);
                        }
                    }
                }
                _ => {}
            }
            continue;
        }

        // Fallback `chat_history.jsonl` role/content format.
        if let Some(role) = val.get("role").and_then(Value::as_str) {
            let text = val
                .get("content")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| {
                    val.get("content")
                        .and_then(Value::as_array)
                        .map(|a| join_text_parts(a))
                })
                .unwrap_or_default();
            if text.trim().is_empty() {
                continue;
            }
            match role {
                "user" => {
                    let (clean, stripped) = strip_injected_handoff_envelopes(&text);
                    stripped_total += stripped;
                    let condensed = condense_handoff_user_prompt(&clean, MAX_IR_EVENT_TEXT_CHARS);
                    if let Some(ev) = make_text_event(
                        seq,
                        epoch,
                        ActiveEngine::Grok,
                        session_id,
                        IrEventKind::UserMessage,
                        &condensed,
                    ) {
                        seq += 1;
                        events.push(ev);
                    }
                }
                "assistant" => {
                    if let Some(ev) = make_text_event(
                        seq,
                        epoch,
                        ActiveEngine::Grok,
                        session_id,
                        IrEventKind::AssistantMessage,
                        &text,
                    ) {
                        seq += 1;
                        events.push(ev);
                    }
                }
                _ => {}
            }
        }
    }
    flush_user(
        &mut events,
        &mut seq,
        &mut stripped_total,
        &mut user_buf,
        user_epoch,
    );
    flush_agent(&mut events, &mut seq, &mut agent_buf, agent_epoch);
    (trim_events(events), stripped_total)
}

/// Convert bounded `HandoffTurn` excerpts into IR events when native logs are absent (`L3`).
pub fn events_from_handoff_turns(turns: &[HandoffTurn], session_id: Option<&str>) -> Vec<IrEvent> {
    events_from_handoff_turns_counted(turns, session_id).0
}

fn events_from_handoff_turns_counted(
    turns: &[HandoffTurn],
    session_id: Option<&str>,
) -> (Vec<IrEvent>, usize) {
    let mut out = Vec::new();
    let mut stripped_total = 0usize;
    let mut seq = 1u64;
    let sid = session_id.unwrap_or("");
    for t in turns {
        let (clean_u, stripped) = strip_injected_handoff_envelopes(&t.user_excerpt);
        stripped_total += stripped;
        if let Some(ev) = make_text_event(
            seq,
            t.epoch,
            t.engine,
            sid,
            IrEventKind::UserMessage,
            &clean_u,
        ) {
            seq += 1;
            out.push(ev);
        }
        if let Some(ev) = make_text_event(
            seq,
            t.epoch,
            t.engine,
            sid,
            IrEventKind::AssistantMessage,
            &t.reply_excerpt,
        ) {
            seq += 1;
            out.push(ev);
        }
    }
    (trim_events(out), stripped_total)
}

fn trim_events(mut events: Vec<IrEvent>) -> Vec<IrEvent> {
    if events.len() > MAX_IR_EVENTS_PER_ACTOR {
        let mut excess = events.len() - MAX_IR_EVENTS_PER_ACTOR;
        let mut keep = Vec::with_capacity(MAX_IR_EVENTS_PER_ACTOR);
        for ev in events {
            if excess > 0 && ev.kind == IrEventKind::ToolSummary {
                excess -= 1;
                continue;
            }
            keep.push(ev);
        }
        if keep.len() > MAX_IR_EVENTS_PER_ACTOR {
            let drop_n = keep.len() - MAX_IR_EVENTS_PER_ACTOR;
            keep.drain(..drop_n);
        }
        events = keep;
    }
    for (idx, ev) in events.iter_mut().enumerate() {
        ev.seq = (idx + 1) as u64;
    }
    events
}

/// Merge prior cold IR events with newly extracted events chronologically,
/// deduplicating by deterministic `event_id` so multi-hop switches never bloat.
pub fn merge_ir_events(prior: Vec<IrEvent>, fresh: Vec<IrEvent>) -> Vec<IrEvent> {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut merged = Vec::with_capacity(prior.len() + fresh.len());
    for ev in prior.into_iter().chain(fresh) {
        if seen.insert(ev.event_id.clone()) {
            merged.push(ev);
        }
    }
    trim_events(merged)
}

/// Deterministic zero-LLM extraction of decisions, open tasks, and key facts.
pub fn extract_ledger_from_events(
    events: &[IrEvent],
) -> (Vec<IrLedgerEntry>, Vec<IrLedgerEntry>, Vec<IrLedgerEntry>) {
    let mut decisions = Vec::new();
    let mut open_tasks = Vec::new();
    let mut facts = Vec::new();
    let mut seen_d = BTreeSet::new();
    let mut seen_t = BTreeSet::new();
    let mut seen_f = BTreeSet::new();

    for ev in events.iter().rev() {
        if !matches!(
            ev.kind,
            IrEventKind::UserMessage | IrEventKind::AssistantMessage | IrEventKind::Decision
        ) {
            continue;
        }
        for line in ev.text.lines() {
            let trimmed = line.trim().trim_start_matches(['-', '*', '•', ' ']);
            if trimmed.len() < 8 || trimmed.len() > 240 {
                continue;
            }
            let lower = trimmed.to_ascii_lowercase();
            let push_unique =
                |target: &mut Vec<IrLedgerEntry>, seen: &mut BTreeSet<String>, text: &str| {
                    if target.len() >= MAX_IR_LEDGER_ENTRIES {
                        return;
                    }
                    let key = text.to_ascii_lowercase();
                    if seen.insert(key) {
                        target.push(IrLedgerEntry {
                            seq: ev.seq,
                            epoch: ev.epoch,
                            text: redact_ir_text(text, 200),
                            source_engine: ev.engine.clone(),
                        });
                    }
                };
            if ev.kind == IrEventKind::Decision
                || lower.contains("decided")
                || lower.contains("approved")
                || lower.contains("confirmed")
                || trimmed.contains("拍板")
                || trimmed.contains("定案")
                || trimmed.contains("确认方案")
            {
                push_unique(&mut decisions, &mut seen_d, trimmed);
            } else if trimmed.starts_with("[ ]")
                || lower.starts_with("todo:")
                || lower.starts_with("next:")
                || trimmed.contains("待办")
                || trimmed.contains("下一步")
                || trimmed.contains("尚未完成")
            {
                push_unique(&mut open_tasks, &mut seen_t, trimmed);
            } else if lower.contains("sha-256")
                || lower.contains("commit ")
                || lower.contains("branch ")
                || trimmed.contains("硬约束")
                || trimmed.contains("严禁")
            {
                push_unique(&mut facts, &mut seen_f, trimmed);
            }
        }
        if decisions.len() >= MAX_IR_LEDGER_ENTRIES
            && open_tasks.len() >= MAX_IR_LEDGER_ENTRIES
            && facts.len() >= MAX_IR_LEDGER_ENTRIES
        {
            break;
        }
    }
    decisions.reverse();
    open_tasks.reverse();
    facts.reverse();
    (decisions, open_tasks, facts)
}

fn run_git_short(cwd: &Path, args: &[&str]) -> Option<String> {
    if !cwd.is_dir() {
        return None;
    }
    let mut child = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + GIT_SNAPSHOT_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                thread::sleep(Duration::from_millis(20));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    };
    if !status.success() {
        return None;
    }
    let mut buf = Vec::new();
    let mut stdout = child.stdout.take()?;
    let _ = stdout.by_ref().take(16_384).read_to_end(&mut buf);
    let text = String::from_utf8_lossy(&buf).trim_end().to_owned();
    (!text.is_empty()).then_some(text)
}

pub fn capture_git_snapshot(cwd: &Path) -> Option<IrGitSnapshot> {
    if run_git_short(cwd, &["rev-parse", "--is-inside-work-tree"])?.trim() != "true" {
        return None;
    }
    let branch =
        run_git_short(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]).map(|s| s.trim().to_owned());
    let head_commits = run_git_short(cwd, &["log", "--oneline", "-n", "5"])
        .map(|s| s.lines().take(5).map(str::to_owned).collect())
        .unwrap_or_default();
    let dirty_files = run_git_short(cwd, &["status", "--short"])
        .map(|s| s.lines().take(20).map(str::to_owned).collect())
        .unwrap_or_default();
    Some(IrGitSnapshot {
        branch,
        head_commits,
        dirty_files,
    })
}

pub struct IrBuildInput<'a> {
    pub state_dir: &'a Path,
    pub actor_id: &'a str,
    pub display_name: &'a str,
    pub owner_bot: &'a str,
    pub trust_domain: &'a str,
    pub source_node: &'a str,
    pub source_engine: ActiveEngine,
    pub source_session_id: Option<&'a str>,
    pub target_engine: ActiveEngine,
    pub target_node: &'a str,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub transport: Option<&'a str>,
    pub cwd: &'a Path,
    pub codex_home: Option<&'a Path>,
    pub system_prompt_file: Option<&'a Path>,
    pub initial_brief: Option<&'a str>,
    pub fencing_epoch: u64,
    pub restricted_or_sandbox: bool,
    pub explicit_transcript: Option<&'a Path>,
}

/// On-demand extraction, merge with any existing cold IR, and private persistence.
pub fn build_and_persist_canonical_ir(
    input: &IrBuildInput<'_>,
) -> Result<(CanonicalIrManifest, Vec<IrEvent>)> {
    let prior_manifest = IrStore::load_manifest(input.state_dir, input.actor_id);
    let prior_events = IrStore::load_events(input.state_dir, input.actor_id);
    let merged_from_prior_ir = !prior_events.is_empty();

    let sid = input.source_session_id.unwrap_or("");
    let transcript_path = input
        .explicit_transcript
        .map(PathBuf::from)
        .filter(|p| p.is_file())
        .or_else(|| {
            if sid.is_empty() {
                None
            } else {
                input
                    .source_engine
                    .adapter()
                    .resolve_native_transcript_path(sid, Some(input.cwd), input.codex_home)
            }
        });

    let mut fidelity_notes = Vec::new();
    let (fresh_events, stripped_count, fidelity) = if let Some(ref tp) = transcript_path {
        let (evs, stripped) = input
            .source_engine
            .adapter()
            .extract_native_ir_events(tp, sid);
        if !evs.is_empty() {
            fidelity_notes.push(
                "Clean target session: excludes desktop sidebar bubbles and vendor-encrypted reasoning/KV cache."
                    .to_owned(),
            );
            (evs, stripped, FidelityLevel::L2SemanticIr)
        } else {
            let fallback = HandoffMemoryStore::load(input.state_dir, input.actor_id);
            fidelity_notes
                .push("Native transcript existed but yielded 0 parseable events.".to_owned());
            let (evs, stripped) =
                events_from_handoff_turns_counted(&fallback, input.source_session_id);
            (evs, stripped, FidelityLevel::L3SummaryFallback)
        }
    } else if merged_from_prior_ir {
        let prior_fid = prior_manifest
            .as_ref()
            .map(|m| m.fidelity)
            .unwrap_or(FidelityLevel::L3SummaryFallback);
        fidelity_notes.push(
            "Reused prior Canonical IR archive (source native transcript not present on disk)."
                .to_owned(),
        );
        (Vec::new(), 0, prior_fid)
    } else {
        let fallback = HandoffMemoryStore::load(input.state_dir, input.actor_id);
        fidelity_notes.push(
            "Source native transcript missing; falling back to brief/recent excerpts only."
                .to_owned(),
        );
        let (evs, stripped) = events_from_handoff_turns_counted(&fallback, input.source_session_id);
        (evs, stripped, FidelityLevel::L3SummaryFallback)
    };

    let events = merge_ir_events(prior_events, fresh_events);
    let (decisions, open_tasks, facts) = extract_ledger_from_events(&events);

    let sys_raw = input
        .system_prompt_file
        .and_then(|p| fs::read_to_string(p).ok());
    let system_prompt_sha256 = sys_raw.as_deref().map(|s| sha256_hex(s.as_bytes()));
    let system_prompt_excerpt = sys_raw
        .as_deref()
        .map(|s| redact_ir_text(s, 2_000))
        .filter(|s| !s.is_empty());

    let mut hard_rules = prior_manifest
        .as_ref()
        .map(|m| m.hard_rules.clone())
        .unwrap_or_default();
    if let Some(ref sp) = system_prompt_excerpt {
        for line in sp.lines() {
            let lt = line.trim();
            if (lt.starts_with("- ") || lt.starts_with("* "))
                && lt.len() <= 200
                && hard_rules.len() < 16
                && !hard_rules.iter().any(|h| h == lt)
            {
                hard_rules.push(lt.to_owned());
            }
        }
    }

    let workspace_git = if input.restricted_or_sandbox {
        None
    } else {
        capture_git_snapshot(input.cwd)
    };
    let mut lineage = prior_manifest
        .as_ref()
        .map(|m| m.lineage.clone())
        .unwrap_or_default();
    lineage.push(IrLineageHop {
        epoch: now_epoch_secs(),
        from_node: input.source_node.to_owned(),
        to_node: input.target_node.to_owned(),
        from_engine: input.source_engine.as_str().to_owned(),
        to_engine: input.target_engine.as_str().to_owned(),
        source_session_id: input.source_session_id.map(str::to_owned),
        fidelity,
        fencing_epoch: input.fencing_epoch,
    });
    if lineage.len() > MAX_IR_LINEAGE_HOPS {
        let drop = lineage.len() - MAX_IR_LINEAGE_HOPS;
        lineage.drain(..drop);
    }

    let total_turns = events
        .iter()
        .filter(|e| e.kind == IrEventKind::UserMessage)
        .count();
    let tool_calls = events
        .iter()
        .filter(|e| e.kind == IrEventKind::ToolSummary)
        .count();

    let manifest = CanonicalIrManifest {
        schema_version: IR_SCHEMA_VERSION,
        actor_id: input.actor_id.to_owned(),
        display_name: input.display_name.to_owned(),
        owner_bot: input.owner_bot.to_owned(),
        trust_domain: input.trust_domain.to_owned(),
        source_node: input.source_node.to_owned(),
        source_engine: input.source_engine.as_str().to_owned(),
        model: input.model.map(str::to_owned),
        effort: input.effort.map(str::to_owned),
        transport: input.transport.map(str::to_owned),
        cwd_logical: "${WORKSPACE_ROOT}".to_owned(),
        system_prompt_sha256,
        system_prompt_excerpt,
        initial_brief: input
            .initial_brief
            .or_else(|| {
                prior_manifest
                    .as_ref()
                    .and_then(|m| m.initial_brief.as_deref())
            })
            .map(|s| redact_ir_text(s, 1_500))
            .filter(|s| !s.is_empty()),
        hard_rules,
        decisions,
        open_tasks,
        facts,
        workspace_git,
        path_mappings: prior_manifest
            .as_ref()
            .map(|m| m.path_mappings.clone())
            .unwrap_or_default(),
        fidelity,
        fidelity_notes,
        lineage,
        total_events: events.len(),
        total_turns,
        tool_calls,
        merged_from_prior_ir,
        stripped_handoff_envelopes: stripped_count,
        updated_epoch: now_epoch_secs(),
    };

    IrStore::save(input.state_dir, &manifest, &events)?;
    Ok((manifest, events))
}

/// Render the 3-tier Canonical IR hydration prompt:
/// 1. Never-compressed Contract (identity, SOP, hard rules, ledger, Git/path contract)
/// 2. Hot Working Set (trailing high-fidelity turns + tool call summaries + optional summary)
/// 3. Cold Full Archive Pointer (`batonbird ir search|show`, 0 initial tokens)
pub fn build_canonical_ir_hydration_prompt(
    state_dir: &Path,
    actor_id: &str,
    target_engine: ActiveEngine,
    base_prompt: &str,
    summary_note: Option<&str>,
    restricted_or_sandbox: bool,
    locale: Locale,
) -> Option<String> {
    let manifest = IrStore::load_manifest(state_dir, actor_id)?;
    let events = IrStore::load_events(state_dir, actor_id);
    if events.is_empty() && manifest.initial_brief.is_none() && summary_note.is_none() {
        return None;
    }

    let mut contract = Vec::new();
    contract.push(format!(
        "[CANONICAL_IR_CONTEXT | schema=v{} | actor={} | from={} -> {} | fidelity={} | events={}]",
        manifest.schema_version,
        manifest.actor_id,
        manifest.source_engine,
        target_engine.as_str(),
        manifest.fidelity.as_str(),
        manifest.total_events
    ));
    contract.push(format!(
        "{}: {} — {}",
        locale.pick("Fidelity", "保真等级"),
        manifest.fidelity.badge(locale),
        manifest.fidelity.explanation(locale)
    ));
    if !manifest.lineage.is_empty() {
        let hops: Vec<String> = manifest
            .lineage
            .iter()
            .rev()
            .take(5)
            .rev()
            .map(|h| {
                format!(
                    "{}({})->{}({})[{}]",
                    h.from_node,
                    h.from_engine,
                    h.to_node,
                    h.to_engine,
                    h.fidelity.as_str()
                )
            })
            .collect();
        contract.push(format!("lineage: {}", hops.join(" -> ")));
    }
    if let Some(ref sp) = manifest.system_prompt_excerpt {
        contract.push(format!(
            "[IDENTITY_CONTRACT]\n{}",
            redact_ir_text(sp, 2_000)
        ));
    }
    if let Some(ref brief) = manifest.initial_brief {
        contract.push(format!("[CLONE_BRIEF]\n{brief}"));
    }
    if !manifest.hard_rules.is_empty() {
        contract.push(format!(
            "[HARD_RULES]\n{}",
            manifest
                .hard_rules
                .iter()
                .take(12)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    if !manifest.decisions.is_empty() {
        contract.push(format!(
            "[DECISION_LEDGER]\n{}",
            manifest
                .decisions
                .iter()
                .rev()
                .take(12)
                .rev()
                .map(|d| format!("- {}", d.text))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    if !manifest.open_tasks.is_empty() {
        contract.push(format!(
            "[OPEN_TASKS]\n{}",
            manifest
                .open_tasks
                .iter()
                .rev()
                .take(12)
                .rev()
                .map(|t| format!("- {}", t.text))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    if !manifest.facts.is_empty() {
        contract.push(format!(
            "[KEY_FACTS]\n{}",
            manifest
                .facts
                .iter()
                .rev()
                .take(10)
                .rev()
                .map(|f| format!("- {}", f.text))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    if let Some(ref git) = manifest.workspace_git {
        let mut g_lines = Vec::new();
        if let Some(ref br) = git.branch {
            g_lines.push(format!("branch: {br}"));
        }
        if !git.head_commits.is_empty() {
            g_lines.push(format!(
                "recent_commits:\n{}",
                git.head_commits
                    .iter()
                    .map(|c| format!("  - {c}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        }
        if !git.dirty_files.is_empty() {
            g_lines.push(format!(
                "working_tree:\n{}",
                git.dirty_files
                    .iter()
                    .map(|c| format!("  {c}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        }
        if !g_lines.is_empty() {
            contract.push(format!("[WORKSPACE_GIT_SNAPSHOT]\n{}", g_lines.join("\n")));
        }
    }
    if !manifest.path_mappings.is_empty() {
        let maps = manifest
            .path_mappings
            .iter()
            .map(|(k, v)| format!("- {k} => {v}"))
            .collect::<Vec<_>>()
            .join("\n");
        contract.push(format!("[PATH_CONTRACT]\n{maps}"));
    }

    let mut sections = vec![redact_and_clip(
        &contract.join("\n\n"),
        None,
        MAX_IR_HYDRATE_CONTRACT_CHARS,
    )];

    if let Some(note) = summary_note.map(str::trim).filter(|s| !s.is_empty()) {
        sections.push(format!(
            "[HANDOFF_SUMMARY]\n{}",
            redact_ir_text(note, 3_000)
        ));
    }

    let mut hot_lines = Vec::new();
    let mut user_seen = 0usize;
    let mut hot_chars = 0usize;
    for ev in events.iter().rev() {
        if ev.kind == IrEventKind::UserMessage {
            user_seen += 1;
            if user_seen > MAX_IR_HYDRATE_RECENT_TURNS {
                break;
            }
        }
        let line = match ev.kind {
            IrEventKind::UserMessage => format!("- #{} [{}] Owner: {}", ev.seq, ev.engine, ev.text),
            IrEventKind::AssistantMessage => {
                format!("- #{} [{}] Assistant: {}", ev.seq, ev.engine, ev.text)
            }
            IrEventKind::ToolSummary => format!("  - #{} tool: {}", ev.seq, ev.text),
            IrEventKind::Decision => format!("- #{} decision: {}", ev.seq, ev.text),
            IrEventKind::SystemNote => format!("- #{} note: {}", ev.seq, ev.text),
        };
        let clipped = redact_and_clip(&line, None, 1_200);
        let len = clipped.chars().count() + 1;
        if !hot_lines.is_empty() && hot_chars + len > MAX_IR_HYDRATE_HOT_CHARS {
            break;
        }
        hot_chars += len;
        hot_lines.push(clipped);
    }
    if !hot_lines.is_empty() {
        hot_lines.reverse();
        sections.push(format!("[HOT_WORKING_SET]\n{}", hot_lines.join("\n")));
    }

    if !restricted_or_sandbox {
        sections.push(format!(
            "[COLD_IR_ARCHIVE]\nFull redacted history ({} events, 0 initial tokens) is stored outside the workspace. Query on demand:\n- `batonbird ir search {actor_id} --query \"<keyword>\"`\n- `batonbird ir show {actor_id} --last 20`",
            manifest.total_events
        ));
    }

    sections.push(format!("--- END CANONICAL IR ---\n\n{base_prompt}"));
    Some(sections.join("\n\n"))
}

pub struct IrStore;

impl IrStore {
    pub fn root_dir(state_dir: &Path) -> PathBuf {
        state_dir.join("ir")
    }

    pub fn actor_dir(state_dir: &Path, actor_id: &str) -> PathBuf {
        Self::root_dir(state_dir).join(sanitize_ir_actor_id(actor_id))
    }

    pub fn manifest_path(state_dir: &Path, actor_id: &str) -> PathBuf {
        Self::actor_dir(state_dir, actor_id).join("manifest.json")
    }

    pub fn events_path(state_dir: &Path, actor_id: &str) -> PathBuf {
        Self::actor_dir(state_dir, actor_id).join("events.ndjson")
    }

    pub fn encode_events_ndjson(events: &[IrEvent]) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        for ev in events {
            let line = serde_json::to_vec(ev).map_err(|_| "ir_encode")?;
            out.extend_from_slice(&line);
            out.push(b'\n');
        }
        Ok(out)
    }

    pub fn decode_events_ndjson(bytes: &[u8]) -> Vec<IrEvent> {
        let mut out = Vec::new();
        for line in bytes.split(|&b| b == b'\n') {
            if line.is_empty() {
                continue;
            }
            if let Ok(ev) = serde_json::from_slice::<IrEvent>(line) {
                out.push(ev);
            }
        }
        out
    }

    pub fn save(
        state_dir: &Path,
        manifest: &CanonicalIrManifest,
        events: &[IrEvent],
    ) -> Result<()> {
        let dir = Self::actor_dir(state_dir, &manifest.actor_id);
        ensure_private_dir(&dir)?;
        let mut ndjson = Self::encode_events_ndjson(events)?;
        if ndjson.len() as u64 > MAX_IR_NDJSON_BYTES {
            // Retain newest events within byte cap without cutting lines mid-JSON.
            let mut keep_from = 0usize;
            while keep_from < events.len() && ndjson.len() as u64 > MAX_IR_NDJSON_BYTES {
                keep_from = (keep_from + (events.len() / 10).max(1)).min(events.len());
                ndjson = Self::encode_events_ndjson(&events[keep_from..])?;
            }
        }
        let mut manifest_bytes =
            serde_json::to_vec_pretty(manifest).map_err(|_| "ir_manifest_encode")?;
        manifest_bytes.push(b'\n');
        crate::platform::fs::write_private_file_atomic(&dir.join("events.ndjson"), &ndjson)
            .map_err(|_| "ir_write")?;
        crate::platform::fs::write_private_file_atomic(&dir.join("manifest.json"), &manifest_bytes)
            .map_err(|_| "ir_write")
    }

    pub fn load_manifest(state_dir: &Path, actor_id: &str) -> Option<CanonicalIrManifest> {
        let raw = fs::read(Self::manifest_path(state_dir, actor_id)).ok()?;
        serde_json::from_slice(&raw).ok()
    }

    pub fn load_events(state_dir: &Path, actor_id: &str) -> Vec<IrEvent> {
        let Ok(raw) = fs::read(Self::events_path(state_dir, actor_id)) else {
            return Vec::new();
        };
        Self::decode_events_ndjson(&raw)
    }

    pub fn search(
        state_dir: &Path,
        actor_id: &str,
        query: &str,
        kind_filter: Option<IrEventKind>,
        limit: usize,
    ) -> Vec<IrEvent> {
        let q = query.trim().to_ascii_lowercase();
        let max_items = limit.clamp(1, 100);
        let events = Self::load_events(state_dir, actor_id);
        let mut hits = Vec::new();
        for ev in events.into_iter().rev() {
            if let Some(k) = kind_filter
                && ev.kind != k
            {
                continue;
            }
            if !q.is_empty() {
                let hay_text = ev.text.to_ascii_lowercase();
                let hay_tool = ev.tool_name.as_deref().unwrap_or("").to_ascii_lowercase();
                let hay_paths = ev.target_paths.join(" ").to_ascii_lowercase();
                if !hay_text.contains(&q) && !hay_tool.contains(&q) && !hay_paths.contains(&q) {
                    continue;
                }
            }
            hits.push(ev);
            if hits.len() >= max_items {
                break;
            }
        }
        hits.reverse();
        hits
    }

    pub fn show(
        state_dir: &Path,
        actor_id: &str,
        last: usize,
        from_seq: Option<u64>,
        to_seq: Option<u64>,
        include_tools: bool,
    ) -> Vec<IrEvent> {
        let mut events: Vec<IrEvent> = Self::load_events(state_dir, actor_id)
            .into_iter()
            .filter(|e| include_tools || e.kind != IrEventKind::ToolSummary)
            .filter(|e| from_seq.is_none_or(|lo| e.seq >= lo))
            .filter(|e| to_seq.is_none_or(|hi| e.seq <= hi))
            .collect();
        if from_seq.is_none() && to_seq.is_none() {
            let cap = last.clamp(1, 200);
            if events.len() > cap {
                let drop = events.len() - cap;
                events.drain(..drop);
            }
        }
        events
    }

    /// Garbage-collect archived or orphaned cold IR directories by TTL (`30d`) and
    /// rolling directory cap (`MAX_IR_ACTOR_DIRS`), never touching active/standby actors.
    pub fn prune_stale(
        state_dir: &Path,
        archived_clone_ids: &BTreeSet<String>,
        known_active_actors: &BTreeSet<String>,
    ) -> usize {
        let root = Self::root_dir(state_dir);
        let Ok(entries) = fs::read_dir(&root) else {
            return 0;
        };
        let archived_safe: BTreeSet<String> = archived_clone_ids
            .iter()
            .map(|id| sanitize_ir_actor_id(id))
            .collect();
        let active_safe: BTreeSet<String> = known_active_actors
            .iter()
            .map(|id| sanitize_ir_actor_id(id))
            .collect();
        let now = now_epoch_secs();
        let mut removed = 0usize;
        let mut remaining_archived: Vec<(i64, PathBuf)> = Vec::new();

        for ent in entries.flatten() {
            let path = ent.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if active_safe.contains(name) {
                continue;
            }
            let mtime = fs::metadata(path.join("manifest.json"))
                .or_else(|_| fs::metadata(&path))
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|t: SystemTime| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            let is_orphan_clone = name.starts_with("clone-") && !active_safe.contains(name);
            let is_archived = archived_safe.contains(name) || is_orphan_clone;
            if is_archived && now.saturating_sub(mtime) > IR_ARCHIVE_TTL_SECS {
                if fs::remove_dir_all(&path).is_ok() {
                    removed += 1;
                }
            } else if is_archived {
                remaining_archived.push((mtime, path));
            }
        }
        remaining_archived.sort_by_key(|(ts, _)| *ts);
        let mut total_dirs = fs::read_dir(&root)
            .map(|rd| rd.flatten().filter(|e| e.path().is_dir()).count())
            .unwrap_or(0);
        for (_, path) in remaining_archived {
            if total_dirs <= MAX_IR_ACTOR_DIRS {
                break;
            }
            if fs::remove_dir_all(&path).is_ok() {
                removed += 1;
                total_dirs = total_dirs.saturating_sub(1);
            }
        }
        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-ir-{tag}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn extracts_agy_codex_and_grok_events_with_tool_summaries_and_redaction() {
        let dir = temp_dir("extract");
        let agy_log = dir.join("agy.jsonl");
        fs::write(
            &agy_log,
            [
                r#"{"type":"USER_INPUT","created_at":"2026-12-30T01:00:00Z","content":"Check src/lib.rs please"}"#,
                r#"{"type":"PLANNER_RESPONSE","created_at":"2026-12-30T01:00:01Z","status":"DONE","tool_calls":[{"name":"read_file","args":{"Path":"/Users/demo/project/src/lib.rs","token":"Bearer abcdefghijklmnopqrstuvwxyz123456"}}]}"#,
                r#"{"type":"GENERIC","created_at":"2026-12-30T01:00:02Z","status":"DONE","content":"read_file completed"}"#,
                r#"{"type":"PLANNER_RESPONSE","created_at":"2026-12-30T01:00:03Z","status":"DONE","content":"Approved: keep module clean."}"#,
            ]
            .join("\n"),
        )
        .unwrap();
        let (agy_evs, _) = extract_agy_ir_events(&agy_log, "s-agy");
        assert!(agy_evs.iter().any(|e| e.kind == IrEventKind::UserMessage));
        assert!(
            agy_evs.iter().any(|e| e.kind == IrEventKind::ToolSummary
                && e.tool_name.as_deref() == Some("read_file"))
        );
        assert!(
            agy_evs
                .iter()
                .any(|e| e.kind == IrEventKind::AssistantMessage && e.text.contains("Approved"))
        );
        assert!(!format!("{agy_evs:?}").contains("abcdefghijklmnopqrstuvwxyz123456"));

        let codex_log = dir.join("rollout.jsonl");
        fs::write(
            &codex_log,
            [
                r#"{"type":"event_msg","timestamp":"2026-12-30T02:00:00Z","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"text":"Inspect Cargo.toml"}]}}}"#,
                r#"{"type":"response_item","timestamp":"2026-12-30T02:00:01Z","payload":{"type":"custom_tool_call","name":"shell","input":"{\"command\":\"cat Cargo.toml\"}"}}"#,
                r#"{"type":"response_item","timestamp":"2026-12-30T02:00:02Z","payload":{"type":"custom_tool_call_output","output":"{\"exit_code\":0}"}}"#,
                r#"{"type":"event_msg","timestamp":"2026-12-30T02:00:03Z","payload":{"type":"task_complete","last_agent_message":"Cargo.toml looks clean."}}"#,
            ]
            .join("\n"),
        )
        .unwrap();
        let (cx_evs, _) = extract_codex_ir_events(&codex_log, "s-cx");
        assert_eq!(
            cx_evs
                .iter()
                .filter(|e| e.kind == IrEventKind::ToolSummary && e.exit_ok == Some(true))
                .count(),
            1
        );
        assert!(
            cx_evs
                .iter()
                .any(|e| e.kind == IrEventKind::AssistantMessage && e.text.contains("clean"))
        );

        let grok_log = dir.join("updates.jsonl");
        fs::write(
            &grok_log,
            [
                r#"{"method":"session/update","timestamp":"2026-12-30T03:00:00Z","params":{"update":{"sessionUpdate":"user_message_chunk","content":{"text":"Fix tests"}}}}"#,
                r#"{"method":"session/update","timestamp":"2026-12-30T03:00:01Z","params":{"update":{"sessionUpdate":"tool_call","title":"bash","rawInput":{"command":"cargo test"}}}}"#,
                r#"{"method":"session/update","timestamp":"2026-12-30T03:00:02Z","params":{"update":{"sessionUpdate":"tool_call_update","status":"completed"}}}"#,
                r#"{"method":"session/update","timestamp":"2026-12-30T03:00:03Z","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"text":"All tests passed."}}}}"#,
            ]
            .join("\n"),
        )
        .unwrap();
        let (gk_evs, _) = extract_grok_ir_events(&grok_log, "s-gk");
        assert_eq!(gk_evs.len(), 3);
        assert_eq!(gk_evs[0].kind, IrEventKind::UserMessage);
        assert_eq!(gk_evs[1].exit_ok, Some(true));
        assert_eq!(gk_evs[2].text, "All tests passed.");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn multi_hop_anti_nesting_merges_without_duplicates_and_keeps_workspace_clean() {
        let dir = temp_dir("multihop");
        let state_dir = dir.join("state");
        let cwd = dir.join("workspace");
        fs::create_dir_all(&cwd).unwrap();

        let hop1_log = dir.join("hop1.jsonl");
        fs::write(
            &hop1_log,
            [
                r#"{"type":"USER_INPUT","created_at":"2026-12-30T01:00:00Z","content":"First real request"}"#,
                r#"{"type":"PLANNER_RESPONSE","created_at":"2026-12-30T01:00:01Z","status":"DONE","content":"Decided: use Canonical IR v1."}"#,
            ]
            .join("\n"),
        )
        .unwrap();

        let (m1, e1) = build_and_persist_canonical_ir(&IrBuildInput {
            state_dir: &state_dir,
            actor_id: "clone-demo-1",
            display_name: "Demo",
            owner_bot: "lead",
            trust_domain: "work",
            source_node: "mac",
            source_engine: ActiveEngine::Agy,
            source_session_id: Some("s1"),
            target_engine: ActiveEngine::Codex,
            target_node: "win",
            model: None,
            effort: None,
            transport: None,
            cwd: &cwd,
            codex_home: None,
            system_prompt_file: None,
            initial_brief: Some("Build Teleport"),
            fencing_epoch: 1,
            restricted_or_sandbox: false,
            explicit_transcript: Some(&hop1_log),
        })
        .unwrap();
        assert_eq!(m1.fidelity, FidelityLevel::L2SemanticIr);
        assert_eq!(e1.len(), 2);
        // Workspace must remain completely untouched.
        assert_eq!(fs::read_dir(&cwd).unwrap().count(), 0);

        // Hop 2 wraps prior injected envelope around a new genuine turn.
        let nested_prompt = "[CANONICAL_IR_CONTEXT | schema=v1 | actor=clone-demo-1]\nFidelity: L2\n\n--- END CANONICAL IR ---\n\nSecond real request";
        let hop2_log = dir.join("hop2.jsonl");
        fs::write(
            &hop2_log,
            [
                serde_json::to_string(&serde_json::json!({
                    "type":"USER_INPUT",
                    "created_at":"2026-12-30T02:00:00Z",
                    "content": nested_prompt
                }))
                .unwrap(),
                r#"{"type":"PLANNER_RESPONSE","created_at":"2026-12-30T02:00:01Z","status":"DONE","content":"First real request done, second completed."}"#.to_owned(),
            ]
            .join("\n"),
        )
        .unwrap();

        let (m2, e2) = build_and_persist_canonical_ir(&IrBuildInput {
            state_dir: &state_dir,
            actor_id: "clone-demo-1",
            display_name: "Demo",
            owner_bot: "lead",
            trust_domain: "work",
            source_node: "win",
            source_engine: ActiveEngine::Agy,
            source_session_id: Some("s2"),
            target_engine: ActiveEngine::Agy,
            target_node: "mac",
            model: None,
            effort: None,
            transport: None,
            cwd: &cwd,
            codex_home: None,
            system_prompt_file: None,
            initial_brief: None,
            fencing_epoch: 2,
            restricted_or_sandbox: false,
            explicit_transcript: Some(&hop2_log),
        })
        .unwrap();
        assert!(m2.merged_from_prior_ir);
        assert_eq!(m2.stripped_handoff_envelopes, 1);
        assert_eq!(m2.lineage.len(), 2);
        assert_eq!(e2.len(), 4);
        assert!(!e2[2].text.contains("CANONICAL_IR_CONTEXT"));
        assert!(e2[2].text.contains("Second real request"));

        // Search & show work offline at 0 tokens.
        let hits = IrStore::search(&state_dir, "clone-demo-1", "canonical ir", None, 10);
        assert_eq!(hits.len(), 1);
        let shown = IrStore::show(&state_dir, "clone-demo-1", 2, None, None, false);
        assert_eq!(shown.len(), 2);

        // Hydration prompt includes L2 honesty disclosure and cold archive commands.
        let hydrated = build_canonical_ir_hydration_prompt(
            &state_dir,
            "clone-demo-1",
            ActiveEngine::Codex,
            "Follow up",
            None,
            false,
            Locale::En,
        )
        .unwrap();
        assert!(hydrated.contains("L2 Semantic High-Fidelity IR"));
        assert!(hydrated.contains("batonbird ir search clone-demo-1"));
        assert!(hydrated.contains("[DECISION_LEDGER]"));
        assert!(hydrated.contains("Follow up"));

        // Re-running with missing transcript + existing IR keeps L2; fresh actor gets L3.
        let (m_l3, _) = build_and_persist_canonical_ir(&IrBuildInput {
            state_dir: &state_dir,
            actor_id: "clone-empty-1",
            display_name: "Empty",
            owner_bot: "lead",
            trust_domain: "work",
            source_node: "mac",
            source_engine: ActiveEngine::Agy,
            source_session_id: None,
            target_engine: ActiveEngine::Codex,
            target_node: "win",
            model: None,
            effort: None,
            transport: None,
            cwd: &cwd,
            codex_home: None,
            system_prompt_file: None,
            initial_brief: Some("Only brief"),
            fencing_epoch: 1,
            restricted_or_sandbox: false,
            explicit_transcript: None,
        })
        .unwrap();
        assert_eq!(m_l3.fidelity, FidelityLevel::L3SummaryFallback);
        assert!(m_l3.fidelity.requires_degraded_ack());

        // Prune skips active/standby actors.
        let active = BTreeSet::from(["clone-demo-1".to_owned()]);
        let archived = BTreeSet::from(["clone-demo-1".to_owned()]);
        assert_eq!(IrStore::prune_stale(&state_dir, &archived, &active), 0);
        assert!(IrStore::manifest_path(&state_dir, "clone-demo-1").exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn quoted_paths_codex_compaction_and_smart_trim_behave_cleanly() {
        // 1. Shell-aware path extraction handles spaces, parens, Unicode, continuations, and Windows paths.
        let args = serde_json::json!({
            "CommandLine": "cat \"~/Docs/My Vault/03 Lab (notes)/PRD.md\" \\\n  '/opt/app dir/run.sh' --flag=\"D:\\Work\\My Project\\main.py\" https://example.com/skip"
        });
        let paths = extract_paths_from_value(&args);
        assert!(
            paths
                .iter()
                .any(|p| p == "~/Docs/My Vault/03 Lab (notes)/PRD.md"),
            "got {paths:?}"
        );
        assert!(
            paths.iter().any(|p| p == "/opt/app dir/run.sh"),
            "got {paths:?}"
        );
        assert!(
            paths.iter().any(|p| p == "D:\\Work\\My Project\\main.py"),
            "got {paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.contains("https://") || p == "\\"),
            "got {paths:?}"
        );

        // 2. Codex compacted replacement_history, CommandExecution, FileChange, distinct exec hashes, and legacy relay stripping.
        let dir = temp_dir("codex-polish");
        let log = dir.join("rollout-polish.jsonl");
        let lines = [
            serde_json::json!({
                "timestamp": "2026-12-23T12:00:00Z",
                "type": "compacted",
                "payload": {
                    "message": "Compacted checkpoint",
                    "replacement_history": [
                        {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "<heartbeat>\nignore\n</heartbeat>"}]},
                        {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Earlier real request before compaction"}]}
                    ]
                }
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2026-12-23T12:01:00Z",
                "type": "event_msg",
                "payload": {
                    "type": "item_completed",
                    "item": {
                        "type": "UserMessage",
                        "content": [{"type": "text", "text": "[RELAY_AUTO_REPLY]: boilerplate\n[CLONE_CTX] self=a\n[INBOUND | from=owner]\nCheck invoice batch 1"}]
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2026-12-23T12:01:05Z",
                "type": "response_item",
                "payload": {"type": "custom_tool_call", "name": "exec", "input": "echo batch_one"}
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2026-12-23T12:01:06Z",
                "type": "response_item",
                "payload": {"type": "custom_tool_call", "name": "exec", "input": "echo batch_two"}
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2026-12-23T12:01:07Z",
                "type": "event_msg",
                "payload": {
                    "type": "item_completed",
                    "item": {
                        "type": "CommandExecution",
                        "command": ["cat", "/tmp/my dir/file.txt"],
                        "cwd": "file:///tmp/my dir",
                        "exit_code": 0
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2026-12-23T12:01:08Z",
                "type": "event_msg",
                "payload": {
                    "type": "item_completed",
                    "item": {
                        "type": "FileChange",
                        "changes": {"/tmp/my dir/out.json": {"type": "add"}}
                    }
                }
            })
            .to_string(),
        ];
        fs::write(&log, lines.join("\n")).unwrap();
        let (raw_evs, _) = extract_codex_ir_events(&log, "s-pol");
        let merged = merge_ir_events(Vec::new(), raw_evs);
        assert!(
            merged
                .iter()
                .any(|e| e.kind == IrEventKind::SystemNote
                    && e.text.contains("Compacted checkpoint"))
        );
        assert!(
            merged
                .iter()
                .any(|e| e.kind == IrEventKind::UserMessage
                    && e.text.contains("Earlier real request"))
        );
        assert!(!merged.iter().any(|e| e.text.contains("<heartbeat>")));
        assert!(
            merged
                .iter()
                .any(|e| e.kind == IrEventKind::UserMessage && e.text == "Check invoice batch 1")
        );
        assert_eq!(
            merged
                .iter()
                .filter(|e| e.tool_name.as_deref() == Some("exec"))
                .count(),
            2
        );
        assert!(
            merged
                .iter()
                .any(|e| e.tool_name.as_deref() == Some("CommandExecution")
                    && e.exit_ok == Some(true))
        );
        assert!(
            merged
                .iter()
                .any(|e| e.tool_name.as_deref() == Some("FileChange")
                    && e.target_paths.iter().any(|p| p == "/tmp/my dir/out.json"))
        );

        // 3. Smart trim drops oldest tool summaries before dropping conversation messages.
        let mut big = Vec::new();
        big.push(
            make_text_event(
                1,
                10,
                ActiveEngine::Codex,
                "s",
                IrEventKind::UserMessage,
                "Important early goal",
            )
            .unwrap(),
        );
        for i in 0..(MAX_IR_EVENTS_PER_ACTOR + 10) {
            big.push(make_tool_summary_event(
                (i + 2) as u64,
                20 + i as i64,
                ActiveEngine::Codex,
                "s",
                "exec",
                None,
                Some(&format!("cmd-{i}")),
                Some(true),
            ));
        }
        let trimmed = trim_events(big);
        assert_eq!(trimmed.len(), MAX_IR_EVENTS_PER_ACTOR);
        assert!(
            trimmed
                .iter()
                .any(|e| e.kind == IrEventKind::UserMessage && e.text == "Important early goal")
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
