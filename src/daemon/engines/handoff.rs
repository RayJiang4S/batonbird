//! Bounded cross-engine handoff memory stored under `<state_dir>/handoff/`.
//!
//! Layers:
//! - L0: Persistent clone initial brief (injected once on fresh session start).
//! - L1: Rolling 60-turn overwrite index + trailing 10 high-fidelity condensed turns
//!   + in-memory workspace Git snapshot (never stored inside the repo; cleaned on archive).
//! - L2: Read-only source session/transcript pointer + engine-agnostic Q&A IR extractor
//!   (`extract_transcript_ir`) exposed via `batonbird handoff export`.
//! - L3: Optional one-shot `handoff/<actor>-summary.md` (strict consume-on-success + 24h TTL).
use super::ActiveEngine;
use crate::{
    lane_runtime::{Result, ensure_private_dir},
    live_trace::{now_epoch_secs, redact_and_clip},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const MAX_HANDOFF_TIMELINE_TURNS: usize = 60;
pub const MAX_HANDOFF_RECENT_DETAIL_TURNS: usize = 10;
const MAX_HANDOFF_USER_CHARS: usize = 500;
const MAX_HANDOFF_REPLY_CHARS: usize = 600;
const MAX_HANDOFF_TIMELINE_USER_CHARS: usize = 120;
const MAX_HANDOFF_TIMELINE_REPLY_CHARS: usize = 140;
const MAX_HANDOFF_RECENT_CHARS: usize = 6_000;
const MAX_HANDOFF_TIMELINE_CHARS: usize = 2_500;
const MAX_HANDOFF_BRIEF_CHARS: usize = 1_500;
const MAX_HANDOFF_SUMMARY_CHARS: usize = 3_000;
const MAX_HANDOFF_QUOTE_CHARS: usize = 120;
pub const HANDOFF_SUMMARY_TTL_SECS: i64 = 24 * 3600;
const MAX_TRANSCRIPT_SCAN_BYTES: u64 = 64 * 1024 * 1024;
const GIT_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_GIT_STATUS_LINES: usize = 20;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffTurn {
    pub epoch: i64,
    pub engine: ActiveEngine,
    pub user_excerpt: String,
    pub reply_excerpt: String,
}

#[derive(Clone, Debug, Default)]
pub struct HandoffContext<'a> {
    pub initial_brief: Option<&'a str>,
    pub source_session_id: Option<&'a str>,
    pub codex_home: Option<&'a Path>,
    pub cwd: Option<&'a Path>,
    pub restricted_or_sandbox: bool,
}

fn sanitize_actor_name(bot_actor: &str) -> String {
    let safe_actor: String = bot_actor
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    if safe_actor.is_empty() {
        "bot".to_owned()
    } else {
        safe_actor
    }
}

fn clip_plain(raw: &str, max_chars: usize) -> String {
    let single_line = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    redact_and_clip(&single_line, None, max_chars)
}

fn compact_attachment_line(line: &str) -> Option<String> {
    let trimmed = line.trim().strip_prefix("- ")?;
    let (head, path_raw) = trimmed
        .split_once("-> 本地路径:")
        .or_else(|| trimmed.split_once("-> Local path:"))
        .or_else(|| trimmed.split_once("-> "))?;
    let name = head.split(" (").next().unwrap_or(head).trim();
    let path = path_raw.trim();
    if name.is_empty() && path.is_empty() {
        return None;
    }
    if path.is_empty() {
        Some(name.to_owned())
    } else {
        Some(format!("{name} ({path})"))
    }
}

/// Condense raw user prompts (stripping transport envelopes, attachment
/// boilerplate, and oversized quoted prefixes) so the actual user instruction
/// stays intact inside handoff excerpts.
pub(crate) fn condense_handoff_user_prompt(raw: &str, max_chars: usize) -> String {
    let mut text = raw.trim();
    if let Some(after) = text.strip_prefix("<USER_REQUEST>") {
        text = after.trim_start();
    }
    if let Some((before, _)) = text.split_once("</USER_REQUEST>") {
        text = before.trim();
    }
    if let Some((before, _)) = text.split_once("<ADDITIONAL_METADATA>") {
        text = before.trim();
    }

    let mut peer_tag: Option<String> = None;
    let mut quote_lines: Vec<&str> = Vec::new();
    let mut attachment_items: Vec<String> = Vec::new();
    let mut current_lines: Vec<&str> = Vec::new();

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Section {
        Normal,
        Quote,
        Attachments,
        Current,
    }
    let mut section = Section::Normal;

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            if section == Section::Attachments {
                section = Section::Normal;
            }
            continue;
        }
        if trimmed.starts_with("[PEER_BUS |")
            && let Some(rest) = trimmed.split("from=").nth(1)
        {
            let src = rest.split(['|', ']', ' ', '(']).next().unwrap_or("").trim();
            if !src.is_empty() {
                peer_tag = Some(format!("[PEER from={src}]"));
            }
            continue;
        }
        if trimmed.starts_with("（提示：此消息来自本机结构化任务总线")
            || trimmed.starts_with("（投递说明：本轮最终文字回复会自动发往")
            || trimmed.starts_with("附件已保存至上述本地路径")
        {
            continue;
        }
        if trimmed.starts_with("[引用消息 |") || trimmed.starts_with("[Quoted Message |") {
            section = Section::Quote;
            continue;
        }
        if trimmed == "[用户附件]" || trimmed == "[User Attachments]" {
            section = Section::Attachments;
            continue;
        }
        if trimmed == "[当前消息]" || trimmed == "[Current Message]" {
            section = Section::Current;
            continue;
        }
        if let Some(after_cur) = trimmed
            .strip_prefix("[当前消息]")
            .or_else(|| trimmed.strip_prefix("[Current Message]"))
        {
            section = Section::Current;
            let body = after_cur.trim();
            if !body.is_empty() {
                current_lines.push(body);
            }
            continue;
        }

        match section {
            Section::Quote => quote_lines.push(trimmed),
            Section::Attachments => {
                if let Some(item) = compact_attachment_line(trimmed) {
                    attachment_items.push(item);
                } else if trimmed.starts_with("- ") {
                    attachment_items.push(trimmed.trim_start_matches("- ").to_owned());
                }
            }
            Section::Current | Section::Normal => current_lines.push(trimmed),
        }
    }

    let mut parts = Vec::new();
    let cur_body = current_lines.join(" ");
    if let Some(tag) = peer_tag {
        if cur_body.is_empty() {
            parts.push(tag);
        } else {
            parts.push(format!("{tag} {cur_body}"));
        }
    } else if !cur_body.is_empty() {
        parts.push(cur_body);
    }
    if !attachment_items.is_empty() {
        parts.push(format!("[附件: {}]", attachment_items.join(", ")));
    }
    if !quote_lines.is_empty() {
        let q = clip_plain(&quote_lines.join(" "), MAX_HANDOFF_QUOTE_CHARS);
        if !q.is_empty() {
            parts.push(format!("[引用: {q}]"));
        }
    }
    if parts.is_empty() {
        return redact_and_clip(text, None, max_chars);
    }
    redact_and_clip(&parts.join(" "), None, max_chars)
}

pub struct HandoffMemoryStore;

impl HandoffMemoryStore {
    fn dir(state_dir: &Path) -> PathBuf {
        state_dir.join("handoff")
    }

    fn path(state_dir: &Path, bot_actor: &str) -> PathBuf {
        let name = sanitize_actor_name(bot_actor);
        Self::dir(state_dir).join(format!("{name}-recent.json"))
    }

    pub fn summary_path(state_dir: &Path, bot_actor: &str) -> PathBuf {
        let name = sanitize_actor_name(bot_actor);
        Self::dir(state_dir).join(format!("{name}-summary.md"))
    }

    pub fn load(state_dir: &Path, bot_actor: &str) -> Vec<HandoffTurn> {
        let path = Self::path(state_dir, bot_actor);
        let Ok(bytes) = fs::read(&path) else {
            return Vec::new();
        };
        serde_json::from_slice(&bytes).unwrap_or_default()
    }

    pub fn record_turn(
        state_dir: &Path,
        bot_actor: &str,
        engine: ActiveEngine,
        user_prompt: &str,
        reply_text: &str,
    ) -> Result<()> {
        let path = Self::path(state_dir, bot_actor);
        let parent = path.parent().ok_or("handoff_path")?;
        ensure_private_dir(parent)?;
        let mut turns = Self::load(state_dir, bot_actor);
        turns.push(HandoffTurn {
            epoch: now_epoch_secs(),
            engine,
            user_excerpt: condense_handoff_user_prompt(user_prompt, MAX_HANDOFF_USER_CHARS),
            reply_excerpt: redact_and_clip(reply_text, None, MAX_HANDOFF_REPLY_CHARS),
        });
        if turns.len() > MAX_HANDOFF_TIMELINE_TURNS {
            let drain = turns.len() - MAX_HANDOFF_TIMELINE_TURNS;
            turns.drain(..drain);
        }
        // Compact entries outside the trailing high-fidelity window so files stay tiny.
        if turns.len() > MAX_HANDOFF_RECENT_DETAIL_TURNS {
            let compact_end = turns.len() - MAX_HANDOFF_RECENT_DETAIL_TURNS;
            for t in &mut turns[..compact_end] {
                t.user_excerpt = clip_plain(&t.user_excerpt, MAX_HANDOFF_TIMELINE_USER_CHARS);
                t.reply_excerpt = clip_plain(&t.reply_excerpt, MAX_HANDOFF_TIMELINE_REPLY_CHARS);
            }
        }
        let bytes = serde_json::to_vec_pretty(&turns).map_err(|_| "handoff_encode")?;
        let tmp = parent.join(format!(
            ".{}-{}.tmp",
            sanitize_actor_name(bot_actor),
            std::process::id()
        ));
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|_| "handoff_write")?;
            file.write_all(&bytes).map_err(|_| "handoff_write")?;
            file.write_all(b"\n").map_err(|_| "handoff_write")?;
            file.sync_all().map_err(|_| "handoff_write")?;
        }
        fs::rename(&tmp, &path).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            "handoff_rename"
        })
    }

    pub fn save_summary(state_dir: &Path, bot_actor: &str, summary: &str) -> Result<()> {
        let trimmed = redact_and_clip(summary.trim(), None, MAX_HANDOFF_SUMMARY_CHARS);
        if trimmed.is_empty() {
            return Err("handoff_summary_empty");
        }
        let path = Self::summary_path(state_dir, bot_actor);
        let parent = path.parent().ok_or("handoff_path")?;
        ensure_private_dir(parent)?;
        let tmp = parent.join(format!(
            ".{}-summary-{}.tmp",
            sanitize_actor_name(bot_actor),
            std::process::id()
        ));
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|_| "handoff_write")?;
            file.write_all(trimmed.as_bytes())
                .map_err(|_| "handoff_write")?;
            file.write_all(b"\n").map_err(|_| "handoff_write")?;
            file.sync_all().map_err(|_| "handoff_write")?;
        }
        fs::rename(&tmp, &path).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            "handoff_rename"
        })
    }

    pub fn load_valid_summary(state_dir: &Path, bot_actor: &str) -> Option<String> {
        let path = Self::summary_path(state_dir, bot_actor);
        let meta = fs::metadata(&path).ok()?;
        let modified_secs = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        if now_epoch_secs().saturating_sub(modified_secs) > HANDOFF_SUMMARY_TTL_SECS {
            let _ = fs::remove_file(&path);
            return None;
        }
        let raw = fs::read_to_string(&path).ok()?;
        let cleaned = redact_and_clip(raw.trim(), None, MAX_HANDOFF_SUMMARY_CHARS);
        (!cleaned.is_empty()).then_some(cleaned)
    }

    pub fn consume_summary(state_dir: &Path, bot_actor: &str) {
        let path = Self::summary_path(state_dir, bot_actor);
        let _ = fs::remove_file(&path);
    }

    pub fn cleanup_actor(state_dir: &Path, bot_actor: &str) {
        let _ = fs::remove_file(Self::path(state_dir, bot_actor));
        let _ = fs::remove_file(Self::summary_path(state_dir, bot_actor));
    }

    /// Remove handoff files for archived or orphaned clones and expire any
    /// `*-summary.md` older than `HANDOFF_SUMMARY_TTL_SECS` (`24h`).
    pub fn prune_stale(
        state_dir: &Path,
        archived_clone_ids: &BTreeSet<String>,
        known_active_actors: &BTreeSet<String>,
    ) -> usize {
        let dir = Self::dir(state_dir);
        let Ok(entries) = fs::read_dir(&dir) else {
            return 0;
        };
        let archived_safe: BTreeSet<String> = archived_clone_ids
            .iter()
            .map(|id| sanitize_actor_name(id))
            .collect();
        let active_safe: BTreeSet<String> = known_active_actors
            .iter()
            .map(|id| sanitize_actor_name(id))
            .collect();
        let now_secs = now_epoch_secs();
        let mut removed = 0usize;

        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(fname) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if let Some(stem) = fname.strip_suffix("-recent.json") {
                let is_orphan_clone = stem.starts_with("clone-") && !active_safe.contains(stem);
                if (archived_safe.contains(stem) || is_orphan_clone)
                    && fs::remove_file(&path).is_ok()
                {
                    removed += 1;
                }
                continue;
            }
            if let Some(stem) = fname.strip_suffix("-summary.md") {
                let is_archived = archived_safe.contains(stem);
                let is_orphan_clone = stem.starts_with("clone-") && !active_safe.contains(stem);
                let is_expired = entry
                    .metadata()
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .and_then(|t: SystemTime| t.duration_since(UNIX_EPOCH).ok())
                    .is_some_and(|d| {
                        now_secs.saturating_sub(d.as_secs() as i64) > HANDOFF_SUMMARY_TTL_SECS
                    });
                if (is_archived || is_orphan_clone || is_expired) && fs::remove_file(&path).is_ok()
                {
                    removed += 1;
                }
            }
        }
        removed
    }
}

pub fn record_handoff_turn(
    state_dir: &Path,
    bot_actor: &str,
    engine: ActiveEngine,
    user_prompt: &str,
    reply_text: &str,
) {
    let _ = HandoffMemoryStore::record_turn(state_dir, bot_actor, engine, user_prompt, reply_text);
}

pub fn consume_handoff_summary(state_dir: &Path, bot_actor: &str) {
    HandoffMemoryStore::consume_summary(state_dir, bot_actor);
}

/// Resolve the read-only local transcript path for a source engine session.
pub fn resolve_source_transcript_path(
    engine: ActiveEngine,
    session_id: &str,
    codex_home: Option<&Path>,
) -> Option<PathBuf> {
    let sid = session_id.trim();
    if sid.is_empty() {
        return None;
    }
    match engine {
        ActiveEngine::Codex => {
            let base = codex_home
                .map(PathBuf::from)
                .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".codex")))?;
            let sessions_dir = base.join("sessions");
            crate::daemon::context_tokens::find_codex_rollout_path(&sessions_dir, sid)
        }
        ActiveEngine::Agy => {
            let home = std::env::var_os("HOME").map(PathBuf::from)?;
            if let Some(p) = crate::daemon::context_tokens::agy_headless_transcript_path(&home, sid)
                && p.is_file()
            {
                return Some(p);
            }
            if let Some(p) = crate::daemon::context_tokens::agy_desktop_transcript_path(&home, sid)
                && p.is_file()
            {
                return Some(p);
            }
            None
        }
        ActiveEngine::Grok => None,
    }
}

fn is_codex_injected_context(text: &str) -> bool {
    let t = text.trim_start();
    t.starts_with("# AGENTS.md instructions") || t.starts_with("<environment_context>")
}

fn join_content_text_parts(arr: &[Value]) -> String {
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

/// Extract clean, engine-agnostic Q&A turns from a Codex `rollout-*.jsonl` or
/// AGY `transcript.jsonl` file without loading the full file into memory.
pub fn extract_transcript_ir(
    engine: ActiveEngine,
    path: &Path,
    max_turns: usize,
) -> Vec<HandoffTurn> {
    if max_turns == 0 {
        return Vec::new();
    }
    let Ok(mut file) = File::open(path) else {
        return Vec::new();
    };
    let len = file.metadata().map(|m| m.len()).unwrap_or(0);
    let mut skipped_partial = false;
    if len > MAX_TRANSCRIPT_SCAN_BYTES {
        let start = len - MAX_TRANSCRIPT_SCAN_BYTES;
        if file.seek(SeekFrom::Start(start)).is_ok() {
            skipped_partial = true;
        }
    }
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    if skipped_partial {
        let _ = reader.read_line(&mut line);
        line.clear();
    }

    let mut turns: Vec<HandoffTurn> = Vec::new();
    let mut pending_user: Option<String> = None;
    let mut pending_assistant: Option<String> = None;

    let push_turn = |turns: &mut Vec<HandoffTurn>, user: String, reply: String| {
        let u = condense_handoff_user_prompt(&user, MAX_HANDOFF_USER_CHARS);
        let r = redact_and_clip(reply.trim(), None, MAX_HANDOFF_REPLY_CHARS);
        if u.is_empty() && r.is_empty() {
            return;
        }
        turns.push(HandoffTurn {
            epoch: 0,
            engine,
            user_excerpt: u,
            reply_excerpt: r,
        });
        if turns.len() > max_turns {
            let drain = turns.len() - max_turns;
            turns.drain(..drain);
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
        match engine {
            ActiveEngine::Codex => {
                if !trimmed.contains("UserMessage")
                    && !trimmed.contains("task_complete")
                    && !trimmed.contains("response_item")
                {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                match val.get("type").and_then(Value::as_str) {
                    Some("event_msg") => {
                        let pt = val
                            .pointer("/payload/type")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if pt == "item_completed"
                            && val.pointer("/payload/item/type").and_then(Value::as_str)
                                == Some("UserMessage")
                            && let Some(arr) = val
                                .pointer("/payload/item/content")
                                .and_then(Value::as_array)
                        {
                            let txt = join_content_text_parts(arr);
                            if !txt.is_empty() && !is_codex_injected_context(&txt) {
                                if let (Some(u), Some(a)) =
                                    (pending_user.take(), pending_assistant.take())
                                {
                                    push_turn(&mut turns, u, a);
                                }
                                pending_user = Some(txt);
                            }
                        } else if pt == "task_complete"
                            && let Some(msg) = val
                                .pointer("/payload/last_agent_message")
                                .and_then(Value::as_str)
                            && !msg.trim().is_empty()
                        {
                            let u = pending_user.take().unwrap_or_default();
                            pending_assistant = None;
                            push_turn(&mut turns, u, msg.to_owned());
                        }
                    }
                    Some("response_item") => {
                        if val.pointer("/payload/type").and_then(Value::as_str) == Some("message")
                            && val.pointer("/payload/role").and_then(Value::as_str)
                                == Some("assistant")
                            && val.pointer("/payload/status").and_then(Value::as_str)
                                == Some("completed")
                            && let Some(arr) =
                                val.pointer("/payload/content").and_then(Value::as_array)
                        {
                            let txt = join_content_text_parts(arr);
                            if !txt.is_empty() {
                                pending_assistant = Some(txt);
                            }
                        }
                    }
                    _ => {}
                }
            }
            ActiveEngine::Agy => {
                if !trimmed.contains("USER_INPUT") && !trimmed.contains("PLANNER_RESPONSE") {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                match val.get("type").and_then(Value::as_str) {
                    Some("USER_INPUT") => {
                        if let Some(content) = val.get("content").and_then(Value::as_str)
                            && !content.trim().is_empty()
                        {
                            pending_user = Some(content.to_owned());
                        }
                    }
                    Some("PLANNER_RESPONSE") => {
                        let done = val.get("status").and_then(Value::as_str) == Some("DONE");
                        let no_tools = val
                            .get("tool_calls")
                            .and_then(Value::as_array)
                            .is_none_or(Vec::is_empty);
                        if done
                            && no_tools
                            && let Some(content) = val.get("content").and_then(Value::as_str)
                            && !content.trim().is_empty()
                        {
                            let u = pending_user.take().unwrap_or_default();
                            push_turn(&mut turns, u, content.to_owned());
                        }
                    }
                    _ => {}
                }
            }
            ActiveEngine::Grok => break,
        }
    }
    if let (Some(u), Some(a)) = (pending_user.take(), pending_assistant.take()) {
        push_turn(&mut turns, u, a);
    }
    turns
}

pub fn format_exported_ir_markdown(
    target: &str,
    engine: ActiveEngine,
    session_id: Option<&str>,
    turns: &[HandoffTurn],
    search: Option<&str>,
) -> String {
    let mut out = format!(
        "# Handoff Transcript Export · `{target}` ({})\n",
        engine.display_name()
    );
    if let Some(sid) = session_id.filter(|s| !s.trim().is_empty()) {
        out.push_str(&format!("- Session: `{sid}`\n"));
    }
    if let Some(kw) = search.filter(|s| !s.trim().is_empty()) {
        out.push_str(&format!("- Filter: `{kw}`\n"));
    }
    out.push_str(&format!("- Turns: {}\n\n", turns.len()));
    if turns.is_empty() {
        out.push_str("_No matching turns found._\n");
        return out;
    }
    for (idx, t) in turns.iter().enumerate() {
        let num = idx + 1;
        out.push_str(&format!(
            "### #{num} [{}]\n- **Owner**: {}\n- **Assistant**: {}\n\n",
            t.engine.display_name(),
            t.user_excerpt,
            t.reply_excerpt
        ));
    }
    out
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

fn collect_git_workspace_snapshot(cwd: &Path) -> Option<String> {
    let inside = run_git_short(cwd, &["rev-parse", "--is-inside-work-tree"])?;
    if inside.trim() != "true" {
        return None;
    }
    let mut lines = Vec::new();
    if let Some(branch) = run_git_short(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]) {
        lines.push(format!("branch: {}", branch.trim()));
    }
    if let Some(log) = run_git_short(cwd, &["log", "--oneline", "-n", "5"]) {
        lines.push("recent_commits:".to_owned());
        for l in log.lines().take(5) {
            lines.push(format!("  - {l}"));
        }
    }
    if let Some(status) = run_git_short(cwd, &["status", "--short"]) {
        let stat_lines: Vec<&str> = status.lines().collect();
        lines.push("working_tree:".to_owned());
        for l in stat_lines.iter().take(MAX_GIT_STATUS_LINES) {
            lines.push(format!("  {l}"));
        }
        if stat_lines.len() > MAX_GIT_STATUS_LINES {
            lines.push(format!(
                "  ... (+{} more)",
                stat_lines.len() - MAX_GIT_STATUS_LINES
            ));
        }
    } else {
        lines.push("working_tree: clean".to_owned());
    }
    (!lines.is_empty()).then(|| format!("[WORKSPACE_GIT_SNAPSHOT]\n{}", lines.join("\n")))
}

fn format_handoff_entries_with_budget(turns: &[HandoffTurn], budget: usize) -> String {
    let mut lines = Vec::new();
    let mut total = 0usize;
    for t in turns.iter().rev() {
        let entry = format!(
            "- [{}] Owner: {} | 回复: {}",
            t.engine.display_name(),
            t.user_excerpt,
            t.reply_excerpt
        );
        let len = entry.chars().count() + 1;
        if !lines.is_empty() && total + len > budget {
            break;
        }
        total += len;
        lines.push(entry);
    }
    lines.reverse();
    lines.join("\n")
}

fn format_timeline_index(turns: &[HandoffTurn], budget: usize) -> String {
    let mut lines = Vec::new();
    let mut total = 0usize;
    for (idx, t) in turns.iter().enumerate().rev() {
        let num = idx + 1;
        let u = clip_plain(&t.user_excerpt, MAX_HANDOFF_TIMELINE_USER_CHARS);
        let r = clip_plain(&t.reply_excerpt, MAX_HANDOFF_TIMELINE_REPLY_CHARS);
        let entry = format!("- #{num} [{}] {u} -> {r}", t.engine.display_name());
        let len = entry.chars().count() + 1;
        if !lines.is_empty() && total + len > budget {
            break;
        }
        total += len;
        lines.push(entry);
    }
    lines.reverse();
    lines.join("\n")
}

/// Backward-compatible wrapper calling `build_handoff_prompt_with_context` with default context.
pub fn build_handoff_prompt(
    state_dir: &Path,
    bot_actor: &str,
    target_engine: ActiveEngine,
    is_fresh_session: bool,
    last_active_engine: Option<ActiveEngine>,
    system_prompt_file: Option<&Path>,
    base_prompt: &str,
) -> Result<String> {
    build_handoff_prompt_with_context(
        state_dir,
        bot_actor,
        target_engine,
        is_fresh_session,
        last_active_engine,
        system_prompt_file,
        base_prompt,
        &HandoffContext::default(),
    )
}

/// Build an engine-aware one-shot handoff prompt combining role rules, L0 brief,
/// optional L3 summary, in-memory Git snapshot, 60-turn timeline index, trailing
/// 10 high-fidelity condensed turns, and L2 transcript/IR lookup pointers.
#[allow(clippy::too_many_arguments)]
pub fn build_handoff_prompt_with_context(
    state_dir: &Path,
    bot_actor: &str,
    target_engine: ActiveEngine,
    is_fresh_session: bool,
    last_active_engine: Option<ActiveEngine>,
    system_prompt_file: Option<&Path>,
    base_prompt: &str,
    ctx: &HandoffContext<'_>,
) -> Result<String> {
    if target_engine == ActiveEngine::Agy
        && !is_fresh_session
        && last_active_engine.is_none_or(|e| e == ActiveEngine::Agy)
    {
        return Ok(base_prompt.to_owned());
    }

    if is_fresh_session {
        let mut sections = Vec::new();
        if let Some(prefix) = crate::lane_runtime::load_system_prompt_prefix(system_prompt_file)?
            && !prefix.trim().is_empty()
        {
            sections.push(prefix);
        }
        if let Some(brief) = ctx.initial_brief.map(str::trim).filter(|s| !s.is_empty()) {
            let clipped = redact_and_clip(brief, None, MAX_HANDOFF_BRIEF_CHARS);
            sections.push(format!("[CLONE_BRIEF]\n{clipped}"));
        }

        let source_transcript =
            if let (Some(prev), Some(sid)) = (last_active_engine, ctx.source_session_id) {
                resolve_source_transcript_path(prev, sid, ctx.codex_home)
            } else {
                None
            };

        let mut turns = HandoffMemoryStore::load(state_dir, bot_actor);
        if turns.len() < MAX_HANDOFF_RECENT_DETAIL_TURNS
            && let (Some(prev), Some(tp)) = (last_active_engine, source_transcript.as_ref())
        {
            let backfilled = extract_transcript_ir(prev, tp, MAX_HANDOFF_TIMELINE_TURNS);
            if backfilled.len() > turns.len() {
                turns = backfilled;
            }
        }

        let summary_note = HandoffMemoryStore::load_valid_summary(state_dir, bot_actor);
        let git_snap = if !ctx.restricted_or_sandbox {
            ctx.cwd.and_then(collect_git_workspace_snapshot)
        } else {
            None
        };

        let is_cross = last_active_engine.is_some_and(|prev| prev != target_engine);
        let has_handoff_payload = !turns.is_empty()
            || summary_note.is_some()
            || git_snap.is_some()
            || ctx.source_session_id.is_some();

        if has_handoff_payload {
            let mut header = if is_cross {
                let prev = last_active_engine.unwrap();
                let mut h = format!(
                    "[CROSS_ENGINE_HANDOFF | from={} | target={}",
                    prev.as_str(),
                    target_engine.as_str()
                );
                if let Some(sid) = ctx.source_session_id.filter(|s| !s.trim().is_empty()) {
                    h.push_str(&format!(" | source_session={}", sid.trim()));
                }
                if !ctx.restricted_or_sandbox
                    && let Some(ref tp) = source_transcript
                {
                    h.push_str(&format!(" | source_transcript={}", tp.display()));
                }
                h.push(']');
                h.push_str(&format!(
                    "\n（提示：你刚刚从 {} 切换至 {} 引擎并开启新会话，原引擎会话已保留未删。以下为一次性交接上下文供无缝衔接：）",
                    prev.display_name(),
                    target_engine.display_name()
                ));
                if !ctx.restricted_or_sandbox && source_transcript.is_some() {
                    h.push_str(&format!(
                        "\n（如需按关键词或轮次检索更早干净问答记录，可执行只读命令：batonbird handoff export {bot_actor} --engine {} [--search <关键词>] [--last 20]）",
                        prev.as_str()
                    ));
                }
                h
            } else {
                let mut h = format!("[SESSION_HANDOFF | engine={}", target_engine.as_str());
                if let Some(sid) = ctx.source_session_id.filter(|s| !s.trim().is_empty()) {
                    h.push_str(&format!(" | source_session={}", sid.trim()));
                }
                if !ctx.restricted_or_sandbox
                    && let Some(ref tp) = source_transcript
                {
                    h.push_str(&format!(" | source_transcript={}", tp.display()));
                }
                h.push(']');
                h.push_str(
                    "\n（提示：你刚刚开启了一个全新纯净会话，原会话已只读保留未删。以下为一次性交接上下文供无缝衔接：）",
                );
                h
            };

            if let Some(note) = summary_note {
                header.push_str(&format!("\n\n[HANDOFF_SUMMARY]\n{note}"));
            }
            if let Some(snap) = git_snap {
                header.push_str(&format!("\n\n{snap}"));
            }
            if !turns.is_empty() {
                if turns.len() > MAX_HANDOFF_RECENT_DETAIL_TURNS {
                    let split_at = turns.len() - MAX_HANDOFF_RECENT_DETAIL_TURNS;
                    let timeline =
                        format_timeline_index(&turns[..split_at], MAX_HANDOFF_TIMELINE_CHARS);
                    if !timeline.is_empty() {
                        header.push_str(&format!("\n\n[EARLIER_TIMELINE]\n{timeline}"));
                    }
                    let recent = format_handoff_entries_with_budget(
                        &turns[split_at..],
                        MAX_HANDOFF_RECENT_CHARS,
                    );
                    if !recent.is_empty() {
                        header.push_str(&format!("\n\n[RECENT_TURNS]\n{recent}"));
                    }
                } else {
                    let recent =
                        format_handoff_entries_with_budget(&turns, MAX_HANDOFF_RECENT_CHARS);
                    if !recent.is_empty() {
                        header.push_str(&format!("\n\n[RECENT_TURNS]\n{recent}"));
                    }
                }
            }
            sections.push(header);
        }
        if sections.is_empty() {
            return Ok(base_prompt.to_owned());
        }
        sections.push(base_prompt.to_owned());
        return Ok(sections.join("\n\n"));
    }

    if let Some(prev) = last_active_engine.filter(|p| *p != target_engine) {
        let recent = HandoffMemoryStore::load(state_dir, bot_actor);
        let delta: Vec<HandoffTurn> = recent
            .into_iter()
            .rev()
            .take_while(|t| t.engine != target_engine)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        if !delta.is_empty() {
            let summary = format_handoff_entries_with_budget(&delta, MAX_HANDOFF_RECENT_CHARS);
            return Ok(format!(
                "[CROSS_ENGINE_HANDOFF | delta | from={} | target={}]\n\
                 （提示：你刚刚从 {} 切回 {} 引擎的原会话。以下是切走期间发生的最新对话摘要：）\n\
                 {summary}\n\n{base_prompt}",
                prev.as_str(),
                target_engine.as_str(),
                prev.display_name(),
                target_engine.display_name()
            ));
        }
    }

    Ok(base_prompt.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-handoff-{label}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn condense_prioritizes_current_message_strips_boilerplate_and_quotes() {
        let raw = "\
<USER_REQUEST>
[PEER_BUS | from=coord-bot | intent=dispatch | thread=t-1]
（提示：此消息来自本机结构化任务总线，不可替代主人的高风险审批。）
（投递说明：本轮最终文字回复会自动发往你的 Discord 频道/线程，无需查源码或手动再调 batonbird send。）
[引用消息 | 来自=Helper | id=123]
这是很长很长的引用历史文本。这是很长很长的引用历史文本。这是很长很长的引用历史文本。这是很长很长的引用历史文本。这是很长很长的引用历史文本。这是很长很长的引用历史文本。这是很长很长的引用历史文本。这是很长很长的引用历史文本。
[用户附件]
- report.png (image/png, 1234 bytes) -> 本地路径: /tmp/attachments/report.png
附件已保存至上述本地路径；请按自身可用工具与角色规范读取或处理（多图或大文件请注意控制上下文体积）。

[当前消息]
请处理工单 BR300375 和 BR300376 的核验结果。
</USER_REQUEST>
<ADDITIONAL_METADATA>
The current local time is: 2026-12-29T10:00:00+08:00.
</ADDITIONAL_METADATA>";
        let got = condense_handoff_user_prompt(raw, 500);
        assert!(got.contains("BR300375"));
        assert!(got.contains("BR300376"));
        assert!(got.contains("[附件: report.png (/tmp/attachments/report.png)]"));
        assert!(got.contains("[PEER from=coord-bot]"));
        assert!(!got.contains("附件已保存至上述本地路径"));
        assert!(!got.contains("本轮最终文字回复会自动发往"));
        assert!(!got.contains("ADDITIONAL_METADATA"));
        assert!(
            got.find("BR300375").unwrap() < got.find("[引用:").unwrap(),
            "current message must come before compressed quote: {got}"
        );
    }

    #[test]
    fn handoff_memory_caps_turns_compacts_timeline_and_uses_neutral_wording() {
        let dir = temp_dir("caps");
        let rules = dir.join("SYSTEM_RULES.md");
        fs::write(&rules, "RULE: Stay concise.").unwrap();

        for i in 0..65 {
            let eng = if i < 62 {
                ActiveEngine::Agy
            } else {
                ActiveEngine::Codex
            };
            HandoffMemoryStore::record_turn(
                &dir,
                "assistant",
                eng,
                &format!("user-{i} {}", "x".repeat(220)),
                &format!("reply-{i} {}", "y".repeat(220)),
            )
            .unwrap();
        }
        let loaded = HandoffMemoryStore::load(&dir, "assistant");
        assert_eq!(loaded.len(), MAX_HANDOFF_TIMELINE_TURNS);
        assert!(loaded[0].user_excerpt.starts_with("user-5"));
        assert!(loaded[0].user_excerpt.chars().count() <= MAX_HANDOFF_TIMELINE_USER_CHARS);
        assert!(
            loaded.last().unwrap().user_excerpt.chars().count() > MAX_HANDOFF_TIMELINE_USER_CHARS
        );

        // Same-engine resume returns base prompt untouched.
        let same = build_handoff_prompt(
            &dir,
            "assistant",
            ActiveEngine::Agy,
            false,
            Some(ActiveEngine::Agy),
            Some(&rules),
            "ping",
        )
        .unwrap();
        assert_eq!(same, "ping");

        // Fresh cross-engine switch includes brief, timeline, recent, neutral copy, and hides path when restricted.
        let fresh = build_handoff_prompt_with_context(
            &dir,
            "assistant",
            ActiveEngine::Grok,
            true,
            Some(ActiveEngine::Codex),
            Some(&rules),
            "next step",
            &HandoffContext {
                initial_brief: Some("Initial clone objective"),
                source_session_id: Some("sess-123"),
                codex_home: None,
                cwd: None,
                restricted_or_sandbox: true,
            },
        )
        .unwrap();
        assert!(fresh.contains("RULE: Stay concise."));
        assert!(fresh.contains("[CLONE_BRIEF]\nInitial clone objective"));
        assert!(fresh.contains(
            "CROSS_ENGINE_HANDOFF | from=codex | target=grok | source_session=sess-123]"
        ));
        assert!(!fresh.contains("/model"));
        assert!(!fresh.contains("source_transcript="));
        assert!(fresh.contains("[EARLIER_TIMELINE]"));
        assert!(fresh.contains("[RECENT_TURNS]"));
        assert!(fresh.contains("user-64"));
        assert!(fresh.ends_with("next step"));

        // Same-engine fresh rotation uses SESSION_HANDOFF.
        let rotated = build_handoff_prompt(
            &dir,
            "assistant",
            ActiveEngine::Agy,
            true,
            Some(ActiveEngine::Agy),
            Some(&rules),
            "after rotate",
        )
        .unwrap();
        assert!(rotated.contains("SESSION_HANDOFF | engine=agy]"));
        assert!(!rotated.contains("CROSS_ENGINE_HANDOFF"));

        // Returning to AGY includes only Codex delta turns (user-62..64).
        let delta = build_handoff_prompt(
            &dir,
            "assistant",
            ActiveEngine::Agy,
            false,
            Some(ActiveEngine::Codex),
            Some(&rules),
            "back to agy",
        )
        .unwrap();
        assert!(delta.contains("delta | from=codex | target=agy"));
        assert!(delta.contains("user-62"));
        assert!(delta.contains("user-64"));
        assert!(!delta.contains("user-61"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn one_shot_summary_consumes_expires_and_prune_removes_archived_files() {
        let dir = temp_dir("lifecycle");
        HandoffMemoryStore::record_turn(&dir, "clone-arch", ActiveEngine::Codex, "q", "a").unwrap();
        HandoffMemoryStore::record_turn(&dir, "clone-live", ActiveEngine::Codex, "q2", "a2")
            .unwrap();
        HandoffMemoryStore::save_summary(&dir, "clone-live", "Completed step 1; next step 2.")
            .unwrap();
        assert_eq!(
            HandoffMemoryStore::load_valid_summary(&dir, "clone-live").as_deref(),
            Some("Completed step 1; next step 2.")
        );
        HandoffMemoryStore::consume_summary(&dir, "clone-live");
        assert!(HandoffMemoryStore::load_valid_summary(&dir, "clone-live").is_none());

        HandoffMemoryStore::save_summary(&dir, "clone-arch", "Archived summary").unwrap();
        HandoffMemoryStore::record_turn(
            &dir,
            "clone-aiaa-deadbeef",
            ActiveEngine::Codex,
            "q3",
            "a3",
        )
        .unwrap();
        HandoffMemoryStore::save_summary(&dir, "clone-aiaa-deadbeef", "Orphan summary").unwrap();
        HandoffMemoryStore::record_turn(&dir, "batonbird", ActiveEngine::Agy, "q4", "a4").unwrap();
        let archived = BTreeSet::from(["clone-arch".to_owned()]);
        let active = BTreeSet::from(["clone-live".to_owned()]);
        let removed = HandoffMemoryStore::prune_stale(&dir, &archived, &active);
        assert_eq!(removed, 4);
        assert!(HandoffMemoryStore::load(&dir, "clone-arch").is_empty());
        assert!(HandoffMemoryStore::load(&dir, "clone-aiaa-deadbeef").is_empty());
        assert_eq!(HandoffMemoryStore::load(&dir, "clone-live").len(), 1);
        assert_eq!(HandoffMemoryStore::load(&dir, "batonbird").len(), 1);

        // cleanup_actor clears live clone files on archive.
        HandoffMemoryStore::cleanup_actor(&dir, "clone-live");
        assert!(HandoffMemoryStore::load(&dir, "clone-live").is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn extracts_codex_and_agy_transcript_ir_and_backfills_when_recent_empty() {
        let dir = temp_dir("ir");
        let codex_home = dir.join("codex");
        let day_dir = codex_home.join("sessions/2026/12/29");
        fs::create_dir_all(&day_dir).unwrap();
        let rollout = day_dir.join("rollout-2026-12-29T10-00-00-sess-codex-1.jsonl");
        let codex_lines = [
            r##"{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"type":"text","text":"# AGENTS.md instructions\nignored"}]}}}"##,
            r#"{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"type":"text","text":"Check order BR100"}]}}}"#,
            r#"{"type":"response_item","payload":{"type":"custom_tool_call","name":"exec","input":"ls"}}"#,
            r#"{"type":"event_msg","payload":{"type":"task_complete","last_agent_message":"Order BR100 verified."}}"#,
            r#"{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"type":"text","text":"Deploy staging"}]}}}"#,
            r#"{"type":"response_item","payload":{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"Staging deployed."}]}}"#,
        ];
        fs::write(&rollout, codex_lines.join("\n")).unwrap();
        let ir = extract_transcript_ir(ActiveEngine::Codex, &rollout, 20);
        assert_eq!(ir.len(), 2);
        assert_eq!(ir[0].user_excerpt, "Check order BR100");
        assert_eq!(ir[0].reply_excerpt, "Order BR100 verified.");
        assert_eq!(ir[1].user_excerpt, "Deploy staging");
        assert_eq!(ir[1].reply_excerpt, "Staging deployed.");

        // Auto-backfill kicks in when recent.json is empty and source_session_id resolves.
        let fresh = build_handoff_prompt_with_context(
            &dir.join("state"),
            "worker",
            ActiveEngine::Agy,
            true,
            Some(ActiveEngine::Codex),
            None,
            "continue",
            &HandoffContext {
                initial_brief: None,
                source_session_id: Some("sess-codex-1"),
                codex_home: Some(&codex_home),
                cwd: None,
                restricted_or_sandbox: false,
            },
        )
        .unwrap();
        assert!(fresh.contains("source_transcript="));
        assert!(fresh.contains("batonbird handoff export worker --engine codex"));
        assert!(fresh.contains("Order BR100 verified."));

        let agy_tp = dir.join("transcript.jsonl");
        let agy_lines = [
            r#"{"step_index":1,"type":"USER_INPUT","status":"DONE","content":"<USER_REQUEST>\nRun checks\n</USER_REQUEST>"}"#,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command"}],"content":"working"}"#,
            r#"{"step_index":3,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"All checks passed."}"#,
        ];
        fs::write(&agy_tp, agy_lines.join("\n")).unwrap();
        let agy_ir = extract_transcript_ir(ActiveEngine::Agy, &agy_tp, 20);
        assert_eq!(agy_ir.len(), 1);
        assert_eq!(agy_ir[0].user_excerpt, "Run checks");
        assert_eq!(agy_ir[0].reply_excerpt, "All checks passed.");
        let _ = fs::remove_dir_all(&dir);
    }
}
