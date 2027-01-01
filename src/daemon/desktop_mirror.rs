//! Zero-token one-way mirror of native desktop turns (`USER_INPUT` with
//! `source: "USER_EXPLICIT"` + final `PLANNER_RESPONSE`) into the bound
//! private Discord channel or `desktop_actor` Clone Thread.
//!
//! Safety & anti-loop invariants:
//! - Opt-in (`mirror_desktop_turns: false` by default); permanently forbidden
//!   on `shared_locked`, `family_restricted`, and `shared_room` surfaces.
//! - Layer 1 isolation (`mirror_scope: "user_only"` default): mirrors native
//!   desktop `USER_INPUT (USER_EXPLICIT, DONE)` turns plus async completions
//!   strictly attributed to the originating human turn (within TTL and per-turn
//!   cap), excluding unrelated `batonbird wait` / peer-bus / cron wakeups.
//!   When `mirror_scope: "all"` is enabled, substantive collaboration,
//!   subagent, background-task, and scheduled wakeups are also mirrored L3
//!   silent with a compressed 1-line gray subtext header (zero raw envelopes).
//! - Layer 2 suppression: skips mirroring the assistant reply whenever the turn
//!   invoked `batonbird send`/`reply` or bumped `channel_reply_gen`.
//! - Layer 3 idempotency: `0600` persisted `last_mirrored_step_index`, starts
//!   at EOF (`backfill = 0`) on boot/enable, and posts strictly L3 silent
//!   (`flags: 4096`, `replied_user: false`, `allowed_mentions.parse: []`).
use crate::{
    daemon_config::MirrorScope,
    desktop_pull::{
        classify_generic_background_task, extract_generic_task_description,
        extract_schedule_task_label, is_passive_schedule_description,
        is_self_reply_or_send_command_str, is_uuid_like, parse_system_message_envelope,
        unquote_json_string,
    },
    discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
    i18n::{
        Locale, mirror_bg_task_header_with_label, mirror_collab_wakeup_header_with_subject,
        mirror_desktop_prompt_header, mirror_desktop_reply_header, mirror_local_notify_header,
        mirror_scheduled_wakeup_header_with_subject, mirror_subagent_wakeup_header,
        mirror_system_wakeup_header,
    },
    lane_runtime::{Result, ensure_private_dir},
    presentation::{
        OVERFLOW_TOTAL_CHARS, RenderContext, RenderEngine, render_for_discord_delivery_with_options,
    },
    preview::DiscordPreview,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

const MIRROR_CURSORS_FILE: &str = "mirror-cursors.json";
const FULL_TRANSCRIPT_NAME: &str = "transcript_full.jsonl";
const FULL_LOOKUP_TAIL_BYTES: u64 = 512 * 1024;
const FULL_LOOKUP_MAX_SCAN_LINES: usize = 20_000;
const FULL_LOOKUP_RETRY_ATTEMPTS: usize = 3;
const FULL_LOOKUP_RETRY_SLEEP_MS: u64 = 50;
const AUTO_REPLY_IDLE_BACKSTOP_GRACE: Duration = Duration::from_secs(8);
const IN_FLIGHT_RECOVERY_MAX_AGE_SECS: i64 = 2 * 3600;
const IN_FLIGHT_RECOVERY_MAX_SCAN_BYTES: u64 = 8 * 1024 * 1024;
const IN_FLIGHT_RECOVERY_CHUNK_BYTES: u64 = 256 * 1024;
const SAME_TICK_PACE_MS: u64 = 150;
const ASYNC_ANCHOR_TTL: Duration = Duration::from_secs(30 * 60);
const MAX_ASYNC_REPLIES_PER_TURN: u32 = 3;
const MAX_PENDING_IDS: usize = 64;
const MAX_CORRELATION_ENTRIES: usize = 32;
const BG_TASK_SPAWN_MARKER: &str = "Tool is running as a background task with task id:";
const CREATED_SUBAGENT_MARKER: &str = "Created the following subagent:";

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct MirrorCursorFile {
    version: u32,
    cursors: BTreeMap<String, u64>,
}

/// Persistent `0600` store tracking the highest mirrored `step_index` per target.
pub struct MirrorCursorStore {
    path: PathBuf,
    state: Mutex<MirrorCursorFile>,
}

impl MirrorCursorStore {
    pub fn open(state_dir: &Path) -> Result<Self> {
        ensure_private_dir(state_dir)?;
        let path = state_dir.join(MIRROR_CURSORS_FILE);
        let state = if path.exists() {
            let raw = fs::read(&path).map_err(|_| "mirror_cursors_read")?;
            serde_json::from_slice::<MirrorCursorFile>(&raw).unwrap_or(MirrorCursorFile {
                version: 1,
                cursors: BTreeMap::new(),
            })
        } else {
            MirrorCursorFile {
                version: 1,
                cursors: BTreeMap::new(),
            }
        };
        Ok(Self {
            path,
            state: Mutex::new(state),
        })
    }

    fn persist_locked(&self, state: &MirrorCursorFile) -> Result<()> {
        let parent = self.path.parent().ok_or("mirror_cursors_path")?;
        ensure_private_dir(parent)?;
        let mut bytes = serde_json::to_vec_pretty(state).map_err(|_| "mirror_cursors_encode")?;
        bytes.push(b'\n');
        crate::platform::fs::write_private_file_atomic(&self.path, &bytes)
            .map_err(|_| "mirror_cursors_write")
    }

    pub fn get(&self, key: &str) -> u64 {
        self.state
            .lock()
            .ok()
            .and_then(|s| s.cursors.get(key).copied())
            .unwrap_or(0)
    }

    pub fn advance(&self, key: &str, step_index: u64) {
        if let Ok(mut state) = self.state.lock() {
            let prev = state.cursors.get(key).copied().unwrap_or(0);
            if step_index > prev {
                state.version = 1;
                state.cursors.insert(key.to_owned(), step_index);
                let _ = self.persist_locked(&state);
            }
        }
    }

    pub fn reset(&self, key: &str) {
        if let Ok(mut state) = self.state.lock()
            && state.cursors.remove(key).is_some()
        {
            state.version = 1;
            let _ = self.persist_locked(&state);
        }
    }
}

fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/' | '+' | '=' | ':')
}

fn is_discord_token_shape(tok: &str) -> bool {
    let mut parts = tok.split('.');
    let (Some(p1), Some(p2), Some(p3), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let ok_seg = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    };
    p1.len() >= 24 && p2.len() == 6 && p3.len() >= 27 && ok_seg(p1) && ok_seg(p2) && ok_seg(p3)
}

fn scrub_prefixed_tokens(line: &str) -> String {
    const SECRET_PREFIXES: &[&str] = &[
        "sk-",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "xapp-",
        "AIza",
        "AKIA",
        "glpat-",
    ];
    let mut out = String::with_capacity(line.len());
    let mut i = 0usize;
    while i < line.len() {
        let rest = &line[i..];
        let matched = SECRET_PREFIXES.iter().find(|p| rest.starts_with(**p));
        if let Some(prefix) = matched {
            let prev_ok = i == 0
                || line[..i]
                    .chars()
                    .next_back()
                    .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
            if prev_ok {
                let mut end = i + prefix.len();
                while end < line.len() {
                    let Some(ch) = line[end..].chars().next() else {
                        break;
                    };
                    if is_token_char(ch) && ch != ':' {
                        end += ch.len_utf8();
                    } else {
                        break;
                    }
                }
                if end - (i + prefix.len()) >= 8 {
                    out.push_str("[REDACTED]");
                    i = end;
                    continue;
                }
            }
        }
        let Some(ch) = rest.chars().next() else {
            break;
        };
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
            let prev_ok = i == 0
                || line[..i]
                    .chars()
                    .next_back()
                    .is_none_or(|c| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.')));
            if prev_ok {
                let mut end = i;
                while end < line.len() {
                    let Some(c2) = line[end..].chars().next() else {
                        break;
                    };
                    if c2.is_ascii_alphanumeric() || matches!(c2, '_' | '-' | '.') {
                        end += c2.len_utf8();
                    } else {
                        break;
                    }
                }
                if is_discord_token_shape(&line[i..end]) {
                    out.push_str("[REDACTED]");
                    i = end;
                    continue;
                }
            }
        }
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn scrub_auth_schemes(line: &str) -> String {
    let lower = line.to_ascii_lowercase();
    let mut out = String::with_capacity(line.len());
    let mut i = 0usize;
    while i < line.len() {
        let rem_low = &lower[i..];
        let hit = ["bearer ", "bot ", "basic "]
            .iter()
            .find(|s| rem_low.starts_with(**s));
        if let Some(scheme) = hit {
            let prev_ok = i == 0
                || line[..i]
                    .chars()
                    .next_back()
                    .is_none_or(|c| !c.is_ascii_alphanumeric());
            if prev_ok {
                let tok_start = i + scheme.len();
                let mut end = tok_start;
                while end < line.len() {
                    let Some(ch) = line[end..].chars().next() else {
                        break;
                    };
                    if is_token_char(ch) {
                        end += ch.len_utf8();
                    } else {
                        break;
                    }
                }
                if end - tok_start >= 8 {
                    out.push_str(&line[i..tok_start]);
                    out.push_str("[REDACTED]");
                    i = end;
                    continue;
                }
            }
        }
        let Some(ch) = line[i..].chars().next() else {
            break;
        };
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn scrub_kv_secrets(line: &str) -> String {
    const KEYS: &[&str] = &[
        "authorization:",
        "api_key=",
        "api_key:",
        "apikey=",
        "apikey:",
        "secret=",
        "secret:",
        "password=",
        "password:",
        "passwd=",
        "passwd:",
        "token=",
        "token:",
    ];
    let lower = line.to_ascii_lowercase();
    let mut out = String::with_capacity(line.len());
    let mut i = 0usize;
    while i < line.len() {
        let rem_low = &lower[i..];
        if let Some(k) = KEYS.iter().find(|k| rem_low.starts_with(**k)) {
            let prev_ok = i == 0
                || line[..i]
                    .chars()
                    .next_back()
                    .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
            if prev_ok {
                let mut val_start = i + k.len();
                while val_start < line.len() && line.as_bytes()[val_start] == b' ' {
                    val_start += 1;
                }
                let quote = line[val_start..]
                    .chars()
                    .next()
                    .filter(|c| matches!(c, '"' | '\''));
                let mut end = val_start + quote.map_or(0, char::len_utf8);
                let content_start = end;
                while end < line.len() {
                    let Some(ch) = line[end..].chars().next() else {
                        break;
                    };
                    if let Some(q) = quote {
                        if ch == q {
                            break;
                        }
                        end += ch.len_utf8();
                    } else if is_token_char(ch) {
                        end += ch.len_utf8();
                    } else {
                        break;
                    }
                }
                let val_slice = &line[content_start..end];
                if !val_slice.is_empty() && !val_slice.starts_with("[REDACTED") {
                    out.push_str(&line[i..content_start]);
                    out.push_str("[REDACTED]");
                    i = end;
                    continue;
                }
            }
        }
        let Some(ch) = line[i..].chars().next() else {
            break;
        };
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn scrub_local_paths(line: &str, workspace_root: Option<&Path>, home_dir: Option<&Path>) -> String {
    let mut s = line.to_owned();
    if let Some(ws) = workspace_root.and_then(Path::to_str) {
        let trimmed = ws.trim_end_matches('/');
        if !trimmed.is_empty() {
            s = s.replace(&format!("{trimmed}/"), "./");
            s = s.replace(trimmed, ".");
        }
    }
    if let Some(home) = home_dir.and_then(Path::to_str) {
        let trimmed = home.trim_end_matches('/');
        if !trimmed.is_empty() {
            s = s.replace(&format!("{trimmed}/"), "~/");
        }
    }
    s = crate::live_trace::abbreviate_home_paths(&s);
    s
}

/// Multi-line secret and local-path redactor preserving Markdown structure.
pub fn redact_mirror_text(
    raw: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
) -> String {
    let mut out = Vec::new();
    let mut in_pem_block = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("-----BEGIN ") && trimmed.contains("PRIVATE KEY-----") {
            in_pem_block = true;
            out.push("[REDACTED_PRIVATE_KEY]".to_owned());
            continue;
        }
        if in_pem_block {
            if trimmed.starts_with("-----END ") && trimmed.contains("PRIVATE KEY-----") {
                in_pem_block = false;
            }
            continue;
        }
        let s1 = scrub_auth_schemes(line);
        let s2 = scrub_kv_secrets(&s1);
        let s3 = scrub_prefixed_tokens(&s2);
        let s4 = scrub_local_paths(&s3, workspace_root, home_dir);
        out.push(s4);
    }
    out.join("\n")
}

fn is_slash_control_command(text: &str) -> bool {
    let trimmed = text.trim();
    let Some(after) = trimmed.strip_prefix('/') else {
        return false;
    };
    let first = after.split_whitespace().next().unwrap_or("");
    first.len() >= 2
        && !first.contains('/')
        && first
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn is_pasted_bus_envelope(text: &str) -> bool {
    let trimmed = text.trim_start();
    trimmed.starts_with("[PEER_BUS")
        || trimmed.starts_with("[LOCAL_NOTIFY")
        || trimmed.starts_with("[FEDERATION")
}

fn is_silent_reply_marker(text: &str) -> bool {
    let t = text.trim();
    t.is_empty() || t.eq_ignore_ascii_case("NO_REPLY") || t.eq_ignore_ascii_case("SILENT")
}

fn line_has_silent_directive(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return false;
    }
    let low = trimmed.to_ascii_lowercase();
    if matches!(low.as_str(), "no_reply" | "silent") {
        return true;
    }
    for tag in ["[silent]", "[no_mirror]"] {
        if let Some(rest) = low.strip_prefix(tag)
            && (rest.is_empty()
                || rest.starts_with(|c: char| {
                    c.is_whitespace() || matches!(c, ':' | '：' | '-' | '·' | '|' | ',' | '，')
                }))
        {
            return true;
        }
    }
    false
}

/// Explicit opt-out token (`[SILENT]` / `[NO_MIRROR]`) on the first or last
/// non-empty line of a `SystemWakeup` reply so internal deferral memos never
/// spam Discord while desktop session history stays intact.
fn record_desktop_auto_reply_cockpit(
    clones: Option<&super::clone::CloneRegistry>,
    clone_id: Option<&str>,
    actor: &str,
    channel: u64,
    first_sent_id: Option<Id>,
    summary: Option<&str>,
    is_delegate: bool,
) {
    if is_delegate {
        let _ = super::cockpit::clear_stale_failure_for_channel(channel);
        return;
    }
    if let Some(rec) = clones.and_then(|cs| {
        clone_id
            .and_then(|cid| cs.get(cid))
            .or_else(|| cs.find_by_thread_id(channel))
    }) {
        if rec.status == super::clone::CloneStatus::Active
            && !crate::collab::is_restricted_shared_domain(&rec.trust_domain)
        {
            super::cockpit::record_recent_completion(
                &rec.owner_bot,
                channel,
                first_sent_id.map(Id::get),
                true,
                true,
                summary,
            );
        }
        return;
    }
    super::cockpit::record_recent_completion(
        actor,
        channel,
        first_sent_id.map(Id::get),
        false,
        true,
        summary,
    );
}

pub(crate) fn is_explicit_silent_directive(raw: &str) -> bool {
    let mut non_empty = raw.lines().map(str::trim).filter(|l| !l.is_empty());
    let Some(first) = non_empty.next() else {
        return true;
    };
    if line_has_silent_directive(first) {
        return true;
    }
    non_empty.next_back().is_some_and(line_has_silent_directive)
}

fn is_silent_directive_delim(c: char) -> bool {
    c.is_whitespace() || matches!(c, ':' | '：' | '-' | '—' | '·' | '|' | ',' | '，')
}

fn strip_leading_silent_tag(mut s: &str) -> &str {
    loop {
        let trimmed = s.trim_start();
        let low = trimmed.to_ascii_lowercase();
        let mut stripped = None;
        for tag in ["**[silent]**", "**[no_mirror]**", "[silent]", "[no_mirror]"] {
            if let Some(after) = low.strip_prefix(tag) {
                let consumed = trimmed.len() - after.len();
                let tail = &trimmed[consumed..];
                if tail.is_empty() {
                    stripped = Some("");
                    break;
                }
                if tail.starts_with(is_silent_directive_delim) {
                    // Preserve grammatical English prose like "`[SILENT]` suppresses ...":
                    // horizontal whitespace only followed by an ASCII lowercase letter.
                    let after_horiz = tail.trim_start_matches([' ', '\t']);
                    let only_horiz_ws = after_horiz.len() < tail.len()
                        && !after_horiz.starts_with(is_silent_directive_delim);
                    if only_horiz_ws
                        && after_horiz
                            .chars()
                            .next()
                            .is_some_and(|c| c.is_ascii_lowercase())
                    {
                        return s;
                    }
                    stripped = Some(tail.trim_start_matches(is_silent_directive_delim));
                    break;
                }
            }
        }
        match stripped {
            Some(next) if next.len() < s.len() => s = next,
            _ => return s,
        }
    }
}

fn strip_trailing_silent_tag(mut s: &str) -> &str {
    loop {
        let trimmed = s.trim_end();
        let low = trimmed.to_ascii_lowercase();
        let mut stripped = None;
        for tag in ["**[silent]**", "**[no_mirror]**", "[silent]", "[no_mirror]"] {
            if let Some(before) = low.strip_suffix(tag) {
                let head = &trimmed[..before.len()];
                if head.is_empty() || head.ends_with(is_silent_directive_delim) {
                    stripped = Some(head.trim_end_matches(is_silent_directive_delim));
                    break;
                }
            }
        }
        match stripped {
            Some(next) if next.len() < s.len() => s = next,
            _ => return s,
        }
    }
}

/// Strip accidental leading/trailing `[SILENT]` / `[NO_MIRROR]` protocol tags
/// from human replies when `desktop_reply_mode: "auto"` or `UserExplicit`
/// mirroring refuses to silence the reply. Falls back to `raw.trim()` if
/// stripping would leave empty content.
pub(crate) fn strip_accidental_silent_directives(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let after_lead = strip_leading_silent_tag(trimmed);
    let after_both = strip_trailing_silent_tag(after_lead).trim();
    if after_both.is_empty() {
        trimmed.to_owned()
    } else {
        after_both.to_owned()
    }
}

fn is_listener_heartbeat_reply(raw: &str) -> bool {
    if is_silent_reply_marker(raw) {
        return true;
    }
    let trimmed = raw.trim().trim_matches(|c: char| {
        c.is_whitespace() || matches!(c, '.' | '。' | '!' | '！' | ',' | '，' | '✅' | '⏳' | '·')
    });
    if trimmed.is_empty() || trimmed.chars().count() > 48 {
        return false;
    }
    let low = trimmed.to_ascii_lowercase();
    matches!(
        trimmed,
        "已恢复监听" | "恢复监听" | "监听已恢复" | "已重新挂载监听" | "已挂起监听" | "已重挂监听"
    ) || matches!(
        low.as_str(),
        "listener resumed" | "listener active" | "resumed listening" | "waiting for next message"
    )
}

fn extract_background_task_id(content: &str) -> Option<String> {
    let rest = content.split_once(BG_TASK_SPAWN_MARKER)?.1;
    let tok = rest
        .trim_start()
        .split(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | ')'))
        .next()?
        .trim();
    (!tok.is_empty()).then(|| tok.to_owned())
}

fn extract_created_subagent_id(content: &str) -> Option<String> {
    let rest = content.split_once(CREATED_SUBAGENT_MARKER)?.1;
    let start = rest.find('{')?;
    let val: Value = serde_json::Deserializer::from_str(&rest[start..])
        .into_iter::<Value>()
        .next()?
        .ok()?;
    let cid = val["conversationId"].as_str()?.trim();
    is_uuid_like(cid).then(|| cid.to_owned())
}

fn extract_finished_task_id(content: &str) -> Option<String> {
    let after = content.split_once("Task id \"")?.1;
    let (tid, tail) = after.split_once('"')?;
    let clean = tid.trim();
    let t = tail.trim_start();
    ((t.starts_with("finished") || t.starts_with("was canceled") || t.starts_with("was cancelled"))
        && !clean.is_empty())
    .then(|| clean.to_owned())
}

fn sanitize_sender_label(raw: &str) -> Option<String> {
    let clean: String = raw
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    (!clean.is_empty()).then(|| clean.chars().take(40).collect())
}

fn extract_clean_mirror_subject(
    raw: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    max_cols: usize,
) -> Option<String> {
    let filtered: Vec<&str> = raw
        .lines()
        .filter(|l| {
            let t = l.trim_start();
            !(t.starts_with("[PEER_BUS")
                || t.starts_with("[LOCAL_NOTIFY")
                || t.starts_with("[FEDERATION")
                || t.starts_with("（提示：此消息来自")
                || t.starts_with("（投递说明：")
                || t.starts_with(super::sidecar::PUSH_NOTE_PREFIX_ZH)
                || t.starts_with(super::sidecar::PUSH_NOTE_PREFIX_EN))
        })
        .collect();
    let joined = filtered.join("\n");
    let redacted = redact_mirror_text(joined.trim(), workspace_root, home_dir);
    crate::live_trace::extract_task_subject(&redacted, workspace_root, max_cols)
}

fn parse_envelope_meta(text: &str) -> Option<(Option<String>, bool, bool, Option<String>)> {
    let trimmed = text.trim_start();
    let is_bus = trimmed.starts_with("[PEER_BUS")
        || trimmed.starts_with("[LOCAL_NOTIFY")
        || trimmed.starts_with("[FEDERATION")
        || text.contains("[PEER_BUS |")
        || text.contains("[LOCAL_NOTIFY |")
        || text.contains("[FEDERATION |");
    if !is_bus {
        return None;
    }
    let header_line = text
        .lines()
        .find(|l| {
            let t = l.trim_start();
            t.starts_with("[PEER_BUS")
                || t.starts_with("[LOCAL_NOTIFY")
                || t.starts_with("[FEDERATION")
        })
        .unwrap_or(trimmed);
    let header_trim = header_line.trim_start();
    let is_local_notify = header_trim.starts_with("[LOCAL_NOTIFY");
    let inner = header_trim
        .trim_start_matches('[')
        .split(']')
        .next()
        .unwrap_or("");
    let mut sender = None;
    let mut is_handback = false;
    for part in inner.split('|').map(str::trim) {
        if let Some(raw_from) = part.strip_prefix("from=") {
            let from_clean = raw_from.trim();
            if let Some((_, rest)) = from_clean.split_once('(') {
                let lbl = rest.strip_suffix(')').unwrap_or(rest);
                sender = sanitize_sender_label(lbl);
            }
            if sender.is_none() {
                sender = sanitize_sender_label(from_clean);
            }
        } else if let Some(intent) = part.strip_prefix("intent=")
            && intent.trim().eq_ignore_ascii_case("handback")
        {
            is_handback = true;
        }
    }
    let raw_body = (!text.trim().is_empty()).then(|| text.to_owned());
    Some((sender, is_handback, is_local_notify, raw_body))
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum WaitSystemKind {
    ListenerChurn,
    DiscordHumanInbound,
    BusWakeup {
        sender: Option<String>,
        is_handback: bool,
        is_local_notify: bool,
        prompt_body: Option<String>,
    },
}

fn classify_wait_system_message(content: &str) -> Option<WaitSystemKind> {
    if content
        .trim_start()
        .starts_with(super::sidecar::DISCORD_INBOUND_MARKER)
    {
        return Some(WaitSystemKind::DiscordHumanInbound);
    }
    let looks_like_wait_output = content.contains("Command output:")
        || content.trim_start().starts_with('{')
        || content.contains("batonbird wait")
        || content.contains("agent-relay wait");
    if !looks_like_wait_output {
        return None;
    }
    let search_slice = content
        .split_once("Command output:")
        .map_or(content, |(_, tail)| tail);
    let json_start = search_slice.find('{')?;
    let val: Value = serde_json::Deserializer::from_str(&search_slice[json_start..])
        .into_iter::<Value>()
        .next()?
        .ok()?;
    if val["ok"].as_bool() == Some(true) && val["mode"].as_str() == Some("desktop_push") {
        return Some(WaitSystemKind::ListenerChurn);
    }
    if val["ok"].as_bool() == Some(false) {
        let err = val["error"].as_str().unwrap_or("");
        if matches!(err, "replaced" | "timeout" | "stopping") {
            return Some(WaitSystemKind::ListenerChurn);
        }
        return None;
    }
    if val["ok"].as_bool() == Some(true)
        && let Some(item) = val.get("item").filter(|v| v.is_object())
    {
        let prompt = item["prompt"].as_str().unwrap_or("");
        let one_way = item["one_way_wakeup"].as_bool().unwrap_or(false);
        if let Some((env_sender, is_handback, is_local_notify, body)) = parse_envelope_meta(prompt)
        {
            let sender = item["sender_label"]
                .as_str()
                .and_then(sanitize_sender_label)
                .or(env_sender)
                .or_else(|| {
                    item["sender_actor"]
                        .as_str()
                        .and_then(sanitize_sender_label)
                });
            return Some(WaitSystemKind::BusWakeup {
                sender,
                is_handback,
                is_local_notify,
                prompt_body: body,
            });
        }
        if one_way {
            let sender = item["sender_label"]
                .as_str()
                .and_then(sanitize_sender_label)
                .or_else(|| {
                    item["sender_actor"]
                        .as_str()
                        .and_then(sanitize_sender_label)
                });
            return Some(WaitSystemKind::BusWakeup {
                sender,
                is_handback: false,
                is_local_notify: false,
                prompt_body: (!prompt.trim().is_empty()).then(|| prompt.to_owned()),
            });
        }
        if item.get("msg_id").is_some() && item.get("channel").is_some() {
            return Some(WaitSystemKind::DiscordHumanInbound);
        }
    }
    None
}

fn is_scheduled_system_message(sender: &str, content: &str) -> bool {
    let low_sender = sender.to_ascii_lowercase();
    let trimmed = content.trim_start();
    trimmed.starts_with("Cron:")
        || trimmed.starts_with("Timer:")
        || trimmed.starts_with("[SCHEDULE")
        || content.contains("\nCron:")
        || content.contains("[SCHEDULE |")
        || content.contains("scheduled task")
        || low_sender.contains("cron")
        || low_sender.contains("timer")
        || low_sender.contains("schedule")
}

fn bounded_insert_map<V>(map: &mut BTreeMap<String, V>, key: String, value: V) {
    if !map.contains_key(&key) {
        while map.len() >= MAX_CORRELATION_ENTRIES {
            if map.pop_first().is_none() {
                break;
            }
        }
    }
    map.insert(key, value);
}

fn bounded_insert(set: &mut BTreeSet<String>, value: String) {
    if set.contains(&value) {
        return;
    }
    while set.len() >= MAX_PENDING_IDS {
        if set.pop_first().is_none() {
            break;
        }
    }
    set.insert(value);
}

fn has_truncated_content(val: &Value) -> bool {
    val["truncated_fields"]
        .as_array()
        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("content")))
}

/// On-demand bounded lookup into sibling `transcript_full.jsonl` with a short
/// retry loop (`<= 150ms` total outside tests) to absorb millisecond flush lag
/// between compact `transcript.jsonl` and `transcript_full.jsonl`.
fn lookup_full_transcript_content_with_retry(
    compact_path: &Path,
    step_index: u64,
    expected_type: &str,
) -> Option<String> {
    for attempt in 0..FULL_LOOKUP_RETRY_ATTEMPTS {
        if let Some(found) = lookup_full_transcript_content(compact_path, step_index, expected_type)
        {
            return Some(found);
        }
        if attempt + 1 < FULL_LOOKUP_RETRY_ATTEMPTS && !cfg!(test) {
            thread::sleep(Duration::from_millis(FULL_LOOKUP_RETRY_SLEEP_MS));
        }
    }
    None
}

/// On-demand bounded lookup into sibling `transcript_full.jsonl` when the
/// compact record marks `"content"` in `truncated_fields`.
pub fn lookup_full_transcript_content(
    compact_path: &Path,
    step_index: u64,
    expected_type: &str,
) -> Option<String> {
    let full_path = compact_path.with_file_name(FULL_TRANSCRIPT_NAME);
    let mut file = File::open(&full_path).ok()?;
    let meta = file.metadata().ok()?;
    let len = meta.len();

    // Fast path: reverse-scan last 512 KiB.
    let start = len.saturating_sub(FULL_LOOKUP_TAIL_BYTES);
    if file.seek(SeekFrom::Start(start)).is_ok() {
        let mut buf = Vec::new();
        if file
            .take(FULL_LOOKUP_TAIL_BYTES)
            .read_to_end(&mut buf)
            .is_ok()
        {
            let text = String::from_utf8_lossy(&buf);
            let lines: Vec<&str> = text.lines().collect();
            for (idx, line) in lines.iter().enumerate().rev() {
                if start > 0 && idx == 0 {
                    continue;
                }
                if let Some(found) = match_step_content(line, step_index, expected_type) {
                    return Some(found);
                }
            }
        }
    }

    if start == 0 {
        return None;
    }

    // Fallback: bounded streaming scan from beginning (no full-file RAM load).
    let file2 = File::open(&full_path).ok()?;
    let reader = BufReader::new(file2);
    for (idx, line_res) in reader.lines().enumerate() {
        if idx >= FULL_LOOKUP_MAX_SCAN_LINES {
            break;
        }
        let Ok(line) = line_res else {
            break;
        };
        if let Some(found) = match_step_content(&line, step_index, expected_type) {
            return Some(found);
        }
    }
    None
}

fn match_step_content(line: &str, step_index: u64, expected_type: &str) -> Option<String> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return None;
    }
    let val: Value = serde_json::from_str(trimmed).ok()?;
    if val["step_index"].as_u64() != Some(step_index) || val["type"].as_str() != Some(expected_type)
    {
        return None;
    }
    val["content"].as_str().map(str::to_owned)
}

fn strip_xml_blocks(input: &str, tag: &str) -> (String, bool) {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut cur = input.to_owned();
    let mut changed = false;
    while let Some(start) = cur.find(&open) {
        changed = true;
        let after_open = start + open.len();
        if let Some(rel_end) = cur[after_open..].find(&close) {
            let end = after_open + rel_end + close.len();
            cur.replace_range(start..end, "");
        } else {
            cur.truncate(start);
            break;
        }
    }
    (cur, changed)
}

/// Strip Antigravity desktop XML wrapper envelopes (`<USER_REQUEST>`,
/// `<ADDITIONAL_METADATA>`, `<USER_SETTINGS_CHANGE>`) from raw `USER_INPUT`
/// records while leaving ordinary prose and inline XML code blocks intact.
pub fn strip_desktop_user_input_wrappers(raw: &str) -> String {
    let trimmed = raw.trim();
    let starts_with_wrapper = trimmed.starts_with("<USER_REQUEST>")
        || trimmed.starts_with("<ADDITIONAL_METADATA>")
        || trimmed.starts_with("<USER_SETTINGS_CHANGE>");
    if !starts_with_wrapper {
        return trimmed.to_owned();
    }

    let (without_meta, _) = strip_xml_blocks(trimmed, "ADDITIONAL_METADATA");
    let (without_sys, _) = strip_xml_blocks(&without_meta, "USER_SETTINGS_CHANGE");
    let candidate = without_sys.trim();
    if let Some(inner) = candidate.strip_prefix("<USER_REQUEST>") {
        let body = if let Some((paired, _)) = inner.split_once("</USER_REQUEST>") {
            paired
        } else {
            inner
        };
        return body.trim().to_owned();
    }
    candidate.to_owned()
}

pub fn format_mirrored_user_prompt(
    raw: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    locale: Locale,
) -> String {
    let unwrapped = strip_desktop_user_input_wrappers(raw);
    let cleaned = redact_mirror_text(unwrapped.trim(), workspace_root, home_dir);
    let quoted = cleaned
        .lines()
        .map(|l| {
            if l.is_empty() {
                ">".to_owned()
            } else {
                format!("> {l}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("{}\n{quoted}", mirror_desktop_prompt_header(locale))
}

pub(crate) fn format_mirrored_assistant_reply_with_decoration(
    raw: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    locale: Locale,
    decoration: Option<&super::model_badge::BadgeDecoration>,
) -> String {
    let stripped = strip_accidental_silent_directives(raw);
    let cleaned = redact_mirror_text(stripped.trim(), workspace_root, home_dir);
    let formatted = format!("{}\n{cleaned}", mirror_desktop_reply_header(locale));
    match decoration {
        Some(dec) => super::model_badge::apply_decoration_to_top_header_text(&formatted, dec),
        None => formatted,
    }
}

pub fn format_mirrored_assistant_reply(
    raw: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    locale: Locale,
) -> String {
    format_mirrored_assistant_reply_with_decoration(raw, workspace_root, home_dir, locale, None)
}

fn emit_mirror_failure(mut obj: serde_json::Value, err: Option<crate::preview::DiscordHttpError>) {
    if let Some(e) = err {
        if let Some(status) = e.status {
            obj["status"] = serde_json::json!(status);
        }
        if let Some(code) = e.discord_code {
            obj["discord_code"] = serde_json::json!(code);
        }
    }
    let _ = super::emit(obj);
}

#[allow(clippy::too_many_arguments)]
fn send_l3_silent(
    api: &DiscordPreview,
    channel: Id,
    formatted: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    locale: Locale,
    max_inline_chars: usize,
    render_diagrams: bool,
) -> bool {
    let plan = render_for_discord_delivery_with_options(
        formatted,
        &RenderContext {
            engine: RenderEngine::Agy,
            workspace_root,
            home_dir,
        },
        locale,
        max_inline_chars,
        render_diagrams,
    );
    super::turn::send_standalone_with_options(
        api,
        channel,
        &plan,
        FLAG_SUPPRESS_NOTIFICATIONS,
        None,
        None,
        None,
    )
    .is_ok()
}

#[allow(clippy::too_many_arguments)]
fn send_l1_auto_reply(
    api: &DiscordPreview,
    channel: Id,
    reply_to: Id,
    raw: &str,
    owner_id: Option<u64>,
    ping_owner_on_reply: bool,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    locale: Locale,
    max_inline_chars: usize,
    render_diagrams: bool,
    decoration: Option<&super::model_badge::BadgeDecoration>,
) -> Option<Vec<Id>> {
    let sanitized = strip_accidental_silent_directives(raw);
    let cleaned = redact_mirror_text(sanitized.trim(), workspace_root, home_dir);
    let plan = render_for_discord_delivery_with_options(
        &cleaned,
        &RenderContext {
            engine: RenderEngine::Agy,
            workspace_root,
            home_dir,
        },
        locale,
        max_inline_chars,
        render_diagrams,
    );
    super::turn::send_standalone_with_options_and_decoration(
        api,
        channel,
        &plan,
        0,
        None,
        owner_id,
        Some((reply_to, !ping_owner_on_reply)),
        decoration,
    )
    .ok()
    .filter(|ids| !ids.is_empty())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MirrorTurnKind {
    UserExplicit,
    AsyncContinuation,
    SystemWakeup,
    DiscordAutoReply {
        msg_id: u64,
        channel: u64,
        from_async_wakeup: bool,
        reply_user_id: Option<u64>,
    },
}

impl MirrorTurnKind {
    fn allows_explicit_silent_directive(self) -> bool {
        matches!(
            self,
            Self::SystemWakeup
                | Self::AsyncContinuation
                | Self::DiscordAutoReply {
                    from_async_wakeup: true,
                    ..
                }
        )
    }
}

pub(crate) enum StartupAutoReplyRecovery {
    None,
    ResumedActive {
        item: Box<crate::desktop_pull::DesktopQueueItem>,
        seed: crate::desktop_pull::InitialTraceSeed,
        scan_end_offset: u64,
    },
    DeliveredMissed {
        #[cfg_attr(not(test), allow(dead_code))]
        msg_id: u64,
        #[cfg_attr(not(test), allow(dead_code))]
        step: u64,
        scan_end_offset: u64,
    },
    SettledWithoutSend {
        #[allow(dead_code)]
        msg_id: u64,
        scan_end_offset: u64,
    },
}

fn find_latest_explicit_user_input(path: &Path) -> Option<(u64, u64, u64, Value)> {
    let mut file = File::open(path).ok()?;
    let file_len = file.metadata().ok()?.len();
    if file_len == 0 {
        return None;
    }
    let mut end = file_len;
    let mut scan_end_offset: Option<u64> = None;
    let mut tail_carry: Vec<u8> = Vec::new();
    while end > 0 && file_len.saturating_sub(end) < IN_FLIGHT_RECOVERY_MAX_SCAN_BYTES {
        let remaining = IN_FLIGHT_RECOVERY_MAX_SCAN_BYTES.saturating_sub(file_len - end);
        let chunk_len = end.min(IN_FLIGHT_RECOVERY_CHUNK_BYTES).min(remaining);
        if chunk_len == 0 {
            break;
        }
        let start = end - chunk_len;
        let mut chunk = vec![0u8; chunk_len as usize];
        file.seek(SeekFrom::Start(start)).ok()?;
        file.read_exact(&mut chunk).ok()?;
        let mut combined = chunk;
        combined.extend_from_slice(&tail_carry);
        let skip_first = start > 0;
        let mut first_skipped = false;
        let mut next_carry_end = 0usize;
        let mut lines: Vec<(u64, usize, usize)> = Vec::new();
        let mut cursor = 0usize;
        while let Some(rel_nl) = combined[cursor..].iter().position(|&b| b == b'\n') {
            let nl_pos = cursor + rel_nl;
            if skip_first && !first_skipped {
                first_skipped = true;
                next_carry_end = nl_pos + 1;
            } else {
                lines.push((start + cursor as u64, cursor, nl_pos));
            }
            cursor = nl_pos + 1;
        }
        if scan_end_offset.is_none() {
            if let Some(&(_, _, last_nl)) = lines.last() {
                scan_end_offset = Some(start + last_nl as u64 + 1);
            } else if skip_first && first_skipped {
                scan_end_offset = Some(start + next_carry_end as u64);
            }
        }
        let final_end = scan_end_offset.unwrap_or(0);
        for &(line_start, s_idx, e_idx) in lines.iter().rev() {
            let Ok(text) = std::str::from_utf8(&combined[s_idx..e_idx]) else {
                continue;
            };
            let trimmed = text.trim();
            if trimmed.is_empty() || !trimmed.contains("\"USER_INPUT\"") {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };
            if val["type"].as_str() == Some("USER_INPUT")
                && val["source"].as_str() == Some("USER_EXPLICIT")
                && val["status"].as_str() == Some("DONE")
                && let Some(step_index) = val["step_index"].as_u64()
            {
                let line_end = line_start.saturating_add((e_idx - s_idx + 1) as u64);
                return Some((final_end.max(line_end), line_end, step_index, val));
            }
        }
        if start == 0 {
            break;
        }
        tail_carry = if first_skipped {
            combined[..next_carry_end].to_vec()
        } else {
            combined
        };
        end = start;
    }
    None
}

/// Per-target 0-token mirror tailer. Starts strictly at EOF (`backfill = 0`).
pub struct DesktopMirrorState {
    target_key: String,
    channel: Id,
    workspace_root: Option<PathBuf>,
    home_dir: Option<PathBuf>,
    scope: MirrorScope,
    max_inline_chars: usize,
    render_diagrams: bool,
    actor_key: Option<String>,
    clone_id: Option<String>,
    owner_id: Option<u64>,
    mirror_enabled: bool,
    auto_reply_enabled: bool,
    async_auto_reply_anchor: Option<(u64, u64, Option<u64>)>,
    reader: crate::desktop_pull::IncrementalTranscriptReader,
    in_user_turn: bool,
    turn_kind: Option<MirrorTurnKind>,
    active_wakeup_header: Option<String>,
    self_sent_in_turn: bool,
    turn_start_reply_gen: u64,
    last_mirrored_step: u64,
    pending_task_ids: BTreeSet<String>,
    pending_subagent_ids: BTreeSet<String>,
    has_async_delegation: bool,
    awaiting_async_finish: bool,
    async_anchor_at: Option<Instant>,
    async_replies_mirrored: u32,
    last_cmd_summary: Option<String>,
    last_subagent_role: Option<String>,
    scheduled_tasks: BTreeMap<String, Option<String>>,
    bg_task_labels: BTreeMap<String, String>,
    subagent_roles: BTreeMap<String, String>,
    last_turn_error: Option<String>,
    waiting_for_user_tool: bool,
    auto_reply_idle_since: Option<Instant>,
    badge_scope_key: String,
    model_badge_mode: crate::daemon_config::ModelBadgeMode,
    expected_model_label: Option<String>,
    turn_observed_model: Option<String>,
    image_guard: Option<std::sync::Arc<super::image_guard::ImageGuardStore>>,
    image_guard_cfg: crate::daemon_config::MediaImageGuardConfig,
}

fn extract_planner_error_summary(val: &Value, workspace_root: Option<&Path>) -> Option<String> {
    val["error"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| crate::live_trace::redact_and_clip(s, workspace_root, 120))
}

fn effective_reply_gen(
    hub: Option<&crate::desktop_pull::DesktopHub>,
    channel: u64,
    snapshot_reply_gen: u64,
) -> u64 {
    hub.map_or(snapshot_reply_gen, |h| {
        snapshot_reply_gen.max(h.channel_reply_gen(channel))
    })
}

fn reply_gen_advanced_for(
    hub: Option<&crate::desktop_pull::DesktopHub>,
    channel: u64,
    snapshot_reply_gen: u64,
    turn_start_reply_gen: u64,
    for_msg_id: Option<u64>,
) -> bool {
    let Some(h) = hub else {
        return snapshot_reply_gen > turn_start_reply_gen;
    };
    let live_gen = h.channel_reply_gen(channel);
    // Preserve synthetic caller-supplied reply_gen advances in tests without a Hub bump.
    if snapshot_reply_gen > live_gen && snapshot_reply_gen > turn_start_reply_gen {
        return true;
    }
    h.has_manual_reply_since(channel, turn_start_reply_gen, for_msg_id)
}

impl DesktopMirrorState {
    pub fn new(
        target_key: String,
        channel: Id,
        transcript_path: PathBuf,
        workspace_root: Option<PathBuf>,
        cursors: &MirrorCursorStore,
        initial_reply_gen: u64,
    ) -> Self {
        let tail_offset = fs::metadata(&transcript_path).map(|m| m.len()).unwrap_or(0);
        let home_dir = crate::platform::paths::user_home_dir();
        let last_mirrored_step = cursors.get(&target_key);
        let badge_scope_key = target_key.clone();
        Self {
            target_key,
            channel,
            reader: crate::desktop_pull::IncrementalTranscriptReader::new(
                transcript_path,
                tail_offset,
            ),
            workspace_root,
            home_dir,
            scope: MirrorScope::default(),
            max_inline_chars: OVERFLOW_TOTAL_CHARS,
            render_diagrams: true,
            actor_key: None,
            clone_id: None,
            owner_id: None,
            mirror_enabled: true,
            auto_reply_enabled: false,
            async_auto_reply_anchor: None,
            in_user_turn: false,
            turn_kind: None,
            active_wakeup_header: None,
            self_sent_in_turn: false,
            turn_start_reply_gen: initial_reply_gen,
            last_mirrored_step,
            pending_task_ids: BTreeSet::new(),
            pending_subagent_ids: BTreeSet::new(),
            has_async_delegation: false,
            awaiting_async_finish: false,
            async_anchor_at: None,
            async_replies_mirrored: 0,
            last_cmd_summary: None,
            last_subagent_role: None,
            scheduled_tasks: BTreeMap::new(),
            bg_task_labels: BTreeMap::new(),
            subagent_roles: BTreeMap::new(),
            last_turn_error: None,
            waiting_for_user_tool: false,
            auto_reply_idle_since: None,
            badge_scope_key,
            model_badge_mode: crate::daemon_config::ModelBadgeMode::default(),
            expected_model_label: None,
            turn_observed_model: None,
            image_guard: None,
            image_guard_cfg: crate::daemon_config::MediaImageGuardConfig::default(),
        }
    }

    pub fn with_scope(mut self, scope: MirrorScope) -> Self {
        self.scope = scope;
        self
    }

    pub fn with_max_inline_chars(mut self, max_inline_chars: usize) -> Self {
        self.max_inline_chars = max_inline_chars;
        self
    }

    pub fn with_render_diagrams(mut self, render_diagrams: bool) -> Self {
        self.render_diagrams = render_diagrams;
        self
    }

    pub fn with_auto_reply_context(
        mut self,
        actor_key: Option<String>,
        clone_id: Option<String>,
        owner_id: Option<u64>,
    ) -> Self {
        self.actor_key = actor_key;
        self.clone_id = clone_id;
        self.owner_id = owner_id;
        self
    }

    pub fn with_mirror_enabled(mut self, enabled: bool) -> Self {
        self.mirror_enabled = enabled;
        self
    }

    pub fn with_auto_reply_enabled(mut self, enabled: bool) -> Self {
        self.auto_reply_enabled = enabled;
        self
    }

    pub fn with_badge_scope_key(mut self, scope_key: String) -> Self {
        self.badge_scope_key = scope_key;
        self
    }

    pub fn set_model_badge_config(
        &mut self,
        mode: crate::daemon_config::ModelBadgeMode,
        expected_label: Option<String>,
    ) {
        self.model_badge_mode = mode;
        self.expected_model_label = expected_label;
    }

    pub fn with_image_guard(
        mut self,
        store: std::sync::Arc<super::image_guard::ImageGuardStore>,
        cfg: crate::daemon_config::MediaImageGuardConfig,
    ) -> Self {
        self.image_guard = Some(store);
        self.image_guard_cfg = cfg;
        self
    }

    pub fn set_image_guard_config(&mut self, cfg: crate::daemon_config::MediaImageGuardConfig) {
        self.image_guard_cfg = cfg;
    }

    fn resolve_turn_badge_decoration(
        &self,
        locale: Locale,
    ) -> Option<super::model_badge::BadgeDecoration> {
        let obs = crate::desktop_pull::read_latest_transcript_model_observation(self.reader.path());
        let label = obs
            .as_ref()
            .and_then(|o| {
                super::model_badge::format_agy_badge_model(&o.info.model, o.info.effort.as_deref())
            })
            .or_else(|| {
                self.turn_observed_model
                    .as_deref()
                    .and_then(|m| super::model_badge::format_agy_badge_model(m, None))
            });
        let base_dec = label.map(|l| {
            super::model_badge::evaluate_turn(
                &self.badge_scope_key,
                self.model_badge_mode,
                &l,
                self.expected_model_label.as_deref(),
                locale,
            )
        });
        let img_notice = self.image_guard.as_ref().and_then(|ig| {
            ig.evaluate_reply_footer(
                &self.badge_scope_key,
                self.reader.path(),
                true,
                false,
                &self.image_guard_cfg,
                locale,
                crate::live_trace::now_epoch_secs(),
            )
        });
        super::model_badge::BadgeDecoration::with_footer_notice(base_dec, img_notice)
    }

    pub fn set_mirror_enabled(&mut self, enabled: bool) {
        self.mirror_enabled = enabled;
    }

    pub fn set_auto_reply_enabled(&mut self, enabled: bool) {
        self.auto_reply_enabled = enabled;
    }

    pub fn scope(&self) -> MirrorScope {
        self.scope
    }

    pub fn set_scope(&mut self, scope: MirrorScope) {
        self.scope = scope;
    }

    pub fn channel(&self) -> Id {
        self.channel
    }

    pub fn transcript_path(&self) -> &Path {
        self.reader.path()
    }

    pub(crate) fn tail_offset(&self) -> u64 {
        self.reader.offset()
    }

    pub(crate) fn sync_tail_offset(&mut self, offset: u64) {
        self.reader.sync_offset(offset);
    }

    fn clear_async_anchor(&mut self) {
        self.pending_task_ids.clear();
        self.pending_subagent_ids.clear();
        self.has_async_delegation = false;
        self.awaiting_async_finish = false;
        self.async_anchor_at = None;
        self.async_replies_mirrored = 0;
        self.async_auto_reply_anchor = None;
    }

    fn has_pending_async_work(&self) -> bool {
        self.has_async_delegation
            || !self.pending_task_ids.is_empty()
            || !self.pending_subagent_ids.is_empty()
    }

    fn is_active_human_turn(&self) -> bool {
        self.in_user_turn
            && matches!(
                self.turn_kind,
                Some(
                    MirrorTurnKind::DiscordAutoReply { .. }
                        | MirrorTurnKind::UserExplicit
                        | MirrorTurnKind::AsyncContinuation
                )
            )
    }

    fn reset_active_turn(&mut self) {
        self.in_user_turn = false;
        self.turn_kind = None;
        self.active_wakeup_header = None;
        self.self_sent_in_turn = false;
        self.last_turn_error = None;
        self.waiting_for_user_tool = false;
        self.auto_reply_idle_since = None;
        self.turn_observed_model = None;
    }

    fn check_auto_reply_idle_backstop(
        &mut self,
        api: &DiscordPreview,
        hub: Option<&crate::desktop_pull::DesktopHub>,
        current_reply_gen: u64,
        locale: Locale,
        now: Instant,
    ) {
        if !self.auto_reply_enabled
            || !self.in_user_turn
            || self.has_pending_async_work()
            || self.waiting_for_user_tool
        {
            self.auto_reply_idle_since = None;
            return;
        }
        let Some(MirrorTurnKind::DiscordAutoReply {
            msg_id,
            channel,
            reply_user_id,
            ..
        }) = self.turn_kind
        else {
            self.auto_reply_idle_since = None;
            return;
        };
        let Some((h, actor)) = hub.zip(self.actor_key.as_deref()) else {
            return;
        };
        if !matches!(h.authoritative_idle_state(actor), Some((true, _))) {
            self.auto_reply_idle_since = None;
            return;
        }
        if self
            .async_anchor_at
            .is_some_and(|t| now.saturating_duration_since(t) < AUTO_REPLY_IDLE_BACKSTOP_GRACE)
        {
            return;
        }
        let since = *self.auto_reply_idle_since.get_or_insert(now);
        if now.saturating_duration_since(since) < AUTO_REPLY_IDLE_BACKSTOP_GRACE {
            return;
        }
        let had_error = self.last_turn_error.is_some();
        if let Some(err_reason) = self.last_turn_error.take() {
            let ping_owner = h.should_ping_owner_on_reply(actor, msg_id);
            let _ = h.complete_turn(actor, Some(msg_id), false);
            h.clear_unreplied_human_turn(actor, Some(channel), Some(msg_id));
            h.bump_passive_fold(actor);
            if !self.self_sent_in_turn
                && !reply_gen_advanced_for(
                    Some(h),
                    channel,
                    current_reply_gen,
                    self.turn_start_reply_gen,
                    Some(msg_id),
                )
            {
                let target_ch = Id::new(channel).unwrap_or(self.channel);
                if let Some(reply_to) = Id::new(msg_id) {
                    let notice = crate::i18n::desktop_auto_reply_error_notice(locale, &err_reason);
                    let _ = send_l1_auto_reply(
                        api,
                        target_ch,
                        reply_to,
                        &notice,
                        reply_user_id.or(self.owner_id),
                        ping_owner,
                        self.workspace_root.as_deref(),
                        self.home_dir.as_deref(),
                        locale,
                        self.max_inline_chars,
                        self.render_diagrams,
                        None,
                    );
                }
            }
        } else {
            let _ = h.complete_turn_ex(actor, Some(msg_id), true, false);
            h.clear_unreplied_human_turn(actor, Some(channel), Some(msg_id));
            h.bump_passive_fold_with_reply(actor, false);
        }
        let _ = super::emit(serde_json::json!({
            "desktop_auto_reply_idle_settled": msg_id,
            "actor": actor,
            "had_error": had_error,
        }));
        self.reset_active_turn();
        self.clear_async_anchor();
    }

    /// Crash-safe startup recovery for `desktop_push` `auto` turns interrupted
    /// by a daemon restart. Reconstructs trace state, in-flight mirror anchor,
    /// and delivers at most once if the final `PLANNER_RESPONSE(DONE)` landed
    /// during downtime. Never hijacks newer local desktop prompts.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn recover_in_flight_auto_reply_on_startup(
        &mut self,
        api: &DiscordPreview,
        cursors: &MirrorCursorStore,
        current_reply_gen: u64,
        locale: Locale,
        now: Instant,
        hub: &crate::desktop_pull::DesktopHub,
        clones: Option<&super::clone::CloneRegistry>,
    ) -> StartupAutoReplyRecovery {
        if !self.auto_reply_enabled {
            return StartupAutoReplyRecovery::None;
        }
        let Some(actor) = self.actor_key.clone() else {
            return StartupAutoReplyRecovery::None;
        };
        let Some(item) = hub.in_flight(&actor) else {
            return StartupAutoReplyRecovery::None;
        };
        let now_epoch = crate::live_trace::now_epoch_secs();
        if item.one_way_wakeup
            || item.sender_is_bot
            || item.channel != self.channel.get()
            || item.received_epoch <= 0
            || now_epoch.saturating_sub(item.received_epoch) > IN_FLIGHT_RECOVERY_MAX_AGE_SECS
        {
            return StartupAutoReplyRecovery::None;
        }
        let Some((scan_end_offset, user_line_end, user_step, user_val)) =
            find_latest_explicit_user_input(self.reader.path())
        else {
            return StartupAutoReplyRecovery::None;
        };
        let meta = hub.in_flight_auto_reply(&actor);
        let meta_matches_item = meta.as_ref().filter(|m| m.msg_id == item.msg_id);
        let matched = if meta_matches_item.is_some_and(|m| m.matched_user_step == Some(user_step))
            || (meta_matches_item.is_none_or(|m| m.matched_user_step.is_none())
                && self.last_mirrored_step > 0
                && user_step == self.last_mirrored_step)
        {
            true
        } else if meta_matches_item.is_none_or(|m| m.matched_user_step.is_none())
            && user_step > self.last_mirrored_step
        {
            let content_truncated = has_truncated_content(&user_val);
            let mut full_found = false;
            let raw = if content_truncated {
                let fetched = lookup_full_transcript_content_with_retry(
                    self.reader.path(),
                    user_step,
                    "USER_INPUT",
                );
                full_found = fetched.is_some();
                fetched.or_else(|| user_val["content"].as_str().map(str::to_owned))
            } else {
                user_val["content"].as_str().map(str::to_owned)
            }
            .unwrap_or_default();
            let cleaned = strip_desktop_user_input_wrappers(&raw);
            if cleaned.trim().is_empty() {
                false
            } else {
                let fp = crate::desktop_pull::normalize_inbound_fingerprint(&cleaned);
                let trunc_prefix_fp = (content_truncated && !full_found)
                    .then(|| {
                        crate::desktop_pull::normalize_inbound_prefix_fingerprint(&cleaned)
                            .map(|(_, pfp)| pfp)
                    })
                    .flatten();
                let (expected_fp, expected_prefix_fp) = if let Some(m) = meta_matches_item {
                    (m.fingerprint, m.prefix_fingerprint)
                } else {
                    let (_, expected_content) =
                        super::sidecar::format_push_payload_with_mode(&item, locale, true);
                    (
                        crate::desktop_pull::normalize_inbound_fingerprint(&expected_content),
                        crate::desktop_pull::normalize_inbound_prefix_fingerprint(
                            &expected_content,
                        ),
                    )
                };
                let fp_ok = fp == expected_fp
                    || trunc_prefix_fp
                        .is_some_and(|pfp| expected_prefix_fp.is_some_and(|(_, ep)| ep == pfp));
                if fp_ok {
                    if user_step > self.last_mirrored_step {
                        self.last_mirrored_step = user_step;
                        cursors.advance(&self.target_key, user_step);
                    }
                    hub.mark_in_flight_matched_user_step(
                        &actor,
                        item.msg_id,
                        item.channel,
                        expected_fp,
                        expected_prefix_fp,
                        user_step,
                    );
                }
                fp_ok
            }
        } else {
            false
        };
        if !matched {
            return StartupAutoReplyRecovery::None;
        }

        // Forward-replay lines strictly after the matched USER_INPUT up to scan_end_offset.
        let mut seed = crate::desktop_pull::InitialTraceSeed {
            started_epoch: item.received_epoch,
            ..crate::desktop_pull::InitialTraceSeed::default()
        };
        let mut pending_task_ids = BTreeSet::new();
        let mut pending_subagent_ids = BTreeSet::new();
        let mut has_async_delegation = false;
        let mut last_cmd_summary: Option<String> = None;
        let mut last_subagent_role: Option<String> = None;
        let mut scheduled_tasks: BTreeMap<String, Option<String>> = BTreeMap::new();
        let mut bg_task_labels: BTreeMap<String, String> = BTreeMap::new();
        let mut subagent_roles: BTreeMap<String, String> = BTreeMap::new();
        let mut waiting_for_user_tool = false;
        let mut last_turn_error: Option<String> = None;
        let mut saw_self_sent = false;
        let mut saw_hard_cancel = false;
        let mut last_final_response: Option<(u64, String)> = None;

        if scan_end_offset > user_line_end
            && let Ok(mut f) = File::open(self.reader.path())
            && f.seek(SeekFrom::Start(user_line_end)).is_ok()
        {
            let reader = BufReader::new(f.take(scan_end_offset - user_line_end));
            for line_res in reader.lines() {
                let Ok(line) = line_res else {
                    break;
                };
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let rec = crate::desktop_pull::parse_transcript_record(trimmed);
                if let Some(m) = rec.model {
                    seed.model = Some(crate::desktop_pull::merge_trace_model(
                        seed.model.as_deref(),
                        &m,
                    ));
                }
                if let Some(focus) = rec.focus {
                    seed.focus = Some(focus);
                }
                if let Some(steps) = rec.steps {
                    seed.steps = Some(steps);
                }
                if !rec.tool_calls.is_empty() {
                    for tc in rec.tool_calls {
                        seed.current_turn_step_count =
                            seed.current_turn_step_count.saturating_add(1);
                        seed.recent_tool_calls.push(tc);
                        if seed.recent_tool_calls.len() > 3 {
                            let drop_n = seed.recent_tool_calls.len() - 3;
                            seed.recent_tool_calls.drain(..drop_n);
                        }
                    }
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                match val["type"].as_str() {
                    Some("GENERIC") => {
                        let content = val["content"].as_str().unwrap_or("");
                        if let Some(tid) = extract_background_task_id(content) {
                            if let Some(desc) = extract_generic_task_description(content) {
                                if is_passive_schedule_description(&desc) {
                                    bounded_insert_map(
                                        &mut scheduled_tasks,
                                        tid.clone(),
                                        extract_schedule_task_label(&desc),
                                    );
                                } else if classify_generic_background_task(&val).0 {
                                    let label = last_cmd_summary.take().unwrap_or_else(|| {
                                        let red =
                                            crate::live_trace::redact_and_clip(&desc, None, 48);
                                        crate::live_trace::format_command_step_detail(&red)
                                    });
                                    if !label.trim().is_empty() {
                                        bounded_insert_map(&mut bg_task_labels, tid.clone(), label);
                                    }
                                }
                            }
                            if classify_generic_background_task(&val).0 {
                                bounded_insert(&mut pending_task_ids, tid);
                                has_async_delegation = true;
                            }
                        }
                        if let Some(cid) = extract_created_subagent_id(content) {
                            if let Some(role) = last_subagent_role.take() {
                                bounded_insert_map(&mut subagent_roles, cid.clone(), role);
                            }
                            bounded_insert(&mut pending_subagent_ids, cid);
                            has_async_delegation = true;
                        }
                    }
                    Some("ERROR_MESSAGE") => {
                        let raw_err = val["error"].as_str().unwrap_or("");
                        let summary = crate::live_trace::redact_and_clip(
                            raw_err,
                            self.workspace_root.as_deref(),
                            120,
                        );
                        last_turn_error = Some(summary);
                    }
                    Some("SYSTEM_MESSAGE") => {
                        let env = parse_system_message_envelope(&val);
                        let sender = env.sender.as_str();
                        let content = env.body.as_str();
                        if content.contains("stopped due to server restart")
                            || content.contains("stopped due to user force cancellation")
                        {
                            saw_hard_cancel = true;
                            continue;
                        }
                        if let Some(tid) = extract_finished_task_id(content)
                            .or_else(|| sender.contains("/task-").then(|| sender.to_owned()))
                        {
                            pending_task_ids.remove(&tid);
                        } else if is_uuid_like(sender) {
                            pending_subagent_ids.remove(sender);
                        }
                    }
                    Some("PLANNER_RESPONSE") => {
                        if let Some(calls) = val["tool_calls"].as_array()
                            && !calls.is_empty()
                        {
                            last_turn_error = None;
                            last_final_response = None;
                            waiting_for_user_tool = calls
                                .iter()
                                .any(|c| c["name"].as_str() == Some("ask_question"));
                            for call in calls {
                                let name = call["name"].as_str().unwrap_or("");
                                let args = &call["args"];
                                if matches!(name, "invoke_subagent" | "run_workflow") {
                                    has_async_delegation = true;
                                }
                                if name == "invoke_subagent" {
                                    let role = args["Role"]
                                        .as_str()
                                        .or_else(|| args["TypeName"].as_str())
                                        .map(unquote_json_string)
                                        .map(|s| s.trim().to_owned())
                                        .filter(|s| !s.is_empty());
                                    if role.is_some() {
                                        last_subagent_role = role;
                                    }
                                } else if name == "run_command" {
                                    let cmdline = args["CommandLine"]
                                        .as_str()
                                        .map(unquote_json_string)
                                        .unwrap_or_default();
                                    if !is_self_reply_or_send_command_str(&cmdline)
                                        && !cmdline.contains("batonbird wait")
                                        && !cmdline.contains("agent-relay wait")
                                    {
                                        let sum = args["toolSummary"]
                                            .as_str()
                                            .map(unquote_json_string)
                                            .map(|s| s.trim().to_owned())
                                            .filter(|s| !s.is_empty() && s != "run_command");
                                        last_cmd_summary = sum.or_else(|| {
                                            (!cmdline.trim().is_empty()).then(|| {
                                                let red = crate::live_trace::redact_and_clip(
                                                    &cmdline, None, 48,
                                                );
                                                crate::live_trace::format_command_step_detail(&red)
                                            })
                                        });
                                    }
                                }
                                if name == "run_command" {
                                    let cmdline = args["CommandLine"]
                                        .as_str()
                                        .map(unquote_json_string)
                                        .unwrap_or_default();
                                    if is_self_reply_or_send_command_str(&cmdline) {
                                        saw_self_sent = true;
                                    }
                                }
                            }
                            continue;
                        }
                        let status = val["status"].as_str();
                        if matches!(status, Some("CANCELED" | "CANCELLED")) {
                            saw_hard_cancel = true;
                            continue;
                        }
                        if matches!(status, Some("ERROR" | "FAILED")) {
                            last_turn_error =
                                extract_planner_error_summary(&val, self.workspace_root.as_deref())
                                    .or(last_turn_error)
                                    .or_else(|| Some("desktop error".to_owned()));
                            continue;
                        }
                        if status == Some("DONE")
                            && let Some(step_index) = val["step_index"].as_u64()
                        {
                            last_turn_error = None;
                            waiting_for_user_tool = false;
                            let raw = if has_truncated_content(&val) {
                                lookup_full_transcript_content_with_retry(
                                    self.reader.path(),
                                    step_index,
                                    "PLANNER_RESPONSE",
                                )
                                .or_else(|| val["content"].as_str().map(str::to_owned))
                            } else {
                                val["content"].as_str().map(str::to_owned)
                            }
                            .unwrap_or_default();
                            last_final_response = Some((step_index, raw));
                        }
                    }
                    _ => {}
                }
            }
        }

        self.reader.sync_offset(scan_end_offset);
        self.scheduled_tasks = scheduled_tasks;
        self.bg_task_labels = bg_task_labels;
        self.subagent_roles = subagent_roles;
        self.last_cmd_summary = last_cmd_summary;
        self.last_subagent_role = last_subagent_role;

        if saw_self_sent {
            let _ = super::emit(serde_json::json!({
                "desktop_auto_reply_recovery_skipped": item.msg_id,
                "actor": actor,
                "channel": item.channel,
                "reason": "self_sent_command",
            }));
            let _ = hub.complete_turn(&actor, Some(item.msg_id), true);
            hub.clear_unreplied_human_turn(&actor, Some(item.channel), Some(item.msg_id));
            return StartupAutoReplyRecovery::SettledWithoutSend {
                msg_id: item.msg_id,
                scan_end_offset,
            };
        }
        if saw_hard_cancel {
            let _ = hub.complete_turn(&actor, Some(item.msg_id), false);
            hub.clear_unreplied_human_turn(&actor, Some(item.channel), Some(item.msg_id));
            return StartupAutoReplyRecovery::SettledWithoutSend {
                msg_id: item.msg_id,
                scan_end_offset,
            };
        }

        let item_reply_user_id = (item.sender_id != 0).then_some(item.sender_id);
        let has_pending_async = !pending_task_ids.is_empty() || !pending_subagent_ids.is_empty();
        if let Some((resp_step, raw)) = last_final_response {
            if resp_step <= self.last_mirrored_step {
                if has_pending_async {
                    self.pending_task_ids = pending_task_ids;
                    self.pending_subagent_ids = pending_subagent_ids;
                    self.has_async_delegation = has_async_delegation;
                    self.awaiting_async_finish = true;
                    self.async_auto_reply_anchor =
                        Some((item.msg_id, item.channel, item_reply_user_id));
                    self.async_anchor_at = Some(now);
                    return StartupAutoReplyRecovery::ResumedActive {
                        item: Box::new(item),
                        seed,
                        scan_end_offset,
                    };
                }
                let _ = hub.complete_turn(&actor, Some(item.msg_id), true);
                hub.clear_unreplied_human_turn(&actor, Some(item.channel), Some(item.msg_id));
                return StartupAutoReplyRecovery::SettledWithoutSend {
                    msg_id: item.msg_id,
                    scan_end_offset,
                };
            }
            if raw.trim().is_empty() && has_pending_async {
                self.pending_task_ids = pending_task_ids;
                self.pending_subagent_ids = pending_subagent_ids;
                self.has_async_delegation = has_async_delegation;
                self.awaiting_async_finish = true;
                self.async_auto_reply_anchor =
                    Some((item.msg_id, item.channel, item_reply_user_id));
                self.async_anchor_at = Some(now);
                self.last_turn_error = last_turn_error;
                return StartupAutoReplyRecovery::ResumedActive {
                    item: Box::new(item),
                    seed,
                    scan_end_offset,
                };
            }
            if is_silent_reply_marker(&raw) {
                self.last_mirrored_step = resp_step;
                cursors.advance(&self.target_key, resp_step);
                let _ = hub.complete_turn_ex(&actor, Some(item.msg_id), true, false);
                hub.clear_unreplied_human_turn(&actor, Some(item.channel), Some(item.msg_id));
                return StartupAutoReplyRecovery::SettledWithoutSend {
                    msg_id: item.msg_id,
                    scan_end_offset,
                };
            }
            let target_ch = Id::new(item.channel).unwrap_or(self.channel);
            let cleaned_raw = strip_accidental_silent_directives(&raw);
            let badge_dec = self.resolve_turn_badge_decoration(locale);
            let sent_opt = Id::new(item.msg_id).and_then(|reply_to| {
                send_l1_auto_reply(
                    api,
                    target_ch,
                    reply_to,
                    &cleaned_raw,
                    item_reply_user_id.or(self.owner_id),
                    item.ping_owner_on_reply,
                    self.workspace_root.as_deref(),
                    self.home_dir.as_deref(),
                    locale,
                    self.max_inline_chars,
                    self.render_diagrams,
                    badge_dec.as_ref(),
                )
            });
            if let Some(sent_ids) = sent_opt {
                self.last_mirrored_step = resp_step;
                cursors.advance(&self.target_key, resp_step);
                let _ = hub.complete_turn(&actor, Some(item.msg_id), true);
                hub.clear_unreplied_human_turn(&actor, Some(item.channel), Some(item.msg_id));
                hub.bump_passive_fold(&actor);
                if let (Some(cs), Some(cid), Some(last_id)) =
                    (clones, self.clone_id.as_deref(), sent_ids.last())
                {
                    cs.update_watermark(cid, last_id.get());
                }
                let summary = crate::live_trace::extract_task_subject(
                    cleaned_raw.trim(),
                    self.workspace_root.as_deref(),
                    80,
                );
                let is_delegate_reply = item_reply_user_id.is_some()
                    && self.owner_id.is_some()
                    && item_reply_user_id != self.owner_id;
                record_desktop_auto_reply_cockpit(
                    clones,
                    self.clone_id.as_deref(),
                    &actor,
                    item.channel,
                    sent_ids.first().copied(),
                    summary.as_deref(),
                    is_delegate_reply,
                );
                super::telemetry::record_mirror_sent();
                let _ = super::emit(serde_json::json!({
                    "desktop_auto_reply_recovered": item.msg_id,
                    "actor": actor,
                    "channel": item.channel,
                    "reply_id": sent_ids.first().map(|i| i.get()),
                    "parts": sent_ids.len(),
                    "step": resp_step,
                }));
                if has_pending_async {
                    self.pending_task_ids = pending_task_ids;
                    self.pending_subagent_ids = pending_subagent_ids;
                    self.has_async_delegation = has_async_delegation;
                    self.awaiting_async_finish = true;
                    self.async_auto_reply_anchor =
                        Some((item.msg_id, item.channel, item_reply_user_id));
                    self.async_anchor_at = Some(now);
                    self.async_replies_mirrored = self.async_replies_mirrored.saturating_add(1);
                }
                return StartupAutoReplyRecovery::DeliveredMissed {
                    msg_id: item.msg_id,
                    step: resp_step,
                    scan_end_offset,
                };
            }
            super::telemetry::record_mirror_fail();
            emit_mirror_failure(
                serde_json::json!({
                    "desktop_auto_reply_recover_failed": item.msg_id,
                    "actor": actor,
                    "channel": item.channel,
                    "step": resp_step,
                }),
                api.last_channel_post_error(item.channel),
            );
            return StartupAutoReplyRecovery::None;
        }

        // Still mid-turn: restore active `DiscordAutoReply` mirror anchor and resume trace.
        self.in_user_turn = true;
        self.turn_kind = Some(MirrorTurnKind::DiscordAutoReply {
            msg_id: item.msg_id,
            channel: item.channel,
            from_async_wakeup: false,
            reply_user_id: item_reply_user_id,
        });
        self.async_auto_reply_anchor = Some((item.msg_id, item.channel, item_reply_user_id));
        self.async_anchor_at = Some(now);
        self.pending_task_ids = pending_task_ids;
        self.pending_subagent_ids = pending_subagent_ids;
        self.has_async_delegation = has_async_delegation;
        self.waiting_for_user_tool = waiting_for_user_tool;
        self.last_turn_error = last_turn_error;
        self.turn_start_reply_gen = effective_reply_gen(Some(hub), item.channel, current_reply_gen);
        let _ = super::emit(serde_json::json!({
            "desktop_auto_reply_resumed": item.msg_id,
            "actor": actor,
            "user_step": user_step,
        }));
        StartupAutoReplyRecovery::ResumedActive {
            item: Box::new(item),
            seed,
            scan_end_offset,
        }
    }

    pub fn tick(
        &mut self,
        api: &DiscordPreview,
        cursors: &MirrorCursorStore,
        current_reply_gen: u64,
        locale: Locale,
    ) {
        self.tick_at_with_context(
            api,
            cursors,
            current_reply_gen,
            locale,
            Instant::now(),
            None,
            None,
        );
    }

    pub fn tick_with_context(
        &mut self,
        api: &DiscordPreview,
        cursors: &MirrorCursorStore,
        current_reply_gen: u64,
        locale: Locale,
        hub: Option<&crate::desktop_pull::DesktopHub>,
        clones: Option<&super::clone::CloneRegistry>,
    ) {
        self.tick_at_with_context(
            api,
            cursors,
            current_reply_gen,
            locale,
            Instant::now(),
            hub,
            clones,
        );
    }

    pub fn tick_at(
        &mut self,
        api: &DiscordPreview,
        cursors: &MirrorCursorStore,
        current_reply_gen: u64,
        locale: Locale,
        now: Instant,
    ) {
        self.tick_at_with_context(api, cursors, current_reply_gen, locale, now, None, None);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn tick_at_with_context(
        &mut self,
        api: &DiscordPreview,
        cursors: &MirrorCursorStore,
        current_reply_gen: u64,
        locale: Locale,
        now: Instant,
        hub: Option<&crate::desktop_pull::DesktopHub>,
        clones: Option<&super::clone::CloneRegistry>,
    ) {
        let batch = self.reader.poll();
        self.tick_at_with_pre_read_batch(
            api,
            cursors,
            current_reply_gen,
            locale,
            now,
            hub,
            clones,
            &batch,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn tick_at_with_pre_read_batch(
        &mut self,
        api: &DiscordPreview,
        cursors: &MirrorCursorStore,
        current_reply_gen: u64,
        locale: Locale,
        now: Instant,
        hub: Option<&crate::desktop_pull::DesktopHub>,
        clones: Option<&super::clone::CloneRegistry>,
        batch: &crate::desktop_pull::TranscriptPollBatch,
    ) {
        let mut sent_in_tick = false;
        self.reader.sync_offset(batch.offset);
        if batch.bytes_read > 0 {
            self.auto_reply_idle_since = None;
        }

        for line in &batch.lines {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };
            match val["type"].as_str() {
                Some("USER_INPUT") => {
                    if val["source"].as_str() != Some("USER_EXPLICIT")
                        || val["status"].as_str() != Some("DONE")
                    {
                        self.reset_active_turn();
                        self.clear_async_anchor();
                        continue;
                    }
                    let Some(step_index) = val["step_index"].as_u64() else {
                        continue;
                    };
                    let content_truncated = has_truncated_content(&val);
                    let mut full_found = false;
                    let raw = if content_truncated {
                        let fetched = lookup_full_transcript_content_with_retry(
                            self.reader.path(),
                            step_index,
                            "USER_INPUT",
                        );
                        full_found = fetched.is_some();
                        fetched.or_else(|| val["content"].as_str().map(str::to_owned))
                    } else {
                        val["content"].as_str().map(str::to_owned)
                    }
                    .unwrap_or_default();
                    let cleaned = strip_desktop_user_input_wrappers(&raw);
                    if !cleaned.trim().is_empty()
                        && let Some((h, actor)) = hub.zip(self.actor_key.as_deref())
                    {
                        let fp = crate::desktop_pull::normalize_inbound_fingerprint(&cleaned);
                        let trunc_prefix_fp = (content_truncated && !full_found)
                            .then(|| {
                                crate::desktop_pull::normalize_inbound_prefix_fingerprint(&cleaned)
                                    .map(|(_, pfp)| pfp)
                            })
                            .flatten();
                        if let Some((msg_id, ch, push_reply_gen, reply_user_id)) = h
                            .match_pushed_inbound_user_input_with_sender(
                                actor,
                                step_index,
                                fp,
                                trunc_prefix_fp,
                            )
                        {
                            // Anti-echo: inbound Discord `--as-user` turn must never mirror back.
                            super::telemetry::record_mirror_skipped();
                            if step_index > self.last_mirrored_step {
                                self.last_mirrored_step = step_index;
                                cursors.advance(&self.target_key, step_index);
                            }
                            self.clear_async_anchor();
                            self.reset_active_turn();
                            if self.auto_reply_enabled {
                                self.in_user_turn = true;
                                self.turn_kind = Some(MirrorTurnKind::DiscordAutoReply {
                                    msg_id,
                                    channel: ch,
                                    from_async_wakeup: false,
                                    reply_user_id,
                                });
                                self.turn_start_reply_gen =
                                    effective_reply_gen(hub, ch, current_reply_gen)
                                        .max(push_reply_gen);
                                self.async_anchor_at = Some(now);
                                self.async_auto_reply_anchor = Some((msg_id, ch, reply_user_id));
                            }
                            continue;
                        }
                    }
                    if !self.mirror_enabled {
                        self.reset_active_turn();
                        self.clear_async_anchor();
                        continue;
                    }
                    if cleaned.trim().is_empty()
                        || cleaned
                            .trim_start()
                            .starts_with(super::sidecar::BOOTSTRAP_PROMPT_MARKER)
                        || is_slash_control_command(&cleaned)
                        || is_pasted_bus_envelope(&cleaned)
                    {
                        super::telemetry::record_mirror_skipped();
                        self.reset_active_turn();
                        self.clear_async_anchor();
                        continue;
                    }
                    self.clear_async_anchor();
                    self.reset_active_turn();
                    self.in_user_turn = true;
                    self.turn_kind = Some(MirrorTurnKind::UserExplicit);
                    self.turn_start_reply_gen =
                        effective_reply_gen(hub, self.channel.get(), current_reply_gen);
                    self.async_anchor_at = Some(now);
                    if step_index > self.last_mirrored_step {
                        let formatted = format_mirrored_user_prompt(
                            &cleaned,
                            self.workspace_root.as_deref(),
                            self.home_dir.as_deref(),
                            locale,
                        );
                        if send_l3_silent(
                            api,
                            self.channel,
                            &formatted,
                            self.workspace_root.as_deref(),
                            self.home_dir.as_deref(),
                            locale,
                            self.max_inline_chars,
                            self.render_diagrams,
                        ) {
                            super::telemetry::record_mirror_sent();
                            let _ = super::emit(serde_json::json!({
                                "mirror_delivered": self.target_key,
                                "kind": "prompt",
                                "step": step_index,
                            }));
                            self.last_mirrored_step = step_index;
                            cursors.advance(&self.target_key, step_index);
                            sent_in_tick = true;
                        } else {
                            super::telemetry::record_mirror_fail();
                            emit_mirror_failure(
                                serde_json::json!({
                                    "mirror_failed": self.target_key,
                                    "kind": "prompt",
                                    "step": step_index,
                                }),
                                api.last_channel_post_error(self.channel.get()),
                            );
                        }
                    }
                }
                Some("GENERIC") => {
                    let content = val["content"].as_str().unwrap_or("");
                    if let Some(tid) = extract_background_task_id(content) {
                        if let Some(desc) = extract_generic_task_description(content) {
                            if is_passive_schedule_description(&desc) {
                                bounded_insert_map(
                                    &mut self.scheduled_tasks,
                                    tid.clone(),
                                    extract_schedule_task_label(&desc),
                                );
                            } else if classify_generic_background_task(&val).0 {
                                let label = self.last_cmd_summary.take().unwrap_or_else(|| {
                                    let red = crate::live_trace::redact_and_clip(&desc, None, 48);
                                    crate::live_trace::format_command_step_detail(&red)
                                });
                                if !label.trim().is_empty() {
                                    bounded_insert_map(
                                        &mut self.bg_task_labels,
                                        tid.clone(),
                                        label,
                                    );
                                }
                            }
                        }
                        if (self.in_user_turn || self.awaiting_async_finish)
                            && classify_generic_background_task(&val).0
                        {
                            bounded_insert(&mut self.pending_task_ids, tid);
                            self.has_async_delegation = true;
                        }
                    }
                    if let Some(cid) = extract_created_subagent_id(content) {
                        if let Some(role) = self.last_subagent_role.take() {
                            bounded_insert_map(&mut self.subagent_roles, cid.clone(), role);
                        }
                        if self.in_user_turn || self.awaiting_async_finish {
                            bounded_insert(&mut self.pending_subagent_ids, cid);
                            self.has_async_delegation = true;
                        }
                    }
                }
                Some("ERROR_MESSAGE") => {
                    if self.in_user_turn {
                        let raw_err = val["error"].as_str().unwrap_or("");
                        let summary = crate::live_trace::redact_and_clip(
                            raw_err,
                            self.workspace_root.as_deref(),
                            120,
                        );
                        self.last_turn_error = Some(summary);
                    }
                }
                Some("SYSTEM_MESSAGE") => {
                    let env = parse_system_message_envelope(&val);
                    let sender = env.sender.as_str();
                    let content = env.body.as_str();
                    // Rule 1: hard cancel / server restart always drops pending state
                    // and settles any active `DiscordAutoReply` turn immediately.
                    if content.contains("stopped due to server restart")
                        || content.contains("stopped due to user force cancellation")
                    {
                        if let Some(MirrorTurnKind::DiscordAutoReply {
                            msg_id,
                            channel,
                            reply_user_id,
                            ..
                        }) = self.turn_kind
                            && let (Some(h), Some(actor)) = (hub, self.actor_key.as_deref())
                        {
                            let ping_owner = h.should_ping_owner_on_reply(actor, msg_id);
                            let _ = h.complete_turn(actor, Some(msg_id), false);
                            h.clear_unreplied_human_turn(actor, Some(channel), Some(msg_id));
                            h.bump_passive_fold(actor);
                            if !self.self_sent_in_turn
                                && !reply_gen_advanced_for(
                                    Some(h),
                                    channel,
                                    current_reply_gen,
                                    self.turn_start_reply_gen,
                                    Some(msg_id),
                                )
                            {
                                let target_ch = Id::new(channel).unwrap_or(self.channel);
                                if let Some(reply_to) = Id::new(msg_id) {
                                    let _ = send_l1_auto_reply(
                                        api,
                                        target_ch,
                                        reply_to,
                                        crate::i18n::desktop_auto_reply_cancelled_notice(locale),
                                        reply_user_id.or(self.owner_id),
                                        ping_owner,
                                        self.workspace_root.as_deref(),
                                        self.home_dir.as_deref(),
                                        locale,
                                        self.max_inline_chars,
                                        self.render_diagrams,
                                        None,
                                    );
                                }
                            }
                        }
                        self.reset_active_turn();
                        self.clear_async_anchor();
                        continue;
                    }
                    // Rule 2: plan-execute handoffs keep the current turn intact.
                    let trimmed_content = content.trim_start();
                    if trimmed_content.starts_with("Plan mode is off:")
                        || trimmed_content.starts_with("[plan review]")
                    {
                        continue;
                    }
                    // Mid-turn human protection: never let background task cancellations,
                    // heartbeat notices, listener churn, or interleaved wakeups clobber an
                    // in-progress human/auto-reply turn. Only explicit human inbound resets it.
                    if self.is_active_human_turn() {
                        if classify_wait_system_message(content)
                            == Some(WaitSystemKind::DiscordHumanInbound)
                        {
                            self.reset_active_turn();
                            self.clear_async_anchor();
                            continue;
                        }
                        if let Some(tid) = extract_finished_task_id(content)
                            .or_else(|| sender.contains("/task-").then(|| sender.to_owned()))
                        {
                            self.pending_task_ids.remove(&tid);
                        } else if is_uuid_like(sender) {
                            self.pending_subagent_ids.remove(sender);
                        }
                        continue;
                    }
                    // Rule 3: silent run heartbeat preserves async anchor without opening a reply turn.
                    if content.contains("Background command is still running after") {
                        self.in_user_turn = false;
                        self.turn_kind = None;
                        self.active_wakeup_header = None;
                        continue;
                    }
                    // Rule 4: waiter churn / Discord inbound / bus wakeups from `wait`.
                    if let Some(wait_kind) = classify_wait_system_message(content) {
                        match wait_kind {
                            WaitSystemKind::ListenerChurn => {
                                self.reset_active_turn();
                            }
                            WaitSystemKind::DiscordHumanInbound => {
                                self.reset_active_turn();
                                self.clear_async_anchor();
                            }
                            WaitSystemKind::BusWakeup {
                                sender: lbl,
                                is_handback,
                                is_local_notify,
                                prompt_body,
                            } => {
                                self.clear_async_anchor();
                                if self.mirror_enabled && self.scope == MirrorScope::All {
                                    let subj = prompt_body.as_deref().and_then(|b| {
                                        extract_clean_mirror_subject(
                                            b,
                                            self.workspace_root.as_deref(),
                                            self.home_dir.as_deref(),
                                            72,
                                        )
                                    });
                                    self.in_user_turn = true;
                                    self.turn_kind = Some(MirrorTurnKind::SystemWakeup);
                                    self.self_sent_in_turn = false;
                                    self.turn_start_reply_gen = effective_reply_gen(
                                        hub,
                                        self.channel.get(),
                                        current_reply_gen,
                                    );
                                    self.active_wakeup_header = Some(if is_local_notify {
                                        mirror_local_notify_header(
                                            locale,
                                            lbl.as_deref(),
                                            subj.as_deref(),
                                        )
                                    } else {
                                        mirror_collab_wakeup_header_with_subject(
                                            locale,
                                            lbl.as_deref(),
                                            is_handback,
                                            subj.as_deref(),
                                        )
                                    });
                                } else {
                                    self.reset_active_turn();
                                }
                            }
                        }
                        continue;
                    }
                    // Rule 5: direct bus/collab wakeup envelope.
                    if let Some((lbl, is_handback, is_local_notify, body)) =
                        parse_envelope_meta(content)
                    {
                        self.clear_async_anchor();
                        if self.mirror_enabled && self.scope == MirrorScope::All {
                            let subj = body.as_deref().and_then(|b| {
                                extract_clean_mirror_subject(
                                    b,
                                    self.workspace_root.as_deref(),
                                    self.home_dir.as_deref(),
                                    72,
                                )
                            });
                            self.in_user_turn = true;
                            self.turn_kind = Some(MirrorTurnKind::SystemWakeup);
                            self.self_sent_in_turn = false;
                            self.turn_start_reply_gen =
                                effective_reply_gen(hub, self.channel.get(), current_reply_gen);
                            self.active_wakeup_header = Some(if is_local_notify {
                                mirror_local_notify_header(locale, lbl.as_deref(), subj.as_deref())
                            } else {
                                mirror_collab_wakeup_header_with_subject(
                                    locale,
                                    lbl.as_deref(),
                                    is_handback,
                                    subj.as_deref(),
                                )
                            });
                        } else {
                            self.reset_active_turn();
                        }
                        continue;
                    }
                    let finished_tid = extract_finished_task_id(content)
                        .or_else(|| sender.contains("/task-").then(|| sender.to_owned()));
                    let owned_by_pending_task = finished_tid
                        .as_ref()
                        .is_some_and(|tid| self.pending_task_ids.contains(tid));
                    // Rule 6: cron / schedule wakeups (unless matching an owned one-shot task ID).
                    let tracked_sched = finished_tid
                        .as_deref()
                        .and_then(|tid| self.scheduled_tasks.get(tid).cloned());
                    let is_untracked_timer_fire = sender.contains("/task-")
                        && !content.contains("finished with result")
                        && !content.contains("was canceled with result")
                        && !content.contains("was cancelled with result")
                        && !content.contains("Command output:")
                        && !owned_by_pending_task
                        && !self.bg_task_labels.contains_key(sender);
                    if !owned_by_pending_task
                        && (tracked_sched.is_some()
                            || is_untracked_timer_fire
                            || is_scheduled_system_message(sender, content))
                    {
                        if self.mirror_enabled && self.scope == MirrorScope::All {
                            self.clear_async_anchor();
                            let sched_subject = tracked_sched.flatten().or_else(|| {
                                extract_clean_mirror_subject(
                                    content,
                                    self.workspace_root.as_deref(),
                                    self.home_dir.as_deref(),
                                    64,
                                )
                            });
                            self.in_user_turn = true;
                            self.turn_kind = Some(MirrorTurnKind::SystemWakeup);
                            self.self_sent_in_turn = false;
                            self.turn_start_reply_gen =
                                effective_reply_gen(hub, self.channel.get(), current_reply_gen);
                            self.active_wakeup_header =
                                Some(mirror_scheduled_wakeup_header_with_subject(
                                    locale,
                                    sched_subject.as_deref(),
                                ));
                        } else {
                            self.reset_active_turn();
                            self.clear_async_anchor();
                        }
                        continue;
                    }
                    // Rule 7: background task completion or subagent / peer message.
                    let anchor_fresh = self.awaiting_async_finish
                        && self
                            .async_anchor_at
                            .is_some_and(|t| now.saturating_duration_since(t) <= ASYNC_ANCHOR_TTL)
                        && self.async_replies_mirrored < MAX_ASYNC_REPLIES_PER_TURN;
                    let is_wait_text =
                        content.contains("batonbird wait") || content.contains("agent-relay wait");
                    let owned_async = if anchor_fresh {
                        if let Some(ref tid) = finished_tid {
                            if is_wait_text {
                                false
                            } else if self.pending_task_ids.remove(tid) {
                                true
                            } else {
                                self.pending_task_ids.is_empty() && self.has_async_delegation
                            }
                        } else if is_uuid_like(sender) {
                            if self.pending_subagent_ids.remove(sender) {
                                true
                            } else {
                                self.pending_subagent_ids.is_empty() && self.has_async_delegation
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if owned_async {
                        self.in_user_turn = true;
                        self.turn_kind = if self.auto_reply_enabled
                            && let Some((msg_id, ch, reply_user_id)) = self.async_auto_reply_anchor
                        {
                            Some(MirrorTurnKind::DiscordAutoReply {
                                msg_id,
                                channel: ch,
                                from_async_wakeup: true,
                                reply_user_id,
                            })
                        } else {
                            Some(MirrorTurnKind::AsyncContinuation)
                        };
                        self.active_wakeup_header = None;
                        self.self_sent_in_turn = false;
                        let anchor_ch =
                            if let Some(MirrorTurnKind::DiscordAutoReply { channel: ch, .. }) =
                                self.turn_kind
                            {
                                ch
                            } else {
                                self.channel.get()
                            };
                        self.turn_start_reply_gen =
                            effective_reply_gen(hub, anchor_ch, current_reply_gen);
                    } else if self.mirror_enabled
                        && self.scope == MirrorScope::All
                        && !content.trim().is_empty()
                    {
                        if is_wait_text {
                            self.reset_active_turn();
                            continue;
                        }
                        self.in_user_turn = true;
                        self.turn_kind = Some(MirrorTurnKind::SystemWakeup);
                        self.self_sent_in_turn = false;
                        self.turn_start_reply_gen =
                            effective_reply_gen(hub, self.channel.get(), current_reply_gen);
                        self.active_wakeup_header = Some(if let Some(ref tid) = finished_tid {
                            let label = self.bg_task_labels.get(tid).map(String::as_str);
                            mirror_bg_task_header_with_label(locale, label)
                        } else if is_uuid_like(sender) {
                            let role = self.subagent_roles.get(sender).map(String::as_str);
                            mirror_subagent_wakeup_header(locale, role)
                        } else {
                            mirror_system_wakeup_header(locale).to_owned()
                        });
                    } else {
                        self.reset_active_turn();
                        if self.awaiting_async_finish
                            && self
                                .async_anchor_at
                                .is_none_or(|t| now.saturating_duration_since(t) > ASYNC_ANCHOR_TTL)
                        {
                            self.clear_async_anchor();
                        }
                    }
                }
                Some("PLANNER_RESPONSE") => {
                    if let Some(m) = val["model"]
                        .as_str()
                        .map(unquote_json_string)
                        .filter(|s| !s.is_empty())
                    {
                        self.turn_observed_model = Some(crate::desktop_pull::merge_trace_model(
                            self.turn_observed_model.as_deref(),
                            &m,
                        ));
                    }
                    if let Some(calls) = val["tool_calls"].as_array()
                        && !calls.is_empty()
                    {
                        self.last_turn_error = None;
                        self.waiting_for_user_tool = calls
                            .iter()
                            .any(|c| c["name"].as_str() == Some("ask_question"));
                        for call in calls {
                            let name = call["name"].as_str().unwrap_or("");
                            let args = &call["args"];
                            if name == "invoke_subagent" {
                                let role = args["Role"]
                                    .as_str()
                                    .or_else(|| args["TypeName"].as_str())
                                    .map(unquote_json_string)
                                    .map(|s| s.trim().to_owned())
                                    .filter(|s| !s.is_empty());
                                if role.is_some() {
                                    self.last_subagent_role = role;
                                }
                            } else if name == "run_command" {
                                let cmdline = args["CommandLine"]
                                    .as_str()
                                    .map(unquote_json_string)
                                    .unwrap_or_default();
                                if !is_self_reply_or_send_command_str(&cmdline)
                                    && !cmdline.contains("batonbird wait")
                                    && !cmdline.contains("agent-relay wait")
                                {
                                    let sum = args["toolSummary"]
                                        .as_str()
                                        .map(unquote_json_string)
                                        .map(|s| s.trim().to_owned())
                                        .filter(|s| !s.is_empty() && s != "run_command");
                                    self.last_cmd_summary = sum.or_else(|| {
                                        (!cmdline.trim().is_empty()).then(|| {
                                            let red = crate::live_trace::redact_and_clip(
                                                &cmdline, None, 48,
                                            );
                                            crate::live_trace::format_command_step_detail(&red)
                                        })
                                    });
                                }
                            }
                        }
                        if !self.in_user_turn {
                            continue;
                        }
                        let tracks_async = matches!(
                            self.turn_kind,
                            Some(
                                MirrorTurnKind::UserExplicit
                                    | MirrorTurnKind::AsyncContinuation
                                    | MirrorTurnKind::DiscordAutoReply { .. }
                            )
                        );
                        for call in calls {
                            let name = call["name"].as_str().unwrap_or("");
                            if tracks_async && matches!(name, "invoke_subagent" | "run_workflow") {
                                self.has_async_delegation = true;
                            }
                            let args = &call["args"];
                            if name == "run_command" {
                                let cmdline = args["CommandLine"]
                                    .as_str()
                                    .map(unquote_json_string)
                                    .unwrap_or_default();
                                if is_self_reply_or_send_command_str(&cmdline) {
                                    self.self_sent_in_turn = true;
                                }
                            }
                        }
                        continue;
                    }
                    if !self.in_user_turn {
                        continue;
                    }
                    let status = val["status"].as_str();
                    if matches!(status, Some("CANCELED" | "CANCELLED")) {
                        if let Some(MirrorTurnKind::DiscordAutoReply {
                            msg_id,
                            channel,
                            reply_user_id,
                            ..
                        }) = self.turn_kind
                        {
                            if let (Some(h), Some(actor)) = (hub, self.actor_key.as_deref()) {
                                let ping_owner = h.should_ping_owner_on_reply(actor, msg_id);
                                let _ = h.complete_turn(actor, Some(msg_id), false);
                                h.clear_unreplied_human_turn(actor, Some(channel), Some(msg_id));
                                h.bump_passive_fold(actor);
                                if let Some(step_index) = val["step_index"].as_u64()
                                    && step_index > self.last_mirrored_step
                                    && !self.self_sent_in_turn
                                    && !reply_gen_advanced_for(
                                        Some(h),
                                        channel,
                                        current_reply_gen,
                                        self.turn_start_reply_gen,
                                        Some(msg_id),
                                    )
                                {
                                    let target_ch = Id::new(channel).unwrap_or(self.channel);
                                    if let Some(reply_to) = Id::new(msg_id) {
                                        let notice =
                                            crate::i18n::desktop_auto_reply_cancelled_notice(
                                                locale,
                                            )
                                            .to_owned();
                                        if send_l1_auto_reply(
                                            api,
                                            target_ch,
                                            reply_to,
                                            &notice,
                                            reply_user_id.or(self.owner_id),
                                            ping_owner,
                                            self.workspace_root.as_deref(),
                                            self.home_dir.as_deref(),
                                            locale,
                                            self.max_inline_chars,
                                            self.render_diagrams,
                                            None,
                                        )
                                        .is_some()
                                        {
                                            self.last_mirrored_step = step_index;
                                            cursors.advance(&self.target_key, step_index);
                                        }
                                    }
                                }
                            }
                            self.reset_active_turn();
                            self.clear_async_anchor();
                        }
                        continue;
                    }
                    if matches!(status, Some("ERROR" | "FAILED")) {
                        // Antigravity may auto-retry after a transient `PLANNER_RESPONSE`
                        // ERROR (e.g. output token limit). Record the error and restart the
                        // idle backstop so a retried `DONE` delivers normally, while a real
                        // terminal error still reports after 8s continuous `RUN_STATE_IDLE`.
                        self.last_turn_error =
                            extract_planner_error_summary(&val, self.workspace_root.as_deref())
                                .or_else(|| self.last_turn_error.clone())
                                .or_else(|| Some("desktop error".to_owned()));
                        self.auto_reply_idle_since = None;
                        continue;
                    }
                    if status != Some("DONE") {
                        continue;
                    }
                    self.last_turn_error = None;
                    self.waiting_for_user_tool = false;
                    let kind = self.turn_kind.unwrap_or(MirrorTurnKind::UserExplicit);
                    let wakeup_header = self.active_wakeup_header.take();
                    let tracks_async = matches!(
                        kind,
                        MirrorTurnKind::UserExplicit
                            | MirrorTurnKind::AsyncContinuation
                            | MirrorTurnKind::DiscordAutoReply { .. }
                    );
                    let (kind_channel, kind_msg_id) = match kind {
                        MirrorTurnKind::DiscordAutoReply {
                            msg_id, channel, ..
                        } => (channel, Some(msg_id)),
                        _ => (self.channel.get(), None),
                    };
                    let reply_gen_advanced = reply_gen_advanced_for(
                        hub,
                        kind_channel,
                        current_reply_gen,
                        self.turn_start_reply_gen,
                        kind_msg_id,
                    );
                    if self.self_sent_in_turn || reply_gen_advanced {
                        super::telemetry::record_mirror_skipped();
                        let is_discord_auto_reply =
                            matches!(kind, MirrorTurnKind::DiscordAutoReply { .. });
                        if let MirrorTurnKind::DiscordAutoReply {
                            msg_id, channel, ..
                        } = kind
                        {
                            let skip_reason = if reply_gen_advanced && self.self_sent_in_turn {
                                "reply_gen_and_self_sent"
                            } else if reply_gen_advanced {
                                "reply_gen_advanced"
                            } else {
                                "self_sent_command"
                            };
                            let _ = super::emit(serde_json::json!({
                                "desktop_auto_reply_skipped": msg_id,
                                "actor": self.actor_key,
                                "channel": channel,
                                "reason": skip_reason,
                                "step": val["step_index"].as_u64(),
                            }));
                            if let (Some(h), Some(actor)) = (hub, self.actor_key.as_deref()) {
                                let _ = h.complete_turn(actor, Some(msg_id), true);
                                h.clear_unreplied_human_turn(actor, Some(channel), Some(msg_id));
                            }
                        }
                        self.reset_active_turn();
                        if is_discord_auto_reply {
                            // Once a Discord auto-reply turn was already answered manually,
                            // clear the async anchor so later background task completions
                            // cannot resurrect a reply quoting the finished human message.
                            self.clear_async_anchor();
                        } else if tracks_async && self.has_pending_async_work() {
                            self.awaiting_async_finish = true;
                        } else if tracks_async {
                            self.clear_async_anchor();
                        }
                        continue;
                    }
                    let Some(step_index) = val["step_index"].as_u64() else {
                        continue;
                    };
                    let raw = if has_truncated_content(&val) {
                        lookup_full_transcript_content_with_retry(
                            self.reader.path(),
                            step_index,
                            "PLANNER_RESPONSE",
                        )
                        .or_else(|| val["content"].as_str().map(str::to_owned))
                    } else {
                        val["content"].as_str().map(str::to_owned)
                    }
                    .unwrap_or_default();
                    self.in_user_turn = false;
                    self.turn_kind = None;
                    if raw.trim().is_empty() && tracks_async && self.has_pending_async_work() {
                        self.awaiting_async_finish = true;
                        continue;
                    }
                    if is_silent_reply_marker(&raw)
                        || (kind.allows_explicit_silent_directive()
                            && (is_listener_heartbeat_reply(&raw)
                                || is_explicit_silent_directive(&raw)))
                    {
                        super::telemetry::record_mirror_skipped();
                        if let MirrorTurnKind::DiscordAutoReply {
                            msg_id, channel, ..
                        } = kind
                        {
                            if let (Some(h), Some(actor)) = (hub, self.actor_key.as_deref()) {
                                let _ = h.complete_turn_ex(actor, Some(msg_id), true, false);
                                h.clear_unreplied_human_turn(actor, Some(channel), Some(msg_id));
                            }
                            if step_index > self.last_mirrored_step {
                                self.last_mirrored_step = step_index;
                                cursors.advance(&self.target_key, step_index);
                            }
                        }
                        if tracks_async && self.has_pending_async_work() {
                            self.awaiting_async_finish = true;
                        } else if tracks_async {
                            self.clear_async_anchor();
                        }
                        continue;
                    }
                    if let MirrorTurnKind::DiscordAutoReply {
                        msg_id,
                        channel,
                        reply_user_id,
                        ..
                    } = kind
                    {
                        if step_index > self.last_mirrored_step {
                            if sent_in_tick && !cfg!(test) {
                                thread::sleep(Duration::from_millis(SAME_TICK_PACE_MS));
                            }
                            let target_ch = Id::new(channel).unwrap_or(self.channel);
                            let cleaned_raw = strip_accidental_silent_directives(&raw);
                            let badge_dec = self.resolve_turn_badge_decoration(locale);
                            let ping_owner =
                                hub.zip(self.actor_key.as_deref())
                                    .is_some_and(|(h, actor)| {
                                        h.should_ping_owner_on_reply(actor, msg_id)
                                    });
                            let sent_opt = Id::new(msg_id).and_then(|reply_to| {
                                send_l1_auto_reply(
                                    api,
                                    target_ch,
                                    reply_to,
                                    &cleaned_raw,
                                    reply_user_id.or(self.owner_id),
                                    ping_owner,
                                    self.workspace_root.as_deref(),
                                    self.home_dir.as_deref(),
                                    locale,
                                    self.max_inline_chars,
                                    self.render_diagrams,
                                    badge_dec.as_ref(),
                                )
                            });
                            if let Some(sent_ids) = sent_opt {
                                if let (Some(h), Some(actor)) = (hub, self.actor_key.as_deref()) {
                                    let _ = h.complete_turn(actor, Some(msg_id), true);
                                    h.clear_unreplied_human_turn(
                                        actor,
                                        Some(channel),
                                        Some(msg_id),
                                    );
                                    h.bump_passive_fold(actor);
                                }
                                if let (Some(cs), Some(cid), Some(last_id)) =
                                    (clones, self.clone_id.as_deref(), sent_ids.last())
                                {
                                    cs.update_watermark(cid, last_id.get());
                                }
                                let summary = crate::live_trace::extract_task_subject(
                                    cleaned_raw.trim(),
                                    self.workspace_root.as_deref(),
                                    80,
                                );
                                let is_delegate_reply = reply_user_id.is_some()
                                    && self.owner_id.is_some()
                                    && reply_user_id != self.owner_id;
                                record_desktop_auto_reply_cockpit(
                                    clones,
                                    self.clone_id.as_deref(),
                                    self.actor_key.as_deref().unwrap_or(&self.target_key),
                                    channel,
                                    sent_ids.first().copied(),
                                    summary.as_deref(),
                                    is_delegate_reply,
                                );
                                super::telemetry::record_mirror_sent();
                                let _ = super::emit(serde_json::json!({
                                    "desktop_auto_reply_delivered": msg_id,
                                    "actor": self.actor_key,
                                    "channel": channel,
                                    "reply_id": sent_ids.first().map(|i| i.get()),
                                    "parts": sent_ids.len(),
                                    "step": step_index,
                                }));
                                self.last_mirrored_step = step_index;
                                cursors.advance(&self.target_key, step_index);
                                sent_in_tick = true;
                                if self.async_auto_reply_anchor
                                    == Some((msg_id, channel, reply_user_id))
                                {
                                    self.async_replies_mirrored =
                                        self.async_replies_mirrored.saturating_add(1);
                                }
                            } else {
                                super::telemetry::record_mirror_fail();
                                emit_mirror_failure(
                                    serde_json::json!({
                                        "desktop_auto_reply_failed": msg_id,
                                        "actor": self.actor_key,
                                        "channel": channel,
                                        "step": step_index,
                                    }),
                                    api.last_channel_post_error(channel),
                                );
                            }
                        }
                        if self.has_pending_async_work()
                            && self.async_replies_mirrored < MAX_ASYNC_REPLIES_PER_TURN
                        {
                            self.awaiting_async_finish = true;
                        } else {
                            self.clear_async_anchor();
                        }
                        continue;
                    }
                    if !self.mirror_enabled {
                        if tracks_async && self.has_pending_async_work() {
                            self.awaiting_async_finish = true;
                        } else if tracks_async {
                            self.clear_async_anchor();
                        }
                        continue;
                    }
                    if step_index > self.last_mirrored_step {
                        if sent_in_tick && !cfg!(test) {
                            thread::sleep(Duration::from_millis(SAME_TICK_PACE_MS));
                        }
                        let badge_dec = self.resolve_turn_badge_decoration(locale);
                        let formatted = if let Some(hdr) = wakeup_header.as_deref() {
                            let cleaned = redact_mirror_text(
                                raw.trim(),
                                self.workspace_root.as_deref(),
                                self.home_dir.as_deref(),
                            );
                            let base = format!("{hdr}\n{cleaned}");
                            match badge_dec.as_ref() {
                                Some(dec) => {
                                    super::model_badge::apply_decoration_to_top_header_text(
                                        &base, dec,
                                    )
                                }
                                None => base,
                            }
                        } else {
                            format_mirrored_assistant_reply_with_decoration(
                                &raw,
                                self.workspace_root.as_deref(),
                                self.home_dir.as_deref(),
                                locale,
                                badge_dec.as_ref(),
                            )
                        };
                        if send_l3_silent(
                            api,
                            self.channel,
                            &formatted,
                            self.workspace_root.as_deref(),
                            self.home_dir.as_deref(),
                            locale,
                            self.max_inline_chars,
                            self.render_diagrams,
                        ) {
                            super::telemetry::record_mirror_sent();
                            let _ = super::emit(serde_json::json!({
                                "mirror_delivered": self.target_key,
                                "kind": if kind == MirrorTurnKind::SystemWakeup {
                                    "wakeup_reply"
                                } else {
                                    "reply"
                                },
                                "step": step_index,
                            }));
                            self.last_mirrored_step = step_index;
                            cursors.advance(&self.target_key, step_index);
                            sent_in_tick = true;
                            if kind == MirrorTurnKind::AsyncContinuation {
                                self.async_replies_mirrored =
                                    self.async_replies_mirrored.saturating_add(1);
                            }
                        } else {
                            super::telemetry::record_mirror_fail();
                            emit_mirror_failure(
                                serde_json::json!({
                                    "mirror_failed": self.target_key,
                                    "kind": "reply",
                                    "step": step_index,
                                }),
                                api.last_channel_post_error(self.channel.get()),
                            );
                        }
                    }
                    if tracks_async
                        && self.has_pending_async_work()
                        && self.async_replies_mirrored < MAX_ASYNC_REPLIES_PER_TURN
                    {
                        self.awaiting_async_finish = true;
                    } else if tracks_async {
                        self.clear_async_anchor();
                    }
                }
                _ => {}
            }
        }
        self.check_auto_reply_idle_backstop(api, hub, current_reply_gen, locale, now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::desktop_pull::{SidecarConvState, SidecarWatchTarget};
    use crate::preview::PreviewHttp;
    use serde_json::json;
    use std::sync::{Arc, atomic::AtomicBool};
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };

    struct MirrorMock {
        calls: Arc<Mutex<Vec<(String, String, Value)>>>,
        next_id: Arc<Mutex<u64>>,
    }

    impl Middleware for MirrorMock {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let method = req.method().to_string();
            let path = req.uri().path().to_owned();
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            if path == "/api/v10/users/@me" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
            }
            let resp_ch = path
                .strip_prefix("/api/v10/channels/")
                .and_then(|rest| rest.split('/').next())
                .filter(|s| !s.is_empty())
                .unwrap_or("100")
                .to_owned();
            let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
            self.calls.lock().unwrap().push((method, path, payload));
            let mut id_g = self.next_id.lock().unwrap();
            *id_g = (*id_g).max(resp_ch.parse::<u64>().unwrap_or(0)) + 1;
            let body = json!({"id": id_g.to_string(), "channel_id": resp_ch}).to_string();
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(body.into_bytes()))?)
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-mirror-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn mock_api(calls: Arc<Mutex<Vec<(String, String, Value)>>>) -> Arc<DiscordPreview> {
        Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(MirrorMock {
                    calls,
                    next_id: Arc::new(Mutex::new(5000)),
                }),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        )
    }

    fn append_line(path: &Path, line: &str) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{line}").unwrap();
    }

    #[test]
    fn mirrors_user_input_and_final_reply_with_l3_silent_flags_and_ignores_system_messages() {
        let dir = temp_dir("basic");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));

        let mut mirror = DesktopMirrorState::new(
            "route:demo".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_scope(MirrorScope::UserOnly);

        // System message turn, slash command, checkpoint, canceled reply, intermediate tool call must all stay dark.
        append_line(
            &tp,
            r#"{"step_index":1,"type":"SYSTEM_MESSAGE","status":"DONE","content":"cron"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","content":"bg reply"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":3,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"/compact"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":4,"type":"PLANNER_RESPONSE","status":"DONE","content":"compacted"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":5,"type":"CHECKPOINT","status":"DONE","content":"summary"}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::ZhCn);
        assert!(calls.lock().unwrap().is_empty());

        // Real desktop user turn.
        append_line(
            &tp,
            r#"{"step_index":10,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"第一行\n第二行"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":11,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"read_file","args":{"Path":"a.rs"}}],"content":"intermediate"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":12,"type":"GENERIC","status":"DONE","content":"output"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":13,"type":"PLANNER_RESPONSE","status":"CANCELED","content":"aborted"}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::ZhCn);
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].2["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(recorded[0].2["allowed_mentions"]["replied_user"], false);
            assert_eq!(recorded[0].2["allowed_mentions"]["parse"], json!([]));
            let txt = recorded[0].2["content"].as_str().unwrap();
            assert!(txt.contains("-# 💻 桌面端提问"));
            assert!(txt.contains("> 第一行\n> 第二行"));
        }

        // Final DONE reply arrives.
        append_line(
            &tp,
            r#"{"step_index":14,"type":"PLANNER_RESPONSE","status":"DONE","content":"最终答复"}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::ZhCn);
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert_eq!(recorded[1].2["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            let txt = recorded[1].2["content"].as_str().unwrap();
            assert!(txt.contains("-# 💻 桌面端回复"));
            assert!(txt.contains("最终答复"));
        }
        assert_eq!(cursors.get("route:demo"), 14);

        // NO_REPLY / SILENT final markers are suppressed.
        append_line(
            &tp,
            r#"{"step_index":15,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"check"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":16,"type":"PLANNER_RESPONSE","status":"DONE","content":"NO_REPLY"}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::ZhCn);
        assert_eq!(calls.lock().unwrap().len(), 3); // only prompt mirrored
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolves_truncated_content_from_transcript_full_jsonl_by_step_index() {
        let dir = temp_dir("full-lookup");
        let tp = dir.join("transcript.jsonl");
        let full = dir.join("transcript_full.jsonl");
        fs::write(&tp, "").unwrap();
        let long_reply = format!("START {} END", "x".repeat(420));
        append_line(
            &full,
            &json!({"step_index": 20, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "full prompt"}).to_string(),
        );
        append_line(
            &full,
            &json!({"step_index": 21, "type": "PLANNER_RESPONSE", "status": "DONE", "content": long_reply}).to_string(),
        );
        let cursors = MirrorCursorStore::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut mirror = DesktopMirrorState::new(
            "route:full".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_scope(MirrorScope::UserOnly);
        append_line(
            &tp,
            r#"{"step_index":20,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"trunc...","truncated_fields":["content"]}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":21,"type":"PLANNER_RESPONSE","status":"DONE","content":"trunc...","truncated_fields":["content"]}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::En);
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert!(
            recorded[0].2["content"]
                .as_str()
                .unwrap()
                .contains("full prompt")
        );
        assert!(recorded[1].2["content"].as_str().unwrap().contains("END"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn suppresses_assistant_mirror_when_agent_sent_via_batonbird_or_channel_reply_gen_bumped() {
        let dir = temp_dir("suppress");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut mirror = DesktopMirrorState::new(
            "route:sup".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            None,
            &cursors,
            5,
        );

        // Path A: tool_call invokes `batonbird reply`.
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"发给频道"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird reply lead --stdin"}}]}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":3,"type":"PLANNER_RESPONSE","status":"DONE","content":"已发送"}"#,
        );
        mirror.tick(&api, &cursors, 5, Locale::ZhCn);
        assert_eq!(calls.lock().unwrap().len(), 1);

        // Path B: channel_reply_gen incremented externally during the turn.
        append_line(
            &tp,
            r#"{"step_index":4,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"再发一条"}"#,
        );
        mirror.tick(&api, &cursors, 5, Locale::ZhCn);
        append_line(
            &tp,
            r#"{"step_index":5,"type":"PLANNER_RESPONSE","status":"DONE","content":"dup reply"}"#,
        );
        mirror.tick(&api, &cursors, 6, Locale::ZhCn);
        assert_eq!(calls.lock().unwrap().len(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn backfill_zero_on_startup_and_cursor_persists_across_restarts() {
        let dir = temp_dir("backfill");
        let tp = dir.join("transcript.jsonl");
        let state = dir.join("state");
        fs::write(&tp, "").unwrap();
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"old prompt"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","content":"old reply"}"#,
        );
        let cursors = MirrorCursorStore::open(&state).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut mirror = DesktopMirrorState::new(
            "route:bf".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_scope(MirrorScope::UserOnly);
        mirror.tick(&api, &cursors, 0, Locale::En);
        assert!(calls.lock().unwrap().is_empty());

        append_line(
            &tp,
            r#"{"step_index":50,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"fresh"}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::En);
        assert_eq!(calls.lock().unwrap().len(), 1);
        drop(cursors);

        let reopened = MirrorCursorStore::open(&state).unwrap();
        assert_eq!(reopened.get("route:bf"), 50);
        #[cfg(unix)]
        {
            let mode = {
                use std::os::unix::fs::PermissionsExt;
                fs::metadata(state.join(MIRROR_CURSORS_FILE))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777
            };
            assert_eq!(mode, 0o600);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn redact_mirror_text_scrubs_secrets_keys_and_paths_while_preserving_markdown() {
        let sample = "\
### Check config
```sh
Authorization: Bearer secret_token_123456
export OPENAI_KEY=sk-1234567890abcdef1234
ghp_abcdefghijklmnopqrstuvwxyz123456
token=\"very_secret_val\"
```
-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEA
-----END RSA PRIVATE KEY-----
File at /Users/alice/projects/demo/src/lib.rs and fake discord MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0.abcdef.abcdefghijklmnopqrstuvwxyz01234";
        let out = redact_mirror_text(
            sample,
            Some(Path::new("/Users/alice/projects/demo")),
            Some(Path::new("/Users/alice")),
        );
        assert!(out.contains("### Check config"));
        assert!(out.contains("```sh"));
        assert!(out.contains("[REDACTED_PRIVATE_KEY]"));
        assert!(!out.contains("MIIEowIBAAKCAQEA"));
        assert!(!out.contains("secret_token_123456"));
        assert!(!out.contains("sk-1234567890abcdef1234"));
        assert!(!out.contains("ghp_abcdefghijklmnopqrstuvwxyz123456"));
        assert!(!out.contains("very_secret_val"));
        assert!(!out.contains("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0"));
        assert!(!out.contains("/Users/alice/"));
        let win_out = redact_mirror_text(
            r"Path C:\Users\alice\projects\demo\src\lib.rs and D:/Users/bob/notes.md",
            None,
            None,
        );
        assert!(win_out.contains(r"~/projects\demo\src\lib.rs"));
        assert!(win_out.contains("~/notes.md"));
        assert!(!win_out.contains(r"C:\Users\alice\"));
        assert!(!win_out.contains("D:/Users/bob/"));
        assert!(out.contains("./src/lib.rs"));
    }

    #[test]
    fn user_only_mirrors_background_task_subagent_and_plan_mode_finish() {
        let dir = temp_dir("async-user-only");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut st = DesktopMirrorState::new(
            "route:test".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            Some(dir.clone()),
            &cursors,
            0,
        )
        .with_scope(MirrorScope::UserOnly);
        let t0 = Instant::now();

        // 1. Human prompt -> background GENERIC task -> empty parent reply -> still-running heartbeat -> task finish -> reply.
        append_line(
            &tp,
            &json!({"step_index": 1, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "Run full build"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 2, "type": "GENERIC", "status": "DONE", "content": "Tool is running as a background task with task id: conv-1/task-9\nTask Description: cargo build --release"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 3, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": ""}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 4, "type": "SYSTEM_MESSAGE", "sender": "conv-1/task-9", "content": "Background command is still running after 60s:"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 5, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Ignore heartbeat chatter"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 6, "type": "SYSTEM_MESSAGE", "sender": "conv-1/task-9", "content": "Task id \"conv-1/task-9\" finished with result: Command exited with code 0."}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 7, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Build succeeded cleanly."}).to_string(),
        );
        st.tick_at(&api, &cursors, 0, Locale::En, t0);

        // 2. Human prompt -> invoke_subagent + Created subagent -> Plan mode handoff -> subagent UUID callback -> reply.
        let sub_id = "11111111-2222-3333-4444-555555555555";
        append_line(
            &tp,
            &json!({"step_index": 8, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "Delegate review"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 9, "type": "SYSTEM_MESSAGE", "sender": "system", "content": "Plan mode is off: this turn runs on the execution model."}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 10, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [{"name": "invoke_subagent", "args": {"Role": "Reviewer"}}]}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 11, "type": "GENERIC", "status": "DONE", "content": format!("Created the following subagent:\n{{\"conversationId\":\"{sub_id}\"}}")}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 12, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Started reviewer."}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 13, "type": "SYSTEM_MESSAGE", "sender": sub_id, "content": "Review complete: LGTM"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 14, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Reviewer signed off."}).to_string(),
        );
        st.tick_at(&api, &cursors, 0, Locale::En, t0 + Duration::from_secs(60));

        let sent = calls.lock().unwrap();
        let contents: Vec<&str> = sent
            .iter()
            .filter_map(|(_, _, p)| p["content"].as_str())
            .collect();
        assert!(contents.iter().any(|c| c.contains("Run full build")));
        assert!(
            contents
                .iter()
                .any(|c| c.contains("Build succeeded cleanly."))
        );
        assert!(
            !contents
                .iter()
                .any(|c| c.contains("Ignore heartbeat chatter"))
        );
        assert!(contents.iter().any(|c| c.contains("Delegate review")));
        assert!(contents.iter().any(|c| c.contains("Started reviewer.")));
        assert!(contents.iter().any(|c| c.contains("Reviewer signed off.")));
        for (_, _, p) in sent.iter() {
            assert_eq!(p["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn user_only_blocks_wait_bus_cron_ttl_cancel_and_dedups_self_sent() {
        let dir = temp_dir("async-isolation");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut st = DesktopMirrorState::new(
            "route:test".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            Some(dir.clone()),
            &cursors,
            0,
        )
        .with_scope(MirrorScope::UserOnly);
        let t0 = Instant::now();

        // Human prompt + background task, then wait/peer_bus/cron must NOT leak.
        append_line(
            &tp,
            &json!({"step_index": 1, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "Start job"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 2, "type": "GENERIC", "status": "DONE", "content": "Tool is running as a background task with task id: conv-1/task-1\nTask Description: sleep 10"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 3, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": ""}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 4, "type": "SYSTEM_MESSAGE", "sender": "conv-1/task-2", "content": "Task id \"conv-1/task-2\" finished with result: Command output:\n[PEER_BUS | from=peer(Peer Bot) | intent=dispatch]\nhello"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 5, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Must stay hidden bus"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 6, "type": "SYSTEM_MESSAGE", "sender": "cron", "content": "Cron: daily digest"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 7, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Must stay hidden cron"}).to_string(),
        );
        st.tick_at(&api, &cursors, 0, Locale::En, t0);

        // TTL expired (>30m).
        append_line(
            &tp,
            &json!({"step_index": 8, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "Slow job"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 9, "type": "GENERIC", "status": "DONE", "content": "Tool is running as a background task with task id: conv-1/task-3\nTask Description: long-job"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 10, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": ""}).to_string(),
        );
        st.tick_at(&api, &cursors, 0, Locale::En, t0);
        append_line(
            &tp,
            &json!({"step_index": 11, "type": "SYSTEM_MESSAGE", "sender": "conv-1/task-3", "content": "Task id \"conv-1/task-3\" finished with result: ok"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 12, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Expired reply hidden"}).to_string(),
        );
        st.tick_at(
            &api,
            &cursors,
            0,
            Locale::En,
            t0 + Duration::from_secs(31 * 60),
        );

        // Server restart / force cancel clears anchor.
        append_line(
            &tp,
            &json!({"step_index": 13, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "Cancelled job"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 14, "type": "GENERIC", "status": "DONE", "content": "Tool is running as a background task with task id: conv-1/task-4\nTask Description: work"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 15, "type": "SYSTEM_MESSAGE", "sender": "sys", "content": "stopped due to user force cancellation"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 16, "type": "SYSTEM_MESSAGE", "sender": "conv-1/task-4", "content": "Task id \"conv-1/task-4\" finished with result: ok"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 17, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Cancelled reply hidden"}).to_string(),
        );
        st.tick_at(
            &api,
            &cursors,
            0,
            Locale::En,
            t0 + Duration::from_secs(32 * 60),
        );

        // Self-sent async finish is deduplicated cleanly.
        append_line(
            &tp,
            &json!({"step_index": 18, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "Self sent job"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 19, "type": "GENERIC", "status": "DONE", "content": "Tool is running as a background task with task id: conv-1/task-5\nTask Description: job"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 20, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": ""}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 21, "type": "SYSTEM_MESSAGE", "sender": "conv-1/task-5", "content": "Task id \"conv-1/task-5\" finished with result: ok"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 22, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [{"name": "run_command", "args": {"CommandLine": "batonbird send test --text ok"}}]}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 23, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Duplicate reply hidden"}).to_string(),
        );
        st.tick_at(
            &api,
            &cursors,
            0,
            Locale::En,
            t0 + Duration::from_secs(33 * 60),
        );

        let sent = calls.lock().unwrap();
        let contents: Vec<&str> = sent
            .iter()
            .filter_map(|(_, _, p)| p["content"].as_str())
            .collect();
        for forbidden in [
            "Must stay hidden bus",
            "Must stay hidden cron",
            "Expired reply hidden",
            "Cancelled reply hidden",
            "Duplicate reply hidden",
        ] {
            assert!(
                !contents.iter().any(|c| c.contains(forbidden)),
                "unexpectedly mirrored: {forbidden}"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn scope_all_mirrors_collab_and_cron_with_headers_and_filters_noise() {
        let dir = temp_dir("scope-all");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut st = DesktopMirrorState::new(
            "route:test".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            Some(dir.clone()),
            &cursors,
            0,
        )
        .with_scope(MirrorScope::All);
        let t0 = Instant::now();

        // 1. Direct PEER_BUS wakeup -> compressed header, no raw envelope.
        append_line(
            &tp,
            &json!({"step_index": 1, "type": "SYSTEM_MESSAGE", "sender": "bus", "content": "[PEER_BUS | from=peer(Peer Bot) | intent=dispatch | thread=t-1]\nPlease check logs."}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 2, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Logs look healthy."}).to_string(),
        );

        // 2. Wait JSON one_way_wakeup handback -> compressed handback header.
        let wait_bus = json!({"ok": true, "item": {"msg_id": 10, "channel": 100, "one_way_wakeup": true, "sender_actor": "peer", "sender_label": "Peer Bot", "prompt": "[PEER_BUS | from=peer(Peer Bot) | intent=handback]\nDone"}}).to_string();
        append_line(
            &tp,
            &json!({"step_index": 3, "type": "SYSTEM_MESSAGE", "sender": "conv/task-1", "content": format!("Command output:\n{wait_bus}")}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 4, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Integrated handback."}).to_string(),
        );

        // 3. Listener heartbeat reply is suppressed.
        append_line(
            &tp,
            &json!({"step_index": 5, "type": "SYSTEM_MESSAGE", "sender": "bus", "content": "[PEER_BUS | from=peer(Peer Bot) | intent=notify]\nping"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 6, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "已恢复监听"}).to_string(),
        );

        // 4. Normal Discord human wait inbound & replaced churn stay suppressed.
        let wait_human = json!({"ok": true, "item": {"msg_id": 20, "channel": 100, "one_way_wakeup": false, "prompt": "hi from discord"}}).to_string();
        append_line(
            &tp,
            &json!({"step_index": 7, "type": "SYSTEM_MESSAGE", "sender": "conv/task-2", "content": format!("Command output:\n{wait_human}")}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 8, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Discord inbound must not mirror"}).to_string(),
        );
        let wait_churn = json!({"ok": false, "error": "replaced"}).to_string();
        append_line(
            &tp,
            &json!({"step_index": 9, "type": "SYSTEM_MESSAGE", "sender": "conv/task-3", "content": format!("Command output:\n{wait_churn}")}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 10, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Replaced churn must not mirror"}).to_string(),
        );

        // 5. Cron wakeup mirrors with scheduled header.
        append_line(
            &tp,
            &json!({"step_index": 11, "type": "SYSTEM_MESSAGE", "sender": "cron", "content": "Cron: hourly check"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 12, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "All green."}).to_string(),
        );

        // 6. Self-sent wakeup reply is suppressed via reply_gen bump during turn.
        st.tick_at(&api, &cursors, 0, Locale::En, t0);
        append_line(
            &tp,
            &json!({"step_index": 13, "type": "SYSTEM_MESSAGE", "sender": "bus", "content": "[PEER_BUS | from=peer(Peer Bot) | intent=dispatch]\nreply"}).to_string(),
        );
        st.tick_at(&api, &cursors, 0, Locale::En, t0 + Duration::from_secs(2));
        append_line(
            &tp,
            &json!({"step_index": 14, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Already replied via IPC"}).to_string(),
        );
        st.tick_at(&api, &cursors, 1, Locale::En, t0 + Duration::from_secs(5));

        let sent = calls.lock().unwrap();
        let contents: Vec<&str> = sent
            .iter()
            .filter_map(|(_, _, p)| p["content"].as_str())
            .collect();
        assert_eq!(contents.len(), 3, "got: {contents:?}");
        assert!(
            contents[0].starts_with(
                "-# 🔄 Collab wakeup · from Peer Bot · Please check logs.\nLogs look healthy."
            ),
            "got: {:?}",
            contents[0]
        );
        assert!(!contents[0].contains("[PEER_BUS"));
        assert!(
            contents[1]
                .starts_with("-# 🔄 Collab handback · from Peer Bot · Done\nIntegrated handback."),
            "got: {:?}",
            contents[1]
        );
        assert!(
            contents[2].starts_with("-# ⏰ Scheduled check ·"),
            "got: {:?}",
            contents[2]
        );
        assert!(
            contents[2].ends_with("\nAll green."),
            "got: {:?}",
            contents[2]
        );
        for (_, _, p) in sent.iter() {
            assert_eq!(p["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn strip_xml_wrappers_and_filter_wrapped_slash_or_bus_inputs() {
        let paired = "<USER_REQUEST>\n选A吧\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-12-27T06:49:37+08:00.\n</ADDITIONAL_METADATA>";
        assert_eq!(strip_desktop_user_input_wrappers(paired), "选A吧");

        let truncated = "<USER_REQUEST>\nCheck logs\n<ADDITIONAL_METADATA>\nlocal time...";
        assert_eq!(strip_desktop_user_input_wrappers(truncated), "Check logs");

        let settings_only = "<USER_SETTINGS_CHANGE>\n{\"model\":\"x\"}\n</USER_SETTINGS_CHANGE>\n<ADDITIONAL_METADATA>\ntime\n</ADDITIONAL_METADATA>";
        assert_eq!(strip_desktop_user_input_wrappers(settings_only), "");

        let prose_with_xml =
            "Please parse ```xml\n<USER_REQUEST>example</USER_REQUEST>\n``` cleanly.";
        assert_eq!(
            strip_desktop_user_input_wrappers(prose_with_xml),
            prose_with_xml
        );

        let dir = temp_dir("xml-wrap");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut st = DesktopMirrorState::new(
            "route:test".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            Some(dir.clone()),
            &cursors,
            0,
        );
        assert_eq!(st.scope(), MirrorScope::All);

        append_line(
            &tp,
            &json!({"step_index": 1, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "<USER_REQUEST>\n/compact\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\ntime\n</ADDITIONAL_METADATA>"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 2, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "<USER_REQUEST>\n[PEER_BUS | from=a]\nhi\n</USER_REQUEST>"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 3, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": settings_only}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 4, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": paired}).to_string(),
        );
        st.tick_at(&api, &cursors, 0, Locale::ZhCn, Instant::now());

        let sent = calls.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].2["content"], "-# 💻 桌面端提问\n> 选A吧");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn envelope_correlation_rich_headers_and_explicit_silent_directive() {
        let dir = temp_dir("env-corr");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut st = DesktopMirrorState::new(
            "route:test".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            Some(dir.clone()),
            &cursors,
            0,
        );
        let t0 = Instant::now();

        // 1. Real Antigravity timer spawn + fire (top-level sender=null) -> Scheduled check + subject.
        append_line(
            &tp,
            &json!({"step_index": 1, "type": "GENERIC", "status": "RUNNING", "content": "Tool is running as a background task with task id: conv-1/task-55\nTask Description: Timer: 15m, Prompt: Check CI progress"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 2, "type": "SYSTEM_MESSAGE", "content": "<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-27T03:00:00Z sender=conv-1/task-55 priority=MESSAGE_PRIORITY_HIGH content=Check CI progress\n</SYSTEM_MESSAGE>"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 3, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "CI is still building."}).to_string(),
        );

        // 2. Same timer firing with `[SILENT]` internal deferral memo -> suppressed!
        append_line(
            &tp,
            &json!({"step_index": 4, "type": "SYSTEM_MESSAGE", "content": "<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-27T03:15:00Z sender=conv-1/task-55 priority=MESSAGE_PRIORITY_HIGH content=Check CI progress\n</SYSTEM_MESSAGE>"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 5, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "[SILENT] af7a300 still waiting, deferring."}).to_string(),
        );

        // 3. Background command completion -> Background task finished + toolSummary label.
        append_line(
            &tp,
            &json!({"step_index": 6, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [{"name": "run_command", "args": {"CommandLine": "cargo build --release", "toolSummary": "Release build"}}]}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 7, "type": "GENERIC", "status": "DONE", "content": "Tool is running as a background task with task id: conv-1/task-60\nTask Description: cargo build --release"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 8, "type": "SYSTEM_MESSAGE", "content": "<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-27T03:20:00Z sender=conv-1/task-60 priority=MESSAGE_PRIORITY_HIGH content=Task id \"conv-1/task-60\" finished with result: ok\n</SYSTEM_MESSAGE>"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 9, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Build succeeded."}).to_string(),
        );

        // 4. Subagent callback correlation -> Subagent reply + Role.
        let sid = "12345678-1234-1234-1234-1234567890ab";
        append_line(
            &tp,
            &json!({"step_index": 10, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [{"name": "invoke_subagent", "args": {"Role": "Browser QA", "Prompt": "secret"}}]}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 11, "type": "GENERIC", "status": "DONE", "content": format!("Created the following subagent: {{\"conversationId\":\"{sid}\"}}")}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 12, "type": "SYSTEM_MESSAGE", "content": format!("<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-27T03:21:00Z sender={sid} priority=MESSAGE_PRIORITY_HIGH content=done\n</SYSTEM_MESSAGE>")}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 13, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "QA passed."}).to_string(),
        );

        // 5. `[LOCAL_NOTIFY]` header + subject.
        append_line(
            &tp,
            &json!({"step_index": 14, "type": "SYSTEM_MESSAGE", "content": "[LOCAL_NOTIFY | from=monitor(Health Monitor)]\nDisk usage above 90%"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 15, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "Cleaned old logs."}).to_string(),
        );

        // 6. `[SILENT]` inside a human desktop reply MUST NOT suppress it.
        append_line(
            &tp,
            &json!({"step_index": 16, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "<USER_REQUEST>\nExplain the token\n</USER_REQUEST>"}).to_string(),
        );
        append_line(
            &tp,
            &json!({"step_index": 17, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [], "content": "[SILENT] suppresses wakeup mirrors only."}).to_string(),
        );

        st.tick_at(&api, &cursors, 0, Locale::ZhCn, t0);
        let sent = calls.lock().unwrap();
        let contents: Vec<&str> = sent
            .iter()
            .filter_map(|(_, _, p)| p["content"].as_str())
            .collect();
        assert_eq!(contents.len(), 6, "got: {contents:?}");
        assert_eq!(
            contents[0],
            "-# ⏰ 定时巡检 · Check CI progress\nCI is still building."
        );
        assert_eq!(
            contents[1],
            "-# ⚙️ 后台任务完成 · Release build\nBuild succeeded."
        );
        assert_eq!(contents[2], "-# 🤖 子代理回传 · Browser QA\nQA passed.");
        assert!(contents[3].starts_with(
            "-# 🔔 后台通知 · 来自 Health Monitor · Disk usage above 90%\nCleaned old logs."
        ));
        assert_eq!(contents[4], "-# 💻 桌面端提问\n> Explain the token");
        assert_eq!(
            contents[5],
            "-# 💻 桌面端回复\n[SILENT] suppresses wakeup mirrors only."
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn desktop_push_inbound_marker_prevents_echo_and_strips_push_note_from_subject() {
        assert_eq!(
            classify_wait_system_message(
                "[BATONBIRD_DISCORD_INBOUND | actor=ops | channel=1 | msg_id=9 | from=Owner]\n(Push note: ...)\n\nhello"
            ),
            Some(WaitSystemKind::DiscordHumanInbound)
        );
        assert_eq!(
            classify_wait_system_message(r#"{"ok":true,"mode":"desktop_push","note":"no wait"}"#),
            Some(WaitSystemKind::ListenerChurn)
        );
        let subj = extract_clean_mirror_subject(
            "[PEER_BUS | from=aiaa | intent=dispatch]\nDeploy status check\n\n(Push note: desktop_push mode is active; finish your turn directly without running batonbird wait.)",
            None,
            None,
            72,
        );
        assert_eq!(subj.as_deref(), Some("Deploy status check"));
    }

    #[test]
    fn mirror_cursor_reset_and_bootstrap_prompt_marker_suppression() {
        let dir = temp_dir("mirror-bootstrap-reset");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir.join("state")).unwrap();
        cursors.advance("route:bot-d", 42);
        assert_eq!(cursors.get("route:bot-d"), 42);
        cursors.reset("route:bot-d");
        assert_eq!(cursors.get("route:bot-d"), 0);

        let mut mirror = DesktopMirrorState::new(
            "route:bot-d".to_owned(),
            Id::new(100).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        );
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n[BATONBIRD_DESKTOP_BOOTSTRAP | kind=session_rotate | actor=bot-d | previous=old]\nRotate now.\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","content":"Ready."}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::En);
        assert!(calls.lock().unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn single_write_auto_reply_anti_echo_orchestrator_async_and_no_double_send() {
        use crate::desktop_pull::{DesktopQueue, DesktopQueueItem, SidecarWatchTarget};
        use std::sync::atomic::AtomicBool;
        let dir = temp_dir("mirror-auto-reply");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir.join("state")).unwrap();

        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            DesktopQueue::open(&dir.join("q")).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("perf", true);

        let human = DesktopQueueItem {
            seq: 1,
            bot: "perf".to_owned(),
            lane_key: "perf-lane".to_owned(),
            guild: 1,
            channel: 222,
            channel_alias: None,
            msg_id: 5001,
            reference_id: None,
            sender_id: 99,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "Check KPI".to_owned(),
            prompt: "Check KPI".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 5001,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: 100,
            trace_channel: 222,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(human).unwrap();
        let poll = hub.sidecar_poll(
            &[SidecarWatchTarget {
                actor: "perf".to_owned(),
                conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
                delivery: "push".to_owned(),
                as_user_human: true,
                as_user_model: Some("gemini-4-neon-high".to_owned()),
                as_user_model_source: Some("config".to_owned()),
            }],
            Locale::ZhCn,
            Duration::from_millis(0),
            Some("0.13.0"),
            &AtomicBool::new(false),
        );
        assert_eq!(poll["items"][0]["as_user"], true);
        assert_eq!(poll["items"][0]["title"], "");
        assert_eq!(poll["items"][0]["content"], "📱 Discord\nCheck KPI");

        let mut mirror = DesktopMirrorState::new(
            "clone:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_mirror_enabled(false)
        .with_auto_reply_enabled(true);

        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));

        // Simulate injected USER_EXPLICIT + Orchestrator plan transition + final PLANNER_RESPONSE.
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nCheck KPI\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnow\n</ADDITIONAL_METADATA>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"SYSTEM_MESSAGE","source":"SYSTEM","content":"Plan mode is off: this turn runs on the execution model."}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":3,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"read_file","args":{"Path":"kpi.md"}}],"content":"Checking."}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":4,"type":"PLANNER_RESPONSE","status":"DONE","content":"KPI is on track."}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);

        let recorded = calls.lock().unwrap().clone();
        assert_eq!(
            recorded.len(),
            1,
            "expected 1 L1 auto-reply (no prompt echo, no intermediate)"
        );
        assert_eq!(recorded[0].1, "/api/v10/channels/222/messages");
        assert_eq!(recorded[0].2["content"], "KPI is on track.");
        assert_eq!(recorded[0].2["flags"], 0);
        assert_eq!(recorded[0].2["message_reference"]["message_id"], "5001");
        assert_eq!(recorded[0].2["allowed_mentions"]["replied_user"], true);
        assert!(hub.in_flight("perf").is_none());

        // Unmatched desktop typing stays silent when mirror_enabled=false.
        append_line(
            &tp,
            r#"{"step_index":5,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\nLocal only question\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":6,"type":"PLANNER_RESPONSE","status":"DONE","content":"Local only reply"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 1, Locale::ZhCn, Some(&hub), None);
        assert_eq!(calls.lock().unwrap().len(), 1);

        // If agent manually sent a reply (reply_gen bumped), auto-reply skips to avoid double-send.
        let h2 = human_clone_for_test();
        let _ = hub.enqueue_local_notify(h2).unwrap();
        let _ = hub.sidecar_poll(
            &[SidecarWatchTarget {
                actor: "perf".to_owned(),
                conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
                delivery: "push".to_owned(),
                as_user_human: true,
                as_user_model: Some("gemini-4-neon-high".to_owned()),
                as_user_model_source: Some("config".to_owned()),
            }],
            Locale::ZhCn,
            Duration::from_millis(0),
            Some("0.13.0"),
            &AtomicBool::new(false),
        );
        append_line(
            &tp,
            r#"{"step_index":7,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nSecond check\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 1, Locale::ZhCn, Some(&hub), None);
        append_line(
            &tp,
            r#"{"step_index":8,"type":"PLANNER_RESPONSE","status":"DONE","content":"Already sent manually."}"#,
        );
        mirror.tick_with_context(&api, &cursors, 2, Locale::ZhCn, Some(&hub), None);
        assert_eq!(
            calls.lock().unwrap().len(),
            1,
            "reply_gen bump must prevent double-send"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    fn human_clone_for_test() -> crate::desktop_pull::DesktopQueueItem {
        crate::desktop_pull::DesktopQueueItem {
            seq: 2,
            bot: "perf".to_owned(),
            lane_key: "perf-lane".to_owned(),
            guild: 1,
            channel: 222,
            channel_alias: None,
            msg_id: 5002,
            reference_id: None,
            sender_id: 99,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "Second check".to_owned(),
            prompt: "Second check".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 5002,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: 101,
            trace_channel: 222,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        }
    }

    #[test]
    fn mid_turn_system_messages_preserve_discord_auto_reply_and_user_explicit() {
        let dir = temp_dir("mid-turn-protect");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q")).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("perf", true);

        let mut mirror = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_scope(MirrorScope::All)
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_mirror_enabled(false)
        .with_auto_reply_enabled(true);

        let req = human_clone_for_test();
        let _ = hub.enqueue_local_notify(req).unwrap();
        let _ = hub.sidecar_poll(
            &[SidecarWatchTarget {
                actor: "perf".to_owned(),
                conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
                delivery: "push".to_owned(),
                as_user_human: true,
                as_user_model: Some("gemini-4-neon-high".to_owned()),
                as_user_model_source: Some("config".to_owned()),
            }],
            Locale::En,
            Duration::ZERO,
            Some("0.13.1"),
            &AtomicBool::new(false),
        );
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nSecond check\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"GENERIC","status":"DONE","content":"Tool is running as a background task with task id: conv-1/task-99\nTask Description: build"}"#,
        );
        // Fire every disruptive mid-turn SYSTEM_MESSAGE while the human turn is still running.
        append_line(
            &tp,
            r#"{"step_index":3,"type":"SYSTEM_MESSAGE","sender":"conv-1/task-99","content":"Task id \"conv-1/task-99\" was canceled with result: aborted"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":4,"type":"SYSTEM_MESSAGE","sender":"sys","content":"Background command is still running after 10 seconds"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":5,"type":"SYSTEM_MESSAGE","sender":"sys","content":"[PEER_BUS | from=other(Other Bot) | intent=notify]\ninterleaved ping"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":6,"type":"SYSTEM_MESSAGE","sender":"sys","content":"Command output:\n{\"ok\":false,\"error\":\"timeout\"}"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":7,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"Final answer preserved."}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);

        assert!(
            hub.in_flight("perf").is_none(),
            "DiscordAutoReply must complete cleanly despite mid-turn SYSTEM_MESSAGE noise"
        );
        let sent = calls.lock().unwrap();
        assert_eq!(sent.len(), 1, "expected 1 L1 auto-reply, got: {:?}", *sent);
        assert_eq!(sent[0].2["flags"], 0);
        assert!(
            sent[0].2["content"]
                .as_str()
                .unwrap()
                .contains("Final answer preserved.")
        );
        assert_eq!(sent[0].2["message_reference"]["message_id"], "5002");
        drop(sent);

        // Also verify UserExplicit turn survives Rule 3 and canceled task notification.
        let mut m2 = DesktopMirrorState::new(
            "route:user-exp".to_owned(),
            Id::new(223).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_scope(MirrorScope::All)
        .with_mirror_enabled(true);
        append_line(
            &tp,
            r#"{"step_index":8,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\nRun check\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":9,"type":"SYSTEM_MESSAGE","sender":"sys","content":"Background command is still running after 5 seconds"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":10,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"User explicit reply."}"#,
        );
        m2.tick_with_context(&api, &cursors, 0, Locale::En, None, None);
        let contents: Vec<String> = calls
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(_, _, p)| p["content"].as_str().map(str::to_owned))
            .collect();
        assert!(contents.iter().any(|c| c.contains("User explicit reply.")));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn terminal_cancel_and_idle_error_backstop_settle_discord_auto_reply_in_flight() {
        let dir = temp_dir("terminal-cancel-idle");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q")).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("perf", true);

        let target = [SidecarWatchTarget {
            actor: "perf".to_owned(),
            conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
            delivery: "push".to_owned(),
            as_user_human: true,
            as_user_model: Some("gemini-4-neon-high".to_owned()),
            as_user_model_source: Some("config".to_owned()),
        }];
        let mut mirror = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_mirror_enabled(false)
        .with_auto_reply_enabled(true);

        // 1. Force cancellation settles in_flight and posts cancelled notice.
        let mut h1 = human_clone_for_test();
        h1.msg_id = 6001;
        h1.chain_root = 6001;
        h1.content = "Cancel test".to_owned();
        h1.prompt = "Cancel test".to_owned();
        hub.enqueue_local_notify(h1).unwrap();
        let _ = hub.sidecar_poll(
            &target,
            Locale::En,
            Duration::ZERO,
            Some("0.13.1"),
            &AtomicBool::new(false),
        );
        assert_eq!(hub.sidecar_ack("perf", 6001, true, None)["ok"], true);
        assert_eq!(hub.in_flight("perf").map(|i| i.msg_id), Some(6001));
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nCancel test\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"SYSTEM_MESSAGE","sender":"sys","content":"stopped due to user force cancellation"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);
        assert!(hub.in_flight("perf").is_none());
        assert!(
            calls.lock().unwrap().last().unwrap().2["content"]
                .as_str()
                .unwrap()
                .contains("cancelled")
        );

        // 2. PLANNER_RESPONSE(status="CANCELED") settles in_flight cleanly.
        let mut h2 = human_clone_for_test();
        h2.msg_id = 6002;
        h2.chain_root = 6002;
        h2.content = "Planner cancel".to_owned();
        h2.prompt = "Planner cancel".to_owned();
        hub.enqueue_local_notify(h2).unwrap();
        let _ = hub.sidecar_poll(
            &target,
            Locale::En,
            Duration::ZERO,
            Some("0.13.1"),
            &AtomicBool::new(false),
        );
        assert_eq!(hub.sidecar_ack("perf", 6002, true, None)["ok"], true);
        assert_eq!(hub.in_flight("perf").map(|i| i.msg_id), Some(6002));
        append_line(
            &tp,
            r#"{"step_index":3,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nPlanner cancel\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":4,"type":"PLANNER_RESPONSE","status":"CANCELED","content":""}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);
        assert!(hub.in_flight("perf").is_none());

        // 3. ERROR_MESSAGE + continuous 8s RUN_STATE_IDLE backstop settles and notifies error.
        //    First verify ask_question blocks premature backstop firing.
        let mut h3 = human_clone_for_test();
        h3.msg_id = 6003;
        h3.chain_root = 6003;
        h3.content = "Ask wait".to_owned();
        h3.prompt = "Ask wait".to_owned();
        hub.enqueue_local_notify(h3).unwrap();
        let _ = hub.sidecar_poll(
            &target,
            Locale::En,
            Duration::ZERO,
            Some("0.13.1"),
            &AtomicBool::new(false),
        );
        assert_eq!(hub.sidecar_ack("perf", 6003, true, None)["ok"], true);
        assert_eq!(hub.in_flight("perf").map(|i| i.msg_id), Some(6003));
        hub.sidecar_report_states(vec![SidecarConvState {
            actor: "perf".to_owned(),
            conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
            run_state: "RUN_STATE_IDLE".to_owned(),
            reachable: true,
            update_time: None,
        }]);
        let t0 = Instant::now();
        append_line(
            &tp,
            r#"{"step_index":5,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nAsk wait\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":6,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"ask_question","args":{}}]}"#,
        );
        mirror.tick_at_with_context(&api, &cursors, 0, Locale::En, t0, Some(&hub), None);
        mirror.tick_at_with_context(
            &api,
            &cursors,
            0,
            Locale::En,
            t0 + Duration::from_secs(20),
            Some(&hub),
            None,
        );
        assert!(
            hub.in_flight("perf").is_some(),
            "ask_question must keep turn open"
        );

        let mut h4 = human_clone_for_test();
        h4.msg_id = 6004;
        h4.chain_root = 6004;
        h4.content = "Error idle".to_owned();
        h4.prompt = "Error idle".to_owned();
        hub.enqueue_local_notify(h4).unwrap();
        let _ = hub.sidecar_poll(
            &target,
            Locale::En,
            Duration::ZERO,
            Some("0.13.1"),
            &AtomicBool::new(false),
        );
        assert_eq!(hub.sidecar_ack("perf", 6004, true, None)["ok"], true);
        assert_eq!(hub.in_flight("perf").map(|i| i.msg_id), Some(6004));
        let t1 = t0 + Duration::from_secs(30);
        append_line(
            &tp,
            r#"{"step_index":7,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nError idle\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":8,"type":"ERROR_MESSAGE","error":"upstream 503 unavailable"}"#,
        );
        mirror.tick_at_with_context(&api, &cursors, 0, Locale::En, t1, Some(&hub), None);
        assert!(
            hub.in_flight("perf").is_some(),
            "must wait 8s grace before settling"
        );
        mirror.tick_at_with_context(
            &api,
            &cursors,
            0,
            Locale::En,
            t1 + Duration::from_secs(9),
            Some(&hub),
            None,
        );
        mirror.tick_at_with_context(
            &api,
            &cursors,
            0,
            Locale::En,
            t1 + Duration::from_secs(18),
            Some(&hub),
            None,
        );
        assert!(
            hub.in_flight("perf").is_none(),
            "error + 8s IDLE must settle in_flight"
        );
        assert!(
            calls.lock().unwrap().last().unwrap().2["content"]
                .as_str()
                .unwrap()
                .contains("upstream 503 unavailable")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn truncated_user_input_falls_back_to_prefix_fingerprint_without_echo() {
        let dir = temp_dir("trunc-prefix-fp");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q")).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("perf", true);

        let long_body = "x".repeat(400);
        let mut item = human_clone_for_test();
        item.msg_id = 7001;
        item.chain_root = 7001;
        item.content = long_body.clone();
        item.prompt = long_body.clone();
        hub.enqueue_local_notify(item).unwrap();
        let _ = hub.sidecar_poll(
            &[SidecarWatchTarget {
                actor: "perf".to_owned(),
                conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
                delivery: "push".to_owned(),
                as_user_human: true,
                as_user_model: Some("gemini-4-neon-high".to_owned()),
                as_user_model_source: Some("config".to_owned()),
            }],
            Locale::En,
            Duration::ZERO,
            Some("0.13.1"),
            &AtomicBool::new(false),
        );

        let mut mirror = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_mirror_enabled(true)
        .with_auto_reply_enabled(true);

        // Compact transcript has truncated_fields=["content"] and no sibling transcript_full.jsonl yet.
        let truncated_line = json!({
            "step_index": 1,
            "type": "USER_INPUT",
            "source": "USER_EXPLICIT",
            "status": "DONE",
            "truncated_fields": ["content"],
            "content": format!("<USER_REQUEST>\n📱 Discord\n{}\n</USER_REQUEST>", "x".repeat(280)),
        })
        .to_string();
        append_line(&tp, &truncated_line);
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"Matched via prefix."}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);

        assert!(hub.in_flight("perf").is_none());
        let sent = calls.lock().unwrap();
        assert_eq!(
            sent.len(),
            1,
            "must NOT echo truncated USER_INPUT back to Discord"
        );
        assert!(
            sent[0].2["content"]
                .as_str()
                .unwrap()
                .contains("Matched via prefix.")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    fn push_human_in_flight(
        hub: &crate::desktop_pull::DesktopHub,
        actor: &str,
        msg_id: u64,
        text: &str,
        received_epoch: i64,
    ) -> crate::desktop_pull::DesktopQueueItem {
        let mut item = human_clone_for_test();
        item.bot = actor.to_owned();
        item.msg_id = msg_id;
        item.chain_root = msg_id;
        item.content = text.to_owned();
        item.prompt = text.to_owned();
        item.received_epoch = received_epoch;
        hub.enqueue_local_notify(item.clone()).unwrap();
        let _ = hub.sidecar_poll(
            &[SidecarWatchTarget {
                actor: actor.to_owned(),
                conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
                delivery: "push".to_owned(),
                as_user_human: true,
                as_user_model: Some("gemini-4-neon-high".to_owned()),
                as_user_model_source: Some("config".to_owned()),
            }],
            Locale::En,
            Duration::ZERO,
            Some("0.15.2"),
            &AtomicBool::new(false),
        );
        item
    }

    #[test]
    fn startup_recovery_resumes_mid_turn_auto_reply_and_delivers_later_response() {
        // Sub-case A: matched_user_step recorded in WAL before restart.
        let dir = temp_dir("recover-mid-turn-wal");
        let q_dir = dir.join("q");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let now_epoch = crate::live_trace::now_epoch_secs();

        {
            let mut queues = BTreeMap::new();
            queues.insert(
                "perf".to_owned(),
                crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap(),
            );
            let hub = crate::desktop_pull::DesktopHub::new(queues);
            hub.set_push_actor("perf", true);
            let _item = push_human_in_flight(&hub, "perf", 8101, "run full audit", now_epoch - 40);
            let mut mirror = DesktopMirrorState::new(
                "route:perf".to_owned(),
                Id::new(222).unwrap(),
                tp.clone(),
                None,
                &cursors,
                0,
            )
            .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
            .with_auto_reply_enabled(true);
            append_line(
                &tp,
                r#"{"step_index":10,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nrun full audit\n</USER_REQUEST>"}"#,
            );
            append_line(
                &tp,
                r#"{"step_index":11,"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"a.rs\""}}]}"#,
            );
            mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);
            assert_eq!(
                hub.in_flight_auto_reply("perf")
                    .and_then(|m| m.matched_user_step),
                Some(10)
            );
        }

        // Simulate daemon restart: reopen queue + fresh hub + fresh mirror.
        {
            let mut queues = BTreeMap::new();
            queues.insert(
                "perf".to_owned(),
                crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap(),
            );
            let hub = crate::desktop_pull::DesktopHub::new(queues);
            let mut mirror = DesktopMirrorState::new(
                "route:perf".to_owned(),
                Id::new(222).unwrap(),
                tp.clone(),
                None,
                &cursors,
                0,
            )
            .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
            .with_auto_reply_enabled(true);
            match mirror.recover_in_flight_auto_reply_on_startup(
                &api,
                &cursors,
                0,
                Locale::En,
                Instant::now(),
                &hub,
                None,
            ) {
                StartupAutoReplyRecovery::ResumedActive { item, seed, .. } => {
                    assert_eq!(item.msg_id, 8101);
                    assert_eq!(seed.current_turn_step_count, 1);
                    assert_eq!(seed.model.as_deref(), Some("gemini-4-neon-high"));
                }
                _ => panic!("expected ResumedActive for WAL-matched mid-turn"),
            }
            assert!(calls.lock().unwrap().is_empty());

            append_line(
                &tp,
                r#"{"step_index":12,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"Audit complete."}"#,
            );
            mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);
            assert!(hub.in_flight("perf").is_none());
            let sent = calls.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert!(
                sent[0].2["content"]
                    .as_str()
                    .unwrap()
                    .contains("Audit complete.")
            );
            assert_eq!(
                sent[0].2["message_reference"]["message_id"].as_str(),
                Some("8101")
            );
        }

        // Sub-case B: pre-v0.15.2 fallback (no WAL meta, last_mirrored_step == user_step).
        let dir2 = temp_dir("recover-mid-turn-legacy");
        let q_dir2 = dir2.join("q");
        let tp2 = dir2.join("transcript.jsonl");
        fs::write(&tp2, "").unwrap();
        let cursors2 = MirrorCursorStore::open(&dir2).unwrap();
        cursors2.advance("route:perf", 20);
        let calls2 = Arc::new(Mutex::new(Vec::new()));
        let api2 = mock_api(Arc::clone(&calls2));
        let mut q2 = crate::desktop_pull::DesktopQueue::open(&q_dir2).unwrap();
        let mut legacy_item = human_clone_for_test();
        legacy_item.bot = "perf".to_owned();
        legacy_item.msg_id = 8102;
        legacy_item.chain_root = 8102;
        legacy_item.received_epoch = now_epoch - 30;
        q2.enqueue(legacy_item).unwrap();
        let _ = q2.claim_next_push_with_policy("perf", true).unwrap();
        assert!(q2.in_flight_auto_reply("perf").is_none());
        let mut queues2 = BTreeMap::new();
        queues2.insert("perf".to_owned(), q2);
        let hub2 = crate::desktop_pull::DesktopHub::new(queues2);
        append_line(
            &tp2,
            r#"{"step_index":20,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\nlegacy prompt\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp2,
            r#"{"step_index":21,"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"\"echo hi\""}}]}"#,
        );
        let mut mirror2 = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp2.clone(),
            None,
            &cursors2,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_auto_reply_enabled(true);
        assert!(matches!(
            mirror2.recover_in_flight_auto_reply_on_startup(
                &api2,
                &cursors2,
                0,
                Locale::En,
                Instant::now(),
                &hub2,
                None,
            ),
            StartupAutoReplyRecovery::ResumedActive { .. }
        ));
        append_line(
            &tp2,
            r#"{"step_index":22,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"Legacy resumed reply."}"#,
        );
        mirror2.tick_with_context(&api2, &cursors2, 0, Locale::En, Some(&hub2), None);
        assert!(hub2.in_flight("perf").is_none());
        assert_eq!(calls2.lock().unwrap().len(), 1);
        assert!(
            calls2.lock().unwrap()[0].2["content"]
                .as_str()
                .unwrap()
                .contains("Legacy resumed reply.")
        );
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn startup_recovery_delivers_missed_reply_finished_during_downtime_idempotently() {
        let dir = temp_dir("recover-missed-reply");
        let q_dir = dir.join("q");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let now_epoch = crate::live_trace::now_epoch_secs();

        {
            let mut queues = BTreeMap::new();
            queues.insert(
                "perf".to_owned(),
                crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap(),
            );
            let hub = crate::desktop_pull::DesktopHub::new(queues);
            hub.set_push_actor("perf", true);
            let _ = push_human_in_flight(&hub, "perf", 8201, "status please", now_epoch - 50);
            let mut mirror = DesktopMirrorState::new(
                "route:perf".to_owned(),
                Id::new(222).unwrap(),
                tp.clone(),
                None,
                &cursors,
                0,
            )
            .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
            .with_auto_reply_enabled(true);
            append_line(
                &tp,
                r#"{"step_index":30,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nstatus please\n</USER_REQUEST>"}"#,
            );
            mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);
        }

        // Final reply lands while daemon is down.
        append_line(
            &tp,
            r#"{"step_index":31,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"All green after downtime."}"#,
        );

        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        let mut mirror = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_auto_reply_enabled(true);
        assert!(matches!(
            mirror.recover_in_flight_auto_reply_on_startup(
                &api,
                &cursors,
                0,
                Locale::En,
                Instant::now(),
                &hub,
                None,
            ),
            StartupAutoReplyRecovery::DeliveredMissed {
                msg_id: 8201,
                step: 31,
                ..
            }
        ));
        assert!(hub.in_flight("perf").is_none());
        assert_eq!(cursors.get("route:perf"), 31);
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert!(
            calls.lock().unwrap()[0].2["content"]
                .as_str()
                .unwrap()
                .contains("All green after downtime.")
        );

        // Second startup recovery is strictly idempotent (no duplicate send).
        assert!(matches!(
            mirror.recover_in_flight_auto_reply_on_startup(
                &api,
                &cursors,
                0,
                Locale::En,
                Instant::now(),
                &hub,
                None,
            ),
            StartupAutoReplyRecovery::None
        ));
        assert_eq!(calls.lock().unwrap().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_recovery_matches_downtime_user_input_by_fingerprint() {
        let dir = temp_dir("recover-timing1-fp");
        let q_dir = dir.join("q");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let now_epoch = crate::live_trace::now_epoch_secs();

        {
            let mut queues = BTreeMap::new();
            queues.insert(
                "perf".to_owned(),
                crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap(),
            );
            let hub = crate::desktop_pull::DesktopHub::new(queues);
            hub.set_push_actor("perf", true);
            // Push occurs right before restart, BEFORE transcript USER_INPUT is written.
            let _ = push_human_in_flight(&hub, "perf", 8301, "timing one check", now_epoch - 15);
            assert!(
                hub.in_flight_auto_reply("perf")
                    .and_then(|m| m.matched_user_step)
                    .is_none()
            );
        }

        // During downtime, Sidecar's send-message lands in transcript.jsonl + final reply.
        append_line(
            &tp,
            r#"{"step_index":40,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\ntiming one check\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":41,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"Timing one recovered."}"#,
        );

        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        let mut mirror = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_auto_reply_enabled(true);
        assert!(matches!(
            mirror.recover_in_flight_auto_reply_on_startup(
                &api,
                &cursors,
                0,
                Locale::En,
                Instant::now(),
                &hub,
                None,
            ),
            StartupAutoReplyRecovery::DeliveredMissed {
                msg_id: 8301,
                step: 41,
                ..
            }
        ));
        assert!(hub.in_flight("perf").is_none());
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert!(
            calls.lock().unwrap()[0].2["content"]
                .as_str()
                .unwrap()
                .contains("Timing one recovered.")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_recovery_refuses_newer_local_desktop_prompt_and_stale_orphan() {
        let dir = temp_dir("recover-negative-safety");
        let q_dir = dir.join("q");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let now_epoch = crate::live_trace::now_epoch_secs();

        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("perf", true);
        let _ = push_human_in_flight(&hub, "perf", 8401, "discord task", now_epoch - 30);

        // User wrote a brand-new private local desktop prompt (step 51 != discord task).
        append_line(
            &tp,
            r#"{"step_index":51,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\nprivate local note\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":52,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"Private answer."}"#,
        );
        let mut mirror = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_auto_reply_enabled(true);
        assert!(matches!(
            mirror.recover_in_flight_auto_reply_on_startup(
                &api,
                &cursors,
                0,
                Locale::En,
                Instant::now(),
                &hub,
                None,
            ),
            StartupAutoReplyRecovery::None
        ));
        assert!(
            calls.lock().unwrap().is_empty(),
            "must never leak private local desktop reply to Discord"
        );
        assert_eq!(hub.in_flight("perf").map(|i| i.msg_id), Some(8401));

        // Stale orphan older than 2h must also be refused.
        let dir2 = temp_dir("recover-stale-orphan");
        let q_dir2 = dir2.join("q");
        let tp2 = dir2.join("transcript.jsonl");
        fs::write(&tp2, "").unwrap();
        let cursors2 = MirrorCursorStore::open(&dir2).unwrap();
        let mut queues2 = BTreeMap::new();
        queues2.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&q_dir2).unwrap(),
        );
        let hub2 = crate::desktop_pull::DesktopHub::new(queues2);
        hub2.set_push_actor("perf", true);
        let _ = push_human_in_flight(&hub2, "perf", 8402, "very old task", now_epoch - 3 * 3600);
        append_line(
            &tp2,
            r#"{"step_index":60,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nvery old task\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp2,
            r#"{"step_index":61,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"Old answer."}"#,
        );
        let mut mirror2 = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp2.clone(),
            None,
            &cursors2,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_auto_reply_enabled(true);
        assert!(matches!(
            mirror2.recover_in_flight_auto_reply_on_startup(
                &api,
                &cursors2,
                0,
                Locale::En,
                Instant::now(),
                &hub2,
                None,
            ),
            StartupAutoReplyRecovery::None
        ));
        assert!(calls.lock().unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn auto_reply_ignores_tool_summary_and_non_head_grep_mentions() {
        use crate::desktop_pull::{DesktopQueue, DesktopQueueItem, SidecarWatchTarget};
        use std::sync::atomic::AtomicBool;
        let dir = temp_dir("mirror-auto-reply-summary");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir.join("state")).unwrap();

        let mut queues = BTreeMap::new();
        queues.insert(
            "worker".to_owned(),
            DesktopQueue::open(&dir.join("q")).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("worker", true);

        let human = DesktopQueueItem {
            seq: 1,
            bot: "worker".to_owned(),
            lane_key: "worker-lane".to_owned(),
            guild: 1,
            channel: 333,
            channel_alias: None,
            msg_id: 9001,
            reference_id: None,
            sender_id: 99,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "Check status".to_owned(),
            prompt: "Check status".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 9001,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: 100,
            trace_channel: 333,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(human).unwrap();
        let _ = hub.sidecar_poll(
            &[SidecarWatchTarget {
                actor: "worker".to_owned(),
                conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
                delivery: "push".to_owned(),
                as_user_human: true,
                as_user_model: Some("gemini-4-neon-high".to_owned()),
                as_user_model_source: Some("config".to_owned()),
            }],
            Locale::ZhCn,
            Duration::from_millis(0),
            Some("0.16.1"),
            &AtomicBool::new(false),
        );

        let mut mirror = DesktopMirrorState::new(
            "route:worker".to_owned(),
            Id::new(333).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("worker".to_owned()), None, Some(99))
        .with_mirror_enabled(false)
        .with_auto_reply_enabled(true);

        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));

        append_line(
            &tp,
            r#"{"step_index":10,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nCheck status\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnow\n</ADDITIONAL_METADATA>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":11,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird clone show worker-a","toolSummary":"Inspect batonbird reply mode and state"}}]}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":12,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"grep \"batonbird reply\" src/","toolSummary":"Search references"}}]}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":13,"type":"PLANNER_RESPONSE","status":"DONE","content":"All healthy."}"#,
        );

        mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);
        assert!(!mirror.self_sent_in_turn);
        let recorded = calls.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1, "reply must not be swallowed");
        assert_eq!(recorded[0].2["content"], "All healthy.");
        assert_eq!(recorded[0].2["message_reference"]["message_id"], "9001");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn strip_accidental_silent_directives_cleans_human_replies_without_weakening_wakeup() {
        assert_eq!(
            strip_accidental_silent_directives("[SILENT] Final answer for owner."),
            "Final answer for owner."
        );
        assert_eq!(
            strip_accidental_silent_directives("[NO_MIRROR]：Completed the build."),
            "Completed the build."
        );
        assert_eq!(
            strip_accidental_silent_directives("[silent]\nLine 1\nLine 2\n[no_mirror]"),
            "Line 1\nLine 2"
        );
        assert_eq!(
            strip_accidental_silent_directives("Done.\n[SILENT]"),
            "Done."
        );
        // Never produce empty text if the raw message is solely a tag.
        assert_eq!(strip_accidental_silent_directives("[SILENT]"), "[SILENT]");
        // Mid-sentence mentions and prose discussing the token remain untouched.
        assert_eq!(
            strip_accidental_silent_directives("[SILENT] suppresses wakeup mirrors only."),
            "[SILENT] suppresses wakeup mirrors only."
        );
        assert_eq!(
            strip_accidental_silent_directives("Explained the [SILENT] flag behavior."),
            "Explained the [SILENT] flag behavior."
        );
        assert_eq!(
            strip_accidental_silent_directives("**[NO_MIRROR]** Completed."),
            "Completed."
        );
        assert_eq!(
            strip_accidental_silent_directives("Done.\n**[SILENT]**"),
            "Done."
        );
        assert_eq!(
            strip_accidental_silent_directives("• [NO_MIRROR] 内部协同回合未及时收口进度卡"),
            "• [NO_MIRROR] 内部协同回合未及时收口进度卡"
        );
        assert_eq!(
            strip_accidental_silent_directives("`[NO_MIRROR]` keeps desktop history."),
            "`[NO_MIRROR]` keeps desktop history."
        );
        // End-to-end redact -> Discord render preserves file://~/ and conversation:// cleanly.
        let red = redact_mirror_text(
            "See [trace_observer.rs](file:///Users/alice/work/src/trace_observer.rs#L10-L20) and [Team Ops](conversation://1af51022-24ec-4f4a-9c0a-a7563edd6edf)",
            None,
            Some(Path::new("/Users/alice")),
        );
        let plan = render_for_discord_delivery_with_options(
            &red,
            &RenderContext {
                engine: RenderEngine::Agy,
                workspace_root: None,
                home_dir: Some(Path::new("/Users/alice")),
            },
            Locale::ZhCn,
            crate::presentation::OVERFLOW_TOTAL_CHARS,
            false,
        );
        assert_eq!(
            plan.inline.text,
            "See `~/work/src/trace_observer.rs:10-20` and Team Ops"
        );
        // SystemWakeup explicit silent detection stays intact.
        assert!(is_explicit_silent_directive("[SILENT] Deferral memo"));
        assert!(is_explicit_silent_directive("Wait note\n[NO_MIRROR]"));
        assert!(!is_explicit_silent_directive("Normal report"));

        let mirrored =
            format_mirrored_assistant_reply("[SILENT]: Human reply text", None, None, Locale::En);
        assert!(mirrored.contains("Human reply text"));
        assert!(!mirrored.contains("[SILENT]"));
    }

    #[allow(clippy::type_complexity)]
    fn setup_auto_reply_test_harness(
        tag: &str,
        msg_id: u64,
        channel: u64,
        mirror_enabled: bool,
    ) -> (
        PathBuf,
        PathBuf,
        MirrorCursorStore,
        crate::desktop_pull::DesktopHub,
        DesktopMirrorState,
        Arc<Mutex<Vec<(String, String, serde_json::Value)>>>,
        Arc<DiscordPreview>,
    ) {
        use crate::desktop_pull::{DesktopQueue, DesktopQueueItem};
        let dir = temp_dir(tag);
        let q_dir = dir.join("q");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let mut queues = BTreeMap::new();
        queues.insert("worker".to_owned(), DesktopQueue::open(&q_dir).unwrap());
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("worker", true);

        let human = DesktopQueueItem {
            seq: 1,
            bot: "worker".to_owned(),
            lane_key: "worker-lane".to_owned(),
            guild: 1,
            channel,
            channel_alias: None,
            msg_id,
            reference_id: None,
            sender_id: 99,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "Check task".to_owned(),
            prompt: "Check task".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: msg_id,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: 100,
            trace_channel: channel,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(human).unwrap();
        let _ = hub.sidecar_poll(
            &[SidecarWatchTarget {
                actor: "worker".to_owned(),
                conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
                delivery: "push".to_owned(),
                as_user_human: true,
                as_user_model: Some("gemini-4-neon-high".to_owned()),
                as_user_model_source: Some("config".to_owned()),
            }],
            Locale::ZhCn,
            Duration::from_millis(0),
            Some("0.18.0"),
            &AtomicBool::new(false),
        );
        let mirror = DesktopMirrorState::new(
            "route:worker".to_owned(),
            Id::new(channel).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("worker".to_owned()), None, Some(99))
        .with_mirror_enabled(mirror_enabled)
        .with_auto_reply_enabled(true);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        (dir, tp, cursors, hub, mirror, calls, api)
    }

    #[test]
    fn self_sent_auto_reply_clears_async_anchor_so_bg_task_memo_never_posts() {
        let (dir, tp, cursors, hub, mut mirror, calls, api) =
            setup_auto_reply_test_harness("self-sent-anchor", 9101, 444, false);
        append_line(
            &tp,
            r#"{"step_index":10,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nCheck task\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnow\n</ADDITIONAL_METADATA>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":11,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird reply worker --stdin <<'EOF'\nDone\nEOF","toolSummary":"Send manual reply"}}]}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":12,"type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-1/task-6401"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":13,"type":"PLANNER_RESPONSE","status":"DONE","content":"[NO_MIRROR] Waiting for task-6401 receipt."}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);
        assert!(mirror.async_auto_reply_anchor.is_none());
        assert!(!mirror.awaiting_async_finish);

        append_line(
            &tp,
            r#"{"step_index":14,"type":"SYSTEM_MESSAGE","source":"SYSTEM","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] sender=conv-1/task-6401\nTask id \"conv-1/task-6401\" finished with result: ok\n</SYSTEM_MESSAGE>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":15,"type":"PLANNER_RESPONSE","status":"DONE","content":"[NO_MIRROR] task-6401 completed and verified."}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);
        assert!(calls.lock().unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn async_wakeup_auto_reply_suppresses_no_mirror_but_delivers_substantive_text() {
        let (dir_a, tp_a, cursors_a, hub_a, mut mirror_a, calls_a, api_a) =
            setup_auto_reply_test_harness("async-silent", 9201, 445, false);
        append_line(
            &tp_a,
            r#"{"step_index":10,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nCheck task\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnow\n</ADDITIONAL_METADATA>"}"#,
        );
        append_line(
            &tp_a,
            r#"{"step_index":11,"type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-2/task-7001"}"#,
        );
        append_line(
            &tp_a,
            r#"{"step_index":12,"type":"PLANNER_RESPONSE","status":"DONE","content":"Working on it."}"#,
        );
        mirror_a.tick_with_context(&api_a, &cursors_a, 0, Locale::En, Some(&hub_a), None);
        assert_eq!(calls_a.lock().unwrap().len(), 1);
        assert!(mirror_a.awaiting_async_finish);

        append_line(
            &tp_a,
            r#"{"step_index":13,"type":"SYSTEM_MESSAGE","source":"SYSTEM","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] sender=conv-2/task-7001\nTask id \"conv-2/task-7001\" finished with result: ok\n</SYSTEM_MESSAGE>"}"#,
        );
        append_line(
            &tp_a,
            r#"{"step_index":14,"type":"PLANNER_RESPONSE","status":"DONE","content":"[NO_MIRROR] internal check ok"}"#,
        );
        mirror_a.tick_with_context(&api_a, &cursors_a, 0, Locale::En, Some(&hub_a), None);
        assert_eq!(
            calls_a.lock().unwrap().len(),
            1,
            "expected [NO_MIRROR] wakeup to be suppressed"
        );
        let _ = fs::remove_dir_all(&dir_a);

        let (dir_b, tp_b, cursors_b, hub_b, mut mirror_b, calls_b, api_b) =
            setup_auto_reply_test_harness("async-substantive", 9202, 446, false);
        append_line(
            &tp_b,
            r#"{"step_index":10,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nCheck task\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnow\n</ADDITIONAL_METADATA>"}"#,
        );
        append_line(
            &tp_b,
            r#"{"step_index":11,"type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-3/task-7002"}"#,
        );
        append_line(
            &tp_b,
            r#"{"step_index":12,"type":"PLANNER_RESPONSE","status":"DONE","content":"Started background job."}"#,
        );
        mirror_b.tick_with_context(&api_b, &cursors_b, 0, Locale::En, Some(&hub_b), None);
        assert_eq!(calls_b.lock().unwrap().len(), 1);

        append_line(
            &tp_b,
            r#"{"step_index":13,"type":"SYSTEM_MESSAGE","source":"SYSTEM","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] sender=conv-3/task-7002\nTask id \"conv-3/task-7002\" finished with result: ok\n</SYSTEM_MESSAGE>"}"#,
        );
        append_line(
            &tp_b,
            r#"{"step_index":14,"type":"PLANNER_RESPONSE","status":"DONE","content":"Background report ready."}"#,
        );
        mirror_b.tick_with_context(&api_b, &cursors_b, 0, Locale::En, Some(&hub_b), None);
        let sent = calls_b.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[1].2["content"], "Background report ready.");
        assert_eq!(sent[1].2["message_reference"]["message_id"], "9202");
        let _ = fs::remove_dir_all(&dir_b);
    }

    #[test]
    fn async_continuation_suppresses_explicit_no_mirror_memo() {
        let dir = temp_dir("async-cont-silent");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let mut mirror = DesktopMirrorState::new(
            "route:local".to_owned(),
            Id::new(447).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_scope(MirrorScope::All)
        .with_mirror_enabled(true)
        .with_auto_reply_enabled(false);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));

        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\nRun task\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnow\n</ADDITIONAL_METADATA>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-4/task-8001"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":3,"type":"PLANNER_RESPONSE","status":"DONE","content":"Started."}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, None, None);
        let before = calls.lock().unwrap().len();
        assert!(before >= 1);

        append_line(
            &tp,
            r#"{"step_index":4,"type":"SYSTEM_MESSAGE","source":"SYSTEM","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] sender=conv-4/task-8001\nTask id \"conv-4/task-8001\" finished with result: ok\n</SYSTEM_MESSAGE>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":5,"type":"PLANNER_RESPONSE","status":"DONE","content":"[NO_MIRROR] internal note"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, None, None);
        assert_eq!(calls.lock().unwrap().len(), before);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn delegate_auto_reply_mentions_delegate_and_skips_owner_cockpit_unread() {
        let dir = temp_dir("delegate-auto-reply");
        let tp = dir.join("transcript.jsonl");
        let q_dir = dir.join("q");
        fs::write(&tp, "").unwrap();
        let mut q = crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap();
        let mut item = crate::desktop_pull::DesktopQueueItem {
            seq: 0,
            bot: "desk-del".to_owned(),
            lane_key: "desk-del-solo".to_owned(),
            guild: 3,
            channel: 777001,
            channel_alias: Some("solo".to_owned()),
            msg_id: 9501,
            reference_id: None,
            sender_id: 77,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Helper".to_owned(),
            content: "check status".to_owned(),
            prompt: "[TRUSTED_DELEGATE]\ncheck status".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 9501,
            hop: 0,
            effective_max_hops: 0,
            one_way_wakeup: false,
            received_epoch: crate::live_trace::now_epoch_secs(),
            trace_channel: 777001,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        item.prompt = "delegate prompt body".to_owned();
        q.enqueue(item).unwrap();
        let mut queues = BTreeMap::new();
        queues.insert("desk-del".to_owned(), q);
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        let stopping = std::sync::atomic::AtomicBool::new(false);
        let delivered = hub.sidecar_poll(
            &[crate::desktop_pull::SidecarWatchTarget {
                actor: "desk-del".to_owned(),
                conversation_id: "11111111-1111-1111-1111-111111111111".to_owned(),
                delivery: "push".to_owned(),
                as_user_human: true,
                as_user_model: Some("gemini-4-neon-high".to_owned()),
                as_user_model_source: Some("config".to_owned()),
            }],
            Locale::En,
            Duration::ZERO,
            Some("0.19.0"),
            &stopping,
        );
        let items = delivered["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["as_user"], true);
        assert_eq!(
            hub.in_flight_auto_reply("desk-del")
                .and_then(|m| m.reply_user_id),
            Some(77)
        );

        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(777001);
        let cursors = MirrorCursorStore::open(&dir.join("state")).unwrap();
        let mut mirror = DesktopMirrorState::new(
            "route:desk-del".to_owned(),
            Id::new(777001).unwrap(),
            tp.clone(),
            Some(dir.clone()),
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("desk-del".to_owned()), None, Some(1))
        .with_mirror_enabled(false)
        .with_auto_reply_enabled(true);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));

        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"📱 Discord\ndelegate prompt body"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","content":"All clear."}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::En, Some(&hub), None);

        let reqs = calls.lock().unwrap();
        let posts: Vec<_> = reqs
            .iter()
            .filter(|(m, p, _)| m == "POST" && p.ends_with("/messages"))
            .collect();
        assert_eq!(posts.len(), 1, "expected 1 POST in {reqs:?}");
        assert_eq!(posts[0].2["message_reference"]["message_id"], "9501");
        assert_eq!(posts[0].2["allowed_mentions"]["replied_user"], true);
        let body_str = posts[0].2.to_string();
        assert!(
            !body_str.contains("<@1>") && !body_str.contains("\"1\""),
            "delegate auto-reply must not mention owner id 1: {body_str}"
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(777001),
            0,
            "delegate reply must not populate Owner unread inbox"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn planner_error_waits_for_auto_retry_and_idle_backstop_and_recovers_after_restart() {
        let dir = temp_dir("planner-error-retry");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));

        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q")).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("perf", true);
        let target = [SidecarWatchTarget {
            actor: "perf".to_owned(),
            conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
            delivery: "push".to_owned(),
            as_user_human: true,
            as_user_model: Some("gemini-pro-orchestrator-neon".to_owned()),
            as_user_model_source: Some("config".to_owned()),
        }];
        let mut mirror = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_mirror_enabled(false)
        .with_auto_reply_enabled(true);

        // 1. Live PLANNER_RESPONSE ERROR -> ERROR_MESSAGE -> retried DONE delivers answer cleanly.
        let mut h1 = human_clone_for_test();
        h1.msg_id = 7001;
        h1.chain_root = 7001;
        h1.content = "Skip item 7".to_owned();
        h1.prompt = "Skip item 7".to_owned();
        hub.enqueue_local_notify(h1).unwrap();
        let _ = hub.sidecar_poll(
            &target,
            Locale::En,
            Duration::ZERO,
            Some("0.20.4"),
            &AtomicBool::new(false),
        );
        assert_eq!(hub.sidecar_ack("perf", 7001, true, None)["ok"], true);
        let t0 = Instant::now();
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nSkip item 7\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"ERROR","error":"response exceeded the output token limit","content":"partial"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":3,"type":"ERROR_MESSAGE","error":"Retries remaining: 3"}"#,
        );
        mirror.tick_at_with_context(&api, &cursors, 0, Locale::En, t0, Some(&hub), None);
        assert_eq!(
            hub.in_flight("perf").map(|i| i.msg_id),
            Some(7001),
            "PLANNER_RESPONSE ERROR must wait for potential auto-retry"
        );
        assert!(calls.lock().unwrap().is_empty());

        append_line(
            &tp,
            r#"{"step_index":4,"type":"PLANNER_RESPONSE","status":"DONE","content":"Item 8 final answer"}"#,
        );
        mirror.tick_at_with_context(
            &api,
            &cursors,
            0,
            Locale::En,
            t0 + Duration::from_secs(1),
            Some(&hub),
            None,
        );
        assert!(hub.in_flight("perf").is_none());
        let delivered = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p.ends_with("/messages"))
            .map(|(_, _, b)| b["content"].as_str().unwrap_or_default().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(delivered.len(), 1);
        assert!(
            delivered[0].contains("Item 8 final answer"),
            "{delivered:?}"
        );
        assert!(
            !delivered[0].contains("exceeded the output token limit"),
            "{delivered:?}"
        );

        // 2. Live PLANNER_RESPONSE ERROR with NO retry + continuous 8s IDLE reports redacted error.
        calls.lock().unwrap().clear();
        let mut h2 = human_clone_for_test();
        h2.msg_id = 7002;
        h2.chain_root = 7002;
        h2.content = "Fail permanently".to_owned();
        h2.prompt = "Fail permanently".to_owned();
        hub.enqueue_local_notify(h2).unwrap();
        let _ = hub.sidecar_poll(
            &target,
            Locale::En,
            Duration::ZERO,
            Some("0.20.4"),
            &AtomicBool::new(false),
        );
        assert_eq!(hub.sidecar_ack("perf", 7002, true, None)["ok"], true);
        hub.sidecar_report_states(vec![SidecarConvState {
            actor: "perf".to_owned(),
            conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
            run_state: "RUN_STATE_IDLE".to_owned(),
            reachable: true,
            update_time: None,
        }]);
        let t1 = t0 + Duration::from_secs(10);
        append_line(
            &tp,
            r#"{"step_index":5,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nFail permanently\n</USER_REQUEST>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":6,"type":"PLANNER_RESPONSE","status":"ERROR","error":"upstream quota exhausted"}"#,
        );
        mirror.tick_at_with_context(&api, &cursors, 0, Locale::En, t1, Some(&hub), None);
        assert!(hub.in_flight("perf").is_some());
        mirror.tick_at_with_context(
            &api,
            &cursors,
            0,
            Locale::En,
            t1 + Duration::from_secs(9),
            Some(&hub),
            None,
        );
        mirror.tick_at_with_context(
            &api,
            &cursors,
            0,
            Locale::En,
            t1 + Duration::from_secs(18),
            Some(&hub),
            None,
        );
        assert!(hub.in_flight("perf").is_none());
        let err_msg = calls.lock().unwrap().last().unwrap().2["content"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        assert!(
            err_msg.contains("upstream quota exhausted"),
            "expected planner error summary in {err_msg}"
        );

        // 3. Startup recovery with PLANNER_RESPONSE ERROR followed by retried DONE delivers answer.
        let dir_rec = temp_dir("planner-error-recover");
        let tp_rec = dir_rec.join("transcript.jsonl");
        fs::write(
            &tp_rec,
            concat!(
                "{\"step_index\":1,\"type\":\"USER_INPUT\",\"source\":\"USER_EXPLICIT\",\"status\":\"DONE\",\"content\":\"<USER_REQUEST>\\n📱 Discord\\nRetry after restart\\n</USER_REQUEST>\"}\n",
                "{\"step_index\":2,\"type\":\"PLANNER_RESPONSE\",\"status\":\"ERROR\",\"error\":\"response exceeded the output token limit\"}\n",
                "{\"step_index\":3,\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"content\":\"Recovered answer\"}\n"
            ),
        )
        .unwrap();
        let cursors_rec = MirrorCursorStore::open(&dir_rec).unwrap();
        let calls_rec = Arc::new(Mutex::new(Vec::new()));
        let api_rec = mock_api(Arc::clone(&calls_rec));
        let mut q_rec = BTreeMap::new();
        q_rec.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir_rec.join("q")).unwrap(),
        );
        let hub_rec = crate::desktop_pull::DesktopHub::new(q_rec);
        hub_rec.set_push_actor("perf", true);
        let mut h3 = human_clone_for_test();
        h3.msg_id = 7003;
        h3.chain_root = 7003;
        h3.received_epoch = crate::live_trace::now_epoch_secs();
        h3.content = "Retry after restart".to_owned();
        h3.prompt = "Retry after restart".to_owned();
        hub_rec.enqueue_local_notify(h3).unwrap();
        let _ = hub_rec.sidecar_poll(
            &target,
            Locale::En,
            Duration::ZERO,
            Some("0.20.4"),
            &AtomicBool::new(false),
        );
        assert_eq!(hub_rec.sidecar_ack("perf", 7003, true, None)["ok"], true);
        let fp_rec = crate::desktop_pull::normalize_inbound_fingerprint("Retry after restart");
        hub_rec.mark_in_flight_matched_user_step("perf", 7003, 222, fp_rec, None, 1);
        let mut mirror_rec = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp_rec.clone(),
            None,
            &cursors_rec,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_mirror_enabled(false)
        .with_auto_reply_enabled(true);
        // Reset last_mirrored_step to 0 so step 3 is treated as undelivered.
        mirror_rec.last_mirrored_step = 0;
        let outcome = mirror_rec.recover_in_flight_auto_reply_on_startup(
            &api_rec,
            &cursors_rec,
            0,
            Locale::En,
            Instant::now(),
            &hub_rec,
            None,
        );
        assert!(
            matches!(
                outcome,
                StartupAutoReplyRecovery::DeliveredMissed { step: 3, .. }
            ),
            "expected DeliveredMissed(step: 3)"
        );
        assert!(calls_rec.lock().unwrap().iter().any(|(_, _, b)| {
            b["content"]
                .as_str()
                .is_some_and(|s| s.contains("Recovered answer"))
        }));
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir_rec);
    }

    #[test]
    fn consecutive_auto_reply_pushes_deliver_both_without_reply_gen_race() {
        let dir = temp_dir("auto-reply-race");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut queues = BTreeMap::new();
        queues.insert(
            "perf".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q")).unwrap(),
        );
        let hub = crate::desktop_pull::DesktopHub::new(queues);
        hub.set_push_actor("perf", true);

        let watch = [SidecarWatchTarget {
            actor: "perf".to_owned(),
            conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
            delivery: "push".to_owned(),
            as_user_human: true,
            as_user_model: Some("gemini-pro-orchestrator-neon".to_owned()),
            as_user_model_source: Some("config".to_owned()),
        }];
        let push_item = |seq: u64, msg_id: u64, text: &str| {
            let mut item = human_clone_for_test();
            item.seq = seq;
            item.msg_id = msg_id;
            item.chain_root = msg_id;
            item.content = text.to_owned();
            item.prompt = text.to_owned();
            let _ = hub.enqueue_local_notify(item).unwrap();
            let polled = hub.sidecar_poll(
                &watch,
                Locale::ZhCn,
                Duration::from_millis(0),
                Some("0.22.0"),
                &AtomicBool::new(false),
            );
            assert_eq!(polled["items"].as_array().map(Vec::len), Some(1));
            let ack = hub.sidecar_ack("perf", msg_id, true, None);
            assert_eq!(ack["ok"], true);
        };

        let mut mirror = DesktopMirrorState::new(
            "route:perf".to_owned(),
            Id::new(222).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_auto_reply_context(Some("perf".to_owned()), None, Some(99))
        .with_mirror_enabled(false)
        .with_auto_reply_enabled(true);

        // (a) Same-tick PLANNER_RESPONSE(DONE, A) + USER_INPUT(B) while both are pushed.
        push_item(1, 6001, "Voice A");
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice A\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);

        push_item(2, 6002, "Voice B");
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","content":"Reply A"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":3,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice B\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        assert_eq!(hub.channel_reply_gen(222), 0);
        assert_eq!(calls.lock().unwrap().len(), 1);

        append_line(
            &tp,
            r#"{"step_index":4,"type":"PLANNER_RESPONSE","status":"DONE","content":"Reply B"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        assert_eq!(hub.channel_reply_gen(222), 0);
        assert_eq!(calls.lock().unwrap().len(), 2);

        // (b) Cross-tick overlapping C & D both deliver without bumping channel_reply_gen.
        push_item(3, 6003, "Voice C");
        append_line(
            &tp,
            r#"{"step_index":5,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice C\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        push_item(4, 6004, "Voice D");
        append_line(
            &tp,
            r#"{"step_index":6,"type":"PLANNER_RESPONSE","status":"DONE","content":"Reply C"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        append_line(
            &tp,
            r#"{"step_index":7,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice D\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        append_line(
            &tp,
            r#"{"step_index":8,"type":"PLANNER_RESPONSE","status":"DONE","content":"Reply D"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        assert_eq!(hub.channel_reply_gen(222), 0);
        assert_eq!(calls.lock().unwrap().len(), 4);

        // (c) Targeted manual reply to an older message during turn F does not suppress F.
        push_item(5, 6005, "Voice F");
        append_line(
            &tp,
            r#"{"step_index":9,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice F\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        hub.bump_channel_reply_gen_for(222, Some(6001));
        append_line(
            &tp,
            r#"{"step_index":10,"type":"PLANNER_RESPONSE","status":"DONE","content":"Reply F"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 1, Locale::ZhCn, Some(&hub), None);
        assert_eq!(calls.lock().unwrap().len(), 5);

        // (d) Targeted manual reply to current message skips G, untargeted send skips H,
        // and wrapped history fails closed for I.
        push_item(6, 6006, "Voice G");
        append_line(
            &tp,
            r#"{"step_index":11,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice G\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 1, Locale::ZhCn, Some(&hub), None);
        hub.bump_channel_reply_gen_for(222, Some(6006));
        append_line(
            &tp,
            r#"{"step_index":12,"type":"PLANNER_RESPONSE","status":"DONE","content":"Dup G"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 2, Locale::ZhCn, Some(&hub), None);
        assert_eq!(calls.lock().unwrap().len(), 5);

        push_item(7, 6007, "Voice H");
        append_line(
            &tp,
            r#"{"step_index":13,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice H\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 2, Locale::ZhCn, Some(&hub), None);
        hub.bump_channel_reply_gen_for(222, None);
        append_line(
            &tp,
            r#"{"step_index":14,"type":"PLANNER_RESPONSE","status":"DONE","content":"Dup H"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 3, Locale::ZhCn, Some(&hub), None);
        assert_eq!(calls.lock().unwrap().len(), 5);

        push_item(8, 6008, "Voice I");
        append_line(
            &tp,
            r#"{"step_index":15,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice I\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 3, Locale::ZhCn, Some(&hub), None);
        for k in 0..17 {
            hub.bump_channel_reply_gen_for(222, Some(9000 + k));
        }
        append_line(
            &tp,
            r#"{"step_index":16,"type":"PLANNER_RESPONSE","status":"DONE","content":"Wrapped I"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 20, Locale::ZhCn, Some(&hub), None);
        assert_eq!(calls.lock().unwrap().len(), 5);

        // Stale caller snapshot at turn start refreshes from live Hub gen so J still delivers.
        push_item(9, 6009, "Voice J");
        append_line(
            &tp,
            r#"{"step_index":17,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>\n📱 Discord\nVoice J\n</USER_REQUEST>"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        append_line(
            &tp,
            r#"{"step_index":18,"type":"PLANNER_RESPONSE","status":"DONE","content":"Reply J"}"#,
        );
        mirror.tick_with_context(&api, &cursors, 0, Locale::ZhCn, Some(&hub), None);
        let recorded = calls.lock().unwrap();
        let sent_contents: Vec<&str> = recorded
            .iter()
            .filter_map(|(_, _, b)| b["content"].as_str())
            .collect();
        assert_eq!(sent_contents.len(), 6);
        assert_eq!(
            recorded
                .iter()
                .map(|(_, _, b)| b["message_reference"]["message_id"].as_str().unwrap_or(""))
                .collect::<Vec<_>>(),
            vec!["6001", "6002", "6003", "6004", "6005", "6009"]
        );
        drop(recorded);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn model_badge_merges_into_mirror_header_and_adds_bottom_line_on_auto_reply() {
        let dir = temp_dir("mirror-badge-v0233");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let cursors = MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let scope = "test:mirror-badge-v0233";
        crate::daemon::model_badge::clear_scope_for_test(scope);

        let mut mirror = DesktopMirrorState::new(
            "route:demo".to_owned(),
            Id::new(200).unwrap(),
            tp.clone(),
            None,
            &cursors,
            0,
        )
        .with_badge_scope_key(scope.to_owned());
        mirror.set_model_badge_config(
            crate::daemon_config::ModelBadgeMode::Always,
            Some("Orchestrator (Neon)".to_owned()),
        );
        append_line(
            &tp,
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"hello"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","model":"gemini-pro-orchestrator-neon","content":"All clear."}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::ZhCn);
        {
            let recorded = calls.lock().unwrap();
            let reply = recorded.last().unwrap().2["content"].as_str().unwrap();
            assert_eq!(reply, "-# 💻 桌面端回复 · Orchestrator (Neon)\nAll clear.");
            assert!(!reply.contains('%'));
        }
        // Unexpected drift on mirrored reply appends one concise drift warning while merging badge on line 1.
        append_line(
            &tp,
            r#"{"step_index":3,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","content":"<USER_REQUEST>next</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from Orchestrator (Neon) to Gemini Helium (High).</USER_SETTINGS_CHANGE>"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":4,"type":"PLANNER_RESPONSE","status":"DONE","model":"gemini-helium-high","content":"Done."}"#,
        );
        mirror.tick(&api, &cursors, 0, Locale::ZhCn);
        {
            let recorded = calls.lock().unwrap();
            let reply = recorded.last().unwrap().2["content"].as_str().unwrap();
            assert!(reply.starts_with("-# 💻 桌面端回复 · Gemini Helium · High\nDone."));
            assert!(reply.contains(
                "> ⚠️ 模型已变化：Orchestrator (Neon) → Gemini Helium · High（可用 /model 切回）"
            ));
        }
        crate::daemon::model_badge::clear_scope_for_test(scope);
        let _ = fs::remove_dir_all(&dir);
    }
}
