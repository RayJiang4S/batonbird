//! Zero-token one-way mirror of native desktop turns (`USER_INPUT` with
//! `source: "USER_EXPLICIT"` + final `PLANNER_RESPONSE`) into the bound
//! private Discord channel or `desktop_actor` Clone Thread.
//!
//! Safety & anti-loop invariants:
//! - Opt-in (`mirror_desktop_turns: false` by default); permanently forbidden
//!   on `shared_locked`, `family_restricted`, and `shared_room` surfaces.
//! - Layer 1 isolation: only mirrors `USER_INPUT (USER_EXPLICIT, DONE)` turns;
//!   `SYSTEM_MESSAGE` turns (Discord/peer_bus/local_notify/schedule) stay dark.
//! - Layer 2 suppression: skips mirroring the assistant reply whenever the turn
//!   invoked `batonbird send`/`reply` or bumped `channel_reply_gen`.
//! - Layer 3 idempotency: `0600` persisted `last_mirrored_step_index`, starts
//!   at EOF (`backfill = 0`) on boot/enable, and posts strictly L3 silent
//!   (`flags: 4096`, `replied_user: false`, `allowed_mentions.parse: []`).
use crate::{
    desktop_pull::{is_self_reply_or_send_command_str, unquote_json_string},
    discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
    i18n::{Locale, mirror_desktop_prompt_header, mirror_desktop_reply_header},
    lane_runtime::{Result, ensure_private_dir},
    presentation::{RenderContext, RenderEngine, render_for_discord_delivery},
    preview::DiscordPreview,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    num::NonZeroU64 as Id,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Mutex,
    thread,
    time::Duration,
};

const MIRROR_CURSORS_FILE: &str = "mirror-cursors.json";
const FULL_TRANSCRIPT_NAME: &str = "transcript_full.jsonl";
const FULL_LOOKUP_TAIL_BYTES: u64 = 512 * 1024;
const FULL_LOOKUP_MAX_SCAN_LINES: usize = 20_000;
const SAME_TICK_PACE_MS: u64 = 150;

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
        let tmp = parent.join(format!(".mirror-cursors-{}.tmp", std::process::id()));
        let bytes = serde_json::to_vec_pretty(state).map_err(|_| "mirror_cursors_encode")?;
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|_| "mirror_cursors_write")?;
            f.write_all(&bytes).map_err(|_| "mirror_cursors_write")?;
            f.write_all(b"\n").map_err(|_| "mirror_cursors_write")?;
            f.sync_all().map_err(|_| "mirror_cursors_write")?;
        }
        fs::rename(&tmp, &self.path).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            "mirror_cursors_rename"
        })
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
    for prefix in ["/Users/", "/home/"] {
        let mut rebuilt = String::with_capacity(s.len());
        let mut rest = s.as_str();
        while let Some(pos) = rest.find(prefix) {
            rebuilt.push_str(&rest[..pos]);
            let after_prefix = &rest[pos + prefix.len()..];
            if let Some(slash) = after_prefix.find('/') {
                let user = &after_prefix[..slash];
                if !user.is_empty()
                    && user
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
                {
                    rebuilt.push_str("~/");
                    rest = &after_prefix[slash + 1..];
                    continue;
                }
            }
            rebuilt.push_str(prefix);
            rest = after_prefix;
        }
        rebuilt.push_str(rest);
        s = rebuilt;
    }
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

fn has_truncated_content(val: &Value) -> bool {
    val["truncated_fields"]
        .as_array()
        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("content")))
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

pub fn format_mirrored_user_prompt(
    raw: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    locale: Locale,
) -> String {
    let cleaned = redact_mirror_text(raw.trim(), workspace_root, home_dir);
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

pub fn format_mirrored_assistant_reply(
    raw: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    locale: Locale,
) -> String {
    let cleaned = redact_mirror_text(raw.trim(), workspace_root, home_dir);
    format!("{}\n{cleaned}", mirror_desktop_reply_header(locale))
}

fn send_l3_silent(
    api: &DiscordPreview,
    channel: Id,
    formatted: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
    locale: Locale,
) -> bool {
    let plan = render_for_discord_delivery(
        formatted,
        &RenderContext {
            engine: RenderEngine::Agy,
            workspace_root,
            home_dir,
        },
        locale,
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

/// Per-target 0-token mirror tailer. Starts strictly at EOF (`backfill = 0`).
pub struct DesktopMirrorState {
    target_key: String,
    channel: Id,
    transcript_path: PathBuf,
    workspace_root: Option<PathBuf>,
    home_dir: Option<PathBuf>,
    tail_offset: u64,
    partial: String,
    in_user_turn: bool,
    self_sent_in_turn: bool,
    turn_start_reply_gen: u64,
    last_mirrored_step: u64,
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
        let home_dir = std::env::var_os("HOME").map(PathBuf::from);
        let last_mirrored_step = cursors.get(&target_key);
        Self {
            target_key,
            channel,
            transcript_path,
            workspace_root,
            home_dir,
            tail_offset,
            partial: String::new(),
            in_user_turn: false,
            self_sent_in_turn: false,
            turn_start_reply_gen: initial_reply_gen,
            last_mirrored_step,
        }
    }

    pub fn channel(&self) -> Id {
        self.channel
    }

    pub fn transcript_path(&self) -> &Path {
        &self.transcript_path
    }

    pub fn tick(
        &mut self,
        api: &DiscordPreview,
        cursors: &MirrorCursorStore,
        current_reply_gen: u64,
        locale: Locale,
    ) {
        let Ok(meta) = fs::metadata(&self.transcript_path) else {
            return;
        };
        let len = meta.len();
        if len < self.tail_offset {
            self.tail_offset = 0;
            self.partial.clear();
        }
        if len <= self.tail_offset {
            return;
        }
        let Ok(mut file) = File::open(&self.transcript_path) else {
            return;
        };
        if file.seek(SeekFrom::Start(self.tail_offset)).is_err() {
            return;
        }
        let mut buf = Vec::new();
        let Ok(read_n) = file.read_to_end(&mut buf) else {
            return;
        };
        if read_n == 0 {
            return;
        }
        self.tail_offset = self.tail_offset.saturating_add(read_n as u64);
        self.partial.push_str(&String::from_utf8_lossy(&buf));

        let mut sent_in_tick = false;
        while let Some(nl) = self.partial.find('\n') {
            let line: String = self.partial.drain(..=nl).collect();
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
                        self.in_user_turn = false;
                        self.self_sent_in_turn = false;
                        continue;
                    }
                    let Some(step_index) = val["step_index"].as_u64() else {
                        continue;
                    };
                    let raw = if has_truncated_content(&val) {
                        lookup_full_transcript_content(
                            &self.transcript_path,
                            step_index,
                            "USER_INPUT",
                        )
                        .or_else(|| val["content"].as_str().map(str::to_owned))
                    } else {
                        val["content"].as_str().map(str::to_owned)
                    }
                    .unwrap_or_default();
                    if raw.trim().is_empty()
                        || is_slash_control_command(&raw)
                        || is_pasted_bus_envelope(&raw)
                    {
                        super::telemetry::record_mirror_skipped();
                        self.in_user_turn = false;
                        self.self_sent_in_turn = false;
                        continue;
                    }
                    self.in_user_turn = true;
                    self.self_sent_in_turn = false;
                    self.turn_start_reply_gen = current_reply_gen;
                    if step_index > self.last_mirrored_step {
                        let formatted = format_mirrored_user_prompt(
                            &raw,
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
                            let _ = super::emit(serde_json::json!({
                                "mirror_failed": self.target_key,
                                "kind": "prompt",
                                "step": step_index,
                            }));
                        }
                    }
                }
                Some("SYSTEM_MESSAGE") => {
                    self.in_user_turn = false;
                    self.self_sent_in_turn = false;
                }
                Some("PLANNER_RESPONSE") => {
                    if !self.in_user_turn {
                        continue;
                    }
                    if let Some(calls) = val["tool_calls"].as_array()
                        && !calls.is_empty()
                    {
                        for call in calls {
                            let args = &call["args"];
                            let cmdline = args["CommandLine"]
                                .as_str()
                                .map(unquote_json_string)
                                .unwrap_or_default();
                            let summary = args["toolSummary"]
                                .as_str()
                                .map(unquote_json_string)
                                .unwrap_or_default();
                            if is_self_reply_or_send_command_str(&cmdline)
                                || is_self_reply_or_send_command_str(&summary)
                            {
                                self.self_sent_in_turn = true;
                            }
                        }
                        continue;
                    }
                    if val["status"].as_str() != Some("DONE") {
                        continue;
                    }
                    if self.self_sent_in_turn || current_reply_gen > self.turn_start_reply_gen {
                        super::telemetry::record_mirror_skipped();
                        self.in_user_turn = false;
                        continue;
                    }
                    let Some(step_index) = val["step_index"].as_u64() else {
                        continue;
                    };
                    let raw = if has_truncated_content(&val) {
                        lookup_full_transcript_content(
                            &self.transcript_path,
                            step_index,
                            "PLANNER_RESPONSE",
                        )
                        .or_else(|| val["content"].as_str().map(str::to_owned))
                    } else {
                        val["content"].as_str().map(str::to_owned)
                    }
                    .unwrap_or_default();
                    self.in_user_turn = false;
                    if is_silent_reply_marker(&raw) {
                        super::telemetry::record_mirror_skipped();
                        continue;
                    }
                    if step_index > self.last_mirrored_step {
                        if sent_in_tick && !cfg!(test) {
                            thread::sleep(Duration::from_millis(SAME_TICK_PACE_MS));
                        }
                        let formatted = format_mirrored_assistant_reply(
                            &raw,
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
                        ) {
                            super::telemetry::record_mirror_sent();
                            let _ = super::emit(serde_json::json!({
                                "mirror_delivered": self.target_key,
                                "kind": "reply",
                                "step": step_index,
                            }));
                            self.last_mirrored_step = step_index;
                            cursors.advance(&self.target_key, step_index);
                            sent_in_tick = true;
                        } else {
                            super::telemetry::record_mirror_fail();
                            let _ = super::emit(serde_json::json!({
                                "mirror_failed": self.target_key,
                                "kind": "reply",
                                "step": step_index,
                            }));
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::preview::PreviewHttp;
    use serde_json::json;
    use std::sync::Arc;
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
            let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
            self.calls.lock().unwrap().push((method, path, payload));
            let mut id_g = self.next_id.lock().unwrap();
            *id_g += 1;
            let body = json!({"id": id_g.to_string(), "channel_id": "100"}).to_string();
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
        let mut f = OpenOptions::new()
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
        );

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
        );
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
        );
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
        let mode = {
            use std::os::unix::fs::PermissionsExt;
            fs::metadata(state.join(MIRROR_CURSORS_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        assert_eq!(mode, 0o600);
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
        assert!(out.contains("./src/lib.rs"));
    }
}
