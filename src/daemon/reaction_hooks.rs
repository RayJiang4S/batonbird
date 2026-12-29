//! Generic 0-token owner-only emoji reaction hooks (`reaction_hooks`).
//!
//! Strictly executes deterministic local commands on `MESSAGE_REACTION_ADD`
//! events triggered by `daemon.config.owner` — never touches AI engines and
//! never hardcodes personal tools. Message context is fed as JSON on stdin.
use crate::{
    daemon_config::ReactionHookSpec, lane_runtime::discord_jump_url, preview::DiscordPreview,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    num::NonZeroU64 as Id,
    path::Path,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

pub(crate) const HOOK_DEDUPE_WINDOW: Duration = Duration::from_secs(10);
const MAX_HOOK_STDERR_BYTES: u64 = 4096;
const MAX_HOOK_STDOUT_BYTES: u64 = 4096;
const MAX_COMPONENT_DEPTH: usize = 8;
const MAX_COMPONENT_NODES: usize = 128;
const MAX_EXTRACTED_TEXT_BYTES: usize = 8192;
const MAX_REFERENCED_TEXT_BYTES: usize = 2048;
const MAX_EXTRACTED_TITLE_CHARS: usize = 100;
const MAX_ATTACHMENT_NAMES: usize = 20;
const MAX_EMBEDS: usize = 5;

/// Match an owner-only `MESSAGE_REACTION_ADD` event against configured `reaction_hooks`.
pub fn parse_owner_reaction_hook(
    frame: &Value,
    guild: Id,
    owner: Id,
    hooks: &[ReactionHookSpec],
) -> Option<(Id, Id, ReactionHookSpec)> {
    if hooks.is_empty() || frame["t"] != "MESSAGE_REACTION_ADD" {
        return None;
    }
    let d = &frame["d"];
    if d["guild_id"] != guild.to_string() || d["user_id"] != owner.to_string() {
        return None;
    }
    let emoji = d["emoji"]["name"].as_str()?.trim();
    let hook = hooks.iter().find(|h| h.emoji == emoji)?.clone();
    let ch: Id = d["channel_id"].as_str()?.parse().ok()?;
    let msg_id: Id = d["message_id"].as_str()?.parse().ok()?;
    Some((ch, msg_id, hook))
}

fn clip_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if max_bytes == 0 {
        return String::new();
    }
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let ellipsis = '…';
    let ell_len = ellipsis.len_utf8();
    if max_bytes <= ell_len {
        let mut end = max_bytes;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        return s[..end].to_owned();
    }
    let mut end = max_bytes - ell_len;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + ell_len);
    out.push_str(&s[..end]);
    out.push(ellipsis);
    out
}

fn clip_utf8_chars(s: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    let mut out: String = s.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Returns `true` for lines containing only optional `-#` subtext prefix,
/// whitespace, and Discord user/role mentions (`<@123>`, `<@!123>`, `<@&123>`).
fn is_pure_mention_noise_line(line: &str) -> bool {
    let mut s = line.trim();
    if let Some(after_sub) = s.strip_prefix("-#") {
        s = after_sub.trim();
    }
    if s.is_empty() {
        return false;
    }
    let mut saw_mention = false;
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes[i] == b'<' && i + 2 < bytes.len() && bytes[i + 1] == b'@' {
            let mut j = i + 2;
            if j < bytes.len() && (bytes[j] == b'!' || bytes[j] == b'&') {
                j += 1;
            }
            let digits_start = j;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > digits_start && j < bytes.len() && bytes[j] == b'>' {
                saw_mention = true;
                i = j + 1;
                continue;
            }
        }
        return false;
    }
    saw_mention
}

fn is_structural_noise_line(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with("```") {
        return true;
    }
    trimmed.len() >= 3
        && (trimmed.bytes().all(|b| b == b'-')
            || trimmed.bytes().all(|b| b == b'*')
            || trimmed.bytes().all(|b| b == b'_'))
}

fn unwrap_markdown_links(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(open_bracket) = rest.find('[') {
        out.push_str(&rest[..open_bracket]);
        let after_open = &rest[open_bracket + 1..];
        let Some(close_bracket) = after_open.find("](") else {
            out.push('[');
            rest = after_open;
            continue;
        };
        let label = &after_open[..close_bracket];
        let after_paren = &after_open[close_bracket + 2..];
        let Some(close_paren) = after_paren.find(')') else {
            out.push('[');
            rest = after_open;
            continue;
        };
        let url = &after_paren[..close_paren];
        if !url.is_empty() && !url.contains(char::is_whitespace) {
            out.push_str(label);
            rest = &after_paren[close_paren + 1..];
        } else {
            out.push('[');
            rest = after_open;
        }
    }
    out.push_str(rest);
    out
}

fn strip_markdown_for_title(raw: &str) -> String {
    let mut s = raw.trim();
    if let Some(after_sub) = s.strip_prefix("-# ") {
        s = after_sub.trim();
    }
    let hash_count = s.bytes().take_while(|&b| b == b'#').count();
    if hash_count > 0
        && s.as_bytes()
            .get(hash_count)
            .is_some_and(|b| b.is_ascii_whitespace())
    {
        s = s[hash_count..].trim();
    }
    for prefix in ["> ", "- ", "* ", "• "] {
        if let Some(stripped) = s.strip_prefix(prefix) {
            s = stripped.trim();
        }
    }
    let unlinked = unwrap_markdown_links(s);
    let cleaned = unlinked
        .replace("**", "")
        .replace("__", "")
        .replace('`', "");
    let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    clip_utf8_chars(&collapsed, MAX_EXTRACTED_TITLE_CHARS)
}

fn is_markdown_heading_line(line: &str) -> bool {
    let trimmed = line.trim();
    let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
    (1..=6).contains(&hashes)
        && trimmed
            .as_bytes()
            .get(hashes)
            .is_some_and(|b| b.is_ascii_whitespace())
}

struct ComponentWalker {
    nodes: usize,
    bytes: usize,
    max_bytes: usize,
    text_chunks: Vec<String>,
    display_chunks: Vec<String>,
    collapsible_labels: Vec<String>,
}

impl ComponentWalker {
    fn push_text(&mut self, raw: &str, is_display: bool) {
        let trimmed = raw.trim();
        if trimmed.is_empty() || self.bytes >= self.max_bytes {
            return;
        }
        let remaining = self.max_bytes - self.bytes;
        let clipped = clip_utf8_bytes(trimmed, remaining);
        if clipped.is_empty() {
            return;
        }
        self.bytes = self.bytes.saturating_add(clipped.len());
        if is_display {
            self.display_chunks.push(clipped.clone());
        }
        self.text_chunks.push(clipped);
    }

    fn walk_slice(&mut self, items: &[Value], depth: usize) {
        if depth > MAX_COMPONENT_DEPTH
            || self.nodes >= MAX_COMPONENT_NODES
            || self.bytes >= self.max_bytes
        {
            return;
        }
        for comp in items {
            if self.nodes >= MAX_COMPONENT_NODES || self.bytes >= self.max_bytes {
                break;
            }
            self.walk_one(comp, depth);
        }
    }

    fn walk_one(&mut self, comp: &Value, depth: usize) {
        if depth > MAX_COMPONENT_DEPTH
            || self.nodes >= MAX_COMPONENT_NODES
            || self.bytes >= self.max_bytes
        {
            return;
        }
        self.nodes += 1;
        match comp["type"].as_u64() {
            // TextDisplay
            Some(10) => {
                if let Some(content) = comp["content"].as_str() {
                    let kept: Vec<&str> = content
                        .lines()
                        .filter(|l| !is_pure_mention_noise_line(l))
                        .collect();
                    let joined = kept.join("\n");
                    self.push_text(&joined, true);
                }
            }
            // Section (ignore right-side button/thumbnail accessory)
            Some(9) => {
                if let Some(children) = comp["components"].as_array() {
                    self.walk_slice(children, depth + 1);
                }
            }
            // Container
            Some(17) => {
                if let Some(children) = comp["components"].as_array() {
                    self.walk_slice(children, depth + 1);
                }
            }
            // Collapsible
            Some(24) => {
                if let Some(entries) = comp["items"].as_array() {
                    for entry in entries {
                        if self.nodes >= MAX_COMPONENT_NODES || self.bytes >= self.max_bytes {
                            break;
                        }
                        self.nodes += 1;
                        let label = entry["label"].as_str().map(str::trim).unwrap_or("");
                        let desc = entry["description"].as_str().map(str::trim).unwrap_or("");
                        if !label.is_empty() {
                            self.collapsible_labels.push(label.to_owned());
                            if !desc.is_empty() {
                                self.push_text(&format!("{label} — {desc}"), false);
                            } else {
                                self.push_text(label, false);
                            }
                        } else if !desc.is_empty() {
                            self.push_text(desc, false);
                        }
                        if let Some(children) = entry["components"].as_array() {
                            self.walk_slice(children, depth + 1);
                        }
                    }
                }
            }
            // Explicitly skip interactive shells: ActionRow(1), Button(2),
            // StringSelect(3), Separator(14), OverflowMenu(25), MenuActionItem(26).
            Some(1 | 2 | 3 | 14 | 25 | 26) => {}
            _ => {}
        }
    }
}

fn extract_components_v2(
    components: &[Value],
    max_bytes: usize,
) -> (Vec<String>, Vec<String>, Vec<String>) {
    let mut walker = ComponentWalker {
        nodes: 0,
        bytes: 0,
        max_bytes,
        text_chunks: Vec::new(),
        display_chunks: Vec::new(),
        collapsible_labels: Vec::new(),
    };
    walker.walk_slice(components, 0);
    (
        walker.text_chunks,
        walker.display_chunks,
        walker.collapsible_labels,
    )
}

struct RichExtractedMessage {
    extracted_title: String,
    extracted_text: String,
    embed_title: Option<String>,
    embed_description: Option<String>,
    attachment_names: Vec<String>,
}

fn first_heading_or_body_title(
    chunks: &[String],
) -> (Option<String>, Option<String>, Option<String>) {
    let mut heading: Option<String> = None;
    let mut body_line: Option<String> = None;
    let mut subtext_line: Option<String> = None;
    for chunk in chunks {
        for raw_line in chunk.lines() {
            let trimmed = raw_line.trim();
            if is_pure_mention_noise_line(trimmed) || is_structural_noise_line(trimmed) {
                continue;
            }
            if heading.is_none() && is_markdown_heading_line(trimmed) {
                let candidate = strip_markdown_for_title(trimmed);
                if !candidate.is_empty() {
                    heading = Some(candidate);
                    break;
                }
            }
            if trimmed.starts_with("-#") {
                if subtext_line.is_none() {
                    let candidate = strip_markdown_for_title(trimmed);
                    if !candidate.is_empty() {
                        subtext_line = Some(candidate);
                    }
                }
                continue;
            }
            if body_line.is_none() {
                let candidate = strip_markdown_for_title(trimmed);
                if !candidate.is_empty() {
                    body_line = Some(candidate);
                }
            }
        }
        if heading.is_some() {
            break;
        }
    }
    (heading, body_line, subtext_line)
}

fn extract_rich_message_fields(
    msg: &Value,
    max_text_bytes: usize,
    include_snapshot: bool,
) -> RichExtractedMessage {
    // 1. Content (strip pure `-# <@...>` / `<@...>` noise lines for extraction)
    let raw_content = msg["content"].as_str().unwrap_or("");
    let cleaned_content = raw_content
        .lines()
        .filter(|l| !is_pure_mention_noise_line(l))
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_owned();

    // 2. Embeds (capped at MAX_EMBEDS)
    let mut embed_title: Option<String> = None;
    let mut embed_descs: Vec<String> = Vec::new();
    let mut first_field_name: Option<String> = None;
    let mut embed_blocks: Vec<String> = Vec::new();
    if let Some(embeds) = msg["embeds"].as_array() {
        for embed in embeds.iter().take(MAX_EMBEDS) {
            let mut lines = Vec::new();
            let mut has_primary = false;
            if let Some(t) = embed["title"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if embed_title.is_none() {
                    embed_title = Some(t.to_owned());
                }
                lines.push(t.to_owned());
                has_primary = true;
            }
            if let Some(d) = embed["description"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                embed_descs.push(d.to_owned());
                lines.push(d.to_owned());
                has_primary = true;
            }
            if let Some(fields) = embed["fields"].as_array() {
                if first_field_name.is_none()
                    && let Some(fname) = fields
                        .first()
                        .and_then(|f| f["name"].as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                {
                    first_field_name = Some(fname.to_owned());
                }
                for f in fields {
                    let name = f["name"].as_str().map(str::trim).unwrap_or("");
                    let val = f["value"].as_str().map(str::trim).unwrap_or("");
                    match (name.is_empty(), val.is_empty()) {
                        (false, false) => {
                            lines.push(format!("{name}: {val}"));
                            has_primary = true;
                        }
                        (false, true) => {
                            lines.push(name.to_owned());
                            has_primary = true;
                        }
                        (true, false) => {
                            lines.push(val.to_owned());
                            has_primary = true;
                        }
                        (true, true) => {}
                    }
                }
            }
            if !has_primary
                && let Some(ft) = embed["footer"]["text"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                lines.push(ft.to_owned());
            }
            if !lines.is_empty() {
                embed_blocks.push(lines.join("\n"));
            }
        }
    }
    let embed_description = (!embed_descs.is_empty())
        .then(|| clip_utf8_bytes(&embed_descs.join("\n\n"), max_text_bytes));

    // 3. Components V2
    let (v2_chunks, v2_displays, collapsible_labels) = msg["components"]
        .as_array()
        .map(|arr| extract_components_v2(arr, max_text_bytes))
        .unwrap_or_default();

    // 4. Attachments
    let attachment_names: Vec<String> = msg["attachments"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|a| {
                    a["filename"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
                .take(MAX_ATTACHMENT_NAMES)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();

    // Assemble outer sections before optional forwarded snapshot so remaining budget is exact.
    let mut sections: Vec<String> = Vec::new();
    if !cleaned_content.is_empty() {
        sections.push(cleaned_content.clone());
    }
    if !embed_blocks.is_empty() {
        sections.push(embed_blocks.join("\n\n"));
    }
    if !v2_chunks.is_empty() {
        sections.push(v2_chunks.join("\n\n"));
    }
    let used_bytes: usize = sections.iter().map(String::len).sum();
    let remaining_for_snap = max_text_bytes.saturating_sub(used_bytes);
    let snapshot_extracted = if include_snapshot && remaining_for_snap > 0 {
        msg["message_snapshots"]
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|s| s.get("message"))
            .filter(|v| v.is_object())
            .map(|snap_msg| extract_rich_message_fields(snap_msg, remaining_for_snap, false))
    } else {
        None
    };
    if let Some(ref snap) = snapshot_extracted
        && !snap.extracted_text.is_empty()
    {
        sections.push(snap.extracted_text.clone());
    }
    if !attachment_names.is_empty() {
        sections.push(format!("📎 {}", attachment_names.join(", ")));
    }
    let extracted_text = clip_utf8_bytes(&sections.join("\n\n"), max_text_bytes);

    // Determine title strictly per priority cascade (leaving referenced_title &
    // attachment_names[0] to outer payload builder so referenced_title precedes attachments).
    let mut prose_sources = Vec::new();
    if !cleaned_content.is_empty() {
        prose_sources.push(cleaned_content);
    }
    prose_sources.extend(v2_displays);
    let (heading_title, body_title, subtext_title) = first_heading_or_body_title(&prose_sources);

    let extracted_title = embed_title
        .as_deref()
        .map(strip_markdown_for_title)
        .filter(|s| !s.is_empty())
        .or(heading_title)
        .or(body_title)
        .or(subtext_title)
        .or_else(|| {
            collapsible_labels
                .first()
                .map(|s| strip_markdown_for_title(s))
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            first_field_name
                .as_deref()
                .map(strip_markdown_for_title)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            snapshot_extracted
                .as_ref()
                .map(|s| s.extracted_title.clone())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_default();

    RichExtractedMessage {
        extracted_title,
        extracted_text,
        embed_title,
        embed_description,
        attachment_names,
    }
}

/// Check whether non-empty `content` consists solely of Discord mention/subtext
/// noise lines (e.g. `"-# <@123456>"` or `"<@!123456>"`).
pub(crate) fn is_mention_only_content(content: &str) -> bool {
    let mut saw_non_empty = false;
    for line in content.lines() {
        if line.trim().is_empty() {
            continue;
        }
        saw_non_empty = true;
        if !is_pure_mention_noise_line(line) {
            return false;
        }
    }
    saw_non_empty
}

/// Extract deterministic 0-token readable text from any Discord message JSON
/// (plain text, Embeds, Components V2, forwarded snapshots, and attachments).
pub(crate) fn extract_discord_message_display_text(msg: &Value, max_bytes: usize) -> String {
    extract_rich_message_fields(msg, max_bytes, true).extracted_text
}

/// Extract a same-channel referenced message ID for 1-hop fallback fetching when
/// Discord omits inline `referenced_message`. Fails closed on cross-channel refs.
pub(crate) fn extract_same_channel_ref_id(msg_obj: &Value, channel: Id) -> Option<Id> {
    if msg_obj
        .get("referenced_message")
        .is_some_and(Value::is_object)
    {
        return None;
    }
    let mr = msg_obj.get("message_reference")?.as_object()?;
    if let Some(ref_ch) = mr.get("channel_id").and_then(Value::as_str)
        && ref_ch != channel.to_string()
    {
        return None;
    }
    mr.get("message_id")?.as_str()?.parse::<Id>().ok()
}

#[allow(clippy::too_many_arguments)]
pub fn build_reaction_hook_payload(
    emoji: &str,
    guild: Id,
    channel: Id,
    message_id: Id,
    is_thread: bool,
    bot_actor: &str,
    clone_id: Option<&str>,
    clone_name: Option<&str>,
    trust_domain: &str,
    message_obj: Option<&Value>,
) -> Value {
    build_reaction_hook_payload_with_ref(
        emoji,
        guild,
        channel,
        message_id,
        is_thread,
        bot_actor,
        clone_id,
        clone_name,
        trust_domain,
        message_obj,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_reaction_hook_payload_with_ref(
    emoji: &str,
    guild: Id,
    channel: Id,
    message_id: Id,
    is_thread: bool,
    bot_actor: &str,
    clone_id: Option<&str>,
    clone_name: Option<&str>,
    trust_domain: &str,
    message_obj: Option<&Value>,
    fetched_ref_obj: Option<&Value>,
) -> Value {
    let jump_url = discord_jump_url(guild, channel, message_id);
    let content = message_obj
        .and_then(|m| m["content"].as_str())
        .unwrap_or("");
    let author_id = message_obj
        .and_then(|m| m["author"]["id"].as_str())
        .unwrap_or("");
    let author_is_bot = message_obj
        .and_then(|m| m["author"]["bot"].as_bool())
        .unwrap_or(false);
    let timestamp = message_obj
        .and_then(|m| m["timestamp"].as_str())
        .unwrap_or("");

    let primary =
        message_obj.map(|m| extract_rich_message_fields(m, MAX_EXTRACTED_TEXT_BYTES, true));
    let ref_obj = message_obj
        .and_then(|m| m.get("referenced_message").filter(|v| v.is_object()))
        .or(fetched_ref_obj);
    let ref_extracted =
        ref_obj.map(|rm| extract_rich_message_fields(rm, MAX_REFERENCED_TEXT_BYTES, true));
    let referenced_title = ref_extracted
        .as_ref()
        .map(|r| r.extracted_title.clone())
        .filter(|s| !s.is_empty());
    let referenced_text = ref_extracted
        .as_ref()
        .map(|r| r.extracted_text.clone())
        .filter(|s| !s.is_empty());

    let (extracted_text, embed_title, embed_description, attachment_names, base_title) =
        match primary {
            Some(p) => (
                p.extracted_text,
                p.embed_title,
                p.embed_description,
                p.attachment_names,
                p.extracted_title,
            ),
            None => (String::new(), None, None, Vec::new(), String::new()),
        };

    let extracted_title = if !base_title.is_empty() {
        base_title
    } else if let Some(ref rt) = referenced_title {
        rt.clone()
    } else if let Some(first_att) = attachment_names.first() {
        strip_markdown_for_title(first_att)
    } else {
        String::new()
    };

    json!({
        "event": "message_reaction_add",
        "emoji": emoji,
        "guild_id": guild.to_string(),
        "channel_id": channel.to_string(),
        "message_id": message_id.to_string(),
        "is_thread": is_thread,
        "bot_actor": bot_actor,
        "clone_id": clone_id,
        "clone_name": clone_name,
        "trust_domain": trust_domain,
        "jump_url": jump_url,
        "content": content,
        "author_id": author_id,
        "author_is_bot": author_is_bot,
        "timestamp": timestamp,
        "extracted_title": extracted_title,
        "extracted_text": extracted_text,
        "embed_title": embed_title,
        "embed_description": embed_description,
        "attachment_names": attachment_names,
        "referenced_title": referenced_title,
        "referenced_text": referenced_text,
    })
}

/// Run a configured local hook command with `env_clear()`, JSON stdin, and a
/// strict timeout. Captures bounded stdout when `capture_stdout` is true and
/// returns bounded stderr snippet on failure.
pub(crate) fn run_sandboxed_hook_command(
    command: &[String],
    timeout_sec: u64,
    payload_json: &[u8],
    state_dir: &Path,
    capture_stdout: bool,
) -> std::result::Result<String, String> {
    let exe = command.first().ok_or("empty_command")?;
    let mut cmd = Command::new(exe);
    crate::platform::process::apply_clean_subprocess_env(
        &mut cmd,
        Some(state_dir),
        &["LC_ALL", "USER"],
        &[],
    );
    cmd.args(&command[1..])
        .stdin(Stdio::piped())
        .stdout(if capture_stdout {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().map_err(|e| format!("spawn_failed: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(payload_json);
    }
    let deadline = Instant::now() + Duration::from_secs(timeout_sec.max(1));
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if status.success() {
                    let mut out_buf = String::new();
                    if capture_stdout && let Some(stdout) = child.stdout.take() {
                        let _ = stdout
                            .take(MAX_HOOK_STDOUT_BYTES)
                            .read_to_string(&mut out_buf);
                    }
                    return Ok(out_buf);
                }
                let mut err_buf = String::new();
                if let Some(stderr) = child.stderr.take() {
                    let _ = stderr
                        .take(MAX_HOOK_STDERR_BYTES)
                        .read_to_string(&mut err_buf);
                }
                return Err(format!(
                    "exit_{}: {}",
                    status.code().unwrap_or(-1),
                    err_buf.trim()
                ));
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("timeout".to_owned());
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("wait_failed: {e}"));
            }
        }
    }
}

/// Run a configured local hook command with `env_clear()`, JSON stdin, and a
/// strict timeout. Returns bounded stderr snippet on failure.
pub fn run_hook_command(
    hook: &ReactionHookSpec,
    payload_json: &[u8],
    state_dir: &Path,
) -> std::result::Result<(), String> {
    run_sandboxed_hook_command(
        &hook.command,
        hook.timeout_sec,
        payload_json,
        state_dir,
        false,
    )
    .map(|_| ())
}

/// Deduplicates concurrent or rapid duplicate reaction hook executions.
pub struct ReactionHookRunner {
    recent: Mutex<BTreeMap<(u64, u64, String), Instant>>,
}

impl Default for ReactionHookRunner {
    fn default() -> Self {
        Self::new()
    }
}

impl ReactionHookRunner {
    pub fn new() -> Self {
        Self {
            recent: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn try_claim(&self, channel_id: u64, msg_id: u64, emoji: &str, now: Instant) -> bool {
        let Ok(mut map) = self.recent.lock() else {
            return false;
        };
        map.retain(|_, ts| now.saturating_duration_since(*ts) < HOOK_DEDUPE_WINDOW);
        let key = (channel_id, msg_id, emoji.to_owned());
        if map.contains_key(&key) {
            return false;
        }
        map.insert(key, now);
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_hook_execution(
        self: &Arc<Self>,
        api: Arc<DiscordPreview>,
        guild: Id,
        channel: Id,
        message_id: Id,
        is_thread: bool,
        bot_actor: String,
        clone_id: Option<String>,
        clone_name: Option<String>,
        trust_domain: String,
        hook: ReactionHookSpec,
        state_dir: std::path::PathBuf,
    ) -> Option<thread::JoinHandle<()>> {
        if !self.try_claim(channel.get(), message_id.get(), &hook.emoji, Instant::now()) {
            return None;
        }
        thread::Builder::new()
            .name("reaction-hook".to_owned())
            .spawn(move || {
                let msg_obj = api.fetch_message_optional(channel, message_id);
                let fetched_ref = msg_obj
                    .as_ref()
                    .and_then(|m| extract_same_channel_ref_id(m, channel))
                    .and_then(|ref_id| api.fetch_message_optional(channel, ref_id));
                let payload = build_reaction_hook_payload_with_ref(
                    &hook.emoji,
                    guild,
                    channel,
                    message_id,
                    is_thread,
                    &bot_actor,
                    clone_id.as_deref(),
                    clone_name.as_deref(),
                    &trust_domain,
                    msg_obj.as_ref(),
                    fetched_ref.as_ref(),
                );
                let bytes = serde_json::to_vec(&payload).unwrap_or_default();
                match run_hook_command(&hook, &bytes, &state_dir) {
                    Ok(()) => {
                        if let Some(ref ack) = hook.ack_emoji {
                            let _ = api.add_reaction(channel, message_id, ack);
                        }
                        let _ = super::emit(json!({
                            "reaction_hook_ok": hook.emoji,
                            "channel": channel,
                            "message": message_id,
                            "bot": bot_actor,
                        }));
                    }
                    Err(err) => {
                        if let Some(ref fail) = hook.fail_emoji {
                            let _ = api.add_reaction(channel, message_id, fail);
                        }
                        let _ = writeln!(
                            std::io::stderr().lock(),
                            "{}",
                            json!({
                                "reaction_hook_failed": hook.emoji,
                                "channel": channel,
                                "message": message_id,
                                "bot": bot_actor,
                                "error": err,
                            })
                        );
                    }
                }
            })
            .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[cfg(unix)]
    #[test]
    fn owner_filter_dedupe_and_stdin_json_hook_execution() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!(
            "batonbird-rhook-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let out_file = dir.join("captured.json");
        let script = dir.join("hook.sh");
        fs::write(
            &script,
            format!("#!/bin/sh\ncat > '{}'\n", out_file.display()),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        let hooks = vec![ReactionHookSpec {
            emoji: "📌".to_owned(),
            command: vec![script.to_string_lossy().into_owned()],
            ack_emoji: Some("✅".to_owned()),
            fail_emoji: None,
            timeout_sec: 5,
        }];
        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();

        let frame_owner = json!({
            "t": "MESSAGE_REACTION_ADD",
            "d": {"guild_id": "3", "channel_id": "200", "message_id": "500", "user_id": "1", "emoji": {"name": "📌"}}
        });
        let frame_other = json!({
            "t": "MESSAGE_REACTION_ADD",
            "d": {"guild_id": "3", "channel_id": "200", "message_id": "500", "user_id": "99", "emoji": {"name": "📌"}}
        });
        let frame_other_emoji = json!({
            "t": "MESSAGE_REACTION_ADD",
            "d": {"guild_id": "3", "channel_id": "200", "message_id": "500", "user_id": "1", "emoji": {"name": "❤️"}}
        });
        assert!(parse_owner_reaction_hook(&frame_owner, guild, owner, &hooks).is_some());
        assert!(parse_owner_reaction_hook(&frame_other, guild, owner, &hooks).is_none());
        assert!(parse_owner_reaction_hook(&frame_other_emoji, guild, owner, &hooks).is_none());

        let runner = ReactionHookRunner::new();
        let t0 = Instant::now();
        assert!(runner.try_claim(200, 500, "📌", t0));
        assert!(!runner.try_claim(200, 500, "📌", t0 + Duration::from_secs(2)));
        assert!(runner.try_claim(200, 500, "📌", t0 + Duration::from_secs(11)));

        let msg_obj = json!({"content": "Save this link", "author": {"id": "40", "bot": true}, "timestamp": "2026-12-26T00:00:00Z"});
        let payload = build_reaction_hook_payload(
            "📌",
            guild,
            Id::new(200).unwrap(),
            Id::new(500).unwrap(),
            false,
            "lead-main",
            None,
            None,
            "personal",
            Some(&msg_obj),
        );
        run_hook_command(&hooks[0], &serde_json::to_vec(&payload).unwrap(), &dir).unwrap();
        let captured: Value = serde_json::from_slice(&fs::read(&out_file).unwrap()).unwrap();
        assert_eq!(captured["event"], "message_reaction_add");
        assert_eq!(captured["emoji"], "📌");
        assert_eq!(captured["content"], "Save this link");
        assert_eq!(captured["extracted_title"], "Save this link");
        assert_eq!(captured["extracted_text"], "Save this link");
        assert_eq!(captured["bot_actor"], "lead-main");
        assert_eq!(captured["trust_domain"], "personal");
        assert_eq!(
            captured["jump_url"],
            "https://discord.com/channels/3/200/500"
        );

        // Timeout kills hung command cleanly.
        let slow = ReactionHookSpec {
            emoji: "⏳".to_owned(),
            command: vec!["/bin/sleep".to_owned(), "5".to_owned()],
            ack_emoji: None,
            fail_emoji: None,
            timeout_sec: 1,
        };
        let err = run_hook_command(&slow, b"{}", &dir).unwrap_err();
        assert_eq!(err, "timeout");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn extracts_embed_card_preserves_raw_content_and_strips_mention_noise() {
        let guild = Id::new(3).unwrap();
        let ch = Id::new(200).unwrap();
        let msg_id = Id::new(501).unwrap();
        let msg_obj = json!({
            "content": "-# <@123456>",
            "embeds": [{
                "title": "**Daily Alert** [Status](https://example.com/status)",
                "description": "Two jobs need review.",
                "fields": [
                    {"name": "Job A", "value": "Retrying"},
                    {"name": "Job B", "value": "Blocked"}
                ]
            }],
            "author": {"id": "40", "bot": true},
            "timestamp": "2026-12-28T07:00:00Z"
        });
        let p = build_reaction_hook_payload(
            "📌",
            guild,
            ch,
            msg_id,
            false,
            "lead-main",
            None,
            None,
            "personal",
            Some(&msg_obj),
        );
        assert_eq!(p["content"], "-# <@123456>");
        assert_eq!(p["extracted_title"], "Daily Alert Status");
        assert_eq!(
            p["embed_title"],
            "**Daily Alert** [Status](https://example.com/status)"
        );
        assert_eq!(p["embed_description"], "Two jobs need review.");
        let text = p["extracted_text"].as_str().unwrap();
        assert!(!text.contains("-# <@123456>"));
        assert!(text.contains("Two jobs need review."));
        assert!(text.contains("Job A: Retrying"));
        assert!(text.contains("Job B: Blocked"));
    }

    #[test]
    fn extracts_components_v2_and_skips_interactive_chrome() {
        let guild = Id::new(3).unwrap();
        let ch = Id::new(200).unwrap();
        let msg_id = Id::new(502).unwrap();
        let msg_obj = json!({
            "content": "",
            "flags": 32768,
            "components": [
                {
                    "type": 17,
                    "components": [
                        {
                            "type": 9,
                            "components": [
                                {"type": 10, "content": "### Release Checklist\nVerify CI before deploy."}
                            ],
                            "accessory": {"type": 2, "label": "SECRET_ACCESSORY_BUTTON"}
                        },
                        {"type": 14},
                        {
                            "type": 24,
                            "items": [{
                                "label": "Diagnostics",
                                "description": "2 steps",
                                "components": [
                                    {"type": 10, "content": "All tests green."}
                                ]
                            }]
                        },
                        {
                            "type": 1,
                            "components": [
                                {"type": 2, "label": "APPROVE_CHROME"},
                                {"type": 3, "placeholder": "SELECT_CHROME"}
                            ]
                        },
                        {
                            "type": 25,
                            "items": [{"type": 26, "label": "OVERFLOW_CHROME"}]
                        }
                    ]
                }
            ]
        });
        let p = build_reaction_hook_payload(
            "📌",
            guild,
            ch,
            msg_id,
            true,
            "lead-main",
            Some("c-1"),
            Some("Release"),
            "personal",
            Some(&msg_obj),
        );
        assert_eq!(p["extracted_title"], "Release Checklist");
        let text = p["extracted_text"].as_str().unwrap();
        assert!(text.contains("Verify CI before deploy."));
        assert!(text.contains("Diagnostics — 2 steps"));
        assert!(text.contains("All tests green."));
        for forbidden in [
            "SECRET_ACCESSORY_BUTTON",
            "APPROVE_CHROME",
            "SELECT_CHROME",
            "OVERFLOW_CHROME",
        ] {
            assert!(!text.contains(forbidden), "leaked chrome: {forbidden}");
        }
    }

    #[test]
    fn bounds_deeply_nested_oversized_components_v2_and_utf8_clips() {
        let mut node = json!({"type": 10, "content": "too deep"});
        for _ in 0..15 {
            node = json!({"type": 17, "components": [node]});
        }
        let mut flat = Vec::new();
        for i in 0..200 {
            flat.push(json!({"type": 10, "content": format!("item-{i} 你好世界")}));
        }
        let huge = "中文文本".repeat(3000);
        flat.push(json!({"type": 10, "content": huge}));
        let msg_obj =
            json!({"content": "", "components": [node, {"type": 17, "components": flat}]});
        let p = build_reaction_hook_payload(
            "📌",
            Id::new(3).unwrap(),
            Id::new(200).unwrap(),
            Id::new(503).unwrap(),
            false,
            "lead",
            None,
            None,
            "personal",
            Some(&msg_obj),
        );
        let text = p["extracted_text"].as_str().unwrap();
        assert!(text.len() <= MAX_EXTRACTED_TEXT_BYTES);
        assert!(!text.contains("too deep"));
        assert!(!text.contains("item-199"));
        assert!(
            p["extracted_title"].as_str().unwrap().chars().count() <= MAX_EXTRACTED_TITLE_CHARS
        );
    }

    #[test]
    fn handles_forwarded_snapshots_attachments_and_same_channel_references() {
        let guild = Id::new(3).unwrap();
        let ch = Id::new(200).unwrap();
        let msg_id = Id::new(504).unwrap();

        // Forwarded snapshot when outer content is empty
        let snap_msg = json!({
            "content": "",
            "message_snapshots": [{
                "message": {
                    "content": "",
                    "embeds": [{"title": "Forwarded Card", "description": "Snapshot body"}]
                }
            }]
        });
        let ps = build_reaction_hook_payload(
            "📌",
            guild,
            ch,
            msg_id,
            false,
            "lead",
            None,
            None,
            "personal",
            Some(&snap_msg),
        );
        assert_eq!(ps["extracted_title"], "Forwarded Card");
        assert!(
            ps["extracted_text"]
                .as_str()
                .unwrap()
                .contains("Snapshot body")
        );

        // Inline referenced_message (Embed card) while pinned reply is mention-only
        let ref_inline = json!({
            "content": "<@123>",
            "referenced_message": {
                "content": "",
                "embeds": [{"title": "Parent Embed", "description": "Context from parent"}]
            }
        });
        let pr = build_reaction_hook_payload(
            "📌",
            guild,
            ch,
            msg_id,
            false,
            "lead",
            None,
            None,
            "personal",
            Some(&ref_inline),
        );
        assert_eq!(pr["extracted_title"], "Parent Embed");
        assert_eq!(pr["referenced_title"], "Parent Embed");
        assert!(
            pr["referenced_text"]
                .as_str()
                .unwrap()
                .contains("Context from parent")
        );

        // Same-channel 1-hop fallback ID extraction vs cross-channel fail-closed
        let same_ch = json!({
            "message_reference": {"channel_id": "200", "message_id": "499"}
        });
        let cross_ch = json!({
            "message_reference": {"channel_id": "999", "message_id": "499"}
        });
        let already_inline = json!({
            "message_reference": {"channel_id": "200", "message_id": "499"},
            "referenced_message": {"id": "499", "content": "hi"}
        });
        assert_eq!(extract_same_channel_ref_id(&same_ch, ch), Id::new(499));
        assert_eq!(extract_same_channel_ref_id(&cross_ch, ch), None);
        assert_eq!(extract_same_channel_ref_id(&already_inline, ch), None);

        // Attachments capped at 20 with filename fallback title
        let atts: Vec<Value> = (0..25)
            .map(|i| json!({"filename": format!("doc-{i}.pdf")}))
            .collect();
        let att_msg = json!({"content": "", "attachments": atts});
        let pa = build_reaction_hook_payload(
            "📌",
            guild,
            ch,
            msg_id,
            false,
            "lead",
            None,
            None,
            "personal",
            Some(&att_msg),
        );
        let names = pa["attachment_names"].as_array().unwrap();
        assert_eq!(names.len(), MAX_ATTACHMENT_NAMES);
        assert_eq!(pa["extracted_title"], "doc-0.pdf");
    }

    #[test]
    fn runner_posts_ack_on_success_fail_emoji_on_error_and_never_posts_messages() {
        use ureq::middleware::{Middleware, MiddlewareNext};
        use ureq::{Body, SendBody, http::Request, http::Response};

        #[derive(Clone)]
        struct HookFixtureMw {
            calls: Arc<Mutex<Vec<(String, String)>>>,
        }

        impl Middleware for HookFixtureMw {
            fn handle(
                &self,
                req: Request<SendBody<'_>>,
                next: MiddlewareNext<'_>,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let _ = next;
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                self.calls
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone()));
                if method == "GET" && path.contains("/users/@me") {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))?);
                }
                if method == "GET" && path.ends_with("/messages/500") {
                    let body = br#"{"id":"500","channel_id":"200","content":"","embeds":[{"title":"Alert"}],"message_reference":{"channel_id":"200","message_id":"499"}}"#;
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.to_vec()))?);
                }
                if method == "GET" && path.ends_with("/messages/499") {
                    let body = br#"{"id":"499","channel_id":"200","content":"parent msg"}"#;
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.to_vec()))?);
                }
                if method == "PUT" && path.contains("/reactions/") {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(Vec::new()))?);
                }
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"999"}"#.to_vec()))?)
            }
        }

        let dir = std::env::temp_dir().join(format!("batonbird-rhook-fail-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(HookFixtureMw {
                    calls: Arc::clone(&calls),
                }),
                Id::new(11).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let runner = Arc::new(ReactionHookRunner::new());

        let fail_hook = ReactionHookSpec {
            emoji: "📌".to_owned(),
            command: vec!["/usr/bin/false".to_owned()],
            ack_emoji: Some("✅".to_owned()),
            fail_emoji: Some("❌".to_owned()),
            timeout_sec: 5,
        };
        runner
            .spawn_hook_execution(
                Arc::clone(&api),
                Id::new(3).unwrap(),
                Id::new(200).unwrap(),
                Id::new(500).unwrap(),
                false,
                "lead".to_owned(),
                None,
                None,
                "personal".to_owned(),
                fail_hook,
                dir.clone(),
            )
            .unwrap()
            .join()
            .unwrap();

        let ok_hook = ReactionHookSpec {
            emoji: "⭐".to_owned(),
            command: vec![
                crate::platform::paths::test_dummy_executable()
                    .to_string_lossy()
                    .into_owned(),
            ],
            ack_emoji: Some("✅".to_owned()),
            fail_emoji: Some("❌".to_owned()),
            timeout_sec: 5,
        };
        runner
            .spawn_hook_execution(
                Arc::clone(&api),
                Id::new(3).unwrap(),
                Id::new(200).unwrap(),
                Id::new(500).unwrap(),
                false,
                "lead".to_owned(),
                None,
                None,
                "personal".to_owned(),
                ok_hook,
                dir.clone(),
            )
            .unwrap()
            .join()
            .unwrap();

        let recorded = calls.lock().unwrap().clone();
        assert!(
            recorded
                .iter()
                .all(|(m, p)| !(m == "POST" && p.contains("/messages")))
        );
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "GET" && p.ends_with("/messages/499"))
        );
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "PUT" && p.contains("%E2%9D%8C"))
        );
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "PUT" && p.contains("%E2%9C%85"))
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
