//! Shared normalization for Discord message captures. Callers must still
//! check the remaining fields, including identities, against a trusted route.
use serde_json::{Value, json};
use std::io;

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid offline fixture")
}

pub(crate) fn decimal<T: std::str::FromStr>(raw: &str) -> Option<T> {
    if raw.is_empty()
        || raw.len() > 20
        || (raw.len() > 1 && raw.starts_with('0'))
        || !raw.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    raw.parse().ok()
}

pub fn strip(value: &mut Value, names: &[&str]) -> io::Result<()> {
    let map = value.as_object_mut().ok_or_else(invalid)?;
    for name in names {
        map.remove(*name);
    }
    Ok(())
}

pub fn user(value: &mut Value) -> io::Result<()> {
    strip(
        value,
        &[
            "username",
            "global_name",
            "discriminator",
            "avatar",
            "avatar_decoration_data",
            "public_flags",
            "collectibles",
            "primary_guild",
            "clan",
            "banner",
            "accent_color",
        ],
    )
}

fn empty_list(value: &Value) -> bool {
    value.as_array().is_some_and(Vec::is_empty)
}

pub fn common(data: &mut Value) -> io::Result<()> {
    common_with_attachments(data, &[])
}

pub(crate) fn common_with_attachments(
    data: &mut Value,
    expected_filenames: &[&str],
) -> io::Result<()> {
    let fields = data.as_object_mut().ok_or_else(invalid)?;
    if !fields
        .remove("timestamp")
        .is_some_and(|v| v.as_str().is_some_and(|s| !s.is_empty()))
        || fields.remove("tts") != Some(json!(false))
        || fields.remove("mention_everyone") != Some(json!(false))
        || !fields.remove("embeds").as_ref().is_some_and(empty_list)
        || fields.remove("components").is_some_and(|v| !empty_list(&v))
    {
        return Err(invalid());
    }
    let attachments = fields.remove("attachments").ok_or_else(invalid)?;
    let list = attachments.as_array().ok_or_else(invalid)?;
    if list.len() != expected_filenames.len() {
        return Err(invalid());
    }
    for (item, expected_name) in list.iter().zip(expected_filenames.iter()) {
        if item.as_object().and_then(|o| o.get("filename")) != Some(&json!(expected_name)) {
            return Err(invalid());
        }
    }
    strip(
        data,
        &[
            "mentions",
            "mention_roles",
            "pinned",
            "member",
            "nonce",
            "position",
            "reactions",
        ],
    )?;
    user(&mut data["author"])?;
    // A REST bot reply can include the same profile decoration as a
    // human message. Keep the separate top-level message flags intact.
    strip(
        &mut data["author"],
        &["flags", "display_name_styles", "banner_color"],
    )
}

pub fn plain(data: &mut Value) -> io::Result<()> {
    common(data)?;
    if data["flags"] != 0 || data.get("edited_timestamp") != Some(&Value::Null) {
        return Err(invalid());
    }
    strip(data, &["flags", "edited_timestamp"])?;
    // Discord can omit the bot marker for a human. This never supplies
    // an owner ID, which must still match the fixed installation.
    data["author"]
        .as_object_mut()
        .ok_or_else(invalid)?
        .entry("bot")
        .or_insert(json!(false));
    data["attachments"] = json!([]);
    Ok(())
}

pub const FLAG_SUPPRESS_EMBEDS: u64 = 1 << 2;
pub const FLAG_SUPPRESS_NOTIFICATIONS: u64 = 1 << 12;

/// Compose a reply to exactly one message without notifying mentions.
pub fn post(channel: u64, anchor: u64, text: &str, quiet: bool) -> Value {
    post_with_flags(
        channel,
        anchor,
        text,
        if quiet {
            FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        },
    )
}

/// Compose a reply with explicit Discord message `flags` (e.g. `4`, `4096`, `4100`).
pub fn post_with_flags(channel: u64, anchor: u64, text: &str, flags: u64) -> Value {
    post_with_options(channel, anchor, text, flags, false)
}

/// Compose a reply with explicit Discord message `flags` and controlled
/// `allowed_mentions.replied_user` (forced `false` when `SUPPRESS_NOTIFICATIONS` is set).
pub fn post_with_options(
    channel: u64,
    anchor: u64,
    text: &str,
    flags: u64,
    notify_replied_user: bool,
) -> Value {
    let replied_user = notify_replied_user && (flags & FLAG_SUPPRESS_NOTIFICATIONS == 0);
    json!({
        "method":"POST", "path":format!("/channels/{channel}/messages"),
        "body":{
            "content":text, "flags":flags,
            "allowed_mentions":{"parse":[],"replied_user":replied_user},
            "message_reference":{"channel_id":channel.to_string(),"message_id":anchor.to_string(),"fail_if_not_exists":true}
        }
    })
}

/// Compose a controlled collaboration reply that allows mentioning at most one
/// whitelisted peer bot ID. Passing `None` or `Some(0)` strips `users` mentions.
pub fn post_collab(
    channel: u64,
    anchor: u64,
    text: &str,
    quiet: bool,
    mention_bot: Option<u64>,
) -> Value {
    post_collab_with_flags(
        channel,
        anchor,
        text,
        if quiet {
            FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        },
        mention_bot,
    )
}

/// Compose a controlled collaboration reply with explicit Discord message `flags`.
pub fn post_collab_with_flags(
    channel: u64,
    anchor: u64,
    text: &str,
    flags: u64,
    mention_bot: Option<u64>,
) -> Value {
    post_collab_with_options(channel, anchor, text, flags, mention_bot, false)
}

/// Compose a reply with explicit Discord message `flags`, deduplicated explicit
/// `allowed_mentions.users` (capped at 10, `parse: []`), and controlled
/// `allowed_mentions.replied_user` (forced `false` when `SUPPRESS_NOTIFICATIONS` is set).
pub fn post_reply_with_mentions(
    channel: u64,
    anchor: u64,
    text: &str,
    flags: u64,
    mention_users: &[u64],
    notify_replied_user: bool,
) -> Value {
    let replied_user = notify_replied_user && (flags & FLAG_SUPPRESS_NOTIFICATIONS == 0);
    let mut users: Vec<String> = Vec::with_capacity(mention_users.len().min(10));
    let mut seen: Vec<u64> = Vec::with_capacity(mention_users.len().min(10));
    for &id in mention_users {
        if id != 0 && !seen.contains(&id) {
            seen.push(id);
            users.push(id.to_string());
            if users.len() >= 10 {
                break;
            }
        }
    }
    let allowed_mentions = if users.is_empty() {
        json!({"parse":[], "replied_user":replied_user})
    } else {
        json!({"parse":[], "users":users, "replied_user":replied_user})
    };
    json!({
        "method":"POST", "path":format!("/channels/{channel}/messages"),
        "body":{
            "content":text, "flags":flags,
            "allowed_mentions":allowed_mentions,
            "message_reference":{"channel_id":channel.to_string(),"message_id":anchor.to_string(),"fail_if_not_exists":true}
        }
    })
}

/// Compose a controlled collaboration reply with explicit Discord message `flags`,
/// optional single peer mention, and controlled `allowed_mentions.replied_user`
/// (forced `false` when `SUPPRESS_NOTIFICATIONS` is set).
pub fn post_collab_with_options(
    channel: u64,
    anchor: u64,
    text: &str,
    flags: u64,
    mention_bot: Option<u64>,
    notify_replied_user: bool,
) -> Value {
    match mention_bot.filter(|id| *id != 0) {
        Some(bot) => {
            post_reply_with_mentions(channel, anchor, text, flags, &[bot], notify_replied_user)
        }
        None => post_reply_with_mentions(channel, anchor, text, flags, &[], notify_replied_user),
    }
}

/// Compose a follow-up segment of a multipart reply without a message_reference.
pub fn post_followup(channel: u64, text: &str) -> Value {
    post_followup_with_flags(channel, text, 0)
}

/// Compose a follow-up segment of a multipart reply with optional silent
/// delivery (`flags: 4096`) and mentions disabled.
pub fn post_followup_quiet(channel: u64, text: &str, quiet: bool) -> Value {
    post_followup_with_flags(
        channel,
        text,
        if quiet {
            FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        },
    )
}

/// Compose a follow-up segment with explicit Discord message `flags`.
pub fn post_followup_with_flags(channel: u64, text: &str, flags: u64) -> Value {
    json!({
        "method":"POST", "path":format!("/channels/{channel}/messages"),
        "body":{
            "content":text, "flags":flags,
            "allowed_mentions":{"parse":[],"replied_user":false}
        }
    })
}

/// Compact deterministic nonce for multipart follow-up segments (`part_index >= 1`).
/// Always fits strictly within Discord's 25-character nonce limit (max 22 chars for
/// `u64::MAX` + `part_index = 11`: `"bb:ffffffffffffffff:11"`).
pub fn followup_nonce(original: u64, part_index: usize) -> String {
    format!("bb:{original:x}:{part_index}")
}

/// Compact deterministic nonce for cross-channel home-delivery segments
/// (`part_index >= 0`). Max 24 chars for `u64::MAX` + `part_index = 11`:
/// `"bb:h:ffffffffffffffff:11"`.
pub fn home_segment_nonce(original: u64, part_index: usize) -> String {
    format!("bb:h:{original:x}:{part_index}")
}

/// Compact deterministic nonce for standalone trace cards posted in the home
/// channel for a bridge-originated turn. Max 22 chars for `u64::MAX`.
pub fn home_trace_nonce(original: u64) -> String {
    format!("bb:hp:{original:x}")
}

pub const MAX_REPLY_BYTES: usize = 32 * 1024;
pub const MAX_REPLY_PARTS: usize = 12;

fn reply_starter(c: char) -> bool {
    c.is_ascii()
        || matches!(c,
            '\u{a0}'..='\u{2af}' | '\u{370}'..='\u{481}' | '\u{48a}'..='\u{52f}'
            | '\u{3000}'..='\u{3029}' | 'ぁ'..='ゖ' | 'ァ'..='ヿ' | '一'..='鿿'
            | '가'..='힣' | '！'..='～'
            | '\u{1f300}'..='\u{1f3fa}' | '\u{1f400}'..='\u{1f6ff}' | '\u{1f900}'..='\u{1faff}'
        )
}

fn reply_boundary(left: char, right: char) -> bool {
    (reply_starter(left) || matches!(left,'\u{300}'..='\u{36f}'|'\u{fe0f}'|'🏻'..='🏿'))
        && reply_starter(right)
        && (left, right) != ('\r', '\n')
}

/// Split a final reply into at most 12 Discord-safe segments (each <= 2000 UTF-16
/// units) without splitting surrogate pairs, emoji modifiers, combining marks, or CRLF.
/// Leading and trailing whitespace (`trim()` / `trim_start()`) are stripped from the input
/// and each segment to match Discord's server-side stored content trimming.
/// Rejects empty, NO_REPLY, NUL-containing, > 32 KiB, or > 12-part replies.
pub fn split_reply(text: &str) -> io::Result<Vec<&str>> {
    let text = text.trim();
    if text.len() > MAX_REPLY_BYTES
        || text.trim().is_empty()
        || text.contains('\0')
        || text.trim() == "NO_REPLY"
    {
        return Err(invalid());
    }
    let mut rest = text;
    let mut parts = Vec::new();
    loop {
        if parts.len() == MAX_REPLY_PARTS || rest.trim().is_empty() {
            return Err(invalid());
        }
        let mut units = 0;
        let mut previous = None;
        let mut cut = None;
        let mut line = None;
        for (i, c) in rest.char_indices() {
            if let Some(left) = previous
                && reply_boundary(left, c)
            {
                let (head, tail) = rest.split_at(i);
                if !head.trim().is_empty() && !tail.trim().is_empty() {
                    cut = Some(i);
                    if units >= 1700 && left == '\n' {
                        line = cut;
                    }
                }
            }
            units += c.len_utf16();
            if units > 2000 {
                break;
            }
            previous = Some(c);
        }
        if units <= 2000 {
            parts.push(rest.trim());
            return Ok(parts);
        }
        let split_at = line.or(cut).ok_or_else(invalid)?;
        let (raw_post, raw_tail) = rest.split_at(split_at);
        let post = raw_post.trim();
        let tail = raw_tail.trim_start();
        if post.is_empty() || tail.is_empty() {
            return Err(invalid());
        }
        parts.push(post);
        rest = tail;
    }
}

type FenceState = (char, usize, String);
type SplitCand = (usize, Option<FenceState>);

fn split_fence_open(line: &str) -> Option<FenceState> {
    let trimmed = line.trim_start_matches(' ');
    let leading = line.len() - trimmed.len();
    if leading > 3 {
        return None;
    }
    let ch = trimmed.chars().next()?;
    if ch != '`' && ch != '~' {
        return None;
    }
    let count = trimmed.chars().take_while(|c| *c == ch).count();
    if count < 3 {
        return None;
    }
    let open_line = trimmed.trim_end().to_owned();
    Some((ch, count, open_line))
}

fn split_fence_close(line: &str, ch: char, min_len: usize) -> bool {
    let trimmed = line.trim_start_matches(' ');
    let leading = line.len() - trimmed.len();
    if leading > 3 {
        return false;
    }
    let count = trimmed.chars().take_while(|c| *c == ch).count();
    count >= min_len && trimmed[count..].trim().is_empty()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitReplyError {
    Empty,
    NoReply,
    Oversize,
    Invalid,
}

impl SplitReplyError {
    pub const fn as_code(self) -> &'static str {
        match self {
            Self::Empty => "empty_reply",
            Self::NoReply => "no_reply",
            Self::Oversize => "oversize",
            Self::Invalid => "invalid_reply",
        }
    }
}

/// Fence-aware variant of `split_reply`. Produces owned segments (`<= 2000`
/// UTF-16 units, `<= 12` parts), automatically closing `\n\`\`\`` (or `\n~~~`)
/// when splitting inside an open fenced code block and reopening the fence with
/// its original language tag at the start of the next segment.
pub fn split_reply_owned(text: &str) -> io::Result<Vec<String>> {
    split_reply_typed(text).map_err(|_| invalid())
}

/// Typed variant of `split_reply_owned` preserving why splitting was rejected.
pub fn split_reply_typed(text: &str) -> std::result::Result<Vec<String>, SplitReplyError> {
    split_reply_typed_with_first_limit(text, 2000)
}

/// Same as `split_reply_owned`, allowing segment 0 to reserve trailing UTF-16
/// headroom (e.g. for a bottom `-# <@owner_id>` subtext mention).
pub fn split_reply_owned_with_first_limit(
    text: &str,
    first_max_utf16: usize,
) -> io::Result<Vec<String>> {
    split_reply_typed_with_first_limit(text, first_max_utf16).map_err(|_| invalid())
}

/// Typed variant of `split_reply_owned_with_first_limit`.
pub fn split_reply_typed_with_first_limit(
    text: &str,
    first_max_utf16: usize,
) -> std::result::Result<Vec<String>, SplitReplyError> {
    let first_limit = first_max_utf16.clamp(1, 2000);
    let text = text.trim();
    if text.is_empty() {
        return Err(SplitReplyError::Empty);
    }
    if text == "NO_REPLY" {
        return Err(SplitReplyError::NoReply);
    }
    if text.contains('\0') {
        return Err(SplitReplyError::Invalid);
    }
    if text.len() > MAX_REPLY_BYTES {
        return Err(SplitReplyError::Oversize);
    }
    let mut rest = text.to_owned();
    let mut parts = Vec::new();
    loop {
        if parts.len() == MAX_REPLY_PARTS {
            return Err(SplitReplyError::Oversize);
        }
        if rest.trim().is_empty() {
            return Err(SplitReplyError::Invalid);
        }
        let seg_limit = if parts.is_empty() { first_limit } else { 2000 };
        if rest.encode_utf16().count() <= seg_limit {
            parts.push(rest.trim().to_owned());
            return Ok(parts);
        }

        let mut units = 0usize;
        let mut previous: Option<char> = None;
        let mut line_start = 0usize;
        let mut cur_fence: Option<FenceState> = None;
        let mut best_cut: Option<SplitCand> = None;
        let mut best_line: Option<SplitCand> = None;
        let mut best_fence_line: Option<SplitCand> = None;
        let soft_line_min = seg_limit.saturating_sub(300);

        for (i, c) in rest.char_indices() {
            if let Some(left) = previous
                && reply_boundary(left, c)
            {
                let (head, tail) = rest.split_at(i);
                if !head.trim().is_empty() && !tail.trim().is_empty() {
                    if left == '\n' {
                        let line_end =
                            rest[line_start..i].trim_end_matches(['\r', '\n']).len() + line_start;
                        let finished_line = &rest[line_start..line_end];
                        let (next_fence, skip_after_open) = match &cur_fence {
                            Some((fch, flen, _))
                                if split_fence_close(finished_line, *fch, *flen) =>
                            {
                                (None, false)
                            }
                            Some(open) => (Some(open.clone()), false),
                            None => match split_fence_open(finished_line) {
                                Some(open) => (Some(open), true),
                                None => (None, false),
                            },
                        };
                        cur_fence = next_fence.clone();
                        line_start = i;

                        if !skip_after_open {
                            let close_overhead = next_fence
                                .as_ref()
                                .map(|(_, flen, _)| 1 + flen)
                                .unwrap_or(0);
                            if units + close_overhead <= seg_limit {
                                best_cut = Some((i, next_fence.clone()));
                                if units >= soft_line_min {
                                    best_line = Some((i, next_fence.clone()));
                                }
                                if next_fence.is_some() {
                                    best_fence_line = Some((i, next_fence));
                                }
                            }
                        }
                    } else {
                        // Avoid splitting mid-line on an opening or closing fence line.
                        let full_line_end = rest[line_start..]
                            .find('\n')
                            .map(|rel| line_start + rel)
                            .unwrap_or(rest.len());
                        let full_line = rest[line_start..full_line_end].trim_end_matches('\r');
                        let on_fence_marker = match &cur_fence {
                            Some((fch, flen, _)) => split_fence_close(full_line, *fch, *flen),
                            None => split_fence_open(full_line).is_some(),
                        };
                        if !on_fence_marker {
                            let close_overhead =
                                cur_fence.as_ref().map(|(_, flen, _)| 1 + flen).unwrap_or(0);
                            if units + close_overhead <= seg_limit {
                                best_cut = Some((i, cur_fence.clone()));
                            }
                        }
                    }
                } else if left == '\n' {
                    let line_end =
                        rest[line_start..i].trim_end_matches(['\r', '\n']).len() + line_start;
                    let finished_line = &rest[line_start..line_end];
                    cur_fence = match &cur_fence {
                        Some((fch, flen, _)) if split_fence_close(finished_line, *fch, *flen) => {
                            None
                        }
                        Some(open) => Some(open.clone()),
                        None => split_fence_open(finished_line),
                    };
                    line_start = i;
                }
            }
            units += c.len_utf16();
            if units > seg_limit {
                break;
            }
            previous = Some(c);
        }

        let (split_at, active_fence) = best_line
            .or_else(|| {
                if best_cut.as_ref().is_some_and(|(_, f)| f.is_some()) {
                    best_fence_line
                } else {
                    None
                }
            })
            .or(best_cut)
            .ok_or(SplitReplyError::Invalid)?;

        let (raw_post, raw_tail) = rest.split_at(split_at);
        let (post, next_rest) = match active_fence {
            None => (raw_post.trim().to_owned(), raw_tail.trim_start().to_owned()),
            Some((fch, flen, open_line)) => {
                let closing_chars: String = std::iter::repeat_n(fch, flen).collect();
                let post_body = raw_post.trim_end_matches(['\r', '\n']).trim_start();
                let post = format!("{post_body}\n{closing_chars}");
                let tail_clean = raw_tail.trim_start_matches(['\r', '\n']);
                let first_nl = tail_clean.find('\n');
                let first_line = first_nl
                    .map(|idx| tail_clean[..idx].trim_end_matches('\r'))
                    .unwrap_or(tail_clean);
                let next_rest = if split_fence_close(first_line, fch, flen) {
                    first_nl
                        .map(|idx| tail_clean[idx + 1..].trim_start().to_owned())
                        .unwrap_or_default()
                } else {
                    format!("{open_line}\n{tail_clean}")
                };
                (post, next_rest)
            }
        };

        if post.is_empty() || post.encode_utf16().count() > 2000 {
            return Err(SplitReplyError::Invalid);
        }
        parts.push(post);
        if next_rest.trim().is_empty() {
            return Ok(parts);
        }
        rest = next_rest;
    }
}

// Require a Discord-shaped rejection, never infer rejection from a timeout,
// a header alone or a success body wrapped in a different status.
pub fn retry_ms(raw: &[u8], headers: &ureq::http::HeaderMap) -> Option<u64> {
    let data = crate::turn_stream::decode_json(raw).ok()?;
    if data
        .as_object()?
        .keys()
        .any(|key| !matches!(key.as_str(), "retry_after" | "global" | "message" | "code"))
        || data.get("global").is_some_and(|v| !v.is_boolean())
        || data.get("message").is_some_and(|v| !v.is_string())
        || data.get("code").is_some_and(|v| !v.is_u64())
    {
        return None;
    }
    let mut seconds = data["retry_after"].as_f64()?;
    if seconds <= 0.0 {
        return None;
    }
    let mut values = headers.get_all("retry-after").iter();
    if let Some(header) = values.next() {
        let raw = header.to_str().ok()?;
        if values.next().is_some()
            || !raw
                .split('.')
                .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
        {
            return None;
        }
        seconds = seconds.max(raw.parse::<f64>().ok()?);
    }
    Some((seconds * 1000.0).ceil() as u64)
}

/// Validate a normalized message against an independently pinned route
/// and the expected text. Inspect any nested original and nonce first.
#[cfg(test)]
pub(crate) fn reply_id(ack: Value, root: &Value, answer: &str) -> Option<u64> {
    reply_id_with_flags(ack, root, answer, 0)
}

/// Validate a normalized reply message with explicit expected Discord `flags`
/// (e.g. `4096` for silent intermediate collaboration hops).
#[cfg(test)]
pub(crate) fn reply_id_with_flags(
    ack: Value,
    root: &Value,
    answer: &str,
    expected_flags: u64,
) -> Option<u64> {
    reply_id_with_options(ack, root, answer, expected_flags, &[])
}

/// Validate a normalized reply message with explicit expected Discord `flags`
/// and exact attachment filenames in order.
pub(crate) fn reply_id_with_options(
    mut ack: Value,
    root: &Value,
    answer: &str,
    expected_flags: u64,
    expected_attachments: &[&str],
) -> Option<u64> {
    common_with_attachments(&mut ack, expected_attachments).ok()?;
    let fields = ack.as_object_mut()?;
    if fields
        .remove("guild_id")
        .is_some_and(|g| g != root["guild"])
        || fields.remove("edited_timestamp")? != Value::Null
    {
        return None;
    }
    let reference = fields.get_mut("message_reference")?.as_object_mut()?;
    if reference
        .remove("guild_id")
        .is_some_and(|g| g != root["guild"])
        || reference.remove("type").is_some_and(|t| t != 0)
    {
        return None;
    }
    let id = fields.remove("id")?;
    let n = decimal::<u64>(id.as_str()?)?;
    if n <= decimal::<u64>(root["message"].as_str()?)?
        || ["guild", "channel", "bot", "owner"]
            .iter()
            .any(|key| id == root[*key])
    {
        return None;
    }
    (ack == json!({
        "type":19,"channel_id":root["channel"],"flags":expected_flags,"content":answer,
        "author":{"id":root["bot"],"bot":true},
        "message_reference":{"channel_id":root["channel"],"message_id":root["message"]}
    }))
    .then_some(n)
}

/// Validate a follow-up segment acknowledgement (type 0, no message_reference)
/// whose ID strictly follows `prev_id`.
#[cfg(test)]
pub(crate) fn followup_id(ack: Value, root: &Value, prev_id: u64, answer: &str) -> Option<u64> {
    followup_id_with_flags(ack, root, prev_id, answer, 0)
}

/// Validate a follow-up segment acknowledgement with explicit expected Discord
/// `flags` (e.g. `4096` for silent intermediate collaboration hops).
#[cfg(test)]
pub(crate) fn followup_id_with_flags(
    ack: Value,
    root: &Value,
    prev_id: u64,
    answer: &str,
    expected_flags: u64,
) -> Option<u64> {
    followup_id_with_options(ack, root, prev_id, answer, expected_flags, &[])
}

/// Validate a follow-up segment acknowledgement with explicit expected Discord
/// `flags` and exact attachment filenames in order.
pub(crate) fn followup_id_with_options(
    mut ack: Value,
    root: &Value,
    prev_id: u64,
    answer: &str,
    expected_flags: u64,
    expected_attachments: &[&str],
) -> Option<u64> {
    common_with_attachments(&mut ack, expected_attachments).ok()?;
    let fields = ack.as_object_mut()?;
    if fields
        .remove("guild_id")
        .is_some_and(|g| g != root["guild"])
        || fields.remove("edited_timestamp")? != Value::Null
        || fields.contains_key("message_reference")
    {
        return None;
    }
    let id = fields.remove("id")?;
    let n = decimal::<u64>(id.as_str()?)?;
    if n <= prev_id
        || ["guild", "channel", "bot", "owner"]
            .iter()
            .any(|key| id == root[*key])
    {
        return None;
    }
    (ack == json!({
        "type":0,"channel_id":root["channel"],"flags":expected_flags,"content":answer,
        "author":{"id":root["bot"],"bot":true}
    }))
    .then_some(n)
}

pub(crate) fn retry_ms_from_response(response: &Value) -> Option<u64> {
    let mut headers = ureq::http::HeaderMap::new();
    if let Some(header) = response.get("retry_after") {
        headers.insert("retry-after", header.as_str()?.parse().ok()?);
    }
    let raw = response.get("body")?.as_str()?.as_bytes();
    retry_ms(raw, &headers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_rest_profile_preserves_sender_and_unknown_fields() {
        let mut m = json!({
            "timestamp":"now", "tts":false, "mention_everyone":false,
            "flags":0, "edited_timestamp":null, "attachments":[], "embeds":[],
            "author":{"id":"42","flags":64,"display_name_styles":{"effect":1},
                "banner_color":null,"bot":true,"system":true,"unknown":1}
        });
        let mut changed = m.clone();
        changed["flags"] = json!(64);
        assert!(plain(&mut changed).is_err());
        plain(&mut m).unwrap();
        assert_eq!(
            m["author"],
            json!({"id":"42","bot":true,"system":true,"unknown":1})
        );
    }

    #[test]
    fn split_reply_respects_unicode_boundaries_and_limits() {
        assert_eq!(split_reply("hello\n\r\n").unwrap(), vec!["hello"]);
        assert_eq!(split_reply(&"🪁".repeat(1000)).unwrap().len(), 1);
        for (unit, n) in [("🪁", 1999), ("👩‍💻", 1998), ("e\u{301}", 1999), ("👍🏻", 1998)]
        {
            let prefix = "x".repeat(n);
            let body = format!("{prefix}{unit}end");
            let parts = split_reply(&body).unwrap();
            assert_eq!(parts[0], prefix);
            assert_eq!(parts.concat(), body);
        }
        let crlf_prefix = "x".repeat(1999);
        assert_eq!(
            split_reply(&format!("{crlf_prefix}\r\nend")).unwrap(),
            vec![crlf_prefix, "end".to_string()]
        );
        let body = "甲".repeat(1750) + "\n" + &"乙".repeat(750);
        let parts = split_reply(&body).unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0], "甲".repeat(1750));
        assert_eq!(parts[1], "乙".repeat(750));
        // 12 parts of 2000 fits; 13 parts fails.
        let twelve = "a".repeat(24000);
        assert_eq!(split_reply(&twelve).unwrap().len(), 12);
        assert!(split_reply(&"a".repeat(24001)).is_err());
        assert!(split_reply(&"a".repeat(MAX_REPLY_BYTES + 1)).is_err());
        // Trailing space after 2000 chars is trimmed to match Discord storage.
        let trailing_space = "x".repeat(2000) + " ";
        assert_eq!(
            split_reply(&trailing_space).unwrap(),
            vec!["x".repeat(2000)]
        );
        // Empty, NUL, NO_REPLY, and unsplittable combining marks fail.
        for bad in [
            "".to_string(),
            "   \n".to_string(),
            "NO_REPLY".to_string(),
            " NO_REPLY ".to_string(),
            "a\0b".to_string(),
            "e".to_owned() + &"\u{301}".repeat(2000),
        ] {
            assert!(split_reply(&bad).is_err(), "expected err for {bad:?}");
        }
    }

    #[test]
    fn split_reply_trims_leading_and_trailing_whitespace_on_indented_list_split() {
        assert_eq!(split_reply("\n  hello\t\r\n").unwrap(), vec!["hello"]);

        let indented = "甲".repeat(1750) + "\n   - **子列表项**：" + &"乙".repeat(500);
        let parts = split_reply(&indented).unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0], "甲".repeat(1750));
        assert!(parts[1].starts_with("- **子列表项**："));
        assert_eq!(parts[1], parts[1].trim());

        let mixed = "甲".repeat(1750) + "  \t\n   " + &"乙".repeat(500);
        assert_eq!(
            split_reply(&mixed).unwrap(),
            vec!["甲".repeat(1750), "乙".repeat(500)]
        );
    }

    #[test]
    fn split_reply_strips_leading_and_trailing_newlines_on_every_segment() {
        assert_eq!(split_reply("\r\n\nhello\n\r\n").unwrap(), vec!["hello"]);

        let two = "甲".repeat(1750) + "\n" + &"乙".repeat(750);
        let parts = split_reply(&two).unwrap();
        assert_eq!(parts, vec!["甲".repeat(1750), "乙".repeat(750)]);
        for part in &parts {
            assert!(!part.starts_with(['\r', '\n']));
            assert!(!part.ends_with(['\r', '\n']));
        }

        let three =
            "甲".repeat(1750) + "\n\n\r\n" + &"乙".repeat(1750) + "\n\n" + &"丙".repeat(750);
        let parts = split_reply(&three).unwrap();
        assert_eq!(
            parts,
            vec!["甲".repeat(1750), "乙".repeat(1750), "丙".repeat(750)]
        );
        for part in &parts {
            assert!(!part.starts_with(['\r', '\n']));
            assert!(!part.ends_with(['\r', '\n']));
            assert!(part.encode_utf16().count() <= 2000);
        }

        let crlf_prefix = "x".repeat(1999);
        assert_eq!(
            split_reply(&format!("{crlf_prefix}\r\nend")).unwrap(),
            vec![crlf_prefix, "end".to_string()]
        );
    }

    #[test]
    fn followup_id_validates_type_order_and_absence_of_reference() {
        let root = json!({"guild":"8","channel":"11","bot":"7","owner":"9","message":"21"});
        let ack = json!({
            "id":"25","type":0,"channel_id":"11","guild_id":"8","flags":0,
            "content":"part 2","timestamp":"now","tts":false,
            "mention_everyone":false,"attachments":[],"embeds":[],
            "edited_timestamp":null,"author":{"id":"7","bot":true}
        });
        assert_eq!(followup_id(ack.clone(), &root, 24, "part 2"), Some(25));
        assert_eq!(followup_id(ack.clone(), &root, 25, "part 2"), None);
        assert_eq!(followup_id(ack.clone(), &root, 24, "other"), None);
        let mut with_ref = ack.clone();
        with_ref["message_reference"] = json!({"channel_id":"11","message_id":"21"});
        assert_eq!(followup_id(with_ref, &root, 24, "part 2"), None);
        let mut wrong_type = ack;
        wrong_type["type"] = json!(19);
        assert_eq!(followup_id(wrong_type, &root, 24, "part 2"), None);
        let frame = post_followup(11, "part 2");
        assert_eq!(frame["path"], "/channels/11/messages");
        assert!(frame["body"].get("message_reference").is_none());
    }

    #[test]
    fn followup_nonce_stays_within_discord_25_char_limit() {
        let max_nonce = followup_nonce(u64::MAX, 11);
        assert_eq!(max_nonce, "bb:ffffffffffffffff:11");
        assert!(max_nonce.len() <= 25);
        assert_eq!(followup_nonce(21, 1), "bb:15:1");
        assert_eq!(followup_nonce(42, 1), "bb:2a:1");
        let real_scale = followup_nonce(1_585_874_693_154_545_666, 1);
        assert!(real_scale.len() <= 25);
        assert!(real_scale.bytes().all(|b| b.is_ascii_graphic()));
        assert_ne!(
            followup_nonce(1_585_874_693_154_545_666, 1),
            followup_nonce(1_585_874_693_154_545_666, 2)
        );
        let max_home = home_segment_nonce(u64::MAX, 11);
        assert_eq!(max_home, "bb:h:ffffffffffffffff:11");
        assert!(max_home.len() <= 25);
        assert_ne!(home_segment_nonce(21, 0), home_segment_nonce(21, 1));
        let max_home_trace = home_trace_nonce(u64::MAX);
        assert_eq!(max_home_trace, "bb:hp:ffffffffffffffff");
        assert!(max_home_trace.len() <= 25);
    }

    #[test]
    fn post_collab_allows_single_bot_mention_and_silent_flags() {
        let req = post_collab(11, 21, "please check", true, Some(77));
        assert_eq!(req["body"]["flags"], 4096);
        assert_eq!(
            req["body"]["allowed_mentions"],
            json!({"parse":[], "users":["77"], "replied_user":false})
        );
        let stripped = post_collab(11, 21, "cap reached", false, None);
        assert_eq!(stripped["body"]["flags"], 0);
        assert_eq!(
            stripped["body"]["allowed_mentions"],
            json!({"parse":[], "replied_user":false})
        );
        let zero = post_collab(11, 21, "cap reached", false, Some(0));
        assert!(zero["body"]["allowed_mentions"].get("users").is_none());

        let root = json!({"guild":"8","channel":"11","bot":"7","owner":"9","message":"21"});
        let ack = json!({
            "id":"25","type":19,"channel_id":"11","guild_id":"8","flags":4096,
            "content":"please check","timestamp":"now","tts":false,
            "mention_everyone":false,"attachments":[],"embeds":[],
            "edited_timestamp":null,"author":{"id":"7","bot":true},
            "message_reference":{"channel_id":"11","message_id":"21"}
        });
        assert_eq!(reply_id(ack.clone(), &root, "please check"), None);
        assert_eq!(
            reply_id_with_flags(ack.clone(), &root, "please check", 4096),
            Some(25)
        );
        assert_eq!(reply_id_with_flags(ack, &root, "please check", 0), None);

        let fu_quiet = post_followup_quiet(11, "part 2", true);
        assert_eq!(fu_quiet["body"]["flags"], 4096);
        assert_eq!(
            fu_quiet["body"]["allowed_mentions"],
            json!({"parse":[], "replied_user":false})
        );
        assert_eq!(
            post_followup_quiet(11, "part 2", false),
            post_followup(11, "part 2")
        );

        let fu_ack = json!({
            "id":"26","type":0,"channel_id":"11","guild_id":"8","flags":4096,
            "content":"part 2","timestamp":"now","tts":false,
            "mention_everyone":false,"attachments":[],"embeds":[],
            "edited_timestamp":null,"author":{"id":"7","bot":true}
        });
        assert_eq!(followup_id(fu_ack.clone(), &root, 25, "part 2"), None);
        assert_eq!(
            followup_id_with_flags(fu_ack.clone(), &root, 25, "part 2", 4096),
            Some(26)
        );
        assert_eq!(followup_id_with_flags(fu_ack, &root, 25, "part 2", 0), None);
    }

    #[test]
    fn split_reply_owned_closes_and_reopens_fenced_code_blocks_across_boundary() {
        let prefix = "甲".repeat(1900);
        let json_block = "```json\n{\n  \"a\": 1,\n  \"b\": 2,\n  \"c\": 3,\n  \"d\": 4,\n  \"e\": 5,\n  \"f\": 6,\n  \"g\": 7,\n  \"h\": 8,\n  \"i\": 9,\n  \"j\": 10,\n  \"k\": 11,\n  \"l\": 12\n}\n```";
        let body = format!("{prefix}\n{json_block}");
        let parts = split_reply_owned(&body).unwrap();
        assert_eq!(parts.len(), 2);
        for part in &parts {
            assert_eq!(part, part.trim());
            assert!(part.encode_utf16().count() <= 2000);
        }
        assert!(parts[0].ends_with("\n```"));
        assert!(parts[1].starts_with("```json\n"));
        assert!(parts[1].ends_with("\n```"));
        assert!(parts[1].contains("  \"l\": 12"));

        let tilde_prefix = "乙".repeat(1930);
        let tilde_block = "~~~rust\nfn main() {\n    let v = vec![1, 2, 3, 4];\n    println!(\"{v:?}\");\n    let w = v.len();\n    println!(\"{w}\");\n}\n~~~";
        let tilde_parts = split_reply_owned(&format!("{tilde_prefix}\n{tilde_block}")).unwrap();
        assert_eq!(tilde_parts.len(), 2);
        assert!(tilde_parts[0].ends_with("\n~~~"));
        assert!(tilde_parts[1].starts_with("~~~rust\n"));
        assert!(tilde_parts[1].ends_with("\n~~~"));
    }

    #[test]
    fn receipt_options_validate_combined_flags_and_attachments() {
        let root = json!({"guild":"8","channel":"11","bot":"7","owner":"9","message":"21"});
        let flags = FLAG_SUPPRESS_NOTIFICATIONS | FLAG_SUPPRESS_EMBEDS;
        assert_eq!(flags, 4100);
        let reply_ack = json!({
            "id":"25","type":19,"channel_id":"11","guild_id":"8","flags":flags,
            "content":"with file","timestamp":"now","tts":false,
            "mention_everyone":false,
            "attachments":[{"id":"90","filename":"snippet-1.json"}],
            "embeds":[],
            "edited_timestamp":null,"author":{"id":"7","bot":true},
            "message_reference":{"channel_id":"11","message_id":"21"}
        });
        assert_eq!(
            reply_id_with_options(
                reply_ack.clone(),
                &root,
                "with file",
                flags,
                &["snippet-1.json"]
            ),
            Some(25)
        );
        assert_eq!(
            reply_id_with_options(reply_ack.clone(), &root, "with file", flags, &[]),
            None
        );
        assert_eq!(
            reply_id_with_options(
                reply_ack.clone(),
                &root,
                "with file",
                flags,
                &["other.json"]
            ),
            None
        );
        assert_eq!(
            reply_id_with_options(
                reply_ack,
                &root,
                "with file",
                FLAG_SUPPRESS_EMBEDS,
                &["snippet-1.json"]
            ),
            None
        );

        let fu_ack = json!({
            "id":"26","type":0,"channel_id":"11","guild_id":"8","flags":FLAG_SUPPRESS_EMBEDS,
            "content":"home file","timestamp":"now","tts":false,
            "mention_everyone":false,
            "attachments":[{"id":"91","filename":"snippet-1.rs"}],
            "embeds":[],
            "edited_timestamp":null,"author":{"id":"7","bot":true}
        });
        assert_eq!(
            followup_id_with_options(
                fu_ack.clone(),
                &root,
                25,
                "home file",
                FLAG_SUPPRESS_EMBEDS,
                &["snippet-1.rs"],
            ),
            Some(26)
        );
        assert_eq!(
            followup_id_with_options(fu_ack, &root, 25, "home file", 0, &["snippet-1.rs"]),
            None
        );
    }

    #[test]
    fn post_with_options_and_collab_enforce_replied_user_and_first_limit() {
        let l1 = post_with_options(11, 21, "hi", 0, true);
        assert_eq!(
            l1["body"]["allowed_mentions"],
            json!({"parse": [], "replied_user": true})
        );
        // SUPPRESS_NOTIFICATIONS forces replied_user=false so L3 never leaks a badge.
        let l3 = post_with_options(11, 21, "quiet", FLAG_SUPPRESS_NOTIFICATIONS, true);
        assert_eq!(
            l3["body"]["allowed_mentions"],
            json!({"parse": [], "replied_user": false})
        );
        let collab_human = post_collab_with_options(11, 21, "ok", 0, Some(77), true);
        assert_eq!(
            collab_human["body"]["allowed_mentions"],
            json!({"parse": [], "users": ["77"], "replied_user": true})
        );
        let collab_silent =
            post_collab_with_options(11, 21, "ok", FLAG_SUPPRESS_NOTIFICATIONS, Some(77), true);
        assert_eq!(
            collab_silent["body"]["allowed_mentions"],
            json!({"parse": [], "users": ["77"], "replied_user": false})
        );

        let long = "a".repeat(1995);
        let parts = split_reply_owned_with_first_limit(&long, 1980).unwrap();
        assert_eq!(parts.len(), 2);
        assert!(parts[0].encode_utf16().count() <= 1980);
    }

    #[test]
    fn split_reply_typed_distinguishes_empty_no_reply_oversize_and_invalid() {
        assert_eq!(split_reply_typed(""), Err(SplitReplyError::Empty));
        assert_eq!(split_reply_typed("   \n "), Err(SplitReplyError::Empty));
        assert_eq!(split_reply_typed("NO_REPLY"), Err(SplitReplyError::NoReply));
        assert_eq!(
            split_reply_typed(" NO_REPLY "),
            Err(SplitReplyError::NoReply)
        );
        assert_eq!(split_reply_typed("a\0b"), Err(SplitReplyError::Invalid));
        let too_many_bytes = "x".repeat(MAX_REPLY_BYTES + 1);
        assert_eq!(
            split_reply_typed(&too_many_bytes),
            Err(SplitReplyError::Oversize)
        );
        let too_many_parts = std::iter::repeat_n("word ".repeat(390), MAX_REPLY_PARTS + 2)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(too_many_parts.len() <= MAX_REPLY_BYTES);
        assert_eq!(
            split_reply_typed(&too_many_parts),
            Err(SplitReplyError::Oversize)
        );
        let unsplittable = format!("a{}", "\u{0301}".repeat(2100));
        assert_eq!(
            split_reply_typed(&unsplittable),
            Err(SplitReplyError::Invalid)
        );
        assert_eq!(SplitReplyError::Empty.as_code(), "empty_reply");
        assert_eq!(SplitReplyError::NoReply.as_code(), "no_reply");
        assert_eq!(SplitReplyError::Oversize.as_code(), "oversize");
        assert_eq!(SplitReplyError::Invalid.as_code(), "invalid_reply");
    }
}
