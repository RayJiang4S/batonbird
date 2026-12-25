//! Private channel metadata comparison only. No authorization or I/O.
use crate::{discord_projection, turn_stream::decode_json};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    expected: Expected,
    channel: Channel,
    message: Message,
    codex: Observed,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Route {
    account: String,
    workspace: String,
    session: String,
    plan: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Expected {
    guild: String,
    channel: String,
    owner: String,
    bot: String,
    message: String,
    route: Route,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Channel {
    guild: String,
    id: String,
    kind: u8,
    private: bool,
    permissions: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Message {
    channel: String,
    id: String,
    author: String,
    kind: u8,
    bot: bool,
    webhook: bool,
    edited: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Observed {
    route: Route,
    provider: String,
    budget: bool,
    stable: bool,
}

fn decimal(value: &str) -> Option<u64> {
    value
        .parse::<u64>()
        .ok()
        .filter(|n| *n != 0 && n.to_string() == value)
}

pub fn check_snapshot(data: &[u8]) -> Option<()> {
    let snapshot: Snapshot = serde_json::from_value(decode_json(data).ok()?).ok()?;
    let Snapshot {
        expected: p,
        channel: c,
        message: m,
        codex: x,
    } = snapshot;
    check_metadata(&p, &c, &m, &x)
}

fn check_metadata(p: &Expected, c: &Channel, m: &Message, x: &Observed) -> Option<()> {
    matches_route(p, c, x)?;
    (m.channel == c.id
        && m.id == p.message
        && m.author == p.owner
        && m.kind == 0
        && !m.bot
        && !m.webhook
        && !m.edited)
        .then_some(())
}

fn matches_route(p: &Expected, c: &Channel, x: &Observed) -> Option<()> {
    let mut ids = std::collections::BTreeSet::new();
    for id in [&p.guild, &p.channel, &p.owner, &p.bot, &p.message] {
        if !ids.insert(decimal(id)?) {
            return None;
        }
    }
    for v in [&p.route.account, &p.route.workspace, &p.route.session] {
        if v.len() != 64
            || !v
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return None;
        }
    }
    const ACCESS: u64 = (1 << 10) | (1 << 11) | (1 << 16);
    (p.guild == c.guild
        && p.channel == c.id
        && c.kind == 0
        && c.private
        && decimal(&c.permissions)? & ACCESS == ACCESS
        && matches!(p.route.plan.as_str(), "pro" | "plus")
        && x.provider == "openai"
        && x.budget
        && x.stable
        && x.route == p.route)
        .then_some(())
}

/// Shared by the authorized ingress and the read-only installation check.
/// Text equivalence alone is never an authorization to execute.
pub(crate) fn owner_text(
    mut message: Value,
    guild: &str,
    channel: &str,
    owner: &str,
    original: &str,
) -> Option<String> {
    discord_projection::plain(&mut message).ok()?;
    let fields = message.as_object_mut()?;
    if fields.remove("guild_id").is_some_and(|g| g != guild) {
        return None;
    }
    let content = fields.remove("content")?;
    let body = content.as_str()?;
    if body.trim().is_empty() || body.contains('\0') || body.encode_utf16().count() > 2000 {
        return None;
    }
    // Exact residual object excludes webhooks, references, alternate
    // authors and transport-specific extensions such as attachments.
    if message
        != json!({"id":original,"channel_id":channel,"type":0,
            "author":{"id":owner,"bot":false},"attachments":[]})
    {
        return None;
    }
    Some(body.to_owned())
}

/// Verify an owner message that may be a plain message (type 0), a reply
/// (type 19), and/or carry attachments (including empty text with attachments).
pub(crate) fn owner_rich_matches(
    message: &Value,
    guild: &str,
    channel: &str,
    owner: &str,
    original: &str,
    expected_content: &str,
) -> bool {
    rich_message_matches(
        message,
        guild,
        channel,
        owner,
        original,
        expected_content,
        false,
    )
}

/// Verify an authorized peer-bot message (plain type 0 or reply type 19,
/// with optional attachments) strictly requiring `author.bot == true`.
pub(crate) fn peer_bot_rich_matches(
    message: &Value,
    guild: &str,
    channel: &str,
    bot_sender: &str,
    original: &str,
    expected_content: &str,
) -> bool {
    rich_message_matches(
        message,
        guild,
        channel,
        bot_sender,
        original,
        expected_content,
        true,
    )
}

fn rich_message_matches(
    message: &Value,
    guild: &str,
    channel: &str,
    sender: &str,
    original: &str,
    expected_content: &str,
    sender_is_bot: bool,
) -> bool {
    let msg_type = message["type"].as_u64();
    let is_reply = msg_type == Some(19);
    let is_plain = msg_type == Some(0);
    if !is_plain && !is_reply {
        return false;
    }
    let author_bot_ok = if sender_is_bot {
        message["author"]["bot"] == true
    } else {
        !message["author"].get("bot").is_some_and(|b| b != false)
    };
    if message["id"] != original
        || message["channel_id"] != channel
        || message.get("guild_id").is_some_and(|g| g != guild)
        || message["author"]["id"] != sender
        || !author_bot_ok
        || message.get("webhook_id").is_some()
        || message.get("edited_timestamp") != Some(&Value::Null)
        || message["tts"] != false
        || message["mention_everyone"] != false
        || message["content"].as_str() != Some(expected_content)
        || !message["attachments"].is_array()
    {
        return false;
    }
    if is_reply {
        let Some(ref_obj) = message.get("message_reference").and_then(Value::as_object) else {
            return false;
        };
        if ref_obj.get("channel_id").is_some_and(|c| c != channel)
            || ref_obj.get("guild_id").is_some_and(|g| g != guild)
            || ref_obj
                .get("message_id")
                .and_then(Value::as_str)
                .and_then(decimal)
                .is_none()
        {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod rich_tests {
    use super::*;

    fn base_msg() -> Value {
        json!({
            "id":"21","channel_id":"11","guild_id":"8","type":0,"content":"hello",
            "author":{"id":"9"},"edited_timestamp":null,"tts":false,
            "mention_everyone":false,"attachments":[]
        })
    }

    #[test]
    fn owner_rich_matches_plain_reply_and_attachment_only() {
        assert!(owner_rich_matches(
            &base_msg(),
            "8",
            "11",
            "9",
            "21",
            "hello"
        ));
        let mut reply = base_msg();
        reply["type"] = json!(19);
        reply["message_reference"] = json!({"channel_id":"11","message_id":"20"});
        assert!(owner_rich_matches(&reply, "8", "11", "9", "21", "hello"));
        let mut att = base_msg();
        att["content"] = json!("");
        att["attachments"] = json!([{"id":"99","filename":"img.png"}]);
        assert!(owner_rich_matches(&att, "8", "11", "9", "21", ""));
        // Rejections.
        for (k, v) in [
            ("author", json!({"id":"9","bot":true})),
            ("author", json!({"id":"10"})),
            ("webhook_id", json!("55")),
            ("edited_timestamp", json!("2026-01-01T00:00:00Z")),
            ("guild_id", json!("99")),
            ("channel_id", json!("99")),
            ("content", json!("tampered")),
            ("type", json!(19)),
        ] {
            let mut bad = base_msg();
            bad[k] = v;
            assert!(!owner_rich_matches(&bad, "8", "11", "9", "21", "hello"));
        }
    }
}
