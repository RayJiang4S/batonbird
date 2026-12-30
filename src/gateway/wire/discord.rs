//! Direct Discord transport shared by the channel readers. No runtime URL,
//! proxy, token file, or redirect. The caller owns the exclusive reader lease.
use super::{Incoming, Transport, connect, hello, receive, remaining, set_deadline};
use crate::multi_gateway::{BotGateway, PollOutcome};
use std::{
    io::{self, Read, Write},
    time::Instant,
};
use tungstenite::WebSocket;
use ureq::http::HeaderValue;

/// End after HELLO. No bot credentials, IDENTIFY, RESUME or dispatches.
pub fn probe(deadline: Instant) -> io::Result<u64> {
    let mut socket = connect(deadline)?;
    let interval = greet(&mut socket, deadline)?;
    let _ = socket.close(None);
    Ok(interval)
}

fn greet<S: Read + Write>(ws: &mut WebSocket<S>, deadline: Instant) -> io::Result<u64> {
    loop {
        remaining(deadline)?;
        if let Incoming::Payload(frame) = receive(ws)? {
            return hello(&frame);
        }
    }
}

pub struct Reader {
    gateway: BotGateway<Transport>,
}

fn permitted<S>(
    deadline: Instant,
    verify: &mut impl FnMut(Instant) -> io::Result<bool>,
    open: impl FnOnce(Instant) -> io::Result<S>,
) -> io::Result<S> {
    remaining(deadline)?;
    if !verify(deadline)? {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    remaining(deadline)?;
    open(deadline)
}

impl Reader {
    /// Recheck the grant before connecting and immediately before IDENTIFY.
    pub fn open(
        bot: u64,
        auth: &HeaderValue,
        deadline: Instant,
        mut verify: impl FnMut(Instant) -> io::Result<bool>,
    ) -> io::Result<Self> {
        if bot == 0 || !auth.is_sensitive() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let ws = permitted(deadline, &mut verify, connect)?;
        let gateway = BotGateway::open(ws, set_deadline, bot, auth, deadline, verify)?
            .ok_or(io::ErrorKind::PermissionDenied)?;
        Ok(Self { gateway })
    }

    /// One bounded poll. Drop this reader on any error. Route and authorize
    /// each returned event separately before starting work.
    pub fn poll(
        &mut self,
        deadline: Instant,
        verify: impl FnMut(Instant) -> io::Result<bool>,
    ) -> io::Result<PollOutcome> {
        self.gateway
            .poll_guarded(deadline, |end| connect(end).map(Some), verify)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    #[cfg(unix)]
    use tungstenite::{Message, protocol::Role};
    #[cfg(unix)]
    #[test]
    fn hello_only_never_identifies() {
        use std::os::unix::net::UnixStream;
        let future = Instant::now() + Duration::from_secs(2);
        for (msg, ok) in [
            (r#"{"op":10,"d":{"heartbeat_interval":41250}}"#, true),
            (r#"{"op":0,"t":"READY","d":{}}"#, false),
            (
                r#"{"op":0,"op":10,"d":{"heartbeat_interval":41250}}"#,
                false,
            ),
        ] {
            let (a, mut b) = UnixStream::pair().unwrap();
            a.set_read_timeout(Some(Duration::from_millis(500)))
                .unwrap();
            let mut client = WebSocket::from_raw_socket(a, Role::Client, None);
            let mut server = WebSocket::from_raw_socket(&mut b, Role::Server, None);
            server.send(Message::text(msg)).unwrap();
            assert_eq!(greet(&mut client, future).ok(), ok.then_some(41250));
            b.set_nonblocking(true).unwrap();
            assert_eq!(
                b.read(&mut [0u8; 1]).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
        }
    }
    #[test]
    fn no_socket_without_active_lease() {
        let end = Instant::now() + Duration::from_secs(2);
        assert_eq!(
            permitted::<()>(end, &mut |_| Ok(false), |_| panic!())
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert!(permitted::<()>(Instant::now(), &mut |_| panic!(), |_| panic!()).is_err());
    }
}

use crate::{
    discord_projection::{
        FLAG_SUPPRESS_NOTIFICATIONS, followup_id_with_options, post, post_followup_with_flags,
        post_reply_with_mentions, post_with_options, reply_id_with_options,
    },
    presentation::CodeAttachment,
    preview::DiscordPreview,
    private_root::shadow::{owner_rich_matches, owner_text, peer_bot_rich_matches},
    turn_stream::decode_json,
};
use serde_json::{Value, json};
use std::num::NonZeroU64;

/// Trusted, independently captured inbound event. For one already claimed
/// plain reply only. A missing receipt must leave the reservation held.
pub struct ReservedReply<'a> {
    pub bot: NonZeroU64,
    pub guild: NonZeroU64,
    pub channel: NonZeroU64,
    pub sender: NonZeroU64,
    pub original: NonZeroU64,
    pub question: &'a str,
    pub answer: &'a str,
}

fn is_trace_card_row(row: &Value, original: &str) -> bool {
    let flags = row["flags"].as_u64().unwrap_or(0);
    if (flags & crate::components_v2::FLAG_IS_COMPONENTS_V2) != 0 {
        return true;
    }
    row["nonce"]
        .as_str()
        .is_some_and(|n| n == format!("bb:p:{original}"))
}

impl ReservedReply<'_> {
    /// Validate the router's complete outbound frame and the current input,
    /// then ask the lease holder to recheck membership immediately before POST.
    /// Never auto-retry. Return only the projection consumed by the ingress.
    pub fn deliver(
        self,
        api: &DiscordPreview,
        frame: &Value,
        authorized: impl Fn() -> bool,
    ) -> Option<Value> {
        self.deliver_checked(api, frame, authorized).ok()
    }

    /// As above, with non-content diagnostics for the operator journal.
    pub fn deliver_checked(
        self,
        api: &DiscordPreview,
        frame: &Value,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        self.deliver_inner(api, frame, authorized, false)
    }

    /// Deliver the first reply to a plain, reply (type 19), or attachment-bearing
    /// owner message with the same nonce and single-readback guarantees.
    pub fn deliver_rich_checked(
        self,
        api: &DiscordPreview,
        frame: &Value,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        self.deliver_inner(api, frame, authorized, true)
    }

    /// Deliver the first reply to a plain, reply (type 19), or attachment-bearing
    /// owner message with explicit Discord `flags` and optional text attachments.
    pub fn deliver_rich_with_options(
        self,
        api: &DiscordPreview,
        frame: &Value,
        flags: u64,
        attachments: &[CodeAttachment],
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        self.deliver_rich_with_ping(api, frame, flags, false, attachments, authorized)
    }

    /// Deliver the first reply with explicit Discord `flags`, optional
    /// `replied_user` mention ping (forced `false` under `SUPPRESS_NOTIFICATIONS`),
    /// and optional text attachments.
    #[allow(clippy::too_many_arguments)]
    pub fn deliver_rich_with_ping(
        self,
        api: &DiscordPreview,
        frame: &Value,
        flags: u64,
        notify_replied_user: bool,
        attachments: &[CodeAttachment],
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let ch = self.channel.get();
        let id = self.original.get();
        let effective_ping = notify_replied_user && (flags & FLAG_SUPPRESS_NOTIFICATIONS == 0);
        let mut request = post_with_options(ch, id, self.answer, flags, effective_ping);
        if id <= ch
            || !api.matches(&json!({"bot":self.bot.to_string()}))
            || frame != &json!({"bot":self.bot.get(),"request":request})
            || !self.verify_input_mode(api, true, false)
            || !authorized()
        {
            return Err("preflight");
        }
        request["body"]["nonce"] = json!(format!("bb:r:{id}"));
        request["body"]["enforce_nonce"] = json!(true);
        let expected_names: Vec<&str> = attachments.iter().map(|a| a.filename.as_str()).collect();
        let raw = api.final_reply_with_ping(ch, id, flags, effective_ping, attachments, &request);
        if let Some(ack) = raw
            .as_deref()
            .and_then(|data| self.project_mode(data, true, false, flags, &expected_names))
        {
            return Ok(ack);
        }
        let body = raw.as_deref().and_then(|bytes| decode_json(bytes).ok());
        let known = match body.as_ref().and_then(|v| v.get("id")) {
            None => None,
            Some(val) => Some(
                val.as_str()
                    .and_then(|s| s.parse::<NonZeroU64>().ok())
                    .filter(|v| v.get() > id && val == &v.to_string())
                    .ok_or("invalid_reply_id")?,
            ),
        };
        self.reconcile_mode(api, known, authorized, true, false, flags, &expected_names)
    }

    /// Deliver the first reply inside a `PrivateCollab` surface to either the
    /// owner or an authorized peer bot, allowing at most one peer mention and
    /// optional silent delivery (`flags: 4096`).
    pub fn deliver_collab_checked(
        self,
        api: &DiscordPreview,
        frame: &Value,
        sender_is_bot: bool,
        quiet: bool,
        mention_bot: Option<u64>,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let flags = if quiet {
            FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        };
        self.deliver_collab_with_options(
            api,
            frame,
            sender_is_bot,
            flags,
            mention_bot,
            &[],
            authorized,
        )
    }

    /// Deliver the first reply inside a `PrivateCollab` surface with explicit
    /// Discord `flags`, at most one peer mention, and optional text attachments.
    #[allow(clippy::too_many_arguments)]
    pub fn deliver_collab_with_options(
        self,
        api: &DiscordPreview,
        frame: &Value,
        sender_is_bot: bool,
        flags: u64,
        mention_bot: Option<u64>,
        attachments: &[CodeAttachment],
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        self.deliver_collab_with_ping(
            api,
            frame,
            sender_is_bot,
            flags,
            mention_bot,
            false,
            attachments,
            authorized,
        )
    }

    /// Deliver the first reply inside a `PrivateCollab` surface with explicit
    /// Discord `flags`, optional single peer mention, optional `replied_user`
    /// ping (only for non-bot human senders without `SUPPRESS_NOTIFICATIONS`),
    /// and optional text attachments.
    #[allow(clippy::too_many_arguments)]
    pub fn deliver_collab_with_ping(
        self,
        api: &DiscordPreview,
        frame: &Value,
        sender_is_bot: bool,
        flags: u64,
        mention_bot: Option<u64>,
        notify_replied_user: bool,
        attachments: &[CodeAttachment],
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let single = mention_bot.filter(|b| *b != 0);
        self.deliver_with_mentions_and_ping(
            api,
            frame,
            sender_is_bot,
            flags,
            single.as_slice(),
            notify_replied_user,
            attachments,
            authorized,
        )
    }

    /// Deliver a reply with explicit Discord `flags`, deduplicated
    /// `allowed_mentions.users` (capped at 10, `parse: []`), optional
    /// `replied_user` ping (only for non-bot human senders without
    /// `SUPPRESS_NOTIFICATIONS`), and optional text attachments.
    #[allow(clippy::too_many_arguments)]
    pub fn deliver_with_mentions_and_ping(
        self,
        api: &DiscordPreview,
        frame: &Value,
        sender_is_bot: bool,
        flags: u64,
        mention_users: &[u64],
        notify_replied_user: bool,
        attachments: &[CodeAttachment],
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let ch = self.channel.get();
        let id = self.original.get();
        let effective_ping =
            notify_replied_user && !sender_is_bot && (flags & FLAG_SUPPRESS_NOTIFICATIONS == 0);
        let mut request =
            post_reply_with_mentions(ch, id, self.answer, flags, mention_users, effective_ping);
        if id <= ch
            || !api.matches(&json!({"bot":self.bot.to_string()}))
            || frame != &json!({"bot":self.bot.get(),"request":request})
            || !self.verify_input_mode(api, true, sender_is_bot)
            || !authorized()
        {
            return Err("preflight");
        }
        request["body"]["nonce"] = json!(format!("bb:r:{id}"));
        request["body"]["enforce_nonce"] = json!(true);
        let expected_names: Vec<&str> = attachments.iter().map(|a| a.filename.as_str()).collect();
        let raw = api.final_reply_with_mentions(
            ch,
            id,
            flags,
            mention_users,
            effective_ping,
            attachments,
            &request,
        );
        if let Some(ack) = raw
            .as_deref()
            .and_then(|data| self.project_mode(data, true, sender_is_bot, flags, &expected_names))
        {
            return Ok(ack);
        }
        let body = raw.as_deref().and_then(|bytes| decode_json(bytes).ok());
        let known = match body.as_ref().and_then(|v| v.get("id")) {
            None => None,
            Some(val) => Some(
                val.as_str()
                    .and_then(|s| s.parse::<NonZeroU64>().ok())
                    .filter(|v| v.get() > id && val == &v.to_string())
                    .ok_or("invalid_reply_id")?,
            ),
        };
        self.reconcile_mode(
            api,
            known,
            authorized,
            true,
            sender_is_bot,
            flags,
            &expected_names,
        )
    }

    fn verify_input_mode(&self, api: &DiscordPreview, rich: bool, sender_is_bot: bool) -> bool {
        if sender_is_bot {
            api.check_peer_rich_input(
                self.guild,
                self.channel,
                self.sender,
                self.original,
                self.question,
            )
        } else if rich {
            api.check_rich_input(
                self.guild,
                self.channel,
                self.sender,
                self.original,
                self.question,
            )
        } else {
            api.check_input(
                self.guild,
                self.channel,
                self.sender,
                self.original,
                self.question,
            )
        }
    }

    fn deliver_inner(
        self,
        api: &DiscordPreview,
        frame: &Value,
        authorized: impl Fn() -> bool,
        rich: bool,
    ) -> Result<Value, &'static str> {
        let ch = self.channel.get();
        let id = self.original.get();
        let mut request = post(ch, id, self.answer, false);
        if id <= ch
            || !api.matches(&json!({"bot":self.bot.to_string()}))
            || frame != &json!({"bot":self.bot.get(),"request":request})
            || !self.verify_input_mode(api, rich, false)
            || !authorized()
        {
            return Err("preflight");
        }
        request["body"]["nonce"] = json!(format!("bb:r:{id}"));
        request["body"]["enforce_nonce"] = json!(true);
        let raw = api.final_reply(ch, id, &request);
        if let Some(ack) = raw
            .as_deref()
            .and_then(|data| self.project_mode(data, rich, false, 0, &[]))
        {
            return Ok(ack);
        }
        let body = raw.as_deref().and_then(|bytes| decode_json(bytes).ok());
        let known = match body.as_ref().and_then(|v| v.get("id")) {
            None => None,
            Some(val) => Some(
                val.as_str()
                    .and_then(|s| s.parse::<NonZeroU64>().ok())
                    .filter(|v| v.get() > id && val == &v.to_string())
                    .ok_or("invalid_reply_id")?,
            ),
        };
        self.reconcile_mode(api, known, authorized, rich, false, 0, &[])
    }

    /// Never repeats a POST or launches a worker. A known acknowledgement ID
    /// takes precedence over a busy or stale channel history. A contradictory
    /// ID cannot fall back to another message. Require the original pair.
    pub fn reconcile(
        &self,
        api: &DiscordPreview,
        known: Option<NonZeroU64>,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        self.reconcile_mode(api, known, authorized, false, false, 0, &[])
    }

    pub fn reconcile_rich(
        &self,
        api: &DiscordPreview,
        known: Option<NonZeroU64>,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        self.reconcile_mode(api, known, authorized, true, false, 0, &[])
    }

    #[allow(clippy::too_many_arguments)]
    fn reconcile_mode(
        &self,
        api: &DiscordPreview,
        known: Option<NonZeroU64>,
        authorized: impl Fn() -> bool,
        rich: bool,
        sender_is_bot: bool,
        expected_flags: u64,
        expected_attachments: &[&str],
    ) -> Result<Value, &'static str> {
        use std::time::Duration;
        let id = self.original.get();
        let ch = self.channel.get();
        if id <= ch
            || !api.matches(&json!({"bot":self.bot.to_string()}))
            || known.is_some_and(|k| k.get() <= id)
        {
            return Err("receipt_route");
        }
        let original = id.to_string();
        let bot = self.bot.to_string();
        for pass in 0..2 {
            if pass == 1 {
                let delay = api
                    .blocked_until()
                    .map(|end| end.saturating_duration_since(Instant::now()))
                    .unwrap_or_default();
                if delay > Duration::from_secs(5) {
                    return Err("receipt_rate_limited");
                }
                std::thread::sleep(delay.max(Duration::from_millis(850)));
            }
            if !authorized() {
                return Err("receipt_authority");
            }
            if !self.verify_input_mode(api, rich, sender_is_bot) {
                return Err("receipt_original");
            }
            let page = match known {
                Some(reply) => api
                    .incoming(
                        ch,
                        reply.get(),
                        Instant::now() + Duration::from_secs(10),
                        false,
                    )
                    .map(|row| json!([row])),
                None => api.gateway_after(ch, id),
            };
            let Some(page) = page else {
                if pass == 0 {
                    continue;
                }
                return Err("receipt_transport");
            };
            let rows = page.as_array().ok_or("receipt_shape")?;
            if rows.len() >= 10 {
                return Err("receipt_page_full");
            }
            let has_pair = rows.iter().any(|row| {
                row["author"]["id"] == bot
                    && row["message_reference"]["message_id"] == original
                    && !is_trace_card_row(row, &original)
            });
            if !has_pair && known.is_none() && pass == 0 {
                continue;
            }
            if !has_pair {
                return Err("receipt_no_pair");
            }
            let hint = known.map(|v| json!(v.to_string()));
            let mut ack = self
                .readback_mode(
                    &page,
                    hint.as_ref(),
                    rich,
                    sender_is_bot,
                    expected_flags,
                    expected_attachments,
                )
                .ok_or_else(|| {
                    if rows.iter().any(|r| {
                        r["author"]["id"] == bot
                            && r["message_reference"]["message_id"] == original
                            && !is_trace_card_row(r, &original)
                            && r["content"] != self.answer
                    }) {
                        "receipt_content"
                    } else {
                        "receipt_evidence"
                    }
                })?;
            if !authorized() {
                return Err("receipt_authority");
            }
            ack["readback"] = json!(true);
            ack["method"] = json!(if known.is_some() { "by_id" } else { "page" });
            return Ok(ack);
        }
        Err("receipt_missing")
    }
    fn readback(&self, page: &Value, hint: Option<&Value>) -> Option<Value> {
        self.readback_mode(page, hint, false, false, 0, &[])
    }
    fn readback_mode(
        &self,
        page: &Value,
        hint: Option<&Value>,
        rich: bool,
        sender_is_bot: bool,
        expected_flags: u64,
        expected_attachments: &[&str],
    ) -> Option<Value> {
        let rows = page.as_array()?;
        if rows.len() >= 10 {
            return None;
        }
        let mut found = None;
        let orig_str = self.original.to_string();
        for row in rows {
            if row["author"]["id"] != self.bot.to_string()
                || row["message_reference"]["message_id"] != orig_str
                || is_trace_card_row(row, &orig_str)
            {
                continue;
            }
            if found.is_some()
                || !row["referenced_message"].is_object()
                || hint.is_some_and(|id| id != &row["id"])
            {
                return None;
            }
            found = Some(self.project_mode(
                &serde_json::to_vec(row).ok()?,
                rich,
                sender_is_bot,
                expected_flags,
                expected_attachments,
            )?);
        }
        found
    }

    /// Inspect only. This does not authorize a delivery or retry.
    pub fn verified_id(&self, raw: &[u8]) -> Option<NonZeroU64> {
        self.project(raw)?["receipt"]["id"].as_str()?.parse().ok()
    }
    /// Offline inspection of a bounded reply page. Cannot post or reopen a turn.
    pub fn readback_id(&self, page: &Value) -> Option<NonZeroU64> {
        self.readback(page, None)?["receipt"]["id"]
            .as_str()?
            .parse()
            .ok()
    }
    fn project(&self, raw: &[u8]) -> Option<Value> {
        self.project_mode(raw, false, false, 0, &[])
    }
    fn project_mode(
        &self,
        raw: &[u8],
        rich: bool,
        sender_is_bot: bool,
        expected_flags: u64,
        expected_attachments: &[&str],
    ) -> Option<Value> {
        let mut ack = decode_json(raw).ok()?;
        let root = json!({"guild":self.guild.to_string(),"channel":self.channel.to_string(),"owner":self.sender.to_string(),"message":self.original.to_string(),"bot":self.bot.to_string()});
        if ack
            .get("nonce")
            .is_some_and(|v| v != &format!("bb:r:{}", self.original))
        {
            return None;
        }
        if let Some(origin) = ack.as_object_mut()?.remove("referenced_message") {
            let valid = if sender_is_bot {
                peer_bot_rich_matches(
                    &origin,
                    &self.guild.to_string(),
                    &self.channel.to_string(),
                    &self.sender.to_string(),
                    &self.original.to_string(),
                    self.question,
                )
            } else if rich {
                owner_rich_matches(
                    &origin,
                    &self.guild.to_string(),
                    &self.channel.to_string(),
                    &self.sender.to_string(),
                    &self.original.to_string(),
                    self.question,
                )
            } else {
                owner_text(
                    origin,
                    &self.guild.to_string(),
                    &self.channel.to_string(),
                    &self.sender.to_string(),
                    &self.original.to_string(),
                )
                .as_deref()
                    == Some(self.question)
            };
            if !valid {
                return None;
            }
        }
        let reply = reply_id_with_options(
            ack,
            &root,
            self.answer,
            expected_flags,
            expected_attachments,
        )?;
        Some(
            json!({"status":200,"receipt":{"id":reply.to_string(),"channel_id":root["channel"],"author":{"id":root["bot"],"bot":true},"content":self.answer,"message_reference":{"channel_id":root["channel"],"message_id":root["message"]}}}),
        )
    }
}

/// Follow-up segment (`part_index >= 1`) of a multipart reply. Posts without a
/// `message_reference`, using a compact nonce `bb:<hex_original>:<part_index>` (`<= 22` chars)
/// and reconciling strictly by ID or bounded page after `prev_reply` without retrying POST.
pub struct ReservedFollowup<'a> {
    pub bot: NonZeroU64,
    pub guild: NonZeroU64,
    pub channel: NonZeroU64,
    pub sender: NonZeroU64,
    pub original: NonZeroU64,
    pub prev_reply: NonZeroU64,
    pub part_index: usize,
    pub question: &'a str,
    pub answer: &'a str,
}

impl ReservedFollowup<'_> {
    fn nonce(&self) -> String {
        crate::discord_projection::followup_nonce(self.original.get(), self.part_index)
    }

    pub fn deliver_checked(
        &self,
        api: &DiscordPreview,
        frame: &Value,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        self.deliver_collab_checked(api, frame, false, false, authorized)
    }

    pub fn deliver_collab_checked(
        &self,
        api: &DiscordPreview,
        frame: &Value,
        sender_is_bot: bool,
        quiet: bool,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let flags = if quiet {
            FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        };
        self.deliver_with_flags(api, frame, sender_is_bot, flags, authorized)
    }

    /// Deliver a follow-up segment with explicit Discord `flags` (e.g. `4`,
    /// `4096`, `4100`) and strict no-retry reconciliation.
    pub fn deliver_with_flags(
        &self,
        api: &DiscordPreview,
        frame: &Value,
        sender_is_bot: bool,
        flags: u64,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let ch = self.channel.get();
        let id = self.original.get();
        let mut request = post_followup_with_flags(ch, self.answer, flags);
        let input_ok = if sender_is_bot {
            api.check_peer_rich_input(
                self.guild,
                self.channel,
                self.sender,
                self.original,
                self.question,
            )
        } else {
            api.check_rich_input(
                self.guild,
                self.channel,
                self.sender,
                self.original,
                self.question,
            )
        };
        if id <= ch
            || self.part_index == 0
            || self.prev_reply <= self.original
            || !api.matches(&json!({"bot":self.bot.to_string()}))
            || frame != &json!({"bot":self.bot.get(),"request":request})
            || !input_ok
            || !authorized()
        {
            return Err("preflight");
        }
        request["body"]["nonce"] = json!(self.nonce());
        request["body"]["enforce_nonce"] = json!(true);
        let raw = api.final_followup_flags(ch, id, self.part_index, flags, &request);
        if let Some(ack) = raw
            .as_deref()
            .and_then(|bytes| self.project_mode(bytes, flags))
        {
            return Ok(ack);
        }
        let body = raw.as_deref().and_then(|bytes| decode_json(bytes).ok());
        let known = match body.as_ref().and_then(|v| v.get("id")) {
            None => None,
            Some(val) => Some(
                val.as_str()
                    .and_then(|s| s.parse::<NonZeroU64>().ok())
                    .filter(|v| v.get() > self.prev_reply.get() && val == &v.to_string())
                    .ok_or("invalid_reply_id")?,
            ),
        };
        self.reconcile_mode(api, known, sender_is_bot, flags, authorized)
    }

    pub fn reconcile(
        &self,
        api: &DiscordPreview,
        known: Option<NonZeroU64>,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        self.reconcile_mode(api, known, false, 0, authorized)
    }

    fn reconcile_mode(
        &self,
        api: &DiscordPreview,
        known: Option<NonZeroU64>,
        sender_is_bot: bool,
        expected_flags: u64,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        use std::time::Duration;
        let ch = self.channel.get();
        let prev = self.prev_reply.get();
        if self.original.get() <= ch
            || self.part_index == 0
            || self.prev_reply <= self.original
            || !api.matches(&json!({"bot":self.bot.to_string()}))
            || known.is_some_and(|k| k.get() <= prev)
        {
            return Err("receipt_route");
        }
        let bot = self.bot.to_string();
        let expected_nonce = self.nonce();
        for pass in 0..2 {
            if pass == 1 {
                let delay = api
                    .blocked_until()
                    .map(|end| end.saturating_duration_since(Instant::now()))
                    .unwrap_or_default();
                if delay > Duration::from_secs(5) {
                    return Err("receipt_rate_limited");
                }
                std::thread::sleep(delay.max(Duration::from_millis(850)));
            }
            if !authorized() {
                return Err("receipt_authority");
            }
            let input_ok = if sender_is_bot {
                api.check_peer_rich_input(
                    self.guild,
                    self.channel,
                    self.sender,
                    self.original,
                    self.question,
                )
            } else {
                api.check_rich_input(
                    self.guild,
                    self.channel,
                    self.sender,
                    self.original,
                    self.question,
                )
            };
            if !input_ok {
                return Err("receipt_original");
            }
            let page = match known {
                Some(reply) => api
                    .incoming(
                        ch,
                        reply.get(),
                        Instant::now() + Duration::from_secs(10),
                        false,
                    )
                    .map(|row| json!([row])),
                None => api.gateway_after(ch, prev),
            };
            let Some(page) = page else {
                if pass == 0 {
                    continue;
                }
                return Err("receipt_transport");
            };
            let rows = page.as_array().ok_or("receipt_shape")?;
            if rows.len() >= 10 {
                return Err("receipt_page_full");
            }
            let hint = known.map(|v| json!(v.to_string()));
            let has_match = rows.iter().any(|row| {
                row["author"]["id"] == bot
                    && row.get("message_reference").is_none()
                    && (row.get("nonce") == Some(&json!(expected_nonce))
                        || (row.get("nonce").is_none() && row["content"] == self.answer))
            });
            if !has_match && known.is_none() && pass == 0 {
                continue;
            }
            if !has_match {
                return Err("receipt_no_pair");
            }
            let mut ack = self
                .readback_mode(&page, hint.as_ref(), expected_flags)
                .ok_or("receipt_evidence")?;
            if !authorized() {
                return Err("receipt_authority");
            }
            ack["readback"] = json!(true);
            ack["method"] = json!(if known.is_some() { "by_id" } else { "page" });
            return Ok(ack);
        }
        Err("receipt_missing")
    }

    fn readback_mode(
        &self,
        page: &Value,
        hint: Option<&Value>,
        expected_flags: u64,
    ) -> Option<Value> {
        let rows = page.as_array()?;
        if rows.len() >= 10 {
            return None;
        }
        let bot = self.bot.to_string();
        let expected_nonce = self.nonce();
        let mut found = None;
        for row in rows {
            if row["author"]["id"] != bot || row.get("message_reference").is_some() {
                continue;
            }
            let nonce_matches = row.get("nonce") == Some(&json!(expected_nonce));
            let content_matches = row.get("nonce").is_none() && row["content"] == self.answer;
            if !nonce_matches && !content_matches {
                continue;
            }
            if found.is_some() || hint.is_some_and(|id| id != &row["id"]) {
                return None;
            }
            found = Some(self.project_mode(&serde_json::to_vec(row).ok()?, expected_flags)?);
        }
        found
    }

    fn project_mode(&self, raw: &[u8], expected_flags: u64) -> Option<Value> {
        let ack = decode_json(raw).ok()?;
        let root = json!({"guild":self.guild.to_string(),"channel":self.channel.to_string(),"owner":self.sender.to_string(),"message":self.original.to_string(),"bot":self.bot.to_string()});
        if ack.get("nonce").is_some_and(|v| v != &self.nonce()) {
            return None;
        }
        let reply = followup_id_with_options(
            ack,
            &root,
            self.prev_reply.get(),
            self.answer,
            expected_flags,
            &[],
        )?;
        Some(json!({
            "status":200,
            "receipt":{
                "id":reply.to_string(),
                "channel_id":root["channel"],
                "author":{"id":root["bot"],"bot":true},
                "content":self.answer
            }
        }))
    }
}

/// Cross-channel delivery segment posted into the bot's home channel
/// (`home_channel`) for a turn triggered inside a separate bridge channel
/// (`source_channel`). Uses `home_segment_nonce(original, part_index)` and
/// verifies the original message inside `source_channel` without retrying POST.
pub struct ReservedHomeSegment<'a> {
    pub bot: NonZeroU64,
    pub guild: NonZeroU64,
    pub source_channel: NonZeroU64,
    pub home_channel: NonZeroU64,
    pub sender: NonZeroU64,
    pub original: NonZeroU64,
    pub after_id: NonZeroU64,
    pub part_index: usize,
    pub question: &'a str,
    pub answer: &'a str,
}

impl ReservedHomeSegment<'_> {
    fn nonce(&self) -> String {
        crate::discord_projection::home_segment_nonce(self.original.get(), self.part_index)
    }

    pub fn deliver_checked(
        &self,
        api: &DiscordPreview,
        frame: &Value,
        sender_is_bot: bool,
        quiet: bool,
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let flags = if quiet {
            FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        };
        self.deliver_with_options(api, frame, sender_is_bot, flags, &[], authorized)
    }

    /// Deliver a standalone home-channel segment with explicit Discord `flags`
    /// and optional native text attachments (`multipart/form-data`).
    pub fn deliver_with_options(
        &self,
        api: &DiscordPreview,
        frame: &Value,
        sender_is_bot: bool,
        flags: u64,
        attachments: &[CodeAttachment],
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let src_ch = self.source_channel.get();
        let home_ch = self.home_channel.get();
        let id = self.original.get();
        let mut request = post_followup_with_flags(home_ch, self.answer, flags);
        let input_ok = if sender_is_bot {
            api.check_peer_rich_input(
                self.guild,
                self.source_channel,
                self.sender,
                self.original,
                self.question,
            )
        } else {
            api.check_rich_input(
                self.guild,
                self.source_channel,
                self.sender,
                self.original,
                self.question,
            )
        };
        if src_ch == home_ch
            || id <= src_ch
            || self.after_id < self.original
            || !api.matches(&json!({"bot":self.bot.to_string()}))
            || frame != &json!({"bot":self.bot.get(),"request":request})
            || !input_ok
            || !authorized()
        {
            return Err("preflight");
        }
        request["body"]["nonce"] = json!(self.nonce());
        request["body"]["enforce_nonce"] = json!(true);
        let expected_names: Vec<&str> = attachments.iter().map(|a| a.filename.as_str()).collect();
        let raw = api.final_home_segment_with_options(
            home_ch,
            id,
            self.part_index,
            flags,
            attachments,
            &request,
        );
        if let Some(ack) = raw
            .as_deref()
            .and_then(|bytes| self.project_mode(bytes, flags, &expected_names))
        {
            return Ok(ack);
        }
        let body = raw.as_deref().and_then(|bytes| decode_json(bytes).ok());
        let known = match body.as_ref().and_then(|v| v.get("id")) {
            None => None,
            Some(val) => Some(
                val.as_str()
                    .and_then(|s| s.parse::<NonZeroU64>().ok())
                    .filter(|v| v.get() > self.after_id.get() && val == &v.to_string())
                    .ok_or("invalid_reply_id")?,
            ),
        };
        self.reconcile_mode(
            api,
            known,
            sender_is_bot,
            flags,
            &expected_names,
            authorized,
        )
    }

    fn reconcile_mode(
        &self,
        api: &DiscordPreview,
        known: Option<NonZeroU64>,
        sender_is_bot: bool,
        expected_flags: u64,
        expected_attachments: &[&str],
        authorized: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        use std::time::Duration;
        let home_ch = self.home_channel.get();
        let after = self.after_id.get();
        if self.source_channel == self.home_channel
            || self.original.get() <= self.source_channel.get()
            || self.after_id < self.original
            || !api.matches(&json!({"bot":self.bot.to_string()}))
            || known.is_some_and(|k| k.get() <= after)
        {
            return Err("receipt_route");
        }
        let bot = self.bot.to_string();
        let expected_nonce = self.nonce();
        for pass in 0..2 {
            if pass == 1 {
                let delay = api
                    .blocked_until()
                    .map(|end| end.saturating_duration_since(Instant::now()))
                    .unwrap_or_default();
                if delay > Duration::from_secs(5) {
                    return Err("receipt_rate_limited");
                }
                std::thread::sleep(delay.max(Duration::from_millis(850)));
            }
            if !authorized() {
                return Err("receipt_authority");
            }
            let input_ok = if sender_is_bot {
                api.check_peer_rich_input(
                    self.guild,
                    self.source_channel,
                    self.sender,
                    self.original,
                    self.question,
                )
            } else {
                api.check_rich_input(
                    self.guild,
                    self.source_channel,
                    self.sender,
                    self.original,
                    self.question,
                )
            };
            if !input_ok {
                return Err("receipt_original");
            }
            let page = match known {
                Some(reply) => api
                    .incoming(
                        home_ch,
                        reply.get(),
                        Instant::now() + Duration::from_secs(10),
                        false,
                    )
                    .map(|row| json!([row])),
                None => api.gateway_after(home_ch, after),
            };
            let Some(page) = page else {
                if pass == 0 {
                    continue;
                }
                return Err("receipt_transport");
            };
            let rows = page.as_array().ok_or("receipt_shape")?;
            if rows.len() >= 10 {
                return Err("receipt_page_full");
            }
            let hint = known.map(|v| json!(v.to_string()));
            let has_match = rows.iter().any(|row| {
                row["author"]["id"] == bot
                    && row.get("message_reference").is_none()
                    && (row.get("nonce") == Some(&json!(expected_nonce))
                        || (row.get("nonce").is_none() && row["content"] == self.answer))
            });
            if !has_match && known.is_none() && pass == 0 {
                continue;
            }
            if !has_match {
                return Err("receipt_no_pair");
            }
            let mut ack = self
                .readback_mode(&page, hint.as_ref(), expected_flags, expected_attachments)
                .ok_or("receipt_evidence")?;
            if !authorized() {
                return Err("receipt_authority");
            }
            ack["readback"] = json!(true);
            ack["method"] = json!(if known.is_some() { "by_id" } else { "page" });
            return Ok(ack);
        }
        Err("receipt_missing")
    }

    fn readback_mode(
        &self,
        page: &Value,
        hint: Option<&Value>,
        expected_flags: u64,
        expected_attachments: &[&str],
    ) -> Option<Value> {
        let rows = page.as_array()?;
        if rows.len() >= 10 {
            return None;
        }
        let bot = self.bot.to_string();
        let expected_nonce = self.nonce();
        let mut found = None;
        for row in rows {
            if row["author"]["id"] != bot || row.get("message_reference").is_some() {
                continue;
            }
            let nonce_matches = row.get("nonce") == Some(&json!(expected_nonce));
            let content_matches = row.get("nonce").is_none() && row["content"] == self.answer;
            if !nonce_matches && !content_matches {
                continue;
            }
            if found.is_some() || hint.is_some_and(|id| id != &row["id"]) {
                return None;
            }
            found = Some(self.project_mode(
                &serde_json::to_vec(row).ok()?,
                expected_flags,
                expected_attachments,
            )?);
        }
        found
    }

    fn project_mode(
        &self,
        raw: &[u8],
        expected_flags: u64,
        expected_attachments: &[&str],
    ) -> Option<Value> {
        let ack = decode_json(raw).ok()?;
        let root = json!({
            "guild": self.guild.to_string(),
            "channel": self.home_channel.to_string(),
            "owner": self.sender.to_string(),
            "message": self.original.to_string(),
            "bot": self.bot.to_string()
        });
        if ack.get("nonce").is_some_and(|v| v != &self.nonce()) {
            return None;
        }
        let reply = followup_id_with_options(
            ack,
            &root,
            self.after_id.get(),
            self.answer,
            expected_flags,
            expected_attachments,
        )?;
        Some(json!({
            "status": 200,
            "receipt": {
                "id": reply.to_string(),
                "channel_id": root["channel"],
                "author": {"id": root["bot"], "bot": true},
                "content": self.answer
            }
        }))
    }
}

#[cfg(test)]
mod receipts {
    use super::*;
    use crate::{
        discord_projection::{post_collab, post_followup, post_followup_quiet},
        preview::PreviewHttp,
    };
    use std::sync::{Arc, Mutex};
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };
    fn target() -> ReservedReply<'static> {
        let num = |v| NonZeroU64::new(v).unwrap();
        ReservedReply {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(9),
            original: num(21),
            question: "question",
            answer: "a\nb",
        }
    }
    fn input() -> Value {
        json!({"channel_id":"11","id":"21","content":"question","author":{"id":"9"},"type":0,"timestamp":"now","tts":false,"mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,"flags":0})
    }
    fn receipt() -> Value {
        json!({"channel_id":"11","id":"23","author":{"id":"7","bot":true},"content":"a\nb","type":19,"flags":0,"timestamp":"now","tts":false,"mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,"message_reference":{"channel_id":"11","message_id":"21"},"referenced_message":input(),"nonce":"bb:r:21"})
    }
    struct Echo(Arc<Mutex<Vec<String>>>, bool);
    impl Middleware for Echo {
        fn handle(
            &self,
            request: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            let path = request.uri().path().to_string();
            self.0.lock().unwrap().push(path.clone());
            let reply = match path.as_str() {
                "/api/v10/users/@me" => json!({"id":"7","bot":true}),
                "/api/v10/channels/11/messages/21" => input(),
                "/api/v10/channels/11/messages/23" => {
                    assert_eq!(request.method(), "GET");
                    receipt()
                }
                "/api/v10/channels/11/messages/25" => {
                    let mut row = receipt();
                    row["id"] = json!("25");
                    if self
                        .0
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|v| v.ends_with("/25"))
                        .count()
                        == 1
                    {
                        return Ok(Response::builder()
                            .status(404)
                            .body(Body::builder().data(vec![]))?);
                    }
                    row
                }
                "/api/v10/channels/11/messages/24" => {
                    let mut row = receipt();
                    row["id"] = json!("24");
                    row["content"] = json!("different");
                    row
                }
                "/api/v10/channels/11/messages" if request.method() == "GET" => {
                    assert!(self.1);
                    assert_eq!(request.uri().query(), Some("after=21&limit=10"));
                    json!([receipt()])
                }
                "/api/v10/channels/11/messages" => {
                    assert_eq!(request.method(), "POST");
                    let mut bytes = vec![];
                    request.into_body().into_reader().read_to_end(&mut bytes)?;
                    let body = decode_json(&bytes).unwrap();
                    assert_eq!(body["nonce"], "bb:r:21");
                    assert_eq!(body["enforce_nonce"], true);
                    assert_eq!(body["content"], "a\nb");
                    if self.1 {
                        json!({"id":"23"})
                    } else {
                        receipt()
                    }
                }
                _ => panic!(),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(reply.to_string().into_bytes()))?)
        }
    }
    #[test]
    fn router_post_only_after_fresh_input_and_authority() {
        let log = Arc::new(Mutex::new(vec![]));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(Echo(log.clone(), false)),
            target().bot,
            |_| false,
        )
        .unwrap();
        let frame = json!({"bot":7,"request":post(11,21,"a\nb",false)});
        let mut fake = frame.clone();
        fake["request"]["body"]["allowed_mentions"]["parse"] = json!(["everyone"]);
        assert!(target().deliver(&api, &fake, || panic!()).is_none());
        assert!(target().deliver(&api, &frame, || false).is_none());
        let got = target().deliver(&api, &frame, || true).unwrap();
        assert_eq!(got["receipt"]["id"], "23");
        assert_eq!(got["receipt"]["content"], "a\nb");
        assert_eq!(log.lock().unwrap().len(), 4);
    }
    #[test]
    fn ambiguous_post_rechecks_once_without_retry() {
        use std::cell::Cell;
        for revoke in [false, true] {
            let log = Arc::new(Mutex::new(vec![]));
            let api = DiscordPreview::connect(
                PreviewHttp::fixture(Echo(log.clone(), true)),
                target().bot,
                |_| false,
            )
            .unwrap();
            let frame = json!({"bot":7,"request":post(11,21,"a\nb",false)});
            let calls = Cell::new(0);
            let answer = target().deliver(&api, &frame, || {
                calls.set(calls.get() + 1);
                !revoke || calls.get() == 1
            });
            if revoke {
                assert!(answer.is_none())
            } else {
                let ack = answer.unwrap();
                assert_eq!(ack["readback"], true);
                assert_eq!(ack["method"], "by_id");
                assert_eq!(
                    log.lock().unwrap().last().unwrap(),
                    "/api/v10/channels/11/messages/23"
                );
                assert_eq!(ack["receipt"]["id"], "23");
            }
            assert_eq!(log.lock().unwrap().len(), if revoke { 3 } else { 5 });
        }
    }
    #[test]
    fn delayed_visibility_only_repeats_the_read() {
        let log = Arc::new(Mutex::new(vec![]));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(Echo(log.clone(), true)),
            target().bot,
            |_| false,
        )
        .unwrap();
        let ack = target()
            .reconcile(&api, NonZeroU64::new(25), || true)
            .unwrap();
        assert_eq!(ack["receipt"]["id"], "25");
        let requests = log.lock().unwrap();
        assert_eq!(requests.iter().filter(|v| v.ends_with("/25")).count(), 2);
        assert!(!requests.iter().any(|v| v.ends_with("/messages")));
    }
    #[test]
    fn targeted_read_does_not_use_another_reply_or_a_stale_grant() {
        let log = Arc::new(Mutex::new(vec![]));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(Echo(log.clone(), true)),
            target().bot,
            |_| false,
        )
        .unwrap();
        assert_eq!(
            target().reconcile(&api, NonZeroU64::new(20), || true),
            Err("receipt_route")
        );
        assert_eq!(
            target().reconcile(&api, NonZeroU64::new(24), || true),
            Err("receipt_content")
        );
        let count = std::cell::Cell::new(0);
        assert_eq!(
            target().reconcile(&api, NonZeroU64::new(23), || {
                count.set(count.get() + 1);
                count.get() == 1
            }),
            Err("receipt_authority")
        );
        assert!(!log.lock().unwrap().iter().any(|s| s.ends_with("/messages")));
        assert_eq!(
            target().reconcile(&api, None, || true).unwrap()["method"],
            "page"
        );
    }
    #[test]
    fn readback_requires_a_unique_unmodified_pair() {
        let r = receipt();
        let page = json!([r]);
        assert_eq!(target().readback_id(&page).unwrap().get(), 23);
        assert!(target().readback(&page, Some(&json!("25"))).is_none());
        assert!(target().readback_id(&json!([r, r])).is_none());
        assert!(target().readback_id(&json!([])).is_none());
        let mut full = vec![Value::Null; 10];
        full[0] = r.clone();
        assert!(target().readback_id(&Value::Array(full)).is_none());
        for k in [
            "/author/id",
            "/content",
            "/referenced_message",
            "/referenced_message/author/id",
            "/message_reference/message_id",
            "/nonce",
            "/channel_id",
            "/edited_timestamp",
        ] {
            let mut bad = r.clone();
            *bad.pointer_mut(k).unwrap() = json!("bad");
            assert!(target().readback_id(&json!([bad])).is_none());
        }
    }
    #[test]
    fn reconcile_skips_live_v2_trace_cards() {
        struct PageFixture(Value);
        impl Middleware for PageFixture {
            fn handle(
                &self,
                request: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let path = request.uri().path().to_string();
                let body = match path.as_str() {
                    "/api/v10/users/@me" => json!({"id":"7","bot":true}),
                    "/api/v10/channels/11/messages/21" => input(),
                    "/api/v10/channels/11/messages" => self.0.clone(),
                    _ => json!({}),
                };
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(serde_json::to_vec(&body).unwrap()))?)
            }
        }
        let v2_card = json!({
            "channel_id": "11",
            "id": "22",
            "author": {"id": "7", "bot": true},
            "content": "",
            "type": 19,
            "flags": crate::components_v2::FLAGS_V2_SILENT,
            "timestamp": "now",
            "tts": false,
            "mention_everyone": false,
            "attachments": [],
            "embeds": [],
            "edited_timestamp": null,
            "message_reference": {"channel_id": "11", "message_id": "21"},
            "referenced_message": input(),
            "nonce": "bb:p:21"
        });
        // (a) V2 trace card + matching real reply -> reconciles cleanly to Ok(ack).
        let api_both = DiscordPreview::connect(
            PreviewHttp::fixture(PageFixture(json!([v2_card, receipt()]))),
            target().bot,
            |_| false,
        )
        .unwrap();
        let ack = target().reconcile(&api_both, None, || true).unwrap();
        assert_eq!(ack["receipt"]["id"], "23");
        assert_eq!(ack["method"], "page");

        // (b) V2 trace card alone (reply never landed) -> receipt_no_pair, never receipt_content.
        let api_only_card = DiscordPreview::connect(
            PreviewHttp::fixture(PageFixture(json!([v2_card]))),
            target().bot,
            |_| false,
        )
        .unwrap();
        assert_eq!(
            target().reconcile(&api_only_card, None, || true),
            Err("receipt_no_pair")
        );
    }
    #[test]
    fn rest_reply_profile_fields_do_not_change_authority() {
        let mut row = receipt();
        for who in ["/author", "/referenced_message/author"] {
            let a = row.pointer_mut(who).unwrap();
            a["flags"] = json!(0);
            a["banner_color"] = Value::Null;
            a["display_name_styles"] = json!({"effect":1});
        }
        let accepted = |v: &Value| {
            target()
                .verified_id(v.to_string().as_bytes())
                .map(NonZeroU64::get)
        };
        assert_eq!(accepted(&row), Some(23));
        for (field, val) in [
            ("/flags", json!(64)),
            ("/author/bot", json!(false)),
            ("/author/id", json!("8")),
            ("/referenced_message/author/id", json!("8")),
        ] {
            let mut v = row.clone();
            *v.pointer_mut(field).unwrap() = val;
            assert_eq!(accepted(&v), None);
        }
        row["author"]["system"] = json!(true);
        assert_eq!(accepted(&row), None);
    }
    #[test]
    fn wrong_author_anchor_nonce_or_content_never_confirms() {
        for key in [
            "/author/id",
            "/message_reference/message_id",
            "/nonce",
            "/content",
            "/referenced_message/content",
            "/channel_id",
        ] {
            let mut bad = receipt();
            *bad.pointer_mut(key).unwrap() = json!("999");
            assert!(target().project(bad.to_string().as_bytes()).is_none());
        }
        assert!(target().project(br#"{"id":"23","id":"23"}"#).is_none());
    }

    struct RichFollowupEcho(Arc<Mutex<Vec<String>>>, bool, bool);
    impl Middleware for RichFollowupEcho {
        fn handle(
            &self,
            request: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            let path = request.uri().path().to_string();
            let method = request.method().to_string();
            self.0.lock().unwrap().push(format!("{method} {path}"));
            let rich_orig = json!({
                "channel_id":"11","id":"21","content":"question","author":{"id":"9"},
                "type":19,"timestamp":"now","tts":false,"mention_everyone":false,
                "attachments":[{"id":"77","filename":"a.png"}],"embeds":[],
                "edited_timestamp":null,"flags":0,
                "message_reference":{"channel_id":"11","message_id":"20"}
            });
            let first_reply = json!({
                "channel_id":"11","id":"23","author":{"id":"7","bot":true},"content":"part 1",
                "type":19,"flags":0,"timestamp":"now","tts":false,"mention_everyone":false,
                "attachments":[],"embeds":[],"edited_timestamp":null,
                "message_reference":{"channel_id":"11","message_id":"21"},
                "referenced_message":rich_orig,"nonce":"bb:r:21"
            });
            let second_reply = json!({
                "channel_id":"11","id":"24","author":{"id":"7","bot":true},"content":"part 2",
                "type":0,"flags":0,"timestamp":"now","tts":false,"mention_everyone":false,
                "attachments":[],"embeds":[],"edited_timestamp":null,"nonce":"bb:15:1"
            });
            let reply = match (method.as_str(), path.as_str()) {
                ("GET", "/api/v10/users/@me") => json!({"id":"7","bot":true}),
                ("GET", "/api/v10/channels/11/messages/21") => rich_orig,
                ("GET", "/api/v10/channels/11/messages/24") => second_reply,
                ("GET", "/api/v10/channels/11/messages") => {
                    assert_eq!(request.uri().query(), Some("after=23&limit=10"));
                    json!([second_reply])
                }
                ("POST", "/api/v10/channels/11/messages") => {
                    let mut bytes = vec![];
                    request.into_body().into_reader().read_to_end(&mut bytes)?;
                    let body = decode_json(&bytes).unwrap();
                    if body["nonce"] == "bb:r:21" {
                        first_reply
                    } else if self.1 {
                        json!({"id":"24"})
                    } else if self.2 {
                        json!({})
                    } else {
                        second_reply
                    }
                }
                _ => panic!("unexpected {method} {path}"),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(reply.to_string().into_bytes()))?)
        }
    }

    #[test]
    fn rich_first_reply_and_followup_receipt_and_readback() {
        let num = |v| NonZeroU64::new(v).unwrap();
        let log1 = Arc::new(Mutex::new(vec![]));
        let api1 = DiscordPreview::connect(
            PreviewHttp::fixture(RichFollowupEcho(log1.clone(), false, false)),
            num(7),
            |_| false,
        )
        .unwrap();
        let first = ReservedReply {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(9),
            original: num(21),
            question: "question",
            answer: "part 1",
        };
        let frame1 = json!({"bot":7,"request":post(11,21,"part 1",false)});
        let ack1 = first.deliver_rich_checked(&api1, &frame1, || true).unwrap();
        assert_eq!(ack1["receipt"]["id"], "23");

        let fu = ReservedFollowup {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(9),
            original: num(21),
            prev_reply: num(23),
            part_index: 1,
            question: "question",
            answer: "part 2",
        };
        let frame2 = json!({"bot":7,"request":post_followup(11,"part 2")});
        let ack2 = fu.deliver_checked(&api1, &frame2, || true).unwrap();
        assert_eq!(ack2["receipt"]["id"], "24");

        // Ambiguous with ID -> by_id readback.
        let log2 = Arc::new(Mutex::new(vec![]));
        let api2 = DiscordPreview::connect(
            PreviewHttp::fixture(RichFollowupEcho(log2.clone(), true, false)),
            num(7),
            |_| false,
        )
        .unwrap();
        let ack_by_id = fu.deliver_checked(&api2, &frame2, || true).unwrap();
        assert_eq!(ack_by_id["readback"], true);
        assert_eq!(ack_by_id["method"], "by_id");

        // Ambiguous without ID -> page readback.
        let log3 = Arc::new(Mutex::new(vec![]));
        let api3 = DiscordPreview::connect(
            PreviewHttp::fixture(RichFollowupEcho(log3.clone(), false, true)),
            num(7),
            |_| false,
        )
        .unwrap();
        let ack_by_page = fu.deliver_checked(&api3, &frame2, || true).unwrap();
        assert_eq!(ack_by_page["readback"], true);
        assert_eq!(ack_by_page["method"], "page");
        // Verify revoked authority stops before returning.
        let calls = std::cell::Cell::new(0);
        assert_eq!(
            fu.reconcile(&api2, NonZeroU64::new(24), || {
                calls.set(calls.get() + 1);
                calls.get() == 1
            }),
            Err("receipt_authority")
        );
    }

    struct CollabSilentEcho {
        ambiguous_followup: bool,
    }
    impl Middleware for CollabSilentEcho {
        fn handle(
            &self,
            request: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            use std::io::Read;
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            let peer_orig = json!({
                "id":"21","channel_id":"11","guild_id":"8","type":0,"content":"<@7> check",
                "author":{"id":"77","bot":true},"timestamp":"now","tts":false,
                "mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,"flags":0
            });
            let first_reply = json!({
                "id":"23","channel_id":"11","guild_id":"8","type":19,"content":"<@77> [协作 1/3]\npart 1",
                "author":{"id":"7","bot":true},"timestamp":"now","tts":false,
                "mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,
                "flags":4096,"nonce":"bb:r:21",
                "message_reference":{"channel_id":"11","message_id":"21"},
                "referenced_message":peer_orig.clone()
            });
            let second_reply = json!({
                "id":"24","channel_id":"11","guild_id":"8","type":0,"content":"part 2",
                "author":{"id":"7","bot":true},"timestamp":"now","tts":false,
                "mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,
                "flags":4096,"nonce":"bb:15:1"
            });
            let reply = match (method.as_str(), path.as_str()) {
                ("GET", "/api/v10/users/@me") => json!({"id":"7","bot":true}),
                ("GET", "/api/v10/channels/11/messages/21") => peer_orig,
                ("GET", "/api/v10/channels/11/messages/24") => second_reply,
                ("POST", "/api/v10/channels/11/messages") => {
                    let mut bytes = vec![];
                    request.into_body().into_reader().read_to_end(&mut bytes)?;
                    let body = decode_json(&bytes).unwrap();
                    assert_eq!(body["flags"], 4096);
                    if body["nonce"] == "bb:r:21" {
                        assert_eq!(
                            body["allowed_mentions"],
                            json!({"parse":[], "users":["77"], "replied_user":false})
                        );
                        first_reply
                    } else {
                        assert_eq!(
                            body["allowed_mentions"],
                            json!({"parse":[], "replied_user":false})
                        );
                        if self.ambiguous_followup {
                            json!({"id":"24"})
                        } else {
                            second_reply
                        }
                    }
                }
                _ => panic!("unexpected {method} {path}"),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(reply.to_string().into_bytes()))?)
        }
    }

    #[test]
    fn collab_silent_reply_and_followup_accept_flags_4096_and_peer_sender() {
        let num = |v| NonZeroU64::new(v).unwrap();
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(CollabSilentEcho {
                ambiguous_followup: false,
            }),
            num(7),
            |_| false,
        )
        .unwrap();
        let first = ReservedReply {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(77),
            original: num(21),
            question: "<@7> check",
            answer: "<@77> [协作 1/3]\npart 1",
        };
        let frame1 = json!({
            "bot": 7,
            "request": post_collab(11, 21, "<@77> [协作 1/3]\npart 1", true, Some(77))
        });
        let ack1 = first
            .deliver_collab_checked(&api, &frame1, true, true, Some(77), || true)
            .unwrap();
        assert_eq!(ack1["receipt"]["id"], "23");

        let fu = ReservedFollowup {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(77),
            original: num(21),
            prev_reply: num(23),
            part_index: 1,
            question: "<@7> check",
            answer: "part 2",
        };
        let frame2 = json!({
            "bot": 7,
            "request": post_followup_quiet(11, "part 2", true)
        });
        let ack2 = fu
            .deliver_collab_checked(&api, &frame2, true, true, || true)
            .unwrap();
        assert_eq!(ack2["receipt"]["id"], "24");

        // Ambiguous follow-up with ID reconciles via by_id with flags=4096 and peer sender.
        let api_rec = DiscordPreview::connect(
            PreviewHttp::fixture(CollabSilentEcho {
                ambiguous_followup: true,
            }),
            num(7),
            |_| false,
        )
        .unwrap();
        let ack_rec = fu
            .deliver_collab_checked(&api_rec, &frame2, true, true, || true)
            .unwrap();
        assert_eq!(ack_rec["readback"], true);
        assert_eq!(ack_rec["method"], "by_id");
    }

    struct HomeSegmentEcho {
        ambiguous_second: bool,
        flags: u64,
    }

    impl Middleware for HomeSegmentEcho {
        fn handle(
            &self,
            request: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            use std::io::Read;
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            let peer_orig = json!({
                "id":"21","channel_id":"11","guild_id":"8","type":0,"content":"<@7> task",
                "author":{"id":"77","bot":true},"timestamp":"now","tts":false,
                "mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,"flags":0
            });
            let seg0 = json!({
                "id":"30","channel_id":"12","guild_id":"8","type":0,"content":"home part 1",
                "author":{"id":"7","bot":true},"timestamp":"now","tts":false,
                "mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,
                "flags":self.flags,"nonce":"bb:h:15:0"
            });
            let seg1 = json!({
                "id":"31","channel_id":"12","guild_id":"8","type":0,"content":"home part 2",
                "author":{"id":"7","bot":true},"timestamp":"now","tts":false,
                "mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,
                "flags":self.flags,"nonce":"bb:h:15:1"
            });
            let reply = match (method.as_str(), path.as_str()) {
                ("GET", "/api/v10/users/@me") => json!({"id":"7","bot":true}),
                ("GET", "/api/v10/channels/11/messages/21") => peer_orig,
                ("GET", "/api/v10/channels/12/messages/31") => seg1,
                ("POST", "/api/v10/channels/12/messages") => {
                    let mut bytes = vec![];
                    request.into_body().into_reader().read_to_end(&mut bytes)?;
                    let body = decode_json(&bytes).unwrap();
                    assert_eq!(body["flags"], self.flags);
                    assert!(body.get("message_reference").is_none());
                    if body["nonce"] == "bb:h:15:0" {
                        seg0
                    } else if self.ambiguous_second {
                        json!({"id":"31"})
                    } else {
                        seg1
                    }
                }
                _ => panic!("unexpected {method} {path}"),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(reply.to_string().into_bytes()))?)
        }
    }

    #[test]
    fn home_segment_delivery_and_readback_work_cross_channel_with_silent_and_normal_flags() {
        let num = |v| NonZeroU64::new(v).unwrap();
        // Silent 4096 2-part home delivery.
        let api_silent = DiscordPreview::connect(
            PreviewHttp::fixture(HomeSegmentEcho {
                ambiguous_second: false,
                flags: 4096,
            }),
            num(7),
            |_| false,
        )
        .unwrap();
        let seg0 = ReservedHomeSegment {
            bot: num(7),
            guild: num(8),
            source_channel: num(11),
            home_channel: num(12),
            sender: num(77),
            original: num(21),
            after_id: num(21),
            part_index: 0,
            question: "<@7> task",
            answer: "home part 1",
        };
        let frame0 = json!({"bot":7,"request":post_followup_quiet(12,"home part 1",true)});
        let ack0 = seg0
            .deliver_checked(&api_silent, &frame0, true, true, || true)
            .unwrap();
        assert_eq!(ack0["receipt"]["id"], "30");

        let seg1 = ReservedHomeSegment {
            after_id: num(30),
            part_index: 1,
            answer: "home part 2",
            ..seg0
        };
        let frame1 = json!({"bot":7,"request":post_followup_quiet(12,"home part 2",true)});
        let ack1 = seg1
            .deliver_checked(&api_silent, &frame1, true, true, || true)
            .unwrap();
        assert_eq!(ack1["receipt"]["id"], "31");

        // Normal flags=0 with ambiguous reply reconciles via by_id.
        let api_normal = DiscordPreview::connect(
            PreviewHttp::fixture(HomeSegmentEcho {
                ambiguous_second: true,
                flags: 0,
            }),
            num(7),
            |_| false,
        )
        .unwrap();
        let frame1_loud = json!({"bot":7,"request":post_followup_quiet(12,"home part 2",false)});
        let ack_rec = seg1
            .deliver_checked(&api_normal, &frame1_loud, true, false, || true)
            .unwrap();
        assert_eq!(ack_rec["readback"], true);
        assert_eq!(ack_rec["method"], "by_id");

        // Same source and home channel fails preflight.
        let bad = ReservedHomeSegment {
            home_channel: num(11),
            ..seg0
        };
        let bad_frame = json!({"bot":7,"request":post_followup_quiet(11,"home part 1",true)});
        assert_eq!(
            bad.deliver_checked(&api_silent, &bad_frame, true, true, || true),
            Err("preflight")
        );
    }

    struct MultipartEcho {
        flags: u64,
        ack_filename: &'static str,
        saw_multipart: Arc<Mutex<Option<String>>>,
    }

    impl Middleware for MultipartEcho {
        fn handle(
            &self,
            request: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            let ct = request
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let orig = json!({
                "channel_id":"11","id":"21","content":"q","author":{"id":"9"},"type":0,
                "timestamp":"now","tts":false,"mention_everyone":false,
                "attachments":[],"embeds":[],"edited_timestamp":null,"flags":0
            });
            let peer_orig = json!({
                "channel_id":"11","id":"21","content":"<@7> task","author":{"id":"77","bot":true},"type":0,
                "timestamp":"now","tts":false,"mention_everyone":false,
                "attachments":[],"embeds":[],"edited_timestamp":null,"flags":0
            });
            let reply = match (method.as_str(), path.as_str()) {
                ("GET", "/api/v10/users/@me") => json!({"id":"7","bot":true}),
                ("GET", "/api/v10/channels/11/messages/21") => {
                    if self.flags == 4100 {
                        peer_orig
                    } else {
                        orig
                    }
                }
                ("POST", "/api/v10/channels/11/messages") => {
                    let mut bytes = vec![];
                    request.into_body().into_reader().read_to_end(&mut bytes)?;
                    let body_str = String::from_utf8(bytes).unwrap();
                    assert!(ct.starts_with("multipart/form-data; boundary="));
                    *self.saw_multipart.lock().unwrap() = Some(body_str);
                    json!({
                        "channel_id":"11","id":"23","author":{"id":"7","bot":true},
                        "content":"with attach","type":19,"flags":self.flags,
                        "timestamp":"now","tts":false,"mention_everyone":false,
                        "attachments":[{"id":"90","filename":self.ack_filename}],
                        "embeds":[],"edited_timestamp":null,
                        "message_reference":{"channel_id":"11","message_id":"21"},
                        "referenced_message":orig,"nonce":"bb:r:21"
                    })
                }
                ("POST", "/api/v10/channels/12/messages") => {
                    let mut bytes = vec![];
                    request.into_body().into_reader().read_to_end(&mut bytes)?;
                    let body_str = String::from_utf8(bytes).unwrap();
                    assert!(ct.starts_with("multipart/form-data; boundary="));
                    *self.saw_multipart.lock().unwrap() = Some(body_str);
                    json!({
                        "channel_id":"12","id":"30","author":{"id":"7","bot":true},
                        "content":"home attach","type":0,"flags":self.flags,
                        "timestamp":"now","tts":false,"mention_everyone":false,
                        "attachments":[{"id":"91","filename":self.ack_filename}],
                        "embeds":[],"edited_timestamp":null,"nonce":"bb:h:15:0"
                    })
                }
                ("GET", "/api/v10/channels/11/messages/23") => json!({
                    "channel_id":"11","id":"23","author":{"id":"7","bot":true},
                    "content":"with attach","type":19,"flags":self.flags,
                    "timestamp":"now","tts":false,"mention_everyone":false,
                    "attachments":[{"id":"90","filename":self.ack_filename}],
                    "embeds":[],"edited_timestamp":null,
                    "message_reference":{"channel_id":"11","message_id":"21"},
                    "referenced_message":orig,"nonce":"bb:r:21"
                }),
                _ => panic!("unexpected {method} {path}"),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(reply.to_string().into_bytes()))?)
        }
    }

    #[test]
    fn multipart_reply_and_home_segment_verify_attachments_and_combined_flags() {
        let num = |v| NonZeroU64::new(v).unwrap();
        let file = CodeAttachment {
            filename: "snippet-1.json".to_owned(),
            content_type: "application/json; charset=utf-8",
            bytes: b"{\"ok\":true}\n".to_vec(),
        };

        // Solo reply with flags=4 (SUPPRESS_EMBEDS) + 1 attachment.
        let captured = Arc::new(Mutex::new(None));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(MultipartEcho {
                flags: 4,
                ack_filename: "snippet-1.json",
                saw_multipart: Arc::clone(&captured),
            }),
            num(7),
            |_| false,
        )
        .unwrap();
        let target = ReservedReply {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(9),
            original: num(21),
            question: "q",
            answer: "with attach",
        };
        let frame = json!({"bot":7,"request":crate::discord_projection::post_with_flags(11, 21, "with attach", 4)});
        let ack = target
            .deliver_rich_with_options(&api, &frame, 4, std::slice::from_ref(&file), || true)
            .unwrap();
        assert_eq!(ack["receipt"]["id"], "23");
        let sent = captured.lock().unwrap().clone().unwrap();
        assert!(sent.contains("name=\"payload_json\""));
        assert!(sent.contains("\"flags\":4"));
        assert!(sent.contains("\"filename\":\"snippet-1.json\""));
        assert!(sent.contains("name=\"files[0]\"; filename=\"snippet-1.json\""));
        assert!(sent.contains("{\"ok\":true}\n"));

        // Mismatched ACK filename fails closed during receipt verification.
        let bad_captured = Arc::new(Mutex::new(None));
        let api_bad = DiscordPreview::connect(
            PreviewHttp::fixture(MultipartEcho {
                flags: 4,
                ack_filename: "wrong.json",
                saw_multipart: bad_captured,
            }),
            num(7),
            |_| false,
        )
        .unwrap();
        let target_bad = ReservedReply {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(9),
            original: num(21),
            question: "q",
            answer: "with attach",
        };
        assert_eq!(
            target_bad.deliver_rich_with_options(
                &api_bad,
                &frame,
                4,
                std::slice::from_ref(&file),
                || true,
            ),
            Err("receipt_evidence")
        );

        // Home segment with flags=4100 (4096 | 4) + 1 attachment.
        let home_captured = Arc::new(Mutex::new(None));
        let api_home = DiscordPreview::connect(
            PreviewHttp::fixture(MultipartEcho {
                flags: 4100,
                ack_filename: "snippet-1.json",
                saw_multipart: Arc::clone(&home_captured),
            }),
            num(7),
            |_| false,
        )
        .unwrap();
        let seg = ReservedHomeSegment {
            bot: num(7),
            guild: num(8),
            source_channel: num(11),
            home_channel: num(12),
            sender: num(77),
            original: num(21),
            after_id: num(21),
            part_index: 0,
            question: "<@7> task",
            answer: "home attach",
        };
        let home_frame =
            json!({"bot":7,"request":post_followup_with_flags(12, "home attach", 4100)});
        let home_ack = seg
            .deliver_with_options(&api_home, &home_frame, true, 4100, &[file], || true)
            .unwrap();
        assert_eq!(home_ack["receipt"]["id"], "30");
        let home_sent = home_captured.lock().unwrap().clone().unwrap();
        assert!(home_sent.contains("\"flags\":4100"));
        assert!(home_sent.contains("name=\"files[0]\"; filename=\"snippet-1.json\""));
    }

    #[test]
    fn followup_with_combined_flags_verifies_4100() {
        let num = |v| NonZeroU64::new(v).unwrap();
        struct Flags4100;
        impl Middleware for Flags4100 {
            fn handle(
                &self,
                request: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = request.method().to_string();
                let path = request.uri().path().to_string();
                let orig = json!({
                    "channel_id":"11","id":"21","content":"q","author":{"id":"9"},"type":0,
                    "timestamp":"now","tts":false,"mention_everyone":false,
                    "attachments":[],"embeds":[],"edited_timestamp":null,"flags":0
                });
                let reply = match (method.as_str(), path.as_str()) {
                    ("GET", "/api/v10/users/@me") => json!({"id":"7","bot":true}),
                    ("GET", "/api/v10/channels/11/messages/21") => orig,
                    ("POST", "/api/v10/channels/11/messages") => {
                        let mut bytes = vec![];
                        request.into_body().into_reader().read_to_end(&mut bytes)?;
                        let body = decode_json(&bytes).unwrap();
                        assert_eq!(body["flags"], 4100);
                        json!({
                            "channel_id":"11","id":"25","author":{"id":"7","bot":true},
                            "content":"part 2","type":0,"flags":4100,
                            "timestamp":"now","tts":false,"mention_everyone":false,
                            "attachments":[],"embeds":[],"edited_timestamp":null,"nonce":"bb:15:1"
                        })
                    }
                    _ => panic!("unexpected {method} {path}"),
                };
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(reply.to_string().into_bytes()))?)
            }
        }
        let api =
            DiscordPreview::connect(PreviewHttp::fixture(Flags4100), num(7), |_| false).unwrap();
        let fu = ReservedFollowup {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(9),
            original: num(21),
            prev_reply: num(23),
            part_index: 1,
            question: "q",
            answer: "part 2",
        };
        let frame = json!({"bot":7,"request":post_followup_with_flags(11, "part 2", 4100)});
        let ack = fu
            .deliver_with_flags(&api, &frame, false, 4100, || true)
            .unwrap();
        assert_eq!(ack["receipt"]["id"], "25");
    }

    #[test]
    fn deliver_rich_and_collab_with_ping_enforce_replied_user_invariants() {
        let num = |v| NonZeroU64::new(v).unwrap();
        struct CapturePing {
            seen: Arc<Mutex<Vec<Value>>>,
            reply_id: Arc<std::sync::atomic::AtomicU64>,
        }
        impl Middleware for CapturePing {
            fn handle(
                &self,
                request: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = request.method().to_string();
                let path = request.uri().path().to_string();
                let is_bot_orig = path.ends_with("/messages/22");
                let orig = json!({
                    "channel_id":"11",
                    "id": if is_bot_orig { "22" } else { "21" },
                    "content":"q",
                    "author":{"id": if is_bot_orig { "77" } else { "9" }, "bot": is_bot_orig},
                    "type":0,
                    "timestamp":"now","tts":false,"mention_everyone":false,
                    "attachments":[],"embeds":[],"edited_timestamp":null,"flags":0
                });
                let reply = match (method.as_str(), path.as_str()) {
                    ("GET", "/api/v10/users/@me") => json!({"id":"7","bot":true}),
                    ("GET", "/api/v10/channels/11/messages/21")
                    | ("GET", "/api/v10/channels/11/messages/22") => orig,
                    ("POST", "/api/v10/channels/11/messages") => {
                        let mut bytes = vec![];
                        request.into_body().into_reader().read_to_end(&mut bytes)?;
                        let body = decode_json(&bytes).unwrap();
                        self.seen.lock().unwrap().push(body.clone());
                        let next_id = self
                            .reply_id
                            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        json!({
                            "channel_id":"11","guild_id":"8","id":next_id.to_string(),"author":{"id":"7","bot":true},
                            "content":body["content"],"type":19,"flags":body["flags"],
                            "timestamp":"now","tts":false,"mention_everyone":false,
                            "attachments":[],"embeds":[],"edited_timestamp":null,
                            "nonce":body["nonce"],
                            "message_reference":{"channel_id":"11","message_id":body["message_reference"]["message_id"]}
                        })
                    }
                    _ => panic!("unexpected {method} {path}"),
                };
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(reply.to_string().into_bytes()))?)
            }
        }
        let seen = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(CapturePing {
                seen: Arc::clone(&seen),
                reply_id: Arc::new(std::sync::atomic::AtomicU64::new(30)),
            }),
            num(7),
            |_| false,
        )
        .unwrap();

        // L1 human reply sets replied_user=true.
        let r1 = ReservedReply {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(9),
            original: num(21),
            question: "q",
            answer: "hello",
        };
        let f1 = json!({"bot":7,"request":post_with_options(11, 21, "hello", 0, true)});
        r1.deliver_rich_with_ping(&api, &f1, 0, true, &[], || true)
            .unwrap();
        assert_eq!(
            seen.lock().unwrap()[0]["allowed_mentions"],
            json!({"parse":[], "replied_user":true})
        );

        // Bot-to-bot collab reply forces replied_user=false even if caller passes true.
        let r2 = ReservedReply {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(77),
            original: num(22),
            question: "q",
            answer: "ack",
        };
        let f2 =
            json!({"bot":7,"request":post_reply_with_mentions(11, 22, "ack", 0, &[77], false)});
        r2.deliver_collab_with_ping(&api, &f2, true, 0, Some(77), true, &[], || true)
            .unwrap();
        assert_eq!(
            seen.lock().unwrap()[1]["allowed_mentions"],
            json!({"parse":[], "users":["77"], "replied_user":false})
        );

        // L3 silent human reply forces replied_user=false even if caller passes true.
        let r3 = ReservedReply {
            bot: num(7),
            guild: num(8),
            channel: num(11),
            sender: num(9),
            original: num(21),
            question: "q",
            answer: "quiet",
        };
        let f3 = json!({"bot":7,"request":post_with_options(11, 21, "quiet", 4096, false)});
        r3.deliver_rich_with_ping(&api, &f3, 4096, true, &[], || true)
            .unwrap();
        assert_eq!(
            seen.lock().unwrap()[2]["allowed_mentions"],
            json!({"parse":[], "replied_user":false})
        );
    }
}
