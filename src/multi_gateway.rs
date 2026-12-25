//! Offline-testable multi-bot Discord Gateway wire protocol and upstream
//! drain proof verification. Reuses `Heartbeat` and `decode_json` without
//! duplicating existing gateway state machines or weakening identity checks.
use crate::{
    heartbeat::{Action, Heartbeat, Signal},
    turn_stream::{decode_json, read_record},
};
use ring::{
    digest::{Context, SHA256},
    rand::{SecureRandom, SystemRandom},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, BufReader, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tungstenite::{Message, WebSocket};
use ureq::http::HeaderValue;

/// Poll interval aligned with `src/gateway/wire.rs`.
pub const POLL: Duration = Duration::from_millis(150);
/// Guilds, guild messages, message reactions, message content.
pub const INTENTS: u32 = 1 | (1 << 9) | (1 << 10) | (1 << 15);
/// Maximum frames allowed during a single `RESUME` replay before failing closed.
pub const MAX_REPLAY_FRAMES: usize = 129;

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}

fn lower_hex_64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn parse_id(raw: &str) -> Option<u64> {
    let n = raw.parse::<u64>().ok()?;
    (n > 0 && raw == n.to_string()).then_some(n)
}

fn sha256_bytes(bytes: &[u8]) -> String {
    let mut ctx = Context::new(&SHA256);
    ctx.update(bytes);
    ctx.finish()
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn read_private_file(path: &Path) -> Result<(Vec<u8>, (u64, u64)), &'static str> {
    if !path.is_absolute() {
        return Err("proof_path_not_absolute");
    }
    let meta = std::fs::symlink_metadata(path).map_err(|_| "proof_stat_failed")?;
    // SAFETY: geteuid takes no arguments.
    let uid = unsafe { libc::geteuid() };
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.mode() & 0o077 != 0
        || meta.uid() != uid
        || meta.len() == 0
        || meta.len() > 16 * 1024 * 1024
    {
        return Err("proof_file_unsafe");
    }
    let mut file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| "proof_open_failed")?;
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.read_to_end(&mut bytes)
        .map_err(|_| "proof_read_failed")?;
    let after = file.metadata().map_err(|_| "proof_meta_failed")?;
    let stat_after = std::fs::symlink_metadata(path).map_err(|_| "proof_recheck_failed")?;
    if (after.dev(), after.ino(), after.len(), after.mode())
        != (meta.dev(), meta.ino(), meta.len(), meta.mode())
        || (
            stat_after.dev(),
            stat_after.ino(),
            stat_after.len(),
            stat_after.mode(),
        ) != (meta.dev(), meta.ino(), meta.len(), meta.mode())
        || bytes.len() as u64 != meta.len()
    {
        return Err("proof_file_changed");
    }
    Ok((bytes, (meta.dev(), meta.ino())))
}

fn process_stopped(pid: i32) -> bool {
    if pid <= 1 {
        return false;
    }
    // SAFETY: signal 0 probes process existence without delivering a signal.
    unsafe {
        libc::kill(pid, 0) == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DrainProofDoc {
    offline_only: bool,
    all_drained: bool,
    scope: String,
    manifest_sha256: String,
    upstream_stopped_pid: i32,
    channels: Vec<DrainChannel>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DrainChannel {
    channel: u64,
    bot: u64,
    guild: u64,
    through: u64,
    writer_stopped: bool,
    drained: bool,
    running: Vec<u64>,
    outbox: Vec<u64>,
}

/// Verified snapshot of an upstream drain proof file. Retains `(dev, ino)`,
/// content SHA-256, and stopped PID so callers can fail closed if the proof
/// file changes or the upstream process reappears.
#[derive(Clone, Debug)]
pub struct VerifiedDrainProof {
    path: PathBuf,
    identity: (u64, u64),
    content_sha256: String,
    upstream_stopped_pid: i32,
    scope: String,
    through_by_channel: BTreeMap<u64, u64>,
}

impl VerifiedDrainProof {
    /// Return the verified cutover message ID boundary for `channel`.
    pub fn through(&self, channel: u64) -> Option<u64> {
        self.through_by_channel.get(&channel).copied()
    }

    /// Return the verified scope (`"full"` or `"single_root"`).
    pub fn scope(&self) -> &str {
        &self.scope
    }

    /// Return the verified stopped upstream PID.
    pub fn upstream_stopped_pid(&self) -> i32 {
        self.upstream_stopped_pid
    }

    /// Return all verified channel cutover boundaries.
    pub fn boundaries(&self) -> &BTreeMap<u64, u64> {
        &self.through_by_channel
    }

    /// Re-check that the proof file is unchanged (same device/inode and SHA-256)
    /// and that the upstream PID remains stopped.
    pub fn reverify(&self) -> Result<(), &'static str> {
        if !process_stopped(self.upstream_stopped_pid) {
            return Err("drain_upstream_still_running");
        }
        let (bytes, identity) = read_private_file(&self.path)?;
        if identity != self.identity || sha256_bytes(&bytes) != self.content_sha256 {
            return Err("drain_proof_changed");
        }
        Ok(())
    }
}

/// Verify a `0600` single-link upstream drain proof against the exact expected
/// `(channel -> (bot, guild))` set and manifest SHA-256.
pub fn verify_drain_proof(
    path: &Path,
    manifest_sha256: &str,
    expected_channels: &BTreeMap<u64, (u64, u64)>,
) -> Result<VerifiedDrainProof, &'static str> {
    if !lower_hex_64(manifest_sha256) {
        return Err("drain_manifest_sha256_invalid");
    }
    if expected_channels.is_empty() {
        return Err("drain_expected_channels_empty");
    }
    let (bytes, identity) = read_private_file(path)?;
    let content_sha256 = sha256_bytes(&bytes);
    let mut reader = BufReader::new(bytes.as_slice());
    let row = read_record(&mut reader)
        .map_err(|_| "drain_proof_read_failed")?
        .ok_or("drain_proof_empty")?;
    if !row.is_object()
        || read_record(&mut reader)
            .map_err(|_| "drain_proof_trailing")?
            .is_some()
    {
        return Err("drain_proof_not_single_object");
    }
    let doc: DrainProofDoc =
        serde_json::from_value(row).map_err(|_| "drain_proof_schema_invalid")?;
    if !doc.offline_only || !doc.all_drained {
        return Err("drain_proof_not_drained");
    }
    if !matches!(doc.scope.as_str(), "full" | "single_root") {
        return Err("drain_proof_scope_invalid");
    }
    if doc.manifest_sha256 != manifest_sha256 {
        return Err("drain_proof_manifest_mismatch");
    }
    if !process_stopped(doc.upstream_stopped_pid) {
        return Err("drain_upstream_still_running");
    }
    let mut through_by_channel = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for entry in doc.channels {
        if !seen.insert(entry.channel) {
            return Err("drain_proof_duplicate_channel");
        }
        let Some(&(expected_bot, expected_guild)) = expected_channels.get(&entry.channel) else {
            return Err("drain_proof_unexpected_channel");
        };
        if entry.bot != expected_bot
            || entry.guild != expected_guild
            || entry.through <= entry.channel
            || !entry.writer_stopped
            || !entry.drained
            || !entry.running.is_empty()
            || !entry.outbox.is_empty()
        {
            return Err("drain_proof_channel_invalid");
        }
        through_by_channel.insert(entry.channel, entry.through);
    }
    if through_by_channel.len() != expected_channels.len() {
        return Err("drain_proof_channel_missing");
    }
    Ok(VerifiedDrainProof {
        path: path.to_path_buf(),
        identity,
        content_sha256,
        upstream_stopped_pid: doc.upstream_stopped_pid,
        scope: doc.scope,
        through_by_channel,
    })
}

fn validate_token(authorization: &HeaderValue) -> io::Result<&str> {
    authorization
        .to_str()
        .ok()
        .and_then(|v| v.strip_prefix("Bot "))
        .filter(|v| !v.is_empty() && v.len() <= 1024 && v.bytes().all(|b| b.is_ascii_graphic()))
        .ok_or_else(invalid)
}

fn is_control_frame(frame: &Value) -> bool {
    frame.get("d").is_some()
        && frame["s"].is_null()
        && frame["t"].is_null()
        && frame.as_object().is_some_and(|fields| {
            fields
                .keys()
                .all(|k| matches!(k.as_str(), "op" | "s" | "t" | "d"))
        })
}

fn parse_hello(frame: &Value) -> io::Result<u64> {
    if frame["op"] != 10 || !is_control_frame(frame) {
        return Err(invalid());
    }
    frame["d"]["heartbeat_interval"]
        .as_u64()
        .filter(|ms| (1_000..=300_000).contains(ms))
        .ok_or_else(invalid)
}

enum Incoming {
    Timeout,
    Control,
    Payload(Value),
}

fn receive<S: Read + Write>(ws: &mut WebSocket<S>) -> io::Result<Incoming> {
    match ws.read() {
        Ok(Message::Text(data)) => decode_json(data.as_bytes())
            .map(Incoming::Payload)
            .map_err(|_| invalid()),
        Ok(Message::Ping(_)) => {
            ws.flush().map_err(|_| invalid())?;
            Ok(Incoming::Control)
        }
        Ok(Message::Pong(_)) => Ok(Incoming::Control),
        Err(tungstenite::Error::Io(e))
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) =>
        {
            Ok(Incoming::Timeout)
        }
        Err(tungstenite::Error::Protocol(
            tungstenite::error::ProtocolError::ResetWithoutClosingHandshake,
        )) => Err(io::ErrorKind::ConnectionReset.into()),
        Err(tungstenite::Error::Io(e))
            if matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof
            ) =>
        {
            Err(io::ErrorKind::ConnectionReset.into())
        }
        _ => Err(invalid()),
    }
}

struct SessionState {
    bot: u64,
    sequence: Option<u64>,
    key: Option<String>,
    replaying: bool,
}

impl SessionState {
    fn accept(&mut self, mut frame: Value) -> io::Result<(Signal, Option<Value>)> {
        let ctrl = is_control_frame(&frame) && frame["d"].is_null();
        match frame["op"].as_u64() {
            Some(1) if ctrl => return Ok((Signal::Request, None)),
            Some(11) if ctrl => return Ok((Signal::Ack, None)),
            Some(0) if frame["d"].is_object() => (),
            // Includes invalid session (op 9), extra HELLO, and unexpected reconnect.
            _ => return Err(invalid()),
        }
        let seq = frame["s"]
            .as_u64()
            .filter(|n| *n != 0)
            .ok_or_else(invalid)?;
        let kind = frame["t"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(invalid)?;
        let is_ready = self.sequence.is_none();
        if is_ready {
            let d = &frame["d"];
            if kind != "READY"
                || d["v"] != 10
                || d["user"]["bot"] != true
                || d["user"]["id"].as_str().and_then(parse_id) != Some(self.bot)
            {
                return Err(invalid());
            }
            let sid = d["session_id"]
                .as_str()
                .filter(|v| {
                    !v.is_empty() && v.len() <= 256 && v.bytes().all(|b| b.is_ascii_graphic())
                })
                .ok_or_else(invalid)?;
            self.key = Some(sid.to_owned());
        } else if self.sequence.and_then(|s| s.checked_add(1)) != Some(seq)
            || kind == "READY"
            || (kind == "RESUMED"
                && (!self.replaying
                    || !frame["d"]
                        .as_object()
                        .is_some_and(|obj| obj.keys().all(|k| k == "_trace"))))
        {
            return Err(invalid());
        }
        self.sequence = Some(seq);
        if kind == "RESUMED" {
            self.replaying = false;
            return Ok((Signal::Dispatch(seq), None));
        }
        // Never expose READY session_id or resume_gateway_url.
        frame
            .as_object_mut()
            .ok_or_else(invalid)?
            .retain(|k, _| matches!(k.as_str(), "op" | "t" | "s" | "d"));
        Ok((Signal::Dispatch(seq), (!is_ready).then_some(frame)))
    }
}

/// Callback used by `BotGateway` to bound reads and writes on the underlying transport.
pub type SetDeadline<S> = fn(&mut WebSocket<S>, Instant) -> io::Result<()>;

struct Connection<S> {
    socket: WebSocket<S>,
    clock: Instant,
    pulse: Heartbeat,
    set: SetDeadline<S>,
}

impl<S: Read + Write> Connection<S> {
    fn handshake(
        mut socket: WebSocket<S>,
        set: SetDeadline<S>,
        deadline: Instant,
        saved: Option<u64>,
    ) -> io::Result<Self> {
        set(&mut socket, deadline)?;
        let interval = loop {
            remaining(deadline)?;
            if let Incoming::Payload(frame) = receive(&mut socket)? {
                break parse_hello(&frame)?;
            }
        };
        let clock = Instant::now();
        let mut entropy = [0u8; 8];
        SystemRandom::new()
            .fill(&mut entropy)
            .map_err(|_| invalid())?;
        let jitter = u64::from_ne_bytes(entropy) % interval;
        let pulse = Heartbeat::new(0, interval, jitter, saved).ok_or_else(invalid)?;
        remaining(deadline)?;
        Ok(Self {
            socket,
            clock,
            pulse,
            set,
        })
    }

    fn drive(&mut self, signal: Signal) -> io::Result<()> {
        let ms = self
            .clock
            .elapsed()
            .as_millis()
            .try_into()
            .map_err(|_| invalid())?;
        if self
            .pulse
            .drive(&mut self.socket, ms, signal)
            .map_err(|_| invalid())?
            == Action::Disconnect
        {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }

    fn read(&mut self, deadline: Instant) -> io::Result<Incoming> {
        remaining(deadline)?;
        let end = deadline.min(Instant::now() + POLL);
        (self.set)(&mut self.socket, end)?;
        self.drive(Signal::Timer)?;
        let wake = self
            .clock
            .checked_add(Duration::from_millis(
                self.pulse.wake_at().ok_or_else(invalid)?,
            ))
            .ok_or_else(invalid)?;
        (self.set)(&mut self.socket, end.min(wake))?;
        let incoming = receive(&mut self.socket)?;
        remaining(deadline)?;
        // A reconnect frame retires the old socket. A peer can drop it
        // immediately, so do not set a write timeout on that descriptor.
        if matches!(&incoming, Incoming::Payload(v) if v["op"] == 7) {
            return Ok(incoming);
        }
        (self.set)(
            &mut self.socket,
            deadline.min(Instant::now() + Duration::from_millis(60)),
        )?;
        Ok(incoming)
    }
}

/// Outcome of polling one bot's Gateway connection.
#[derive(Debug)]
pub enum PollOutcome {
    /// Socket read timed out cleanly with no frame waiting.
    Idle,
    /// Heartbeat, ping, or pong frame consumed without advancing dispatch sequence.
    Control,
    /// Verified dispatch event (never `READY` or `RESUMED`).
    Dispatch { seq: u64, frame: Value },
    /// Single authorized `RESUME` completed; `frames` contains all staged
    /// dispatches verified between disconnect and `RESUMED`.
    Restored {
        from_seq: u64,
        restored_seq: u64,
        frames: Vec<(u64, Value)>,
    },
    /// Second disconnect or unrecoverable loss; never retry automatically.
    Unrecoverable { last_seq: u64 },
}

/// Single-bot Gateway reader supporting one `IDENTIFY` and at most one
/// `RESUME` replay on a replacement socket supplied by the caller.
pub struct BotGateway<S> {
    bot: u64,
    authorization: HeaderValue,
    set: SetDeadline<S>,
    connection: Option<Connection<S>>,
    session: SessionState,
    failed: bool,
}

impl<S: Read + Write> BotGateway<S> {
    /// Perform `HELLO`, call `authorize` BEFORE `IDENTIFY`, and wait for `READY`.
    /// Returns `Ok(None)` if `authorize` declines (no `IDENTIFY` is sent).
    pub fn open(
        socket: WebSocket<S>,
        set: SetDeadline<S>,
        bot: u64,
        authorization: &HeaderValue,
        deadline: Instant,
        authorize: impl FnOnce(Instant) -> io::Result<bool>,
    ) -> io::Result<Option<Self>> {
        if bot == 0 {
            return Err(invalid());
        }
        let tok = validate_token(authorization)?;
        remaining(deadline)?;
        let mut connection = Connection::handshake(socket, set, deadline, None)?;
        if !authorize(deadline)? {
            return Ok(None);
        }
        remaining(deadline)?;
        let identify = json!({
            "op": 2,
            "d": {
                "token": tok,
                "intents": INTENTS,
                "properties": {
                    "os": std::env::consts::OS,
                    "browser": "batonbird",
                    "device": "host",
                }
            }
        });
        connection
            .socket
            .send(Message::text(identify.to_string()))
            .map_err(|_| invalid())?;
        let mut gateway = Self {
            bot,
            authorization: authorization.clone(),
            set,
            connection: Some(connection),
            session: SessionState {
                bot,
                sequence: None,
                key: None,
                replaying: false,
            },
            failed: false,
        };
        while gateway.session.sequence.is_none() {
            let conn = gateway.connection.as_mut().ok_or_else(invalid)?;
            match conn.read(deadline)? {
                Incoming::Payload(value) => {
                    let (signal, _) = gateway.session.accept(value)?;
                    conn.drive(signal)?;
                }
                Incoming::Control | Incoming::Timeout => {
                    conn.drive(Signal::Timer)?;
                }
            }
        }
        Ok(Some(gateway))
    }

    /// Return the bot ID this gateway is pinned to.
    pub fn bot(&self) -> u64 {
        self.bot
    }

    /// Return the last verified dispatch sequence number.
    pub fn sequence(&self) -> Option<u64> {
        self.session.sequence
    }

    /// Poll for the next event. On `op: 7` Reconnect or socket reset, invokes
    /// `reconnect` at most once to send `op: 6` `RESUME` and stage every
    /// replayed dispatch until `RESUMED`.
    pub fn poll(
        &mut self,
        deadline: Instant,
        reconnect: impl FnMut(Instant) -> io::Result<Option<WebSocket<S>>>,
    ) -> io::Result<PollOutcome> {
        self.poll_guarded(deadline, reconnect, |_| Ok(true))
    }

    pub(crate) fn poll_guarded(
        &mut self,
        deadline: Instant,
        mut reconnect: impl FnMut(Instant) -> io::Result<Option<WebSocket<S>>>,
        verify: impl FnOnce(Instant) -> io::Result<bool>,
    ) -> io::Result<PollOutcome> {
        if self.failed {
            return Err(io::ErrorKind::NotConnected.into());
        }
        self.failed = true;
        let conn = self.connection.as_mut().ok_or_else(invalid)?;
        let frame = match conn.read(deadline) {
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {
                let outcome = self.resume_once(deadline, &mut reconnect, verify)?;
                self.failed = false;
                return Ok(outcome);
            }
            Ok(Incoming::Payload(v))
                if v["op"] == 7 && is_control_frame(&v) && v["d"].is_null() =>
            {
                let outcome = self.resume_once(deadline, &mut reconnect, verify)?;
                self.failed = false;
                return Ok(outcome);
            }
            result => result?,
        };
        let outcome = match frame {
            Incoming::Payload(value) => {
                let (signal, dispatch) = self.session.accept(value)?;
                conn.drive(signal)?;
                match (signal, dispatch) {
                    (Signal::Dispatch(seq), Some(frame)) => PollOutcome::Dispatch { seq, frame },
                    _ => PollOutcome::Control,
                }
            }
            Incoming::Control => {
                conn.drive(Signal::Timer)?;
                PollOutcome::Control
            }
            Incoming::Timeout => {
                conn.drive(Signal::Timer)?;
                PollOutcome::Idle
            }
        };
        self.failed = false;
        Ok(outcome)
    }

    fn resume_once(
        &mut self,
        deadline: Instant,
        reconnect: &mut impl FnMut(Instant) -> io::Result<Option<WebSocket<S>>>,
        verify: impl FnOnce(Instant) -> io::Result<bool>,
    ) -> io::Result<PollOutcome> {
        self.connection.take();
        let last_seq = self.session.sequence.ok_or_else(invalid)?;
        let Some(key) = self.session.key.take() else {
            return Ok(PollOutcome::Unrecoverable { last_seq });
        };
        let end = deadline.min(Instant::now() + Duration::from_secs(12));
        let Some(socket) = reconnect(end)? else {
            return Ok(PollOutcome::Unrecoverable { last_seq });
        };
        let mut next = Connection::handshake(socket, self.set, end, Some(last_seq))?;
        if !verify(end)? {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let resume = json!({
            "op": 6,
            "d": {
                "token": validate_token(&self.authorization)?,
                "session_id": key,
                "seq": last_seq,
            }
        });
        remaining(end)?;
        next.socket
            .send(Message::text(resume.to_string()))
            .map_err(|_| invalid())?;
        self.session.replaying = true;
        let mut staged = Vec::new();
        let mut seen_records = 0usize;
        while self.session.replaying {
            remaining(end)?;
            let incoming = next.read(end)?;
            if matches!(incoming, Incoming::Timeout) {
                continue;
            }
            seen_records += 1;
            if seen_records > MAX_REPLAY_FRAMES {
                return Err(invalid());
            }
            match incoming {
                Incoming::Payload(value) => {
                    let (signal, dispatch) = self.session.accept(value)?;
                    next.drive(signal)?;
                    if let (Signal::Dispatch(seq), Some(frame)) = (signal, dispatch) {
                        staged.push((seq, frame));
                    }
                }
                Incoming::Control => {
                    next.drive(Signal::Timer)?;
                }
                Incoming::Timeout => unreachable!(),
            }
        }
        let restored_seq = self.session.sequence.ok_or_else(invalid)?;
        self.connection = Some(next);
        Ok(PollOutcome::Restored {
            from_seq: last_seq,
            restored_seq,
            frames: staged,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixStream;
    use tungstenite::protocol::Role;

    type Local = WebSocket<UnixStream>;

    fn pair() -> (Local, Local) {
        let (a, b) = UnixStream::pair().unwrap();
        for s in [&a, &b] {
            s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            s.set_write_timeout(Some(Duration::from_secs(3))).unwrap();
        }
        (
            WebSocket::from_raw_socket(a, Role::Client, None),
            WebSocket::from_raw_socket(b, Role::Server, None),
        )
    }

    fn set_deadline(ws: &mut Local, deadline: Instant) -> io::Result<()> {
        let wait = deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1));
        ws.get_ref().set_read_timeout(Some(wait))?;
        ws.get_ref().set_write_timeout(Some(wait))
    }

    fn send(ws: &mut Local, value: Value) {
        ws.send(Message::text(value.to_string())).unwrap();
    }

    fn read_op(ws: &mut Local, expected: u64) -> Value {
        loop {
            let Incoming::Payload(frame) = receive(ws).unwrap() else {
                panic!("expected payload");
            };
            if frame["op"] == 1 {
                continue;
            }
            assert_eq!(frame["op"], expected);
            return frame["d"].clone();
        }
    }

    fn ready(bot: u64, seq: u64, sid: &str) -> Value {
        json!({
            "op": 0,
            "s": seq,
            "t": "READY",
            "d": {
                "v": 10,
                "user": {"id": bot.to_string(), "bot": true},
                "session_id": sid,
                "resume_gateway_url": "wss://ignored.invalid"
            }
        })
    }

    #[test]
    fn multi_bot_gateway_handshake_heartbeat_sequence_and_single_resume() {
        let end = Instant::now() + Duration::from_secs(5);
        let tok = HeaderValue::from_static("Bot synth-token");

        // authorize returning false must never send IDENTIFY.
        let (declined_c, mut declined_s) = pair();
        send(
            &mut declined_s,
            json!({"op": 10, "d": {"heartbeat_interval": 41250}}),
        );
        assert!(
            BotGateway::open(declined_c, set_deadline, 41, &tok, end, |_| Ok(false))
                .unwrap()
                .is_none()
        );
        drop(declined_s);

        let (c1, mut s1) = pair();
        send(
            &mut s1,
            json!({"op": 10, "d": {"heartbeat_interval": 41250}}),
        );
        send(&mut s1, ready(41, 2, "sid-alpha"));
        let mut gw = BotGateway::open(c1, set_deadline, 41, &tok, end, |_| Ok(true))
            .unwrap()
            .unwrap();
        let ident = read_op(&mut s1, 2);
        assert_eq!(ident["token"], "synth-token");
        assert_eq!(ident["intents"], INTENTS);
        assert_eq!(gw.sequence(), Some(2));

        // Heartbeat request + ACK stay control frames and never advance sequence.
        send(&mut s1, json!({"op": 1, "d": null}));
        assert!(matches!(
            gw.poll(end, |_| panic!("unexpected reconnect")).unwrap(),
            PollOutcome::Control
        ));
        let hb = receive(&mut s1).unwrap();
        let Incoming::Payload(hb_frame) = hb else {
            panic!("expected heartbeat");
        };
        assert_eq!(hb_frame, json!({"op": 1, "d": 2}));
        send(&mut s1, json!({"op": 11, "d": null}));
        assert!(matches!(
            gw.poll(end, |_| panic!("unexpected reconnect")).unwrap(),
            PollOutcome::Control
        ));

        // Dispatch advances sequence strictly.
        let msg = json!({
            "op": 0,
            "s": 3,
            "t": "MESSAGE_CREATE",
            "d": {"id": "1001", "channel_id": "200"}
        });
        send(&mut s1, msg.clone());
        match gw.poll(end, |_| panic!("unexpected reconnect")).unwrap() {
            PollOutcome::Dispatch { seq, frame } => {
                assert_eq!(seq, 3);
                assert_eq!(frame, msg);
            }
            other => panic!("expected dispatch, got {other:?}"),
        }

        // Duplicate JSON keys fail closed.
        let (dup_c, mut dup_s) = pair();
        dup_s
            .send(Message::text(r#"{"op":11,"d":null,"op":1}"#))
            .unwrap();
        let mut dup_c = dup_c;
        assert!(receive(&mut dup_c).is_err());

        // op: 7 triggers at most one RESUME staging dispatches until RESUMED.
        let (c2, mut s2) = pair();
        let mut next = Some(c2);
        send(&mut s1, json!({"op": 7, "d": null}));
        send(
            &mut s2,
            json!({"op": 10, "d": {"heartbeat_interval": 41250}}),
        );
        let replayed = json!({
            "op": 0,
            "s": 4,
            "t": "MESSAGE_CREATE",
            "d": {"id": "1002", "channel_id": "200"}
        });
        send(&mut s2, replayed.clone());
        send(
            &mut s2,
            json!({"op": 0, "s": 5, "t": "RESUMED", "d": {"_trace": []}}),
        );
        match gw.poll(end, |_| Ok(next.take())).unwrap() {
            PollOutcome::Restored {
                from_seq,
                restored_seq,
                frames,
            } => {
                assert_eq!(from_seq, 3);
                assert_eq!(restored_seq, 5);
                assert_eq!(frames, vec![(4, replayed)]);
            }
            other => panic!("expected restored, got {other:?}"),
        }
        let resume = read_op(&mut s2, 6);
        assert_eq!(
            resume,
            json!({"token": "synth-token", "session_id": "sid-alpha", "seq": 3})
        );

        // Second disconnect is unrecoverable; reconnect callback must not run.
        send(&mut s2, json!({"op": 7, "d": null}));
        match gw
            .poll(end, |_| panic!("second resume must not run"))
            .unwrap()
        {
            PollOutcome::Unrecoverable { last_seq } => assert_eq!(last_seq, 5),
            other => panic!("expected unrecoverable, got {other:?}"),
        }
    }

    #[test]
    fn revoked_during_reconnect_never_sends_resume() {
        let end = Instant::now() + Duration::from_secs(3);
        let (client, mut server) = pair();
        let greeting = json!({"op":10,"d":{"heartbeat_interval":41250}});
        send(&mut server, greeting.clone());
        send(&mut server, ready(41, 1, "first"));
        let mut reader = BotGateway::open(
            client,
            set_deadline,
            41,
            &HeaderValue::from_static("Bot synth"),
            end,
            |_| Ok(true),
        )
        .unwrap()
        .unwrap();
        read_op(&mut server, 2);
        send(&mut server, json!({"op":7,"d":null}));
        let (second, mut remote) = pair();
        send(&mut remote, greeting);
        let mut next = Some(second);
        let result = reader.poll_guarded(end, |_| Ok(next.take()), |_| Ok(false));
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        assert!(next.is_none());
        assert!(remote.read().is_err());
    }

    #[test]
    fn drain_proof_rejects_live_pid_missing_channel_or_tampered_file() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-mg-test-{}-{}",
            std::process::id(),
            SystemRandom::new()
                .fill(&mut [0u8; 4])
                .map(|_| std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos())
                .unwrap()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();

        let write_proof = |name: &str, mode: u32, doc: &Value| {
            let p = dir.join(name);
            let mut f = File::options()
                .create(true)
                .truncate(true)
                .write(true)
                .mode(mode)
                .open(&p)
                .unwrap();
            writeln!(f, "{doc}").unwrap();
            f.sync_all().unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
            p
        };

        let manifest_sha = "a".repeat(64);
        let mut expected = BTreeMap::new();
        expected.insert(2001u64, (101u64, 500u64));
        expected.insert(2002u64, (101u64, 500u64));

        // Spawn a short-lived exited child to obtain a guaranteed stopped PID.
        let mut exited = std::process::Command::new("/usr/bin/true").spawn().unwrap();
        let dead_pid = exited.id() as i32;
        assert!(exited.wait().unwrap().success());
        let live_pid = std::process::id() as i32;

        let valid_doc = json!({
            "offline_only": true,
            "all_drained": true,
            "scope": "full",
            "manifest_sha256": manifest_sha,
            "upstream_stopped_pid": dead_pid,
            "channels": [
                {"channel": 2001, "bot": 101, "guild": 500, "through": 3000, "writer_stopped": true, "drained": true, "running": [], "outbox": []},
                {"channel": 2002, "bot": 101, "guild": 500, "through": 3001, "writer_stopped": true, "drained": true, "running": [], "outbox": []}
            ]
        });

        let valid_path = write_proof("valid.json", 0o600, &valid_doc);
        let proof = verify_drain_proof(&valid_path, &manifest_sha, &expected).unwrap();
        assert_eq!(proof.through(2001), Some(3000));
        assert_eq!(proof.through(2002), Some(3001));
        assert!(proof.reverify().is_ok());

        // Live PID refused.
        let mut live_doc = valid_doc.clone();
        live_doc["upstream_stopped_pid"] = json!(live_pid);
        let live_path = write_proof("live.json", 0o600, &live_doc);
        assert_eq!(
            verify_drain_proof(&live_path, &manifest_sha, &expected).unwrap_err(),
            "drain_upstream_still_running"
        );

        // Missing channel refused.
        let mut missing_doc = valid_doc.clone();
        missing_doc["channels"].as_array_mut().unwrap().pop();
        let missing_path = write_proof("missing.json", 0o600, &missing_doc);
        assert_eq!(
            verify_drain_proof(&missing_path, &manifest_sha, &expected).unwrap_err(),
            "drain_proof_channel_missing"
        );

        // Loose 0644 mode refused.
        let loose_path = write_proof("loose.json", 0o644, &valid_doc);
        assert_eq!(
            verify_drain_proof(&loose_path, &manifest_sha, &expected).unwrap_err(),
            "proof_file_unsafe"
        );

        // Post-load file replacement fails reverify().
        let replaced = write_proof("valid-new.json", 0o600, &valid_doc);
        std::fs::rename(&replaced, &valid_path).unwrap();
        assert_eq!(proof.reverify().unwrap_err(), "drain_proof_changed");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
