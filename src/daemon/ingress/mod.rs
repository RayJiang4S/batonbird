//! Optional loopback-only External Voice & Text Ingress (`POST /v1/ingress/voice`, `/v1/ingress/text`).
//!
//! Zero new Rust crates, zero Cloudflare coupling, strict Blind Drop (`202 Accepted` with
//! `deep_link`/`open_url`, `matched_by`, and `in_target_channel` only after Bearer authentication),
//! container magic-byte sniffing, persistent daily budget / 50% soft warning / 100% circuit breaker,
//! and full `trust_domain` isolation.
pub(crate) mod auth;
pub(crate) mod dispatch;
pub(crate) mod lint;
pub(crate) mod router;

#[cfg(test)]
mod tests;

use crate::{
    daemon::{desktop_ipc::DesktopIpcContext, media::TranscriptEchoStore},
    lane_runtime::Result,
    live_trace::now_epoch_secs,
};
use auth::{
    AuthBurstTracker, IdempotencyCache, IngressLimiter, IngressTokenRegistry, LimitDecision,
    extract_bearer_token,
};
use dispatch::{IngressAudioInput, IngressDispatchJob, process_ingress_job};
use router::{
    RouteResolution, resolve_default_target, resolve_ingress_route_with_remotes,
    resolve_screen_header_with_remotes,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub const PATH_INGRESS_VOICE: &str = "/v1/ingress/voice";
pub const PATH_INGRESS_TEXT: &str = "/v1/ingress/text";
pub const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;
pub const MAX_CONCURRENT_CONNS: usize = 4;
pub const MAX_TEXT_BODY_BYTES: usize = 64 * 1024;
pub const SERVER_IO_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_MULTIPART_FIELDS: usize = 16;

/// Pure-Rust container magic-byte sniffer returning `(normalized_mime, extension)`.
/// Rejects spoofed `Content-Type` headers carrying non-audio payloads.
pub fn detect_audio_magic(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.len() < 4 {
        return None;
    }
    if bytes.starts_with(b"OggS") {
        return Some(("audio/ogg", "ogg"));
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WAVE" {
        return Some(("audio/wav", "wav"));
    }
    if bytes.len() >= 12
        && &bytes[..4] == b"FORM"
        && (&bytes[8..12] == b"AIFF" || &bytes[8..12] == b"AIFC")
    {
        return Some(("audio/aiff", "aiff"));
    }
    if bytes.starts_with(b"fLaC") {
        return Some(("audio/flac", "flac"));
    }
    if bytes.starts_with(b"caff") {
        return Some(("audio/x-caf", "caf"));
    }
    if bytes.starts_with(b"\x1a\x45\xdf\xa3") {
        return Some(("audio/webm", "webm"));
    }
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        return Some(("audio/m4a", "m4a"));
    }
    if bytes.starts_with(b"ID3") {
        return Some(("audio/mp3", "mp3"));
    }
    if bytes[0] == 0xff && (bytes[1] & 0xf6) == 0xf0 {
        return Some(("audio/aac", "aac"));
    }
    if bytes[0] == 0xff && (bytes[1] & 0xe0) == 0xe0 {
        return Some(("audio/mp3", "mp3"));
    }
    None
}

#[derive(Default)]
pub(crate) struct ParsedMultipart {
    pub(crate) fields: BTreeMap<String, String>,
    pub(crate) audio_filename: Option<String>,
    pub(crate) audio_bytes: Option<Vec<u8>>,
}

fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    let lower = content_type.to_ascii_lowercase();
    if !lower.trim_start().starts_with("multipart/form-data") {
        return None;
    }
    for part in content_type.split(';').skip(1) {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim().eq_ignore_ascii_case("boundary")
        {
            let b = v.trim().trim_matches('"');
            if !b.is_empty() && b.len() <= 200 && !b.contains(['\r', '\n']) {
                return Some(b.to_owned());
            }
        }
    }
    None
}

fn parse_disposition_param(line: &str, key: &str) -> Option<String> {
    let needle = format!("{key}=\"");
    let start = line.find(&needle)? + needle.len();
    let rest = &line[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_owned())
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Pure-Rust bounded `multipart/form-data` parser preserving UTF-8 fields (e.g. `screen_header`).
pub(crate) fn parse_multipart_form(content_type: &str, body: &[u8]) -> Result<ParsedMultipart> {
    let boundary = extract_multipart_boundary(content_type).ok_or("bad_multipart_boundary")?;
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();
    let mut parsed = ParsedMultipart::default();
    let mut cursor = match find_bytes(body, delim_bytes) {
        Some(pos) => pos + delim_bytes.len(),
        None => return Err("bad_multipart_body"),
    };
    let mut fields_seen = 0usize;
    loop {
        if body[cursor..].starts_with(b"--") {
            break;
        }
        if body[cursor..].starts_with(b"\r\n") {
            cursor += 2;
        } else {
            return Err("bad_multipart_body");
        }
        let Some(rel_end) = find_bytes(&body[cursor..], delim_bytes) else {
            return Err("bad_multipart_body");
        };
        let part = &body[cursor..cursor + rel_end];
        cursor += rel_end + delim_bytes.len();

        let part = part.strip_suffix(b"\r\n").unwrap_or(part);
        let Some(hdr_end) = find_bytes(part, b"\r\n\r\n") else {
            return Err("bad_multipart_part");
        };
        let hdr_str = std::str::from_utf8(&part[..hdr_end]).map_err(|_| "bad_multipart_utf8")?;
        let data = &part[hdr_end + 4..];

        fields_seen += 1;
        if fields_seen > MAX_MULTIPART_FIELDS {
            return Err("too_many_multipart_fields");
        }
        let mut field_name = None;
        let mut filename = None;
        for line in hdr_str.split("\r\n") {
            if line
                .to_ascii_lowercase()
                .starts_with("content-disposition:")
            {
                field_name = parse_disposition_param(line, "name");
                filename = parse_disposition_param(line, "filename");
            }
        }
        let Some(name) = field_name else {
            continue;
        };
        if matches!(name.as_str(), "audio" | "file") || filename.is_some() {
            if parsed.audio_bytes.is_none() {
                parsed.audio_filename = filename;
                parsed.audio_bytes = Some(data.to_vec());
            }
        } else {
            let val = std::str::from_utf8(data).map_err(|_| "bad_multipart_utf8")?;
            parsed.fields.insert(name, val.trim().to_owned());
        }
    }
    Ok(parsed)
}

pub(crate) struct IngressServerState {
    pub(crate) ctx: Arc<DesktopIpcContext>,
    pub(crate) echo_store: Arc<TranscriptEchoStore>,
    pub(crate) tokens: IngressTokenRegistry,
    pub(crate) limiter: IngressLimiter,
    pub(crate) idempotency: IdempotencyCache,
    pub(crate) auth_burst: AuthBurstTracker,
    pub(crate) active_conns: Arc<AtomicUsize>,
    pub(crate) next_req_id: AtomicU64,
    pub(crate) placeholder_delay: Duration,
}

impl IngressServerState {
    pub(crate) fn new(
        ctx: Arc<DesktopIpcContext>,
        echo_store: Arc<TranscriptEchoStore>,
        tokens: IngressTokenRegistry,
    ) -> Result<Self> {
        let limiter = IngressLimiter::open(&ctx.daemon.config.state_dir)?;
        Ok(Self {
            ctx,
            echo_store,
            tokens,
            limiter,
            idempotency: IdempotencyCache::default(),
            auth_burst: AuthBurstTracker::new(),
            active_conns: Arc::new(AtomicUsize::new(0)),
            next_req_id: AtomicU64::new(1),
            placeholder_delay: dispatch::VOICE_PLACEHOLDER_DELAY,
        })
    }

    pub(crate) fn channel_names_snapshot(&self) -> BTreeMap<u64, String> {
        self.ctx.merged_channel_names_snapshot()
    }

    fn alloc_request_id(&self) -> String {
        let seq = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        format!("ing-{}-{seq}", now_epoch_secs())
    }
}

pub(crate) struct IngressServerHandle {
    addr: SocketAddr,
    stopping: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl IngressServerHandle {
    pub(crate) fn wake_and_join(mut self) {
        self.stopping.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

struct ConnGuard(Arc<AtomicUsize>);
impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        415 => "Unsupported Media Type",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "Error",
    }
}

fn write_json_response(
    stream: &mut TcpStream,
    status: u16,
    extra_header: Option<(&str, &str)>,
    payload: &Value,
) {
    let body = serde_json::to_vec(payload).unwrap_or_else(|_| b"{}".to_vec());
    let mut head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        reason_phrase(status),
        body.len()
    );
    if let Some((k, v)) = extra_header {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&body);
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Write);
}

fn sanitize_log_ascii(raw: &str, max_len: usize) -> String {
    raw.chars()
        .filter(|c| c.is_ascii() && !c.is_ascii_control())
        .take(max_len)
        .collect()
}

fn sanitize_content_type_for_log(raw: &str) -> String {
    let base = raw.split(';').next().unwrap_or("").trim();
    sanitize_log_ascii(base, 64)
}

fn emit_ingress_rejected(
    status: u16,
    error: &str,
    path: Option<&str>,
    content_type: Option<&str>,
    content_length: Option<u64>,
) {
    let _ = crate::daemon::emit(json!({
        "ingress_rejected": true,
        "status": status,
        "error": error,
        "path": path.map(|p| sanitize_log_ascii(p, 128)),
        "content_type": content_type.map(sanitize_content_type_for_log),
        "content_length": content_length,
    }));
}

#[allow(clippy::too_many_arguments)]
fn reject_json_response(
    stream: &mut TcpStream,
    status: u16,
    extra_header: Option<(&str, &str)>,
    error: &str,
    path: Option<&str>,
    content_type: Option<&str>,
    content_length: Option<u64>,
) {
    emit_ingress_rejected(status, error, path, content_type, content_length);
    write_json_response(stream, status, extra_header, &json!({"error": error}));
}

type ParsedHttpHead = (String, String, BTreeMap<String, String>, Vec<u8>, bool);

const MAX_CHUNK_LINE_BYTES: usize = 128;
const MAX_CHUNKS: usize = 8192;
const MAX_TRAILER_BYTES: usize = 4096;

fn read_headers(
    stream: &mut TcpStream,
) -> std::result::Result<ParsedHttpHead, (u16, &'static str)> {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        match stream.read(&mut tmp) {
            Ok(0) => return Err((400, "empty_request")),
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos;
                }
                if buf.len() > MAX_HTTP_HEADER_BYTES {
                    return Err((413, "headers_too_large"));
                }
            }
            Err(_) => return Err((400, "read_error")),
        }
    };
    let head_str = std::str::from_utf8(&buf[..header_end]).map_err(|_| (400, "bad_header_utf8"))?;
    let mut lines = head_str.split("\r\n");
    let req_line = lines.next().ok_or((400, "missing_request_line"))?;
    let mut parts = req_line.split_whitespace();
    let (Some(method), Some(raw_target), Some(_)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err((400, "malformed_request_line"));
    };
    let path = raw_target
        .split('?')
        .next()
        .unwrap_or(raw_target)
        .to_owned();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let is_chunked = match headers.get("transfer-encoding").map(|s| s.trim()) {
        None | Some("") => false,
        Some(v) if v.eq_ignore_ascii_case("chunked") => {
            if headers.contains_key("content-length") {
                return Err((400, "conflicting_length_headers"));
            }
            true
        }
        Some(_) => return Err((400, "unsupported_transfer_encoding")),
    };
    let leftover = buf[header_end + 4..].to_vec();
    Ok((method.to_owned(), path, headers, leftover, is_chunked))
}

struct PrefetchReader<'a, R: Read> {
    reader: &'a mut R,
    buf: Vec<u8>,
    pos: usize,
}

impl<'a, R: Read> PrefetchReader<'a, R> {
    fn new(reader: &'a mut R, leftover: Vec<u8>) -> Self {
        Self {
            reader,
            buf: leftover,
            pos: 0,
        }
    }

    fn fill(&mut self) -> std::result::Result<usize, (u16, &'static str)> {
        if self.pos < self.buf.len() {
            return Ok(self.buf.len() - self.pos);
        }
        self.buf.clear();
        self.pos = 0;
        let mut tmp = [0u8; 8192];
        let n = self
            .reader
            .read(&mut tmp)
            .map_err(|_| (400, "body_read_error"))?;
        if n > 0 {
            self.buf.extend_from_slice(&tmp[..n]);
        }
        Ok(n)
    }

    fn read_crlf_line(
        &mut self,
        max_len: usize,
    ) -> std::result::Result<Vec<u8>, (u16, &'static str)> {
        let mut line = Vec::new();
        loop {
            if self.pos >= self.buf.len() && self.fill()? == 0 {
                return Err((400, "truncated_chunk"));
            }
            let b = self.buf[self.pos];
            self.pos += 1;
            line.push(b);
            if line.len() > max_len {
                return Err((400, "chunk_line_too_long"));
            }
            if line.ends_with(b"\r\n") {
                line.truncate(line.len() - 2);
                return Ok(line);
            }
        }
    }

    fn read_exact_vec(
        &mut self,
        len: usize,
        out: &mut Vec<u8>,
    ) -> std::result::Result<(), (u16, &'static str)> {
        let mut rem = len;
        while rem > 0 {
            if self.pos >= self.buf.len() && self.fill()? == 0 {
                return Err((400, "truncated_chunk"));
            }
            let avail = self.buf.len() - self.pos;
            let take = avail.min(rem);
            out.extend_from_slice(&self.buf[self.pos..self.pos + take]);
            self.pos += take;
            rem -= take;
        }
        Ok(())
    }

    fn expect_crlf(&mut self) -> std::result::Result<(), (u16, &'static str)> {
        let mut term = [0u8; 2];
        let mut got = 0usize;
        while got < 2 {
            if self.pos >= self.buf.len() && self.fill()? == 0 {
                return Err((400, "truncated_chunk"));
            }
            term[got] = self.buf[self.pos];
            self.pos += 1;
            got += 1;
        }
        if term != *b"\r\n" {
            return Err((400, "bad_chunk_terminator"));
        }
        Ok(())
    }
}

/// Strictly bounded HTTP/1.1 `Transfer-Encoding: chunked` decoder enforcing `max_body`
/// before buffering oversized chunks.
pub(crate) fn read_chunked_body<R: Read>(
    reader: &mut R,
    leftover: Vec<u8>,
    max_body: usize,
) -> std::result::Result<Vec<u8>, (u16, &'static str)> {
    let mut pr = PrefetchReader::new(reader, leftover);
    let mut out = Vec::new();
    let mut chunks = 0usize;
    loop {
        chunks += 1;
        if chunks > MAX_CHUNKS {
            return Err((400, "too_many_chunks"));
        }
        let line = pr.read_crlf_line(MAX_CHUNK_LINE_BYTES)?;
        let size_part = line
            .split(|&b| b == b';')
            .next()
            .unwrap_or(&[])
            .trim_ascii();
        if size_part.is_empty() || !size_part.iter().all(|b| b.is_ascii_hexdigit()) {
            return Err((400, "bad_chunk_size"));
        }
        let size_str = std::str::from_utf8(size_part).map_err(|_| (400, "bad_chunk_size"))?;
        let chunk_size =
            usize::from_str_radix(size_str, 16).map_err(|_| (413, "payload_too_large"))?;
        if chunk_size == 0 {
            let mut trailer_bytes = 0usize;
            loop {
                let tline = pr.read_crlf_line(MAX_TRAILER_BYTES)?;
                if tline.is_empty() {
                    break;
                }
                trailer_bytes = trailer_bytes.saturating_add(tline.len() + 2);
                if trailer_bytes > MAX_TRAILER_BYTES {
                    return Err((413, "trailers_too_large"));
                }
            }
            break;
        }
        if chunk_size > max_body || out.len().saturating_add(chunk_size) > max_body {
            return Err((413, "payload_too_large"));
        }
        pr.read_exact_vec(chunk_size, &mut out)?;
        pr.expect_crlf()?;
    }
    if out.is_empty() {
        return Err((400, "empty_body"));
    }
    Ok(out)
}

fn read_body(
    stream: &mut TcpStream,
    leftover: Vec<u8>,
    content_len: usize,
) -> std::result::Result<Vec<u8>, (u16, &'static str)> {
    let mut body = leftover;
    if body.len() > content_len {
        body.truncate(content_len);
    }
    if body.len() < content_len {
        let mut remaining = content_len - body.len();
        let mut tmp = [0u8; 8192];
        while remaining > 0 {
            let to_read = remaining.min(tmp.len());
            let n = stream
                .read(&mut tmp[..to_read])
                .map_err(|_| (400, "body_read_error"))?;
            if n == 0 {
                return Err((400, "truncated_body"));
            }
            body.extend_from_slice(&tmp[..n]);
            remaining -= n;
        }
    }
    Ok(body)
}

pub(crate) fn safe_temp_audio_path(
    state_dir: &std::path::Path,
    req_id: &str,
    ext: &str,
) -> Result<PathBuf> {
    let tmp_dir = state_dir.join("ingress").join("tmp");
    crate::platform::fs::ensure_private_dir(&tmp_dir)?;
    Ok(tmp_dir.join(format!("{req_id}.{ext}")))
}

fn write_temp_audio(path: &std::path::Path, bytes: &[u8]) -> Result<()> {
    crate::platform::fs::write_private_file_atomic(path, bytes)
        .map_err(|_| "ingress_tmp_write_failed")
}

fn header_ascii_opt(headers: &BTreeMap<String, String>, key: &str) -> Option<String> {
    headers
        .get(key)
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn build_accepted_response(
    req_id: &str,
    target: &router::ResolvedIngressTarget,
    route_source: &str,
    in_target_channel: bool,
    guild_id: u64,
) -> Value {
    let url = target.open_url(guild_id);
    json!({
        "accepted": true,
        "id": req_id,
        "target": target.display_name(),
        "target_id": target.target_id_for_response(),
        "matched_by": route_source,
        "route_source": route_source,
        "in_target_channel": in_target_channel,
        "deep_link": url,
        "open_url": url,
    })
}

fn dispatch_with_optional_wait(
    state: Arc<IngressServerState>,
    job: IngressDispatchJob,
    wait_route_ms: u64,
    fallback_target: router::ResolvedIngressTarget,
    fallback_in_target_channel: bool,
) -> Value {
    let req_id = job.request_id.clone();
    let guild_id = state.ctx.daemon.config.guild.get();
    let immediate_known = job
        .pre_resolved
        .as_ref()
        .map(|(t, src, in_target)| (t.clone(), *src, *in_target));

    if let Some((target, route_source, in_target_channel)) = immediate_known {
        let resp =
            build_accepted_response(&req_id, &target, route_source, in_target_channel, guild_id);
        let fallback_audio_path = job.audio.as_ref().map(|a| a.temp_path.clone());
        let ctx_bg = Arc::clone(&state.ctx);
        let echo_bg = Arc::clone(&state.echo_store);
        if thread::Builder::new()
            .name(format!("ingress-worker-{req_id}"))
            .spawn(move || {
                process_ingress_job(&ctx_bg, &echo_bg, job, |_, _, _| {});
            })
            .is_err()
        {
            if let Some(path) = fallback_audio_path {
                let _guard = dispatch::TempAudioCleanupGuard::new(path);
            }
            return build_accepted_response(
                &req_id,
                &target,
                "spawn_failed",
                in_target_channel,
                guild_id,
            );
        }
        return resp;
    }

    if wait_route_ms == 0 {
        let resp = build_accepted_response(
            &req_id,
            &fallback_target,
            "deferred",
            fallback_in_target_channel,
            guild_id,
        );
        let fallback_audio_path = job.audio.as_ref().map(|a| a.temp_path.clone());
        let ctx_bg = Arc::clone(&state.ctx);
        let echo_bg = Arc::clone(&state.echo_store);
        if thread::Builder::new()
            .name(format!("ingress-worker-{req_id}"))
            .spawn(move || {
                process_ingress_job(&ctx_bg, &echo_bg, job, |_, _, _| {});
            })
            .is_err()
        {
            if let Some(path) = fallback_audio_path {
                let _guard = dispatch::TempAudioCleanupGuard::new(path);
            }
            return build_accepted_response(
                &req_id,
                &fallback_target,
                "spawn_failed",
                fallback_in_target_channel,
                guild_id,
            );
        }
        return resp;
    }

    let pair = Arc::new((
        Mutex::new(None::<(Option<router::ResolvedIngressTarget>, &'static str, bool)>),
        Condvar::new(),
    ));
    let pair_bg = Arc::clone(&pair);
    let fallback_audio_path = job.audio.as_ref().map(|a| a.temp_path.clone());
    let ctx_bg = Arc::clone(&state.ctx);
    let echo_bg = Arc::clone(&state.echo_store);
    if thread::Builder::new()
        .name(format!("ingress-worker-{req_id}"))
        .spawn(move || {
            process_ingress_job(&ctx_bg, &echo_bg, job, move |resolved, src, in_target| {
                let (lock, cvar) = &*pair_bg;
                if let Ok(mut g) = lock.lock() {
                    *g = Some((resolved, src, in_target));
                    cvar.notify_one();
                }
            });
        })
        .is_err()
    {
        if let Some(path) = fallback_audio_path {
            let _guard = dispatch::TempAudioCleanupGuard::new(path);
        }
        return build_accepted_response(
            &req_id,
            &fallback_target,
            "spawn_failed",
            fallback_in_target_channel,
            guild_id,
        );
    }

    let (lock, cvar) = &*pair;
    let deadline = Instant::now() + Duration::from_millis(wait_route_ms);
    let outcome = if let Ok(mut g) = lock.lock() {
        while g.is_none() {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (next, res) = cvar.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() {
                break;
            }
        }
        g.clone()
    } else {
        None
    };

    match outcome {
        Some((Some(target), route_source, in_target_channel)) => {
            build_accepted_response(&req_id, &target, route_source, in_target_channel, guild_id)
        }
        Some((None, reason, _)) => build_accepted_response(
            &req_id,
            &fallback_target,
            reason,
            fallback_in_target_channel,
            guild_id,
        ),
        None => build_accepted_response(
            &req_id,
            &fallback_target,
            "timeout_fallback",
            fallback_in_target_channel,
            guild_id,
        ),
    }
}

pub(crate) fn handle_connection(mut stream: TcpStream, state: Arc<IngressServerState>) {
    let started = Instant::now();
    let _ = stream.set_read_timeout(Some(SERVER_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(SERVER_IO_TIMEOUT));
    let (method, path, headers, leftover, is_chunked) = match read_headers(&mut stream) {
        Ok(v) => v,
        Err((status, code)) => {
            reject_json_response(&mut stream, status, None, code, None, None, None);
            return;
        }
    };
    let req_ct = headers.get("content-type").map(String::as_str);
    let req_cl = headers
        .get("content-length")
        .and_then(|v| v.parse::<u64>().ok());
    if !matches!(path.as_str(), PATH_INGRESS_VOICE | PATH_INGRESS_TEXT) {
        reject_json_response(
            &mut stream,
            404,
            None,
            "not_found",
            Some(&path),
            req_ct,
            req_cl,
        );
        return;
    }
    if method != "POST" {
        reject_json_response(
            &mut stream,
            405,
            None,
            "method_not_allowed",
            Some(&path),
            req_ct,
            req_cl,
        );
        return;
    }

    // Authenticate BEFORE reading request body.
    let Some(presented) = extract_bearer_token(&headers) else {
        if let Some(count) = state.auth_burst.record_failure(Instant::now()) {
            let ctx_bg = Arc::clone(&state.ctx);
            let _ = thread::spawn(move || dispatch::emit_auth_burst_alert(&ctx_bg, count));
        }
        reject_json_response(
            &mut stream,
            401,
            None,
            "unauthorized",
            Some(&path),
            req_ct,
            req_cl,
        );
        return;
    };
    let Some(token) = state.tokens.authenticate(presented) else {
        if let Some(count) = state.auth_burst.record_failure(Instant::now()) {
            let ctx_bg = Arc::clone(&state.ctx);
            let _ = thread::spawn(move || dispatch::emit_auth_burst_alert(&ctx_bg, count));
        }
        reject_json_response(
            &mut stream,
            401,
            None,
            "unauthorized",
            Some(&path),
            req_ct,
            req_cl,
        );
        return;
    };
    state.auth_burst.record_success();

    let max_audio = state
        .ctx
        .daemon
        .config
        .ingress
        .as_ref()
        .map(|c| c.max_audio_bytes)
        .unwrap_or(crate::daemon_config::DEFAULT_INGRESS_MAX_AUDIO_BYTES);
    let max_body = if path == PATH_INGRESS_TEXT {
        MAX_TEXT_BODY_BYTES
    } else {
        (max_audio as usize).saturating_add(64 * 1024)
    };
    let body = if is_chunked {
        match read_chunked_body(&mut stream, leftover, max_body) {
            Ok(b) => b,
            Err((status, code)) => {
                reject_json_response(&mut stream, status, None, code, Some(&path), req_ct, None);
                return;
            }
        }
    } else {
        let content_len = match headers.get("content-length") {
            Some(v) => match v.parse::<usize>() {
                Ok(n) => n,
                Err(_) => {
                    reject_json_response(
                        &mut stream,
                        400,
                        None,
                        "bad_content_length",
                        Some(&path),
                        req_ct,
                        None,
                    );
                    return;
                }
            },
            None => {
                reject_json_response(
                    &mut stream,
                    400,
                    None,
                    "missing_content_length",
                    Some(&path),
                    req_ct,
                    None,
                );
                return;
            }
        };
        if content_len == 0 || content_len > max_body {
            reject_json_response(
                &mut stream,
                413,
                None,
                "payload_too_large",
                Some(&path),
                req_ct,
                Some(content_len as u64),
            );
            return;
        }
        match read_body(&mut stream, leftover, content_len) {
            Ok(b) => b,
            Err((status, code)) => {
                reject_json_response(
                    &mut stream,
                    status,
                    None,
                    code,
                    Some(&path),
                    req_ct,
                    Some(content_len as u64),
                );
                return;
            }
        }
    };
    let body_len = Some(body.len() as u64);

    let content_type = headers
        .get("content-type")
        .map(String::as_str)
        .unwrap_or("");
    let default_wait = state.ctx.daemon.hot_ingress_wait_route_ms();
    let Some(fallback_target) = resolve_default_target(&state.ctx.daemon, &token) else {
        reject_json_response(
            &mut stream,
            403,
            None,
            "forbidden",
            Some(&path),
            req_ct,
            body_len,
        );
        return;
    };
    let aliases = state.ctx.daemon.hot_ingress_aliases();
    let channel_names = state.channel_names_snapshot();
    let limits = state.ctx.daemon.hot_ingress_limits_for_token(&token.id);
    let hdr_idem = header_ascii_opt(&headers, "idempotency-key");
    let hdr_target = header_ascii_opt(&headers, "x-batonbird-target");
    let hdr_wait =
        header_ascii_opt(&headers, "x-batonbird-wait-route-ms").and_then(|s| s.parse::<u64>().ok());

    if path == PATH_INGRESS_TEXT {
        let base_ct = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if base_ct != "application/json" {
            reject_json_response(
                &mut stream,
                415,
                None,
                "unsupported_media_type",
                Some(&path),
                req_ct,
                body_len,
            );
            return;
        }
        let Ok(payload) = serde_json::from_slice::<Value>(&body) else {
            reject_json_response(
                &mut stream,
                400,
                None,
                "bad_json",
                Some(&path),
                req_ct,
                body_len,
            );
            return;
        };
        let Some(text) = payload["text"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            reject_json_response(
                &mut stream,
                400,
                None,
                "empty_text",
                Some(&path),
                req_ct,
                body_len,
            );
            return;
        };
        let idem_key = payload["idempotency_key"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(hdr_idem);
        let wait_ms = payload["wait_route_ms"]
            .as_u64()
            .or(hdr_wait)
            .unwrap_or(default_wait)
            .min(crate::daemon_config::MAX_INGRESS_WAIT_ROUTE_MS);
        let idem_guard = if let Some(ref key) = idem_key {
            match state.idempotency.claim_or_get(
                &token.id,
                key,
                Instant::now(),
                Duration::from_millis(wait_ms.max(2_000)).min(Duration::from_secs(25)),
            ) {
                auth::IdempotencyClaim::Hit(cached) => {
                    write_json_response(&mut stream, 202, None, &cached);
                    return;
                }
                auth::IdempotencyClaim::InFlightTimeout => {
                    reject_json_response(
                        &mut stream,
                        409,
                        Some(("Retry-After", "2")),
                        "idempotency_in_progress",
                        Some(&path),
                        req_ct,
                        body_len,
                    );
                    return;
                }
                auth::IdempotencyClaim::Acquired(guard) => Some(guard),
            }
        } else {
            None
        };
        let explicit_target = payload["target"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(hdr_target);
        let screen_header = payload["screen_header"]
            .as_str()
            .and_then(router::sanitize_screen_header)
            .or_else(|| {
                payload["screen_hint"]
                    .as_str()
                    .and_then(router::sanitize_screen_header)
            });

        let remote_nodes = state
            .ctx
            .federation
            .as_deref()
            .map(|f| f.topology.same_owner_snapshots())
            .unwrap_or_default();
        let resolution = resolve_ingress_route_with_remotes(
            &state.ctx.daemon,
            &state.ctx.clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &token,
            explicit_target.as_deref(),
            screen_header.as_deref(),
            Some(text),
        );
        let (pre_resolved, eff_text) = match resolution {
            Some(RouteResolution::ExplicitForbidden) => {
                reject_json_response(
                    &mut stream,
                    403,
                    None,
                    "forbidden",
                    Some(&path),
                    req_ct,
                    body_len,
                );
                return;
            }
            Some(RouteResolution::DomainDenied { .. }) => {
                reject_json_response(
                    &mut stream,
                    403,
                    None,
                    "forbidden",
                    Some(&path),
                    req_ct,
                    body_len,
                );
                return;
            }
            Some(RouteResolution::Matched {
                target,
                route_source,
                stripped_text,
                in_target_channel,
            }) => (
                Some((target, route_source, in_target_channel)),
                stripped_text.unwrap_or_else(|| text.to_owned()),
            ),
            None => (None, text.to_owned()),
        };
        let soft_warn =
            match state
                .limiter
                .check_and_record(&token.id, 0, &limits, now_epoch_secs())
            {
                LimitDecision::Allowed { soft_warn } => soft_warn,
                LimitDecision::Denied {
                    reason,
                    retry_after_secs,
                } => {
                    let ra = retry_after_secs.to_string();
                    reject_json_response(
                        &mut stream,
                        429,
                        Some(("Retry-After", &ra)),
                        reason,
                        Some(&path),
                        req_ct,
                        body_len,
                    );
                    return;
                }
            };
        let req_id = state.alloc_request_id();
        let job = IngressDispatchJob {
            request_id: req_id,
            token: token.clone(),
            explicit_target,
            screen_header,
            channel_names,
            direct_text: Some(eff_text),
            audio: None,
            pre_resolved,
            placeholder_anchor: None,
            idempotency_key: idem_key.clone(),
            soft_warn,
            started,
        };
        let resp =
            dispatch_with_optional_wait(Arc::clone(&state), job, wait_ms, fallback_target, false);
        if let Some(guard) = idem_guard {
            guard.complete(resp.clone(), Instant::now());
        }
        write_json_response(&mut stream, 202, None, &resp);
        return;
    }

    // `POST /v1/ingress/voice` (`multipart/form-data` or raw `audio/*`).
    let lower_ct = content_type.to_ascii_lowercase();
    let (audio_bytes, raw_filename, explicit_target, screen_header, idem_key, wait_ms) =
        if lower_ct.trim_start().starts_with("multipart/form-data") {
            let Ok(form) = parse_multipart_form(content_type, &body) else {
                reject_json_response(
                    &mut stream,
                    400,
                    None,
                    "bad_multipart",
                    Some(&path),
                    req_ct,
                    body_len,
                );
                return;
            };
            let Some(ab) = form.audio_bytes.filter(|b| !b.is_empty()) else {
                reject_json_response(
                    &mut stream,
                    400,
                    None,
                    "missing_audio",
                    Some(&path),
                    req_ct,
                    body_len,
                );
                return;
            };
            let tgt = form
                .fields
                .get("target")
                .filter(|s| !s.is_empty())
                .cloned()
                .or(hdr_target);
            let header = form
                .fields
                .get("screen_header")
                .and_then(|s| router::sanitize_screen_header(s))
                .or_else(|| {
                    form.fields
                        .get("screen_hint")
                        .and_then(|s| router::sanitize_screen_header(s))
                });
            let idem = form
                .fields
                .get("idempotency_key")
                .filter(|s| !s.is_empty())
                .cloned()
                .or(hdr_idem);
            let wait = form
                .fields
                .get("wait_route_ms")
                .and_then(|s| s.parse::<u64>().ok())
                .or(hdr_wait)
                .unwrap_or(default_wait)
                .min(crate::daemon_config::MAX_INGRESS_WAIT_ROUTE_MS);
            (ab, form.audio_filename, tgt, header, idem, wait)
        } else if lower_ct.trim_start().starts_with("audio/") {
            let wait = hdr_wait
                .unwrap_or(default_wait)
                .min(crate::daemon_config::MAX_INGRESS_WAIT_ROUTE_MS);
            (body, None, hdr_target, None, hdr_idem, wait)
        } else {
            reject_json_response(
                &mut stream,
                415,
                None,
                "unsupported_media_type",
                Some(&path),
                req_ct,
                body_len,
            );
            return;
        };

    if audio_bytes.len() as u64 > max_audio {
        reject_json_response(
            &mut stream,
            413,
            None,
            "payload_too_large",
            Some(&path),
            req_ct,
            Some(audio_bytes.len() as u64),
        );
        return;
    }
    let Some((mime, ext)) = detect_audio_magic(&audio_bytes) else {
        reject_json_response(
            &mut stream,
            415,
            None,
            "unsupported_media_type",
            Some(&path),
            req_ct,
            Some(audio_bytes.len() as u64),
        );
        return;
    };
    let idem_guard = if let Some(ref key) = idem_key {
        match state.idempotency.claim_or_get(
            &token.id,
            key,
            Instant::now(),
            Duration::from_millis(wait_ms.max(2_000)).min(Duration::from_secs(25)),
        ) {
            auth::IdempotencyClaim::Hit(cached) => {
                write_json_response(&mut stream, 202, None, &cached);
                return;
            }
            auth::IdempotencyClaim::InFlightTimeout => {
                reject_json_response(
                    &mut stream,
                    409,
                    Some(("Retry-After", "2")),
                    "idempotency_in_progress",
                    Some(&path),
                    req_ct,
                    Some(audio_bytes.len() as u64),
                );
                return;
            }
            auth::IdempotencyClaim::Acquired(guard) => Some(guard),
        }
    } else {
        None
    };

    // Strategy Y: pre-resolve only `explicit_target` before STT. When `screen_header` matches
    // without an explicit target, keep `pre_resolved = None` so `dispatch_with_optional_wait`
    // waits for STT (allowing bare position-0 vocatives to switch channels), while using the
    // matched screen channel as the timeout/deferred fallback with `in_target_channel = true`.
    let remote_nodes = state
        .ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let mut voice_fallback_target = fallback_target;
    let mut voice_fallback_in_target = false;
    let mut placeholder_anchor = None;
    let pre_resolved = if explicit_target.is_some() {
        match resolve_ingress_route_with_remotes(
            &state.ctx.daemon,
            &state.ctx.clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &token,
            explicit_target.as_deref(),
            None,
            None,
        ) {
            Some(RouteResolution::Matched {
                target,
                route_source,
                in_target_channel,
                ..
            }) => Some((target, route_source, in_target_channel)),
            _ => {
                reject_json_response(
                    &mut stream,
                    403,
                    None,
                    "forbidden",
                    Some(&path),
                    req_ct,
                    Some(audio_bytes.len() as u64),
                );
                return;
            }
        }
    } else {
        if let Some(ref header) = screen_header
            && let Some(screen_target) = resolve_screen_header_with_remotes(
                &state.ctx.daemon,
                &state.ctx.clones,
                &remote_nodes,
                &aliases,
                &channel_names,
                &token,
                header,
            )
        {
            if screen_target.remote_node_id().is_none() {
                placeholder_anchor = Some(dispatch::VoicePlaceholderAnchor {
                    target: screen_target.clone(),
                    delay: state.placeholder_delay,
                });
            }
            voice_fallback_target = screen_target;
            voice_fallback_in_target = true;
        }
        None
    };

    let soft_warn = match state.limiter.check_and_record(
        &token.id,
        audio_bytes.len() as u64,
        &limits,
        now_epoch_secs(),
    ) {
        LimitDecision::Allowed { soft_warn } => soft_warn,
        LimitDecision::Denied {
            reason,
            retry_after_secs,
        } => {
            let ra = retry_after_secs.to_string();
            reject_json_response(
                &mut stream,
                429,
                Some(("Retry-After", &ra)),
                reason,
                Some(&path),
                req_ct,
                Some(audio_bytes.len() as u64),
            );
            return;
        }
    };

    let req_id = state.alloc_request_id();
    let temp_path = match safe_temp_audio_path(&state.ctx.daemon.config.state_dir, &req_id, ext) {
        Ok(p) => p,
        Err(_) => {
            reject_json_response(
                &mut stream,
                503,
                None,
                "storage_unavailable",
                Some(&path),
                req_ct,
                Some(audio_bytes.len() as u64),
            );
            return;
        }
    };
    if write_temp_audio(&temp_path, &audio_bytes).is_err() {
        reject_json_response(
            &mut stream,
            503,
            None,
            "storage_unavailable",
            Some(&path),
            req_ct,
            Some(audio_bytes.len() as u64),
        );
        return;
    }
    let filename = raw_filename
        .filter(|s| !s.trim().is_empty())
        .map(|s| crate::lane_runtime::sanitize_filename(&s))
        .unwrap_or_else(|| format!("voice.{ext}"));
    let size = audio_bytes.len() as u64;
    let job = IngressDispatchJob {
        request_id: req_id,
        token: token.clone(),
        explicit_target,
        screen_header,
        channel_names,
        direct_text: None,
        audio: Some(IngressAudioInput {
            temp_path,
            filename,
            content_type: mime,
            ext,
            size,
            bytes: audio_bytes,
        }),
        pre_resolved,
        placeholder_anchor,
        idempotency_key: idem_key.clone(),
        soft_warn,
        started,
    };
    let resp = dispatch_with_optional_wait(
        Arc::clone(&state),
        job,
        wait_ms,
        voice_fallback_target,
        voice_fallback_in_target,
    );
    if let Some(guard) = idem_guard {
        guard.complete(resp.clone(), Instant::now());
    }
    write_json_response(&mut stream, 202, None, &resp);
}

pub(crate) fn spawn_ingress_server(
    ctx: Arc<DesktopIpcContext>,
    echo_store: Arc<TranscriptEchoStore>,
    stopping: Arc<AtomicBool>,
) -> Result<Option<IngressServerHandle>> {
    let Some(ref cfg) = ctx.daemon.config.ingress else {
        return Ok(None);
    };
    if !cfg.enabled {
        return Ok(None);
    }
    let addr: SocketAddr = cfg
        .listen_addr
        .trim()
        .parse()
        .map_err(|_| "ingress_listen_addr_not_loopback")?;
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err("ingress_listen_addr_not_loopback");
    }
    let tokens = IngressTokenRegistry::open(&ctx.daemon)?;
    let state = Arc::new(IngressServerState::new(ctx, echo_store, tokens)?);
    let listener = TcpListener::bind(addr).map_err(|_| "ingress_bind_failed")?;
    let bound_addr = listener.local_addr().map_err(|_| "ingress_bind_failed")?;
    let _ = crate::daemon::emit(json!({
        "ingress_listening": bound_addr.to_string(),
    }));
    // Best-effort non-blocking discovery of Discord channel display names for `screen_header`.
    let names_ctx = Arc::clone(&state.ctx);
    let _ = thread::Builder::new()
        .name("ingress-chan-names".to_owned())
        .spawn(move || {
            let mut fetched = BTreeMap::new();
            for route in &names_ctx.daemon.routes {
                if route.spec.mode != crate::daemon_config::LaneMode::Active
                    || !matches!(
                        route.spec.surface,
                        crate::daemon_config::RouteSurfaceSpec::PrivateSolo
                    )
                    || crate::collab::is_restricted_shared_domain(&route.spec.trust_domain)
                {
                    continue;
                }
                if let Some(api) = names_ctx.clients.get(&route.bot.actor_key)
                    && let Some(name) = api.fetch_channel_name(route.spec.channel)
                {
                    fetched.insert(route.spec.channel.get(), name);
                }
            }
            if !fetched.is_empty() {
                names_ctx.daemon.update_ingress_channel_names(fetched);
            }
        });
    let stop_bg = Arc::clone(&stopping);
    let handle = thread::Builder::new()
        .name("ingress-http".to_owned())
        .spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    continue;
                };
                if state.active_conns.load(Ordering::Acquire) >= MAX_CONCURRENT_CONNS {
                    reject_json_response(&mut stream, 503, None, "server_busy", None, None, None);
                    continue;
                }
                state.active_conns.fetch_add(1, Ordering::AcqRel);
                let guard = ConnGuard(Arc::clone(&state.active_conns));
                let st = Arc::clone(&state);
                let _ = thread::Builder::new()
                    .name("ingress-conn".to_owned())
                    .spawn(move || {
                        let _g = guard;
                        handle_connection(stream, st);
                    });
            }
        })
        .map_err(|_| "ingress_spawn_failed")?;
    Ok(Some(IngressServerHandle {
        addr: bound_addr,
        stopping,
        handle: Some(handle),
    }))
}
