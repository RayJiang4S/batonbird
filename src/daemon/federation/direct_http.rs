//! Bounded HTTP/1.1 federation client and server listener with seamless
//! WebSocket upgrade on `GET /v1/federation/tunnel` on the same single port.
use super::{
    FederationManager,
    auth::{
        HDR_CF_ACCESS_CLIENT_ID, HDR_CF_ACCESS_CLIENT_SECRET, HDR_NODE, HDR_NONCE, HDR_SIGNATURE,
        HDR_TIMESTAMP, authenticate_request, load_cf_access_headers, random_hex, sign_request,
    },
    handle_federation_rpc,
    reverse_tunnel::{PATH_TUNNEL, serve_hub_tunnel_session, spawn_tunnel_clients},
};
use crate::{
    daemon::desktop_ipc::DesktopIpcContext,
    daemon_config::{FederationNodeConfig, validate_federation_listen_addr},
    lane_runtime::Result,
    live_trace::now_epoch_secs,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};
use ureq::{Agent, http::Request};

pub(crate) const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;
pub(crate) const MAX_CONCURRENT_CONNS: usize = 32;
pub(crate) const SERVER_IO_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const CLIENT_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const HEALTH_HTTP_TIMEOUT: Duration = Duration::from_secs(3);
pub(crate) const MAX_RESPONSE_BODY_BYTES: u64 = 128 * 1024;
const MAX_BIND_ERROR_CHARS: usize = 160;
const MAX_CONSECUTIVE_ACCEPT_ERRORS: u32 = 3;
pub(crate) const FEDERATION_BIND_BACKOFF_SECS: &[u64] = &[2, 5, 15, 30];

fn format_bind_error(err: &std::io::Error) -> String {
    let raw = format!("{:?}: {err}", err.kind());
    raw.chars().take(MAX_BIND_ERROR_CHARS).collect()
}

pub(crate) fn build_http_agent(timeout: Duration) -> Agent {
    Agent::config_builder()
        .https_only(false)
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(timeout))
        .max_response_header_size(MAX_HTTP_HEADER_BYTES)
        .build()
        .into()
}

pub(crate) fn send_signed_json_http(
    fed: &FederationManager,
    node: &FederationNodeConfig,
    method: &str,
    path: &str,
    body: Vec<u8>,
    timeout: Duration,
) -> Result<(u16, Value)> {
    let secret = fed.load_node_secret(&node.node_id)?;
    let ts = now_epoch_secs();
    let nonce = random_hex(16)?;
    let sig = sign_request(
        &secret,
        method,
        path,
        &fed.config.node_id,
        ts,
        &nonce,
        &body,
    );
    let uri = format!("{}{}", node.base_url.trim_end_matches('/'), path);
    let mut builder = Request::builder()
        .method(method)
        .uri(&uri)
        .header("Content-Type", "application/json")
        .header(HDR_NODE, &fed.config.node_id)
        .header(HDR_TIMESTAMP, ts.to_string())
        .header(HDR_NONCE, nonce)
        .header(HDR_SIGNATURE, sig);
    if let Some((cf_id, cf_secret)) = load_cf_access_headers(&fed.config, node)? {
        builder = builder
            .header(HDR_CF_ACCESS_CLIENT_ID, cf_id)
            .header(HDR_CF_ACCESS_CLIENT_SECRET, cf_secret);
    }
    let req = builder.body(body).map_err(|_| "federation_request_build")?;
    let mut resp = if timeout <= HEALTH_HTTP_TIMEOUT {
        fed.health_agent.run(req)
    } else if timeout <= CLIENT_HTTP_TIMEOUT {
        fed.http_agent.run(req)
    } else {
        build_http_agent(timeout).run(req)
    }
    .map_err(|_| "federation_transport")?;
    let status = resp.status().as_u16();
    let raw = resp
        .body_mut()
        .with_config()
        .limit(MAX_RESPONSE_BODY_BYTES)
        .read_to_vec()
        .map_err(|_| "federation_response_read")?;
    let parsed = serde_json::from_slice::<Value>(&raw).unwrap_or(Value::Null);
    Ok((status, parsed))
}

pub(crate) struct ActiveConnGuard(pub(crate) Arc<AtomicUsize>);

impl Drop for ActiveConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn write_http_json(stream: &mut TcpStream, status: u16, reason: &str, payload: &Value) {
    let body = serde_json::to_vec(payload).unwrap_or_else(|_| b"{}".to_vec());
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&body);
    let _ = stream.flush();
    // Send FIN cleanly so clients sending oversized bodies (413) receive the JSON response
    // rather than hitting TCP RST when unread request bytes remain buffered.
    let _ = stream.shutdown(Shutdown::Write);
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        413 => "Payload Too Large",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Error",
    }
}

enum ReadRequestResult {
    Ok {
        method: String,
        path: String,
        headers: BTreeMap<String, String>,
        body: Vec<u8>,
    },
    TooLarge,
    BadRequest(&'static str),
}

fn read_http_request(stream: &mut TcpStream, max_body_bytes: usize) -> ReadRequestResult {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        match stream.read(&mut tmp) {
            Ok(0) => return ReadRequestResult::BadRequest("empty_request"),
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos;
                }
                if buf.len() > MAX_HTTP_HEADER_BYTES {
                    return ReadRequestResult::TooLarge;
                }
            }
            Err(_) => return ReadRequestResult::BadRequest("read_error"),
        }
    };
    let head_bytes = &buf[..header_end];
    let Ok(head_str) = std::str::from_utf8(head_bytes) else {
        return ReadRequestResult::BadRequest("bad_header_utf8");
    };
    let mut lines = head_str.split("\r\n");
    let Some(req_line) = lines.next() else {
        return ReadRequestResult::BadRequest("missing_request_line");
    };
    let mut parts = req_line.split_whitespace();
    let (Some(method), Some(raw_target), Some(_version)) =
        (parts.next(), parts.next(), parts.next())
    else {
        return ReadRequestResult::BadRequest("malformed_request_line");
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
    if headers
        .get("transfer-encoding")
        .is_some_and(|v| !v.is_empty())
    {
        return ReadRequestResult::BadRequest("chunked_forbidden");
    }
    let content_len = match headers.get("content-length") {
        Some(v) => match v.parse::<usize>() {
            Ok(n) => n,
            Err(_) => return ReadRequestResult::BadRequest("bad_content_length"),
        },
        None => 0,
    };
    let effective_max_body = if path == crate::daemon::teleport::rpc::PATH_CONTROL_TELEPORT_CHUNK {
        max_body_bytes.max(crate::daemon::teleport::rpc::TELEPORT_CHUNK_MAX_BODY_BYTES)
    } else if path == super::control::PATH_CONTROL_INGRESS_FORWARD {
        max_body_bytes.max(super::control::INGRESS_FORWARD_MAX_BODY_BYTES)
    } else {
        max_body_bytes
    };
    if content_len > effective_max_body {
        return ReadRequestResult::TooLarge;
    }
    let body_start = header_end + 4;
    let mut body = buf[body_start..].to_vec();
    while body.len() < content_len {
        let need = (content_len - body.len()).min(tmp.len());
        match stream.read(&mut tmp[..need]) {
            Ok(0) => return ReadRequestResult::BadRequest("truncated_body"),
            Ok(n) => body.extend_from_slice(&tmp[..n]),
            Err(_) => return ReadRequestResult::BadRequest("read_error"),
        }
    }
    if body.len() > content_len {
        body.truncate(content_len);
    }
    ReadRequestResult::Ok {
        method: method.to_owned(),
        path,
        headers,
        body,
    }
}

pub(crate) fn handle_connection(
    mut stream: TcpStream,
    ctx: Arc<DesktopIpcContext>,
    fed: Arc<FederationManager>,
) {
    let _ = stream.set_read_timeout(Some(SERVER_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(SERVER_IO_TIMEOUT));
    let (method, path, headers, body) =
        match read_http_request(&mut stream, fed.config.max_body_bytes) {
            ReadRequestResult::Ok {
                method,
                path,
                headers,
                body,
            } => (method, path, headers, body),
            ReadRequestResult::TooLarge => {
                write_http_json(
                    &mut stream,
                    413,
                    "Payload Too Large",
                    &json!({"ok": false, "error": "body_too_large"}),
                );
                return;
            }
            ReadRequestResult::BadRequest(err) => {
                write_http_json(
                    &mut stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "error": err}),
                );
                return;
            }
        };

    let sender_node = match authenticate_request(&fed, &method, &path, &headers, &body) {
        Ok(n) => n,
        Err(err) => {
            write_http_json(
                &mut stream,
                401,
                "Unauthorized",
                &json!({"ok": false, "error": err}),
            );
            return;
        }
    };

    // Single-port Reverse-WSS upgrade on `GET /v1/federation/tunnel`.
    if method == "GET" && path == PATH_TUNNEL {
        let is_ws_upgrade = headers
            .get("upgrade")
            .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
        let Some(ws_key) = headers.get("sec-websocket-key").filter(|k| !k.is_empty()) else {
            write_http_json(
                &mut stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": "missing_ws_key"}),
            );
            return;
        };
        if !is_ws_upgrade || !body.is_empty() {
            write_http_json(
                &mut stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": "invalid_ws_upgrade"}),
            );
            return;
        }
        let accept = tungstenite::handshake::derive_accept_key(ws_key.as_bytes());
        let resp_head = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        if stream.write_all(resp_head.as_bytes()).is_err() || stream.flush().is_err() {
            return;
        }
        serve_hub_tunnel_session(stream, sender_node, ctx, fed);
        return;
    }

    let body_json = if body.is_empty() {
        Value::Null
    } else {
        match serde_json::from_slice::<Value>(&body) {
            Ok(v) => v,
            Err(_) => {
                write_http_json(
                    &mut stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "error": "bad_payload"}),
                );
                return;
            }
        }
    };

    let (status, payload) = handle_federation_rpc(
        &ctx,
        &fed,
        &sender_node,
        &method,
        &path,
        &body_json,
        body.len(),
    );
    write_http_json(&mut stream, status, reason_phrase(status), &payload);
}

pub(crate) struct FederationServerHandle {
    fed: Arc<FederationManager>,
    #[cfg(test)]
    pub(crate) local_addr: Option<SocketAddr>,
    pub(crate) listener_handle: Option<JoinHandle<()>>,
    tunnel_handles: Vec<JoinHandle<()>>,
}

impl FederationServerHandle {
    pub(crate) fn wake_and_join(self) {
        self.fed.wake_listener();
        if let Some(h) = self.listener_handle {
            let _ = h.join();
        }
        for th in self.tunnel_handles {
            let _ = th.join();
        }
    }
}

pub(crate) fn spawn_federation_server(
    ctx: Arc<DesktopIpcContext>,
    stopping: Arc<AtomicBool>,
) -> Result<Option<FederationServerHandle>> {
    let schedule: Vec<Duration> = FEDERATION_BIND_BACKOFF_SECS
        .iter()
        .map(|&s| Duration::from_secs(s))
        .collect();
    spawn_federation_server_with_backoff(ctx, stopping, schedule)
}

pub(crate) fn spawn_federation_server_with_backoff(
    ctx: Arc<DesktopIpcContext>,
    stopping: Arc<AtomicBool>,
    backoff_schedule: Vec<Duration>,
) -> Result<Option<FederationServerHandle>> {
    let Some(fed) = ctx.federation.clone() else {
        return Ok(None);
    };
    let tunnel_handles =
        spawn_tunnel_clients(Arc::clone(&ctx), Arc::clone(&fed), Arc::clone(&stopping));
    if fed.config.listen_addr.trim().is_empty() {
        fed.record_outbound_only();
        let _ = super::super::emit(json!({
            "federation_outbound_only": fed.config.node_id,
        }));
        return Ok(Some(FederationServerHandle {
            fed,
            #[cfg(test)]
            local_addr: None,
            listener_handle: None,
            tunnel_handles,
        }));
    }

    let bind_addr = validate_federation_listen_addr(&fed.config.listen_addr)?;
    let schedule = if backoff_schedule.is_empty() {
        vec![Duration::from_secs(2)]
    } else {
        backoff_schedule
    };
    #[cfg_attr(not(test), allow(unused_variables))]
    let (initial_listener, local_addr) = match TcpListener::bind(bind_addr) {
        Ok(listener) => match listener.local_addr() {
            Ok(addr) => {
                fed.record_bind_success(addr, false);
                let _ = super::super::emit(json!({
                    "federation_listening": addr.to_string(),
                }));
                (Some(listener), Some(addr))
            }
            Err(err) => {
                let msg = format_bind_error(&err);
                fed.record_bind_failure(msg.clone());
                let _ = super::super::emit(json!({
                    "federation_bind_deferred": bind_addr.to_string(),
                    "error": msg,
                    "retry_in_ms": schedule[0].as_millis() as u64,
                }));
                (None, None)
            }
        },
        Err(err) => {
            let msg = format_bind_error(&err);
            fed.record_bind_failure(msg.clone());
            let _ = super::super::emit(json!({
                "federation_bind_deferred": bind_addr.to_string(),
                "error": msg,
                "retry_in_ms": schedule[0].as_millis() as u64,
            }));
            (None, None)
        }
    };
    let active_conns = Arc::new(AtomicUsize::new(0));
    let fed_for_handle = Arc::clone(&fed);
    let handle = thread::Builder::new()
        .name("federation-http".to_owned())
        .spawn(move || {
            let mut current = initial_listener;
            let mut backoff_idx = 0usize;
            while !stopping.load(Ordering::Acquire) {
                let listener = match current.take() {
                    Some(l) => l,
                    None => {
                        let delay = schedule[backoff_idx];
                        if fed.wait_backoff_or_stop(&stopping, delay) {
                            break;
                        }
                        match TcpListener::bind(bind_addr) {
                            Ok(l) => match l.local_addr() {
                                Ok(addr) => {
                                    let rebind_count = fed.record_bind_success(addr, true);
                                    backoff_idx = 0;
                                    let _ = super::super::emit(json!({
                                        "federation_listening": addr.to_string(),
                                        "rebound": true,
                                        "rebind_count": rebind_count,
                                    }));
                                    l
                                }
                                Err(err) => {
                                    let msg = format_bind_error(&err);
                                    let attempts = fed.record_bind_failure(msg.clone());
                                    if backoff_idx + 1 < schedule.len() {
                                        backoff_idx += 1;
                                    }
                                    let _ = super::super::emit(json!({
                                        "federation_bind_retry_failed": bind_addr.to_string(),
                                        "error": msg,
                                        "attempts": attempts,
                                        "next_retry_ms": schedule[backoff_idx].as_millis() as u64,
                                    }));
                                    continue;
                                }
                            },
                            Err(err) => {
                                let msg = format_bind_error(&err);
                                let attempts = fed.record_bind_failure(msg.clone());
                                if backoff_idx + 1 < schedule.len() {
                                    backoff_idx += 1;
                                }
                                let _ = super::super::emit(json!({
                                    "federation_bind_retry_failed": bind_addr.to_string(),
                                    "error": msg,
                                    "attempts": attempts,
                                    "next_retry_ms": schedule[backoff_idx].as_millis() as u64,
                                }));
                                continue;
                            }
                        }
                    }
                };
                let mut consecutive_accept_errs: u32 = 0;
                loop {
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            consecutive_accept_errs = 0;
                            if stopping.load(Ordering::Acquire) {
                                break;
                            }
                            if active_conns.fetch_add(1, Ordering::AcqRel) >= MAX_CONCURRENT_CONNS {
                                active_conns.fetch_sub(1, Ordering::AcqRel);
                                write_http_json(
                                    &mut stream,
                                    503,
                                    "Service Unavailable",
                                    &json!({"ok": false, "error": "federation_busy"}),
                                );
                                continue;
                            }
                            let guard = ActiveConnGuard(Arc::clone(&active_conns));
                            let ctx_c = Arc::clone(&ctx);
                            let fed_c = Arc::clone(&fed);
                            let _ = thread::Builder::new().name("fed-conn".to_owned()).spawn(
                                move || {
                                    let _g = guard;
                                    handle_connection(stream, ctx_c, fed_c);
                                },
                            );
                        }
                        Err(err) => {
                            if stopping.load(Ordering::Acquire) {
                                break;
                            }
                            if err.kind() == std::io::ErrorKind::Interrupted {
                                continue;
                            }
                            consecutive_accept_errs = consecutive_accept_errs.saturating_add(1);
                            if consecutive_accept_errs >= MAX_CONSECUTIVE_ACCEPT_ERRORS {
                                let msg = format!("accept: {}", format_bind_error(&err));
                                fed.record_listener_lost(msg.clone());
                                let _ = super::super::emit(json!({
                                    "federation_listener_lost": bind_addr.to_string(),
                                    "error": msg,
                                }));
                                break;
                            }
                            if fed.wait_backoff_or_stop(&stopping, Duration::from_millis(50)) {
                                break;
                            }
                        }
                    }
                }
            }
        })
        .map_err(|_| "federation_thread_failed")?;
    Ok(Some(FederationServerHandle {
        fed: fed_for_handle,
        #[cfg(test)]
        local_addr,
        listener_handle: Some(handle),
        tunnel_handles,
    }))
}

pub(crate) fn wake_federation_server(addr: SocketAddr) {
    if let Ok(stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
        let _ = stream.shutdown(Shutdown::Both);
    }
}
