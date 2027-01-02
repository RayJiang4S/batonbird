//! Outbound-only Reverse-WSS multiplexed tunnel (`Layer 1`, `v0.18.0`).
//!
//! Remote nodes behind NAT/corporate firewalls initiate a persistent outbound
//! WebSocket connection to the Hub's `/v1/federation/tunnel` endpoint (fronted
//! by HTTPS/WSS or local loopback WS in tests) with zero inbound ports.
//! Both Hub and Spoke reuse the exact same single-threaded short-read-timeout
//! event loop so `rustls::StreamOwned` works identically on macOS, Linux, and
//! Windows without socket cloning or deadlocks.
use super::{
    FederationManager,
    auth::{
        HDR_CF_ACCESS_CLIENT_ID, HDR_CF_ACCESS_CLIENT_SECRET, HDR_NODE, HDR_NONCE, HDR_SIGNATURE,
        HDR_TIMESTAMP, load_cf_access_headers, random_hex, sign_request,
    },
    control::{NodeTopologySnapshot, collect_local_topology_snapshot, compute_topology_digest},
    handle_federation_rpc,
};
use crate::{
    daemon::desktop_ipc::DesktopIpcContext,
    daemon_config::{FederationNodeConfig, NodeTrustTier},
    live_trace::now_epoch_secs,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tungstenite::{
    Message, WebSocket,
    handshake::client::generate_key,
    http::Request,
    protocol::{Role, WebSocketConfig},
};

pub const PATH_TUNNEL: &str = "/v1/federation/tunnel";

pub(crate) const TUNNEL_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);
pub(crate) const TUNNEL_PONG_TIMEOUT: Duration = Duration::from_secs(65);
pub(crate) const TUNNEL_TOPOLOGY_SYNC_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const TUNNEL_TOPOLOGY_CHECK_INTERVAL: Duration = Duration::from_secs(5);
pub(crate) const TUNNEL_RECONNECT_BACKOFF_SECS: &[u64] = &[1, 2, 5, 15, 30];
pub(crate) const TUNNEL_MAX_MESSAGE_BYTES: usize = 6_815_744;
const TUNNEL_READ_POLL_MS: u64 = 100;
const TUNNEL_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const TUNNEL_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const TUNNEL_OUT_QUEUE_CAP: usize = 64;
const TUNNEL_MAX_CONCURRENT_RPCS: usize = 16;
const TUNNEL_HEALTHY_RESET_SECS: u64 = 10;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum TunnelFrame {
    Request {
        req_id: String,
        method: String,
        path: String,
        #[serde(default)]
        body: Value,
    },
    Response {
        req_id: String,
        status: u16,
        #[serde(default)]
        body: Value,
    },
    TopologySync {
        snapshot: NodeTopologySnapshot,
    },
    Ping {
        ts: i64,
    },
    Pong {
        ts: i64,
    },
}

struct TunnelSessionHandle {
    seq: u64,
    out_tx: mpsc::SyncSender<TunnelFrame>,
    pending: Mutex<BTreeMap<String, mpsc::SyncSender<(u16, Value)>>>,
    closed: AtomicBool,
}

impl TunnelSessionHandle {
    fn new(seq: u64, out_tx: mpsc::SyncSender<TunnelFrame>) -> Self {
        Self {
            seq,
            out_tx,
            pending: Mutex::new(BTreeMap::new()),
            closed: AtomicBool::new(false),
        }
    }

    fn close_and_fail_pending(&self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut map) = self.pending.lock() {
            map.clear();
        }
    }

    fn enqueue(&self, frame: TunnelFrame) -> std::result::Result<(), &'static str> {
        if self.closed.load(Ordering::Acquire) {
            return Err("tunnel_disconnected");
        }
        self.out_tx.try_send(frame).map_err(|err| match err {
            mpsc::TrySendError::Full(_) => "tunnel_busy",
            mpsc::TrySendError::Disconnected(_) => "tunnel_disconnected",
        })
    }

    fn deliver_response(&self, req_id: &str, status: u16, body: Value) {
        let tx = self
            .pending
            .lock()
            .ok()
            .and_then(|mut map| map.remove(req_id));
        if let Some(sender) = tx {
            let _ = sender.try_send((status, body));
        }
    }

    fn send_request(
        &self,
        method: &str,
        path: &str,
        body: Value,
        timeout: Duration,
    ) -> std::result::Result<(u16, Value), &'static str> {
        if self.closed.load(Ordering::Acquire) {
            return Err("tunnel_disconnected");
        }
        let req_id = random_hex(12).map_err(|_| "federation_rng")?;
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let mut map = self.pending.lock().map_err(|_| "tunnel_lock")?;
            if self.closed.load(Ordering::Acquire) {
                return Err("tunnel_disconnected");
            }
            map.insert(req_id.clone(), tx);
        }
        if let Err(err) = self.enqueue(TunnelFrame::Request {
            req_id: req_id.clone(),
            method: method.to_owned(),
            path: path.to_owned(),
            body,
        }) {
            if let Ok(mut map) = self.pending.lock() {
                map.remove(&req_id);
            }
            return Err(err);
        }
        match rx.recv_timeout(timeout) {
            Ok(res) => Ok(res),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Ok(mut map) = self.pending.lock() {
                    map.remove(&req_id);
                }
                Err("tunnel_timeout")
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                if let Ok(mut map) = self.pending.lock() {
                    map.remove(&req_id);
                }
                Err("tunnel_disconnected")
            }
        }
    }
}

pub(crate) struct TunnelRegistry {
    next_seq: AtomicU64,
    sessions: Mutex<BTreeMap<String, Arc<TunnelSessionHandle>>>,
    last_seen_epoch: Mutex<BTreeMap<String, i64>>,
}

impl TunnelRegistry {
    pub(crate) fn new() -> Self {
        Self {
            next_seq: AtomicU64::new(1),
            sessions: Mutex::new(BTreeMap::new()),
            last_seen_epoch: Mutex::new(BTreeMap::new()),
        }
    }

    fn register(
        &self,
        node_id: &str,
        out_tx: mpsc::SyncSender<TunnelFrame>,
    ) -> Arc<TunnelSessionHandle> {
        let seq = self.next_seq.fetch_add(1, Ordering::AcqRel);
        let handle = Arc::new(TunnelSessionHandle::new(seq, out_tx));
        let prev = self
            .sessions
            .lock()
            .ok()
            .and_then(|mut map| map.insert(node_id.to_owned(), Arc::clone(&handle)));
        if let Some(old) = prev {
            old.close_and_fail_pending();
        }
        self.record_seen(node_id, now_epoch_secs());
        handle
    }

    fn unregister_if_current(&self, node_id: &str, seq: u64) -> bool {
        let mut removed = false;
        if let Ok(mut map) = self.sessions.lock()
            && map.get(node_id).is_some_and(|h| h.seq == seq)
            && let Some(old) = map.remove(node_id)
        {
            old.close_and_fail_pending();
            removed = true;
        }
        removed
    }

    fn record_seen(&self, node_id: &str, epoch: i64) {
        if let Ok(mut map) = self.last_seen_epoch.lock() {
            map.insert(node_id.to_owned(), epoch);
        }
    }

    pub(crate) fn has_session(&self, node_id: &str) -> bool {
        self.sessions
            .lock()
            .ok()
            .and_then(|map| map.get(node_id).cloned())
            .is_some_and(|h| !h.closed.load(Ordering::Acquire))
    }

    pub(crate) fn send_request(
        &self,
        node_id: &str,
        method: &str,
        path: &str,
        body: Value,
        timeout: Duration,
    ) -> std::result::Result<(u16, Value), &'static str> {
        let handle = self
            .sessions
            .lock()
            .ok()
            .and_then(|map| map.get(node_id).cloned())
            .ok_or("tunnel_disconnected")?;
        handle.send_request(method, path, body, timeout)
    }

    pub(crate) fn connected_node_ids(&self) -> Vec<String> {
        self.sessions
            .lock()
            .ok()
            .map(|map| {
                map.iter()
                    .filter(|(_, h)| !h.closed.load(Ordering::Acquire))
                    .map(|(k, _)| k.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn force_close_session(&self, node_id: &str) {
        if let Ok(map) = self.sessions.lock()
            && let Some(h) = map.get(node_id)
        {
            h.closed.store(true, Ordering::Release);
        }
    }
}

pub(crate) fn jittered_backoff_duration(attempt_idx: usize, seed_nanos: u32) -> Duration {
    let base_secs =
        TUNNEL_RECONNECT_BACKOFF_SECS[attempt_idx.min(TUNNEL_RECONNECT_BACKOFF_SECS.len() - 1)];
    let base_ms = base_secs.saturating_mul(1000);
    // ±20% jitter capped at 30s so reconnecting fleets do not thunder-herd.
    let pct = 80u64.saturating_add(u64::from(seed_nanos % 41));
    let jittered = base_ms.saturating_mul(pct) / 100;
    Duration::from_millis(jittered.min(30_000))
}

fn current_nanos_seed() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos()
}

fn ws_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(TUNNEL_MAX_MESSAGE_BYTES))
        .max_frame_size(Some(TUNNEL_MAX_MESSAGE_BYTES))
}

enum TunnelStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl Read for TunnelStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
        }
    }
}

impl Write for TunnelStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Tls(s) => s.flush(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ParsedTunnelUrl {
    pub(crate) is_tls: bool,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) path: String,
    pub(crate) host_header: String,
    pub(crate) full_uri: String,
}

pub(crate) fn parse_tunnel_url(raw: &str) -> std::result::Result<ParsedTunnelUrl, &'static str> {
    let trimmed = raw.trim();
    let (is_tls, rest, default_port, scheme) = if let Some(r) = trimmed.strip_prefix("wss://") {
        (true, r, 443u16, "wss")
    } else if let Some(r) = trimmed.strip_prefix("ws://") {
        (false, r, 80u16, "ws")
    } else {
        return Err("tunnel_url_invalid");
    };
    let (authority, path_raw) = match rest.split_once('/') {
        Some((auth, tail)) => (auth, format!("/{tail}")),
        None => (rest, String::new()),
    };
    let path = if path_raw.is_empty() || path_raw == "/" {
        PATH_TUNNEL.to_owned()
    } else {
        path_raw
    };
    if authority.is_empty() || authority.contains('@') {
        return Err("tunnel_url_invalid");
    }
    let (host, port) = if let Some(after_bracket) = authority.strip_prefix('[') {
        let (ipv6, port_part) = after_bracket.split_once(']').ok_or("tunnel_url_invalid")?;
        let p = if port_part.is_empty() {
            default_port
        } else {
            port_part
                .strip_prefix(':')
                .ok_or("tunnel_url_invalid")?
                .parse::<u16>()
                .map_err(|_| "tunnel_url_invalid")?
        };
        (ipv6.to_owned(), p)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        let parsed = p.parse::<u16>().map_err(|_| "tunnel_url_invalid")?;
        (h.to_owned(), parsed)
    } else {
        (authority.to_owned(), default_port)
    };
    let full_uri = format!("{scheme}://{authority}{path}");
    Ok(ParsedTunnelUrl {
        is_tls,
        host,
        port,
        path,
        host_header: authority.to_owned(),
        full_uri,
    })
}

struct ActiveRpcGuard(Arc<AtomicUsize>);

impl Drop for ActiveRpcGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn send_frame<S: Read + Write>(ws: &mut WebSocket<S>, frame: &TunnelFrame) -> io::Result<()> {
    let text = serde_json::to_string(frame)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "tunnel_encode"))?;
    if text.len() > TUNNEL_MAX_MESSAGE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "tunnel_frame_too_large",
        ));
    }
    ws.send(Message::Text(text.into()))
        .map_err(|err| io::Error::new(io::ErrorKind::BrokenPipe, err))?;
    ws.flush()
        .map_err(|err| io::Error::new(io::ErrorKind::BrokenPipe, err))
}

#[allow(clippy::too_many_arguments)]
fn run_tunnel_loop<S: Read + Write>(
    mut ws: WebSocket<S>,
    peer_node_id: String,
    ctx: Arc<DesktopIpcContext>,
    fed: Arc<FederationManager>,
    stopping: Arc<AtomicBool>,
    session: Arc<TunnelSessionHandle>,
    out_rx: mpsc::Receiver<TunnelFrame>,
    is_client: bool,
) {
    let active_rpcs = Arc::new(AtomicUsize::new(0));
    let mut last_activity = Instant::now();
    let mut last_ping = Instant::now();
    let mut last_topo_push = Instant::now();
    let mut last_topo_check = Instant::now();
    let mut last_topo_digest = String::new();
    let mut last_topo_gen = super::topology_dirty_gen();
    let peer_cfg_opt = fed.node_config(&peer_node_id).cloned();
    let is_same_owner = peer_cfg_opt
        .as_ref()
        .is_some_and(|n| n.trust_tier == NodeTrustTier::SameOwner);

    if is_client
        && is_same_owner
        && let Some(ref peer_cfg) = peer_cfg_opt
    {
        let snap = collect_local_topology_snapshot(&ctx, &fed, peer_cfg);
        last_topo_digest = compute_topology_digest(&snap);
        let _ = session.enqueue(TunnelFrame::TopologySync { snapshot: snap });
        last_topo_push = Instant::now();
        last_topo_check = Instant::now();
    }

    loop {
        if stopping.load(Ordering::Acquire) || session.closed.load(Ordering::Acquire) {
            break;
        }

        // Drain outbound frames queued by RPC callers, heartbeat, or topology sync.
        let mut send_failed = false;
        while let Ok(frame) = out_rx.try_recv() {
            if send_frame(&mut ws, &frame).is_err() {
                send_failed = true;
                break;
            }
        }
        if send_failed {
            break;
        }

        // Periodic heartbeat ping and liveness timeout.
        if last_ping.elapsed() >= TUNNEL_HEARTBEAT_INTERVAL {
            if send_frame(
                &mut ws,
                &TunnelFrame::Ping {
                    ts: now_epoch_secs(),
                },
            )
            .is_err()
            {
                break;
            }
            last_ping = Instant::now();
        }
        if last_activity.elapsed() >= TUNNEL_PONG_TIMEOUT {
            break;
        }

        // Client pushes initial + changed/periodic TopologySync for SameOwner peers.
        if is_client
            && is_same_owner
            && let Some(ref peer_cfg) = peer_cfg_opt
        {
            let cur_topo_gen = super::topology_dirty_gen();
            let topo_dirty = cur_topo_gen != last_topo_gen;
            if topo_dirty
                || last_topo_push.elapsed() >= TUNNEL_TOPOLOGY_SYNC_INTERVAL
                || last_topo_check.elapsed() >= TUNNEL_TOPOLOGY_CHECK_INTERVAL
            {
                last_topo_gen = cur_topo_gen;
                let snap = collect_local_topology_snapshot(&ctx, &fed, peer_cfg);
                let digest = compute_topology_digest(&snap);
                last_topo_check = Instant::now();
                if digest != last_topo_digest
                    || last_topo_push.elapsed() >= TUNNEL_TOPOLOGY_SYNC_INTERVAL
                {
                    last_topo_digest = digest;
                    last_topo_push = Instant::now();
                    if send_frame(&mut ws, &TunnelFrame::TopologySync { snapshot: snap }).is_err() {
                        break;
                    }
                }
            }
        }

        // Poll incoming frame with short read timeout (100ms).
        match ws.read() {
            Ok(Message::Text(text)) => {
                last_activity = Instant::now();
                fed.tunnels.record_seen(&peer_node_id, now_epoch_secs());
                let Ok(frame) = serde_json::from_str::<TunnelFrame>(text.as_str()) else {
                    continue;
                };
                match frame {
                    TunnelFrame::Ping { ts } => {
                        let _ = session.enqueue(TunnelFrame::Pong { ts });
                    }
                    TunnelFrame::Pong { .. } => {}
                    TunnelFrame::Response {
                        req_id,
                        status,
                        body,
                    } => {
                        session.deliver_response(&req_id, status, body);
                    }
                    TunnelFrame::TopologySync { snapshot } => {
                        if let Some(ref peer_cfg) = peer_cfg_opt {
                            if let Err(conflict) = fed.topology.register_snapshot(
                                &ctx.daemon,
                                &ctx.clones,
                                peer_cfg,
                                snapshot,
                            ) {
                                let _ = super::super::emit(json!({
                                    "federation_topology_conflict": conflict.node_id,
                                    "kind": conflict.kind,
                                    "conflict_id": conflict.conflict_id,
                                    "existing_owner": conflict.existing_owner,
                                }));
                            } else {
                                super::super::cockpit::notify_cockpit_dirty();
                            }
                        }
                    }
                    TunnelFrame::Request {
                        req_id,
                        method,
                        path,
                        body,
                    } => {
                        if active_rpcs.fetch_add(1, Ordering::AcqRel) >= TUNNEL_MAX_CONCURRENT_RPCS
                        {
                            active_rpcs.fetch_sub(1, Ordering::AcqRel);
                            let _ = session.enqueue(TunnelFrame::Response {
                                req_id,
                                status: 503,
                                body: json!({"ok": false, "error": "federation_busy"}),
                            });
                            continue;
                        }
                        let guard = ActiveRpcGuard(Arc::clone(&active_rpcs));
                        let ctx_c = Arc::clone(&ctx);
                        let fed_c = Arc::clone(&fed);
                        let sess_c = Arc::clone(&session);
                        let sender_c = peer_node_id.clone();
                        let _ = thread::Builder::new().name("fed-tun-rpc".to_owned()).spawn(
                            move || {
                                let _g = guard;
                                let body_len = serde_json::to_vec(&body).map_or(0, |v| v.len());
                                let (status, resp_body) = handle_federation_rpc(
                                    &ctx_c, &fed_c, &sender_c, &method, &path, &body, body_len,
                                );
                                let _ = sess_c.enqueue(TunnelFrame::Response {
                                    req_id,
                                    status,
                                    body: resp_body,
                                });
                            },
                        );
                    }
                }
            }
            Ok(Message::Ping(_)) => {
                last_activity = Instant::now();
                fed.tunnels.record_seen(&peer_node_id, now_epoch_secs());
                let _ = ws.flush();
            }
            Ok(Message::Pong(_)) => {
                last_activity = Instant::now();
                fed.tunnels.record_seen(&peer_node_id, now_epoch_secs());
            }
            Ok(Message::Close(_)) => break,
            Ok(_) => {}
            Err(tungstenite::Error::Io(err))
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        }
    }

    let _ = ws.close(None);
    let _ = ws.flush();
    if fed
        .tunnels
        .unregister_if_current(&peer_node_id, session.seq)
        && !is_client
    {
        fed.topology.mark_node_disconnected(&peer_node_id);
        super::super::cockpit::notify_cockpit_dirty();
        let _ = super::super::emit(json!({
            "federation_tunnel_disconnected": peer_node_id,
        }));
    }
}

/// Hub entry point after HTTP `101 Switching Protocols` upgrade has been sent.
pub(crate) fn serve_hub_tunnel_session(
    stream: TcpStream,
    peer_node_id: String,
    ctx: Arc<DesktopIpcContext>,
    fed: Arc<FederationManager>,
) {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(TUNNEL_READ_POLL_MS)));
    let _ = stream.set_write_timeout(Some(TUNNEL_WRITE_TIMEOUT));
    let ws = WebSocket::from_raw_socket(stream, Role::Server, Some(ws_config()));
    let (out_tx, out_rx) = mpsc::sync_channel(TUNNEL_OUT_QUEUE_CAP);
    let session = fed.tunnels.register(&peer_node_id, out_tx);
    let stopping = Arc::clone(&ctx.stopping);
    let _ = super::super::emit(json!({
        "federation_tunnel_connected": peer_node_id,
        "role": "hub",
    }));
    super::super::cockpit::notify_cockpit_dirty();
    run_tunnel_loop(ws, peer_node_id, ctx, fed, stopping, session, out_rx, false);
}

fn connect_tunnel_stream(
    parsed: &ParsedTunnelUrl,
) -> std::result::Result<TunnelStream, &'static str> {
    let mut connected = None;
    let addrs = (parsed.host.as_str(), parsed.port)
        .to_socket_addrs()
        .map_err(|_| "tunnel_dns_failed")?;
    for addr in addrs.take(4) {
        if let Ok(tcp) = TcpStream::connect_timeout(&addr, TUNNEL_CONNECT_TIMEOUT) {
            connected = Some(tcp);
            break;
        }
    }
    let tcp = connected.ok_or("tunnel_connect_failed")?;
    let _ = tcp.set_nodelay(true);
    let _ = tcp.set_read_timeout(Some(TUNNEL_CONNECT_TIMEOUT));
    let _ = tcp.set_write_timeout(Some(TUNNEL_WRITE_TIMEOUT));
    if !parsed.is_tls {
        return Ok(TunnelStream::Plain(tcp));
    }
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls = rustls::ClientConfig::builder_with_provider(
        rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_safe_default_protocol_versions()
    .map_err(|_| "tunnel_tls_init")?
    .with_root_certificates(roots)
    .with_no_client_auth();
    let server_name: rustls::pki_types::ServerName<'static> = parsed
        .host
        .clone()
        .try_into()
        .map_err(|_| "tunnel_tls_server_name")?;
    let conn = rustls::ClientConnection::new(tls.into(), server_name)
        .map_err(|_| "tunnel_tls_handshake")?;
    Ok(TunnelStream::Tls(Box::new(rustls::StreamOwned::new(
        conn, tcp,
    ))))
}

fn set_stream_poll_timeouts(stream: &TunnelStream) {
    let tcp = match stream {
        TunnelStream::Plain(s) => s,
        TunnelStream::Tls(s) => s.get_ref(),
    };
    let _ = tcp.set_read_timeout(Some(Duration::from_millis(TUNNEL_READ_POLL_MS)));
    let _ = tcp.set_write_timeout(Some(TUNNEL_WRITE_TIMEOUT));
}

fn build_signed_ws_request(
    fed: &FederationManager,
    peer: &FederationNodeConfig,
    parsed: &ParsedTunnelUrl,
) -> std::result::Result<Request<()>, &'static str> {
    let secret = fed.load_node_secret(&peer.node_id)?;
    let ts = now_epoch_secs();
    let nonce = random_hex(16)?;
    let sig = sign_request(
        &secret,
        "GET",
        &parsed.path,
        &fed.config.node_id,
        ts,
        &nonce,
        b"",
    );
    let mut builder = Request::builder()
        .method("GET")
        .uri(&parsed.full_uri)
        .header("Host", &parsed.host_header)
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", generate_key())
        .header(HDR_NODE, &fed.config.node_id)
        .header(HDR_TIMESTAMP, ts.to_string())
        .header(HDR_NONCE, nonce)
        .header(HDR_SIGNATURE, sig);
    if let Some((cf_id, cf_secret)) = load_cf_access_headers(&fed.config, peer)? {
        builder = builder
            .header(HDR_CF_ACCESS_CLIENT_ID, cf_id)
            .header(HDR_CF_ACCESS_CLIENT_SECRET, cf_secret);
    }
    builder.body(()).map_err(|_| "tunnel_request_build")
}

fn wait_reconnect_or_stop(stopping: &AtomicBool, dur: Duration) -> bool {
    let deadline = Instant::now() + dur;
    while !stopping.load(Ordering::Acquire) {
        if Instant::now() >= deadline {
            return false;
        }
        let step = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(100));
        thread::sleep(step);
    }
    true
}

/// Spawn one outbound Reverse-WSS client thread per peer configured with `tunnel_url`.
pub(crate) fn spawn_tunnel_clients(
    ctx: Arc<DesktopIpcContext>,
    fed: Arc<FederationManager>,
    stopping: Arc<AtomicBool>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    for peer in fed.config.nodes.clone() {
        let Some(ref raw_url) = peer.tunnel_url else {
            continue;
        };
        let url_owned = raw_url.clone();
        let ctx_c = Arc::clone(&ctx);
        let fed_c = Arc::clone(&fed);
        let stop_c = Arc::clone(&stopping);
        let peer_id = peer.node_id.clone();
        if let Ok(h) = thread::Builder::new()
            .name(format!("fed-tunnel-{peer_id}"))
            .spawn(move || {
                let mut backoff_idx = 0usize;
                while !stop_c.load(Ordering::Acquire) {
                    let parsed = match parse_tunnel_url(&url_owned) {
                        Ok(p) => p,
                        Err(err) => {
                            let _ = super::super::emit(json!({
                                "federation_tunnel_error": peer.node_id,
                                "error": err,
                            }));
                            break;
                        }
                    };
                    let req = match build_signed_ws_request(&fed_c, &peer, &parsed) {
                        Ok(r) => r,
                        Err(err) => {
                            let _ = super::super::emit(json!({
                                "federation_tunnel_error": peer.node_id,
                                "error": err,
                            }));
                            let delay =
                                jittered_backoff_duration(backoff_idx, current_nanos_seed());
                            if wait_reconnect_or_stop(&stop_c, delay) {
                                break;
                            }
                            if backoff_idx + 1 < TUNNEL_RECONNECT_BACKOFF_SECS.len() {
                                backoff_idx += 1;
                            }
                            continue;
                        }
                    };
                    let stream = match connect_tunnel_stream(&parsed) {
                        Ok(s) => s,
                        Err(err) => {
                            let _ = super::super::emit(json!({
                                "federation_tunnel_connect_failed": peer.node_id,
                                "error": err,
                            }));
                            let delay =
                                jittered_backoff_duration(backoff_idx, current_nanos_seed());
                            if wait_reconnect_or_stop(&stop_c, delay) {
                                break;
                            }
                            if backoff_idx + 1 < TUNNEL_RECONNECT_BACKOFF_SECS.len() {
                                backoff_idx += 1;
                            }
                            continue;
                        }
                    };
                    let (ws, _) = match tungstenite::client::client_with_config(
                        req,
                        stream,
                        Some(ws_config()),
                    ) {
                        Ok(pair) => pair,
                        Err(_) => {
                            let _ = super::super::emit(json!({
                                "federation_tunnel_handshake_failed": peer.node_id,
                            }));
                            let delay =
                                jittered_backoff_duration(backoff_idx, current_nanos_seed());
                            if wait_reconnect_or_stop(&stop_c, delay) {
                                break;
                            }
                            if backoff_idx + 1 < TUNNEL_RECONNECT_BACKOFF_SECS.len() {
                                backoff_idx += 1;
                            }
                            continue;
                        }
                    };
                    set_stream_poll_timeouts(ws.get_ref());
                    let (out_tx, out_rx) = mpsc::sync_channel(TUNNEL_OUT_QUEUE_CAP);
                    let session = fed_c.tunnels.register(&peer.node_id, out_tx);
                    let connected_at = Instant::now();
                    let _ = super::super::emit(json!({
                        "federation_tunnel_connected": peer.node_id,
                        "role": "spoke",
                    }));
                    super::super::cockpit::notify_cockpit_dirty();
                    run_tunnel_loop(
                        ws,
                        peer.node_id.clone(),
                        Arc::clone(&ctx_c),
                        Arc::clone(&fed_c),
                        Arc::clone(&stop_c),
                        session,
                        out_rx,
                        true,
                    );
                    if stop_c.load(Ordering::Acquire) {
                        break;
                    }
                    if connected_at.elapsed().as_secs() >= TUNNEL_HEALTHY_RESET_SECS {
                        backoff_idx = 0;
                    } else if backoff_idx + 1 < TUNNEL_RECONNECT_BACKOFF_SECS.len() {
                        backoff_idx += 1;
                    }
                    let delay = jittered_backoff_duration(backoff_idx, current_nanos_seed());
                    if wait_reconnect_or_stop(&stop_c, delay) {
                        break;
                    }
                }
            })
        {
            handles.push(h);
        }
    }
    handles
}
