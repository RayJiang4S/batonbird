//! Dual-node loopback attack/defense and `v0.18.0` Same-Owner Multi-Node /
//! Reverse-WSS tunnel integration tests.
use super::{
    auth::{
        HDR_NODE, HDR_NONCE, HDR_SIGNATURE, HDR_TIMESTAMP, load_cf_access_headers, random_hex,
        resolve_cf_access_headers_with, sha256_hex, sign_request,
    },
    control::{
        NodeTopologySnapshot, PATH_CONTROL_AUTOCOMPLETE, PATH_CONTROL_COMPONENT, PATH_CONTROL_JOBS,
        PATH_CONTROL_JOBS_DISPATCH, PATH_CONTROL_QUOTA, PATH_CONTROL_SLASH,
        PATH_CONTROL_STATUS_ALL, RemoteBotSummary, RemoteCloneSummary, RemoteRouteSummary,
    },
    direct_http::{
        ActiveConnGuard, FEDERATION_BIND_BACKOFF_SECS, handle_connection, spawn_federation_server,
        spawn_federation_server_with_backoff, wake_federation_server,
    },
    leases::InboundReplyGrant,
    reverse_tunnel::{PATH_TUNNEL, TunnelFrame, jittered_backoff_duration, parse_tunnel_url},
    *,
};
use crate::{
    daemon::telemetry::DaemonTelemetry,
    daemon_config::{
        DaemonConfig, FederationConfig, FederationNodeConfig, NodeTrustTier, ValidatedDaemon,
        is_valid_federation_tunnel_url, validate_federation_listen_addr,
    },
    desktop_pull::{DesktopHub, DesktopQueue},
    i18n::Locale,
};
use std::{
    fs,
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    path::PathBuf,
    sync::atomic::AtomicUsize,
    thread::JoinHandle,
};

struct TestNode {
    dir: PathBuf,
    addr: SocketAddr,
    stopping: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    ctx: Arc<DesktopIpcContext>,
    hub: Arc<DesktopHub>,
    fed: Arc<FederationManager>,
}

impl Drop for TestNode {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.fed.wake_listener();
        wake_federation_server(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-fed-{tag}-{}-{}",
        std::process::id(),
        next_local_msg_id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[allow(clippy::too_many_arguments)]
fn build_node(
    tag: &str,
    node_id: &str,
    peer_node_id: &str,
    peer_url: &str,
    actors: &[&str],
    allow_out: &[(&str, &str)],
    allow_in: &[(&str, &str)],
    secret: &[u8],
    reply_ttl_secs: u64,
    max_body_bytes: usize,
) -> TestNode {
    let dir = temp_dir(tag);
    let state_dir = dir.join("state");
    let local_peers: Vec<Value> = actors
        .iter()
        .map(|a| {
            json!({
                "actor_key": a,
                "display_name": a,
                "trust_domain": "personal",
                "queue_dir": dir.join(format!("q-{a}"))
            })
        })
        .collect();
    let out_rules: Vec<Value> = allow_out
        .iter()
        .map(|(f, t)| json!({"from_actor": f, "to_actor": t}))
        .collect();
    let in_rules: Vec<Value> = allow_in
        .iter()
        .map(|(f, t)| json!({"from_actor": f, "to_actor": t}))
        .collect();
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": state_dir,
        "local_peers": local_peers,
        "federation": {
            "enabled": true,
            "node_id": node_id,
            "listen_addr": "127.0.0.1:0",
            "default_reply_ttl_secs": reply_ttl_secs,
            "max_clock_skew_secs": 60,
            "max_body_bytes": max_body_bytes,
            "nodes": [
                {
                    "node_id": peer_node_id,
                    "base_url": peer_url,
                    "secret_env": "BATONBIRD_TEST_FED_SECRET",
                    "allow_outbound_to": out_rules,
                    "allow_inbound_from": in_rules
                }
            ]
        },
        "bots": [
            {"actor_key": "bot-main", "bot": 10, "keychain_service": "svc", "keychain_account": "acct"}
        ],
        "routes": [
            {
                "lane_key": "bot-main-solo",
                "channel": 100,
                "bot_actor": "bot-main",
                "mode": "disabled",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-bot"), "conversation": "11111111-2222-3333-4444-555555555555"}
            }
        ]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let mut qs = BTreeMap::new();
    for a in actors {
        qs.insert(
            (*a).to_owned(),
            DesktopQueue::open(&dir.join(format!("q-{a}"))).unwrap(),
        );
    }
    let hub = Arc::new(DesktopHub::new(qs));
    let mut overrides = BTreeMap::new();
    overrides.insert(peer_node_id.to_owned(), secret.to_vec());
    let fed = Arc::new(
        FederationManager::open_with_config(
            daemon.config.federation.clone().unwrap(),
            &daemon.config.state_dir,
            overrides,
        )
        .unwrap(),
    );
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let model_catalog = Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
        &daemon,
    ));
    let stopping = Arc::new(AtomicBool::new(false));
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry,
        socket_path: dir.join("d.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
        overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        )),
        model_catalog,
        explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::clone(&stopping),
    });
    let srv = spawn_federation_server(Arc::clone(&ctx), Arc::clone(&stopping))
        .unwrap()
        .unwrap();
    let addr = srv.local_addr.unwrap();
    let handle = srv.listener_handle;
    TestNode {
        dir,
        addr,
        stopping,
        handle,
        ctx,
        hub,
        fed,
    }
}

fn build_pair(reply_ttl_secs: u64, max_body_bytes: usize) -> (TestNode, TestNode, Vec<u8>) {
    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let mut node_b = build_node(
        "b",
        "host-b",
        "host-a",
        "http://127.0.0.1:9",
        &["coordinator", "other"],
        &[],
        &[("lead-main", "coordinator")],
        &secret,
        reply_ttl_secs,
        max_body_bytes,
    );
    let url_b = format!("http://{}", node_b.addr);
    let mut node_a = build_node(
        "a",
        "host-a",
        "host-b",
        &url_b,
        &["lead-main", "other"],
        &[("lead-main", "coordinator")],
        &[],
        &secret,
        reply_ttl_secs,
        max_body_bytes,
    );
    let old_url_a = format!("http://{}", node_a.addr);
    node_b.stopping.store(true, Ordering::Release);
    wake_federation_server(node_b.addr);
    if let Some(h) = node_b.handle.take() {
        let _ = h.join();
    }
    let mut node_b = build_node(
        "b2",
        "host-b",
        "host-a",
        &old_url_a,
        &["coordinator", "other"],
        &[],
        &[("lead-main", "coordinator")],
        &secret,
        reply_ttl_secs,
        max_body_bytes,
    );
    let real_url_b = format!("http://{}", node_b.addr);
    node_a.stopping.store(true, Ordering::Release);
    wake_federation_server(node_a.addr);
    if let Some(h) = node_a.handle.take() {
        let _ = h.join();
    }
    let node_a = build_node(
        "a2",
        "host-a",
        "host-b",
        &real_url_b,
        &["lead-main", "other"],
        &[("lead-main", "coordinator")],
        &[],
        &secret,
        reply_ttl_secs,
        max_body_bytes,
    );
    let final_url_a = format!("http://{}", node_a.addr);
    let mut cfg_b = node_b.fed.config.clone();
    cfg_b.nodes[0].base_url = final_url_a;
    let mut ov_b = BTreeMap::new();
    ov_b.insert("host-a".to_owned(), secret.clone());
    let fed_b = Arc::new(
        FederationManager::open_with_config(cfg_b, &node_b.dir.join("state"), ov_b).unwrap(),
    );
    let stopping_b = Arc::new(AtomicBool::new(false));
    node_b.stopping.store(true, Ordering::Release);
    wake_federation_server(node_b.addr);
    if let Some(h) = node_b.handle.take() {
        let _ = h.join();
    }
    let ctx_b = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&node_b.ctx.daemon),
        hub: node_b.ctx.hub.clone(),
        telemetry: Arc::clone(&node_b.ctx.telemetry),
        socket_path: node_b.ctx.socket_path.clone(),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&node_b.ctx.clones),
        conv_locks: Arc::clone(&node_b.ctx.conv_locks),
        overrides: Arc::clone(&node_b.ctx.overrides),
        model_catalog: Arc::clone(&node_b.ctx.model_catalog),
        explicit_handbacks: Arc::clone(&node_b.ctx.explicit_handbacks),
        ask_store: Arc::clone(&node_b.ctx.ask_store),
        session_pool: Arc::clone(&node_b.ctx.session_pool),
        lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&fed_b)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::clone(&stopping_b),
    });
    let listener_b = TcpListener::bind(node_b.addr).unwrap();
    let addr_b = listener_b.local_addr().unwrap();
    let ctx_srv = Arc::clone(&ctx_b);
    let fed_srv = Arc::clone(&fed_b);
    let stop_srv = Arc::clone(&stopping_b);
    let active_conns = Arc::new(AtomicUsize::new(0));
    let handle_b = thread::spawn(move || {
        for incoming in listener_b.incoming() {
            if stop_srv.load(Ordering::Acquire) {
                break;
            }
            let Ok(stream) = incoming else {
                continue;
            };
            let g = ActiveConnGuard(Arc::clone(&active_conns));
            let cc = Arc::clone(&ctx_srv);
            let ff = Arc::clone(&fed_srv);
            thread::spawn(move || {
                let _g = g;
                handle_connection(stream, cc, ff);
            });
        }
    });
    let final_b = TestNode {
        dir: std::mem::replace(&mut node_b.dir, temp_dir("empty-b")),
        addr: addr_b,
        stopping: stopping_b,
        handle: Some(handle_b),
        ctx: ctx_b,
        hub: Arc::clone(&node_b.hub),
        fed: fed_b,
    };
    (node_a, final_b, secret)
}

#[allow(clippy::too_many_arguments)]
fn raw_signed_request(
    addr: SocketAddr,
    secret: &[u8],
    sender_node: &str,
    method: &str,
    path: &str,
    ts: i64,
    nonce: &str,
    body: &[u8],
    sig_override: Option<&str>,
) -> (u16, Value) {
    let sig = sig_override
        .map(str::to_owned)
        .unwrap_or_else(|| sign_request(secret, method, path, sender_node, ts, nonce, body));
    let mut stream = TcpStream::connect(addr).unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{HDR_NODE}: {sender_node}\r\n{HDR_TIMESTAMP}: {ts}\r\n{HDR_NONCE}: {nonce}\r\n{HDR_SIGNATURE}: {sig}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    let _ = stream.write_all(body);
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Write);
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw);
    let (hdr, bdy) = text.split_once("\r\n\r\n").unwrap();
    let status: u16 = hdr
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let json_body: Value = serde_json::from_str(bdy).unwrap_or(Value::Null);
    (status, json_body)
}

#[test]
fn federation_all_8_loopback_attack_defense_cases() {
    let (a, b, secret) = build_pair(1800, 131_072);
    let stop = Arc::new(AtomicBool::new(false));

    let d1 = super::super::peer_bus::handle_peer_send(
        &a.ctx,
        "lead-main",
        "host-b:coordinator",
        "dispatch",
        Some("t-fed-1"),
        "Run read-only audit",
        false,
    );
    assert_eq!(d1["ok"], true, "dispatch failed: {d1}");
    assert_eq!(d1["mode"], "federated_dispatch");
    let w_b = b
        .hub
        .wait_for_next("coordinator", true, Some(Duration::from_secs(1)), &stop)
        .unwrap();
    assert!(
        w_b["item"]["prompt"].as_str().unwrap().contains(
            "[FEDERATED_DISPATCH | from=host-a:lead-main | intent=dispatch | thread=t-fed-1 | reply_only=1]"
        )
    );
    let leases_path = a.dir.join("state/federation/leases.json");
    let inbound_path = b.dir.join("state/federation/inbound_replies.json");
    assert!(leases_path.exists());
    assert!(inbound_path.exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&leases_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(&inbound_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let grant_token = b
        .fed
        .inbound_replies
        .peek_grant(
            "t-fed-1",
            "coordinator",
            "host-a",
            "lead-main",
            now_epoch_secs(),
        )
        .unwrap()
        .reply_token;
    let leases_raw = fs::read_to_string(&leases_path).unwrap();
    assert!(!leases_raw.contains(&grant_token));
    assert!(leases_raw.contains(&sha256_hex(grant_token.as_bytes())));

    let r1 = super::super::peer_bus::handle_peer_send(
        &b.ctx,
        "coordinator",
        "host-a:lead-main",
        "handback",
        Some("t-fed-1"),
        "Audit green",
        true,
    );
    assert_eq!(r1["ok"], true, "handback failed: {r1}");
    assert_eq!(r1["mode"], "federated_reply");
    let w_a = a
        .hub
        .wait_for_next("lead-main", true, Some(Duration::from_secs(1)), &stop)
        .unwrap();
    assert!(
        w_a["item"]["prompt"]
            .as_str()
            .unwrap()
            .contains("[FEDERATED_REPLY | from=host-b:coordinator | thread=t-fed-1]")
    );

    let st = a.fed.status_snapshot();
    assert_eq!(st["ok"], true);
    assert_eq!(st["nodes"][0]["reachable"], true);
    assert_eq!(st["nodes"][0]["version"], env!("CARGO_PKG_VERSION"));
    assert!(st["nodes"][0].get("lanes").is_none());
    assert!(st["nodes"][0].get("bots").is_none());

    // Replay consumed reply_token -> 403.
    let replay_body = serde_json::to_vec(&json!({
        "thread_id": "t-fed-1",
        "from_actor": "coordinator",
        "to_actor": "lead-main",
        "text": "replayed reply",
        "reply_token": grant_token,
    }))
    .unwrap();
    let (replay_status, replay_json) = raw_signed_request(
        a.addr,
        &secret,
        "host-b",
        "POST",
        PATH_REPLY,
        now_epoch_secs(),
        &random_hex(16).unwrap(),
        &replay_body,
        None,
    );
    assert_eq!(replay_status, 403, "expected 403 replay: {replay_json}");
    assert_eq!(replay_json["error"], "reply_token_invalid");

    // Reverse unsolicited dispatch/notify -> denied.
    let rev_cli = super::super::peer_bus::handle_peer_send(
        &b.ctx,
        "coordinator",
        "host-a:lead-main",
        "dispatch",
        Some("t-rev"),
        "reverse attempt",
        false,
    );
    assert_eq!(rev_cli["error"], "federation_outbound_denied");
    let rev_notify = super::super::peer_bus::handle_peer_send(
        &b.ctx,
        "coordinator",
        "host-a:lead-main",
        "notify",
        Some("t-rev"),
        "reverse notify",
        false,
    );
    assert_eq!(rev_notify["error"], "federation_intent_forbidden");
    let rev_body = serde_json::to_vec(&json!({
        "thread_id": "t-rev",
        "intent": "dispatch",
        "from_actor": "coordinator",
        "to_actor": "lead-main",
        "text": "unsolicited",
        "reply_token": random_hex(32).unwrap(),
        "expires_epoch": now_epoch_secs() + 600,
    }))
    .unwrap();
    let (rev_status, rev_json) = raw_signed_request(
        a.addr,
        &secret,
        "host-b",
        "POST",
        PATH_DISPATCH,
        now_epoch_secs(),
        &random_hex(16).unwrap(),
        &rev_body,
        None,
    );
    assert_eq!(rev_status, 403, "expected 403 reverse: {rev_json}");
    assert_eq!(rev_json["error"], "federation_inbound_denied");

    // CrossOwnerPeer is denied access to control-plane endpoints (`403`).
    let (ctrl_status, ctrl_json) = raw_signed_request(
        b.addr,
        &secret,
        "host-a",
        "POST",
        PATH_CONTROL_STATUS_ALL,
        now_epoch_secs(),
        &random_hex(16).unwrap(),
        b"{}",
        None,
    );
    assert_eq!(ctrl_status, 403, "expected 403 control: {ctrl_json}");
    assert_eq!(ctrl_json["error"], "federation_control_forbidden");

    // Non-whitelisted peers rejected.
    let nw_src = super::super::peer_bus::handle_peer_send(
        &a.ctx,
        "other",
        "host-b:coordinator",
        "dispatch",
        Some("t-nw1"),
        "bad src",
        false,
    );
    assert_eq!(nw_src["error"], "federation_outbound_denied");
    let nw_dst = super::super::peer_bus::handle_peer_send(
        &a.ctx,
        "lead-main",
        "host-b:other",
        "dispatch",
        Some("t-nw2"),
        "bad dst",
        false,
    );
    assert_eq!(nw_dst["error"], "federation_outbound_denied");
    let nw_body = serde_json::to_vec(&json!({
        "thread_id": "t-nw-http",
        "intent": "dispatch",
        "from_actor": "other",
        "to_actor": "coordinator",
        "text": "unauthorized sender",
        "reply_token": random_hex(32).unwrap(),
        "expires_epoch": now_epoch_secs() + 600,
    }))
    .unwrap();
    let (nw_status, _) = raw_signed_request(
        b.addr,
        &secret,
        "host-a",
        "POST",
        PATH_DISPATCH,
        now_epoch_secs(),
        &random_hex(16).unwrap(),
        &nw_body,
        None,
    );
    assert_eq!(nw_status, 403);

    // Same-thread followup issues a fresh one-shot token.
    let fu = super::super::peer_bus::handle_peer_send(
        &a.ctx,
        "lead-main",
        "host-b:coordinator",
        "followup",
        Some("t-fed-1"),
        "Follow-up question",
        true,
    );
    assert_eq!(fu["ok"], true);
    let fu_token = b
        .fed
        .inbound_replies
        .peek_grant(
            "t-fed-1",
            "coordinator",
            "host-a",
            "lead-main",
            now_epoch_secs(),
        )
        .unwrap()
        .reply_token;
    assert_ne!(fu_token, grant_token);
    let fu_reply = super::super::peer_bus::handle_peer_send(
        &b.ctx,
        "coordinator",
        "host-a:lead-main",
        "handback",
        Some("t-fed-1"),
        "Follow-up answer",
        true,
    );
    assert_eq!(fu_reply["ok"], true);
    let fu_replay_body = serde_json::to_vec(&json!({
        "thread_id": "t-fed-1",
        "from_actor": "coordinator",
        "to_actor": "lead-main",
        "text": "second replay",
        "reply_token": fu_token,
    }))
    .unwrap();
    let (fu_replay_status, _) = raw_signed_request(
        a.addr,
        &secret,
        "host-b",
        "POST",
        PATH_REPLY,
        now_epoch_secs(),
        &random_hex(16).unwrap(),
        &fu_replay_body,
        None,
    );
    assert_eq!(fu_replay_status, 403);

    // Expired reply_token -> 403.
    let (exp_token, _) = a
        .fed
        .leases
        .issue_lease(
            "t-exp",
            "host-b",
            "coordinator",
            "lead-main",
            1,
            now_epoch_secs() - 10,
        )
        .unwrap();
    let exp_body = serde_json::to_vec(&json!({
        "thread_id": "t-exp",
        "from_actor": "coordinator",
        "to_actor": "lead-main",
        "text": "late reply",
        "reply_token": exp_token,
    }))
    .unwrap();
    let (exp_status, exp_json) = raw_signed_request(
        a.addr,
        &secret,
        "host-b",
        "POST",
        PATH_REPLY,
        now_epoch_secs(),
        &random_hex(16).unwrap(),
        &exp_body,
        None,
    );
    assert_eq!(exp_status, 403);
    assert_eq!(exp_json["error"], "reply_token_expired");
    b.fed
        .inbound_replies
        .store_grant(
            InboundReplyGrant {
                thread_id: "t-exp-local".to_owned(),
                local_actor: "coordinator".to_owned(),
                return_node: "host-a".to_owned(),
                return_actor: "lead-main".to_owned(),
                reply_token: random_hex(32).unwrap(),
                received_epoch: now_epoch_secs() - 20,
                expires_epoch: now_epoch_secs() - 1,
            },
            now_epoch_secs() - 20,
        )
        .unwrap();
    let exp_local = super::super::peer_bus::handle_peer_send(
        &b.ctx,
        "coordinator",
        "host-a:lead-main",
        "handback",
        Some("t-exp-local"),
        "late local reply",
        true,
    );
    assert_eq!(exp_local["error"], "federation_reply_lease_expired");

    // Tampered body / nonce replay / clock skew -> 401; oversize -> 413.
    let now = now_epoch_secs();
    let orig_sig = sign_request(
        &secret,
        "POST",
        PATH_REPLY,
        "host-b",
        now,
        "00112233445566778899aabbccddeeff",
        br#"{"x":1}"#,
    );
    let (tamper_status, tamper_json) = raw_signed_request(
        a.addr,
        &secret,
        "host-b",
        "POST",
        PATH_REPLY,
        now,
        "00112233445566778899aabbccddeeff",
        br#"{"x":2}"#,
        Some(&orig_sig),
    );
    assert_eq!(tamper_status, 401);
    assert_eq!(tamper_json["error"], "bad_signature");

    let replay_nonce = random_hex(16).unwrap();
    let (ok_h, ok_health) = raw_signed_request(
        b.addr,
        &secret,
        "host-a",
        "GET",
        PATH_HEALTH,
        now,
        &replay_nonce,
        b"",
        None,
    );
    assert_eq!(ok_h, 200);
    assert!(ok_health["desktop_waiters_online"].is_u64());
    assert!(ok_health["offline_waiters"].is_array());
    assert!(ok_health["trusted_admin_bots"].is_array());
    let (dup_n, dup_json) = raw_signed_request(
        b.addr,
        &secret,
        "host-a",
        "GET",
        PATH_HEALTH,
        now,
        &replay_nonce,
        b"",
        None,
    );
    assert_eq!(dup_n, 401);
    assert_eq!(dup_json["error"], "nonce_replay");

    let (skew_old, skew_json) = raw_signed_request(
        b.addr,
        &secret,
        "host-a",
        "GET",
        PATH_HEALTH,
        now - 120,
        &random_hex(16).unwrap(),
        b"",
        None,
    );
    assert_eq!(skew_old, 401);
    assert_eq!(skew_json["error"], "timestamp_skew");

    let (skew_fut, _) = raw_signed_request(
        b.addr,
        &secret,
        "host-a",
        "GET",
        PATH_HEALTH,
        now + 120,
        &random_hex(16).unwrap(),
        b"",
        None,
    );
    assert_eq!(skew_fut, 401);

    let big_body = vec![b'a'; 131_073];
    let (big_status, _) = raw_signed_request(
        b.addr,
        &secret,
        "host-a",
        "POST",
        PATH_DISPATCH,
        now,
        &random_hex(16).unwrap(),
        &big_body,
        None,
    );
    assert_eq!(big_status, 413);
}

#[test]
fn federation_listen_addr_rejects_wildcard_and_public_ips() {
    for bad in [
        "0.0.0.0:18790",
        "[::]:18790",
        "8.8.8.8:18790",
        "1.1.1.1:8080",
        "100.128.0.1:18790",
        "172.32.0.1:18790",
    ] {
        assert_eq!(
            validate_federation_listen_addr(bad).unwrap_err(),
            "federation_listen_addr_forbidden",
            "expected forbidden for {bad}"
        );
    }
    for ok in [
        "127.0.0.1:18790",
        "127.0.0.1:0",
        "[::1]:18790",
        "10.0.0.5:18790",
        "172.16.0.1:18790",
        "192.168.1.20:18790",
        "100.64.0.10:18790",
        "100.127.255.254:18790",
    ] {
        assert!(validate_federation_listen_addr(ok).is_ok());
    }
    let dir = temp_dir("cfg-disabled");
    let disabled_cfg = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "federation": {"enabled": false},
        "bots": [{"actor_key": "bot-main", "bot": 10, "keychain_service": "s", "keychain_account": "a"}],
        "routes": [{
            "lane_key": "bot-main-solo",
            "channel": 100,
            "bot_actor": "bot-main",
            "surface": {"kind": "private_solo"},
            "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q"), "conversation": "11111111-2222-3333-4444-555555555555"}
        }]
    });
    assert!(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&disabled_cfg).unwrap()).unwrap()
        )
        .is_ok()
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn federation_v018_config_validation_trust_tiers_and_cf_access() {
    assert!(is_valid_federation_tunnel_url(
        "wss://hub.example.com/v1/federation/tunnel"
    ));
    assert!(is_valid_federation_tunnel_url("wss://hub.example.com"));
    assert!(is_valid_federation_tunnel_url(
        "ws://127.0.0.1:18790/v1/federation/tunnel"
    ));
    assert!(is_valid_federation_tunnel_url("ws://localhost:18790"));
    assert!(!is_valid_federation_tunnel_url(
        "ws://hub.example.com/v1/federation/tunnel"
    ));
    assert!(!is_valid_federation_tunnel_url(
        "ws://8.8.8.8:18790/v1/federation/tunnel"
    ));
    assert!(!is_valid_federation_tunnel_url(
        "wss://user:pass@hub.example.com/v1/federation/tunnel"
    ));
    assert!(!is_valid_federation_tunnel_url(
        "wss://hub.example.com/wrong"
    ));

    let parsed = parse_tunnel_url("wss://hub.example.com").unwrap();
    assert!(parsed.is_tls);
    assert_eq!(parsed.port, 443);
    assert_eq!(parsed.path, PATH_TUNNEL);

    // Backward-compatible deserialization defaults to CrossOwnerPeer with empty domains.
    let legacy: FederationNodeConfig = serde_json::from_value(json!({
        "node_id": "peer-a",
        "base_url": "http://127.0.0.1:18790",
        "secret_env": "BB_TEST_SECRET"
    }))
    .unwrap();
    assert_eq!(legacy.trust_tier, NodeTrustTier::CrossOwnerPeer);
    assert!(legacy.allowed_trust_domains.is_empty());
    assert!(legacy.tunnel_url.is_none());

    let dir = temp_dir("cfg-v018");
    // Outbound-only Spoke with empty listen_addr + wss tunnel_url compiles cleanly.
    let spoke_ok = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "federation": {
            "enabled": true,
            "node_id": "spoke-a",
            "listen_addr": "",
            "nodes": [{
                "node_id": "hub-main",
                "trust_tier": "same_owner",
                "allowed_trust_domains": ["work"],
                "tunnel_url": "wss://hub.example.com/v1/federation/tunnel",
                "secret_env": "BB_TEST_SECRET",
                "cf_access_client_id_env": "BB_CF_ID",
                "cf_access_client_secret_env": "BB_CF_SECRET"
            }]
        },
        "bots": [{"actor_key": "bot-main", "bot": 10, "keychain_service": "s", "keychain_account": "a"}],
        "routes": [{
            "lane_key": "bot-main-solo",
            "channel": 100,
            "bot_actor": "bot-main",
            "trust_domain": "work",
            "surface": {"kind": "private_solo"},
            "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q"), "conversation": "11111111-2222-3333-4444-555555555555"}
        }]
    });
    assert!(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&spoke_ok).unwrap()).unwrap()
        )
        .is_ok()
    );

    // Empty listen_addr without any tunnel_url fails.
    let mut bad_listen = spoke_ok.clone();
    bad_listen["federation"]["nodes"][0] = json!({
        "node_id": "hub-main",
        "trust_tier": "same_owner",
        "secret_env": "BB_TEST_SECRET"
    });
    assert_eq!(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_listen).unwrap()).unwrap()
        )
        .unwrap_err(),
        "federation_listen_addr_invalid"
    );

    // Half-configured CF Access credential pair fails.
    let mut bad_cf = spoke_ok.clone();
    bad_cf["federation"]["nodes"][0]
        .as_object_mut()
        .unwrap()
        .remove("cf_access_client_secret_env");
    assert_eq!(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_cf).unwrap()).unwrap()
        )
        .unwrap_err(),
        "daemon_federation_config"
    );

    // Restricted trust domain in allowed_trust_domains fails closed.
    let mut bad_dom = spoke_ok.clone();
    bad_dom["federation"]["nodes"][0]["allowed_trust_domains"] = json!(["family_restricted"]);
    assert_eq!(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_dom).unwrap()).unwrap()
        )
        .unwrap_err(),
        "restricted_federation_forbidden"
    );

    // CF Access header loading returns None when unset, resolves both headers,
    // and rejects incomplete pairs without mutating process env.
    let cfg_none = FederationConfig::default();
    assert!(
        load_cf_access_headers(&cfg_none, &legacy)
            .unwrap()
            .is_none()
    );
    let cf_node = FederationNodeConfig {
        node_id: "hub-cf".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        cf_access_client_id_env: Some("BB_CF_ID".to_owned()),
        cf_access_client_secret_env: Some("BB_CF_SECRET".to_owned()),
        ..Default::default()
    };
    let cf_ok = resolve_cf_access_headers_with(
        &cfg_none,
        &cf_node,
        &|k| match k {
            "BB_CF_ID" => Ok("client-id-123".to_owned()),
            "BB_CF_SECRET" => Ok("client-secret-456".to_owned()),
            _ => Err(std::env::VarError::NotPresent),
        },
        &|_, _| Err("unused"),
    )
    .unwrap();
    assert_eq!(
        cf_ok,
        Some(("client-id-123".to_owned(), "client-secret-456".to_owned()))
    );
    let cf_half = FederationNodeConfig {
        cf_access_client_secret_env: None,
        ..cf_node
    };
    assert_eq!(
        resolve_cf_access_headers_with(
            &cfg_none,
            &cf_half,
            &|k| match k {
                "BB_CF_ID" => Ok("client-id-123".to_owned()),
                _ => Err(std::env::VarError::NotPresent),
            },
            &|_, _| Err("unused"),
        )
        .unwrap_err(),
        "federation_cf_access_incomplete"
    );

    // TunnelFrame Ping/Pong serde round-trip.
    for frame in [TunnelFrame::Ping { ts: 42 }, TunnelFrame::Pong { ts: 42 }] {
        let raw = serde_json::to_string(&frame).unwrap();
        let decoded: TunnelFrame = serde_json::from_str(&raw).unwrap();
        match (frame, decoded) {
            (TunnelFrame::Ping { ts: a }, TunnelFrame::Ping { ts: b })
            | (TunnelFrame::Pong { ts: a }, TunnelFrame::Pong { ts: b }) => assert_eq!(a, b),
            other => panic!("unexpected round-trip mismatch: {other:?}"),
        }
    }

    // Jittered backoff stays within ±20% and capped at 30s.
    assert!(jittered_backoff_duration(0, 0) >= Duration::from_millis(800));
    assert!(jittered_backoff_duration(0, 40) <= Duration::from_millis(1200));
    assert!(jittered_backoff_duration(99, 40) <= Duration::from_secs(30));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn federated_header_and_envelopes_en_mode_have_no_cjk() {
    let hdr = format_federated_header("node-a", "ops", "reply", Locale::En);
    assert_eq!(hdr, "-# 🌐 From node-a:ops · reply");
    assert!(!hdr.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)));
    let env = format_federated_dispatch_envelope(
        "node-a",
        "ops",
        "worker",
        PeerIntent::Dispatch,
        "t-1",
        "check",
        true,
        Locale::En,
    );
    assert!(!env.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)));
}

fn build_deferred_test_context(
    tag: &str,
    listen_addr: SocketAddr,
    secret: &[u8],
) -> (PathBuf, Arc<DesktopIpcContext>, Arc<FederationManager>) {
    let dir = temp_dir(tag);
    let state_dir = dir.join("state");
    let queue_dir = dir.join("q-main");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&queue_dir).unwrap();
    let cfg = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": state_dir,
        "bots": [{
            "actor_key": "bot-main",
            "bot": 10,
            "keychain_service": "s",
            "keychain_account": "a"
        }],
        "routes": [{
            "lane_key": "bot-main-solo",
            "channel": 100,
            "bot_actor": "bot-main",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": queue_dir,
                "conversation": "11111111-2222-3333-4444-555555555555"
            }
        }]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&cfg).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let fed_cfg = FederationConfig {
        enabled: true,
        display_name: None,
        node_id: "host-a".to_owned(),
        listen_addr: listen_addr.to_string(),
        keychain_service: None,
        default_reply_ttl_secs: 1800,
        max_clock_skew_secs: 60,
        max_body_bytes: 131_072,
        nodes: vec![FederationNodeConfig {
            node_id: "host-b".to_owned(),
            base_url: "http://127.0.0.1:9".to_owned(),
            secret_env: None,
            ..Default::default()
        }],
    };
    let mut overrides = BTreeMap::new();
    overrides.insert("host-b".to_owned(), secret.to_vec());
    let fed =
        Arc::new(FederationManager::open_with_config(fed_cfg, &state_dir, overrides).unwrap());
    let q = DesktopQueue::open(&queue_dir).unwrap();
    let mut queues = BTreeMap::new();
    queues.insert("bot-main".to_owned(), q);
    let hub = Arc::new(DesktopHub::new(queues));
    let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let model_catalog = Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
        &daemon,
    ));
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let stopping = Arc::new(AtomicBool::new(false));
    let ctx = Arc::new(DesktopIpcContext {
        daemon,
        hub: Some(hub),
        telemetry,
        socket_path: dir.join("desktop.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
        overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        )),
        model_catalog,
        explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping,
    });
    (dir, ctx, fed)
}

#[test]
fn federation_bind_backoff_schedule_matches_spec() {
    assert_eq!(FEDERATION_BIND_BACKOFF_SECS, &[2, 5, 15, 30]);
}

#[test]
fn federation_deferred_bind_does_not_block_and_auto_rebinds_when_port_frees() {
    let blocker = TcpListener::bind("127.0.0.1:0").unwrap();
    let busy_addr = blocker.local_addr().unwrap();
    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let (dir, ctx, fed) = build_deferred_test_context("deferred-rebind", busy_addr, &secret);
    let stopping = Arc::clone(&ctx.stopping);
    let srv = spawn_federation_server_with_backoff(
        Arc::clone(&ctx),
        Arc::clone(&stopping),
        vec![Duration::from_millis(20), Duration::from_millis(40)],
    )
    .unwrap()
    .unwrap();
    assert!(srv.local_addr.is_none());
    assert_eq!(fed.status_snapshot()["listener_bound"], false);
    drop(blocker);
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && !fed.listener_snapshot().bound {
        thread::sleep(Duration::from_millis(15));
    }
    assert!(fed.listener_snapshot().bound);
    let (code, body) = raw_signed_request(
        busy_addr,
        &secret,
        "host-b",
        "GET",
        PATH_HEALTH,
        now_epoch_secs(),
        "00112233445566778899aabbccddeeff",
        b"",
        None,
    );
    assert_eq!(code, 200);
    assert_eq!(body["ok"], true);
    assert_eq!(body["rebind_count"], 1);
    stopping.store(true, Ordering::Release);
    srv.wake_and_join();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn federation_unbound_backoff_wakes_immediately_on_stop() {
    let blocker = TcpListener::bind("127.0.0.1:0").unwrap();
    let busy_addr = blocker.local_addr().unwrap();
    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let (dir, ctx, fed) = build_deferred_test_context("unbound-wake", busy_addr, &secret);
    let stopping = Arc::clone(&ctx.stopping);
    let srv = spawn_federation_server_with_backoff(
        Arc::clone(&ctx),
        Arc::clone(&stopping),
        vec![Duration::from_secs(30)],
    )
    .unwrap()
    .unwrap();
    assert!(srv.local_addr.is_none());
    assert!(!fed.listener_snapshot().bound);
    let start = Instant::now();
    stopping.store(true, Ordering::Release);
    srv.wake_and_join();
    assert!(start.elapsed() < Duration::from_secs(2));
    drop(blocker);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn federated_inbound_intents_default_to_suppress_push_except_escalate() {
    for intent in [
        PeerIntent::Dispatch,
        PeerIntent::Followup,
        PeerIntent::Handback,
        PeerIntent::Notify,
    ] {
        assert_eq!(
            super::super::turn::peer_reply_notify_for_intent(intent, false),
            super::super::turn::PeerReplyNotify::SuppressPush
        );
        assert_eq!(
            super::super::turn::peer_reply_notify_for_intent(intent, true),
            super::super::turn::PeerReplyNotify::SuppressPush
        );
    }
    assert_eq!(
        super::super::turn::peer_reply_notify_for_intent(PeerIntent::Escalate, false),
        super::super::turn::PeerReplyNotify::AllowPush
    );
    assert_eq!(
        super::super::turn::peer_reply_notify_for_intent(PeerIntent::Escalate, true),
        super::super::turn::PeerReplyNotify::SuppressPush
    );
}

#[allow(clippy::too_many_arguments)]
fn build_same_owner_context(
    tag: &str,
    node_id: &str,
    listen_addr: &str,
    bot_id: u64,
    channel_id: u64,
    trust_domain: &str,
    peer_cfg: FederationNodeConfig,
    secret: &[u8],
) -> (PathBuf, Arc<DesktopIpcContext>, Arc<FederationManager>) {
    let dir = temp_dir(tag);
    let state_dir = dir.join("state");
    let queue_dir = dir.join("q-main");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&queue_dir).unwrap();
    let cfg = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": state_dir,
        "bots": [{
            "actor_key": format!("bot-{node_id}"),
            "bot": bot_id,
            "display_name": format!("Bot {node_id}"),
            "keychain_service": "s",
            "keychain_account": "a"
        }],
        "routes": [{
            "lane_key": format!("lane-{node_id}"),
            "channel": channel_id,
            "bot_actor": format!("bot-{node_id}"),
            "trust_domain": trust_domain,
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": queue_dir,
                "conversation": "11111111-2222-3333-4444-555555555555"
            }
        }]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&cfg).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let peer_id = peer_cfg.node_id.clone();
    let fed_cfg = FederationConfig {
        enabled: true,
        display_name: None,
        node_id: node_id.to_owned(),
        listen_addr: listen_addr.to_owned(),
        keychain_service: None,
        default_reply_ttl_secs: 1800,
        max_clock_skew_secs: 60,
        max_body_bytes: 131_072,
        nodes: vec![peer_cfg],
    };
    let mut overrides = BTreeMap::new();
    overrides.insert(peer_id, secret.to_vec());
    let fed =
        Arc::new(FederationManager::open_with_config(fed_cfg, &state_dir, overrides).unwrap());
    let q = DesktopQueue::open(&queue_dir).unwrap();
    let mut queues = BTreeMap::new();
    queues.insert(format!("bot-{node_id}"), q);
    let hub = Arc::new(DesktopHub::new(queues));
    let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let model_catalog = Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
        &daemon,
    ));
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let stopping = Arc::new(AtomicBool::new(false));
    let ctx = Arc::new(DesktopIpcContext {
        daemon,
        hub: Some(hub),
        telemetry,
        socket_path: dir.join("desktop.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
        overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        )),
        model_catalog,
        explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping,
    });
    (dir, ctx, fed)
}

#[test]
fn reverse_wss_tunnel_handshake_multiplexing_topology_and_slash_controls() {
    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let hub_peer_cfg = FederationNodeConfig {
        node_id: "spoke-1".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["work".to_owned()],
        secret_env: Some("BB_TEST_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let (hub_dir, hub_ctx, hub_fed) = build_same_owner_context(
        "tun-hub",
        "hub-1",
        "127.0.0.1:0",
        10,
        100,
        "personal",
        hub_peer_cfg,
        &secret,
    );
    let hub_srv = spawn_federation_server(Arc::clone(&hub_ctx), Arc::clone(&hub_ctx.stopping))
        .unwrap()
        .unwrap();
    let hub_addr = hub_srv.local_addr.unwrap();

    // 1. Bad signature and nonce replay on WS upgrade are rejected with 401.
    let (bad_st, bad_json) = raw_signed_request(
        hub_addr,
        b"wrong-secret-0000000000000000000",
        "spoke-1",
        "GET",
        PATH_TUNNEL,
        now_epoch_secs(),
        &random_hex(16).unwrap(),
        b"",
        None,
    );
    assert_eq!(bad_st, 401);
    assert_eq!(bad_json["error"], "bad_signature");

    let replay_nonce = random_hex(16).unwrap();
    let (missing_ws_st, _) = raw_signed_request(
        hub_addr,
        &secret,
        "spoke-1",
        "GET",
        PATH_TUNNEL,
        now_epoch_secs(),
        &replay_nonce,
        b"",
        None,
    );
    assert_eq!(missing_ws_st, 400);
    let (replay_ws_st, replay_ws_json) = raw_signed_request(
        hub_addr,
        &secret,
        "spoke-1",
        "GET",
        PATH_TUNNEL,
        now_epoch_secs(),
        &replay_nonce,
        b"",
        None,
    );
    assert_eq!(replay_ws_st, 401);
    assert_eq!(replay_ws_json["error"], "nonce_replay");

    // 2. Outbound-only Spoke (empty listen_addr) connects over ws://127.0.0.1:<port>/v1/federation/tunnel.
    let spoke_peer_cfg = FederationNodeConfig {
        node_id: "hub-1".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["work".to_owned()],
        tunnel_url: Some(format!("ws://{hub_addr}{PATH_TUNNEL}")),
        secret_env: Some("BB_TEST_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let (spoke_dir, spoke_ctx, spoke_fed) = build_same_owner_context(
        "tun-spoke",
        "spoke-1",
        "",
        20,
        200,
        "work",
        spoke_peer_cfg,
        &secret,
    );
    let spoke_srv =
        spawn_federation_server(Arc::clone(&spoke_ctx), Arc::clone(&spoke_ctx.stopping))
            .unwrap()
            .unwrap();
    assert!(spoke_srv.local_addr.is_none());
    assert!(spoke_fed.listener_snapshot().outbound_only);

    // Wait for tunnel connection + initial TopologySync.
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline
        && (!hub_fed.tunnels.has_session("spoke-1")
            || hub_fed.topology.resolve_channel_owner(200).is_none())
    {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        hub_fed.tunnels.has_session("spoke-1"),
        "tunnel did not connect"
    );
    let owner = hub_fed.topology.resolve_channel_owner(200).unwrap();
    assert_eq!(owner.node_id, "spoke-1");
    assert!(owner.online);

    // 3. Health probe seamlessly traverses ReverseTunnel even though spoke base_url is empty.
    let health = hub_fed.probe_node_health(hub_fed.node_config("spoke-1").unwrap());
    assert_eq!(health["reachable"], true, "health={health}");
    assert_eq!(health["transport"], "reverse_tunnel");
    assert_eq!(health["trust_tier"], "same_owner");

    // 4. Multiplexed concurrent RPC calls over the single ReverseTunnel connection.
    let responses = thread::scope(|s| {
        let h1 = s.spawn(|| {
            hub_fed.call_remote_control(
                "spoke-1",
                PATH_CONTROL_STATUS_ALL,
                &json!({"locale": "en"}),
                Duration::from_secs(5),
            )
        });
        let h2 = s.spawn(|| {
            hub_fed.call_remote_control(
                "spoke-1",
                PATH_CONTROL_QUOTA,
                &json!({"locale": "en"}),
                Duration::from_secs(5),
            )
        });
        let h3 = s.spawn(|| {
            hub_fed.call_remote_control(
                "spoke-1",
                PATH_CONTROL_JOBS,
                &json!({"locale": "en"}),
                Duration::from_secs(5),
            )
        });
        (h1.join().unwrap(), h2.join().unwrap(), h3.join().unwrap())
    });
    assert_eq!(responses.0.unwrap()["node_id"], "spoke-1");
    assert_eq!(responses.1.unwrap()["node_id"], "spoke-1");
    assert_eq!(responses.2.unwrap()["node_id"], "spoke-1");

    // 5. Channel-scoped slash proxy checks (`/status current`, `/model`, `/stop`, `/compact`, `/cmd`, autocomplete, component).
    for (cmd, opts) in [
        ("status", json!({"scope": "current"})),
        ("model", json!({})),
        ("stop", json!({})),
        ("compact", json!({})),
        ("cmd", json!({"command": "review"})),
    ] {
        let res = hub_fed
            .call_remote_control(
                "spoke-1",
                PATH_CONTROL_SLASH,
                &json!({
                    "command": cmd,
                    "channel_id": 200,
                    "locale": "en",
                    "is_owner": true,
                    "options": opts,
                }),
                Duration::from_secs(5),
            )
            .unwrap_or_else(|e| panic!("slash {cmd} failed: {e}"));
        assert_eq!(res["ok"], true);
        assert!(res["v2_payload"].is_array(), "missing v2_payload for {cmd}");
    }
    let ac = hub_fed
        .call_remote_control(
            "spoke-1",
            PATH_CONTROL_AUTOCOMPLETE,
            &json!({"command": "cmd", "channel_id": 200, "focused": "", "locale": "en"}),
            Duration::from_secs(5),
        )
        .unwrap();
    assert!(ac["choices"].is_array());
    let comp = hub_fed
        .call_remote_control(
            "spoke-1",
            PATH_CONTROL_COMPONENT,
            &json!({"action": "lane_compact", "lane_key": "lane-spoke-1", "value": "", "locale": "en"}),
            Duration::from_secs(5),
        )
        .unwrap();
    assert!(comp["v2_payload"].is_array());

    // 6. Forced drop triggers automatic reconnect.
    hub_fed.tunnels.force_close_session("spoke-1");
    let drop_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < drop_deadline && hub_fed.tunnels.has_session("spoke-1") {
        thread::sleep(Duration::from_millis(20));
    }
    let reconn_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < reconn_deadline && !hub_fed.tunnels.has_session("spoke-1") {
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        hub_fed.tunnels.has_session("spoke-1"),
        "spoke failed to reconnect after forced drop"
    );

    spoke_ctx.stopping.store(true, Ordering::Release);
    spoke_srv.wake_and_join();
    hub_ctx.stopping.store(true, Ordering::Release);
    hub_srv.wake_and_join();
    let _ = fs::remove_dir_all(&spoke_dir);
    let _ = fs::remove_dir_all(&hub_dir);
}

#[test]
fn topology_registry_enforces_domain_isolation_and_single_home_node() {
    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let peer_work = FederationNodeConfig {
        node_id: "node-w".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["work".to_owned()],
        secret_env: Some("BB_TEST_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let (dir, ctx, fed) = build_same_owner_context(
        "topo-check",
        "hub",
        "127.0.0.1:0",
        10,
        100,
        "personal",
        peer_work.clone(),
        &secret,
    );

    let valid_snap = NodeTopologySnapshot {
        node_id: "node-w".to_owned(),
        display_name: None,
        version: "0.18.0".to_owned(),
        bots: vec![RemoteBotSummary {
            actor_key: "w-bot".to_owned(),
            bot_id: 20,
            display_name: "Work".to_owned(),
            online: true,
        }],
        routes: vec![RemoteRouteSummary {
            lane_key: "w-solo".to_owned(),
            bot_actor: "w-bot".to_owned(),
            channel_id: 200,
            trust_domain: "work".to_owned(),
            is_desktop: true,
            in_flight: false,
            queued: 0,
            model_label: "gemini".to_owned(),
            display_name: "Work".to_owned(),
            started_epoch: None,
            stage_note: None,
            badge_label: None,
            channel_name: None,
            ingress_routable: true,
        }],
        clones: vec![RemoteCloneSummary {
            clone_id: "clone-w-1".to_owned(),
            name: "Fix".to_owned(),
            owner_bot: "w-bot".to_owned(),
            thread_id: 201,
            parent_channel: 200,
            trust_domain: "work".to_owned(),
            engine: "agy".to_owned(),
            is_desktop_proxy: false,
            in_flight: false,
            started_epoch: None,
            stage_note: None,
            badge_label: None,
        }],
        active_routes: 0,
        active_clones: 0,
        pending_ask_count: 0,
        pending_asks: Vec::new(),
        recent_completions: Vec::new(),
        offline_waiters_count: 0,
        degraded_lanes_count: 0,
        updated_epoch: now_epoch_secs(),
    };

    // CrossOwnerPeer rejected.
    let cross_peer = FederationNodeConfig {
        trust_tier: NodeTrustTier::CrossOwnerPeer,
        ..peer_work.clone()
    };
    assert_eq!(
        fed.topology
            .register_snapshot(&ctx.daemon, &ctx.clones, &cross_peer, valid_snap.clone())
            .unwrap_err()
            .kind,
        "trust_tier_forbidden"
    );

    // SameOwner with empty allowed_trust_domains rejected fail-closed.
    let empty_dom_peer = FederationNodeConfig {
        allowed_trust_domains: Vec::new(),
        ..peer_work.clone()
    };
    assert_eq!(
        fed.topology
            .register_snapshot(
                &ctx.daemon,
                &ctx.clones,
                &empty_dom_peer,
                valid_snap.clone()
            )
            .unwrap_err()
            .kind,
        "trust_domain_denied"
    );

    // Disallowed trust domain in route rejected fail-closed.
    let mut bad_dom_snap = valid_snap.clone();
    bad_dom_snap.routes[0].trust_domain = "personal".to_owned();
    assert_eq!(
        fed.topology
            .register_snapshot(&ctx.daemon, &ctx.clones, &peer_work, bad_dom_snap)
            .unwrap_err()
            .kind,
        "trust_domain_denied"
    );

    // Bot ID collision with local daemon rejected fail-closed.
    let mut dup_bot_snap = valid_snap.clone();
    dup_bot_snap.bots[0].bot_id = 10;
    assert_eq!(
        fed.topology
            .register_snapshot(&ctx.daemon, &ctx.clones, &peer_work, dup_bot_snap)
            .unwrap_err()
            .kind,
        "bot_id_conflict"
    );

    // Channel ID collision with local daemon rejected fail-closed.
    let mut dup_ch_snap = valid_snap.clone();
    dup_ch_snap.routes[0].channel_id = 100;
    assert_eq!(
        fed.topology
            .register_snapshot(&ctx.daemon, &ctx.clones, &peer_work, dup_ch_snap)
            .unwrap_err()
            .kind,
        "channel_id_conflict"
    );

    // Valid snapshot registers cleanly and clears prior conflict.
    assert!(
        fed.topology
            .register_snapshot(&ctx.daemon, &ctx.clones, &peer_work, valid_snap.clone())
            .is_ok()
    );
    assert!(fed.topology.conflicts().is_empty());
    assert_eq!(
        fed.topology.resolve_channel_owner(201).unwrap().node_id,
        "node-w"
    );

    // Second remote node colliding on bot_id or thread_id rejected fail-closed.
    let peer_w2 = FederationNodeConfig {
        node_id: "node-w2".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["work".to_owned()],
        secret_env: Some("BB_TEST_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let mut cross_dup = valid_snap.clone();
    cross_dup.node_id = "node-w2".to_owned();
    assert_eq!(
        fed.topology
            .register_snapshot(&ctx.daemon, &ctx.clones, &peer_w2, cross_dup.clone())
            .unwrap_err()
            .kind,
        "bot_id_conflict"
    );
    cross_dup.bots[0].bot_id = 30;
    cross_dup.routes[0].channel_id = 201;
    assert_eq!(
        fed.topology
            .register_snapshot(&ctx.daemon, &ctx.clones, &peer_w2, cross_dup)
            .unwrap_err()
            .kind,
        "channel_id_conflict"
    );

    // Disconnect marks owner offline while preserving owner lookup for clear error card.
    fed.topology.mark_node_disconnected("node-w");
    let offline_owner = fed.topology.resolve_channel_owner(200).unwrap();
    assert!(!offline_owner.online);
    assert_eq!(offline_owner.node_id, "node-w");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn global_quota_and_jobs_panels_render_remote_degraded_without_blocking_local() {
    let q_snap = crate::daemon::quota::QuotaSnapshot {
        fetched_epoch: 1000,
        agy_detected: true,
        agy_gemini_5h: Some(crate::daemon::quota::QuotaBucket {
            remaining_pct: 80,
            reset_time: None,
            reset_epoch: Some(4600),
            window_mins: Some(300),
        }),
        ..Default::default()
    };
    let single_q = crate::daemon::quota::build_quota_v2_panel_at_in(&q_snap, 1010, Locale::En);
    assert!(!single_q.to_string().contains("Local Node"));

    let multi_q = crate::daemon::quota::build_quota_v2_panel_with_remote_at_in(
        &q_snap,
        &[
            (
                "workstation".to_owned(),
                Ok(json!({
                    "pools": [{"pool": "gemini", "section": "💎 Gemini\n80%"}]
                })),
            ),
            ("standby".to_owned(), Err("tunnel_disconnected".to_owned())),
        ],
        1010,
        Locale::En,
    );
    let mq_str = multi_q.to_string();
    assert!(mq_str.contains("Local Node"));
    assert!(mq_str.contains("workstation"));
    assert!(mq_str.contains("standby"));
    assert!(mq_str.contains("tunnel_disconnected"));

    let base_jobs = crate::daemon::jobs::build_jobs_v2_panel_with_wakes_in(
        &crate::daemon::jobs::JobsSnapshot {
            entries: Vec::new(),
            source_missing: true,
        },
        crate::daemon::jobs::JobsView::Overview,
        "all",
        None,
        Locale::En,
        None,
        &[],
    );
    let multi_jobs = crate::daemon::jobs::append_remote_jobs_sections_to_v2(
        base_jobs,
        &[
            (
                "workstation".to_owned(),
                Ok(json!({
                    "source_missing": false,
                    "active_count": 3,
                    "disabled_count": 1,
                    "failed_count": 0,
                    "blocked_count": 0,
                    "pending_wakes_count": 0,
                    "issue_lines": []
                })),
            ),
            ("standby".to_owned(), Err("tunnel_timeout".to_owned())),
        ],
        Locale::En,
    );
    let mj_str = multi_jobs.to_string();
    assert!(mj_str.contains("workstation"));
    assert!(mj_str.contains("active `3`"));
    assert!(mj_str.contains("standby"));
    assert!(mj_str.contains("tunnel_timeout"));

    // `/status all` renders both healthy and offline SameOwner nodes while
    // preserving the CrossOwnerPeer Federation drawer unchanged.
    let dir = temp_dir("status-all-multi");
    let state_dir = dir.join("state");
    let queue_dir = dir.join("q-local");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&queue_dir).unwrap();
    let cfg = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": state_dir,
        "bots": [{
            "actor_key": "local-bot",
            "bot": 10,
            "keychain_service": "s",
            "keychain_account": "a"
        }],
        "routes": [{
            "lane_key": "local-solo",
            "channel": 100,
            "bot_actor": "local-bot",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": queue_dir,
                "conversation": "11111111-2222-3333-4444-555555555555"
            }
        }]
    });
    let daemon = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&cfg).unwrap()).unwrap(),
    )
    .unwrap();
    let telemetry = DaemonTelemetry::new(&daemon);
    let overrides = super::super::overrides::RuntimeOverridesStore::open(&state_dir);
    let model_catalog = super::super::model_catalog::ModelCatalogStore::from_daemon(&daemon);
    let live_routes: Vec<_> = daemon
        .routes
        .iter()
        .filter(|r| r.spec.mode.is_live())
        .cloned()
        .collect();
    let fed_summary = json!({
        "enabled": true,
        "listener_bound": true,
        "probed_epoch": 1000,
        "configured_nodes": 3,
        "nodes": [
            {"node_id": "partner-mac", "trust_tier": "cross_owner_peer", "reachable": true, "healthy": true, "version": "0.18.0"},
            {"node_id": "workstation", "trust_tier": "same_owner", "reachable": true, "healthy": true, "version": "0.18.0"},
            {"node_id": "standby", "trust_tier": "same_owner", "reachable": false, "healthy": false, "error": "tunnel_disconnected"}
        ]
    });
    let status_v2 = super::super::slash::build_status_v2_panel_with_remote_in(
        &daemon,
        &live_routes,
        None,
        &telemetry,
        None,
        &overrides,
        &model_catalog,
        &dir.join("d.sock"),
        100,
        "all",
        Some(&q_snap),
        1010,
        Locale::En,
        true,
        &json!([]),
        Some(&fed_summary),
        &[
            (
                "workstation".to_owned(),
                Ok(json!({
                    "bots_online": 1,
                    "bots_total": 1,
                    "uptime_secs": 120,
                    "assistants": [{
                        "display_name": "Ops",
                        "model_label": "gemini-4-neon-high",
                        "in_flight": false
                    }],
                    "active_clones": []
                })),
            ),
            ("standby".to_owned(), Err("tunnel_disconnected".to_owned())),
        ],
    );
    let st_str = status_v2.to_string();
    assert!(st_str.contains("Node `workstation` · 1/1 online"));
    assert!(st_str.contains("Node `standby` · offline/timeout"));
    assert!(st_str.contains("Federation · 1/1 healthy"));
    assert!(st_str.contains("partner-mac"));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn hub_to_spoke_slash_routing_all_commands_unbound_fail_closed_hot_model_and_cold_quota() {
    use crate::daemon::{
        clone::{CloneRecord, CloneStatus},
        engines::ActiveEngine,
        overrides::LaneRuntimeOverride,
        quota::QuotaStore,
        slash::{
            ParsedSlashInteraction, RouteOwner, SlashContext, SlashInteractionKind,
            handle_slash_interaction, resolve_channel_route_owner,
        },
    };
    use crate::daemon_config::{DesktopDeliveryMode, DesktopReplyMode, MirrorScope, TransportMode};
    use crate::neon::{MODEL, PLANNER};
    use crate::preview::{DiscordPreview, PreviewHttp};
    use std::io::Read;

    let secret = b"0123456789abcdef0123456789abcdef".to_vec();

    // Build Hub with local AGY route `hub-lead-solo` (channel 100) overridden to `gemini-4-neon-high`.
    let hub_dir = temp_dir("hub-slash-e2e");
    let hub_state = hub_dir.join("state");
    fs::create_dir_all(&hub_state).unwrap();
    let hub_cfg = json!({
        "version": 1,
        "locale": "en",
        "guild": 3,
        "owner": 1,
        "state_dir": hub_state,
        "bots": [{
            "actor_key": "hub-lead",
            "bot": 10,
            "display_name": "Hub Lead",
            "keychain_service": "s",
            "keychain_account": "a"
        }],
        "routes": [{
            "lane_key": "hub-lead-solo",
            "channel": 100,
            "bot_actor": "hub-lead",
            "trust_domain": "personal",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "agy",
                "cwd": hub_dir,
                "executable": crate::platform::paths::test_dummy_executable(),
                "conversation": "11111111-1111-4111-8111-111111111111",
                "profile": 7,
                "worker": 6,
                "models": [MODEL]
            }
        }]
    });
    let hub_daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&hub_cfg).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let hub_peer_cfg = FederationNodeConfig {
        node_id: "spoke-work".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["work".to_owned()],
        secret_env: Some("BB_TEST_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let hub_fed = Arc::new(
        FederationManager::open_with_config(
            FederationConfig {
                enabled: true,
                display_name: None,
                node_id: "hub-main".to_owned(),
                listen_addr: "127.0.0.1:0".to_owned(),
                keychain_service: None,
                default_reply_ttl_secs: 1800,
                max_clock_skew_secs: 60,
                max_body_bytes: 131_072,
                nodes: vec![hub_peer_cfg],
            },
            &hub_state,
            BTreeMap::from([("spoke-work".to_owned(), secret.clone())]),
        )
        .unwrap(),
    );
    let hub_overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
        &hub_state,
    ));
    hub_overrides
        .set_for_lanes(
            &["hub-lead-solo".to_owned()],
            LaneRuntimeOverride {
                engine: Some(ActiveEngine::Agy),
                model: Some("gemini-4-neon-high".to_owned()),
                ..LaneRuntimeOverride::default()
            },
        )
        .unwrap();
    let hub_clones = Arc::new(super::super::clone::CloneRegistry::open(&hub_state).unwrap());
    let hub_model_catalog = Arc::new(super::super::model_catalog::ModelCatalogStore::new(
        Duration::from_secs(1200),
        None,
    ));
    let hub_telemetry = Arc::new(DaemonTelemetry::new(&hub_daemon));
    let hub_ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&hub_daemon),
        hub: None,
        telemetry: Arc::clone(&hub_telemetry),
        socket_path: hub_dir.join("hub.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&hub_clones),
        conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
        overrides: Arc::clone(&hub_overrides),
        model_catalog: Arc::clone(&hub_model_catalog),
        explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&hub_fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });
    let hub_srv = spawn_federation_server(Arc::clone(&hub_ctx), Arc::clone(&hub_ctx.stopping))
        .unwrap()
        .unwrap();
    let hub_addr = hub_srv.local_addr.unwrap();

    // Build outbound-only Spoke with `spoke-work-solo` (DesktopPull ch 200) and persistent AGY clone (thread 201).
    let spoke_dir = temp_dir("spoke-slash-e2e");
    let spoke_state = spoke_dir.join("state");
    let spoke_queue = spoke_dir.join("q-work");
    fs::create_dir_all(&spoke_state).unwrap();
    fs::create_dir_all(&spoke_queue).unwrap();
    let spoke_cfg = json!({
        "version": 1,
        "locale": "en",
        "guild": 3,
        "owner": 1,
        "state_dir": spoke_state,
        "bots": [{
            "actor_key": "spoke-work",
            "bot": 20,
            "display_name": "Spoke Work",
            "keychain_service": "s",
            "keychain_account": "b"
        }],
        "routes": [{
            "lane_key": "spoke-work-solo",
            "channel": 200,
            "bot_actor": "spoke-work",
            "trust_domain": "work",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": spoke_queue,
                "conversation": "22222222-2222-4222-8222-222222222222",
                "desktop_model": MODEL
            }
        }]
    });
    let spoke_daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&spoke_cfg).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let spoke_peer_cfg = FederationNodeConfig {
        node_id: "hub-main".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["work".to_owned()],
        tunnel_url: Some(format!("ws://{hub_addr}{PATH_TUNNEL}")),
        secret_env: Some("BB_TEST_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let spoke_fed = Arc::new(
        FederationManager::open_with_config(
            FederationConfig {
                enabled: true,
                display_name: None,
                node_id: "spoke-work".to_owned(),
                listen_addr: String::new(),
                keychain_service: None,
                default_reply_ttl_secs: 1800,
                max_clock_skew_secs: 60,
                max_body_bytes: 131_072,
                nodes: vec![spoke_peer_cfg.clone()],
            },
            &spoke_state,
            BTreeMap::from([("hub-main".to_owned(), secret)]),
        )
        .unwrap(),
    );
    // Cold QuotaStore with no executables and missing cache files so refresh completes immediately.
    let spoke_quota = Arc::new(QuotaStore::new(
        Duration::from_secs(60),
        None,
        spoke_dir.join("missing-grok.json"),
        spoke_dir.join("missing-codex.json"),
    ));
    spoke_fed.set_quota_store(Arc::clone(&spoke_quota));
    let spoke_clones = Arc::new(super::super::clone::CloneRegistry::open(&spoke_state).unwrap());
    spoke_clones
        .insert(CloneRecord {
            clone_id: "clone-spoke-work-1".to_owned(),
            owner_bot: "spoke-work".to_owned(),
            parent_channel: 200,
            thread_id: 201,
            name: "Work Clone".to_owned(),
            engine: ActiveEngine::Agy,
            model: Some(MODEL.to_owned()),
            planner: Some(PLANNER.to_owned()),
            effort: None,
            fast: None,
            trust_domain: "work".to_owned(),
            status: CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: spoke_dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: std::collections::BTreeSet::new(),
            linked_roots: std::collections::BTreeSet::new(),
            created_epoch: 100,
            archived_epoch: None,
            watermark: 201,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: Some(TransportMode::Persistent),
            mirror_desktop_turns: false,
            mirror_scope: MirrorScope::default(),
            desktop_delivery: DesktopDeliveryMode::Pull,
            desktop_reply_mode: DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        })
        .unwrap();
    let spoke_hub = Arc::new(DesktopHub::new(BTreeMap::from([(
        "spoke-work".to_owned(),
        DesktopQueue::open(&spoke_queue).unwrap(),
    )])));
    let spoke_ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&spoke_daemon),
        hub: Some(spoke_hub),
        telemetry: Arc::new(DaemonTelemetry::new(&spoke_daemon)),
        socket_path: spoke_dir.join("spoke.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&spoke_clones),
        conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
        overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &spoke_state,
        )),
        model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(1200),
            None,
        )),
        explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&spoke_fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });
    let spoke_srv =
        spawn_federation_server(Arc::clone(&spoke_ctx), Arc::clone(&spoke_ctx.stopping))
            .unwrap()
            .unwrap();

    // Wait for Reverse-WSS tunnel + initial TopologySync covering both route 200 and clone 201.
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline
        && (hub_fed.topology.resolve_channel_owner(200).is_none()
            || hub_fed.topology.resolve_channel_owner(201).is_none())
    {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(hub_fed.tunnels.has_session("spoke-work"));

    // Capturing Discord API fixture for Hub slash interactions.
    let callbacks: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let patches: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    struct SlashCapMw {
        callbacks: Arc<Mutex<Vec<(String, Value)>>>,
        patches: Arc<Mutex<Vec<(String, Value)>>>,
    }
    impl ureq::middleware::Middleware for SlashCapMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let path = req.uri().path().to_owned();
            let method = req.method().as_str().to_owned();
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            let val: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
            if path.ends_with("/callback") {
                self.callbacks.lock().unwrap().push((path, val));
            } else if method == "PATCH" && path.contains("/messages/@original") {
                self.patches.lock().unwrap().push((path, val));
            }
            let body = json!({"id":"10","bot":true}).to_string();
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(body.into_bytes()))?)
        }
    }
    let hub_api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(SlashCapMw {
                callbacks: Arc::clone(&callbacks),
                patches: Arc::clone(&patches),
            }),
            std::num::NonZeroU64::new(10).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let hub_quota = Arc::new(QuotaStore::new(
        Duration::from_secs(60),
        None,
        hub_dir.join("missing-grok.json"),
        hub_dir.join("missing-codex.json"),
    ));
    hub_quota.seed_cache_for_test(crate::daemon::quota::QuotaSnapshot {
        fetched_epoch: now_epoch_secs(),
        ..Default::default()
    });
    let cancellers = BTreeMap::new();
    let pagination = Arc::new(super::super::pagination::PaginationStore::new());
    let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
    let slash_ctx = SlashContext {
        daemon: &hub_daemon,
        api: &hub_api,
        live_routes: &hub_daemon.routes,
        cancellers: &cancellers,
        collab_ledger: None,
        desktop_hub: None,
        telemetry: &hub_telemetry,
        overrides: &hub_overrides,
        quota_store: &hub_quota,
        model_catalog: &hub_model_catalog,
        pagination: &pagination,
        echo_store: &echo_store,
        clones: Some(&hub_clones),
        ipc_ctx: Some(&hub_ctx),
        socket_path: &hub_ctx.socket_path,
        readonly_slash_viewers: &[],
    };

    // 1. Exact channel owner resolution (zero fallback hijack to local `hub-lead-solo`).
    assert_eq!(
        resolve_channel_route_owner(&slash_ctx, 100),
        Some(RouteOwner::Local)
    );
    assert_eq!(
        resolve_channel_route_owner(&slash_ctx, 200),
        Some(RouteOwner::RemoteNode {
            node_id: "spoke-work".to_owned(),
            lane_key: "spoke-work-solo".to_owned(),
            online: true,
        })
    );
    assert_eq!(
        resolve_channel_route_owner(&slash_ctx, 201),
        Some(RouteOwner::RemoteNode {
            node_id: "spoke-work".to_owned(),
            lane_key: "clone-spoke-work-1".to_owned(),
            online: true,
        })
    );
    assert_eq!(resolve_channel_route_owner(&slash_ctx, 999_999), None);

    let wait_patch = |patches: &Arc<Mutex<Vec<(String, Value)>>>, expect_len: usize| -> Value {
        let dl = Instant::now() + Duration::from_secs(5);
        while Instant::now() < dl {
            let g = patches.lock().unwrap();
            if g.len() >= expect_len {
                return g[expect_len - 1].1.clone();
            }
            drop(g);
            thread::sleep(Duration::from_millis(15));
        }
        panic!("timed out waiting for patch #{expect_len}");
    };
    let make_slash = |id: &str,
                      ch: u64,
                      kind: SlashInteractionKind,
                      cmd: &str,
                      opts: BTreeMap<String, String>| {
        ParsedSlashInteraction {
            kind,
            interaction_id: id.to_owned(),
            application_id: "10".to_owned(),
            token: format!("tok-{id}"),
            channel_id: ch,
            user_id: Some(1),
            is_owner: true,
            locale: Some("en-US".to_owned()),
            guild_locale: None,
            command_name: cmd.to_owned(),
            string_options: opts,
            bool_options: BTreeMap::new(),
            focused_value: String::new(),
        }
    };

    // 2. `/model` on Spoke desktop (200) & persistent AGY clone (201) + cold QuotaStore warmed.
    assert!(spoke_quota.cached_latest().is_none());
    handle_slash_interaction(
        &slash_ctx,
        make_slash(
            "1001",
            200,
            SlashInteractionKind::Command,
            "model",
            BTreeMap::new(),
        ),
    );
    let p_m200_val = wait_patch(&patches, 1);
    let p_m200 = p_m200_val.to_string();
    assert!(
        p_m200.contains("`Orchestrator (Neon) · high` · default"),
        "got {p_m200}"
    );
    assert!(p_m200.contains("spoke-work"), "got {p_m200}");
    assert!(
        p_m200.contains("bb:model_sel:spoke-work-solo"),
        "got {p_m200}"
    );
    assert!(!p_m200.contains("hub-lead-solo"), "got {p_m200}");
    assert!(!p_m200.contains("Hub Lead"), "got {p_m200}");
    assert!(
        p_m200.contains("\"default\":true,\"description\":\"App settings\",\"label\":\"Orchestrator (Neon)\",\"value\":\"gemini-pro-orchestrator-neon\""),
        "default dropdown option wrong: {p_m200}"
    );

    handle_slash_interaction(
        &slash_ctx,
        make_slash(
            "1002",
            201,
            SlashInteractionKind::Command,
            "model",
            BTreeMap::new(),
        ),
    );
    let p_m201 = wait_patch(&patches, 2).to_string();
    assert!(p_m201.contains("Orchestrator (Neon)"), "got {p_m201}");
    assert!(
        p_m201.contains("default"),
        "clone baseline should show default, got {p_m201}"
    );
    assert!(!p_m201.contains("overridden"), "got {p_m201}");
    assert!(
        p_m201.contains("bb:model_sel:clone-spoke-work-1"),
        "got {p_m201}"
    );
    assert!(!p_m201.contains("hub-lead-solo"), "got {p_m201}");

    // 3. `/status current`, `/stop`, `/compact`, `/cmd` proxy to Spoke (never Hub).
    let mut expected_patches = 2usize;
    for (id, ch, cmd, opts) in [
        (
            "1003",
            200,
            "status",
            BTreeMap::from([("scope".to_owned(), "current".to_owned())]),
        ),
        ("1004", 200, "stop", BTreeMap::new()),
        ("1005", 201, "compact", BTreeMap::new()),
        (
            "1006",
            201,
            "cmd",
            BTreeMap::from([("command".to_owned(), "goal".to_owned())]),
        ),
    ] {
        expected_patches += 1;
        handle_slash_interaction(
            &slash_ctx,
            make_slash(id, ch, SlashInteractionKind::Command, cmd, opts),
        );
        let body = wait_patch(&patches, expected_patches).to_string();
        assert!(
            body.contains("spoke-work"),
            "{cmd} missing spoke-work: {body}"
        );
        assert!(
            !body.contains("hub-lead-solo"),
            "{cmd} leaked hub-lead-solo: {body}"
        );
    }

    // 4. `/model` autocomplete on 200 & 201 returns Spoke choices; unbound 999999 returns [].
    callbacks.lock().unwrap().clear();
    handle_slash_interaction(
        &slash_ctx,
        make_slash(
            "1007",
            200,
            SlashInteractionKind::Autocomplete,
            "model",
            BTreeMap::new(),
        ),
    );
    handle_slash_interaction(
        &slash_ctx,
        make_slash(
            "1008",
            201,
            SlashInteractionKind::Autocomplete,
            "model",
            BTreeMap::new(),
        ),
    );
    handle_slash_interaction(
        &slash_ctx,
        make_slash(
            "1009",
            999_999,
            SlashInteractionKind::Autocomplete,
            "model",
            BTreeMap::new(),
        ),
    );
    {
        let cbs = callbacks.lock().unwrap();
        assert_eq!(cbs.len(), 3);
        assert!(!cbs[0].1["data"]["choices"].as_array().unwrap().is_empty());
        assert!(!cbs[1].1["data"]["choices"].as_array().unwrap().is_empty());
        assert_eq!(cbs[2].1["data"]["choices"], json!([]));
    }

    // 5. Unbound channel 999999 fails closed locally on `/model`, `/status current`, `/stop` without mutating Hub.
    callbacks.lock().unwrap().clear();
    handle_slash_interaction(
        &slash_ctx,
        make_slash(
            "1010",
            999_999,
            SlashInteractionKind::Command,
            "model",
            BTreeMap::new(),
        ),
    );
    handle_slash_interaction(
        &slash_ctx,
        make_slash(
            "1011",
            999_999,
            SlashInteractionKind::Command,
            "status",
            BTreeMap::from([("scope".to_owned(), "current".to_owned())]),
        ),
    );
    handle_slash_interaction(
        &slash_ctx,
        make_slash(
            "1012",
            999_999,
            SlashInteractionKind::Command,
            "stop",
            BTreeMap::new(),
        ),
    );
    {
        let cbs = callbacks.lock().unwrap();
        assert_eq!(cbs.len(), 3);
        assert!(
            cbs[0]
                .1
                .to_string()
                .contains("No active assistant is bound")
        );
        assert!(cbs[1].1.to_string().contains("No Assistant Bound"));
        assert!(
            cbs[2]
                .1
                .to_string()
                .contains("No active assistant is bound")
        );
    }
    assert_eq!(
        hub_overrides.get("hub-lead-solo").and_then(|o| o.model),
        Some("gemini-4-neon-high".to_owned())
    );

    // 6. Hot-reloaded `desktop_model` propagates in `collect_local_topology_snapshot`.
    spoke_ctx
        .daemon
        .hot
        .write()
        .unwrap()
        .route_desktop_models
        .insert(
            "spoke-work-solo".to_owned(),
            Some("gemini-4-neon-high".to_owned()),
        );
    let topo =
        super::control::collect_local_topology_snapshot(&spoke_ctx, &spoke_fed, &spoke_peer_cfg);
    assert!(
        topo.routes
            .iter()
            .any(|r| r.lane_key == "spoke-work-solo" && r.model_label.contains("Neon")),
        "hot desktop_model not reflected in topology: {:?}",
        topo.routes
    );

    // 7. Cold `QuotaStore` warms through `PATH_CONTROL_QUOTA` (`fetched_epoch > 0`).
    let fresh_cold_quota = Arc::new(QuotaStore::new(
        Duration::from_secs(60),
        None,
        spoke_dir.join("missing-grok-2.json"),
        spoke_dir.join("missing-codex-2.json"),
    ));
    let cold_fed = Arc::new(
        FederationManager::open_with_config(
            FederationConfig {
                enabled: true,
                display_name: None,
                node_id: "spoke-work-cold".to_owned(),
                listen_addr: String::new(),
                keychain_service: None,
                default_reply_ttl_secs: 1800,
                max_clock_skew_secs: 60,
                max_body_bytes: 131_072,
                nodes: vec![spoke_peer_cfg],
            },
            &spoke_dir.join("state-cold"),
            BTreeMap::from([(
                "hub-main".to_owned(),
                b"0123456789abcdef0123456789abcdef".to_vec(),
            )]),
        )
        .unwrap(),
    );
    cold_fed.set_quota_store(Arc::clone(&fresh_cold_quota));
    assert!(fresh_cold_quota.cached_latest().is_none());
    let (q_st, q_body) = super::control::handle_control_rpc(
        &spoke_ctx,
        &cold_fed,
        "hub-main",
        PATH_CONTROL_QUOTA,
        &json!({"locale": "en"}),
    );
    assert_eq!(q_st, 200);
    assert!(
        q_body["fetched_epoch"].as_i64().unwrap_or(0) > 0,
        "got {q_body}"
    );

    spoke_ctx.stopping.store(true, Ordering::Release);
    spoke_srv.wake_and_join();
    hub_ctx.stopping.store(true, Ordering::Release);
    hub_srv.wake_and_join();
    let _ = fs::remove_dir_all(&spoke_dir);
    let _ = fs::remove_dir_all(&hub_dir);
}

#[test]
fn v0220_control_rpc_hides_spawn_clone_sanitizes_jobs_dispatches_and_force_refreshes_quota() {
    let dir = temp_dir("v0220-ctrl");
    let jobs_dir = dir.join("jobs");
    fs::create_dir_all(jobs_dir.join("jobs")).unwrap();
    fs::create_dir_all(jobs_dir.join("state")).unwrap();
    fs::write(
        jobs_dir.join("jobs/sample.json"),
        serde_json::to_vec(&json!({
            "owner": "worker",
            "jobs": [
                {
                    "id": "job-ok",
                    "title": "Healthy Check",
                    "owner": "worker",
                    "enabled": true,
                    "tier": "T0",
                    "engine": "local-script",
                    "cron": "0 8 * * *"
                },
                {
                    "id": "job-fail",
                    "title": "Broken Check",
                    "owner": "worker",
                    "enabled": true,
                    "tier": "T1",
                    "engine": "cli-tool",
                    "cron": "*/15 * * * *"
                },
                {
                    "id": "job-restricted",
                    "title": "Restricted Job",
                    "owner": "secret-bot",
                    "enabled": true,
                    "tier": "T0",
                    "engine": "local-script",
                    "cron": "0 9 * * *"
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        jobs_dir.join("state/last-run.json"),
        serde_json::to_vec(&json!({
            "job-ok": {
                "status": "ok",
                "timestamp": "2026-12-30T08:00:00Z",
                "rc": 0,
                "log": "/secret/local/path/ok.log"
            },
            "job-fail": {
                "status": "failed",
                "timestamp": "2026-12-30T08:15:00Z",
                "rc": 1,
                "log": "/secret/local/path/fail.log"
            },
            "job-restricted": {
                "status": "failed",
                "timestamp": "2026-12-30T09:00:00Z",
                "rc": 1,
                "log": "/secret/restricted.log"
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let state_dir = dir.join("state");
    let q_worker = dir.join("q-worker");
    let q_secret = dir.join("q-secret");
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": state_dir,
        "quota": {
            "jobs_dir": jobs_dir,
            "disabled_pools": ["codex"]
        },
        "federation": {
            "enabled": true,
            "node_id": "spoke-v0220",
            "listen_addr": "",
            "nodes": [
                {
                    "node_id": "hub-v0220",
                    "trust_tier": "same_owner",
                    "allowed_trust_domains": ["work"],
                    "tunnel_url": "wss://example.com/v1/federation/tunnel",
                    "secret_env": "BATONBIRD_TEST_FED_SECRET",
                    "allow_outbound_to": [],
                    "allow_inbound_from": [{"from_actor": "lead", "to_actor": "worker"}]
                }
            ]
        },
        "bots": [
            {"actor_key": "worker", "bot": 10, "keychain_service": "svc", "keychain_account": "acct1"},
            {"actor_key": "secret-bot", "bot": 11, "keychain_service": "svc", "keychain_account": "acct2"}
        ],
        "routes": [
            {
                "lane_key": "worker-solo",
                "channel": 200,
                "bot_actor": "worker",
                "trust_domain": "work",
                "mode": "active",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": q_worker, "conversation": "11111111-2222-3333-4444-555555555555"}
            },
            {
                "lane_key": "secret-solo",
                "channel": 201,
                "bot_actor": "secret-bot",
                "trust_domain": "personal",
                "mode": "active",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": q_secret, "conversation": "22222222-2222-3333-4444-555555555555"}
            }
        ]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let mut qs = BTreeMap::new();
    qs.insert("worker".to_owned(), DesktopQueue::open(&q_worker).unwrap());
    qs.insert(
        "secret-bot".to_owned(),
        DesktopQueue::open(&q_secret).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(qs));
    let fed = Arc::new(
        FederationManager::open_with_config(
            daemon.config.federation.clone().unwrap(),
            &daemon.config.state_dir,
            BTreeMap::from([(
                "hub-v0220".to_owned(),
                b"0123456789abcdef0123456789abcdef".to_vec(),
            )]),
        )
        .unwrap(),
    );
    let grok_cache = dir.join("grok-quota.json");
    let codex_cache = dir.join("codex-quota.json");
    let now_epoch = crate::live_trace::now_epoch_secs();
    let fresh_ts_1 = crate::daemon::wake::format_utc_rfc3339(now_epoch.saturating_sub(300));
    let fresh_ts_2 = crate::daemon::wake::format_utc_rfc3339(now_epoch.saturating_sub(60));
    fs::write(
        &grok_cache,
        serde_json::to_vec(&json!({
            "windows": [{"remaining_percent": 60}],
            "observed_at": fresh_ts_1
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &codex_cache,
        serde_json::to_vec(&json!({
            "windows": [{"remaining_percent": 80}],
            "observed_at": fresh_ts_1
        }))
        .unwrap(),
    )
    .unwrap();
    let mut qs_store = QuotaStore::new(
        Duration::from_secs(300),
        None,
        grok_cache.clone(),
        codex_cache,
    );
    qs_store.attach_hot_for_test(Arc::clone(&daemon.hot));
    let quota_store = Arc::new(qs_store);
    fed.set_quota_store(Arc::clone(&quota_store));

    struct NoopMw;
    impl ureq::middleware::Middleware for NoopMw {
        fn handle(
            &self,
            _: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let body = json!({"id":"10","bot":true}).to_string();
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(body.into_bytes()))?)
        }
    }
    let worker_api = Arc::new(
        crate::preview::DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(NoopMw),
            std::num::NonZeroU64::new(10).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
        socket_path: dir.join("d.sock"),
        clients: BTreeMap::from([("worker".to_owned(), worker_api)]),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap()),
        conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
        overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        )),
        model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
            &daemon,
        )),
        explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });

    // 1. Remote `/status` hides local-only `Spawn Clone` button (`bb:clone_modal:`).
    let (st_status, body_status) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_SLASH,
        &json!({
            "command": "status",
            "channel_id": 200,
            "is_owner": true,
            "locale": "en",
            "options": {"scope": "current"}
        }),
    );
    assert_eq!(st_status, 200, "remote status failed: {body_status}");
    assert!(
        !body_status.to_string().contains("bb:clone_modal:"),
        "remote /status leaked Spawn Clone button: {body_status}"
    );

    // 2. `PATH_CONTROL_JOBS` returns sanitized entries (no `last_log`, no restricted owner).
    let (st_jobs, body_jobs) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_JOBS,
        &json!({"locale": "en"}),
    );
    assert_eq!(st_jobs, 200);
    let jobs_text = body_jobs.to_string();
    assert!(
        !jobs_text.contains("last_log"),
        "leaked last_log: {jobs_text}"
    );
    assert!(
        !jobs_text.contains("/secret/local/path"),
        "leaked local path: {jobs_text}"
    );
    assert!(
        !jobs_text.contains("job-restricted"),
        "leaked restricted job: {jobs_text}"
    );
    let entries = body_jobs["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert!(
        entries
            .iter()
            .any(|e| e["id"] == "job-fail" && e["engine"] == "cli-tool")
    );

    // 3. `PATH_CONTROL_JOBS_DISPATCH` guards bad/missing/restricted/healthy and dispatches failing job.
    let (s400, _) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_JOBS_DISPATCH,
        &json!({"locale": "en"}),
    );
    assert_eq!(s400, 400);
    let (s404, _) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_JOBS_DISPATCH,
        &json!({"job_id": "no-such-job", "locale": "en"}),
    );
    assert_eq!(s404, 404);
    let (s403, _) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_JOBS_DISPATCH,
        &json!({"job_id": "job-restricted", "locale": "en"}),
    );
    assert_eq!(s403, 403);
    let (s_ok, b_ok) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_JOBS_DISPATCH,
        &json!({"job_id": "job-ok", "locale": "en"}),
    );
    assert_eq!(s_ok, 200);
    assert_eq!(b_ok["dispatched"], false);
    let (s_disp, b_disp) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_JOBS_DISPATCH,
        &json!({"job_id": "job-fail", "locale": "en"}),
    );
    assert_eq!(s_disp, 200, "dispatch failed: {b_disp}");
    assert_eq!(b_disp["dispatched"], true, "got {b_disp}");

    // 4. `PATH_CONTROL_QUOTA` with `force: true` refreshes and respects `disabled_pools`.
    let (st_q1, b_q1) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_QUOTA,
        &json!({"locale": "en", "force": false}),
    );
    assert_eq!(st_q1, 200);
    let pools_q1 = b_q1["pools"].as_array().unwrap();
    assert!(
        !pools_q1.iter().any(|p| p["pool"] == "codex"),
        "disabled codex pool leaked: {b_q1}"
    );
    assert!(
        pools_q1
            .iter()
            .any(|p| p["pool"] == "grok" && p["section"].as_str().unwrap_or("").contains("60%")),
        "expected grok 60% on initial fetch: {b_q1}"
    );
    fs::write(
        &grok_cache,
        serde_json::to_vec(&json!({
            "windows": [{"remaining_percent": 45}],
            "observed_at": fresh_ts_2
        }))
        .unwrap(),
    )
    .unwrap();
    let (st_q2, b_q2) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        "hub-v0220",
        PATH_CONTROL_QUOTA,
        &json!({"locale": "en", "force": true}),
    );
    assert_eq!(st_q2, 200);
    let pools_q2 = b_q2["pools"].as_array().unwrap();
    assert!(
        !pools_q2.iter().any(|p| p["pool"] == "codex"),
        "disabled codex pool leaked on force refresh: {b_q2}"
    );
    assert!(
        pools_q2
            .iter()
            .any(|p| p["pool"] == "grok" && p["section"].as_str().unwrap_or("").contains("45%")),
        "expected grok 45% after force refresh: {b_q2}"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn teleport_v0230_end_to_end_plan_chunked_run_verify_rollback_commit_and_security() {
    use crate::daemon::{
        clone::{CloneRecord, CloneStatus},
        engines::ActiveEngine,
        ir::{
            CanonicalIrManifest, FidelityLevel, IR_SCHEMA_VERSION, IrEvent, IrEventKind, IrStore,
        },
        teleport::{
            handle_teleport_commit, handle_teleport_plan, handle_teleport_rollback,
            handle_teleport_run,
            rpc::{PATH_CONTROL_TELEPORT_PREFLIGHT, PATH_CONTROL_TELEPORT_STAGE},
        },
    };

    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let (src_dir, src_ctx, src_fed) = build_same_owner_context(
        "tp-src",
        "node-mac",
        "127.0.0.1:0",
        10,
        200,
        "work",
        FederationNodeConfig {
            node_id: "node-win".to_owned(),
            base_url: "http://127.0.0.1:9".to_owned(),
            trust_tier: NodeTrustTier::SameOwner,
            allowed_trust_domains: vec!["work".to_owned()],
            secret_env: Some("BB_TP_TEST_SECRET".to_owned()),
            ..Default::default()
        },
        &secret,
    );
    let src_srv = spawn_federation_server(Arc::clone(&src_ctx), Arc::clone(&src_ctx.stopping))
        .unwrap()
        .unwrap();
    let (dst_dir, dst_ctx, dst_fed) = build_same_owner_context(
        "tp-dst",
        "node-win",
        "127.0.0.1:0",
        10,
        300,
        "work",
        FederationNodeConfig {
            node_id: "node-mac".to_owned(),
            base_url: format!("http://{}", src_srv.local_addr.unwrap()),
            trust_tier: NodeTrustTier::SameOwner,
            allowed_trust_domains: vec!["work".to_owned()],
            secret_env: Some("BB_TP_TEST_SECRET".to_owned()),
            ..Default::default()
        },
        &secret,
    );
    let dst_srv = spawn_federation_server(Arc::clone(&dst_ctx), Arc::clone(&dst_ctx.stopping))
        .unwrap()
        .unwrap();
    // Point src_fed -> dst_srv live address.
    let mut updated_src_cfg = src_fed.config.clone();
    updated_src_cfg.nodes[0].base_url = format!("http://{}", dst_srv.local_addr.unwrap());
    let src_fed2 = Arc::new(
        FederationManager::open_with_config(
            updated_src_cfg,
            &src_dir.join("state"),
            BTreeMap::from([("node-win".to_owned(), secret.clone())]),
        )
        .unwrap(),
    );
    let src_ctx2 = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&src_ctx.daemon),
        hub: src_ctx.hub.clone(),
        telemetry: Arc::clone(&src_ctx.telemetry),
        socket_path: src_ctx.socket_path.clone(),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&src_ctx.clones),
        conv_locks: Arc::clone(&src_ctx.conv_locks),
        overrides: Arc::clone(&src_ctx.overrides),
        model_catalog: Arc::clone(&src_ctx.model_catalog),
        explicit_handbacks: Arc::clone(&src_ctx.explicit_handbacks),
        ask_store: Arc::clone(&src_ctx.ask_store),
        session_pool: Arc::clone(&src_ctx.session_pool),
        lifecycle_runner: Arc::clone(&src_ctx.lifecycle_runner),
        wakes: Arc::clone(&src_ctx.wakes),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&src_fed2)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::clone(&src_ctx.stopping),
    });

    let src_cwd = src_dir.join("clone-ws");
    let dst_cwd = dst_dir.join("clone-ws");
    fs::create_dir_all(src_cwd.join(".batonbird")).unwrap();
    fs::create_dir_all(src_cwd.join("notes")).unwrap();
    fs::write(
        src_cwd.join(".batonbird/teleport.json"),
        serde_json::to_vec(&json!({
            "required_tools": [],
            "required_skills": [],
            "required_secrets": [],
            "carry_paths": ["notes/blob.bin"],
            "bound_jobs": []
        }))
        .unwrap(),
    )
    .unwrap();
    // Write incompressible 340 KiB pseudo-random binary bytes (full 0..=255 range) so `.bbtp` stays > 256 KiB after gzip (>= 2 chunks).
    let mut big = vec![0u8; 340 * 1024];
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    for chunk in big.as_chunks_mut::<8>().0 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        chunk.copy_from_slice(&x.to_le_bytes());
    }
    fs::write(src_cwd.join("notes/blob.bin"), &big).unwrap();

    let src_owner = src_ctx2.daemon.routes[0].bot.actor_key.clone();
    let dst_owner = dst_ctx.daemon.routes[0].bot.actor_key.clone();
    let clone_rec = CloneRecord {
        clone_id: "clone-tp-1".to_owned(),
        owner_bot: src_owner.clone(),
        parent_channel: 200,
        thread_id: 9001,
        name: "Teleport Pilot".to_owned(),
        engine: ActiveEngine::Agy,
        model: None,
        planner: None,
        effort: None,
        fast: None,
        trust_domain: "work".to_owned(),
        status: CloneStatus::Active,
        engine_sessions: BTreeMap::new(),
        last_active_engine: Some(ActiveEngine::Agy),
        cwd: src_cwd.clone(),
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        linked_clones: Default::default(),
        linked_roots: Default::default(),
        created_epoch: 100,
        archived_epoch: None,
        watermark: 0,
        desktop_actor: None,
        desktop_conversation: None,
        desktop_transcript_path: None,
        pending_fork: false,
        transport: Some(crate::daemon_config::TransportMode::Persistent),
        mirror_desktop_turns: false,
        mirror_scope: crate::daemon_config::MirrorScope::All,
        desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
        desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
        initial_brief: Some("Carry SOP & history cleanly".to_owned()),
        fencing_epoch: 0,
        teleport_id: None,
        pending_ir_hydration: false,
    };
    src_ctx2
        .clones
        .insert_staged_standby(clone_rec.clone())
        .unwrap();
    src_ctx2.clones.activate_staged("clone-tp-1", 0).unwrap();

    // 1. Without native transcript or IR, preflight honestly reports L3 and blocks run without --allow-degraded.
    let plan_l3 = handle_teleport_plan(
        &src_ctx2,
        "clone-tp-1",
        "node-win",
        Some(&dst_owner),
        Some("codex"),
        Some(dst_cwd.to_str().unwrap()),
        false,
    );
    assert_eq!(plan_l3["ok"], true, "plan_l3 failed: {plan_l3}");
    assert_eq!(plan_l3["fidelity"], "L3");
    assert_eq!(plan_l3["requires_degraded_ack"], true);
    let blocked_l3 = handle_teleport_run(
        &src_ctx2,
        "clone-tp-1",
        "node-win",
        Some(&dst_owner),
        Some("codex"),
        Some(dst_cwd.to_str().unwrap()),
        Some(9001),
        false,
        false,
        24,
        false,
    );
    assert_eq!(blocked_l3["error"], "teleport_degraded_ack_required");

    // Seed Canonical IR archive so fidelity promotes to L2 Semantic IR.
    let ir_man = CanonicalIrManifest {
        schema_version: IR_SCHEMA_VERSION,
        actor_id: "clone-tp-1".to_owned(),
        display_name: "Teleport Pilot".to_owned(),
        owner_bot: src_owner.clone(),
        trust_domain: "work".to_owned(),
        source_node: "node-mac".to_owned(),
        source_engine: "agy".to_owned(),
        model: None,
        effort: None,
        transport: Some("persistent".to_owned()),
        cwd_logical: "${WORKSPACE_ROOT}".to_owned(),
        system_prompt_sha256: None,
        system_prompt_excerpt: Some("Stay concise and zero-write on verify.".to_owned()),
        initial_brief: Some("Carry SOP & history cleanly".to_owned()),
        hard_rules: vec!["- Never expose secrets".to_owned()],
        decisions: Vec::new(),
        open_tasks: Vec::new(),
        facts: Vec::new(),
        workspace_git: None,
        path_mappings: BTreeMap::new(),
        fidelity: FidelityLevel::L2SemanticIr,
        fidelity_notes: Vec::new(),
        lineage: Vec::new(),
        total_events: 1,
        total_turns: 1,
        tool_calls: 0,
        merged_from_prior_ir: false,
        stripped_handoff_envelopes: 0,
        updated_epoch: 100,
    };
    let ir_ev = vec![IrEvent {
        seq: 1,
        event_id: "ev-tp-1".to_owned(),
        epoch: 100,
        engine: "agy".to_owned(),
        session_id: Some("s1".to_owned()),
        kind: IrEventKind::UserMessage,
        text: "Decided: keep Canonical IR outside workspace.".to_owned(),
        tool_name: None,
        args_digest: None,
        target_paths: Vec::new(),
        exit_ok: None,
        attachments: Vec::new(),
    }];
    IrStore::save(&src_ctx2.daemon.config.state_dir, &ir_man, &ir_ev).unwrap();

    // 2. Full 5-stage run (multi-chunk >256 KiB upload -> stage Standby -> 4-tier verify -> cutover Soaking).
    let run1 = handle_teleport_run(
        &src_ctx2,
        "clone-tp-1",
        "node-win",
        Some(&dst_owner),
        Some("codex"),
        Some(dst_cwd.to_str().unwrap()),
        Some(9001),
        false,
        false,
        24,
        false,
    );
    assert_eq!(run1["ok"], true, "teleport run failed: {run1}");
    assert_eq!(run1["phase"], "soaking");
    assert_eq!(run1["fidelity"], "L2");
    assert!(run1["bundle_bytes"].as_u64().unwrap() > 256 * 1024);
    assert_eq!(run1["verify_report"]["passed"], true);
    assert_eq!(
        src_ctx2.clones.get("clone-tp-1").unwrap().status,
        CloneStatus::Standby
    );
    let target_cid1 = run1["target_clone_id"].as_str().unwrap().to_owned();
    let dst_rec1 = dst_ctx.clones.get(&target_cid1).unwrap();
    assert_eq!(dst_rec1.status, CloneStatus::Active);
    assert!(dst_rec1.pending_ir_hydration);
    assert_eq!(fs::read(dst_cwd.join("notes/blob.bin")).unwrap(), big);

    // 3. One-click rollback deactivates target first and restores source to Active with bumped fencing_epoch.
    let tp_id1 = run1["teleport_id"].as_str().unwrap().to_owned();
    let cut_epoch = run1["fencing_epoch"].as_u64().unwrap();
    let rb = handle_teleport_rollback(&src_ctx2, &tp_id1);
    assert_eq!(rb["ok"], true, "rollback failed: {rb}");
    assert_eq!(rb["phase"], "rolled_back");
    assert!(rb["fencing_epoch"].as_u64().unwrap() > cut_epoch);
    assert_eq!(
        src_ctx2.clones.get("clone-tp-1").unwrap().status,
        CloneStatus::Active
    );
    assert_eq!(
        dst_ctx.clones.get(&target_cid1).unwrap().status,
        CloneStatus::Standby
    );

    // 4. Stage-only -> verify -> cutover -> commit archives source cleanly.
    let unknown_plan = handle_teleport_plan(
        &src_ctx2,
        "clone-tp-1",
        "node-win",
        Some("nonexistent-owner"),
        Some("codex"),
        Some(dst_cwd.to_str().unwrap()),
        false,
    );
    assert_eq!(unknown_plan["ok"], false);
    assert_eq!(unknown_plan["error"], "target_owner_not_found");

    let stage_only = handle_teleport_run(
        &src_ctx2,
        "clone-tp-1",
        "node-win",
        Some(&dst_owner),
        Some("codex"),
        Some(dst_cwd.to_str().unwrap()),
        Some(9002),
        true,
        false,
        24,
        false,
    );
    assert_eq!(
        stage_only["ok"], true,
        "stage_only run failed: {stage_only}"
    );
    assert_eq!(stage_only["phase"], "verified");
    assert_eq!(
        src_ctx2.clones.get("clone-tp-1").unwrap().status,
        CloneStatus::Active
    );
    let tp_id2 = stage_only["teleport_id"].as_str().unwrap().to_owned();
    let ver2 = crate::daemon::teleport::handle_teleport_verify(&src_ctx2, &tp_id2, false);
    assert_eq!(ver2["ok"], true, "verify failed: {ver2}");
    let cut2 = crate::daemon::teleport::handle_teleport_cutover(&src_ctx2, &tp_id2, 24);
    assert_eq!(cut2["ok"], true, "cutover failed: {cut2}");
    assert_eq!(cut2["phase"], "soaking");
    assert_eq!(
        src_ctx2.clones.get("clone-tp-1").unwrap().status,
        CloneStatus::Standby
    );
    let cm = handle_teleport_commit(&src_ctx2, &tp_id2);
    assert_eq!(cm["ok"], true, "commit failed: {cm}");
    assert_eq!(
        src_ctx2.clones.get("clone-tp-1").unwrap().status,
        CloneStatus::Archived
    );

    // 4b. Offline `.bbtp` export/import with PBKDF2 passphrase passed via IPC argument (not daemon env).
    let bbtp_path = src_dir.join("offline.bbtp");
    let offline_cwd = dst_dir.join("offline-ws");
    let exp = crate::daemon::teleport::handle_teleport_export(
        &src_ctx2,
        "clone-tp-1",
        &bbtp_path,
        None,
        Some("offline-strong-passphrase-2026"),
        Some("codex"),
        false,
    );
    assert_eq!(exp["ok"], true, "offline export failed: {exp}");
    let imp_bad_owner = crate::daemon::teleport::handle_teleport_import(
        &dst_ctx,
        &bbtp_path,
        Some("missing-owner"),
        None,
        None,
        Some("offline-strong-passphrase-2026"),
        Some(&offline_cwd),
        Some("codex"),
        Some(9003),
        true,
        false,
    );
    assert_eq!(imp_bad_owner["error"], "target_owner_not_found");
    let imp = crate::daemon::teleport::handle_teleport_import(
        &dst_ctx,
        &bbtp_path,
        Some(&dst_owner),
        None,
        None,
        Some("offline-strong-passphrase-2026"),
        Some(&offline_cwd),
        Some("codex"),
        Some(9003),
        true,
        false,
    );
    assert_eq!(imp["ok"], true, "offline import failed: {imp}");
    assert_eq!(imp["status"], "active");
    assert_eq!(fs::read(offline_cwd.join("notes/blob.bin")).unwrap(), big);

    // 5. Security fail-closed checks + v0.23.1 desktop_proxy unidirectional IR & cold backfill.
    let desk_tp = src_dir.join("desk-transcript.jsonl");
    fs::write(
        &desk_tp,
        [
            r#"{"step_index":1,"type":"USER_INPUT","created_at":"2026-12-20T09:00:00Z","content":"Audit billing batch"}"#,
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-20T09:00:10Z","content":"Billing batch verified OK"}"#,
        ]
        .join("\n"),
    )
    .unwrap();
    let desk_rec = CloneRecord {
        clone_id: "clone-desk".to_owned(),
        desktop_actor: Some("desk-a".to_owned()),
        desktop_transcript_path: Some(desk_tp),
        status: CloneStatus::Standby,
        ..clone_rec.clone()
    };
    src_ctx2.clones.insert_staged_standby(desk_rec).unwrap();
    src_ctx2.clones.archive_from_standby("clone-desk").unwrap();

    // Unidirectional plan succeeds on archived desktop_proxy source with L2 fidelity.
    let desk_plan = handle_teleport_plan(
        &src_ctx2,
        "clone-desk",
        "node-win",
        Some(&dst_owner),
        Some("agy"),
        None,
        false,
    );
    assert_eq!(desk_plan["ok"], true, "desktop plan failed: {desk_plan}");
    assert_eq!(desk_plan["source_kind"], "desktop_proxy");
    assert_eq!(desk_plan["fidelity"], "L2");

    // Online backfill merges historical desktop_proxy IR into existing active clone idempotently.
    let dst_target_cid = imp["clone_id"].as_str().unwrap();
    let bf1 = crate::daemon::teleport::handle_teleport_backfill(
        &src_ctx2,
        "clone-desk",
        "node-win",
        dst_target_cid,
        false,
    );
    assert_eq!(bf1["ok"], true, "backfill 1 failed: {bf1}");
    assert_eq!(bf1["mode"], "backfill");
    assert_eq!(bf1["source_kind"], "desktop_proxy");
    assert!(bf1["added_events"].as_u64().unwrap() >= 2);
    let hits = crate::daemon::ir::IrStore::search(
        &dst_ctx.daemon.config.state_dir,
        dst_target_cid,
        "Billing batch",
        None,
        10,
    );
    assert!(!hits.is_empty());

    let bf2 = crate::daemon::teleport::handle_teleport_backfill(
        &src_ctx2,
        "clone-desk",
        "node-win",
        dst_target_cid,
        false,
    );
    assert_eq!(bf2["ok"], true, "backfill 2 failed: {bf2}");
    assert_eq!(bf2["added_events"], 0);

    // Offline export + import --attach merges cleanly without creating a new clone.
    let desk_bbtp = src_dir.join("desk-offline.bbtp");
    let desk_exp = crate::daemon::teleport::handle_teleport_export(
        &src_ctx2,
        "clone-desk",
        &desk_bbtp,
        None,
        Some("desk-offline-pass-2026"),
        Some("codex"),
        false,
    );
    assert_eq!(desk_exp["ok"], true, "desktop export failed: {desk_exp}");
    assert_eq!(desk_exp["source_kind"], "desktop_proxy");
    let attach = crate::daemon::teleport::handle_teleport_import(
        &dst_ctx,
        &desk_bbtp,
        None,
        Some(dst_target_cid),
        None,
        Some("desk-offline-pass-2026"),
        None,
        None,
        None,
        false,
        false,
    );
    assert_eq!(attach["ok"], true, "offline attach failed: {attach}");
    assert_eq!(attach["mode"], "backfill");
    assert_eq!(attach["added_events"], 0);

    // Backfill targeting a desktop_proxy or archived clone is rejected.
    let dst_desk_rec = CloneRecord {
        clone_id: "dst-desk-target".to_owned(),
        desktop_actor: Some("desk-b".to_owned()),
        status: CloneStatus::Active,
        ..clone_rec.clone()
    };
    dst_ctx.clones.insert_staged_standby(dst_desk_rec).unwrap();
    dst_ctx
        .clones
        .activate_staged("dst-desk-target", 0)
        .unwrap();
    let bad_bf_desk = crate::daemon::teleport::handle_teleport_backfill(
        &src_ctx2,
        "clone-desk",
        "node-win",
        "dst-desk-target",
        false,
    );
    assert_eq!(bad_bf_desk["error"], "teleport_target_desktop_unsupported");

    // 403 federation_trust_domain_denied surfaces conflict domain diagnostic fields.
    let (s_dom, b_dom) = crate::daemon::teleport::rpc::handle_teleport_control_rpc(
        &dst_ctx,
        &dst_fed,
        &FederationNodeConfig {
            node_id: "node-mac".to_owned(),
            trust_tier: NodeTrustTier::SameOwner,
            allowed_trust_domains: vec!["work".to_owned()],
            ..Default::default()
        },
        PATH_CONTROL_TELEPORT_PREFLIGHT,
        &json!({"target_owner": dst_owner, "target_engine": "codex", "trust_domain": "personal"}),
    );
    assert_eq!(s_dom, 403);
    assert_eq!(b_dom["error"], "federation_trust_domain_denied");
    assert_eq!(b_dom["source_trust_domain"], "personal");
    assert_eq!(b_dom["allowed_trust_domains"], json!(["work"]));

    let cross_peer = FederationNodeConfig {
        node_id: "stranger".to_owned(),
        trust_tier: NodeTrustTier::CrossOwnerPeer,
        allowed_trust_domains: vec!["work".to_owned()],
        ..Default::default()
    };
    let (s403, _) = crate::daemon::teleport::rpc::handle_teleport_control_rpc(
        &dst_ctx,
        &dst_fed,
        &cross_peer,
        PATH_CONTROL_TELEPORT_PREFLIGHT,
        &json!({"target_owner": dst_owner, "target_engine": "codex", "trust_domain": "work"}),
    );
    assert_eq!(s403, 403);
    let (s403_stage, _) = crate::daemon::teleport::rpc::handle_teleport_control_rpc(
        &dst_ctx,
        &dst_fed,
        &cross_peer,
        PATH_CONTROL_TELEPORT_STAGE,
        &json!({"upload_id": "up-1", "teleport_id": "tp-1", "target_owner": dst_owner, "target_engine": "codex"}),
    );
    assert_eq!(s403_stage, 403);

    src_ctx.stopping.store(true, Ordering::Release);
    dst_ctx.stopping.store(true, Ordering::Release);
    src_srv.wake_and_join();
    dst_srv.wake_and_join();
    let _ = fs::remove_dir_all(&src_dir);
    let _ = fs::remove_dir_all(&dst_dir);
}

#[test]
fn teleport_v0230_gate4_blocks_broken_script_and_engine_overflow_and_unfreezes_source() {
    use crate::daemon::{
        clone::{CloneRecord, CloneStatus},
        engines::ActiveEngine,
        ir::{
            CanonicalIrManifest, FidelityLevel, IR_SCHEMA_VERSION, IrEvent, IrEventKind, IrStore,
        },
        teleport::handle_teleport_run,
    };

    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let (src_dir, src_ctx, src_fed) = build_same_owner_context(
        "tp-g4-src",
        "node-a",
        "127.0.0.1:0",
        10,
        200,
        "work",
        FederationNodeConfig {
            node_id: "node-b".to_owned(),
            base_url: "http://127.0.0.1:9".to_owned(),
            trust_tier: NodeTrustTier::SameOwner,
            allowed_trust_domains: vec!["work".to_owned()],
            secret_env: Some("BB_TP_G4_SECRET".to_owned()),
            ..Default::default()
        },
        &secret,
    );
    let src_srv = spawn_federation_server(Arc::clone(&src_ctx), Arc::clone(&src_ctx.stopping))
        .unwrap()
        .unwrap();
    let (dst_dir, dst_ctx, _dst_fed) = build_same_owner_context(
        "tp-g4-dst",
        "node-b",
        "127.0.0.1:0",
        10,
        300,
        "work",
        FederationNodeConfig {
            node_id: "node-a".to_owned(),
            base_url: format!("http://{}", src_srv.local_addr.unwrap()),
            trust_tier: NodeTrustTier::SameOwner,
            allowed_trust_domains: vec!["work".to_owned()],
            secret_env: Some("BB_TP_G4_SECRET".to_owned()),
            ..Default::default()
        },
        &secret,
    );
    let dst_srv = spawn_federation_server(Arc::clone(&dst_ctx), Arc::clone(&dst_ctx.stopping))
        .unwrap()
        .unwrap();
    let mut updated_src_cfg = src_fed.config.clone();
    updated_src_cfg.nodes[0].base_url = format!("http://{}", dst_srv.local_addr.unwrap());
    let src_fed2 = Arc::new(
        FederationManager::open_with_config(
            updated_src_cfg,
            &src_dir.join("state"),
            BTreeMap::from([("node-b".to_owned(), secret)]),
        )
        .unwrap(),
    );
    let src_ctx2 = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&src_ctx.daemon),
        hub: src_ctx.hub.clone(),
        telemetry: Arc::clone(&src_ctx.telemetry),
        socket_path: src_ctx.socket_path.clone(),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&src_ctx.clones),
        conv_locks: Arc::clone(&src_ctx.conv_locks),
        overrides: Arc::clone(&src_ctx.overrides),
        model_catalog: Arc::clone(&src_ctx.model_catalog),
        explicit_handbacks: Arc::clone(&src_ctx.explicit_handbacks),
        ask_store: Arc::clone(&src_ctx.ask_store),
        session_pool: Arc::clone(&src_ctx.session_pool),
        lifecycle_runner: Arc::clone(&src_ctx.lifecycle_runner),
        wakes: Arc::clone(&src_ctx.wakes),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&src_fed2)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::clone(&src_ctx.stopping),
    });

    let src_cwd = src_dir.join("ws");
    let dst_cwd = dst_dir.join("ws");
    fs::create_dir_all(src_cwd.join(".batonbird")).unwrap();
    fs::create_dir_all(src_cwd.join("scripts")).unwrap();
    fs::write(
        src_cwd.join("scripts/broken.py"),
        "import __bb_missing_gate4_mod__\n",
    )
    .unwrap();
    fs::write(
        src_cwd.join(".batonbird/teleport.json"),
        serde_json::to_vec(&json!({
            "carry_paths": ["scripts/broken.py"],
            "scripts": [{"path": "scripts/broken.py"}],
        }))
        .unwrap(),
    )
    .unwrap();

    let src_owner = src_ctx2.daemon.routes[0].bot.actor_key.clone();
    let dst_owner = dst_ctx.daemon.routes[0].bot.actor_key.clone();
    let clone_rec = CloneRecord {
        clone_id: "clone-g4".to_owned(),
        owner_bot: src_owner.clone(),
        parent_channel: 200,
        thread_id: 9501,
        name: "Gate4 Probe".to_owned(),
        engine: ActiveEngine::Agy,
        model: None,
        planner: None,
        effort: None,
        fast: None,
        trust_domain: "work".to_owned(),
        status: CloneStatus::Active,
        engine_sessions: BTreeMap::new(),
        last_active_engine: Some(ActiveEngine::Agy),
        cwd: src_cwd.clone(),
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        linked_clones: Default::default(),
        linked_roots: Default::default(),
        created_epoch: 100,
        archived_epoch: None,
        watermark: 0,
        desktop_actor: None,
        desktop_conversation: None,
        desktop_transcript_path: None,
        pending_fork: false,
        transport: Some(crate::daemon_config::TransportMode::Persistent),
        mirror_desktop_turns: false,
        mirror_scope: crate::daemon_config::MirrorScope::All,
        desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
        desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
        initial_brief: Some("Verify Gate 4 blocking".to_owned()),
        fencing_epoch: 0,
        teleport_id: None,
        pending_ir_hydration: false,
    };
    src_ctx2.clones.insert_staged_standby(clone_rec).unwrap();
    src_ctx2.clones.activate_staged("clone-g4", 0).unwrap();

    let ir_man = CanonicalIrManifest {
        schema_version: IR_SCHEMA_VERSION,
        actor_id: "clone-g4".to_owned(),
        display_name: "Gate4 Probe".to_owned(),
        owner_bot: src_owner,
        trust_domain: "work".to_owned(),
        source_node: "node-a".to_owned(),
        source_engine: "agy".to_owned(),
        model: None,
        effort: None,
        transport: Some("persistent".to_owned()),
        cwd_logical: "${WORKSPACE_ROOT}".to_owned(),
        system_prompt_sha256: None,
        system_prompt_excerpt: Some("Stay strictly zero-write.".to_owned()),
        initial_brief: Some("Verify Gate 4 blocking".to_owned()),
        hard_rules: Vec::new(),
        decisions: Vec::new(),
        open_tasks: Vec::new(),
        facts: Vec::new(),
        workspace_git: None,
        path_mappings: BTreeMap::new(),
        fidelity: FidelityLevel::L2SemanticIr,
        fidelity_notes: Vec::new(),
        lineage: Vec::new(),
        total_events: 1,
        total_turns: 1,
        tool_calls: 0,
        merged_from_prior_ir: false,
        stripped_handoff_envelopes: 0,
        updated_epoch: 100,
    };
    let ir_ev = vec![IrEvent {
        seq: 1,
        event_id: "ev-g4-1".to_owned(),
        epoch: 100,
        engine: "agy".to_owned(),
        session_id: Some("s1".to_owned()),
        kind: IrEventKind::UserMessage,
        text: "Ensure broken scripts block cutover.".to_owned(),
        tool_name: None,
        args_digest: None,
        target_paths: Vec::new(),
        exit_ok: None,
        attachments: Vec::new(),
    }];
    IrStore::save(&src_ctx2.daemon.config.state_dir, &ir_man, &ir_ev).unwrap();

    // Case 1: broken Python import triggers Gate 4 failure and unfreezes source back to Active.
    let fail_script = handle_teleport_run(
        &src_ctx2,
        "clone-g4",
        "node-b",
        Some(&dst_owner),
        Some("codex"),
        Some(dst_cwd.to_str().unwrap()),
        Some(9501),
        false,
        false,
        24,
        false,
    );
    assert_eq!(fail_script["ok"], false, "{fail_script}");
    assert_eq!(fail_script["error"], "teleport_verification_failed");
    assert_eq!(fail_script["source_restored"], true);
    assert_eq!(
        src_ctx2.clones.get("clone-g4").unwrap().status,
        CloneStatus::Active
    );
    let checks = fail_script["verify_report"]["checks"].as_array().unwrap();
    assert!(
        checks
            .iter()
            .any(|c| c["name"] == "script_smoke:scripts/broken.py"
                && c["ok"] == false
                && c["detail"]
                    .as_str()
                    .is_some_and(|d| d.contains("ModuleNotFoundError"))),
        "missing script smoke failure: {checks:?}"
    );

    // Case 2: clean script + max_hydration_tokens overflow blocks in Preflight (and when verified directly in Gate 4).
    fs::write(src_cwd.join("scripts/broken.py"), "import json, os\n").unwrap();
    fs::write(
        src_cwd.join(".batonbird/teleport.json"),
        serde_json::to_vec(&json!({
            "carry_paths": ["scripts/broken.py"],
            "scripts": [{"path": "scripts/broken.py"}],
            "max_hydration_tokens": 10,
        }))
        .unwrap(),
    )
    .unwrap();
    let fail_budget_plan = handle_teleport_run(
        &src_ctx2,
        "clone-g4",
        "node-b",
        Some(&dst_owner),
        Some("codex"),
        Some(dst_cwd.to_str().unwrap()),
        Some(9501),
        false,
        false,
        24,
        false,
    );
    assert_eq!(fail_budget_plan["ok"], false, "{fail_budget_plan}");
    assert_eq!(fail_budget_plan["error"], "teleport_preflight_blocked");
    let gate4_overflow = crate::daemon::teleport::verify::run_zero_write_verification_gate(
        &src_ctx2.daemon.config.state_dir,
        "clone-g4",
        ActiveEngine::Codex,
        None,
        &src_cwd,
        None,
        &crate::daemon::teleport::manifest::ZeroSecretManifest {
            max_hydration_tokens: Some(10),
            ..Default::default()
        },
        &[],
        false,
        Locale::En,
    );
    assert!(!gate4_overflow.passed);
    assert!(
        gate4_overflow
            .checks
            .iter()
            .any(|c| c.name == "engine_input_budget" && !c.ok)
    );
    assert_eq!(
        src_ctx2.clones.get("clone-g4").unwrap().status,
        CloneStatus::Active
    );

    src_ctx.stopping.store(true, Ordering::Release);
    dst_ctx.stopping.store(true, Ordering::Release);
    src_srv.wake_and_join();
    dst_srv.wake_and_join();
    let _ = fs::remove_dir_all(&src_dir);
    let _ = fs::remove_dir_all(&dst_dir);
}

#[test]
fn v0235_topology_snapshot_backward_compat_deserializes_v0234_json_and_clear_recent_rpc() {
    let legacy_json = json!({
        "node_id": "node-legacy",
        "version": "0.23.4",
        "bots": [{
            "actor_key": "bot-l",
            "bot_id": 10,
            "display_name": "Legacy",
            "online": true
        }],
        "routes": [{
            "lane_key": "legacy-solo",
            "bot_actor": "bot-l",
            "channel_id": 900,
            "trust_domain": "personal",
            "is_desktop": true,
            "in_flight": false,
            "queued": 0,
            "model_label": "gemini-4-neon-high",
            "display_name": "Legacy"
        }],
        "clones": [{
            "clone_id": "c-legacy",
            "name": "Old Clone",
            "owner_bot": "bot-l",
            "thread_id": 901,
            "parent_channel": 900,
            "trust_domain": "personal",
            "engine": "agy",
            "is_desktop_proxy": false,
            "in_flight": false
        }],
        "active_routes": 0,
        "active_clones": 0,
        "pending_ask_count": 1,
        "offline_waiters_count": 0,
        "degraded_lanes_count": 0,
        "updated_epoch": 1700000000
    });
    let parsed: NodeTopologySnapshot =
        serde_json::from_value(legacy_json).expect("v0.23.4 JSON must deserialize cleanly");
    assert_eq!(parsed.node_id, "node-legacy");
    assert_eq!(parsed.display_name, None);
    assert!(parsed.pending_asks.is_empty());
    assert!(parsed.recent_completions.is_empty());
    assert_eq!(parsed.routes[0].started_epoch, None);
    assert_eq!(parsed.routes[0].stage_note, None);
    assert_eq!(parsed.routes[0].badge_label, None);
    assert_eq!(parsed.clones[0].started_epoch, None);
    assert_eq!(parsed.clones[0].stage_note, None);
    assert_eq!(parsed.clones[0].badge_label, None);

    // Verify clear_recent RPC endpoint returns 200 ok and topology snapshot populates new fields.
    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let peer_cfg = FederationNodeConfig {
        node_id: "hub-peer".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["personal".to_owned()],
        secret_env: Some("TEST_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let (dir, ctx, fed) = build_same_owner_context(
        "v0235-topo-clear",
        "spoke-a",
        "127.0.0.1:0",
        10,
        100,
        "personal",
        peer_cfg.clone(),
        &secret,
    );
    let snap = super::control::collect_local_topology_snapshot(&ctx, &fed, &peer_cfg);
    assert_eq!(snap.node_id, "spoke-a");
    assert_eq!(snap.routes.len(), 1);
    let (code, body) = super::control::handle_control_rpc(
        &ctx,
        &fed,
        &peer_cfg.node_id,
        super::control::PATH_CONTROL_COCKPIT_CLEAR_RECENT,
        &json!({}),
    );
    assert_eq!(code, 200, "{body}");
    assert_eq!(body["ok"], true);

    // Peer with a different allowed trust domain must see 0 routes/asks/completions.
    let other_peer = FederationNodeConfig {
        allowed_trust_domains: vec!["other".to_owned()],
        ..peer_cfg
    };
    let filtered = super::control::collect_local_topology_snapshot(&ctx, &fed, &other_peer);
    assert!(filtered.routes.is_empty());
    assert!(filtered.pending_asks.is_empty());
    assert!(filtered.recent_completions.is_empty());
    let _ = fs::remove_dir_all(&dir);
}
