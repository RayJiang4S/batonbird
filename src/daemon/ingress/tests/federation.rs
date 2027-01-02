use super::super::router::RouteResolution;
use super::super::*;
use super::{mk_headless_clone, unique_dir};
use crate::daemon::clone::CloneRegistry;
use crate::daemon::media::TranscriptEchoStore;
use crate::daemon_config::{DaemonConfig, ValidatedDaemon};
use crate::i18n::Locale;
use crate::preview::{DiscordPreview, PreviewHttp};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::num::NonZeroU64 as Id;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[test]
fn federated_ingress_routing_guardrails_dedupe_offline_and_retention_isolation() {
    use crate::daemon::federation::{
        FederationManager,
        control::{
            INGRESS_FORWARD_MAX_AUDIO_BYTES, NodeTopologySnapshot, PATH_CONTROL_INGRESS_FORWARD,
            RemoteBotSummary, RemoteCloneSummary, RemoteRouteSummary,
        },
        spawn_federation_server, wake_federation_server,
    };
    use crate::daemon_config::{FederationConfig, FederationNodeConfig, NodeTrustTier};

    #[derive(Clone)]
    struct FedMockReq {
        method: String,
        path: String,
        content_type: String,
        body: String,
    }
    struct FedMockMw {
        bot_id: &'static str,
        calls: Arc<Mutex<Vec<FedMockReq>>>,
        next_msg_id: Arc<AtomicU64>,
    }
    impl ureq::middleware::Middleware for FedMockMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody<'_>>,
            _next: ureq::middleware::MiddlewareNext<'_>,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path = req
                .uri()
                .path_and_query()
                .map(|p| p.as_str().to_owned())
                .unwrap_or_else(|| req.uri().path().to_owned());
            let ct = req
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            let body = String::from_utf8_lossy(&buf).into_owned();
            self.calls.lock().unwrap().push(FedMockReq {
                method: method.clone(),
                path: path.clone(),
                content_type: ct,
                body,
            });
            if method == "GET" && path == "/api/v10/users/@me" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(
                        ureq::Body::builder()
                            .data(format!(r#"{{"id":"{}","bot":true}}"#, self.bot_id)),
                    )
                    .unwrap());
            }
            if method == "GET" && path == "/api/v10/users/1" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(
                        r#"{"id":"1","username":"owner","global_name":"OwnerDisplay","avatar":"av1"}"#,
                    ))
                    .unwrap());
            }
            if path.ends_with("/webhooks") {
                if method == "GET" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data("[]"))
                        .unwrap());
                }
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"8100","token":"tok-8100"}"#))
                    .unwrap());
            }
            let mid = self
                .next_msg_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(format!(r#"{{"id":"{mid}"}}"#)))
                .unwrap())
        }
    }

    let dir = unique_dir("fed-ingress");
    let hub_retain_dir = dir.join("hub-retain");
    let spoke_retain_dir = dir.join("spoke-retain");
    fs::create_dir_all(dir.join("hub-state")).unwrap();
    fs::create_dir_all(dir.join("spoke-state")).unwrap();
    fs::create_dir_all(&hub_retain_dir).unwrap();
    fs::create_dir_all(&spoke_retain_dir).unwrap();

    let secret = b"0123456789abcdef0123456789abcdef01234567".to_vec();

    // --- 1. Spoke node (`node-work`) with real loopback federation HTTP server ---
    let spoke_doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("spoke-state"),
        "desktop_socket": dir.join("spoke.sock"),
        "bots": [
            {"actor_key": "workdesk", "bot": 30, "display_name": "🏢 远端工位", "keychain_service": "s", "keychain_account": "w"}
        ],
        "routes": [
            {
                "lane_key": "workdesk-solo",
                "channel": 500,
                "bot_actor": "workdesk",
                "trust_domain": "company",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-work"), "conversation": "33333333-2222-3333-4444-555555555555"}
            }
        ],
        "media": {
            "retain_media": true,
            "retain_dir": spoke_retain_dir
        }
    });
    let spoke_daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&spoke_doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let spoke_clones = Arc::new(CloneRegistry::open(&dir.join("spoke-state")).unwrap());
    spoke_clones
        .insert(mk_headless_clone(
            "clone-work-1",
            "workdesk",
            500,
            9501,
            "工单排查专项",
            "company",
            dir.join("spoke-cwd"),
        ))
        .unwrap();
    let spoke_calls = Arc::new(Mutex::new(Vec::<FedMockReq>::new()));
    let spoke_api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(FedMockMw {
                bot_id: "30",
                calls: Arc::clone(&spoke_calls),
                next_msg_id: Arc::new(AtomicU64::new(950_000)),
            }),
            Id::new(30).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let hub_peer_for_spoke = FederationNodeConfig {
        node_id: "node-hub".to_owned(),
        display_name: None,
        base_url: String::new(),
        tunnel_url: None,
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["company".to_owned()],
        keychain_account: None,
        secret_env: Some("TEST_FED_INGRESS_SECRET".to_owned()),
        cf_access_client_id_env: None,
        cf_access_client_secret_env: None,
        cf_access_client_id_account: None,
        cf_access_client_secret_account: None,
        allow_outbound_to: Vec::new(),
        allow_inbound_from: Vec::new(),
    };
    let spoke_fed_cfg = FederationConfig {
        enabled: true,
        node_id: "node-work".to_owned(),
        display_name: Some("WorkStation".to_owned()),
        listen_addr: "127.0.0.1:0".to_owned(),
        keychain_service: None,
        max_clock_skew_secs: 60,
        default_reply_ttl_secs: 3600,
        max_body_bytes: 131_072,
        nodes: vec![hub_peer_for_spoke.clone()],
    };
    let spoke_fed = Arc::new(
        FederationManager::open_with_config(
            spoke_fed_cfg,
            &dir.join("spoke-state"),
            BTreeMap::from([("node-hub".to_owned(), secret.clone())]),
        )
        .unwrap(),
    );
    let spoke_stopping = Arc::new(AtomicBool::new(false));
    let spoke_ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&spoke_daemon),
        hub: None,
        telemetry: Arc::new(crate::daemon::telemetry::DaemonTelemetry::new(
            &spoke_daemon,
        )),
        socket_path: dir.join("spoke-d.sock"),
        clients: BTreeMap::from([("workdesk".to_owned(), Arc::clone(&spoke_api))]),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&spoke_clones),
        conv_locks: Arc::new(crate::daemon::turn::ConversationLocks::default()),
        overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
            &dir.join("spoke-state"),
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&dir.join("spoke-state")).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&spoke_fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::clone(&spoke_stopping),
    });
    let spoke_srv = spawn_federation_server(Arc::clone(&spoke_ctx), Arc::clone(&spoke_stopping))
        .unwrap()
        .unwrap();
    let spoke_addr = spoke_srv.local_addr.unwrap();

    // --- 2. Wire capture server for `node-big` (> 4 MiB audio_dropped test) ---
    let big_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let big_addr = big_listener.local_addr().unwrap();
    let captured_big = Arc::new(Mutex::new(None::<(String, Value)>));
    let captured_big_bg = Arc::clone(&captured_big);
    let big_thread = thread::spawn(move || {
        let (mut sock, _) = big_listener.accept().unwrap();
        let _ = sock.set_read_timeout(Some(Duration::from_secs(5)));
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = sock.read(&mut tmp).unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };
        let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let path = head
            .lines()
            .next()
            .unwrap_or("")
            .split_whitespace()
            .nth(1)
            .unwrap_or("")
            .to_owned();
        let cl: usize = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        let mut body_bytes = buf[header_end + 4..].to_vec();
        while body_bytes.len() < cl {
            let n = sock.read(&mut tmp).unwrap();
            if n == 0 {
                break;
            }
            body_bytes.extend_from_slice(&tmp[..n]);
        }
        body_bytes.truncate(cl);
        let json_val: Value = serde_json::from_slice(&body_bytes).unwrap();
        *captured_big_bg.lock().unwrap() = Some((path, json_val));
        let resp_body = r#"{"ok":true,"deduped":false}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
            resp_body.len()
        );
        let _ = sock.write_all(resp.as_bytes());
        let _ = sock.flush();
    });

    // --- 2b. Mock OpenAI-compatible STT server for Hub (2 audio turns) ---
    let stt_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stt_addr = stt_listener.local_addr().unwrap();
    let stt_replies = vec!["检查一下发布状态", "超大语音文本回退"];
    let stt_thread = thread::spawn(move || {
        let mut tmp = [0u8; 16_384];
        for reply_text in stt_replies {
            let (mut sock, _) = stt_listener.accept().unwrap();
            let _ = sock.set_read_timeout(Some(Duration::from_secs(10)));
            let mut buf = Vec::new();
            let header_end = loop {
                let n = sock.read(&mut tmp).unwrap();
                assert!(n > 0, "unexpected EOF reading mock STT headers");
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos;
                }
            };
            let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
            let cl: usize = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.trim()
                        .eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            let mut have = buf.len() - (header_end + 4);
            while have < cl {
                let n = sock.read(&mut tmp).unwrap();
                if n == 0 {
                    break;
                }
                have += n;
            }
            let body = json!({ "text": reply_text }).to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes());
            let _ = sock.flush();
        }
    });

    // --- 3. Hub node (`node-hub`) with personal `hub_retain_dir` and 2 tokens ---
    let hub_doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("hub-state"),
        "desktop_socket": dir.join("hub.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"}
        ],
        "routes": [
            {
                "lane_key": "coordinator-solo",
                "channel": 100,
                "bot_actor": "coordinator",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-hub"), "conversation": "11111111-2222-3333-4444-555555555555"}
            }
        ],
        "media": {
            "retain_media": true,
            "retain_dir": hub_retain_dir,
            "audio": {
                "enabled": true,
                "providers": [{
                    "kind": "openai_compatible",
                    "base_url": format!("http://{stt_addr}/v1"),
                    "model": "mock-stt"
                }]
            }
        },
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {
                "node-work:workdesk": ["远端工位", "工位助手"],
                "node-big:bigdesk": ["大文件台"]
            },
            "tokens": [
                {
                    "id": "phone-full",
                    "token_env": "BATONBIRD_TEST_FED_FULL",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal", "company"],
                    "allow_clones": true
                },
                {
                    "id": "phone-personal-only",
                    "token_env": "BATONBIRD_TEST_FED_PERSONAL",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal"],
                    "allow_clones": true
                }
            ]
        }
    });
    let hub_daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&hub_doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let hub_clones = Arc::new(CloneRegistry::open(&dir.join("hub-state")).unwrap());
    let hub_calls = Arc::new(Mutex::new(Vec::<FedMockReq>::new()));
    let hub_api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(FedMockMw {
                bot_id: "10",
                calls: Arc::clone(&hub_calls),
                next_msg_id: Arc::new(AtomicU64::new(910_000)),
            }),
            Id::new(10).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let work_peer_cfg = FederationNodeConfig {
        node_id: "node-work".to_owned(),
        display_name: Some("WorkStation".to_owned()),
        base_url: format!("http://{spoke_addr}"),
        tunnel_url: None,
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["company".to_owned()],
        keychain_account: None,
        secret_env: Some("TEST_FED_INGRESS_SECRET".to_owned()),
        cf_access_client_id_env: None,
        cf_access_client_secret_env: None,
        cf_access_client_id_account: None,
        cf_access_client_secret_account: None,
        allow_outbound_to: Vec::new(),
        allow_inbound_from: Vec::new(),
    };
    let big_peer_cfg = FederationNodeConfig {
        node_id: "node-big".to_owned(),
        base_url: format!("http://{big_addr}"),
        ..work_peer_cfg.clone()
    };
    let hub_fed_cfg = FederationConfig {
        enabled: true,
        node_id: "node-hub".to_owned(),
        display_name: None,
        listen_addr: "127.0.0.1:0".to_owned(),
        keychain_service: None,
        max_clock_skew_secs: 60,
        default_reply_ttl_secs: 3600,
        max_body_bytes: 131_072,
        nodes: vec![work_peer_cfg.clone(), big_peer_cfg.clone()],
    };
    let hub_fed = Arc::new(
        FederationManager::open_with_config(
            hub_fed_cfg,
            &dir.join("hub-state"),
            BTreeMap::from([
                ("node-work".to_owned(), secret.clone()),
                ("node-big".to_owned(), secret.clone()),
            ]),
        )
        .unwrap(),
    );
    // Register synced `node-work` topology containing:
    // - 1 routable PrivateSolo route (`workdesk`, synced channel_name)
    // - 1 non-routable route (`workcollab`, `ingress_routable: false`)
    // - 1 active remote clone (`clone-work-1`)
    let work_snap = NodeTopologySnapshot {
        node_id: "node-work".to_owned(),
        display_name: Some("WorkStation".to_owned()),
        version: "0.24.1".to_owned(),
        bots: vec![RemoteBotSummary {
            actor_key: "workdesk".to_owned(),
            bot_id: 30,
            display_name: "🏢 远端工位".to_owned(),
            online: true,
        }],
        routes: vec![
            RemoteRouteSummary {
                lane_key: "workdesk-solo".to_owned(),
                bot_actor: "workdesk".to_owned(),
                channel_id: 500,
                trust_domain: "company".to_owned(),
                is_desktop: true,
                in_flight: false,
                queued: 0,
                model_label: "gemini".to_owned(),
                display_name: "🏢 远端工位".to_owned(),
                started_epoch: None,
                stage_note: None,
                badge_label: None,
                channel_name: Some("🏢·远端工位-办公机".to_owned()),
                ingress_routable: true,
            },
            RemoteRouteSummary {
                lane_key: "workcollab-room".to_owned(),
                bot_actor: "workcollab".to_owned(),
                channel_id: 501,
                trust_domain: "company".to_owned(),
                is_desktop: false,
                in_flight: false,
                queued: 0,
                model_label: "gemini".to_owned(),
                display_name: "协作群".to_owned(),
                started_epoch: None,
                stage_note: None,
                badge_label: None,
                channel_name: Some("协作群".to_owned()),
                ingress_routable: false,
            },
        ],
        clones: vec![RemoteCloneSummary {
            clone_id: "clone-work-1".to_owned(),
            name: "工单排查专项".to_owned(),
            owner_bot: "workdesk".to_owned(),
            thread_id: 9501,
            parent_channel: 500,
            trust_domain: "company".to_owned(),
            engine: "agy".to_owned(),
            is_desktop_proxy: false,
            in_flight: false,
            started_epoch: None,
            stage_note: None,
            badge_label: None,
        }],
        active_routes: 2,
        active_clones: 1,
        pending_ask_count: 0,
        pending_asks: Vec::new(),
        recent_completions: Vec::new(),
        offline_waiters_count: 0,
        degraded_lanes_count: 0,
        updated_epoch: 1_800_000_000,
    };
    hub_fed
        .topology
        .register_snapshot(&hub_daemon, &hub_clones, &work_peer_cfg, work_snap)
        .unwrap();
    let big_snap = NodeTopologySnapshot {
        node_id: "node-big".to_owned(),
        display_name: None,
        version: "0.24.1".to_owned(),
        bots: vec![RemoteBotSummary {
            actor_key: "bigdesk".to_owned(),
            bot_id: 40,
            display_name: "📦 大文件台".to_owned(),
            online: true,
        }],
        routes: vec![RemoteRouteSummary {
            lane_key: "bigdesk-solo".to_owned(),
            bot_actor: "bigdesk".to_owned(),
            channel_id: 600,
            trust_domain: "company".to_owned(),
            is_desktop: false,
            in_flight: false,
            queued: 0,
            model_label: "gemini".to_owned(),
            display_name: "📦 大文件台".to_owned(),
            started_epoch: None,
            stage_note: None,
            badge_label: None,
            channel_name: None,
            ingress_routable: true,
        }],
        clones: Vec::new(),
        active_routes: 1,
        active_clones: 0,
        pending_ask_count: 0,
        pending_asks: Vec::new(),
        recent_completions: Vec::new(),
        offline_waiters_count: 0,
        degraded_lanes_count: 0,
        updated_epoch: 1_800_000_000,
    };
    hub_fed
        .topology
        .register_snapshot(&hub_daemon, &hub_clones, &big_peer_cfg, big_snap)
        .unwrap();

    let hub_ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&hub_daemon),
        hub: None,
        telemetry: Arc::new(crate::daemon::telemetry::DaemonTelemetry::new(&hub_daemon)),
        socket_path: dir.join("hub-d.sock"),
        clients: BTreeMap::from([("coordinator".to_owned(), Arc::clone(&hub_api))]),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&hub_clones),
        conv_locks: Arc::new(crate::daemon::turn::ConversationLocks::default()),
        overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
            &dir.join("hub-state"),
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&dir.join("hub-state")).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&hub_fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });
    let hub_echo = Arc::new(TranscriptEchoStore::new());
    let aliases = hub_daemon.hot_ingress_aliases();
    let remote_nodes = hub_fed.topology.same_owner_snapshots();
    let channel_names = BTreeMap::new();
    let full_tok = hub_daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let personal_tok = hub_daemon.config.ingress.as_ref().unwrap().tokens[1].clone();

    // 1. Remote solo `voice_prefix` via `aliases["node-work:workdesk"]`, AND non-routable
    //    `ingress_routable: false` route is ignored.
    match router::resolve_ingress_route_with_remotes(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        None,
        None,
        Some("工位助手，看一下构建状态"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(target.target_id_for_response(), "node-work:workdesk");
            assert_eq!(target.remote_node_id(), Some("node-work"));
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(stripped_text.as_deref(), Some("看一下构建状态"));
            assert!(!in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(
        router::resolve_explicit_target_with_remotes(
            &hub_daemon,
            &hub_clones,
            &remote_nodes,
            &full_tok,
            "node-work:workcollab",
        )
        .is_none()
    );
    assert_eq!(
        router::resolve_screen_header_with_remotes(
            &hub_daemon,
            &hub_clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &full_tok,
            "#协作群",
        ),
        None
    );

    // 2. Remote active clone `screen_header` (exact + mobile ellipsis truncation).
    for hdr in [
        "工单排查专项\n#🏢·远端工位-办公机",
        "工单排查…\n#🏢·远端工位-办公机",
    ] {
        match router::resolve_ingress_route_with_remotes(
            &hub_daemon,
            &hub_clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &full_tok,
            None,
            Some(hdr),
            Some("继续查一下日志"),
        )
        .unwrap()
        {
            RouteResolution::Matched {
                target,
                route_source,
                in_target_channel,
                ..
            } => {
                assert_eq!(target.target_id_for_response(), "node-work:clone-work-1");
                assert_eq!(route_source, "screen_header");
                assert!(in_target_channel);
            }
            other => panic!("unexpected {other:?} for {hdr}"),
        }
    }

    // 3. Remote solo `screen_header` via synced `channel_name` (including OCR leading icon).
    for hdr in ["#🏢·远端工位-办公机", "＜ #豳-远端工位-办公机〉"] {
        match router::resolve_ingress_route_with_remotes(
            &hub_daemon,
            &hub_clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &full_tok,
            None,
            Some(hdr),
            Some("进度如何"),
        )
        .unwrap()
        {
            RouteResolution::Matched {
                target,
                route_source,
                in_target_channel,
                ..
            } => {
                assert_eq!(target.target_id_for_response(), "node-work:workdesk");
                assert_eq!(route_source, "screen_header");
                assert!(in_target_channel);
            }
            other => panic!("unexpected {other:?} for {hdr}"),
        }
    }

    // 4. Strategy Y cross-node redirect & delegation stay.
    match router::resolve_ingress_route_with_remotes(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        None,
        Some("# 👑·Alpha"),
        Some("工位助手，查一下单号"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            in_target_channel,
            ..
        } => {
            assert_eq!(target.target_id_for_response(), "node-work:workdesk");
            assert_eq!(route_source, "voice_prefix");
            assert!(!in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }
    match router::resolve_ingress_route_with_remotes(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        None,
        Some("#🏢·远端工位-办公机"),
        Some("Alpha，帮我看下家庭日程"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            in_target_channel,
            ..
        } => {
            assert_eq!(target.target_id_for_response(), "coordinator");
            assert_eq!(route_source, "voice_prefix");
            assert!(!in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }
    match router::resolve_ingress_route_with_remotes(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        None,
        Some("#🏢·远端工位-办公机"),
        Some("让Alpha查一下"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            in_target_channel,
            ..
        } => {
            assert_eq!(target.target_id_for_response(), "node-work:workdesk");
            assert_eq!(route_source, "screen_header");
            assert!(in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }

    // 5. Cross-trust-domain fail-closed (Hub resolver + Spoke RPC).
    assert!(matches!(
        router::resolve_ingress_route_with_remotes(
            &hub_daemon,
            &hub_clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &personal_tok,
            None,
            None,
            Some("工位助手，查一下"),
        ),
        Some(RouteResolution::DomainDenied { target_domain, .. }) if target_domain == "company"
    ));
    let restricted_peer = FederationNodeConfig {
        allowed_trust_domains: vec!["personal".to_owned()],
        ..hub_peer_for_spoke.clone()
    };
    let (dom_code, dom_body) = dispatch::handle_federated_ingress_forward(
        &spoke_ctx,
        &spoke_fed,
        &restricted_peer,
        "node-hub",
        &json!({
            "request_id": "req-dom-deny",
            "idempotency_key": "idem-dom-deny",
            "forwarded": true,
            "hop": 1,
            "target_kind": "solo",
            "target_id": "workdesk",
            "channel_id": 500,
            "text": "should be denied",
            "is_audio": false
        }),
        Locale::ZhCn,
    );
    assert_eq!(dom_code, 403);
    assert_eq!(dom_body["error"], "federation_trust_domain_denied");

    // 6. Single-hop loop guard (`hop: 2` and `forwarded: false`).
    for bad in [
        json!({
            "request_id": "req-loop-1",
            "idempotency_key": "idem-loop-1",
            "forwarded": true,
            "hop": 2,
            "target_kind": "solo",
            "target_id": "workdesk",
            "text": "loop"
        }),
        json!({
            "request_id": "req-loop-2",
            "idempotency_key": "idem-loop-2",
            "forwarded": false,
            "hop": 1,
            "target_kind": "solo",
            "target_id": "workdesk",
            "text": "loop"
        }),
    ] {
        let (code, body) = dispatch::handle_federated_ingress_forward(
            &spoke_ctx,
            &spoke_fed,
            &hub_peer_for_spoke,
            "node-hub",
            &bad,
            Locale::ZhCn,
        );
        assert_eq!(code, 400);
        assert_eq!(body["error"], "ingress_forward_loop");
    }

    // 7. E2E forward with bounded `.m4a` audio: Hub personal `hub_retain_dir` stays EMPTY,
    //    spoke receives Owner Webhook echo with `voice-message.m4a`, spoke retains locally,
    //    and replaying the same `idempotency_key` returns `deduped: true` without duplicate echo.
    let small_audio = b"\x00\x00\x00\x18ftypM4A \x01\x02\x03\x04\x05\x06\x07\x08".to_vec();
    let hub_tmp = safe_temp_audio_path(&dir.join("hub-state"), "ing-fed-e2e", "m4a").unwrap();
    fs::write(&hub_tmp, &small_audio).unwrap();
    let target_work = router::resolve_explicit_target_with_remotes(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &full_tok,
        "node-work:workdesk",
    )
    .unwrap();
    let mut e2e_route_res = None;
    dispatch::process_ingress_job(
        &hub_ctx,
        &hub_echo,
        dispatch::IngressDispatchJob {
            request_id: "ing-fed-e2e".to_owned(),
            token: full_tok.clone(),
            direct_text: Some("检查一下发布状态".to_owned()),
            explicit_target: Some("node-work:workdesk".to_owned()),
            screen_header: None,
            channel_names: BTreeMap::new(),
            audio: Some(dispatch::IngressAudioInput {
                temp_path: hub_tmp.clone(),
                filename: "voice.m4a".to_owned(),
                content_type: "audio/m4a",
                ext: "m4a",
                size: small_audio.len() as u64,
                bytes: small_audio.clone(),
            }),
            pre_resolved: Some((target_work, "explicit", false)),
            placeholder_anchor: None,
            idempotency_key: Some("idem-fed-e2e".to_owned()),
            soft_warn: None,
            started: Instant::now(),
        },
        |t, src, in_t| e2e_route_res = Some((t.map(|x| x.target_id_for_response()), src, in_t)),
    );
    assert_eq!(
        e2e_route_res,
        Some((Some("node-work:workdesk".to_owned()), "explicit", false))
    );
    assert!(
        !hub_tmp.exists(),
        "Hub temp audio must be deleted after forward"
    );
    assert!(
        fs::read_dir(&hub_retain_dir).unwrap().next().is_none(),
        "Hub personal retain_dir must remain empty for remote company audio"
    );
    let wh_posts: Vec<_> = spoke_calls
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.method == "POST" && r.path.contains("/webhooks/8100/"))
        .cloned()
        .collect();
    assert_eq!(wh_posts.len(), 1, "expected 1 Owner Webhook echo on spoke");
    assert!(wh_posts[0].content_type.starts_with("multipart/form-data"));
    assert!(wh_posts[0].body.contains("voice-message.m4a"));
    assert!(wh_posts[0].body.contains("检查一下发布状态"));

    // Wait briefly for spoke's async `retain_and_cleanup_temp_async` to archive `.m4a` + `.transcript.json`.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut spoke_archived_m4a = false;
    let mut spoke_archived_tr = false;
    while Instant::now() < deadline {
        if let Ok(days) = fs::read_dir(&spoke_retain_dir) {
            for day in days.flatten() {
                if let Ok(files) = fs::read_dir(day.path()) {
                    for entry in files.flatten() {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        if name.ends_with(".m4a") {
                            spoke_archived_m4a = true;
                        }
                        if name.ends_with(".transcript.json") {
                            spoke_archived_tr = true;
                        }
                    }
                }
            }
        }
        if spoke_archived_m4a && spoke_archived_tr {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        spoke_archived_m4a && spoke_archived_tr,
        "spoke retain_dir should archive both .m4a and .transcript.json (m4a={spoke_archived_m4a}, tr={spoke_archived_tr})"
    );

    // Replay with the same `idempotency_key` -> `deduped: true`, zero duplicate webhook echo.
    let (dup_code, dup_body) = dispatch::handle_federated_ingress_forward(
        &spoke_ctx,
        &spoke_fed,
        &hub_peer_for_spoke,
        "node-hub",
        &json!({
            "request_id": "ing-fed-e2e-retry",
            "idempotency_key": "idem-fed-e2e",
            "forwarded": true,
            "hop": 1,
            "target_kind": "solo",
            "target_id": "workdesk",
            "channel_id": 500,
            "text": "检查一下发布状态",
            "is_audio": true
        }),
        Locale::ZhCn,
    );
    assert_eq!(dup_code, 200);
    assert_eq!(dup_body["deduped"], true);
    let wh_count_after = spoke_calls
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.method == "POST" && r.path.contains("/webhooks/8100/"))
        .count();
    assert_eq!(
        wh_count_after, 1,
        "idempotent replay must not duplicate echo"
    );

    // 8. Oversized audio (> 4 MiB) downgrades upfront to text-only (`audio_dropped: true`).
    //    Also pre-seed a stray `.transcript.json` sidecar to prove defense-in-depth:
    //    ephemeral ingress STT ignores it AND cleanup deletes both audio and sidecar.
    let mut big_audio = vec![0u8; INGRESS_FORWARD_MAX_AUDIO_BYTES + 128];
    big_audio[..8].copy_from_slice(b"\x00\x00\x00\x18ftyp");
    let big_tmp = safe_temp_audio_path(&dir.join("hub-state"), "ing-fed-big", "m4a").unwrap();
    let big_sidecar = {
        let mut os = big_tmp.as_os_str().to_os_string();
        os.push(".transcript.json");
        PathBuf::from(os)
    };
    fs::write(&big_tmp, &big_audio).unwrap();
    fs::write(
        &big_sidecar,
        r#"{"text":"stale-sidecar-should-not-load","provider_kind":"x","model":"m","duration_secs":null,"elapsed_ms":0,"cached":false,"truncated":false}"#,
    )
    .unwrap();
    let target_big = router::resolve_explicit_target_with_remotes(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &full_tok,
        "node-big:bigdesk",
    )
    .unwrap();
    dispatch::process_ingress_job(
        &hub_ctx,
        &hub_echo,
        dispatch::IngressDispatchJob {
            request_id: "ing-fed-big".to_owned(),
            token: full_tok.clone(),
            direct_text: Some("超大语音文本回退".to_owned()),
            explicit_target: Some("node-big:bigdesk".to_owned()),
            screen_header: None,
            channel_names: BTreeMap::new(),
            audio: Some(dispatch::IngressAudioInput {
                temp_path: big_tmp.clone(),
                filename: "big.m4a".to_owned(),
                content_type: "audio/m4a",
                ext: "m4a",
                size: big_audio.len() as u64,
                bytes: big_audio,
            }),
            pre_resolved: Some((target_big, "explicit", false)),
            placeholder_anchor: None,
            idempotency_key: Some("idem-fed-big".to_owned()),
            soft_warn: None,
            started: Instant::now(),
        },
        |_, _, _| {},
    );
    big_thread.join().unwrap();
    let (big_path, big_payload) = captured_big.lock().unwrap().take().unwrap();
    assert_eq!(big_path, PATH_CONTROL_INGRESS_FORWARD);
    assert_eq!(big_payload["audio_dropped"], true);
    assert!(big_payload.get("audio").is_none());
    assert_eq!(big_payload["text"], "超大语音文本回退");
    assert!(!big_tmp.exists());
    assert!(!big_sidecar.exists());
    assert!(fs::read_dir(&hub_retain_dir).unwrap().next().is_none());
    let hub_tmp_leftover: Vec<String> =
        fs::read_dir(dir.join("hub-state").join("ingress").join("tmp"))
            .ok()
            .into_iter()
            .flat_map(|rd| rd.flatten())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
    assert!(
        hub_tmp_leftover.is_empty(),
        "Hub ingress/tmp must have zero leftover audio or .transcript.json files for remote turns: {hub_tmp_leftover:?}"
    );

    // 9. Offline remote node (no tunnel session, empty `base_url`) -> `remote_offline` + Owner L1 alert.
    let mut offline_nodes = hub_fed.config.nodes.clone();
    offline_nodes[0].base_url = String::new();
    let offline_fed = Arc::new(
        FederationManager::open_with_config(
            FederationConfig {
                nodes: offline_nodes,
                ..hub_fed.config.clone()
            },
            &dir.join("hub-state"),
            BTreeMap::from([("node-work".to_owned(), secret)]),
        )
        .unwrap(),
    );
    let offline_ctx = Arc::new(DesktopIpcContext {
        federation: Some(offline_fed),
        daemon: Arc::clone(&hub_daemon),
        hub: None,
        telemetry: Arc::clone(&hub_ctx.telemetry),
        socket_path: hub_ctx.socket_path.clone(),
        clients: hub_ctx.clients.clone(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&hub_clones),
        conv_locks: Arc::clone(&hub_ctx.conv_locks),
        overrides: Arc::clone(&hub_ctx.overrides),
        model_catalog: Arc::clone(&hub_ctx.model_catalog),
        explicit_handbacks: Arc::clone(&hub_ctx.explicit_handbacks),
        ask_store: Arc::clone(&hub_ctx.ask_store),
        session_pool: Arc::clone(&hub_ctx.session_pool),
        lifecycle_runner: Arc::clone(&hub_ctx.lifecycle_runner),
        wakes: Arc::clone(&hub_ctx.wakes),
        image_guard: Arc::clone(&hub_ctx.image_guard),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });
    hub_calls.lock().unwrap().clear();
    let mut off_res = None;
    let target_off = router::resolve_explicit_target_with_remotes(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &full_tok,
        "node-work:workdesk",
    )
    .unwrap();
    dispatch::process_ingress_job(
        &offline_ctx,
        &hub_echo,
        dispatch::IngressDispatchJob {
            request_id: "ing-fed-off".to_owned(),
            token: full_tok,
            direct_text: Some("离线测试".to_owned()),
            explicit_target: Some("node-work:workdesk".to_owned()),
            screen_header: None,
            channel_names: BTreeMap::new(),
            audio: None,
            pre_resolved: Some((target_off, "explicit", false)),
            placeholder_anchor: None,
            idempotency_key: Some("idem-fed-off".to_owned()),
            soft_warn: None,
            started: Instant::now(),
        },
        |t, src, in_t| off_res = Some((t.is_some(), src, in_t)),
    );
    assert_eq!(off_res, Some((false, "remote_offline", false)));
    assert!(
        hub_calls
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.path == "/api/v10/channels/100/messages"
                && r.body.contains("node-work")
                && r.body.contains("<@1>")),
        "expected Owner L1 offline alert in Hub default channel"
    );

    stt_thread.join().unwrap();
    spoke_stopping.store(true, std::sync::atomic::Ordering::Release);
    wake_federation_server(spoke_addr);
    if let Some(h) = spoke_srv.listener_handle {
        let _ = h.join();
    }
    thread::sleep(Duration::from_millis(60));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn federated_live_rename_syncs_over_reverse_wss_under_one_second() {
    use crate::daemon::clone::{ThreadSyncDecision, ThreadUpdateEvent, handle_thread_update_sync};
    use crate::daemon::federation::FederationManager;
    use crate::daemon::federation::reverse_tunnel::PATH_TUNNEL;
    use crate::daemon::federation::spawn_federation_server;
    use crate::daemon::ingress::lint::{
        ChannelSyncDecision, ChannelUpdateEvent, handle_channel_update_sync,
    };
    use crate::daemon_config::{FederationConfig, FederationNodeConfig, NodeTrustTier};

    struct OkMw;
    impl ureq::middleware::Middleware for OkMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path = req.uri().path().to_owned();
            let mut _buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut _buf);
            let body = if method == "GET" && path == "/api/v10/users/@me" {
                r#"{"id":"30","bot":true}"#
            } else {
                r#"{"id":"555002"}"#
            };
            Ok(ureq::http::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(ureq::Body::builder().data(body))
                .unwrap())
        }
    }

    let dir = unique_dir("v0244-fed-live-rename");
    let hub_state = dir.join("hub-state");
    let spoke_state = dir.join("spoke-state");
    fs::create_dir_all(&hub_state).unwrap();
    fs::create_dir_all(&spoke_state).unwrap();
    let secret = b"0123456789abcdef0123456789abcdef01234567".to_vec();

    // --- Hub ---
    let hub_doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": hub_state,
        "desktop_socket": dir.join("hub.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 领航员", "keychain_service": "s", "keychain_account": "a"}
        ],
        "routes": [
            {
                "lane_key": "coordinator-solo",
                "channel": 100,
                "bot_actor": "coordinator",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("hub-q"), "conversation": "11111111-2222-3333-4444-555555555555"}
            }
        ],
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18511",
            "tokens": [
                {
                    "id": "phone-full",
                    "token_env": "BATONBIRD_TEST_V0244_FED_TOK",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal", "company"],
                    "allow_clones": true
                }
            ]
        }
    });
    let hub_daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&hub_doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let hub_clones = Arc::new(CloneRegistry::open(&hub_state).unwrap());
    let spoke_peer_for_hub = FederationNodeConfig {
        node_id: "spoke-work".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["company".to_owned()],
        secret_env: Some("TEST_V0244_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let hub_fed = Arc::new(
        FederationManager::open_with_config(
            FederationConfig {
                enabled: true,
                node_id: "hub-main".to_owned(),
                display_name: None,
                listen_addr: "127.0.0.1:0".to_owned(),
                keychain_service: None,
                max_clock_skew_secs: 60,
                default_reply_ttl_secs: 3600,
                max_body_bytes: 131_072,
                nodes: vec![spoke_peer_for_hub],
            },
            &hub_state,
            BTreeMap::from([("spoke-work".to_owned(), secret.clone())]),
        )
        .unwrap(),
    );
    let hub_stopping = Arc::new(AtomicBool::new(false));
    let hub_ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&hub_daemon),
        hub: None,
        telemetry: Arc::new(crate::daemon::telemetry::DaemonTelemetry::new(&hub_daemon)),
        socket_path: dir.join("hub.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&hub_clones),
        conv_locks: Arc::new(crate::daemon::turn::ConversationLocks::default()),
        overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
            &hub_state,
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&hub_state).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&hub_fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::clone(&hub_stopping),
    });
    let hub_srv = spawn_federation_server(Arc::clone(&hub_ctx), Arc::clone(&hub_stopping))
        .unwrap()
        .unwrap();
    let hub_addr = hub_srv.local_addr.unwrap();

    // --- Spoke ---
    let spoke_doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": spoke_state,
        "desktop_socket": dir.join("spoke.sock"),
        "bots": [
            {"actor_key": "workdesk", "bot": 30, "display_name": "🏢 远端工位", "keychain_service": "s", "keychain_account": "c"}
        ],
        "routes": [
            {
                "lane_key": "workdesk-solo",
                "channel": 500,
                "bot_actor": "workdesk",
                "trust_domain": "company",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("spoke-q"), "conversation": "33333333-2222-3333-4444-555555555555"}
            }
        ]
    });
    let spoke_daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&spoke_doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let spoke_clones = Arc::new(CloneRegistry::open(&spoke_state).unwrap());
    spoke_clones
        .insert(mk_headless_clone(
            "clone-work-1",
            "workdesk",
            500,
            9501,
            "旧工单排查",
            "company",
            dir.join("spoke-cwd"),
        ))
        .unwrap();
    let spoke_api = Arc::new(
        DiscordPreview::connect(PreviewHttp::fixture(OkMw), Id::new(30).unwrap(), |_| false)
            .unwrap(),
    );
    let hub_peer_for_spoke = FederationNodeConfig {
        node_id: "hub-main".to_owned(),
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["company".to_owned()],
        tunnel_url: Some(format!("ws://{hub_addr}{PATH_TUNNEL}")),
        secret_env: Some("TEST_V0244_FED_SECRET".to_owned()),
        ..Default::default()
    };
    let spoke_fed = Arc::new(
        FederationManager::open_with_config(
            FederationConfig {
                enabled: true,
                node_id: "spoke-work".to_owned(),
                display_name: None,
                listen_addr: String::new(),
                keychain_service: None,
                max_clock_skew_secs: 60,
                default_reply_ttl_secs: 3600,
                max_body_bytes: 131_072,
                nodes: vec![hub_peer_for_spoke],
            },
            &spoke_state,
            BTreeMap::from([("hub-main".to_owned(), secret)]),
        )
        .unwrap(),
    );
    let spoke_stopping = Arc::new(AtomicBool::new(false));
    let spoke_ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&spoke_daemon),
        hub: None,
        telemetry: Arc::new(crate::daemon::telemetry::DaemonTelemetry::new(
            &spoke_daemon,
        )),
        socket_path: dir.join("spoke.sock"),
        clients: BTreeMap::from([("workdesk".to_owned(), spoke_api)]),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&spoke_clones),
        conv_locks: Arc::new(crate::daemon::turn::ConversationLocks::default()),
        overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
            &spoke_state,
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&spoke_state).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&spoke_fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::clone(&spoke_stopping),
    });
    let spoke_srv = spawn_federation_server(Arc::clone(&spoke_ctx), Arc::clone(&spoke_stopping))
        .unwrap()
        .unwrap();

    // Wait for initial Reverse-WSS TopologySync.
    let init_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < init_deadline && hub_fed.topology.resolve_channel_owner(9501).is_none() {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(hub_fed.tunnels.has_session("spoke-work"));

    // Fire manual THREAD_UPDATE clone rename & CHANNEL_UPDATE solo rename on Spoke.
    let rename_started = Instant::now();
    assert_eq!(
        handle_thread_update_sync(
            &spoke_ctx,
            "workdesk",
            &ThreadUpdateEvent {
                guild_id: 3,
                thread_id: 9501,
                name: Some("新工单联调验收".to_owned()),
                archived: false,
                locked: false,
            },
            Instant::now(),
        ),
        ThreadSyncDecision::SyncedRename
    );
    assert_eq!(
        handle_channel_update_sync(
            &spoke_ctx,
            "workdesk",
            &ChannelUpdateEvent {
                guild_id: 3,
                channel_id: 500,
                name: "🏢·新工位频道".to_owned(),
            },
        ),
        ChannelSyncDecision::SyncedRename
    );

    // Must propagate to Hub well under 1.5s (vs 5s periodic check interval).
    let sync_deadline = rename_started + Duration::from_millis(1500);
    let mut synced = false;
    while Instant::now() < sync_deadline {
        let snaps = hub_fed.topology.same_owner_snapshots();
        if let Some(proj) = snaps.iter().find(|p| p.node_id == "spoke-work") {
            let clone_ok = proj
                .snapshot
                .clones
                .iter()
                .any(|c| c.clone_id == "clone-work-1" && c.name == "新工单联调验收");
            let ch_ok =
                proj.snapshot.routes.iter().any(|r| {
                    r.channel_id == 500 && r.channel_name.as_deref() == Some("🏢·新工位频道")
                });
            if clone_ok && ch_ok {
                synced = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        synced,
        "spoke renames failed to propagate to hub within 1500ms: {:?}",
        hub_fed.topology.same_owner_snapshots()
    );

    // Verify Hub OCR resolver immediately hits both new remote clone & new remote channel names.
    let remote_nodes = hub_fed.topology.same_owner_snapshots();
    let tok = hub_daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let (clone_hit, _) = router::resolve_screen_header_with_remotes_diag(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &tok,
        "新工单联调验收\n#🏢·新工位频道",
    );
    assert_eq!(
        clone_hit.unwrap().target_id_for_response(),
        "spoke-work:clone-work-1"
    );
    let (solo_hit, _) = router::resolve_screen_header_with_remotes_diag(
        &hub_daemon,
        &hub_clones,
        &remote_nodes,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &tok,
        "#🏢·新工位频道",
    );
    assert_eq!(
        solo_hit.unwrap().target_id_for_response(),
        "spoke-work:workdesk"
    );

    spoke_stopping.store(true, Ordering::Release);
    hub_stopping.store(true, Ordering::Release);
    spoke_srv.wake_and_join();
    hub_srv.wake_and_join();
    let _ = fs::remove_dir_all(&dir);
}
