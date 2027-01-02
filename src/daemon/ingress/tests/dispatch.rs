use super::super::auth::IngressTokenRegistry;
use super::super::dispatch::send_echo_message;
use super::super::*;
use super::{CaptureJsonMw, FallbackEchoMw, mk_headless_clone, unique_dir};
use crate::daemon::clone::CloneRegistry;
use crate::daemon::media::{AudioTranscriptResult, TranscriptEchoStore};
use crate::daemon_config::{DaemonConfig, ValidatedDaemon};
use crate::i18n::Locale;
use crate::presentation::CodeAttachment;
use crate::preview::{DiscordPreview, PreviewHttp};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::num::NonZeroU64 as Id;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[test]
fn echo_uploads_m4a_falls_back_on_failure_and_collapses_over_500_chars() {
    let calls: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let fail_first_multipart = Arc::new(AtomicBool::new(true));

    let http = PreviewHttp::fixture(FallbackEchoMw {
        calls: Arc::clone(&calls),
        fail_first_multipart: Arc::clone(&fail_first_multipart),
    });
    let api = DiscordPreview::connect(http, Id::new(10).unwrap(), |_| false).unwrap();
    let echo_store = TranscriptEchoStore::new();
    let long_text = "测试语音内容。".repeat(90); // > 500 chars
    let tr = AudioTranscriptResult {
        text: long_text,
        provider_kind: "gemini_interactions".to_owned(),
        model: "gemini-3.5-transcribe".to_owned(),
        duration_secs: Some(42),
        elapsed_ms: 800,
        cached: false,
        truncated: false,
    };
    let att = CodeAttachment {
        filename: "voice.m4a".to_owned(),
        content_type: "audio/m4a",
        bytes: b"\x00\x00\x00\x18ftypM4A hello".to_vec(),
    };
    let mid = send_echo_message(
        &api,
        &echo_store,
        "coordinator",
        Id::new(1).unwrap(),
        Id::new(100).unwrap(),
        None,
        Id::new(100).unwrap(),
        &tr.text,
        Some(&tr),
        true,
        false,
        Some(&att),
        Locale::ZhCn,
    )
    .expect("fallback should succeed");
    assert_eq!(mid.get(), 999999);
    let recorded = calls.lock().unwrap();
    assert_eq!(recorded.len(), 2);
    assert!(recorded[0].1.starts_with("multipart/form-data"));
    assert_eq!(recorded[1].1, "application/json");
}

#[test]
fn webhook_echo_caches_supports_threads_falls_back_gracefully_and_blocks_gateway_loops() {
    #[derive(Default)]
    struct WhRecord {
        method: String,
        path: String,
        has_auth: bool,
        content_type: String,
        body: Vec<u8>,
    }
    struct WebhookMockMw {
        calls: Arc<Mutex<Vec<WhRecord>>>,
        list_status: Arc<Mutex<u16>>,
        exec_status: Arc<Mutex<u16>>,
        fail_multipart_once: Arc<AtomicBool>,
    }
    impl ureq::middleware::Middleware for WebhookMockMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody<'_>>,
            _next: ureq::middleware::MiddlewareNext<'_>,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path_q = req
                .uri()
                .path_and_query()
                .map(|p| p.as_str().to_owned())
                .unwrap_or_else(|| req.uri().path().to_owned());
            let has_auth = req.headers().contains_key("authorization");
            let ct = req
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let mut body = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut body);
            self.calls.lock().unwrap().push(WhRecord {
                method: method.clone(),
                path: path_q.clone(),
                has_auth,
                content_type: ct.clone(),
                body,
            });
            if path_q == "/api/v10/users/@me" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"10","bot":true}"#))
                    .unwrap());
            }
            if method == "GET" && path_q == "/api/v10/users/1" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(
                        r#"{"id":"1","username":"owner","global_name":"OwnerDisplay","avatar":"avhash123"}"#,
                    ))
                    .unwrap());
            }
            if path_q.ends_with("/webhooks") {
                let st = *self.list_status.lock().unwrap();
                if st == 403 {
                    return Ok(ureq::http::Response::builder()
                        .status(403)
                        .body(ureq::Body::builder().data(r#"{"code":50013}"#))
                        .unwrap());
                }
                if method == "GET" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data("[]"))
                        .unwrap());
                }
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(
                        ureq::Body::builder().data(r#"{"id":"7001","token":"wh-secret-token-1"}"#),
                    )
                    .unwrap());
            }
            if path_q.starts_with("/api/v10/webhooks/7001/") {
                if ct.starts_with("multipart/form-data")
                    && self
                        .fail_multipart_once
                        .swap(false, std::sync::atomic::Ordering::AcqRel)
                {
                    return Ok(ureq::http::Response::builder()
                        .status(500)
                        .body(ureq::Body::builder().data("{}"))
                        .unwrap());
                }
                let st = *self.exec_status.lock().unwrap();
                if st != 200 {
                    return Ok(ureq::http::Response::builder()
                        .status(st)
                        .body(ureq::Body::builder().data("{}"))
                        .unwrap());
                }
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"888888"}"#))
                    .unwrap());
            }
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(r#"{"id":"777777"}"#))
                .unwrap())
        }
    }

    let calls = Arc::new(Mutex::new(Vec::<WhRecord>::new()));
    let list_status = Arc::new(Mutex::new(200u16));
    let exec_status = Arc::new(Mutex::new(200u16));
    let fail_mp = Arc::new(AtomicBool::new(false));
    let api = DiscordPreview::connect(
        PreviewHttp::fixture(WebhookMockMw {
            calls: Arc::clone(&calls),
            list_status: Arc::clone(&list_status),
            exec_status: Arc::clone(&exec_status),
            fail_multipart_once: Arc::clone(&fail_mp),
        }),
        Id::new(10).unwrap(),
        |_| false,
    )
    .unwrap();
    let echo_store = TranscriptEchoStore::new();
    let att = CodeAttachment {
        filename: dispatch::safe_ascii_audio_filename("m4a"),
        content_type: "audio/m4a",
        bytes: b"\x00\x00\x00\x18ftypM4A ok".to_vec(),
    };
    let tr = AudioTranscriptResult {
        text: "测试语音".to_owned(),
        provider_kind: "gemini_interactions".to_owned(),
        model: "gemini-3.5-transcribe".to_owned(),
        duration_secs: Some(12),
        elapsed_ms: 200,
        cached: false,
        truncated: false,
    };

    // 1. Solo channel creates & executes webhook (no Authorization header, L3, zero mentions, ASCII .m4a).
    let id1 = send_echo_message(
        &api,
        &echo_store,
        "builder",
        Id::new(1).unwrap(),
        Id::new(200).unwrap(),
        None,
        Id::new(200).unwrap(),
        &tr.text,
        Some(&tr),
        true,
        false,
        Some(&att),
        Locale::ZhCn,
    )
    .unwrap();
    assert_eq!(id1.get(), 888888);
    {
        let rec = calls.lock().unwrap();
        let exec = rec
            .iter()
            .find(|r| r.path.starts_with("/api/v10/webhooks/7001/"))
            .expect("webhook executed");
        assert!(
            !exec.has_auth,
            "webhook execute must not send Bot Authorization"
        );
        assert!(exec.content_type.starts_with("multipart/form-data"));
        let raw = String::from_utf8_lossy(&exec.body);
        assert!(raw.contains("OwnerDisplay · 快捷语音"));
        assert!(raw.contains("https://cdn.discordapp.com/avatars/1/avhash123.png"));
        assert!(raw.contains("\"flags\":4096"));
        assert!(raw.contains("\"parse\":[]"));
        assert!(raw.contains("voice-message.m4a"));
    }

    // 2. Second solo call reuses cached owner profile AND cached webhook without GET/POST /webhooks.
    calls.lock().unwrap().clear();
    let _ = send_echo_message(
        &api,
        &echo_store,
        "builder",
        Id::new(1).unwrap(),
        Id::new(200).unwrap(),
        None,
        Id::new(200).unwrap(),
        &tr.text,
        Some(&tr),
        true,
        false,
        None,
        Locale::ZhCn,
    )
    .unwrap();
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.path == "/api/v10/users/1" || r.path.ends_with("/webhooks"))
    );

    // 3. Clone thread uses parent channel webhook + `?thread_id=9103`.
    calls.lock().unwrap().clear();
    let _ = send_echo_message(
        &api,
        &echo_store,
        "coordinator",
        Id::new(1).unwrap(),
        Id::new(100).unwrap(),
        Some(Id::new(9103).unwrap()),
        Id::new(9103).unwrap(),
        "thread voice",
        Some(&tr),
        true,
        false,
        None,
        Locale::ZhCn,
    )
    .unwrap();
    {
        let rec = calls.lock().unwrap();
        assert!(
            rec.iter()
                .any(|r| r.method == "GET" && r.path == "/api/v10/channels/100/webhooks")
        );
        assert!(
            rec.iter()
                .any(|r| r.method == "POST" && r.path == "/api/v10/channels/100/webhooks")
        );
        assert!(
            rec.iter()
                .any(|r| r.path.contains("/webhooks/7001/") && r.path.contains("thread_id=9103"))
        );
    }

    // 4. Attachment upload failure retries text-only webhook before degrading to Bot.
    calls.lock().unwrap().clear();
    fail_mp.store(true, std::sync::atomic::Ordering::Release);
    let id_retry = send_echo_message(
        &api,
        &echo_store,
        "builder",
        Id::new(1).unwrap(),
        Id::new(200).unwrap(),
        None,
        Id::new(200).unwrap(),
        &tr.text,
        Some(&tr),
        true,
        false,
        Some(&att),
        Locale::ZhCn,
    )
    .unwrap();
    assert_eq!(id_retry.get(), 888888);
    {
        let rec = calls.lock().unwrap();
        let wh_calls: Vec<_> = rec
            .iter()
            .filter(|r| r.path.starts_with("/api/v10/webhooks/7001/"))
            .collect();
        assert_eq!(wh_calls.len(), 2);
        assert!(wh_calls[0].content_type.starts_with("multipart/form-data"));
        assert_eq!(wh_calls[1].content_type, "application/json");
    }

    // 5. 404 invalidates cached webhook and falls back to owner-attributed Bot echo.
    calls.lock().unwrap().clear();
    *exec_status.lock().unwrap() = 404;
    let id_404 = send_echo_message(
        &api,
        &echo_store,
        "builder",
        Id::new(1).unwrap(),
        Id::new(200).unwrap(),
        None,
        Id::new(200).unwrap(),
        &tr.text,
        Some(&tr),
        true,
        false,
        Some(&att),
        Locale::ZhCn,
    )
    .unwrap();
    assert_eq!(id_404.get(), 777777);
    {
        let rec = calls.lock().unwrap();
        let bot_post = rec
            .iter()
            .find(|r| r.path == "/api/v10/channels/200/messages")
            .expect("bot fallback sent");
        let raw = String::from_utf8_lossy(&bot_post.body);
        assert!(raw.contains("OwnerDisplay（快捷语音 · 12s）"));
    }

    // 6. 403 Missing Manage Webhooks caches cooldown and skips `/webhooks` on subsequent call.
    calls.lock().unwrap().clear();
    *list_status.lock().unwrap() = 403;
    let id_403a = send_echo_message(
        &api,
        &echo_store,
        "builder",
        Id::new(1).unwrap(),
        Id::new(300).unwrap(),
        None,
        Id::new(300).unwrap(),
        &tr.text,
        Some(&tr),
        true,
        false,
        None,
        Locale::ZhCn,
    )
    .unwrap();
    assert_eq!(id_403a.get(), 777777);
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.path == "/api/v10/channels/300/webhooks")
    );

    calls.lock().unwrap().clear();
    let id_403b = send_echo_message(
        &api,
        &echo_store,
        "builder",
        Id::new(1).unwrap(),
        Id::new(300).unwrap(),
        None,
        Id::new(300).unwrap(),
        &tr.text,
        Some(&tr),
        true,
        false,
        None,
        Locale::ZhCn,
    )
    .unwrap();
    assert_eq!(id_403b.get(), 777777);
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.path.ends_with("/webhooks"))
    );

    // 7. Loop prevention: gateway filters reject webhook MESSAGE_CREATE frames on solo & clone routes.
    let wh_frame = json!({
        "t": "MESSAGE_CREATE",
        "d": {
            "id": "9999999999",
            "guild_id": "3",
            "channel_id": "200",
            "webhook_id": "7001",
            "author": {"id": "7001", "bot": true, "username": "OwnerDisplay · 快捷语音"},
            "content": "> hello",
            "attachments": [],
            "mentions": [],
            "edited_timestamp": null
        }
    });
    assert!(
        crate::lane_runtime::select_solo_or_delegate_inbound(
            &wh_frame,
            Id::new(3).unwrap(),
            Id::new(200).unwrap(),
            Id::new(1).unwrap(),
            Id::new(20).unwrap(),
            &BTreeSet::new(),
            0,
        )
        .is_none()
    );
    let dir = unique_dir("wh-loop");
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    clones
        .insert(mk_headless_clone(
            "clone-wh-1",
            "coordinator",
            100,
            9200,
            "Webhook Test",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    let mut wh_clone_frame = wh_frame;
    wh_clone_frame["d"]["channel_id"] = json!("9200");
    assert!(
        crate::daemon::clone::select_clone_thread_inbound(
            &wh_clone_frame,
            &clones,
            Id::new(3).unwrap(),
            Id::new(1).unwrap(),
            "coordinator",
        )
        .is_none()
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn voice_ingress_strategy_y_waits_for_stt_and_falls_back_to_screen_channel() {
    let dir = unique_dir("voice-strategy-y");
    fs::create_dir_all(dir.join("state")).unwrap();

    // Local loopback mock OpenAI-compatible STT server handling 4 sequential multipart requests.
    let stt_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stt_addr = stt_listener.local_addr().unwrap();
    let script = vec![
        ("工匠，帮我查磁盘", 0u64),
        ("工匠，帮我查磁盘", 0u64),
        ("让工匠查一下", 0u64),
        ("工匠，帮我查磁盘", 400u64),
    ];
    let stt_thread = thread::spawn(move || {
        for (reply_text, delay_ms) in script {
            let (mut sock, _) = stt_listener.accept().unwrap();
            let _ = sock.set_read_timeout(Some(Duration::from_secs(5)));
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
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
            if delay_ms > 0 {
                thread::sleep(Duration::from_millis(delay_ms));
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

    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 Builder", "keychain_service": "s", "keychain_account": "b"}
        ],
        "routes": [
            {
                "lane_key": "coordinator-solo",
                "channel": 100,
                "bot_actor": "coordinator",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-coord"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            },
            {
                "lane_key": "builder-solo",
                "channel": 200,
                "bot_actor": "builder",
                "trust_domain": "family",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-builder"),
                    "conversation": "22222222-2222-3333-4444-555555555555"
                }
            }
        ],
        "media": {
            "audio": {
                "enabled": true,
                "providers": [
                    {
                        "kind": "openai_compatible",
                        "base_url": format!("http://{stt_addr}/v1"),
                        "model": "mock-stt"
                    }
                ]
            }
        },
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {
                "builder": ["工匠"]
            },
            "tokens": [
                {
                    "id": "phone-personal",
                    "token_env": "BATONBIRD_TEST_INGRESS_TOK",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal", "family"],
                    "allow_clones": true
                }
            ]
        }
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let secret = b"super-secret-strategy-y-token-at-least-32-bytes-long!".to_vec();
    let tok_cfg = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let tokens = IngressTokenRegistry::from_fixtures(vec![(tok_cfg, secret.clone())]);
    let api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(CaptureJsonMw(Arc::new(Mutex::new(Vec::new())))),
            Id::new(10).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: None,
        telemetry: Arc::new(crate::daemon::telemetry::DaemonTelemetry::new(&daemon)),
        socket_path: dir.join("d.sock"),
        clients: BTreeMap::from([
            ("coordinator".to_owned(), Arc::clone(&api)),
            ("builder".to_owned(), Arc::clone(&api)),
        ]),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::new(CloneRegistry::open(&dir.join("state")).unwrap()),
        conv_locks: Arc::new(crate::daemon::turn::ConversationLocks::default()),
        overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
            &dir.join("state"),
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&dir.join("state")).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::open(&dir.join("state")).unwrap()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });
    let state = Arc::new(
        IngressServerState::new(ctx, Arc::new(TranscriptEchoStore::new()), tokens).unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let auth_hdr = format!("Bearer {}", String::from_utf8_lossy(&secret));

    let send_voice = |screen_header: &str, wait_ms: u64, idem: &str| -> (u16, Value) {
        let mut mp = Vec::new();
        mp.extend_from_slice(
            format!(
                "--SYBOUND\r\nContent-Disposition: form-data; name=\"screen_header\"\r\n\r\n{screen_header}\r\n"
            )
            .as_bytes(),
        );
        mp.extend_from_slice(
            format!(
                "--SYBOUND\r\nContent-Disposition: form-data; name=\"wait_route_ms\"\r\n\r\n{wait_ms}\r\n"
            )
            .as_bytes(),
        );
        mp.extend_from_slice(
            format!(
                "--SYBOUND\r\nContent-Disposition: form-data; name=\"idempotency_key\"\r\n\r\n{idem}\r\n"
            )
            .as_bytes(),
        );
        mp.extend_from_slice(
            b"--SYBOUND\r\nContent-Disposition: form-data; name=\"audio\"; filename=\"voice.m4a\"\r\nContent-Type: audio/m4a\r\n\r\n\x00\x00\x00\x18ftypM4A \x01\x02\x03\x04\r\n--SYBOUND--\r\n",
        );
        let mut raw = format!(
            "POST /v1/ingress/voice HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: multipart/form-data; boundary=SYBOUND\r\nContent-Length: {}\r\n\r\n",
            mp.len()
        )
        .into_bytes();
        raw.extend_from_slice(&mp);
        let st = Arc::clone(&state);
        let l = listener.try_clone().unwrap();
        let h = thread::spawn(move || {
            let (sock, _) = l.accept().unwrap();
            handle_connection(sock, st);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(&raw).unwrap();
        let mut resp = String::new();
        client.read_to_string(&mut resp).unwrap();
        h.join().unwrap();
        let (head, body) = resp.split_once("\r\n\r\n").unwrap();
        let code: u16 = head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (code, serde_json::from_str(body).unwrap())
    };

    // 1. Inside `# 👑·Alpha`, STT "工匠，帮我查磁盘" waits for STT and redirects to `builder` (`false`).
    let (s1, b1) = send_voice("# 👑·Alpha", 3000, "sy-1");
    assert_eq!(s1, 202);
    assert_eq!(b1["target_id"], "builder");
    assert_eq!(b1["matched_by"], "voice_prefix");
    assert_eq!(b1["in_target_channel"], false);
    assert_eq!(b1["open_url"], "discord://discord.com/channels/3/200");

    // 2. Inside `# 🔧·工匠`, STT "工匠，帮我查磁盘" stays on `builder` (`true`).
    let (s2, b2) = send_voice("# 🔧·工匠", 3000, "sy-2");
    assert_eq!(s2, 202);
    assert_eq!(b2["target_id"], "builder");
    assert_eq!(b2["matched_by"], "voice_prefix");
    assert_eq!(b2["in_target_channel"], true);

    // 3. Inside `# 👑·Alpha`, STT "让工匠查一下" stays on `coordinator` (`screen_header`, `true`).
    let (s3, b3) = send_voice("# 👑·Alpha", 3000, "sy-3");
    assert_eq!(s3, 202);
    assert_eq!(b3["target_id"], "coordinator");
    assert_eq!(b3["matched_by"], "screen_header");
    assert_eq!(b3["in_target_channel"], true);

    // 4. Inside `# 🔧·工匠`, slow STT (> `wait_route_ms=120`) falls back to `builder` (`true`).
    let (s4, b4) = send_voice("# 🔧·工匠", 120, "sy-4");
    assert_eq!(s4, 202);
    assert_eq!(b4["target_id"], "builder");
    assert_eq!(b4["matched_by"], "timeout_fallback");
    assert_eq!(b4["in_target_channel"], true);

    stt_thread.join().unwrap();
    thread::sleep(Duration::from_millis(80));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn voice_placeholder_fast_skip_slow_patch_redirect_fail_delete_and_403_cooldown() {
    #[derive(Clone)]
    struct PhReq {
        method: String,
        path: String,
        content_type: String,
        body: String,
    }
    struct PhMockMw {
        calls: Arc<Mutex<Vec<PhReq>>>,
        next_msg_id: Arc<AtomicU64>,
        delete_status: Arc<Mutex<u16>>,
        webhook_403_channels: Arc<Mutex<BTreeSet<String>>>,
    }
    impl ureq::middleware::Middleware for PhMockMw {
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
            self.calls.lock().unwrap().push(PhReq {
                method: method.clone(),
                path: path.clone(),
                content_type: ct,
                body,
            });
            if method == "GET" && path == "/api/v10/users/@me" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"10","bot":true}"#))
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
            if path.ends_with("/typing") {
                return Ok(ureq::http::Response::builder()
                    .status(204)
                    .body(ureq::Body::builder().data(""))
                    .unwrap());
            }
            if path.ends_with("/webhooks") {
                if self
                    .webhook_403_channels
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|ch| path.contains(&format!("/channels/{ch}/webhooks")))
                {
                    return Ok(ureq::http::Response::builder()
                        .status(403)
                        .body(ureq::Body::builder().data(r#"{"code":50013}"#))
                        .unwrap());
                }
                if method == "GET" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data("[]"))
                        .unwrap());
                }
                let wh_id = if path.contains("/channels/100/") {
                    "7100"
                } else {
                    "7200"
                };
                let wh_json = format!(r#"{{"id":"{wh_id}","token":"tok-{wh_id}"}}"#);
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(wh_json))
                    .unwrap());
            }
            if method == "DELETE" && path.contains("/webhooks/") {
                let st = *self.delete_status.lock().unwrap();
                return Ok(ureq::http::Response::builder()
                    .status(st)
                    .body(ureq::Body::builder().data(""))
                    .unwrap());
            }
            if method == "PATCH" && path.contains("/webhooks/") {
                let mid = path
                    .split("/messages/")
                    .nth(1)
                    .unwrap_or("90001")
                    .split('?')
                    .next()
                    .unwrap_or("90001");
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(format!(r#"{{"id":"{mid}"}}"#)))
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

    let dir = unique_dir("voice-ph");
    fs::create_dir_all(dir.join("state")).unwrap();
    let long_transcript = "语音长文本测试。".repeat(80); // > 500 chars -> expand button

    let stt_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stt_addr = stt_listener.local_addr().unwrap();
    let script = vec![
        (200u16, "快速消息".to_owned(), 0u64),
        (200u16, long_transcript, 220u64),
        (200u16, "Alpha，帮我查磁盘".to_owned(), 220u64),
        (400u16, "bad".to_owned(), 220u64),
        (200u16, "降级测试".to_owned(), 220u64),
    ];
    let stt_thread = thread::spawn(move || {
        for (status, text, delay_ms) in script {
            let (mut sock, _) = stt_listener.accept().unwrap();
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
            if delay_ms > 0 {
                thread::sleep(Duration::from_millis(delay_ms));
            }
            let body = if status == 200 {
                json!({ "text": text }).to_string()
            } else {
                json!({ "error": text }).to_string()
            };
            let resp = format!(
                "HTTP/1.1 {status} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                if status == 200 { "OK" } else { "Bad Request" },
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes());
            let _ = sock.flush();
        }
    });

    let doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 Builder", "keychain_service": "s", "keychain_account": "b"}
        ],
        "routes": [
            {
                "lane_key": "coordinator-solo",
                "channel": 100,
                "bot_actor": "coordinator",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-c"), "conversation": "11111111-2222-3333-4444-555555555555"}
            },
            {
                "lane_key": "builder-solo",
                "channel": 200,
                "bot_actor": "builder",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-b"), "conversation": "22222222-2222-3333-4444-555555555555"}
            }
        ],
        "media": {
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
            "aliases": {"builder": ["工匠"]},
            "tokens": [{
                "id": "phone-personal",
                "token_env": "BATONBIRD_TEST_PH_TOK",
                "default_target": "coordinator",
                "allowed_trust_domains": ["personal"],
                "allow_clones": true
            }]
        }
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let secret = b"super-secret-placeholder-token-at-least-32-bytes-long!".to_vec();
    let tok_cfg = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let tokens = IngressTokenRegistry::from_fixtures(vec![(tok_cfg, secret.clone())]);

    let calls = Arc::new(Mutex::new(Vec::<PhReq>::new()));
    let delete_status = Arc::new(Mutex::new(204u16));
    let webhook_403_channels = Arc::new(Mutex::new(BTreeSet::<String>::new()));
    let api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(PhMockMw {
                calls: Arc::clone(&calls),
                next_msg_id: Arc::new(AtomicU64::new(900_000)),
                delete_status: Arc::clone(&delete_status),
                webhook_403_channels: Arc::clone(&webhook_403_channels),
            }),
            Id::new(10).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
    clones
        .insert(mk_headless_clone(
            "clone-ph-1",
            "builder",
            200,
            9401,
            "占位线程测试",
            "personal",
            dir.clone(),
        ))
        .unwrap();

    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: None,
        telemetry: Arc::new(crate::daemon::telemetry::DaemonTelemetry::new(&daemon)),
        socket_path: dir.join("d.sock"),
        clients: BTreeMap::from([
            ("coordinator".to_owned(), Arc::clone(&api)),
            ("builder".to_owned(), Arc::clone(&api)),
        ]),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(crate::daemon::turn::ConversationLocks::default()),
        overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
            &dir.join("state"),
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&dir.join("state")).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::open(&dir.join("state")).unwrap()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });
    let mut raw_state =
        IngressServerState::new(ctx, Arc::new(TranscriptEchoStore::new()), tokens).unwrap();
    raw_state.placeholder_delay = Duration::from_millis(60);
    let state = Arc::new(raw_state);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let auth_hdr = format!("Bearer {}", String::from_utf8_lossy(&secret));

    let send_voice = |hdr: &str, idem: &str| -> (u16, Value) {
        let mut mp = Vec::new();
        mp.extend_from_slice(
            format!(
                "--PHBOUND\r\nContent-Disposition: form-data; name=\"screen_header\"\r\n\r\n{hdr}\r\n"
            )
            .as_bytes(),
        );
        mp.extend_from_slice(
            format!(
                "--PHBOUND\r\nContent-Disposition: form-data; name=\"idempotency_key\"\r\n\r\n{idem}\r\n"
            )
            .as_bytes(),
        );
        mp.extend_from_slice(
            b"--PHBOUND\r\nContent-Disposition: form-data; name=\"audio\"; filename=\"voice.m4a\"\r\nContent-Type: audio/m4a\r\n\r\n\x00\x00\x00\x18ftypM4A \x01\x02\x03\x04\r\n--PHBOUND--\r\n",
        );
        let mut raw = format!(
            "POST /v1/ingress/voice HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: multipart/form-data; boundary=PHBOUND\r\nContent-Length: {}\r\n\r\n",
            mp.len()
        )
        .into_bytes();
        raw.extend_from_slice(&mp);
        let st = Arc::clone(&state);
        let l = listener.try_clone().unwrap();
        let h = thread::spawn(move || {
            let (sock, _) = l.accept().unwrap();
            handle_connection(sock, st);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(&raw).unwrap();
        let mut resp = String::new();
        client.read_to_string(&mut resp).unwrap();
        h.join().unwrap();
        let (head, body) = resp.split_once("\r\n\r\n").unwrap();
        let code: u16 = head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (code, serde_json::from_str(body).unwrap())
    };
    let wait_until = |pred: &dyn Fn(&[PhReq]) -> bool| {
        let dl = Instant::now() + Duration::from_secs(3);
        while Instant::now() < dl {
            let snap = calls.lock().unwrap().clone();
            if pred(&snap) {
                return snap;
            }
            thread::sleep(Duration::from_millis(15));
        }
        calls.lock().unwrap().clone()
    };

    // 1. Fast STT (< 60ms): typing fired, NO placeholder posted, single normal webhook echo.
    let (s1, b1) = send_voice("# 🔧·工匠", "ph-1");
    assert_eq!(s1, 202);
    assert_eq!(b1["target_id"], "builder");
    let _ = wait_until(&|cs| {
        cs.iter()
            .any(|r| r.method == "POST" && r.path.contains("/webhooks/7200/"))
    });
    thread::sleep(Duration::from_millis(100));
    let c1 = calls.lock().unwrap().clone();
    assert!(c1.iter().any(|r| r.path == "/api/v10/channels/200/typing"));
    assert!(
        !c1.iter().any(|r| r.body.contains("正在转写语音")),
        "fast STT must not post placeholder: {:?}",
        c1.iter().map(|r| (&r.method, &r.path)).collect::<Vec<_>>()
    );
    assert!(
        !c1.iter()
            .any(|r| r.method == "PATCH" && r.path.contains("/webhooks/"))
    );

    // 2. Slow STT (> 60ms) in clone thread: placeholder POST (?thread_id=9401) -> in-place PATCH
    //    with `with_components=true`, `thread_id=9401`, `attachments`, and `voice-message.m4a`.
    calls.lock().unwrap().clear();
    let (s2, b2) = send_voice("占位线程测试\n# 🔧·工匠", "ph-2");
    assert_eq!(s2, 202);
    assert_eq!(b2["target_id"], "clone-ph-1");
    assert_eq!(b2["in_target_channel"], true);
    let c2 = wait_until(&|cs| {
        cs.iter()
            .any(|r| r.method == "PATCH" && r.path.contains("/webhooks/7200/"))
    });
    assert!(c2.iter().any(|r| r.path == "/api/v10/channels/9401/typing"));
    let ph_post = c2
        .iter()
        .find(|r| {
            r.method == "POST"
                && r.path.contains("/webhooks/7200/")
                && r.body.contains("正在转写语音")
        })
        .expect("placeholder POST expected");
    assert!(ph_post.path.contains("thread_id=9401"));
    assert!(ph_post.body.contains("\"flags\":4096"));
    assert!(ph_post.body.contains("\"parse\":[]"));
    let ph_patch = c2
        .iter()
        .find(|r| r.method == "PATCH" && r.path.contains("/webhooks/7200/"))
        .expect("in-place PATCH expected");
    assert!(ph_patch.path.contains("thread_id=9401"));
    assert!(ph_patch.path.contains("with_components=true"));
    assert!(ph_patch.content_type.starts_with("multipart/form-data"));
    assert!(ph_patch.body.contains("voice-message.m4a"));
    assert!(ph_patch.body.contains("\"attachments\""));

    // 3. Slow STT (> 60ms) with Strategy Y cross-channel redirect -> DELETE placeholder in 200,
    //    real echo posted in 100.
    calls.lock().unwrap().clear();
    let (s3, b3) = send_voice("# 🔧·工匠", "ph-3");
    assert_eq!(s3, 202);
    assert_eq!(b3["target_id"], "coordinator");
    assert_eq!(b3["in_target_channel"], false);
    let c3 = wait_until(&|cs| {
        cs.iter()
            .any(|r| r.method == "DELETE" && r.path.contains("/webhooks/7200/"))
            && cs
                .iter()
                .any(|r| r.method == "POST" && r.path.contains("/webhooks/7100/"))
    });
    assert!(
        c3.iter()
            .any(|r| r.method == "POST" && r.path.contains("/webhooks/7200/"))
    );
    assert!(
        c3.iter()
            .any(|r| r.method == "DELETE" && r.path.contains("/webhooks/7200/"))
    );
    assert!(
        c3.iter()
            .any(|r| r.method == "POST" && r.path.contains("/webhooks/7100/"))
    );

    // 4. Slow STT (> 60ms) failing with 400 -> DELETE placeholder (404 swallowed cleanly).
    calls.lock().unwrap().clear();
    *delete_status.lock().unwrap() = 404;
    let (s4, b4) = send_voice("# 🔧·工匠", "ph-4");
    assert_eq!(s4, 202);
    assert_eq!(b4["matched_by"], "stt_failed");
    let c4 = wait_until(&|cs| {
        cs.iter()
            .any(|r| r.method == "DELETE" && r.path.contains("/webhooks/7200/"))
    });
    assert!(
        c4.iter()
            .any(|r| r.method == "POST" && r.body.contains("正在转写语音"))
    );

    // 5. 403 webhook cooldown channel -> typing fired, NO Bot placeholder, final echo falls back to Bot.
    calls.lock().unwrap().clear();
    state
        .echo_store
        .webhook_cache()
        .invalidate_webhook("builder", 200);
    webhook_403_channels
        .lock()
        .unwrap()
        .insert("200".to_owned());
    let (s5, b5) = send_voice("# 🔧·工匠", "ph-5");
    assert_eq!(s5, 202);
    assert_eq!(b5["target_id"], "builder");
    let c5 = wait_until(&|cs| {
        cs.iter()
            .any(|r| r.method == "POST" && r.path == "/api/v10/channels/200/messages")
    });
    assert!(c5.iter().any(|r| r.path == "/api/v10/channels/200/typing"));
    assert!(
        !c5.iter().any(|r| r.body.contains("正在转写语音")),
        "403 cooldown channel must skip Bot placeholder"
    );

    stt_thread.join().unwrap();
    let tmp_dir = dir.join("state").join("ingress").join("tmp");
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        let empty = !tmp_dir.exists()
            || fs::read_dir(&tmp_dir)
                .map(|mut it| it.next().is_none())
                .unwrap_or(true);
        if empty {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let leftover: Vec<String> = fs::read_dir(&tmp_dir)
        .ok()
        .into_iter()
        .flat_map(|rd| rd.flatten())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        leftover.is_empty(),
        "ingress/tmp must have zero leftover audio or .transcript.json files: {leftover:?}"
    );
    thread::sleep(Duration::from_millis(60));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn local_voice_ingress_stt_429_fails_open_with_attachment_and_remote_fails_closed() {
    use crate::daemon::federation::FederationManager;
    use crate::daemon::federation::control::{
        NodeTopologySnapshot, RemoteBotSummary, RemoteCloneSummary, RemoteRouteSummary,
    };
    use crate::daemon_config::{FederationConfig, FederationNodeConfig, NodeTrustTier};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::path::Path;

    #[derive(Clone)]
    struct MockReq {
        method: String,
        path: String,
        content_type: String,
        body: String,
    }
    struct MockMw {
        calls: Arc<Mutex<Vec<MockReq>>>,
        next_msg_id: Arc<AtomicU64>,
    }
    impl ureq::middleware::Middleware for MockMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path = req
                .uri()
                .path_and_query()
                .map(|pq| pq.as_str().to_owned())
                .unwrap_or_default();
            let content_type = req
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let mut body_bytes = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut body_bytes);
            self.calls.lock().unwrap().push(MockReq {
                method: method.clone(),
                path: path.clone(),
                content_type,
                body: String::from_utf8_lossy(&body_bytes).into_owned(),
            });
            if method == "GET" && path == "/api/v10/users/@me" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"10","bot":true}"#))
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
                let wid = if path.contains("/200/") {
                    "7200"
                } else {
                    "7100"
                };
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(
                        ureq::Body::builder()
                            .data(format!(r#"{{"id":"{wid}","token":"tok-{wid}"}}"#)),
                    )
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

    fn count_files_recursive(root: &Path) -> usize {
        let Ok(entries) = fs::read_dir(root) else {
            return 0;
        };
        let mut total = 0usize;
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                total += count_files_recursive(&p);
            } else if p.is_file() {
                total += 1;
            }
        }
        total
    }

    let dir = unique_dir("stt-fail-open");
    let retain_dir = dir.join("hub-retain");
    fs::create_dir_all(dir.join("state")).unwrap();
    fs::create_dir_all(&retain_dir).unwrap();

    let m4a_bytes = b"\x00\x00\x00\x18ftypM4A \x01\x02\x03\x04\x05\x06\x07\x08";

    // Mock OpenAI-compatible STT returning deterministic status queue (120ms delay on 1st call
    // to exercise 0.8s/60ms placeholder in-place PATCH during local 429 Fail-Open).
    let stt_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stt_addr = stt_listener.local_addr().unwrap();
    let stt_plan = Arc::new(Mutex::new(std::collections::VecDeque::from([
        (429u16, 120u64), // Case 1: local screen_header slow 429 -> Fail-Open + PATCH placeholder
        (429u16, 0u64),   // Case 2: local default fallback 429 -> Fail-Open
        (400u16, 0u64),   // Case 3: client 400 -> Fail-Closed
        (429u16, 0u64),   // Case 4: matched remote clone Thread 429 -> Fail-Closed
        (429u16, 0u64),   // Case 5: unmatched remote Thread (hdr_remote_hint) 429 -> Fail-Closed
    ])));
    let stt_plan_bg = Arc::clone(&stt_plan);
    let stt_thread = thread::spawn(move || {
        let mut tmp = [0u8; 8192];
        while let Some((status, delay_ms)) = stt_plan_bg.lock().unwrap().pop_front() {
            let (mut sock, _) = stt_listener.accept().unwrap();
            let _ = sock.set_read_timeout(Some(Duration::from_secs(5)));
            let mut buf = Vec::new();
            let header_end = loop {
                let n = sock.read(&mut tmp).unwrap();
                assert!(n > 0);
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
            if delay_ms > 0 {
                thread::sleep(Duration::from_millis(delay_ms));
            }
            let body = json!({ "error": "rate_limited" }).to_string();
            let reason = if status == 429 {
                "Too Many Requests"
            } else {
                "Bad Request"
            };
            let resp = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes());
            let _ = sock.flush();
        }
    });

    let doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 Builder", "keychain_service": "s", "keychain_account": "b"}
        ],
        "routes": [
            {
                "lane_key": "coordinator-solo",
                "channel": 100,
                "bot_actor": "coordinator",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-c"), "conversation": "11111111-2222-3333-4444-555555555555"}
            },
            {
                "lane_key": "builder-solo",
                "channel": 200,
                "bot_actor": "builder",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-b"), "conversation": "22222222-2222-3333-4444-555555555555"}
            }
        ],
        "media": {
            "retain_media": true,
            "retain_dir": retain_dir,
            "audio": {
                "enabled": true,
                "timeout_secs": 1,
                "providers": [{
                    "kind": "openai_compatible",
                    "base_url": format!("http://{stt_addr}/v1"),
                    "model": "mock-stt",
                    "timeout_secs": 1
                }]
            }
        },
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {"builder": ["工匠"]},
            "tokens": [{
                "id": "phone-full",
                "token_env": "BATONBIRD_TEST_FAIL_OPEN",
                "default_target": "coordinator",
                "allowed_trust_domains": ["personal", "company"],
                "allow_clones": true
            }]
        }
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let secret = b"super-secret-fail-open-token-at-least-32-bytes-long!!".to_vec();
    let tok_cfg = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let tokens = IngressTokenRegistry::from_fixtures(vec![(tok_cfg, secret.clone())]);

    let q_c = crate::desktop_pull::DesktopQueue::open(&dir.join("q-c")).unwrap();
    let q_b = crate::desktop_pull::DesktopQueue::open(&dir.join("q-b")).unwrap();
    let hub = Arc::new(crate::desktop_pull::DesktopHub::new(BTreeMap::from([
        ("coordinator".to_owned(), q_c),
        ("builder".to_owned(), q_b),
    ])));

    let calls = Arc::new(Mutex::new(Vec::<MockReq>::new()));
    let api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(MockMw {
                calls: Arc::clone(&calls),
                next_msg_id: Arc::new(AtomicU64::new(920_000)),
            }),
            Id::new(10).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());

    let fed_secret = b"0123456789abcdef0123456789abcdef01234567".to_vec();
    let work_peer_cfg = FederationNodeConfig {
        node_id: "node-work".to_owned(),
        display_name: Some("WorkStation".to_owned()),
        base_url: "http://127.0.0.1:9".to_owned(),
        tunnel_url: None,
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["company".to_owned()],
        keychain_account: None,
        secret_env: Some("TEST_FO_FED_SECRET".to_owned()),
        cf_access_client_id_env: None,
        cf_access_client_secret_env: None,
        cf_access_client_id_account: None,
        cf_access_client_secret_account: None,
        allow_outbound_to: Vec::new(),
        allow_inbound_from: Vec::new(),
    };
    let fed_cfg = FederationConfig {
        enabled: true,
        node_id: "node-hub".to_owned(),
        display_name: None,
        listen_addr: "127.0.0.1:0".to_owned(),
        keychain_service: None,
        max_clock_skew_secs: 60,
        default_reply_ttl_secs: 3600,
        max_body_bytes: 131_072,
        nodes: vec![work_peer_cfg.clone()],
    };
    let fed = Arc::new(
        FederationManager::open_with_config(
            fed_cfg,
            &dir.join("state"),
            BTreeMap::from([("node-work".to_owned(), fed_secret)]),
        )
        .unwrap(),
    );
    let work_snap = NodeTopologySnapshot {
        node_id: "node-work".to_owned(),
        display_name: Some("WorkStation".to_owned()),
        version: "0.24.2".to_owned(),
        bots: vec![RemoteBotSummary {
            actor_key: "workdesk".to_owned(),
            bot_id: 30,
            display_name: "🏢 远端工位".to_owned(),
            online: true,
        }],
        routes: vec![RemoteRouteSummary {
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
            channel_name: Some("🏢·远端工位".to_owned()),
            ingress_routable: true,
        }],
        clones: vec![RemoteCloneSummary {
            clone_id: "clone-work-1".to_owned(),
            owner_bot: "workdesk".to_owned(),
            name: "工单排查专项".to_owned(),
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
        active_routes: 1,
        active_clones: 1,
        pending_ask_count: 0,
        pending_asks: Vec::new(),
        recent_completions: Vec::new(),
        offline_waiters_count: 0,
        degraded_lanes_count: 0,
        updated_epoch: 1_800_000_000,
    };
    fed.topology
        .register_snapshot(&daemon, &clones, &work_peer_cfg, work_snap)
        .unwrap();

    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::new(crate::daemon::telemetry::DaemonTelemetry::new(&daemon)),
        socket_path: dir.join("d.sock"),
        clients: BTreeMap::from([
            ("coordinator".to_owned(), Arc::clone(&api)),
            ("builder".to_owned(), Arc::clone(&api)),
        ]),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(crate::daemon::turn::ConversationLocks::default()),
        overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
            &dir.join("state"),
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&dir.join("state")).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(fed),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });
    let mut raw_state =
        IngressServerState::new(ctx, Arc::new(TranscriptEchoStore::new()), tokens).unwrap();
    raw_state.placeholder_delay = Duration::from_millis(40);
    let state = Arc::new(raw_state);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let auth_hdr = format!("Bearer {}", String::from_utf8_lossy(&secret));

    let send_voice = |hdr: Option<&str>, idem: &str| -> (u16, Value) {
        let mut mp = Vec::new();
        if let Some(h) = hdr {
            mp.extend_from_slice(
                format!(
                    "--FOBOUND\r\nContent-Disposition: form-data; name=\"screen_header\"\r\n\r\n{h}\r\n"
                )
                .as_bytes(),
            );
        }
        mp.extend_from_slice(
            format!(
                "--FOBOUND\r\nContent-Disposition: form-data; name=\"idempotency_key\"\r\n\r\n{idem}\r\n"
            )
            .as_bytes(),
        );
        mp.extend_from_slice(b"--FOBOUND\r\nContent-Disposition: form-data; name=\"audio\"; filename=\"voice.m4a\"\r\nContent-Type: audio/m4a\r\n\r\n");
        mp.extend_from_slice(m4a_bytes);
        mp.extend_from_slice(b"\r\n--FOBOUND--\r\n");
        let mut raw = format!(
            "POST /v1/ingress/voice HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: multipart/form-data; boundary=FOBOUND\r\nContent-Length: {}\r\n\r\n",
            mp.len()
        )
        .into_bytes();
        raw.extend_from_slice(&mp);
        let st = Arc::clone(&state);
        let l = listener.try_clone().unwrap();
        let h = thread::spawn(move || {
            let (sock, _) = l.accept().unwrap();
            handle_connection(sock, st);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(&raw).unwrap();
        let mut resp = String::new();
        client.read_to_string(&mut resp).unwrap();
        h.join().unwrap();
        let (head, body) = resp.split_once("\r\n\r\n").unwrap();
        let code: u16 = head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (code, serde_json::from_str(body).unwrap())
    };
    let wait_until = |pred: &dyn Fn(&[MockReq]) -> bool| {
        let dl = Instant::now() + Duration::from_secs(3);
        while Instant::now() < dl {
            let snap = calls.lock().unwrap().clone();
            if pred(&snap) {
                return snap;
            }
            thread::sleep(Duration::from_millis(15));
        }
        calls.lock().unwrap().clone()
    };

    // Case 1: Local `screen_header` hitting slow `http_429` -> Fail-Open with in-place PATCH,
    // raw audio persisted under `lanes/builder-solo/attachments/turn-<msg_id>/0-voice-message.m4a`,
    // `[用户附件]` prompt enqueued to desktop queue, and local `retain_dir` archive written.
    let (s1, b1) = send_voice(Some("# 🔧·工匠"), "fo-1");
    assert_eq!(s1, 202);
    assert_eq!(b1["target_id"], "builder");
    assert_eq!(b1["matched_by"], "screen_header");
    assert_eq!(b1["in_target_channel"], true);
    let c1 = wait_until(&|cs| {
        cs.iter()
            .any(|r| r.method == "PATCH" && r.path.contains("/webhooks/7200/"))
    });
    let patch1 = c1
        .iter()
        .find(|r| r.method == "PATCH" && r.path.contains("/webhooks/7200/"))
        .expect("placeholder PATCH expected on local Fail-Open");
    assert!(patch1.content_type.starts_with("multipart/form-data"));
    assert!(patch1.body.contains("voice-message.m4a"));
    assert!(
        patch1
            .body
            .contains("-# ⚠️ 语音接口限流繁忙（429），已直传原声给助手处理")
    );
    assert!(!patch1.body.contains("> -#"));

    let zh_notice = dispatch::format_stt_fallback_echo_notice("http_429", Locale::ZhCn);
    let en_notice = dispatch::format_stt_fallback_echo_notice("http_429", Locale::En);
    assert_eq!(
        zh_notice,
        "-# ⚠️ 语音接口限流繁忙（429），已直传原声给助手处理"
    );
    assert_eq!(
        en_notice,
        "-# ⚠️ STT rate-limited (429); raw audio forwarded to assistant"
    );
    let bot_fb_zh =
        dispatch::format_owner_fallback_echo("Owner", &zh_notice, None, true, false, Locale::ZhCn);
    let bot_fb_en =
        dispatch::format_owner_fallback_echo("Owner", &en_notice, None, true, false, Locale::En);
    assert!(bot_fb_zh.ends_with(&format!("\n{zh_notice}")));
    assert!(bot_fb_en.ends_with(&format!("\n{en_notice}")));
    assert!(!bot_fb_zh.contains("> -#"));
    assert!(!bot_fb_en.contains("> -#"));

    let dl = Instant::now() + Duration::from_secs(2);
    let item1 = loop {
        let mut q_b_check = crate::desktop_pull::DesktopQueue::open(&dir.join("q-b")).unwrap();
        if let Some(it) = q_b_check.claim_next("builder").unwrap() {
            break it;
        }
        assert!(
            Instant::now() < dl,
            "timed out waiting for builder queue item"
        );
        thread::sleep(Duration::from_millis(15));
    };
    assert!(item1.prompt.contains("[用户附件]"));
    assert!(item1.prompt.contains("http_429"));
    let builder_lane_dir = dir.join("state").join("lanes").join("builder-solo");
    let coord_lane_dir = dir.join("state").join("lanes").join("coordinator-solo");
    let expected_path1 = builder_lane_dir
        .join("attachments")
        .join(format!("turn-{}", item1.msg_id))
        .join("0-voice-message.m4a");
    assert!(item1.prompt.contains(&expected_path1.display().to_string()));
    assert_eq!(fs::read(&expected_path1).unwrap(), m4a_bytes);
    let dl_ret = Instant::now() + Duration::from_secs(2);
    while count_files_recursive(&retain_dir) < 1 && Instant::now() < dl_ret {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(count_files_recursive(&retain_dir) >= 1);

    // Case 2: No `screen_header` + `http_429` -> Fail-Open to local default route `coordinator`.
    calls.lock().unwrap().clear();
    let (s2, b2) = send_voice(None, "fo-2");
    assert_eq!(s2, 202);
    assert_eq!(b2["target_id"], "coordinator");
    assert_eq!(b2["matched_by"], "default");
    assert_eq!(b2["in_target_channel"], false);
    let dl = Instant::now() + Duration::from_secs(2);
    let item2 = loop {
        let mut q_c_check = crate::desktop_pull::DesktopQueue::open(&dir.join("q-c")).unwrap();
        if let Some(it) = q_c_check.claim_next("coordinator").unwrap() {
            break it;
        }
        assert!(
            Instant::now() < dl,
            "timed out waiting for coordinator queue item"
        );
        thread::sleep(Duration::from_millis(15));
    };
    let expected_path2 = coord_lane_dir
        .join("attachments")
        .join(format!("turn-{}", item2.msg_id))
        .join("0-voice-message.m4a");
    assert_eq!(fs::read(&expected_path2).unwrap(), m4a_bytes);

    // Case 3: Client `http_400` on local target -> strictly Fail-Closed (no attachment created).
    calls.lock().unwrap().clear();
    let builder_files_before = count_files_recursive(&builder_lane_dir);
    let (s3, b3) = send_voice(Some("# 🔧·工匠"), "fo-3");
    assert_eq!(s3, 202);
    assert_eq!(b3["matched_by"], "stt_failed");
    assert_eq!(
        count_files_recursive(&builder_lane_dir),
        builder_files_before
    );

    // Wait for Case 1–3 background retention & temp cleanup to settle before snapshotting.
    let tmp_dir = dir.join("state").join("ingress").join("tmp");
    let dl_settle = Instant::now() + Duration::from_secs(2);
    while count_files_recursive(&tmp_dir) > 0 && Instant::now() < dl_settle {
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(count_files_recursive(&tmp_dir), 0);

    // Reset personal disk counters before verifying remote Fail-Closed privacy boundary.
    let retain_before_remote = count_files_recursive(&retain_dir);
    let coord_files_before = count_files_recursive(&coord_lane_dir);
    let builder_files_before_r = count_files_recursive(&builder_lane_dir);

    // Case 4: Matched remote clone Thread + `http_429` -> strictly Fail-Closed & zero personal writes.
    calls.lock().unwrap().clear();
    let (s4, b4) = send_voice(Some("工单排查专项\n•远端工位"), "fo-4");
    assert_eq!(s4, 202);
    assert_eq!(b4["matched_by"], "stt_failed");
    let c4 = wait_until(&|cs| {
        cs.iter()
            .any(|r| r.method == "POST" && r.path == "/api/v10/channels/100/messages")
    });
    assert!(
        c4.iter()
            .any(|r| r.body.contains("语音接口限流繁忙（429），未派发任务。"))
    );
    assert!(!c4.iter().any(|r| r.body.contains("voice-message.m4a")));

    // Case 5: Unmatched remote Thread (`hdr_remote_hint == true`) + `http_429` -> strictly Fail-Closed
    // and ZERO writes to personal `retain_dir`, personal lanes, or `ingress/tmp/`.
    calls.lock().unwrap().clear();
    let (s5, b5) = send_voice(Some("未知旧子区\n•远端工位"), "fo-5");
    assert_eq!(s5, 202);
    assert_eq!(b5["matched_by"], "stt_failed");
    thread::sleep(Duration::from_millis(80));
    assert_eq!(count_files_recursive(&retain_dir), retain_before_remote);
    assert_eq!(count_files_recursive(&coord_lane_dir), coord_files_before);
    assert_eq!(
        count_files_recursive(&builder_lane_dir),
        builder_files_before_r
    );
    let dl_tmp = Instant::now() + Duration::from_secs(2);
    while count_files_recursive(&tmp_dir) > 0 && Instant::now() < dl_tmp {
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(count_files_recursive(&tmp_dir), 0);

    stt_thread.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}
