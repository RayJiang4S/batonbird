use super::super::auth::{
    AUTH_BURST_THRESHOLD, AuthBurstTracker, IdempotencyCache, IngressLimiter, IngressTokenRegistry,
    LimitDecision,
};
use super::super::*;
use super::{CaptureJsonMw, build_fixture_daemon, unique_dir};
use crate::daemon::clone::CloneRegistry;
use crate::daemon::media::TranscriptEchoStore;
use crate::daemon_config::{DaemonConfig, IngressRateLimitConfig, ValidatedDaemon};
use crate::i18n::Locale;
use crate::presentation::{RenderContext, render_for_discord_delivery_with_options};
use crate::preview::{DiscordPreview, PreviewHttp};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::num::NonZeroU64 as Id;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[test]
fn loopback_only_validation_and_reload_hot_vs_restart_required() {
    let dir = unique_dir("cfg");
    fs::create_dir_all(dir.join("state")).unwrap();
    let base_doc = |addr: &str| {
        json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "coordinator", "bot": 10, "keychain_service": "s", "keychain_account": "a"}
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
                        "queue_dir": dir.join("q"),
                        "conversation": "11111111-2222-3333-4444-555555555555"
                    }
                }
            ],
            "ingress": {
                "enabled": true,
                "listen_addr": addr,
                "aliases": {"coordinator": ["Alpha"]},
                "tokens": [{
                    "id": "tok1",
                    "token_env": "BATONBIRD_TEST_TOK1",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal"]
                }]
            }
        })
    };

    for bad in [
        "0.0.0.0:18499",
        "192.168.1.10:18499",
        "100.64.0.1:18499",
        "127.0.0.1:0",
    ] {
        let cfg =
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc(bad)).unwrap()).unwrap();
        assert_eq!(
            ValidatedDaemon::compile(cfg).unwrap_err(),
            "ingress_listen_addr_not_loopback",
            "expected loopback rejection for {bad}"
        );
    }

    let ok_v4 = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc("127.0.0.1:18499")).unwrap())
            .unwrap(),
    )
    .unwrap();
    let _ok_v6 = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc("[::1]:18499")).unwrap())
            .unwrap(),
    )
    .unwrap();

    // Hot-reload aliases, limits, and media.retain_dir without restart_required.
    let mut reloaded_doc = base_doc("127.0.0.1:18499");
    reloaded_doc["ingress"]["aliases"] = json!({"coordinator": ["Alpha", "小阿"]});
    reloaded_doc["ingress"]["limits"] = json!({
        "max_requests_per_minute": 25,
        "max_requests_per_hour": 180,
        "max_turns_per_day": 700,
        "max_audio_bytes_per_day": 367001600,
        "soft_warn_percent": 50
    });
    reloaded_doc["media"] = json!({"retain_media": true});
    let fresh = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&reloaded_doc).unwrap()).unwrap(),
    )
    .unwrap();
    let report = ok_v4.apply_hot_reload(&fresh);
    assert!(
        report.restart_required.is_empty(),
        "got {:?}",
        report.restart_required
    );
    assert!(
        report
            .reloaded_fields
            .contains(&"ingress.aliases".to_owned())
    );
    assert!(
        report
            .reloaded_fields
            .contains(&"ingress.limits".to_owned())
    );
    assert!(report.reloaded_fields.contains(&"media".to_owned()));
    assert_eq!(
        ok_v4.hot_ingress_limits_for_token("tok1").max_turns_per_day,
        700
    );
    // Verify generous high-frequency personal-use defaults & 9.5 MiB echo cap.
    let def_lim = IngressRateLimitConfig::default();
    assert_eq!(def_lim.max_requests_per_minute, 20);
    assert_eq!(def_lim.max_requests_per_hour, 150);
    assert_eq!(def_lim.max_turns_per_day, 600);
    assert_eq!(def_lim.max_audio_bytes_per_day, 300 * 1024 * 1024);
    assert_eq!(def_lim.soft_warn_percent, 50);
    assert_eq!(
        crate::daemon_config::DEFAULT_INGRESS_DISCORD_ATTACH_MAX_BYTES,
        9_961_472
    );
    assert_eq!(
        ok_v4.hot_ingress_aliases()["coordinator"],
        vec!["Alpha", "小阿"]
    );
    assert!(ok_v4.hot_media().retain_media);

    // Structural change (listen_addr) flags restart_required.
    let moved = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc("127.0.0.1:18500")).unwrap())
            .unwrap(),
    )
    .unwrap();
    let report2 = ok_v4.apply_hot_reload(&moved);
    assert!(report2.restart_required.contains(&"ingress".to_owned()));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn detects_audio_magic_and_rejects_spoofed_payloads() {
    assert_eq!(
        detect_audio_magic(b"\x00\x00\x00\x18ftypM4A \x00\x00\x00\x00"),
        Some(("audio/m4a", "m4a"))
    );
    assert_eq!(
        detect_audio_magic(b"OggS\x00\x02\x00\x00"),
        Some(("audio/ogg", "ogg"))
    );
    assert_eq!(
        detect_audio_magic(b"RIFF\x24\x00\x00\x00WAVEfmt "),
        Some(("audio/wav", "wav"))
    );
    assert_eq!(
        detect_audio_magic(b"ID3\x04\x00\x00\x00"),
        Some(("audio/mp3", "mp3"))
    );
    assert_eq!(
        detect_audio_magic(b"fLaC\x00\x00\x00\x22"),
        Some(("audio/flac", "flac"))
    );
    assert_eq!(
        detect_audio_magic(b"\x1a\x45\xdf\xa3\x9f\x42"),
        Some(("audio/webm", "webm"))
    );
    assert_eq!(detect_audio_magic(b"{\"hello\":\"not audio\"}"), None);
    assert_eq!(detect_audio_magic(b"%PDF-1.7"), None);
    assert_eq!(detect_audio_magic(b"ab"), None);
}

#[test]
fn parses_multipart_form_preserving_utf8_screen_hint() {
    let ct = "multipart/form-data; boundary=BOUNDARY123";
    let mut body = Vec::new();
    body.extend_from_slice(
        b"--BOUNDARY123\r\nContent-Disposition: form-data; name=\"screen_hint\"\r\n\r\n",
    );
    body.extend_from_slice("工匠频道".as_bytes());
    body.extend_from_slice(b"\r\n");
    body.extend_from_slice(
        b"--BOUNDARY123\r\nContent-Disposition: form-data; name=\"wait_route_ms\"\r\n\r\n2500\r\n",
    );
    body.extend_from_slice(
        b"--BOUNDARY123\r\nContent-Disposition: form-data; name=\"audio\"; filename=\"note.m4a\"\r\nContent-Type: audio/m4a\r\n\r\n\x00\x00\x00\x18ftypM4A \x01\x02\x03\x04\r\n--BOUNDARY123--\r\n",
    );
    let parsed = parse_multipart_form(ct, &body).unwrap();
    assert_eq!(
        parsed.fields.get("screen_hint").map(String::as_str),
        Some("工匠频道")
    );
    assert_eq!(
        parsed.fields.get("wait_route_ms").map(String::as_str),
        Some("2500")
    );
    assert_eq!(parsed.audio_filename.as_deref(), Some("note.m4a"));
    assert_eq!(
        detect_audio_magic(parsed.audio_bytes.as_deref().unwrap()),
        Some(("audio/m4a", "m4a"))
    );
}

#[test]
fn limiter_persists_daily_budget_emits_50pct_soft_warn_once_and_trips_429() {
    let dir = unique_dir("limit");
    let state = dir.join("state");
    fs::create_dir_all(&state).unwrap();
    let limits = IngressRateLimitConfig {
        max_requests_per_minute: 20,
        max_requests_per_hour: 50,
        max_turns_per_day: 4,
        max_audio_bytes_per_day: 10_000,
        soft_warn_percent: 50,
    };
    let now = 1_800_000_000i64;
    let limiter = IngressLimiter::open(&state).unwrap();
    assert_eq!(
        limiter.check_and_record("t1", 1000, &limits, now),
        LimitDecision::Allowed { soft_warn: None }
    );
    // 2/4 = 50% triggers soft warning once.
    match limiter.check_and_record("t1", 1000, &limits, now + 1) {
        LimitDecision::Allowed { soft_warn: Some(w) } => {
            assert_eq!(w.percent, 50);
            assert_eq!(w.turns_used, 2);
        }
        other => panic!("expected soft warn, got {other:?}"),
    }
    // 3/4 does NOT re-warn.
    assert_eq!(
        limiter.check_and_record("t1", 1000, &limits, now + 2),
        LimitDecision::Allowed { soft_warn: None }
    );
    drop(limiter);

    // Reopen simulates daemon restart: budget persists!
    let reopened = IngressLimiter::open(&state).unwrap();
    assert_eq!(
        reopened.check_and_record("t1", 1000, &limits, now + 3),
        LimitDecision::Allowed { soft_warn: None }
    );
    assert!(matches!(
        reopened.check_and_record("t1", 1000, &limits, now + 4),
        LimitDecision::Denied {
            reason: "daily_turn_limit_exceeded",
            ..
        }
    ));

    // Auth burst fires at 10th consecutive failure and respects cooldown.
    let burst = AuthBurstTracker::new();
    let t0 = Instant::now();
    for _ in 0..(AUTH_BURST_THRESHOLD - 1) {
        assert_eq!(burst.record_failure(t0), None);
    }
    assert_eq!(burst.record_failure(t0), Some(AUTH_BURST_THRESHOLD));
    assert_eq!(burst.record_failure(t0 + Duration::from_secs(60)), None);
    burst.record_success();
    assert_eq!(burst.record_failure(t0 + Duration::from_secs(120)), None);

    // Idempotency cache returns prior response within TTL.
    let cache = IdempotencyCache::new(Duration::from_secs(600));
    cache.insert("t1", "k1", json!({"accepted": true, "id": "r1"}), t0);
    assert_eq!(
        cache.get("t1", "k1", t0 + Duration::from_secs(10)),
        Some(json!({"accepted": true, "id": "r1"}))
    );
    assert_eq!(cache.get("t1", "k1", t0 + Duration::from_secs(601)), None);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn http_endpoint_enforces_401_zero_leak_415_magic_and_authenticated_202_open_url() {
    let dir = unique_dir("e2e");
    let daemon = build_fixture_daemon(&dir);
    let secret = b"super-secret-ingress-token-at-least-32-bytes-long!".to_vec();
    let tok_cfg = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let tokens = IngressTokenRegistry::from_fixtures(vec![(tok_cfg, secret.clone())]);

    let captured_posts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(CaptureJsonMw(Arc::clone(&captured_posts))),
            Id::new(10).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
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
    let state = Arc::new(
        IngressServerState::new(
            Arc::clone(&ctx),
            Arc::new(TranscriptEchoStore::new()),
            tokens,
        )
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let send_raw = |raw: &[u8]| -> (u16, Value) {
        let st = Arc::clone(&state);
        let l = listener.try_clone().unwrap();
        let h = thread::spawn(move || {
            let (s, _) = l.accept().unwrap();
            handle_connection(s, st);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client.write_all(raw).unwrap();
        let mut resp = Vec::new();
        client.read_to_end(&mut resp).unwrap();
        h.join().unwrap();
        let text = String::from_utf8(resp).unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        let status: u16 = head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (status, serde_json::from_str(body).unwrap())
    };

    // 1. Unauthenticated 401 returns zero `open_url` or target info.
    let (s401, b401) = send_raw(b"POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 13\r\n\r\n{\"text\":\"hi\"}");
    assert_eq!(s401, 401);
    assert!(b401.get("open_url").is_none());
    assert!(b401.get("target").is_none());

    // 2. Spoofed non-audio bytes with `audio/m4a` rejected 415.
    let auth_hdr = format!("Bearer {}", std::str::from_utf8(&secret).unwrap());
    let bad_audio = b"not actually audio";
    let req_415 = format!(
        "POST /v1/ingress/voice HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: audio/m4a\r\nContent-Length: {}\r\n\r\n",
        bad_audio.len()
    );
    let mut raw_415 = req_415.into_bytes();
    raw_415.extend_from_slice(bad_audio);
    let (s415, _) = send_raw(&raw_415);
    assert_eq!(s415, 415);

    // 3. Authenticated text with bare nickname prefix routes to `builder` and returns `open_url`.
    let txt_body = r#"{"text":"老工帮我查一下日志","idempotency_key":"idem-1"}"#;
    let raw_202 = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{txt_body}",
        txt_body.len()
    );
    let (s202, b202) = send_raw(raw_202.as_bytes());
    assert_eq!(s202, 202);
    assert_eq!(b202["accepted"], true);
    assert_eq!(b202["target"], "🔧 Builder");
    assert_eq!(b202["target_id"], "builder");
    assert_eq!(b202["matched_by"], "voice_prefix");
    assert_eq!(b202["route_source"], "voice_prefix");
    assert_eq!(b202["in_target_channel"], false);
    assert_eq!(b202["deep_link"], "discord://discord.com/channels/3/200");
    assert_eq!(b202["open_url"], "discord://discord.com/channels/3/200");

    // 3b. Strategy Y on `/v1/ingress/text`: inside `# 🔧·工匠`, verb/delegation stays on
    //     `screen_header` (`in_target_channel: true`), bare vocative to another channel redirects
    //     (`in_target_channel: false`), and bare vocative to the same channel stays (`true`).
    let hdr_hit = r##"{"text":"让Alpha帮我看看配置","screen_header":"# 🔧·工匠","idempotency_key":"idem-hdr-1"}"##;
    let raw_hdr_hit = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{hdr_hit}",
        hdr_hit.len()
    );
    let (sh1, bh1) = send_raw(raw_hdr_hit.as_bytes());
    assert_eq!(sh1, 202);
    assert_eq!(bh1["target_id"], "builder");
    assert_eq!(bh1["matched_by"], "screen_header");
    assert_eq!(bh1["route_source"], "screen_header");
    assert_eq!(bh1["in_target_channel"], true);
    assert_eq!(bh1["deep_link"], "discord://discord.com/channels/3/200");

    let hdr_redirect = r##"{"text":"Alpha，帮我看看配置","screen_header":"# 🔧·工匠","idempotency_key":"idem-hdr-1b"}"##;
    let raw_hdr_redirect = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{hdr_redirect}",
        hdr_redirect.len()
    );
    let (sh1b, bh1b) = send_raw(raw_hdr_redirect.as_bytes());
    assert_eq!(sh1b, 202);
    assert_eq!(bh1b["target_id"], "coordinator");
    assert_eq!(bh1b["matched_by"], "voice_prefix");
    assert_eq!(bh1b["route_source"], "voice_prefix");
    assert_eq!(bh1b["in_target_channel"], false);
    assert_eq!(bh1b["deep_link"], "discord://discord.com/channels/3/100");

    let hdr_self = r##"{"text":"工匠，帮我看看配置","screen_header":"# 🔧·工匠","idempotency_key":"idem-hdr-1c"}"##;
    let raw_hdr_self = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{hdr_self}",
        hdr_self.len()
    );
    let (sh1c, bh1c) = send_raw(raw_hdr_self.as_bytes());
    assert_eq!(sh1c, 202);
    assert_eq!(bh1c["target_id"], "builder");
    assert_eq!(bh1c["matched_by"], "voice_prefix");
    assert_eq!(bh1c["route_source"], "voice_prefix");
    assert_eq!(bh1c["in_target_channel"], true);
    assert_eq!(bh1c["deep_link"], "discord://discord.com/channels/3/200");

    // 3c. JSON `screen_header` miss (server name on channel list) falls back smoothly with `in_target_channel: false`.
    let hdr_miss = r#"{"text":"帮我总结今天安排","screen_header":"My Personal AI Server","idempotency_key":"idem-hdr-2"}"#;
    let raw_hdr_miss = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{hdr_miss}",
        hdr_miss.len()
    );
    let (sh2, bh2) = send_raw(raw_hdr_miss.as_bytes());
    assert_eq!(sh2, 202);
    assert_eq!(bh2["target_id"], "coordinator");
    assert_eq!(bh2["matched_by"], "default");
    assert_eq!(bh2["in_target_channel"], false);
    assert_eq!(bh2["deep_link"], "discord://discord.com/channels/3/100");

    // 3d. Strategy Y: multipart `/v1/ingress/voice` with `screen_header` (and legacy `screen_hint`
    //     alias) no longer short-circuits before STT; with `media.audio` disabled in this fixture
    //     the worker returns `stt_disabled` while keeping the matched screen channel as fallback
    //     with `in_target_channel: true`.
    let mp_ct = "multipart/form-data; boundary=HDRBOUND";
    for field_name in ["screen_header", "screen_hint"] {
        let mut mp = Vec::new();
        mp.extend_from_slice(
            format!("--HDRBOUND\r\nContent-Disposition: form-data; name=\"{field_name}\"\r\n\r\n# \u{269b}\u{fe0f}\u{00b7}工匠\r\n").as_bytes(),
        );
        mp.extend_from_slice(
            b"--HDRBOUND\r\nContent-Disposition: form-data; name=\"audio\"; filename=\"voice.m4a\"\r\nContent-Type: audio/m4a\r\n\r\n\x00\x00\x00\x18ftypM4A \x01\x02\x03\x04\r\n--HDRBOUND--\r\n",
        );
        let mut raw_mp = format!(
            "POST /v1/ingress/voice HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: {mp_ct}\r\nContent-Length: {}\r\n\r\n",
            mp.len()
        )
        .into_bytes();
        raw_mp.extend_from_slice(&mp);
        let (smp, bmp) = send_raw(&raw_mp);
        assert_eq!(smp, 202);
        assert_eq!(bmp["target_id"], "builder");
        assert_eq!(bmp["matched_by"], "stt_disabled");
        assert_eq!(bmp["in_target_channel"], true);
        assert_eq!(bmp["deep_link"], "discord://discord.com/channels/3/200");
        assert_eq!(bmp["open_url"], "discord://discord.com/channels/3/200");
    }

    // 3e. Oversized > 256-char `screen_header` clips cleanly without error or panic.
    let long_hdr = "x".repeat(400);
    let long_body = json!({"text": "hello", "screen_header": long_hdr}).to_string();
    let raw_long = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{long_body}",
        long_body.len()
    );
    let (slong, blong) = send_raw(raw_long.as_bytes());
    assert_eq!(slong, 202);
    assert_eq!(blong["matched_by"], "default");
    assert_eq!(blong["in_target_channel"], false);

    // 4. Replaying same `idempotency_key` returns cached `202` response.
    let (s_dup, b_dup) = send_raw(raw_202.as_bytes());
    assert_eq!(s_dup, 202);
    assert_eq!(b_dup["id"], b202["id"]);

    // 5. Cross-domain explicit target returns 403 zero-leak.
    let forb_body = r#"{"text":"hi","target":"workbot"}"#;
    let raw_403 = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{forb_body}",
        forb_body.len()
    );
    let (s403, b403) = send_raw(raw_403.as_bytes());
    assert_eq!(s403, 403);
    assert!(b403.get("open_url").is_none());
    assert!(b403.get("deep_link").is_none());
    assert!(b403.get("matched_by").is_none());
    assert!(b403.get("in_target_channel").is_none());

    // 6. Verify > 9.5 MiB attachment skipped, <= 9.5 MiB attached, and Chinese iOS filename normalized to ASCII.
    let small_audio = dispatch::IngressAudioInput {
        temp_path: dir.join("small.m4a"),
        filename: "新录音 2027-01-01 19.09.m4a".to_owned(),
        content_type: "audio/m4a",
        ext: "m4a",
        size: 1024,
        bytes: vec![0u8; 1024],
    };
    let built =
        dispatch::build_audio_code_attachment(&ctx, &small_audio).expect("should build attachment");
    assert_eq!(built.filename, "voice-message.m4a");
    assert!(built.filename.is_ascii());
    let oversized_audio = dispatch::IngressAudioInput {
        temp_path: dir.join("big.m4a"),
        filename: "big.m4a".to_owned(),
        content_type: "audio/m4a",
        ext: "m4a",
        size: crate::daemon_config::DEFAULT_INGRESS_DISCORD_ATTACH_MAX_BYTES + 1,
        bytes: vec![0u8; 16],
    };
    assert!(dispatch::build_audio_code_attachment(&ctx, &oversized_audio).is_none());

    // 7. Verify ExternalIngress L1 owner-ping sets replied_user=false, flags=0, allowed_mentions=[owner].
    let notify = crate::daemon::clone::CloneTurnNotifyMode::ExternalIngress {
        reply_to: Some(Id::new(555).unwrap()),
        owner_id: 1,
    };
    let plan = render_for_discord_delivery_with_options(
        "已收到",
        &RenderContext {
            engine: crate::presentation::RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        },
        Locale::ZhCn,
        1800,
        false,
    );
    captured_posts.lock().unwrap().clear();
    let _ = crate::daemon::turn::send_standalone_with_options(
        &api,
        Id::new(200).unwrap(),
        &plan,
        notify.reply_base_flags(),
        None,
        notify.mention_owner(),
        notify.reply_anchor(true),
    )
    .unwrap();
    let post = captured_posts.lock().unwrap().last().cloned().unwrap();
    assert_eq!(post["flags"].as_u64().unwrap_or(0), 0);
    assert_eq!(post["message_reference"]["message_id"], "555");
    assert_eq!(post["allowed_mentions"]["replied_user"], false);
    assert_eq!(post["allowed_mentions"]["users"], json!(["1"]));

    // 8. Verify DesktopHub::should_ping_owner_on_reply honors queue item flag.
    let mut q = crate::desktop_pull::DesktopQueue::open(&dir.join("q-ping")).unwrap();
    q.enqueue(crate::desktop_pull::DesktopQueueItem {
        seq: 0,
        bot: "coordinator".to_owned(),
        lane_key: "coordinator-solo".to_owned(),
        guild: 3,
        channel: 100,
        channel_alias: Some("solo".to_owned()),
        msg_id: 888,
        reference_id: None,
        sender_id: 1,
        sender_is_bot: false,
        sender_actor: None,
        sender_label: "owner".to_owned(),
        content: "hi".to_owned(),
        prompt: "hi".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        one_way_wakeup: false,
        hop: 0,
        effective_max_hops: 0,
        chain_root: 888,
        trace_channel: 100,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: true,
        received_epoch: 1_800_000_000,
    })
    .unwrap();
    let _ = q.claim_next_push_with_policy("coordinator", true).unwrap();
    let mut qmap = BTreeMap::new();
    qmap.insert("coordinator".to_owned(), q);
    let hub = crate::desktop_pull::DesktopHub::new(qmap);
    assert!(hub.should_ping_owner_on_reply("coordinator", 888));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn detects_caf_magic_and_decodes_bounded_chunked_bodies() {
    use std::io::Cursor;
    assert_eq!(
        detect_audio_magic(b"caff\x00\x01\x00\x00desc"),
        Some(("audio/x-caf", "caf"))
    );

    let valid = b"5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nX-Ignored: 1\r\n\r\n";
    let mut cur = Cursor::new(&valid[..]);
    let out = read_chunked_body(&mut cur, Vec::new(), 64).unwrap();
    assert_eq!(out, b"hello world");

    let leftover_test = b" world\r\n0\r\n\r\n";
    let mut cur2 = Cursor::new(&leftover_test[..]);
    let out2 = read_chunked_body(&mut cur2, b"5\r\nhello\r\n6\r\n".to_vec(), 64).unwrap();
    assert_eq!(out2, b"hello world");

    let too_big = b"a\r\n0123456789\r\n0\r\n\r\n";
    let mut cur3 = Cursor::new(&too_big[..]);
    assert_eq!(
        read_chunked_body(&mut cur3, Vec::new(), 9).unwrap_err(),
        (413, "payload_too_large")
    );

    let bad_hex = b"zz\r\nhi\r\n0\r\n\r\n";
    let mut cur4 = Cursor::new(&bad_hex[..]);
    assert_eq!(
        read_chunked_body(&mut cur4, Vec::new(), 64).unwrap_err(),
        (400, "bad_chunk_size")
    );

    let bad_term = b"2\r\nhixx0\r\n\r\n";
    let mut cur5 = Cursor::new(&bad_term[..]);
    assert_eq!(
        read_chunked_body(&mut cur5, Vec::new(), 64).unwrap_err(),
        (400, "bad_chunk_terminator")
    );

    let empty = b"0\r\n\r\n";
    let mut cur6 = Cursor::new(&empty[..]);
    assert_eq!(
        read_chunked_body(&mut cur6, Vec::new(), 64).unwrap_err(),
        (400, "empty_body")
    );
}

#[test]
fn chunked_http_endpoints_and_conflict_rejection_work_end_to_end() {
    let dir = unique_dir("chunked-e2e");
    let daemon = build_fixture_daemon(&dir);
    let secret = b"super-secret-chunked-token-at-least-32-bytes-long!".to_vec();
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
    let send_raw = |raw: &[u8]| -> (u16, Value) {
        let st = Arc::clone(&state);
        let l = listener.try_clone().unwrap();
        let h = std::thread::spawn(move || {
            let (sock, _) = l.accept().unwrap();
            handle_connection(sock, st);
        });
        let mut client = std::net::TcpStream::connect(addr).unwrap();
        client.write_all(raw).unwrap();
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

    // 1. Valid chunked JSON text request succeeds.
    let json_bytes = br#"{"text":"hi chunked"}"#;
    let raw_ok = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
        json_bytes.len()
    );
    let mut req_ok = raw_ok.into_bytes();
    req_ok.extend_from_slice(json_bytes);
    req_ok.extend_from_slice(b"\r\n0\r\n\r\n");
    let (s_ok, b_ok) = send_raw(&req_ok);
    assert_eq!(s_ok, 202);
    assert_eq!(b_ok["accepted"], true);

    // 2. Conflicting Content-Length + Transfer-Encoding rejected with 400.
    let raw_conflict = format!(
        "POST /v1/ingress/text HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: application/json\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
    );
    let (s_conf, b_conf) = send_raw(raw_conflict.as_bytes());
    assert_eq!(s_conf, 400);
    assert_eq!(b_conf["error"], "conflicting_length_headers");

    // 3. Valid chunked raw audio/x-caf request passes magic check.
    let caf = b"caff\x00\x01\x00\x00desc01234567";
    let mut req_caf = format!(
        "POST /v1/ingress/voice HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth_hdr}\r\nContent-Type: audio/x-caf\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
        caf.len()
    )
    .into_bytes();
    req_caf.extend_from_slice(caf);
    req_caf.extend_from_slice(b"\r\n0\r\n\r\n");
    let (s_caf, b_caf) = send_raw(&req_caf);
    assert_eq!(s_caf, 202);
    assert_eq!(b_caf["accepted"], true);

    let _ = fs::remove_dir_all(&dir);
}
