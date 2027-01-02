//! Unit and end-to-end mock tests for External Voice & Text Ingress (`v0.24.0`).
use super::{
    auth::{
        AUTH_BURST_THRESHOLD, AuthBurstTracker, IdempotencyCache, IngressLimiter,
        IngressTokenRegistry, LimitDecision,
    },
    dispatch::send_echo_message,
    router::{
        RouteResolution, is_target_allowed_for_token, resolve_ingress_route, resolve_screen_header,
        resolve_voice_prefix, sanitize_screen_header,
    },
    *,
};
use crate::{
    daemon::{
        clone::{CloneRecord, CloneRegistry, CloneStatus},
        media::{AudioTranscriptResult, TranscriptEchoStore},
    },
    daemon_config::{DaemonConfig, IngressRateLimitConfig, ValidatedDaemon},
    i18n::Locale,
    presentation::{CodeAttachment, RenderContext, render_for_discord_delivery_with_options},
    preview::{DiscordPreview, PreviewHttp},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read, Write},
    net::TcpListener,
    num::NonZeroU64 as Id,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn mk_headless_clone(
    clone_id: &str,
    owner_bot: &str,
    parent_channel: u64,
    thread_id: u64,
    name: &str,
    trust_domain: &str,
    cwd: PathBuf,
) -> CloneRecord {
    CloneRecord {
        clone_id: clone_id.to_owned(),
        owner_bot: owner_bot.to_owned(),
        parent_channel,
        thread_id,
        name: name.to_owned(),
        engine: crate::daemon::engines::ActiveEngine::Agy,
        model: None,
        planner: None,
        effort: None,
        fast: None,
        trust_domain: trust_domain.to_owned(),
        status: CloneStatus::Active,
        engine_sessions: BTreeMap::new(),
        last_active_engine: None,
        cwd,
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        linked_clones: BTreeSet::new(),
        linked_roots: BTreeSet::new(),
        created_epoch: 1_800_000_000,
        archived_epoch: None,
        watermark: 0,
        desktop_actor: None,
        desktop_conversation: None,
        desktop_transcript_path: None,
        pending_fork: false,
        transport: None,
        mirror_desktop_turns: false,
        mirror_scope: crate::daemon_config::MirrorScope::default(),
        desktop_delivery: crate::daemon_config::DesktopDeliveryMode::default(),
        desktop_reply_mode: crate::daemon_config::DesktopReplyMode::default(),
        initial_brief: None,
        fencing_epoch: 0,
        teleport_id: None,
        pending_ir_hydration: false,
    }
}

struct FallbackEchoMw {
    calls: Arc<Mutex<Vec<(String, String)>>>,
    fail_first_multipart: Arc<AtomicBool>,
}

impl ureq::middleware::Middleware for FallbackEchoMw {
    fn handle(
        &self,
        req: ureq::http::Request<ureq::SendBody<'_>>,
        _next: ureq::middleware::MiddlewareNext<'_>,
    ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
        let ct = req
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let path = req.uri().path().to_owned();
        if req.method() == "GET" && path == "/api/v10/users/@me" {
            return Ok(ureq::http::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(ureq::Body::builder().data(r#"{"id":"10","bot":true}"#))
                .unwrap());
        }
        if req.method() == "GET" && path.starts_with("/api/v10/users/") {
            return Ok(ureq::http::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(ureq::Body::builder().data(r#"{"id":"1","username":"owner","global_name":"OwnerDisplay","avatar":"abc123"}"#))
                .unwrap());
        }
        if path.ends_with("/webhooks") {
            return Ok(ureq::http::Response::builder()
                .status(403)
                .header("content-type", "application/json")
                .body(
                    ureq::Body::builder().data(r#"{"code":50013,"message":"Missing Permissions"}"#),
                )
                .unwrap());
        }
        self.calls.lock().unwrap().push((path, ct.clone()));
        if ct.starts_with("multipart/form-data")
            && self
                .fail_first_multipart
                .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Ok(ureq::http::Response::builder()
                .status(500)
                .body(ureq::Body::builder().data(r#"{"message":"upload failed"}"#))
                .unwrap());
        }
        Ok(ureq::http::Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(ureq::Body::builder().data(r#"{"id":"999999"}"#))
            .unwrap())
    }
}

struct CaptureJsonMw(Arc<Mutex<Vec<Value>>>);

impl ureq::middleware::Middleware for CaptureJsonMw {
    fn handle(
        &self,
        req: ureq::http::Request<ureq::SendBody<'_>>,
        _next: ureq::middleware::MiddlewareNext<'_>,
    ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
        let method = req.method().as_str().to_owned();
        let path = req.uri().path().to_owned();
        if method == "GET" && path == "/api/v10/users/@me" {
            return Ok(ureq::http::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(ureq::Body::builder().data(r#"{"id":"10","bot":true}"#))
                .unwrap());
        }
        let mut buf = Vec::new();
        let _ = req.into_body().into_reader().read_to_end(&mut buf);
        if let Ok(v) = serde_json::from_slice::<Value>(&buf) {
            self.0.lock().unwrap().push(v);
        }
        Ok(ureq::http::Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(ureq::Body::builder().data(r#"{"id":"777777"}"#))
            .unwrap())
    }
}

fn unique_dir(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "batonbird-ingress-test-{tag}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ))
}

fn build_fixture_daemon(dir: &std::path::Path) -> Arc<ValidatedDaemon> {
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 Builder", "keychain_service": "s", "keychain_account": "b"},
            {"actor_key": "workbot", "bot": 30, "display_name": "💼 WorkBot", "keychain_service": "s", "keychain_account": "c"},
            {"actor_key": "familybot", "bot": 40, "display_name": "🏠 FamilyBot", "keychain_service": "s", "keychain_account": "d"}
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
            },
            {
                "lane_key": "workbot-solo",
                "channel": 300,
                "bot_actor": "workbot",
                "trust_domain": "work",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-work"),
                    "conversation": "33333333-2222-3333-4444-555555555555"
                }
            },
            {
                "lane_key": "familybot-solo",
                "channel": 400,
                "bot_actor": "familybot",
                "trust_domain": "family_restricted",
                "surface": {"kind": "shared_locked", "allowed_senders": [1]},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-family"),
                    "conversation": "44444444-2222-3333-4444-555555555555"
                }
            }
        ],
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {
                "builder": ["工匠", "老工", "工江"],
                "workbot": ["工助", "小工"]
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
    Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    )
}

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
fn four_tier_routing_aliases_homophones_anti_false_trigger_and_domain_isolation() {
    let dir = unique_dir("route");
    let daemon = build_fixture_daemon(&dir);
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    // Add one active personal clone and one restricted clone.
    let rec_ok = mk_headless_clone(
        "clone-personal-1",
        "coordinator",
        100,
        9001,
        "路由器排障方案",
        "personal",
        dir.clone(),
    );
    clones.insert(rec_ok).unwrap();

    let rec_work = mk_headless_clone(
        "clone-work-1",
        "workbot",
        300,
        9002,
        "生产告警排查",
        "work",
        dir.clone(),
    );
    clones.insert(rec_work).unwrap();

    let aliases = daemon.hot_ingress_aliases();
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    // 1. Bare vocative (no comma), nickname, homophone, and filler+verb all route accurately.
    match resolve_voice_prefix(&daemon, &aliases, &token, "老工帮我查一下路由器").unwrap()
    {
        RouteResolution::Matched {
            target,
            stripped_text,
            ..
        } => {
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(stripped_text.as_deref(), Some("帮我查一下路由器"));
        }
        other => panic!("unexpected {other:?}"),
    }
    match resolve_voice_prefix(&daemon, &aliases, &token, "喂，找工江说关掉公网").unwrap()
    {
        RouteResolution::Matched {
            target,
            stripped_text,
            ..
        } => {
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(stripped_text.as_deref(), Some("关掉公网"));
        }
        other => panic!("unexpected {other:?}"),
    }
    // Vocative with comma followed by "昨天..." IS addressing the bot.
    assert!(matches!(
        resolve_voice_prefix(&daemon, &aliases, &token, "工匠，昨天那个报告发我"),
        Some(RouteResolution::Matched { .. })
    ));

    // 2. Anti-false-trigger: `的`, third-person prose, and mid-sentence mention stay on default.
    for keep_default in [
        "工匠的方案还没改完",
        "老工昨天说今天重启",
        "老工刚才那边断网了",
        "你帮我问问工匠怎么配置",
        "工匠",
    ] {
        assert_eq!(
            resolve_voice_prefix(&daemon, &aliases, &token, keep_default),
            None,
            "must NOT misroute: {keep_default}"
        );
    }

    // 3. Cross-domain voice prefix returns DomainDenied (never silently misroutes!).
    assert!(matches!(
        resolve_voice_prefix(&daemon, &aliases, &token, "小工帮我发版本"),
        Some(RouteResolution::DomainDenied { target_domain, .. }) if target_domain == "work"
    ));

    let empty_channels = BTreeMap::new();
    // 4. Explicit target enforces ACL fail-closed.
    assert_eq!(
        resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &empty_channels,
            &token,
            Some("workbot"),
            None,
            Some("hi")
        ),
        Some(RouteResolution::ExplicitForbidden)
    );
    assert_eq!(
        resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &empty_channels,
            &token,
            Some("familybot"),
            None,
            Some("hi")
        ),
        Some(RouteResolution::ExplicitForbidden)
    );

    // 5. `screen_header` matches active personal clone and ignores forbidden work clone.
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &empty_channels,
        &token,
        None,
        Some("‹ 路由器排障方案 · 活跃"),
        Some("补充一点"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            ..
        } => {
            assert_eq!(route_source, "screen_header");
            assert_eq!(target.actor_or_clone_id(), "clone-personal-1");
            assert_eq!(target.open_url(3), "discord://discord.com/channels/3/9001");
        }
        other => panic!("unexpected {other:?}"),
    }
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &empty_channels,
        &token,
        None,
        Some("‹ 生产告警排查"),
        Some("hi"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            ..
        } => {
            assert_eq!(route_source, "default");
            assert_eq!(target.actor_or_clone_id(), "coordinator");
        }
        other => panic!("unexpected {other:?}"),
    }

    // Verify restricted domain is always blocked even if somehow matched.
    let fake_restricted = super::router::ResolvedIngressTarget::SoloRoute {
        lane_key: "fam".to_owned(),
        actor_key: "familybot".to_owned(),
        display_name: "Fam".to_owned(),
        channel_id: 400,
        trust_domain: "family_restricted".to_owned(),
        is_desktop: true,
    };
    assert!(!is_target_allowed_for_token(&fake_restricted, &token));

    let _ = fs::remove_dir_all(&dir);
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
fn screen_header_exact_emoji_clone_truncation_ambiguity_and_domain_guards() {
    let dir = unique_dir("screen-hdr");
    let daemon = build_fixture_daemon(&dir);
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();

    // Two active personal clones sharing a 4-char prefix ("组织权限") to verify ambiguity guard,
    // plus one uniquely prefixed active clone and one disallowed work clone.
    clones
        .insert(mk_headless_clone(
            "clone-perm-a",
            "coordinator",
            100,
            9101,
            "组织权限视图优化",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    clones
        .insert(mk_headless_clone(
            "clone-perm-b",
            "coordinator",
            100,
            9102,
            "组织权限审批流改造",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    clones
        .insert(mk_headless_clone(
            "clone-router",
            "coordinator",
            100,
            9103,
            "路由器排障专项方案",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    clones
        .insert(mk_headless_clone(
            "clone-work-priv",
            "workbot",
            300,
            9104,
            "生产告警排查专项",
            "work",
            dir.clone(),
        ))
        .unwrap();

    let aliases = daemon.hot_ingress_aliases();
    let mut channel_names = BTreeMap::new();
    channel_names.insert(200, "家庭工坊频道".to_owned());
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    // 1. Solo route exact matches: display name, actor_key, configured alias, cached channel name,
    //    leading `#`/Emoji/variation selector/`·`/chevron, and multi-line status bar OCR.
    for hdr in [
        "# Builder",
        "builder",
        "# \u{269b}\u{fe0f}\u{00b7}工匠",
        "17:32\n# 🔧·工匠",
        "‹ # 家庭工坊频道 >",
        "‹ builder-solo",
    ] {
        let hit = resolve_screen_header(&daemon, &clones, &aliases, &channel_names, &token, hdr)
            .unwrap_or_else(|| panic!("expected solo hit for {hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "builder", "hdr={hdr:?}");
    }

    // 2. Strategy Y inside `# 🔧·工匠`: bare vocative redirects across channels
    //    (`in_target_channel = false`), while verb/delegation stays on `screen_header` (`true`).
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channel_names,
        &token,
        None,
        Some("# 🔧·工匠"),
        Some("Alpha帮我看看日志"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(target.actor_or_clone_id(), "coordinator");
            assert_eq!(stripped_text.as_deref(), Some("帮我看看日志"));
            assert!(!in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channel_names,
        &token,
        None,
        Some("# 🔧·工匠"),
        Some("让Alpha帮我看看日志"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(route_source, "screen_header");
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(stripped_text, None);
            assert!(in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }

    // 3. Active clone exact title and mobile ellipsis-truncated prefix hits (`...` / `…`),
    //    including thread header with parent channel subtitle.
    for hdr in [
        "路由器排障专项方案",
        "‹ 路由器排障专项方案 · 活跃",
        "路由器排障...",
        "‹ 路由器排障…",
        "路由器排障...\n# 👑·Alpha",
        "组织权限视图...",
    ] {
        let expected = if hdr.starts_with("组织权限") {
            "clone-perm-a"
        } else {
            "clone-router"
        };
        let hit = resolve_screen_header(&daemon, &clones, &aliases, &channel_names, &token, hdr)
            .unwrap_or_else(|| panic!("expected clone hit for {hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), expected, "hdr={hdr:?}");
    }

    // 4. Short truncated prefix (`< 4` chars) is safely rejected.
    assert_eq!(
        resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            "路由器..."
        ),
        None
    );

    // 5. Ambiguous truncated clone prefix (`>= 2` clones share "组织权限") safely falls back.
    assert_eq!(
        resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            "组织权限..."
        ),
        None
    );

    // 6. Ambiguous solo alias safely falls back (no misroute).
    let mut ambig_aliases = aliases.clone();
    ambig_aliases
        .entry("coordinator".to_owned())
        .or_default()
        .push("共用别名".to_owned());
    ambig_aliases
        .entry("builder".to_owned())
        .or_default()
        .push("共用别名".to_owned());
    assert_eq!(
        resolve_screen_header(
            &daemon,
            &clones,
            &ambig_aliases,
            &channel_names,
            &token,
            "# 共用别名"
        ),
        None
    );

    // 7. Channel-list server name misses `screen_header` (even if it contains a bot name!)
    //    and falls back to `voice_prefix` or `default`.
    for server_hdr in ["Alpha Server", "我的AI总控服务器"] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &aliases,
                &channel_names,
                &token,
                server_hdr
            ),
            None,
            "server header must not match: {server_hdr}"
        );
    }
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channel_names,
        &token,
        None,
        Some("Alpha Server"),
        Some("老工帮我查一下路由器"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            ..
        } => {
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(target.actor_or_clone_id(), "builder");
        }
        other => panic!("unexpected {other:?}"),
    }

    // 8. Restricted / forbidden routes and clones are NEVER reachable via `screen_header`.
    for forbidden_hdr in [
        "# 🏠·FamilyBot",
        "familybot",
        "# 💼·WorkBot",
        "workbot",
        "生产告警排查专项",
        "生产告警...",
    ] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &aliases,
                &channel_names,
                &token,
                forbidden_hdr
            ),
            None,
            "forbidden header must return None: {forbidden_hdr}"
        );
    }

    // 9. `sanitize_screen_header` strips control chars (keeping `\n`) and caps at 256 chars.
    let raw = format!("\x07  line1\r\nline2 {}  ", "a".repeat(300));
    let sanitized = sanitize_screen_header(&raw).unwrap();
    assert_eq!(sanitized.chars().count(), 256);
    assert!(sanitized.starts_with("line1\nline2 "));
    assert!(!sanitized.contains('\x07'));
    assert!(!sanitized.contains('\r'));

    // 10. Real-device Apple Vision OCR artifacts: emoji misread as CJK + tight `-`/`•` + fullwidth brackets.
    let mut ocr_aliases = aliases.clone();
    ocr_aliases
        .entry("builder".to_owned())
        .or_default()
        .push("测试星".to_owned());
    for noisy_hdr in [
        "＜ #豳-工匠〉",
        "#率•工匠〉",
        "＜ #豳-测试星〉",
        "《#豳_工匠》",
    ] {
        let hit = resolve_screen_header(
            &daemon,
            &clones,
            &ocr_aliases,
            &channel_names,
            &token,
            noisy_hdr,
        )
        .unwrap_or_else(|| panic!("expected OCR hit for {noisy_hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "builder", "hdr={noisy_hdr:?}");
    }
    let clone_ocr = resolve_screen_header(
        &daemon,
        &clones,
        &ocr_aliases,
        &channel_names,
        &token,
        "＜ #豳-路由器排障...〉",
    )
    .expect("expected clone OCR truncated hit");
    assert_eq!(clone_ocr.actor_or_clone_id(), "clone-router");
    // Channel list server names MUST still miss even with fullwidth brackets.
    for server_hdr in ["＜ Alpha Server〉", "我的AI总控服务器"] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &ocr_aliases,
                &channel_names,
                &token,
                server_hdr
            ),
            None
        );
    }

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
fn strategy_y_vocative_redirect_delegation_stay_and_outside_verbs() {
    let dir = unique_dir("strategy-y");
    let daemon = build_fixture_daemon(&dir);
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let aliases = daemon.hot_ingress_aliases();
    let channels = BTreeMap::new();
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    // 1. Inside `# 👑·Alpha`, bare vocative (with or without filler) redirects to `builder`
    //    with `in_target_channel = false`.
    for text in ["工匠，帮我查磁盘", "喂，工匠，帮我查磁盘"] {
        match resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &channels,
            &token,
            None,
            Some("# 👑·Alpha"),
            Some(text),
        )
        .unwrap()
        {
            RouteResolution::Matched {
                target,
                route_source,
                stripped_text,
                in_target_channel,
            } => {
                assert_eq!(target.actor_or_clone_id(), "builder", "text={text}");
                assert_eq!(route_source, "voice_prefix", "text={text}");
                assert_eq!(stripped_text.as_deref(), Some("帮我查磁盘"), "text={text}");
                assert!(!in_target_channel, "text={text}");
            }
            other => panic!("unexpected {other:?} for {text}"),
        }
    }

    // 2. Inside `# 🔧·Builder`, bare vocative naming the same channel keeps `in_target_channel = true`.
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channels,
        &token,
        None,
        Some("# 🔧·Builder"),
        Some("工匠，帮我查磁盘"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(stripped_text.as_deref(), Some("帮我查磁盘"));
            assert!(in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }

    // 3 & 4. Inside `# 👑·Alpha`, delegated phrases, command verbs, polite lead-ins, and
    //        possessive/narrative prose ALL stay on `coordinator` (`screen_header`, `true`).
    for stay_text in [
        "你去跟工匠说一声",
        "让工匠查一下",
        "跟工匠说一下",
        "请工匠查一下",
        "ask builder check disk",
        "工匠的方案没改完",
        "工匠昨天说重启",
    ] {
        match resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &channels,
            &token,
            None,
            Some("# 👑·Alpha"),
            Some(stay_text),
        )
        .unwrap()
        {
            RouteResolution::Matched {
                target,
                route_source,
                stripped_text,
                in_target_channel,
            } => {
                assert_eq!(
                    target.actor_or_clone_id(),
                    "coordinator",
                    "text={stay_text}"
                );
                assert_eq!(route_source, "screen_header", "text={stay_text}");
                assert_eq!(stripped_text, None, "text={stay_text}");
                assert!(in_target_channel, "text={stay_text}");
            }
            other => panic!("unexpected {other:?} for {stay_text}"),
        }
    }

    // 5. Outside Discord (`screen_header = None`), verb commands still route via `voice_prefix`
    //    with longest-first verb suffix stripping and `in_target_channel = false`.
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channels,
        &token,
        None,
        None,
        Some("跟工匠说一下重启"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(stripped_text.as_deref(), Some("重启"));
            assert!(!in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }

    // 6. Cross-domain bare vocative inside `# 👑·Alpha` fails closed (`DomainDenied`).
    assert!(matches!(
        resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &channels,
            &token,
            None,
            Some("# 👑·Alpha"),
            Some("小工，帮我发版本"),
        ),
        Some(RouteResolution::DomainDenied { target_domain, .. }) if target_domain == "work"
    ));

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
fn screen_header_thread_isolation_and_leading_icon_only_stripping() {
    let dir = unique_dir("hdr-thread-iso");
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 蓝星工坊", "keychain_service": "s", "keychain_account": "b"}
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
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-builder"),
                    "conversation": "22222222-2222-3333-4444-555555555555"
                }
            }
        ],
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {
                "builder": ["工匠", "蓝星工坊"]
            },
            "tokens": [
                {
                    "id": "phone-personal",
                    "token_env": "BATONBIRD_TEST_INGRESS_TOK",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal"],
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
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let aliases = daemon.hot_ingress_aliases();
    let channel_names = BTreeMap::new();
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    // 1. Unmatched / remote-node Thread headers MUST return `None` instead of degrading to parent
    //    or similarly named solo channels.
    for thread_hdr in [
        "工单进度跟踪处理\n#🏢·蓝星工坊-远端机",
        "工单进度跟踪处理\n#⚛️·工匠",
    ] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &aliases,
                &channel_names,
                &token,
                thread_hdr
            ),
            None,
            "unmatched thread header must not fall back to solo route: {thread_hdr:?}"
        );
    }

    // 2. Suffixed `#` channel headers MUST NOT be fragmented into the bare base name.
    for suffixed_hdr in [
        "#🏢·蓝星工坊-远端机",
        "#📦·蓝星工坊-旧归档",
        "#蓝星工坊-远端机",
    ] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &aliases,
                &channel_names,
                &token,
                suffixed_hdr
            ),
            None,
            "suffixed channel header must not match base solo route: {suffixed_hdr:?}"
        );
    }

    // 3. Leading 1-2 char OCR-misread emoji prefixes still resolve cleanly to the full name.
    for ocr_hdr in [
        "＜ #豳-工匠〉",
        "#率•工匠〉",
        "＜ #豳-蓝星工坊〉",
        "#率•蓝星工坊〉",
    ] {
        let hit =
            resolve_screen_header(&daemon, &clones, &aliases, &channel_names, &token, ocr_hdr)
                .unwrap_or_else(|| panic!("expected OCR hit for {ocr_hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "builder", "hdr={ocr_hdr:?}");
    }

    // 4. Active local clone matches multi-line Thread headers; once archived, it returns `None`
    //    instead of falling back to the `#parent` solo route.
    clones
        .insert(mk_headless_clone(
            "clone-cap",
            "builder",
            200,
            9301,
            "容量与监控保障专项",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    for active_thread_hdr in [
        "容量与监控保障专项\n#⚛️·工匠",
        "容量与监控保障专项\nin #⚛️·工匠",
        "17:32\n容量与监控保障专项\n#⚛️·工匠",
    ] {
        let hit = resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            active_thread_hdr,
        )
        .unwrap_or_else(|| panic!("expected active clone hit for {active_thread_hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "clone-cap");
    }
    clones.archive("clone-cap").unwrap();
    assert_eq!(
        resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            "容量与监控保障专项\n#⚛️·工匠",
        ),
        None
    );

    // 5. Status-bar-only lines above a `#channel` line do NOT trigger thread isolation.
    for status_hdr in ["17:32\n# 🔧·工匠", "7:14 5G 84%\n# 🔧·工匠"] {
        let hit = resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            status_hdr,
        )
        .unwrap_or_else(|| panic!("expected solo hit with status bar for {status_hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "builder", "hdr={status_hdr:?}");
    }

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
fn ios_no_hash_thread_header_icon_ocr_disambiguation_and_diag() {
    use crate::daemon::federation::control::{
        NodeTopologySnapshot, RemoteBotSummary, RemoteCloneSummary, RemoteRouteSummary,
        SameOwnerNodeProjection,
    };

    let dir = unique_dir("ios-thread-ocr");
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 蓝星工坊", "keychain_service": "s", "keychain_account": "b"}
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
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {
                "node-work:workdesk": ["远端工位", "工位助手"]
            },
            "tokens": [
                {
                    "id": "phone-full",
                    "token_env": "BATONBIRD_TEST_OCR_FULL",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal", "company"],
                    "allow_clones": true
                },
                {
                    "id": "phone-personal-only",
                    "token_env": "BATONBIRD_TEST_OCR_PERSONAL",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal"],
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
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let aliases = daemon.hot_ingress_aliases();
    let channel_names = BTreeMap::new();
    let full_tok = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let personal_tok = daemon.config.ingress.as_ref().unwrap().tokens[1].clone();

    let remote_nodes = vec![SameOwnerNodeProjection {
        node_id: "node-work".to_owned(),
        connected: true,
        snapshot: NodeTopologySnapshot {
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
            clones: vec![
                RemoteCloneSummary {
                    clone_id: "clone-work-tech".to_owned(),
                    name: "工单协助".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9601,
                    parent_channel: 500,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
                RemoteCloneSummary {
                    clone_id: "clone-work-oncall".to_owned(),
                    name: "值班 Patrol".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9602,
                    parent_channel: 500,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
                RemoteCloneSummary {
                    clone_id: "clone-work-ticket".to_owned(),
                    name: "工单排查专项".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9603,
                    parent_channel: 500,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
            ],
            active_routes: 1,
            active_clones: 3,
            pending_ask_count: 0,
            pending_asks: Vec::new(),
            recent_completions: Vec::new(),
            offline_waiters_count: 0,
            degraded_lanes_count: 0,
            updated_epoch: 1_800_000_000,
        },
    }];

    // 1. Glued and space-separated leading icon OCR noise on 4-char `工单协助` and `值班 Patrol`
    //    with no-`#` Discord iOS subtitle `•远端工位` / `💼·远端工位`.
    for (hdr, expected_id) in [
        (
            "11:33 巴\n今工单协助〉\n•远端工位",
            "node-work:clone-work-tech",
        ),
        (
            "11:33 巴\n彡 工单协助 >\n•远端工位",
            "node-work:clone-work-tech",
        ),
        ("乡 工单协助 >\n💼·远端工位", "node-work:clone-work-tech"),
        (
            "11:33 巴\n今值班 Patrol〉\n•远端工位",
            "node-work:clone-work-oncall",
        ),
    ] {
        let (hit, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &full_tok,
            hdr,
        );
        assert_eq!(
            hit.as_ref().map(|t| t.target_id_for_response()),
            Some(expected_id.to_owned()),
            "hdr={hdr:?} diag={diag:?}"
        );
        assert!(diag.hdr_present);
        assert!(diag.hdr_thread, "hdr={hdr:?} diag={diag:?}");
        assert_eq!(
            diag.hdr_hit, "clone_icon_strip",
            "hdr={hdr:?} diag={diag:?}"
        );
        assert_eq!(diag.remote_clones_seen, 3);
    }

    // 2. 10% tight crop where subtitle is cut off still hits unique `工单协助` clone.
    let (tight_hit, tight_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "11:33 巴\n今工单协助〉",
    );
    assert_eq!(
        tight_hit.as_ref().map(|t| t.target_id_for_response()),
        Some("node-work:clone-work-tech".to_owned())
    );
    assert!(!tight_diag.hdr_thread);
    assert_eq!(tight_diag.hdr_hit, "clone_icon_strip");

    // 3. Unknown/archived clone title + no-`#` parent subtitle MUST return `None`
    //    and NEVER degrade to parent solo `workdesk`.
    for hdr in [
        "11:33 巴\n已归档不存在分身 >\n•远端工位",
        "未同步分身 >\n💼·远端工位",
    ] {
        let (miss, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &full_tok,
            hdr,
        );
        assert!(
            miss.is_none(),
            "must not fall back to parent solo: {hdr:?} -> {miss:?}"
        );
        assert!(diag.hdr_thread, "hdr={hdr:?} diag={diag:?}");
        assert_eq!(diag.hdr_hit, "miss", "hdr={hdr:?} diag={diag:?}");
    }

    // 4. Ellipsis-truncated glued leading icon (`今工单排查…` -> `工单排查`, 4 chars).
    let (pref_hit, pref_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "今工单排查…\n•远端工位",
    );
    assert_eq!(
        pref_hit.as_ref().map(|t| t.target_id_for_response()),
        Some("node-work:clone-work-ticket".to_owned())
    );
    assert!(pref_diag.hdr_thread);
    assert_eq!(pref_diag.hdr_hit, "clone_prefix");

    // 5. Same-name `工单协助` clones across different parent channels disambiguate via
    //    `parent_channel_hint`, and fail closed (`None`) when the subtitle is absent.
    clones
        .insert(mk_headless_clone(
            "clone-local-tech",
            "builder",
            200,
            9701,
            "工单协助",
            "personal",
            dir.join("local-tech"),
        ))
        .unwrap();
    let (rem_disamb, _) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "今工单协助〉\n•远端工位",
    );
    assert_eq!(
        rem_disamb.as_ref().map(|t| t.target_id_for_response()),
        Some("node-work:clone-work-tech".to_owned())
    );
    let (loc_disamb, _) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "今工单协助〉\n•蓝星工坊",
    );
    assert_eq!(
        loc_disamb.as_ref().map(|t| t.target_id_for_response()),
        Some("clone-local-tech".to_owned())
    );
    let (ambig_hit, ambig_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "今工单协助〉",
    );
    assert!(
        ambig_hit.is_none(),
        "ambiguous clone without subtitle must fail closed"
    );
    assert_eq!(ambig_diag.hdr_hit, "miss");

    // 6. Normal solo channel header with chat line underneath still resolves as `solo`.
    let (solo_hit, solo_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "11:33 巴\n# 👑·Alpha\n刚查了一下远端工位",
    );
    assert_eq!(
        solo_hit.as_ref().map(|t| t.target_id_for_response()),
        Some("coordinator".to_owned())
    );
    assert!(!solo_diag.hdr_thread);
    assert_eq!(solo_diag.hdr_hit, "solo");

    // 7. Personal-only token cannot match company Thread even with no-`#` subtitle.
    let (denied_hit, denied_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &personal_tok,
        "11:33 巴\n工单协助 >\n•远端工位",
    );
    assert!(denied_hit.is_none());
    assert!(denied_diag.hdr_thread);
    assert_eq!(denied_diag.hdr_hit, "miss");
    assert_eq!(denied_diag.remote_clones_seen, 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn apple_vision_ocr_fullwidth_hash_separators_glued_solo_dual_icon_and_bullet_ellipsis() {
    use crate::daemon::federation::control::{
        NodeTopologySnapshot, RemoteBotSummary, RemoteCloneSummary, RemoteRouteSummary,
        SameOwnerNodeProjection,
    };

    let dir = unique_dir("vision-ocr-4");
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "workshop", "bot": 10, "display_name": "🔧 蓝星工坊", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "artisan", "bot": 20, "display_name": "🩺 工匠台", "keychain_service": "s", "keychain_account": "b"},
            {"actor_key": "ring", "bot": 30, "display_name": "🪐 星环台", "keychain_service": "s", "keychain_account": "c"},
            {"actor_key": "architect", "bot": 40, "display_name": "🧭 架构助手", "keychain_service": "s", "keychain_account": "d"},
            {"actor_key": "ops", "bot": 50, "display_name": "📋 00｜运营中枢", "keychain_service": "s", "keychain_account": "e"},
            {"actor_key": "data", "bot": 60, "display_name": "📊 05｜数据验证", "keychain_service": "s", "keychain_account": "f"}
        ],
        "routes": [
            {"lane_key": "workshop-solo", "channel": 100, "bot_actor": "workshop", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-1"), "conversation": "11111111-2222-3333-4444-555555555551"}},
            {"lane_key": "artisan-solo", "channel": 200, "bot_actor": "artisan", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-2"), "conversation": "11111111-2222-3333-4444-555555555552"}},
            {"lane_key": "ring-solo", "channel": 300, "bot_actor": "ring", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-3"), "conversation": "11111111-2222-3333-4444-555555555553"}},
            {"lane_key": "architect-solo", "channel": 400, "bot_actor": "architect", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-4"), "conversation": "11111111-2222-3333-4444-555555555554"}},
            {"lane_key": "ops-solo", "channel": 500, "bot_actor": "ops", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-5"), "conversation": "11111111-2222-3333-4444-555555555555"}},
            {"lane_key": "data-solo", "channel": 600, "bot_actor": "data", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-6"), "conversation": "11111111-2222-3333-4444-555555555556"}}
        ],
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {
                "ops": ["运营中枢"],
                "data": ["数据验证"],
                "node-work:workdesk": ["远端工位"]
            },
            "tokens": [
                {
                    "id": "phone-full",
                    "token_env": "BATONBIRD_TEST_VISION_4",
                    "default_target": "workshop",
                    "allowed_trust_domains": ["personal", "company"],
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
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let aliases = daemon.hot_ingress_aliases();
    let channel_names = BTreeMap::new();
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    let remote_nodes = vec![SameOwnerNodeProjection {
        node_id: "node-work".to_owned(),
        connected: true,
        snapshot: NodeTopologySnapshot {
            node_id: "node-work".to_owned(),
            display_name: Some("WorkStation".to_owned()),
            version: "0.24.2".to_owned(),
            bots: vec![RemoteBotSummary {
                actor_key: "workdesk".to_owned(),
                bot_id: 70,
                display_name: "🏢 远端工位".to_owned(),
                online: true,
            }],
            routes: vec![RemoteRouteSummary {
                lane_key: "workdesk-solo".to_owned(),
                bot_actor: "workdesk".to_owned(),
                channel_id: 700,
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
            clones: vec![
                RemoteCloneSummary {
                    clone_id: "clone-long-1".to_owned(),
                    name: "🎛️01｜交互与课堂工程".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9801,
                    parent_channel: 700,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
                RemoteCloneSummary {
                    clone_id: "clone-story-1".to_owned(),
                    name: "第8批·06 故事绘本 StyleAL 验收 (3A.7.2)".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9802,
                    parent_channel: 700,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
                RemoteCloneSummary {
                    clone_id: "clone-short-1".to_owned(),
                    name: "工单协助".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9803,
                    parent_channel: 700,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
            ],
            active_routes: 1,
            active_clones: 3,
            pending_ask_count: 0,
            pending_asks: Vec::new(),
            recent_completions: Vec::new(),
            offline_waiters_count: 0,
            degraded_lanes_count: 0,
            updated_epoch: 1_800_000_000,
        },
    }];

    // 1. Fullwidth hash (`＃`, U+FF03) headers & suffixed non-fragmentation.
    for (hdr, expected_id, expected_hit) in [
        ("个 ＃翻•蓝星工坊>", "workshop", "solo"),
        ("＃心•工匠台>", "artisan", "solo"),
        ("＃。。星环台，", "ring", "solo"),
        ("＃◎架构助手", "architect", "solo"),
    ] {
        let (hit, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &token,
            hdr,
        );
        assert_eq!(
            hit.as_ref().map(|t| t.target_id_for_response()),
            Some(expected_id.to_owned()),
            "hdr={hdr:?} diag={diag:?}"
        );
        assert_eq!(diag.hdr_hit, expected_hit, "hdr={hdr:?} diag={diag:?}");
    }
    let (suffixed_miss, _) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &token,
        "＃ •蓝星工坊-旧归档>",
    );
    assert!(
        suffixed_miss.is_none(),
        "suffixed fullwidth hash channel must not match bare base route: {suffixed_miss:?}"
    );

    // 2. OCR separator variants (`,`, `，`, `.`, `|`) + `#`-only glued solo icon strip.
    for (hdr, expected_id, expected_hit) in [
        ("#』，运营中枢，", "ops", "solo"),
        ("#@.00|运营中枢", "ops", "solo"),
        ("# m-05 |数据验证，", "data", "solo"),
        ("#SJ工匠台，", "artisan", "solo_icon_strip"),
    ] {
        let (hit, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &token,
            hdr,
        );
        assert_eq!(
            hit.as_ref().map(|t| t.target_id_for_response()),
            Some(expected_id.to_owned()),
            "hdr={hdr:?} diag={diag:?}"
        );
        assert_eq!(diag.hdr_hit, expected_hit, "hdr={hdr:?} diag={diag:?}");
    }
    let (non_hash_solo_miss, _) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &token,
        "SJ工匠台",
    );
    assert!(
        non_hash_solo_miss.is_none(),
        "glued solo icon strip must stay strictly scoped to #/＃ lines"
    );

    // 3. Dual-icon 3-char glued prefix on long (`>= 8`-char) clone Thread header succeeds;
    //    short (`4`-char) clone strictly rejects 3-char glued prefixes.
    let (long_hit, long_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &token,
        "三留801 | 交互与课堂工程\n•远端工位",
    );
    assert_eq!(
        long_hit.as_ref().map(|t| t.target_id_for_response()),
        Some("node-work:clone-long-1".to_owned())
    );
    assert!(long_diag.hdr_thread);
    assert_eq!(long_diag.hdr_hit, "clone_icon_strip");

    let (short_triple_miss, short_triple_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &token,
        "三留8工单协助\n•远端工位",
    );
    assert!(short_triple_miss.is_none());
    assert!(short_triple_diag.hdr_thread);
    assert_eq!(short_triple_diag.hdr_hit, "miss");

    // 4. Bullet-dot ellipsis truncation (`.•` and single `•` on `>= 10`-char Thread headers);
    //    short non-thread `•` must NOT trigger truncation.
    for hdr in [
        "第8批•06 故事绘本 StyleAL 验收 （3A.7.•\n•远端工位",
        "第8批•06 故事绘本 StyleAL 验收•\n•远端工位",
    ] {
        let (hit, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &token,
            hdr,
        );
        assert_eq!(
            hit.as_ref().map(|t| t.target_id_for_response()),
            Some("node-work:clone-story-1".to_owned()),
            "hdr={hdr:?} diag={diag:?}"
        );
        assert!(diag.hdr_thread, "hdr={hdr:?}");
        assert_eq!(diag.hdr_hit, "clone_prefix", "hdr={hdr:?} diag={diag:?}");
    }
    assert_eq!(router::extract_truncated_prefix("短标题•"), None);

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

#[test]
fn ingress_test_header_ipc_and_non_blocking_name_warnings_across_rename_reload_and_offline_check() {
    use crate::daemon::desktop_ipc::{handle_desktop_ipc, handle_ingress_test_header};
    use crate::daemon::federation::FederationManager;
    use crate::daemon::federation::control::{
        NodeTopologySnapshot, RemoteBotSummary, RemoteCloneSummary, RemoteRouteSummary,
    };
    use crate::daemon_config::{FederationConfig, FederationNodeConfig, NodeTrustTier};
    use crate::desktop_pull::DesktopIpcRequest;
    use std::io::Read;

    struct DummyMw;
    impl ureq::middleware::Middleware for DummyMw {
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
                r#"{"id":"10","bot":true}"#.to_owned()
            } else {
                r#"{"id":"99999"}"#.to_owned()
            };
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(body))
                .unwrap())
        }
    }

    let dir = unique_dir("v0243-lint-test-hdr");
    let state_dir = dir.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let cfg_path = dir.join("daemon.json");
    let doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": state_dir,
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 领航员", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 工匠", "keychain_service": "s", "keychain_account": "b"}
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
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {"builder": ["工坊主"]},
            "tokens": [
                {
                    "id": "phone-full",
                    "token_env": "BATONBIRD_TEST_V0243_FULL",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal", "company"],
                    "allow_clones": true
                },
                {
                    "id": "phone-personal",
                    "token_env": "BATONBIRD_TEST_V0243_PERS",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal"],
                    "allow_clones": true
                }
            ]
        }
    });
    fs::write(&cfg_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600));
    }
    let daemon = Arc::new(crate::daemon::check::load_and_compile(&cfg_path).unwrap());
    daemon.update_ingress_channel_names(BTreeMap::from([(200u64, "🔧·工匠工坊".to_owned())]));
    let clones = Arc::new(CloneRegistry::open(&state_dir).unwrap());
    clones
        .insert(mk_headless_clone(
            "clone-local-1",
            "builder",
            200,
            9401,
            "账单对账专项",
            "personal",
            dir.join("cwd-1"),
        ))
        .unwrap();
    let api = Arc::new(
        DiscordPreview::connect(PreviewHttp::fixture(DummyMw), Id::new(10).unwrap(), |_| {
            false
        })
        .unwrap(),
    );

    let fed_secret = b"0123456789abcdef0123456789abcdef01234567".to_vec();
    let work_peer_cfg = FederationNodeConfig {
        node_id: "node-work".to_owned(),
        display_name: Some("WorkStation".to_owned()),
        base_url: "http://127.0.0.1:9".to_owned(),
        tunnel_url: None,
        trust_tier: NodeTrustTier::SameOwner,
        allowed_trust_domains: vec!["company".to_owned()],
        keychain_account: None,
        secret_env: Some("TEST_V0243_FED".to_owned()),
        cf_access_client_id_env: None,
        cf_access_client_secret_env: None,
        cf_access_client_id_account: None,
        cf_access_client_secret_account: None,
        allow_outbound_to: Vec::new(),
        allow_inbound_from: Vec::new(),
    };
    let fed = Arc::new(
        FederationManager::open_with_config(
            FederationConfig {
                enabled: true,
                node_id: "node-hub".to_owned(),
                display_name: None,
                listen_addr: "127.0.0.1:0".to_owned(),
                keychain_service: None,
                max_clock_skew_secs: 60,
                default_reply_ttl_secs: 3600,
                max_body_bytes: 131_072,
                nodes: vec![work_peer_cfg.clone()],
            },
            &state_dir,
            BTreeMap::from([("node-work".to_owned(), fed_secret)]),
        )
        .unwrap(),
    );
    fed.topology
        .register_snapshot(
            &daemon,
            &clones,
            &work_peer_cfg,
            NodeTopologySnapshot {
                node_id: "node-work".to_owned(),
                display_name: Some("WorkStation".to_owned()),
                version: "0.24.3".to_owned(),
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
                    is_desktop: false,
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
            },
        )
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
            &state_dir,
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&state_dir).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(fed),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });

    // 1. Dry-run `test-header`: local solo via discovered channel name, local clone, remote clone,
    //    unmatched remote Thread (`hdr_remote_hint: true`), explicit token ACL, and unknown token.
    let r_solo = handle_ingress_test_header(&ctx, "#🔧·工匠工坊", None);
    assert_eq!(r_solo["ok"], true);
    assert_eq!(r_solo["token_id"], "phone-full");
    assert_eq!(r_solo["matched"], true);
    assert_eq!(r_solo["target_id"], "builder");
    assert_eq!(r_solo["target_kind"], "solo");
    assert_eq!(r_solo["channel_id"], "200");

    let r_clone = handle_ingress_test_header(&ctx, "账单对账专项\n•工匠工坊", None);
    assert_eq!(r_clone["matched"], true);
    assert_eq!(r_clone["target_id"], "clone-local-1");
    assert_eq!(r_clone["target_kind"], "clone");
    assert_eq!(r_clone["hdr_thread"], true);

    let r_rem_clone = handle_ingress_test_header(&ctx, "工单排查专项\n•远端工位", None);
    assert_eq!(r_rem_clone["matched"], true);
    assert_eq!(r_rem_clone["target_id"], "node-work:clone-work-1");
    assert_eq!(r_rem_clone["target_kind"], "remote_clone");
    assert_eq!(r_rem_clone["hdr_remote_hint"], true);
    assert_eq!(r_rem_clone["remote_clones_seen"], 1);

    let r_unmatched_rem = handle_ingress_test_header(&ctx, "旧子区已删\n•远端工位", None);
    assert_eq!(r_unmatched_rem["matched"], false);
    assert_eq!(r_unmatched_rem["hdr_thread"], true);
    assert_eq!(r_unmatched_rem["hdr_remote_hint"], true);

    let r_pers_rem = handle_ingress_test_header(&ctx, "#🏢·远端工位", Some("phone-personal"));
    assert_eq!(r_pers_rem["matched"], false);
    assert_eq!(r_pers_rem["hdr_remote_hint"], true);

    let r_bad_tok = handle_ingress_test_header(&ctx, "#🔧·工匠工坊", Some("nope"));
    assert_eq!(r_bad_tok["ok"], false);
    assert_eq!(r_bad_tok["error"], "ingress_token_not_found");

    // 2. Clean state: offline_check & reload omit `name_warnings`.
    let oc_clean = crate::daemon::check::offline_check(&cfg_path).unwrap();
    assert!(oc_clean.get("name_warnings").is_none(), "{oc_clean}");
    let rel_clean = handle_desktop_ipc(&ctx, DesktopIpcRequest::Reload);
    assert_eq!(rel_clean["ok"], true);
    assert!(rel_clean.get("name_warnings").is_none(), "{rel_clean}");

    // 3. Rename local clone to risky name (`🧪工`) -> still succeeds (`ok: true`) with `name_warnings`.
    let ren = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CloneRename {
            clone_id: "clone-local-1".to_owned(),
            name: "🧪工".to_owned(),
        },
    );
    assert_eq!(ren["ok"], true);
    let warns = ren["name_warnings"]
        .as_array()
        .expect("name_warnings expected");
    assert!(warns.iter().any(|w| w["code"] == "too_short_for_ocr"));
    assert!(warns.iter().any(|w| w["code"] == "leading_emoji_or_symbol"));

    // 4. Reload & offline_check now surface persisted risky clone name non-blockingly.
    let rel_warn = handle_desktop_ipc(&ctx, DesktopIpcRequest::Reload);
    assert_eq!(rel_warn["ok"], true);
    assert!(
        rel_warn["name_warnings"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    );
    let oc_warn = crate::daemon::check::offline_check(&cfg_path).unwrap();
    assert!(
        oc_warn["name_warnings"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    );

    // 5. Disabled ingress returns structured `ingress_disabled`.
    let mut doc_off = doc.clone();
    doc_off["ingress"]["enabled"] = json!(false);
    let off_path = dir.join("daemon-off.json");
    fs::write(&off_path, serde_json::to_vec_pretty(&doc_off).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&off_path, fs::Permissions::from_mode(0o600));
    }
    let off_daemon = Arc::new(crate::daemon::check::load_and_compile(&off_path).unwrap());
    let off_ctx = DesktopIpcContext {
        daemon: off_daemon,
        hub: None,
        telemetry: Arc::clone(&ctx.telemetry),
        socket_path: dir.join("off.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&ctx.clones),
        conv_locks: Arc::clone(&ctx.conv_locks),
        overrides: Arc::clone(&ctx.overrides),
        model_catalog: Arc::clone(&ctx.model_catalog),
        explicit_handbacks: Arc::clone(&ctx.explicit_handbacks),
        ask_store: Arc::clone(&ctx.ask_store),
        session_pool: Arc::clone(&ctx.session_pool),
        lifecycle_runner: Arc::clone(&ctx.lifecycle_runner),
        wakes: Arc::clone(&ctx.wakes),
        image_guard: Arc::clone(&ctx.image_guard),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    };
    let r_off = handle_ingress_test_header(&off_ctx, "#🔧·工匠工坊", None);
    assert_eq!(r_off["ok"], false);
    assert_eq!(r_off["error"], "ingress_disabled");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn channel_update_syncs_cache_stays_silent_for_solo_emoji_and_warns_on_severe_conflicts() {
    use crate::daemon::federation::FederationManager;
    use crate::daemon::ingress::lint::{
        ChannelSyncDecision, ChannelUpdateEvent, handle_channel_update_sync,
        hydrate_guild_channel_names,
    };
    use crate::daemon_config::FederationConfig;
    use crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;

    struct CaptureMw(Arc<Mutex<Vec<(String, String, Value)>>>);
    impl ureq::middleware::Middleware for CaptureMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path = req.uri().path().to_owned();
            let mut raw = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut raw);
            let val: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
            let body = if method == "GET" && path == "/api/v10/users/@me" {
                r#"{"id":"10","bot":true}"#
            } else {
                self.0.lock().unwrap().push((method, path, val));
                r#"{"id":"555001"}"#
            };
            Ok(ureq::http::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(ureq::Body::builder().data(body))
                .unwrap())
        }
    }

    let dir = unique_dir("v0244-channel-update");
    let state_dir = dir.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let cfg_path = dir.join("daemon.json");
    let doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": state_dir,
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 领航员", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 工匠", "keychain_service": "s", "keychain_account": "b"}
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
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18510",
            "aliases": {
                "coordinator": ["领航主"],
                "builder": ["工坊主"]
            },
            "tokens": [
                {
                    "id": "phone-full",
                    "token_env": "BATONBIRD_TEST_V0244_FULL",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal"],
                    "allow_clones": true
                }
            ]
        }
    });
    fs::write(&cfg_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600));
    }
    let daemon = Arc::new(crate::daemon::check::load_and_compile(&cfg_path).unwrap());
    let clones = Arc::new(CloneRegistry::open(&state_dir).unwrap());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(CaptureMw(Arc::clone(&calls))),
            Id::new(10).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let fed = Arc::new(
        FederationManager::open_with_config(
            FederationConfig {
                enabled: true,
                node_id: "node-hub".to_owned(),
                display_name: None,
                listen_addr: "127.0.0.1:0".to_owned(),
                keychain_service: None,
                max_clock_skew_secs: 60,
                default_reply_ttl_secs: 3600,
                max_body_bytes: 131_072,
                nodes: Vec::new(),
            },
            &state_dir,
            BTreeMap::new(),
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
        clones,
        conv_locks: Arc::new(crate::daemon::turn::ConversationLocks::default()),
        overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
            &state_dir,
        )),
        model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(crate::daemon::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(crate::daemon::ask::AskStore::open(&state_dir).unwrap()),
        session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(crate::daemon::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(crate::daemon::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: Some(Arc::clone(&fed)),
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });
    let tok_cfg = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let ingress_state = IngressServerState::new(
        Arc::clone(&ctx),
        Arc::new(TranscriptEchoStore::new()),
        IngressTokenRegistry::from_fixtures(vec![(
            tok_cfg,
            b"0123456789abcdef0123456789abcdef".to_vec(),
        )]),
    )
    .unwrap();

    // 1. GUILD_CREATE hydrates channel cache silently (0 messages).
    hydrate_guild_channel_names(
        &ctx,
        "coordinator",
        &[
            (100, "👑·Alpha".to_owned()),
            (200, "wrong-owner".to_owned()),
        ],
    );
    assert_eq!(
        daemon
            .ingress_channel_names_snapshot()
            .get(&100)
            .map(String::as_str),
        Some("👑·Alpha")
    );
    assert!(!daemon.ingress_channel_names_snapshot().contains_key(&200));
    assert!(calls.lock().unwrap().is_empty());

    // 2. Unchanged title (e.g. topic edit) does not notify topology or post warnings.
    let gen0 = crate::daemon::federation::topology_dirty_gen();
    let ev_same = ChannelUpdateEvent {
        guild_id: 3,
        channel_id: 100,
        name: "👑·Alpha".to_owned(),
    };
    assert_eq!(
        handle_channel_update_sync(&ctx, "coordinator", &ev_same),
        ChannelSyncDecision::IgnoredUnchanged
    );
    assert_eq!(crate::daemon::federation::topology_dirty_gen(), gen0);
    assert!(calls.lock().unwrap().is_empty());

    // 3. Wrong owner bot is ignored.
    let ev_wrong = ChannelUpdateEvent {
        guild_id: 3,
        channel_id: 100,
        name: "👑·领航员".to_owned(),
    };
    assert_eq!(
        handle_channel_update_sync(&ctx, "builder", &ev_wrong),
        ChannelSyncDecision::IgnoredWrongOwner
    );

    // 4. Single leading emoji (`👑·领航员`) syncs everywhere with ZERO warnings.
    assert_eq!(
        handle_channel_update_sync(&ctx, "coordinator", &ev_wrong),
        ChannelSyncDecision::SyncedRename
    );
    assert!(crate::daemon::federation::topology_dirty_gen() > gen0);
    assert_eq!(
        daemon
            .ingress_channel_names_snapshot()
            .get(&100)
            .map(String::as_str),
        Some("👑·领航员")
    );
    assert_eq!(fed.local_channel_name(100).as_deref(), Some("👑·领航员"));
    assert_eq!(
        ingress_state
            .channel_names_snapshot()
            .get(&100)
            .map(String::as_str),
        Some("👑·领航员")
    );
    assert!(calls.lock().unwrap().is_empty());

    // 5. Renaming to own alias stays silent.
    let ev_own_alias = ChannelUpdateEvent {
        guild_id: 3,
        channel_id: 100,
        name: "领航主".to_owned(),
    };
    assert_eq!(
        handle_channel_update_sync(&ctx, "coordinator", &ev_own_alias),
        ChannelSyncDecision::SyncedRename
    );
    assert!(calls.lock().unwrap().is_empty());

    // 6. Severe: normalized `<2` chars emits 1 silent L3 `-# ⚠️ ` subtext.
    let ev_short = ChannelUpdateEvent {
        guild_id: 3,
        channel_id: 100,
        name: "🔧·x".to_owned(),
    };
    assert_eq!(
        handle_channel_update_sync(&ctx, "coordinator", &ev_short),
        ChannelSyncDecision::SyncedRename
    );
    {
        let posts: Vec<_> = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p == "/api/v10/channels/100/messages")
            .cloned()
            .collect();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].2["flags"], json!(FLAG_SUPPRESS_NOTIFICATIONS));
        assert!(
            posts[0].2["content"]
                .as_str()
                .unwrap_or("")
                .starts_with("-# ⚠️ ")
        );
    }

    // 7. Severe: colliding with another active solo channel/alias emits 1 silent L3 subtext.
    calls.lock().unwrap().clear();
    let ev_col = ChannelUpdateEvent {
        guild_id: 3,
        channel_id: 100,
        name: "🔧·工匠".to_owned(),
    };
    assert_eq!(
        handle_channel_update_sync(&ctx, "coordinator", &ev_col),
        ChannelSyncDecision::SyncedRename
    );
    let col_posts: Vec<_> = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "POST" && p == "/api/v10/channels/100/messages")
        .cloned()
        .collect();
    assert_eq!(col_posts.len(), 1);
    assert_eq!(col_posts[0].2["flags"], json!(FLAG_SUPPRESS_NOTIFICATIONS));
    assert!(
        col_posts[0].2["content"]
            .as_str()
            .unwrap_or("")
            .starts_with("-# ⚠️ ")
    );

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
