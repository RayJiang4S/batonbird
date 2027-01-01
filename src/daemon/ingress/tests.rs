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
    thread::sleep(Duration::from_millis(60));
    let _ = fs::remove_dir_all(&dir);
}
