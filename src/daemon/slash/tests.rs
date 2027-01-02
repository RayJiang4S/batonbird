use super::super::clone::CloneRegistry;
use super::super::engines::ActiveEngine;
use super::super::model_catalog::ModelCatalogStore;
use super::super::overrides::RuntimeOverridesStore;
use super::super::quota::COLOR_RED;
use super::super::quota::QuotaBucket;
use super::super::quota::QuotaSnapshot;
use super::super::quota::QuotaStore;
use super::super::quota::QuotaView;
use super::super::quota::build_quota_embed_at;
use super::super::quota::build_quota_embed_at_in;
use super::super::quota::build_quota_view_components;
use super::super::quota::build_quota_view_components_in;
use super::super::slash_model::apply_engine_switch;
use super::super::slash_model::build_model_panel;
use super::super::slash_model::build_model_v2_panel_in;
use super::super::telemetry::DaemonTelemetry;
use super::auth::SlashContext;
use super::auth::build_delegate_interaction_audit_event;
use super::auth::button_action_audit_tag;
use super::auth::is_component_interaction_authorized_for_daemon;
use super::auth::is_ops_slash_command;
use super::routing::check_and_record_jobs_cooldown;
use super::routing::find_target_route;
use super::routing::find_target_route_or_clone;
use super::routing::sync_clone_override;
use super::*;
use crate::daemon_config::CompiledRoute;
use crate::daemon_config::SlashCommandKind;
use crate::daemon_config::ValidatedDaemon;
use crate::daemon_config::{DaemonConfig, default_slash_commands};
use crate::desktop_pull::DesktopHub;
use crate::i18n::Locale;
use crate::lane_runtime::ButtonAction;
use crate::lane_runtime::ParsedButtonInteraction;
use crate::live_trace::now_epoch_secs;
use crate::neon::MODEL;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::num::NonZeroU64 as Id;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
#[cfg(unix)]
use std::thread;
use std::time::Duration;
use std::time::Instant;
use std::{fs, io::Read};
#[cfg(unix)]
use std::{
    io::{BufRead, BufReader, Write},
    path::PathBuf,
};

pub(crate) fn sample_daemon(dir: &Path) -> ValidatedDaemon {
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key":"batonbird","display_name":"接力鸟","bot":2,"keychain_service":"s","keychain_account":"b"},
            {"actor_key":"lead-main","display_name":"主控助理","bot":40,"keychain_service":"s","keychain_account":"a"}
        ],
        "routes": [
            {
                "lane_key":"batonbird-solo",
                "channel":100,
                "bot_actor":"batonbird",
                "surface":{"kind":"private_solo"},
                "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
            },
            {
                "lane_key":"batonbird-collab",
                "channel":500,
                "bot_actor":"batonbird",
                "surface":{"kind":"private_collab","peers":["lead-main"]},
                "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
            },
            {
                "lane_key":"lead-main-solo",
                "channel":200,
                "bot_actor":"lead-main",
                "surface":{"kind":"private_solo"},
                "runtime":{"kind":"desktop_pull","queue_dir":dir.join("q"),"conversation":"aaaa-bbbb","transcript_path":dir.join("transcript.jsonl")}
            },
            {
                "lane_key":"family-codex",
                "channel":300,
                "bot_actor":"batonbird",
                "trust_domain":"family_restricted",
                "surface":{"kind":"shared_locked","allowed_senders":[1]},
                "runtime":{"kind":"codex","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"codex_home":dir.join("cx"),"model":"gpt-5-codex","effort":"medium","fast":false}
            }
        ]
    });
    ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
    )
    .unwrap()
}

#[test]
fn command_defs_match_seven_minimal_ephemeral_commands() {
    let defs = build_guild_command_defs(&default_slash_commands());
    let names: Vec<&str> = defs.iter().map(|d| d["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec!["status", "model", "quota", "stop", "jobs", "compact", "cmd"]
    );
    assert!(defs[1].get("options").is_none());
    assert_eq!(defs[6]["options"][0]["autocomplete"], true);
    assert!(build_guild_command_defs(&[]).is_empty());

    let all_defs = build_guild_command_defs(&[
        SlashCommandKind::Status,
        SlashCommandKind::Model,
        SlashCommandKind::Quota,
        SlashCommandKind::Stop,
        SlashCommandKind::Jobs,
        SlashCommandKind::Compact,
        SlashCommandKind::Cmd,
    ]);
    for def in &all_defs {
        let desc = def["description"].as_str().unwrap();
        assert!(
            desc.is_ascii(),
            "primary description should be English: {desc}"
        );
        assert!(def["description_localizations"]["zh-CN"].as_str().is_some());
        assert!(def["description_localizations"]["zh-TW"].as_str().is_some());
    }
    let choices = all_defs[0]["options"][0]["choices"].as_array().unwrap();
    assert_eq!(choices.len(), 2);
    assert!(choices[0]["name_localizations"]["zh-CN"].as_str().is_some());
    assert!(choices[1]["name_localizations"]["zh-TW"].as_str().is_some());
}

#[test]
fn parse_slash_interaction_distinguishes_owner_and_autocomplete() {
    let guild = Id::new(3).unwrap();
    let owner = Id::new(1).unwrap();
    let cmd_frame = json!({
        "op": 0,
        "t": "INTERACTION_CREATE",
        "d": {
            "id": "555",
            "application_id": "2",
            "token": "tok_ok",
            "type": 2,
            "guild_id": "3",
            "channel_id": "100",
            "member": {"user": {"id": "1", "bot": false}},
            "data": {
                "name": "model",
                "options": [
                    {"name": "model", "value": "claude-opus-5-5"},
                    {"name": "fast", "value": false}
                ]
            }
        }
    });
    let p = parse_slash_interaction(&cmd_frame, guild, owner).unwrap();
    assert_eq!(p.kind, SlashInteractionKind::Command);
    assert!(p.is_owner);
    assert_eq!(p.command_name, "model");
    assert_eq!(
        p.string_options.get("model").map(String::as_str),
        Some("claude-opus-5-5")
    );
    assert_eq!(p.bool_options.get("fast").copied(), Some(false));

    let auto_frame = json!({
        "op": 0,
        "t": "INTERACTION_CREATE",
        "d": {
            "id": "556",
            "application_id": "2",
            "token": "tok_auto",
            "type": 4,
            "guild_id": "3",
            "channel_id": "100",
            "member": {"user": {"id": "99", "bot": false}},
            "data": {
                "name": "model",
                "options": [{"name": "model", "value": "cla", "focused": true}]
            }
        }
    });
    let a = parse_slash_interaction(&auto_frame, guild, owner).unwrap();
    assert_eq!(a.kind, SlashInteractionKind::Autocomplete);
    assert!(!a.is_owner);
    assert_eq!(a.focused_value, "cla");
}

#[test]
fn status_command_formats_desktop_transcript_model_and_cached_quota_footer() {
    let dir = std::env::temp_dir().join(format!("batonbird-slash-stat-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("transcript.jsonl"),
        r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
    )
    .unwrap();
    let daemon = Arc::new(sample_daemon(&dir));
    let store = Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir));
    let quota_store = Arc::new(QuotaStore::new(
        Duration::from_secs(60),
        None,
        dir.join("missing-grok.json"),
        dir.join("missing-codex.json"),
    ));
    quota_store.seed_cache_for_test(QuotaSnapshot {
        fetched_epoch: now_epoch_secs(),
        agy_gemini_5h: Some(QuotaBucket {
            remaining_pct: 10,
            reset_time: None,
            reset_epoch: None,
            window_mins: Some(300),
        }),
        agy_gemini_weekly: Some(QuotaBucket {
            remaining_pct: 77,
            reset_time: None,
            reset_epoch: None,
            window_mins: Some(10080),
        }),
        agy_claude_5h: Some(QuotaBucket {
            remaining_pct: 100,
            reset_time: None,
            reset_epoch: None,
            window_mins: Some(300),
        }),
        agy_claude_weekly: Some(QuotaBucket {
            remaining_pct: 100,
            reset_time: None,
            reset_epoch: None,
            window_mins: Some(10080),
        }),
        ..QuotaSnapshot::default()
    });
    let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(1200), None));
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let live_routes: Vec<CompiledRoute> = daemon
        .routes
        .iter()
        .filter(|r| r.bot.actor_key == "lead-main")
        .cloned()
        .collect();
    let api = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture({
                struct Me;
                impl ureq::middleware::Middleware for Me {
                    fn handle(
                        &self,
                        _req: ureq::http::Request<ureq::SendBody>,
                        _: ureq::middleware::MiddlewareNext,
                    ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error>
                    {
                        let body = json!({"id":"40","bot":true}).to_string();
                        Ok(ureq::http::Response::builder()
                            .status(200)
                            .body(ureq::Body::builder().data(body.into_bytes()))?)
                    }
                }
                Me
            }),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let cancellers = BTreeMap::new();
    let pagination = Arc::new(super::super::pagination::PaginationStore::new());
    let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
    let sock = dir.join("d.sock");
    let ctx = SlashContext {
        daemon: &daemon,
        api: &api,
        live_routes: &live_routes,
        cancellers: &cancellers,
        collab_ledger: None,
        desktop_hub: None,
        telemetry: &telemetry,
        overrides: &store,
        quota_store: &quota_store,
        model_catalog: &model_catalog,
        pagination: &pagination,
        echo_store: &echo_store,
        clones: None,
        ipc_ctx: None,
        socket_path: &sock,
        readonly_slash_viewers: &[],
    };
    let cur = build_status_embed_at(&ctx, 200, "current", now_epoch_secs());
    assert_eq!(cur["title"], "主控助理 · 运行状态");
    assert_eq!(cur["color"], COLOR_RED);
    let cur_s = cur.to_string();
    assert!(cur_s.contains("🖥️ 桌面端"));
    assert!(cur_s.contains("Gemini Neon · high"));
    assert!(!cur_s.contains("DesktopPull"));
    assert!(!cur_s.contains("lead-main-solo"));
    assert!(!cur_s.contains("fast"));
    assert!(cur_s.contains("Claude 池余量充足"));
    assert!(
        cur["footer"]["text"]
            .as_str()
            .unwrap()
            .contains("0-Token · 仅自己可见")
    );

    // Cross-bot single-entry lookup: `lead-main` in channel 100 resolves `batonbird-solo`!
    let cross = build_status_embed_at(&ctx, 100, "current", now_epoch_secs());
    assert_eq!(cross["title"], "接力鸟 · 运行状态");
    assert!(cross.to_string().contains("Orchestrator (Neon) · high"));
    assert!(!cross.to_string().contains("planner"));
    assert!(!cross.to_string().contains("fast"));

    let all = build_status_embed_at(&ctx, 200, "all", now_epoch_secs());
    assert_eq!(all["title"], "📡 全机运行总览");
    assert!(all["description"].as_str().unwrap().contains("接力鸟"));
    assert!(all["description"].as_str().unwrap().contains("主控助理"));
    assert!(
        !all["description"]
            .as_str()
            .unwrap()
            .contains("batonbird-solo")
    );

    // Quota embed views & 5-button single row.
    let q_snap = quota_store.cached_if_fresh().unwrap();
    let q_ov = build_quota_embed_at(&q_snap, QuotaView::Overview, now_epoch_secs());
    assert_eq!(q_ov["title"], "📊 实时额度总览");
    assert_eq!(q_ov["color"], COLOR_RED);
    let q_desc = q_ov["description"].as_str().unwrap();
    assert!(q_desc.contains("💎 Gemini（AGY）"));
    assert!(q_desc.contains("🟠 Claude & GPT（AGY）"));
    assert!(!q_desc.contains("⚡ Codex"));
    assert!(!q_desc.contains("🚀 Grok"));
    let q_comps = build_quota_view_components(QuotaView::Codex, false);
    let q_btns = q_comps[0]["components"].as_array().unwrap();
    assert_eq!(q_btns.len(), 5);
    assert_eq!(q_btns[2]["style"], 1);
    assert_eq!(q_btns[4]["custom_id"], "bb:quota_refresh:codex");
    let q_codex = build_quota_embed_at(&q_snap, QuotaView::Codex, now_epoch_secs());
    assert_eq!(q_codex["title"], "⚡ Codex 额度详情");

    // Model panel: headless AGY has 3 rows (Engine+Reset / Select / Effort); DesktopPull has 0 controls.
    let bb_solo = find_target_route(&daemon, &live_routes, 100).unwrap();
    assert_eq!(bb_solo.spec.lane_key, "batonbird-solo");
    let (m_embed, m_comps) = build_model_panel(
        bb_solo,
        None,
        &model_catalog,
        Some(&q_snap),
        false,
        None,
        now_epoch_secs(),
    );
    assert_eq!(m_embed["title"], "接力鸟 · 模型配置");
    assert_eq!(m_comps.as_array().unwrap().len(), 3);
    let eng_btns = m_comps[0]["components"].as_array().unwrap();
    assert_eq!(eng_btns.len(), 3);
    assert!(
        eng_btns
            .iter()
            .any(|b| b["label"] == "💎 AGY" && b["style"] == 1)
    );
    let m_v2 = build_model_v2_panel_in(
        bb_solo,
        None,
        &model_catalog,
        Some(&q_snap),
        false,
        None,
        now_epoch_secs(),
        Locale::ZhCn,
    );
    assert_eq!(m_v2[0]["components"][0]["type"], 9);
    let reset_item = &m_v2[0]["components"][0]["accessory"]["groups"][0]["components"][0];
    assert_eq!(reset_item["type"], 26);
    assert_eq!(reset_item["label"], "🔄 恢复默认");
    assert_eq!(reset_item["disabled"], true);
    assert_eq!(m_comps[1]["components"][0]["type"], 3);
    let opts = m_comps[1]["components"][0]["options"].as_array().unwrap();
    assert!(
        opts.iter()
            .any(|o| o["value"] == MODEL && o["default"] == true)
    );
    let eff_btns = m_comps[2]["components"].as_array().unwrap();
    assert!(
        eff_btns
            .iter()
            .any(|b| b["label"] == "High" && b["style"] == 1)
    );

    let desktop_route = find_target_route(&daemon, &live_routes, 200).unwrap();
    let (_, d_comps) = build_model_panel(
        desktop_route,
        None,
        &model_catalog,
        Some(&q_snap),
        false,
        None,
        now_epoch_secs(),
    );
    assert!(
        d_comps.to_string().contains("bb:model_sel:lead-main-solo"),
        "desktop model panel should expose Select row, got {d_comps}"
    );

    let codex_route = find_route_by_lane_key(&daemon, "family-codex").unwrap();
    let (_, c_comps) = build_model_panel(
        codex_route,
        None,
        &model_catalog,
        Some(&q_snap),
        false,
        None,
        now_epoch_secs(),
    );
    let c_btns = c_comps[2]["components"].as_array().unwrap();
    assert!(
        c_btns
            .iter()
            .any(|b| b["label"] == "⚡ Fast" && b["disabled"] == true)
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn jobs_dispatch_cooldown_blocks_within_window_and_allows_after() {
    let mut map = std::collections::HashMap::new();
    let t0 = Instant::now();
    let w = Duration::from_secs(30);
    assert_eq!(
        check_and_record_jobs_cooldown(&mut map, "job-a", t0, w),
        None
    );
    assert!(
        check_and_record_jobs_cooldown(&mut map, "job-a", t0 + Duration::from_secs(5), w).is_some()
    );
    assert_eq!(
        check_and_record_jobs_cooldown(&mut map, "job-b", t0 + Duration::from_secs(5), w),
        None
    );
    assert_eq!(
        check_and_record_jobs_cooldown(&mut map, "job-a", t0 + Duration::from_secs(31), w),
        None
    );
}

#[cfg(unix)]
#[test]
fn jobs_dispatch_component_sends_notify_and_replies_ephemeral() {
    let unique = format!(
        "bb-jdisp-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = PathBuf::from("/tmp").join(unique);
    let jobs_dir = dir.join("sj");
    fs::create_dir_all(jobs_dir.join("jobs")).unwrap();
    fs::create_dir_all(jobs_dir.join("state")).unwrap();
    let job_id = format!("batonbird-test-job-{}", std::process::id());
    fs::write(
        jobs_dir.join("jobs/batonbird.json"),
        format!(
            r#"{{"owner":"batonbird","jobs":[{{"id":"{job_id}","owner":"batonbird","title":"接力鸟测试告警","tier":"T0","cron":"0 9 * * *","enabled":true}}]}}"#
        ),
    )
    .unwrap();
    fs::write(
        jobs_dir.join("state/last-run.json"),
        format!(
            r#"{{"{job_id}":{{"timestamp":"2026-12-25 22:00:00+08:00","status":"FAILED","rc":2,"log":"/tmp/test-job.log"}}}}"#
        ),
    )
    .unwrap();

    let mut daemon = sample_daemon(&dir);
    daemon.config.quota.jobs_dir = Some(jobs_dir.clone());
    daemon.hot.write().unwrap().jobs_dir = Some(jobs_dir);
    let daemon = Arc::new(daemon);
    let live_routes: Vec<CompiledRoute> = daemon.routes.clone();
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let store = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
    let quota_store = Arc::new(QuotaStore::new(
        Duration::from_secs(60),
        None,
        dir.join("missing-grok.json"),
        dir.join("missing-codex.json"),
    ));
    let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(1200), None));

    let captured_ephemeral = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured_ephemeral_srv = Arc::clone(&captured_ephemeral);
    struct CaptureMw(Arc<Mutex<Vec<String>>>);
    impl ureq::middleware::Middleware for CaptureMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let path = req.uri().path().to_owned();
            if path.ends_with("/callback") {
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                self.0
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf).into_owned());
            }
            let body = json!({"id":"40","bot":true}).to_string();
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(body.into_bytes()))?)
        }
    }
    let api = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(CaptureMw(captured_ephemeral_srv)),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap(),
    );

    let captured_notify = Arc::new(Mutex::new(None::<Value>));
    let captured_notify_srv = Arc::clone(&captured_notify);
    let sock = dir.join("d.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let srv = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut line = String::new();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let _ = reader.read_line(&mut line);
            if let Ok(val) = serde_json::from_str::<Value>(line.trim()) {
                *captured_notify_srv.lock().unwrap() = Some(val);
            }
            let _ = stream.write_all(
                br#"{"ok":true,"bot":"batonbird","mode":"headless_agy","dispatched":true}"#,
            );
            let _ = stream.write_all(b"\n");
            let _ = stream.flush();
        }
    });

    let cancellers = BTreeMap::new();
    let pagination = Arc::new(super::super::pagination::PaginationStore::new());
    let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
    let ctx = SlashContext {
        daemon: &daemon,
        api: &api,
        live_routes: &live_routes,
        cancellers: &cancellers,
        collab_ledger: None,
        desktop_hub: None,
        telemetry: &telemetry,
        overrides: &store,
        quota_store: &quota_store,
        model_catalog: &model_catalog,
        pagination: &pagination,
        echo_store: &echo_store,
        clones: None,
        ipc_ctx: None,
        socket_path: &sock,
        readonly_slash_viewers: &[],
    };
    let parsed = ParsedButtonInteraction {
        interaction_id: "555".to_owned(),
        application_id: "40".to_owned(),
        token: "tok".to_owned(),
        guild_id: 3,
        channel_id: 200,
        message_id: 999,
        user_id: 1,
        is_owner: true,
        locale: None,
        guild_locale: None,
        message_flags: 0,
        original_content: String::new(),
        action: ButtonAction::JobsDispatch {
            view: "overview".to_owned(),
            subfilter: "all".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
            target_node: None,
            job_id: job_id.clone(),
        },
    };
    handle_component_interaction(&ctx, parsed);
    let _ = srv.join();

    let notify = captured_notify
        .lock()
        .unwrap()
        .clone()
        .expect("notify sent");
    assert_eq!(notify["op"], "notify");
    assert_eq!(notify["bot"], "batonbird");
    assert_eq!(notify["from"], "jobs-panel");
    let text = notify["text"].as_str().unwrap();
    assert!(text.contains(&job_id));
    assert!(text.contains("接力鸟测试告警"));
    assert!(text.contains("FAILED"));
    assert!(text.contains("2026-12-25 22:00:00+08:00"));
    assert!(text.contains("/tmp/test-job.log"));
    let callbacks = captured_ephemeral.lock().unwrap();
    assert_eq!(callbacks.len(), 1);
    assert!(callbacks[0].contains("接力鸟"));
    assert!(callbacks[0].contains("<#100>"));
    drop(callbacks);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn slash_lookup_and_model_switch_resolve_clone_threads() {
    use super::super::clone::{CloneRecord, CloneRegistry, CloneStatus};

    let dir = std::env::temp_dir().join(format!(
        "batonbird-slash-clone-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let cfg = crate::daemon_config::DaemonConfig::from_json_bytes(
        &serde_json::to_vec(&json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead-main", "bot": 40, "display_name": "主控助理", "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [
                {
                    "lane_key": "lead-main-solo",
                    "channel": 200,
                    "bot_actor": "lead-main",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q"),
                        "conversation": "11111111-2222-3333-4444-555555555555"
                    }
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let daemon = Arc::new(ValidatedDaemon::compile(cfg).unwrap());
    let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
    clones
        .insert(CloneRecord {
            clone_id: "clone-lead-main-deadbeef".to_owned(),
            owner_bot: "lead-main".to_owned(),
            parent_channel: 200,
            thread_id: 9999,
            name: "排障分身".to_owned(),
            engine: ActiveEngine::Agy,
            model: Some(MODEL.to_owned()),
            planner: Some(crate::neon::PLANNER.to_owned()),
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status: CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: std::collections::BTreeSet::new(),
            linked_roots: std::collections::BTreeSet::new(),
            created_epoch: 100,
            archived_epoch: None,
            watermark: 9999,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::default(),
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        })
        .unwrap();
    let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
    let resolved = find_target_route_or_clone(&daemon, &daemon.routes, Some(&clones), 9999)
        .expect("clone thread resolved");
    assert_eq!(resolved.spec.lane_key, "clone-lead-main-deadbeef");

    let msg = apply_engine_switch(&daemon, &resolved, &overrides, false, ActiveEngine::Codex);
    assert!(msg.contains("Codex"));
    sync_clone_override(Some(&clones), &overrides, "clone-lead-main-deadbeef");
    assert_eq!(
        clones.get("clone-lead-main-deadbeef").unwrap().engine,
        ActiveEngine::Codex
    );
    assert!(!clones.cancel("clone-lead-main-deadbeef"));
    let cancel_flag = clones.canceller_for("clone-lead-main-deadbeef");
    assert!(clones.cancel("clone-lead-main-deadbeef"));
    assert!(cancel_flag.load(Ordering::Acquire));

    // /status embeds [🧬 Spawn Clone] only on main solo channel (not `all`, not clone thread).
    let main_rows = status_action_rows_in(
        &daemon,
        &daemon.routes,
        Some(&clones),
        200,
        "current",
        Locale::En,
    );
    assert_eq!(
        main_rows[0]["components"][0]["custom_id"],
        "bb:clone_modal:lead-main"
    );
    assert_eq!(
        status_action_rows_in(
            &daemon,
            &daemon.routes,
            Some(&clones),
            200,
            "all",
            Locale::En
        ),
        json!([])
    );
    assert_eq!(
        status_action_rows_in(
            &daemon,
            &daemon.routes,
            Some(&clones),
            9999,
            "current",
            Locale::En
        ),
        json!([])
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bilingual_panels_render_en_and_zh_cn() {
    let now = 1_798_200_000i64;
    let snap = QuotaSnapshot {
        fetched_epoch: now - 5,
        agy_gemini_weekly: Some(QuotaBucket {
            remaining_pct: 80,
            reset_time: None,
            reset_epoch: Some(now + 7200),
            window_mins: Some(10_080),
        }),
        ..Default::default()
    };
    let en_q = build_quota_embed_at_in(&snap, QuotaView::Overview, now, Locale::En);
    assert_eq!(en_q["title"], "📊 Live Quota Overview");
    assert!(en_q["description"].as_str().unwrap().contains("Resets "));
    assert!(
        en_q["footer"]["text"]
            .as_str()
            .unwrap()
            .contains("Cached 5s")
    );
    let en_btns = build_quota_view_components_in(QuotaView::Overview, false, Locale::En);
    assert_eq!(en_btns[0]["components"][0]["label"], "Overview");
    assert_eq!(en_btns[0]["components"][4]["label"], "🔄 Refresh");

    let zh_q = build_quota_embed_at_in(&snap, QuotaView::Overview, now, Locale::ZhCn);
    assert_eq!(zh_q["title"], "📊 实时额度总览");
    assert!(zh_q["description"].as_str().unwrap().contains("重置"));
    let zh_btns = build_quota_view_components_in(QuotaView::Overview, false, Locale::ZhCn);
    assert_eq!(zh_btns[0]["components"][0]["label"], "总览");
    assert_eq!(zh_btns[0]["components"][4]["label"], "🔄 刷新");

    // Verify /jobs bilingual panel
    let jsnap = super::super::jobs::JobsSnapshot {
        entries: vec![],
        source_missing: true,
    };
    let (en_j, en_jc) = super::super::jobs::build_jobs_panel_in(
        &jsnap,
        super::super::jobs::JobsView::Overview,
        "all",
        None,
        Locale::En,
    );
    assert!(en_j["title"].as_str().unwrap().contains("Scheduled Jobs"));
    assert_eq!(en_jc[1]["components"][0]["label"], "📊 Overview");

    let (zh_j, zh_jc) = super::super::jobs::build_jobs_panel_in(
        &jsnap,
        super::super::jobs::JobsView::Overview,
        "all",
        None,
        Locale::ZhCn,
    );
    assert!(zh_j["title"].as_str().unwrap().contains("自动化任务看板"));
    assert_eq!(zh_jc[1]["components"][0]["label"], "📊 总览");
}

#[test]
fn guild_command_defs_apply_prefix_and_truncate_utf8_safely() {
    let prefix = "◆ [B] ";
    let defs = build_guild_command_defs_with_prefix(&default_slash_commands(), Some(prefix));
    assert_eq!(defs.len(), 7);
    for def in &defs {
        let desc = def["description"].as_str().unwrap();
        assert!(desc.starts_with(prefix), "missing prefix in: {desc}");
        assert!(
            desc.chars().count() <= DISCORD_COMMAND_DESCRIPTION_MAX_CHARS,
            "description exceeds 100 chars: {desc}"
        );
        for loc in ["zh-CN", "zh-TW"] {
            let localized = def["description_localizations"][loc].as_str().unwrap();
            assert!(
                localized.starts_with(prefix),
                "missing prefix in {loc}: {localized}"
            );
            assert!(
                localized.chars().count() <= DISCORD_COMMAND_DESCRIPTION_MAX_CHARS,
                "{loc} description exceeds 100 chars: {localized}"
            );
        }
    }
    // Option descriptions stay untouched.
    let status_opt_desc = defs[0]["options"][0]["description"].as_str().unwrap();
    assert!(!status_opt_desc.starts_with(prefix));

    // Explicit multi-byte UTF-8 >100-char clipping preserves valid UTF-8 and trailing ellipsis.
    let long_base = format!("{}{}", "中文描述".repeat(25), "abcdefghijklmnopqrstuvwxyz");
    let clipped = clip_discord_description("◆ [B] ", &long_base);
    assert_eq!(
        clipped.chars().count(),
        DISCORD_COMMAND_DESCRIPTION_MAX_CHARS
    );
    assert!(clipped.starts_with("◆ [B] "));
    assert!(clipped.ends_with('…'));
}

#[test]
fn readonly_slash_viewers_allow_diagnostic_commands_and_reject_mutations() {
    let guild = Id::new(3).unwrap();
    let owner = Id::new(1).unwrap();
    let viewer = Id::new(99).unwrap();
    let viewers = [viewer];

    let make_frame = |typ: u64, user_id: &str, is_bot: bool, name: &str| {
        json!({
            "op": 0,
            "t": "INTERACTION_CREATE",
            "d": {
                "id": "700",
                "application_id": "40",
                "token": "tok_ro",
                "type": typ,
                "guild_id": "3",
                "channel_id": "200",
                "locale": "en-US",
                "member": {"user": {"id": user_id, "bot": is_bot}},
                "data": {"name": name}
            }
        })
    };

    for cmd in ["status", "quota", "jobs"] {
        let p_viewer =
            parse_slash_interaction(&make_frame(2, "99", false, cmd), guild, owner).unwrap();
        assert!(!p_viewer.is_owner);
        assert_eq!(p_viewer.user_id, Some(99));
        assert!(is_slash_interaction_authorized(&p_viewer, &viewers));

        let p_stranger =
            parse_slash_interaction(&make_frame(2, "88", false, cmd), guild, owner).unwrap();
        assert!(!is_slash_interaction_authorized(&p_stranger, &viewers));

        let p_bot = parse_slash_interaction(&make_frame(2, "99", true, cmd), guild, owner).unwrap();
        assert_eq!(p_bot.user_id, None);
        assert!(!is_slash_interaction_authorized(&p_bot, &viewers));

        let p_owner =
            parse_slash_interaction(&make_frame(2, "1", false, cmd), guild, owner).unwrap();
        assert!(is_slash_interaction_authorized(&p_owner, &viewers));
    }

    for cmd in ["stop", "model", "compact", "cmd"] {
        let p_viewer =
            parse_slash_interaction(&make_frame(2, "99", false, cmd), guild, owner).unwrap();
        assert!(!is_slash_interaction_authorized(&p_viewer, &viewers));
        let p_owner =
            parse_slash_interaction(&make_frame(2, "1", false, cmd), guild, owner).unwrap();
        assert!(is_slash_interaction_authorized(&p_owner, &viewers));
    }
    for cmd in ["model", "cmd"] {
        let p_auto =
            parse_slash_interaction(&make_frame(4, "99", false, cmd), guild, owner).unwrap();
        assert!(!is_slash_interaction_authorized(&p_auto, &viewers));
    }

    // Read-only vs mutating component action checks.
    let readonly_actions = [
        ButtonAction::QuotaView {
            view: "overview".to_owned(),
        },
        ButtonAction::QuotaRefresh {
            view: "agy".to_owned(),
        },
        ButtonAction::JobsNode {
            view: "overview".to_owned(),
            subfilter: "all".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
        },
        ButtonAction::JobsOwner {
            view: "overview".to_owned(),
            subfilter: "all".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
        },
        ButtonAction::JobsView {
            view: "cadence".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
        },
        ButtonAction::JobsSubfilter {
            view: "recent".to_owned(),
            subfilter: "today".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
        },
        ButtonAction::JobsRefresh {
            view: "tier".to_owned(),
            subfilter: "all".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
        },
        ButtonAction::PageTurn {
            namespace: "jobs".to_owned(),
            token: "tok".to_owned(),
            page: 1,
        },
    ];
    for action in readonly_actions {
        let p = ParsedButtonInteraction {
            interaction_id: "1".to_owned(),
            application_id: "40".to_owned(),
            token: "tok".to_owned(),
            guild_id: 3,
            channel_id: 200,
            message_id: 1,
            user_id: 99,
            is_owner: false,
            locale: None,
            guild_locale: None,
            message_flags: 0,
            original_content: String::new(),
            action,
        };
        assert!(is_component_interaction_authorized(&p, &viewers));
    }

    let mutating_actions = [
        ButtonAction::StopTurn {
            lane_key: "l".to_owned(),
            msg_id: 1,
        },
        ButtonAction::CollabResume { chain_root: 1 },
        ButtonAction::CollabClose { chain_root: 1 },
        ButtonAction::ModelSelect {
            lane_key: "l".to_owned(),
            value: "m".to_owned(),
        },
        ButtonAction::ModelEngine {
            lane_key: "l".to_owned(),
            engine: "codex".to_owned(),
        },
        ButtonAction::ModelEngineConfirm {
            lane_key: "l".to_owned(),
            engine: "codex".to_owned(),
        },
        ButtonAction::ModelEngineCancel {
            lane_key: "l".to_owned(),
        },
        ButtonAction::ModelEffort {
            lane_key: "l".to_owned(),
            effort: "high".to_owned(),
        },
        ButtonAction::ModelReset {
            lane_key: "l".to_owned(),
        },
        ButtonAction::ModelFastToggle {
            lane_key: "l".to_owned(),
        },
        ButtonAction::JobsDispatch {
            view: "overview".to_owned(),
            subfilter: "all".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
            target_node: None,
            job_id: "j1".to_owned(),
        },
        ButtonAction::CloneArchive {
            clone_id: "c1".to_owned(),
        },
        ButtonAction::OpenCloneModal {
            owner_bot: "b1".to_owned(),
        },
        ButtonAction::AskAnswer {
            token: "t1".to_owned(),
            value: "0".to_owned(),
        },
        ButtonAction::PageTurn {
            namespace: "other".to_owned(),
            token: "tok".to_owned(),
            page: 1,
        },
    ];
    for action in mutating_actions {
        let p_viewer = ParsedButtonInteraction {
            interaction_id: "1".to_owned(),
            application_id: "40".to_owned(),
            token: "tok".to_owned(),
            guild_id: 3,
            channel_id: 200,
            message_id: 1,
            user_id: 99,
            is_owner: false,
            locale: None,
            guild_locale: None,
            message_flags: 0,
            original_content: String::new(),
            action: action.clone(),
        };
        assert!(!is_component_interaction_authorized(&p_viewer, &viewers));
        let p_owner = ParsedButtonInteraction {
            user_id: 1,
            is_owner: true,
            action,
            ..p_viewer
        };
        assert!(is_component_interaction_authorized(&p_owner, &viewers));
    }

    // End-to-end handler assertions: status returns ephemeral V2 without spawn-clone button;
    // stop/autocomplete/JobsDispatch are rejected fail-closed.
    let dir = std::env::temp_dir().join(format!(
        "batonbird-ro-viewer-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let daemon = Arc::new(sample_daemon(&dir));
    let live_routes = daemon.routes.clone();
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let store = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
    let quota_store = Arc::new(QuotaStore::new(
        Duration::from_secs(60),
        None,
        dir.join("missing-grok.json"),
        dir.join("missing-codex.json"),
    ));
    quota_store.seed_cache_for_test(QuotaSnapshot {
        fetched_epoch: now_epoch_secs(),
        ..QuotaSnapshot::default()
    });
    let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(1200), None));
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let captured_mw = Arc::clone(&captured);
    struct CaptureJsonMw(Arc<Mutex<Vec<Value>>>);
    impl ureq::middleware::Middleware for CaptureJsonMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            if req.uri().path().ends_with("/callback") {
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if let Ok(v) = serde_json::from_slice::<Value>(&buf) {
                    self.0.lock().unwrap().push(v);
                }
            }
            let body = json!({"id":"40","bot":true}).to_string();
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(body.into_bytes()))?)
        }
    }
    let api = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(CaptureJsonMw(captured_mw)),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let cancellers = BTreeMap::new();
    let pagination = Arc::new(super::super::pagination::PaginationStore::new());
    let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
    let sock = dir.join("d.sock");
    let ctx = SlashContext {
        daemon: &daemon,
        api: &api,
        live_routes: &live_routes,
        cancellers: &cancellers,
        collab_ledger: None,
        desktop_hub: None,
        telemetry: &telemetry,
        overrides: &store,
        quota_store: &quota_store,
        model_catalog: &model_catalog,
        pagination: &pagination,
        echo_store: &echo_store,
        clones: None,
        ipc_ctx: None,
        socket_path: &sock,
        readonly_slash_viewers: &viewers,
    };

    let status_parsed =
        parse_slash_interaction(&make_frame(2, "99", false, "status"), guild, owner).unwrap();
    handle_slash_interaction(&ctx, status_parsed);

    let stop_parsed =
        parse_slash_interaction(&make_frame(2, "99", false, "stop"), guild, owner).unwrap();
    handle_slash_interaction(&ctx, stop_parsed);

    let auto_parsed =
        parse_slash_interaction(&make_frame(4, "99", false, "model"), guild, owner).unwrap();
    handle_slash_interaction(&ctx, auto_parsed);

    let dispatch_btn = ParsedButtonInteraction {
        interaction_id: "701".to_owned(),
        application_id: "40".to_owned(),
        token: "tok_btn".to_owned(),
        guild_id: 3,
        channel_id: 200,
        message_id: 1,
        user_id: 99,
        is_owner: false,
        locale: Some("en-US".to_owned()),
        guild_locale: None,
        message_flags: 0,
        original_content: String::new(),
        action: ButtonAction::JobsDispatch {
            view: "overview".to_owned(),
            subfilter: "all".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
            target_node: None,
            job_id: "j1".to_owned(),
        },
    };
    handle_component_interaction(&ctx, dispatch_btn);

    let calls = captured.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert_eq!(calls[0]["type"], 4);
    assert_ne!(calls[0]["data"]["flags"].as_u64().unwrap() & 64, 0);
    assert!(!calls[0].to_string().contains("bb:clone_modal:"));

    assert_eq!(calls[1]["type"], 4);
    assert_eq!(calls[1]["data"]["flags"], 64);
    assert!(
        calls[1]["data"]["content"]
            .as_str()
            .unwrap()
            .contains("Only the owner")
    );

    assert_eq!(calls[2]["type"], 8);
    assert_eq!(calls[2]["data"]["choices"], json!([]));

    assert_eq!(calls[3]["type"], 4);
    assert_eq!(calls[3]["data"]["flags"], 64);
    assert!(
        calls[3]["data"]["content"]
            .as_str()
            .unwrap()
            .contains("Owner only")
    );
    drop(calls);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn status_v2_panels_add_collapsibles_overflow_menu_and_guard_mutating_actions() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-slash-v090-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let daemon = Arc::new(sample_daemon(&dir));
    let live_routes: Vec<CompiledRoute> = daemon
        .routes
        .iter()
        .filter(|r| r.spec.mode.is_live())
        .cloned()
        .collect();
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
    let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(60), None));
    let fed_summary = json!({
        "enabled": true,
        "node_id": "host-a",
        "listener_bound": true,
        "probed_epoch": 1_700_000_000,
        "configured_nodes": 1,
        "nodes": [{"node_id": "host-b", "reachable": false, "healthy": false, "error": "timeout"}]
    });
    let all_v2 = build_status_v2_panel_in(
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
        None,
        1_700_000_000,
        Locale::En,
        true,
        &json!([]),
        Some(&fed_summary),
    );
    assert!(
        crate::components_v2::count_v2_components(&all_v2)
            <= crate::components_v2::MAX_V2_COMPONENTS
    );
    let coll = all_v2[0]["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["type"] == 24)
        .expect("expected /status all collapsible");
    let items = coll["items"].as_array().unwrap();
    assert_eq!(items[0]["expanded"], true, "offline local bots auto-expand");
    assert_eq!(
        items[1]["expanded"], true,
        "degraded federation auto-expands"
    );

    // Single-lane owner headless status exposes top-right Overflow Menu with Compact + Rotate.
    let cur_v2 = build_status_v2_panel_in(
        &daemon,
        &live_routes,
        None,
        &telemetry,
        None,
        &overrides,
        &model_catalog,
        &dir.join("d.sock"),
        100,
        "current",
        None,
        1_700_000_000,
        Locale::En,
        true,
        &json!([]),
        None,
    );
    assert_eq!(cur_v2[0]["components"][0]["type"], 9);
    let menu_items = cur_v2[0]["components"][0]["accessory"]["groups"][0]["components"]
        .as_array()
        .unwrap();
    assert_eq!(menu_items[0]["custom_id"], "bb:lane_compact:batonbird-solo");
    assert_eq!(menu_items[1]["custom_id"], "bb:lane_rotate:batonbird-solo");
    assert_eq!(menu_items[1]["style"], 2);

    // Readonly viewers cannot execute LaneCompact or LaneRotate.
    assert!(!is_readonly_component_action(&ButtonAction::LaneCompact {
        lane_key: "batonbird-solo".to_owned(),
    }));
    assert!(!is_readonly_component_action(&ButtonAction::LaneRotate {
        lane_key: "batonbird-solo".to_owned(),
    }));
    assert!(!is_readonly_component_action(&ButtonAction::CockpitRefresh));
    assert!(!is_readonly_component_action(
        &ButtonAction::CockpitClearRecent
    ));
    assert!(!is_readonly_component_action(
        &ButtonAction::CockpitBrowseClones {
            owner_bot: "ops".to_owned(),
        }
    ));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn trusted_delegates_slash_and_component_auth_enforces_readonly_ops_and_owner_locks() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-slash-del-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "trusted_delegates": [
            {"user": 77, "lanes": ["a-solo"], "allow_readonly_slash": true, "allow_ops_slash": false},
            {"user": 78, "lanes": ["a-solo"], "allow_readonly_slash": true, "allow_ops_slash": true}
        ],
        "bots": [
            {"actor_key": "a", "bot": 10, "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "b", "bot": 11, "keychain_service": "s", "keychain_account": "b"}
        ],
        "routes": [
            {
                "lane_key": "a-solo",
                "channel": 100,
                "bot_actor": "a",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("qa"),
                    "conversation": "11111111-1111-1111-1111-111111111111"
                }
            },
            {
                "lane_key": "b-solo",
                "channel": 101,
                "bot_actor": "b",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("qb"),
                    "conversation": "22222222-2222-2222-2222-222222222222"
                }
            }
        ]
    });
    let daemon = ValidatedDaemon::compile(
        crate::daemon_config::DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
            .unwrap(),
    )
    .unwrap();

    let mk_slash =
        |uid: u64, ch: u64, cmd: &str, kind: SlashInteractionKind| ParsedSlashInteraction {
            interaction_id: "1".to_owned(),
            application_id: "2".to_owned(),
            token: "tok".to_owned(),
            channel_id: ch,
            user_id: Some(uid),
            is_owner: uid == 1,
            kind,
            command_name: cmd.to_owned(),
            string_options: std::collections::BTreeMap::new(),
            bool_options: std::collections::BTreeMap::new(),
            focused_value: String::new(),
            locale: None,
            guild_locale: None,
        };
    let mk_btn = |uid: u64, ch: u64, action: ButtonAction| ParsedButtonInteraction {
        interaction_id: "1".to_owned(),
        application_id: "2".to_owned(),
        token: "tok".to_owned(),
        guild_id: 3,
        channel_id: ch,
        message_id: 9,
        user_id: uid,
        is_owner: uid == 1,
        locale: None,
        guild_locale: None,
        message_flags: 0,
        original_content: String::new(),
        action,
    };

    let ctx_stub = |uid: u64, ch: u64, cmd: &str, kind: SlashInteractionKind| {
        let p = mk_slash(uid, ch, cmd, kind);
        if p.is_owner {
            return true;
        }
        let Some(u) = p.user_id else {
            return false;
        };
        if p.kind == SlashInteractionKind::Command && is_readonly_slash_command(&p.command_name) {
            return daemon.is_delegate_readonly_slash_allowed(u);
        }
        if is_ops_slash_command(&p.command_name) {
            return is_channel_delegated_for_ops(&daemon, None, u, p.channel_id);
        }
        false
    };

    // Read-only delegate (77): allowed status/quota/jobs, denied stop/model/compact/cmd.
    assert!(ctx_stub(77, 100, "status", SlashInteractionKind::Command));
    assert!(ctx_stub(77, 100, "quota", SlashInteractionKind::Command));
    assert!(ctx_stub(77, 100, "jobs", SlashInteractionKind::Command));
    assert!(!ctx_stub(77, 100, "stop", SlashInteractionKind::Command));
    assert!(!ctx_stub(77, 100, "model", SlashInteractionKind::Command));
    assert!(!ctx_stub(
        77,
        100,
        "model",
        SlashInteractionKind::Autocomplete
    ));

    // Ops delegate (78): allowed ops on delegated lane a-solo (100), denied on b-solo (101).
    assert!(ctx_stub(78, 100, "stop", SlashInteractionKind::Command));
    assert!(ctx_stub(78, 100, "model", SlashInteractionKind::Command));
    assert!(ctx_stub(
        78,
        100,
        "model",
        SlashInteractionKind::Autocomplete
    ));
    assert!(ctx_stub(78, 100, "compact", SlashInteractionKind::Command));
    assert!(ctx_stub(78, 100, "cmd", SlashInteractionKind::Command));
    assert!(!ctx_stub(78, 101, "stop", SlashInteractionKind::Command));
    assert!(!ctx_stub(78, 101, "model", SlashInteractionKind::Command));

    // Component buttons: ops delegate allowed StopTurn/ModelSelect on a-solo, denied on b-solo.
    assert!(is_component_interaction_authorized_for_daemon(
        &daemon,
        None,
        &[],
        &mk_btn(
            78,
            100,
            ButtonAction::StopTurn {
                lane_key: "a-solo".to_owned(),
                msg_id: 5
            }
        )
    ));
    assert!(!is_component_interaction_authorized_for_daemon(
        &daemon,
        None,
        &[],
        &mk_btn(
            78,
            101,
            ButtonAction::StopTurn {
                lane_key: "b-solo".to_owned(),
                msg_id: 5
            }
        )
    ));
    assert!(!is_component_interaction_authorized_for_daemon(
        &daemon,
        None,
        &[],
        &mk_btn(
            77,
            100,
            ButtonAction::StopTurn {
                lane_key: "a-solo".to_owned(),
                msg_id: 5
            }
        )
    ));

    // High-risk / lifecycle / rotation / cockpit actions remain permanently Owner-only even for ops delegate.
    for locked in [
        ButtonAction::LaneRotate {
            lane_key: "a-solo".to_owned(),
        },
        ButtonAction::AskAnswer {
            token: "t".to_owned(),
            value: "yes".to_owned(),
        },
        ButtonAction::CloneArchive {
            clone_id: "c1".to_owned(),
        },
        ButtonAction::OpenCloneModal {
            owner_bot: "a".to_owned(),
        },
        ButtonAction::CockpitClearRecent,
        ButtonAction::JobsDispatch {
            view: "overview".to_owned(),
            subfilter: "all".to_owned(),
            node: "all".to_owned(),
            owner: "all".to_owned(),
            target_node: None,
            job_id: "j1".to_owned(),
        },
    ] {
        assert!(!is_component_interaction_authorized_for_daemon(
            &daemon,
            None,
            &[],
            &mk_btn(78, 100, locked.clone())
        ));
        assert!(is_component_interaction_authorized_for_daemon(
            &daemon,
            None,
            &[],
            &mk_btn(1, 100, locked)
        ));
    }

    // RFC 8693 dual-principal audit event shapes.
    let slash_evt = build_delegate_interaction_audit_event(
        "delegate_slash_authorized",
        "stop",
        "ops",
        78,
        Id::new(1).unwrap(),
        100,
        Some("OpsHelper"),
    );
    assert_eq!(slash_evt["delegate_slash_authorized"], "stop");
    assert_eq!(slash_evt["access"], "ops");
    assert_eq!(slash_evt["acting_user"], 78);
    assert_eq!(slash_evt["resource_owner"], 1);
    assert_eq!(slash_evt["channel"], 100);
    assert_eq!(slash_evt["delegate_label"], "OpsHelper");

    let comp_evt = build_delegate_interaction_audit_event(
        "delegate_component_authorized",
        button_action_audit_tag(&ButtonAction::StopTurn {
            lane_key: "a-solo".to_owned(),
            msg_id: 5,
        }),
        "ops",
        78,
        Id::new(1).unwrap(),
        100,
        None,
    );
    assert_eq!(comp_evt["delegate_component_authorized"], "stop_turn");
    assert_eq!(comp_evt["access"], "ops");
    assert_eq!(comp_evt["acting_user"], 78);
    assert_eq!(comp_evt["resource_owner"], 1);
    assert_eq!(comp_evt["channel"], 100);
    assert!(comp_evt.get("delegate_label").is_none());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn stt_toggle_expands_collapses_paginates_and_enforces_channel_isolation() {
    let dir = std::env::temp_dir().join(format!("bb-stt-toggle-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let daemon = Arc::new(sample_daemon(&dir));
    let live_routes = daemon.routes.clone();
    let store = Arc::new(RuntimeOverridesStore::open(&dir));
    let quota_store = Arc::new(QuotaStore::new(
        Duration::from_secs(60),
        None,
        dir.join("missing-grok.json"),
        dir.join("missing-codex.json"),
    ));
    let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(60), None));
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let pagination = Arc::new(super::super::pagination::PaginationStore::new());
    let echo_store = Arc::new(super::super::media::TranscriptEchoStore::new());
    let calls: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    struct CapCbMw(Arc<Mutex<Vec<(String, String)>>>);
    impl ureq::middleware::Middleware for CapCbMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().to_string();
            let path = req.uri().path().to_owned();
            if path.ends_with("/callback") {
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                self.0.lock().unwrap().push((
                    format!("{method} {path}"),
                    String::from_utf8_lossy(&buf).into_owned(),
                ));
            }
            let body = json!({"id":"40","bot":true}).to_string();
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(body.into_bytes()))?)
        }
    }
    let api = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(CapCbMw(Arc::clone(&calls))),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let cancellers = BTreeMap::new();
    let sock = dir.join("d.sock");
    let ctx = SlashContext {
        daemon: &daemon,
        api: &api,
        live_routes: &live_routes,
        cancellers: &cancellers,
        collab_ledger: None,
        desktop_hub: None,
        telemetry: &telemetry,
        overrides: &store,
        quota_store: &quota_store,
        model_catalog: &model_catalog,
        pagination: &pagination,
        echo_store: &echo_store,
        clones: None,
        ipc_ctx: None,
        socket_path: &sock,
        readonly_slash_viewers: &[],
    };

    let med_text = "甲".repeat(600);
    let med_tok = echo_store.insert(200, med_text.clone(), Some(35), false, Locale::ZhCn);
    let mk_btn = |ch: u64, tok: &str, expand: bool| ParsedButtonInteraction {
        interaction_id: "555".to_owned(),
        application_id: "40".to_owned(),
        token: "itok".to_owned(),
        guild_id: 3,
        channel_id: ch,
        message_id: 999,
        message_flags: 0,
        original_content: String::new(),
        user_id: 1,
        is_owner: true,
        locale: None,
        guild_locale: None,
        action: ButtonAction::SttToggle {
            token: tok.to_owned(),
            expand,
        },
    };

    // Cross-channel click is rejected with expired notice.
    handle_component_interaction(&ctx, mk_btn(999, &med_tok, true));
    let rej_body = calls.lock().unwrap().last().unwrap().1.clone();
    assert!(
        rej_body.contains("expired") || rej_body.contains("过期"),
        "got {rej_body}"
    );

    // Same-channel expand updates in-place with full text + collapse button.
    handle_component_interaction(&ctx, mk_btn(200, &med_tok, true));
    let exp_body = calls.lock().unwrap().last().unwrap().1.clone();
    assert!(exp_body.contains("\"type\":7"));
    assert!(exp_body.contains(&format!("bb:stt_toggle:{med_tok}:collapse")));
    assert!(exp_body.contains(&med_text));

    // Collapse restores preview + expand button.
    handle_component_interaction(&ctx, mk_btn(200, &med_tok, false));
    let col_body = calls.lock().unwrap().last().unwrap().1.clone();
    assert!(col_body.contains(&format!("bb:stt_toggle:{med_tok}:expand")));

    // Oversized (> 1750 chars) opens ephemeral paginated V2 card (`stt` namespace).
    let big_text = "乙".repeat(2200);
    let big_tok = echo_store.insert(200, big_text, Some(180), true, Locale::En);
    handle_component_interaction(&ctx, mk_btn(200, &big_tok, true));
    let big_body = calls.lock().unwrap().last().unwrap().1.clone();
    assert!(big_body.contains("bb:page:stt:"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn status_desktop_proxy_reports_running_when_sidecar_run_state_active() {
    let dir = std::env::temp_dir().join(format!("bb-status-sidecar-busy-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let daemon = Arc::new(sample_daemon(&dir));
    let clones = Arc::new(CloneRegistry::open(&dir).unwrap());
    let now_ep = now_epoch_secs();
    let rec = super::super::clone::CloneRecord {
        clone_id: "clone-lead-1".to_owned(),
        owner_bot: "lead-main".to_owned(),
        parent_channel: 200,
        thread_id: 201,
        name: "Desktop Proxy Task".to_owned(),
        engine: ActiveEngine::Agy,
        model: None,
        planner: None,
        effort: None,
        fast: None,
        trust_domain: "personal".to_owned(),
        status: super::super::clone::CloneStatus::Active,
        engine_sessions: BTreeMap::new(),
        last_active_engine: None,
        cwd: dir.clone(),
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        linked_clones: std::collections::BTreeSet::new(),
        linked_roots: std::collections::BTreeSet::new(),
        created_epoch: now_ep,
        archived_epoch: None,
        watermark: 0,
        desktop_actor: Some("proxy-a".to_owned()),
        desktop_conversation: Some("eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee".to_owned()),
        desktop_transcript_path: None,
        pending_fork: false,
        transport: None,
        mirror_desktop_turns: true,
        mirror_scope: crate::daemon_config::MirrorScope::All,
        desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Push,
        desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Auto,
        initial_brief: None,
        fencing_epoch: 0,
        teleport_id: None,
        pending_ir_hydration: false,
    };
    clones.insert(rec).unwrap();

    let mut queues = BTreeMap::new();
    queues.insert(
        "proxy-a".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q")).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(queues));
    hub.set_push_actor("proxy-a", true);
    let stop = AtomicBool::new(false);
    let _ = hub.sidecar_poll(&[], Locale::ZhCn, Duration::ZERO, Some("0.20.1"), &stop);
    let _ = hub.sidecar_report_states(vec![crate::desktop_pull::SidecarConvState {
        actor: "proxy-a".to_owned(),
        conversation_id: "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee".to_owned(),
        run_state: "RUN_STATE_RUNNING".to_owned(),
        reachable: true,
        update_time: None,
    }]);
    let store = Arc::new(RuntimeOverridesStore::open(&dir));
    let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(60), None));
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let sock = dir.join("d.sock");
    let embed = build_status_embed_with_quota_in(
        &daemon,
        &daemon.routes,
        Some(&clones),
        &telemetry,
        Some(&hub),
        &store,
        &model_catalog,
        &sock,
        201,
        "current",
        None,
        now_ep,
        Locale::ZhCn,
    );
    assert!(embed.to_string().contains("执行中"), "got {embed}");
    let _ = fs::remove_dir_all(&dir);
}
