use super::super::super::telemetry::DaemonTelemetry;
use super::super::DesktopIpcContext;
use super::super::dispatch::handle_desktop_ipc;
use super::super::lifecycle::collect_in_flight_details;
use super::super::rotate::handle_session_rotate;
use super::super::rotate::handle_sidecar_metadata;
use super::super::sidecar::DESKTOP_GUARD_STARTUP_GRACE_SECS;
use super::super::sidecar::collect_sidecar_watch_targets;
use super::super::sidecar::handle_desktop_guard;
use super::make_ctx;
use crate::collab::CollabLedger;
use crate::daemon_config::DaemonConfig;
use crate::daemon_config::ValidatedDaemon;
use crate::desktop_pull::DesktopHub;
use crate::desktop_pull::DesktopIpcRequest;
use crate::desktop_pull::DesktopQueueItem;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::num::NonZeroU64 as Id;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

#[test]
fn handle_session_rotate_covers_route_busy_desktop_clone_and_unknown() {
    let dir = std::env::temp_dir().join(format!("batonbird-sess-rot-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ctx = make_ctx(&dir);

    // Unknown target and invalid engine fail closed.
    assert_eq!(
        handle_session_rotate(&ctx, "missing", None, None, None, None, false)["error"],
        "session_target_unknown"
    );
    assert_eq!(
        handle_session_rotate(&ctx, "bot-a", Some("nope"), None, None, None, false)["error"],
        "invalid_engine"
    );
    // Desktop pull route fails closed when no Sidecar is connected.
    assert_eq!(
        handle_session_rotate(&ctx, "bot-d", None, None, None, None, false)["error"],
        "desktop_hub_missing"
    );
    // Busy lock rejected fail-closed.
    {
        let _held = ctx.conv_locks.try_lock("bot", "bot-a").unwrap();
        assert_eq!(
            handle_session_rotate(&ctx, "bot-a", None, None, None, None, false)["error"],
            "session_busy"
        );
    }
    // Desktop-only flags rejected on headless route.
    assert_eq!(
        handle_session_rotate(&ctx, "bot-a", None, None, None, None, true)["error"],
        "desktop_only_flag"
    );
    // Headless route rotates cleanly, preserves other engines, sets fresh_engines.
    ctx.overrides
        .record_engine_session(
            &["bot-a-solo".to_owned()],
            super::super::super::engines::ActiveEngine::Codex,
            Some("keep-codex"),
        )
        .unwrap();
    let ok_route = handle_session_rotate(&ctx, "bot-a", Some("agy"), None, None, None, false);
    assert_eq!(ok_route["ok"], true);
    assert_eq!(ok_route["kind"], "route");
    assert_eq!(
        ok_route["previous_session_id"],
        "11111111-2222-3333-4444-555555555555"
    );
    assert_eq!(ok_route["next_turn_fresh"], true);
    let ov = ctx.overrides.get("bot-a-solo").unwrap();
    assert!(ov.fresh_engines.contains("agy"));
    assert_eq!(
        ov.engine_sessions.get("codex").map(String::as_str),
        Some("keep-codex")
    );

    // Active clone rotates cleanly and clears clones.json + overrides.
    let mut sessions = BTreeMap::new();
    sessions.insert("agy".to_owned(), "clone-old-agy".to_owned());
    ctx.clones
        .insert(super::super::super::clone::CloneRecord {
            clone_id: "c-1".to_owned(),
            owner_bot: "bot-a".to_owned(),
            thread_id: 999,
            name: "Test".to_owned(),
            engine: super::super::super::engines::ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status: super::super::super::clone::CloneStatus::Active,
            engine_sessions: sessions,
            last_active_engine: Some(super::super::super::engines::ActiveEngine::Agy),
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: std::collections::BTreeSet::new(),
            linked_roots: std::collections::BTreeSet::new(),
            created_epoch: 100,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: true,
            parent_channel: 100,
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
    let ok_clone = handle_session_rotate(&ctx, "c-1", None, None, None, None, false);
    assert_eq!(ok_clone["ok"], true);
    assert_eq!(ok_clone["kind"], "clone");
    assert_eq!(ok_clone["previous_session_id"], "clone-old-agy");
    let rec = ctx.clones.get("c-1").unwrap();
    assert!(!rec.engine_sessions.contains_key("agy"));
    assert!(!rec.pending_fork);
    assert!(
        ctx.overrides
            .get("c-1")
            .unwrap()
            .fresh_engines
            .contains("agy")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn status_reports_open_peer_chains_without_affecting_idle() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-status-open-chains-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ledger_dir = dir.join("ledger");
    let mut ledger = CollabLedger::open(&ledger_dir).unwrap();
    let surf = crate::collab::CollabSurface::PrivateCollab {
        guild: 3,
        channel: super::super::super::peer_bus::LOCAL_BUS_SURFACE_ID,
        owner: 1,
        allowed_bots: std::collections::BTreeSet::from([10, 20]),
        trust_domain: "personal".to_owned(),
    };
    let _ = ledger
        .admit_peer_turn(crate::collab::PeerAdmitRequest {
            surface: &surf,
            msg_id: 7777,
            reply_to: None,
            is_notify: false,
            limits: crate::collab::CollabLimits {
                max_hops: 5,
                max_auto_turns: 5,
            },
            sender_actor: Some("bot-a"),
            receiver_actor: Some("bot-b"),
            normalized_content_hash: None,
            now_epoch: crate::live_trace::now_epoch_secs(),
            per_chain_auto_turns: true,
        })
        .unwrap()
        .unwrap();
    let mut ctx_val = make_ctx(&dir);
    let ctx = Arc::get_mut(&mut ctx_val).unwrap();
    ctx.collab_ledger = Some(Arc::new(Mutex::new(ledger)));

    let snap = handle_desktop_ipc(&ctx_val, DesktopIpcRequest::Status);
    assert_eq!(snap["ok"], true);
    assert_eq!(snap["idle"], true);
    let chains = snap["open_peer_chains"].as_array().unwrap();
    assert_eq!(chains.len(), 1);
    assert_eq!(chains[0]["chain_root"], 7777);
    assert_eq!(chains[0]["thread"], "t-7777");
    assert_eq!(chains[0]["from"], "bot-a");
    assert_eq!(chains[0]["to"], "bot-b");

    // Chains involving an archived clone are filtered out of Status output.
    let archived_id = "clone-old-temp";
    ctx_val
        .clones
        .insert(super::super::super::clone::CloneRecord {
            clone_id: archived_id.to_owned(),
            owner_bot: "bot-a".to_owned(),
            thread_id: 9001,
            name: "Old Temp".to_owned(),
            engine: super::super::super::engines::ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status: super::super::super::clone::CloneStatus::Active,
            engine_sessions: std::collections::BTreeMap::new(),
            last_active_engine: Some(super::super::super::engines::ActiveEngine::Agy),
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: std::collections::BTreeSet::new(),
            linked_roots: std::collections::BTreeSet::new(),
            created_epoch: 100,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            parent_channel: 100,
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
    let _ = ctx_val.clones.archive(archived_id).unwrap();
    {
        let mut ledger = ctx_val.collab_ledger.as_ref().unwrap().lock().unwrap();
        let _ = ledger
            .admit_peer_turn(crate::collab::PeerAdmitRequest {
                surface: &surf,
                msg_id: 7778,
                reply_to: None,
                is_notify: false,
                limits: crate::collab::CollabLimits {
                    max_hops: 5,
                    max_auto_turns: 5,
                },
                sender_actor: Some(archived_id),
                receiver_actor: Some("bot-a"),
                normalized_content_hash: None,
                now_epoch: crate::live_trace::now_epoch_secs(),
                per_chain_auto_turns: true,
            })
            .unwrap();
    }
    let snap2 = handle_desktop_ipc(&ctx_val, DesktopIpcRequest::Status);
    let chains2 = snap2["open_peer_chains"].as_array().unwrap();
    assert_eq!(chains2.len(), 1);
    assert_eq!(chains2[0]["chain_root"], 7777);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn drain_waits_for_in_flight_cancel_restores_and_timeout_auto_undrains() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-drain-test-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ctx = make_ctx(&dir);

    // 1. Idle drain latches draining=true immediately; cancel clears it & bumps catchup gen.
    let r_idle = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: Some(5),
            wait_idle_secs: None,
            cancel: false,
            headless_only: false,
        },
    );
    assert_eq!(r_idle["ok"], true);
    assert_eq!(r_idle["drained"], true);
    assert_eq!(r_idle["draining"], true);
    assert!(ctx.telemetry.is_draining());
    let g0 = ctx.telemetry.resume_catchup_gen();
    let r_cancel = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: None,
            wait_idle_secs: None,
            cancel: true,
            headless_only: false,
        },
    );
    assert_eq!(r_cancel["ok"], true);
    assert_eq!(r_cancel["cancelled"], true);
    assert!(!ctx.telemetry.is_draining());
    assert!(ctx.telemetry.resume_catchup_gen() > g0);

    // 2. Active lane blocks drain until released, then returns drained=true.
    let tel_bg = Arc::clone(&ctx.telemetry);
    let release = std::thread::spawn(move || {
        let _g = tel_bg
            .lanes
            .get("bot-a-solo")
            .map(super::super::super::telemetry::LaneTelemetry::enter_in_flight);
        std::thread::sleep(Duration::from_millis(250));
    });
    std::thread::sleep(Duration::from_millis(50));
    let r_wait = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: Some(5),
            wait_idle_secs: None,
            cancel: false,
            headless_only: false,
        },
    );
    release.join().unwrap();
    assert_eq!(r_wait["ok"], true);
    assert_eq!(r_wait["drained"], true);
    assert!(ctx.telemetry.is_draining());
    let _ = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: None,
            wait_idle_secs: None,
            cancel: true,
            headless_only: false,
        },
    );

    // 3. Timeout while lane stays busy returns drain_timeout and auto-undrains.
    let _held = ctx
        .telemetry
        .lanes
        .get("bot-a-solo")
        .map(super::super::super::telemetry::LaneTelemetry::enter_in_flight);
    let g1 = ctx.telemetry.resume_catchup_gen();
    let r_to = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: Some(1),
            wait_idle_secs: None,
            cancel: false,
            headless_only: false,
        },
    );
    assert_eq!(r_to["ok"], false);
    assert_eq!(r_to["error"], "drain_timeout");
    assert_eq!(r_to["draining"], false);
    assert_eq!(r_to["in_flight_lanes"], json!(["bot-a-solo"]));
    assert!(!ctx.telemetry.is_draining());
    assert!(ctx.telemetry.resume_catchup_gen() > g1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reload_delivery_set_wait_idle_details_and_startup_grace() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-v0112-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let cfg_path = dir.join("daemon.json");
    let lp_uuid = "bbbbbbbb-0000-0000-0000-000000000001";
    let mut doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
        ],
        "routes": [
            {
                "lane_key": "bot-d-solo",
                "channel": 200,
                "bot_actor": "bot-d",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-d"),
                    "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                    "delivery": "pull"
                }
            }
        ],
        "local_peers": [
            {
                "actor_key": "lp-a",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-lp-a"),
                "transcript_path": dir.join(format!("brain/{lp_uuid}/.system_generated/logs/transcript.jsonl")),
                "delivery": "pull"
            },
            {
                "actor_key": "lp-no-uuid",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-lp-nouuid"),
                "delivery": "pull"
            }
        ]
    });
    let write_cfg = |val: &Value| {
        let raw = serde_json::to_vec_pretty(val).unwrap();
        std::fs::write(&cfg_path, &raw).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
    };
    write_cfg(&doc);

    let daemon = Arc::new(super::super::super::check::load_and_compile(&cfg_path).unwrap());
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let clones = Arc::new(super::super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let mut queues = BTreeMap::new();
    for (k, p) in [
        ("bot-d", "q-d"),
        ("lp-a", "q-lp-a"),
        ("lp-no-uuid", "q-lp-nouuid"),
    ] {
        queues.insert(
            k.to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join(p)).unwrap(),
        );
    }
    let hub = Arc::new(DesktopHub::new(queues));
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let ctx = Arc::new(DesktopIpcContext {
        daemon,
        hub: Some(Arc::clone(&hub)),
        telemetry,
        socket_path: dir.join("test.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(super::super::super::turn::ConversationLocks::default()),
        overrides: Arc::new(super::super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        )),
        model_catalog: Arc::new(super::super::super::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(
            super::super::super::peer_bus::ExplicitHandbackTracker::default(),
        ),
        ask_store: Arc::new(super::super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::super::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(
            super::super::super::lifecycle_hooks::LifecycleHookRunner::new(),
        ),
        wakes: Arc::new(super::super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });

    // 1. Startup grace (<10s): requires_waiter is false with startup_grace=true,
    //    yet unreplied_human_turn is still enforced.
    let human_item = DesktopQueueItem {
        seq: 1,
        bot: "bot-d".to_owned(),
        lane_key: "bot-d-solo".to_owned(),
        guild: 3,
        channel: 200,
        channel_alias: Some("solo".to_owned()),
        msg_id: 888,
        reference_id: None,
        sender_id: 1,
        sender_is_bot: false,
        sender_actor: None,
        sender_label: "Owner".to_owned(),
        content: "hi".to_owned(),
        prompt: "hi".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        chain_root: 888,
        hop: 0,
        effective_max_hops: 10,
        one_way_wakeup: false,
        received_epoch: crate::live_trace::now_epoch_secs(),
        trace_channel: 200,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    let _ = hub.enqueue_local_notify(human_item).unwrap();
    let stop_claim = AtomicBool::new(false);
    let _ = hub
        .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &stop_claim)
        .unwrap();

    let g_grace = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(g_grace["startup_grace"], true);
    assert_eq!(g_grace["requires_waiter"], false);
    assert_eq!(g_grace["unreplied_human_turn"]["msg_id"], 888);

    ctx.telemetry
        .advance_uptime_for_test(DESKTOP_GUARD_STARTUP_GRACE_SECS);
    let g_strict = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(g_strict["startup_grace"], false);
    assert_eq!(g_strict["requires_waiter"], true);
    hub.complete_turn_ex("bot-d", Some(888), true, true);

    // 2. Ephemeral delivery set (`all` push skips lp-no-uuid; single pull overrides).
    let ds_all = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::DeliverySet {
            target: "all".to_owned(),
            delivery: "push".to_owned(),
        },
    );
    assert_eq!(ds_all["ok"], true);
    assert_eq!(ds_all["ephemeral"], true);
    assert_eq!(ds_all["skipped_actors"], json!(["lp-no-uuid"]));
    assert!(hub.is_push_actor("bot-d"));
    assert!(hub.is_push_actor("lp-a"));
    let wt_push = collect_sidecar_watch_targets(&ctx);
    assert!(
        wt_push
            .iter()
            .any(|t| t.actor == "bot-d" && t.delivery == "push")
    );
    assert!(
        wt_push
            .iter()
            .any(|t| t.actor == "lp-a" && t.delivery == "push")
    );

    let ds_one = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::DeliverySet {
            target: "bot-d".to_owned(),
            delivery: "pull".to_owned(),
        },
    );
    assert_eq!(ds_one["ok"], true);
    assert!(!hub.is_push_actor("bot-d"));
    assert!(hub.is_push_actor("lp-a"));
    assert_eq!(
        handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DeliverySet {
                target: "lp-no-uuid".to_owned(),
                delivery: "push".to_owned(),
            },
        )["error"],
        "missing_desktop_conversation"
    );
    assert_eq!(
        handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DeliverySet {
                target: "ghost".to_owned(),
                delivery: "pull".to_owned(),
            },
        )["error"],
        "delivery_actor_unknown"
    );

    // 3. Reload: bad config fails closed without disturbing ephemeral state.
    let mut bad = doc.clone();
    bad["version"] = json!(99);
    write_cfg(&bad);
    assert_eq!(
        handle_desktop_ipc(&ctx, DesktopIpcRequest::Reload)["ok"],
        false
    );
    assert!(hub.is_push_actor("lp-a"));

    // Good reload applies declarative routes.delivery + local_peers + detects restart_required
    // and clears ephemeral overrides.
    doc["routes"][0]["runtime"]["delivery"] = json!("push");
    doc["local_peers"][0]["delivery"] = json!("push");
    doc["locale"] = json!("zh-CN");
    write_cfg(&doc);
    let rel = handle_desktop_ipc(&ctx, DesktopIpcRequest::Reload);
    assert_eq!(rel["ok"], true);
    assert_eq!(rel["cleared_ephemeral_count"], 2);
    let rf = rel["reloaded_fields"].as_array().unwrap();
    assert!(rf.iter().any(|v| v == "routes.delivery"));
    assert!(rf.iter().any(|v| v == "local_peers"));
    assert_eq!(rel["restart_required"], json!(["locale"]));
    assert!(hub.is_push_actor("bot-d"));
    assert!(hub.is_push_actor("lp-a"));

    // 4. Zero-freeze drain --wait-idle keeps draining=false on timeout and includes in_flight_details;
    //    then latches draining=true atomically once work finishes.
    let _lane_busy = ctx
        .telemetry
        .lanes
        .get("bot-d-solo")
        .map(super::super::super::telemetry::LaneTelemetry::enter_in_flight);
    let st_snap = handle_desktop_ipc(&ctx, DesktopIpcRequest::Status);
    let details = st_snap["in_flight_details"].as_array().unwrap();
    assert_eq!(details.len(), 1);
    assert_eq!(details[0]["id"], "bot-d-solo");
    assert_eq!(details[0]["kind"], "lane");
    assert_eq!(details[0]["engine"], "desktop_pull");

    let wi_to = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: Some(5),
            wait_idle_secs: Some(1),
            cancel: false,
            headless_only: false,
        },
    );
    assert_eq!(wi_to["ok"], false);
    assert_eq!(wi_to["error"], "drain_wait_idle_timeout");
    assert_eq!(wi_to["draining"], false);
    assert!(!ctx.telemetry.is_draining());
    assert_eq!(wi_to["in_flight_details"].as_array().unwrap().len(), 1);
    drop(_lane_busy);

    let tel_bg = Arc::clone(&ctx.telemetry);
    let releaser = std::thread::spawn(move || {
        let _g = tel_bg
            .lanes
            .get("bot-d-solo")
            .map(super::super::super::telemetry::LaneTelemetry::enter_in_flight);
        std::thread::sleep(Duration::from_millis(200));
    });
    std::thread::sleep(Duration::from_millis(40));
    let wi_ok = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: Some(5),
            wait_idle_secs: Some(5),
            cancel: false,
            headless_only: false,
        },
    );
    releaser.join().unwrap();
    assert_eq!(wi_ok["ok"], true);
    assert_eq!(wi_ok["drained"], true);
    assert_eq!(wi_ok["draining"], true);
    assert!(ctx.telemetry.is_draining());
    let _ = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: None,
            wait_idle_secs: None,
            cancel: true,
            headless_only: false,
        },
    );

    // 4b. When only an external desktop push actor has an in-flight turn,
    //     default drain times out while `--headless-only` latches
    //     immediately and still reports `desktop_in_flight`.
    let desktop_item = DesktopQueueItem {
        seq: 2,
        bot: "bot-d".to_owned(),
        lane_key: "bot-d-solo".to_owned(),
        guild: 3,
        channel: 200,
        channel_alias: Some("solo".to_owned()),
        msg_id: 889,
        reference_id: None,
        sender_id: 1,
        sender_is_bot: false,
        sender_actor: None,
        sender_label: "Owner".to_owned(),
        content: "hi".to_owned(),
        prompt: "hi".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        chain_root: 889,
        hop: 0,
        effective_max_hops: 10,
        one_way_wakeup: false,
        received_epoch: crate::live_trace::now_epoch_secs(),
        trace_channel: 200,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    let _ = hub.enqueue_local_notify(desktop_item).unwrap();
    let watch = collect_sidecar_watch_targets(&ctx);
    let _ = hub.sidecar_poll(
        &watch,
        crate::i18n::Locale::En,
        Duration::from_millis(50),
        Some("0.20.3"),
        &stop_claim,
    );
    assert_eq!(hub.in_flight("bot-d").map(|i| i.msg_id), Some(889));
    let d_block = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: Some(5),
            wait_idle_secs: Some(1),
            cancel: false,
            headless_only: false,
        },
    );
    assert_eq!(d_block["ok"], false);
    assert_eq!(d_block["error"], "drain_wait_idle_timeout");
    assert_eq!(d_block["desktop_in_flight"], json!(["bot-d"]));
    let d_hl = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: Some(5),
            wait_idle_secs: Some(5),
            cancel: false,
            headless_only: true,
        },
    );
    assert_eq!(d_hl["ok"], true);
    assert_eq!(d_hl["drained"], true);
    assert_eq!(d_hl["headless_only"], true);
    assert_eq!(d_hl["desktop_in_flight"], json!(["bot-d"]));
    let sh_resp = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Shutdown {
            grace_secs: Some(99),
        },
    );
    assert_eq!(sh_resp["ok"], true);
    assert_eq!(sh_resp["stopping"], true);
    assert_eq!(sh_resp["draining"], true);
    assert_eq!(sh_resp["grace_secs"], 60);
    assert!(ctx.telemetry.is_shutdown_requested());
    assert_eq!(ctx.telemetry.shutdown_grace_secs(), 60);
    assert!(ctx.telemetry.is_draining());
    let _ = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Drain {
            timeout_secs: None,
            wait_idle_secs: None,
            cancel: true,
            headless_only: false,
        },
    );
    hub.complete_turn_ex("bot-d", Some(889), true, true);

    // 5. CockpitSeen resolves actor key, numeric channel ID, --all, and rejects unknown targets.
    let solo_ch = ctx.daemon.actor_solo_channel("bot-d").unwrap().get();
    let other_ch = 9_800_000_000_000_000u64 + (std::process::id() as u64) * 10 + 1;
    let _ = super::super::super::cockpit::mark_channel_seen_in_global_for_test(solo_ch);
    let _ = super::super::super::cockpit::mark_channel_seen_in_global_for_test(other_ch);
    super::super::super::cockpit::record_recent_completion(
        "bot-d",
        solo_ch,
        Some(101),
        false,
        true,
        Some("bot-d reply"),
    );
    super::super::super::cockpit::record_recent_completion(
        "bot-d",
        other_ch,
        Some(102),
        false,
        true,
        Some("other reply"),
    );
    let r_actor = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CockpitSeen {
            target: Some("bot-d".to_owned()),
            all: false,
        },
    );
    assert_eq!(r_actor["ok"], true);
    assert_eq!(r_actor["channel_id"], solo_ch);
    assert_eq!(r_actor["cleared"], true);
    assert_eq!(
        super::super::super::cockpit::recent_completions_count_for_channel(solo_ch),
        0
    );
    assert_eq!(
        super::super::super::cockpit::recent_completions_count_for_channel(other_ch),
        1
    );
    let r_miss = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CockpitSeen {
            target: Some("no-such-actor".to_owned()),
            all: false,
        },
    );
    assert_eq!(r_miss["ok"], false);
    assert_eq!(r_miss["error"], "cockpit_target_not_found");
    let r_num = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CockpitSeen {
            target: Some(other_ch.to_string()),
            all: false,
        },
    );
    assert_eq!(r_num["ok"], true);
    assert_eq!(r_num["cleared"], true);
    assert_eq!(
        super::super::super::cockpit::recent_completions_count_for_channel(other_ch),
        0
    );
    let r_all = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CockpitSeen {
            target: None,
            all: true,
        },
    );
    assert_eq!(r_all["ok"], true);
    assert_eq!(r_all["all"], true);
    let _ = super::super::super::cockpit::mark_channel_seen_in_global_for_test(solo_ch);
    let _ = super::super::super::cockpit::mark_channel_seen_in_global_for_test(other_ch);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn desktop_clone_spawn_sync_metadata_and_lossless_rotation_end_to_end() {
    use crate::desktop_pull::{SidecarConvState, SidecarWatchTarget};
    use crate::preview::PreviewHttp;
    use std::sync::atomic::Ordering;
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };

    struct MockDiscord;
    impl Middleware for MockDiscord {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let method = req.method().to_string();
            let path = req.uri().path().to_owned();
            if path == "/api/v10/users/@me" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"20","bot":true}"#.to_vec()))?);
            }
            if method == "PUT" && path.contains("/thread-members/") {
                return Ok(Response::builder()
                    .status(204)
                    .body(Body::builder().data(Vec::new()))?);
            }
            if path.ends_with("/threads") {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"99990001"}"#.to_vec()))?);
            }
            if path.ends_with("/messages") {
                return Ok(Response::builder().status(200).body(
                    Body::builder().data(br#"{"id":"99990002","channel_id":"99990001"}"#.to_vec()),
                )?);
            }
            Ok(Response::builder().status(200).body(
                Body::builder()
                    .data(br#"{"id":"99990001","archived":true,"locked":true}"#.to_vec()),
            )?)
        }
    }

    let dir = std::env::temp_dir().join(format!(
        "batonbird-stage3-e2e-{}-{}",
        std::process::id(),
        crate::live_trace::now_epoch_secs()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let lp_old = "aaaaaaaa-1111-2222-3333-444444444444";
    let lp_new = "bbbbbbbb-1111-2222-3333-444444444444";
    let route_new = "cccccccc-1111-2222-3333-444444444444";
    let clone_conv = "dddddddd-1111-2222-3333-444444444444";
    let clone_new = "eeeeeeee-1111-2222-3333-444444444444";
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
        ],
        "routes": [
            {
                "lane_key": "bot-d-solo",
                "channel": 200,
                "bot_actor": "bot-d",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-d"),
                    "conversation": "11111111-2222-3333-4444-555555555555",
                    "delivery": "push"
                }
            }
        ],
        "local_peers": [
            {
                "actor_key": "lp-ops",
                "queue_dir": dir.join("q-lp"),
                "transcript_path": dir.join(format!("brain/{lp_old}/.system_generated/logs/transcript.jsonl")),
                "delivery": "push"
            }
        ]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let mut queues = BTreeMap::new();
    queues.insert(
        "bot-d".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
    );
    queues.insert(
        "lp-ops".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-lp")).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(queues));
    let api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(MockDiscord),
            Id::new(20).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let mut clients = BTreeMap::new();
    clients.insert("bot-d".to_owned(), api);
    let clones = Arc::new(super::super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let overrides = Arc::new(super::super::super::overrides::RuntimeOverridesStore::open(
        &state_dir,
    ));
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
        socket_path: dir.join("s.sock"),
        clients,
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&clones),
        conv_locks: Arc::new(super::super::super::turn::ConversationLocks::default()),
        overrides: Arc::clone(&overrides),
        model_catalog: Arc::new(super::super::super::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(
            super::super::super::peer_bus::ExplicitHandbackTracker::default(),
        ),
        ask_store: Arc::new(super::super::super::ask::AskStore::open(&state_dir).unwrap()),
        session_pool: Arc::new(super::super::super::session_pool::EngineSessionPool::default()),
        lifecycle_runner: Arc::new(
            super::super::super::lifecycle_hooks::LifecycleHookRunner::new(),
        ),
        wakes: Arc::new(super::super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });

    // 1. Offline sidecar fails closed before spawning any desktop clone.
    let offline = super::super::super::clone::handle_clone_spawn(
        &ctx, "bot-d", "Desk", "agy", None, None, None, None, true, None, false, None, "brief",
    );
    assert_eq!(offline["error"], "sidecar_offline");

    // 2. Fake sidecar responder loop handling Get / Create / Update / Metadata.
    let recorded_ops: Arc<std::sync::Mutex<Vec<Value>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let rec_bg = Arc::clone(&recorded_ops);
    let hub_bg = Arc::clone(&hub);
    let stop_sc = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop_sc);
    let create_seq = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let sc_thread = std::thread::spawn(move || {
        let new_ids = [clone_conv, route_new, clone_new, lp_new];
        while !stop_bg.load(Ordering::Acquire) {
            let p = hub_bg.sidecar_poll(
                &[] as &[SidecarWatchTarget],
                crate::i18n::Locale::En,
                Duration::from_millis(50),
                Some("0.12.0"),
                &stop_bg,
            );
            for job in p["commands"].as_array().into_iter().flatten() {
                let cmd_id = job["cmd_id"].as_u64().unwrap();
                let cmd = &job["command"];
                rec_bg.lock().unwrap().push(cmd.clone());
                let op = cmd["op"].as_str().unwrap_or("");
                let payload = match op {
                    "get_conversation" => json!({
                        "conversation_id": cmd["conversation_id"],
                        "project_id": "proj-x",
                        "environment_id": "env-x",
                        "title": "Existing Title",
                        "run_state": "RUN_STATE_IDLE"
                    }),
                    "create_conversation" => {
                        let idx = create_seq.fetch_add(1, Ordering::AcqRel);
                        let id = new_ids[idx % new_ids.len()];
                        json!({
                            "conversation_id": id,
                            "project_id": cmd["project_id"],
                            "title": cmd["title"],
                            "run_state": "RUN_STATE_RUNNING"
                        })
                    }
                    "update_conversation" => json!({
                        "conversation_id": cmd["conversation_id"],
                        "title": cmd["title"],
                        "archived": cmd["archived"].as_bool().unwrap_or(false)
                    }),
                    "get_conversation_metadata" => json!({
                        "conversation_id": cmd["conversation_id"],
                        "workspace_uris": ["file:///ws"],
                        "root_conversation_id": cmd["conversation_id"]
                    }),
                    _ => json!({}),
                };
                hub_bg.complete_sidecar_command(cmd_id, true, None, Some(payload));
            }
        }
    });
    // Wait for first poll to mark sidecar healthy.
    while !hub.is_sidecar_healthy() {
        std::thread::sleep(Duration::from_millis(10));
    }

    // 3. Desktop clone spawn inherits project_id + environment_id and sets push delivery.
    let spawned = super::super::super::clone::handle_clone_spawn(
        &ctx,
        "bot-d",
        "Desk Worker",
        "agy",
        Some("flash_lite"),
        None,
        None,
        None,
        true,
        None,
        true,
        Some("all"),
        "Run triage",
    );
    assert_eq!(spawned["ok"], true, "spawned={spawned}");
    assert_eq!(spawned["mode"], "desktop_push");
    assert_eq!(spawned["conversation_id"], clone_conv);
    assert_eq!(spawned["project_id"], "proj-x");
    let cid = spawned["clone"]["clone_id"].as_str().unwrap().to_owned();
    let wt = collect_sidecar_watch_targets(&ctx);
    assert!(
        wt.iter()
            .any(|t| { t.actor == cid && t.conversation_id == clone_conv && t.delivery == "push" })
    );

    // 4. sidecar metadata returns conversation + metadata.
    let meta = handle_sidecar_metadata(&ctx, "bot-d");
    assert_eq!(meta["ok"], true);
    assert_eq!(meta["conversation"]["project_id"], "proj-x");
    assert_eq!(meta["metadata"]["workspace_uris"], json!(["file:///ws"]));

    // 5. Authoritative RUN_STATE_RUNNING blocks rotation fail-closed.
    hub.sidecar_report_states(vec![SidecarConvState {
        actor: "bot-d".to_owned(),
        conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
        run_state: "RUN_STATE_RUNNING".to_owned(),
        reachable: true,
        update_time: None,
    }]);
    assert_eq!(
        handle_session_rotate(&ctx, "bot-d", None, None, None, None, false)["error"],
        "session_busy"
    );
    hub.sidecar_report_states(vec![SidecarConvState {
        actor: "bot-d".to_owned(),
        conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
        run_state: "RUN_STATE_IDLE".to_owned(),
        reachable: true,
        update_time: None,
    }]);

    // 6. Lossless desktop rotation for route, desktop clone, and local_peer.
    let rot_route = handle_session_rotate(
        &ctx,
        "bot-d",
        None,
        Some("flash"),
        Some("Fresh Bot D"),
        Some("Carry context forward"),
        true,
    );
    assert_eq!(rot_route["ok"], true, "rot_route={rot_route}");
    assert_eq!(rot_route["kind"], "desktop_route");
    assert_eq!(rot_route["new_session_id"], route_new);
    assert_eq!(rot_route["old_conversation_archived"], true);
    assert_eq!(
        handle_desktop_guard(&ctx, route_new, false)["actor"],
        "bot-d"
    );

    let rot_clone = handle_session_rotate(&ctx, &cid, None, None, None, None, false);
    assert_eq!(rot_clone["ok"], true, "rot_clone={rot_clone}");
    assert_eq!(rot_clone["kind"], "desktop_clone");
    assert_eq!(rot_clone["new_session_id"], clone_new);
    assert_eq!(
        clones.get(&cid).unwrap().desktop_conversation.as_deref(),
        Some(clone_new)
    );

    let rot_lp = handle_session_rotate(&ctx, "lp-ops", None, None, None, Some("LP handoff"), true);
    assert_eq!(rot_lp["ok"], true, "rot_lp={rot_lp}");
    assert_eq!(rot_lp["kind"], "desktop_local_peer");
    assert_eq!(rot_lp["new_session_id"], lp_new);
    assert_eq!(handle_desktop_guard(&ctx, lp_new, false)["actor"], "lp-ops");

    // 7. Rename / archive / revive trigger async UpdateConversation annotations.
    let rn = super::super::super::clone::handle_clone_rename(&ctx, &cid, "Desk Renamed");
    assert_eq!(rn["ok"], true);
    let ar = super::super::super::clone::handle_clone_archive(&ctx, &cid, Some("Done"));
    assert_eq!(ar["ok"], true);
    let rv = super::super::super::clone::handle_clone_revive(&ctx, &cid);
    assert_eq!(rv["ok"], true);

    let wait_deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < wait_deadline {
        let ops = recorded_ops.lock().unwrap();
        let has_rename = ops
            .iter()
            .any(|o| o["op"] == "update_conversation" && o["title"] == "Desk Renamed");
        let has_arch = ops.iter().any(|o| {
            o["op"] == "update_conversation"
                && o["conversation_id"] == clone_new
                && o["archived"] == true
        });
        let has_unarch = ops.iter().any(|o| {
            o["op"] == "update_conversation"
                && o["conversation_id"] == clone_new
                && o["archived"] == false
        });
        if has_rename && has_arch && has_unarch {
            break;
        }
        drop(ops);
        std::thread::sleep(Duration::from_millis(20));
    }
    let ops = recorded_ops.lock().unwrap();
    assert!(ops.iter().any(|o| {
        o["op"] == "create_conversation"
            && o["prompt"]
                .as_str()
                .is_some_and(|p| p.contains(super::super::super::sidecar::BOOTSTRAP_PROMPT_MARKER))
            && o["environment_id"] == "env-x"
    }));
    assert!(
        ops.iter()
            .any(|o| { o["op"] == "update_conversation" && o["title"] == "Desk Renamed" })
    );
    assert!(ops.iter().any(|o| {
        o["op"] == "update_conversation"
            && o["conversation_id"] == clone_new
            && o["archived"] == true
    }));
    assert!(ops.iter().any(|o| {
        o["op"] == "update_conversation"
            && o["conversation_id"] == clone_new
            && o["archived"] == false
    }));
    drop(ops);

    stop_sc.store(true, Ordering::Release);
    hub.notify_sidecar();
    sc_thread.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn collect_in_flight_details_picks_newest_trace_entry_when_duplicates_exist() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-newest-trace-{}-{}",
        std::process::id(),
        crate::live_trace::now_epoch_secs()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": &state_dir,
        "bots": [
            {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
        ],
        "routes": [
            {
                "lane_key": "bot-d-solo",
                "channel": 200,
                "bot_actor": "bot-d",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-d"),
                    "conversation": "11111111-2222-3333-4444-555555555555",
                    "delivery": "push"
                }
            }
        ]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let mut q = crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap();
    q.enqueue(crate::desktop_pull::DesktopQueueItem {
        seq: 0,
        bot: "bot-d".to_owned(),
        lane_key: "bot-d-solo".to_owned(),
        guild: 3,
        channel: 200,
        channel_alias: None,
        msg_id: 9001,
        reference_id: None,
        sender_id: 1,
        sender_is_bot: false,
        sender_actor: None,
        sender_label: "owner".to_owned(),
        content: "hi".to_owned(),
        prompt: "hi".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        chain_root: 9001,
        hop: 0,
        effective_max_hops: 5,
        one_way_wakeup: false,
        received_epoch: 1_800_000_050,
        trace_channel: 200,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    })
    .unwrap();
    let _ = q.claim_next_push_with_policy("bot-d", true).unwrap();
    let mut queues = BTreeMap::new();
    queues.insert("bot-d".to_owned(), q);
    let hub = Arc::new(DesktopHub::new(queues));

    let reg = Arc::new(
        super::super::super::trace_observer::ActiveTraceRegistry::open(&state_dir).unwrap(),
    );
    let _trace_reg_guard =
        super::super::super::trace_observer::install_global_registry_for_test(Arc::clone(&reg));
    reg.register(super::super::super::trace_observer::ActiveTraceEntry {
        channel_id: 200,
        card_msg_id: 1001,
        actor_key: "bot-d".to_owned(),
        runtime_kind: super::super::super::trace_observer::TraceRuntimeKind::Desktop,
        started_epoch: 1_800_000_010,
        is_v2: true,
        header_note: Some("stale zombie header".to_owned()),
    });
    reg.register(super::super::super::trace_observer::ActiveTraceEntry {
        channel_id: 200,
        card_msg_id: 2002,
        actor_key: "bot-d".to_owned(),
        runtime_kind: super::super::super::trace_observer::TraceRuntimeKind::Desktop,
        started_epoch: 1_800_000_060,
        is_v2: true,
        header_note: Some("latest active header".to_owned()),
    });

    let clones = Arc::new(super::super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let overrides = Arc::new(super::super::super::overrides::RuntimeOverridesStore::open(
        &state_dir,
    ));
    let ctx = DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(hub),
        telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
        socket_path: dir.join("s.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(super::super::super::turn::ConversationLocks::default()),
        overrides,
        model_catalog: Arc::new(super::super::super::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(
            super::super::super::peer_bus::ExplicitHandbackTracker::default(),
        ),
        ask_store: Arc::new(super::super::super::ask::AskStore::open(&state_dir).unwrap()),
        session_pool: Arc::new(super::super::super::session_pool::EngineSessionPool::default()),
        lifecycle_runner: Arc::new(
            super::super::super::lifecycle_hooks::LifecycleHookRunner::new(),
        ),
        wakes: Arc::new(super::super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    };

    let details = collect_in_flight_details(&ctx);
    let desk = details
        .iter()
        .find(|d| d["kind"] == "desktop")
        .expect("desktop in_flight");
    assert_eq!(desk["current_step"], "latest active header");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn status_includes_top_level_version_and_handoff_export_respects_filters_and_restrictions() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-status-ver-handoff-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let codex_home = dir.join("codex");
    let day_dir = codex_home.join("sessions/2026/12/29");
    std::fs::create_dir_all(&day_dir).unwrap();
    let rollout = day_dir.join("rollout-2026-12-29T10-00-00-sess-exp-1.jsonl");
    let lines = [
        r#"{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"type":"text","text":"Check ticket BR111"}]}}}"#,
        r#"{"type":"event_msg","payload":{"type":"task_complete","last_agent_message":"Ticket BR111 done."}}"#,
        r#"{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"type":"text","text":"Check ticket BR222"}]}}}"#,
        r#"{"type":"event_msg","payload":{"type":"task_complete","last_agent_message":"Ticket BR222 done."}}"#,
    ];
    std::fs::write(&rollout, lines.join("\n")).unwrap();

    let daemon = Arc::new(
        crate::daemon_config::ValidatedDaemon::compile(
            crate::daemon_config::DaemonConfig::from_json_bytes(
                &serde_json::to_vec(&json!({
                    "version": 1,
                    "guild": 10,
                    "owner": 20,
                    "state_dir": state_dir,
                    "bots": [{"actor_key": "ops", "bot": 30, "keychain_service": "s", "keychain_account": "a"}],
                    "routes": [{
                        "lane_key": "ops-solo",
                        "bot_actor": "ops",
                        "channel": 40,
                        "surface": {"kind": "private_solo"},
                        "runtime": {
                            "kind": "codex",
                            "cwd": dir,
                            "executable": crate::platform::paths::test_dummy_executable(),
                            "codex_home": codex_home,
                            "session_id": "sess-exp-1",
                            "model": "gpt-5.4",
                            "effort": "medium"
                        }
                    }]
                }))
                .unwrap(),
            )
            .unwrap(),
        )
        .unwrap(),
    );
    let clones = Arc::new(super::super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    clones
        .insert(super::super::super::clone::CloneRecord {
            clone_id: "c-restricted".to_owned(),
            owner_bot: "ops".to_owned(),
            parent_channel: 40,
            thread_id: 50,
            name: "Restricted".to_owned(),
            engine: super::super::super::engines::ActiveEngine::Codex,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "family_restricted".to_owned(),
            status: super::super::super::clone::CloneStatus::Active,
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
            watermark: 50,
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
    let overrides = Arc::new(super::super::super::overrides::RuntimeOverridesStore::open(
        &state_dir,
    ));
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: None,
        telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
        socket_path: dir.join("s.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(super::super::super::turn::ConversationLocks::default()),
        overrides,
        model_catalog: Arc::new(super::super::super::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(
            super::super::super::peer_bus::ExplicitHandbackTracker::default(),
        ),
        ask_store: Arc::new(super::super::super::ask::AskStore::open(&state_dir).unwrap()),
        session_pool: Arc::new(super::super::super::session_pool::EngineSessionPool::default()),
        lifecycle_runner: Arc::new(
            super::super::super::lifecycle_hooks::LifecycleHookRunner::new(),
        ),
        wakes: Arc::new(super::super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });

    let status = handle_desktop_ipc(&ctx, DesktopIpcRequest::Status);
    assert_eq!(status["version"], env!("CARGO_PKG_VERSION"));

    let exp = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::HandoffExport {
            target: "ops".to_owned(),
            engine: Some("codex".to_owned()),
            search: Some("BR222".to_owned()),
            last: Some(5),
        },
    );
    assert_eq!(exp["ok"], true);
    assert_eq!(exp["total_matched"], 1);
    assert!(
        exp["markdown"]
            .as_str()
            .unwrap()
            .contains("Ticket BR222 done.")
    );

    let denied = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::HandoffExport {
            target: "c-restricted".to_owned(),
            engine: None,
            search: None,
            last: None,
        },
    );
    assert_eq!(denied["ok"], false);
    assert_eq!(denied["error"], "handoff_export_forbidden");
    let _ = std::fs::remove_dir_all(&dir);
}
