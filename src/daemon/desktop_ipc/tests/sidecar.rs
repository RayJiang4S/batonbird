use super::super::super::telemetry::DaemonTelemetry;
use super::super::DesktopIpcContext;
use super::super::dispatch::handle_desktop_ipc;
use super::super::rotate::handle_session_rotate;
use super::super::sidecar::DESKTOP_GUARD_STARTUP_GRACE_SECS;
use super::super::sidecar::collect_sidecar_watch_targets;
use super::super::sidecar::resolve_desktop_as_user_model;
use super::make_ctx;
use crate::daemon_config::DaemonConfig;
use crate::daemon_config::ValidatedDaemon;
use crate::desktop_pull::DesktopHub;
use crate::desktop_pull::DesktopIpcRequest;
use crate::desktop_pull::DesktopQueueItem;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

#[test]
fn desktop_guard_checks_routes_clones_waiters_drain_and_unreplied_once() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-guard-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut queues = BTreeMap::new();
    queues.insert(
        "bot-d".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
    );
    queues.insert(
        "dyn-clone".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-c")).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(queues));
    let mut ctx_val = make_ctx(&dir);
    {
        let ctx = Arc::get_mut(&mut ctx_val).unwrap();
        ctx.hub = Some(Arc::clone(&hub));
        ctx.clones
            .insert(super::super::super::clone::CloneRecord {
                clone_id: "clone-dyn".to_owned(),
                owner_bot: "bot-d".to_owned(),
                parent_channel: 200,
                thread_id: 3001,
                name: "Dynamic Desktop Clone".to_owned(),
                engine: super::super::super::engines::ActiveEngine::Agy,
                model: None,
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
                status: super::super::super::clone::CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: std::collections::BTreeSet::new(),
                linked_roots: std::collections::BTreeSet::new(),
                created_epoch: 1,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: Some("dyn-clone".to_owned()),
                desktop_conversation: Some("cccccccc-dddd-eeee-ffff-000000000001".to_owned()),
                desktop_transcript_path: None,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();
    }

    // 1. Unmanaged UUID -> managed: false.
    let r_un = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "99999999-9999-9999-9999-999999999999".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(r_un["ok"], true);
    assert_eq!(r_un["managed"], false);

    // 2. Managed route missing waiter -> has_waiter: false.
    let r_route = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(r_route["managed"], true);
    assert_eq!(r_route["actor"], "bot-d");
    assert_eq!(r_route["is_clone"], false);
    assert_eq!(r_route["requires_waiter"], true);
    assert_eq!(r_route["has_waiter"], false);

    // 3. Managed desktop clone missing waiter -> is_clone: true, has_waiter: false.
    let r_clone = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "CCCCCCCC-DDDD-EEEE-FFFF-000000000001".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(r_clone["managed"], true);
    assert_eq!(r_clone["actor"], "dyn-clone");
    assert_eq!(r_clone["is_clone"], true);
    assert_eq!(r_clone["has_waiter"], false);

    // 4. Active waiter thread -> has_waiter: true.
    let hub_w = Arc::clone(&hub);
    let stop_w = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop_w);
    let th = std::thread::spawn(move || {
        let _ = hub_w.wait_for_next("bot-d", true, Some(Duration::from_secs(2)), &stop_bg);
    });
    std::thread::sleep(Duration::from_millis(80));
    let r_wait = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(r_wait["has_waiter"], true);
    stop_w.store(true, std::sync::atomic::Ordering::Release);
    hub.shutdown_waiters();
    let _ = th.join();

    // 5. Draining daemon surfaces draining: true.
    hub.set_draining(true);
    let r_drain = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(r_drain["draining"], true);
    hub.set_draining(false);

    // 6. Claimed human turn: pending async suppresses without consuming; first non-async notifies once; second is null.
    let human_item = DesktopQueueItem {
        seq: 1,
        bot: "bot-d".to_owned(),
        lane_key: "bot-d-solo".to_owned(),
        guild: 3,
        channel: 200,
        channel_alias: Some("solo".to_owned()),
        msg_id: 555,
        reference_id: None,
        sender_id: 1,
        sender_is_bot: false,
        sender_actor: None,
        sender_label: "Owner".to_owned(),
        content: "hello".to_owned(),
        prompt: "hello".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        chain_root: 555,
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
    let claimed = hub
        .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &stop_claim)
        .unwrap();
    assert_eq!(claimed["ok"], true);

    let r_async = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            has_pending_async: true,
        },
    );
    assert!(r_async["unreplied_human_turn"].is_null());

    let r_first = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(r_first["unreplied_human_turn"]["msg_id"], 555);
    assert_eq!(r_first["unreplied_human_turn"]["channel"], 200);

    let r_second = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            has_pending_async: false,
        },
    );
    assert!(r_second["unreplied_human_turn"].is_null());

    // Clear removes entry cleanly too.
    hub.clear_unreplied_human_turn("bot-d", Some(200), Some(555));
    let st_after = hub.inspect_desktop_guard("bot-d", false, crate::live_trace::now_epoch_secs());
    assert!(st_after.unreplied_human_turn.is_none());

    // 7. Switching clone to Push turns off requires_waiter & exits legacy wait cleanly.
    let sw = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::CloneDesktopDelivery {
            clone_id: "clone-dyn".to_owned(),
            delivery: "push".to_owned(),
        },
    );
    assert_eq!(sw["ok"], true);
    assert_eq!(sw["desktop_delivery"], "push");
    let _ = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::SidecarPoll {
            timeout_secs: Some(1),
            version: Some("0.11.0".to_owned()),
        },
    );
    let w_push = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::Wait {
            bot: "dyn-clone".to_owned(),
            replace: true,
            timeout_secs: Some(1),
        },
    );
    assert_eq!(w_push["ok"], true);
    assert_eq!(w_push["mode"], "desktop_push");
    let r_push_guard = handle_desktop_ipc(
        &ctx_val,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: "cccccccc-dddd-eeee-ffff-000000000001".to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(r_push_guard["requires_waiter"], false);
    assert_eq!(r_push_guard["delivery"], "push");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn local_peers_push_watch_targets_guard_and_clone_push_actor_lifecycle() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-lp-push-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let lp_push_id = "dddddddd-0000-0000-0000-000000000001";
    let lp_pull_id = "dddddddd-0000-0000-0000-000000000002";
    let lp_clone_id = "dddddddd-0000-0000-0000-000000000003";
    let dyn_clone_id = "eeeeeeee-0000-0000-0000-000000000004";
    let lp_keep_push_id = "dddddddd-0000-0000-0000-000000000005";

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
                    "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                }
            }
        ],
        "local_peers": [
            {
                "actor_key": "lp-push",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-lp-push"),
                "transcript_path": dir.join(format!("brain/{lp_push_id}/.system_generated/logs/transcript.jsonl")),
                "delivery": "push"
            },
            {
                "actor_key": "lp-pull",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-lp-pull"),
                "transcript_path": dir.join(format!("brain/{lp_pull_id}/.system_generated/logs/transcript.jsonl")),
                "delivery": "pull"
            },
            {
                "actor_key": "lp-for-clone",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-lp-clone"),
                "transcript_path": dir.join(format!("brain/{lp_clone_id}/.system_generated/logs/transcript.jsonl")),
                "delivery": "pull"
            },
            {
                "actor_key": "lp-keep-push",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-lp-keep"),
                "transcript_path": dir.join(format!("brain/{lp_keep_push_id}/.system_generated/logs/transcript.jsonl")),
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
    let clones = Arc::new(super::super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let mut queues = BTreeMap::new();
    for (k, p) in [
        ("bot-d", "q-d"),
        ("lp-push", "q-lp-push"),
        ("lp-pull", "q-lp-pull"),
        ("lp-for-clone", "q-lp-clone"),
        ("lp-keep-push", "q-lp-keep"),
        ("dyn-push", "q-dyn-push"),
    ] {
        queues.insert(
            k.to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join(p)).unwrap(),
        );
    }
    let hub = Arc::new(DesktopHub::new(queues));
    hub.set_push_actor("lp-push", true);
    hub.set_push_actor("lp-keep-push", true);
    hub.set_push_actor("dyn-push", true);

    let lp_telemetry = Arc::new(DaemonTelemetry::new(
        &ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    ));
    lp_telemetry.advance_uptime_for_test(DESKTOP_GUARD_STARTUP_GRACE_SECS);
    let ctx = Arc::new(DesktopIpcContext {
        daemon,
        hub: Some(Arc::clone(&hub)),
        telemetry: lp_telemetry,
        socket_path: dir.join("test.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&clones),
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

    let base_clone = |clone_id: &str,
                      thread_id: u64,
                      actor: &str,
                      conv: Option<&str>,
                      delivery: crate::daemon_config::DesktopDeliveryMode| {
        super::super::super::clone::CloneRecord {
            clone_id: clone_id.to_owned(),
            owner_bot: "bot-d".to_owned(),
            parent_channel: 200,
            thread_id,
            name: clone_id.to_owned(),
            engine: super::super::super::engines::ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status: super::super::super::clone::CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: std::collections::BTreeSet::new(),
            linked_roots: std::collections::BTreeSet::new(),
            created_epoch: 1,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: Some(actor.to_owned()),
            desktop_conversation: conv.map(str::to_owned),
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
            desktop_delivery: delivery,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        }
    };

    ctx.clones
        .insert(base_clone(
            "clone-inherit",
            4001,
            "lp-for-clone",
            None,
            crate::daemon_config::DesktopDeliveryMode::Pull,
        ))
        .unwrap();
    ctx.clones
        .insert(base_clone(
            "clone-dyn-push",
            4002,
            "dyn-push",
            Some(dyn_clone_id),
            crate::daemon_config::DesktopDeliveryMode::Push,
        ))
        .unwrap();
    ctx.clones
        .insert(base_clone(
            "clone-keep-push",
            4003,
            "lp-keep-push",
            None,
            crate::daemon_config::DesktopDeliveryMode::Pull,
        ))
        .unwrap();

    // 1. Enqueue item for lp-push and poll via SidecarPoll -> claimed + watch_targets include both local_peers.
    let lp_item = DesktopQueueItem {
        seq: 1,
        bot: "lp-push".to_owned(),
        lane_key: "local-lp-push".to_owned(),
        guild: 0,
        channel: 0,
        channel_alias: Some("local_peer".to_owned()),
        msg_id: 901,
        reference_id: None,
        sender_id: 0,
        sender_is_bot: true,
        sender_actor: Some("bot-d".to_owned()),
        sender_label: "bot-d".to_owned(),
        content: "ping".to_owned(),
        prompt: "ping".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        chain_root: 901,
        hop: 1,
        effective_max_hops: 10,
        one_way_wakeup: true,
        received_epoch: crate::live_trace::now_epoch_secs(),
        trace_channel: 0,
        trace_card_id: None,
        offline_notified: true,
        ping_owner_on_reply: false,
    };
    let _ = hub.enqueue_local_notify(lp_item).unwrap();
    let poll = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::SidecarPoll {
            timeout_secs: Some(1),
            version: Some(super::super::super::VERSION.to_owned()),
        },
    );
    assert_eq!(poll["ok"], true);
    let items = poll["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["actor"], "lp-push");
    assert_eq!(items[0]["conversation_id"], lp_push_id);

    let wt = poll["watch_targets"].as_array().unwrap();
    assert!(wt.iter().any(|t| {
        t["actor"] == "lp-push" && t["conversation_id"] == lp_push_id && t["delivery"] == "push"
    }));
    assert!(wt.iter().any(|t| {
        t["actor"] == "lp-pull" && t["conversation_id"] == lp_pull_id && t["delivery"] == "pull"
    }));
    assert!(wt.iter().any(|t| {
        t["actor"] == "lp-keep-push"
            && t["conversation_id"] == lp_keep_push_id
            && t["delivery"] == "push"
    }));

    // Legacy wait on push local_peer exits cleanly with desktop_push.
    let w_lp = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Wait {
            bot: "lp-push".to_owned(),
            replace: true,
            timeout_secs: Some(1),
        },
    );
    assert_eq!(w_lp["ok"], true);
    assert_eq!(w_lp["mode"], "desktop_push");

    // DesktopGuard recognizes push and pull local_peers by transcript_path UUID.
    let g_push = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: lp_push_id.to_ascii_uppercase(),
            has_pending_async: false,
        },
    );
    assert_eq!(g_push["managed"], true);
    assert_eq!(g_push["actor"], "lp-push");
    assert_eq!(g_push["is_clone"], false);
    assert_eq!(g_push["delivery"], "push");
    assert_eq!(g_push["requires_waiter"], false);

    let g_pull = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: lp_pull_id.to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(g_pull["managed"], true);
    assert_eq!(g_pull["actor"], "lp-pull");
    assert_eq!(g_pull["is_clone"], false);
    assert_eq!(g_pull["delivery"], "pull");
    assert_eq!(g_pull["requires_waiter"], true);

    // 2. Clone bound to local_peer with desktop_conversation: None inherits UUID and toggles to push.
    let toggle = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CloneDesktopDelivery {
            clone_id: "clone-inherit".to_owned(),
            delivery: "push".to_owned(),
        },
    );
    assert_eq!(toggle["ok"], true);
    assert_eq!(toggle["desktop_delivery"], "push");
    assert!(hub.is_push_actor("lp-for-clone"));
    let wt_after_toggle = collect_sidecar_watch_targets(&ctx);
    assert!(wt_after_toggle.iter().any(|t| {
        t.actor == "lp-for-clone" && t.conversation_id == lp_clone_id && t.delivery == "push"
    }));

    // 3. Archiving dynamic push clone removes it from push_actors & watch_targets; revive restores both.
    let arch = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CloneArchive {
            clone_id: "clone-dyn-push".to_owned(),
            summary: None,
        },
    );
    assert_eq!(arch["ok"], true);
    assert!(!hub.is_push_actor("dyn-push"));
    assert!(
        !collect_sidecar_watch_targets(&ctx)
            .iter()
            .any(|t| t.actor == "dyn-push")
    );

    let rev = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CloneRevive {
            clone_id: "clone-dyn-push".to_owned(),
        },
    );
    assert_eq!(rev["ok"], true);
    assert!(hub.is_push_actor("dyn-push"));
    assert!(
        collect_sidecar_watch_targets(&ctx)
            .iter()
            .any(|t| t.actor == "dyn-push" && t.delivery == "push")
    );

    // 4. Native thread lock removes dynamic push clone from push_actors; native unlock restores it.
    let dec_lock = super::super::super::clone::handle_thread_update_sync(
        &ctx,
        "bot-d",
        &super::super::super::clone::ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 4002,
            archived: true,
            locked: true,
            name: Some("clone-dyn-push".to_owned()),
        },
        std::time::Instant::now(),
    );
    assert_eq!(
        dec_lock,
        super::super::super::clone::ThreadSyncDecision::SyncedArchive
    );
    assert!(!hub.is_push_actor("dyn-push"));

    let dec_unlock = super::super::super::clone::handle_thread_update_sync(
        &ctx,
        "bot-d",
        &super::super::super::clone::ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 4002,
            archived: false,
            locked: false,
            name: Some("✅ clone-dyn-push".to_owned()),
        },
        std::time::Instant::now(),
    );
    assert_eq!(
        dec_unlock,
        super::super::super::clone::ThreadSyncDecision::SyncedRevive
    );
    assert!(hub.is_push_actor("dyn-push"));

    // 5. Archiving a clone bound to a push local_peer preserves that local_peer in push_actors.
    let arch_keep = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::CloneArchive {
            clone_id: "clone-keep-push".to_owned(),
            summary: None,
        },
    );
    assert_eq!(arch_keep["ok"], true);
    assert!(hub.is_push_actor("lp-keep-push"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn auto_reply_mode_sets_as_user_human_target_and_suppresses_desktop_guard_prompt() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-v0130-ipc-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let conv_id = "cccccccc-0000-0000-0000-000000000001";
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
        ],
        "local_peers": [{
            "actor_key": "perf-auto",
            "trust_domain": "personal",
            "queue_dir": dir.join("q-perf"),
            "conversation": conv_id,
            "delivery": "push",
            "desktop_reply_mode": "auto"
        }],
        "routes": [{
            "lane_key": "bot-d-solo",
            "channel": 200,
            "bot_actor": "bot-d",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": dir.join("q-d"),
                "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                "delivery": "push",
                "desktop_reply_mode": "manual"
            }
        }]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let mut queues = BTreeMap::new();
    queues.insert(
        "bot-d".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
    );
    queues.insert(
        "perf-auto".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-perf")).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(queues));
    hub.set_push_actor("perf-auto", true);
    let clones = Arc::new(
        super::super::super::clone::CloneRegistry::open(&daemon.config.state_dir).unwrap(),
    );
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::new(super::super::super::telemetry::DaemonTelemetry::new(
            &daemon,
        )),
        socket_path: dir.join("desktop.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(super::super::super::turn::ConversationLocks::default()),
        overrides: Arc::new(super::super::super::overrides::RuntimeOverridesStore::open(
            &daemon.config.state_dir,
        )),
        model_catalog: Arc::new(
            super::super::super::model_catalog::ModelCatalogStore::from_daemon(&daemon),
        ),
        explicit_handbacks: Arc::new(
            super::super::super::peer_bus::ExplicitHandbackTracker::default(),
        ),
        ask_store: Arc::new(
            super::super::super::ask::AskStore::open(&daemon.config.state_dir).unwrap(),
        ),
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

    let wt = collect_sidecar_watch_targets(&ctx);
    assert!(
        wt.iter()
            .any(|t| { t.actor == "perf-auto" && t.delivery == "push" && t.as_user_human })
    );
    assert!(
        wt.iter()
            .any(|t| { t.actor == "bot-d" && t.delivery == "push" && !t.as_user_human })
    );

    // Enqueue + ACK human message so unreplied_human_turn is recorded inside hub.
    let item = crate::desktop_pull::DesktopQueueItem {
        seq: 1,
        bot: "perf-auto".to_owned(),
        lane_key: "local-perf-auto".to_owned(),
        guild: 3,
        channel: 200,
        channel_alias: None,
        msg_id: 9501,
        reference_id: None,
        sender_id: 1,
        sender_is_bot: false,
        sender_actor: None,
        sender_label: "Owner".to_owned(),
        content: "hi".to_owned(),
        prompt: "hi".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        chain_root: 9501,
        hop: 0,
        effective_max_hops: 10,
        one_way_wakeup: false,
        received_epoch: crate::live_trace::now_epoch_secs(),
        trace_channel: 200,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    let _ = hub.enqueue_local_notify(item).unwrap();
    let _ = hub.sidecar_poll(
        &wt,
        crate::i18n::Locale::ZhCn,
        Duration::from_millis(0),
        Some("0.13.0"),
        &AtomicBool::new(false),
    );
    assert_eq!(hub.sidecar_ack("perf-auto", 9501, true, None)["ok"], true);

    let guard = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::DesktopGuard {
            conversation_id: conv_id.to_owned(),
            has_pending_async: false,
        },
    );
    assert_eq!(guard["ok"], true);
    assert_eq!(guard["desktop_reply_mode"], "auto");
    assert!(guard["unreplied_human_turn"].is_null());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn collect_sidecar_watch_targets_and_rotate_resolve_desktop_model_priority() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-ipc-desktop-model-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let c_route = "aaaaaaaa-bbbb-cccc-dddd-000000000001";
    let c_lp = "aaaaaaaa-bbbb-cccc-dddd-000000000002";
    let c_unres = "aaaaaaaa-bbbb-cccc-dddd-000000000003";
    let c_clone = "aaaaaaaa-bbbb-cccc-dddd-000000000004";
    let tp_route_logs = dir
        .join("brain")
        .join(c_route)
        .join(".system_generated/logs");
    let tp_lp_logs = dir.join("brain").join(c_lp).join(".system_generated/logs");
    let ann_dir = dir.join("annotations");
    std::fs::create_dir_all(&tp_route_logs).unwrap();
    std::fs::create_dir_all(&tp_lp_logs).unwrap();
    std::fs::create_dir_all(&ann_dir).unwrap();
    let tp_route = tp_route_logs.join("transcript.jsonl");
    let tp_lp = tp_lp_logs.join("transcript.jsonl");
    std::fs::write(
        &tp_route,
        concat!(
            r#"{"type":"USER_INPUT","created_at":"2026-12-30T01:00:00Z","content":"<USER_REQUEST>hi</USER_REQUEST>"}"#,
            "\n",
            r#"{"type":"PLANNER_RESPONSE","created_at":"2026-12-30T01:00:05Z","model":"gemini-4-hydrogen-tiered-xhigh","tool_calls":[]}"#,
            "\n",
        ),
    )
    .unwrap();
    std::fs::write(
        &tp_lp,
        concat!(
            r#"{"type":"USER_INPUT","content":"<USER_REQUEST>hi</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from None to Gemini Neon (High).</USER_SETTINGS_CHANGE>"}"#,
            "\n",
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-hydrogen-tiered-xhigh","tool_calls":[]}"#,
            "\n",
        ),
    )
    .unwrap();
    std::fs::write(
        ann_dir.join(format!("{c_lp}.pbtxt")),
        r#"plan_execute:true"#,
    )
    .unwrap();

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
                    "conversation": c_route,
                    "transcript_path": tp_route,
                    "delivery": "push",
                    "desktop_reply_mode": "auto",
                    "desktop_model": "gemini-4-neon-high"
                }
            }
        ],
        "local_peers": [
            {
                "actor_key": "lp-tr",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-lp"),
                "transcript_path": tp_lp,
                "delivery": "push",
                "desktop_reply_mode": "auto"
            },
            {
                "actor_key": "lp-unres",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-u"),
                "conversation": c_unres,
                "transcript_path": dir.join("missing.jsonl"),
                "delivery": "push",
                "desktop_reply_mode": "auto"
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
    let clones = Arc::new(super::super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    clones
        .insert(super::super::super::clone::CloneRecord {
            clone_id: "c-desk".to_owned(),
            owner_bot: "bot-d".to_owned(),
            thread_id: 901,
            name: "DeskClone".to_owned(),
            engine: super::super::super::engines::ActiveEngine::Agy,
            model: Some("gemini-4-carbon-high".to_owned()),
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status: super::super::super::clone::CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: std::collections::BTreeSet::new(),
            linked_roots: std::collections::BTreeSet::new(),
            created_epoch: 1,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: Some("c-desk-actor".to_owned()),
            desktop_conversation: Some(c_clone.to_owned()),
            desktop_transcript_path: None,
            pending_fork: false,
            parent_channel: 200,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Push,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Auto,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        })
        .unwrap();
    let overrides = Arc::new(super::super::super::overrides::RuntimeOverridesStore::open(
        &state_dir,
    ));
    let mut queues = BTreeMap::new();
    queues.insert(
        "bot-d".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
    );
    let hub = Arc::new(crate::desktop_pull::DesktopHub::new(queues));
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
        overrides,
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

    let targets = collect_sidecar_watch_targets(&ctx);
    let find = |actor: &str| targets.iter().find(|t| t.actor == actor).unwrap();
    // Tiered transcript fallback lets static config.desktop_model rescue bot-d.
    assert_eq!(
        find("bot-d").as_user_model.as_deref(),
        Some("gemini-4-neon-high")
    );
    assert_eq!(
        find("bot-d").as_user_model_source.as_deref(),
        Some("config")
    );
    // Transcript + annotations recovers Orchestrator (Neon) from tiered fallback.
    assert_eq!(
        find("lp-tr").as_user_model.as_deref(),
        Some(crate::neon::MODEL)
    );
    assert_eq!(
        find("lp-tr").as_user_model_source.as_deref(),
        Some("transcript")
    );
    // Missing transcript yields None / unresolved.
    assert!(find("lp-unres").as_user_model.is_none());
    assert_eq!(
        find("lp-unres").as_user_model_source.as_deref(),
        Some("unresolved")
    );
    // Desktop clone resolves rec.model.
    assert_eq!(
        find("c-desk-actor").as_user_model.as_deref(),
        Some("gemini-4-carbon-high")
    );
    assert_eq!(
        find("c-desk-actor").as_user_model_source.as_deref(),
        Some("config")
    );

    // Verify handle_session_rotate preserves configured desktop_model when CLI --model is omitted.
    let stop = AtomicBool::new(false);
    let _ = hub.sidecar_poll(
        &[],
        crate::i18n::Locale::En,
        Duration::ZERO,
        Some("0.16.3"),
        &stop,
    );
    let hub_bg = Arc::clone(&hub);
    let sidecar_sim = std::thread::spawn(move || {
        let mut captured_create_model = None;
        let mut got_create = false;
        for _ in 0..40 {
            let p = hub_bg.sidecar_poll(
                &[],
                crate::i18n::Locale::En,
                Duration::from_millis(50),
                Some("0.16.3"),
                &stop,
            );
            for cmd in p["commands"].as_array().into_iter().flatten() {
                let cmd_id = cmd["cmd_id"].as_u64().unwrap();
                let op = cmd["command"]["op"].as_str().unwrap_or("");
                if op == "get_conversation" {
                    hub_bg.complete_sidecar_command(
                        cmd_id,
                        true,
                        None,
                        Some(json!({"title": "Bot D", "project_id": "p1"})),
                    );
                } else if op == "create_conversation" {
                    captured_create_model = cmd["command"]["model"].as_str().map(str::to_owned);
                    got_create = true;
                    hub_bg.complete_sidecar_command(
                        cmd_id,
                        true,
                        None,
                        Some(json!({"conversation_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"})),
                    );
                }
            }
            if got_create {
                break;
            }
        }
        captured_create_model
    });
    let rot = handle_session_rotate(&ctx, "bot-d", None, None, None, None, false);
    assert_eq!(rot["ok"], true);
    assert_eq!(
        sidecar_sim.join().unwrap().as_deref(),
        Some("gemini-4-neon-high")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn resolve_desktop_as_user_model_lww_sync_all_cases() {
    let dir = std::env::temp_dir().join(format!("bb-as-user-lww-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cid = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
    let tr = dir
        .join("brain")
        .join(cid)
        .join(".system_generated")
        .join("logs")
        .join("transcript.jsonl");
    std::fs::create_dir_all(tr.parent().unwrap()).unwrap();
    let t100 = crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T01:00:00Z").unwrap();
    let t200 = crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T02:00:00Z").unwrap();
    let t300 = crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T03:00:00Z").unwrap();

    // 1. Bare PLANNER_RESPONSE without `<USER_SETTINGS_CHANGE>` must NOT overwrite
    //    static `config.desktop_model` (prevents Orchestrator downgrade lock-in).
    std::fs::write(
        &tr,
        "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T01:00:00Z\",\"content\":\"hi\"}\n\
         {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T01:00:05Z\",\"model\":\"gemini-helium-high\"}\n",
    )
    .unwrap();
    let (m1, s1) = resolve_desktop_as_user_model(
        None,
        Some("gemini-pro-orchestrator-neon".to_owned()),
        Some(&tr),
        cid,
    );
    assert_eq!(m1.as_deref(), Some("gemini-pro-orchestrator-neon"));
    assert_eq!(s1, "config");

    // 1b. Bare session with NO config/override/settings still falls back to telemetry.
    let (m1b, s1b) = resolve_desktop_as_user_model(None, None, Some(&tr), cid);
    assert_eq!(m1b.as_deref(), Some("gemini-helium-high"));
    assert_eq!(s1b, "transcript");

    // 2. Explicit `<USER_SETTINGS_CHANGE>` beats static config.desktop_model.
    std::fs::write(
        &tr,
        "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T01:00:00Z\",\"content\":\"<USER_REQUEST>hi</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from None to Gemini Hydrogen (XHigh).</USER_SETTINGS_CHANGE>\"}\n\
         {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T01:00:05Z\",\"model\":\"gemini-4-hydrogen-xhigh\"}\n",
    )
    .unwrap();
    let (m1c, s1c) = resolve_desktop_as_user_model(
        None,
        Some("gemini-4-carbon-high".to_owned()),
        Some(&tr),
        cid,
    );
    assert_eq!(m1c.as_deref(), Some("gemini-4-hydrogen-xhigh"));
    assert_eq!(s1c, "transcript");

    // 3. Newer Discord override beats older explicit settings change.
    let (m2, s2) = resolve_desktop_as_user_model(
        Some(("gemini-pro-orchestrator-neon".to_owned(), t200)),
        Some("gemini-4-carbon-high".to_owned()),
        Some(&tr),
        cid,
    );
    assert_eq!(m2.as_deref(), Some("gemini-pro-orchestrator-neon"));
    assert_eq!(s2, "override");

    // 4. Newer bare USER_INPUT + SYSTEM_MESSAGE + PLANNER_RESPONSE without
    //    `<USER_SETTINGS_CHANGE>` must NOT overwrite the pending override.
    std::fs::write(
        &tr,
        "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T01:00:00Z\",\"content\":\"hi\"}\n\
         {\"type\":\"SYSTEM_MESSAGE\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"task done\"}\n\
         {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-helium-high\"}\n",
    )
    .unwrap();
    let (m3, s3) = resolve_desktop_as_user_model(
        Some(("gemini-pro-orchestrator-neon".to_owned(), t200)),
        Some("gemini-4-carbon-high".to_owned()),
        Some(&tr),
        cid,
    );
    assert_eq!(m3.as_deref(), Some("gemini-pro-orchestrator-neon"));
    assert_eq!(s3, "override");

    // 5. Newer explicit `<USER_SETTINGS_CHANGE>` beats older Discord override.
    std::fs::write(
        &tr,
        "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"<USER_REQUEST>switched in ui</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from Orchestrator (Neon) to Gemini Neon (High).</USER_SETTINGS_CHANGE>\"}\n\
         {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-4-neon-high\"}\n",
    )
    .unwrap();
    let (m4, s4) = resolve_desktop_as_user_model(
        Some(("gemini-pro-orchestrator-neon".to_owned(), t200)),
        Some("gemini-4-carbon-high".to_owned()),
        Some(&tr),
        cid,
    );
    assert_eq!(m4.as_deref(), Some("gemini-4-neon-high"));
    assert_eq!(s4, "transcript");
    // Sanity: invalid override falls back to valid newer explicit transcript.
    let (m4b, s4b) = resolve_desktop_as_user_model(
        Some(("gemini-4-hydrogen-tiered-xhigh".to_owned(), t300 + 60)),
        Some("gemini-4-carbon-high".to_owned()),
        Some(&tr),
        cid,
    );
    assert_eq!(m4b.as_deref(), Some("gemini-4-neon-high"));
    assert_eq!(s4b, "transcript");

    // 6. Tiered-only or missing transcript falls back to static config.
    std::fs::write(
        &tr,
        "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"hi\"}\n\
         {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-4-hydrogen-tiered-xhigh\"}\n",
    )
    .unwrap();
    let (m5, s5) = resolve_desktop_as_user_model(
        None,
        Some("gemini-4-carbon-high".to_owned()),
        Some(&tr),
        cid,
    );
    assert_eq!(m5.as_deref(), Some("gemini-4-carbon-high"));
    assert_eq!(s5, "config");

    let (m5b, s5b) = resolve_desktop_as_user_model(
        None,
        Some("gemini-4-carbon-high".to_owned()),
        Some(&dir.join("missing.jsonl")),
        cid,
    );
    assert_eq!(m5b.as_deref(), Some("gemini-4-carbon-high"));
    assert_eq!(s5b, "config");

    // 7. Missing everything -> unresolved.
    let (m6, s6) = resolve_desktop_as_user_model(None, None, Some(&dir.join("missing.jsonl")), cid);
    assert!(m6.is_none());
    assert_eq!(s6, "unresolved");
    assert!(t100 < t200 && t200 < t300);

    // 8. Large transcript observation caches cleanly, preserves USER_INPUT epoch,
    //    and marks explicit user settings accurately.
    let tr_big = dir.join("big_transcript.jsonl");
    let mut big = String::new();
    big.push_str(
        "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T02:30:00Z\",\"content\":\"<USER_REQUEST>hi</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from None to Gemini Neon (High).</USER_SETTINGS_CHANGE>\"}\n",
    );
    let pad = "{\"type\":\"GENERIC\",\"content\":\"".to_owned() + &"x".repeat(1024) + "\"}\n";
    for _ in 0..820 {
        big.push_str(&pad);
    }
    big.push_str(
        "{\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-4-hydrogen-tiered-xhigh\"}\n",
    );
    std::fs::write(&tr_big, big).unwrap();
    let obs = crate::desktop_pull::read_latest_transcript_model_observation(&tr_big).unwrap();
    assert_eq!(obs.info.model, "gemini-4-neon-high");
    assert!(obs.from_explicit_user_setting);
    assert_eq!(
        obs.last_user_input_epoch,
        crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T02:30:00Z")
    );

    let _ = std::fs::remove_dir_all(&dir);
}
