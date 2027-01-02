use super::super::super::desktop_ipc::DesktopIpcContext;
use super::super::super::engines;
use super::super::super::engines::ActiveEngine;
use super::super::super::overrides::RuntimeOverridesStore;
use super::super::super::turn::ConversationLocks;
#[cfg(unix)]
use super::super::ThreadSyncDecision;
#[cfg(unix)]
use super::super::ThreadUpdateEvent;
use super::super::adopt_switch::handle_clone_switch_ex;
use super::super::registry::CloneRecord;
use super::super::registry::CloneRegistry;
use super::super::registry::CloneStatus;
use super::super::sync_archive::handle_clone_archive;
#[cfg(unix)]
use super::super::sync_archive::handle_thread_update_sync;
use super::super::turn_exec::CloneTurnNotifyMode;
#[cfg(unix)]
use super::super::turn_exec::cleanup_archived_clone_turn;
#[cfg(unix)]
use super::super::turn_exec::execute_clone_turn;
use super::temp_dir;
use crate::daemon_config::DaemonConfig;
use crate::daemon_config::ValidatedDaemon;
use crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;
use crate::neon::MODEL;
use crate::neon::PLANNER;
use crate::preview::DiscordPreview;
#[cfg(unix)]
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::num::NonZeroU64 as Id;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
#[cfg(unix)]
use std::thread;
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;

#[cfg(unix)]
#[test]
fn thread_cold_sleep_skips_lifecycle_hook_while_lock_and_unlock_fire() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_dir("thread-lifecycle-hooks");
    let archive_json = dir.join("archive.json");
    let revive_json = dir.join("revive.json");
    let archive_script = dir.join("archive.sh");
    let revive_script = dir.join("revive.sh");
    fs::write(
        &archive_script,
        format!("#!/bin/sh\ncat > '{}'\n", archive_json.display()),
    )
    .unwrap();
    fs::write(
        &revive_script,
        format!("#!/bin/sh\ncat > '{}'\n", revive_json.display()),
    )
    .unwrap();
    fs::set_permissions(&archive_script, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(&revive_script, fs::Permissions::from_mode(0o755)).unwrap();

    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "lifecycle_hooks": [
            {"event": "clone_archive", "command": [archive_script]},
            {"event": "clone_revive", "command": [revive_script]}
        ],
        "bots": [
            {"actor_key": "lead", "bot": 2, "keychain_service": "s", "keychain_account": "a"}
        ],
        "routes": [{
            "lane_key": "lead-work",
            "channel": 100,
            "bot_actor": "lead",
            "trust_domain": "personal",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": dir.join("q"),
                "conversation": "11111111-2222-3333-4444-555555555555"
            }
        }]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let clones = Arc::new(CloneRegistry::open(&daemon.config.state_dir).unwrap());
    clones
        .insert(CloneRecord {
            clone_id: "hook-clone".to_owned(),
            owner_bot: "lead".to_owned(),
            parent_channel: 100,
            thread_id: 7777,
            name: "Hook Clone".to_owned(),
            engine: ActiveEngine::Codex,
            model: None,
            planner: None,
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
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: 1,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: None,
            desktop_conversation: None,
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
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: None,
        telemetry: Arc::new(super::super::super::telemetry::DaemonTelemetry::new(
            &daemon,
        )),
        socket_path: dir.join("desktop.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&clones),
        conv_locks: Arc::new(ConversationLocks::default()),
        overrides: Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir)),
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

    let now = Instant::now();
    assert_eq!(
        handle_thread_update_sync(
            &ctx,
            "lead",
            &ThreadUpdateEvent {
                guild_id: 3,
                thread_id: 7777,
                name: Some("Hook Clone".to_owned()),
                archived: true,
                locked: false,
            },
            now,
        ),
        ThreadSyncDecision::IgnoredColdSleep
    );
    thread::sleep(Duration::from_millis(120));
    assert!(!archive_json.exists());
    assert!(!revive_json.exists());

    assert_eq!(
        handle_thread_update_sync(
            &ctx,
            "lead",
            &ThreadUpdateEvent {
                guild_id: 3,
                thread_id: 7777,
                name: Some("Hook Clone".to_owned()),
                archived: true,
                locked: true,
            },
            now + Duration::from_secs(1),
        ),
        ThreadSyncDecision::SyncedArchive
    );
    let mut archived_ev: Option<Value> = None;
    for _ in 0..60 {
        if let Ok(raw) = fs::read_to_string(&archive_json)
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
        {
            archived_ev = Some(val);
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let archived_ev = archived_ev.expect("archive hook payload should be written");
    assert_eq!(archived_ev["event"], "clone_archive");
    assert_eq!(archived_ev["trigger"], "thread_lock");
    assert!(!revive_json.exists());

    assert_eq!(
        handle_thread_update_sync(
            &ctx,
            "lead",
            &ThreadUpdateEvent {
                guild_id: 3,
                thread_id: 7777,
                name: Some("✅ Hook Clone".to_owned()),
                archived: false,
                locked: false,
            },
            now + Duration::from_secs(20),
        ),
        ThreadSyncDecision::SyncedRevive
    );
    let mut revived_ev: Option<Value> = None;
    for _ in 0..60 {
        if let Ok(raw) = fs::read_to_string(&revive_json)
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
        {
            revived_ev = Some(val);
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let revived_ev = revived_ev.expect("revive hook payload should be written");
    assert_eq!(revived_ev["event"], "clone_revive");
    assert_eq!(revived_ev["trigger"], "thread_unlock");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn clone_turn_notify_mode_locks_all_four_cells() {
    let mid = Id::new(42).unwrap();
    let owner_direct = CloneTurnNotifyMode::OwnerDirect { reply_to: mid };
    assert_eq!(owner_direct.reply_base_flags(), 0);
    assert_eq!(owner_direct.reply_anchor(true), Some((mid, true)));
    assert_eq!(owner_direct.reply_anchor(false), Some((mid, false)));
    assert!(owner_direct.failure_alert_owner());
    assert_eq!(owner_direct.failure_flags(), 0);

    let interactive = CloneTurnNotifyMode::OwnerInteractive;
    assert_eq!(interactive.reply_base_flags(), 0);
    assert_eq!(interactive.reply_anchor(true), None);
    assert!(interactive.failure_alert_owner());
    assert_eq!(interactive.failure_flags(), 0);

    let bg_peer = CloneTurnNotifyMode::BackgroundSilent {
        alert_owner_on_failure: false,
    };
    assert_eq!(bg_peer.reply_base_flags(), FLAG_SUPPRESS_NOTIFICATIONS);
    assert_eq!(bg_peer.reply_anchor(true), None);
    assert!(!bg_peer.failure_alert_owner());
    assert_eq!(bg_peer.failure_flags(), FLAG_SUPPRESS_NOTIFICATIONS);

    let bg_spawn = CloneTurnNotifyMode::BackgroundSilent {
        alert_owner_on_failure: true,
    };
    assert_eq!(bg_spawn.reply_base_flags(), FLAG_SUPPRESS_NOTIFICATIONS);
    assert_eq!(bg_spawn.reply_anchor(true), None);
    assert!(bg_spawn.failure_alert_owner());
    assert_eq!(bg_spawn.failure_flags(), 0);

    let bg_handback = CloneTurnNotifyMode::BackgroundHandback;
    assert_eq!(bg_handback.reply_base_flags(), FLAG_SUPPRESS_NOTIFICATIONS);
    assert_eq!(bg_handback.reply_anchor(true), None);
    assert!(!bg_handback.failure_alert_owner());
    assert_eq!(bg_handback.failure_flags(), FLAG_SUPPRESS_NOTIFICATIONS);

    let del = Id::new(77).unwrap();
    let delegate_direct = CloneTurnNotifyMode::DelegateDirect {
        reply_to: mid,
        sender_id: del,
    };
    assert_eq!(delegate_direct.reply_base_flags(), 0);
    assert_eq!(delegate_direct.reply_anchor(true), Some((mid, true)));
    assert!(!delegate_direct.failure_alert_owner());
    assert_eq!(delegate_direct.failure_mention_user(1), Some(77));
    assert_eq!(delegate_direct.failure_flags(), 0);
    assert_eq!(
        delegate_direct.cockpit_success_policy(),
        super::super::super::cockpit::CockpitCompletionPolicy::ClearStaleOnly
    );

    assert_eq!(
        owner_direct.cockpit_success_policy(),
        super::super::super::cockpit::CockpitCompletionPolicy::InsertOrRefresh
    );
    assert_eq!(
        interactive.cockpit_success_policy(),
        super::super::super::cockpit::CockpitCompletionPolicy::InsertOrRefresh
    );
    assert_eq!(
        bg_spawn.cockpit_success_policy(),
        super::super::super::cockpit::CockpitCompletionPolicy::InsertOrRefresh
    );
    assert_eq!(
        bg_handback.cockpit_success_policy(),
        super::super::super::cockpit::CockpitCompletionPolicy::RefreshExistingOnly
    );
    assert_eq!(
        bg_peer.cockpit_success_policy(),
        super::super::super::cockpit::CockpitCompletionPolicy::ClearStaleOnly
    );
}

#[cfg(unix)]
#[test]
fn mid_turn_archived_clone_suppresses_posts_patches_and_recent_completion() {
    use std::os::unix::fs::PermissionsExt;
    use ureq::http::{Response, Uri};
    use ureq::middleware::MiddlewareNext;
    use ureq::{Body, SendBody};

    #[derive(Clone)]
    struct RecordingMw {
        calls: Arc<Mutex<Vec<(String, String)>>>,
        delete_status: u16,
        delete_body: &'static [u8],
    }

    impl ureq::middleware::Middleware for RecordingMw {
        fn handle(
            &self,
            request: ureq::http::Request<SendBody<'_>>,
            next: MiddlewareNext<'_>,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let _ = next;
            let method = request.method().as_str().to_owned();
            let path = request
                .uri()
                .path_and_query()
                .map(ToString::to_string)
                .unwrap_or_else(|| request.uri().to_string());
            self.calls
                .lock()
                .unwrap()
                .push((method.clone(), path.clone()));
            if method == "DELETE" {
                return Ok(Response::builder()
                    .status(self.delete_status)
                    .body(Body::builder().data(self.delete_body.to_vec()))?);
            }
            if method == "GET" && path.contains("/users/@me") {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))?);
            }
            let _: Uri = request.uri().clone();
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(br#"{"id":"99999"}"#.to_vec()))?)
        }
    }

    // 1. cleanup_archived_clone_turn sends ONLY DELETE even when Discord returns 400 / 50083.
    let calls_del = Arc::new(Mutex::new(Vec::new()));
    let api_del = DiscordPreview::connect(
        crate::preview::PreviewHttp::fixture(RecordingMw {
            calls: Arc::clone(&calls_del),
            delete_status: 400,
            delete_body: br#"{"code":50083,"message":"Thread is archived"}"#,
        }),
        Id::new(11).unwrap(),
        |_| false,
    )
    .unwrap();
    let tid = Id::new(8899001122).unwrap();
    calls_del.lock().unwrap().clear();
    cleanup_archived_clone_turn(&api_del, tid, "c-arch", 101, Id::new(8899001999), false);
    let recorded = calls_del.lock().unwrap().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, "DELETE");
    assert!(recorded[0].1.contains("/messages/8899001999"));

    // 2. execute_clone_turn where the clone is archived mid-turn returns Err("clone_archived"),
    //    emits zero POST/PATCH calls, and records zero recent_completions entry for that thread.
    let dir = std::env::temp_dir().join(format!(
        "batonbird-midturn-arch-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("state")).unwrap();

    let started_flag = dir.join("started.flag");
    let archived_flag = dir.join("archived.flag");
    let fake_agy = dir.join("fake-agy.sh");
    fs::write(
        &fake_agy,
        format!(
            "#!/bin/sh\ntouch {}\ni=0\nwhile [ ! -f {} ] && [ \"$i\" -lt 200 ]; do\n  sleep 0.02\n  i=$((i+1))\ndone\nexit 137\n",
            started_flag.display(),
            archived_flag.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "quota": {"agy_executable": fake_agy},
        "bots": [{"actor_key": "ops", "bot": 11, "keychain_service": "s", "keychain_account": "a"}],
        "routes": [{
            "lane_key": "ops-solo",
            "channel": 200,
            "bot_actor": "ops",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "agy",
                "cwd": dir,
                "executable": fake_agy,
                "conversation": "11111111-2222-3333-4444-555555555555",
                "profile": 7,
                "worker": 6,
                "models": ["neon"]
            }
        }]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            crate::daemon_config::DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
                .unwrap(),
        )
        .unwrap(),
    );
    let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
    let unique_tid = 777000000000000000 + (std::process::id() as u64);
    let rec = CloneRecord {
        clone_id: "c-self".to_owned(),
        owner_bot: "ops".to_owned(),
        parent_channel: 200,
        thread_id: unique_tid,
        name: "Self Archive".to_owned(),
        engine: ActiveEngine::Agy,
        model: Some("neon".to_owned()),
        planner: None,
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
        linked_clones: BTreeSet::new(),
        linked_roots: BTreeSet::new(),
        created_epoch: 1,
        archived_epoch: None,
        watermark: 0,
        desktop_actor: None,
        desktop_conversation: None,
        desktop_transcript_path: None,
        pending_fork: false,
        transport: Some(crate::daemon_config::TransportMode::OneShot),
        mirror_desktop_turns: false,
        mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
        desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
        desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
        initial_brief: None,
        fencing_epoch: 0,
        teleport_id: None,
        pending_ir_hydration: false,
    };
    clones.insert(rec).unwrap();

    let calls_turn = Arc::new(Mutex::new(Vec::new()));
    let api_turn = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(RecordingMw {
                calls: Arc::clone(&calls_turn),
                delete_status: 400,
                delete_body: br#"{"code":50083}"#,
            }),
            Id::new(11).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let clones_bg = Arc::clone(&clones);
    let started_bg = started_flag.clone();
    let archived_bg = archived_flag.clone();
    let archiver = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !started_bg.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        let _ = clones_bg.archive("c-self");
        let _ = fs::write(&archived_bg, b"1");
    });
    let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
    let conv_locks = Arc::new(ConversationLocks::default());
    let model_catalog = Arc::new(super::super::super::model_catalog::ModelCatalogStore::new(
        Duration::from_secs(60),
        None,
    ));
    let session_pool = Arc::new(super::super::super::session_pool::EngineSessionPool::new());
    let live = Arc::new(AtomicBool::new(true));
    let res = execute_clone_turn(
        &daemon,
        &clones,
        &api_turn,
        &conv_locks,
        &overrides,
        &model_catalog,
        &session_pool,
        &live,
        "c-self",
        707,
        "archive yourself",
        None,
        CloneTurnNotifyMode::OwnerDirect {
            reply_to: Id::new(707).unwrap(),
        },
    );
    archiver.join().unwrap();
    assert_eq!(res.unwrap_err(), "clone_archived");
    let turn_calls = calls_turn.lock().unwrap().clone();
    assert!(
        turn_calls
            .iter()
            .all(|(m, p)| !(m == "POST" && p.contains("/messages"))
                && !(m == "PATCH" && p.contains("/messages"))),
        "archived clone must not POST or PATCH messages: {turn_calls:?}"
    );
    assert!(
        !super::super::super::cockpit::mark_channel_seen_in_global_for_test(unique_tid),
        "archived clone must not record a recent_completion"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn archive_cancels_wakes_cleans_dynamic_queue_and_wake_auth_enforces_domain() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-clone-wake-cleanup-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "guild": 1,
        "owner": 9,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "lead", "bot": 2, "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "fam", "bot": 3, "keychain_service": "s", "keychain_account": "b"}
        ],
        "routes": [
            {
                "lane_key": "lead-solo",
                "channel": 100,
                "bot_actor": "lead",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-lead"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            },
            {
                "lane_key": "fam-solo",
                "channel": 101,
                "bot_actor": "fam",
                "trust_domain": "family_restricted",
                "surface": {
                    "kind": "shared_locked",
                    "allowed_senders": [9],
                    "require_mention": true
                },
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-fam"),
                    "conversation": "22222222-3333-4444-5555-666666666666"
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
    let clones = Arc::new(CloneRegistry::open(&daemon.config.state_dir).unwrap());
    let mk_clone = |cid: &str, tid: u64, actor: &str, domain: &str| CloneRecord {
        clone_id: cid.to_owned(),
        owner_bot: "lead".to_owned(),
        parent_channel: 100,
        thread_id: tid,
        name: cid.to_owned(),
        engine: ActiveEngine::Agy,
        model: None,
        planner: None,
        effort: None,
        fast: None,
        trust_domain: domain.to_owned(),
        status: CloneStatus::Active,
        engine_sessions: BTreeMap::new(),
        last_active_engine: None,
        cwd: dir.clone(),
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        linked_clones: BTreeSet::new(),
        linked_roots: BTreeSet::new(),
        created_epoch: 1,
        archived_epoch: None,
        watermark: 0,
        desktop_actor: Some(actor.to_owned()),
        desktop_conversation: None,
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
    };
    clones
        .insert(mk_clone("c-dyn", 8001, "dyn-actor-1", "personal"))
        .unwrap();
    clones
        .insert(mk_clone("c-shared-route", 8002, "lead", "personal"))
        .unwrap();
    clones
        .insert(mk_clone(
            "c-restricted",
            8003,
            "dyn-actor-2",
            "family_restricted",
        ))
        .unwrap();

    let mut queues = BTreeMap::new();
    queues.insert(
        "lead".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-lead")).unwrap(),
    );
    queues.insert(
        "dyn-actor-1".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-dyn-1")).unwrap(),
    );
    let hub = Arc::new(crate::desktop_pull::DesktopHub::new(queues));

    #[derive(Clone)]
    struct OkFixtureMw;
    impl ureq::middleware::Middleware for OkFixtureMw {
        fn handle(
            &self,
            request: ureq::http::Request<ureq::SendBody<'_>>,
            next: ureq::middleware::MiddlewareNext<'_>,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let _ = next;
            let path = request.uri().path();
            let data = if path.contains("/users/@me") {
                br#"{"id":"2","bot":true}"#.to_vec()
            } else {
                br#"{"id":"8001","archived":true,"locked":true}"#.to_vec()
            };
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(data))?)
        }
    }
    let api_lead = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(OkFixtureMw),
            Id::new(2).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let mut clients = BTreeMap::new();
    clients.insert("lead".to_owned(), api_lead);

    let wakes =
        Arc::new(super::super::super::wake::WakeStore::open(&daemon.config.state_dir).unwrap());
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::new(super::super::super::telemetry::DaemonTelemetry::new(
            &daemon,
        )),
        socket_path: dir.join("desktop.sock"),
        clients,
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&clones),
        conv_locks: Arc::new(ConversationLocks::default()),
        overrides: Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir)),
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
        wakes: Arc::clone(&wakes),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });

    // Auth checks: self-wake allowed for active personal clone & root bot; denied for restricted
    assert!(super::super::super::wake::authorize_wake_pair(&ctx, "lead", "lead").is_ok());
    assert!(super::super::super::wake::authorize_wake_pair(&ctx, "c-dyn", "c-dyn").is_ok());
    assert_eq!(
        super::super::super::wake::authorize_wake_pair(&ctx, "fam", "fam").err(),
        Some("wake_domain_restricted")
    );
    assert_eq!(
        super::super::super::wake::authorize_wake_pair(&ctx, "c-restricted", "c-restricted").err(),
        Some("wake_domain_restricted")
    );
    assert!(super::super::super::wake::authorize_wake_pair(&ctx, "c-dyn", "lead").is_ok());

    // Schedule a pending wake targeting c-dyn
    let now = crate::live_trace::now_epoch_secs();
    let added = super::super::super::wake::handle_wake_add(
        &ctx,
        "c-dyn",
        None,
        None,
        Some(300),
        None,
        Some("Check later"),
        "self check",
    );
    assert_eq!(added["ok"], true);
    assert_eq!(wakes.list_pending(Some("c-dyn")).len(), 1);

    // Seed an unread completion for c-dyn; archiving must clear it.
    super::super::super::cockpit::record_recent_completion(
        "lead",
        8001,
        Some(999),
        true,
        true,
        Some("pending unread"),
    );
    assert_eq!(
        super::super::super::cockpit::recent_completions_count_for_channel(8001),
        1
    );

    // Archiving c-dyn cancels pending wake, clears unread completion, and drops idle dynamic queue from bot_statuses()
    let arch = handle_clone_archive(&ctx, "c-dyn", None);
    assert_eq!(arch["ok"], true);
    assert_eq!(
        super::super::super::cockpit::recent_completions_count_for_channel(8001),
        0
    );
    assert!(wakes.list_pending(Some("c-dyn")).is_empty());
    assert!(!hub.bot_statuses().iter().any(|s| s["bot"] == "dyn-actor-1"));

    // Archived clone rejects new self-wake and claimed wake skips without reviving
    assert_eq!(
        super::super::super::wake::authorize_wake_pair(&ctx, "c-dyn", "c-dyn").err(),
        Some("wake_target_archived")
    );
    let ghost = super::super::super::wake::WakeRecord {
        id: "w-ghost".to_owned(),
        from: "c-dyn".to_owned(),
        to: "c-dyn".to_owned(),
        intent: "dispatch".to_owned(),
        title: None,
        body: "should skip".to_owned(),
        created_at: now,
        fire_at: now - 10,
        status: super::super::super::wake::WakeStatus::Pending,
        fired_at: None,
        cancelled_at: None,
        note: None,
    };
    wakes.add_record(ghost, now).unwrap();
    let (due, _) = wakes.claim_due_wakes(now);
    assert_eq!(due.len(), 1);
    super::super::super::wake::dispatch_claimed_wake(Arc::clone(&ctx), due[0].0.clone(), 10);
    assert_eq!(clones.get("c-dyn").unwrap().status, CloneStatus::Archived);
    let all = wakes.list_records(Some("c-dyn"), true);
    let ghost_after = all.iter().find(|r| r.id == "w-ghost").unwrap();
    assert_eq!(
        ghost_after.status,
        super::super::super::wake::WakeStatus::SkippedArchived
    );

    // Archiving a clone sharing configured route `lead` MUST preserve `lead`'s queue
    let arch2 = handle_clone_archive(&ctx, "c-shared-route", None);
    assert_eq!(arch2["ok"], true);
    assert!(hub.bot_statuses().iter().any(|s| s["bot"] == "lead"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn desktop_clone_self_archive_aborts_trace_and_settles_in_flight_even_for_local_peer() {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-clone-self-archive-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "guild": 1,
        "owner": 9,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "lead", "bot": 2, "keychain_service": "s", "keychain_account": "a"}
        ],
        "routes": [
            {
                "lane_key": "lead-solo",
                "channel": 100,
                "bot_actor": "lead",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-lead"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }
        ],
        "local_peers": [
            {
                "actor_key": "peer-desk",
                "display_name": "Peer Desk",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-peer"),
                "enabled": true,
                "conversation": "22222222-3333-4444-5555-666666666666",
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
    let clones = Arc::new(CloneRegistry::open(&daemon.config.state_dir).unwrap());
    clones
        .insert(CloneRecord {
            clone_id: "peer-desk-thread".to_owned(),
            owner_bot: "lead".to_owned(),
            parent_channel: 100,
            thread_id: 8101,
            name: "Peer Desk".to_owned(),
            engine: ActiveEngine::Agy,
            model: None,
            planner: None,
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
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: 1,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: Some("peer-desk".to_owned()),
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: true,
            mirror_scope: crate::daemon_config::MirrorScope::All,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        })
        .unwrap();

    let mut q_peer = crate::desktop_pull::DesktopQueue::open(&dir.join("q-peer")).unwrap();
    let item_peer = crate::desktop_pull::DesktopQueueItem {
        seq: 0,
        bot: "peer-desk".to_owned(),
        lane_key: "peer-desk-thread".to_owned(),
        guild: 1,
        channel: 8101,
        channel_alias: Some("peer-desk-thread".to_owned()),
        msg_id: 5001,
        sender_id: 9,
        sender_label: "Owner".to_owned(),
        sender_is_bot: false,
        sender_actor: None,
        content: "done, archive".to_owned(),
        prompt: "done, archive".to_owned(),
        reference_id: None,
        received_epoch: 1_798_500_000,
        is_collab: false,
        deliver_to_home: false,
        one_way_wakeup: false,
        hop: 0,
        effective_max_hops: 0,
        chain_root: 5001,
        trace_channel: 8101,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    assert!(q_peer.enqueue(item_peer).unwrap().is_some());
    let claimed = q_peer.claim_next("peer-desk").unwrap().unwrap();
    assert_eq!(claimed.msg_id, 5001);

    let mut q_lead = crate::desktop_pull::DesktopQueue::open(&dir.join("q-lead")).unwrap();
    let item_lead = crate::desktop_pull::DesktopQueueItem {
        seq: 0,
        bot: "lead".to_owned(),
        lane_key: "lead-solo".to_owned(),
        guild: 1,
        channel: 100,
        channel_alias: Some("lead-solo".to_owned()),
        msg_id: 6001,
        sender_id: 9,
        sender_label: "Owner".to_owned(),
        sender_is_bot: false,
        sender_actor: None,
        content: "keep running".to_owned(),
        prompt: "keep running".to_owned(),
        reference_id: None,
        received_epoch: 1_798_500_000,
        is_collab: false,
        deliver_to_home: false,
        one_way_wakeup: false,
        hop: 0,
        effective_max_hops: 0,
        chain_root: 6001,
        trace_channel: 100,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    assert!(q_lead.enqueue(item_lead).unwrap().is_some());
    assert!(q_lead.claim_next("lead").unwrap().is_some());

    let mut queues = BTreeMap::new();
    queues.insert("lead".to_owned(), q_lead);
    queues.insert("peer-desk".to_owned(), q_peer);
    let hub = Arc::new(crate::desktop_pull::DesktopHub::new(queues));

    let http_calls = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
    #[derive(Clone)]
    struct ArchiveTraceMw(Arc<std::sync::Mutex<Vec<(String, String)>>>);
    impl ureq::middleware::Middleware for ArchiveTraceMw {
        fn handle(
            &self,
            request: ureq::http::Request<ureq::SendBody<'_>>,
            _: ureq::middleware::MiddlewareNext<'_>,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = request.method().to_string();
            let path = request.uri().path().to_owned();
            if path != "/api/v10/users/@me" {
                self.0.lock().unwrap().push((method.clone(), path.clone()));
            }
            let (status, data) = if path == "/api/v10/users/@me" {
                (200, br#"{"id":"2","bot":true}"#.to_vec())
            } else if method == "DELETE" {
                (204, Vec::new())
            } else {
                (
                    200,
                    br#"{"id":"8101","archived":true,"locked":true}"#.to_vec(),
                )
            };
            Ok(ureq::http::Response::builder()
                .status(status)
                .body(ureq::Body::builder().data(data))?)
        }
    }
    let api_lead = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(ArchiveTraceMw(Arc::clone(&http_calls))),
            Id::new(2).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let sess_peer = crate::desktop_pull::DesktopTraceSession::start_with_test_timing(
        Arc::clone(&api_lead),
        Id::new(8101).unwrap(),
        Id::new(5001).unwrap(),
        Id::new(9200),
        "peer-desk".to_owned(),
        crate::desktop_pull::TraceTimingConfig {
            poll_interval: Duration::from_millis(20),
            progress_patch_interval: Duration::from_millis(20),
            idle_patch_interval: Duration::from_secs(60),
            transient_backoff_override: Some(Duration::from_secs(60)),
            post_retry_cooldown: Duration::from_secs(60),
        },
    );
    hub.insert_test_trace(
        "peer-desk",
        Id::new(8101).unwrap(),
        Id::new(5001).unwrap(),
        Arc::clone(&api_lead),
        sess_peer,
    );
    let mut clients = BTreeMap::new();
    clients.insert("lead".to_owned(), api_lead);

    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::new(super::super::super::telemetry::DaemonTelemetry::new(
            &daemon,
        )),
        socket_path: dir.join("desktop.sock"),
        clients,
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&clones),
        conv_locks: Arc::new(ConversationLocks::default()),
        overrides: Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir)),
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
        wakes: Arc::new(
            super::super::super::wake::WakeStore::open(&daemon.config.state_dir).unwrap(),
        ),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    });

    let arch = handle_clone_archive(&ctx, "peer-desk-thread", None);
    assert_eq!(arch["ok"], true);
    assert!(hub.in_flight("peer-desk").is_none());
    assert!(!hub.has_active_trace("peer-desk"));
    // Unrelated route `lead` stays completely untouched.
    assert_eq!(hub.in_flight("lead").map(|i| i.msg_id), Some(6001));
    // Open trace card 9200 was deleted cleanly without firing message PATCHes on 9200.
    let calls = http_calls.lock().unwrap();
    assert!(
        calls
            .iter()
            .any(|(m, p)| m == "DELETE" && p == "/api/v10/channels/8101/messages/9200")
    );
    assert!(
        !calls
            .iter()
            .any(|(m, p)| m == "PATCH" && p == "/api/v10/channels/8101/messages/9200")
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn clone_switch_persists_canonical_ir_and_strips_nested_envelopes() {
    let dir = temp_dir("switch-ir");
    let state_dir = dir.join("state");
    let ws = dir.join("ws");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&ws).unwrap();
    let cfg = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": state_dir,
        "bots": [{
            "actor_key": "lead-work",
            "bot": 10,
            "display_name": "Lead Work",
            "keychain_service": "s",
            "keychain_account": "a"
        }],
        "routes": [{
            "lane_key": "lead-work-solo",
            "channel": 200,
            "bot_actor": "lead-work",
            "trust_domain": "work",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "agy",
                "cwd": ws,
                "executable": crate::platform::paths::test_dummy_executable(),
                "conversation": "22222222-2222-3333-4444-555555555555",
                "profile": 7,
                "worker": 6,
                "models": [MODEL, PLANNER],
                "transport": "persistent"
            }
        }]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&cfg).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let clones = Arc::new(CloneRegistry::open(&state_dir).unwrap());
    clones
        .insert(CloneRecord {
            clone_id: "c-ir-sw".to_owned(),
            owner_bot: "lead-work".to_owned(),
            parent_channel: 200,
            thread_id: 9101,
            name: "IR Switch Test".to_owned(),
            engine: ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "work".to_owned(),
            status: CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: Some(ActiveEngine::Agy),
            cwd: ws.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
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
            initial_brief: Some("Keep SOP intact".to_owned()),
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        })
        .unwrap();
    // Seed handoff history containing a nested envelope from an earlier switch.
    engines::record_handoff_turn(
        &state_dir,
        "c-ir-sw",
        ActiveEngine::Agy,
        "[CROSS_ENGINE_HANDOFF | from=codex | target=agy]\nold envelope\n[/CROSS_ENGINE_HANDOFF]\nActual request: preserve audit trail",
        "Done: audit trail preserved.",
    );
    let ctx = DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: None,
        telemetry: Arc::new(super::super::super::telemetry::DaemonTelemetry::new(
            &daemon,
        )),
        socket_path: dir.join("desktop.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&clones),
        conv_locks: Arc::new(ConversationLocks::default()),
        overrides: Arc::new(RuntimeOverridesStore::open(&state_dir)),
        model_catalog: Arc::new(
            super::super::super::model_catalog::ModelCatalogStore::from_daemon(&daemon),
        ),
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
    };
    // First switch has no native transcript -> honestly reports L3 fallback while still stripping nested envelopes.
    let sw = handle_clone_switch_ex(&ctx, "c-ir-sw", "codex", None, None, None, false);
    assert_eq!(sw["ok"], true, "switch failed: {sw}");
    assert_eq!(sw["fidelity"], "L3");
    assert!(sw["ir_events"].as_u64().unwrap() >= 1);
    assert!(sw["ir_stripped_envelopes"].as_u64().unwrap() >= 1);
    assert!(clones.get("c-ir-sw").unwrap().pending_ir_hydration);
    let saved_evs = super::super::super::ir::IrStore::load_events(&state_dir, "c-ir-sw");
    assert!(
        saved_evs
            .iter()
            .any(|e| e.text.contains("preserve audit trail"))
    );
    assert!(
        !saved_evs
            .iter()
            .any(|e| e.text.contains("CROSS_ENGINE_HANDOFF"))
    );
    // Switching again without a native transcript must NOT silently promote L3 to L2.
    let sw_l3_again = handle_clone_switch_ex(&ctx, "c-ir-sw", "grok", None, None, None, false);
    assert_eq!(sw_l3_again["ok"], true);
    assert_eq!(sw_l3_again["fidelity"], "L3");
    // Seed an L2 archive and confirm subsequent switch preserves L2 honestly.
    let mut man = super::super::super::ir::IrStore::load_manifest(&state_dir, "c-ir-sw").unwrap();
    man.fidelity = super::super::super::ir::FidelityLevel::L2SemanticIr;
    super::super::super::ir::IrStore::save(&state_dir, &man, &saved_evs).unwrap();
    let sw_l2 = handle_clone_switch_ex(&ctx, "c-ir-sw", "agy", None, None, None, false);
    assert_eq!(sw_l2["ok"], true);
    assert_eq!(sw_l2["fidelity"], "L2");
    // Workspace cwd stays strictly free of cold IR files.
    assert!(!ws.join("ir").exists());
    let _ = fs::remove_dir_all(&dir);
}
