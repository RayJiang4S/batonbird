use super::super::super::desktop_ipc::DesktopIpcContext;
use super::super::super::engines::ActiveEngine;
use super::super::super::overrides::RuntimeOverridesStore;
use super::super::super::turn::ConversationLocks;
#[cfg(unix)]
use super::super::CLONES_FILE;
use super::super::DEFAULT_THREAD_AUTO_ARCHIVE_MINS;
use super::super::ThreadSyncDecision;
use super::super::ThreadUpdateEvent;
use super::super::adopt_switch::handle_clone_adopt;
use super::super::adopt_switch::handle_clone_mirror;
use super::super::adopt_switch::handle_clone_switch;
use super::super::adopt_switch::handle_clone_transport;
use super::super::context::build_clone_identity_prompt;
use super::super::context::build_clone_identity_prompt_with_policy;
use super::super::context::inherit_owner_context;
use super::super::context::resolve_clone_desktop_meta;
use super::super::context::select_clone_thread_inbound;
use super::super::context::select_clone_thread_inbound_with_delegates;
use super::super::context::synthesize_compiled_route;
use super::super::format_archived_thread_title;
use super::super::parse_thread_update_event;
use super::super::registry::CloneRecord;
use super::super::registry::CloneRegistry;
use super::super::registry::CloneStatus;
use super::super::registry::resolve_clone_transport;
use super::super::spawn_ops::handle_clone_spawn;
use super::super::strip_archived_title_prefix;
use super::super::sync_archive::archive_and_rename_thread;
use super::super::sync_archive::handle_clone_archive;
use super::super::sync_archive::handle_clone_rename;
use super::super::sync_archive::handle_clone_revive;
use super::super::sync_archive::handle_thread_update_sync;
use super::super::sync_archive::revive_and_restore_thread_title;
use super::make_daemon;
use super::temp_dir;
use crate::daemon_config::DaemonConfig;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::daemon_config::ValidatedDaemon;
use crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;
use crate::lane_runtime::InboundOrigin;
use crate::live_trace::now_epoch_secs;
use crate::neon::MODEL;
use crate::neon::PLANNER;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::num::NonZeroU64 as Id;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

#[test]
fn registry_persists_0600_inherits_context_and_handles_link_archive_revive() {
    let dir = temp_dir("reg");
    let daemon = make_daemon(&dir);
    let reg = CloneRegistry::open(&dir.join("state")).unwrap();

    let inherited = inherit_owner_context(&daemon, "batonbird").unwrap();
    assert_eq!(inherited.parent_channel.get(), 200);
    assert_eq!(inherited.trust_domain, "personal");
    assert_eq!(inherited.add_dirs, vec![dir.clone()]);

    let id_a = reg.generate_clone_id(&daemon, "lead-main");
    let id_b = reg.generate_clone_id(&daemon, "batonbird");
    let id_co = reg.generate_clone_id(&daemon, "lead-work");
    assert!(id_a.starts_with("clone-lead-main-"));
    assert!(!id_a.contains(':'));

    let make_rec = |cid: &str, owner: &str, tid: u64, dom: &str| CloneRecord {
        clone_id: cid.to_owned(),
        owner_bot: owner.to_owned(),
        parent_channel: 100,
        thread_id: tid,
        name: format!("分身-{cid}"),
        engine: ActiveEngine::Agy,
        model: Some(MODEL.to_owned()),
        planner: Some(PLANNER.to_owned()),
        effort: None,
        fast: None,
        trust_domain: dom.to_owned(),
        status: CloneStatus::Active,
        engine_sessions: BTreeMap::from([(
            "agy".to_owned(),
            "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee".to_owned(),
        )]),
        last_active_engine: Some(ActiveEngine::Agy),
        cwd: dir.clone(),
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        linked_clones: BTreeSet::new(),
        linked_roots: BTreeSet::new(),
        created_epoch: 100,
        archived_epoch: None,
        watermark: tid,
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
    };
    reg.insert(make_rec(&id_a, "lead-main", 1001, "personal"))
        .unwrap();
    reg.insert(make_rec(&id_b, "batonbird", 1002, "personal"))
        .unwrap();
    reg.insert(make_rec(&id_co, "lead-work", 1003, "company"))
        .unwrap();

    // Cross-domain link rejected.
    assert_eq!(
        reg.link(&id_a, &id_co).unwrap_err(),
        "clone_link_domain_mismatch"
    );
    // Same-domain link succeeds bilaterally.
    reg.link(&id_a, &id_b).unwrap();
    assert!(reg.get(&id_a).unwrap().linked_clones.contains(&id_b));
    assert!(reg.get(&id_b).unwrap().linked_clones.contains(&id_a));

    // Archive removes links from both sides while keeping engine_sessions intact.
    let archived = reg.archive(&id_a).unwrap();
    assert_eq!(archived.status, CloneStatus::Archived);
    assert!(archived.linked_clones.is_empty());
    assert!(reg.get(&id_b).unwrap().linked_clones.is_empty());
    assert_eq!(
        archived.engine_sessions.get("agy").map(String::as_str),
        Some("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
    );

    // Revive restores Active and keeps intact session.
    let revived = reg.revive(&id_a).unwrap();
    assert_eq!(revived.status, CloneStatus::Active);
    assert!(revived.archived_epoch.is_none());
    assert_eq!(
        revived.engine_sessions.get("agy").map(String::as_str),
        Some("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
    );

    // Synthesized route works for slash commands.
    let synth = synthesize_compiled_route(&daemon, &revived).unwrap();
    assert_eq!(synth.spec.lane_key, id_a);
    assert_eq!(synth.spec.channel.get(), 1001);

    // Reopen from disk confirms persistence & 0600 permissions.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(dir.join("state").join(CLONES_FILE))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
    let reopened = CloneRegistry::open(&dir.join("state")).unwrap();
    assert_eq!(reopened.list(None, true).len(), 3);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn select_clone_thread_inbound_matches_owner_and_ignores_archived_or_bots() {
    let dir = temp_dir("inbound");
    let reg = CloneRegistry::open(&dir.join("state")).unwrap();
    reg.insert(CloneRecord {
        clone_id: "clone-lead-main-abcd1234".to_owned(),
        owner_bot: "lead-main".to_owned(),
        parent_channel: 100,
        thread_id: 9001,
        name: "测试分身".to_owned(),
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
        created_epoch: 100,
        archived_epoch: None,
        watermark: 9005,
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

    let owner_msg = json!({
        "t": "MESSAGE_CREATE",
        "d": {
            "id": "9010",
            "guild_id": "3",
            "channel_id": "9001",
            "author": {"id": "1", "bot": false},
            "content": "继续排查"
        }
    });
    let matched = select_clone_thread_inbound(
        &owner_msg,
        &reg,
        Id::new(3).unwrap(),
        Id::new(1).unwrap(),
        "lead-main",
    )
    .unwrap();
    assert_eq!(matched.0.clone_id, "clone-lead-main-abcd1234");
    assert_eq!(matched.1.id.get(), 9010);

    // Wrong owner bot ignores it.
    assert!(
        select_clone_thread_inbound(
            &owner_msg,
            &reg,
            Id::new(3).unwrap(),
            Id::new(1).unwrap(),
            "batonbird",
        )
        .is_none()
    );

    // Archived clone ignores new messages.
    reg.archive("clone-lead-main-abcd1234").unwrap();
    assert!(
        select_clone_thread_inbound(
            &owner_msg,
            &reg,
            Id::new(3).unwrap(),
            Id::new(1).unwrap(),
            "lead-main",
        )
        .is_none()
    );

    // Authorized delegate with explicit @bot wakes active clone; no mention or restricted domain rejects.
    reg.revive("clone-lead-main-abcd1234").unwrap();
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "trusted_delegates": [{"user": 77, "all_private_solo": true}],
        "bots": [
            {"actor_key": "lead-main", "bot": 40, "keychain_service": "s", "keychain_account": "a"}
        ],
        "routes": [{
            "lane_key": "lead-solo",
            "channel": 100,
            "bot_actor": "lead-main",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": dir.join("q"),
                "conversation": "11111111-1111-1111-1111-111111111111"
            }
        }]
    });
    let daemon = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
    )
    .unwrap();
    let del_no_mention = json!({
        "t": "MESSAGE_CREATE",
        "d": {
            "id": "9011",
            "guild_id": "3",
            "channel_id": "9001",
            "author": {"id": "77", "bot": false},
            "content": "just watching",
            "mentions": []
        }
    });
    assert!(
        select_clone_thread_inbound_with_delegates(
            &del_no_mention,
            &daemon,
            &reg,
            Id::new(3).unwrap(),
            Id::new(1).unwrap(),
            Id::new(40).unwrap(),
            "lead-main",
        )
        .is_none()
    );
    let del_with_mention = json!({
        "t": "MESSAGE_CREATE",
        "d": {
            "id": "9012",
            "guild_id": "3",
            "channel_id": "9001",
            "author": {"id": "77", "bot": false},
            "content": "<@40> help check",
            "mentions": [{"id": "40"}]
        }
    });
    let del_matched = select_clone_thread_inbound_with_delegates(
        &del_with_mention,
        &daemon,
        &reg,
        Id::new(3).unwrap(),
        Id::new(1).unwrap(),
        Id::new(40).unwrap(),
        "lead-main",
    )
    .unwrap();
    assert_eq!(
        del_matched.1.origin,
        InboundOrigin::SoloDelegate {
            sender_id: Id::new(77).unwrap()
        }
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn adopt_mode_a_existing_thread_and_mode_b_desktop_proxy_roundtrip() {
    use crate::{
        daemon::desktop_ipc::handle_desktop_send,
        desktop_pull::{DesktopHub, DesktopQueue},
        preview::PreviewHttp,
    };
    use std::io::Read;
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };

    struct AdoptMw(Arc<Mutex<Vec<(String, String, Value)>>>);
    impl Middleware for AdoptMw {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let method = req.method().to_string();
            let path = req.uri().path().to_owned();
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            if path == "/api/v10/users/@me" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"50","bot":true}"#.to_vec()))?);
            }
            if method == "GET" && path.contains("/channels/300") && !path.contains("/messages/") {
                let body = json!({"id":"300","guild_id":"3","type":0,"permission_overwrites":[{"id":"3","type":0,"allow":"0","deny":"1024"},{"id":"1","type":1,"allow":"68608","deny":"0"},{"id":"50","type":1,"allow":"68608","deny":"0"}]}).to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            if method == "GET" && path == "/api/v10/guilds/3" {
                return Ok(Response::builder().status(200).body(Body::builder().data(
                    br#"{"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]}"#.to_vec(),
                ))?);
            }
            if method == "GET" && path == "/api/v10/guilds/3/members/50" {
                return Ok(Response::builder().status(200).body(
                    Body::builder().data(
                        br#"{"user":{"id":"50","bot":true},"roles":[],"communication_disabled_until":null}"#.to_vec(),
                    ),
                )?);
            }
            if method == "GET" && path == "/api/v10/guilds/3/roles" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"[{"id":"3","permissions":"0"}]"#.to_vec()))?);
            }
            let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
            let orig_msg = json!({
                "id": "8900",
                "channel_id": "8888",
                "guild_id": "3",
                "content": "查下结算",
                "author": {"id": "1", "bot": false},
                "type": 0,
                "edited_timestamp": null,
                "tts": false,
                "mention_everyone": false,
                "attachments": []
            });
            let reply_msg = json!({
                "id": "9001",
                "channel_id": "8888",
                "guild_id": "3",
                "content": "代理回复已送达",
                "author": {"id": "50", "bot": true},
                "type": 19,
                "flags": 0,
                "timestamp": "2026-12-26T00:00:00Z",
                "edited_timestamp": null,
                "tts": false,
                "mention_everyone": false,
                "embeds": [],
                "attachments": [],
                "nonce": "bb:r:8900",
                "message_reference": {"message_id": "8900", "channel_id": "8888", "guild_id": "3"},
                "referenced_message": orig_msg
            });
            if method == "GET" && path == "/api/v10/channels/8888/messages/8900" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(orig_msg.to_string().into_bytes()))?);
            }
            if method == "GET" && path == "/api/v10/channels/8888/messages" {
                let body = json!([reply_msg, orig_msg]).to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            self.0
                .lock()
                .unwrap()
                .push((method.clone(), path.clone(), payload));
            if method == "PUT" && path.contains("/thread-members/") {
                return Ok(Response::builder()
                    .status(204)
                    .body(Body::builder().data(Vec::new()))?);
            }
            if method == "POST" && path.ends_with("/threads") {
                return Ok(Response::builder()
                    .status(201)
                    .body(Body::builder().data(br#"{"id":"8888","type":11}"#.to_vec()))?);
            }
            let body = reply_msg.to_string();
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(body.into_bytes()))?)
        }
    }

    let dir = temp_dir("adopt");
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "lead-work", "bot": 50, "display_name": "💼 工作助理", "keychain_service": "s", "keychain_account": "j"}
        ],
        "routes": [
            {
                "lane_key": "lead-work-solo",
                "channel": 300,
                "bot_actor": "lead-work",
                "trust_domain": "company",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-lead-work"),
                    "conversation": "33333333-2222-3333-4444-555555555555",
                    "workspace_root": dir
                }
            }
        ],
        "local_peers": [
            {
                "actor_key": "billing-sync",
                "display_name": "账单同步",
                "trust_domain": "company",
                "queue_dir": dir.join("q-billing")
            }
        ]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let calls = Arc::new(Mutex::new(Vec::new()));
    let api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(AdoptMw(Arc::clone(&calls))),
            Id::new(50).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let mut clients = BTreeMap::new();
    clients.insert("lead-work".to_owned(), Arc::clone(&api));
    let mut qs = BTreeMap::new();
    qs.insert(
        "billing-sync".to_owned(),
        DesktopQueue::open(&dir.join("q-billing")).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(qs));
    let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
    let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
    let model_catalog =
        Arc::new(super::super::super::model_catalog::ModelCatalogStore::from_daemon(&daemon));
    let telemetry = Arc::new(super::super::super::telemetry::DaemonTelemetry::new(
        &daemon,
    ));
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry,
        socket_path: dir.join("d.sock"),
        clients,
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&clones),
        conv_locks: Arc::new(ConversationLocks::default()),
        overrides,
        model_catalog,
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

    // Mode A: adopt existing Codex session into an existing Thread ID (no create_thread POST!).
    let mode_a = handle_clone_adopt(
        &ctx,
        "lead-work",
        "DemoProject",
        Some(7777),
        None,
        None,
        Some("demo-project"),
        Some("codex"),
        Some("codex-sess-999"),
        None,
        None,
        true,
        None,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    assert_eq!(mode_a["ok"], true);
    assert_eq!(mode_a["mode"], "headless");
    assert_eq!(mode_a["created_thread"], false);
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|(m, p, _)| m == "POST" && p.ends_with("/threads"))
    );
    let rec_a = clones.get("demo-project").unwrap();
    assert_eq!(
        rec_a.engine_sessions.get("codex").map(String::as_str),
        Some("codex-sess-999")
    );
    assert!(rec_a.pending_fork);

    // Mode B: adopt desktop_actor into a newly created Thread.
    let mode_b = handle_clone_adopt(
        &ctx,
        "lead-work",
        "账单同步",
        None,
        None,
        None,
        Some("billing-sync"),
        None,
        None,
        None,
        None,
        false,
        Some("billing-sync"),
        None,
        None,
        None,
        None,
        true,
        None,
        None,
    );
    assert_eq!(mode_b["ok"], true);
    assert_eq!(mode_b["mode"], "desktop_proxy");
    assert_eq!(mode_b["created_thread"], true);
    assert_eq!(mode_b["clone"]["thread_id"], 8888);
    assert_eq!(mode_b["clone"]["desktop_actor"], "billing-sync");
    assert_eq!(mode_b["clone"]["mirror_desktop_turns"], true);
    assert_eq!(mode_b["clone"]["mirror_scope"], "all");
    {
        let recorded = calls.lock().unwrap();
        assert!(
            recorded
                .iter()
                .any(|(m, p, _)| m == "PUT" && p == "/api/v10/channels/7777/thread-members/1")
        );
        assert!(
            recorded
                .iter()
                .any(|(m, p, _)| m == "PUT" && p == "/api/v10/channels/8888/thread-members/1")
        );
    }
    let toggled_off = handle_clone_mirror(&ctx, "billing-sync", false, None);
    assert_eq!(toggled_off["ok"], true);
    assert_eq!(toggled_off["mirror_desktop_turns"], false);
    assert_eq!(toggled_off["mirror_scope"], "all");
    let toggled_headless = handle_clone_mirror(&ctx, "demo-project", true, None);
    assert_eq!(toggled_headless["ok"], false);
    assert_eq!(
        toggled_headless["error"],
        "clone_mirror_requires_desktop_actor"
    );
    let toggled_all = handle_clone_mirror(&ctx, "billing-sync", true, Some("all"));
    assert_eq!(toggled_all["ok"], true);
    assert_eq!(toggled_all["mirror_scope"], "all");

    // Unknown desktop_actor without conversation/transcript still fails closed.
    let missing_dyn = handle_clone_adopt(
        &ctx,
        "lead-work",
        "Missing",
        None,
        None,
        None,
        Some("missing-dyn"),
        None,
        None,
        None,
        None,
        false,
        Some("nonexistent-actor"),
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    assert_eq!(missing_dyn["ok"], false);
    assert_eq!(missing_dyn["error"], "clone_desktop_actor_unknown");

    // Dynamic zero-restart desktop_actor with conversation + mirror_scope=all succeeds and registers queue.
    let dyn_tp = dir.join("dyn-transcript.jsonl");
    let dyn_ok = handle_clone_adopt(
        &ctx,
        "lead-work",
        "动态桌面分身",
        Some(8899),
        None,
        None,
        Some("dyn-worker"),
        None,
        None,
        None,
        None,
        false,
        Some("dyn-worker"),
        Some("11111111-2222-3333-4444-555555555555"),
        Some(&dyn_tp),
        None,
        None,
        true,
        Some("all"),
        None,
    );
    assert_eq!(dyn_ok["ok"], true, "{dyn_ok}");
    assert_eq!(dyn_ok["clone"]["mirror_scope"], "all");
    let dyn_rec = clones.get("dyn-worker").unwrap();
    let (dyn_qdir, resolved_tp, _) = resolve_clone_desktop_meta(&daemon, &dyn_rec).unwrap();
    assert_eq!(dyn_qdir, daemon.config.state_dir.join("queues/dyn-worker"));
    assert_eq!(resolved_tp.as_deref(), Some(dyn_tp.as_path()));
    assert!(
        hub.bot_statuses()
            .iter()
            .any(|s| s["bot"].as_str() == Some("dyn-worker"))
    );
    let dyn_synth = synthesize_compiled_route(&daemon, &dyn_rec).unwrap();
    assert!(matches!(
        dyn_synth.spec.runtime,
        DaemonRuntimeSpec::DesktopPull {
            mirror_desktop_turns: true,
            mirror_scope: crate::daemon_config::MirrorScope::All,
            ..
        }
    ));
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|(m, p, _)| m == "POST" && p.ends_with("/threads"))
    );

    // Synthetic route for Mode B clone is DesktopPull so /model is read-only.
    let rec_b = clones.get("billing-sync").unwrap();
    let synth = synthesize_compiled_route(&daemon, &rec_b).unwrap();
    assert!(matches!(
        synth.spec.runtime,
        DaemonRuntimeSpec::DesktopPull { .. }
    ));

    // Enqueue inbound message into billing-sync, claim via wait, and reply back to Thread 8888 via owner bot.
    let item = crate::desktop_pull::DesktopQueueItem {
        seq: 0,
        bot: "billing-sync".to_owned(),
        lane_key: "billing-sync".to_owned(),
        guild: 3,
        channel: 8888,
        channel_alias: Some("billing-sync".to_owned()),
        msg_id: 8900,
        reference_id: None,
        received_epoch: now_epoch_secs(),
        sender_id: 1,
        sender_is_bot: false,
        sender_actor: None,
        sender_label: "Owner".to_owned(),
        content: "查下结算".to_owned(),
        prompt: "查下结算".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        one_way_wakeup: false,
        hop: 0,
        effective_max_hops: 0,
        chain_root: 8900,
        trace_channel: 8888,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    hub.enqueue_inbound(
        item,
        api,
        None,
        Some(dir.clone()),
        None,
        std::time::Duration::from_secs(60),
    )
    .unwrap();
    let claimed = hub
        .wait_for_next(
            "billing-sync",
            true,
            Some(std::time::Duration::from_secs(1)),
            &ctx.stopping,
        )
        .unwrap();
    assert_eq!(claimed["ok"], true);
    let reply_res = handle_desktop_send(
        &ctx,
        &hub,
        "billing-sync",
        None,
        Some(8900),
        Some("代理回复已送达"),
        None,
        None,
        false,
        false,
        true,
    )
    .unwrap();
    assert_eq!(reply_res["ok"], true);
    assert_eq!(reply_res["channel"], 8888);
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|(m, p, _)| m == "POST" && p == "/api/v10/channels/8888/messages")
    );

    // Soft archive & revive preserve Mode B binding and Mode A session intact.
    assert_eq!(
        clones.archive("billing-sync").unwrap().status,
        CloneStatus::Archived
    );
    assert_eq!(
        clones.revive("billing-sync").unwrap().status,
        CloneStatus::Active
    );
    assert_eq!(
        clones
            .get("demo-project")
            .unwrap()
            .engine_sessions
            .get("codex")
            .map(String::as_str),
        Some("codex-sess-999")
    );

    // AGY --fork with explicit one_shot must fail-closed without inserting a clone record.
    let agy_fork = handle_clone_adopt(
        &ctx,
        "lead-work",
        "AgyForkBad",
        Some(9999),
        None,
        None,
        Some("agy-fork-bad"),
        Some("agy"),
        Some("11111111-2222-3333-4444-555555555555"),
        None,
        None,
        true,
        None,
        None,
        None,
        None,
        Some("one_shot"),
        false,
        None,
        None,
    );
    assert_eq!(agy_fork["ok"], false);
    assert_eq!(agy_fork["error"], "fork_unsupported_for_agy");
    assert!(clones.get("agy-fork-bad").is_none());

    // Grok --fork is rejected cleanly via EngineCapabilities.
    let grok_fork = handle_clone_adopt(
        &ctx,
        "lead-work",
        "GrokForkBad",
        Some(9997),
        None,
        None,
        Some("grok-fork-bad"),
        Some("grok"),
        Some("grok-sess-1"),
        None,
        None,
        true,
        None,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    assert_eq!(grok_fork["ok"], false);
    assert_eq!(grok_fork["error"], "fork_unsupported");
    assert!(clones.get("grok-fork-bad").is_none());

    // AGY --fork with omitted transport defaults to Persistent and sets pending_fork.
    let agy_fork_acp = handle_clone_adopt(
        &ctx,
        "lead-work",
        "AgyForkAcp",
        Some(9998),
        None,
        None,
        Some("agy-fork-acp"),
        Some("agy"),
        Some("11111111-2222-3333-4444-555555555555"),
        None,
        None,
        true,
        None,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    assert_eq!(agy_fork_acp["ok"], true);
    let rec_acp = clones.get("agy-fork-acp").unwrap();
    assert!(rec_acp.pending_fork);
    assert_eq!(
        rec_acp.transport,
        Some(crate::daemon_config::TransportMode::Persistent)
    );
    // Verify default transport resolution matrix.
    assert_eq!(
        resolve_clone_transport(ActiveEngine::Codex, false, None),
        Some(crate::daemon_config::TransportMode::Persistent)
    );
    assert_eq!(
        resolve_clone_transport(ActiveEngine::Agy, false, None),
        Some(crate::daemon_config::TransportMode::Persistent)
    );
    assert_eq!(
        resolve_clone_transport(
            ActiveEngine::Codex,
            false,
            Some(crate::daemon_config::TransportMode::OneShot),
        ),
        Some(crate::daemon_config::TransportMode::OneShot)
    );
    assert_eq!(
        resolve_clone_transport(ActiveEngine::Grok, false, None),
        None
    );
    assert_eq!(resolve_clone_transport(ActiveEngine::Agy, true, None), None);
    assert_eq!(
        clones.get("demo-project").unwrap().transport,
        Some(crate::daemon_config::TransportMode::Persistent)
    );
    // Verify clones.json backward-compat when `linked_roots` is omitted.
    let mut legacy_val = serde_json::to_value(&rec_acp).unwrap();
    legacy_val.as_object_mut().unwrap().remove("linked_roots");
    let parsed_legacy: CloneRecord = serde_json::from_value(legacy_val).unwrap();
    assert!(parsed_legacy.linked_roots.is_empty());

    // clone switch cycles codex -> grok -> agy -> codex preserving engine_sessions.
    let sw_grok = handle_clone_switch(&ctx, "demo-project", "grok", None, Some("high"));
    assert_eq!(sw_grok["ok"], true);
    assert_eq!(sw_grok["previous_engine"], "codex");
    assert_eq!(sw_grok["engine"], "grok");
    assert_eq!(sw_grok["effort"], "high");
    assert_eq!(sw_grok["engine_sessions"]["codex"], "codex-sess-999");
    assert_eq!(sw_grok["in_flight"], false);
    assert_eq!(sw_grok["effective_on"], "immediate");

    // In-flight clone switch/transport report `next_turn` without evicting live work.
    {
        let _busy = clones.enter_in_flight("demo-project");
        let sw_busy = handle_clone_switch(&ctx, "demo-project", "agy", None, None);
        assert_eq!(sw_busy["ok"], true);
        assert_eq!(sw_busy["previous_engine"], "grok");
        assert_eq!(sw_busy["engine"], "agy");
        assert_eq!(sw_busy["in_flight"], true);
        assert_eq!(sw_busy["effective_on"], "next_turn");
        assert_eq!(sw_busy["engine_sessions"]["codex"], "codex-sess-999");

        let tr_busy = handle_clone_transport(&ctx, "demo-project", "one_shot");
        assert_eq!(tr_busy["ok"], true);
        assert_eq!(tr_busy["transport"], "one_shot");
        assert_eq!(tr_busy["in_flight"], true);
        assert_eq!(tr_busy["effective_on"], "next_turn");
    }
    let tr_idle = handle_clone_transport(&ctx, "demo-project", "persistent");
    assert_eq!(tr_idle["ok"], true);
    assert_eq!(tr_idle["in_flight"], false);
    assert_eq!(tr_idle["effective_on"], "immediate");

    let sw_codex = handle_clone_switch(&ctx, "demo-project", "codex", Some("gpt-5.4"), None);
    assert_eq!(sw_codex["ok"], true);
    assert_eq!(sw_codex["previous_engine"], "agy");
    assert_eq!(sw_codex["engine"], "codex");
    assert_eq!(sw_codex["model"], "gpt-5.4");
    assert_eq!(sw_codex["in_flight"], false);
    assert_eq!(sw_codex["effective_on"], "immediate");
    assert_eq!(sw_codex["engine_sessions"]["codex"], "codex-sess-999");

    // desktop_proxy clone rejects clone switch.
    let sw_proxy = handle_clone_switch(&ctx, "billing-sync", "grok", None, None);
    assert_eq!(sw_proxy["ok"], false);
    assert_eq!(sw_proxy["error"], "clone_desktop_proxy_unsupported");

    // Archive with summary delivers auto-handback to owner queue (handback_sent == true),
    // while manual peer send from an archived clone remains blocked.
    let mut qs2 = BTreeMap::new();
    qs2.insert(
        "lead-work".to_owned(),
        DesktopQueue::open(&dir.join("q-lead-work")).unwrap(),
    );
    let hub2 = Arc::new(DesktopHub::new(qs2));
    let ctx_arch = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&ctx.daemon),
        hub: Some(Arc::clone(&hub2)),
        telemetry: Arc::clone(&ctx.telemetry),
        socket_path: ctx.socket_path.clone(),
        clients: ctx.clients.clone(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&clones),
        conv_locks: Arc::clone(&ctx.conv_locks),
        overrides: Arc::clone(&ctx.overrides),
        model_catalog: Arc::clone(&ctx.model_catalog),
        explicit_handbacks: Arc::clone(&ctx.explicit_handbacks),
        ask_store: Arc::clone(&ctx.ask_store),
        session_pool: Arc::clone(&ctx.session_pool),
        lifecycle_runner: Arc::new(
            super::super::super::lifecycle_hooks::LifecycleHookRunner::new(),
        ),
        wakes: Arc::new(super::super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::clone(&ctx.live),
        stopping: Arc::clone(&ctx.stopping),
    });
    let arch = handle_clone_archive(&ctx_arch, "demo-project", Some("夜间验收通过"));
    assert_eq!(arch["ok"], true);
    assert_eq!(arch["handback_sent"], true);
    assert_eq!(hub2.bot_statuses()[0]["pending"], 1);
    let manual_after_arch = super::super::super::peer_bus::handle_peer_send(
        &ctx_arch,
        "demo-project",
        "lead-work",
        "followup",
        None,
        "归档后手动发信应被拦",
        true,
    );
    assert_eq!(manual_after_arch["ok"], false);
    assert_eq!(manual_after_arch["error"], "peer_bus_clone_archived");
    let sw_arch = handle_clone_switch(&ctx_arch, "demo-project", "grok", None, None);
    assert_eq!(sw_arch["ok"], false);
    assert_eq!(sw_arch["error"], "clone_archived");

    // Rename active clone succeeds and updates registry + Discord thread; archived fails.
    let rn_arch = handle_clone_rename(&ctx_arch, "demo-project", "新标题");
    assert_eq!(rn_arch["ok"], false);
    assert_eq!(rn_arch["error"], "clone_archived");
    let _ = handle_clone_revive(&ctx_arch, "demo-project");
    let rn_ok = handle_clone_rename(&ctx_arch, "demo-project", "缺陷复盘");
    assert_eq!(rn_ok["ok"], true);
    assert_eq!(rn_ok["new_name"], "缺陷复盘");
    assert_eq!(rn_ok["thread_renamed"], true);
    assert_eq!(clones.get("demo-project").unwrap().name, "缺陷复盘");
    let rn_bad = handle_clone_rename(&ctx_arch, "demo-project", "   ");
    assert_eq!(rn_bad["ok"], false);
    assert_eq!(rn_bad["error"], "clone_name_invalid");

    // Verify V2.4 default 7-day auto-archive, title prefix helpers, and
    // THREAD_UPDATE bidirectional sync + anti-loop guards.
    assert_eq!(DEFAULT_THREAD_AUTO_ARCHIVE_MINS, 10080);
    assert_eq!(format_archived_thread_title("缺陷复盘"), "✅ 缺陷复盘");
    assert_eq!(
        format_archived_thread_title("✅ ✅ 缺陷复盘"),
        "✅ 缺陷复盘"
    );
    assert_eq!(strip_archived_title_prefix("✅ ✅ 缺陷复盘"), "缺陷复盘");
    let long_title = "a".repeat(120);
    let truncated = format_archived_thread_title(&long_title);
    assert!(truncated.starts_with("✅ "));
    assert_eq!(truncated.chars().count(), 100);

    let create_post = calls
        .lock()
        .unwrap()
        .iter()
        .find(|(m, p, _)| m == "POST" && p.ends_with("/threads"))
        .map(|(_, _, b)| b.clone())
        .unwrap();
    assert_eq!(create_post["auto_archive_duration"], 10080);

    // Wrong owner bot is ignored.
    let ev_cold = ThreadUpdateEvent {
        guild_id: 3,
        thread_id: 7777,
        name: Some("缺陷复盘".to_owned()),
        archived: true,
        locked: false,
    };
    assert_eq!(
        handle_thread_update_sync(&ctx_arch, "other-bot", &ev_cold, Instant::now()),
        ThreadSyncDecision::IgnoredWrongOwner
    );
    // Cold sleep (archived: true, locked: false) keeps clone Active.
    // Pass a timestamp past the post-revive echo window so cold sleep is exercised directly.
    let after_guard = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        handle_thread_update_sync(&ctx_arch, "lead-work", &ev_cold, after_guard),
        ThreadSyncDecision::IgnoredColdSleep
    );
    assert_eq!(
        clones.get("demo-project").unwrap().status,
        CloneStatus::Active
    );

    // Native Lock archives, strips bilateral links, renames with `✅ `,
    // and posts 1 silent L3 parent receipt WITHOUT waking the owner bot LLM.
    let before_hb = hub2.bot_statuses()[0]["pending"].as_u64().unwrap_or(0);
    let ev_lock = ThreadUpdateEvent {
        guild_id: 3,
        thread_id: 7777,
        name: Some("缺陷复盘".to_owned()),
        archived: true,
        locked: true,
    };
    calls.lock().unwrap().clear();
    assert_eq!(
        handle_thread_update_sync(&ctx_arch, "lead-work", &ev_lock, Instant::now()),
        ThreadSyncDecision::SyncedArchive
    );
    assert_eq!(
        clones.get("demo-project").unwrap().status,
        CloneStatus::Archived
    );
    assert_eq!(
        hub2.bot_statuses()[0]["pending"].as_u64().unwrap_or(0),
        before_hb
    );
    // Duplicate echo right after Lock is suppressed without a second silent receipt.
    assert_eq!(
        handle_thread_update_sync(&ctx_arch, "lead-work", &ev_lock, Instant::now()),
        ThreadSyncDecision::IgnoredSuppressed
    );
    assert_eq!(
        hub2.bot_statuses()[0]["pending"].as_u64().unwrap_or(0),
        before_hb
    );
    // Confirm rename happened BEFORE archive+lock, and 1 silent L3 receipt landed on parent channel 300.
    let lock_calls = calls.lock().unwrap().clone();
    let silent_receipts: Vec<_> = lock_calls
        .iter()
        .filter(|(m, p, b)| {
            m == "POST"
                && p == "/api/v10/channels/300/messages"
                && b.get("flags") == Some(&json!(FLAG_SUPPRESS_NOTIFICATIONS))
        })
        .collect();
    assert_eq!(silent_receipts.len(), 1);
    assert!(
        silent_receipts[0].2["content"]
            .as_str()
            .unwrap_or("")
            .starts_with("-# 🗄️ ")
    );
    let rename_pos = lock_calls
        .iter()
        .position(|(m, p, b)| {
            m == "PATCH" && p == "/api/v10/channels/7777" && b.get("name").is_some()
        })
        .unwrap();
    let arch_pos = lock_calls
        .iter()
        .position(|(m, p, b)| {
            m == "PATCH" && p == "/api/v10/channels/7777" && b.get("locked") == Some(&json!(true))
        })
        .unwrap();
    assert!(rename_pos < arch_pos);
    assert_eq!(lock_calls[rename_pos].2["name"], "✅ 缺陷复盘");

    // Opposite action (native Unlock) is NOT blocked by echo guard: revives and strips prefix.
    calls.lock().unwrap().clear();
    let ev_unlock = ThreadUpdateEvent {
        guild_id: 3,
        thread_id: 7777,
        name: Some("✅ 缺陷复盘".to_owned()),
        archived: false,
        locked: false,
    };
    assert_eq!(
        handle_thread_update_sync(&ctx_arch, "lead-work", &ev_unlock, Instant::now()),
        ThreadSyncDecision::SyncedRevive
    );
    assert_eq!(
        clones.get("demo-project").unwrap().status,
        CloneStatus::Active
    );
    assert_eq!(clones.get("demo-project").unwrap().name, "缺陷复盘");
    let unlock_calls = calls.lock().unwrap().clone();
    let unarch_pos = unlock_calls
        .iter()
        .position(|(m, p, b)| {
            m == "PATCH" && p == "/api/v10/channels/7777" && b.get("locked") == Some(&json!(false))
        })
        .unwrap();
    let restore_pos = unlock_calls
        .iter()
        .position(|(m, p, b)| {
            m == "PATCH" && p == "/api/v10/channels/7777" && b.get("name").is_some()
        })
        .unwrap();
    assert!(unarch_pos < restore_pos);
    assert_eq!(unlock_calls[restore_pos].2["name"], "缺陷复盘");

    // Live THREAD_UPDATE manual rename sync + 0-token L3 subtext lint + CLI anti-duplicate.
    let t_rename = Instant::now() + Duration::from_secs(10);
    calls.lock().unwrap().clear();
    let topo_before = crate::daemon::federation::topology_dirty_gen();
    let ev_ren_ok = ThreadUpdateEvent {
        guild_id: 3,
        thread_id: 7777,
        name: Some("支付链路压测复盘".to_owned()),
        archived: false,
        locked: false,
    };
    assert_eq!(
        handle_thread_update_sync(&ctx_arch, "lead-work", &ev_ren_ok, t_rename),
        ThreadSyncDecision::SyncedRename
    );
    assert_eq!(clones.get("demo-project").unwrap().name, "支付链路压测复盘");
    let persisted: Value = serde_json::from_slice(&fs::read(&clones.path).unwrap()).unwrap();
    assert_eq!(
        persisted["clones"]["demo-project"]["name"],
        "支付链路压测复盘"
    );
    assert!(crate::daemon::federation::topology_dirty_gen() > topo_before);
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
    );
    // Replaying the same synced title is a no-op.
    assert_eq!(
        handle_thread_update_sync(&ctx_arch, "lead-work", &ev_ren_ok, t_rename),
        ThreadSyncDecision::IgnoredAlreadyInState
    );

    // Non-compliant manual rename emits exactly 1 silent L3 `-# ⚠️ ` subtext.
    let topo_before_bad = crate::daemon::federation::topology_dirty_gen();
    let ev_ren_bad = ThreadUpdateEvent {
        guild_id: 3,
        thread_id: 7777,
        name: Some("🚀短".to_owned()),
        archived: false,
        locked: false,
    };
    assert_eq!(
        handle_thread_update_sync(&ctx_arch, "lead-work", &ev_ren_bad, t_rename),
        ThreadSyncDecision::SyncedRename
    );
    assert_eq!(clones.get("demo-project").unwrap().name, "🚀短");
    assert!(crate::daemon::federation::topology_dirty_gen() > topo_before_bad);
    let warn_posts: Vec<_> = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
        .cloned()
        .collect();
    assert_eq!(warn_posts.len(), 1);
    assert_eq!(warn_posts[0].2["flags"], json!(FLAG_SUPPRESS_NOTIFICATIONS));
    assert!(
        warn_posts[0].2["content"]
            .as_str()
            .unwrap_or("")
            .starts_with("-# ⚠️ ")
    );

    // Anti-duplicate: mid-PATCH echo with expected name is suppressed (0 L3 posts).
    calls.lock().unwrap().clear();
    clones.thread_sync_guards.lock().unwrap().clear();
    clones.begin_rename_sync(7777, "🔧短", t_rename);
    let ev_mid_echo = ThreadUpdateEvent {
        guild_id: 3,
        thread_id: 7777,
        name: Some("🔧短".to_owned()),
        archived: false,
        locked: false,
    };
    assert_eq!(
        handle_thread_update_sync(
            &ctx_arch,
            "lead-work",
            &ev_mid_echo,
            t_rename + Duration::from_secs(1)
        ),
        ThreadSyncDecision::IgnoredSuppressed
    );
    clones.clear_rename_sync(7777);
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
    );

    // CLI `handle_clone_rename` returns JSON `name_warnings` and suppresses its own echo.
    let rn_warn = handle_clone_rename(&ctx_arch, "demo-project", "🎯短");
    assert_eq!(rn_warn["ok"], true);
    assert!(
        rn_warn["name_warnings"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    );
    let ev_cli_echo = ThreadUpdateEvent {
        guild_id: 3,
        thread_id: 7777,
        name: Some("🎯短".to_owned()),
        archived: false,
        locked: false,
    };
    assert!(matches!(
        handle_thread_update_sync(
            &ctx_arch,
            "lead-work",
            &ev_cli_echo,
            Instant::now() + Duration::from_secs(1)
        ),
        ThreadSyncDecision::IgnoredAlreadyInState | ThreadSyncDecision::IgnoredSuppressed
    ));
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
    );

    // Manual rename within 8s to a DIFFERENT risky title is NOT suppressed.
    let ev_diff_bad = ThreadUpdateEvent {
        guild_id: 3,
        thread_id: 7777,
        name: Some("🔥旧".to_owned()),
        archived: false,
        locked: false,
    };
    assert_eq!(
        handle_thread_update_sync(
            &ctx_arch,
            "lead-work",
            &ev_diff_bad,
            Instant::now() + Duration::from_secs(2)
        ),
        ThreadSyncDecision::SyncedRename
    );
    let diff_posts: Vec<_> = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
        .cloned()
        .collect();
    assert_eq!(diff_posts.len(), 1);
    assert_eq!(diff_posts[0].2["flags"], json!(FLAG_SUPPRESS_NOTIFICATIONS));
    assert!(
        diff_posts[0].2["content"]
            .as_str()
            .unwrap_or("")
            .starts_with("-# ⚠️ ")
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn thread_sync_guard_handles_403_fallback_without_false_revive() {
    let dir = std::env::temp_dir().join(format!("batonbird-sync-guard-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let clones = CloneRegistry::open(&dir).unwrap();
    let t0 = Instant::now();
    // Simulate archive 403 fallback where Discord only accepted `archived: true, locked: false`.
    clones.begin_thread_sync(7777, t0);
    assert!(clones.should_suppress_thread_update(7777, false, t0 + Duration::from_secs(1)));
    assert!(clones.should_suppress_thread_update(7777, true, t0 + Duration::from_secs(1)));
    clones.finish_thread_sync(7777, false, false, t0 + Duration::from_secs(1));
    assert!(clones.should_suppress_thread_update(7777, false, t0 + Duration::from_secs(3)));
    assert!(!clones.should_suppress_thread_update(7777, true, t0 + Duration::from_secs(3)));
    // After TTL expires, nothing is suppressed.
    assert!(!clones.should_suppress_thread_update(7777, false, t0 + Duration::from_secs(10)));
    // Brief unarchive guard suppresses transient frames briefly (<= 500ms)
    // while allowing a real Unlock 1s later to revive immediately.
    clones.finish_thread_sync(7777, true, true, t0 + Duration::from_secs(10));
    assert!(clones.should_suppress_thread_update(
        7777,
        false,
        t0 + Duration::from_secs(10) + Duration::from_millis(100)
    ));
    assert!(clones.should_suppress_thread_update(
        7777,
        true,
        t0 + Duration::from_secs(10) + Duration::from_millis(100)
    ));
    assert!(!clones.should_suppress_thread_update(
        7777,
        false,
        t0 + Duration::from_secs(10) + Duration::from_millis(500)
    ));
    assert!(!clones.should_suppress_thread_update(7777, false, t0 + Duration::from_secs(11)));
    assert!(clones.should_suppress_thread_update(7777, true, t0 + Duration::from_secs(11)));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dedup_rename_and_429_skip_and_fast_unlock_after_lock() {
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };
    struct ArchiveMw {
        calls: Arc<Mutex<Vec<(String, String, Value)>>>,
        fail_first_rename: bool,
        rate_limit_rename: bool,
    }
    impl Middleware for ArchiveMw {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path = req.uri().path().to_owned();
            let mut bytes = Vec::new();
            let _ = std::io::Read::read_to_end(&mut req.into_body().into_reader(), &mut bytes);
            let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            let mut calls = self.calls.lock().unwrap();
            calls.push((method.clone(), path.clone(), body.clone()));
            let rename_count = calls
                .iter()
                .filter(|(m, _, b)| m == "PATCH" && b.get("name").is_some())
                .count();
            drop(calls);
            if method == "GET" && path == "/api/v10/users/@me" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))?);
            }
            if method == "PATCH" && body.get("name").is_some() {
                if self.rate_limit_rename {
                    return Ok(Response::builder().status(429).body(
                        Body::builder().data(
                            br#"{"message":"rate limited","retry_after":590.0,"global":false}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if self.fail_first_rename && rename_count == 1 {
                    return Ok(Response::builder()
                        .status(400)
                        .body(Body::builder().data(br#"{"code":50083}"#.to_vec()))?);
                }
            }
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(br#"{"id":"7777"}"#.to_vec()))?)
        }
    }

    let tid = Id::new(7777).unwrap();
    // 1. Deduplicated archive & revive skip redundant PATCH name calls.
    let calls1 = Arc::new(Mutex::new(Vec::new()));
    let api1 = DiscordPreview::connect(
        crate::preview::PreviewHttp::fixture(ArchiveMw {
            calls: Arc::clone(&calls1),
            fail_first_rename: false,
            rate_limit_rename: false,
        }),
        Id::new(11).unwrap(),
        |_| false,
    )
    .unwrap();
    assert_eq!(
        archive_and_rename_thread(&api1, tid, "Audit", Some("✅ Audit")),
        (true, true, false)
    );
    assert!(revive_and_restore_thread_title(
        &api1,
        tid,
        "Audit",
        Some("Audit")
    ));
    assert!(
        calls1
            .lock()
            .unwrap()
            .iter()
            .all(|(_, _, b)| b.get("name").is_none())
    );

    // 2. Rename 429 skips decoration gracefully and leaves global cooldown clear.
    let calls2 = Arc::new(Mutex::new(Vec::new()));
    let api2 = DiscordPreview::connect(
        crate::preview::PreviewHttp::fixture(ArchiveMw {
            calls: Arc::clone(&calls2),
            fail_first_rename: false,
            rate_limit_rename: true,
        }),
        Id::new(11).unwrap(),
        |_| false,
    )
    .unwrap();
    assert_eq!(
        archive_and_rename_thread(&api2, tid, "Audit", Some("Audit")),
        (true, true, false)
    );
    assert!(api2.blocked_until().is_none());

    // 3. Brief unarchive during archive does not block genuine Unlock 1s later.
    let calls3 = Arc::new(Mutex::new(Vec::new()));
    let api3 = DiscordPreview::connect(
        crate::preview::PreviewHttp::fixture(ArchiveMw {
            calls: Arc::clone(&calls3),
            fail_first_rename: true,
            rate_limit_rename: false,
        }),
        Id::new(11).unwrap(),
        |_| false,
    )
    .unwrap();
    let dir = std::env::temp_dir().join(format!("batonbird-fast-unlock-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let clones = CloneRegistry::open(&dir).unwrap();
    let t0 = Instant::now();
    let (_, locked, brief_unarch) = archive_and_rename_thread(&api3, tid, "Audit", Some("Audit"));
    assert!(locked && brief_unarch);
    clones.finish_thread_sync(tid.get(), locked, brief_unarch, t0);
    // Echo at 100ms is suppressed; genuine Unlock at 1s passes through.
    assert!(clones.should_suppress_thread_update(
        tid.get(),
        false,
        t0 + Duration::from_millis(100)
    ));
    assert!(!clones.should_suppress_thread_update(tid.get(), false, t0 + Duration::from_secs(1)));
    assert!(clones.should_suppress_thread_update(tid.get(), true, t0 + Duration::from_secs(1)));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn parse_thread_update_event_validates_guild_and_metadata() {
    let guild = Id::new(3).unwrap();
    let frame = json!({
        "t": "THREAD_UPDATE",
        "d": {
            "id": "7777",
            "guild_id": "3",
            "name": "✅ API Audit",
            "thread_metadata": {"archived": true, "locked": true}
        }
    });
    let ev = parse_thread_update_event(&frame, guild).unwrap();
    assert_eq!(ev.thread_id, 7777);
    assert_eq!(ev.name.as_deref(), Some("✅ API Audit"));
    assert!(ev.archived && ev.locked);
    assert!(parse_thread_update_event(&frame, Id::new(9).unwrap()).is_none());
}

#[test]
fn in_flight_ids_returns_sorted_active_clones_and_clears() {
    let dir = std::env::temp_dir().join(format!("batonbird-clone-inflight-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let clones = CloneRegistry::open(&dir).unwrap();
    assert!(clones.in_flight_ids().is_empty());

    let f_b = clones.in_flight_flag("clone-b");
    let f_a = clones.in_flight_flag("clone-a");
    let f_c = clones.in_flight_flag("clone-c");
    f_b.store(true, Ordering::Release);
    f_a.store(true, Ordering::Release);
    f_c.store(false, Ordering::Release);
    assert_eq!(clones.in_flight_ids(), vec!["clone-a", "clone-b"]);

    f_a.store(false, Ordering::Release);
    assert_eq!(clones.in_flight_ids(), vec!["clone-b"]);

    f_b.store(false, Ordering::Release);
    assert!(clones.in_flight_ids().is_empty());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn build_clone_identity_prompt_en_has_no_cjk() {
    let rec = CloneRecord {
        clone_id: "c-en".to_owned(),
        owner_bot: "owner".to_owned(),
        thread_id: 12345,
        parent_channel: 100,
        name: "Audit".to_owned(),
        engine: ActiveEngine::Agy,
        model: None,
        planner: None,
        effort: None,
        fast: None,
        transport: None,
        desktop_actor: None,
        desktop_conversation: None,
        desktop_transcript_path: None,
        trust_domain: "personal".to_owned(),
        cwd: PathBuf::from("/tmp"),
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        status: CloneStatus::Active,
        engine_sessions: BTreeMap::new(),
        last_active_engine: None,
        pending_fork: false,
        linked_clones: std::collections::BTreeSet::new(),
        linked_roots: std::collections::BTreeSet::new(),
        watermark: 0,
        created_epoch: 1,
        archived_epoch: None,
        mirror_desktop_turns: false,
        mirror_scope: crate::daemon_config::MirrorScope::default(),
        desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
        desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
        initial_brief: None,
        fencing_epoch: 0,
        teleport_id: None,
        pending_ir_hydration: false,
    };
    let en = build_clone_identity_prompt(&rec, "Owner", crate::i18n::Locale::En);
    assert!(en.contains("independent Clone Thread"));
    assert!(!en.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)));
    let zh = build_clone_identity_prompt(&rec, "主人", crate::i18n::Locale::ZhCn);
    assert!(zh.contains("独立分身"));

    for (policy, allow, needle_en, needle_zh) in [
        (
            crate::daemon_config::CloneToRootPolicy::OwnerOnly,
            vec![],
            "requires your owner or an explicit `clone link`",
            "需经本尊转交或先建 `clone link`",
        ),
        (
            crate::daemon_config::CloneToRootPolicy::Allowlist,
            vec!["batonbird".to_owned()],
            "allowlisted same-domain root bots (batonbird)",
            "同域白名单本尊（batonbird）",
        ),
        (
            crate::daemon_config::CloneToRootPolicy::SameDomain,
            vec![],
            "any same-domain non-restricted root bot in 1 hop",
            "1 跳直连同域内任意非受限本尊",
        ),
    ] {
        let p_en = build_clone_identity_prompt_with_policy(
            &rec,
            "Owner",
            policy,
            &allow,
            crate::i18n::Locale::En,
        );
        assert!(p_en.contains(needle_en));
        assert!(!p_en.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)));
        let p_zh = build_clone_identity_prompt_with_policy(
            &rec,
            "主人",
            policy,
            &allow,
            crate::i18n::Locale::ZhCn,
        );
        assert!(p_zh.contains(needle_zh));
    }
}

#[test]
fn clone_spawn_and_adopt_add_owner_as_thread_member_and_tolerate_403() {
    use std::io::Read;
    struct MemberMock {
        member_status: Arc<std::sync::atomic::AtomicU16>,
        calls: Arc<Mutex<Vec<(String, String)>>>,
    }
    impl ureq::middleware::Middleware for MemberMock {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path = req.uri().path().to_owned();
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            if path == "/api/v10/users/@me" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(br#"{"id":"50","bot":true}"#.to_vec()))?);
            }
            self.calls
                .lock()
                .unwrap()
                .push((method.clone(), path.clone()));
            if method == "POST" && path.ends_with("/threads") {
                let body = if self.member_status.load(Ordering::Acquire) == 204 {
                    br#"{"id":"9101","type":11}"#.to_vec()
                } else {
                    br#"{"id":"9102","type":11}"#.to_vec()
                };
                return Ok(ureq::http::Response::builder()
                    .status(201)
                    .body(ureq::Body::builder().data(body))?);
            }
            if method == "PUT" && path.contains("/thread-members/") {
                let code = self.member_status.load(Ordering::Acquire);
                return Ok(ureq::http::Response::builder()
                    .status(code)
                    .body(ureq::Body::builder().data(Vec::new()))?);
            }
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(br#"{"id":"9999"}"#.to_vec()))?)
        }
    }
    let dir = temp_dir("spawn-member");
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 42,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "lead-work", "bot": 50, "display_name": "Lead", "keychain_service": "s", "keychain_account": "j"}
        ],
        "routes": [{
            "lane_key": "lead-work-solo",
            "channel": 300,
            "bot_actor": "lead-work",
            "trust_domain": "company",
            "surface": {"kind": "private_solo"},
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": dir.join("q-lead-work"),
                "conversation": "33333333-2222-3333-4444-555555555555",
                "workspace_root": dir
            }
        }]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let member_status = Arc::new(std::sync::atomic::AtomicU16::new(204));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let api = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(MemberMock {
                member_status: Arc::clone(&member_status),
                calls: Arc::clone(&calls),
            }),
            Id::new(50).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let mut clients = BTreeMap::new();
    clients.insert("lead-work".to_owned(), api);
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: None,
        telemetry: Arc::new(super::super::super::telemetry::DaemonTelemetry::new(
            &daemon,
        )),
        socket_path: dir.join("d.sock"),
        clients,
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::new(CloneRegistry::open(&dir.join("state")).unwrap()),
        conv_locks: Arc::new(ConversationLocks::default()),
        overrides: Arc::new(RuntimeOverridesStore::open(&dir.join("state"))),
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
        live: Arc::new(AtomicBool::new(false)),
        stopping: Arc::new(AtomicBool::new(false)),
    });

    let ok_204 = handle_clone_spawn(
        &ctx,
        "lead-work",
        "Spawn Ok",
        "codex",
        None,
        None,
        None,
        None,
        false,
        None,
        false,
        None,
        "Check sidebar",
    );
    assert_eq!(ok_204["ok"], true);
    assert_eq!(ok_204["clone"]["thread_id"], 9101);

    member_status.store(403, Ordering::Release);
    let ok_403_spawn = handle_clone_spawn(
        &ctx,
        "lead-work",
        "Spawn Warn",
        "codex",
        None,
        None,
        None,
        None,
        false,
        None,
        false,
        None,
        "Tolerate 403",
    );
    assert_eq!(ok_403_spawn["ok"], true);
    assert_eq!(ok_403_spawn["clone"]["thread_id"], 9102);

    let ok_403_adopt = handle_clone_adopt(
        &ctx,
        "lead-work",
        "Adopt Warn",
        Some(9200),
        None,
        None,
        Some("adopt-warn"),
        Some("codex"),
        Some("codex-sess-1"),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    assert_eq!(ok_403_adopt["ok"], true);

    let recorded = calls.lock().unwrap();
    assert!(
        recorded
            .iter()
            .any(|(m, p)| m == "PUT" && p == "/api/v10/channels/9101/thread-members/42")
    );
    assert!(
        recorded
            .iter()
            .any(|(m, p)| m == "PUT" && p == "/api/v10/channels/9102/thread-members/42")
    );
    assert!(
        recorded
            .iter()
            .any(|(m, p)| m == "PUT" && p == "/api/v10/channels/9200/thread-members/42")
    );
    let _ = fs::remove_dir_all(&dir);
}
