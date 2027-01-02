use super::super::auth::IngressTokenRegistry;
use super::super::*;
use super::{mk_headless_clone, unique_dir};
use crate::daemon::clone::CloneRegistry;
use crate::daemon::media::TranscriptEchoStore;
use crate::preview::{DiscordPreview, PreviewHttp};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::num::NonZeroU64 as Id;
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
