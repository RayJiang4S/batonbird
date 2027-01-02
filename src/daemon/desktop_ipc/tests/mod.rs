mod lifecycle;
mod send;
mod sidecar;

use super::super::telemetry::DaemonTelemetry;
use super::DesktopIpcContext;
use super::sidecar::DESKTOP_GUARD_STARTUP_GRACE_SECS;
use crate::daemon_config::DaemonConfig;
use crate::daemon_config::ValidatedDaemon;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

pub(super) fn make_ctx(dir: &std::path::Path) -> Arc<DesktopIpcContext> {
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "bot-a", "bot": 10, "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
        ],
        "routes": [
            {
                "lane_key": "bot-a-solo",
                "channel": 100,
                "bot_actor": "bot-a",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": dir,
                    "executable": crate::platform::paths::test_dummy_executable(),
                    "conversation": "11111111-2222-3333-4444-555555555555",
                    "profile": 7,
                    "worker": 6,
                    "models": ["neon"]
                }
            },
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
    let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
        &state_dir,
    ));
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    telemetry.advance_uptime_for_test(DESKTOP_GUARD_STARTUP_GRACE_SECS);
    Arc::new(DesktopIpcContext {
        daemon,
        hub: None,
        telemetry,
        socket_path: dir.join("test.sock"),
        clients: BTreeMap::new(),
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones,
        conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
        overrides,
        model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        )),
        explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
        ask_store: Arc::new(super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
        lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    })
}
