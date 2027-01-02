mod lifecycle;
mod runtime;

use crate::{
    daemon_config::{DaemonConfig, ValidatedDaemon},
    neon::{MODEL, PLANNER},
};
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-clone-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn make_daemon(dir: &Path) -> ValidatedDaemon {
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "lead-main", "bot": 40, "display_name": "👑 主控助理", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "batonbird", "bot": 2, "display_name": "🐦 接力鸟", "keychain_service": "s", "keychain_account": "b"},
            {"actor_key": "lead-work", "bot": 50, "display_name": "💼 工作助理", "keychain_service": "s", "keychain_account": "j"}
        ],
        "routes": [
            {
                "lane_key": "lead-main-solo",
                "channel": 100,
                "bot_actor": "lead-main",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-lead-main"),
                    "conversation": "11111111-2222-3333-4444-555555555555",
                    "workspace_root": dir
                }
            },
            {
                "lane_key": "batonbird-solo",
                "channel": 200,
                "bot_actor": "batonbird",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": dir,
                    "executable": crate::platform::paths::test_dummy_executable(),
                    "conversation": "22222222-2222-3333-4444-555555555555",
                    "profile": 7,
                    "worker": 6,
                    "models": [MODEL, PLANNER],
                    "add_dirs": [dir]
                }
            },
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
        ]
    });
    ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
    )
    .unwrap()
}
