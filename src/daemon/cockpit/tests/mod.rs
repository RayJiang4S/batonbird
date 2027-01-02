mod render;
mod state;

use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "batonbird-cockpit-{tag}-{}-{}",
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

fn base_config(dir: &Path, cockpit_json: Value) -> Value {
    json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "cockpit": cockpit_json,
        "bots": [
            {"actor_key": "ops", "bot": 40, "display_name": "Ops", "keychain_service": "s", "keychain_account": "a"}
        ],
        "routes": [
            {
                "lane_key": "ops-solo",
                "channel": 100,
                "bot_actor": "ops",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-ops"),
                    "conversation": "11111111-2222-3333-4444-555555555555",
                    "workspace_root": dir
                }
            },
            {
                "lane_key": "ops-shared",
                "channel": 200,
                "bot_actor": "ops",
                "trust_domain": "family_restricted",
                "surface": {
                    "kind": "shared_locked",
                    "allowed_senders": [1],
                    "require_mention": true
                },
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-ops-s"),
                    "conversation": "22222222-2222-3333-4444-555555555555",
                    "workspace_root": dir
                }
            }
        ]
    })
}
