//! Unit and end-to-end mock tests for External Voice & Text Ingress (`v0.24.0`).
mod auth;
mod dispatch;
mod federation;
mod lint;
mod router;

use super::*;
use crate::{
    daemon::clone::{CloneRecord, CloneStatus},
    daemon_config::{DaemonConfig, ValidatedDaemon},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Read,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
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
