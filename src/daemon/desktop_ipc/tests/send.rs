use super::super::super::telemetry::DaemonTelemetry;
use super::super::DesktopIpcContext;
use super::super::dispatch::handle_desktop_ipc;
use super::super::send::handle_desktop_send_ex;
use super::super::send::handle_desktop_send_with_mentions;
use super::make_ctx;
use crate::daemon_config::DaemonConfig;
use crate::daemon_config::ValidatedDaemon;
use crate::desktop_pull::DesktopHub;
use crate::desktop_pull::DesktopIpcRequest;
use crate::desktop_pull::DesktopQueueItem;
use crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::num::NonZeroU64 as Id;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

#[test]
fn desktop_send_enforces_l1_l2_l3_and_closes_active_explicit_trace() {
    use std::io::Read as _;
    use std::sync::atomic::Ordering;
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };
    let dir = std::env::temp_dir().join(format!("batonbird-ipc-badge-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let posts = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let seq = Arc::new(std::sync::atomic::AtomicU64::new(600));
    struct MockBadgeDiscord(
        Arc<std::sync::Mutex<Vec<Value>>>,
        Arc<std::sync::atomic::AtomicU64>,
    );
    impl Middleware for MockBadgeDiscord {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let method = req.method().to_string();
            let path = req.uri().path().to_owned();
            let body = match (method.as_str(), path.as_str()) {
                ("GET", "/api/v10/users/@me") => json!({"id":"20","bot":true}),
                ("GET", "/api/v10/guilds/3") => {
                    json!({"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]})
                }
                ("GET", "/api/v10/guilds/3/members/20") => {
                    json!({"user":{"id":"20","bot":true},"roles":[]})
                }
                ("GET", "/api/v10/channels/200") => json!({
                    "id":"200","guild_id":"3","type":0,
                    "permission_overwrites":[
                        {"id":"3","type":0,"deny":"1024","allow":"0"},
                        {"id":"1","type":1,"allow":"1024","deny":"0"},
                        {"id":"20","type":1,"allow":"68608","deny":"0"}
                    ]
                }),
                ("GET", "/api/v10/channels/200/messages/500") => json!({
                    "channel_id":"200","id":"500","content":"hi","author":{"id":"1"},"type":0,
                    "timestamp":"now","tts":false,"mention_everyone":false,
                    "attachments":[],"embeds":[],"edited_timestamp":null,"flags":0
                }),
                ("POST", "/api/v10/channels/200/messages") => {
                    let mut buf = Vec::new();
                    let _ = req.into_body().into_reader().read_to_end(&mut buf);
                    let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                    self.0.lock().unwrap().push(payload.clone());
                    let id = self.1.fetch_add(1, Ordering::AcqRel);
                    json!({
                        "channel_id":"200","id":id.to_string(),"author":{"id":"20","bot":true},
                        "content":payload["content"],"type": if payload.get("message_reference").is_some() { 19 } else { 0 },
                        "flags":payload["flags"],"timestamp":"now","tts":false,"mention_everyone":false,
                        "attachments":[],"embeds":[],"edited_timestamp":null,
                        "nonce":payload["nonce"],"message_reference":payload["message_reference"]
                    })
                }
                ("POST", "/api/v10/channels/200/typing") => {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(Vec::new()))?);
                }
                _ => json!({"id":"900","channel_id":"200"}),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(body.to_string().into_bytes()))?)
        }
    }

    let api = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(MockBadgeDiscord(Arc::clone(&posts), seq)),
            Id::new(20).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let template = make_ctx(&dir);
    let mut clients = BTreeMap::new();
    clients.insert("bot-d".to_owned(), Arc::clone(&api));
    let mut queues = BTreeMap::new();
    queues.insert(
        "bot-d".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(queues));
    let base = DesktopIpcContext {
        daemon: Arc::clone(&template.daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::clone(&template.telemetry),
        socket_path: template.socket_path.clone(),
        clients,
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&template.clones),
        conv_locks: Arc::clone(&template.conv_locks),
        overrides: Arc::clone(&template.overrides),
        model_catalog: Arc::clone(&template.model_catalog),
        explicit_handbacks: Arc::clone(&template.explicit_handbacks),
        ask_store: Arc::clone(&template.ask_store),
        session_pool: Arc::clone(&template.session_pool),
        lifecycle_runner: Arc::new(
            super::super::super::lifecycle_hooks::LifecycleHookRunner::new(),
        ),
        wakes: Arc::new(super::super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::clone(&template.live),
        stopping: Arc::clone(&template.stopping),
    };

    // 1. L3 --silent strips owner mention and sets flags=4096 + replied_user=false.
    let r_l3 = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        None,
        Some("quiet note"),
        None,
        None,
        true,
        false,
        true,
        false,
        false,
    )
    .unwrap();
    assert_eq!(r_l3["ok"], true);
    {
        let p = posts.lock().unwrap();
        assert_eq!(p[0]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(
            p[0]["allowed_mentions"],
            json!({"parse":[], "replied_user":false})
        );
        assert_eq!(p[0]["content"], "quiet note");
    }
    posts.lock().unwrap().clear();

    // 2. L2 --badge-only sets flags=4096 + users:["1"] + bottom `-# <@1>`.
    let r_l2 = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        None,
        Some("digest"),
        None,
        None,
        false,
        true,
        false,
        false,
        false,
    )
    .unwrap();
    assert_eq!(r_l2["ok"], true);
    {
        let p = posts.lock().unwrap();
        assert_eq!(p[0]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(
            p[0]["allowed_mentions"],
            json!({"parse":[], "users":["1"], "replied_user":false})
        );
        assert_eq!(p[0]["content"], "digest\n-# <@1>");
    }
    posts.lock().unwrap().clear();

    // 2b. Bare proactive `send` stays flags=0; `--mention-bot` auto-adds 4096; `--mention owner` stays 0.
    let r_bare = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        None,
        Some("bare notice"),
        None,
        None,
        false,
        false,
        false,
        false,
        false,
    )
    .unwrap();
    assert_eq!(r_bare["ok"], true);
    let r_peer_ping = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        None,
        Some("check this"),
        None,
        Some(77),
        false,
        false,
        false,
        false,
        false,
    )
    .unwrap();
    assert_eq!(r_peer_ping["ok"], true);
    let r_owner_ping = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        None,
        Some("heads up"),
        None,
        None,
        true,
        false,
        false,
        false,
        false,
    )
    .unwrap();
    assert_eq!(r_owner_ping["ok"], true);
    {
        let p = posts.lock().unwrap();
        assert_eq!(p[0]["flags"], 0);
        assert_eq!(p[1]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(p[1]["allowed_mentions"]["users"], json!(["77"]));
        assert_eq!(p[2]["flags"], 0);
        assert_eq!(p[2]["allowed_mentions"]["users"], json!(["1"]));
    }
    posts.lock().unwrap().clear();

    // 3. Proactive `send` closes an active explicit trace card on the same channel!
    let item = DesktopQueueItem {
        seq: 1,
        bot: "bot-d".to_owned(),
        lane_key: "bot-d-solo".to_owned(),
        guild: 3,
        channel: 200,
        channel_alias: Some("solo".to_owned()),
        msg_id: 500,
        reference_id: None,
        sender_id: 1,
        sender_is_bot: false,
        sender_actor: None,
        sender_label: "Owner".to_owned(),
        content: "hi".to_owned(),
        prompt: "hi".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        chain_root: 500,
        hop: 0,
        effective_max_hops: 0,
        one_way_wakeup: false,
        received_epoch: 100,
        trace_channel: 200,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    let _ = hub.enqueue_inbound(
        item,
        Arc::clone(&api),
        None,
        None,
        None,
        Duration::from_secs(60),
    );
    // Claim via wait so explicit trace starts.
    let _ = hub.wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &base.stopping);
    assert!(hub.has_active_trace("bot-d"));
    let r_send = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        None,
        Some("proactive status"),
        None,
        None,
        true,
        false,
        false,
        false,
        false,
    )
    .unwrap();
    assert_eq!(r_send["ok"], true);
    assert!(!hub.has_active_trace("bot-d"));
    {
        let p = posts.lock().unwrap();
        assert_eq!(p[0]["content"], "proactive status\n-# <@1>");
        assert_eq!(p[0]["allowed_mentions"]["users"], json!(["1"]));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn desktop_reply_after_wait_replace_preserves_reference_and_replied_user_badge() {
    use std::io::Read as _;
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };
    let dir = std::env::temp_dir().join(format!(
        "batonbird-desktop-reply-replace-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let posts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let seq = Arc::new(AtomicU64::new(900));
    struct CapturePost(Arc<Mutex<Vec<Value>>>, Arc<AtomicU64>);
    impl Middleware for CapturePost {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let path = req.uri().path().to_owned();
            let method = req.method().as_str().to_owned();
            let body = match (method.as_str(), path.as_str()) {
                ("GET", "/api/v10/users/@me") => json!({"id":"20","bot":true}),
                ("GET", "/api/v10/guilds/3") => {
                    json!({"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]})
                }
                ("GET", "/api/v10/guilds/3/members/20") => {
                    json!({"user":{"id":"20","bot":true},"roles":[]})
                }
                ("GET", "/api/v10/channels/200") => json!({
                    "id":"200","guild_id":"3","type":0,
                    "permission_overwrites":[
                        {"id":"3","type":0,"deny":"1024","allow":"0"},
                        {"id":"1","type":1,"allow":"1024","deny":"0"},
                        {"id":"20","type":1,"allow":"68608","deny":"0"}
                    ]
                }),
                ("POST", "/api/v10/channels/200/messages") => {
                    let mut buf = Vec::new();
                    let _ = req.into_body().into_reader().read_to_end(&mut buf);
                    let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                    self.0.lock().unwrap().push(payload);
                    let id = self.1.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    json!({"id": id.to_string(), "channel_id": "200"})
                }
                _ => {
                    let id = self.1.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    json!({"id": id.to_string(), "channel_id": "200"})
                }
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(body.to_string().into_bytes()))?)
        }
    }
    let api = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(CapturePost(Arc::clone(&posts), seq)),
            Id::new(20).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let template = make_ctx(&dir);
    let mut clients = BTreeMap::new();
    clients.insert("bot-d".to_owned(), Arc::clone(&api));
    let mut queues = BTreeMap::new();
    queues.insert(
        "bot-d".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-r")).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(queues));
    let base = DesktopIpcContext {
        daemon: Arc::clone(&template.daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::clone(&template.telemetry),
        socket_path: template.socket_path.clone(),
        clients,
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::clone(&template.clones),
        conv_locks: Arc::clone(&template.conv_locks),
        overrides: Arc::clone(&template.overrides),
        model_catalog: Arc::clone(&template.model_catalog),
        explicit_handbacks: Arc::clone(&template.explicit_handbacks),
        ask_store: Arc::clone(&template.ask_store),
        session_pool: Arc::clone(&template.session_pool),
        lifecycle_runner: Arc::new(
            super::super::super::lifecycle_hooks::LifecycleHookRunner::new(),
        ),
        wakes: Arc::new(super::super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::clone(&template.live),
        stopping: Arc::clone(&template.stopping),
    };

    let mk_item = |msg_id: u64, sender_id: u64, sender_is_bot: bool| DesktopQueueItem {
        seq: 0,
        bot: "bot-d".to_owned(),
        lane_key: "bot-d-solo".to_owned(),
        guild: 3,
        channel: 200,
        channel_alias: Some("solo".to_owned()),
        msg_id,
        reference_id: None,
        sender_id,
        sender_is_bot,
        sender_actor: None,
        sender_label: "Sender".to_owned(),
        content: "ping".to_owned(),
        prompt: "ping".to_owned(),
        is_collab: false,
        deliver_to_home: false,
        chain_root: msg_id,
        hop: 0,
        effective_max_hops: 0,
        one_way_wakeup: false,
        received_epoch: 100,
        trace_channel: 200,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };

    // Case 1: Human message claimed, then `wait --replace` clears `in_flight`.
    let _ = hub.enqueue_local_notify(mk_item(500, 1, false)).unwrap();
    let claimed = hub
        .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &base.stopping)
        .unwrap();
    assert_eq!(claimed["item"]["msg_id"], 500);
    let cleared = hub
        .wait_for_next(
            "bot-d",
            true,
            Some(Duration::from_millis(20)),
            &base.stopping,
        )
        .unwrap();
    assert_eq!(cleared["error"], "timeout");
    assert!(hub.in_flight("bot-d").is_none());

    let r1 = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        Some(500),
        Some("reply after wait replace"),
        None,
        None,
        false,
        false,
        false,
        false,
        true,
    )
    .unwrap();
    assert_eq!(r1["ok"], true);
    assert!(r1.get("reply").is_some());
    {
        let p = posts.lock().unwrap();
        assert_eq!(p[0]["message_reference"]["message_id"], "500");
        assert_eq!(
            p[0]["allowed_mentions"],
            json!({"parse":[], "replied_user":true})
        );
        assert_eq!(p[0]["flags"], 0);
        assert_eq!(p[0]["content"], "reply after wait replace");
    }
    posts.lock().unwrap().clear();

    // Case 2: Second explicit reply to the same message succeeds with reference + badge.
    let r2 = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        Some(500),
        Some("follow-up reply"),
        None,
        None,
        false,
        false,
        false,
        false,
        true,
    )
    .unwrap();
    assert_eq!(r2["ok"], true);
    {
        let p = posts.lock().unwrap();
        assert_eq!(p[0]["message_reference"]["message_id"], "500");
        assert_eq!(
            p[0]["allowed_mentions"],
            json!({"parse":[], "replied_user":true})
        );
    }
    posts.lock().unwrap().clear();

    // Case 3: Cache-miss explicit `--reply-to 999` (e.g. post-restart) across L1/L2/L3.
    let _ = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        Some(999),
        Some("l1 miss"),
        None,
        None,
        false,
        false,
        false,
        false,
        true,
    )
    .unwrap();
    let _ = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        Some(999),
        Some("l2 miss"),
        None,
        None,
        false,
        true,
        false,
        false,
        true,
    )
    .unwrap();
    let _ = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        Some(999),
        Some("l3 miss"),
        None,
        None,
        true,
        false,
        true,
        false,
        true,
    )
    .unwrap();
    {
        let p = posts.lock().unwrap();
        assert_eq!(p[0]["message_reference"]["message_id"], "999");
        assert_eq!(p[0]["flags"], 0);
        assert_eq!(
            p[0]["allowed_mentions"],
            json!({"parse":[], "replied_user":true})
        );
        assert_eq!(p[0]["content"], "l1 miss");

        assert_eq!(p[1]["message_reference"]["message_id"], "999");
        assert_eq!(p[1]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(
            p[1]["allowed_mentions"],
            json!({"parse":[], "users":["1"], "replied_user":false})
        );
        assert_eq!(p[1]["content"], "l2 miss\n-# <@1>");

        assert_eq!(p[2]["message_reference"]["message_id"], "999");
        assert_eq!(p[2]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(
            p[2]["allowed_mentions"],
            json!({"parse":[], "replied_user":false})
        );
        assert_eq!(p[2]["content"], "l3 miss");
    }
    posts.lock().unwrap().clear();

    // Case 4: Bot message after `wait --replace` keeps reference and `replied_user: false`.
    let _ = hub.enqueue_local_notify(mk_item(600, 77, true)).unwrap();
    let _ = hub.wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &base.stopping);
    let _ = hub.wait_for_next(
        "bot-d",
        true,
        Some(Duration::from_millis(20)),
        &base.stopping,
    );
    let r4 = handle_desktop_send_ex(
        &base,
        &hub,
        "bot-d",
        Some("solo"),
        Some(600),
        Some("ack bot"),
        None,
        None,
        false,
        false,
        false,
        false,
        true,
    )
    .unwrap();
    assert_eq!(r4["ok"], true);
    {
        let p = posts.lock().unwrap();
        assert_eq!(p[0]["message_reference"]["message_id"], "600");
        assert_eq!(
            p[0]["allowed_mentions"],
            json!({"parse":[], "replied_user":false})
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn desktop_collab_bot_replies_suppress_push_on_home_bridge_and_inline() {
    fn mock_discord_msg(ch_id: &str, msg_id: usize, req_body: &Value) -> Value {
        let mut m = json!({
            "id": msg_id.to_string(),
            "channel_id": ch_id,
            "author": {"id": "20", "bot": true},
            "content": req_body.get("content").cloned().unwrap_or(json!("")),
            "flags": req_body.get("flags").cloned().unwrap_or(json!(0)),
            "timestamp": "now",
            "tts": false,
            "mention_everyone": false,
            "attachments": [],
            "embeds": [],
            "edited_timestamp": Value::Null,
        });
        if let Some(nonce) = req_body.get("nonce") {
            m["nonce"] = nonce.clone();
        }
        if let Some(r) = req_body
            .get("message_reference")
            .and_then(|v| v.as_object())
        {
            m["type"] = json!(19);
            m["message_reference"] = json!({
                "channel_id": r.get("channel_id").cloned().unwrap_or(json!(ch_id)),
                "message_id": r.get("message_id").cloned().unwrap_or(json!("0")),
            });
        } else {
            m["type"] = json!(0);
        }
        m
    }
    struct CollabFixture(Arc<Mutex<Vec<(String, Value)>>>);
    impl ureq::middleware::Middleware for CollabFixture {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().to_string();
            let path = req.uri().path().to_owned();
            let mut buf = Vec::new();
            use std::io::Read;
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            if path == "/api/v10/users/@me" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(br#"{"id":"20","bot":true}"#.to_vec()))?);
            }
            if method == "GET" {
                if path == "/api/v10/guilds/3" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(
                            br#"{"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if path == "/api/v10/guilds/3/roles" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(br#"[{"id":"3","permissions":"0"}]"#.to_vec()),
                    )?);
                }
                if path == "/api/v10/channels/200" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(
                            br#"{"id":"200","guild_id":"3","type":0,"permission_overwrites":[{"id":"3","type":0,"deny":"1024","allow":"0"},{"id":"1","type":1,"allow":"1024","deny":"0"},{"id":"20","type":1,"allow":"68608","deny":"0"}]}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if path == "/api/v10/channels/300" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(
                            br#"{"id":"300","guild_id":"3","type":0,"permission_overwrites":[{"id":"3","type":0,"deny":"1024","allow":"0"},{"id":"1","type":1,"allow":"1024","deny":"0"},{"id":"20","type":1,"allow":"68608","deny":"0"},{"id":"10","type":1,"allow":"68608","deny":"0"}]}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if path == "/api/v10/channels/301" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(
                            br#"{"id":"301","guild_id":"3","type":0,"permission_overwrites":[{"id":"3","type":0,"deny":"1024","allow":"0"},{"id":"1","type":1,"allow":"1024","deny":"0"},{"id":"20","type":1,"allow":"68608","deny":"0"},{"id":"10","type":1,"allow":"68608","deny":"0"}]}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if path == "/api/v10/channels/300/messages/900" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(
                            br#"{"channel_id":"300","id":"900","content":"handoff","author":{"id":"10","bot":true},"type":0,"timestamp":"now","tts":false,"mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,"flags":0}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if path == "/api/v10/channels/301/messages/950" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(
                            br#"{"channel_id":"301","id":"950","content":"ping","author":{"id":"10","bot":true},"type":0,"timestamp":"now","tts":false,"mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,"flags":0}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if path.contains("/messages/")
                    && let Some(id_str) = path.rsplit('/').next()
                    && let Ok(msg_num) = id_str.parse::<usize>()
                    && msg_num >= 1200
                {
                    let rows = self.0.lock().unwrap();
                    if let Some((p, body)) = rows.get(msg_num - 1200) {
                        let ch_id = p
                            .strip_prefix("/api/v10/channels/")
                            .and_then(|s| s.split('/').next())
                            .unwrap_or("300");
                        let m = mock_discord_msg(ch_id, msg_num, body);
                        let data = serde_json::to_vec(&m).unwrap_or_else(|_| b"{}".to_vec());
                        return Ok(ureq::http::Response::builder()
                            .status(200)
                            .body(ureq::Body::builder().data(data))?);
                    }
                }
                if path.contains("/messages") {
                    let rows = self.0.lock().unwrap();
                    let ch_prefix = path.split("/messages").next().unwrap_or("");
                    let ch_id = ch_prefix
                        .strip_prefix("/api/v10/channels/")
                        .unwrap_or("300");
                    let mut msgs = Vec::new();
                    for (idx, (p, body)) in rows.iter().enumerate() {
                        if p == &format!("{ch_prefix}/messages") {
                            msgs.push(mock_discord_msg(ch_id, 1200 + idx, body));
                        }
                    }
                    let data = serde_json::to_vec(&msgs).unwrap_or_else(|_| b"[]".to_vec());
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(data))?);
                }
                if path.contains("/members/") {
                    let uid = path.rsplit('/').next().unwrap_or("1");
                    let is_bot = uid == "20" || uid == "10";
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(
                            format!(r#"{{"user":{{"id":"{uid}","bot":{is_bot}}},"roles":[]}}"#)
                                .into_bytes(),
                        ),
                    )?);
                }
            }
            let val: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
            let mut rows = self.0.lock().unwrap();
            let id = 1200 + rows.len();
            let ch_id = path
                .strip_prefix("/api/v10/channels/")
                .and_then(|s| s.split('/').next())
                .unwrap_or("300");
            let resp = mock_discord_msg(ch_id, id, &val);
            rows.push((path.clone(), val));
            let data = serde_json::to_vec(&resp).unwrap_or_else(|_| b"{}".to_vec());
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(data))?)
        }
    }
    let dir = std::env::temp_dir().join(format!(
        "batonbird-dipc-collab-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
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
                "lane_key": "bot-d-solo",
                "channel": 200,
                "bot_actor": "bot-d",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-d"),
                    "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                }
            },
            {
                "lane_key": "bot-d-collab",
                "channel": 300,
                "bot_actor": "bot-d",
                "surface": {
                    "kind": "private_collab",
                    "peers": ["bot-a"],
                    "deliver_to_home": true
                },
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-d"),
                    "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                }
            },
            {
                "lane_key": "bot-d-collab-inline",
                "channel": 301,
                "bot_actor": "bot-d",
                "surface": {
                    "kind": "private_collab",
                    "peers": ["bot-a"],
                    "deliver_to_home": false
                },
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
    let clones = Arc::new(super::super::super::clone::CloneRegistry::open(&state_dir).unwrap());
    let posts = Arc::new(Mutex::new(Vec::new()));
    let api = Arc::new(
        DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(CollabFixture(Arc::clone(&posts))),
            Id::new(20).unwrap(),
            |_| false,
        )
        .unwrap(),
    );
    let mut clients = BTreeMap::new();
    clients.insert("bot-d".to_owned(), Arc::clone(&api));
    let mut queues = BTreeMap::new();
    queues.insert(
        "bot-d".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
    );
    let hub = Arc::new(DesktopHub::new(queues));
    let home_dir = state_dir.join("home");
    std::fs::create_dir_all(&home_dir).unwrap();
    let mut homes = BTreeMap::new();
    homes.insert(
        "bot-d".to_owned(),
        (
            Id::new(200).unwrap(),
            home_dir,
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
        ),
    );
    let ctx = DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        socket_path: dir.join("test.sock"),
        clients,
        homes,
        hub: Some(Arc::clone(&hub)),
        lane_contexts: BTreeMap::new(),
        telemetry: Arc::new(super::super::super::telemetry::DaemonTelemetry::new(
            &daemon,
        )),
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
        ask_store: Arc::new(super::super::super::ask::AskStore::new()),
        session_pool: Arc::new(super::super::super::session_pool::EngineSessionPool::new()),
        explicit_handbacks: Arc::new(
            super::super::super::peer_bus::ExplicitHandbackTracker::default(),
        ),
        lifecycle_runner: Arc::new(
            super::super::super::lifecycle_hooks::LifecycleHookRunner::new(),
        ),
        wakes: Arc::new(super::super::super::wake::WakeStore::new_in_memory()),
        image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
        federation: None,
        live: Arc::new(AtomicBool::new(true)),
        stopping: Arc::new(AtomicBool::new(false)),
    };

    // 1. deliver_to_home reply to bot-initiated collab message: BOTH #home (200) and #collab (300) set 4096.
    let bot_item = DesktopQueueItem {
        seq: 1,
        bot: "bot-d".to_owned(),
        lane_key: "bot-d-collab".to_owned(),
        guild: 3,
        channel: 300,
        channel_alias: Some("bot-d-collab".to_owned()),
        msg_id: 900,
        reference_id: None,
        sender_id: 10,
        sender_is_bot: true,
        sender_actor: Some("bot-a".to_owned()),
        sender_label: "BotA".to_owned(),
        content: "handoff".to_owned(),
        prompt: "handoff".to_owned(),
        is_collab: true,
        deliver_to_home: true,
        chain_root: 900,
        hop: 1,
        effective_max_hops: 10,
        one_way_wakeup: false,
        received_epoch: 100,
        trace_channel: 300,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    let _ = hub.enqueue_local_notify(bot_item).unwrap();
    let stop = AtomicBool::new(false);
    let _ = hub
        .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &stop)
        .unwrap();
    let r = handle_desktop_send_ex(
        &ctx,
        &hub,
        "bot-d",
        Some("300"),
        Some(900),
        Some("[完结] 搞定"),
        None,
        None,
        false,
        false,
        false,
        false,
        true,
    )
    .unwrap();
    assert_eq!(r["ok"], true);
    {
        let rows = posts.lock().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "/api/v10/channels/200/messages");
        assert_ne!(
            rows[0].1["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
            0,
            "#home body for bot-initiated collab must suppress push"
        );
        assert_eq!(rows[1].0, "/api/v10/channels/300/messages");
        assert_ne!(
            rows[1].1["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
            0,
            "#collab bridge receipt for bot-initiated collab must suppress push"
        );
    }
    posts.lock().unwrap().clear();

    // 2. Inline collab reply to bot-initiated message defaults to 4096.
    let inline_bot_item = DesktopQueueItem {
        seq: 2,
        bot: "bot-d".to_owned(),
        lane_key: "bot-d-collab-inline".to_owned(),
        guild: 3,
        channel: 301,
        channel_alias: Some("bot-d-collab-inline".to_owned()),
        msg_id: 950,
        reference_id: None,
        sender_id: 10,
        sender_is_bot: true,
        sender_actor: Some("bot-a".to_owned()),
        sender_label: "BotA".to_owned(),
        content: "ping".to_owned(),
        prompt: "ping".to_owned(),
        is_collab: true,
        deliver_to_home: false,
        chain_root: 950,
        hop: 1,
        effective_max_hops: 10,
        one_way_wakeup: false,
        received_epoch: 101,
        trace_channel: 301,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: false,
    };
    let _ = hub.enqueue_local_notify(inline_bot_item).unwrap();
    let _ = hub
        .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &stop)
        .unwrap();
    let r2 = handle_desktop_send_ex(
        &ctx,
        &hub,
        "bot-d",
        Some("301"),
        Some(950),
        Some("pong"),
        None,
        None,
        false,
        false,
        false,
        false,
        true,
    )
    .unwrap();
    assert_eq!(r2["ok"], true);
    {
        let rows = posts.lock().unwrap();
        assert_eq!(rows.len(), 1);
        assert_ne!(
            rows[0].1["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
            0,
            "inline collab reply to bot message must suppress push"
        );
    }
    posts.lock().unwrap().clear();

    // 3. Explicit --reply-to after complete_turn cleared in_flight still resolves sender_is_bot from cached_item.
    let r3 = handle_desktop_send_ex(
        &ctx,
        &hub,
        "bot-d",
        Some("301"),
        Some(950),
        Some("pong follow-up"),
        None,
        None,
        false,
        false,
        false,
        false,
        true,
    )
    .unwrap();
    assert_eq!(r3["ok"], true);
    {
        let rows = posts.lock().unwrap();
        assert_eq!(rows.len(), 1);
        assert_ne!(
            rows[0].1["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
            0,
            "explicit --reply-to to cached bot message must suppress push"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn members_and_multi_mention_send_enforce_scope_l1_l2_l3_and_segment0_dedup() {
    use crate::preview::PreviewHttp;
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = std::env::temp_dir().join(format!(
        "batonbird-members-mention-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let cfg_raw = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [
            {"actor_key": "host-bot", "bot": 20, "display_name": "Host", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "peer-bot", "bot": 40, "display_name": "Peer", "keychain_service": "s", "keychain_account": "b"}
        ],
        "routes": [
            {
                "lane_key": "host-solo",
                "channel": 200,
                "bot_actor": "host-bot",
                "mode": "active",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q1"), "conversation": "11111111-1111-4111-8111-111111111111"}
            },
            {
                "lane_key": "host-shared",
                "channel": 201,
                "bot_actor": "host-bot",
                "trust_domain": "shared_room",
                "mode": "active",
                "surface": {"kind": "shared_locked", "allowed_senders": [77, 88], "require_mention": true},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q2"), "conversation": "22222222-2222-4222-8222-222222222222"}
            },
            {
                "lane_key": "host-collab",
                "channel": 202,
                "bot_actor": "host-bot",
                "mode": "active",
                "surface": {"kind": "private_collab", "peers": ["peer-bot"], "deliver_to_home": false},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q3"), "conversation": "33333333-3333-4333-8333-333333333333"}
            }
        ]
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            crate::daemon_config::DaemonConfig::from_json_bytes(
                &serde_json::to_vec(&cfg_raw).unwrap(),
            )
            .unwrap(),
        )
        .unwrap(),
    );
    let posted: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let seq = Arc::new(AtomicU64::new(9000));
    struct MembersSendMw {
        posted: Arc<Mutex<Vec<(String, Value)>>>,
        seq: Arc<AtomicU64>,
    }
    impl ureq::middleware::Middleware for MembersSendMw {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody>,
            _: ureq::middleware::MiddlewareNext,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let path = req.uri().path().to_owned();
            let method = req.method().as_str().to_owned();
            if method == "POST" {
                use std::io::Read;
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                let val: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                self.posted.lock().unwrap().push((path, val));
                let id = self.seq.fetch_add(1, Ordering::SeqCst);
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(
                        ureq::Body::builder().data(
                            serde_json::to_vec(&json!({"id": id.to_string(), "channel_id": "201"}))
                                .unwrap(),
                        ),
                    )
                    .unwrap());
            }
            let body = match path.as_str() {
                "/api/v10/users/@me" => json!({"id": "20", "bot": true}),
                "/api/v10/guilds/3" => {
                    json!({"id": "3", "owner_id": "1", "roles": [{"id": "3", "permissions": "0"}]})
                }
                "/api/v10/guilds/3/members/20" => {
                    json!({"user": {"id": "20", "username": "host", "bot": true}, "roles": [], "communication_disabled_until": null})
                }
                "/api/v10/guilds/3/members/40" => {
                    json!({"user": {"id": "40", "username": "peer", "bot": true}, "roles": [], "communication_disabled_until": null})
                }
                "/api/v10/guilds/3/members/1" => {
                    json!({"nick": "OwnerNick", "user": {"id": "1", "username": "owneru", "global_name": "OwnerG", "bot": false}})
                }
                "/api/v10/guilds/3/members/77" => {
                    json!({"nick": "AliceServer", "user": {"id": "77", "username": "alice", "global_name": "AliceG", "bot": false}})
                }
                "/api/v10/guilds/3/members/88" => {
                    json!({"nick": null, "user": {"id": "88", "username": "bob", "global_name": "BobG", "bot": false}})
                }
                "/api/v10/channels/200" => {
                    json!({"id": "200", "guild_id": "3", "type": 0, "permission_overwrites": [{"id": "3", "type": 0, "allow": "0", "deny": "1024"}, {"id": "1", "type": 1, "allow": "68608", "deny": "0"}, {"id": "20", "type": 1, "allow": "68608", "deny": "0"}]})
                }
                "/api/v10/channels/202" => {
                    json!({"id": "202", "guild_id": "3", "type": 0, "permission_overwrites": [{"id": "3", "type": 0, "allow": "0", "deny": "1024"}, {"id": "1", "type": 1, "allow": "68608", "deny": "0"}, {"id": "20", "type": 1, "allow": "68608", "deny": "0"}, {"id": "40", "type": 1, "allow": "68608", "deny": "0"}]})
                }
                _ => json!({}),
            };
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data(serde_json::to_vec(&body).unwrap()))
                .unwrap())
        }
    }
    let api = Arc::new(
        DiscordPreview::connect(
            PreviewHttp::fixture(MembersSendMw {
                posted: Arc::clone(&posted),
                seq,
            }),
            Id::new(20).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(
            std::time::Duration::from_secs(60),
            std::time::Duration::ZERO,
        ),
    );
    let mut clients = BTreeMap::new();
    clients.insert("host-bot".to_owned(), Arc::clone(&api));
    let hub = Arc::new(DesktopHub::new(BTreeMap::new()));
    let ctx = Arc::new(DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: Some(Arc::clone(&hub)),
        telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
        socket_path: dir.join("desktop.sock"),
        clients,
        homes: BTreeMap::new(),
        lane_contexts: BTreeMap::new(),
        collab_ledger: None,
        clones: Arc::new(
            super::super::super::clone::CloneRegistry::open(&daemon.config.state_dir).unwrap(),
        ),
        conv_locks: Arc::new(super::super::super::turn::ConversationLocks::default()),
        overrides: Arc::new(super::super::super::overrides::RuntimeOverridesStore::open(
            &daemon.config.state_dir,
        )),
        model_catalog: Arc::new(super::super::super::model_catalog::ModelCatalogStore::new(
            std::time::Duration::from_secs(60),
            None,
        )),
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

    // 1. `members` via `shared` alias returns allowed_senders + unlisted owner with string Snowflakes.
    let m_shared = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Members {
            actor: "host-bot".to_owned(),
            channel: Some("shared".to_owned()),
            include_bots: false,
            refresh: false,
        },
    );
    assert_eq!(m_shared["ok"], true, "{m_shared}");
    assert_eq!(m_shared["channel_id"], "201");
    assert_eq!(m_shared["surface"], "shared_locked");
    assert_eq!(m_shared["cached"], false);
    let arr = m_shared["members"].as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr[0]["uid"], "77");
    assert_eq!(arr[0]["display_name"], "AliceServer");
    assert_eq!(arr[0]["is_allowed_sender"], true);
    assert_eq!(arr[0]["is_owner"], false);
    assert_eq!(arr[1]["uid"], "88");
    assert_eq!(arr[1]["display_name"], "BobG");
    assert_eq!(arr[2]["uid"], "1");
    assert_eq!(arr[2]["is_owner"], true);
    assert_eq!(arr[2]["is_allowed_sender"], false);

    // Second call hits 300s cache.
    let m_cached = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Members {
            actor: "host-bot".to_owned(),
            channel: Some("shared".to_owned()),
            include_bots: false,
            refresh: false,
        },
    );
    assert_eq!(m_cached["cached"], true);

    // Foreign channel fails closed.
    let m_foreign = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Members {
            actor: "host-bot".to_owned(),
            channel: Some("99999".to_owned()),
            include_bots: false,
            refresh: false,
        },
    );
    assert_eq!(m_foreign["ok"], false);
    assert_eq!(m_foreign["error"], "route_not_found");

    // PrivateCollab lists owner + peer bot actor_key.
    let m_collab = handle_desktop_ipc(
        &ctx,
        DesktopIpcRequest::Members {
            actor: "host-bot".to_owned(),
            channel: Some("collab".to_owned()),
            include_bots: false,
            refresh: false,
        },
    );
    assert_eq!(m_collab["ok"], true);
    assert_eq!(m_collab["members"][1]["actor_key"], "peer-bot");

    // 2. Multi-user L1 `--mention 77,88` sends flags=0 (push fix!) and deduplicates inline `<@77>`.
    let r_l1 = handle_desktop_send_with_mentions(
        &ctx,
        &hub,
        "host-bot",
        Some("shared"),
        None,
        Some("Heads up <@77>"),
        None,
        None,
        &[77, 88],
        false,
        false,
        false,
        true,
        false,
    )
    .unwrap();
    assert_eq!(r_l1["ok"], true);

    // 3. Long multi-segment message where `<@88>` lands on segment 1 still appends `-# <@88>` on segment 0!
    let long_msg = format!("{} <@88>", "a".repeat(2050));
    let _ = handle_desktop_send_with_mentions(
        &ctx,
        &hub,
        "host-bot",
        Some("shared"),
        None,
        Some(&long_msg),
        None,
        None,
        &[77, 88],
        false,
        false,
        false,
        true,
        false,
    )
    .unwrap();

    // 4. L2 `--badge-only --mention 77,88` sets flags=4096 while preserving allowed_mentions.users.
    let _ = handle_desktop_send_with_mentions(
        &ctx,
        &hub,
        "host-bot",
        Some("shared"),
        None,
        Some("Quiet badge"),
        None,
        None,
        &[77, 88],
        false,
        true,
        false,
        true,
        false,
    )
    .unwrap();

    // 5. L3 `--silent --mention 77,88` strips all human mentions.
    let _ = handle_desktop_send_with_mentions(
        &ctx,
        &hub,
        "host-bot",
        Some("shared"),
        None,
        Some("Fully silent"),
        None,
        None,
        &[77, 88],
        false,
        false,
        true,
        true,
        false,
    )
    .unwrap();

    // 6. Unauthorized UID or configured bot ID rejected fail-closed.
    assert_eq!(
        handle_desktop_send_with_mentions(
            &ctx,
            &hub,
            "host-bot",
            Some("shared"),
            None,
            Some("nope"),
            None,
            None,
            &[999],
            false,
            false,
            false,
            true,
            false,
        )
        .unwrap_err(),
        "mention_target_not_allowed"
    );
    assert_eq!(
        handle_desktop_send_with_mentions(
            &ctx,
            &hub,
            "host-bot",
            Some("shared"),
            None,
            Some("nope"),
            None,
            None,
            &[40],
            false,
            false,
            false,
            true,
            false,
        )
        .unwrap_err(),
        "mention_target_not_allowed"
    );

    let sent = posted.lock().unwrap();
    // [0]: L1 proactive multi-user
    assert_eq!(sent[0].1["flags"], 0);
    assert_eq!(sent[0].1["allowed_mentions"]["users"], json!(["77", "88"]));
    assert_eq!(sent[0].1["content"], "Heads up <@77>\n-# <@88>");
    // [1], [2]: long multi-segment
    assert_eq!(sent[1].1["flags"], 0);
    assert_eq!(sent[1].1["allowed_mentions"]["users"], json!(["77", "88"]));
    assert!(
        sent[1].1["content"]
            .as_str()
            .unwrap()
            .ends_with("\n-# <@77> <@88>")
    );
    assert_eq!(sent[2].1["flags"], 4096);
    assert!(sent[2].1["allowed_mentions"].get("users").is_none());
    // [3]: L2 badge-only
    assert_eq!(sent[3].1["flags"], 4096);
    assert_eq!(sent[3].1["allowed_mentions"]["users"], json!(["77", "88"]));
    // [4]: L3 silent
    assert_eq!(sent[4].1["flags"], 4096);
    assert!(sent[4].1["allowed_mentions"].get("users").is_none());

    let _ = std::fs::remove_dir_all(&dir);
}
