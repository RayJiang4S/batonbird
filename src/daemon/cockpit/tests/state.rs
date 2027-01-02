use super::super::{
    COCKPIT_STATE_FILE, MAX_RECENT_COMPLETIONS, RECENT_COMPLETION_TTL_SECS, controller::*,
    render::*, snapshot::*, state::*,
};
use super::{base_config, temp_dir};
use crate::{
    components_v2,
    daemon::{
        ask::AskStore,
        clone::{CloneRegistry, CloneStatus},
        telemetry::DaemonTelemetry,
        trace_observer::ActiveTraceRegistry,
    },
    daemon_config::{DaemonConfig, ValidatedDaemon},
    desktop_pull::DesktopHub,
    i18n::Locale,
    live_trace::now_epoch_secs,
    preview::{DiscordPreview, PreviewHttp},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    io::Read,
    num::NonZeroU64 as Id,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use ureq::{
    Body, SendBody,
    http::{Request, Response},
    middleware::{Middleware, MiddlewareNext},
};

#[test]
fn recent_completions_inbox_persists_auto_reads_caps_at_12_and_preserves_zero_patch() {
    let mut ring = VecDeque::new();
    let t0 = 1_700_000_000i64;
    // Same channel pushed twice -> deduped to latest only.
    push_recent_completion_at(&mut ring, "ops", 100, Some(1), false, true, Some("old"), t0);
    push_recent_completion_at(
        &mut ring,
        "ops",
        100,
        Some(2),
        false,
        false,
        Some("new [v1](x)"),
        t0 + 10,
    );
    assert_eq!(ring.len(), 1);
    assert_eq!(ring[0].message_id, Some(2));
    assert!(!ring[0].ok);
    assert_eq!(ring[0].summary.as_deref(), Some("new v1 x"));

    // Push 13 more distinct channels -> capped at 12, newest first.
    for i in 1..=13u64 {
        push_recent_completion_at(
            &mut ring,
            "chief",
            200 + i,
            Some(900 + i),
            true,
            true,
            Some("done"),
            t0 + 20 + i as i64,
        );
    }
    assert_eq!(ring.len(), MAX_RECENT_COMPLETIONS);
    assert_eq!(ring.front().unwrap().channel_id, 213);
    assert!(ring.iter().all(|r| r.channel_id != 100));

    // Smart Auto-Read removes only the matching channel.
    assert!(mark_channel_seen_in(&mut ring, 213, t0 + 40));
    assert!(!mark_channel_seen_in(&mut ring, 213, t0 + 41));
    assert_eq!(ring.len(), MAX_RECENT_COMPLETIONS - 1);

    // Survives > 30m (e.g. 12h later) and expires after 24h.
    assert!(!mark_channel_seen_in(&mut ring, 999999, t0 + 12 * 3600));
    assert_eq!(ring.len(), MAX_RECENT_COMPLETIONS - 1);
    ring.retain(|r| r.ended_epoch > (t0 + 24 * 3600 + 60) - RECENT_COMPLETION_TTL_SECS);
    assert!(ring.is_empty());

    // Clear helper works idempotently.
    push_recent_completion_at(
        &mut ring,
        "ops",
        301,
        Some(1),
        false,
        true,
        Some("Shipped"),
        t0,
    );
    assert!(clear_recent_in(&mut ring));
    assert!(!clear_recent_in(&mut ring));

    // Checkmark reaction whitelist: all 5 variants match and clear only the reacted channel;
    // non-owner, wrong guild, and non-checkmark reactions (`👍`, `👌`, etc.) are ignored.
    let guild = Id::new(1000).unwrap();
    let owner = Id::new(2000).unwrap();
    let reaction_frame = |gid: &str, uid: &str, cid: &str, emoji: &str| {
        json!({
            "t": "MESSAGE_REACTION_ADD",
            "d": {
                "guild_id": gid,
                "user_id": uid,
                "channel_id": cid,
                "message_id": "9001",
                "emoji": {"name": emoji}
            }
        })
    };
    for emoji in [
        "\u{2705}",
        "\u{2611}\u{fe0f}",
        "\u{2611}",
        "\u{2714}\u{fe0f}",
        "\u{2714}",
    ] {
        let mut local_ring = VecDeque::new();
        push_recent_completion_at(
            &mut local_ring,
            "ops",
            501,
            Some(1),
            true,
            true,
            Some("ok"),
            t0,
        );
        push_recent_completion_at(
            &mut local_ring,
            "ops",
            502,
            Some(2),
            true,
            true,
            Some("ok"),
            t0,
        );
        let ch = parse_owner_seen_checkmark_reaction(
            &reaction_frame("1000", "2000", "501", emoji),
            guild,
            owner,
        );
        assert_eq!(ch, Id::new(501), "expected match for {emoji:?}");
        assert!(mark_channel_seen_in(
            &mut local_ring,
            ch.unwrap().get(),
            t0 + 1
        ));
        assert!(!mark_channel_seen_in(
            &mut local_ring,
            ch.unwrap().get(),
            t0 + 2
        ));
        assert_eq!(local_ring.len(), 1);
        assert_eq!(local_ring[0].channel_id, 502);
    }
    for bad_emoji in ["👍", "👌", "📌", "🎉"] {
        assert_eq!(
            parse_owner_seen_checkmark_reaction(
                &reaction_frame("1000", "2000", "501", bad_emoji),
                guild,
                owner
            ),
            None
        );
    }
    assert_eq!(
        parse_owner_seen_checkmark_reaction(
            &reaction_frame("1000", "9999", "501", "✅"),
            guild,
            owner
        ),
        None
    );
    assert_eq!(
        parse_owner_seen_checkmark_reaction(
            &reaction_frame("8888", "2000", "501", "✅"),
            guild,
            owner
        ),
        None
    );

    // Extract deterministic summary strips URLs, fences, noise, and markdown.
    assert_eq!(
        extract_cockpit_summary(
            "### Done\n**Fixed** [link](https://example.com/a/b) in `/Users/alice/app` !",
            36
        )
        .as_deref(),
        Some("Done；Fixed link in ~/… !")
    );
    assert_eq!(extract_cockpit_summary("NO_REPLY", 36), None);
    assert_eq!(extract_cockpit_summary("ok", 36), None);

    // Line-budget helper never slices mid-URL.
    let url_line_1 = "a [one](https://discord.com/channels/1/2/333333333333333333)".to_owned();
    let url_line_2 = "b [two](https://discord.com/channels/1/2/444444444444444444)".to_owned();
    let clipped =
        join_lines_within_char_budget(&[url_line_1.clone(), url_line_2], 80, Locale::ZhCn);
    assert!(clipped.contains(&url_line_1));
    assert!(clipped.contains("其余 1 项已折叠"));
    assert!(!clipped.contains("44444"));

    // 0 items hides drawer and Clear button completely.
    let empty = CockpitSnapshot {
        guild_id: 3,
        bots_online: 1,
        bots_total: 1,
        ..CockpitSnapshot::default()
    };
    let empty_s = render_cockpit_v2(&empty, Locale::ZhCn, None).to_string();
    assert!(!empty_s.contains("待查看完成"));
    assert!(!empty_s.contains("bb:cockpit_clear_recent"));
    assert!(!empty_s.contains("bb:cockpit_browse_clones"));
    assert!(!empty_s.contains("bb:cockpit_refresh"));

    // Non-empty drawer renders ABOVE Idle with `<#ch> · [summary](url)` and conditional Mark all read button.
    let with_recent = CockpitSnapshot {
        guild_id: 3,
        bots_online: 1,
        bots_total: 1,
        recent_completions: vec![CockpitRecentItem {
            owner_bot: "chief".to_owned(),
            owner_display: "Chief".to_owned(),
            channel_id: 209,
            message_id: Some(909),
            is_clone: true,
            ok: true,
            soft_stale: false,
            ended_epoch: t0 + 29,
            summary: Some("Patched".to_owned()),
            node_label: None,
        }],
        ..CockpitSnapshot::default()
    };
    let rendered = render_cockpit_v2(&with_recent, Locale::ZhCn, None);
    let rs = rendered.to_string();
    let recent_pos = rs.find("待查看完成").unwrap();
    let idle_pos = rs.find("空闲总览").unwrap();
    assert!(recent_pos < idle_pos);
    assert!(!rs.contains("[<#"));
    assert!(rs.contains(
        "**Chief** › 🧬 <#209> · Patched · [直达](https://discord.com/channels/3/209/909)"
    ));
    assert!(rs.contains("点「直达」跳转 · 回复或点 ✅ 消项"));
    assert!(rs.contains("bb:cockpit_clear_recent"));
    assert!(rs.contains("✓ 全部已读"));
    let en_recent = render_cockpit_v2(&with_recent, Locale::En, None).to_string();
    assert!(en_recent.contains("✓ Mark all read"));
    assert!(en_recent.contains(
        "**Chief** › 🧬 <#209> · Patched · [Jump](https://discord.com/channels/3/209/909)"
    ));
    assert!(en_recent.contains("Tap Jump to open · reply or react ✅ to clear"));
    assert!(!rs.contains("bb:cockpit_refresh"));

    // Stable independent collapsible IDs (1001 recent, 1002 idle, 1003 federation)
    // plus emoji/CJK summaries rendered outside Markdown link brackets.
    let tricky = CockpitSnapshot {
        guild_id: 3,
        federation_enabled: true,
        recent_completions: vec![
            CockpitRecentItem {
                owner_bot: "chief".to_owned(),
                owner_display: "Chief".to_owned(),
                channel_id: 210,
                message_id: Some(910),
                is_clone: true,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 30,
                summary: Some("第三项已确认 ✅ 历史记录不追溯。；第四项...".to_owned()),
                node_label: None,
            },
            CockpitRecentItem {
                owner_bot: "chief".to_owned(),
                owner_display: "Chief".to_owned(),
                channel_id: 211,
                message_id: Some(911),
                is_clone: false,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 31,
                summary: None,
                node_label: None,
            },
        ],
        ..CockpitSnapshot::default()
    };
    let tricky_zh = render_cockpit_v2(&tricky, Locale::ZhCn, None);
    let tricky_en = render_cockpit_v2(&tricky, Locale::En, None);
    let tricky_zs = tricky_zh.to_string();
    let tricky_es = tricky_en.to_string();
    assert!(tricky_zs.contains(
        "第三项已确认 ✅ 历史记录不追溯。；第四项... · [直达](https://discord.com/channels/3/210/910)"
    ));
    assert!(tricky_es.contains(
        "第三项已确认 ✅ 历史记录不追溯。；第四项... · [Jump](https://discord.com/channels/3/210/910)"
    ));
    assert!(tricky_zs.contains("[查看回复](https://discord.com/channels/3/211/911)"));
    assert!(tricky_es.contains("[View reply](https://discord.com/channels/3/211/911)"));
    assert!(!tricky_zs.contains("[第三项已确认"));
    assert!(components_v2::count_v2_components(&tricky_zh) <= 40);
    assert!(tricky_zs.chars().count() < 4000);

    let drawers_with: Vec<(u64, String)> = tricky_zh[0]["components"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["type"] == 24)
        .map(|c| {
            assert_eq!(c["items"].as_array().unwrap().len(), 1);
            (
                c["id"].as_u64().unwrap(),
                c["items"][0]["label"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(drawers_with.len(), 3);
    assert_eq!(drawers_with[0].0, 1001);
    assert!(drawers_with[0].1.contains("待查看完成"));
    assert_eq!(drawers_with[1].0, 1002);
    assert!(drawers_with[1].1.contains("空闲总览"));
    assert_eq!(drawers_with[2].0, 1003);
    assert!(drawers_with[2].1.contains("跨机联邦"));

    let mut cleared = tricky;
    cleared.recent_completions.clear();
    let cleared_zh = render_cockpit_v2(&cleared, Locale::ZhCn, None);
    let drawers_without: Vec<(u64, String)> = cleared_zh[0]["components"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["type"] == 24)
        .map(|c| {
            assert_eq!(c["items"].as_array().unwrap().len(), 1);
            (
                c["id"].as_u64().unwrap(),
                c["items"][0]["label"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(drawers_without.len(), 2);
    assert_eq!(drawers_without[0].0, 1002);
    assert!(drawers_without[0].1.contains("空闲总览"));
    assert_eq!(drawers_without[1].0, 1003);
    assert!(drawers_without[1].1.contains("跨机联邦"));

    // Persist recent_completions + last_change_epoch in `0600` cockpit.json & backward-compat load.
    let dir = temp_dir("persist-inbox");
    let state_dir = dir.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    // Old v0.10.0 schema without new fields loads cleanly.
    fs::write(
        state_dir.join(COCKPIT_STATE_FILE),
        r#"{"version":1,"channel_id":900,"message_id":1001,"updated_epoch":100}"#,
    )
    .unwrap();
    let store = CockpitStateStore::open(&state_dir, 900).unwrap();
    assert_eq!(store.message_id().map(Id::get), Some(1001));
    assert_eq!(store.last_change_epoch(), 0);
    assert!(store.recent_completions().is_empty());

    store
        .set_recent_completions(&[RecentCompletionRecord {
            owner_bot: "chief".to_owned(),
            channel_id: 209,
            message_id: Some(909),
            is_clone: true,
            ok: true,
            soft_stale: false,
            ended_epoch: t0 + 29,
            summary: Some("Patched".to_owned()),
        }])
        .unwrap();
    store.set_message_and_change_epoch(None, t0 + 50).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(state_dir.join(COCKPIT_STATE_FILE))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
    let reopened = CockpitStateStore::open(&state_dir, 900).unwrap();
    assert_eq!(reopened.last_change_epoch(), t0 + 50);
    assert_eq!(reopened.recent_completions().len(), 1);
    assert_eq!(
        reopened.recent_completions()[0].summary.as_deref(),
        Some("Patched")
    );

    // Steady-state unchanged content emits 0 PATCH even with footer timestamp.
    struct CountMw {
        patches: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Middleware for CountMw {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path = req.uri().path().to_owned();
            if path == "/api/v10/users/@me" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
            }
            if method == "GET" && path == "/api/v10/guilds/3" {
                let body = json!({
                    "id": "3",
                    "owner_id": "1",
                    "roles": [{"id": "3", "permissions": "0"}]
                })
                .to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            if method == "GET" && path == "/api/v10/guilds/3/members/40" {
                let body = json!({
                    "user": {"id": "40", "bot": true},
                    "roles": [],
                    "communication_disabled_until": null
                })
                .to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            if method == "GET" && path == "/api/v10/channels/900" {
                let body = json!({
                    "id": "900",
                    "guild_id": "3",
                    "type": 0,
                    "permission_overwrites": [
                        {"id": "3", "type": 0, "allow": "0", "deny": "1024"},
                        {"id": "1", "type": 1, "allow": "68608", "deny": "0"},
                        {"id": "40", "type": 1, "allow": "68608", "deny": "0"}
                    ]
                })
                .to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            if method == "PATCH" && path.starts_with("/api/v10/channels/900/messages/") {
                self.patches.fetch_add(1, Ordering::AcqRel);
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(b"{}".to_vec()))?);
            }
            if method == "POST" && path == "/api/v10/channels/900/messages" {
                return Ok(Response::builder().status(201).body(
                    Body::builder().data(br#"{"id":"1002","channel_id":"900"}"#.to_vec()),
                )?);
            }
            Ok(Response::builder()
                .status(404)
                .body(Body::builder().data(b"{}".to_vec()))?)
        }
    }
    let doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
    let daemon = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
    )
    .unwrap();
    let cfg = daemon.config.cockpit.clone().unwrap();
    let patches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let api = DiscordPreview::connect(
        PreviewHttp::fixture(CountMw {
            patches: Arc::clone(&patches),
        }),
        Id::new(40).unwrap(),
        |_| false,
    )
    .unwrap();
    let mut sync = CockpitSyncState::default();
    assert_eq!(
        sync_cockpit_once(
            &daemon,
            &cfg,
            &api,
            &reopened,
            &mut sync,
            &with_recent,
            false
        ),
        "patched"
    );
    assert_eq!(patches.load(Ordering::Acquire), 1);
    let saved_ep = sync.last_change_epoch;
    assert!(saved_ep.is_some());
    assert_eq!(
        sync_cockpit_once(
            &daemon,
            &cfg,
            &api,
            &reopened,
            &mut sync,
            &with_recent,
            false
        ),
        "unchanged"
    );
    assert_eq!(sync.last_change_epoch, saved_ep);
    assert_eq!(patches.load(Ordering::Acquire), 1);
    // Content change (unread cleared) -> exactly 1 PATCH, then 0 PATCH again.
    assert_eq!(
        sync_cockpit_once(&daemon, &cfg, &api, &reopened, &mut sync, &empty, false),
        "patched"
    );
    assert_eq!(patches.load(Ordering::Acquire), 2);
    assert_eq!(
        sync_cockpit_once(&daemon, &cfg, &api, &reopened, &mut sync, &empty, false),
        "unchanged"
    );
    assert_eq!(patches.load(Ordering::Acquire), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn collect_cockpit_snapshot_groups_headless_and_desktop_proxy_clones_by_owner() {
    use crate::daemon::ask::{AskKind, AskPrompt};
    use crate::daemon::clone::CloneRecord;
    use crate::daemon::engines::ActiveEngine;
    use crate::daemon::trace_observer::{ActiveTraceEntry, TraceRuntimeKind};

    let dir = temp_dir("collect-tree");
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "cockpit": {"bot": "ops", "channel": 900},
        "bots": [
            {"actor_key": "ops", "bot": 40, "display_name": "Ops", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "chief", "bot": 41, "display_name": "Chief", "keychain_service": "s", "keychain_account": "b"}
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
                "lane_key": "chief-solo",
                "channel": 200,
                "bot_actor": "chief",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-chief"),
                    "conversation": "22222222-2222-3333-4444-555555555555",
                    "workspace_root": dir
                }
            }
        ]
    });
    let daemon = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
    )
    .unwrap();
    let mut queues = BTreeMap::new();
    queues.insert(
        "ops".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-ops")).unwrap(),
    );
    queues.insert(
        "chief".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-chief")).unwrap(),
    );
    queues.insert(
        "chief-proxy".to_owned(),
        crate::desktop_pull::DesktopQueue::open(&dir.join("q-proxy")).unwrap(),
    );
    let hub = DesktopHub::new(queues);
    let tel = DaemonTelemetry::new(&daemon);
    tel.set_bot_online("ops", true);
    tel.set_bot_online("chief", true);

    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let make_clone =
        |id: &str, owner: &str, parent: u64, tid: u64, dpx: Option<&str>| CloneRecord {
            clone_id: id.to_owned(),
            owner_bot: owner.to_owned(),
            parent_channel: parent,
            thread_id: tid,
            name: format!("Clone {id}"),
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
            created_epoch: 100,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: dpx.map(str::to_owned),
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::All,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
    clones
        .insert(make_clone("ops-hl", "ops", 100, 501, None))
        .unwrap();
    clones
        .insert(make_clone(
            "chief-dpx",
            "chief",
            200,
            601,
            Some("chief-proxy"),
        ))
        .unwrap();
    clones
        .insert(make_clone("chief-idle", "chief", 200, 602, None))
        .unwrap();
    clones
        .in_flight_flag("ops-hl")
        .store(true, Ordering::Release);

    let traces = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
    traces.register(ActiveTraceEntry {
        channel_id: 100,
        card_msg_id: 9001,
        actor_key: "ops".to_owned(),
        runtime_kind: TraceRuntimeKind::Desktop,
        started_epoch: 1_700_000_001,
        is_v2: true,
        header_note: Some("-# Sync".to_owned()),
    });
    traces.register(ActiveTraceEntry {
        channel_id: 601,
        card_msg_id: 9002,
        actor_key: "chief-proxy".to_owned(),
        runtime_kind: TraceRuntimeKind::Desktop,
        started_epoch: 1_700_000_002,
        is_v2: true,
        header_note: Some("-# Proxy task".to_owned()),
    });

    let asks = AskStore::new();
    let now = Instant::now();
    let token = asks.register(
        AskPrompt::new(
            String::new(),
            "chief-dpx".to_owned(),
            601,
            "Ship?".to_owned(),
            None,
            AskKind::Confirm { danger: true },
            Locale::ZhCn,
            300,
            now,
        ),
        now,
    );
    asks.set_message_id(&token, 7777);

    let snap = collect_cockpit_snapshot(
        &daemon,
        Some(&hub),
        &tel,
        &clones,
        &asks,
        &traces,
        None,
        false,
        now,
    );
    assert_eq!(snap.running_groups.len(), 2);
    // `ops`: main busy + headless clone busy.
    let ops_g = &snap.running_groups[0];
    assert_eq!(ops_g.owner_bot, "ops");
    assert!(ops_g.owner_online);
    assert!(ops_g.main_running);
    assert_eq!(ops_g.active_clones.len(), 1);
    assert_eq!(ops_g.active_clones[0].clone_id, "ops-hl");
    assert!(!ops_g.active_clones[0].is_desktop_proxy);
    // `chief`: main idle + desktop-proxy clone busy attributed cleanly under `chief`.
    let chief_g = &snap.running_groups[1];
    assert_eq!(chief_g.owner_bot, "chief");
    assert!(chief_g.owner_online);
    assert!(!chief_g.main_running);
    assert_eq!(chief_g.active_clones.len(), 1);
    assert_eq!(chief_g.active_clones[0].clone_id, "chief-dpx");
    assert!(chief_g.active_clones[0].is_desktop_proxy);
    // Clone ask carries parent `Chief` breadcrumb.
    assert_eq!(snap.pending_asks.len(), 1);
    assert!(snap.pending_asks[0].is_clone);
    assert_eq!(snap.pending_asks[0].owner_display, "Chief");
    // Idle group keeps `chief` (standby main + 1 idle clone) and drops `ops` (main busy + 0 idle clones).
    assert_eq!(snap.idle_groups.len(), 1);
    assert_eq!(snap.idle_groups[0].owner_bot, "chief");
    assert!(!snap.idle_groups[0].main_busy);
    assert_eq!(snap.idle_groups[0].idle_clones.len(), 1);
    assert_eq!(snap.idle_groups[0].idle_clones[0].thread_id, 602);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sync_cockpit_persists_dedupes_recreates_on_404_and_fails_closed() {
    struct CockpitMw {
        scope_ok: Arc<AtomicBool>,
        patch_status: Arc<std::sync::atomic::AtomicU16>,
        calls: Arc<Mutex<Vec<(String, String, Value)>>>,
        next_id: Arc<std::sync::atomic::AtomicU64>,
    }
    impl Middleware for CockpitMw {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path = req.uri().path().to_owned();
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            if path == "/api/v10/users/@me" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
            }
            if method == "GET" && path == "/api/v10/guilds/3" {
                let owner = if self.scope_ok.load(Ordering::Acquire) {
                    "1"
                } else {
                    "999"
                };
                let body = json!({
                    "id": "3",
                    "owner_id": owner,
                    "roles": [{"id": "3", "permissions": "0"}]
                })
                .to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            if method == "GET" && path == "/api/v10/guilds/3/members/40" {
                let body = json!({
                    "user": {"id": "40", "bot": true},
                    "roles": [],
                    "communication_disabled_until": null
                })
                .to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            if method == "GET" && path == "/api/v10/channels/900" {
                let body = json!({
                    "id": "900",
                    "guild_id": "3",
                    "type": 0,
                    "permission_overwrites": [
                        {"id": "3", "type": 0, "allow": "0", "deny": "1024"},
                        {"id": "1", "type": 1, "allow": "68608", "deny": "0"},
                        {"id": "40", "type": 1, "allow": "68608", "deny": "0"}
                    ]
                })
                .to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
            self.calls
                .lock()
                .unwrap()
                .push((method.clone(), path.clone(), payload));
            if method == "POST" && path == "/api/v10/channels/900/messages" {
                let id = self.next_id.fetch_add(1, Ordering::AcqRel);
                let body = json!({"id": id.to_string(), "channel_id": "900"}).to_string();
                return Ok(Response::builder()
                    .status(201)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            if method == "PATCH" && path.starts_with("/api/v10/channels/900/messages/") {
                let st = self.patch_status.load(Ordering::Acquire);
                return Ok(Response::builder()
                    .status(st)
                    .body(Body::builder().data(b"{}".to_vec()))?);
            }
            Ok(Response::builder()
                .status(404)
                .body(Body::builder().data(b"{}".to_vec()))?)
        }
    }

    let dir = temp_dir("sync");
    let doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
    let daemon = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
    )
    .unwrap();
    let cfg = daemon.config.cockpit.clone().unwrap();
    let scope_ok = Arc::new(AtomicBool::new(true));
    let patch_status = Arc::new(std::sync::atomic::AtomicU16::new(200));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let api = DiscordPreview::connect(
        PreviewHttp::fixture(CockpitMw {
            scope_ok: Arc::clone(&scope_ok),
            patch_status: Arc::clone(&patch_status),
            calls: Arc::clone(&calls),
            next_id: Arc::new(std::sync::atomic::AtomicU64::new(1001)),
        }),
        Id::new(40).unwrap(),
        |_| false,
    )
    .unwrap();
    let store = CockpitStateStore::open(&dir.join("state"), 900).unwrap();
    let mut sync = CockpitSyncState::default();
    let mut snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 1,
        bots_total: 1,
        ..CockpitSnapshot::default()
    };

    // 1. Initial sync posts once and persists message_id=1001.
    assert_eq!(
        sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, false),
        "posted"
    );
    assert_eq!(store.message_id().map(Id::get), Some(1001));

    // 2. Identical snapshot skips PATCH completely (0 REST edits when idle).
    assert_eq!(
        sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, false),
        "unchanged"
    );
    assert_eq!(calls.lock().unwrap().len(), 1);

    // 3. Transient 500 keeps message_id and never posts duplicates.
    snap.running_groups.push(CockpitRunningGroup {
        owner_bot: "ops".to_owned(),
        owner_display: "Ops".to_owned(),
        main_channel_id: Some(100),
        owner_online: true,
        main_running: true,
        main_started_epoch: Some(1_700_000_000),
        main_note: None,
        active_clones: Vec::new(),
    });
    patch_status.store(500, Ordering::Release);
    assert_eq!(
        sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, false),
        "patch_failed"
    );
    assert_eq!(store.message_id().map(Id::get), Some(1001));

    // 4. 404 recreates card cleanly and persists new message_id=1002.
    patch_status.store(404, Ordering::Release);
    assert_eq!(
        sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, false),
        "posted"
    );
    assert_eq!(store.message_id().map(Id::get), Some(1002));

    // 5. Scope check failure fails closed with zero extra writes.
    let count_before = calls.lock().unwrap().len();
    let api_denied = DiscordPreview::connect(
        PreviewHttp::fixture(CockpitMw {
            scope_ok: Arc::new(AtomicBool::new(false)),
            patch_status: Arc::clone(&patch_status),
            calls: Arc::clone(&calls),
            next_id: Arc::new(std::sync::atomic::AtomicU64::new(2000)),
        }),
        Id::new(40).unwrap(),
        |_| false,
    )
    .unwrap();
    assert_eq!(
        sync_cockpit_once(&daemon, &cfg, &api_denied, &store, &mut sync, &snap, true),
        "scope_denied"
    );
    assert_eq!(calls.lock().unwrap().len(), count_before);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn clear_recent_and_render_v2_updates_inline_zero_buttons_and_dedupes_next_sync() {
    struct CountMw {
        patches: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Middleware for CountMw {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let method = req.method().as_str();
            let path = req.uri().path();
            if path == "/api/v10/users/@me" {
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
            }
            if path == "/api/v10/guilds/3" {
                return Ok(Response::builder().status(200).body(Body::builder().data(
                    br#"{"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]}"#.to_vec(),
                ))?);
            }
            if path == "/api/v10/guilds/3/members/40" {
                return Ok(Response::builder().status(200).body(
                    Body::builder().data(br#"{"user":{"id":"40","bot":true},"roles":[]}"#.to_vec()),
                )?);
            }
            if path == "/api/v10/channels/900" {
                let body = json!({
                    "id": "900",
                    "guild_id": "3",
                    "type": 0,
                    "permission_overwrites": [
                        {"id": "3", "type": 0, "deny": "1024", "allow": "0"},
                        {"id": "40", "type": 1, "allow": "68608", "deny": "0"}
                    ]
                })
                .to_string();
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?);
            }
            if method == "PATCH" && path.starts_with("/api/v10/channels/900/messages/") {
                self.patches.fetch_add(1, Ordering::AcqRel);
                return Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(b"{}".to_vec()))?);
            }
            Ok(Response::builder()
                .status(404)
                .body(Body::builder().data(b"{}".to_vec()))?)
        }
    }

    let dir = temp_dir("inline-clear");
    let doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let cfg = daemon.config.cockpit.clone().unwrap();
    let store = Arc::new(CockpitStateStore::open(&daemon.config.state_dir, 900).unwrap());
    store.set_message_and_change_epoch(Some(1001), 0).unwrap();
    let clones = Arc::new(CloneRegistry::open(&daemon.config.state_dir).unwrap());
    let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
    let ask_store = Arc::new(AskStore::new());
    let trace_registry = Arc::new(ActiveTraceRegistry::open(&daemon.config.state_dir).unwrap());
    let sync = Arc::new(Mutex::new(CockpitSyncState::default()));

    let ctrl = CockpitController {
        daemon: Arc::clone(&daemon),
        cfg: cfg.clone(),
        hub: None,
        telemetry: Arc::clone(&telemetry),
        clones: Arc::clone(&clones),
        ask_store: Arc::clone(&ask_store),
        trace_registry: Arc::clone(&trace_registry),
        federation: None,
        store: Arc::clone(&store),
        sync: Arc::clone(&sync),
    };

    let patches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let api = DiscordPreview::connect(
        PreviewHttp::fixture(CountMw {
            patches: Arc::clone(&patches),
        }),
        Id::new(40).unwrap(),
        |_| false,
    )
    .unwrap();

    // Seed an unread completion and verify initial render exposes the clear button.
    let now_ep = now_epoch_secs();
    if let Ok(mut ring) = recent_completions_ring().lock() {
        ring.clear();
        ring.push_back(RecentCompletionRecord {
            owner_bot: "ops".to_owned(),
            channel_id: 100,
            message_id: Some(200),
            is_clone: false,
            ok: true,
            soft_stale: false,
            summary: Some("Task finished".to_owned()),
            ended_epoch: now_ep,
        });
    }
    let before_snap = collect_cockpit_snapshot(
        &daemon,
        None,
        &telemetry,
        &clones,
        &ask_store,
        &trace_registry,
        None,
        false,
        Instant::now(),
    );
    let before_v2 = render_cockpit_v2(&before_snap, daemon.default_locale, None).to_string();
    assert!(before_v2.contains("bb:cockpit_clear_recent"));

    // Inline clear immediately produces a clean 0-button card & persists empty state.
    let cleared_v2 = ctrl.clear_recent_and_render_v2().unwrap().to_string();
    assert!(!cleared_v2.contains("bb:cockpit_clear_recent"));
    assert!(store.recent_completions().is_empty());
    assert!(store.last_change_epoch() > 0);
    let reopened = CockpitStateStore::open(&daemon.config.state_dir, 900).unwrap();
    assert!(reopened.recent_completions().is_empty());
    assert_eq!(reopened.last_change_epoch(), store.last_change_epoch());

    // Subsequent background sync sees identical fingerprint -> "unchanged" and 0 PATCHes.
    let after_snap = collect_cockpit_snapshot(
        &daemon,
        None,
        &telemetry,
        &clones,
        &ask_store,
        &trace_registry,
        None,
        false,
        Instant::now(),
    );
    let mut local_sync = sync.lock().unwrap().clone();
    assert_eq!(
        sync_cockpit_once(
            &daemon,
            &cfg,
            &api,
            &store,
            &mut local_sync,
            &after_snap,
            false
        ),
        "unchanged"
    );
    assert_eq!(patches.load(Ordering::Acquire), 0);

    // Idempotent second click on already-empty ring still returns a clean 0-button card.
    let idempotent_v2 = ctrl.clear_recent_and_render_v2().unwrap().to_string();
    assert!(!idempotent_v2.contains("bb:cockpit_clear_recent"));

    // Failed inline response invalidates sync cache so the next sync re-patches.
    ctrl.invalidate_sync_cache_and_request_sync();
    let mut after_inv = sync.lock().unwrap().clone();
    assert!(after_inv.last_content.is_none());
    assert_eq!(
        sync_cockpit_once(
            &daemon,
            &cfg,
            &api,
            &store,
            &mut after_inv,
            &after_snap,
            false
        ),
        "patched"
    );
    assert_eq!(patches.load(Ordering::Acquire), 1);

    if let Ok(mut ring) = recent_completions_ring().lock() {
        ring.clear();
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn clear_stale_failure_only_removes_soft_stale_and_preserves_hard_errors_and_ok() {
    let mut ring = VecDeque::new();
    let t0 = 1_700_000_000i64;
    push_recent_completion_ex_at(
        &mut ring,
        "ops",
        1001,
        Some(1),
        false,
        false,
        true,
        Some("quiet"),
        t0,
    );
    push_recent_completion_ex_at(
        &mut ring,
        "ops",
        1002,
        Some(2),
        false,
        false,
        false,
        Some("hard boom"),
        t0,
    );
    push_recent_completion_ex_at(
        &mut ring,
        "ops",
        1003,
        Some(3),
        false,
        true,
        false,
        Some("ok reply"),
        t0,
    );

    assert!(!clear_stale_failure_in(&mut ring, 1002, t0 + 60));
    assert!(!clear_stale_failure_in(&mut ring, 1003, t0 + 60));
    assert!(clear_stale_failure_in(&mut ring, 1001, t0 + 60));
    assert!(!clear_stale_failure_in(&mut ring, 1001, t0 + 61));
    assert_eq!(ring.len(), 2);
    assert!(ring.iter().any(|r| r.channel_id == 1002 && !r.ok));
    assert!(ring.iter().any(|r| r.channel_id == 1003 && r.ok));

    // Backwards-compatible serde: missing defaults false; false omitted; true serialized.
    let legacy: RecentCompletionRecord = serde_json::from_value(json!({
        "owner_bot": "ops",
        "channel_id": 1002,
        "ok": false,
        "ended_epoch": t0
    }))
    .unwrap();
    assert!(!legacy.soft_stale);
    assert!(
        !serde_json::to_value(&legacy)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("soft_stale")
    );
    let soft = RecentCompletionRecord {
        soft_stale: true,
        ..legacy
    };
    assert_eq!(serde_json::to_value(&soft).unwrap()["soft_stale"], true);
}

#[test]
fn cockpit_keeps_single_node_unchanged_and_partitions_same_owner_nodes() {
    let single = CockpitSnapshot {
        guild_id: 3,
        bots_online: 2,
        bots_total: 2,
        federation_enabled: false,
        federation_listener_bound: true,
        ..CockpitSnapshot::default()
    };
    let single_text = render_cockpit_v2(&single, Locale::En, None).to_string();
    assert!(!single_text.contains("**Local**"));
    assert!(single_text.contains("All assistants idle."));
    assert!(!single_text.contains("Federation"));

    let multi = CockpitSnapshot {
        guild_id: 3,
        bots_online: 2,
        bots_total: 2,
        federation_enabled: true,
        federation_listener_bound: true,
        same_owner_nodes: vec![
            CockpitSameOwnerNode {
                node_id: "workstation".to_owned(),
                display_label: String::new(),
                reachable: true,
                healthy: true,
                version: "0.18.0".to_owned(),
                bots_online: 1,
                bots_total: 1,
                active_routes: vec![CockpitRemoteRunningRoute {
                    channel_id: 501,
                    display_name: "Ops".to_owned(),
                    model_label: "gemini-4-neon-high".to_owned(),
                }],
                active_clones: vec![CockpitRemoteRunningClone {
                    thread_id: 601,
                    name: "Fix".to_owned(),
                    engine: "agy".to_owned(),
                }],
                running_groups: Vec::new(),
                pending_ask_count: 1,
                pending_asks: Vec::new(),
                recent_completions: Vec::new(),
                offline_waiters_count: 0,
                degraded_lanes_count: 0,
                idle_groups: Vec::new(),
                topology_conflict: None,
                error: None,
            },
            CockpitSameOwnerNode {
                node_id: "standby".to_owned(),
                display_label: String::new(),
                reachable: false,
                healthy: false,
                version: String::new(),
                bots_online: 0,
                bots_total: 0,
                active_routes: Vec::new(),
                active_clones: Vec::new(),
                running_groups: Vec::new(),
                pending_ask_count: 0,
                pending_asks: Vec::new(),
                recent_completions: Vec::new(),
                offline_waiters_count: 0,
                degraded_lanes_count: 0,
                idle_groups: Vec::new(),
                topology_conflict: None,
                error: Some("tunnel_disconnected".to_owned()),
            },
        ],
        remote_nodes: vec![CockpitRemoteNode {
            node_id: "partner-mac".to_owned(),
            reachable: true,
            healthy: true,
            version: "0.18.0".to_owned(),
            bots_online: 1,
            bots_total: 1,
            desktop_online: 1,
            desktop_total: 1,
            active_routes: 0,
            active_clones: 0,
            active_count: 0,
            pending_ask_count: 0,
            offline_waiters_count: 0,
            api_retry_waiters_count: 0,
            degraded_lanes_count: 0,
            error: None,
        }],
        ..CockpitSnapshot::default()
    };
    let multi_text = render_cockpit_v2(&multi, Locale::En, None).to_string();
    assert!(multi_text.contains("**Local**"));
    assert!(multi_text.contains("**workstation**"));
    assert!(multi_text.contains("<#501>"));
    assert!(multi_text.contains("<#601>"));
    assert!(multi_text.contains("**standby**"));
    assert!(multi_text.contains("tunnel_disconnected"));
    // CrossOwnerPeer stays in the collapsed Federation drawer (`1003`).
    assert!(multi_text.contains("Federation (1)"));
    assert!(multi_text.contains("partner-mac"));
}

#[test]
fn resolve_record_owner_with_clones_normalizes_active_proxy_and_drops_archived() {
    use crate::daemon::clone::CloneRecord;
    use crate::daemon::engines::ActiveEngine;

    let dir = temp_dir("resolve-owner");
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let make_clone = |id: &str, tid: u64, status: CloneStatus, domain: &str| CloneRecord {
        clone_id: id.to_owned(),
        owner_bot: "ops".to_owned(),
        parent_channel: 100,
        thread_id: tid,
        name: format!("Clone {id}"),
        engine: ActiveEngine::Codex,
        model: None,
        planner: None,
        effort: None,
        fast: None,
        trust_domain: domain.to_owned(),
        status,
        engine_sessions: BTreeMap::new(),
        last_active_engine: None,
        cwd: dir.clone(),
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        linked_clones: BTreeSet::new(),
        linked_roots: BTreeSet::new(),
        created_epoch: 100,
        archived_epoch: (status == CloneStatus::Archived).then_some(200),
        watermark: 0,
        desktop_actor: Some("proxy-worker".to_owned()),
        desktop_conversation: None,
        desktop_transcript_path: None,
        pending_fork: false,
        transport: None,
        mirror_desktop_turns: false,
        mirror_scope: crate::daemon_config::MirrorScope::All,
        desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
        desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
        initial_brief: None,
        fencing_epoch: 0,
        teleport_id: None,
        pending_ir_hydration: false,
    };
    clones
        .insert(make_clone(
            "c-active-proxy",
            701,
            CloneStatus::Active,
            "personal",
        ))
        .unwrap();
    clones
        .insert(make_clone(
            "c-archived-proxy",
            702,
            CloneStatus::Archived,
            "personal",
        ))
        .unwrap();
    clones
        .insert(make_clone(
            "c-restricted-proxy",
            703,
            CloneStatus::Active,
            "family_restricted",
        ))
        .unwrap();

    assert_eq!(
        resolve_record_owner_with_clones(Some(&clones), "proxy-worker", 701, false),
        Some(("ops".to_owned(), true))
    );
    assert_eq!(
        resolve_record_owner_with_clones(Some(&clones), "proxy-worker", 702, false),
        None
    );
    assert_eq!(
        resolve_record_owner_with_clones(Some(&clones), "proxy-worker", 703, false),
        None
    );
    assert_eq!(
        resolve_record_owner_with_clones(Some(&clones), "ops", 100, false),
        Some(("ops".to_owned(), false))
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn prune_and_collect_recent_items_purges_archived_disabled_and_normalizes_proxy() {
    use crate::daemon::clone::CloneRecord;
    use crate::daemon::engines::ActiveEngine;

    let dir = temp_dir("prune-self-heal");
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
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
            }
        ],
        "local_peers": [
            {
                "actor_key": "proxy-disabled",
                "enabled": false,
                "queue_dir": dir.join("q-disabled"),
                "conversation": "22222222-2222-3333-4444-555555555555"
            },
            {
                "actor_key": "proxy-active",
                "enabled": true,
                "queue_dir": dir.join("q-active"),
                "conversation": "33333333-2222-3333-4444-555555555555"
            }
        ]
    });
    let daemon = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
    )
    .unwrap();
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let make_clone = |id: &str, tid: u64, actor: &str, status: CloneStatus| CloneRecord {
        clone_id: id.to_owned(),
        owner_bot: "ops".to_owned(),
        parent_channel: 100,
        thread_id: tid,
        name: format!("Clone {id}"),
        engine: ActiveEngine::Codex,
        model: None,
        planner: None,
        effort: None,
        fast: None,
        trust_domain: "personal".to_owned(),
        status,
        engine_sessions: BTreeMap::new(),
        last_active_engine: None,
        cwd: dir.clone(),
        add_dirs: Vec::new(),
        system_prompt_file: None,
        sandbox: false,
        linked_clones: BTreeSet::new(),
        linked_roots: BTreeSet::new(),
        created_epoch: 100,
        archived_epoch: (status == CloneStatus::Archived).then_some(200),
        watermark: 0,
        desktop_actor: Some(actor.to_owned()),
        desktop_conversation: None,
        desktop_transcript_path: None,
        pending_fork: false,
        transport: None,
        mirror_desktop_turns: false,
        mirror_scope: crate::daemon_config::MirrorScope::All,
        desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
        desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
        initial_brief: None,
        fencing_epoch: 0,
        teleport_id: None,
        pending_ir_hydration: false,
    };
    clones
        .insert(make_clone(
            "c-archived-proxy",
            801,
            "proxy-disabled",
            CloneStatus::Archived,
        ))
        .unwrap();
    clones
        .insert(make_clone(
            "c-active-proxy",
            802,
            "proxy-active",
            CloneStatus::Active,
        ))
        .unwrap();
    clones
        .insert(make_clone(
            "c-disabled-peer",
            803,
            "proxy-disabled",
            CloneStatus::Active,
        ))
        .unwrap();

    let t0 = 1_700_000_000i64;
    let mut ring = VecDeque::from([
        // (a) Archived desktop-proxy clone recorded under desktop_actor + is_clone=false.
        RecentCompletionRecord {
            owner_bot: "proxy-disabled".to_owned(),
            channel_id: 801,
            message_id: Some(11),
            is_clone: false,
            ok: false,
            soft_stale: true,
            ended_epoch: t0,
            summary: None,
        },
        // (b) Active desktop-proxy clone recorded under desktop_actor + is_clone=false.
        RecentCompletionRecord {
            owner_bot: "proxy-active".to_owned(),
            channel_id: 802,
            message_id: Some(12),
            is_clone: false,
            ok: false,
            soft_stale: true,
            ended_epoch: t0 + 1,
            summary: Some("waiting".to_owned()),
        },
        // (c) Active desktop-proxy clone whose local_peer is disabled.
        RecentCompletionRecord {
            owner_bot: "ops".to_owned(),
            channel_id: 803,
            message_id: Some(13),
            is_clone: true,
            ok: true,
            soft_stale: false,
            ended_epoch: t0 + 2,
            summary: Some("stale".to_owned()),
        },
        // (d) Orphaned is_clone=true record missing from CloneRegistry.
        RecentCompletionRecord {
            owner_bot: "ops".to_owned(),
            channel_id: 804,
            message_id: Some(14),
            is_clone: true,
            ok: true,
            soft_stale: false,
            ended_epoch: t0 + 3,
            summary: None,
        },
        // (e) Healthy main-bot record.
        RecentCompletionRecord {
            owner_bot: "ops".to_owned(),
            channel_id: 100,
            message_id: Some(15),
            is_clone: false,
            ok: true,
            soft_stale: false,
            ended_epoch: t0 + 4,
            summary: Some("ready".to_owned()),
        },
    ]);

    let (items, mutated) =
        prune_and_collect_recent_items_from_ring(&mut ring, &daemon, &clones, t0 + 60);
    assert!(mutated);
    assert_eq!(ring.len(), 2);
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].channel_id, 802);
    assert_eq!(items[0].owner_bot, "ops");
    assert!(items[0].is_clone);
    assert_eq!(ring[0].owner_bot, "ops");
    assert!(ring[0].is_clone);
    assert_eq!(items[1].channel_id, 100);
    assert_eq!(items[1].owner_bot, "ops");
    assert!(!items[1].is_clone);

    // Second pass over normalized ring reports mutated == false.
    let (items2, mutated2) =
        prune_and_collect_recent_items_from_ring(&mut ring, &daemon, &clones, t0 + 61);
    assert!(!mutated2);
    assert_eq!(items2, items);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn refresh_existing_recent_completion_updates_only_ok_and_clears_soft_stale() {
    let t0 = 1_700_000_000i64;
    let mut ring = VecDeque::new();

    // Empty channel stays empty.
    assert!(!refresh_existing_recent_completion_in(
        &mut ring,
        "ops",
        9101,
        Some(1),
        false,
        Some("handback"),
        t0,
    ));
    assert!(ring.is_empty());

    // soft_stale channel clears without inserting a new entry.
    push_recent_completion_ex_at(
        &mut ring,
        "ops",
        9102,
        Some(2),
        false,
        false,
        true,
        Some("timeout"),
        t0,
    );
    assert!(refresh_existing_recent_completion_in(
        &mut ring,
        "ops",
        9102,
        Some(3),
        false,
        Some("recovered"),
        t0 + 10,
    ));
    assert!(ring.is_empty());

    // Hard error channel is preserved untouched.
    push_recent_completion_ex_at(
        &mut ring,
        "ops",
        9103,
        Some(4),
        false,
        false,
        false,
        Some("hard failure"),
        t0,
    );
    assert!(!refresh_existing_recent_completion_in(
        &mut ring,
        "ops",
        9103,
        Some(5),
        false,
        Some("later handback"),
        t0 + 20,
    ));
    assert_eq!(ring.len(), 1);
    assert_eq!(ring[0].message_id, Some(4));
    assert!(!ring[0].ok);

    // Existing ok=true channel refreshes in-place.
    push_recent_completion_ex_at(
        &mut ring,
        "ops",
        9104,
        Some(6),
        false,
        true,
        false,
        Some("old reply"),
        t0,
    );
    assert!(refresh_existing_recent_completion_in(
        &mut ring,
        "ops",
        9104,
        Some(7),
        false,
        Some("final handback"),
        t0 + 30,
    ));
    assert_eq!(ring.len(), 2);
    let updated = ring.iter().find(|r| r.channel_id == 9104).unwrap();
    assert_eq!(updated.message_id, Some(7));
    assert!(updated.ok);
    assert_eq!(updated.summary.as_deref(), Some("final handback"));
}
