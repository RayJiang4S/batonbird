use super::super::{
    COLOR_AMBER, COLOR_BLUE, COLOR_GREEN, COLOR_RED, MAX_EPHEMERAL_CLONES_CHARS, render::*,
    snapshot::*, state::*,
};
use super::{base_config, temp_dir};
use crate::{
    components_v2,
    daemon::{
        ask::PendingAskSummary,
        clone::{CloneRegistry, CloneStatus},
        trace_observer::ActiveTraceRegistry,
    },
    daemon_config::{DaemonConfig, ValidatedDaemon},
    i18n::Locale,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
    sync::atomic::Ordering,
};

#[test]
fn cockpit_config_enforces_dedicated_private_solo_channel() {
    let dir = temp_dir("cfg");
    // Dedicated private channel passes.
    let ok_doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
    let ok_res = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&ok_doc).unwrap()).unwrap(),
    );
    assert!(ok_res.is_ok());

    // Restricted/shared channel rejected fail-closed.
    let bad_shared = base_config(&dir, json!({"bot": "ops", "channel": 200}));
    assert_eq!(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_shared).unwrap()).unwrap()
        )
        .unwrap_err(),
        "cockpit_channel_forbidden"
    );

    // Existing private chat route channel rejected to keep cockpit dedicated.
    let bad_conflict = base_config(&dir, json!({"bot": "ops", "channel": 100}));
    assert_eq!(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_conflict).unwrap()).unwrap()
        )
        .unwrap_err(),
        "cockpit_channel_conflict"
    );
    let _ = fs::remove_dir_all(&dir);
}

fn test_total_v2_text_chars(components: &Value) -> usize {
    match components {
        Value::Array(arr) => arr.iter().map(test_total_v2_text_chars).sum(),
        Value::Object(map) => {
            let self_len = if map.get("type").and_then(Value::as_u64) == Some(10) {
                map.get("content")
                    .and_then(Value::as_str)
                    .map_or(0, |s| s.chars().count())
            } else {
                0
            } + map
                .get("label")
                .and_then(Value::as_str)
                .map_or(0, |s| s.chars().count())
                + map
                    .get("description")
                    .and_then(Value::as_str)
                    .map_or(0, |s| s.chars().count())
                + map
                    .get("placeholder")
                    .and_then(Value::as_str)
                    .map_or(0, |s| s.chars().count());
            let child_len: usize = ["components", "items", "groups", "options"]
                .iter()
                .filter_map(|k| map.get(*k))
                .map(test_total_v2_text_chars)
                .sum();
            self_len + child_len
        }
        _ => 0,
    }
}

#[test]
fn render_cockpit_covers_idle_active_alert_federation_and_budget() {
    let mut snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 4,
        bots_total: 4,
        ..CockpitSnapshot::default()
    };
    let idle = render_cockpit_v2(&snap, Locale::ZhCn, None);
    assert_eq!(idle[0]["accent_color"], COLOR_GREEN);
    assert!(components_v2::count_v2_components(&idle) <= components_v2::MAX_V2_COMPONENTS);
    assert!(test_total_v2_text_chars(&idle) < 4000);
    let idle_s = idle.to_string();
    // Idle & caught up: 0 buttons, no jargon, hides `待处理 0`.
    assert!(!idle_s.contains("bb:cockpit_refresh"));
    assert!(!idle_s.contains("bb:cockpit_clear_recent"));
    assert!(!idle_s.contains("0-Token"));
    assert!(!idle_s.contains("原地刷新"));
    assert!(!idle_s.contains("待处理 **0**"));

    snap.running_groups.push(CockpitRunningGroup {
        owner_bot: "lead".to_owned(),
        owner_display: "Lead".to_owned(),
        main_channel_id: Some(100),
        owner_online: true,
        main_running: true,
        main_started_epoch: Some(1_700_000_000),
        main_note: Some("Sync docs".to_owned()),
        active_clones: Vec::new(),
    });
    snap.federation_enabled = true;
    snap.federation_listener_bound = true;
    snap.remote_nodes.push(CockpitRemoteNode {
        node_id: "node-b".to_owned(),
        reachable: true,
        healthy: true,
        version: "0.10.7".to_owned(),
        bots_online: 2,
        bots_total: 2,
        desktop_online: 2,
        desktop_total: 2,
        active_routes: 1,
        active_clones: 2,
        active_count: 3,
        pending_ask_count: 0,
        offline_waiters_count: 0,
        api_retry_waiters_count: 0,
        degraded_lanes_count: 0,
        error: None,
    });
    snap.idle_groups.push(CockpitIdleGroup {
        owner_bot: "ops".to_owned(),
        owner_display: "Ops".to_owned(),
        main_channel_id: Some(101),
        owner_online: true,
        main_busy: false,
        idle_clones: (0..30u64)
            .map(|i| CockpitIdleClone {
                clone_id: format!("c-{i}"),
                thread_id: 500 + i,
            })
            .collect(),
    });
    let active = render_cockpit_v2(&snap, Locale::En, None);
    assert_eq!(active[0]["accent_color"], COLOR_BLUE);
    let active_s = active.to_string();
    assert!(active_s.contains("Running **1**"));
    assert!(!active_s.contains("Running **4**"));
    assert!(active_s.contains("<#100>"));
    assert!(active_s.contains("<t:1700000000:R>"));
    assert!(active_s.contains("node-b"));
    assert!(active_s.contains("v0.10.7"));
    assert!(active_s.contains("Running: 1 main · 2 clone(s)"));
    assert!(active_s.contains("idle · 30 clones"));
    assert!(active_s.contains("bb:cockpit_browse_clones"));
    assert!(!active_s.contains("tap to expand"));
    assert!(!active_s.contains("pending 0"));
    assert!(!active_s.contains("Sanitized"));
    assert!(!active_s.contains("<#500>"));
    assert!(components_v2::count_v2_components(&active) <= components_v2::MAX_V2_COMPONENTS);
    assert!(test_total_v2_text_chars(&active) < 4000);

    snap.pending_asks.push(CockpitAttentionAsk {
        ask: PendingAskSummary {
            channel_id: 100,
            message_id: Some(777),
            actor: "ops".to_owned(),
            title: "Approve [v0.10.3] deploy".to_owned(),
            danger: true,
            expires_epoch: 1_700_000_900,
        },
        owner_display: "Ops".to_owned(),
        is_clone: false,
        node_label: None,
    });
    let alert = render_cockpit_v2(&snap, Locale::En, Some(1_700_000_100));
    let alert_s = alert.to_string();
    assert_eq!(alert[0]["accent_color"], COLOR_RED);
    assert!(!alert_s.contains("[<#"));
    assert!(!alert_s.contains("**Ops** <#100>"));
    assert!(
        alert_s
            .contains("<#100> · [Approve v0.10.3 deploy](https://discord.com/channels/3/100/777)")
    );
    assert!(alert_s.contains("Updated <t:1700000100:R>"));
}

#[test]
fn render_cockpit_hierarchy_main_idle_sub_busy_and_main_busy_sub_busy() {
    let snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 2,
        bots_total: 2,
        running_groups: vec![
            CockpitRunningGroup {
                owner_bot: "chief".to_owned(),
                owner_display: "Chief".to_owned(),
                main_channel_id: Some(100),
                owner_online: true,
                main_running: false,
                main_started_epoch: None,
                main_note: None,
                active_clones: vec![
                    CockpitRunningClone {
                        clone_id: "hl-1".to_owned(),
                        thread_id: 501,
                        runtime_tag: "codex".to_owned(),
                        is_desktop_proxy: false,
                        started_epoch: Some(1_700_000_010),
                        note: Some("Run audit".to_owned()),
                    },
                    CockpitRunningClone {
                        clone_id: "dpx-1".to_owned(),
                        thread_id: 502,
                        runtime_tag: "desktop".to_owned(),
                        is_desktop_proxy: true,
                        started_epoch: Some(1_700_000_020),
                        note: None,
                    },
                ],
            },
            CockpitRunningGroup {
                owner_bot: "ops".to_owned(),
                owner_display: "Ops".to_owned(),
                main_channel_id: Some(200),
                owner_online: true,
                main_running: true,
                main_started_epoch: Some(1_700_000_005),
                main_note: Some("Check alerts".to_owned()),
                active_clones: vec![CockpitRunningClone {
                    clone_id: "hl-2".to_owned(),
                    thread_id: 601,
                    runtime_tag: "agy".to_owned(),
                    is_desktop_proxy: false,
                    started_epoch: None,
                    note: Some("Draft patch".to_owned()),
                }],
            },
        ],
        idle_groups: vec![CockpitIdleGroup {
            owner_bot: "chief".to_owned(),
            owner_display: "Chief".to_owned(),
            main_channel_id: Some(100),
            owner_online: true,
            main_busy: false,
            idle_clones: vec![
                CockpitIdleClone {
                    clone_id: "idle-1".to_owned(),
                    thread_id: 701,
                },
                CockpitIdleClone {
                    clone_id: "idle-2".to_owned(),
                    thread_id: 702,
                },
            ],
        }],
        ..CockpitSnapshot::default()
    };

    let zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
    let zh_s = zh.to_string();
    assert!(zh_s.contains("运行 **4**"));
    assert!(!zh_s.contains("**Chief** <#100>"));
    assert!(zh_s.contains("<#100> · 🟢 待命（名下 2 个分身运行中）"));
    assert!(zh_s.contains("├ 🧬 <#501> · Run audit (codex) · <t:1700000010:R>"));
    assert!(zh_s.contains("└ 🧬 <#502> · 桌面代理 · <t:1700000020:R>"));
    assert!(!zh_s.contains("**Ops** <#200>"));
    assert!(zh_s.contains("<#200> · 🔄 运行中（Check alerts · <t:1700000005:R>）"));
    assert!(zh_s.contains("└ 🧬 <#601> · Draft patch (agy)"));
    assert!(!zh_s.contains("点击展开"));
    // Small idle clone count fits compactly inline.
    assert!(zh_s.contains("空闲 · 2 分身：<#701>、<#702>"));
    assert!(components_v2::count_v2_components(&zh) <= components_v2::MAX_V2_COMPONENTS);
    assert!(test_total_v2_text_chars(&zh) < 4000);
}

#[test]
fn render_cockpit_attention_breadcrumbs_for_clone_asks_and_faults() {
    let snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 1,
        bots_total: 2,
        pending_asks: vec![CockpitAttentionAsk {
            ask: PendingAskSummary {
                channel_id: 501,
                message_id: Some(888),
                actor: "hl-1".to_owned(),
                title: "Confirm migration".to_owned(),
                danger: true,
                expires_epoch: 1_700_000_999,
            },
            owner_display: "Chief".to_owned(),
            is_clone: true,
            node_label: None,
        }],
        offline_waiters: vec![CockpitFaultItem {
            key: "proxy-1".to_owned(),
            owner_display: "Chief".to_owned(),
            channel_id: Some(502),
            is_clone: true,
            api_retry: true,
        }],
        degraded_lanes: vec![CockpitFaultItem {
            key: "ops-solo".to_owned(),
            owner_display: "Ops".to_owned(),
            channel_id: Some(200),
            is_clone: false,
            api_retry: false,
        }],
        ..CockpitSnapshot::default()
    };
    let zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
    let s = zh.to_string();
    assert!(!s.contains("[<#"));
    assert!(s.contains(
        "**Chief** › 🧬 <#501> · [Confirm migration](https://discord.com/channels/3/501/888)"
    ));
    assert!(s.contains("**Chief** › 🧬 <#502>（API重试中）"));
    assert!(!s.contains("**Ops** <#200>"));
    assert!(s.contains("连续异常车道：<#200>"));
    assert_eq!(zh[0]["accent_color"], COLOR_RED);
}

#[test]
fn render_cockpit_large_clone_aggregation_and_4000_char_guard() {
    let running_groups: Vec<CockpitRunningGroup> = (0..10usize)
        .map(|gi| CockpitRunningGroup {
            owner_bot: format!("owner-{gi}"),
            owner_display: format!("Owner{gi}"),
            main_channel_id: Some(100 + gi as u64),
            owner_online: true,
            main_running: gi % 2 == 0,
            main_started_epoch: Some(1_700_000_000 + gi as i64),
            main_note: Some("Processing batch workflow task details".to_owned()),
            active_clones: (0..15u64)
                .map(|ci| CockpitRunningClone {
                    clone_id: format!("c-{gi}-{ci}"),
                    thread_id: 1000 + (gi as u64) * 100 + ci,
                    runtime_tag: "codex".to_owned(),
                    is_desktop_proxy: ci % 3 == 0,
                    started_epoch: Some(1_700_000_100 + ci as i64),
                    note: Some("Long running analysis step".to_owned()),
                })
                .collect(),
        })
        .collect();
    let idle_groups: Vec<CockpitIdleGroup> = (0..10usize)
        .map(|gi| CockpitIdleGroup {
            owner_bot: format!("owner-{gi}"),
            owner_display: format!("Owner{gi}"),
            main_channel_id: Some(100 + gi as u64),
            owner_online: true,
            main_busy: gi % 2 == 0,
            idle_clones: (0..30u64)
                .map(|ci| CockpitIdleClone {
                    clone_id: format!("i-{gi}-{ci}"),
                    thread_id: 5000 + (gi as u64) * 100 + ci,
                })
                .collect(),
        })
        .collect();
    let pending_asks: Vec<CockpitAttentionAsk> = (0..8usize)
        .map(|ai| CockpitAttentionAsk {
            ask: PendingAskSummary {
                channel_id: 1000 + ai as u64,
                message_id: Some(9000 + ai as u64),
                actor: format!("c-0-{ai}"),
                title: "High impact production approval request".to_owned(),
                danger: true,
                expires_epoch: 1_700_001_000 + ai as i64,
            },
            owner_display: "Owner0".to_owned(),
            is_clone: true,
            node_label: None,
        })
        .collect();
    let remote_nodes: Vec<CockpitRemoteNode> = (0..4usize)
        .map(|ni| CockpitRemoteNode {
            node_id: format!("remote-node-{ni}"),
            reachable: true,
            healthy: ni != 3,
            version: "0.10.7".to_owned(),
            bots_online: 4,
            bots_total: 4,
            desktop_online: 4,
            desktop_total: 4,
            active_routes: 2,
            active_clones: 5,
            active_count: 7,
            pending_ask_count: 1,
            offline_waiters_count: 0,
            api_retry_waiters_count: 0,
            degraded_lanes_count: 0,
            error: (ni == 3).then(|| "timeout".to_owned()),
        })
        .collect();
    let recent_completions: Vec<CockpitRecentItem> = (0..12usize)
        .map(|ri| CockpitRecentItem {
            owner_bot: format!("owner-{ri}"),
            owner_display: format!("Owner{ri}"),
            channel_id: 2000 + ri as u64,
            message_id: Some(8000 + ri as u64),
            is_clone: true,
            ok: ri % 4 != 0,
            soft_stale: false,
            ended_epoch: 1_700_000_400 + ri as i64,
            summary: Some("Completed automated check step".to_owned()),
            node_label: None,
        })
        .collect();
    let snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 10,
        bots_total: 10,
        running_groups,
        pending_asks,
        recent_completions,
        idle_groups,
        federation_enabled: true,
        federation_listener_bound: true,
        remote_nodes,
        ..CockpitSnapshot::default()
    };

    for locale in [Locale::ZhCn, Locale::En] {
        let v = render_cockpit_v2(&snap, locale, Some(1_700_000_500));
        let s = v.to_string();
        assert!(
            components_v2::count_v2_components(&v) <= components_v2::MAX_V2_COMPONENTS,
            "components exceeded for {locale:?}"
        );
        assert!(
            test_total_v2_text_chars(&v) < 4000,
            "chars exceeded ({}) for {locale:?}",
            test_total_v2_text_chars(&v)
        );
        assert!(
            s.contains("└ …") || s.contains("more folded") || s.contains("项已折叠"),
            "missing tree truncation or line fold for {locale:?}"
        );
        assert!(!s.contains("[<#"), "broken nested link for {locale:?}");
        assert!(
            !s.contains("点击展开") && !s.contains("tap to expand"),
            "unexpected expand hint for {locale:?}"
        );
        assert!(
            s.contains("bb:cockpit_browse_clones"),
            "missing idle clone select for {locale:?}"
        );
        // Idle clones are aggregated, never flat-listed.
        assert!(!s.contains("<#5000>"), "idle clone leaked for {locale:?}");
    }
}

#[test]
fn render_cockpit_four_state_accent_colors() {
    let mut snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 2,
        bots_total: 2,
        ..CockpitSnapshot::default()
    };
    // 1. Idle & healthy -> GREEN.
    assert_eq!(
        render_cockpit_v2(&snap, Locale::ZhCn, None)[0]["accent_color"],
        COLOR_GREEN
    );
    // 2. Running without attention -> BLUE.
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
    assert_eq!(
        render_cockpit_v2(&snap, Locale::ZhCn, None)[0]["accent_color"],
        COLOR_BLUE
    );
    // 3. Normal non-danger pending ask -> AMBER (and Pending Input header).
    snap.pending_asks.push(CockpitAttentionAsk {
        ask: PendingAskSummary {
            channel_id: 100,
            message_id: Some(50),
            actor: "ops".to_owned(),
            title: "Choose option".to_owned(),
            danger: false,
            expires_epoch: 1_700_000_900,
        },
        owner_display: "Ops".to_owned(),
        is_clone: false,
        node_label: None,
    });
    let amber_zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
    assert_eq!(amber_zh[0]["accent_color"], COLOR_AMBER);
    assert!(amber_zh.to_string().contains("待主人确认"));
    // 4. Danger ask -> RED (and Needs Attention header).
    snap.pending_asks[0].ask.danger = true;
    let red_zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
    assert_eq!(red_zh[0]["accent_color"], COLOR_RED);
    assert!(red_zh.to_string().contains("待主人处理"));
}

#[test]
fn sanitize_markdown_link_label_strips_hashes_markdown_markers_and_renders_valid_link() {
    let c1 =
        sanitize_markdown_link_label("# 来自 🐦 接力鸟 派单 · v0.10.5 （4 项修复与体验升级）", 48);
    assert!(c1.starts_with("来自 🐦 接力鸟"));
    assert!(!c1.contains('#'));
    let rendered = format!("[{c1}](https://discord.com/channels/3/100/200)");
    assert!(rendered.starts_with("[来自 🐦 接力鸟"));
    assert!(!rendered.contains('#'));

    let c2 = sanitize_markdown_link_label("-# 来自 🐦 接力鸟", 48);
    assert_eq!(c2, "来自 🐦 接力鸟");

    let c3 = sanitize_markdown_link_label("### > - # ~foo~ | bar\\baz", 48);
    for bad in ['#', '~', '|', '\\', '[', ']', '(', ')'] {
        assert!(!c3.contains(bad), "unexpected {bad:?} in {c3:?}");
    }
    assert!(
        !c3.starts_with(|c: char| c.is_whitespace() || matches!(c, '#' | '-' | '>' | '•' | '*')),
        "unexpected leading char in {c3:?}"
    );
    assert_eq!(c3, "foo bar baz");

    let extracted = extract_cockpit_summary("-# 来自 🐦 接力鸟 派单 · v0.10.5", 48).unwrap();
    assert!(extracted.starts_with("来自 🐦 接力鸟"));
    assert!(!extracted.contains('#'));
}

#[test]
fn render_cockpit_strict_local_vs_remote_layering_and_two_line_federation() {
    let snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 2,
        bots_total: 2,
        federation_enabled: true,
        federation_listener_bound: true,
        remote_nodes: vec![
            CockpitRemoteNode {
                node_id: "peer-b".to_owned(),
                reachable: true,
                healthy: true,
                version: "0.10.7".to_owned(),
                bots_online: 5,
                bots_total: 5,
                desktop_online: 4,
                desktop_total: 5,
                active_routes: 2,
                active_clones: 3,
                active_count: 5,
                pending_ask_count: 2,
                offline_waiters_count: 1,
                api_retry_waiters_count: 1,
                degraded_lanes_count: 1,
                error: None,
            },
            CockpitRemoteNode {
                node_id: "peer-idle".to_owned(),
                reachable: true,
                healthy: true,
                version: "0.10.7".to_owned(),
                bots_online: 3,
                bots_total: 3,
                desktop_online: 3,
                desktop_total: 3,
                active_routes: 0,
                active_clones: 0,
                active_count: 0,
                pending_ask_count: 0,
                offline_waiters_count: 0,
                api_retry_waiters_count: 0,
                degraded_lanes_count: 0,
                error: None,
            },
            CockpitRemoteNode {
                node_id: "peer-c".to_owned(),
                reachable: false,
                healthy: false,
                version: String::new(),
                bots_online: 0,
                bots_total: 0,
                desktop_online: 0,
                desktop_total: 0,
                active_routes: 0,
                active_clones: 0,
                active_count: 0,
                pending_ask_count: 0,
                offline_waiters_count: 0,
                api_retry_waiters_count: 0,
                degraded_lanes_count: 0,
                error: None,
            },
        ],
        ..CockpitSnapshot::default()
    };

    let zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
    let zs = zh.to_string();
    assert!(zs.contains("运行 **0**"));
    assert!(zs.contains("当前全部空闲。"));
    assert!(zs.contains("⚠️ `peer-b` · v0.10.7 · 5/5 在线 · ⚠️ 监听异常 2"));
    assert!(zs.contains("└ 运行中：主 2 · 分身 3 · 待处理 2 · 异常车道 1"));
    assert!(zs.contains("🟢 `peer-idle` · v0.10.7 · 3/3 在线\\n└ 当前空闲"));
    assert!(zs.contains("🔴 `peer-c` · 失联"));
    assert!(!zs.contains("点击展开"));

    // Federation collapsible stays collapsed by default in its own id=1003 drawer even when degraded.
    let coll = zh[0]["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["type"] == 24 && c["id"] == 1003)
        .unwrap();
    let fed_item = coll["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|it| it["label"].as_str().unwrap_or("").contains("跨机联邦"))
        .unwrap();
    assert_eq!(fed_item["expanded"], false);

    let en = render_cockpit_v2(&snap, Locale::En, None);
    let es = en.to_string();
    assert!(es.contains("Running **0**"));
    assert!(es.contains("All assistants idle."));
    assert!(es.contains("⚠️ `peer-b` · v0.10.7 · 5/5 online · ⚠️ 2 listener issue(s)"));
    assert!(es.contains("└ Running: 2 main · 3 clone(s) · 2 pending · 1 degraded lane(s)"));
    assert!(es.contains("🟢 `peer-idle` · v0.10.7 · 3/3 online\\n└ Idle"));
    assert!(es.contains("🔴 `peer-c` · unreachable"));
    assert!(!es.contains("tap to expand"));
}

#[test]
fn render_cockpit_idle_clone_select_cap_and_ephemeral_directory() {
    use crate::daemon::clone::CloneRecord;
    use crate::daemon::engines::ActiveEngine;
    use crate::daemon::trace_observer::{ActiveTraceEntry, TraceRuntimeKind};

    // 0 idle clones -> no select component.
    let zero_snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 1,
        bots_total: 1,
        idle_groups: vec![CockpitIdleGroup {
            owner_bot: "ops".to_owned(),
            owner_display: "Ops".to_owned(),
            main_channel_id: Some(100),
            owner_online: true,
            main_busy: false,
            idle_clones: Vec::new(),
        }],
        ..CockpitSnapshot::default()
    };
    assert!(
        !render_cockpit_v2(&zero_snap, Locale::ZhCn, None)
            .to_string()
            .contains("bb:cockpit_browse_clones")
    );

    // 30 owners with idle clones -> options capped strictly at 25.
    let many_snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 30,
        bots_total: 30,
        idle_groups: (0..30usize)
            .map(|i| CockpitIdleGroup {
                owner_bot: format!("bot-{i}"),
                owner_display: format!("Bot{i}"),
                main_channel_id: Some(100 + i as u64),
                owner_online: true,
                main_busy: false,
                idle_clones: vec![CockpitIdleClone {
                    clone_id: format!("c-{i}"),
                    thread_id: 500 + i as u64,
                }],
            })
            .collect(),
        ..CockpitSnapshot::default()
    };
    let rendered = render_cockpit_v2(&many_snap, Locale::ZhCn, None);
    let coll = rendered[0]["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["type"] == 24)
        .unwrap();
    let idle_item = coll["items"].as_array().unwrap().first().unwrap();
    let select_row = idle_item["components"].as_array().unwrap()[1]["components"][0].clone();
    assert_eq!(select_row["type"], 3);
    assert_eq!(select_row["custom_id"], "bb:cockpit_browse_clones");
    let opts = select_row["options"].as_array().unwrap();
    assert_eq!(opts.len(), 25);
    assert_eq!(opts[0]["label"], "Bot0");
    assert_eq!(opts[0]["description"], "1 个空闲分身");
    let mut plural_snap = many_snap.clone();
    plural_snap.idle_groups[0]
        .idle_clones
        .push(CockpitIdleClone {
            clone_id: "c-0b".to_owned(),
            thread_id: 9500,
        });
    let rendered_en = render_cockpit_v2(&plural_snap, Locale::En, None);
    let coll_en = rendered_en[0]["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["type"] == 24)
        .unwrap();
    let opts_en = coll_en["items"].as_array().unwrap()[0]["components"]
        .as_array()
        .unwrap()[1]["components"][0]["options"]
        .as_array()
        .unwrap();
    assert_eq!(opts_en[0]["label"], "Bot0");
    assert_eq!(opts_en[0]["description"], "2 idle clones");
    assert_eq!(opts_en[1]["label"], "Bot1");
    assert_eq!(opts_en[1]["description"], "1 idle clone");
    assert!(components_v2::count_v2_components(&rendered) <= components_v2::MAX_V2_COMPONENTS);
    assert!(test_total_v2_text_chars(&rendered) < 4000);

    // Ephemeral directory filters busy/archived clones, sorts newest activity first, and caps at 1950 chars.
    let dir = temp_dir("ephemeral-dir");
    let doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
    let daemon = ValidatedDaemon::compile(
        DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
    )
    .unwrap();
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let transcript_file = dir.join("newer.jsonl");
    fs::write(&transcript_file, "{}\n").unwrap();

    let make_rec = |id: &str,
                    tid: u64,
                    name: &str,
                    status: CloneStatus,
                    created: i64,
                    wm: u64,
                    dpx: Option<&str>,
                    tx: Option<PathBuf>| CloneRecord {
        clone_id: id.to_owned(),
        owner_bot: "ops".to_owned(),
        parent_channel: 100,
        thread_id: tid,
        name: name.to_owned(),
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
        created_epoch: created,
        archived_epoch: None,
        watermark: wm,
        desktop_actor: dpx.map(str::to_owned),
        desktop_conversation: None,
        desktop_transcript_path: tx,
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

    // Real Discord snowflake for 2024-01-01T00:00:00Z (~1704067200).
    let sf_2024 = ((1_704_067_200_000u64 - 1_420_070_400_000u64) << 22) | 1;
    clones
        .insert(make_rec(
            "old",
            1001,
            "Old Clone",
            CloneStatus::Active,
            1_700_000_000,
            100,
            None,
            None,
        ))
        .unwrap();
    clones
        .insert(make_rec(
            "mid-sf",
            1002,
            "Snowflake Clone",
            CloneStatus::Active,
            1_700_000_000,
            sf_2024,
            None,
            None,
        ))
        .unwrap();
    clones
        .insert(make_rec(
            "newest-tx",
            1003,
            "Transcript Clone",
            CloneStatus::Active,
            1_700_000_000,
            0,
            Some("dpx-free"),
            Some(transcript_file),
        ))
        .unwrap();
    clones
        .insert(make_rec(
            "busy-inflight",
            1004,
            "Busy InFlight",
            CloneStatus::Active,
            1_700_000_000,
            0,
            None,
            None,
        ))
        .unwrap();
    clones
        .insert(make_rec(
            "busy-trace",
            1005,
            "Busy Trace",
            CloneStatus::Active,
            1_700_000_000,
            0,
            None,
            None,
        ))
        .unwrap();
    clones
        .insert(make_rec(
            "archived",
            1006,
            "Archived Clone",
            CloneStatus::Archived,
            1_700_000_000,
            0,
            None,
            None,
        ))
        .unwrap();
    clones
        .in_flight_flag("busy-inflight")
        .store(true, Ordering::Release);

    let traces = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
    traces.register(ActiveTraceEntry {
        channel_id: 1005,
        card_msg_id: 9009,
        actor_key: "busy-trace".to_owned(),
        runtime_kind: TraceRuntimeKind::Desktop,
        started_epoch: 1_700_000_001,
        is_v2: true,
        header_note: None,
    });

    let out =
        render_idle_clones_ephemeral(&daemon, &clones, None, Some(&traces), "ops", Locale::ZhCn);
    let p_tx = out.find("<#1003>").unwrap();
    let p_sf = out.find("<#1002>").unwrap();
    let p_old = out.find("<#1001>").unwrap();
    assert!(p_tx < p_sf && p_sf < p_old);
    assert!(out.contains("Transcript Clone (桌面)"));
    assert!(out.contains("Snowflake Clone (codex) · <t:1704067200:R>"));
    assert!(!out.contains("<#1004>"));
    assert!(!out.contains("<#1005>"));
    assert!(!out.contains("<#1006>"));
    assert_eq!(snowflake_epoch_secs(100), None);

    // Owner with no idle clones returns clean bilingual notice.
    let empty_zh =
        render_idle_clones_ephemeral(&daemon, &clones, None, Some(&traces), "ghost", Locale::ZhCn);
    assert!(empty_zh.contains("没有空闲分身"));
    let empty_en =
        render_idle_clones_ephemeral(&daemon, &clones, None, Some(&traces), "ghost", Locale::En);
    assert!(empty_en.contains("no idle clones"));

    // 60+ clones cap cleanly at <= 1950 chars without slicing links.
    for i in 0..65u64 {
        clones
            .insert(make_rec(
                &format!("bulk-{i}"),
                2000 + i,
                &format!("Bulk Clone Item Number {i} With Extra Label"),
                CloneStatus::Active,
                1_700_000_000 + i as i64,
                0,
                None,
                None,
            ))
            .unwrap();
    }
    let bulk =
        render_idle_clones_ephemeral(&daemon, &clones, None, Some(&traces), "ops", Locale::En);
    assert!(bulk.chars().count() <= MAX_EPHEMERAL_CLONES_CHARS);
    assert!(bulk.contains("more folded"));
    assert_eq!(
        bulk.matches("<#").count(),
        bulk.matches('>').count() - bulk.matches(":R>").count()
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn render_cockpit_v2_renders_three_state_icons_and_soft_stale_fallbacks() {
    let t0 = 1_700_000_000i64;
    let snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 1,
        bots_total: 1,
        recent_completions: vec![
            CockpitRecentItem {
                owner_bot: "ops".to_owned(),
                owner_display: "Ops".to_owned(),
                channel_id: 301,
                message_id: Some(901),
                is_clone: false,
                ok: true,
                soft_stale: false,
                ended_epoch: t0,
                summary: None,
                node_label: None,
            },
            CockpitRecentItem {
                owner_bot: "ops".to_owned(),
                owner_display: "Ops".to_owned(),
                channel_id: 302,
                message_id: Some(902),
                is_clone: false,
                ok: false,
                soft_stale: true,
                ended_epoch: t0 + 1,
                summary: None,
                node_label: None,
            },
            CockpitRecentItem {
                owner_bot: "ops".to_owned(),
                owner_display: "Ops".to_owned(),
                channel_id: 303,
                message_id: None,
                is_clone: false,
                ok: false,
                soft_stale: true,
                ended_epoch: t0 + 2,
                summary: None,
                node_label: None,
            },
            CockpitRecentItem {
                owner_bot: "ops".to_owned(),
                owner_display: "Ops".to_owned(),
                channel_id: 304,
                message_id: Some(904),
                is_clone: false,
                ok: false,
                soft_stale: false,
                ended_epoch: t0 + 3,
                summary: None,
                node_label: None,
            },
        ],
        ..CockpitSnapshot::default()
    };
    let zh = render_cockpit_v2(&snap, Locale::ZhCn, None).to_string();
    assert!(zh.contains("✅ <#301> · [查看回复]("));
    assert!(zh.contains("⚠️ <#302> · [查看状态]("));
    assert!(zh.contains("⚠️ <#303> · 观察超时 ·"));
    assert!(zh.contains("❌ <#304> · [查看异常]("));

    let en = render_cockpit_v2(&snap, Locale::En, None).to_string();
    assert!(en.contains("✅ <#301> · [View reply]("));
    assert!(en.contains("⚠️ <#302> · [View status]("));
    assert!(en.contains("⚠️ <#303> · Timed out quietly ·"));
    assert!(en.contains("❌ <#304> · [View error]("));
}

#[test]
fn cockpit_multinode_idle_overview_groups_same_owner_nodes_and_excludes_cross_owner() {
    let mut snap = CockpitSnapshot {
        guild_id: 3,
        bots_online: 1,
        bots_total: 1,
        federation_enabled: true,
        federation_listener_bound: true,
        idle_groups: vec![CockpitIdleGroup {
            owner_bot: "local-ops".to_owned(),
            owner_display: "Local Ops".to_owned(),
            main_channel_id: Some(101),
            owner_online: true,
            main_busy: false,
            idle_clones: Vec::new(),
        }],
        same_owner_nodes: vec![CockpitSameOwnerNode {
            node_id: "node-win".to_owned(),
            display_label: String::new(),
            reachable: true,
            healthy: true,
            version: "0.20.5".to_owned(),
            bots_online: 1,
            bots_total: 1,
            active_routes: Vec::new(),
            active_clones: Vec::new(),
            running_groups: Vec::new(),
            pending_ask_count: 0,
            pending_asks: Vec::new(),
            recent_completions: Vec::new(),
            offline_waiters_count: 0,
            degraded_lanes_count: 0,
            idle_groups: vec![CockpitIdleGroup {
                owner_bot: "win-ops".to_owned(),
                owner_display: "Win Ops".to_owned(),
                main_channel_id: Some(202),
                owner_online: true,
                main_busy: false,
                idle_clones: vec![CockpitIdleClone {
                    clone_id: "c-win-1".to_owned(),
                    thread_id: 303,
                }],
            }],
            topology_conflict: None,
            error: None,
        }],
        remote_nodes: vec![CockpitRemoteNode {
            node_id: "partner-mac".to_owned(),
            reachable: true,
            healthy: true,
            version: "0.20.5".to_owned(),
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

    let card = render_cockpit_v2(&snap, Locale::ZhCn, None);
    assert!(components_v2::count_v2_components(&card) <= components_v2::MAX_V2_COMPONENTS);
    assert!(test_total_v2_text_chars(&card) < 4000);
    let s = card.to_string();
    assert!(s.contains("空闲总览（2 主 · 1 分身）"), "{s}");
    assert!(s.contains("按节点与主频道聚合"), "{s}");
    assert!(s.contains("🖥️ **本机节点**"), "{s}");
    assert!(s.contains("🖥️ **node-win**"), "{s}");
    assert!(s.contains("<#101>"), "{s}");
    assert!(s.contains("<#202>"), "{s}");
    assert!(s.contains("<#303>"), "{s}");
    assert!(s.contains("node-win:win-ops"), "{s}");

    // Cross-owner partner node must never appear inside the Idle Overview drawer (id=1002).
    let idle_drawer = card[0]["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"].as_u64() == Some(1002))
        .unwrap()
        .to_string();
    assert!(!idle_drawer.contains("partner-mac"), "{idle_drawer}");

    // Single-node mode keeps compact single-node copy unchanged.
    snap.same_owner_nodes.clear();
    let single_idle = render_cockpit_v2(&snap, Locale::ZhCn, None)[0]["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"].as_u64() == Some(1002))
        .unwrap()
        .to_string();
    assert!(single_idle.contains("空闲总览（1 主 · 0 分身）"));
    assert!(!single_idle.contains("🖥️ **本机节点**"));

    // Remote ephemeral browser reads directly from TopologyRegistry.
    let dir = temp_dir("remote-idle-ephemeral");
    let cfg_doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "bots": [{"actor_key": "local-ops", "bot": 10, "keychain_service": "s", "keychain_account": "a"}],
        "routes": [{
            "lane_key": "local-ops-solo",
            "channel": 101,
            "bot_actor": "local-ops",
            "surface": {"kind": "private_solo"},
            "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q"), "conversation": "11111111-2222-3333-4444-555555555555"}
        }],
        "federation": {
            "enabled": true,
            "node_id": "hub",
            "listen_addr": "127.0.0.1:0",
            "nodes": [{
                "node_id": "node-win",
                "trust_tier": "same_owner",
                "secret_env": "BB_TEST_SECRET",
                "allowed_trust_domains": ["personal"]
            }]
        }
    });
    let cfg: crate::daemon_config::DaemonConfig = serde_json::from_value(cfg_doc).unwrap();
    let daemon = ValidatedDaemon::compile(cfg).unwrap();
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let fed = super::super::super::federation::FederationManager::open_with_config(
        daemon.config.federation.clone().unwrap(),
        &daemon.config.state_dir,
        BTreeMap::from([("node-win".to_owned(), b"test-secret-bytes-123456".to_vec())]),
    )
    .unwrap();
    let node_cfg = fed.same_owner_nodes()[0].clone();
    fed.topology
        .register_snapshot(
            &daemon,
            &clones,
            &node_cfg,
            crate::daemon::federation::control::NodeTopologySnapshot {
                node_id: "node-win".to_owned(),
                display_name: None,
                version: "0.20.5".to_owned(),
                bots: vec![crate::daemon::federation::control::RemoteBotSummary {
                    actor_key: "win-ops".to_owned(),
                    bot_id: 22,
                    display_name: "Win Ops".to_owned(),
                    online: true,
                }],
                routes: Vec::new(),
                clones: vec![
                    crate::daemon::federation::control::RemoteCloneSummary {
                        clone_id: "c-win-1".to_owned(),
                        name: "Triage".to_owned(),
                        owner_bot: "win-ops".to_owned(),
                        thread_id: 303,
                        parent_channel: 202,
                        trust_domain: "personal".to_owned(),
                        engine: "agy".to_owned(),
                        is_desktop_proxy: false,
                        in_flight: false,
                        started_epoch: None,
                        stage_note: None,
                        badge_label: None,
                    },
                    crate::daemon::federation::control::RemoteCloneSummary {
                        clone_id: "c-win-busy".to_owned(),
                        name: "Busy".to_owned(),
                        owner_bot: "win-ops".to_owned(),
                        thread_id: 304,
                        parent_channel: 202,
                        trust_domain: "personal".to_owned(),
                        engine: "agy".to_owned(),
                        is_desktop_proxy: false,
                        in_flight: true,
                        started_epoch: None,
                        stage_note: None,
                        badge_label: None,
                    },
                ],
                active_routes: 0,
                active_clones: 1,
                pending_ask_count: 0,
                pending_asks: Vec::new(),
                recent_completions: Vec::new(),
                offline_waiters_count: 0,
                degraded_lanes_count: 0,
                updated_epoch: 100,
            },
        )
        .unwrap();
    let ephem = render_idle_clones_ephemeral_with_federation(
        &daemon,
        &clones,
        None,
        None,
        Some(&fed),
        "node-win:win-ops",
        Locale::ZhCn,
    );
    assert!(ephem.contains("node-win"), "{ephem}");
    assert!(ephem.contains("<#303>"), "{ephem}");
    assert!(ephem.contains("Triage"), "{ephem}");
    assert!(!ephem.contains("<#304>"), "{ephem}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn multinode_cockpit_merges_friendly_names_asks_completions_running_tree_and_node_drilldown() {
    let t0 = 1_700_000_000i64;
    // Single-node omits node drill-down buttons.
    let single = CockpitSnapshot {
        guild_id: 3,
        local_node_label: "🏠 Home Hub".to_owned(),
        bots_online: 2,
        bots_total: 2,
        ..CockpitSnapshot::default()
    };
    assert!(
        !render_cockpit_v2(&single, Locale::ZhCn, None)
            .to_string()
            .contains("bb:cockpit_node:")
    );

    let multi = CockpitSnapshot {
        guild_id: 3,
        local_node_label: "🏠 Home Hub".to_owned(),
        bots_online: 2,
        bots_total: 2,
        running_groups: vec![CockpitRunningGroup {
            owner_bot: "local-main".to_owned(),
            owner_display: "Main".to_owned(),
            main_channel_id: Some(101),
            owner_online: true,
            main_running: true,
            main_started_epoch: Some(t0),
            main_note: Some("Orchestrator (Neon) · High".to_owned()),
            active_clones: Vec::new(),
        }],
        pending_asks: vec![CockpitAttentionAsk {
            ask: PendingAskSummary {
                channel_id: 101,
                message_id: Some(901),
                actor: "local-main".to_owned(),
                title: "Local Approve".to_owned(),
                danger: false,
                expires_epoch: t0 + 600,
            },
            owner_display: "Main".to_owned(),
            is_clone: false,
            node_label: None,
        }],
        recent_completions: vec![CockpitRecentItem {
            owner_bot: "local-main".to_owned(),
            owner_display: "Main".to_owned(),
            channel_id: 101,
            message_id: Some(801),
            is_clone: false,
            ok: true,
            soft_stale: false,
            ended_epoch: t0 + 10,
            summary: Some("Local done".to_owned()),
            node_label: None,
        }],
        idle_groups: vec![CockpitIdleGroup {
            owner_bot: "local-ops".to_owned(),
            owner_display: "Local Ops".to_owned(),
            main_channel_id: Some(102),
            owner_online: true,
            main_busy: false,
            idle_clones: vec![CockpitIdleClone {
                clone_id: "local-c1".to_owned(),
                thread_id: 103,
            }],
        }],
        same_owner_nodes: vec![CockpitSameOwnerNode {
            node_id: "office-win".to_owned(),
            display_label: "🏢 Office PC".to_owned(),
            reachable: true,
            healthy: true,
            version: "0.23.5".to_owned(),
            bots_online: 1,
            bots_total: 1,
            active_routes: Vec::new(),
            active_clones: Vec::new(),
            running_groups: vec![CockpitRunningGroup {
                owner_bot: "win-main".to_owned(),
                owner_display: "Win Main".to_owned(),
                main_channel_id: Some(201),
                owner_online: true,
                main_running: true,
                main_started_epoch: Some(t0 + 5),
                main_note: Some("Running build · Orchestrator (Neon)".to_owned()),
                active_clones: vec![CockpitRunningClone {
                    clone_id: "win-c1".to_owned(),
                    thread_id: 202,
                    runtime_tag: "agy".to_owned(),
                    is_desktop_proxy: false,
                    started_epoch: Some(t0 + 20),
                    note: Some("Check tests · Gemini Neon · High".to_owned()),
                }],
            }],
            pending_ask_count: 1,
            pending_asks: vec![CockpitAttentionAsk {
                ask: PendingAskSummary {
                    channel_id: 202,
                    message_id: Some(902),
                    actor: "win-c1".to_owned(),
                    title: "Remote Confirm".to_owned(),
                    danger: true,
                    expires_epoch: t0 + 500,
                },
                owner_display: "Win Main".to_owned(),
                is_clone: true,
                node_label: Some("🏢 Office PC".to_owned()),
            }],
            recent_completions: vec![CockpitRecentItem {
                owner_bot: "win-main".to_owned(),
                owner_display: "Win Main".to_owned(),
                channel_id: 201,
                message_id: Some(802),
                is_clone: false,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 25,
                summary: Some("Remote finished".to_owned()),
                node_label: Some("🏢 Office PC".to_owned()),
            }],
            offline_waiters_count: 0,
            degraded_lanes_count: 0,
            idle_groups: vec![CockpitIdleGroup {
                owner_bot: "win-main".to_owned(),
                owner_display: "Win Main".to_owned(),
                main_channel_id: Some(201),
                owner_online: true,
                main_busy: true,
                idle_clones: vec![CockpitIdleClone {
                    clone_id: "win-c2".to_owned(),
                    thread_id: 203,
                }],
            }],
            topology_conflict: None,
            error: None,
        }],
        ..CockpitSnapshot::default()
    };

    let card = render_cockpit_v2(&multi, Locale::ZhCn, Some(t0 + 30));
    assert!(components_v2::count_v2_components(&card) <= components_v2::MAX_V2_COMPONENTS);
    assert!(test_total_v2_text_chars(&card) < 4000);
    let s = card.to_string();
    assert!(s.contains("在线 **3/3**"), "{s}");
    assert!(s.contains("运行 **3**"), "{s}");
    assert!(s.contains("待看 **2**"), "{s}");
    assert!(s.contains("🏠 **Home Hub**"), "{s}");
    assert!(s.contains("🏢 **Office PC**"), "{s}");
    assert!(!s.contains("🖥️ 🏠"), "{s}");
    assert!(!s.contains("🖥️ 🏢"), "{s}");
    assert!(s.contains("https://discord.com/channels/3/202/902"), "{s}");
    assert!(s.contains("https://discord.com/channels/3/201/802"), "{s}");
    assert!(
        s.contains("└ 🧬 <#202> · Check tests · Gemini Neon · High (agy) · <t:"),
        "{s}"
    );
    assert!(s.contains("bb:cockpit_node:local"), "{s}");
    assert!(s.contains("bb:cockpit_node:office-win"), "{s}");
    assert!(s.contains("bb:cockpit_clear_recent"), "{s}");

    // Idle clone select uses pure assistant name in `label` and node + count in `description`.
    let extract_browse_opts = |rendered: &Value| -> Vec<Value> {
        rendered[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["type"] == 24)
            .filter_map(|c| c["items"].as_array())
            .flatten()
            .filter_map(|item| item["components"].as_array())
            .flatten()
            .filter_map(|row| row["components"].as_array())
            .flatten()
            .find(|c| c["custom_id"] == "bb:cockpit_browse_clones")
            .expect("missing bb:cockpit_browse_clones select")["options"]
            .as_array()
            .unwrap()
            .clone()
    };
    let zh_opts = extract_browse_opts(&card);
    assert_eq!(zh_opts.len(), 2);
    assert_eq!(zh_opts[0]["label"], "Local Ops");
    assert_eq!(zh_opts[0]["value"], "local-ops");
    assert_eq!(zh_opts[0]["description"], "🏠 Home Hub · 1 个空闲分身");
    assert_eq!(zh_opts[1]["label"], "Win Main");
    assert_eq!(zh_opts[1]["value"], "office-win:win-main");
    assert_eq!(zh_opts[1]["description"], "🏢 Office PC · 1 个空闲分身");

    let card_en = render_cockpit_v2(&multi, Locale::En, Some(t0 + 30));
    let en_opts = extract_browse_opts(&card_en);
    assert_eq!(en_opts[0]["label"], "Local Ops");
    assert_eq!(en_opts[0]["description"], "🏠 Home Hub · 1 idle clone");
    assert_eq!(en_opts[1]["label"], "Win Main");
    assert_eq!(en_opts[1]["description"], "🏢 Office PC · 1 idle clone");

    // Ephemeral drill-down cards for local, remote, and unknown nodes.
    let local_detail = render_cockpit_node_detail_v2(&multi, "local", Locale::ZhCn);
    assert!(components_v2::count_v2_components(&local_detail) <= components_v2::MAX_V2_COMPONENTS);
    assert!(test_total_v2_text_chars(&local_detail) < 4000);
    assert!(local_detail.to_string().contains("Local Approve"));

    let remote_detail = render_cockpit_node_detail_v2(&multi, "office-win", Locale::ZhCn);
    assert!(components_v2::count_v2_components(&remote_detail) <= components_v2::MAX_V2_COMPONENTS);
    assert!(test_total_v2_text_chars(&remote_detail) < 4000);
    let rs = remote_detail.to_string();
    assert!(rs.contains("🏢 Office PC"), "{rs}");
    assert!(rs.contains("Remote Confirm"), "{rs}");
    assert!(rs.contains("Remote finished"), "{rs}");
    assert!(rs.contains("<#202>"), "{rs}");
    assert!(rs.contains("<#203>"), "{rs}");

    let missing = render_cockpit_node_detail_v2(&multi, "missing-node", Locale::ZhCn);
    assert!(missing.to_string().contains("未找到节点"));

    // Verify remote clear watermark advances and resets cleanly.
    clear_remote_cleared_for_test();
    assert_eq!(remote_cleared_before("office-win"), 0);
    record_remote_recent_cleared(&["office-win".to_owned()], t0 + 50);
    assert_eq!(remote_cleared_before("office-win"), t0 + 50);
    clear_remote_cleared_for_test();
}
