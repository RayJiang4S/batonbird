use super::super::router::{
    RouteResolution, is_target_allowed_for_token, resolve_ingress_route, resolve_screen_header,
    resolve_voice_prefix, sanitize_screen_header,
};
use super::super::*;
use super::{build_fixture_daemon, mk_headless_clone, unique_dir};
use crate::daemon::clone::CloneRegistry;
use crate::daemon_config::{DaemonConfig, ValidatedDaemon};
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;

#[test]
fn four_tier_routing_aliases_homophones_anti_false_trigger_and_domain_isolation() {
    let dir = unique_dir("route");
    let daemon = build_fixture_daemon(&dir);
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    // Add one active personal clone and one restricted clone.
    let rec_ok = mk_headless_clone(
        "clone-personal-1",
        "coordinator",
        100,
        9001,
        "路由器排障方案",
        "personal",
        dir.clone(),
    );
    clones.insert(rec_ok).unwrap();

    let rec_work = mk_headless_clone(
        "clone-work-1",
        "workbot",
        300,
        9002,
        "生产告警排查",
        "work",
        dir.clone(),
    );
    clones.insert(rec_work).unwrap();

    let aliases = daemon.hot_ingress_aliases();
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    // 1. Bare vocative (no comma), nickname, homophone, and filler+verb all route accurately.
    match resolve_voice_prefix(&daemon, &aliases, &token, "老工帮我查一下路由器").unwrap()
    {
        RouteResolution::Matched {
            target,
            stripped_text,
            ..
        } => {
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(stripped_text.as_deref(), Some("帮我查一下路由器"));
        }
        other => panic!("unexpected {other:?}"),
    }
    match resolve_voice_prefix(&daemon, &aliases, &token, "喂，找工江说关掉公网").unwrap()
    {
        RouteResolution::Matched {
            target,
            stripped_text,
            ..
        } => {
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(stripped_text.as_deref(), Some("关掉公网"));
        }
        other => panic!("unexpected {other:?}"),
    }
    // Vocative with comma followed by "昨天..." IS addressing the bot.
    assert!(matches!(
        resolve_voice_prefix(&daemon, &aliases, &token, "工匠，昨天那个报告发我"),
        Some(RouteResolution::Matched { .. })
    ));

    // 2. Anti-false-trigger: `的`, third-person prose, and mid-sentence mention stay on default.
    for keep_default in [
        "工匠的方案还没改完",
        "老工昨天说今天重启",
        "老工刚才那边断网了",
        "你帮我问问工匠怎么配置",
        "工匠",
    ] {
        assert_eq!(
            resolve_voice_prefix(&daemon, &aliases, &token, keep_default),
            None,
            "must NOT misroute: {keep_default}"
        );
    }

    // 3. Cross-domain voice prefix returns DomainDenied (never silently misroutes!).
    assert!(matches!(
        resolve_voice_prefix(&daemon, &aliases, &token, "小工帮我发版本"),
        Some(RouteResolution::DomainDenied { target_domain, .. }) if target_domain == "work"
    ));

    let empty_channels = BTreeMap::new();
    // 4. Explicit target enforces ACL fail-closed.
    assert_eq!(
        resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &empty_channels,
            &token,
            Some("workbot"),
            None,
            Some("hi")
        ),
        Some(RouteResolution::ExplicitForbidden)
    );
    assert_eq!(
        resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &empty_channels,
            &token,
            Some("familybot"),
            None,
            Some("hi")
        ),
        Some(RouteResolution::ExplicitForbidden)
    );

    // 5. `screen_header` matches active personal clone and ignores forbidden work clone.
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &empty_channels,
        &token,
        None,
        Some("‹ 路由器排障方案 · 活跃"),
        Some("补充一点"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            ..
        } => {
            assert_eq!(route_source, "screen_header");
            assert_eq!(target.actor_or_clone_id(), "clone-personal-1");
            assert_eq!(target.open_url(3), "discord://discord.com/channels/3/9001");
        }
        other => panic!("unexpected {other:?}"),
    }
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &empty_channels,
        &token,
        None,
        Some("‹ 生产告警排查"),
        Some("hi"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            ..
        } => {
            assert_eq!(route_source, "default");
            assert_eq!(target.actor_or_clone_id(), "coordinator");
        }
        other => panic!("unexpected {other:?}"),
    }

    // Verify restricted domain is always blocked even if somehow matched.
    let fake_restricted = super::super::router::ResolvedIngressTarget::SoloRoute {
        lane_key: "fam".to_owned(),
        actor_key: "familybot".to_owned(),
        display_name: "Fam".to_owned(),
        channel_id: 400,
        trust_domain: "family_restricted".to_owned(),
        is_desktop: true,
    };
    assert!(!is_target_allowed_for_token(&fake_restricted, &token));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn screen_header_exact_emoji_clone_truncation_ambiguity_and_domain_guards() {
    let dir = unique_dir("screen-hdr");
    let daemon = build_fixture_daemon(&dir);
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();

    // Two active personal clones sharing a 4-char prefix ("组织权限") to verify ambiguity guard,
    // plus one uniquely prefixed active clone and one disallowed work clone.
    clones
        .insert(mk_headless_clone(
            "clone-perm-a",
            "coordinator",
            100,
            9101,
            "组织权限视图优化",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    clones
        .insert(mk_headless_clone(
            "clone-perm-b",
            "coordinator",
            100,
            9102,
            "组织权限审批流改造",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    clones
        .insert(mk_headless_clone(
            "clone-router",
            "coordinator",
            100,
            9103,
            "路由器排障专项方案",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    clones
        .insert(mk_headless_clone(
            "clone-work-priv",
            "workbot",
            300,
            9104,
            "生产告警排查专项",
            "work",
            dir.clone(),
        ))
        .unwrap();

    let aliases = daemon.hot_ingress_aliases();
    let mut channel_names = BTreeMap::new();
    channel_names.insert(200, "家庭工坊频道".to_owned());
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    // 1. Solo route exact matches: display name, actor_key, configured alias, cached channel name,
    //    leading `#`/Emoji/variation selector/`·`/chevron, and multi-line status bar OCR.
    for hdr in [
        "# Builder",
        "builder",
        "# \u{269b}\u{fe0f}\u{00b7}工匠",
        "17:32\n# 🔧·工匠",
        "‹ # 家庭工坊频道 >",
        "‹ builder-solo",
    ] {
        let hit = resolve_screen_header(&daemon, &clones, &aliases, &channel_names, &token, hdr)
            .unwrap_or_else(|| panic!("expected solo hit for {hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "builder", "hdr={hdr:?}");
    }

    // 2. Strategy Y inside `# 🔧·工匠`: bare vocative redirects across channels
    //    (`in_target_channel = false`), while verb/delegation stays on `screen_header` (`true`).
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channel_names,
        &token,
        None,
        Some("# 🔧·工匠"),
        Some("Alpha帮我看看日志"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(target.actor_or_clone_id(), "coordinator");
            assert_eq!(stripped_text.as_deref(), Some("帮我看看日志"));
            assert!(!in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channel_names,
        &token,
        None,
        Some("# 🔧·工匠"),
        Some("让Alpha帮我看看日志"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(route_source, "screen_header");
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(stripped_text, None);
            assert!(in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }

    // 3. Active clone exact title and mobile ellipsis-truncated prefix hits (`...` / `…`),
    //    including thread header with parent channel subtitle.
    for hdr in [
        "路由器排障专项方案",
        "‹ 路由器排障专项方案 · 活跃",
        "路由器排障...",
        "‹ 路由器排障…",
        "路由器排障...\n# 👑·Alpha",
        "组织权限视图...",
    ] {
        let expected = if hdr.starts_with("组织权限") {
            "clone-perm-a"
        } else {
            "clone-router"
        };
        let hit = resolve_screen_header(&daemon, &clones, &aliases, &channel_names, &token, hdr)
            .unwrap_or_else(|| panic!("expected clone hit for {hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), expected, "hdr={hdr:?}");
    }

    // 4. Short truncated prefix (`< 4` chars) is safely rejected.
    assert_eq!(
        resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            "路由器..."
        ),
        None
    );

    // 5. Ambiguous truncated clone prefix (`>= 2` clones share "组织权限") safely falls back.
    assert_eq!(
        resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            "组织权限..."
        ),
        None
    );

    // 6. Ambiguous solo alias safely falls back (no misroute).
    let mut ambig_aliases = aliases.clone();
    ambig_aliases
        .entry("coordinator".to_owned())
        .or_default()
        .push("共用别名".to_owned());
    ambig_aliases
        .entry("builder".to_owned())
        .or_default()
        .push("共用别名".to_owned());
    assert_eq!(
        resolve_screen_header(
            &daemon,
            &clones,
            &ambig_aliases,
            &channel_names,
            &token,
            "# 共用别名"
        ),
        None
    );

    // 7. Channel-list server name misses `screen_header` (even if it contains a bot name!)
    //    and falls back to `voice_prefix` or `default`.
    for server_hdr in ["Alpha Server", "我的AI总控服务器"] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &aliases,
                &channel_names,
                &token,
                server_hdr
            ),
            None,
            "server header must not match: {server_hdr}"
        );
    }
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channel_names,
        &token,
        None,
        Some("Alpha Server"),
        Some("老工帮我查一下路由器"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            ..
        } => {
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(target.actor_or_clone_id(), "builder");
        }
        other => panic!("unexpected {other:?}"),
    }

    // 8. Restricted / forbidden routes and clones are NEVER reachable via `screen_header`.
    for forbidden_hdr in [
        "# 🏠·FamilyBot",
        "familybot",
        "# 💼·WorkBot",
        "workbot",
        "生产告警排查专项",
        "生产告警...",
    ] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &aliases,
                &channel_names,
                &token,
                forbidden_hdr
            ),
            None,
            "forbidden header must return None: {forbidden_hdr}"
        );
    }

    // 9. `sanitize_screen_header` strips control chars (keeping `\n`) and caps at 256 chars.
    let raw = format!("\x07  line1\r\nline2 {}  ", "a".repeat(300));
    let sanitized = sanitize_screen_header(&raw).unwrap();
    assert_eq!(sanitized.chars().count(), 256);
    assert!(sanitized.starts_with("line1\nline2 "));
    assert!(!sanitized.contains('\x07'));
    assert!(!sanitized.contains('\r'));

    // 10. Real-device Apple Vision OCR artifacts: emoji misread as CJK + tight `-`/`•` + fullwidth brackets.
    let mut ocr_aliases = aliases.clone();
    ocr_aliases
        .entry("builder".to_owned())
        .or_default()
        .push("测试星".to_owned());
    for noisy_hdr in [
        "＜ #豳-工匠〉",
        "#率•工匠〉",
        "＜ #豳-测试星〉",
        "《#豳_工匠》",
    ] {
        let hit = resolve_screen_header(
            &daemon,
            &clones,
            &ocr_aliases,
            &channel_names,
            &token,
            noisy_hdr,
        )
        .unwrap_or_else(|| panic!("expected OCR hit for {noisy_hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "builder", "hdr={noisy_hdr:?}");
    }
    let clone_ocr = resolve_screen_header(
        &daemon,
        &clones,
        &ocr_aliases,
        &channel_names,
        &token,
        "＜ #豳-路由器排障...〉",
    )
    .expect("expected clone OCR truncated hit");
    assert_eq!(clone_ocr.actor_or_clone_id(), "clone-router");
    // Channel list server names MUST still miss even with fullwidth brackets.
    for server_hdr in ["＜ Alpha Server〉", "我的AI总控服务器"] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &ocr_aliases,
                &channel_names,
                &token,
                server_hdr
            ),
            None
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn strategy_y_vocative_redirect_delegation_stay_and_outside_verbs() {
    let dir = unique_dir("strategy-y");
    let daemon = build_fixture_daemon(&dir);
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let aliases = daemon.hot_ingress_aliases();
    let channels = BTreeMap::new();
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    // 1. Inside `# 👑·Alpha`, bare vocative (with or without filler) redirects to `builder`
    //    with `in_target_channel = false`.
    for text in ["工匠，帮我查磁盘", "喂，工匠，帮我查磁盘"] {
        match resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &channels,
            &token,
            None,
            Some("# 👑·Alpha"),
            Some(text),
        )
        .unwrap()
        {
            RouteResolution::Matched {
                target,
                route_source,
                stripped_text,
                in_target_channel,
            } => {
                assert_eq!(target.actor_or_clone_id(), "builder", "text={text}");
                assert_eq!(route_source, "voice_prefix", "text={text}");
                assert_eq!(stripped_text.as_deref(), Some("帮我查磁盘"), "text={text}");
                assert!(!in_target_channel, "text={text}");
            }
            other => panic!("unexpected {other:?} for {text}"),
        }
    }

    // 2. Inside `# 🔧·Builder`, bare vocative naming the same channel keeps `in_target_channel = true`.
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channels,
        &token,
        None,
        Some("# 🔧·Builder"),
        Some("工匠，帮我查磁盘"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(stripped_text.as_deref(), Some("帮我查磁盘"));
            assert!(in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }

    // 3 & 4. Inside `# 👑·Alpha`, delegated phrases, command verbs, polite lead-ins, and
    //        possessive/narrative prose ALL stay on `coordinator` (`screen_header`, `true`).
    for stay_text in [
        "你去跟工匠说一声",
        "让工匠查一下",
        "跟工匠说一下",
        "请工匠查一下",
        "ask builder check disk",
        "工匠的方案没改完",
        "工匠昨天说重启",
    ] {
        match resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &channels,
            &token,
            None,
            Some("# 👑·Alpha"),
            Some(stay_text),
        )
        .unwrap()
        {
            RouteResolution::Matched {
                target,
                route_source,
                stripped_text,
                in_target_channel,
            } => {
                assert_eq!(
                    target.actor_or_clone_id(),
                    "coordinator",
                    "text={stay_text}"
                );
                assert_eq!(route_source, "screen_header", "text={stay_text}");
                assert_eq!(stripped_text, None, "text={stay_text}");
                assert!(in_target_channel, "text={stay_text}");
            }
            other => panic!("unexpected {other:?} for {stay_text}"),
        }
    }

    // 5. Outside Discord (`screen_header = None`), verb commands still route via `voice_prefix`
    //    with longest-first verb suffix stripping and `in_target_channel = false`.
    match resolve_ingress_route(
        &daemon,
        &clones,
        &aliases,
        &channels,
        &token,
        None,
        None,
        Some("跟工匠说一下重启"),
    )
    .unwrap()
    {
        RouteResolution::Matched {
            target,
            route_source,
            stripped_text,
            in_target_channel,
        } => {
            assert_eq!(target.actor_or_clone_id(), "builder");
            assert_eq!(route_source, "voice_prefix");
            assert_eq!(stripped_text.as_deref(), Some("重启"));
            assert!(!in_target_channel);
        }
        other => panic!("unexpected {other:?}"),
    }

    // 6. Cross-domain bare vocative inside `# 👑·Alpha` fails closed (`DomainDenied`).
    assert!(matches!(
        resolve_ingress_route(
            &daemon,
            &clones,
            &aliases,
            &channels,
            &token,
            None,
            Some("# 👑·Alpha"),
            Some("小工，帮我发版本"),
        ),
        Some(RouteResolution::DomainDenied { target_domain, .. }) if target_domain == "work"
    ));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn screen_header_thread_isolation_and_leading_icon_only_stripping() {
    let dir = unique_dir("hdr-thread-iso");
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 蓝星工坊", "keychain_service": "s", "keychain_account": "b"}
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
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-builder"),
                    "conversation": "22222222-2222-3333-4444-555555555555"
                }
            }
        ],
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {
                "builder": ["工匠", "蓝星工坊"]
            },
            "tokens": [
                {
                    "id": "phone-personal",
                    "token_env": "BATONBIRD_TEST_INGRESS_TOK",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal"],
                    "allow_clones": true
                }
            ]
        }
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let aliases = daemon.hot_ingress_aliases();
    let channel_names = BTreeMap::new();
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    // 1. Unmatched / remote-node Thread headers MUST return `None` instead of degrading to parent
    //    or similarly named solo channels.
    for thread_hdr in [
        "工单进度跟踪处理\n#🏢·蓝星工坊-远端机",
        "工单进度跟踪处理\n#⚛️·工匠",
    ] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &aliases,
                &channel_names,
                &token,
                thread_hdr
            ),
            None,
            "unmatched thread header must not fall back to solo route: {thread_hdr:?}"
        );
    }

    // 2. Suffixed `#` channel headers MUST NOT be fragmented into the bare base name.
    for suffixed_hdr in [
        "#🏢·蓝星工坊-远端机",
        "#📦·蓝星工坊-旧归档",
        "#蓝星工坊-远端机",
    ] {
        assert_eq!(
            resolve_screen_header(
                &daemon,
                &clones,
                &aliases,
                &channel_names,
                &token,
                suffixed_hdr
            ),
            None,
            "suffixed channel header must not match base solo route: {suffixed_hdr:?}"
        );
    }

    // 3. Leading 1-2 char OCR-misread emoji prefixes still resolve cleanly to the full name.
    for ocr_hdr in [
        "＜ #豳-工匠〉",
        "#率•工匠〉",
        "＜ #豳-蓝星工坊〉",
        "#率•蓝星工坊〉",
    ] {
        let hit =
            resolve_screen_header(&daemon, &clones, &aliases, &channel_names, &token, ocr_hdr)
                .unwrap_or_else(|| panic!("expected OCR hit for {ocr_hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "builder", "hdr={ocr_hdr:?}");
    }

    // 4. Active local clone matches multi-line Thread headers; once archived, it returns `None`
    //    instead of falling back to the `#parent` solo route.
    clones
        .insert(mk_headless_clone(
            "clone-cap",
            "builder",
            200,
            9301,
            "容量与监控保障专项",
            "personal",
            dir.clone(),
        ))
        .unwrap();
    for active_thread_hdr in [
        "容量与监控保障专项\n#⚛️·工匠",
        "容量与监控保障专项\nin #⚛️·工匠",
        "17:32\n容量与监控保障专项\n#⚛️·工匠",
    ] {
        let hit = resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            active_thread_hdr,
        )
        .unwrap_or_else(|| panic!("expected active clone hit for {active_thread_hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "clone-cap");
    }
    clones.archive("clone-cap").unwrap();
    assert_eq!(
        resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            "容量与监控保障专项\n#⚛️·工匠",
        ),
        None
    );

    // 5. Status-bar-only lines above a `#channel` line do NOT trigger thread isolation.
    for status_hdr in ["17:32\n# 🔧·工匠", "7:14 5G 84%\n# 🔧·工匠"] {
        let hit = resolve_screen_header(
            &daemon,
            &clones,
            &aliases,
            &channel_names,
            &token,
            status_hdr,
        )
        .unwrap_or_else(|| panic!("expected solo hit with status bar for {status_hdr:?}"));
        assert_eq!(hit.actor_or_clone_id(), "builder", "hdr={status_hdr:?}");
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn ios_no_hash_thread_header_icon_ocr_disambiguation_and_diag() {
    use crate::daemon::federation::control::{
        NodeTopologySnapshot, RemoteBotSummary, RemoteCloneSummary, RemoteRouteSummary,
        SameOwnerNodeProjection,
    };

    let dir = unique_dir("ios-thread-ocr");
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "coordinator", "bot": 10, "display_name": "👑 Alpha", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "builder", "bot": 20, "display_name": "🔧 蓝星工坊", "keychain_service": "s", "keychain_account": "b"}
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
            "aliases": {
                "node-work:workdesk": ["远端工位", "工位助手"]
            },
            "tokens": [
                {
                    "id": "phone-full",
                    "token_env": "BATONBIRD_TEST_OCR_FULL",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal", "company"],
                    "allow_clones": true
                },
                {
                    "id": "phone-personal-only",
                    "token_env": "BATONBIRD_TEST_OCR_PERSONAL",
                    "default_target": "coordinator",
                    "allowed_trust_domains": ["personal"],
                    "allow_clones": true
                }
            ]
        }
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let aliases = daemon.hot_ingress_aliases();
    let channel_names = BTreeMap::new();
    let full_tok = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();
    let personal_tok = daemon.config.ingress.as_ref().unwrap().tokens[1].clone();

    let remote_nodes = vec![SameOwnerNodeProjection {
        node_id: "node-work".to_owned(),
        connected: true,
        snapshot: NodeTopologySnapshot {
            node_id: "node-work".to_owned(),
            display_name: Some("WorkStation".to_owned()),
            version: "0.24.2".to_owned(),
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
                is_desktop: true,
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
            clones: vec![
                RemoteCloneSummary {
                    clone_id: "clone-work-tech".to_owned(),
                    name: "工单协助".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9601,
                    parent_channel: 500,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
                RemoteCloneSummary {
                    clone_id: "clone-work-oncall".to_owned(),
                    name: "值班 Patrol".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9602,
                    parent_channel: 500,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
                RemoteCloneSummary {
                    clone_id: "clone-work-ticket".to_owned(),
                    name: "工单排查专项".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9603,
                    parent_channel: 500,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
            ],
            active_routes: 1,
            active_clones: 3,
            pending_ask_count: 0,
            pending_asks: Vec::new(),
            recent_completions: Vec::new(),
            offline_waiters_count: 0,
            degraded_lanes_count: 0,
            updated_epoch: 1_800_000_000,
        },
    }];

    // 1. Glued and space-separated leading icon OCR noise on 4-char `工单协助` and `值班 Patrol`
    //    with no-`#` Discord iOS subtitle `•远端工位` / `💼·远端工位`.
    for (hdr, expected_id) in [
        (
            "11:33 巴\n今工单协助〉\n•远端工位",
            "node-work:clone-work-tech",
        ),
        (
            "11:33 巴\n彡 工单协助 >\n•远端工位",
            "node-work:clone-work-tech",
        ),
        ("乡 工单协助 >\n💼·远端工位", "node-work:clone-work-tech"),
        (
            "11:33 巴\n今值班 Patrol〉\n•远端工位",
            "node-work:clone-work-oncall",
        ),
    ] {
        let (hit, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &full_tok,
            hdr,
        );
        assert_eq!(
            hit.as_ref().map(|t| t.target_id_for_response()),
            Some(expected_id.to_owned()),
            "hdr={hdr:?} diag={diag:?}"
        );
        assert!(diag.hdr_present);
        assert!(diag.hdr_thread, "hdr={hdr:?} diag={diag:?}");
        assert_eq!(
            diag.hdr_hit, "clone_icon_strip",
            "hdr={hdr:?} diag={diag:?}"
        );
        assert_eq!(diag.remote_clones_seen, 3);
    }

    // 2. 10% tight crop where subtitle is cut off still hits unique `工单协助` clone.
    let (tight_hit, tight_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "11:33 巴\n今工单协助〉",
    );
    assert_eq!(
        tight_hit.as_ref().map(|t| t.target_id_for_response()),
        Some("node-work:clone-work-tech".to_owned())
    );
    assert!(!tight_diag.hdr_thread);
    assert_eq!(tight_diag.hdr_hit, "clone_icon_strip");

    // 3. Unknown/archived clone title + no-`#` parent subtitle MUST return `None`
    //    and NEVER degrade to parent solo `workdesk`.
    for hdr in [
        "11:33 巴\n已归档不存在分身 >\n•远端工位",
        "未同步分身 >\n💼·远端工位",
    ] {
        let (miss, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &full_tok,
            hdr,
        );
        assert!(
            miss.is_none(),
            "must not fall back to parent solo: {hdr:?} -> {miss:?}"
        );
        assert!(diag.hdr_thread, "hdr={hdr:?} diag={diag:?}");
        assert_eq!(diag.hdr_hit, "miss", "hdr={hdr:?} diag={diag:?}");
    }

    // 4. Ellipsis-truncated glued leading icon (`今工单排查…` -> `工单排查`, 4 chars).
    let (pref_hit, pref_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "今工单排查…\n•远端工位",
    );
    assert_eq!(
        pref_hit.as_ref().map(|t| t.target_id_for_response()),
        Some("node-work:clone-work-ticket".to_owned())
    );
    assert!(pref_diag.hdr_thread);
    assert_eq!(pref_diag.hdr_hit, "clone_prefix");

    // 5. Same-name `工单协助` clones across different parent channels disambiguate via
    //    `parent_channel_hint`, and fail closed (`None`) when the subtitle is absent.
    clones
        .insert(mk_headless_clone(
            "clone-local-tech",
            "builder",
            200,
            9701,
            "工单协助",
            "personal",
            dir.join("local-tech"),
        ))
        .unwrap();
    let (rem_disamb, _) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "今工单协助〉\n•远端工位",
    );
    assert_eq!(
        rem_disamb.as_ref().map(|t| t.target_id_for_response()),
        Some("node-work:clone-work-tech".to_owned())
    );
    let (loc_disamb, _) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "今工单协助〉\n•蓝星工坊",
    );
    assert_eq!(
        loc_disamb.as_ref().map(|t| t.target_id_for_response()),
        Some("clone-local-tech".to_owned())
    );
    let (ambig_hit, ambig_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "今工单协助〉",
    );
    assert!(
        ambig_hit.is_none(),
        "ambiguous clone without subtitle must fail closed"
    );
    assert_eq!(ambig_diag.hdr_hit, "miss");

    // 6. Normal solo channel header with chat line underneath still resolves as `solo`.
    let (solo_hit, solo_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &full_tok,
        "11:33 巴\n# 👑·Alpha\n刚查了一下远端工位",
    );
    assert_eq!(
        solo_hit.as_ref().map(|t| t.target_id_for_response()),
        Some("coordinator".to_owned())
    );
    assert!(!solo_diag.hdr_thread);
    assert_eq!(solo_diag.hdr_hit, "solo");

    // 7. Personal-only token cannot match company Thread even with no-`#` subtitle.
    let (denied_hit, denied_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &personal_tok,
        "11:33 巴\n工单协助 >\n•远端工位",
    );
    assert!(denied_hit.is_none());
    assert!(denied_diag.hdr_thread);
    assert_eq!(denied_diag.hdr_hit, "miss");
    assert_eq!(denied_diag.remote_clones_seen, 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn apple_vision_ocr_fullwidth_hash_separators_glued_solo_dual_icon_and_bullet_ellipsis() {
    use crate::daemon::federation::control::{
        NodeTopologySnapshot, RemoteBotSummary, RemoteCloneSummary, RemoteRouteSummary,
        SameOwnerNodeProjection,
    };

    let dir = unique_dir("vision-ocr-4");
    fs::create_dir_all(dir.join("state")).unwrap();
    let doc = json!({
        "version": 1,
        "locale": "zh-CN",
        "guild": 3,
        "owner": 1,
        "state_dir": dir.join("state"),
        "desktop_socket": dir.join("desktop.sock"),
        "bots": [
            {"actor_key": "workshop", "bot": 10, "display_name": "🔧 蓝星工坊", "keychain_service": "s", "keychain_account": "a"},
            {"actor_key": "artisan", "bot": 20, "display_name": "🩺 工匠台", "keychain_service": "s", "keychain_account": "b"},
            {"actor_key": "ring", "bot": 30, "display_name": "🪐 星环台", "keychain_service": "s", "keychain_account": "c"},
            {"actor_key": "architect", "bot": 40, "display_name": "🧭 架构助手", "keychain_service": "s", "keychain_account": "d"},
            {"actor_key": "ops", "bot": 50, "display_name": "📋 00｜运营中枢", "keychain_service": "s", "keychain_account": "e"},
            {"actor_key": "data", "bot": 60, "display_name": "📊 05｜数据验证", "keychain_service": "s", "keychain_account": "f"}
        ],
        "routes": [
            {"lane_key": "workshop-solo", "channel": 100, "bot_actor": "workshop", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-1"), "conversation": "11111111-2222-3333-4444-555555555551"}},
            {"lane_key": "artisan-solo", "channel": 200, "bot_actor": "artisan", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-2"), "conversation": "11111111-2222-3333-4444-555555555552"}},
            {"lane_key": "ring-solo", "channel": 300, "bot_actor": "ring", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-3"), "conversation": "11111111-2222-3333-4444-555555555553"}},
            {"lane_key": "architect-solo", "channel": 400, "bot_actor": "architect", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-4"), "conversation": "11111111-2222-3333-4444-555555555554"}},
            {"lane_key": "ops-solo", "channel": 500, "bot_actor": "ops", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-5"), "conversation": "11111111-2222-3333-4444-555555555555"}},
            {"lane_key": "data-solo", "channel": 600, "bot_actor": "data", "trust_domain": "personal", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-6"), "conversation": "11111111-2222-3333-4444-555555555556"}}
        ],
        "ingress": {
            "enabled": true,
            "listen_addr": "127.0.0.1:18499",
            "aliases": {
                "ops": ["运营中枢"],
                "data": ["数据验证"],
                "node-work:workdesk": ["远端工位"]
            },
            "tokens": [
                {
                    "id": "phone-full",
                    "token_env": "BATONBIRD_TEST_VISION_4",
                    "default_target": "workshop",
                    "allowed_trust_domains": ["personal", "company"],
                    "allow_clones": true
                }
            ]
        }
    });
    let daemon = Arc::new(
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap(),
    );
    let clones = CloneRegistry::open(&dir.join("state")).unwrap();
    let aliases = daemon.hot_ingress_aliases();
    let channel_names = BTreeMap::new();
    let token = daemon.config.ingress.as_ref().unwrap().tokens[0].clone();

    let remote_nodes = vec![SameOwnerNodeProjection {
        node_id: "node-work".to_owned(),
        connected: true,
        snapshot: NodeTopologySnapshot {
            node_id: "node-work".to_owned(),
            display_name: Some("WorkStation".to_owned()),
            version: "0.24.2".to_owned(),
            bots: vec![RemoteBotSummary {
                actor_key: "workdesk".to_owned(),
                bot_id: 70,
                display_name: "🏢 远端工位".to_owned(),
                online: true,
            }],
            routes: vec![RemoteRouteSummary {
                lane_key: "workdesk-solo".to_owned(),
                bot_actor: "workdesk".to_owned(),
                channel_id: 700,
                trust_domain: "company".to_owned(),
                is_desktop: true,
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
            clones: vec![
                RemoteCloneSummary {
                    clone_id: "clone-long-1".to_owned(),
                    name: "🎛️01｜交互与课堂工程".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9801,
                    parent_channel: 700,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
                RemoteCloneSummary {
                    clone_id: "clone-story-1".to_owned(),
                    name: "第8批·06 故事绘本 StyleAL 验收 (3A.7.2)".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9802,
                    parent_channel: 700,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
                RemoteCloneSummary {
                    clone_id: "clone-short-1".to_owned(),
                    name: "工单协助".to_owned(),
                    owner_bot: "workdesk".to_owned(),
                    thread_id: 9803,
                    parent_channel: 700,
                    trust_domain: "company".to_owned(),
                    engine: "agy".to_owned(),
                    is_desktop_proxy: false,
                    in_flight: false,
                    started_epoch: None,
                    stage_note: None,
                    badge_label: None,
                },
            ],
            active_routes: 1,
            active_clones: 3,
            pending_ask_count: 0,
            pending_asks: Vec::new(),
            recent_completions: Vec::new(),
            offline_waiters_count: 0,
            degraded_lanes_count: 0,
            updated_epoch: 1_800_000_000,
        },
    }];

    // 1. Fullwidth hash (`＃`, U+FF03) headers & suffixed non-fragmentation.
    for (hdr, expected_id, expected_hit) in [
        ("个 ＃翻•蓝星工坊>", "workshop", "solo"),
        ("＃心•工匠台>", "artisan", "solo"),
        ("＃。。星环台，", "ring", "solo"),
        ("＃◎架构助手", "architect", "solo"),
    ] {
        let (hit, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &token,
            hdr,
        );
        assert_eq!(
            hit.as_ref().map(|t| t.target_id_for_response()),
            Some(expected_id.to_owned()),
            "hdr={hdr:?} diag={diag:?}"
        );
        assert_eq!(diag.hdr_hit, expected_hit, "hdr={hdr:?} diag={diag:?}");
    }
    let (suffixed_miss, _) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &token,
        "＃ •蓝星工坊-旧归档>",
    );
    assert!(
        suffixed_miss.is_none(),
        "suffixed fullwidth hash channel must not match bare base route: {suffixed_miss:?}"
    );

    // 2. OCR separator variants (`,`, `，`, `.`, `|`) + `#`-only glued solo icon strip.
    for (hdr, expected_id, expected_hit) in [
        ("#』，运营中枢，", "ops", "solo"),
        ("#@.00|运营中枢", "ops", "solo"),
        ("# m-05 |数据验证，", "data", "solo"),
        ("#SJ工匠台，", "artisan", "solo_icon_strip"),
    ] {
        let (hit, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &token,
            hdr,
        );
        assert_eq!(
            hit.as_ref().map(|t| t.target_id_for_response()),
            Some(expected_id.to_owned()),
            "hdr={hdr:?} diag={diag:?}"
        );
        assert_eq!(diag.hdr_hit, expected_hit, "hdr={hdr:?} diag={diag:?}");
    }
    let (non_hash_solo_miss, _) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &token,
        "SJ工匠台",
    );
    assert!(
        non_hash_solo_miss.is_none(),
        "glued solo icon strip must stay strictly scoped to #/＃ lines"
    );

    // 3. Dual-icon 3-char glued prefix on long (`>= 8`-char) clone Thread header succeeds;
    //    short (`4`-char) clone strictly rejects 3-char glued prefixes.
    let (long_hit, long_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &token,
        "三留801 | 交互与课堂工程\n•远端工位",
    );
    assert_eq!(
        long_hit.as_ref().map(|t| t.target_id_for_response()),
        Some("node-work:clone-long-1".to_owned())
    );
    assert!(long_diag.hdr_thread);
    assert_eq!(long_diag.hdr_hit, "clone_icon_strip");

    let (short_triple_miss, short_triple_diag) = router::resolve_screen_header_with_remotes_diag(
        &daemon,
        &clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        &token,
        "三留8工单协助\n•远端工位",
    );
    assert!(short_triple_miss.is_none());
    assert!(short_triple_diag.hdr_thread);
    assert_eq!(short_triple_diag.hdr_hit, "miss");

    // 4. Bullet-dot ellipsis truncation (`.•` and single `•` on `>= 10`-char Thread headers);
    //    short non-thread `•` must NOT trigger truncation.
    for hdr in [
        "第8批•06 故事绘本 StyleAL 验收 （3A.7.•\n•远端工位",
        "第8批•06 故事绘本 StyleAL 验收•\n•远端工位",
    ] {
        let (hit, diag) = router::resolve_screen_header_with_remotes_diag(
            &daemon,
            &clones,
            &remote_nodes,
            &aliases,
            &channel_names,
            &token,
            hdr,
        );
        assert_eq!(
            hit.as_ref().map(|t| t.target_id_for_response()),
            Some("node-work:clone-story-1".to_owned()),
            "hdr={hdr:?} diag={diag:?}"
        );
        assert!(diag.hdr_thread, "hdr={hdr:?}");
        assert_eq!(diag.hdr_hit, "clone_prefix", "hdr={hdr:?} diag={diag:?}");
    }
    assert_eq!(router::extract_truncated_prefix("短标题•"), None);

    let _ = fs::remove_dir_all(&dir);
}
