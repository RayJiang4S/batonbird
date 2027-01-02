//! Offline and live configuration validation, executable checks, and route scope checks.
use crate::{
    daemon_config::{
        CompiledRoute, DaemonConfig, DaemonRuntimeSpec, LaneMode, RouteSurfaceSpec, ValidatedDaemon,
    },
    lane_runtime::{
        EXTERNAL_VOLUME_PROBE_TIMEOUT, Result, check_private_file, load_keychain_token,
        probe_external_volume_dir,
    },
    preview::{DiscordPreview, PreviewHttp, ScopeCheckFailure},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path};
use ureq::http::HeaderValue;

pub(crate) fn load_and_compile(config_path: &Path) -> Result<ValidatedDaemon> {
    check_private_file(config_path)?;
    let raw = fs::read(config_path).map_err(|_| "config_read")?;
    let cfg = DaemonConfig::from_json_bytes(&raw)?;
    ValidatedDaemon::compile(cfg).map(|d| d.with_config_path(config_path.to_path_buf()))
}

pub(crate) fn verify_active_executables(daemon: &ValidatedDaemon) -> Result<()> {
    for route in &daemon.routes {
        if route.spec.mode != LaneMode::Active {
            continue;
        }
        match &route.spec.runtime {
            DaemonRuntimeSpec::Agy {
                executable,
                add_dirs,
                system_prompt_file,
                ..
            } => {
                if !executable.is_file() {
                    return Err("executable");
                }
                if let Some(prompt_path) = system_prompt_file
                    && !prompt_path.starts_with("/Volumes")
                    && !prompt_path.is_file()
                {
                    return Err("system_prompt_missing");
                }
                for dir in add_dirs {
                    if !dir.starts_with("/Volumes") && !dir.is_dir() {
                        return Err("add_dir_missing");
                    }
                }
            }
            DaemonRuntimeSpec::Codex { executable, .. } => {
                if !executable.is_file() {
                    return Err("executable");
                }
            }
            DaemonRuntimeSpec::DesktopPull { .. } => {}
        }
    }
    let media = daemon.hot_media();
    if media.audio.enabled {
        for provider in &media.audio.providers {
            if let crate::daemon_config::MediaAudioProviderSpec::Cli { command, .. } = provider
                && !command.starts_with("/Volumes")
                && !command.is_file()
            {
                return Err("media_cli_executable");
            }
        }
    }
    Ok(())
}

pub(crate) fn summarize_counts(daemon: &ValidatedDaemon, probes_checked: usize) -> Value {
    let active_routes = daemon
        .routes
        .iter()
        .filter(|r| r.spec.mode == LaneMode::Active)
        .count();
    let shadow_routes = daemon
        .routes
        .iter()
        .filter(|r| r.spec.mode == LaneMode::Shadow)
        .count();
    let disabled_routes = daemon
        .routes
        .iter()
        .filter(|r| r.spec.mode == LaneMode::Disabled)
        .count();
    let collab_routes = daemon
        .routes
        .iter()
        .filter(|r| matches!(r.spec.surface, RouteSurfaceSpec::PrivateCollab { .. }))
        .count();
    let shared_locked_routes = daemon
        .routes
        .iter()
        .filter(|r| matches!(r.spec.surface, RouteSurfaceSpec::SharedLocked { .. }))
        .count();
    let desktop_push_routes = daemon
        .routes
        .iter()
        .filter(|r| {
            r.spec.mode == LaneMode::Active
                && matches!(
                    r.spec.runtime,
                    DaemonRuntimeSpec::DesktopPull {
                        delivery: crate::daemon_config::DesktopDeliveryMode::Push,
                        ..
                    }
                )
        })
        .count();
    let desktop_push_local_peers = daemon
        .enabled_local_peers()
        .into_iter()
        .filter(|lp| lp.delivery == crate::daemon_config::DesktopDeliveryMode::Push)
        .count();
    let federation_enabled = daemon.config.federation.as_ref().is_some_and(|f| f.enabled);
    let federation_nodes = daemon
        .config
        .federation
        .as_ref()
        .filter(|f| f.enabled)
        .map(|f| f.nodes.len())
        .unwrap_or(0);
    let cockpit_enabled = daemon.config.cockpit.as_ref().is_some_and(|c| c.enabled);
    let trusted_admin_bots = daemon.config.trusted_admin_bot_strings();
    let trusted_delegates = daemon.config.trusted_delegate_audit_json();
    json!({
        "bots": daemon.bots.len(),
        "enabled_bots": daemon.enabled_bots().len(),
        "active_routes": active_routes,
        "shadow_routes": shadow_routes,
        "disabled_routes": disabled_routes,
        "collab_routes": collab_routes,
        "shared_locked_routes": shared_locked_routes,
        "desktop_push_routes": desktop_push_routes,
        "desktop_push_local_peers": desktop_push_local_peers,
        "federation_enabled": federation_enabled,
        "federation_nodes": federation_nodes,
        "cockpit_enabled": cockpit_enabled,
        "clone_to_root_policy": daemon.config.peer_bus.clone_to_root_policy.as_str(),
        "trusted_admin_bot_count": trusted_admin_bots.len(),
        "trusted_admin_bots": trusted_admin_bots,
        "trusted_delegate_count": trusted_delegates.len(),
        "trusted_delegates": trusted_delegates,
        "media": daemon.media_audit_json(),
        "ingress": daemon.ingress_audit_json(),
        "lifecycle_hooks_count": daemon.config.lifecycle_hooks.len(),
        "legacy_guard": true,
        "external_volumes_checked": probes_checked,
        "external_volumes_ok": true,
    })
}

fn report_scope_denied(surface: &str, channel: u64, bot: u64, err: &ScopeCheckFailure) {
    let detail = err.to_diagnostic_json();
    if super::is_daemon_serve_mode() {
        let _ = super::emit(json!({
            "scope_denied": true,
            "surface": surface,
            "channel": channel,
            "bot": bot,
            "detail": detail,
        }));
    } else {
        eprintln!("scope_denied ({surface}, channel={channel}, bot={bot}): {detail}");
    }
}

pub(crate) fn check_solo_channel_scope_diagnosed(
    daemon: &ValidatedDaemon,
    api: &DiscordPreview,
    channel: u64,
    bot: u64,
) -> std::result::Result<(), ScopeCheckFailure> {
    let trusted_admin_bots = daemon.config.trusted_admin_bot_set();
    let allowed_delegates = daemon.delegates_for_solo_channel(channel);
    api.check_gateway_scope_with_policy(
        daemon.config.guild.get(),
        channel,
        daemon.config.owner.get(),
        bot,
        crate::gateway::audience::AudiencePolicy {
            guild_owner: daemon.config.effective_guild_owner().get(),
            trusted_admin_bots: &trusted_admin_bots,
            allowed_delegates: &allowed_delegates,
        },
    )
}

pub(crate) fn check_solo_channel_scope(
    daemon: &ValidatedDaemon,
    api: &DiscordPreview,
    channel: u64,
    bot: u64,
) -> bool {
    match check_solo_channel_scope_diagnosed(daemon, api, channel, bot) {
        Ok(()) => true,
        Err(err) => {
            report_scope_denied("solo", channel, bot, &err);
            false
        }
    }
}

pub(crate) fn check_cockpit_scope(
    daemon: &ValidatedDaemon,
    api: &DiscordPreview,
    ck: &crate::daemon_config::CockpitConfig,
) -> bool {
    let Some(bot) = daemon.bots.get(ck.bot.trim()) else {
        return false;
    };
    let trusted_admin_bots = daemon.config.trusted_admin_bot_set();
    let empty_delegates = std::collections::BTreeSet::new();
    match api.check_gateway_scope_with_policy(
        daemon.config.guild.get(),
        ck.channel.get(),
        daemon.config.owner.get(),
        bot.bot.get(),
        crate::gateway::audience::AudiencePolicy {
            guild_owner: daemon.config.effective_guild_owner().get(),
            trusted_admin_bots: &trusted_admin_bots,
            allowed_delegates: &empty_delegates,
        },
    ) {
        Ok(()) => true,
        Err(err) => {
            report_scope_denied("cockpit", ck.channel.get(), bot.bot.get(), &err);
            false
        }
    }
}

pub(crate) fn check_route_scope_diagnosed(
    daemon: &ValidatedDaemon,
    api: &DiscordPreview,
    route: &CompiledRoute,
) -> std::result::Result<(), ScopeCheckFailure> {
    let guild_owner = daemon.config.effective_guild_owner().get();
    let trusted_admin_bots = daemon.config.trusted_admin_bot_set();
    let empty_delegates = std::collections::BTreeSet::new();
    match &route.spec.surface {
        RouteSurfaceSpec::PrivateSolo => {
            let allowed_delegates = daemon.delegates_for_route(route);
            let policy = crate::gateway::audience::AudiencePolicy {
                guild_owner,
                trusted_admin_bots: &trusted_admin_bots,
                allowed_delegates: &allowed_delegates,
            };
            api.check_gateway_scope_with_policy(
                daemon.config.guild.get(),
                route.spec.channel.get(),
                daemon.config.owner.get(),
                route.bot.bot.get(),
                policy,
            )
        }
        RouteSurfaceSpec::PrivateCollab { .. } => {
            let Some(cr) = route.collab.as_ref() else {
                return Err(ScopeCheckFailure::InvalidInput);
            };
            let policy = crate::gateway::audience::AudiencePolicy {
                guild_owner,
                trusted_admin_bots: &trusted_admin_bots,
                allowed_delegates: &empty_delegates,
            };
            api.check_collab_scope_with_policy(
                daemon.config.guild.get(),
                route.spec.channel.get(),
                daemon.config.owner.get(),
                route.bot.bot.get(),
                &cr.allowed_bots,
                policy,
            )
        }
        RouteSurfaceSpec::SharedLocked { .. } => Ok(()),
    }
}

pub(crate) fn report_route_scope_denied(route: &CompiledRoute, err: &ScopeCheckFailure) {
    let surface = match route.spec.surface {
        RouteSurfaceSpec::PrivateSolo => "private_solo",
        RouteSurfaceSpec::PrivateCollab { .. } => "private_collab",
        RouteSurfaceSpec::SharedLocked { .. } => "shared_locked",
    };
    report_scope_denied(surface, route.spec.channel.get(), route.bot.bot.get(), err);
}

pub(crate) fn check_route_scope(
    daemon: &ValidatedDaemon,
    api: &DiscordPreview,
    route: &CompiledRoute,
) -> bool {
    match check_route_scope_diagnosed(daemon, api, route) {
        Ok(()) => true,
        Err(err) => {
            report_route_scope_denied(route, &err);
            false
        }
    }
}

pub(crate) fn offline_check(config_path: &Path) -> Result<Value> {
    let daemon = load_and_compile(config_path)?;
    daemon.check_daemon_legacy_guard()?;
    verify_active_executables(&daemon)?;
    let probes = daemon.collect_external_volume_probes();
    for path in &probes {
        probe_external_volume_dir(path, EXTERNAL_VOLUME_PROBE_TIMEOUT)?;
    }
    let mut summary = summarize_counts(&daemon, probes.len());
    summary["daemon_offline_check"] = json!(true);
    let active_clones = super::clone::load_active_clones_readonly(&daemon.config.state_dir);
    let aliases = daemon.hot_ingress_aliases();
    let empty_names = std::collections::BTreeMap::new();
    let name_warnings =
        super::ingress::lint::lint_all_names(&daemon, &active_clones, &[], &aliases, &empty_names);
    if !name_warnings.is_empty() {
        summary["name_warnings"] = json!(name_warnings);
    }
    Ok(summary)
}

pub(crate) fn live_check(config_path: &Path) -> Result<Value> {
    let daemon = load_and_compile(config_path)?;
    daemon.check_daemon_legacy_guard()?;
    verify_active_executables(&daemon)?;
    let probes = daemon.collect_external_volume_probes();
    for path in &probes {
        probe_external_volume_dir(path, EXTERNAL_VOLUME_PROBE_TIMEOUT)?;
    }
    let mut clients = BTreeMap::new();
    for bot in daemon.enabled_bots() {
        let token = load_keychain_token(&bot.keychain_service, &bot.keychain_account)?;
        let mut header =
            HeaderValue::from_str(&format!("Bot {token}")).map_err(|_| "credential")?;
        header.set_sensitive(true);
        let api =
            DiscordPreview::connect(PreviewHttp::new(header).ok_or("header")?, bot.bot, |_| {
                false
            })
            .ok_or("identity")?;
        clients.insert(bot.actor_key.clone(), api);
    }
    if !daemon.config.trusted_delegates.is_empty() {
        let api = clients.values().next().ok_or("identity")?;
        for delegate in &daemon.config.trusted_delegates {
            api.verify_human_guild_member(daemon.config.guild.get(), delegate.user.get())?;
        }
    }
    super::media::verify_media_credentials(&daemon.hot_media())?;
    super::ingress::auth::verify_ingress_credentials(&daemon)?;
    for route in &daemon.routes {
        if !route.spec.mode.is_live() {
            continue;
        }
        let api = clients.get(&route.bot.actor_key).ok_or("identity")?;
        if !check_route_scope(&daemon, api, route) {
            return match route.spec.surface {
                RouteSurfaceSpec::PrivateCollab { .. } => Err("collab_scope"),
                _ => Err("scope"),
            };
        }
    }
    if let Some(ref ck) = daemon.config.cockpit
        && ck.enabled
    {
        let api = clients.get(ck.bot.trim()).ok_or("identity")?;
        if !check_cockpit_scope(&daemon, api, ck) {
            return Err("cockpit_scope");
        }
    }
    let mut summary = summarize_counts(&daemon, probes.len());
    summary["daemon_check"] = json!(true);
    summary["identity"] = json!(true);
    summary["scope"] = json!(true);
    let active_clones = super::clone::load_active_clones_readonly(&daemon.config.state_dir);
    let aliases = daemon.hot_ingress_aliases();
    let empty_names = std::collections::BTreeMap::new();
    let name_warnings =
        super::ingress::lint::lint_all_names(&daemon, &active_clones, &[], &aliases, &empty_names);
    if !name_warnings.is_empty() {
        summary["name_warnings"] = json!(name_warnings);
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn offline_check_validates_private_multi_bot_config_and_rejects_loose_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("batonbird-daemon-cli-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("daemon.json");
        let legacy_path = dir.join("legacy.json");
        fs::write(
            &legacy_path,
            json!({"channels":{"discord":{"bindings":[
                {"channel_id":"500","enabled":true,"agent":"lead-main","bot_token_ref":"keychain:other:lead-main"}
            ]}}})
            .to_string(),
        )
        .unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "legacy_config": legacy_path,
            "bots": [
                {"actor_key": "batonbird", "bot": 2, "keychain_service": "svc", "keychain_account": "bb"},
                {"actor_key": "lead-ops", "bot": 20, "keychain_service": "svc", "keychain_account": "vic"},
                {"actor_key": "lead-main", "bot": 30, "keychain_service": "svc", "keychain_account": "aa"}
            ],
            "routes": [
                {
                    "lane_key": "bb-solo",
                    "channel": 100,
                    "bot_actor": "batonbird",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": "/usr/bin/true",
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
                    }
                },
                {
                    "lane_key": "vic-codex",
                    "channel": 200,
                    "bot_actor": "lead-ops",
                    "mode": "disabled",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "codex",
                        "cwd": dir,
                        "executable": "/usr/bin/true",
                        "codex_home": dir,
                        "model": "m",
                        "effort": "high",
                        "fast": true
                    }
                },
                {
                    "lane_key": "bb-collab",
                    "channel": 500,
                    "bot_actor": "batonbird",
                    "surface": {"kind": "private_collab", "peers": ["lead-main"]},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": "/usr/bin/true",
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
                    }
                }
            ]
        });
        fs::write(&cfg_path, serde_json::to_vec(&doc).unwrap()).unwrap();
        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(offline_check(&cfg_path).unwrap_err(), "config_mode");

        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600)).unwrap();
        let summary = offline_check(&cfg_path).unwrap();
        assert_eq!(summary["daemon_offline_check"], true);
        assert_eq!(summary["bots"], 3);
        assert_eq!(summary["active_routes"], 2);
        assert_eq!(summary["disabled_routes"], 1);
        assert_eq!(summary["collab_routes"], 1);
        assert_eq!(summary["legacy_guard"], true);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn offline_check_accepts_dual_agy_bots_and_single_route_rollback_to_legacy() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("batonbird-daemon-dual-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let obsidian = dir.join("obsidian");
        fs::create_dir_all(&obsidian).unwrap();
        let rules = dir.join("SYSTEM_RULES.md");
        fs::write(&rules, "# rules\n").unwrap();
        let legacy = dir.join("legacy.json");
        let cfg_path = dir.join("daemon.json");

        // Legacy still has lead-ops enabled -> fails closed while lead-ops-solo is active.
        fs::write(
            &legacy,
            json!({"channels":{"discord":{"bindings":[
                {"channel_id":"200","enabled":true,"agent":"lead-ops","bot_token_ref":"keychain:svc/vic"}
            ]}}})
            .to_string(),
        )
        .unwrap();
        let mut doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "legacy_config": legacy,
            "bots": [
                {"actor_key": "batonbird", "bot": 2, "keychain_service": "svc", "keychain_account": "bb"},
                {"actor_key": "lead-ops", "bot": 20, "keychain_service": "svc", "keychain_account": "vic"}
            ],
            "routes": [
                {
                    "lane_key": "batonbird-solo",
                    "channel": 100,
                    "bot_actor": "batonbird",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": "/usr/bin/true",
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
                    }
                },
                {
                    "lane_key": "lead-ops-solo",
                    "channel": 200,
                    "bot_actor": "lead-ops",
                    "mode": "active",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": "/usr/bin/true",
                        "conversation": "22222222-3333-4444-5555-666666666666",
                        "profile": 8,
                        "worker": 9,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                        "add_dirs": [obsidian],
                        "system_prompt_file": rules
                    }
                }
            ]
        });
        fs::write(&cfg_path, serde_json::to_vec(&doc).unwrap()).unwrap();
        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(offline_check(&cfg_path).unwrap_err(), "legacy_conflict");

        // 10s rollback: setting lead-ops-solo to disabled immediately permits legacy lead-ops binding.
        doc["routes"][1]["mode"] = json!("disabled");
        fs::write(&cfg_path, serde_json::to_vec(&doc).unwrap()).unwrap();
        let rolled = offline_check(&cfg_path).unwrap();
        assert_eq!(rolled["active_routes"], 1);
        assert_eq!(rolled["disabled_routes"], 1);

        // Cutover: disabling lead-ops in legacy permits lead-ops-solo active in daemon.
        fs::write(
            &legacy,
            json!({"channels":{"discord":{"bindings":[
                {"channel_id":"200","enabled":false,"agent":"lead-ops","bot_token_ref":"keychain:svc/vic"}
            ]}}})
            .to_string(),
        )
        .unwrap();
        doc["routes"][1]["mode"] = json!("active");
        fs::write(&cfg_path, serde_json::to_vec(&doc).unwrap()).unwrap();
        let cut = offline_check(&cfg_path).unwrap();
        assert_eq!(cut["active_routes"], 2);
        assert_eq!(cut["disabled_routes"], 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn offline_check_accepts_shared_locked_require_mention_and_agy_sandbox() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("batonbird-daemon-shared-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("daemon.json");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "family", "bot": 30, "keychain_service": "svc", "keychain_account": "fam"}
            ],
            "routes": [
                {
                    "lane_key": "family-budget",
                    "channel": 500,
                    "bot_actor": "family",
                    "trust_domain": "family_restricted",
                    "mode": "shadow",
                    "surface": {
                        "kind": "shared_locked",
                        "allowed_senders": [1, 99],
                        "require_mention": true
                    },
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": "/usr/bin/true",
                        "conversation": "33333333-4444-5555-6666-777777777777",
                        "profile": 10,
                        "worker": 11,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                        "sandbox": true
                    }
                }
            ]
        });
        fs::write(&cfg_path, serde_json::to_vec(&doc).unwrap()).unwrap();
        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600)).unwrap();
        let out = offline_check(&cfg_path).unwrap();
        assert_eq!(out["shared_locked_routes"], 1);
        assert_eq!(out["shadow_routes"], 1);
        assert_eq!(out["trusted_admin_bot_count"], 0);
        assert_eq!(out["trusted_admin_bots"], json!([]));
        assert_eq!(out["trusted_delegate_count"], 0);
        assert_eq!(out["trusted_delegates"], json!([]));
        assert_eq!(out["lifecycle_hooks_count"], 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn scope_helpers_thread_trusted_admin_bots_and_expose_denial_reason() {
        use crate::gateway::audience::ScopeDenyReason;
        use std::num::NonZeroU64;
        use std::time::Duration;
        use ureq::{
            Body, SendBody,
            http::Response,
            middleware::{Middleware, MiddlewareNext},
        };

        struct ScopeFixture;
        impl Middleware for ScopeFixture {
            fn handle(
                &self,
                req: ureq::http::Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                let body = match path.as_str() {
                    "/api/v10/users/@me" => json!({"id":"20","bot":true}),
                    "/api/v10/guilds/3" => json!({
                        "id": "3",
                        "owner_id": "1",
                        "roles": [
                            {"id": "3", "permissions": "0"},
                            {
                                "id": "501",
                                "permissions": "8",
                                "managed": true,
                                "tags": {"bot_id": "88"}
                            }
                        ]
                    }),
                    "/api/v10/guilds/3/members/20" => {
                        json!({"user":{"id":"20","bot":true},"roles":[]})
                    }
                    "/api/v10/channels/100" | "/api/v10/channels/200" => json!({
                        "id": if path.ends_with("100") { "100" } else { "200" },
                        "guild_id": "3",
                        "type": 0,
                        "permission_overwrites": [
                            {"id":"3","type":0,"deny":"1024","allow":"0"},
                            {"id":"20","type":1,"allow":"68608","deny":"0"}
                        ]
                    }),
                    _ => json!({}),
                };
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.to_string().into_bytes()))?)
            }
        }

        let make_daemon = |admins: Value| {
            let doc = json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "trusted_admin_bots": admins,
                "state_dir": crate::platform::paths::test_abs_path("/tmp/batonbird-check-admin-state"),
                "cockpit": {"enabled": true, "bot": "lead", "channel": 200},
                "bots": [
                    {"actor_key": "lead", "bot": 20, "keychain_service": "s", "keychain_account": "a"}
                ],
                "routes": [{
                    "lane_key": "lead-solo",
                    "channel": 100,
                    "bot_actor": "lead",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": crate::platform::paths::test_abs_path("/tmp/batonbird-check-admin-q"),
                        "conversation": "11111111-2222-3333-4444-555555555555"
                    }
                }]
            });
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap()
        };

        let api = DiscordPreview::connect(
            PreviewHttp::fixture(ScopeFixture),
            NonZeroU64::new(20).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_secs(60), Duration::ZERO);

        let unpinned = make_daemon(json!([]));
        assert_eq!(
            check_solo_channel_scope_diagnosed(&unpinned, &api, 100, 20).unwrap_err(),
            ScopeCheckFailure::Audience(ScopeDenyReason::UnpinnedAdminRole {
                role_id: 501,
                managed: true,
                bot_id: Some(88),
            })
        );
        assert_eq!(
            check_route_scope_diagnosed(&unpinned, &api, &unpinned.routes[0]).unwrap_err(),
            ScopeCheckFailure::Audience(ScopeDenyReason::UnpinnedAdminRole {
                role_id: 501,
                managed: true,
                bot_id: Some(88),
            })
        );
        assert!(!check_cockpit_scope(
            &unpinned,
            &api,
            unpinned.config.cockpit.as_ref().unwrap()
        ));

        let pinned = make_daemon(json!([88]));
        assert!(check_solo_channel_scope_diagnosed(&pinned, &api, 100, 20).is_ok());
        assert!(check_route_scope_diagnosed(&pinned, &api, &pinned.routes[0]).is_ok());
        assert!(check_cockpit_scope(
            &pinned,
            &api,
            pinned.config.cockpit.as_ref().unwrap()
        ));
        let summary = summarize_counts(&pinned, 0);
        assert_eq!(summary["trusted_admin_bot_count"], 1);
        assert_eq!(summary["trusted_admin_bots"], json!(["88"]));
        assert_eq!(summary["trusted_delegate_count"], 0);
        assert_eq!(summary["trusted_delegates"], json!([]));
        assert_eq!(summary["lifecycle_hooks_count"], 0);
    }
}
