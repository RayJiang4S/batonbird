//! Offline and live configuration validation, executable checks, and route scope checks.
use crate::{
    daemon_config::{
        CompiledRoute, DaemonConfig, DaemonRuntimeSpec, LaneMode, RouteSurfaceSpec, ValidatedDaemon,
    },
    lane_runtime::{
        EXTERNAL_VOLUME_PROBE_TIMEOUT, Result, check_private_file, load_keychain_token,
        probe_external_volume_dir,
    },
    preview::{DiscordPreview, PreviewHttp},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path};
use ureq::http::HeaderValue;

pub(crate) fn load_and_compile(config_path: &Path) -> Result<ValidatedDaemon> {
    check_private_file(config_path)?;
    let raw = fs::read(config_path).map_err(|_| "config_read")?;
    let cfg = DaemonConfig::from_json_bytes(&raw)?;
    ValidatedDaemon::compile(cfg)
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
    let federation_enabled = daemon.config.federation.as_ref().is_some_and(|f| f.enabled);
    let federation_nodes = daemon
        .config
        .federation
        .as_ref()
        .filter(|f| f.enabled)
        .map(|f| f.nodes.len())
        .unwrap_or(0);
    let cockpit_enabled = daemon.config.cockpit.as_ref().is_some_and(|c| c.enabled);
    json!({
        "bots": daemon.bots.len(),
        "enabled_bots": daemon.enabled_bots().len(),
        "active_routes": active_routes,
        "shadow_routes": shadow_routes,
        "disabled_routes": disabled_routes,
        "collab_routes": collab_routes,
        "shared_locked_routes": shared_locked_routes,
        "federation_enabled": federation_enabled,
        "federation_nodes": federation_nodes,
        "cockpit_enabled": cockpit_enabled,
        "legacy_guard": true,
        "external_volumes_checked": probes_checked,
        "external_volumes_ok": true,
    })
}

pub(crate) fn check_cockpit_scope(
    daemon: &ValidatedDaemon,
    api: &DiscordPreview,
    ck: &crate::daemon_config::CockpitConfig,
) -> bool {
    let Some(bot) = daemon.bots.get(ck.bot.trim()) else {
        return false;
    };
    api.check_gateway_scope_with_guild_owner(
        daemon.config.guild.get(),
        ck.channel.get(),
        daemon.config.owner.get(),
        daemon.config.effective_guild_owner().get(),
        bot.bot.get(),
    )
}

pub(crate) fn check_route_scope(
    daemon: &ValidatedDaemon,
    api: &DiscordPreview,
    route: &CompiledRoute,
) -> bool {
    let guild_owner = daemon.config.effective_guild_owner().get();
    match &route.spec.surface {
        RouteSurfaceSpec::PrivateSolo => api.check_gateway_scope_with_guild_owner(
            daemon.config.guild.get(),
            route.spec.channel.get(),
            daemon.config.owner.get(),
            guild_owner,
            route.bot.bot.get(),
        ),
        RouteSurfaceSpec::PrivateCollab { .. } => route.collab.as_ref().is_some_and(|cr| {
            api.check_collab_scope_with_guild_owner(
                daemon.config.guild.get(),
                route.spec.channel.get(),
                daemon.config.owner.get(),
                guild_owner,
                route.bot.bot.get(),
                &cr.allowed_bots,
            )
        }),
        RouteSurfaceSpec::SharedLocked { .. } => true,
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
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn offline_check_validates_private_multi_bot_config_and_rejects_loose_mode() {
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

    #[test]
    fn offline_check_accepts_dual_agy_bots_and_single_route_rollback_to_legacy() {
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

    #[test]
    fn offline_check_accepts_shared_locked_require_mention_and_agy_sandbox() {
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
        let _ = fs::remove_dir_all(&dir);
    }
}
