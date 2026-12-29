//! Unix `batonbird permissions` checks and platform dispatch.
use super::{CheckOptions, PermissionsCommand, WarmupApp};
#[cfg(not(target_os = "macos"))]
use super::{TccEntry, WarmupOptions};
use crate::{
    daemon_config::{DaemonConfig, DaemonRuntimeSpec},
    lane_runtime::{EXTERNAL_VOLUME_PROBE_TIMEOUT, Result, probe_external_volume_dir},
};
use ring::digest::{Context, SHA256};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Read,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};

#[cfg(target_os = "macos")]
#[path = "macos.rs"]
mod macos;

const FROZEN_SHIM_NOTE: &str =
    "Keep batonbird-shim frozen across batonbird-daemon upgrades to preserve macOS TCC grants.";

fn sha256_file_hex(path: &Path) -> Result<String> {
    let mut f = File::open(path).map_err(|_| "shim_read_failed")?;
    let mut ctx = Context::new(&SHA256);
    let mut buf = [0u8; 8192];
    loop {
        let n = f.read(&mut buf).map_err(|_| "shim_read_failed")?;
        if n == 0 {
            break;
        }
        ctx.update(&buf[..n]);
    }
    let digest = ctx.finish();
    let mut hex = String::with_capacity(digest.as_ref().len() * 2);
    for b in digest.as_ref() {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    Ok(hex)
}

fn collect_config_paths(cfg: &DaemonConfig) -> Vec<PathBuf> {
    let mut set = BTreeSet::new();
    set.insert(cfg.state_dir.clone());
    for p in &cfg.probe_external_volumes {
        set.insert(p.clone());
    }
    for lp in &cfg.local_peers {
        set.insert(lp.queue_dir.clone());
        if let Some(ref ws) = lp.workspace_root {
            set.insert(ws.clone());
        }
    }
    for r in &cfg.routes {
        match &r.runtime {
            DaemonRuntimeSpec::Agy {
                cwd,
                add_dirs,
                system_prompt_file,
                ..
            } => {
                set.insert(cwd.clone());
                for d in add_dirs {
                    set.insert(d.clone());
                }
                if let Some(sp) = system_prompt_file {
                    set.insert(sp.clone());
                }
            }
            DaemonRuntimeSpec::Codex {
                cwd, codex_home, ..
            } => {
                set.insert(cwd.clone());
                set.insert(codex_home.clone());
            }
            DaemonRuntimeSpec::DesktopPull {
                queue_dir,
                workspace_root,
                ..
            } => {
                set.insert(queue_dir.clone());
                if let Some(ws) = workspace_root {
                    set.insert(ws.clone());
                }
            }
        }
    }
    set.into_iter().collect()
}

#[cfg(not(windows))]
fn check_single_path_readable(path: &Path) -> (&'static str, bool, Option<&'static str>) {
    let kind = if path.starts_with("/Volumes") {
        "external_volume"
    } else {
        "local"
    };
    if kind == "external_volume" {
        return match probe_external_volume_dir(path, EXTERNAL_VOLUME_PROBE_TIMEOUT) {
            Ok(()) => (kind, true, None),
            Err(reason) => (kind, false, Some(reason)),
        };
    }
    match fs::metadata(path) {
        Ok(meta) if meta.is_dir() => match fs::read_dir(path) {
            Ok(_) => (kind, true, None),
            Err(_) => (kind, false, Some("unreadable")),
        },
        Ok(meta) if meta.is_file() => match File::open(path) {
            Ok(_) => (kind, true, None),
            Err(_) => (kind, false, Some("unreadable")),
        },
        Ok(_) => (kind, false, Some("unexpected_type")),
        Err(_) => (kind, false, Some("missing")),
    }
}

#[cfg(target_os = "macos")]
use macos::{inspect_user_tcc_for_shim, run_warmup};

#[cfg(not(target_os = "macos"))]
fn inspect_user_tcc_for_shim() -> (&'static str, Vec<TccEntry>, &'static str) {
    (
        "unsupported_platform",
        Vec::new(),
        "TCC checks are only applicable on macOS.",
    )
}

#[cfg(not(target_os = "macos"))]
fn run_warmup(opts: &WarmupOptions, _stopping: &AtomicBool) -> (Value, String, bool) {
    if opts.apps.is_none() && !opts.open_fda {
        return format_warmup_guide(&opts.shim);
    }
    let resp = json!({
        "ok": false,
        "command": "permissions warmup",
        "error": "macos_only",
        "note": "Interactive TCC warmup is only supported on macOS.",
    });
    let human = "batonbird permissions warmup: macOS only.".to_owned();
    (resp, human, false)
}

fn run_check(opts: &CheckOptions) -> (Value, String, bool) {
    let meta = fs::metadata(&opts.shim).ok();
    let exists = meta.is_some();
    let is_file = meta.as_ref().is_some_and(fs::Metadata::is_file);
    let executable = meta
        .as_ref()
        .is_some_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0);
    let sha256 = if is_file {
        sha256_file_hex(&opts.shim).ok()
    } else {
        None
    };
    let shim_ok = exists && is_file && executable && sha256.is_some();

    let mut config_exists = false;
    let mut config_parse_ok = false;
    let mut config_error: Option<&'static str> = None;
    let mut path_checks = Vec::new();
    let mut all_paths_ok = true;
    if opts.config.exists() {
        config_exists = true;
        match fs::read(&opts.config)
            .map_err(|_| "config_read")
            .and_then(|b| DaemonConfig::from_json_bytes(&b))
        {
            Ok(cfg) => {
                config_parse_ok = true;
                for p in collect_config_paths(&cfg) {
                    let (kind, readable, err) = check_single_path_readable(&p);
                    if !readable {
                        all_paths_ok = false;
                    }
                    path_checks.push(json!({
                        "path": p.display().to_string(),
                        "kind": kind,
                        "readable": readable,
                        "error": err,
                    }));
                }
            }
            Err(e) => {
                config_error = Some(e);
                all_paths_ok = false;
            }
        }
    }

    let (tcc_status, tcc_entries, tcc_note) = inspect_user_tcc_for_shim();
    let ok = shim_ok && all_paths_ok;
    let macos_supported = cfg!(target_os = "macos");
    let resp = json!({
        "ok": ok,
        "command": "permissions check",
        "macos_supported": macos_supported,
        "shim": {
            "path": opts.shim.display().to_string(),
            "exists": exists,
            "is_file": is_file,
            "executable": executable,
            "sha256": sha256,
            "note": FROZEN_SHIM_NOTE,
        },
        "config": {
            "path": opts.config.display().to_string(),
            "exists": config_exists,
            "parsed": config_parse_ok,
            "error": config_error,
            "paths": path_checks,
        },
        "tcc": {
            "status": tcc_status,
            "note": tcc_note,
            "entries": tcc_entries,
        },
    });

    let mut lines = vec![
        format!(
            "BatonBird Permissions Check ({})",
            if ok { "OK" } else { "ACTION NEEDED" }
        ),
        format!(
            "  shim: {} (exists={} exec={} sha256={})",
            opts.shim.display(),
            exists,
            executable,
            sha256.as_deref().unwrap_or("-")
        ),
        format!("  note: {FROZEN_SHIM_NOTE}"),
    ];
    if !config_exists {
        lines.push(format!(
            "  config: {} (not found; skipped path checks)",
            opts.config.display()
        ));
    } else if !config_parse_ok {
        lines.push(format!(
            "  config: {} (parse error: {})",
            opts.config.display(),
            config_error.unwrap_or("unknown")
        ));
    } else {
        lines.push(format!(
            "  config: {} ({} paths checked)",
            opts.config.display(),
            path_checks.len()
        ));
        for entry in &path_checks {
            let readable = entry["readable"] == true;
            let mark = if readable { "OK" } else { "FAIL" };
            let extra = entry["error"]
                .as_str()
                .map(|e| format!(" ({e})"))
                .unwrap_or_default();
            lines.push(format!(
                "    [{mark}] {} [{}]{extra}",
                entry["path"].as_str().unwrap_or("-"),
                entry["kind"].as_str().unwrap_or("-"),
            ));
        }
    }
    lines.push(format!("  tcc: {tcc_status} — {tcc_note}"));
    for entry in &tcc_entries {
        let target = entry
            .target
            .as_deref()
            .map(|t| format!(" -> {t}"))
            .unwrap_or_default();
        lines.push(format!(
            "    - {} [{}]{target}",
            entry.service, entry.status
        ));
    }
    (resp, lines.join("\n"), ok)
}

fn format_warmup_guide(shim: &Path) -> (Value, String, bool) {
    let available: Vec<&str> = WarmupApp::ALL.iter().map(|a| a.key()).collect();
    let resp = json!({
        "ok": true,
        "command": "permissions warmup",
        "mode": "guide",
        "shim": shim.display().to_string(),
        "available_apps": available,
        "note": FROZEN_SHIM_NOTE,
    });
    let human = [
        "BatonBird macOS Permissions Warmup (least-privilege guide)",
        "",
        "Tier 1 — Core Runtime (required):",
        "  • Store Discord Bot Token in macOS Keychain.",
        "  • Keep batonbird-shim frozen across batonbird-daemon upgrades to preserve TCC grants.",
        "  • For protected directories or /Volumes/*, run:",
        "      batonbird permissions warmup --open-fda",
        "",
        "Tier 2 — Native App Automation (on-demand only):",
        "  • Warm up only the Apple apps your assistant actually controls:",
        "      batonbird permissions warmup --apps calendar,reminders",
        "  • Supported apps: calendar, reminders, messages, chrome, finder, system-events, contacts, all",
        "  • Probes run strictly read-only through a temporary launchd job owned by batonbird-shim.",
        "  • No dialogs are triggered when --apps and --open-fda are both omitted.",
    ]
    .join("\n");
    (resp, human, true)
}

pub(super) fn run_permissions_command(
    cmd: &PermissionsCommand,
    stopping: &AtomicBool,
) -> Result<(Value, String, bool)> {
    Ok(match cmd {
        PermissionsCommand::Check(opts) => run_check(opts),
        PermissionsCommand::Warmup(opts) => run_warmup(opts, stopping),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::permissions::parse_tcc_sqlite_output;
    #[test]
    fn permissions_check_hashes_shim_inspects_config_paths_and_parses_tcc_rows() {
        let dir =
            std::env::temp_dir().join(format!("batonbird-perm-check-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("ws")).unwrap();
        let shim = dir.join("batonbird-shim");
        fs::write(&shim, b"#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&shim, fs::Permissions::from_mode(0o755)).unwrap();

        let cfg_path = dir.join("daemon.json");
        let cfg = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "lead", "bot": 20, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "lead-solo",
                "channel": 200,
                "bot_actor": "lead",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("ws"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }]
        });
        fs::create_dir_all(dir.join("state")).unwrap();
        fs::write(&cfg_path, serde_json::to_vec(&cfg).unwrap()).unwrap();

        let (resp, human, ok) = run_check(&CheckOptions {
            config: cfg_path,
            shim: shim.clone(),
            json: true,
        });
        assert!(ok, "resp={resp}");
        assert_eq!(resp["shim"]["exists"], true);
        assert_eq!(resp["shim"]["executable"], true);
        assert_eq!(resp["shim"]["sha256"].as_str().unwrap().len(), 64);
        assert_eq!(resp["config"]["parsed"], true);
        assert!(human.contains("batonbird-shim"));

        let parsed = parse_tcc_sqlite_output(
            "kTCCServiceSystemPolicyAllFiles|/opt/batonbird-shim|2|UNUSED\n\
             kTCCServiceAppleEvents|/opt/batonbird-shim|0|com.apple.Calendar\n\
             malformed\n",
        );
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].status, "allowed");
        assert_eq!(parsed[0].target, None);
        assert_eq!(parsed[1].status, "denied");
        assert_eq!(parsed[1].target.as_deref(), Some("com.apple.Calendar"));

        let _ = fs::remove_dir_all(&dir);
    }
}
