//! macOS tiered permissions diagnostic & on-demand warmup CLI (`batonbird permissions`).
//!
//! - `check`: strictly read-only inspection of the frozen `batonbird-shim` launcher
//!   (existence, executable bit, SHA-256), `daemon.json` workspace / `/Volumes/*`
//!   readability, and optional read-only user `TCC.db` entries attributed to `batonbird-shim`.
//! - `warmup`: macOS interactive pre-warming through a temporary one-shot `launchd`
//!   user agent whose `ProgramArguments[0]` is the frozen `batonbird-shim` binary, so
//!   TCC prompts bind to `batonbird-shim` instead of `Terminal.app`. Probes are strictly
//!   read-only and all temporary artifacts are torn down unconditionally via `Drop`.
use crate::lane_runtime::Result;
#[cfg(not(windows))]
use crate::{
    daemon_config::{DaemonConfig, DaemonRuntimeSpec},
    lane_runtime::{EXTERNAL_VOLUME_PROBE_TIMEOUT, probe_external_volume_dir},
};
#[cfg(not(windows))]
use ring::digest::{Context, SHA256};
use serde::Serialize;
use serde_json::{Value, json};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(not(windows))]
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Read,
};
#[cfg(target_os = "macos")]
use std::{
    fs::OpenOptions,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Component,
    process::{Command, Stdio},
    sync::atomic::Ordering,
    thread,
    time::{Duration, Instant},
};
use std::{
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};

#[cfg(not(windows))]
const FROZEN_SHIM_NOTE: &str =
    "Keep batonbird-shim frozen across batonbird-daemon upgrades to preserve macOS TCC grants.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WarmupApp {
    Calendar,
    Reminders,
    Messages,
    Chrome,
    Finder,
    SystemEvents,
    Contacts,
}

impl WarmupApp {
    pub const ALL: &'static [Self] = &[
        Self::Calendar,
        Self::Reminders,
        Self::Messages,
        Self::Chrome,
        Self::Finder,
        Self::SystemEvents,
        Self::Contacts,
    ];

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "calendar" => Some(Self::Calendar),
            "reminders" => Some(Self::Reminders),
            "messages" => Some(Self::Messages),
            "chrome" | "google-chrome" => Some(Self::Chrome),
            "finder" => Some(Self::Finder),
            "system-events" | "system_events" | "systemevents" => Some(Self::SystemEvents),
            "contacts" => Some(Self::Contacts),
            _ => None,
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Calendar => "calendar",
            Self::Reminders => "reminders",
            Self::Messages => "messages",
            Self::Chrome => "chrome",
            Self::Finder => "finder",
            Self::SystemEvents => "system-events",
            Self::Contacts => "contacts",
        }
    }

    pub fn macos_app_name(self) -> &'static str {
        match self {
            Self::Calendar => "Calendar",
            Self::Reminders => "Reminders",
            Self::Messages => "Messages",
            Self::Chrome => "Google Chrome",
            Self::Finder => "Finder",
            Self::SystemEvents => "System Events",
            Self::Contacts => "Contacts",
        }
    }

    pub fn needs_prelaunch(self) -> bool {
        matches!(
            self,
            Self::Calendar | Self::Reminders | Self::Messages | Self::Chrome | Self::Contacts
        )
    }

    /// Strictly read-only AppleScript probe (180s timeout, zero writes/sends).
    pub fn readonly_applescript(self) -> &'static str {
        match self {
            Self::Calendar => {
                "with timeout of 180 seconds\ntell application \"Calendar\" to count of calendars\nend timeout"
            }
            Self::Reminders => {
                "with timeout of 180 seconds\ntell application \"Reminders\" to count of lists\nend timeout"
            }
            Self::Messages => {
                "with timeout of 180 seconds\ntell application \"Messages\" to count of services\nend timeout"
            }
            Self::Chrome => {
                "with timeout of 180 seconds\ntell application \"Google Chrome\" to count of windows\nend timeout"
            }
            Self::Finder => {
                "with timeout of 180 seconds\ntell application \"Finder\" to name of startup disk\nend timeout"
            }
            Self::SystemEvents => {
                "with timeout of 180 seconds\ntell application \"System Events\" to count of processes\nend timeout"
            }
            Self::Contacts => {
                "with timeout of 180 seconds\ntell application \"Contacts\" to count of people\nend timeout"
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckOptions {
    pub config: PathBuf,
    pub shim: PathBuf,
    pub json: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WarmupOptions {
    pub shim: PathBuf,
    pub apps: Option<Vec<WarmupApp>>,
    pub open_fda: bool,
    pub json: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PermissionsCommand {
    Check(CheckOptions),
    Warmup(WarmupOptions),
}

impl PermissionsCommand {
    pub fn as_json(&self) -> bool {
        match self {
            Self::Check(o) => o.json,
            Self::Warmup(o) => o.json,
        }
    }

    pub fn is_warmup(&self) -> bool {
        matches!(self, Self::Warmup(_))
    }
}

fn default_home_path(rel: &str) -> PathBuf {
    crate::platform::paths::user_home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(rel)
}

pub fn default_config_path() -> PathBuf {
    default_home_path(".config/batonbird/daemon.json")
}

pub fn default_shim_path() -> PathBuf {
    default_home_path(".local/share/batonbird/bin/batonbird-shim")
}

pub fn parse_apps_csv(raw: &str) -> Result<Vec<WarmupApp>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("bad_arg");
    }
    if trimmed.eq_ignore_ascii_case("all") {
        return Ok(WarmupApp::ALL.to_vec());
    }
    let mut apps = Vec::new();
    for item in trimmed.split(',') {
        let token = item.trim();
        if token.is_empty() {
            return Err("bad_arg");
        }
        let app = WarmupApp::parse(token).ok_or("unknown_app")?;
        if !apps.contains(&app) {
            apps.push(app);
        }
    }
    if apps.is_empty() {
        return Err("bad_arg");
    }
    Ok(apps)
}

pub fn parse_permissions_args(args: &[String]) -> Result<PermissionsCommand> {
    let sub = args.get(1).map(String::as_str).ok_or("usage")?;
    match sub {
        "check" => {
            let mut config = default_config_path();
            let mut shim = default_shim_path();
            let mut json = false;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--config" => {
                        i += 1;
                        let v = args.get(i).ok_or("bad_arg")?;
                        if v.trim().is_empty() {
                            return Err("bad_arg");
                        }
                        config = PathBuf::from(v);
                    }
                    "--shim" => {
                        i += 1;
                        let v = args.get(i).ok_or("bad_arg")?;
                        if v.trim().is_empty() {
                            return Err("bad_arg");
                        }
                        shim = PathBuf::from(v);
                    }
                    "--json" => json = true,
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok(PermissionsCommand::Check(CheckOptions {
                config,
                shim,
                json,
            }))
        }
        "warmup" => {
            let mut shim = default_shim_path();
            let mut apps = None;
            let mut open_fda = false;
            let mut json = false;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--shim" => {
                        i += 1;
                        let v = args.get(i).ok_or("bad_arg")?;
                        if v.trim().is_empty() {
                            return Err("bad_arg");
                        }
                        shim = PathBuf::from(v);
                    }
                    "--apps" => {
                        i += 1;
                        let v = args.get(i).ok_or("bad_arg")?;
                        apps = Some(parse_apps_csv(v)?);
                    }
                    "--open-fda" => open_fda = true,
                    "--json" => json = true,
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok(PermissionsCommand::Warmup(WarmupOptions {
                shim,
                apps,
                open_fda,
                json,
            }))
        }
        _ => Err("usage"),
    }
}

pub fn xml_escape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

pub fn render_warmup_plist_xml(
    label: &str,
    shim_path: &Path,
    script_path: &Path,
    stdout_path: &Path,
    stderr_path: &Path,
) -> String {
    let label_e = xml_escape(label);
    let shim_e = xml_escape(&shim_path.to_string_lossy());
    let script_e = xml_escape(&script_path.to_string_lossy());
    let stdout_e = xml_escape(&stdout_path.to_string_lossy());
    let stderr_e = xml_escape(&stderr_path.to_string_lossy());
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{label_e}</string>
  <key>ProgramArguments</key>
  <array>
    <string>{shim_e}</string>
    <string>/bin/sh</string>
    <string>{script_e}</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <false/>
  <key>StandardOutPath</key>
  <string>{stdout_e}</string>
  <key>StandardErrorPath</key>
  <string>{stderr_e}</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>TMPDIR</key>
    <string>/tmp</string>
  </dict>
</dict>
</plist>
"#
    )
}

fn sh_single_quote(raw: &str) -> String {
    format!("'{}'", raw.replace('\'', "'\"'\"'"))
}

pub fn render_warmup_script(app: WarmupApp, exit_code_path: &Path) -> String {
    let mut lines = vec!["#!/bin/sh".to_owned(), "set -u".to_owned()];
    if app.needs_prelaunch() {
        let name_q = sh_single_quote(app.macos_app_name());
        lines.push(format!(
            "/usr/bin/open -g -a {name_q} >/dev/null 2>&1 || true"
        ));
        lines.push("sleep 1".to_owned());
    }
    let script_q = sh_single_quote(app.readonly_applescript());
    let exit_q = sh_single_quote(&exit_code_path.to_string_lossy());
    let tmp_q = sh_single_quote(&format!("{}.tmp", exit_code_path.to_string_lossy()));
    lines.push(format!("/usr/bin/osascript -e {script_q}"));
    lines.push("RC=$?".to_owned());
    lines.push(format!("printf '%s\\n' \"$RC\" > {tmp_q}"));
    lines.push(format!("mv -f {tmp_q} {exit_q}"));
    lines.push("exit 0".to_owned());
    lines.join("\n") + "\n"
}

#[cfg(not(windows))]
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

#[cfg(target_os = "macos")]
fn validate_shim_executable(path: &Path) -> Result<()> {
    let s = path.to_str().ok_or("shim_invalid")?;
    if s.is_empty() || s.chars().any(char::is_control) {
        return Err("shim_invalid");
    }
    if !path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("shim_invalid");
    }
    let meta = fs::metadata(path).map_err(|_| "shim_missing")?;
    if !meta.is_file() {
        return Err("shim_invalid");
    }
    #[cfg(unix)]
    if meta.permissions().mode() & 0o111 == 0 {
        return Err("shim_not_executable");
    }
    #[cfg(not(unix))]
    let _ = meta;
    Ok(())
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct TccEntry {
    pub service: String,
    pub client: String,
    pub status: &'static str,
    pub target: Option<String>,
}

pub fn parse_tcc_sqlite_output(raw: &str) -> Vec<TccEntry> {
    let mut out = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split('|');
        let Some(service) = parts.next().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let Some(client) = parts.next().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let Some(auth_raw) = parts.next().map(str::trim) else {
            continue;
        };
        let status = match auth_raw {
            "2" => "allowed",
            "3" => "limited",
            "0" => "denied",
            _ => "unknown",
        };
        let target = parts
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "UNUSED")
            .map(str::to_owned);
        out.push(TccEntry {
            service: service.to_owned(),
            client: client.to_owned(),
            status,
            target,
        });
    }
    out
}

#[cfg(not(windows))]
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
fn inspect_user_tcc_for_shim() -> (&'static str, Vec<TccEntry>, &'static str) {
    let db_path = default_home_path("Library/Application Support/com.apple.TCC/TCC.db");
    if !db_path.exists() {
        return (
            "missing",
            Vec::new(),
            "User TCC database not found; run on macOS interactively if needed.",
        );
    }
    if File::open(&db_path).is_err() {
        return (
            "unreadable_needs_fda",
            Vec::new(),
            "Cannot read TCC.db without Full Disk Access (graceful downgrade). Inspect System Settings → Privacy & Security or pass --open-fda.",
        );
    }
    let mut child = match Command::new("/usr/bin/sqlite3")
        .arg("-readonly")
        .arg("-separator")
        .arg("|")
        .arg(&db_path)
        .arg("SELECT service, client, auth_value, indirect_object_identifier FROM access WHERE client LIKE '%batonbird-shim%';")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(_) => {
            return (
                "sqlite_unavailable",
                Vec::new(),
                "sqlite3 unavailable; skipping read-only TCC inspection.",
            );
        }
    };
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return (
                        "unreadable_needs_fda",
                        Vec::new(),
                        "TCC.db query denied or unsupported; graceful downgrade.",
                    );
                }
                let mut stdout = String::new();
                if let Some(mut pipe) = child.stdout.take() {
                    let _ = pipe.read_to_string(&mut stdout);
                }
                let entries = parse_tcc_sqlite_output(&stdout);
                return (
                    "ok",
                    entries,
                    "Read-only summary of user TCC grants referencing batonbird-shim.",
                );
            }
            Ok(None) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(25));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return (
                    "timeout",
                    Vec::new(),
                    "Timed out reading TCC.db; graceful downgrade.",
                );
            }
        }
    }
}

#[cfg(all(not(target_os = "macos"), not(windows)))]
fn inspect_user_tcc_for_shim() -> (&'static str, Vec<TccEntry>, &'static str) {
    (
        "unsupported_platform",
        Vec::new(),
        "TCC checks are only applicable on macOS.",
    )
}

#[cfg(not(windows))]
fn run_check(opts: &CheckOptions) -> (Value, String, bool) {
    let meta = fs::metadata(&opts.shim).ok();
    let exists = meta.is_some();
    let is_file = meta.as_ref().is_some_and(fs::Metadata::is_file);
    #[cfg(unix)]
    let executable = meta
        .as_ref()
        .is_some_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0);
    #[cfg(not(unix))]
    let executable = is_file;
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

#[cfg(any(target_os = "macos", all(test, unix)))]
pub(crate) struct WarmupLaunchdGuard<F: FnOnce(&str, &Path)> {
    label: String,
    temp_dir: PathBuf,
    cleanup: Option<F>,
}

#[cfg(any(target_os = "macos", all(test, unix)))]
impl<F: FnOnce(&str, &Path)> WarmupLaunchdGuard<F> {
    pub(crate) fn new(label: String, temp_dir: PathBuf, cleanup: F) -> Self {
        Self {
            label,
            temp_dir,
            cleanup: Some(cleanup),
        }
    }
}

#[cfg(any(target_os = "macos", all(test, unix)))]
impl<F: FnOnce(&str, &Path)> Drop for WarmupLaunchdGuard<F> {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
            cleanup(&self.label, &self.temp_dir);
        }
    }
}

#[cfg(not(windows))]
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

#[cfg(target_os = "macos")]
fn copy_path_and_open_fda(shim: &Path) -> Result<()> {
    let mut pbcopy = Command::new("/usr/bin/pbcopy")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "pbcopy_failed")?;
    if let Some(mut stdin) = pbcopy.stdin.take() {
        stdin
            .write_all(shim.to_string_lossy().as_bytes())
            .map_err(|_| "pbcopy_failed")?;
    }
    let pb_status = pbcopy.wait().map_err(|_| "pbcopy_failed")?;
    if !pb_status.success() {
        return Err("pbcopy_failed");
    }
    let open_status = Command::new("/usr/bin/open")
        .arg("x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map_err(|_| "open_fda_failed")?;
    if !open_status.success() {
        return Err("open_fda_failed");
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn current_uid() -> u32 {
    // SAFETY: `getuid` has no preconditions and cannot fail.
    unsafe { libc::getuid() }
}

#[cfg(target_os = "macos")]
fn warmup_single_app(shim: &Path, app: WarmupApp, seq: usize, stopping: &AtomicBool) -> Value {
    let pid = std::process::id();
    let uid = current_uid();
    let label = format!("com.batonbird.permissions.warmup.{pid}.{seq}");
    let temp_dir = PathBuf::from("/tmp").join(format!("batonbird-perm-warmup-{pid}-{seq}"));
    let _ = fs::remove_dir_all(&temp_dir);
    if fs::create_dir_all(&temp_dir).is_err()
        || fs::set_permissions(&temp_dir, fs::Permissions::from_mode(0o700)).is_err()
    {
        return json!({
            "app": app.key(),
            "status": "error",
            "error": "temp_dir_failed",
        });
    }

    let plist_path = temp_dir.join(format!("{label}.plist"));
    let script_path = temp_dir.join("probe.sh");
    let stdout_path = temp_dir.join("stdout.log");
    let stderr_path = temp_dir.join("stderr.log");
    let exit_path = temp_dir.join("exit.code");

    let script_body = render_warmup_script(app, &exit_path);
    let plist_body =
        render_warmup_plist_xml(&label, shim, &script_path, &stdout_path, &stderr_path);

    let write_ok = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o700)
        .open(&script_path)
        .and_then(|mut f| f.write_all(script_body.as_bytes()))
        .is_ok()
        && OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&plist_path)
            .and_then(|mut f| f.write_all(plist_body.as_bytes()))
            .is_ok();
    if !write_ok {
        let _ = fs::remove_dir_all(&temp_dir);
        return json!({
            "app": app.key(),
            "status": "error",
            "error": "write_failed",
        });
    }

    let _guard = WarmupLaunchdGuard::new(label.clone(), temp_dir.clone(), move |lbl, dir| {
        let target = format!("gui/{uid}/{lbl}");
        let _ = Command::new("/bin/launchctl")
            .args(["bootout", &target])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = fs::remove_dir_all(dir);
    });

    let domain = format!("gui/{uid}");
    let boot = Command::new("/bin/launchctl")
        .args(["bootstrap", &domain])
        .arg(&plist_path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if !boot.is_ok_and(|s| s.success()) {
        return json!({
            "app": app.key(),
            "status": "error",
            "error": "launchctl_bootstrap_failed",
        });
    }

    let deadline = Instant::now() + Duration::from_secs(190);
    while Instant::now() < deadline {
        if stopping.load(Ordering::Acquire) {
            return json!({
                "app": app.key(),
                "status": "cancelled",
            });
        }
        if let Ok(raw) = fs::read_to_string(&exit_path) {
            let code = raw.trim().parse::<i32>().unwrap_or(1);
            let stderr_text = fs::read_to_string(&stderr_path).unwrap_or_default();
            let (status, detail) = classify_warmup_exit(code, &stderr_text);
            return json!({
                "app": app.key(),
                "status": status,
                "exit_code": code,
                "detail": detail,
            });
        }
        thread::sleep(Duration::from_millis(200));
    }
    json!({
        "app": app.key(),
        "status": "timeout",
    })
}

pub fn classify_warmup_exit(code: i32, stderr: &str) -> (&'static str, Option<String>) {
    if code == 0 {
        return ("allowed", None);
    }
    let trimmed = stderr.trim();
    let short = if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.chars().take(180).collect::<String>())
    };
    if trimmed.contains("-1743") || trimmed.contains("Not authorized") {
        ("denied", short)
    } else if trimmed.contains("-600") || trimmed.contains("isn’t running") {
        ("app_not_running", short)
    } else {
        ("error", short)
    }
}

#[cfg(target_os = "macos")]
fn run_warmup(opts: &WarmupOptions, stopping: &AtomicBool) -> (Value, String, bool) {
    if opts.apps.is_none() && !opts.open_fda {
        return format_warmup_guide(&opts.shim);
    }
    if let Err(err) = validate_shim_executable(&opts.shim) {
        let resp = json!({
            "ok": false,
            "command": "permissions warmup",
            "shim": opts.shim.display().to_string(),
            "error": err,
        });
        let human = format!(
            "batonbird permissions warmup failed: {err} ({})",
            opts.shim.display()
        );
        return (resp, human, false);
    }

    let mut fda_opened = false;
    let mut fda_error: Option<&'static str> = None;
    if opts.open_fda {
        match copy_path_and_open_fda(&opts.shim) {
            Ok(()) => fda_opened = true,
            Err(e) => fda_error = Some(e),
        }
    }

    let mut results = Vec::new();
    let mut all_ok = fda_error.is_none();
    if let Some(ref apps) = opts.apps {
        for (idx, app) in apps.iter().copied().enumerate() {
            let item = warmup_single_app(&opts.shim, app, idx, stopping);
            if item["status"] != "allowed" {
                all_ok = false;
            }
            results.push(item);
            if stopping.load(Ordering::Acquire) {
                break;
            }
        }
    }

    let resp = json!({
        "ok": all_ok,
        "command": "permissions warmup",
        "shim": opts.shim.display().to_string(),
        "open_fda": opts.open_fda,
        "fda_opened": fda_opened,
        "fda_error": fda_error,
        "results": results,
    });
    let mut lines = vec![format!(
        "BatonBird Permissions Warmup ({})",
        if all_ok { "OK" } else { "INCOMPLETE" }
    )];
    if opts.open_fda {
        if fda_opened {
            lines.push(format!(
                "  Full Disk Access: opened System Settings and copied {}",
                opts.shim.display()
            ));
        } else {
            lines.push(format!(
                "  Full Disk Access: failed ({})",
                fda_error.unwrap_or("unknown")
            ));
        }
    }
    for r in &results {
        let app = r["app"].as_str().unwrap_or("-");
        let st = r["status"].as_str().unwrap_or("-");
        let extra = r["detail"]
            .as_str()
            .or_else(|| r["error"].as_str())
            .map(|d| format!(" — {d}"))
            .unwrap_or_default();
        lines.push(format!("  - {app}: {st}{extra}"));
    }
    (resp, lines.join("\n"), all_ok)
}

#[cfg(all(not(target_os = "macos"), not(windows)))]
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

pub fn run_permissions_command(
    cmd: &PermissionsCommand,
    stopping: &AtomicBool,
) -> Result<(Value, String, bool)> {
    #[cfg(windows)]
    {
        let _ = (cmd, stopping);
        let resp = json!({
            "ok": true,
            "platform": "windows",
            "tcc_required": false,
            "note": "macOS TCC checks and batonbird-shim warmup do not apply on Windows. Use Task Scheduler in an interactive session (session >= 1) and Windows Credential Manager."
        });
        let human = "batonbird permissions: Windows does not use macOS TCC. Run daemon via Task Scheduler in an interactive session (session >= 1).".to_owned();
        Ok((resp, human, true))
    }
    #[cfg(not(windows))]
    {
        Ok(match cmd {
            PermissionsCommand::Check(opts) => run_check(opts),
            PermissionsCommand::Warmup(opts) => run_warmup(opts, stopping),
        })
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;

    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn parse_permissions_args_validates_check_warmup_apps_and_rejects_unknown() {
        let c = parse_permissions_args(&args(&[
            "permissions",
            "check",
            "--config",
            "/tmp/d.json",
            "--shim",
            "/tmp/shim",
            "--json",
        ]))
        .unwrap();
        assert!(matches!(
            c,
            PermissionsCommand::Check(CheckOptions { json: true, .. })
        ));

        let w_guide = parse_permissions_args(&args(&["permissions", "warmup"])).unwrap();
        assert!(matches!(
            w_guide,
            PermissionsCommand::Warmup(WarmupOptions {
                apps: None,
                open_fda: false,
                json: false,
                ..
            })
        ));

        let w_csv = parse_permissions_args(&args(&[
            "permissions",
            "warmup",
            "--apps",
            "calendar, System-Events, calendar, chrome",
            "--open-fda",
            "--json",
        ]))
        .unwrap();
        match w_csv {
            PermissionsCommand::Warmup(o) => {
                assert_eq!(
                    o.apps,
                    Some(vec![
                        WarmupApp::Calendar,
                        WarmupApp::SystemEvents,
                        WarmupApp::Chrome
                    ])
                );
                assert!(o.open_fda);
                assert!(o.json);
            }
            _ => panic!("expected warmup"),
        }

        let all = parse_apps_csv("all").unwrap();
        assert_eq!(all.len(), 7);
        assert_eq!(parse_apps_csv("unknown_app").unwrap_err(), "unknown_app");
        assert_eq!(parse_apps_csv("   ").unwrap_err(), "bad_arg");
        assert_eq!(
            parse_permissions_args(&args(&["permissions"])).unwrap_err(),
            "usage"
        );
        assert_eq!(
            parse_permissions_args(&args(&["permissions", "bogus"])).unwrap_err(),
            "usage"
        );
        assert_eq!(
            parse_permissions_args(&args(&["permissions", "check", "--wat"])).unwrap_err(),
            "unknown_flag"
        );
    }

    #[test]
    fn xml_escape_and_warmup_plist_and_readonly_scripts() {
        assert_eq!(
            xml_escape("a&b<c>d\"e'f"),
            "a&amp;b&lt;c&gt;d&quot;e&apos;f"
        );
        let xml = render_warmup_plist_xml(
            "com.batonbird.permissions.warmup.1.0",
            Path::new("/tmp/a&b/batonbird-shim"),
            Path::new("/tmp/dir/probe'1.sh"),
            Path::new("/tmp/dir/out.log"),
            Path::new("/tmp/dir/err.log"),
        );
        assert!(xml.contains("<string>/tmp/a&amp;b/batonbird-shim</string>"));
        assert!(xml.contains("<string>/bin/sh</string>"));
        assert!(xml.contains("<string>/tmp/dir/probe&apos;1.sh</string>"));
        assert!(!xml.contains("ProcessType"));

        for app in WarmupApp::ALL {
            let probe = app.readonly_applescript();
            assert!(probe.contains("with timeout of 180 seconds"));
            let lower = probe.to_ascii_lowercase();
            for forbidden in ["send ", "make new ", "delete ", "set ", "save "] {
                assert!(
                    !lower.contains(forbidden),
                    "probe for {} must stay read-only: {probe}",
                    app.key()
                );
            }
            let sh = render_warmup_script(*app, Path::new("/tmp/test/exit.code"));
            assert!(sh.contains("/usr/bin/osascript -e"));
            assert_eq!(
                sh.contains("/usr/bin/open -g -a"),
                app.needs_prelaunch(),
                "prelaunch mismatch for {}",
                app.key()
            );
        }

        assert_eq!(classify_warmup_exit(0, "").0, "allowed");
        assert_eq!(classify_warmup_exit(1, "error (-1743)").0, "denied");
        assert_eq!(classify_warmup_exit(1, "error (-600)").0, "app_not_running");
    }

    #[test]
    fn warmup_guard_drop_always_boots_out_and_cleans_temp_dir() {
        let dir =
            std::env::temp_dir().join(format!("batonbird-perm-guard-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("probe.sh"), "#!/bin/sh\n").unwrap();

        let booted_label = Rc::new(Cell::new(false));
        let flag = Rc::clone(&booted_label);
        let dir_clone = dir.clone();
        {
            let _guard = WarmupLaunchdGuard::new(
                "com.batonbird.permissions.warmup.test".to_owned(),
                dir_clone,
                move |lbl, tmp| {
                    assert_eq!(lbl, "com.batonbird.permissions.warmup.test");
                    flag.set(true);
                    let _ = fs::remove_dir_all(tmp);
                },
            );
            assert!(dir.exists());
        }
        assert!(booted_label.get());
        assert!(!dir.exists());
    }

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
