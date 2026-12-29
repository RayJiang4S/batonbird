//! Tiered permissions diagnostic & on-demand warmup CLI (`batonbird permissions`).
use crate::lane_runtime::Result;
use serde::Serialize;
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};

#[cfg(not(windows))]
mod unix;
#[cfg(windows)]
mod windows;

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

pub fn run_permissions_command(
    cmd: &PermissionsCommand,
    stopping: &AtomicBool,
) -> Result<(Value, String, bool)> {
    #[cfg(windows)]
    {
        windows::run_permissions_command(cmd, stopping)
    }
    #[cfg(not(windows))]
    {
        unix::run_permissions_command(cmd, stopping)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
