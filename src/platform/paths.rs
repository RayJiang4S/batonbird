//! Cross-platform user paths, `BATONBIRD_HOME` isolation, and engine CLI discovery.
use crate::{lane_runtime::Result, platform::fs::ensure_private_dir};
use std::path::{Path, PathBuf};

/// Return the current user's home directory across Unix (`HOME`) and Windows
/// (`USERPROFILE`, falling back to `HOME` or `HOMEDRIVE` + `HOMEPATH`).
pub fn user_home_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        if let Some(up) = std::env::var_os("USERPROFILE").filter(|s| !s.is_empty()) {
            return Some(PathBuf::from(up));
        }
        if let Some(home) = std::env::var_os("HOME").filter(|s| !s.is_empty()) {
            return Some(PathBuf::from(home));
        }
        if let (Some(drive), Some(path)) = (
            std::env::var_os("HOMEDRIVE").filter(|s| !s.is_empty()),
            std::env::var_os("HOMEPATH").filter(|s| !s.is_empty()),
        ) {
            let mut combined = drive;
            combined.push(path);
            return Some(PathBuf::from(combined));
        }
        None
    }
    #[cfg(not(windows))]
    {
        std::env::var_os("HOME")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
    }
}

/// Optional absolute root directory overriding BatonBird-owned config/state/tmp/inbox paths.
pub fn batonbird_home() -> Option<PathBuf> {
    let raw = std::env::var_os("BATONBIRD_HOME")?;
    if raw.is_empty() {
        return None;
    }
    let path = PathBuf::from(raw);
    path.is_absolute().then_some(path)
}

/// Default `daemon.json` path honoring `BATONBIRD_HOME`.
pub fn default_config_path() -> Result<PathBuf> {
    if let Some(bb_home) = batonbird_home() {
        return Ok(bb_home.join("config").join("daemon.json"));
    }
    #[cfg(windows)]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|s| !s.is_empty()) {
            return Ok(PathBuf::from(local)
                .join("BatonBird")
                .join("config")
                .join("daemon.json"));
        }
        let home = user_home_dir().ok_or("missing_home")?;
        Ok(home.join(".batonbird").join("config").join("daemon.json"))
    }
    #[cfg(not(windows))]
    {
        let home = user_home_dir().ok_or("missing_home")?;
        Ok(home.join(".config/batonbird/daemon.json"))
    }
}

/// Default daemon state directory honoring `BATONBIRD_HOME`.
pub fn default_state_dir() -> Option<PathBuf> {
    if let Some(bb_home) = batonbird_home() {
        return Some(bb_home.join("state"));
    }
    #[cfg(windows)]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|s| !s.is_empty()) {
            return Some(PathBuf::from(local).join("BatonBird").join("state"));
        }
        user_home_dir().map(|h| h.join(".batonbird").join("state"))
    }
    #[cfg(not(windows))]
    {
        user_home_dir().map(|h| h.join(".local/state/batonbird"))
    }
}

/// Default local IPC endpoint path honoring `BATONBIRD_DESKTOP_SOCKET` and `BATONBIRD_HOME`.
pub fn default_desktop_socket_path() -> PathBuf {
    if let Some(raw) = std::env::var_os("BATONBIRD_DESKTOP_SOCKET")
        && !raw.is_empty()
    {
        return PathBuf::from(raw);
    }
    if let Some(bb_home) = batonbird_home() {
        return bb_home.join("state").join("desktop.sock");
    }
    #[cfg(windows)]
    {
        if let Some(state_dir) = default_state_dir() {
            return state_dir.join("desktop.sock");
        }
        std::env::temp_dir().join("batonbird-desktop.sock")
    }
    #[cfg(not(windows))]
    {
        if let Some(home) = user_home_dir() {
            let state_sock = home.join(".local/state/batonbird/desktop.sock");
            if state_sock.exists() {
                return state_sock;
            }
            let share_sock = home.join(".local/share/batonbird/desktop.sock");
            if share_sock.exists() {
                return share_sock;
            }
            return state_sock;
        }
        PathBuf::from("/private/tmp/batonbird-desktop.sock")
    }
}

/// Directory for oversized spilled desktop-push messages.
pub fn default_inbox_dir(state_dir: Option<&Path>) -> PathBuf {
    if let Some(bb_home) = batonbird_home() {
        return bb_home.join("inbox");
    }
    if let Some(sd) = state_dir {
        return sd.join("inbox");
    }
    std::env::temp_dir().join("batonbird-inbox")
}

/// Resolve a writable private scratch directory for subprocess `TMPDIR` / `TEMP` / `TMP`.
pub fn resolve_tmpdir(state_dir: Option<&Path>) -> PathBuf {
    if let Some(dir) = state_dir {
        let candidate = dir.join("tmp");
        if ensure_private_dir(&candidate).is_ok() {
            return candidate;
        }
    }
    if let Some(bb_home) = batonbird_home() {
        let candidate = bb_home.join("tmp");
        if ensure_private_dir(&candidate).is_ok() {
            return candidate;
        }
    }
    #[cfg(not(windows))]
    {
        if let Some(home) = user_home_dir() {
            let candidate = home.join(".local/share/batonbird/tmp");
            if ensure_private_dir(&candidate).is_ok() {
                return candidate;
            }
        }
        PathBuf::from("/private/tmp")
    }
    #[cfg(windows)]
    {
        let fallback = std::env::temp_dir().join("batonbird-tmp");
        if ensure_private_dir(&fallback).is_ok() {
            return fallback;
        }
        std::env::temp_dir()
    }
}

/// Strip Windows extended-length verbatim prefixes (`\\?\` / `\\?\UNC\`) for display/matching.
pub fn strip_windows_verbatim_prefix(path: &Path) -> PathBuf {
    let raw = path.to_string_lossy();
    if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{rest}"));
    }
    if let Some(rest) = raw.strip_prefix(r"\\?\") {
        return PathBuf::from(rest);
    }
    path.to_path_buf()
}

fn find_in_path(names: &[&str], accept: impl Fn(&Path) -> bool) -> Option<PathBuf> {
    let paths = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&paths) {
        for name in names {
            let cand = dir.join(name);
            if cand.is_file() && accept(&cand) {
                return Some(cand);
            }
        }
    }
    None
}

/// Check whether a candidate path is the Windows desktop GUI `app\Codex.exe`
/// or a non-official `codex-app-server.exe` that must not be selected as CLI.
#[cfg(any(windows, test))]
pub(crate) fn is_valid_windows_codex_cli_path(path: &Path) -> bool {
    let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
        return false;
    };
    if !file_name.eq_ignore_ascii_case("codex.exe") {
        return false;
    }
    let parent_is_app = path
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|s| s.to_str())
        .is_some_and(|n| n.eq_ignore_ascii_case("app"));
    !parent_is_app
}

/// Locate the official OpenAI Store `codex.exe` inside `WindowsApps\OpenAI.Codex_*\app\resources\`.
#[cfg(any(windows, test))]
pub(crate) fn find_windows_store_codex_in_root(apps_dir: &Path) -> Option<PathBuf> {
    let entries = std::fs::read_dir(apps_dir).ok()?;
    let mut dirs: Vec<(String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.to_ascii_lowercase().starts_with("openai.codex_") && path.is_dir() {
            dirs.push((name.to_owned(), path));
        }
    }
    dirs.sort_by(|a, b| b.0.cmp(&a.0));
    for (_, dir) in dirs {
        let cli = dir.join("app").join("resources").join("codex.exe");
        if cli.is_file() && is_valid_windows_codex_cli_path(&cli) {
            return Some(cli);
        }
    }
    None
}

/// Locate the headless `agy` CLI across Unix and Windows default install locations.
pub fn find_agy_binary() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        if let Some(p) = find_in_path(&["agy.exe", "agy"], |_| true) {
            return Some(p);
        }
        if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|s| !s.is_empty()) {
            let cand = PathBuf::from(local).join("agy").join("bin").join("agy.exe");
            if cand.is_file() {
                return Some(cand);
            }
        }
        if let Some(home) = user_home_dir() {
            let cand = home.join(".local").join("bin").join("agy.exe");
            if cand.is_file() {
                return Some(cand);
            }
        }
        None
    }
    #[cfg(not(windows))]
    {
        if let Some(home) = user_home_dir() {
            let cand = home.join(".local/bin/agy");
            if cand.is_file() {
                return Some(cand);
            }
        }
        find_in_path(&["agy"], |_| true)
    }
}

/// Locate the official `codex` CLI without picking the desktop GUI or app-server shim.
pub fn find_codex_binary() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        if let Some(p) = find_in_path(&["codex.exe"], is_valid_windows_codex_cli_path) {
            return Some(p);
        }
        for var in ["ProgramFiles", "PROGRAMFILES"] {
            if let Some(pf) = std::env::var_os(var).filter(|s| !s.is_empty()) {
                let apps = PathBuf::from(pf).join("WindowsApps");
                if let Some(found) = find_windows_store_codex_in_root(&apps) {
                    return Some(found);
                }
            }
        }
        None
    }
    #[cfg(not(windows))]
    {
        if let Some(home) = user_home_dir() {
            let cand = home.join(".local/bin/codex");
            if cand.is_file() {
                return Some(cand);
            }
        }
        find_in_path(&["codex"], |_| true)
    }
}

/// Locate the `grok` CLI across Unix and Windows default install locations.
pub fn find_grok_binary() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        if let Some(p) = find_in_path(&["grok.exe", "grok"], |_| true) {
            return Some(p);
        }
        if let Some(home) = user_home_dir() {
            let cand = home.join(".grok").join("bin").join("grok.exe");
            if cand.is_file() {
                return Some(cand);
            }
        }
        None
    }
    #[cfg(not(windows))]
    {
        if let Some(home) = user_home_dir() {
            let cand = home.join(".grok/bin/grok");
            if cand.is_file() {
                return Some(cand);
            }
        }
        find_in_path(&["grok"], |_| true)
    }
}

/// Locate the Antigravity `agentapi` launcher (or Windows `language_server.exe`).
pub fn find_agentapi_binary() -> Option<PathBuf> {
    if let Some(raw) = std::env::var_os("BATONBIRD_AGENTAPI_BINARY")
        && !raw.is_empty()
    {
        let cand = PathBuf::from(raw);
        if cand.is_file() {
            return Some(cand);
        }
    }
    #[cfg(windows)]
    {
        if let Ok(path_var) = std::env::var("PATH") {
            for dir in std::env::split_paths(&path_var) {
                for name in ["agentapi.exe", "agentapi.bat"] {
                    let cand = dir.join(name);
                    if cand.is_file() {
                        return Some(cand);
                    }
                }
            }
        }
        if let Some(home) = user_home_dir() {
            for rel in [
                r".gemini\antigravity\bin\agentapi.exe",
                r".gemini\antigravity\bin\agentapi.bat",
            ] {
                let cand = home.join(rel);
                if cand.is_file() {
                    return Some(cand);
                }
            }
        }
        if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|s| !s.is_empty()) {
            let ls = PathBuf::from(local)
                .join("Programs")
                .join("antigravity")
                .join("resources")
                .join("bin")
                .join("language_server.exe");
            if ls.is_file() {
                return Some(ls);
            }
        }
        None
    }
    #[cfg(not(windows))]
    {
        if let Ok(path_var) = std::env::var("PATH") {
            for dir in std::env::split_paths(&path_var) {
                let cand = dir.join("agentapi");
                if cand.is_file() {
                    return Some(cand);
                }
            }
        }
        let home = user_home_dir()?;
        let fallback = home.join(".gemini/antigravity/bin/agentapi");
        fallback.is_file().then_some(fallback)
    }
}

/// Platform-appropriate dummy executable path for unit-test fixtures.
#[cfg(test)]
pub(crate) fn test_dummy_executable() -> PathBuf {
    #[cfg(windows)]
    {
        PathBuf::from(r"C:\Windows\System32\cmd.exe")
    }
    #[cfg(not(windows))]
    {
        PathBuf::from("/usr/bin/true")
    }
}

/// Convert a synthetic POSIX relative/absolute test path into an absolute path on the host OS.
#[cfg(test)]
pub(crate) fn test_abs_path(unix_path: &str) -> PathBuf {
    #[cfg(windows)]
    {
        let rel = unix_path.trim_start_matches('/').replace('/', "\\");
        PathBuf::from(format!(r"C:\{rel}"))
    }
    #[cfg(not(windows))]
    {
        if unix_path.starts_with('/') {
            PathBuf::from(unix_path)
        } else {
            PathBuf::from(format!("/{unix_path}"))
        }
    }
}

/// Short canonical host OS name used in Teleport manifests and cross-OS path mapping.
pub fn host_os_name() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos"
    } else if cfg!(target_os = "windows") {
        "windows"
    } else {
        "linux"
    }
}

fn is_safe_tool_name(tool: &str) -> bool {
    !tool.is_empty()
        && tool.len() <= 64
        && tool
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && !tool.starts_with('.')
        && !tool.contains("..")
}

fn is_executable_candidate(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.is_file() && meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        meta.is_file()
    }
}

/// Discover a safe executable tool name in `PATH` (plus standard user bins on Unix
/// and standard executable suffixes on Windows).
pub fn find_tool_in_path(tool: &str) -> Option<PathBuf> {
    let trimmed = tool.trim();
    if !is_safe_tool_name(trimmed) {
        return None;
    }
    #[cfg_attr(not(windows), allow(unused_mut))]
    let mut names = vec![trimmed.to_owned()];
    #[cfg(windows)]
    {
        let lower = trimmed.to_ascii_lowercase();
        if !lower.ends_with(".exe") && !lower.ends_with(".cmd") && !lower.ends_with(".bat") {
            names.push(format!("{trimmed}.exe"));
            names.push(format!("{trimmed}.cmd"));
            names.push(format!("{trimmed}.bat"));
        }
    }
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut search_dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|p| std::env::split_paths(&p).collect())
        .unwrap_or_default();
    #[cfg(unix)]
    {
        if let Some(home) = user_home_dir() {
            search_dirs.push(home.join(".local/bin"));
        }
        search_dirs.push(PathBuf::from("/opt/homebrew/bin"));
        search_dirs.push(PathBuf::from("/usr/local/bin"));
    }
    for dir in search_dirs {
        for name in &names {
            let cand = dir.join(name);
            if is_executable_candidate(&cand) {
                return Some(cand);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_windows_verbatim_prefix_handles_drive_and_unc() {
        assert_eq!(
            strip_windows_verbatim_prefix(Path::new(r"\\?\D:\Data\file.txt")),
            PathBuf::from(r"D:\Data\file.txt")
        );
        assert_eq!(
            strip_windows_verbatim_prefix(Path::new(r"\\?\UNC\server\share\a.txt")),
            PathBuf::from(r"\\server\share\a.txt")
        );
        assert_eq!(
            strip_windows_verbatim_prefix(Path::new("/Users/demo/a.txt")),
            PathBuf::from("/Users/demo/a.txt")
        );
    }

    #[test]
    fn windows_store_codex_scanner_picks_latest_resources_cli_and_rejects_gui_and_server() {
        let root = std::env::temp_dir().join(format!(
            "batonbird-pal-codex-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let v1 = root.join("OpenAI.Codex_1.0.0_x64__abc").join("app");
        let v2 = root.join("OpenAI.Codex_2.0.0_x64__abc").join("app");
        std::fs::create_dir_all(v1.join("resources")).unwrap();
        std::fs::create_dir_all(v2.join("resources")).unwrap();
        std::fs::write(v1.join("resources").join("codex.exe"), b"old").unwrap();
        std::fs::write(v2.join("Codex.exe"), b"gui").unwrap();
        std::fs::write(v2.join("resources").join("codex-app-server.exe"), b"srv").unwrap();
        std::fs::write(v2.join("resources").join("codex.exe"), b"new").unwrap();

        assert!(!is_valid_windows_codex_cli_path(&v2.join("Codex.exe")));
        assert!(!is_valid_windows_codex_cli_path(
            &v2.join("resources").join("codex-app-server.exe")
        ));
        assert!(is_valid_windows_codex_cli_path(
            &v2.join("resources").join("codex.exe")
        ));

        let picked = find_windows_store_codex_in_root(&root).unwrap();
        assert_eq!(picked, v2.join("resources").join("codex.exe"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn find_tool_in_path_rejects_traversal_and_reports_host_os() {
        assert!(find_tool_in_path("../sh").is_none());
        assert!(find_tool_in_path("/bin/sh").is_none());
        assert!(find_tool_in_path("").is_none());
        assert!(matches!(host_os_name(), "macos" | "linux" | "windows"));
        #[cfg(unix)]
        assert!(find_tool_in_path("sh").is_some());
    }
}
