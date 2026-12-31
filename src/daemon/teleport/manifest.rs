//! Declarative Zero-Secret Teleport manifest (`.batonbird/teleport.json`),
//! `.teleportignore` filtering, fail-closed secret scanner, and cross-OS path mapping.
use crate::lane_runtime::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

pub const TELEPORT_MANIFEST_REL: &str = ".batonbird/teleport.json";
pub const TELEPORT_IGNORE_REL: &str = ".teleportignore";
pub const MAX_LAYER_C_FILE_BYTES: u64 = 2 * 1024 * 1024;
pub const MAX_LAYER_C_TOTAL_BYTES: u64 = 10 * 1024 * 1024;
pub const MAX_LAYER_C_FILES: usize = 128;

/// Secret slot declaration — names/refs ONLY, never plaintext values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SecretSlotSpec {
    Keychain { service: String, account: String },
    Env { name: String },
    FileExists { path: String },
}

impl SecretSlotSpec {
    pub fn display_label(&self) -> String {
        match self {
            Self::Keychain { service, account } => format!("keychain:{service}/{account}"),
            Self::Env { name } => format!("env:{name}"),
            Self::FileExists { path } => format!("file:{path}"),
        }
    }
}

/// Optional script/entrypoint declaration for cross-OS static preflight and Gate 4 smoke probes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeleportScriptSpec {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dry_run_args: Vec<String>,
}

pub fn is_safe_script_path(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains('\0') || trimmed.chars().any(char::is_control) {
        return false;
    }
    let stripped = trimmed
        .strip_prefix("${WORKSPACE_ROOT}/")
        .or_else(|| trimmed.strip_prefix("${WORKSPACE_ROOT}\\"))
        .or_else(|| trimmed.strip_prefix("${HOME}/"))
        .or_else(|| trimmed.strip_prefix("${HOME}\\"))
        .or_else(|| trimmed.strip_prefix("${BATONBIRD_HOME}/"))
        .or_else(|| trimmed.strip_prefix("${BATONBIRD_HOME}\\"));
    if let Some(rest) = stripped {
        if rest.is_empty() || rest.starts_with('/') || rest.starts_with('\\') || rest.contains(':')
        {
            return false;
        }
        let norm = rest.replace('\\', "/");
        return Path::new(&norm)
            .components()
            .all(|c| matches!(c, Component::Normal(_) | Component::CurDir));
    }
    if trimmed.contains("${") {
        return false;
    }
    is_safe_relative_carry_path(trimmed)
}

/// Optional declarative manifest inside an assistant's workspace (`.batonbird/teleport.json`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ZeroSecretManifest {
    #[serde(default)]
    pub required_tools: Vec<String>,
    #[serde(default)]
    pub required_skills: Vec<String>,
    #[serde(default)]
    pub required_secrets: Vec<SecretSlotSpec>,
    #[serde(default)]
    pub carry_paths: Vec<String>,
    #[serde(default)]
    pub bound_jobs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scripts: Vec<TeleportScriptSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_hydration_tokens: Option<u64>,
}

impl ZeroSecretManifest {
    pub fn load_from_workspace(cwd: &Path) -> Result<Self> {
        let path = cwd.join(TELEPORT_MANIFEST_REL);
        if !path.is_file() {
            return Ok(Self::default());
        }
        let meta = fs::metadata(&path).map_err(|_| "teleport_manifest_read")?;
        if meta.len() > 128 * 1024 {
            return Err("teleport_manifest_too_large");
        }
        let raw = fs::read(&path).map_err(|_| "teleport_manifest_read")?;
        let parsed: Self = serde_json::from_slice(&raw).map_err(|_| "teleport_manifest_schema")?;
        for cp in &parsed.carry_paths {
            if !is_safe_relative_carry_path(cp) {
                return Err("teleport_carry_path_forbidden");
            }
        }
        for sp in &parsed.scripts {
            if !is_safe_script_path(&sp.path) {
                return Err("teleport_script_path_forbidden");
            }
            if let Some(ref k) = sp.kind
                && !matches!(k.trim(), "python" | "node" | "shell")
            {
                return Err("teleport_script_kind_invalid");
            }
            if let Some(ref m) = sp.check_mode
                && !matches!(m.trim(), "syntax_and_import" | "syntax_only" | "dry_run")
            {
                return Err("teleport_script_check_mode_invalid");
            }
            if sp.dry_run_args.len() > 16
                || sp
                    .dry_run_args
                    .iter()
                    .any(|a| a.len() > 256 || a.contains('\0') || a.chars().any(char::is_control))
            {
                return Err("teleport_script_args_invalid");
            }
            if sp.check_mode.as_deref().map(str::trim) == Some("dry_run")
                && sp.dry_run_args.is_empty()
            {
                return Err("teleport_script_dry_run_args_required");
            }
        }
        Ok(parsed)
    }
}

/// A carried Layer-C non-secret asset stored inside `.bbtp`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CarriedAsset {
    pub rel_path: String,
    pub bytes: Vec<u8>,
}

pub fn is_safe_relative_carry_path(raw: &str) -> bool {
    let stripped = raw
        .trim()
        .strip_prefix("${WORKSPACE_ROOT}/")
        .or_else(|| raw.trim().strip_prefix("${WORKSPACE_ROOT}\\"))
        .unwrap_or(raw.trim());
    if stripped.is_empty()
        || stripped.starts_with('/')
        || stripped.starts_with('\\')
        || stripped.contains('\0')
        || stripped.contains(':')
    {
        return false;
    }
    let norm = stripped.replace('\\', "/");
    let p = Path::new(&norm);
    !p.is_absolute()
        && p.components()
            .all(|c| matches!(c, Component::Normal(_) | Component::CurDir))
}

pub fn is_safe_bundle_asset_path(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.contains("${")
        || trimmed.starts_with('/')
        || trimmed.starts_with('\\')
        || trimmed.contains('\0')
        || trimmed.contains(':')
    {
        return false;
    }
    let norm = trimmed.replace('\\', "/");
    let p = Path::new(&norm);
    !p.is_absolute()
        && p.components()
            .all(|c| matches!(c, Component::Normal(_) | Component::CurDir))
}

/// Safely write a carried Layer-C asset strictly under `cwd`, verifying that
/// no existing path component inside `cwd` is a symlink.
pub fn write_carried_asset_safe(cwd: &Path, rel_path: &str, bytes: &[u8]) -> Result<()> {
    if !is_safe_bundle_asset_path(rel_path) {
        return Err("teleport_carry_path_forbidden");
    }
    let norm = rel_path.trim().replace('\\', "/");
    let mut cur = cwd.to_path_buf();
    let comps: Vec<&str> = norm
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    if comps.is_empty() {
        return Err("teleport_carry_path_forbidden");
    }
    for (idx, comp) in comps.iter().enumerate() {
        cur.push(comp);
        let is_last = idx + 1 == comps.len();
        if let Ok(meta) = fs::symlink_metadata(&cur) {
            if meta.file_type().is_symlink() {
                return Err("teleport_symlink_forbidden");
            }
            if !is_last && !meta.is_dir() {
                return Err("asset_write_failed");
            }
        } else if !is_last {
            fs::create_dir(&cur).map_err(|_| "asset_write_failed")?;
        }
    }
    fs::write(&cur, bytes).map_err(|_| "asset_write_failed")
}

const BUILTIN_IGNORE_SEGMENTS: &[&str] = &[
    "node_modules",
    "target",
    ".git",
    "__pycache__",
    ".venv",
    "dist",
    "out",
];

const BUILTIN_IGNORE_FILENAMES: &[&str] = &[
    "auth.json",
    "cookies",
    "cookies.sqlite",
    "credentials.json",
    "credentials",
    "id_rsa",
    "id_ed25519",
    ".env",
];

const BUILTIN_IGNORE_EXTS: &[&str] = &[
    ".lock",
    ".bak",
    ".pem",
    ".key",
    ".p12",
    ".pfx",
    ".jks",
    ".sqlite-wal",
    ".sqlite-shm",
];

fn matches_simple_glob(pattern: &str, name: &str) -> bool {
    let p = pattern.trim().to_ascii_lowercase();
    let n = name.trim().to_ascii_lowercase();
    if p.is_empty() {
        return false;
    }
    if let Some(rest) = p.strip_prefix('*') {
        if let Some(mid) = rest.strip_suffix('*') {
            return n.contains(mid);
        }
        return n.ends_with(rest);
    }
    if let Some(prefix) = p.strip_suffix('*') {
        return n.starts_with(prefix);
    }
    n == p
}

/// Returns `true` when a relative path should be excluded from `.bbtp` bundling.
pub fn is_ignored_path(rel_path: &str, extra_patterns: &[String]) -> bool {
    let norm = rel_path.replace('\\', "/");
    let lower = norm.to_ascii_lowercase();
    let segments: Vec<&str> = lower.split('/').filter(|s| !s.is_empty()).collect();
    if segments.is_empty() {
        return true;
    }
    for seg in &segments {
        if BUILTIN_IGNORE_SEGMENTS.contains(seg) {
            return true;
        }
        if seg.contains(".bak") {
            return true;
        }
    }
    let file_name = segments.last().copied().unwrap_or("");
    if BUILTIN_IGNORE_FILENAMES.contains(&file_name)
        || file_name.starts_with(".env")
        || file_name.ends_with(".env")
        || file_name.contains(".env.")
    {
        return true;
    }
    if file_name.contains("secret") || file_name.contains("token") || file_name.contains("cookie") {
        return true;
    }
    if BUILTIN_IGNORE_EXTS
        .iter()
        .any(|ext| file_name.ends_with(ext))
    {
        return true;
    }
    for pat in extra_patterns {
        let p = pat.trim().trim_end_matches('/');
        if p.is_empty() || p.starts_with('#') {
            continue;
        }
        if segments.iter().any(|s| matches_simple_glob(p, s)) || matches_simple_glob(p, &lower) {
            return true;
        }
    }
    false
}

pub fn load_teleport_ignore(cwd: &Path) -> Vec<String> {
    let path = cwd.join(TELEPORT_IGNORE_REL);
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    raw.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .take(256)
        .map(str::to_owned)
        .collect()
}

fn looks_like_discord_bot_token(text: &str) -> bool {
    for tok in text.split(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '=' | ':' | ','))
    {
        let parts: Vec<&str> = tok.split('.').collect();
        if parts.len() == 3
            && parts[0].len() >= 20
            && parts[1].len() >= 6
            && parts[2].len() >= 24
            && tok
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return true;
        }
    }
    false
}

/// Fail-closed secret scanner run on every Layer-C candidate file before packaging.
pub fn scan_bytes_for_secrets(rel_path: &str, bytes: &[u8]) -> Result<()> {
    let norm = rel_path.replace('\\', "/").to_ascii_lowercase();
    let fname = norm.rsplit('/').next().unwrap_or(&norm);
    if BUILTIN_IGNORE_FILENAMES.contains(&fname)
        || fname.starts_with(".env")
        || fname.ends_with(".env")
        || fname.contains(".env.")
        || fname.contains("secret")
        || fname.contains("token")
        || fname.contains("cookie")
        || fname.ends_with(".pem")
        || fname.ends_with(".key")
    {
        return Err("teleport_secret_rejected");
    }
    let text = String::from_utf8_lossy(bytes);
    if text.contains("-----BEGIN ") && text.contains("PRIVATE KEY-----") {
        return Err("teleport_secret_rejected");
    }
    for prefix in ["sk-", "ghp_", "gho_", "xoxb-", "xoxp-", "AIzaSy"] {
        if let Some(pos) = text.find(prefix) {
            let tail = &text[pos + prefix.len()..];
            let token_len = tail
                .bytes()
                .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                .count();
            if token_len >= 16 {
                return Err("teleport_secret_rejected");
            }
        }
    }
    if let Some(pos) = text.find("Bearer ") {
        let tail = text[pos + 7..].trim_start();
        let token_len = tail
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            .count();
        if token_len >= 24 {
            return Err("teleport_secret_rejected");
        }
    }
    if looks_like_discord_bot_token(&text) {
        return Err("teleport_secret_rejected");
    }
    Ok(())
}

/// Collect allowlisted non-secret Layer-C files from `cwd` honoring `.teleportignore`,
/// symlink rejection, hard byte caps, and the Zero-Secret scanner.
pub fn collect_layer_c_assets(
    cwd: &Path,
    manifest: &ZeroSecretManifest,
    ignore_patterns: &[String],
) -> Result<Vec<CarriedAsset>> {
    let mut assets = Vec::new();
    let mut total_bytes = 0u64;
    for raw in &manifest.carry_paths {
        if !is_safe_relative_carry_path(raw) {
            return Err("teleport_carry_path_forbidden");
        }
        let rel = raw
            .trim()
            .strip_prefix("${WORKSPACE_ROOT}/")
            .or_else(|| raw.trim().strip_prefix("${WORKSPACE_ROOT}\\"))
            .unwrap_or(raw.trim())
            .replace('\\', "/");
        if is_ignored_path(&rel, ignore_patterns) {
            continue;
        }
        let full = cwd.join(&rel);
        let Ok(meta) = fs::symlink_metadata(&full) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            return Err("teleport_symlink_forbidden");
        }
        if meta.is_file() {
            if meta.len() > MAX_LAYER_C_FILE_BYTES {
                return Err("teleport_asset_too_large");
            }
            if assets.len() >= MAX_LAYER_C_FILES {
                return Err("teleport_too_many_assets");
            }
            let bytes = fs::read(&full).map_err(|_| "teleport_asset_read")?;
            scan_bytes_for_secrets(&rel, &bytes)?;
            total_bytes = total_bytes.saturating_add(bytes.len() as u64);
            if total_bytes > MAX_LAYER_C_TOTAL_BYTES {
                return Err("teleport_layer_c_too_large");
            }
            assets.push(CarriedAsset {
                rel_path: rel,
                bytes,
            });
        } else if meta.is_dir() {
            walk_dir_safe(
                cwd,
                &full,
                ignore_patterns,
                &mut assets,
                &mut total_bytes,
                0,
            )?;
        }
    }
    Ok(assets)
}

fn walk_dir_safe(
    root: &Path,
    dir: &Path,
    ignore_patterns: &[String],
    assets: &mut Vec<CarriedAsset>,
    total_bytes: &mut u64,
    depth: usize,
) -> Result<()> {
    if depth > 6 {
        return Ok(());
    }
    let Ok(rd) = fs::read_dir(dir) else {
        return Ok(());
    };
    let mut paths: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
    paths.sort();
    for path in paths {
        let Ok(rel_buf) = path.strip_prefix(root) else {
            continue;
        };
        let rel = rel_buf.to_string_lossy().replace('\\', "/");
        if is_ignored_path(&rel, ignore_patterns) {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            walk_dir_safe(root, &path, ignore_patterns, assets, total_bytes, depth + 1)?;
        } else if meta.is_file() {
            if meta.len() > MAX_LAYER_C_FILE_BYTES {
                return Err("teleport_asset_too_large");
            }
            if assets.len() >= MAX_LAYER_C_FILES {
                return Err("teleport_too_many_assets");
            }
            let bytes = fs::read(&path).map_err(|_| "teleport_asset_read")?;
            scan_bytes_for_secrets(&rel, &bytes)?;
            *total_bytes = total_bytes.saturating_add(bytes.len() as u64);
            if *total_bytes > MAX_LAYER_C_TOTAL_BYTES {
                return Err("teleport_layer_c_too_large");
            }
            assets.push(CarriedAsset {
                rel_path: rel,
                bytes,
            });
        }
    }
    Ok(())
}

/// Pure-Rust cross-OS path mapper supporting `${WORKSPACE_ROOT}`, `${BATONBIRD_HOME}`,
/// `${HOME}` variable substitution and POSIX `/` <-> Windows `\` normalization.
pub fn map_path_for_target_os(
    raw_path: &str,
    _source_os: &str,
    target_os: &str,
    vars: &BTreeMap<String, String>,
) -> String {
    let mut out = raw_path.trim().to_owned();
    for (k, v) in vars {
        let placeholder = format!("${{{k}}}");
        if out.contains(&placeholder) {
            out = out.replace(&placeholder, v);
        }
    }
    if target_os.eq_ignore_ascii_case("windows") {
        out.replace('/', "\\")
    } else {
        out.replace('\\', "/")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_secret_scanner_and_ignore_rules_fail_closed() {
        assert!(is_ignored_path("node_modules/pkg/index.js", &[]));
        assert!(is_ignored_path("config/.env.local", &[]));
        assert!(is_ignored_path("certs/server.pem", &[]));
        assert!(is_ignored_path("custom/cache.tmp", &["*.tmp".to_owned()]));
        assert!(!is_ignored_path("docs/notes.md", &[]));

        assert_eq!(
            scan_bytes_for_secrets("a.env", b"FOO=bar"),
            Err("teleport_secret_rejected")
        );
        assert_eq!(
            scan_bytes_for_secrets("a.txt", b"-----BEGIN RSA PRIVATE KEY-----\nabc"),
            Err("teleport_secret_rejected")
        );
        assert_eq!(
            scan_bytes_for_secrets("a.txt", b"key=sk-1234567890abcdef1234"),
            Err("teleport_secret_rejected")
        );
        assert_eq!(
            scan_bytes_for_secrets("a.txt", b"token=ghp_1234567890abcdef1234"),
            Err("teleport_secret_rejected")
        );
        assert!(scan_bytes_for_secrets("notes.md", b"Safe SOP checklist").is_ok());

        assert!(!is_safe_relative_carry_path("../outside"));
        assert!(!is_safe_relative_carry_path("/etc/passwd"));
        assert!(!is_safe_relative_carry_path(r"C:\secret\file"));
        assert!(is_safe_relative_carry_path(
            "${WORKSPACE_ROOT}/notes/sop.md"
        ));
        assert!(is_safe_relative_carry_path("notes/sop.md"));
        assert!(!is_safe_bundle_asset_path("${WORKSPACE_ROOT}/notes/sop.md"));
        assert!(!is_safe_bundle_asset_path("../escape"));
        assert!(is_safe_bundle_asset_path("notes/sop.md"));
        assert!(is_ignored_path("config/a.env", &[]));
        assert!(is_ignored_path("config/service.env.local", &[]));
    }

    #[test]
    fn cross_os_path_mapper_expands_vars_and_flips_separators() {
        let vars = BTreeMap::from([
            ("WORKSPACE_ROOT".to_owned(), r"D:\Work\proj".to_owned()),
            ("HOME".to_owned(), r"C:\Users\demo".to_owned()),
        ]);
        assert_eq!(
            map_path_for_target_os("${WORKSPACE_ROOT}/docs/sop.md", "macos", "windows", &vars),
            r"D:\Work\proj\docs\sop.md"
        );
        let mac_vars = BTreeMap::from([("WORKSPACE_ROOT".to_owned(), "/tmp/proj".to_owned())]);
        assert_eq!(
            map_path_for_target_os(
                r"${WORKSPACE_ROOT}\docs\sop.md",
                "windows",
                "macos",
                &mac_vars
            ),
            "/tmp/proj/docs/sop.md"
        );
    }
}
