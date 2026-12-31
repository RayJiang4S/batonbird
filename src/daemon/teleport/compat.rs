//! Cross-OS compatibility preflight static scanner and Gate 4 zero-write
//! target-OS script, UTF-8 encoding, and engine input-budget smoke checks.
//!
//! Zero OS-specific `#[cfg]` branches live in this module: all path lookups
//! and subprocess bounds use pure `std` plus `crate::platform::paths`.
use super::{
    manifest::{
        TeleportScriptSpec, ZeroSecretManifest, is_ignored_path, load_teleport_ignore,
        map_path_for_target_os,
    },
    verify::{VerifyCheckItem, build_local_path_vars},
};
use crate::daemon::engines::ActiveEngine;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs,
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const MAX_STATIC_SCAN_FILE_BYTES: u64 = 512 * 1024;
const MAX_STATIC_SCAN_FILES: usize = 64;
const SCRIPT_SMOKE_TIMEOUT: Duration = Duration::from_secs(10);
const SCRIPT_SMOKE_MAX_OUTPUT_BYTES: usize = 16 * 1024;

const POSIX_ONLY_PYTHON_MODULES: &[&str] = &[
    "fcntl", "termios", "pty", "pwd", "grp", "resource", "syslog", "posix", "tty", "crypt", "nis",
    "spwd", "readline",
];

const WINDOWS_ONLY_PYTHON_MODULES: &[&str] = &[
    "msvcrt",
    "winreg",
    "winsound",
    "win32api",
    "win32con",
    "win32process",
];

const UNIX_HARDCODED_PREFIXES: &[&str] = &["/Users/", "/Volumes/", "/opt/homebrew/", "/Library/"];
const WINDOWS_HARDCODED_PREFIXES: &[&str] = &["c:\\", "d:\\", "e:\\"];

const SCANNABLE_EXTENSIONS: &[&str] = &[
    "py", "sh", "ps1", "js", "mjs", "json", "md", "toml", "yaml", "yml",
];

const PY_ZERO_WRITE_PROBE: &str = r#"import ast, importlib.util, os, sys
path = sys.argv[1]
try:
    with open(path, "r", encoding="utf-8", errors="strict") as fh:
        src = fh.read()
except Exception as exc:
    sys.stderr.write(f"EncodingError: {exc}\n")
    sys.exit(2)
try:
    tree = ast.parse(src, filename=path)
except SyntaxError as exc:
    sys.stderr.write(f"SyntaxError: line {exc.lineno}: {exc.msg}\n")
    sys.exit(2)
parent = os.path.dirname(os.path.abspath(path))
if parent and parent not in sys.path:
    sys.path.insert(0, parent)
missing = []
seen = set()
for node in tree.body:
    if isinstance(node, ast.Import):
        for alias in node.names:
            root = alias.name.split(".")[0]
            if root and root not in seen:
                seen.add(root)
                try:
                    spec = importlib.util.find_spec(root)
                except (ModuleNotFoundError, ValueError):
                    spec = None
                if spec is None:
                    missing.append(root)
    elif isinstance(node, ast.ImportFrom):
        if node.level and node.level > 0:
            continue
        if node.module:
            root = node.module.split(".")[0]
            if root and root not in seen:
                seen.add(root)
                try:
                    spec = importlib.util.find_spec(root)
                except (ModuleNotFoundError, ValueError):
                    spec = None
                if spec is None:
                    missing.append(root)
if missing:
    sys.stderr.write("ModuleNotFoundError: " + ", ".join(missing) + "\n")
    sys.exit(2)
sys.stdout.write("ok\n")
"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompatSeverity {
    Yellow,
    Red,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompatFinding {
    pub severity: CompatSeverity,
    pub code: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathMappingEntry {
    pub variable: String,
    pub source_example: String,
    pub target_example: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineInputBudget {
    pub target_engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_model: Option<String>,
    pub target_max_input_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_context_tokens: Option<u64>,
    pub estimated_hydration_tokens: u64,
    pub severity: String,
    pub detail: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrossOsCompatReport {
    pub is_cross_os: bool,
    pub source_os: String,
    pub target_os: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub path_mapping_table: Vec<PathMappingEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encoding_advisory: Option<String>,
    pub engine_input_budget: EngineInputBudget,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<CompatFinding>,
}

impl CrossOsCompatReport {
    pub fn blocker_messages(&self) -> Vec<String> {
        self.findings
            .iter()
            .filter(|f| f.severity == CompatSeverity::Red)
            .map(|f| match f.line {
                Some(ln) => format!("compat:{} ({}:{}): {}", f.code, f.path, ln, f.detail),
                None => format!("compat:{} ({}): {}", f.code, f.path, f.detail),
            })
            .collect()
    }

    pub fn warning_messages(&self) -> Vec<String> {
        self.findings
            .iter()
            .filter(|f| f.severity == CompatSeverity::Yellow)
            .map(|f| match f.line {
                Some(ln) => format!("compat:{} ({}:{}): {}", f.code, f.path, ln, f.detail),
                None => format!("compat:{} ({}): {}", f.code, f.path, f.detail),
            })
            .collect()
    }
}

pub struct CrossOsPreflightInput<'a> {
    pub source_os: &'a str,
    pub target_os: &'a str,
    pub source_cwd: &'a Path,
    pub target_cwd: &'a str,
    pub manifest: &'a ZeroSecretManifest,
    pub target_engine: ActiveEngine,
    pub target_model: Option<&'a str>,
    pub source_context_tokens: Option<u64>,
    pub estimated_hydration_tokens: u64,
    pub system_prompt_file: Option<&'a Path>,
    pub initial_brief: Option<&'a str>,
}

pub fn estimate_tokens_from_bytes(bytes: u64) -> u64 {
    bytes.div_ceil(3)
}

pub fn effective_engine_input_limit(
    target_engine: ActiveEngine,
    target_model: Option<&str>,
    manifest: &ZeroSecretManifest,
) -> u64 {
    let eng_limit = target_engine.adapter().max_input_tokens(target_model);
    manifest
        .max_hydration_tokens
        .map(|m| m.min(eng_limit))
        .unwrap_or(eng_limit)
}

fn is_windows_os(os_name: &str) -> bool {
    os_name.trim().eq_ignore_ascii_case("windows")
}

fn format_example_path(base: &str, target_os: &str) -> String {
    if is_windows_os(target_os) {
        base.replace('/', "\\")
    } else {
        base.replace('\\', "/")
    }
}

fn extract_python_imported_modules(trimmed: &str) -> Vec<String> {
    let mut mods = Vec::new();
    if let Some(rest) = trimmed.strip_prefix("import ") {
        let code = rest.split('#').next().unwrap_or("");
        for item in code.split(',') {
            let token = item.split_whitespace().next().unwrap_or("");
            if let Some(root) = token.split('.').next()
                && !root.is_empty()
                && root.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                mods.push(root.to_owned());
            }
        }
    } else if let Some(rest) = trimmed.strip_prefix("from ") {
        let code = rest.split('#').next().unwrap_or("").trim();
        if !code.starts_with('.')
            && let Some((module, _)) = code.split_once(" import ")
            && let Some(root) = module.trim().split('.').next()
            && !root.is_empty()
            && root.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            mods.push(root.to_owned());
        }
    }
    mods
}

fn has_binary_open_mode(line: &str) -> bool {
    [
        "\"rb\"", "\"wb\"", "\"ab\"", "\"r+b\"", "\"w+b\"", "'rb'", "'wb'", "'ab'", "'r+b'",
        "'w+b'",
    ]
    .iter()
    .any(|m| line.contains(m))
        || line.contains("text=False")
}

fn scan_hardcoded_paths(
    rel_path: &str,
    text: &str,
    source_os: &str,
    target_os: &str,
    findings: &mut Vec<CompatFinding>,
) {
    let src_win = is_windows_os(source_os);
    let dst_win = is_windows_os(target_os);
    if src_win == dst_win {
        return;
    }
    let mut hit_count = 0usize;
    for (idx, line) in text.lines().enumerate() {
        let matched = if !src_win && dst_win {
            UNIX_HARDCODED_PREFIXES
                .iter()
                .find(|p| line.contains(**p))
                .copied()
        } else {
            let lower = line.to_ascii_lowercase();
            WINDOWS_HARDCODED_PREFIXES
                .iter()
                .find(|p| lower.contains(**p))
                .copied()
        };
        if let Some(prefix) = matched {
            hit_count += 1;
            if hit_count <= 8 {
                findings.push(CompatFinding {
                    severity: CompatSeverity::Yellow,
                    code: "hardcoded_source_path".to_owned(),
                    path: rel_path.to_owned(),
                    line: Some(idx + 1),
                    detail: format!("hardcoded source-OS path prefix `{prefix}`"),
                    hint: Some(
                        "Replace with `${HOME}`, `${WORKSPACE_ROOT}`, or `${BATONBIRD_HOME}`."
                            .to_owned(),
                    ),
                });
            }
        }
    }
}

fn scan_python_source(
    rel_path: &str,
    text: &str,
    target_os: &str,
    findings: &mut Vec<CompatFinding>,
) {
    let dst_win = is_windows_os(target_os);
    let forbidden_mods = if dst_win {
        POSIX_ONLY_PYTHON_MODULES
    } else {
        WINDOWS_ONLY_PYTHON_MODULES
    };
    let mut in_triple_quote: Option<&str> = None;
    let mut encoding_hits = 0usize;

    for (idx, line) in text.lines().enumerate() {
        let trimmed = line.trim();
        if let Some(delim) = in_triple_quote {
            if trimmed.contains(delim) {
                in_triple_quote = None;
            }
            continue;
        }
        if trimmed.starts_with('#') || trimmed.is_empty() {
            continue;
        }
        if (trimmed.starts_with("\"\"\"") && trimmed.matches("\"\"\"").count() == 1)
            || (trimmed.starts_with("'''") && trimmed.matches("'''").count() == 1)
        {
            in_triple_quote = Some(if trimmed.starts_with("\"\"\"") {
                "\"\"\""
            } else {
                "'''"
            });
            continue;
        }

        let indent = line.len() - line.trim_start_matches([' ', '\t']).len();
        for m in extract_python_imported_modules(trimmed) {
            if forbidden_mods.iter().any(|bad| *bad == m) {
                let (sev, code, hint) = if indent == 0 {
                    (
                        CompatSeverity::Red,
                        if dst_win {
                            "posix_only_import"
                        } else {
                            "windows_only_import"
                        },
                        format!(
                            "Guard `{m}` behind `try/except ImportError` or a platform check before migrating."
                        ),
                    )
                } else {
                    (
                        CompatSeverity::Yellow,
                        if dst_win {
                            "posix_only_import_guarded"
                        } else {
                            "windows_only_import_guarded"
                        },
                        format!("Verify fallback path when `{m}` is unavailable on `{target_os}`."),
                    )
                };
                findings.push(CompatFinding {
                    severity: sev,
                    code: code.to_owned(),
                    path: rel_path.to_owned(),
                    line: Some(idx + 1),
                    detail: if dst_win {
                        format!("POSIX-only Python module `{m}` imported")
                    } else {
                        format!("Windows-only Python module `{m}` imported")
                    },
                    hint: Some(hint),
                });
            }
        }

        if dst_win
            && !trimmed.contains("encoding=")
            && !has_binary_open_mode(trimmed)
            && encoding_hits < 6
        {
            let needs_utf8 = trimmed.contains("open(")
                || trimmed.contains(".read_text(")
                || trimmed.contains(".write_text(")
                || trimmed.contains("subprocess.run(")
                || trimmed.contains("subprocess.check_output(");
            if needs_utf8 {
                encoding_hits += 1;
                findings.push(CompatFinding {
                    severity: CompatSeverity::Yellow,
                    code: "missing_utf8_encoding".to_owned(),
                    path: rel_path.to_owned(),
                    line: Some(idx + 1),
                    detail: "Text I/O or subprocess call omits explicit `encoding=\"utf-8\"` (Windows may default to CP936/GBK)".to_owned(),
                    hint: Some("Pass `encoding=\"utf-8\"` explicitly and run with `PYTHONUTF8=1`.".to_owned()),
                });
            }
        }
    }
}

fn has_scannable_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| {
            SCANNABLE_EXTENSIONS
                .iter()
                .any(|allowed| ext.eq_ignore_ascii_case(allowed))
        })
}

fn collect_static_scan_files(
    source_cwd: &Path,
    manifest: &ZeroSecretManifest,
    ignore_patterns: &[String],
    seen: &mut BTreeSet<PathBuf>,
    out: &mut Vec<(String, PathBuf)>,
) {
    for raw in &manifest.carry_paths {
        if out.len() >= MAX_STATIC_SCAN_FILES {
            break;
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
        let full = source_cwd.join(&rel);
        let Ok(meta) = fs::symlink_metadata(&full) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_file() {
            if has_scannable_extension(&full) && seen.insert(full.clone()) {
                out.push((rel, full));
            }
        } else if meta.is_dir() {
            walk_scan_dir(source_cwd, &full, ignore_patterns, seen, out, 0);
        }
    }
}

fn walk_scan_dir(
    root: &Path,
    dir: &Path,
    ignore_patterns: &[String],
    seen: &mut BTreeSet<PathBuf>,
    out: &mut Vec<(String, PathBuf)>,
    depth: usize,
) {
    if depth > 6 || out.len() >= MAX_STATIC_SCAN_FILES {
        return;
    }
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
    paths.sort();
    for p in paths {
        if out.len() >= MAX_STATIC_SCAN_FILES {
            break;
        }
        let Ok(rel_buf) = p.strip_prefix(root) else {
            continue;
        };
        let rel = rel_buf.to_string_lossy().replace('\\', "/");
        if is_ignored_path(&rel, ignore_patterns) {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&p) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            walk_scan_dir(root, &p, ignore_patterns, seen, out, depth + 1);
        } else if meta.is_file() && has_scannable_extension(&p) && seen.insert(p.clone()) {
            out.push((rel, p));
        }
    }
}

fn scan_single_file(
    rel_label: &str,
    path: &Path,
    source_os: &str,
    target_os: &str,
    findings: &mut Vec<CompatFinding>,
) {
    let Ok(meta) = fs::metadata(path) else {
        return;
    };
    if meta.len() > MAX_STATIC_SCAN_FILE_BYTES {
        return;
    }
    let Ok(bytes) = fs::read(path) else {
        return;
    };
    let Ok(text) = std::str::from_utf8(&bytes) else {
        findings.push(CompatFinding {
            severity: CompatSeverity::Red,
            code: "invalid_utf8_source".to_owned(),
            path: rel_label.to_owned(),
            line: None,
            detail: "File is not valid UTF-8".to_owned(),
            hint: Some("Re-encode file as UTF-8 without BOM/legacy codepage.".to_owned()),
        });
        return;
    };
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    if ext == "py" {
        scan_python_source(rel_label, text, target_os, findings);
    } else if ext == "sh" && is_windows_os(target_os) {
        findings.push(CompatFinding {
            severity: CompatSeverity::Yellow,
            code: "shell_script_on_windows".to_owned(),
            path: rel_label.to_owned(),
            line: None,
            detail:
                "Shell script (`.sh`) requires Git Bash/WSL or a Python/PowerShell port on Windows"
                    .to_owned(),
            hint: Some(
                "Verify `bash` or `sh` is on target PATH or port to cross-platform Python."
                    .to_owned(),
            ),
        });
    }
    scan_hardcoded_paths(rel_label, text, source_os, target_os, findings);
}

/// Pure static cross-OS compatibility & engine input-budget preflight check.
pub fn evaluate_cross_os_preflight(input: &CrossOsPreflightInput<'_>) -> CrossOsCompatReport {
    let is_cross_os = !input.source_os.eq_ignore_ascii_case(input.target_os);
    let mut findings = Vec::new();
    let mut path_mapping_table = Vec::new();

    if is_cross_os {
        let src_vars = build_local_path_vars(input.source_cwd);
        path_mapping_table.push(PathMappingEntry {
            variable: "${WORKSPACE_ROOT}".to_owned(),
            source_example: input.source_cwd.to_string_lossy().into_owned(),
            target_example: format_example_path(input.target_cwd, input.target_os),
        });
        if let Some(home) = src_vars.get("HOME") {
            let tgt_ex = if is_windows_os(input.target_os) {
                r"C:\Users\<user>".to_owned()
            } else {
                "/Users/<user> (or /home/<user>)".to_owned()
            };
            path_mapping_table.push(PathMappingEntry {
                variable: "${HOME}".to_owned(),
                source_example: home.clone(),
                target_example: tgt_ex,
            });
        }
        if let Some(bb_home) = src_vars.get("BATONBIRD_HOME") {
            let tgt_ex = if is_windows_os(input.target_os) {
                r"%USERPROFILE%\.batonbird (or BATONBIRD_HOME)".to_owned()
            } else {
                "${HOME}/.local/share/batonbird".to_owned()
            };
            path_mapping_table.push(PathMappingEntry {
                variable: "${BATONBIRD_HOME}".to_owned(),
                source_example: bb_home.clone(),
                target_example: tgt_ex,
            });
        }
    }

    let encoding_advisory = if is_cross_os && is_windows_os(input.target_os) {
        Some(
            "Windows consoles may default to GBK/CP936; set PYTHONUTF8=1 / PYTHONIOENCODING=utf-8 and pass encoding=\"utf-8\" explicitly in file and subprocess calls."
                .to_owned(),
        )
    } else {
        None
    };

    let effective_limit =
        effective_engine_input_limit(input.target_engine, input.target_model, input.manifest);
    let (budget_sev, budget_detail) = if input.estimated_hydration_tokens > effective_limit {
        findings.push(CompatFinding {
            severity: CompatSeverity::Red,
            code: "engine_input_limit_exceeded".to_owned(),
            path: "canonical_ir_hydration".to_owned(),
            line: None,
            detail: format!(
                "Estimated hydration (~{} tokens) exceeds target `{}` limit ({} tokens)",
                input.estimated_hydration_tokens,
                input.target_engine.as_str(),
                effective_limit
            ),
            hint: Some(
                "Lower `max_hydration_tokens` or trim oversized SOP/brief text before cutover."
                    .to_owned(),
            ),
        });
        (
            "red".to_owned(),
            format!(
                "Hydration ~{} > limit {} tokens (blocked)",
                input.estimated_hydration_tokens, effective_limit
            ),
        )
    } else if input
        .source_context_tokens
        .is_some_and(|s| s > effective_limit)
        || input.estimated_hydration_tokens.saturating_mul(100)
            >= effective_limit.saturating_mul(80)
    {
        let src_note = input
            .source_context_tokens
            .map(|s| format!("Source raw context (~{s} tokens) exceeds target limit ({effective_limit} tokens); "))
            .unwrap_or_default();
        findings.push(CompatFinding {
            severity: CompatSeverity::Yellow,
            code: "source_context_exceeds_target_limit".to_owned(),
            path: "context_window".to_owned(),
            line: None,
            detail: format!(
                "{src_note}target `{}` relies on bounded 3-tier Canonical IR hydration (~{} tokens).",
                input.target_engine.as_str(),
                input.estimated_hydration_tokens
            ),
            hint: Some(
                "Keep cold evidence searchable via `batonbird ir search` instead of replaying raw transcripts."
                    .to_owned(),
            ),
        });
        (
            "yellow".to_owned(),
            format!(
                "Source context exceeds target limit {}; Canonical IR hydration (~{} tokens) fits.",
                effective_limit, input.estimated_hydration_tokens
            ),
        )
    } else {
        (
            "ok".to_owned(),
            format!(
                "Hydration ~{} / {} tokens",
                input.estimated_hydration_tokens, effective_limit
            ),
        )
    };

    let engine_input_budget = EngineInputBudget {
        target_engine: input.target_engine.as_str().to_owned(),
        target_model: input.target_model.map(str::to_owned),
        target_max_input_tokens: effective_limit,
        source_context_tokens: input.source_context_tokens,
        estimated_hydration_tokens: input.estimated_hydration_tokens,
        severity: budget_sev,
        detail: budget_detail,
    };

    if is_cross_os || !input.manifest.scripts.is_empty() {
        let src_vars = build_local_path_vars(input.source_cwd);
        let mut seen = BTreeSet::new();
        let mut to_scan = Vec::new();
        for sp in &input.manifest.scripts {
            let mapped = map_path_for_target_os(
                &sp.path,
                input.source_os,
                crate::platform::paths::host_os_name(),
                &src_vars,
            );
            let resolved = if Path::new(&mapped).is_absolute() {
                PathBuf::from(&mapped)
            } else {
                input.source_cwd.join(&mapped)
            };
            if !resolved.is_file() {
                findings.push(CompatFinding {
                    severity: CompatSeverity::Red,
                    code: "script_missing_on_source".to_owned(),
                    path: sp.path.clone(),
                    line: None,
                    detail: "Declared script does not exist on source host".to_owned(),
                    hint: Some("Fix `scripts[].path` in `.batonbird/teleport.json`.".to_owned()),
                });
                continue;
            }
            if is_cross_os && seen.insert(resolved.clone()) {
                to_scan.push((sp.path.clone(), resolved));
            }
        }
        if is_cross_os {
            let ignore = load_teleport_ignore(input.source_cwd);
            collect_static_scan_files(
                input.source_cwd,
                input.manifest,
                &ignore,
                &mut seen,
                &mut to_scan,
            );
            for (rel, full) in to_scan {
                scan_single_file(&rel, &full, input.source_os, input.target_os, &mut findings);
            }
            if let Some(sys_p) = input.system_prompt_file
                && let Ok(txt) = fs::read_to_string(sys_p)
            {
                scan_hardcoded_paths(
                    "system_prompt_file",
                    &txt,
                    input.source_os,
                    input.target_os,
                    &mut findings,
                );
            }
            if let Some(brief) = input.initial_brief {
                scan_hardcoded_paths(
                    "initial_brief",
                    brief,
                    input.source_os,
                    input.target_os,
                    &mut findings,
                );
            }
        }
    }

    CrossOsCompatReport {
        is_cross_os,
        source_os: input.source_os.to_owned(),
        target_os: input.target_os.to_owned(),
        path_mapping_table,
        encoding_advisory,
        engine_input_budget,
        findings,
    }
}

struct BoundedCmdOutput {
    exit_code: Option<i32>,
    timed_out: bool,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

fn run_command_bounded(
    exe: &Path,
    args: &[String],
    envs: &[(&str, &str)],
    timeout: Duration,
    max_output_bytes: usize,
) -> std::result::Result<BoundedCmdOutput, String> {
    let mut cmd = Command::new(exe);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().map_err(|e| format!("spawn_failed: {e}"))?;
    let mut stdout_pipe = child.stdout.take();
    let mut stderr_pipe = child.stderr.take();
    let cap = max_output_bytes as u64;
    let out_handle = thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(ref mut r) = stdout_pipe {
            let _ = r.take(cap).read_to_end(&mut buf);
        }
        buf
    });
    let err_handle = thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(ref mut r) = stderr_pipe {
            let _ = r.take(cap).read_to_end(&mut buf);
        }
        buf
    });

    let deadline = Instant::now() + timeout;
    let mut timed_out = false;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };
    let stdout = out_handle.join().unwrap_or_default();
    let stderr = err_handle.join().unwrap_or_default();
    Ok(BoundedCmdOutput {
        exit_code: status.and_then(|s| s.code()),
        timed_out,
        stdout,
        stderr,
    })
}

fn infer_script_kind(spec: &TeleportScriptSpec, path: &Path) -> Option<&'static str> {
    if let Some(ref k) = spec.kind {
        return match k.trim() {
            "python" => Some("python"),
            "node" => Some("node"),
            "shell" => Some("shell"),
            _ => None,
        };
    }
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("py") => Some("python"),
        Some("js" | "mjs" | "cjs") => Some("node"),
        Some("sh") => Some("shell"),
        _ => None,
    }
}

fn clip_diag(raw: &str, max_chars: usize) -> String {
    let single = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut iter = single.chars();
    let kept: String = iter.by_ref().take(max_chars).collect();
    if iter.next().is_some() {
        format!("{kept}...")
    } else {
        kept
    }
}

fn probe_single_script(
    label: &str,
    path: &Path,
    kind: &str,
    check_mode: &str,
    dry_run_args: &[String],
) -> VerifyCheckItem {
    let fail = |detail: String| VerifyCheckItem {
        tier: 4,
        name: format!("script_smoke:{label}"),
        ok: false,
        detail,
    };
    if !path.is_file() {
        return fail("script path missing on target".to_owned());
    }
    let Ok(bytes) = fs::read(path) else {
        return fail("script unreadable on target".to_owned());
    };
    if std::str::from_utf8(&bytes).is_err() {
        return fail("script encoding error: invalid UTF-8".to_owned());
    }
    let path_str = path.to_string_lossy().into_owned();
    let utf8_envs = [
        ("PYTHONUTF8", "1"),
        ("PYTHONIOENCODING", "utf-8"),
        ("PYTHONDONTWRITEBYTECODE", "1"),
    ];

    match kind {
        "python" => {
            let Some(py) = crate::platform::paths::find_tool_in_path("python3")
                .or_else(|| crate::platform::paths::find_tool_in_path("python"))
            else {
                return fail("python interpreter missing on target".to_owned());
            };
            let probe_args = vec![
                "-B".to_owned(),
                "-c".to_owned(),
                PY_ZERO_WRITE_PROBE.to_owned(),
                path_str.clone(),
            ];
            let res = match run_command_bounded(
                &py,
                &probe_args,
                &utf8_envs,
                SCRIPT_SMOKE_TIMEOUT,
                SCRIPT_SMOKE_MAX_OUTPUT_BYTES,
            ) {
                Ok(r) => r,
                Err(e) => return fail(e),
            };
            if res.timed_out {
                return fail("python probe timed out".to_owned());
            }
            if std::str::from_utf8(&res.stdout).is_err()
                || std::str::from_utf8(&res.stderr).is_err()
            {
                return fail("utf8_decode_error: non-UTF-8 python probe output".to_owned());
            }
            if res.exit_code != Some(0) {
                let err_txt = String::from_utf8_lossy(&res.stderr);
                return fail(clip_diag(&err_txt, 220));
            }
            if check_mode == "dry_run" && !dry_run_args.is_empty() {
                let mut args = vec!["-B".to_owned(), path_str];
                args.extend(dry_run_args.iter().cloned());
                let dr = match run_command_bounded(
                    &py,
                    &args,
                    &utf8_envs,
                    SCRIPT_SMOKE_TIMEOUT,
                    SCRIPT_SMOKE_MAX_OUTPUT_BYTES,
                ) {
                    Ok(r) => r,
                    Err(e) => return fail(e),
                };
                if dr.timed_out {
                    return fail("python dry-run timed out".to_owned());
                }
                if std::str::from_utf8(&dr.stdout).is_err()
                    || std::str::from_utf8(&dr.stderr).is_err()
                {
                    return fail("utf8_decode_error: non-UTF-8 dry-run output".to_owned());
                }
                if dr.exit_code != Some(0) {
                    let err_txt = String::from_utf8_lossy(&dr.stderr);
                    return fail(format!(
                        "dry-run exit {:?}: {}",
                        dr.exit_code,
                        clip_diag(&err_txt, 180)
                    ));
                }
            }
            VerifyCheckItem {
                tier: 4,
                name: format!("script_smoke:{label}"),
                ok: true,
                detail: format!("python {check_mode} passed (UTF-8 verified)"),
            }
        }
        "node" => {
            let Some(node) = crate::platform::paths::find_tool_in_path("node") else {
                return fail("node interpreter missing on target".to_owned());
            };
            let check_args = vec!["--check".to_owned(), path_str.clone()];
            let res = match run_command_bounded(
                &node,
                &check_args,
                &[],
                SCRIPT_SMOKE_TIMEOUT,
                SCRIPT_SMOKE_MAX_OUTPUT_BYTES,
            ) {
                Ok(r) => r,
                Err(e) => return fail(e),
            };
            if res.timed_out {
                return fail("node --check timed out".to_owned());
            }
            if std::str::from_utf8(&res.stdout).is_err()
                || std::str::from_utf8(&res.stderr).is_err()
            {
                return fail("utf8_decode_error: non-UTF-8 node output".to_owned());
            }
            if res.exit_code != Some(0) {
                let err_txt = String::from_utf8_lossy(&res.stderr);
                return fail(clip_diag(&err_txt, 220));
            }
            if check_mode == "dry_run" && !dry_run_args.is_empty() {
                let mut args = vec![path_str];
                args.extend(dry_run_args.iter().cloned());
                let dr = match run_command_bounded(
                    &node,
                    &args,
                    &[],
                    SCRIPT_SMOKE_TIMEOUT,
                    SCRIPT_SMOKE_MAX_OUTPUT_BYTES,
                ) {
                    Ok(r) => r,
                    Err(e) => return fail(e),
                };
                if dr.timed_out {
                    return fail("node dry-run timed out".to_owned());
                }
                if std::str::from_utf8(&dr.stdout).is_err()
                    || std::str::from_utf8(&dr.stderr).is_err()
                {
                    return fail("utf8_decode_error: non-UTF-8 dry-run output".to_owned());
                }
                if dr.exit_code != Some(0) {
                    let err_txt = String::from_utf8_lossy(&dr.stderr);
                    return fail(format!(
                        "dry-run exit {:?}: {}",
                        dr.exit_code,
                        clip_diag(&err_txt, 180)
                    ));
                }
            }
            VerifyCheckItem {
                tier: 4,
                name: format!("script_smoke:{label}"),
                ok: true,
                detail: format!("node {check_mode} passed (UTF-8 verified)"),
            }
        }
        "shell" => {
            let Some(sh) = crate::platform::paths::find_tool_in_path("bash")
                .or_else(|| crate::platform::paths::find_tool_in_path("sh"))
            else {
                return fail("shell interpreter missing on target".to_owned());
            };
            let check_args = vec!["-n".to_owned(), path_str.clone()];
            let res = match run_command_bounded(
                &sh,
                &check_args,
                &[],
                SCRIPT_SMOKE_TIMEOUT,
                SCRIPT_SMOKE_MAX_OUTPUT_BYTES,
            ) {
                Ok(r) => r,
                Err(e) => return fail(e),
            };
            if res.timed_out {
                return fail("shell syntax check timed out".to_owned());
            }
            if std::str::from_utf8(&res.stdout).is_err()
                || std::str::from_utf8(&res.stderr).is_err()
            {
                return fail("utf8_decode_error: non-UTF-8 shell output".to_owned());
            }
            if res.exit_code != Some(0) {
                let err_txt = String::from_utf8_lossy(&res.stderr);
                return fail(clip_diag(&err_txt, 220));
            }
            if check_mode == "dry_run" && !dry_run_args.is_empty() {
                let mut args = vec![path_str];
                args.extend(dry_run_args.iter().cloned());
                let dr = match run_command_bounded(
                    &sh,
                    &args,
                    &[],
                    SCRIPT_SMOKE_TIMEOUT,
                    SCRIPT_SMOKE_MAX_OUTPUT_BYTES,
                ) {
                    Ok(r) => r,
                    Err(e) => return fail(e),
                };
                if dr.timed_out {
                    return fail("shell dry-run timed out".to_owned());
                }
                if std::str::from_utf8(&dr.stdout).is_err()
                    || std::str::from_utf8(&dr.stderr).is_err()
                {
                    return fail("utf8_decode_error: non-UTF-8 dry-run output".to_owned());
                }
                if dr.exit_code != Some(0) {
                    let err_txt = String::from_utf8_lossy(&dr.stderr);
                    return fail(format!(
                        "dry-run exit {:?}: {}",
                        dr.exit_code,
                        clip_diag(&err_txt, 180)
                    ));
                }
            }
            VerifyCheckItem {
                tier: 4,
                name: format!("script_smoke:{label}"),
                ok: true,
                detail: format!("shell {check_mode} passed (UTF-8 verified)"),
            }
        }
        other => fail(format!("unsupported script kind `{other}`")),
    }
}

/// Gate 4 target-OS zero-write script/syntax/import/UTF-8 smoke verification.
pub fn run_script_smoke_checks(
    workspace_root: &Path,
    manifest: &ZeroSecretManifest,
    expected_asset_hashes: &[(String, String)],
) -> Vec<VerifyCheckItem> {
    let mut items = Vec::new();
    let mut seen_paths = BTreeSet::new();
    let vars = build_local_path_vars(workspace_root);
    let host_os = crate::platform::paths::host_os_name();

    for spec in &manifest.scripts {
        let mapped = map_path_for_target_os(&spec.path, "unix", host_os, &vars);
        let full = if Path::new(&mapped).is_absolute() {
            PathBuf::from(&mapped)
        } else {
            workspace_root.join(&mapped)
        };
        seen_paths.insert(full.clone());
        let Some(kind) = infer_script_kind(spec, &full) else {
            items.push(VerifyCheckItem {
                tier: 4,
                name: format!("script_smoke:{}", spec.path),
                ok: false,
                detail: "cannot infer script kind; set scripts[].kind".to_owned(),
            });
            continue;
        };
        let mode = spec
            .check_mode
            .as_deref()
            .map(str::trim)
            .unwrap_or(if kind == "python" {
                "syntax_and_import"
            } else {
                "syntax_only"
            });
        items.push(probe_single_script(
            &spec.path,
            &full,
            kind,
            mode,
            &spec.dry_run_args,
        ));
    }

    for (rel, _) in expected_asset_hashes {
        let full = workspace_root.join(rel);
        if seen_paths.contains(&full) {
            continue;
        }
        let dummy = TeleportScriptSpec {
            path: rel.clone(),
            ..Default::default()
        };
        let Some(kind) = infer_script_kind(&dummy, &full) else {
            continue;
        };
        let mode = if kind == "python" {
            "syntax_and_import"
        } else {
            "syntax_only"
        };
        seen_paths.insert(full.clone());
        items.push(probe_single_script(rel, &full, kind, mode, &[]));
    }

    items
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-tp-compat-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn cross_os_preflight_detects_posix_imports_paths_encoding_and_engine_budget() {
        let dir = temp_dir("preflight");
        fs::create_dir_all(dir.join("scripts")).unwrap();
        fs::write(
            dir.join("scripts/bad.py"),
            "import fcntl\ntry:\n    import termios\nexcept ImportError:\n    pass\nwith open('/Users/demo/in.txt') as f:\n    data = f.read()\n# /Volumes/Archive/note\n",
        )
        .unwrap();
        let manifest = ZeroSecretManifest {
            carry_paths: vec!["scripts/bad.py".to_owned()],
            scripts: vec![TeleportScriptSpec {
                path: "scripts/bad.py".to_owned(),
                ..Default::default()
            }],
            max_hydration_tokens: Some(40_000),
            ..Default::default()
        };
        let report = evaluate_cross_os_preflight(&CrossOsPreflightInput {
            source_os: "macos",
            target_os: "windows",
            source_cwd: &dir,
            target_cwd: r"D:\work\assistant",
            manifest: &manifest,
            target_engine: ActiveEngine::Agy,
            target_model: None,
            source_context_tokens: Some(1_660_000),
            estimated_hydration_tokens: 50_000,
            system_prompt_file: None,
            initial_brief: Some("Reads /Volumes/Data/report.md"),
        });
        assert!(report.is_cross_os);
        assert!(report.encoding_advisory.is_some());
        assert!(!report.path_mapping_table.is_empty());
        assert_eq!(report.engine_input_budget.severity, "red");
        let codes: Vec<&str> = report.findings.iter().map(|f| f.code.as_str()).collect();
        assert!(codes.contains(&"posix_only_import"));
        assert!(codes.contains(&"posix_only_import_guarded"));
        assert!(codes.contains(&"hardcoded_source_path"));
        assert!(codes.contains(&"missing_utf8_encoding"));
        assert!(codes.contains(&"engine_input_limit_exceeded"));
        let blockers = report.blocker_messages();
        assert!(blockers.iter().any(|b| b.contains("posix_only_import")));
        assert!(
            blockers
                .iter()
                .any(|b| b.contains("engine_input_limit_exceeded"))
        );

        // Source 1.66M > 1M target AGY window warns yellow when hydration itself fits.
        let warn_manifest = ZeroSecretManifest {
            carry_paths: Vec::new(),
            scripts: Vec::new(),
            ..Default::default()
        };
        let warn_rep = evaluate_cross_os_preflight(&CrossOsPreflightInput {
            source_os: "macos",
            target_os: "windows",
            source_cwd: &dir,
            target_cwd: r"D:\work\assistant",
            manifest: &warn_manifest,
            target_engine: ActiveEngine::Agy,
            target_model: None,
            source_context_tokens: Some(1_660_000),
            estimated_hydration_tokens: 12_000,
            system_prompt_file: None,
            initial_brief: None,
        });
        assert_eq!(warn_rep.engine_input_budget.severity, "yellow");
        assert!(warn_rep.blocker_messages().is_empty());

        // Reverse direction: windows -> macos flags top-level `import msvcrt` (red) and `D:\work\foo` (yellow).
        fs::write(
            dir.join("scripts/win.py"),
            "import msvcrt\np = r'D:\\work\\foo'\n",
        )
        .unwrap();
        let rev_manifest = ZeroSecretManifest {
            scripts: vec![TeleportScriptSpec {
                path: "scripts/win.py".to_owned(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let rev = evaluate_cross_os_preflight(&CrossOsPreflightInput {
            source_os: "windows",
            target_os: "macos",
            source_cwd: &dir,
            target_cwd: "/tmp/assistant",
            manifest: &rev_manifest,
            target_engine: ActiveEngine::Codex,
            target_model: Some("gpt-5.4"),
            source_context_tokens: None,
            estimated_hydration_tokens: 10_000,
            system_prompt_file: None,
            initial_brief: None,
        });
        assert!(
            rev.findings
                .iter()
                .any(|f| f.code == "windows_only_import" && f.severity == CompatSeverity::Red)
        );
        assert!(
            rev.findings
                .iter()
                .any(|f| f.code == "hardcoded_source_path" && f.severity == CompatSeverity::Yellow)
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn gate4_real_python_smoke_blocks_missing_module_bad_utf8_and_dry_run_failures() {
        let has_py = crate::platform::paths::find_tool_in_path("python3").is_some()
            || crate::platform::paths::find_tool_in_path("python").is_some();
        assert!(
            has_py,
            "python3/python must exist on CI runner for Gate 4 smoke tests"
        );

        let dir = temp_dir("gate4-py");
        fs::write(dir.join("ok.py"), "import json, os\nprint('ok')\n").unwrap();
        fs::write(dir.join("bad_mod.py"), "import __bb_nonexistent_mod__\n").unwrap();
        fs::write(
            dir.join("guarded.py"),
            "try:\n    import __bb_nonexistent_mod__\nexcept ImportError:\n    pass\n",
        )
        .unwrap();
        fs::write(dir.join("bad_utf8.py"), [0xff, 0xfe, 0xfd]).unwrap();
        fs::write(
            dir.join("dry_ok.py"),
            "import sys\nif '--dry-run' in sys.argv:\n    print('UTF-8 中文正常')\n    sys.exit(0)\nsys.exit(1)\n",
        )
        .unwrap();
        fs::write(
            dir.join("dry_fail.py"),
            "import sys\nsys.stderr.write('boom\\n')\nsys.exit(3)\n",
        )
        .unwrap();
        fs::write(
            dir.join("dry_bad_utf8.py"),
            "import sys\nsys.stdout.buffer.write(b'\\xff\\xfe')\n",
        )
        .unwrap();

        let manifest = ZeroSecretManifest {
            scripts: vec![
                TeleportScriptSpec {
                    path: "ok.py".to_owned(),
                    ..Default::default()
                },
                TeleportScriptSpec {
                    path: "bad_mod.py".to_owned(),
                    ..Default::default()
                },
                TeleportScriptSpec {
                    path: "guarded.py".to_owned(),
                    ..Default::default()
                },
                TeleportScriptSpec {
                    path: "bad_utf8.py".to_owned(),
                    ..Default::default()
                },
                TeleportScriptSpec {
                    path: "missing.py".to_owned(),
                    ..Default::default()
                },
                TeleportScriptSpec {
                    path: "dry_ok.py".to_owned(),
                    check_mode: Some("dry_run".to_owned()),
                    dry_run_args: vec!["--dry-run".to_owned()],
                    ..Default::default()
                },
                TeleportScriptSpec {
                    path: "dry_fail.py".to_owned(),
                    check_mode: Some("dry_run".to_owned()),
                    dry_run_args: vec!["--dry-run".to_owned()],
                    ..Default::default()
                },
                TeleportScriptSpec {
                    path: "dry_bad_utf8.py".to_owned(),
                    check_mode: Some("dry_run".to_owned()),
                    dry_run_args: vec!["--dry-run".to_owned()],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let items = run_script_smoke_checks(&dir, &manifest, &[]);
        let find = |name: &str| {
            items
                .iter()
                .find(|i| i.name == format!("script_smoke:{name}"))
                .unwrap_or_else(|| panic!("missing check for {name}"))
        };
        assert!(find("ok.py").ok, "ok.py failed: {:?}", find("ok.py"));
        assert!(!find("bad_mod.py").ok);
        assert!(find("bad_mod.py").detail.contains("ModuleNotFoundError"));
        assert!(
            find("guarded.py").ok,
            "guarded.py false positive: {:?}",
            find("guarded.py")
        );
        assert!(!find("bad_utf8.py").ok);
        assert!(find("bad_utf8.py").detail.contains("UTF-8"));
        assert!(!find("missing.py").ok);
        assert!(
            find("dry_ok.py").ok,
            "dry_ok.py failed: {:?}",
            find("dry_ok.py")
        );
        assert!(!find("dry_fail.py").ok);
        assert!(!find("dry_bad_utf8.py").ok);
        assert!(
            find("dry_bad_utf8.py").detail.contains("utf8_decode_error"),
            "{:?}",
            find("dry_bad_utf8.py")
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
