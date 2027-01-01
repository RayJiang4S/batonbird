//! Guided starter initialization (`batonbird init`).
//!
//! Probes local engine CLIs and macOS helpers, writes a safe `0600` starter
//! `daemon.json` template (never overwriting an existing file unless `--force`
//! is passed), and prints a concise 5-step onboarding checklist.
use crate::lane_runtime::{Result, ensure_private_dir};
use serde::Serialize;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitOptions {
    pub output: Option<PathBuf>,
    pub check_env: bool,
    pub force: bool,
    pub json: bool,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct EnvCheckItem {
    pub name: &'static str,
    pub found: bool,
    pub path: Option<String>,
    pub required: bool,
    pub note: &'static str,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct EnvReport {
    pub items: Vec<EnvCheckItem>,
    pub recommended_engine: &'static str,
}

pub fn parse_init_args(args: &[String]) -> Result<InitOptions> {
    let mut output = None;
    let mut check_env = false;
    let mut force = false;
    let mut json = false;
    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--output" | "-o" => {
                i += 1;
                let val = args.get(i).ok_or("bad_arg")?;
                if val.trim().is_empty() {
                    return Err("bad_arg");
                }
                output = Some(PathBuf::from(val));
            }
            "--check-env" => check_env = true,
            "--force" => force = true,
            "--json" => json = true,
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok(InitOptions {
        output,
        check_env,
        force,
        json,
    })
}

fn find_in_path(bin: &str) -> Option<PathBuf> {
    let paths = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&paths) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn find_binary(bin: &str, extra_candidates: &[PathBuf]) -> Option<PathBuf> {
    for candidate in extra_candidates {
        if candidate.is_file() {
            return Some(candidate.clone());
        }
    }
    find_in_path(bin)
}

pub fn detect_environment() -> EnvReport {
    let agy_path = crate::platform::paths::find_agy_binary();
    let codex_path = crate::platform::paths::find_codex_binary();
    let grok_path = crate::platform::paths::find_grok_binary();
    let security_path = if cfg!(target_os = "macos") {
        find_binary("security", &[PathBuf::from("/usr/bin/security")])
    } else {
        None
    };
    let launchctl_path = if cfg!(target_os = "macos") {
        find_binary("launchctl", &[PathBuf::from("/bin/launchctl")])
    } else {
        None
    };

    let recommended_engine = if agy_path.is_some() {
        "agy"
    } else if codex_path.is_some() {
        "codex"
    } else {
        "desktop_pull"
    };

    let items = vec![
        EnvCheckItem {
            name: "agy",
            found: agy_path.is_some(),
            path: agy_path.map(|p| p.display().to_string()),
            required: false,
            note: "Antigravity headless CLI & quota probe",
        },
        EnvCheckItem {
            name: "codex",
            found: codex_path.is_some(),
            path: codex_path.map(|p| p.display().to_string()),
            required: false,
            note: "OpenAI Codex CLI (`codex exec --json`)",
        },
        EnvCheckItem {
            name: "grok",
            found: grok_path.is_some(),
            path: grok_path.map(|p| p.display().to_string()),
            required: false,
            note: "Grok Build CLI (`grok -p --output-format stream-json`)",
        },
        EnvCheckItem {
            name: "security",
            found: security_path.is_some(),
            path: security_path.map(|p| p.display().to_string()),
            required: cfg!(target_os = "macos"),
            note: "macOS Keychain credential store",
        },
        EnvCheckItem {
            name: "launchctl",
            found: launchctl_path.is_some(),
            path: launchctl_path.map(|p| p.display().to_string()),
            required: false,
            note: "macOS LaunchAgent background supervision",
        },
    ];

    EnvReport {
        items,
        recommended_engine,
    }
}

pub fn default_config_path() -> Result<PathBuf> {
    crate::platform::paths::default_config_path()
}

pub fn build_starter_config(home: &Path, env: &EnvReport) -> Value {
    let state_dir = home.join(".local/state/batonbird");
    let desktop_socket = state_dir.join("desktop.sock");
    let workspace_dir = home.join(".local/share/batonbird/workspaces/assistant");
    let agy_exe = env
        .items
        .iter()
        .find(|i| i.name == "agy")
        .and_then(|i| i.path.as_deref())
        .unwrap_or("agy");
    let codex_exe = env
        .items
        .iter()
        .find(|i| i.name == "codex")
        .and_then(|i| i.path.as_deref())
        .unwrap_or("codex");

    let runtime = match env.recommended_engine {
        "agy" => json!({
            "kind": "agy",
            "cwd": workspace_dir,
            "executable": agy_exe,
            "conversation": "11111111-2222-3333-4444-555555555555",
            "profile": 100000000000000201u64,
            "worker": 100000000000000202u64,
            "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
        }),
        "codex" => json!({
            "kind": "codex",
            "cwd": workspace_dir,
            "executable": codex_exe,
            "conversation": "11111111-2222-3333-4444-555555555555",
            "model": "gpt-5.4",
            "effort": "high",
            "fast": false
        }),
        _ => json!({
            "kind": "desktop_pull",
            "queue_dir": state_dir.join("queues/assistant"),
            "conversation": "11111111-2222-3333-4444-555555555555",
            "workspace_root": workspace_dir
        }),
    };

    json!({
        "version": 1,
        "locale": "auto",
        "guild": 100000000000000001u64,
        "owner": 100000000000000002u64,
        "state_dir": state_dir,
        "desktop_socket": desktop_socket,
        "bots": [
            {
                "actor_key": "assistant",
                "display_name": "BatonBird Assistant",
                "bot": 100000000000000011u64,
                "keychain_service": "batonbird",
                "keychain_account": "assistant"
            }
        ],
        "routes": [
            {
                "lane_key": "assistant-solo",
                "channel": 100000000000000101u64,
                "bot_actor": "assistant",
                "trust_domain": "personal",
                "surface": { "kind": "private_solo" },
                "runtime": runtime
            }
        ]
    })
}

fn write_private_json(path: &Path, value: &Value) -> Result<()> {
    let parent = path.parent().ok_or("init_bad_output")?;
    ensure_private_dir(parent)?;
    let bytes = serde_json::to_vec_pretty(value).map_err(|_| "init_encode")?;
    let mut buf = bytes;
    buf.push(b'\n');
    crate::platform::fs::write_private_file_atomic(path, &buf).map_err(|_| "init_write")
}

fn five_step_guide(config_path: &Path) -> Vec<String> {
    let cfg = config_path.display();
    vec![
        "1. Discord Developer Portal: create a Bot, enable **Message Content Intent**, and invite it to your private server.".to_owned(),
        if cfg!(windows) {
            "2. Store the Bot token in Windows Credential Manager (Generic Credential): target `batonbird:assistant` (password = bot token).".to_owned()
        } else {
            "2. Store the Bot token in macOS Keychain: `security add-generic-password -s batonbird -a assistant -w '<TOKEN>'`.".to_owned()
        },
        format!("3. Edit `{cfg}`: replace placeholder `guild`, `owner`, `bot`, `channel`, and `conversation` UUID/paths (optional `\"locale\"`: `\"auto\"`, `\"en\"`, or `\"zh-CN\"`)."),
        format!("4. Validate config & permissions: `batonbird --offline-check {cfg}` then `batonbird --check {cfg}`."),
        if cfg!(windows) {
            format!("5. Start the daemon: `batonbird --serve {cfg}` (optional Task Scheduler ONLOGON task in an interactive session >= 1), then test `/status`, `/quota`, and `/model` in Discord.")
        } else {
            format!("5. Start the daemon: `batonbird --serve {cfg}` (optional LaunchAgent: `~/Library/LaunchAgents/com.batonbird.daemon.plist`), then test `/status`, `/quota`, and `/model` in Discord.")
        },
    ]
}

fn optional_recipes() -> Vec<String> {
    vec![
        "Reaction Hooks (zero-token emoji triggers + examples/hooks/apple-reminders.py): docs/recipes/reaction-hooks.md".to_owned(),
        "Voice Transcription & Image Metadata (Gemini/OpenAI/CLI STT): docs/recipes/voice-transcription.md".to_owned(),
        "Live Cockpit (zero-noise dashboard): docs/recipes/live-cockpit.md".to_owned(),
        "Scheduled Jobs (/jobs & delayed wakes): docs/recipes/scheduled-jobs.md".to_owned(),
        "Multi-Node Federation (SameOwner Reverse-WSS & CrossOwnerPeer): docs/recipes/multi-node-federation.md".to_owned(),
        "Trusted Human Delegates (@Bot co-operators): docs/recipes/trusted-delegates.md".to_owned(),
        "Assistant Teleport & Canonical IR (lossless cross-engine/cross-node migration): docs/recipes/teleport-and-ir.md".to_owned(),
        "External Voice & Text Ingress (loopback webhook + optional local media retention): docs/recipes/external-voice-ingress.md".to_owned(),
    ]
}

pub(crate) fn run_init(opts: &InitOptions) -> Result<Value> {
    let env = detect_environment();
    let home = crate::platform::paths::user_home_dir().unwrap_or_else(|| PathBuf::from("."));
    let target_path = match &opts.output {
        Some(p) => p.clone(),
        None => default_config_path()?,
    };

    let (written, skipped_existing) = if opts.check_env {
        (false, false)
    } else if target_path.exists() && !opts.force {
        (false, true)
    } else {
        let starter = build_starter_config(&home, &env);
        write_private_json(&target_path, &starter)?;
        (true, false)
    };

    let steps = five_step_guide(&target_path);
    let recipes = optional_recipes();
    Ok(json!({
        "ok": true,
        "check_env_only": opts.check_env,
        "config_path": target_path,
        "written": written,
        "skipped_existing": skipped_existing,
        "recommended_engine": env.recommended_engine,
        "environment": env.items,
        "launch_agent_template_path": home.join("Library/LaunchAgents/com.batonbird.daemon.plist"),
        "next_steps": steps,
        "optional_recipes": recipes,
    }))
}

pub fn format_init_human(resp: &Value) -> String {
    let mut lines = vec![
        "BatonBird · Guided Initialization".to_owned(),
        String::new(),
    ];
    lines.push("Environment Check:".to_owned());
    if let Some(items) = resp["environment"].as_array() {
        for it in items {
            let name = it["name"].as_str().unwrap_or("-");
            let found = it["found"].as_bool().unwrap_or(false);
            let icon = if found { "✅" } else { "⚪" };
            let where_str = it["path"].as_str().unwrap_or("not found");
            let note = it["note"].as_str().unwrap_or("");
            lines.push(format!("  {icon} {name:<10} {where_str}  ({note})"));
        }
    }
    let rec = resp["recommended_engine"]
        .as_str()
        .unwrap_or("desktop_pull");
    lines.push(format!("\nRecommended starter runtime: `{rec}`"));

    let cfg_path = resp["config_path"].as_str().unwrap_or("-");
    if resp["check_env_only"] == true {
        lines.push("Mode: `--check-env` (no files written).".to_owned());
    } else if resp["written"] == true {
        lines.push(format!("Starter config written (mode 0600): `{cfg_path}`"));
    } else if resp["skipped_existing"] == true {
        lines.push(format!(
            "Existing config preserved (pass `--force` to overwrite): `{cfg_path}`"
        ));
    }

    if let Some(plist) = resp["launch_agent_template_path"].as_str() {
        lines.push(format!(
            "Optional macOS LaunchAgent path: `{plist}` (use `batonbird-shim` if accessing `/Volumes/*`)"
        ));
    }
    lines.push("\n5-Step Quick Start:".to_owned());
    if let Some(steps) = resp["next_steps"].as_array() {
        for s in steps {
            if let Some(text) = s.as_str() {
                lines.push(format!("  {text}"));
            }
        }
    }
    if let Some(recipes) = resp["optional_recipes"].as_array()
        && !recipes.is_empty()
    {
        lines.push("\nOptional Recipes (configure later as needed):".to_owned());
        for r in recipes {
            if let Some(text) = r.as_str() {
                lines.push(format!("  - {text}"));
            }
        }
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::{DaemonConfig, ValidatedDaemon};
    use std::fs;

    #[test]
    fn init_arg_parser_handles_flags_and_rejects_unknown() {
        let a = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let opts = parse_init_args(&a(&[
            "init",
            "--output",
            "/tmp/bb.json",
            "--force",
            "--json",
        ]))
        .unwrap();
        assert_eq!(opts.output, Some(PathBuf::from("/tmp/bb.json")));
        assert!(opts.force);
        assert!(opts.json);
        assert!(!opts.check_env);

        let ce = parse_init_args(&a(&["init", "--check-env"])).unwrap();
        assert!(ce.check_env);
        assert_eq!(
            parse_init_args(&a(&["init", "--bogus"])).unwrap_err(),
            "unknown_flag"
        );
        assert_eq!(
            parse_init_args(&a(&["init", "--output"])).unwrap_err(),
            "bad_arg"
        );
    }

    #[test]
    fn init_generates_valid_0600_config_and_never_overwrites_without_force() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-init-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cfg_path = dir.join("nested/daemon.json");

        // --check-env writes nothing.
        let r_check = run_init(&InitOptions {
            output: Some(cfg_path.clone()),
            check_env: true,
            force: false,
            json: true,
        })
        .unwrap();
        assert_eq!(r_check["ok"], true);
        assert_eq!(r_check["written"], false);
        assert!(!cfg_path.exists());

        // First real run writes a valid 0600 daemon.json that compiles cleanly.
        let r_write = run_init(&InitOptions {
            output: Some(cfg_path.clone()),
            check_env: false,
            force: false,
            json: false,
        })
        .unwrap();
        assert_eq!(r_write["written"], true);
        assert_eq!(r_write["skipped_existing"], false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&cfg_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        let raw = fs::read(&cfg_path).unwrap();
        let parsed = DaemonConfig::from_json_bytes(&raw).unwrap();
        assert!(ValidatedDaemon::compile(parsed).is_ok());

        // Second run without --force preserves existing content.
        fs::write(&cfg_path, b"{\"sentinel\":true}\n").unwrap();
        let r_skip = run_init(&InitOptions {
            output: Some(cfg_path.clone()),
            check_env: false,
            force: false,
            json: false,
        })
        .unwrap();
        assert_eq!(r_skip["written"], false);
        assert_eq!(r_skip["skipped_existing"], true);
        assert_eq!(
            fs::read_to_string(&cfg_path).unwrap(),
            "{\"sentinel\":true}\n"
        );

        // With --force, overwrites with fresh starter config.
        let r_force = run_init(&InitOptions {
            output: Some(cfg_path.clone()),
            check_env: false,
            force: true,
            json: false,
        })
        .unwrap();
        assert_eq!(r_force["written"], true);
        let raw2 = fs::read(&cfg_path).unwrap();
        assert!(DaemonConfig::from_json_bytes(&raw2).is_ok());

        let human = format_init_human(&r_force);
        assert!(human.contains("5-Step Quick Start:"));
        assert!(human.contains("Message Content Intent"));
        assert!(human.contains("Optional Recipes"));
        assert!(human.contains("docs/recipes/reaction-hooks.md"));
        assert!(human.contains("docs/recipes/trusted-delegates.md"));
        assert!(human.contains("docs/recipes/teleport-and-ir.md"));
        assert!(human.contains("docs/recipes/external-voice-ingress.md"));
        assert_eq!(r_force["optional_recipes"].as_array().unwrap().len(), 8);

        let _ = fs::remove_dir_all(&dir);
    }
}
