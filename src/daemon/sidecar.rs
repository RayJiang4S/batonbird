//! Official Antigravity App Sidecar bridge for `desktop_push` delivery and
//! authoritative `GetConversation.runState` reporting.
//!
//! Security & compatibility invariants:
//! - Strictly validates `ANTIGRAVITY_LS_ADDRESS` is loopback-only (`localhost`,
//!   `127.0.0.1`, or `[::1]` with numeric port, no scheme/path/query/userinfo).
//! - Never logs `ANTIGRAVITY_CSRF_TOKEN`.
//! - Never passes `--as-user` to `agentapi send-message` for pushed Discord or
//!   peer-bus messages so `transcript.jsonl` stays `SYSTEM_MESSAGE` (`source: SYSTEM`)
//!   and never spoofs `USER_EXPLICIT` desktop typing.
//! - Exits cleanly (`Ok(())`) when `daemon_version` diverges from the sidecar
//!   binary's version so Antigravity App's `restart_policy: "always"` restarts
//!   the sidecar on the upgraded binary automatically.
use crate::{
    desktop_pull::{
        DesktopIpcRequest, DesktopQueueItem, SidecarConvState, SidecarWatchTarget,
        default_desktop_socket_path, ipc_call_with_timeout,
    },
    i18n::Locale,
    lane_runtime::{Result, ensure_private_dir},
};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const DEFAULT_SIDECAR_NAME: &str = "batonbird-bridge";
const DEFAULT_POLL_SECS: u64 = 20;
const DEFAULT_STATE_INTERVAL_SECS: u64 = 5;
const STATE_HTTP_TIMEOUT: Duration = Duration::from_secs(3);
const STATE_IPC_TIMEOUT: Duration = Duration::from_secs(3);
const AGENTAPI_TIMEOUT: Duration = Duration::from_secs(20);
const DISCONNECT_BACKOFF_STEPS_MS: [u64; 4] = [500, 1000, 2000, 5000];

pub(crate) const DISCORD_INBOUND_MARKER: &str = "[BATONBIRD_DISCORD_INBOUND";
pub(crate) const PUSH_NOTE_PREFIX_ZH: &str = "（推送说明：";
pub(crate) const PUSH_NOTE_PREFIX_EN: &str = "(Push note:";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SidecarCommand {
    Run {
        socket: PathBuf,
        poll_secs: u64,
        state_interval_secs: u64,
    },
    Install {
        name: String,
        socket: Option<PathBuf>,
        enable: bool,
        as_json: bool,
    },
    Status {
        socket: PathBuf,
        as_json: bool,
    },
}

fn is_valid_sidecar_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 48
        && !name.contains("..")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub(crate) fn parse_cli_sidecar_args(args: &[String]) -> Result<SidecarCommand> {
    let sub = args.get(1).map(String::as_str).ok_or("usage")?;
    match sub {
        "run" => {
            let mut socket = default_desktop_socket_path();
            let mut poll_secs = DEFAULT_POLL_SECS;
            let mut state_interval_secs = DEFAULT_STATE_INTERVAL_SECS;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    "--poll-secs" => {
                        i += 1;
                        poll_secs = args
                            .get(i)
                            .ok_or("bad_arg")?
                            .parse::<u64>()
                            .map_err(|_| "bad_arg")?;
                        if !(1..=60).contains(&poll_secs) {
                            return Err("bad_arg");
                        }
                    }
                    "--state-interval" => {
                        i += 1;
                        state_interval_secs = args
                            .get(i)
                            .ok_or("bad_arg")?
                            .parse::<u64>()
                            .map_err(|_| "bad_arg")?;
                        if !(2..=60).contains(&state_interval_secs) {
                            return Err("bad_arg");
                        }
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok(SidecarCommand::Run {
                socket,
                poll_secs,
                state_interval_secs,
            })
        }
        "install" => {
            let mut name = DEFAULT_SIDECAR_NAME.to_owned();
            let mut socket = None;
            let mut enable = false;
            let mut as_json = false;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--name" => {
                        i += 1;
                        name = args.get(i).ok_or("bad_arg")?.trim().to_owned();
                    }
                    "--socket" => {
                        i += 1;
                        socket = Some(PathBuf::from(args.get(i).ok_or("bad_arg")?));
                    }
                    "--enable" => enable = true,
                    "--json" => as_json = true,
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            if !is_valid_sidecar_name(&name) {
                return Err("bad_sidecar_name");
            }
            Ok(SidecarCommand::Install {
                name,
                socket,
                enable,
                as_json,
            })
        }
        "status" => {
            let mut socket = default_desktop_socket_path();
            let mut as_json = false;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    "--json" => as_json = true,
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok(SidecarCommand::Status { socket, as_json })
        }
        _ => Err("unknown_subcommand"),
    }
}

/// Strictly permit only loopback `host:port` endpoints (`localhost:<port>`,
/// `127.0.0.1:<port>`, or `[::1]:<port>`), rejecting schemes, paths, queries,
/// userinfo, and whitespace.
pub(crate) fn validate_loopback_ls_address(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.contains("://")
        || trimmed.contains('/')
        || trimmed.contains('?')
        || trimmed.contains('#')
        || trimmed.contains('@')
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    let (host, port_str) = if let Some(rest) = trimmed.strip_prefix("[::1]:") {
        ("[::1]", rest)
    } else if let Some((h, p)) = trimmed.rsplit_once(':') {
        (h, p)
    } else {
        return None;
    };
    if !matches!(host, "localhost" | "127.0.0.1" | "[::1]") {
        return None;
    }
    let port: u16 = port_str.parse().ok()?;
    if port == 0 {
        return None;
    }
    Some(format!("{host}:{port}"))
}

/// Format a queued desktop message for `agentapi send-message` (never `--as-user`).
/// Human Discord turns lead with `[BATONBIRD_DISCORD_INBOUND | ...]` so
/// `desktop_mirror` never echoes them back; one-way bus wakeups preserve their
/// original `[PEER_BUS | ...]` / `[LOCAL_NOTIFY | ...]` / `[FEDERATION | ...]`
/// line 1 intact for clean mirror parsing.
pub(crate) fn format_push_payload(item: &DesktopQueueItem, locale: Locale) -> (String, String) {
    if !item.one_way_wakeup {
        let header = format!(
            "{DISCORD_INBOUND_MARKER} | actor={} | channel={} | msg_id={} | from={}]",
            item.bot, item.channel, item.msg_id, item.sender_label
        );
        let note = match locale {
            Locale::ZhCn => format!(
                "（推送说明：请通过 `batonbird reply {} --reply-to {} --stdin` 回复；当前为 desktop_push 模式，处理完直接结束回合即可，无需执行 `batonbird wait`。）",
                item.bot, item.msg_id
            ),
            Locale::En => format!(
                "(Push note: reply via `batonbird reply {} --reply-to {} --stdin`; desktop_push mode needs no `batonbird wait` before ending the turn.)",
                item.bot, item.msg_id
            ),
        };
        return (
            "BatonBird Discord".to_owned(),
            format!("{header}\n{note}\n\n{}", item.prompt),
        );
    }
    let note = match locale {
        Locale::ZhCn => {
            "（推送说明：当前为 desktop_push 模式，处理完直接结束回合即可，无需执行 batonbird wait。）"
        }
        Locale::En => {
            "(Push note: desktop_push mode is active; finish your turn directly without running batonbird wait.)"
        }
    };
    (
        "BatonBird Peer".to_owned(),
        format!("{}\n\n{note}", item.prompt),
    )
}

pub(crate) fn fetch_conversation_state(
    ls_addr: &str,
    csrf_token: &str,
    target: &SidecarWatchTarget,
) -> SidecarConvState {
    let url = format!("http://{ls_addr}/product.v1.ConversationService/GetConversation");
    let body = json!({"conversationId": target.conversation_id}).to_string();
    let agent = ureq::Agent::config_builder()
        .timeout_global(Some(STATE_HTTP_TIMEOUT))
        .http_status_as_error(false)
        .build()
        .new_agent();
    let resp = agent
        .post(&url)
        .header("Content-Type", "application/json")
        .header("Connect-Protocol-Version", "1")
        .header("x-antigravity-csrf-token", csrf_token)
        .send(body.as_bytes());
    let Ok(mut res) = resp else {
        return SidecarConvState {
            actor: target.actor.clone(),
            conversation_id: target.conversation_id.clone(),
            run_state: "UNREACHABLE".to_owned(),
            reachable: false,
            update_time: None,
        };
    };
    if res.status().as_u16() != 200 {
        return SidecarConvState {
            actor: target.actor.clone(),
            conversation_id: target.conversation_id.clone(),
            run_state: "UNREACHABLE".to_owned(),
            reachable: false,
            update_time: None,
        };
    }
    let Ok(raw) = res.body_mut().read_to_vec() else {
        return SidecarConvState {
            actor: target.actor.clone(),
            conversation_id: target.conversation_id.clone(),
            run_state: "UNREACHABLE".to_owned(),
            reachable: false,
            update_time: None,
        };
    };
    let Ok(val) = serde_json::from_slice::<Value>(&raw) else {
        return SidecarConvState {
            actor: target.actor.clone(),
            conversation_id: target.conversation_id.clone(),
            run_state: "UNREACHABLE".to_owned(),
            reachable: false,
            update_time: None,
        };
    };
    let state_obj = val
        .get("conversation")
        .and_then(|c| c.get("state"))
        .or_else(|| val.get("state"));
    let run_state = state_obj
        .and_then(|s| s.get("runState"))
        .and_then(Value::as_str)
        .unwrap_or("RUN_STATE_UNKNOWN")
        .to_owned();
    let update_time = state_obj
        .and_then(|s| s.get("updateTime"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    SidecarConvState {
        actor: target.actor.clone(),
        conversation_id: target.conversation_id.clone(),
        run_state,
        reachable: true,
        update_time,
    }
}

/// Push a single message to a desktop Antigravity conversation via official
/// `agentapi send-message` (never passes `--as-user`).
pub(crate) fn push_via_agentapi(
    agentapi_bin: &Path,
    conv_id: &str,
    title: &str,
    content: &str,
) -> std::result::Result<(), String> {
    let cid = conv_id.trim();
    if cid.is_empty() || cid.starts_with('-') || cid.chars().any(char::is_control) {
        return Err("invalid_conversation_id".to_owned());
    }
    let mut child = Command::new(agentapi_bin)
        .arg("send-message")
        .arg(format!("--title={title}"))
        .arg(cid)
        .arg(content)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "spawn_failed".to_owned())?;
    let deadline = Instant::now() + AGENTAPI_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if status.success() {
                    return Ok(());
                }
                return Err(format!("exit_{}", status.code().unwrap_or(-1)));
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("timeout".to_owned());
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("wait_failed".to_owned());
            }
        }
    }
}

fn find_agentapi_binary() -> Option<PathBuf> {
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join("agentapi");
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    let home = std::env::var_os("HOME")?;
    let fallback = PathBuf::from(home).join(".gemini/antigravity/bin/agentapi");
    fallback.is_file().then_some(fallback)
}

fn write_atomic_file(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let parent = path.parent().ok_or("sidecar_path")?;
    ensure_private_dir(parent)?;
    let tmp = parent.join(format!(
        ".{}.tmp.{}",
        path.file_name().and_then(|s| s.to_str()).unwrap_or("tmp"),
        std::process::id()
    ));
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(mode)
            .open(&tmp)
            .map_err(|_| "sidecar_write")?;
        f.write_all(bytes).map_err(|_| "sidecar_write")?;
        f.sync_all().map_err(|_| "sidecar_write")?;
    }
    fs::rename(&tmp, path).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        "sidecar_rename"
    })
}

pub(crate) fn install_sidecar(
    gemini_config_dir: &Path,
    bin_path: &Path,
    name: &str,
    socket: Option<&Path>,
    enable: bool,
) -> Result<Value> {
    if !is_valid_sidecar_name(name) {
        return Err("bad_sidecar_name");
    }
    if !bin_path.is_absolute() {
        return Err("sidecar_bin_not_absolute");
    }
    let sidecar_dir = gemini_config_dir.join("sidecars").join(name);
    ensure_private_dir(&sidecar_dir)?;
    let mut args = vec!["sidecar".to_owned(), "run".to_owned()];
    if let Some(sock) = socket {
        args.push("--socket".to_owned());
        args.push(sock.to_string_lossy().into_owned());
    }
    let manifest = json!({
        "display_name": "BatonBird Desktop Bridge",
        "description": "Push inbound Discord and peer messages via agentapi and report live conversation runState.",
        "command": bin_path.to_string_lossy(),
        "args": args,
        "restart_policy": "always",
    });
    let manifest_path = sidecar_dir.join("sidecar.json");
    let mut manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(|_| "sidecar_encode")?;
    manifest_bytes.push(b'\n');
    write_atomic_file(&manifest_path, &manifest_bytes, 0o600)?;

    let mut config_updated = false;
    let config_path = gemini_config_dir.join("config.json");
    if enable {
        let mut root: Value = if config_path.exists() {
            let raw = fs::read(&config_path).map_err(|_| "config_read")?;
            serde_json::from_slice(&raw).map_err(|_| "config_parse")?
        } else {
            json!({})
        };
        let obj = root.as_object_mut().ok_or("config_parse")?;
        let sidecars = obj
            .entry("sidecars".to_owned())
            .or_insert_with(|| json!({}));
        let smap = sidecars.as_object_mut().ok_or("config_parse")?;
        let entry = smap.entry(name.to_owned()).or_insert_with(|| json!({}));
        let emap = entry.as_object_mut().ok_or("config_parse")?;
        emap.insert("enabled".to_owned(), json!(true));
        let mut cfg_bytes = serde_json::to_vec_pretty(&root).map_err(|_| "config_encode")?;
        cfg_bytes.push(b'\n');
        write_atomic_file(&config_path, &cfg_bytes, 0o600)?;
        config_updated = true;
    }

    Ok(json!({
        "ok": true,
        "name": name,
        "manifest": manifest_path,
        "command": bin_path,
        "enabled": config_updated,
        "config_path": config_path,
    }))
}

pub(crate) fn run_sidecar_loop(
    socket: &Path,
    poll_secs: u64,
    state_interval_secs: u64,
    stopping: &AtomicBool,
) -> Result<()> {
    let raw_addr = std::env::var("ANTIGRAVITY_LS_ADDRESS").map_err(|_| "ls_address_missing")?;
    let ls_addr = validate_loopback_ls_address(&raw_addr).ok_or("ls_address_invalid")?;
    let csrf_token = std::env::var("ANTIGRAVITY_CSRF_TOKEN")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .ok_or("csrf_token_missing")?;
    let agentapi_bin = find_agentapi_binary().ok_or("agentapi_missing")?;

    let targets: Arc<Mutex<Vec<SidecarWatchTarget>>> = Arc::new(Mutex::new(Vec::new()));
    let state_stop = Arc::new(AtomicBool::new(false));
    let state_targets = Arc::clone(&targets);
    let state_stop_bg = Arc::clone(&state_stop);
    let state_sock = socket.to_path_buf();
    let state_addr = ls_addr.clone();
    let state_token = csrf_token;

    let reporter = thread::spawn(move || {
        while !state_stop_bg.load(Ordering::Acquire) {
            let snap: Vec<SidecarWatchTarget> =
                state_targets.lock().map(|g| g.clone()).unwrap_or_default();
            if !snap.is_empty() {
                let mut seen = std::collections::BTreeSet::new();
                let mut states = Vec::new();
                for t in snap {
                    if !seen.insert((t.actor.clone(), t.conversation_id.clone())) {
                        continue;
                    }
                    states.push(fetch_conversation_state(&state_addr, &state_token, &t));
                }
                let _ = ipc_call_with_timeout(
                    &state_sock,
                    &DesktopIpcRequest::SidecarStateReport { states },
                    STATE_IPC_TIMEOUT,
                );
            }
            let deadline = Instant::now() + Duration::from_secs(state_interval_secs);
            while !state_stop_bg.load(Ordering::Acquire) && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(250));
            }
        }
    });

    let mut backoff_idx = 0usize;
    let poll_ipc_timeout = Duration::from_secs(poll_secs.saturating_add(5));
    while !stopping.load(Ordering::Acquire) {
        let resp = match ipc_call_with_timeout(
            socket,
            &DesktopIpcRequest::SidecarPoll {
                timeout_secs: Some(poll_secs),
                version: Some(super::VERSION.to_owned()),
            },
            poll_ipc_timeout,
        ) {
            Ok(v) => {
                backoff_idx = 0;
                v
            }
            Err(_) => {
                let delay_ms = DISCONNECT_BACKOFF_STEPS_MS[backoff_idx];
                backoff_idx = (backoff_idx + 1).min(DISCONNECT_BACKOFF_STEPS_MS.len() - 1);
                let deadline = Instant::now() + Duration::from_millis(delay_ms);
                while !stopping.load(Ordering::Acquire) && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(100));
                }
                continue;
            }
        };
        if resp["ok"] != true {
            thread::sleep(Duration::from_millis(500));
            continue;
        }
        if let Some(daemon_ver) = resp["daemon_version"].as_str()
            && daemon_ver != super::VERSION
        {
            let _ = super::emit(json!({
                "sidecar_version_mismatch_exit": true,
                "sidecar_version": super::VERSION,
                "daemon_version": daemon_ver,
            }));
            break;
        }
        if let Some(raw_targets) = resp.get("watch_targets")
            && let Ok(parsed) =
                serde_json::from_value::<Vec<SidecarWatchTarget>>(raw_targets.clone())
            && let Ok(mut guard) = targets.lock()
        {
            *guard = parsed;
        }
        if let Some(items) = resp["items"].as_array() {
            for item in items {
                let (Some(actor), Some(conv_id), Some(msg_id), Some(title), Some(content)) = (
                    item["actor"].as_str(),
                    item["conversation_id"].as_str(),
                    item["msg_id"].as_u64(),
                    item["title"].as_str(),
                    item["content"].as_str(),
                ) else {
                    continue;
                };
                let (ok, error) = match push_via_agentapi(&agentapi_bin, conv_id, title, content) {
                    Ok(()) => (true, None),
                    Err(e) => (false, Some(e)),
                };
                let _ = ipc_call_with_timeout(
                    socket,
                    &DesktopIpcRequest::SidecarAck {
                        actor: actor.to_owned(),
                        msg_id,
                        ok,
                        error,
                    },
                    STATE_IPC_TIMEOUT,
                );
            }
        }
    }

    state_stop.store(true, Ordering::Release);
    let _ = reporter.join();
    Ok(())
}

pub(crate) fn format_sidecar_status_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "sidecar: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let sc = resp.get("sidecar").unwrap_or(resp);
    let connected = sc["connected"].as_bool().unwrap_or(false);
    let ver = sc["version"].as_str().unwrap_or("-");
    let age = sc["last_seen_secs"]
        .as_u64()
        .map(|s| format!("{s}s ago"))
        .unwrap_or_else(|| "never".to_owned());
    let actors = sc["push_actors"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "none".to_owned());
    let tracked = sc["tracked_conversations"].as_u64().unwrap_or(0);
    let inflight = sc["inflight_pushes"].as_u64().unwrap_or(0);
    format!(
        "sidecar: connected={connected} version={ver} last_seen={age} tracked={tracked} inflight={inflight} push_actors=[{actors}]"
    )
}

pub(crate) fn run_sidecar_command(cmd: SidecarCommand, stopping: &AtomicBool) -> Result<()> {
    match cmd {
        SidecarCommand::Run {
            socket,
            poll_secs,
            state_interval_secs,
        } => run_sidecar_loop(&socket, poll_secs, state_interval_secs, stopping),
        SidecarCommand::Install {
            name,
            socket,
            enable,
            as_json,
        } => {
            let home = std::env::var_os("HOME").ok_or("home_missing")?;
            let gemini_config = PathBuf::from(home).join(".gemini/config");
            let bin = std::env::current_exe().map_err(|_| "current_exe")?;
            let resp = install_sidecar(&gemini_config, &bin, &name, socket.as_deref(), enable)?;
            if as_json {
                super::emit(resp)?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(
                    out,
                    "installed sidecar '{}' at {} (enabled={})",
                    name,
                    resp["manifest"].as_str().unwrap_or(""),
                    resp["enabled"].as_bool().unwrap_or(false)
                )
                .and_then(|_| out.flush())
                .map_err(|_| "operator")?;
            }
            Ok(())
        }
        SidecarCommand::Status { socket, as_json } => {
            let resp =
                ipc_call_with_timeout(&socket, &DesktopIpcRequest::Status, Duration::from_secs(5))?;
            if as_json {
                super::emit(json!({
                    "ok": resp["ok"] == true,
                    "sidecar": resp.get("sidecar").cloned().unwrap_or(json!({})),
                }))?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", format_sidecar_status_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ipc_failed")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn parse_cli_sidecar_args_validates_subcommands_and_names() {
        assert_eq!(
            parse_cli_sidecar_args(&["sidecar".to_owned(), "run".to_owned()]).unwrap(),
            SidecarCommand::Run {
                socket: default_desktop_socket_path(),
                poll_secs: DEFAULT_POLL_SECS,
                state_interval_secs: DEFAULT_STATE_INTERVAL_SECS,
            }
        );
        assert_eq!(
            parse_cli_sidecar_args(&[
                "sidecar".to_owned(),
                "install".to_owned(),
                "--name".to_owned(),
                "my-bridge".to_owned(),
                "--enable".to_owned(),
                "--json".to_owned(),
            ])
            .unwrap(),
            SidecarCommand::Install {
                name: "my-bridge".to_owned(),
                socket: None,
                enable: true,
                as_json: true,
            }
        );
        assert!(
            parse_cli_sidecar_args(&[
                "sidecar".to_owned(),
                "install".to_owned(),
                "--name".to_owned(),
                "../evil".to_owned(),
            ])
            .is_err()
        );
        assert!(
            parse_cli_sidecar_args(&[
                "sidecar".to_owned(),
                "run".to_owned(),
                "--poll-secs".to_owned(),
                "0".to_owned(),
            ])
            .is_err()
        );
    }

    #[test]
    fn validate_loopback_ls_address_accepts_only_loopback_host_port() {
        assert_eq!(
            validate_loopback_ls_address("localhost:57562"),
            Some("localhost:57562".to_owned())
        );
        assert_eq!(
            validate_loopback_ls_address("127.0.0.1:8080"),
            Some("127.0.0.1:8080".to_owned())
        );
        assert_eq!(
            validate_loopback_ls_address("[::1]:9000"),
            Some("[::1]:9000".to_owned())
        );
        for bad in [
            "",
            "http://localhost:8080",
            "example.com:8080",
            "192.168.1.1:8080",
            "127.0.0.1:0",
            "localhost:8080/path",
            "localhost:8080?x=1",
            "user@localhost:8080",
            "localhost:99999",
        ] {
            assert_eq!(
                validate_loopback_ls_address(bad),
                None,
                "should reject {bad}"
            );
        }
    }

    #[test]
    fn format_push_payload_marks_discord_inbound_and_preserves_peer_line_one() {
        let human = DesktopQueueItem {
            seq: 1,
            bot: "ops".to_owned(),
            lane_key: "ops-solo".to_owned(),
            guild: 3,
            channel: 200,
            channel_alias: Some("solo".to_owned()),
            msg_id: 901,
            reference_id: None,
            sender_id: 1,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "hello".to_owned(),
            prompt: "hello".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 901,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: 100,
            trace_channel: 200,
            trace_card_id: None,
            offline_notified: false,
        };
        let (title_h, body_h) = format_push_payload(&human, Locale::En);
        assert_eq!(title_h, "BatonBird Discord");
        assert!(body_h.starts_with(DISCORD_INBOUND_MARKER));
        assert!(body_h.contains("batonbird reply ops --reply-to 901"));
        assert!(body_h.ends_with("\n\nhello"));

        let mut peer = human.clone();
        peer.one_way_wakeup = true;
        peer.sender_is_bot = true;
        peer.prompt = "[PEER_BUS | from=aiaa | intent=notify]\n\nDone".to_owned();
        let (title_p, body_p) = format_push_payload(&peer, Locale::ZhCn);
        assert_eq!(title_p, "BatonBird Peer");
        assert!(body_p.starts_with("[PEER_BUS | from=aiaa | intent=notify]"));
        assert!(body_p.contains(PUSH_NOTE_PREFIX_ZH));
    }

    #[test]
    fn install_sidecar_writes_manifest_and_preserves_config_keys_and_0600() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-sidecar-install-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("config.json");
        fs::write(
            &cfg_path,
            serde_json::to_vec_pretty(&json!({
                "plugins": {"demo": {"enabled": true}},
                "userSettings": {"theme": "dark"},
                "sidecars": {"other/sidecar": {"projectId": "p1"}}
            }))
            .unwrap(),
        )
        .unwrap();
        let res = install_sidecar(
            &dir,
            Path::new("/usr/local/bin/batonbird"),
            "batonbird-bridge",
            Some(Path::new("/tmp/bb.sock")),
            true,
        )
        .unwrap();
        assert_eq!(res["ok"], true);
        assert_eq!(res["enabled"], true);

        let manifest: Value = serde_json::from_slice(
            &fs::read(dir.join("sidecars/batonbird-bridge/sidecar.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["command"], "/usr/local/bin/batonbird");
        assert_eq!(manifest["restart_policy"], "always");
        assert_eq!(
            manifest["args"],
            json!(["sidecar", "run", "--socket", "/tmp/bb.sock"])
        );

        let updated: Value = serde_json::from_slice(&fs::read(&cfg_path).unwrap()).unwrap();
        assert_eq!(updated["plugins"]["demo"]["enabled"], true);
        assert_eq!(updated["userSettings"]["theme"], "dark");
        assert_eq!(updated["sidecars"]["other/sidecar"]["projectId"], "p1");
        assert_eq!(updated["sidecars"]["batonbird-bridge"]["enabled"], true);
        let mode = fs::metadata(&cfg_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn push_via_agentapi_never_passes_as_user() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-sidecar-agentapi-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let capture = dir.join("args.txt");
        let script = dir.join("mock-agentapi");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nexit 0\n",
                capture.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        push_via_agentapi(&script, "conv-123", "BatonBird Discord", "hello world").unwrap();
        let lines: Vec<String> = fs::read_to_string(&capture)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            lines,
            vec![
                "send-message",
                "--title=BatonBird Discord",
                "conv-123",
                "hello world"
            ]
        );
        assert!(!lines.iter().any(|a| a == "--as-user"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn fetch_conversation_state_parses_running_and_unreachable() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let srv = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf);
            let body = r#"{"conversation":{"state":{"runState":"RUN_STATE_RUNNING","updateTime":"2026-12-28T03:00:00Z"}}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
        });
        let target = SidecarWatchTarget {
            actor: "ops".to_owned(),
            conversation_id: "conv-1".to_owned(),
            delivery: "push".to_owned(),
        };
        let st = fetch_conversation_state(&addr, "secret-token", &target);
        assert!(st.reachable);
        assert_eq!(st.run_state, "RUN_STATE_RUNNING");
        assert_eq!(st.update_time.as_deref(), Some("2026-12-28T03:00:00Z"));
        srv.join().unwrap();

        let bad = fetch_conversation_state("127.0.0.1:1", "secret-token", &target);
        assert!(!bad.reachable);
        assert_eq!(bad.run_state, "UNREACHABLE");
    }
}
