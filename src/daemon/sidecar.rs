//! Official Antigravity App Sidecar bridge for `desktop_push` delivery and
//! authoritative `GetConversation.runState` reporting.
//!
//! Security & compatibility invariants:
//! - Strictly validates `ANTIGRAVITY_LS_ADDRESS` is loopback-only (`localhost`,
//!   `127.0.0.1`, or `[::1]` with numeric port, no scheme/path/query/userinfo).
//! - Never logs `ANTIGRAVITY_CSRF_TOKEN`.
//! - Opt-in `--as-user` strictly for human Discord messages when a route,
//!   clone, or local peer enables `desktop_reply_mode: "auto"` (Single-Write
//!   Bridge). Always pairs `--as-user` with a validated exact `--model=<id>`
//!   (rejecting aliases and tiered fallback IDs) because omitting `--model`
//!   reverts Antigravity Desktop to the conversation's creation/default model.
//!   Never passes `--as-user` for `peer_bus` / one-way wakeups, and never
//!   combines `--as-user` with `--title`.
//! - Exits cleanly (`Ok(())`) when `daemon_version` diverges from the sidecar
//!   binary's version so Antigravity App's `restart_policy: "always"` restarts
//!   the sidecar on the upgraded binary automatically.
use crate::{
    desktop_pull::{
        DesktopIpcRequest, DesktopQueueItem, SidecarCommandJob, SidecarCommandKind,
        SidecarConvState, SidecarWatchTarget, default_desktop_socket_path, ipc_call_with_timeout,
    },
    i18n::Locale,
    lane_runtime::{Result, ensure_private_dir},
};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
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
const CREATE_CONV_HTTP_TIMEOUT: Duration = Duration::from_secs(20);
const STATE_IPC_TIMEOUT: Duration = Duration::from_secs(3);
const COMMAND_RESULT_IPC_TIMEOUT: Duration = Duration::from_secs(5);
const AGENTAPI_TIMEOUT: Duration = Duration::from_secs(20);
const AGENTAPI_MAX_STDOUT_BYTES: usize = 64 * 1024;
const DISCONNECT_BACKOFF_STEPS_MS: [u64; 4] = [500, 1000, 2000, 5000];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AgentApiInvocation {
    pub(crate) executable: PathBuf,
    pub(crate) prefix_args: Vec<String>,
}

/// Parse Antigravity Windows `agentapi.bat` wrappers into direct executable invocations
/// so BatonBird never spawns `cmd.exe` (avoiding shell injection and the 8,191-char limit).
#[cfg(any(windows, test))]
pub(crate) fn parse_agentapi_bat(raw: &str) -> Option<AgentApiInvocation> {
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty()
            || trimmed.eq_ignore_ascii_case("@echo off")
            || trimmed.len() >= 3 && trimmed[..3].eq_ignore_ascii_case("rem")
            || trimmed.starts_with("::")
        {
            continue;
        }
        let (exe_str, rest) = if let Some(after_q) = trimmed.strip_prefix('"') {
            let end_q = after_q.find('"')?;
            (&after_q[..end_q], after_q[end_q + 1..].trim())
        } else {
            let split_at = trimmed.find(char::is_whitespace)?;
            (&trimmed[..split_at], trimmed[split_at..].trim())
        };
        if exe_str.is_empty()
            || exe_str
                .chars()
                .any(|c| c.is_control() || matches!(c, '&' | '|' | '^' | '<' | '>' | ';' | '%'))
            || !exe_str.to_ascii_lowercase().ends_with(".exe")
        {
            return None;
        }
        let mut tokens = rest.split_whitespace();
        let first_arg = tokens.next()?;
        if !first_arg.eq_ignore_ascii_case("agentapi") {
            return None;
        }
        let mut prefix_args = vec!["agentapi".to_owned()];
        for tok in tokens {
            if tok == "%*" {
                continue;
            }
            if tok.contains('%') {
                return None;
            }
            prefix_args.push(tok.to_owned());
        }
        return Some(AgentApiInvocation {
            executable: PathBuf::from(exe_str),
            prefix_args,
        });
    }
    None
}

fn resolve_agentapi_invocation_from_path(
    bin: &Path,
) -> std::result::Result<AgentApiInvocation, String> {
    let ext = bin
        .extension()
        .and_then(|s| s.to_str())
        .map(str::to_ascii_lowercase);
    if matches!(ext.as_deref(), Some("bat" | "cmd")) {
        #[cfg(any(windows, test))]
        {
            let raw = fs::read_to_string(bin).map_err(|_| "agentapi_bat_read".to_owned())?;
            return parse_agentapi_bat(&raw).ok_or_else(|| "agentapi_bat_invalid".to_owned());
        }
        #[cfg(not(any(windows, test)))]
        {
            return Err("agentapi_bat_unsupported".to_owned());
        }
    }
    let is_language_server = bin
        .file_name()
        .and_then(|s| s.to_str())
        .is_some_and(|n| n.to_ascii_lowercase().starts_with("language_server"));
    let prefix_args = if is_language_server {
        vec!["agentapi".to_owned()]
    } else {
        Vec::new()
    };
    Ok(AgentApiInvocation {
        executable: bin.to_path_buf(),
        prefix_args,
    })
}

fn build_agentapi_command(agentapi_bin: &Path) -> std::result::Result<Command, String> {
    let inv = resolve_agentapi_invocation_from_path(agentapi_bin)?;
    let mut cmd = Command::new(&inv.executable);
    cmd.args(&inv.prefix_args);
    crate::platform::process::configure_background_command(&mut cmd);
    Ok(cmd)
}

pub(crate) fn spill_agentapi_content_if_needed(
    content: &str,
    inbox_dir: &Path,
    hint_id: u64,
    max_utf16_units: usize,
) -> String {
    if content.encode_utf16().count() <= max_utf16_units {
        return content.to_owned();
    }
    if ensure_private_dir(inbox_dir).is_err() {
        return content.to_owned();
    }
    let path = inbox_dir.join(format!("msg-{hint_id}.md"));
    if crate::platform::fs::write_private_file_atomic(&path, content.as_bytes()).is_err() {
        return content.to_owned();
    }
    let preview: String = content.chars().take(600).collect();
    format!(
        "{preview}\n\n[Full message saved due to command-line length limit: {}]",
        path.display()
    )
}

pub(crate) const DISCORD_INBOUND_MARKER: &str = "[BATONBIRD_DISCORD_INBOUND";
pub(crate) const BOOTSTRAP_PROMPT_MARKER: &str = "[BATONBIRD_DESKTOP_BOOTSTRAP";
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
    Metadata {
        target: String,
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
        "metadata" => {
            let target = args
                .get(2)
                .filter(|s| !s.starts_with('-'))
                .cloned()
                .ok_or("missing_target")?;
            let mut socket = default_desktop_socket_path();
            let mut as_json = false;
            let mut i = 3usize;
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
            Ok(SidecarCommand::Metadata {
                target,
                socket,
                as_json,
            })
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

/// Format a queued desktop message for `agentapi send-message`.
/// When `as_user` is true for a human Discord message (`!one_way_wakeup`),
/// returns an empty title (Antigravity forbids `--title` with `--as-user`) and
/// a minimal `📱 Discord\n<prompt>` body so the desktop bubble matches cleanly.
/// Otherwise preserves legacy `[BATONBIRD_DISCORD_INBOUND | ...]` /
/// `[PEER_BUS | ...]` formatting verbatim.
#[cfg(test)]
pub(crate) fn format_push_payload(item: &DesktopQueueItem, locale: Locale) -> (String, String) {
    format_push_payload_with_mode(item, locale, false)
}

pub(crate) fn format_push_payload_with_mode(
    item: &DesktopQueueItem,
    locale: Locale,
    as_user: bool,
) -> (String, String) {
    if as_user && !item.one_way_wakeup {
        return (String::new(), format!("📱 Discord\n{}", item.prompt));
    }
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

fn ls_post_json(
    ls_addr: &str,
    csrf_token: &str,
    method: &str,
    body: &Value,
    timeout: Duration,
) -> std::result::Result<Value, String> {
    let addr =
        validate_loopback_ls_address(ls_addr).ok_or_else(|| "ls_address_invalid".to_owned())?;
    let url = format!("http://{addr}/product.v1.ConversationService/{method}");
    let encoded = body.to_string();
    let agent = ureq::Agent::config_builder()
        .timeout_global(Some(timeout))
        .http_status_as_error(false)
        .build()
        .new_agent();
    let mut res = agent
        .post(&url)
        .header("Content-Type", "application/json")
        .header("Connect-Protocol-Version", "1")
        .header("x-antigravity-csrf-token", csrf_token)
        .send(encoded.as_bytes())
        .map_err(|_| "ls_request_failed".to_owned())?;
    let code = res.status().as_u16();
    let raw = res
        .body_mut()
        .read_to_vec()
        .map_err(|_| "ls_read_failed".to_owned())?;
    if code != 200 {
        return Err(format!("ls_http_{code}"));
    }
    serde_json::from_slice::<Value>(&raw).map_err(|_| "ls_decode_failed".to_owned())
}

fn summarize_conversation_value(val: &Value) -> Value {
    let conv = val.get("conversation").unwrap_or(val);
    let id = conv.get("id").and_then(Value::as_str).unwrap_or("");
    let meta = conv.get("metadata").unwrap_or(&Value::Null);
    let ann = conv.get("annotations").unwrap_or(&Value::Null);
    let st = conv.get("state").unwrap_or(&Value::Null);
    json!({
        "conversation_id": id,
        "project_id": meta.get("projectId").and_then(Value::as_str),
        "environment_id": meta.get("environmentId").and_then(Value::as_str),
        "title": ann.get("title").and_then(Value::as_str),
        "archived": ann.get("archived").and_then(Value::as_bool).unwrap_or(false),
        "tags": ann.get("tags").cloned().unwrap_or_else(|| json!([])),
        "run_state": st.get("runState").and_then(Value::as_str),
        "update_time": st.get("updateTime").and_then(Value::as_str),
    })
}

pub(crate) fn get_conversation_via_ls(
    ls_addr: &str,
    csrf_token: &str,
    conv_id: &str,
) -> std::result::Result<Value, String> {
    let cid = conv_id.trim();
    if cid.is_empty() || cid.starts_with('-') || cid.chars().any(char::is_control) {
        return Err("invalid_conversation_id".to_owned());
    }
    let val = ls_post_json(
        ls_addr,
        csrf_token,
        "GetConversation",
        &json!({"conversationId": cid}),
        STATE_HTTP_TIMEOUT,
    )?;
    Ok(summarize_conversation_value(&val))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_conversation_via_ls(
    ls_addr: &str,
    csrf_token: &str,
    project_id: Option<&str>,
    environment_id: Option<&str>,
    title: Option<&str>,
    tags: &[String],
    model: Option<&str>,
    prompt: &str,
) -> std::result::Result<Value, String> {
    if prompt.trim().is_empty() {
        return Err("empty_prompt".to_owned());
    }
    let mut payload = serde_json::Map::new();
    payload.insert("prompt".to_owned(), json!([{"text": prompt}]));
    let clean_proj = project_id.map(str::trim).filter(|s| !s.is_empty());
    if let Some(pid) = clean_proj {
        payload.insert("projectId".to_owned(), json!(pid));
        if let Some(eid) = environment_id.map(str::trim).filter(|s| !s.is_empty()) {
            payload.insert("environmentId".to_owned(), json!(eid));
        }
    }
    if let Some(t) = title.map(str::trim).filter(|s| !s.is_empty()) {
        payload.insert("title".to_owned(), json!(t));
    }
    if let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) {
        payload.insert("model".to_owned(), json!(m));
    }
    if !tags.is_empty() {
        payload.insert("tags".to_owned(), json!(tags));
    }
    let val = ls_post_json(
        ls_addr,
        csrf_token,
        "CreateConversation",
        &Value::Object(payload),
        CREATE_CONV_HTTP_TIMEOUT,
    )?;
    let conv = val.get("conversation").unwrap_or(&val);
    let cid = conv
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if !crate::neon::NeonRoot::valid_id(cid) {
        return Err("invalid_created_conversation_id".to_owned());
    }
    Ok(summarize_conversation_value(&val))
}

pub(crate) fn update_conversation_via_ls(
    ls_addr: &str,
    csrf_token: &str,
    conv_id: &str,
    title: Option<&str>,
    archived: Option<bool>,
) -> std::result::Result<Value, String> {
    let cid = conv_id.trim();
    if cid.is_empty() || cid.starts_with('-') || cid.chars().any(char::is_control) {
        return Err("invalid_conversation_id".to_owned());
    }
    let mut ann = serde_json::Map::new();
    if let Some(t) = title.map(str::trim).filter(|s| !s.is_empty()) {
        ann.insert("title".to_owned(), json!(t));
    }
    if let Some(arch) = archived {
        ann.insert("archived".to_owned(), json!(arch));
    }
    if ann.is_empty() {
        return Err("empty_annotations".to_owned());
    }
    let val = ls_post_json(
        ls_addr,
        csrf_token,
        "UpdateConversation",
        &json!({
            "conversationId": cid,
            "annotations": Value::Object(ann),
        }),
        STATE_HTTP_TIMEOUT,
    )?;
    Ok(summarize_conversation_value(&val))
}

pub(crate) fn get_conversation_metadata_via_agentapi(
    agentapi_bin: &Path,
    conv_id: &str,
) -> std::result::Result<Value, String> {
    use std::io::Read;
    let cid = conv_id.trim();
    if cid.is_empty() || cid.starts_with('-') || cid.chars().any(char::is_control) {
        return Err("invalid_conversation_id".to_owned());
    }
    let mut cmd = build_agentapi_command(agentapi_bin)?;
    let mut child = cmd
        .arg("get-conversation-metadata")
        .arg(cid)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "spawn_failed".to_owned())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "stdout_missing".to_owned())?;
    let reader = thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stdout
            .take(AGENTAPI_MAX_STDOUT_BYTES as u64)
            .read_to_end(&mut buf);
        buf
    });
    let deadline = Instant::now() + AGENTAPI_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = reader.join();
                    return Err("timeout".to_owned());
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = reader.join();
                return Err("wait_failed".to_owned());
            }
        }
    };
    let raw = reader.join().unwrap_or_default();
    if !status.success() {
        return Err(format!("exit_{}", status.code().unwrap_or(-1)));
    }
    let parsed: Value = serde_json::from_slice(&raw).map_err(|_| "metadata_decode".to_owned())?;
    let meta = parsed
        .pointer("/response/conversationMetadata/metadata")
        .unwrap_or(&parsed);
    Ok(json!({
        "conversation_id": cid,
        "workspace_uris": meta.get("workspaceUris").cloned().unwrap_or_else(|| json!([])),
        "created_at": meta.get("createdAt").and_then(Value::as_str),
        "parent_conversation_id": meta.get("parentConversationId").and_then(Value::as_str),
        "root_conversation_id": meta.get("rootConversationId").and_then(Value::as_str),
    }))
}

pub(crate) fn execute_sidecar_command_job(
    ls_addr: &str,
    csrf_token: &str,
    agentapi_bin: &Path,
    job: &SidecarCommandJob,
) -> std::result::Result<Value, String> {
    match &job.command {
        SidecarCommandKind::GetConversation { conversation_id } => {
            get_conversation_via_ls(ls_addr, csrf_token, conversation_id)
        }
        SidecarCommandKind::CreateConversation {
            project_id,
            environment_id,
            title,
            tags,
            model,
            prompt,
        } => create_conversation_via_ls(
            ls_addr,
            csrf_token,
            project_id.as_deref(),
            environment_id.as_deref(),
            title.as_deref(),
            tags,
            model.as_deref(),
            prompt,
        ),
        SidecarCommandKind::UpdateConversation {
            conversation_id,
            title,
            archived,
        } => update_conversation_via_ls(
            ls_addr,
            csrf_token,
            conversation_id,
            title.as_deref(),
            *archived,
        ),
        SidecarCommandKind::GetConversationMetadata { conversation_id } => {
            get_conversation_metadata_via_agentapi(agentapi_bin, conversation_id)
        }
    }
}

/// Push a single message to a desktop Antigravity conversation via official
/// `agentapi send-message`. When `as_user` is true, omits `--title` and
/// strictly requires a validated exact `--model=<id>` (Antigravity rejects
/// `--title` alongside `--as-user`, reverts to the creation/default model if
/// `--model` is omitted, and silently downgrades unknown IDs or tier aliases).
#[cfg(test)]
pub(crate) fn push_via_agentapi(
    agentapi_bin: &Path,
    conv_id: &str,
    title: &str,
    content: &str,
) -> std::result::Result<(), String> {
    push_via_agentapi_with_mode(agentapi_bin, conv_id, title, content, false, None)
}

pub(crate) fn push_via_agentapi_with_mode(
    agentapi_bin: &Path,
    conv_id: &str,
    title: &str,
    content: &str,
    as_user: bool,
    model: Option<&str>,
) -> std::result::Result<(), String> {
    let cid = conv_id.trim();
    if cid.is_empty() || cid.starts_with('-') || cid.chars().any(char::is_control) {
        return Err("invalid_conversation_id".to_owned());
    }
    let mut cmd = build_agentapi_command(agentapi_bin)?;
    cmd.arg("send-message");
    if as_user {
        let Some(m) = model
            .map(str::trim)
            .filter(|m| crate::neon::is_valid_desktop_model(m))
        else {
            return Err("as_user_missing_valid_model".to_owned());
        };
        cmd.arg("--as-user");
        cmd.arg(format!("--model={m}"));
    } else {
        cmd.arg(format!("--title={title}"));
    }
    let mut child = cmd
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
    crate::platform::paths::find_agentapi_binary()
}

fn write_atomic_file(path: &Path, bytes: &[u8], _mode: u32) -> Result<()> {
    let parent = path.parent().ok_or("sidecar_path")?;
    ensure_private_dir(parent)?;
    crate::platform::fs::write_private_file_atomic(path, bytes).map_err(|_| "sidecar_write")
}

/// Resolve hermetic pinning values for `sidecar.json` so child processes
/// spawned by an older Antigravity `language_server` never fall back to the
/// wrong default socket/home path.
fn resolve_install_sidecar_pinning(
    explicit_socket: Option<&Path>,
    env_socket: Option<&Path>,
    env_batonbird_home: Option<&Path>,
) -> (Option<PathBuf>, Option<PathBuf>) {
    let pinned_home = env_batonbird_home
        .filter(|p| p.is_absolute())
        .map(Path::to_path_buf);
    let pinned_socket = if let Some(sock) = explicit_socket {
        Some(sock.to_path_buf())
    } else if let Some(sock) = env_socket {
        Some(sock.to_path_buf())
    } else {
        pinned_home
            .as_ref()
            .map(|home| home.join("state").join("desktop.sock"))
    };
    (pinned_socket, pinned_home)
}

#[cfg(test)]
pub(crate) fn install_sidecar(
    gemini_config_dir: &Path,
    bin_path: &Path,
    name: &str,
    socket: Option<&Path>,
    enable: bool,
) -> Result<Value> {
    install_sidecar_with_env(gemini_config_dir, bin_path, name, socket, None, enable)
}

pub(crate) fn install_sidecar_with_env(
    gemini_config_dir: &Path,
    bin_path: &Path,
    name: &str,
    socket: Option<&Path>,
    batonbird_home: Option<&Path>,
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
    let mut manifest = json!({
        "display_name": "BatonBird Desktop Bridge",
        "description": "Push inbound Discord and peer messages via agentapi and report live conversation runState.",
        "command": bin_path.to_string_lossy(),
        "args": args,
        "restart_policy": "always",
    });
    let pinned_home = batonbird_home
        .filter(|p| p.is_absolute())
        .map(|p| p.to_string_lossy().into_owned());
    if let Some(ref home_str) = pinned_home {
        manifest["env"] = json!({ "BATONBIRD_HOME": home_str });
    }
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

    let mut resp = json!({
        "ok": true,
        "name": name,
        "manifest": manifest_path,
        "command": bin_path,
        "enabled": config_updated,
        "config_path": config_path,
    });
    if let Some(sock) = socket {
        resp["socket"] = json!(sock.to_string_lossy());
    }
    if let Some(home_str) = pinned_home {
        resp["batonbird_home"] = json!(home_str);
    }
    Ok(resp)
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
    let state_token = csrf_token.clone();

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
        if let Some(raw_cmds) = resp.get("commands").and_then(Value::as_array) {
            for raw_cmd in raw_cmds {
                let Ok(job) = serde_json::from_value::<SidecarCommandJob>(raw_cmd.clone()) else {
                    continue;
                };
                let cmd_id = job.cmd_id;
                let sock_bg = socket.to_path_buf();
                let addr_bg = ls_addr.clone();
                let tok_bg = csrf_token.clone();
                let bin_bg = agentapi_bin.clone();
                let _ = thread::Builder::new()
                    .name(format!("sidecar-cmd-{cmd_id}"))
                    .spawn(move || {
                        let (ok, error, payload) =
                            match execute_sidecar_command_job(&addr_bg, &tok_bg, &bin_bg, &job) {
                                Ok(v) => (true, None, Some(v)),
                                Err(e) => (false, Some(e), None),
                            };
                        let _ = ipc_call_with_timeout(
                            &sock_bg,
                            &DesktopIpcRequest::SidecarCommandResult {
                                cmd_id,
                                ok,
                                error,
                                payload,
                            },
                            COMMAND_RESULT_IPC_TIMEOUT,
                        );
                    });
            }
        }
        if let Some(items) = resp["items"].as_array() {
            for item in items {
                let (Some(actor), Some(conv_id), Some(msg_id), Some(content)) = (
                    item["actor"].as_str(),
                    item["conversation_id"].as_str(),
                    item["msg_id"].as_u64(),
                    item["content"].as_str(),
                ) else {
                    continue;
                };
                let title = item["title"].as_str().unwrap_or("");
                let as_user = item["as_user"].as_bool().unwrap_or(false)
                    && !item["one_way_wakeup"].as_bool().unwrap_or(false);
                let model = item["model"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let content_owned =
                    crate::platform::process::MAX_CMDLINE_UTF16_UNITS.map(|limit| {
                        spill_agentapi_content_if_needed(
                            content,
                            &crate::platform::paths::default_inbox_dir(None),
                            msg_id,
                            limit,
                        )
                    });
                let content_to_send = content_owned.as_deref().unwrap_or(content);
                let (ok, error) = match push_via_agentapi_with_mode(
                    &agentapi_bin,
                    conv_id,
                    title,
                    content_to_send,
                    as_user,
                    model,
                ) {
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

pub(crate) fn format_sidecar_metadata_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "sidecar metadata: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let cid = resp["conversation_id"].as_str().unwrap_or("-");
    let title = resp["conversation"]["title"].as_str().unwrap_or("-");
    let proj = resp["conversation"]["project_id"].as_str().unwrap_or("-");
    let run_state = resp["conversation"]["run_state"].as_str().unwrap_or("-");
    let ws = resp["metadata"]["workspace_uris"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "-".to_owned());
    format!(
        "conversation={cid} title={title} project={proj} run_state={run_state} workspaces=[{ws}]"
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
            let home = crate::platform::paths::user_home_dir().ok_or("home_missing")?;
            let gemini_config = home.join(".gemini/config");
            let bin = std::env::current_exe().map_err(|_| "current_exe")?;
            let env_socket = std::env::var_os("BATONBIRD_DESKTOP_SOCKET")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from);
            let env_home = crate::platform::paths::batonbird_home();
            let (pinned_socket, pinned_home) = resolve_install_sidecar_pinning(
                socket.as_deref(),
                env_socket.as_deref(),
                env_home.as_deref(),
            );
            let resp = install_sidecar_with_env(
                &gemini_config,
                &bin,
                &name,
                pinned_socket.as_deref(),
                pinned_home.as_deref(),
                enable,
            )?;
            if as_json {
                super::emit(resp)?;
            } else {
                let mut out = io::stdout().lock();
                let sock_suffix = resp["socket"]
                    .as_str()
                    .map(|s| format!(" socket={s}"))
                    .unwrap_or_default();
                writeln!(
                    out,
                    "installed sidecar '{}' at {} (enabled={}){sock_suffix}",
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
        SidecarCommand::Metadata {
            target,
            socket,
            as_json,
        } => {
            let resp = ipc_call_with_timeout(
                &socket,
                &DesktopIpcRequest::SidecarMetadata { target },
                Duration::from_secs(25),
            )?;
            if as_json {
                super::emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", format_sidecar_metadata_human(&resp))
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
            ping_owner_on_reply: false,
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
        let bin_path = crate::platform::paths::test_abs_path("/usr/local/bin/batonbird");
        let sock_path = crate::platform::paths::test_abs_path("/tmp/bb.sock");
        let res =
            install_sidecar(&dir, &bin_path, "batonbird-bridge", Some(&sock_path), true).unwrap();
        assert_eq!(res["ok"], true);
        assert_eq!(res["enabled"], true);

        let manifest: Value = serde_json::from_slice(
            &fs::read(dir.join("sidecars/batonbird-bridge/sidecar.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["command"], bin_path.to_string_lossy().as_ref());
        assert_eq!(manifest["restart_policy"], "always");
        assert_eq!(
            manifest["args"],
            json!(["sidecar", "run", "--socket", sock_path.to_string_lossy()])
        );

        let updated: Value = serde_json::from_slice(&fs::read(&cfg_path).unwrap()).unwrap();
        assert_eq!(updated["plugins"]["demo"]["enabled"], true);
        assert_eq!(updated["userSettings"]["theme"], "dark");
        assert_eq!(updated["sidecars"]["other/sidecar"]["projectId"], "p1");
        assert_eq!(updated["sidecars"]["batonbird-bridge"]["enabled"], true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&cfg_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn push_via_agentapi_never_passes_as_user() {
        use std::os::unix::fs::PermissionsExt;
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
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf);
            let body = r#"{"conversation":{"state":{"runState":"RUN_STATE_RUNNING","updateTime":"2026-12-28T03:00:00Z"}}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
            let _ = stream.shutdown(std::net::Shutdown::Write);
            let mut drain = [0u8; 512];
            while matches!(stream.read(&mut drain), Ok(n) if n > 0) {}
        });
        let target = SidecarWatchTarget {
            actor: "ops".to_owned(),
            conversation_id: "conv-1".to_owned(),
            delivery: "push".to_owned(),
            as_user_human: false,
            as_user_model: None,
            as_user_model_source: None,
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

    #[cfg(unix)]
    #[test]
    fn parse_cli_sidecar_metadata_and_ls_command_helpers() {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            parse_cli_sidecar_args(&[
                "sidecar".to_owned(),
                "metadata".to_owned(),
                "ops".to_owned(),
                "--json".to_owned(),
            ])
            .unwrap(),
            SidecarCommand::Metadata {
                target: "ops".to_owned(),
                socket: default_desktop_socket_path(),
                as_json: true,
            }
        );
        assert_eq!(
            parse_cli_sidecar_args(&["sidecar".to_owned(), "metadata".to_owned()]).unwrap_err(),
            "missing_target"
        );

        // Empty prompt and empty annotations fail closed before touching HTTP.
        assert_eq!(
            create_conversation_via_ls("127.0.0.1:1", "tok", None, None, None, &[], None, "   ")
                .unwrap_err(),
            "empty_prompt"
        );
        assert_eq!(
            update_conversation_via_ls("127.0.0.1:1", "tok", "conv-1", None, None).unwrap_err(),
            "empty_annotations"
        );

        // Mock loopback LS HTTP handling Get / Create / Update.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let srv = thread::spawn(move || {
            let mut seen = Vec::new();
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut raw_bytes = Vec::new();
                let mut tmp = [0u8; 4096];
                let (head_end, content_len) = loop {
                    let n = stream.read(&mut tmp).unwrap();
                    if n == 0 {
                        break (raw_bytes.len(), 0usize);
                    }
                    raw_bytes.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = raw_bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head_s = String::from_utf8_lossy(&raw_bytes[..pos]);
                        let cl = head_s
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        if raw_bytes.len() >= pos + 4 + cl {
                            break (pos, cl);
                        }
                    }
                };
                let head = String::from_utf8_lossy(&raw_bytes[..head_end]).into_owned();
                let body_start = (head_end + 4).min(raw_bytes.len());
                let body_end = body_start.saturating_add(content_len).min(raw_bytes.len());
                let body_in =
                    String::from_utf8_lossy(&raw_bytes[body_start..body_end]).into_owned();
                let path = head.lines().next().unwrap_or("").to_owned();
                seen.push((path.clone(), body_in));
                let resp_body = if path.contains("CreateConversation") {
                    r#"{"conversation":{"id":"11111111-2222-3333-4444-555555555555","metadata":{"projectId":"proj-1","environmentId":"env-1"},"annotations":{"title":"New"},"state":{"runState":"RUN_STATE_RUNNING"}}}"#
                } else {
                    r#"{"conversation":{"id":"11111111-2222-3333-4444-555555555555","metadata":{"projectId":"proj-1"},"annotations":{"title":"Renamed","archived":true},"state":{"runState":"RUN_STATE_IDLE"}}}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            }
            seen
        });

        let created = create_conversation_via_ls(
            &addr,
            "csrf-secret",
            Some("proj-1"),
            Some("env-1"),
            Some("New"),
            &["batonbird".to_owned()],
            Some("flash"),
            "bootstrap prompt",
        )
        .unwrap();
        assert_eq!(
            created["conversation_id"],
            "11111111-2222-3333-4444-555555555555"
        );
        assert_eq!(created["project_id"], "proj-1");

        let got = get_conversation_via_ls(&addr, "csrf-secret", "conv-1").unwrap();
        assert_eq!(got["run_state"], "RUN_STATE_IDLE");

        let upd = update_conversation_via_ls(
            &addr,
            "csrf-secret",
            "11111111-2222-3333-4444-555555555555",
            Some("Renamed"),
            Some(true),
        )
        .unwrap();
        assert_eq!(upd["archived"], true);
        assert_eq!(upd["title"], "Renamed");

        let seen = srv.join().unwrap();
        assert!(
            seen[0]
                .1
                .contains("\"prompt\":[{\"text\":\"bootstrap prompt\"}]")
        );
        assert!(seen[0].1.contains("\"environmentId\":\"env-1\""));
        assert!(
            seen[2]
                .1
                .contains("\"annotations\":{\"archived\":true,\"title\":\"Renamed\"}")
        );

        // Mock agentapi get-conversation-metadata.
        let dir = std::env::temp_dir().join(format!(
            "batonbird-sidecar-meta-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let script = dir.join("mock-agentapi");
        fs::write(
            &script,
            "#!/bin/sh\nprintf '%s\\n' '{\"response\":{\"conversationMetadata\":{\"metadata\":{\"workspaceUris\":[\"file:///w\"],\"createdAt\":\"2026-12-28T00:00:00Z\",\"parentConversationId\":\"\",\"rootConversationId\":\"r1\"}}}}'\n",
        )
        .unwrap();
        let mut perms = fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script, perms).unwrap();
        let meta = get_conversation_metadata_via_agentapi(&script, "conv-1").unwrap();
        assert_eq!(meta["root_conversation_id"], "r1");
        assert_eq!(meta["workspace_uris"], json!(["file:///w"]));
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn as_user_mode_requires_valid_model_and_omits_title_flag() {
        use std::os::unix::fs::PermissionsExt;
        let human = DesktopQueueItem {
            seq: 1,
            bot: "perf".to_owned(),
            lane_key: "perf".to_owned(),
            guild: 1,
            channel: 2,
            channel_alias: None,
            msg_id: 901,
            reference_id: None,
            sender_id: 42,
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
            trace_channel: 2,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let (title_auto, body_auto) = format_push_payload_with_mode(&human, Locale::ZhCn, true);
        assert_eq!(title_auto, "");
        assert_eq!(body_auto, "📱 Discord\nhello");

        // One-way peer wakeups must NEVER use `--as-user` format even if `as_user = true`.
        let mut peer = human;
        peer.one_way_wakeup = true;
        peer.prompt = "[PEER_BUS | from=aiaa | intent=notify]\n\nDone".to_owned();
        let (title_p, body_p) = format_push_payload_with_mode(&peer, Locale::ZhCn, true);
        assert_eq!(title_p, "BatonBird Peer");
        assert!(body_p.starts_with("[PEER_BUS | from=aiaa | intent=notify]"));

        // Mock agentapi records argv to prove `--as-user` passes exact `--model=<id>` and omits `--title`.
        let dir = std::env::temp_dir().join(format!(
            "batonbird-sidecar-as-user-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let argv_file = dir.join("argv.txt");
        let script = dir.join("mock-agentapi");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n",
                argv_file.display()
            ),
        )
        .unwrap();
        let mut perms = fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script, perms).unwrap();

        // Missing, alias, or tiered fallback models must fail closed before spawning agentapi.
        for bad_model in [
            None,
            Some("pro"),
            Some("flash"),
            Some("gemini-4-hydrogen-tiered-xhigh"),
            Some("nonexistent"),
        ] {
            let err = push_via_agentapi_with_mode(
                &script,
                "conv-1",
                "Ignored Title",
                "📱 Discord\nhi",
                true,
                bad_model,
            )
            .unwrap_err();
            assert_eq!(err, "as_user_missing_valid_model", "model={bad_model:?}");
            assert!(
                !argv_file.exists(),
                "must not spawn agentapi for bad model={bad_model:?}"
            );
        }

        // Exact pure model.
        push_via_agentapi_with_mode(
            &script,
            "conv-1",
            "Ignored Title",
            "📱 Discord\nhi",
            true,
            Some("gemini-4-neon-high"),
        )
        .unwrap();
        let recorded = fs::read_to_string(&argv_file).unwrap();
        let args: Vec<&str> = recorded.lines().collect();
        assert_eq!(args[0], "send-message");
        assert_eq!(args[1], "--as-user");
        assert_eq!(args[2], "--model=gemini-4-neon-high");
        assert_eq!(args[3], "conv-1");
        assert!(!recorded.contains("--title"));

        // Exact orchestrator model.
        push_via_agentapi_with_mode(
            &script,
            "conv-1",
            "Ignored Title",
            "📱 Discord\nhi",
            true,
            Some("gemini-pro-orchestrator-neon"),
        )
        .unwrap();
        let recorded_orch = fs::read_to_string(&argv_file).unwrap();
        let args_orch: Vec<&str> = recorded_orch.lines().collect();
        assert_eq!(args_orch[0], "send-message");
        assert_eq!(args_orch[1], "--as-user");
        assert_eq!(args_orch[2], "--model=gemini-pro-orchestrator-neon");
        assert_eq!(args_orch[3], "conv-1");
        assert!(!recorded_orch.contains("--title"));

        // Non-`--as-user` ignores any model and passes `--title=...` only.
        push_via_agentapi_with_mode(
            &script,
            "conv-1",
            "BatonBird Peer",
            "hello",
            false,
            Some("gemini-4-neon-high"),
        )
        .unwrap();
        let recorded_peer = fs::read_to_string(&argv_file).unwrap();
        let args_peer: Vec<&str> = recorded_peer.lines().collect();
        assert_eq!(
            args_peer,
            vec!["send-message", "--title=BatonBird Peer", "conv-1", "hello"]
        );
        assert!(!recorded_peer.contains("--as-user"));
        assert!(!recorded_peer.contains("--model"));
        let _ = fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod win_compat_tests {
    use super::*;

    #[test]
    fn parse_agentapi_bat_extracts_direct_exe_and_rejects_shell_metachars() {
        let bat = "@echo off\r\n\"C:\\Program Files\\App\\resources\\bin\\language_server.exe\" agentapi %*\r\n";
        let inv = parse_agentapi_bat(bat).unwrap();
        assert_eq!(
            inv.executable,
            PathBuf::from(r"C:\Program Files\App\resources\bin\language_server.exe")
        );
        assert_eq!(inv.prefix_args, vec!["agentapi"]);

        // Reject shell injection / non-exe wrappers.
        assert!(parse_agentapi_bat("@echo off\ncmd.exe /c echo hi\n").is_none());
        assert!(parse_agentapi_bat("\"C:\\App\\ls.exe&calc.exe\" agentapi %*\n").is_none());
    }

    #[test]
    fn spill_agentapi_content_writes_inbox_file_only_when_over_limit() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-sidecar-spill-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let short = "hello world";
        assert_eq!(spill_agentapi_content_if_needed(short, &dir, 42, 24), short);
        assert!(!dir.exists());

        let long = "a".repeat(800);
        let spilled = spill_agentapi_content_if_needed(&long, &dir, 42, 100);
        assert!(spilled.contains("msg-42.md"));
        assert_eq!(fs::read_to_string(dir.join("msg-42.md")).unwrap(), long);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn install_sidecar_pins_batonbird_home_and_socket_hermetically() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-sidecar-pin-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let cfg = dir.join("gemini-cfg");
        let bin = dir.join("bin").join("batonbird-daemon");
        let custom_home = dir.join("custom-home");
        let custom_sock = dir.join("override.sock");
        let env_sock = dir.join("env.sock");

        // 1. Default install keeps minimal args and no env block.
        let (s1, h1) = resolve_install_sidecar_pinning(None, None, None);
        assert!(s1.is_none() && h1.is_none());
        let r1 = install_sidecar_with_env(&cfg, &bin, "def", s1.as_deref(), h1.as_deref(), false)
            .unwrap();
        let m1: Value =
            serde_json::from_slice(&fs::read(r1["manifest"].as_str().unwrap()).unwrap()).unwrap();
        assert_eq!(m1["args"], json!(["sidecar", "run"]));
        assert!(m1.get("env").is_none());

        // 2. Custom BATONBIRD_HOME without --socket pins both args.--socket and env.BATONBIRD_HOME.
        let (s2, h2) = resolve_install_sidecar_pinning(None, None, Some(&custom_home));
        let expected_home_sock = custom_home.join("state").join("desktop.sock");
        assert_eq!(s2.as_deref(), Some(expected_home_sock.as_path()));
        assert_eq!(h2.as_deref(), Some(custom_home.as_path()));
        let r2 = install_sidecar_with_env(&cfg, &bin, "home", s2.as_deref(), h2.as_deref(), false)
            .unwrap();
        let m2: Value =
            serde_json::from_slice(&fs::read(r2["manifest"].as_str().unwrap()).unwrap()).unwrap();
        assert_eq!(
            m2["args"],
            json!([
                "sidecar",
                "run",
                "--socket",
                expected_home_sock.to_string_lossy()
            ])
        );
        assert_eq!(
            m2["env"]["BATONBIRD_HOME"],
            json!(custom_home.to_string_lossy())
        );
        assert_eq!(r2["socket"], json!(expected_home_sock.to_string_lossy()));

        // 3. Explicit --socket overrides derived socket while preserving env.BATONBIRD_HOME.
        let (s3, h3) = resolve_install_sidecar_pinning(
            Some(&custom_sock),
            Some(&env_sock),
            Some(&custom_home),
        );
        assert_eq!(s3.as_deref(), Some(custom_sock.as_path()));
        assert_eq!(h3.as_deref(), Some(custom_home.as_path()));

        // 4. BATONBIRD_DESKTOP_SOCKET pins socket even without BATONBIRD_HOME.
        let (s4, h4) = resolve_install_sidecar_pinning(None, Some(&env_sock), None);
        assert_eq!(s4.as_deref(), Some(env_sock.as_path()));
        assert!(h4.is_none());

        let _ = fs::remove_dir_all(&dir);
    }
}
