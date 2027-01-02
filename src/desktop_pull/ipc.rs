//! Local IPC schema, reconnect policy, server listener, and client.
use super::SidecarConvState;
use crate::lane_runtime::Result;
use crate::platform::ipc::{
    IpcListener, IpcStream, connect_ipc, is_early_write_close, set_stream_read_timeout,
    set_stream_write_timeout, wake_ipc_listener,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

pub const DEFAULT_OFFLINE_NOTICE_DELAY: Duration = Duration::from_secs(3);
const MAX_IPC_LINE_BYTES: u64 = 256 * 1024;
const IPC_FIRST_LINE_READ_TIMEOUT: Duration = Duration::from_secs(5);
const IPC_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
pub const MAX_CONCURRENT_IPC_CONNS: usize = 256;
pub const MAX_WAIT_IPC_CONNS: usize = 224;

/// Tagged JSON request sent over the local `desktop.sock` Unix domain socket.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DesktopIpcRequest {
    Wait {
        bot: String,
        #[serde(default)]
        replace: bool,
        #[serde(default)]
        timeout_secs: Option<u64>,
    },
    DesktopGuard {
        conversation_id: String,
        #[serde(default)]
        has_pending_async: bool,
    },
    Send {
        bot: String,
        #[serde(default)]
        channel: Option<String>,
        #[serde(default)]
        reply_to: Option<u64>,
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        react: Option<String>,
        #[serde(default)]
        mention_bot: Option<u64>,
        #[serde(default)]
        mention_users: Vec<u64>,
        #[serde(default)]
        mention_owner: bool,
        #[serde(default)]
        badge_only: bool,
        #[serde(default)]
        silent: bool,
        #[serde(default)]
        plain: bool,
        #[serde(default)]
        is_reply: bool,
    },
    Progress {
        bot: String,
        #[serde(default)]
        for_msg: Option<u64>,
        text: String,
    },
    Notify {
        bot: String,
        #[serde(default)]
        from: Option<String>,
        text: String,
        #[serde(default)]
        silent: bool,
    },
    PeerSend {
        from: String,
        to: String,
        intent: String,
        #[serde(default)]
        thread: Option<String>,
        text: String,
        #[serde(default)]
        silent: bool,
    },
    CloneSpawn {
        owner: String,
        name: String,
        engine: String,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        effort: Option<String>,
        #[serde(default)]
        auto_archive_mins: Option<u32>,
        #[serde(default)]
        transport: Option<String>,
        #[serde(default)]
        desktop: bool,
        #[serde(default)]
        project_id: Option<String>,
        #[serde(default)]
        mirror_desktop_turns: bool,
        #[serde(default)]
        mirror_scope: Option<String>,
        brief: String,
    },
    CloneList {
        #[serde(default)]
        owner: Option<String>,
        #[serde(default)]
        all: bool,
    },
    CloneLink {
        clone_a: String,
        clone_b: String,
    },
    CloneUnlink {
        clone_a: String,
        clone_b: String,
    },
    CloneArchive {
        clone_id: String,
        #[serde(default)]
        summary: Option<String>,
    },
    CloneRevive {
        clone_id: String,
    },
    CloneAdopt {
        owner: String,
        name: String,
        #[serde(default)]
        thread_id: Option<u64>,
        #[serde(default)]
        cwd: Option<PathBuf>,
        #[serde(default)]
        trust_domain: Option<String>,
        #[serde(default)]
        slug: Option<String>,
        #[serde(default)]
        engine: Option<String>,
        #[serde(default)]
        session_id: Option<String>,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        effort: Option<String>,
        #[serde(default)]
        fork: bool,
        #[serde(default)]
        desktop_actor: Option<String>,
        #[serde(default)]
        desktop_conversation: Option<String>,
        #[serde(default)]
        desktop_transcript_path: Option<PathBuf>,
        #[serde(default)]
        auto_archive_mins: Option<u32>,
        #[serde(default)]
        transport: Option<String>,
        #[serde(default)]
        mirror_desktop_turns: bool,
        #[serde(default)]
        mirror_scope: Option<String>,
        #[serde(default)]
        desktop_delivery: Option<String>,
    },
    CloneMirror {
        clone_id: String,
        enabled: bool,
        #[serde(default)]
        scope: Option<String>,
    },
    CloneDesktopDelivery {
        clone_id: String,
        delivery: String,
    },
    SidecarPoll {
        #[serde(default)]
        timeout_secs: Option<u64>,
        #[serde(default)]
        version: Option<String>,
    },
    SidecarAck {
        actor: String,
        msg_id: u64,
        ok: bool,
        #[serde(default)]
        error: Option<String>,
    },
    SidecarStateReport {
        states: Vec<SidecarConvState>,
    },
    SidecarCommandResult {
        cmd_id: u64,
        ok: bool,
        #[serde(default)]
        error: Option<String>,
        #[serde(default)]
        payload: Option<Value>,
    },
    SidecarMetadata {
        target: String,
    },
    CloneSwitch {
        clone_id: String,
        engine: String,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        effort: Option<String>,
        #[serde(default)]
        handoff: Option<String>,
        #[serde(default)]
        handoff_summary: bool,
    },
    HandoffExport {
        target: String,
        #[serde(default)]
        engine: Option<String>,
        #[serde(default)]
        search: Option<String>,
        #[serde(default)]
        last: Option<usize>,
    },
    IrSearch {
        target: String,
        query: String,
        #[serde(default)]
        kind: Option<String>,
        #[serde(default)]
        limit: Option<usize>,
    },
    IrShow {
        target: String,
        #[serde(default)]
        last: Option<usize>,
        #[serde(default)]
        from_seq: Option<u64>,
        #[serde(default)]
        to_seq: Option<u64>,
        #[serde(default)]
        include_tools: bool,
    },
    IrInspect {
        target: String,
        #[serde(default)]
        refresh: bool,
    },
    TeleportPlan {
        clone_id: String,
        target_node: String,
        #[serde(default)]
        target_owner: Option<String>,
        #[serde(default)]
        target_engine: Option<String>,
        #[serde(default)]
        target_cwd: Option<String>,
        #[serde(default)]
        skip_engine_check: bool,
    },
    TeleportRun {
        clone_id: String,
        target_node: String,
        #[serde(default)]
        target_owner: Option<String>,
        #[serde(default)]
        target_engine: Option<String>,
        #[serde(default)]
        target_cwd: Option<String>,
        #[serde(default)]
        target_thread_id: Option<u64>,
        #[serde(default)]
        stage_only: bool,
        #[serde(default)]
        allow_degraded: bool,
        #[serde(default)]
        soak_hours: Option<u64>,
        #[serde(default)]
        skip_engine_check: bool,
    },
    TeleportVerify {
        teleport_id: String,
        #[serde(default)]
        skip_engine_check: bool,
    },
    TeleportCutover {
        teleport_id: String,
        #[serde(default)]
        soak_hours: Option<u64>,
    },
    TeleportRollback {
        teleport_id: String,
    },
    TeleportCommit {
        teleport_id: String,
    },
    TeleportExport {
        clone_id: String,
        output: PathBuf,
        #[serde(default)]
        passphrase_env: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        passphrase: Option<String>,
        #[serde(default)]
        target_engine: Option<String>,
        #[serde(default)]
        allow_degraded: bool,
    },
    TeleportImport {
        input: PathBuf,
        #[serde(default)]
        owner: Option<String>,
        #[serde(default)]
        attach_clone_id: Option<String>,
        #[serde(default)]
        passphrase_env: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        passphrase: Option<String>,
        #[serde(default)]
        target_cwd: Option<PathBuf>,
        #[serde(default)]
        target_engine: Option<String>,
        #[serde(default)]
        target_thread_id: Option<u64>,
        #[serde(default)]
        activate: bool,
        #[serde(default)]
        skip_engine_check: bool,
    },
    TeleportBackfill {
        clone_id: String,
        target_node: String,
        target_clone_id: String,
        #[serde(default)]
        allow_degraded: bool,
    },
    TeleportStatus {
        #[serde(default)]
        teleport_id: Option<String>,
    },
    Members {
        actor: String,
        #[serde(default)]
        channel: Option<String>,
        #[serde(default)]
        include_bots: bool,
        #[serde(default)]
        refresh: bool,
    },
    CloneRename {
        clone_id: String,
        name: String,
    },
    CloneTransport {
        clone_id: String,
        transport: String,
    },
    Ask {
        actor: String,
        title: String,
        #[serde(default)]
        body: Option<String>,
        #[serde(default)]
        channel: Option<String>,
        #[serde(default)]
        options: Vec<String>,
        #[serde(default)]
        confirm: bool,
        #[serde(default)]
        danger: bool,
        #[serde(default)]
        timeout_secs: Option<u64>,
    },
    FederationStatus,
    Drain {
        #[serde(default)]
        timeout_secs: Option<u64>,
        #[serde(default)]
        wait_idle_secs: Option<u64>,
        #[serde(default)]
        cancel: bool,
        #[serde(default)]
        headless_only: bool,
    },
    Reload,
    IngressTestHeader {
        header: String,
        #[serde(default)]
        token_id: Option<String>,
    },
    Shutdown {
        #[serde(default)]
        grace_secs: Option<u64>,
    },
    DeliverySet {
        target: String,
        delivery: String,
    },
    Status,
    SessionRotate {
        target: String,
        #[serde(default)]
        engine: Option<String>,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        title: Option<String>,
        #[serde(default)]
        handoff: Option<String>,
        #[serde(default)]
        archive_old: bool,
    },
    WakeAdd {
        from: String,
        #[serde(default)]
        to: Option<String>,
        #[serde(default)]
        at: Option<String>,
        #[serde(default)]
        in_secs: Option<u64>,
        #[serde(default)]
        intent: Option<String>,
        #[serde(default)]
        title: Option<String>,
        body: String,
    },
    WakeList {
        #[serde(default)]
        actor: Option<String>,
        #[serde(default)]
        all: bool,
    },
    WakeCancel {
        id: String,
    },
    CockpitSeen {
        #[serde(default)]
        target: Option<String>,
        #[serde(default)]
        all: bool,
    },
}

pub const WAIT_RECONNECT_INITIAL: Duration = Duration::from_millis(500);
pub const WAIT_RECONNECT_MAX: Duration = Duration::from_secs(2);
pub const WAIT_RECONNECT_WINDOW: Duration = Duration::from_secs(60);
pub const WAIT_HEALTHY_CONNECTION_RESET: Duration = Duration::from_secs(5);

pub(super) fn is_transient_wait_ipc_error(err: &str) -> bool {
    matches!(
        err,
        "desktop_socket_connect" | "desktop_ipc_write" | "desktop_ipc_read" | "desktop_ipc_decode"
    )
}

/// Retry loop for `batonbird wait` so daemon hot-restarts (`stopping` or brief
/// Unix-socket drops) reconnect silently and re-attach with `replace: true`.
/// Resets the retry window and backoff whenever a prior `wait` held a healthy
/// connection for at least `healthy_reset`, preventing later restarts from
/// inheriting an exhausted retry budget.
#[allow(clippy::too_many_arguments)]
pub fn wait_with_reconnect_policy_with_clock<CallFn, SleepFn, NowFn>(
    bot: &str,
    initial_replace: bool,
    timeout_secs: Option<u64>,
    max_window: Duration,
    healthy_reset: Duration,
    stopping: &AtomicBool,
    mut call: CallFn,
    mut sleep_fn: SleepFn,
    mut now_fn: NowFn,
) -> Result<Value>
where
    CallFn: FnMut(DesktopIpcRequest) -> Result<Value>,
    SleepFn: FnMut(Duration),
    NowFn: FnMut() -> Instant,
{
    let mut replace = initial_replace;
    let mut delay = WAIT_RECONNECT_INITIAL;
    let mut retry_started: Option<Instant> = None;

    loop {
        if stopping.load(Ordering::Acquire) {
            return Ok(json!({"ok": false, "error": "stopping"}));
        }
        let req = DesktopIpcRequest::Wait {
            bot: bot.to_owned(),
            replace,
            timeout_secs,
        };
        let call_started = now_fn();
        let outcome = call(req);
        let retryable = match &outcome {
            Ok(resp) => {
                if resp["ok"] == true {
                    return outcome;
                }
                resp["error"].as_str() == Some("stopping")
            }
            Err(err) => is_transient_wait_ipc_error(err),
        };
        if !retryable || stopping.load(Ordering::Acquire) {
            return outcome;
        }
        let now = now_fn();
        if now.saturating_duration_since(call_started) >= healthy_reset {
            retry_started = None;
            delay = WAIT_RECONNECT_INITIAL;
        }
        let started = *retry_started.get_or_insert(now);
        let elapsed = now.saturating_duration_since(started);
        if elapsed >= max_window {
            return outcome;
        }
        let wait_for = delay.min(max_window.saturating_sub(elapsed));
        sleep_fn(wait_for);
        delay = (delay * 2).min(WAIT_RECONNECT_MAX);
        // Always re-attach with replace=true after a transient restart/disconnect.
        replace = true;
    }
}

/// Backward-compatible wrapper using `WAIT_HEALTHY_CONNECTION_RESET` and `Instant::now`.
pub fn wait_with_reconnect_policy<CallFn, SleepFn>(
    bot: &str,
    initial_replace: bool,
    timeout_secs: Option<u64>,
    max_window: Duration,
    stopping: &AtomicBool,
    call: CallFn,
    sleep_fn: SleepFn,
) -> Result<Value>
where
    CallFn: FnMut(DesktopIpcRequest) -> Result<Value>,
    SleepFn: FnMut(Duration),
{
    wait_with_reconnect_policy_with_clock(
        bot,
        initial_replace,
        timeout_secs,
        max_window,
        WAIT_HEALTHY_CONNECTION_RESET,
        stopping,
        call,
        sleep_fn,
        Instant::now,
    )
}

/// Default production wrapper for `batonbird wait` with seamless restart reconnect.
pub fn wait_with_reconnect(
    socket_path: &Path,
    bot: &str,
    replace: bool,
    timeout_secs: Option<u64>,
    stopping: &AtomicBool,
) -> Result<Value> {
    wait_with_reconnect_policy(
        bot,
        replace,
        timeout_secs,
        WAIT_RECONNECT_WINDOW,
        stopping,
        |req| ipc_call(socket_path, &req),
        |dur| {
            let deadline = Instant::now() + dur;
            while !stopping.load(Ordering::Acquire) && Instant::now() < deadline {
                let remain = deadline.saturating_duration_since(Instant::now());
                thread::sleep(remain.min(Duration::from_millis(100)));
            }
        },
    )
}

pub(super) fn peer_uid_matches(stream: &IpcStream) -> bool {
    stream.peer_authorized()
}

/// Wake a blocking local IPC listener after setting `stopping = true`.
pub fn wake_ipc_server(socket_path: &Path) {
    wake_ipc_listener(socket_path);
}

pub(super) struct ConnGuard<'a>(&'a AtomicUsize);

impl Drop for ConnGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(super) fn try_reserve_conn(counter: &AtomicUsize, cap: usize) -> bool {
    let mut cur = counter.load(Ordering::Acquire);
    loop {
        if cur >= cap {
            return false;
        }
        match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(next) => cur = next,
        }
    }
}

/// Bind a `0600` blocking Unix domain socket listener (zero idle polling) and
/// accept single-line JSON IPC requests with bounded read timeout and split
/// concurrency quotas (`MAX_WAIT_IPC_CONNS` for long-lived `wait` calls,
/// reserving at least `32` guaranteed slots for short control commands).
pub fn spawn_ipc_server<F>(
    socket_path: PathBuf,
    stopping: Arc<AtomicBool>,
    handler: Arc<F>,
) -> Result<thread::JoinHandle<()>>
where
    F: Fn(DesktopIpcRequest) -> Value + Send + Sync + 'static,
{
    spawn_ipc_server_with_split_limits(
        socket_path,
        stopping,
        handler,
        IPC_FIRST_LINE_READ_TIMEOUT,
        MAX_CONCURRENT_IPC_CONNS,
        MAX_WAIT_IPC_CONNS,
    )
}

pub fn spawn_ipc_server_with_limits<F>(
    socket_path: PathBuf,
    stopping: Arc<AtomicBool>,
    handler: Arc<F>,
    read_timeout: Duration,
    max_conns: usize,
) -> Result<thread::JoinHandle<()>>
where
    F: Fn(DesktopIpcRequest) -> Value + Send + Sync + 'static,
{
    spawn_ipc_server_with_split_limits(
        socket_path,
        stopping,
        handler,
        read_timeout,
        max_conns,
        max_conns,
    )
}

pub fn spawn_ipc_server_with_split_limits<F>(
    socket_path: PathBuf,
    stopping: Arc<AtomicBool>,
    handler: Arc<F>,
    read_timeout: Duration,
    max_conns: usize,
    max_wait_conns: usize,
) -> Result<thread::JoinHandle<()>>
where
    F: Fn(DesktopIpcRequest) -> Value + Send + Sync + 'static,
{
    let mut listener = IpcListener::bind(&socket_path)?;

    let active_conns = Arc::new(AtomicUsize::new(0));
    let active_wait_conns = Arc::new(AtomicUsize::new(0));
    let cap = max_conns.max(1);
    let wait_cap = max_wait_conns.min(cap);
    let handle = thread::Builder::new()
        .name("desktop-ipc".to_owned())
        .spawn(move || {
            loop {
                let Ok(mut stream) = listener.accept() else {
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    continue;
                };
                if stopping.load(Ordering::Acquire) {
                    break;
                }
                if !peer_uid_matches(&stream) {
                    continue;
                }
                if !try_reserve_conn(&active_conns, cap) {
                    set_stream_write_timeout(&mut stream, Some(Duration::from_millis(500)));
                    let _ = stream.write_all(b"{\"ok\":false,\"error\":\"ipc_busy\"}\n");
                    let _ = stream.flush();
                    let _ = stream.shutdown_write();
                    continue;
                }
                let h = Arc::clone(&handler);
                let conns = Arc::clone(&active_conns);
                let wait_conns = Arc::clone(&active_wait_conns);
                thread::spawn(move || {
                    let _guard = ConnGuard(&conns);
                    let Ok(mut cloned) = stream.try_clone() else {
                        return;
                    };
                    set_stream_read_timeout(&mut cloned, Some(read_timeout));
                    let mut reader = BufReader::new(cloned);
                    let mut line = String::new();
                    if reader
                        .by_ref()
                        .take(MAX_IPC_LINE_BYTES)
                        .read_line(&mut line)
                        .is_err()
                    {
                        return;
                    }
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        return;
                    }
                    let reply = match serde_json::from_str::<DesktopIpcRequest>(trimmed) {
                        Ok(req) if matches!(req, DesktopIpcRequest::Wait { .. }) => {
                            if !try_reserve_conn(&wait_conns, wait_cap) {
                                json!({"ok": false, "error": "ipc_busy"})
                            } else {
                                let _wait_guard = ConnGuard(&wait_conns);
                                h(req)
                            }
                        }
                        Ok(req) => h(req),
                        Err(_) => json!({"ok": false, "error": "invalid_ipc_request"}),
                    };
                    set_stream_write_timeout(&mut stream, Some(IPC_WRITE_TIMEOUT));
                    if let Ok(bytes) = serde_json::to_vec(&reply) {
                        let _ = stream.write_all(&bytes);
                        let _ = stream.write_all(b"\n");
                        let _ = stream.flush();
                    }
                });
            }
        })
        .map_err(|_| "desktop_ipc_thread")?;
    Ok(handle)
}

/// Default socket path for CLI subcommands (`BATONBIRD_DESKTOP_SOCKET` / `BATONBIRD_HOME`).
pub fn default_desktop_socket_path() -> PathBuf {
    crate::platform::paths::default_desktop_socket_path()
}

/// Send one JSON IPC request over `socket_path` and decode the JSON response.
fn ipc_exchange(mut stream: IpcStream, req: &DesktopIpcRequest) -> Result<Value> {
    let mut bytes = serde_json::to_vec(req).map_err(|_| "desktop_ipc_encode")?;
    bytes.push(b'\n');
    let write_res = stream.write_all(&bytes).and_then(|_| stream.flush());
    let early_close = match write_res {
        Ok(()) => false,
        Err(e) if is_early_write_close(&e) => true,
        Err(_) => return Err("desktop_ipc_write"),
    };
    let reader = BufReader::new(stream);
    let mut line = String::new();
    if reader
        .take(MAX_IPC_LINE_BYTES)
        .read_line(&mut line)
        .is_err()
    {
        return Err(if early_close {
            "desktop_ipc_write"
        } else {
            "desktop_ipc_read"
        });
    }
    serde_json::from_str::<Value>(line.trim()).map_err(|_| {
        if early_close {
            "desktop_ipc_write"
        } else {
            "desktop_ipc_decode"
        }
    })
}

pub fn ipc_call(socket_path: &Path, req: &DesktopIpcRequest) -> Result<Value> {
    let stream = connect_ipc(socket_path, None)?;
    ipc_exchange(stream, req)
}

/// Send one JSON IPC request with explicit read/write timeouts so UI handlers never block.
pub fn ipc_call_with_timeout(
    socket_path: &Path,
    req: &DesktopIpcRequest,
    timeout: Duration,
) -> Result<Value> {
    let stream = connect_ipc(socket_path, Some(timeout))?;
    ipc_exchange(stream, req)
}
