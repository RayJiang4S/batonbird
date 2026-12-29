//! Persistent AGY `acp --stdio` session pool driver with process-group isolation,
//! idle reaping, config-fingerprint invalidation, native `Steer` (handling early
//! `end_turn` responses on superseded `session/prompt` calls), dynamic model sync,
//! graceful `session/cancel`, and strict fail-closed disconnect semantics.
use super::{
    engines::EngineTurnOutput,
    persistent_watchdog::{
        BoundedLineRead, INTERRUPT_GRACE_TIMEOUT, MAX_LINE_BYTES, MAX_OUTPUT_CHARS,
        PersistentTurnWatchdog, RPC_HANDSHAKE_TIMEOUT, SIGTERM_GRACE_TIMEOUT, SteerOutcome,
        kill_process_group, read_bounded_line_checked, send_raw_json,
    },
    session_pool::EngineSessionPool,
};

/// Optional best-effort fail-open parser for AGY ACP server `CallWithRetry` log lines.
/// Deliberately ignores `machine_generate.go` / `Run: attempt` lines to avoid
/// double-counting normal-turn retries already tracked via `transcript.jsonl`.
pub(crate) fn parse_acp_log_retry_line(line: &str) -> Option<(Option<u32>, String)> {
    let marker = "CallWithRetry: attempt ";
    let pos = line.find(marker)?;
    let rest = &line[pos + marker.len()..];
    let digits_len = rest.bytes().take_while(|b| b.is_ascii_digit()).count();
    let attempt = (digits_len > 0)
        .then(|| rest[..digits_len].parse::<u32>().ok().filter(|&n| n > 0))
        .flatten();
    let after_num = &rest[digits_len..];
    let raw_err = if let Some(fpos) = after_num.find("failed (") {
        let inner = &after_num[fpos + "failed (".len()..];
        if let Some(end) = inner.find("), retrying") {
            inner[..end].trim()
        } else if let Some(end) = inner.rfind(')') {
            inner[..end].trim()
        } else {
            inner.trim()
        }
    } else {
        after_num.trim()
    };
    let (_, clean_reason) = crate::live_trace::parse_upstream_retry_error(raw_err);
    Some((attempt, clean_reason))
}

/// Optional best-effort discovery of `~/.gemini/antigravity-cli/log/acp-server-*-<pid>.log`.
/// Fails open (returns `None`) if the internal log layout changes.
pub(crate) fn discover_agy_acp_log_path(home: &std::path::Path, pid: i32) -> Option<PathBuf> {
    if pid <= 0 {
        return None;
    }
    let dir = home.join(".gemini/antigravity-cli/log");
    let suffix = format!("-{pid}.log");
    let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with("acp-server-") && name.ends_with(&suffix) {
            let modified = entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .unwrap_or(std::time::UNIX_EPOCH);
            if best.as_ref().is_none_or(|(t, _)| modified >= *t) {
                best = Some((modified, path));
            }
        }
    }
    best.map(|(_, p)| p)
}
use crate::{
    i18n::Locale,
    lane_runtime::{
        AgyTurnSpec, Result, build_sandboxed_command, resolve_agy_acp_selection, resolve_tmpdir,
    },
    live_trace::{LiveEvent, PlanStep, redact_and_clip},
    neon::is_agy_orchestrator,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    io::{self, BufReader, Read},
    os::unix::process::CommandExt,
    path::PathBuf,
    process::{Child, ChildStdin, Stdio},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const STEER_ACK_WINDOW: Duration = Duration::from_millis(250);
#[cfg(not(test))]
const HANDSHAKE_RETRY_BACKOFFS: [Duration; 3] = [
    Duration::from_millis(1500),
    Duration::from_millis(4000),
    Duration::from_millis(8000),
];
#[cfg(test)]
const HANDSHAKE_RETRY_BACKOFFS: [Duration; 3] = [
    Duration::from_millis(50),
    Duration::from_millis(50),
    Duration::from_millis(50),
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgySessionFingerprint {
    pub executable: PathBuf,
    pub cwd: PathBuf,
    pub sandbox: bool,
    pub restricted: bool,
    pub add_dirs: Vec<PathBuf>,
    pub system_prompt_file: Option<PathBuf>,
}

impl AgySessionFingerprint {
    pub fn from_spec(spec: &AgyTurnSpec<'_>, restricted: bool) -> Self {
        Self {
            executable: spec.executable.to_path_buf(),
            cwd: spec.cwd.to_path_buf(),
            sandbox: spec.sandbox,
            restricted,
            add_dirs: spec.add_dirs.to_vec(),
            system_prompt_file: spec.system_prompt_file.map(PathBuf::from),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SteerAck {
    Pending,
    Accepted,
    Rejected,
}

type SteerAckSlot = Arc<(Mutex<SteerAck>, Condvar)>;

enum AgyTurnEvent {
    Notification { session_id: String, update: Value },
    PromptSuperseded,
    PromptCompleted { payload: Value },
    Eof,
}

struct AgyActiveTurn {
    session_id: String,
    prompt_ids: HashSet<u64>,
    latest_prompt_id: u64,
    finished: bool,
    pending_steers: HashMap<u64, SteerAckSlot>,
    event_tx: mpsc::Sender<AgyTurnEvent>,
    progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
}

struct RpcWaiter {
    response: Option<Value>,
}

type RpcSlot = Arc<(Mutex<RpcWaiter>, Condvar)>;

pub(crate) struct AgyAcpHandle {
    pub(crate) fingerprint: AgySessionFingerprint,
    pgid: i32,
    child: Mutex<Option<Child>>,
    stdin: Mutex<Option<ChildStdin>>,
    pub(crate) alive: AtomicBool,
    next_id: AtomicU64,
    pending_rpc: Mutex<HashMap<u64, RpcSlot>>,
    loaded_session_id: Mutex<Option<String>>,
    current_model_id: Mutex<Option<String>>,
    current_thought_level: Mutex<Option<String>>,
    active_turn: Mutex<Option<AgyActiveTurn>>,
    pub(crate) in_flight: AtomicBool,
    last_active_at: Mutex<Instant>,
    shutting_down: AtomicBool,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
}

fn wake_all_waiters(handle: &AgyAcpHandle) {
    if let Ok(mut pending) = handle.pending_rpc.lock() {
        for (_, slot) in pending.drain() {
            let (lk, cv) = &*slot;
            if let Ok(mut w) = lk.lock() {
                w.response = Some(Value::Null);
                cv.notify_all();
            }
        }
    }
    if let Ok(mut active) = handle.active_turn.lock()
        && let Some(mut turn) = active.take()
    {
        for (_, slot) in turn.pending_steers.drain() {
            let (lk, cv) = &*slot;
            if let Ok(mut ack) = lk.lock() {
                *ack = SteerAck::Rejected;
                cv.notify_all();
            }
        }
        let _ = turn.event_tx.send(AgyTurnEvent::Eof);
    }
}

pub(crate) fn shutdown_agy_handle(handle: Arc<AgyAcpHandle>, sigterm_grace: Duration) {
    if handle.shutting_down.swap(true, Ordering::AcqRel) {
        return;
    }
    handle.alive.store(false, Ordering::Release);
    if let Ok(mut guard) = handle.stdin.lock() {
        guard.take();
    }
    wake_all_waiters(&handle);

    kill_process_group(handle.pgid, libc::SIGTERM);
    let deadline = Instant::now() + sigterm_grace;
    let mut exited = false;
    while Instant::now() < deadline {
        if let Ok(mut cg) = handle.child.lock() {
            match cg.as_mut() {
                Some(child) => match child.try_wait() {
                    Ok(Some(_)) => {
                        cg.take();
                        exited = true;
                        break;
                    }
                    Ok(None) => {}
                    Err(_) => {
                        exited = true;
                        break;
                    }
                },
                None => {
                    exited = true;
                    break;
                }
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    if !exited {
        kill_process_group(handle.pgid, libc::SIGKILL);
        if let Ok(mut cg) = handle.child.lock()
            && let Some(mut child) = cg.take()
        {
            let _ = child.wait();
        }
    }
    kill_process_group(handle.pgid, libc::SIGKILL);
    if let Ok(mut rg) = handle.reader_thread.lock()
        && let Some(jh) = rg.take()
    {
        let _ = jh.join();
    }
}

fn handle_prompt_response(turn: &mut AgyActiveTurn, id_num: u64, val: Value) {
    if !turn.prompt_ids.remove(&id_num) {
        return;
    }
    let has_error = val.get("error").is_some_and(|e| !e.is_null());
    if has_error {
        if let Some(slot) = turn.pending_steers.remove(&id_num) {
            let (lk, cv) = &*slot;
            if let Ok(mut ack) = lk.lock() {
                *ack = SteerAck::Rejected;
                cv.notify_all();
            }
        }
        if id_num == turn.latest_prompt_id {
            if let Some(&next_latest) = turn.prompt_ids.iter().max() {
                turn.latest_prompt_id = next_latest;
            } else {
                turn.finished = true;
                let _ = turn
                    .event_tx
                    .send(AgyTurnEvent::PromptCompleted { payload: val });
            }
        }
        return;
    }

    // Successful prompt return (including early `end_turn` when superseded by a newer steer).
    if let Some(slot) = turn.pending_steers.remove(&id_num) {
        let (lk, cv) = &*slot;
        if let Ok(mut ack) = lk.lock() {
            *ack = SteerAck::Accepted;
            cv.notify_all();
        }
    }
    let newer_ids: Vec<u64> = turn
        .pending_steers
        .keys()
        .copied()
        .filter(|&sid| sid > id_num)
        .collect();
    for sid in newer_ids {
        if let Some(slot) = turn.pending_steers.remove(&sid) {
            let (lk, cv) = &*slot;
            if let Ok(mut ack) = lk.lock() {
                *ack = SteerAck::Accepted;
                cv.notify_all();
            }
        }
    }

    if id_num != turn.latest_prompt_id && !turn.prompt_ids.is_empty() {
        let _ = turn.event_tx.send(AgyTurnEvent::PromptSuperseded);
    } else {
        turn.finished = true;
        let _ = turn
            .event_tx
            .send(AgyTurnEvent::PromptCompleted { payload: val });
    }
}

impl AgyAcpHandle {
    pub(crate) fn spawn(spec: &AgyTurnSpec<'_>, restricted: bool) -> Result<Arc<Self>> {
        let fingerprint = AgySessionFingerprint::from_spec(spec, restricted);
        let mut cmd = build_sandboxed_command(spec.executable, true)?;
        cmd.current_dir(spec.cwd).env_clear();
        for name in ["HOME", "PATH", "LANG"] {
            if let Some(val) = std::env::var_os(name) {
                cmd.env(name, val);
            }
        }
        let tmpdir = std::env::var_os("TMPDIR")
            .map(PathBuf::from)
            .filter(|p| p.is_dir())
            .unwrap_or_else(|| resolve_tmpdir(Some(spec.state_dir)));
        cmd.env("TMPDIR", tmpdir)
            .arg("acp")
            .arg("--stdio")
            .arg("--dangerously-skip-permissions");
        if spec.sandbox || restricted {
            cmd.arg("--sandbox");
        }
        for dir in spec.add_dirs {
            cmd.arg("--add-dir").arg(dir);
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // SAFETY: `setpgid(0, 0)` is async-signal-safe and isolates the ACP server
        // and all descendants into their own process group for clean reaping.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) == 0 {
                    Ok(())
                } else {
                    Err(io::Error::last_os_error())
                }
            });
        }
        let mut child = cmd.spawn().map_err(|_| "spawn")?;
        let pgid = i32::try_from(child.id()).map_err(|_| "spawn")?;
        let stdin = child.stdin.take().ok_or("spawn")?;
        let stdout = child.stdout.take().ok_or("spawn")?;
        let stderr = child.stderr.take();

        if let Some(err_pipe) = stderr {
            let _ = thread::Builder::new()
                .name(format!("agy-acp-stderr-{pgid}"))
                .spawn(move || {
                    let mut buf = [0u8; 4096];
                    let mut r = err_pipe;
                    while let Ok(n) = r.read(&mut buf) {
                        if n == 0 {
                            break;
                        }
                    }
                });
        }

        let handle = Arc::new(Self {
            fingerprint,
            pgid,
            child: Mutex::new(Some(child)),
            stdin: Mutex::new(Some(stdin)),
            alive: AtomicBool::new(true),
            next_id: AtomicU64::new(1),
            pending_rpc: Mutex::new(HashMap::new()),
            loaded_session_id: Mutex::new(None),
            current_model_id: Mutex::new(None),
            current_thought_level: Mutex::new(None),
            active_turn: Mutex::new(None),
            in_flight: AtomicBool::new(false),
            last_active_at: Mutex::new(Instant::now()),
            shutting_down: AtomicBool::new(false),
            reader_thread: Mutex::new(None),
        });

        let reader_handle = Arc::clone(&handle);
        let jh = thread::Builder::new()
            .name(format!("agy-acp-rpc-{pgid}"))
            .spawn(move || {
                let mut reader = BufReader::new(stdout);
                let mut line = String::new();
                loop {
                    match read_bounded_line_checked(&mut reader, &mut line) {
                        Ok(BoundedLineRead::Eof) | Err(_) => break,
                        Ok(BoundedLineRead::Overflow(bytes)) => {
                            let _ = super::emit(json!({
                                "rpc_line_overflow": true,
                                "engine": "agy",
                                "bytes": bytes,
                                "limit": MAX_LINE_BYTES,
                            }));
                            let has_active_turn = reader_handle
                                .active_turn
                                .lock()
                                .ok()
                                .is_some_and(|a| a.is_some());
                            if !has_active_turn
                                && let Ok(mut pending) = reader_handle.pending_rpc.lock()
                            {
                                for (_, slot) in pending.drain() {
                                    let (lk, cv) = &*slot;
                                    if let Ok(mut w) = lk.lock() {
                                        w.response = Some(json!({
                                            "error": {
                                                "code": -32001,
                                                "message": "rpc_line_overflow"
                                            }
                                        }));
                                        cv.notify_all();
                                    }
                                }
                            }
                            continue;
                        }
                        Ok(BoundedLineRead::Line(_)) => {
                            let trimmed = line.trim();
                            if !trimmed.starts_with('{') {
                                continue;
                            }
                            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                                continue;
                            };
                            let has_method = val.get("method").and_then(Value::as_str);
                            let has_id = val.get("id");
                            match (has_id, has_method) {
                                (Some(id_val), None) => {
                                    if let Some(id_num) = id_val.as_u64() {
                                        let mut handled_as_prompt = false;
                                        if let Ok(mut active) = reader_handle.active_turn.lock()
                                            && let Some(turn) = active.as_mut()
                                            && turn.prompt_ids.contains(&id_num)
                                        {
                                            handled_as_prompt = true;
                                            handle_prompt_response(turn, id_num, val.clone());
                                        }
                                        if !handled_as_prompt
                                            && let Ok(mut pending) =
                                                reader_handle.pending_rpc.lock()
                                            && let Some(slot) = pending.remove(&id_num)
                                        {
                                            let (lk, cv) = &*slot;
                                            if let Ok(mut w) = lk.lock() {
                                                w.response = Some(val);
                                                cv.notify_all();
                                            }
                                        }
                                    }
                                }
                                (Some(id_val), Some(_)) => {
                                    let reply = json!({
                                        "jsonrpc": "2.0",
                                        "id": id_val,
                                        "error": {"code": -32601, "message": "unsupported"}
                                    });
                                    let _ = send_raw_json(&reader_handle.stdin, &reply);
                                }
                                (None, Some("session/update")) => {
                                    let params = val.get("params").cloned().unwrap_or(Value::Null);
                                    let sid = params["sessionId"].as_str().unwrap_or("").to_owned();
                                    let update =
                                        params.get("update").cloned().unwrap_or(Value::Null);
                                    if let Ok(active) = reader_handle.active_turn.lock()
                                        && let Some(turn) = active.as_ref()
                                    {
                                        let _ = turn.event_tx.send(AgyTurnEvent::Notification {
                                            session_id: sid,
                                            update,
                                        });
                                    }
                                }
                                (None, Some(_)) | (None, None) => {}
                            }
                        }
                    }
                }
                reader_handle.alive.store(false, Ordering::Release);
                wake_all_waiters(&reader_handle);
            })
            .map_err(|_| {
                shutdown_agy_handle(Arc::clone(&handle), SIGTERM_GRACE_TIMEOUT);
                "spawn"
            })?;
        if let Ok(mut rg) = handle.reader_thread.lock() {
            *rg = Some(jh);
        }

        let init_res = handle.rpc_call(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
            }),
            RPC_HANDSHAKE_TIMEOUT,
        );
        if init_res.is_err() {
            shutdown_agy_handle(Arc::clone(&handle), SIGTERM_GRACE_TIMEOUT);
            return Err("agy_init_failed");
        }
        Ok(handle)
    }

    fn rpc_call(&self, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        if !self.alive.load(Ordering::Acquire) {
            return Err("stream");
        }
        let id = self.next_id.fetch_add(1, Ordering::AcqRel);
        let slot = Arc::new((Mutex::new(RpcWaiter { response: None }), Condvar::new()));
        {
            let mut pending = self.pending_rpc.lock().map_err(|_| "lock")?;
            pending.insert(id, Arc::clone(&slot));
        }
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if !send_raw_json(&self.stdin, &req) {
            if let Ok(mut pending) = self.pending_rpc.lock() {
                pending.remove(&id);
            }
            return Err("stream");
        }
        let (lk, cv) = &*slot;
        let deadline = Instant::now() + timeout;
        let mut guard = lk.lock().map_err(|_| "lock")?;
        while guard.response.is_none() {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                drop(guard);
                if let Ok(mut pending) = self.pending_rpc.lock() {
                    pending.remove(&id);
                }
                return Err("rpc_timeout");
            }
            let (g, _) = cv.wait_timeout(guard, rem).map_err(|_| "lock")?;
            guard = g;
        }
        let resp = guard.response.take().unwrap_or(Value::Null);
        if resp.is_null() {
            return Err("stream");
        }
        if resp.get("error").is_some_and(|e| !e.is_null()) {
            let code = resp.pointer("/error/code").cloned().unwrap_or(Value::Null);
            let raw_msg = resp
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("");
            let _ = super::emit(json!({
                "agy_rpc_error": method,
                "code": code,
                "message": redact_and_clip(raw_msg, None, 160),
            }));
            return Err("rpc_error");
        }
        Ok(resp.get("result").cloned().unwrap_or(Value::Null))
    }

    pub(crate) fn touch(&self) {
        if let Ok(mut ts) = self.last_active_at.lock() {
            *ts = Instant::now();
        }
    }

    pub(crate) fn is_idle_expired(&self, ttl: Duration, now: Instant) -> bool {
        if self.in_flight.load(Ordering::Acquire) {
            return false;
        }
        if !self.alive.load(Ordering::Acquire) {
            return true;
        }
        self.last_active_at
            .lock()
            .map(|ts| now.saturating_duration_since(*ts) >= ttl)
            .unwrap_or(false)
    }

    pub(crate) fn has_active_turn(&self) -> bool {
        if !self.alive.load(Ordering::Acquire) || !self.in_flight.load(Ordering::Acquire) {
            return false;
        }
        self.active_turn
            .lock()
            .ok()
            .and_then(|a| {
                a.as_ref()
                    .filter(|t| !t.finished && !t.prompt_ids.is_empty())
                    .map(|_| ())
            })
            .is_some()
    }

    pub(crate) fn try_steer(&self, text: &str, _locale: Locale) -> SteerOutcome {
        let trimmed = text.trim();
        if trimmed.is_empty()
            || !self.alive.load(Ordering::Acquire)
            || !self.in_flight.load(Ordering::Acquire)
            || self.shutting_down.load(Ordering::Acquire)
        {
            return SteerOutcome::NotSteerable;
        }
        let ack_slot: SteerAckSlot = Arc::new((Mutex::new(SteerAck::Pending), Condvar::new()));
        let (req_id, progress_tx) = {
            let Ok(mut guard) = self.active_turn.lock() else {
                return SteerOutcome::NotSteerable;
            };
            let Some(turn) = guard.as_mut() else {
                return SteerOutcome::NotSteerable;
            };
            if turn.finished || turn.prompt_ids.is_empty() {
                return SteerOutcome::NotSteerable;
            }
            let id = self.next_id.fetch_add(1, Ordering::AcqRel);
            let prev_latest = turn.latest_prompt_id;
            turn.prompt_ids.insert(id);
            turn.latest_prompt_id = id;
            turn.pending_steers.insert(id, Arc::clone(&ack_slot));
            let payload = json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "session/prompt",
                "params": {
                    "sessionId": turn.session_id,
                    "prompt": [{"type": "text", "text": trimmed}],
                }
            });
            if !send_raw_json(&self.stdin, &payload) {
                turn.prompt_ids.remove(&id);
                turn.latest_prompt_id = prev_latest;
                turn.pending_steers.remove(&id);
                return SteerOutcome::NotSteerable;
            }
            (id, turn.progress_tx.clone())
        };

        let (lk, cv) = &*ack_slot;
        let deadline = Instant::now() + STEER_ACK_WINDOW;
        let ack_state = {
            let Ok(mut guard) = lk.lock() else {
                return SteerOutcome::NotSteerable;
            };
            while *guard == SteerAck::Pending {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                match cv.wait_timeout(guard, rem) {
                    Ok((g, _)) => guard = g,
                    Err(_) => return SteerOutcome::NotSteerable,
                }
            }
            *guard
        };

        match ack_state {
            SteerAck::Rejected => SteerOutcome::NotSteerable,
            SteerAck::Accepted => {
                self.touch();
                if let Some(tx) = progress_tx {
                    let excerpt = redact_and_clip(trimmed, None, 56);
                    let _ = tx.try_send(LiveEvent::SteerInjected {
                        excerpt: (!excerpt.is_empty()).then_some(excerpt),
                    });
                }
                SteerOutcome::Steered
            }
            SteerAck::Pending => {
                if !self.alive.load(Ordering::Acquire) || self.shutting_down.load(Ordering::Acquire)
                {
                    return SteerOutcome::NotSteerable;
                }
                if let Ok(mut guard) = self.active_turn.lock()
                    && let Some(turn) = guard.as_mut()
                {
                    turn.pending_steers.remove(&req_id);
                }
                self.touch();
                if let Some(tx) = progress_tx {
                    let excerpt = redact_and_clip(trimmed, None, 56);
                    let _ = tx.try_send(LiveEvent::SteerInjected {
                        excerpt: (!excerpt.is_empty()).then_some(excerpt),
                    });
                }
                SteerOutcome::Steered
            }
        }
    }

    fn sync_model_and_effort(
        &self,
        scope_id: &str,
        session_id: &str,
        model: &str,
        effort: Option<&str>,
    ) -> Result<()> {
        let model_changed = self
            .current_model_id
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .as_deref()
            != Some(model);
        if model_changed {
            let primary = self.rpc_call(
                "session/set_model",
                json!({"sessionId": session_id, "modelId": model}),
                RPC_HANDSHAKE_TIMEOUT,
            );
            let res_val = match primary {
                Ok(v) => v,
                Err(_) => self.rpc_call(
                    "session/set_config_option",
                    json!({"sessionId": session_id, "configId": "model", "value": model}),
                    RPC_HANDSHAKE_TIMEOUT,
                )?,
            };
            if let Some(cur) = res_val
                .pointer("/models/currentModelId")
                .and_then(Value::as_str)
            {
                super::engines::verify_observed_engine_model("agy", scope_id, model, Some(cur))?;
            }
            if let Some(opts) = res_val.get("configOptions").and_then(Value::as_array)
                && let Some(cur_base) = opts
                    .iter()
                    .find(|c| c["id"].as_str() == Some("model"))
                    .and_then(|c| c["currentValue"].as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                let expected_base = if is_agy_orchestrator(model) {
                    model
                } else {
                    super::model_catalog::split_model_effort_suffix(model).0
                };
                if cur_base != expected_base {
                    let _ = super::emit(json!({
                        "engine_model_mismatch": true,
                        "engine": "agy",
                        "scope": scope_id,
                        "expected": expected_base,
                        "observed": cur_base,
                        "config_id": "model",
                    }));
                    return Err("model_mismatch");
                }
            }
            if let Ok(mut g) = self.current_model_id.lock() {
                *g = Some(model.to_owned());
            }
            if let Ok(mut g) = self.current_thought_level.lock() {
                *g = None;
            }
        }
        // Orchestrator and effort-suffixed models do not expose `thought_level` in ACP.
        if !is_agy_orchestrator(model)
            && let Some(eff) = effort
        {
            let eff_changed = self
                .current_thought_level
                .lock()
                .ok()
                .and_then(|g| g.clone())
                .as_deref()
                != Some(eff);
            if eff_changed {
                let tl_res = self.rpc_call(
                    "session/set_config_option",
                    json!({"sessionId": session_id, "configId": "thought_level", "value": eff}),
                    RPC_HANDSHAKE_TIMEOUT,
                );
                let val = match tl_res {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = super::emit(json!({
                            "agy_thought_level_failed": true,
                            "scope": scope_id,
                            "model": model,
                            "effort": eff,
                            "reason": e,
                        }));
                        return Err(e);
                    }
                };
                if let Some(opts) = val.get("configOptions").and_then(Value::as_array)
                    && let Some(actual) = opts
                        .iter()
                        .find(|c| c["id"].as_str() == Some("thought_level"))
                        .and_then(|c| c["currentValue"].as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    && actual != eff
                {
                    let _ = super::emit(json!({
                        "engine_model_mismatch": true,
                        "engine": "agy",
                        "scope": scope_id,
                        "expected_effort": eff,
                        "observed_effort": actual,
                    }));
                    return Err("model_mismatch");
                }
                if let Ok(mut g) = self.current_thought_level.lock() {
                    *g = Some(eff.to_owned());
                }
            }
        }
        Ok(())
    }
}

struct AgyOutputAccumulator {
    committed_segments: Vec<String>,
    committed_len: usize,
    current_segment: String,
    fallback_segment: Option<String>,
    saw_tool_after_text: bool,
    max_chars: usize,
}

impl AgyOutputAccumulator {
    fn new(max_chars: usize) -> Self {
        Self {
            committed_segments: Vec::new(),
            committed_len: 0,
            current_segment: String::new(),
            fallback_segment: None,
            saw_tool_after_text: false,
            max_chars,
        }
    }

    /// Record a tool/plan boundary without discarding `current_segment`, so a
    /// trailing housekeeping tool call never swallows a completed final reply.
    fn on_tool_or_plan(&mut self) {
        if !self.current_segment.trim().is_empty() {
            self.saw_tool_after_text = true;
        }
    }

    fn push_chunk(&mut self, chunk: &str) {
        if self.saw_tool_after_text {
            if chunk.trim().is_empty() {
                return;
            }
            let prev = std::mem::take(&mut self.current_segment);
            if !super::engines::is_silent_reply_sentinel(&prev) {
                self.fallback_segment = Some(prev);
            }
            self.saw_tool_after_text = false;
        }
        let budget = self.max_chars.saturating_sub(self.committed_len);
        if self.current_segment.len() + chunk.len() <= budget {
            self.current_segment.push_str(chunk);
        }
    }

    fn on_prompt_superseded(&mut self) {
        let cur = std::mem::take(&mut self.current_segment);
        let fb = self.fallback_segment.take().unwrap_or_default();
        let seg = if !cur.trim().is_empty() && !super::engines::is_silent_reply_sentinel(&cur) {
            cur
        } else if !fb.trim().is_empty() && !super::engines::is_silent_reply_sentinel(&fb) {
            fb
        } else if !cur.trim().is_empty() {
            cur
        } else {
            fb
        };
        let trimmed = seg.trim();
        if !trimmed.is_empty() {
            let sep_cost = if self.committed_segments.is_empty() {
                0
            } else {
                2
            };
            let budget = self.max_chars.saturating_sub(self.committed_len);
            if sep_cost + trimmed.len() <= budget {
                self.committed_len = self.committed_len.saturating_add(sep_cost + trimmed.len());
                self.committed_segments.push(trimmed.to_owned());
            }
        }
        self.current_segment.clear();
        self.fallback_segment = None;
        self.saw_tool_after_text = false;
    }

    fn finish(mut self) -> String {
        self.on_prompt_superseded();
        self.committed_segments.join("\n\n")
    }
}

fn extract_chunk_text(update: &Value) -> Option<String> {
    if let Some(s) = update
        .pointer("/content/text")
        .and_then(Value::as_str)
        .or_else(|| update["text"].as_str())
    {
        return (!s.is_empty()).then(|| s.to_owned());
    }
    let arr = update["content"].as_array()?;
    let joined: String = arr
        .iter()
        .filter(|p| p["type"].as_str() == Some("text"))
        .filter_map(|p| p["text"].as_str())
        .collect();
    (!joined.is_empty()).then_some(joined)
}

fn extract_plan_steps(update: &Value) -> Vec<PlanStep> {
    let Some(entries) = update["entries"].as_array() else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|e| {
            let title = e["content"]
                .as_str()
                .or_else(|| e["title"].as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())?;
            let status = e["status"].as_str().unwrap_or("pending").to_owned();
            Some(PlanStep {
                title: title.to_owned(),
                status,
            })
        })
        .collect()
}

fn tool_call_summary(update: &Value) -> (String, Option<String>) {
    let raw_kind = update["kind"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("tool_call");
    let raw_title = update["title"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let detail = raw_title
        .filter(|t| *t != raw_kind)
        .map(|t| redact_and_clip(t, None, 256));
    let kind = if raw_kind == "tool_call" {
        raw_title.unwrap_or(raw_kind).to_owned()
    } else {
        raw_kind.to_owned()
    };
    (kind, detail)
}

fn detect_schedule_tool_call(update: &Value) -> Option<(Option<u64>, bool)> {
    if let Some(raw_input) = update.get("rawInput").and_then(Value::as_object) {
        if let Some(dur_val) = raw_input.get("DurationSeconds") {
            let secs = dur_val
                .as_u64()
                .or_else(|| dur_val.as_str().and_then(|s| s.trim().parse::<u64>().ok()));
            if secs.is_some() {
                return Some((secs, false));
            }
        }
        if raw_input
            .get("CronExpression")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
        {
            return Some((None, true));
        }
    }
    for key in ["kind", "name"] {
        if let Some(raw) = update[key].as_str() {
            let low = raw.trim().to_ascii_lowercase();
            if low == "schedule" || low.ends_with(":schedule") {
                return Some((None, false));
            }
        }
    }
    if let Some(raw_title) = update["title"].as_str() {
        let low = raw_title.trim().to_ascii_lowercase();
        if low == "schedule"
            || low.starts_with("schedule ")
            || low.starts_with("schedule:")
            || low.starts_with("schedule(")
            || low.starts_with("timer:")
            || low.starts_with("cron:")
        {
            return Some((None, low.starts_with("cron:")));
        }
    }
    None
}

fn resolve_agy_timeout_stage(
    raw_stage: &'static str,
    last_tool: Option<&str>,
    open_schedule_calls: &HashSet<String>,
    active_schedule_unbounded: bool,
    active_schedule_until: Option<Instant>,
    now: Instant,
) -> &'static str {
    let has_active_schedule = last_tool == Some("schedule")
        || !open_schedule_calls.is_empty()
        || active_schedule_unbounded
        || active_schedule_until.is_some_and(|until| now < until);
    if raw_stage == "idle_timeout" && has_active_schedule {
        "idle_timeout_schedule"
    } else {
        raw_stage
    }
}

fn is_agy_substantive_update(update: &Value) -> bool {
    matches!(
        update["sessionUpdate"].as_str().unwrap_or(""),
        "tool_call"
            | "tool_call_update"
            | "agent_message_chunk"
            | "agent_thought_chunk"
            | "plan"
            | "turn_completed"
    )
}

fn read_last_agy_planner_model_after(path: &std::path::Path, start_offset: u64) -> Option<String> {
    use std::io::{BufRead, Seek, SeekFrom};
    const MAX_SCAN_BYTES: u64 = 256 * 1024;
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    if len <= start_offset {
        return None;
    }
    let seek_to = if len.saturating_sub(start_offset) > MAX_SCAN_BYTES {
        len.saturating_sub(MAX_SCAN_BYTES)
    } else {
        start_offset
    };
    file.seek(SeekFrom::Start(seek_to)).ok()?;
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut last_model: Option<String> = None;
    loop {
        line.clear();
        let n = reader.read_line(&mut line).ok()?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if !trimmed.contains("\"PLANNER_RESPONSE\"") {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if v["type"].as_str() == Some("PLANNER_RESPONSE")
            && let Some(m) = v["model"].as_str().map(str::trim).filter(|s| !s.is_empty())
        {
            last_model = Some(m.to_owned());
        }
    }
    last_model
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_agy_turn_on_pool(
    pool: &EngineSessionPool,
    scope_id: &str,
    spec: &AgyTurnSpec<'_>,
    restricted: bool,
    prompt: &str,
    existing_sid: Option<&str>,
    fork_session: bool,
    system_prompt_append: Option<&str>,
    progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
    running: &dyn Fn() -> bool,
    mut on_first_step: impl FnMut(),
    max_wall: Option<Duration>,
) -> Result<EngineTurnOutput> {
    let resolved = resolve_agy_acp_selection(spec)?;
    if is_agy_orchestrator(&resolved.model)
        && resolved
            .planner
            .as_deref()
            .is_some_and(|p| crate::neon::default_planner_for_agy_model(&resolved.model) != Some(p))
    {
        let _ = super::emit(json!({
            "engine_model_mismatch": true,
            "engine": "agy",
            "scope": scope_id,
            "expected": resolved.model,
            "expected_planner": resolved.planner,
            "reason": "acp_custom_orchestrator_planner_unsupported",
        }));
        return Err("model_mismatch");
    }
    if !running() {
        return Err("inactive");
    }
    struct AgyInFlightReset(Arc<AgyAcpHandle>);
    impl Drop for AgyInFlightReset {
        fn drop(&mut self) {
            if let Ok(mut active) = self.0.active_turn.lock()
                && let Some(mut turn) = active.take()
            {
                for (_, slot) in turn.pending_steers.drain() {
                    let (lk, cv) = &*slot;
                    if let Ok(mut ack) = lk.lock() {
                        *ack = SteerAck::Rejected;
                        cv.notify_all();
                    }
                }
            }
            self.0.in_flight.store(false, Ordering::Release);
            self.0.touch();
        }
    }

    let trimmed_sid = existing_sid.map(str::trim).filter(|s| !s.is_empty());
    let cwd_str = spec.cwd.to_string_lossy();
    let mut handshaked: Option<(Arc<AgyAcpHandle>, AgyInFlightReset, String)> = None;
    for attempt in 0..=HANDSHAKE_RETRY_BACKOFFS.len() {
        let handle = match pool.acquire_or_spawn_agy(scope_id, spec, restricted) {
            Ok(h) => h,
            Err(err) => {
                if let Some(&backoff) = HANDSHAKE_RETRY_BACKOFFS.get(attempt)
                    && running()
                    && matches!(err, "rpc_error" | "rpc_timeout" | "stream")
                {
                    let _ = super::emit(json!({
                        "agy_handshake_retry": true,
                        "scope": scope_id,
                        "reason": err,
                        "attempt": attempt + 1,
                    }));
                    if let Some(ref tx) = progress_tx {
                        let _ = tx.try_send(LiveEvent::UpstreamRetry {
                            attempt: Some((attempt + 1) as u32),
                            reason: err.to_owned(),
                        });
                    }
                    let deadline = Instant::now() + backoff;
                    while Instant::now() < deadline {
                        if !running() {
                            return Err("inactive");
                        }
                        thread::sleep(Duration::from_millis(50));
                    }
                    continue;
                }
                return Err(err);
            }
        };
        let inflight = AgyInFlightReset(Arc::clone(&handle));
        let loaded = handle.loaded_session_id.lock().ok().and_then(|g| g.clone());
        let handshake_res: Result<String> = (|| {
            let (session_id, initial_model) = if fork_session && let Some(sid) = trimmed_sid {
                let res = handle.rpc_call(
                    "session/fork",
                    json!({"sessionId": sid, "cwd": cwd_str, "mcpServers": []}),
                    RPC_HANDSHAKE_TIMEOUT,
                )?;
                let new_sid = res["sessionId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .ok_or("agy_session_id_missing")?;
                let cur_model = res
                    .pointer("/models/currentModelId")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                (new_sid, cur_model)
            } else if let Some(sid) = trimmed_sid {
                if loaded.as_deref() == Some(sid) {
                    let cur_model = handle.current_model_id.lock().ok().and_then(|g| g.clone());
                    (sid.to_owned(), cur_model)
                } else {
                    let res = handle.rpc_call(
                        "session/resume",
                        json!({"sessionId": sid, "cwd": cwd_str, "mcpServers": []}),
                        RPC_HANDSHAKE_TIMEOUT,
                    )?;
                    let resumed_sid = res["sessionId"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .unwrap_or_else(|| sid.to_owned());
                    let cur_model = res
                        .pointer("/models/currentModelId")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    (resumed_sid, cur_model)
                }
            } else {
                let mut params = json!({"cwd": cwd_str, "mcpServers": []});
                if let Some(append) = system_prompt_append
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    params["_meta"] = json!({"antigravity": {"systemPrompt": {"append": append}}});
                }
                let res = handle.rpc_call("session/new", params, RPC_HANDSHAKE_TIMEOUT)?;
                let new_sid = res["sessionId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .ok_or("agy_session_id_missing")?;
                let cur_model = res
                    .pointer("/models/currentModelId")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                (new_sid, cur_model)
            };

            if let Ok(mut g) = handle.loaded_session_id.lock() {
                *g = Some(session_id.clone());
            }
            if loaded.as_deref() != Some(session_id.as_str())
                && let Ok(mut g) = handle.current_model_id.lock()
            {
                *g = initial_model;
            }
            handle.sync_model_and_effort(
                scope_id,
                &session_id,
                &resolved.model,
                resolved.effort.as_deref(),
            )?;
            Ok(session_id)
        })();

        match handshake_res {
            Ok(session_id) => {
                if attempt > 0
                    && let Some(ref tx) = progress_tx
                {
                    let _ = tx.try_send(LiveEvent::UpstreamRecovered);
                }
                handshaked = Some((handle, inflight, session_id));
                break;
            }
            Err(err) => {
                drop(inflight);
                pool.evict_scope(scope_id);
                if let Some(&backoff) = HANDSHAKE_RETRY_BACKOFFS.get(attempt)
                    && running()
                    && matches!(err, "rpc_error" | "rpc_timeout" | "stream")
                {
                    let _ = super::emit(json!({
                        "agy_handshake_retry": true,
                        "scope": scope_id,
                        "reason": err,
                        "attempt": attempt + 1,
                    }));
                    if let Some(ref tx) = progress_tx {
                        let _ = tx.try_send(LiveEvent::UpstreamRetry {
                            attempt: Some((attempt + 1) as u32),
                            reason: err.to_owned(),
                        });
                    }
                    let deadline = Instant::now() + backoff;
                    while Instant::now() < deadline {
                        if !running() {
                            return Err("inactive");
                        }
                        thread::sleep(Duration::from_millis(50));
                    }
                    continue;
                }
                return Err(err);
            }
        }
    }
    let Some((handle, _inflight, session_id)) = handshaked else {
        return Err("stream");
    };

    if let Some(ref tx) = progress_tx {
        let _ = tx.try_send(LiveEvent::ModelInfo {
            model: resolved.model.clone(),
        });
    }

    // Register active turn & prompt ID BEFORE writing `session/prompt` to stdin.
    let (event_tx, event_rx) = mpsc::channel();
    let req_id = handle.next_id.fetch_add(1, Ordering::AcqRel);
    {
        let mut active = handle.active_turn.lock().map_err(|_| "lock")?;
        let mut prompt_ids = HashSet::new();
        prompt_ids.insert(req_id);
        *active = Some(AgyActiveTurn {
            session_id: session_id.clone(),
            prompt_ids,
            latest_prompt_id: req_id,
            finished: false,
            pending_steers: HashMap::new(),
            event_tx,
            progress_tx: progress_tx.clone(),
        });
    }
    let prompt_req = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "method": "session/prompt",
        "params": {
            "sessionId": session_id,
            "prompt": [{"type": "text", "text": prompt}],
        }
    });
    if !send_raw_json(&handle.stdin, &prompt_req) {
        drop(_inflight);
        pool.evict_scope(scope_id);
        return Err("stream");
    }

    let mut step_map: HashMap<String, u64> = HashMap::new();
    let mut completed_steps: HashSet<String> = HashSet::new();
    let mut next_step: u64 = 1;
    let mut last_tool: Option<String> = None;
    let mut open_schedule_calls: HashSet<String> = HashSet::new();
    let mut active_schedule_until: Option<Instant> = None;
    let mut active_schedule_unbounded = false;
    let mut output_acc = AgyOutputAccumulator::new(MAX_OUTPUT_CHARS);
    let mut output_bytes: u64 = 0;
    let mut cancel_sent_at: Option<Instant> = None;
    let transcript_path = std::env::var_os("HOME")
        .map(PathBuf::from)
        .and_then(|h| super::context_tokens::agy_headless_transcript_path(&h, &session_id));
    let pre_turn_transcript_len = transcript_path
        .as_deref()
        .and_then(|p| std::fs::metadata(p).ok())
        .map(|m| m.len())
        .unwrap_or(0);
    let acp_log_path = std::env::var_os("HOME")
        .map(PathBuf::from)
        .and_then(|h| discover_agy_acp_log_path(&h, handle.pgid));
    let mut watchdog = PersistentTurnWatchdog::new(Instant::now(), transcript_path.clone())
        .with_retry_log(acp_log_path, parse_acp_log_retry_line);
    if let Some(mw) = max_wall {
        watchdog = watchdog.with_max_wall(mw);
    }

    loop {
        let now = Instant::now();
        if !running() {
            match cancel_sent_at {
                None => {
                    cancel_sent_at = Some(now);
                    let cancel_notif = json!({
                        "jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": {"sessionId": session_id},
                    });
                    let _ = send_raw_json(&handle.stdin, &cancel_notif);
                }
                Some(sent) if now.saturating_duration_since(sent) >= INTERRUPT_GRACE_TIMEOUT => {
                    drop(_inflight);
                    pool.evict_scope(scope_id);
                    return Err("cancelled");
                }
                Some(_) => {}
            }
        } else if let Err(raw_stage) = watchdog.poll(
            now,
            handle.pgid,
            output_bytes,
            "agy",
            scope_id,
            progress_tx.as_ref(),
        ) {
            let stage = resolve_agy_timeout_stage(
                raw_stage,
                last_tool.as_deref(),
                &open_schedule_calls,
                active_schedule_unbounded,
                active_schedule_until,
                now,
            );
            let _ = super::emit(json!({
                "engine_timeout": true,
                "engine": "agy",
                "stage": stage,
                "last_tool": last_tool,
                "elapsed_secs": watchdog.elapsed_secs(now),
                "silent_secs": watchdog.silent_secs(now),
                "no_progress_secs": watchdog.no_progress_secs(now),
                "first_fired": watchdog.first_fired(),
                "scope": scope_id,
            }));
            drop(_inflight);
            pool.evict_scope(scope_id);
            return Err(stage);
        }

        match event_rx.recv_timeout(Duration::from_millis(150)) {
            Ok(AgyTurnEvent::Eof) => {
                // Fail-closed: NEVER replay in-flight prompt or steered messages.
                drop(_inflight);
                pool.evict_scope(scope_id);
                return Err("stream");
            }
            Ok(AgyTurnEvent::PromptSuperseded) => {
                watchdog.note_rpc_event(Instant::now(), progress_tx.as_ref());
                handle.touch();
                output_acc.on_prompt_superseded();
            }
            Ok(AgyTurnEvent::Notification {
                session_id: ev_sid,
                update,
            }) => {
                if !ev_sid.is_empty() && ev_sid != session_id {
                    continue;
                }
                watchdog.note_rpc_event_kind(
                    Instant::now(),
                    is_agy_substantive_update(&update),
                    progress_tx.as_ref(),
                );
                handle.touch();
                let kind_tag = update["sessionUpdate"].as_str().unwrap_or("");
                match kind_tag {
                    "tool_call" => {
                        output_acc.on_tool_or_plan();
                        if !watchdog.first_fired() {
                            watchdog.mark_first_fired();
                            on_first_step();
                        }
                        let call_id = update["toolCallId"]
                            .as_str()
                            .or_else(|| update["id"].as_str())
                            .unwrap_or("");
                        let idx = if !call_id.is_empty() {
                            *step_map.entry(call_id.to_owned()).or_insert_with(|| {
                                let id = next_step;
                                next_step += 1;
                                id
                            })
                        } else {
                            let id = next_step;
                            next_step += 1;
                            id
                        };
                        let (kind, detail) = tool_call_summary(&update);
                        if let Some((dur_opt, is_cron)) = detect_schedule_tool_call(&update) {
                            last_tool = Some("schedule".to_owned());
                            if !call_id.is_empty() {
                                open_schedule_calls.insert(call_id.to_owned());
                            }
                            if is_cron {
                                active_schedule_unbounded = true;
                            } else if let Some(dur) = dur_opt {
                                let until = Instant::now() + Duration::from_secs(dur);
                                active_schedule_until = Some(
                                    active_schedule_until.map_or(until, |prev| prev.max(until)),
                                );
                            }
                        } else {
                            last_tool = Some(kind.clone());
                        }
                        if let Some(ref tx) = progress_tx {
                            let _ = tx.try_send(LiveEvent::StepStart {
                                step_index: Some(idx),
                                kind,
                                detail,
                            });
                        }
                    }
                    "tool_call_update" => {
                        let call_id = update["toolCallId"]
                            .as_str()
                            .or_else(|| update["id"].as_str())
                            .unwrap_or("");
                        if let Some((dur_opt, is_cron)) = detect_schedule_tool_call(&update) {
                            last_tool = Some("schedule".to_owned());
                            if is_cron {
                                active_schedule_unbounded = true;
                            } else if let Some(dur) = dur_opt {
                                let until = Instant::now() + Duration::from_secs(dur);
                                active_schedule_until = Some(
                                    active_schedule_until.map_or(until, |prev| prev.max(until)),
                                );
                            }
                        }
                        let status = update["status"].as_str().unwrap_or("");
                        if matches!(status, "completed" | "failed" | "error" | "cancelled")
                            && !call_id.is_empty()
                        {
                            output_acc.on_tool_or_plan();
                            open_schedule_calls.remove(call_id);
                            if completed_steps.insert(call_id.to_owned())
                                && let Some(idx) = step_map.get(call_id).copied()
                                && let Some(ref tx) = progress_tx
                            {
                                let _ = tx.try_send(LiveEvent::StepDone {
                                    step_index: Some(idx),
                                    ok: status == "completed",
                                });
                            }
                        }
                    }
                    "agent_message_chunk" => {
                        if !watchdog.first_fired() {
                            watchdog.mark_first_fired();
                            on_first_step();
                        }
                        if let Some(chunk) = extract_chunk_text(&update) {
                            output_bytes = output_bytes.saturating_add(chunk.len() as u64);
                            output_acc.push_chunk(&chunk);
                            if let Some(ref tx) = progress_tx {
                                let _ = tx.try_send(LiveEvent::StreamPreview { text: chunk });
                            }
                        }
                    }
                    "agent_thought_chunk" => {
                        // Heartbeat only; never expose private thought text.
                        if !watchdog.first_fired() {
                            watchdog.mark_first_fired();
                            on_first_step();
                        }
                    }
                    "usage_update" => {
                        // Heartbeat only; resets idle timer above.
                    }
                    "plan" => {
                        let steps = extract_plan_steps(&update);
                        if !steps.is_empty() {
                            output_acc.on_tool_or_plan();
                            if let Some(ref tx) = progress_tx {
                                let _ = tx.try_send(LiveEvent::StepsUpdate { steps });
                            }
                        }
                    }
                    _ => {}
                }
            }
            Ok(AgyTurnEvent::PromptCompleted { payload }) => {
                if payload.get("error").is_some_and(|e| !e.is_null()) {
                    return Err("agy_turn_failed");
                }
                let stop_reason = payload
                    .pointer("/result/stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("end_turn");
                return match stop_reason {
                    "cancelled" => Err("cancelled"),
                    "error" | "failed" => Err("agy_turn_failed"),
                    _ => {
                        let observed_model = transcript_path.as_deref().and_then(|p| {
                            read_last_agy_planner_model_after(p, pre_turn_transcript_len)
                        });
                        if let Some(ref actual) = observed_model
                            && let Err(e) = super::engines::verify_agy_transcript_model(
                                scope_id,
                                &resolved.model,
                                resolved.planner.as_deref(),
                                actual,
                            )
                        {
                            drop(_inflight);
                            pool.evict_scope(scope_id);
                            return Err(e);
                        }
                        Ok(EngineTurnOutput {
                            text: output_acc.finish(),
                            session_id: Some(session_id),
                            observed_model: observed_model.or_else(|| Some(resolved.model.clone())),
                        })
                    }
                };
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                drop(_inflight);
                pool.evict_scope(scope_id);
                return Err("stream");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::neon::{MODEL, PLANNER};
    use std::{fs, num::NonZeroU64 as Id, os::unix::fs::PermissionsExt};

    fn write_mock_agy(dir: &std::path::Path, mode: &str) -> PathBuf {
        let script = dir.join(format!("mock-agy-{mode}.py"));
        let log_file = dir.join(format!("mock-agy-{mode}.log"));
        let pid_file = dir.join(format!("mock-agy-child-{mode}.pid"));
        let code = format!(
            r#"#!/usr/bin/env python3
import json, os, subprocess, sys, threading, time

LOG = {log_path:?}
MODE = {mode:?}
PID_FILE = {pid_path:?}
send_lock = threading.Lock()
state_lock = threading.Lock()
active_session = None
prompt_queue = []
cancelled = False

def log(obj):
    with open(LOG, "a") as f:
        f.write(json.dumps(obj) + "\n")

def send(obj):
    with send_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

def finish_send(obj):
    global in_prompt
    with state_lock:
        in_prompt = False
    send(obj)

def emit_update(sid, upd):
    send({{"jsonrpc": "2.0", "method": "session/update", "params": {{"sessionId": sid, "update": upd}}}})

def finish_prompt_chain(sid, req_id, base_text):
    global cancelled, in_prompt
    if MODE == "eof":
        time.sleep(0.08)
        os._exit(1)
    if MODE == "ignore_cancel":
        emit_update(sid, {{"sessionUpdate": "tool_call", "toolCallId": "tc-1", "kind": "execute", "title": "sleep 30"}})
        time.sleep(30)
        return
    if MODE == "cancellable":
        emit_update(sid, {{"sessionUpdate": "tool_call", "toolCallId": "tc-1", "kind": "execute", "title": "wait cancel"}})
        deadline = time.time() + 4.0
        while time.time() < deadline:
            do_cancel = False
            with state_lock:
                if cancelled:
                    cancelled = False
                    in_prompt = False
                    do_cancel = True
            if do_cancel:
                send({{"jsonrpc": "2.0", "id": req_id, "result": {{"stopReason": "cancelled"}}}})
                return
            time.sleep(0.02)
    if MODE == "spawn_grandchild":
        p = subprocess.Popen(["sleep", "60"])
        with open(PID_FILE, "w") as pf:
            pf.write(str(p.pid))
    if MODE == "intermediate_chatter":
        emit_update(sid, {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": "Starting background task..."}}}})
        emit_update(sid, {{"sessionUpdate": "tool_call", "toolCallId": "tc-1", "kind": "execute", "title": "run job"}})
        emit_update(sid, {{"sessionUpdate": "tool_call_update", "toolCallId": "tc-1", "status": "completed"}})
        emit_update(sid, {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": "Waiting for upload..."}}}})
        emit_update(sid, {{"sessionUpdate": "tool_call", "toolCallId": "tc-2", "kind": "execute", "title": "upload"}})
        emit_update(sid, {{"sessionUpdate": "tool_call_update", "toolCallId": "tc-2", "status": "completed"}})
        emit_update(sid, {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": "Final grading report."}}}})
        finish_send({{"jsonrpc": "2.0", "id": req_id, "result": {{"stopReason": "end_turn"}}}})
        return
    if MODE == "trailing_tool":
        emit_update(sid, {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": "Complete final reply."}}}})
        emit_update(sid, {{"sessionUpdate": "tool_call", "toolCallId": "tc-1", "kind": "execute", "title": "update_steps"}})
        emit_update(sid, {{"sessionUpdate": "tool_call_update", "toolCallId": "tc-1", "status": "completed"}})
        finish_send({{"jsonrpc": "2.0", "id": req_id, "result": {{"stopReason": "end_turn"}}}})
        return

    emit_update(sid, {{"sessionUpdate": "agent_thought_chunk", "content": {{"type": "text", "text": "SECRET_THOUGHT_LEAK"}}}})
    emit_update(sid, {{"sessionUpdate": "usage_update", "used": 10, "size": 100}})
    emit_update(sid, {{"sessionUpdate": "plan", "entries": [{{"content": "Verify ACP", "status": "in_progress"}}]}})
    emit_update(sid, {{"sessionUpdate": "tool_call", "toolCallId": "tc-1", "kind": "execute", "title": "echo ok"}})
    emit_update(sid, {{"sessionUpdate": "tool_call_update", "toolCallId": "tc-1", "status": "completed"}})
    emit_update(sid, {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": f"base:{{base_text}}"}}}})

    if MODE == "double_steer":
        # Wait until steer #1 arrives, return early end_turn for req_1
        deadline = time.time() + 3.0
        while time.time() < deadline:
            with state_lock:
                if len(prompt_queue) >= 1:
                    s1_id, s1_text = prompt_queue[0]
                    break
            time.sleep(0.02)
        else:
            finish_send({{"jsonrpc": "2.0", "id": req_id, "result": {{"stopReason": "end_turn"}}}})
            return
        send({{"jsonrpc": "2.0", "id": req_id, "result": {{"stopReason": "end_turn"}}}})
        emit_update(sid, {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": f"s1:{{s1_text}}"}}}})
        # Wait until steer #2 arrives, return early end_turn for req_2
        deadline = time.time() + 3.0
        while time.time() < deadline:
            with state_lock:
                if len(prompt_queue) >= 2:
                    s2_id, s2_text = prompt_queue[1]
                    break
            time.sleep(0.02)
        else:
            finish_send({{"jsonrpc": "2.0", "id": s1_id, "result": {{"stopReason": "end_turn"}}}})
            return
        send({{"jsonrpc": "2.0", "id": s1_id, "result": {{"stopReason": "end_turn"}}}})
        emit_update(sid, {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": f"s2:{{s2_text}}"}}}})
        finish_send({{"jsonrpc": "2.0", "id": s2_id, "result": {{"stopReason": "end_turn"}}}})
        return

    if MODE == "reject_steer":
        time.sleep(0.6)

    finish_send({{"jsonrpc": "2.0", "id": req_id, "result": {{"stopReason": "end_turn"}}}})

if sys.argv[1:3] != ["acp", "--stdio"]:
    sys.exit(2)

BOOT_FILE = LOG + ".boots"
try:
    with open(BOOT_FILE, "r") as bf:
        boot_num = int(bf.read().strip()) + 1
except Exception:
    boot_num = 1
with open(BOOT_FILE, "w") as bf:
    bf.write(str(boot_num))

log({{"event": "boot", "argv": sys.argv[1:], "boot_num": boot_num}})
model_id = "gemini-4-neon-high"
in_prompt = False

for raw in sys.stdin:
    req = json.loads(raw)
    log({{"method": req.get("method"), "params": req.get("params")}})
    m = req.get("method")
    rid = req.get("id")
    p = req.get("params") or {{}}
    if m == "initialize":
        send({{"jsonrpc": "2.0", "id": rid, "result": {{"protocolVersion": 1, "agentCapabilities": {{}}}}}})
    elif m == "session/new":
        active_session = "agy-fresh-uuid-1"
        send({{"jsonrpc": "2.0", "id": rid, "result": {{"sessionId": active_session, "models": {{"currentModelId": model_id}}}}}})
    elif m == "session/resume":
        active_session = p["sessionId"]
        send({{"jsonrpc": "2.0", "id": rid, "result": {{"sessionId": active_session, "models": {{"currentModelId": model_id}}}}}})
    elif m == "session/fork":
        active_session = "agy-forked-uuid-1"
        send({{"jsonrpc": "2.0", "id": rid, "result": {{"sessionId": active_session, "models": {{"currentModelId": model_id}}}}}})
    elif m == "session/set_model":
        if (MODE == "handshake_flaky_once" and boot_num == 1) or (MODE == "handshake_flaky_twice" and boot_num <= 2) or MODE == "handshake_always_fail":
            send({{"jsonrpc": "2.0", "id": rid, "error": {{"code": -32001, "message": "failed to get model config: loadCodeAssist: EOF"}}}})
        else:
            model_id = p["modelId"]
            send({{"jsonrpc": "2.0", "id": rid, "result": {{}}}})
    elif m == "session/set_config_option":
        if p.get("configId") == "model" and ((MODE == "handshake_flaky_once" and boot_num == 1) or (MODE == "handshake_flaky_twice" and boot_num <= 2) or MODE == "handshake_always_fail"):
            send({{"jsonrpc": "2.0", "id": rid, "error": {{"code": -32001, "message": "failed to get model config: loadCodeAssist: EOF"}}}})
        elif p.get("configId") == "thought_level" and "orchestrator" in model_id:
            send({{"jsonrpc": "2.0", "id": rid, "error": {{"code": -32602, "message": "not offered"}}}})
        else:
            send({{"jsonrpc": "2.0", "id": rid, "result": {{"configOptions": []}}}})
    elif m == "session/cancel":
        with state_lock:
            cancelled = True
    elif m == "session/prompt":
        if MODE == "post_prompt_fail":
            send({{"jsonrpc": "2.0", "id": rid, "error": {{"code": -32002, "message": "turn failed after prompt"}}}})
            continue
        txt = p["prompt"][0]["text"]
        sid = p["sessionId"]
        with state_lock:
            if not in_prompt:
                in_prompt = True
                prompt_queue.clear()
                cancelled = False
                def runner(s=sid, r=rid, t=txt):
                    global in_prompt
                    try:
                        finish_prompt_chain(s, r, t)
                    finally:
                        with state_lock:
                            in_prompt = False
                threading.Thread(target=runner, daemon=True).start()
            elif MODE == "reject_steer":
                send({{"jsonrpc": "2.0", "id": rid, "error": {{"code": -32000, "message": "not steerable"}}}})
            else:
                prompt_queue.append((rid, txt))
"#,
            log_path = log_file,
            mode = mode,
            pid_path = pid_file,
        );
        fs::write(&script, code).unwrap();
        let mut perms = fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script, perms).unwrap();
        script
    }

    fn base_dir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("batonbird-agy-acp-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn test_models() -> Vec<String> {
        vec![MODEL.to_owned(), PLANNER.to_owned()]
    }

    #[test]
    fn persistent_agy_resume_double_steer_and_live_trace() {
        let dir = base_dir("double-steer");
        let exe = write_mock_agy(&dir, "double_steer");
        let log_file = dir.join("mock-agy-double_steer.log");
        let pool = Arc::new(EngineSessionPool::new());
        let (tx, rx) = mpsc::sync_channel(64);
        let pool_bg = Arc::clone(&pool);
        let exe_bg = exe.clone();
        let dir_bg = dir.clone();
        let models = test_models();
        let t = thread::spawn(move || {
            let s = AgyTurnSpec {
                guild: Id::new(1).unwrap(),
                owner: Id::new(2).unwrap(),
                bot: Id::new(3).unwrap(),
                channel: Id::new(4).unwrap(),
                profile: Id::new(5).unwrap(),
                worker: Id::new(6).unwrap(),
                conversation: "11111111-2222-3333-4444-555555555555",
                models: &models,
                executable: &exe_bg,
                cwd: &dir_bg,
                state_dir: &dir_bg,
                add_dirs: std::slice::from_ref(&dir_bg),
                system_prompt_file: None,
                sandbox: true,
                model_override: None,
                planner_override: None,
                effort_override: None,
                dynamic_models: &[],
            };
            pool_bg.run_agy_turn(
                "agy-1",
                &s,
                false,
                "initial",
                Some("11111111-2222-3333-4444-555555555555"),
                false,
                None,
                Some(tx),
                &|| true,
                || {},
            )
        });
        let wd = Instant::now() + Duration::from_secs(3);
        while !pool.has_active_turn("agy-1") && Instant::now() < wd {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(pool.has_active_turn("agy-1"));
        assert_eq!(
            pool.try_steer("agy-1", "steer-one", Locale::ZhCn),
            SteerOutcome::Steered
        );
        assert_eq!(
            pool.try_steer("agy-1", "steer-two", Locale::ZhCn),
            SteerOutcome::Steered
        );
        let out = t.join().unwrap().unwrap();
        assert_eq!(
            out.session_id.as_deref(),
            Some("11111111-2222-3333-4444-555555555555")
        );
        assert_eq!(out.text, "base:initial\n\ns1:steer-one\n\ns2:steer-two");
        assert!(!out.text.contains("SECRET_THOUGHT_LEAK"));

        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, LiveEvent::SteerInjected { .. }))
                .count(),
            2
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, LiveEvent::StepStart { .. }))
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, LiveEvent::StepDone { ok: true, .. }))
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, LiveEvent::StepsUpdate { .. }))
        );
        assert!(
            !events.iter().any(|e| matches!(e, LiveEvent::StreamPreview { text } if text.contains("SECRET_THOUGHT_LEAK"))),
            "thought chunk must never leak to StreamPreview"
        );

        let logs = fs::read_to_string(&log_file).unwrap();
        assert!(logs.contains("--dangerously-skip-permissions"));
        assert!(logs.contains("--sandbox"));
        assert!(logs.contains("--add-dir"));
        assert!(logs.contains("\"session/resume\""));

        pool.shutdown_all();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_agy_new_meta_fork_dynamic_model_and_fingerprint_rebuild() {
        let dir = base_dir("meta-fork");
        let exe = write_mock_agy(&dir, "normal");
        let log_file = dir.join("mock-agy-normal.log");
        let pool = EngineSessionPool::new();
        let models = test_models();
        let dyn_models = vec![
            "gemini-4-neon-xhigh".to_owned(),
            "claude-opus-5-5-medium".to_owned(),
        ];

        let base_spec = AgyTurnSpec {
            guild: Id::new(1).unwrap(),
            owner: Id::new(2).unwrap(),
            bot: Id::new(3).unwrap(),
            channel: Id::new(4).unwrap(),
            profile: Id::new(5).unwrap(),
            worker: Id::new(6).unwrap(),
            conversation: "11111111-2222-3333-4444-555555555555",
            models: &models,
            executable: &exe,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            system_prompt_file: None,
            sandbox: true,
            model_override: None,
            planner_override: None,
            effort_override: Some("low"),
            dynamic_models: &dyn_models,
        };

        // 1. Fresh session/new injects `_meta.antigravity.systemPrompt.append`.
        let out_new = pool
            .run_agy_turn(
                "agy-2",
                &base_spec,
                false,
                "hello",
                None,
                false,
                Some("Always verify."),
                None,
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(out_new.session_id.as_deref(), Some("agy-fresh-uuid-1"));

        // 2. Dynamic model switches reuse the same process (boot count == 1).
        let xhigh_spec = AgyTurnSpec {
            model_override: Some("gemini-4-neon-xhigh"),
            effort_override: None,
            ..base_spec.clone()
        };
        let _ = pool
            .run_agy_turn(
                "agy-2",
                &xhigh_spec,
                false,
                "second",
                Some("agy-fresh-uuid-1"),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();

        let claude_spec = AgyTurnSpec {
            model_override: Some("claude-opus-5-5-medium"),
            effort_override: None,
            ..base_spec.clone()
        };
        let _ = pool
            .run_agy_turn(
                "agy-2",
                &claude_spec,
                false,
                "third",
                Some("agy-fresh-uuid-1"),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();

        // 3. session/fork returns new forked UUID.
        let out_fork = pool
            .run_agy_turn(
                "agy-2",
                &claude_spec,
                false,
                "forked",
                Some("agy-fresh-uuid-1"),
                true,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(out_fork.session_id.as_deref(), Some("agy-forked-uuid-1"));

        let logs_mid = fs::read_to_string(&log_file).unwrap();
        assert_eq!(logs_mid.matches("\"event\": \"boot\"").count(), 1);
        assert!(logs_mid.contains("Always verify."));
        assert!(logs_mid.contains("\"session/set_model\""));
        assert!(logs_mid.contains("gemini-4-neon-xhigh"));
        assert!(logs_mid.contains("claude-opus-5-5-medium"));
        assert!(logs_mid.contains("\"session/fork\""));
        assert!(
            !logs_mid.contains("\"thought_level\""),
            "orchestrator & suffixed models must never send thought_level"
        );

        // 4. Changing sandbox fingerprint spawns a fresh process (boot count == 2).
        let unsandboxed = AgyTurnSpec {
            sandbox: false,
            ..claude_spec
        };
        let _ = pool
            .run_agy_turn(
                "agy-2",
                &unsandboxed,
                false,
                "rebuild",
                Some("agy-forked-uuid-1"),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();
        let logs_end = fs::read_to_string(&log_file).unwrap();
        assert_eq!(logs_end.matches("\"event\": \"boot\"").count(), 2);

        // 5. Idle reap removes expired handle cleanly.
        assert_eq!(
            pool.reap_idle(
                Duration::from_secs(0),
                Instant::now() + Duration::from_secs(1)
            ),
            1
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_agy_reject_steer_cancel_eof_and_pgid_reap() {
        let dir = base_dir("edge");
        let pool = Arc::new(EngineSessionPool::new());
        let models = test_models();

        // 1. Unexpected EOF fails closed with Err("stream").
        let exe_eof = write_mock_agy(&dir, "eof");
        let s_eof = AgyTurnSpec {
            guild: Id::new(1).unwrap(),
            owner: Id::new(2).unwrap(),
            bot: Id::new(3).unwrap(),
            channel: Id::new(4).unwrap(),
            profile: Id::new(5).unwrap(),
            worker: Id::new(6).unwrap(),
            conversation: "11111111-2222-3333-4444-555555555555",
            models: &models,
            executable: &exe_eof,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            system_prompt_file: None,
            sandbox: true,
            model_override: None,
            planner_override: None,
            effort_override: None,
            dynamic_models: &[],
        };
        assert_eq!(
            pool.run_agy_turn(
                "eof-agy",
                &s_eof,
                false,
                "once",
                None,
                false,
                None,
                None,
                &|| true,
                || {}
            )
            .unwrap_err(),
            "stream"
        );

        // 2. Rejected steer returns NotSteerable without emitting SteerInjected.
        let exe_rej = write_mock_agy(&dir, "reject_steer");
        let (tx_rej, rx_rej) = mpsc::sync_channel(64);
        let pool_rej = Arc::clone(&pool);
        let dir_rej = dir.clone();
        let models_rej = models.clone();
        let t_rej = thread::spawn(move || {
            let s = AgyTurnSpec {
                guild: Id::new(1).unwrap(),
                owner: Id::new(2).unwrap(),
                bot: Id::new(3).unwrap(),
                channel: Id::new(4).unwrap(),
                profile: Id::new(5).unwrap(),
                worker: Id::new(6).unwrap(),
                conversation: "11111111-2222-3333-4444-555555555555",
                models: &models_rej,
                executable: &exe_rej,
                cwd: &dir_rej,
                state_dir: &dir_rej,
                add_dirs: &[],
                system_prompt_file: None,
                sandbox: true,
                model_override: None,
                planner_override: None,
                effort_override: None,
                dynamic_models: &[],
            };
            pool_rej.run_agy_turn(
                "rej-agy",
                &s,
                false,
                "base",
                None,
                false,
                None,
                Some(tx_rej),
                &|| true,
                || {},
            )
        });
        let wd = Instant::now() + Duration::from_secs(3);
        while !pool.has_active_turn("rej-agy") && Instant::now() < wd {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            pool.try_steer("rej-agy", "rejected", Locale::En),
            SteerOutcome::NotSteerable
        );
        let out_rej = t_rej.join().unwrap().unwrap();
        assert_eq!(out_rej.text, "base:base");
        while let Ok(ev) = rx_rej.try_recv() {
            assert!(!matches!(ev, LiveEvent::SteerInjected { .. }));
        }

        // 3. Graceful session/cancel returns Err("cancelled") AND keeps process alive.
        let exe_can = write_mock_agy(&dir, "cancellable");
        let log_can = dir.join("mock-agy-cancellable.log");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let pool_bg = Arc::clone(&pool);
        let dir_bg = dir.clone();
        let exe_can_bg = exe_can.clone();
        let models_bg = models.clone();
        let t_can = thread::spawn(move || {
            let s = AgyTurnSpec {
                guild: Id::new(1).unwrap(),
                owner: Id::new(2).unwrap(),
                bot: Id::new(3).unwrap(),
                channel: Id::new(4).unwrap(),
                profile: Id::new(5).unwrap(),
                worker: Id::new(6).unwrap(),
                conversation: "11111111-2222-3333-4444-555555555555",
                models: &models_bg,
                executable: &exe_can_bg,
                cwd: &dir_bg,
                state_dir: &dir_bg,
                add_dirs: &[],
                system_prompt_file: None,
                sandbox: true,
                model_override: None,
                planner_override: None,
                effort_override: None,
                dynamic_models: &[],
            };
            pool_bg.run_agy_turn(
                "can-agy",
                &s,
                false,
                "long",
                None,
                false,
                None,
                None,
                &|| !stop_bg.load(Ordering::Acquire),
                || {},
            )
        });
        let wd = Instant::now() + Duration::from_secs(3);
        while !pool.has_active_turn("can-agy") && Instant::now() < wd {
            thread::sleep(Duration::from_millis(20));
        }
        stop.store(true, Ordering::Release);
        assert_eq!(t_can.join().unwrap().unwrap_err(), "cancelled");
        let can_logs = fs::read_to_string(&log_can).unwrap();
        assert!(can_logs.contains("\"session/cancel\""));
        assert_eq!(can_logs.matches("\"event\": \"boot\"").count(), 1);

        // Follow-up turn on the same cancelled scope reuses the live process.
        stop.store(false, Ordering::Release);
        let s_can_reuse = AgyTurnSpec {
            executable: &exe_can,
            ..s_eof
        };
        let reused = pool
            .run_agy_turn(
                "can-agy",
                &s_can_reuse,
                false,
                "after-cancel",
                None,
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(reused.text, "base:after-cancel");
        let can_logs_after = fs::read_to_string(&log_can).unwrap();
        assert_eq!(can_logs_after.matches("\"event\": \"boot\"").count(), 1);

        // 4. Unresponsive cancel waits INTERRUPT_GRACE_TIMEOUT, kills -pgid, and evicts scope.
        let exe_ign = write_mock_agy(&dir, "ignore_cancel");
        let log_ign = dir.join("mock-agy-ignore_cancel.log");
        let stop_ign = Arc::new(AtomicBool::new(false));
        let stop_ign_bg = Arc::clone(&stop_ign);
        let pool_ign = Arc::clone(&pool);
        let dir_ign = dir.clone();
        let models_ign = models.clone();
        let t_ign = thread::spawn(move || {
            let s = AgyTurnSpec {
                guild: Id::new(1).unwrap(),
                owner: Id::new(2).unwrap(),
                bot: Id::new(3).unwrap(),
                channel: Id::new(4).unwrap(),
                profile: Id::new(5).unwrap(),
                worker: Id::new(6).unwrap(),
                conversation: "11111111-2222-3333-4444-555555555555",
                models: &models_ign,
                executable: &exe_ign,
                cwd: &dir_ign,
                state_dir: &dir_ign,
                add_dirs: &[],
                system_prompt_file: None,
                sandbox: true,
                model_override: None,
                planner_override: None,
                effort_override: None,
                dynamic_models: &[],
            };
            pool_ign.run_agy_turn(
                "ign-agy",
                &s,
                false,
                "hang",
                None,
                false,
                None,
                None,
                &|| !stop_ign_bg.load(Ordering::Acquire),
                || {},
            )
        });
        let wd = Instant::now() + Duration::from_secs(3);
        while !pool.has_active_turn("ign-agy") && Instant::now() < wd {
            thread::sleep(Duration::from_millis(20));
        }
        let started_cancel = Instant::now();
        stop_ign.store(true, Ordering::Release);
        assert_eq!(t_ign.join().unwrap().unwrap_err(), "cancelled");
        assert!(started_cancel.elapsed() >= Duration::from_secs(3));
        assert!(!pool.has_active_turn("ign-agy"));
        assert!(
            fs::read_to_string(&log_ign)
                .unwrap()
                .contains("\"session/cancel\"")
        );

        // 5. Grandchild inside isolated -pgid is reaped on evict_scope.
        let exe_gc = write_mock_agy(&dir, "spawn_grandchild");
        let s_gc = AgyTurnSpec {
            executable: &exe_gc,
            ..s_eof
        };
        let _ = pool
            .run_agy_turn(
                "gc-agy",
                &s_gc,
                false,
                "spawn",
                None,
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();
        let child_pid: i32 = fs::read_to_string(dir.join("mock-agy-child-spawn_grandchild.pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        pool.evict_scope("gc-agy");
        thread::sleep(Duration::from_millis(150));
        // SAFETY: signal 0 only checks whether PID exists.
        let alive = unsafe { libc::kill(child_pid, 0) == 0 };
        assert!(
            !alive,
            "grandchild pid {child_pid} should be reaped with -pgid"
        );

        pool.shutdown_all();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn agy_acp_log_probe_parses_call_with_retry_and_discovers_newest_log() {
        assert_eq!(
            parse_acp_log_retry_line(
                "I1226 18:05:54.574 2301 retry.go:64] CallWithRetry: attempt 2 failed (request failed: stream idle timeout (5m0s): context deadline exceeded), retrying in 1.29s"
            ),
            Some((Some(2), "stream idle timeout (5m0s)".to_owned()))
        );
        assert_eq!(
            parse_acp_log_retry_line(
                "I1226 17:29:34.608 542 machine_generate.go:599] Run: attempt 1 failed (ignored), retrying in 4s"
            ),
            None
        );
        let dir = base_dir("log-probe");
        let log_dir = dir.join(".gemini/antigravity-cli/log");
        fs::create_dir_all(&log_dir).unwrap();
        let p = log_dir.join("acp-server-20261226_120000-42.log");
        fs::write(&p, "ok\n").unwrap();
        assert_eq!(discover_agy_acp_log_path(&dir, 42), Some(p));
        assert_eq!(discover_agy_acp_log_path(&dir, 99), None);
        assert_eq!(discover_agy_acp_log_path(&dir, 0), None);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn handshake_retries_once_pre_prompt_and_never_retries_post_prompt() {
        let dir = base_dir("handshake-retry");
        let models = test_models();
        let pool = EngineSessionPool::new();

        // 1. Transient EOF on boot 1 succeeds transparently on retry boot 2.
        let exe_flaky = write_mock_agy(&dir, "handshake_flaky_once");
        let spec_flaky = AgyTurnSpec {
            guild: Id::new(1).unwrap(),
            owner: Id::new(2).unwrap(),
            bot: Id::new(3).unwrap(),
            channel: Id::new(4).unwrap(),
            profile: Id::new(5).unwrap(),
            worker: Id::new(6).unwrap(),
            conversation: "11111111-2222-3333-4444-555555555555",
            models: &models,
            executable: &exe_flaky,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            system_prompt_file: None,
            sandbox: false,
            model_override: Some(MODEL),
            planner_override: Some(PLANNER),
            effort_override: None,
            dynamic_models: &[],
        };
        let out = pool
            .run_agy_turn(
                "flaky",
                &spec_flaky,
                false,
                "hello",
                Some("sid-1"),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();
        assert!(out.text.contains("base:hello"));
        let flaky_boots: u32 =
            fs::read_to_string(dir.join("mock-agy-handshake_flaky_once.log.boots"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
        assert_eq!(flaky_boots, 2);

        // 2. Two consecutive EOF blips recover transparently on boot 3.
        let exe_twice = write_mock_agy(&dir, "handshake_flaky_twice");
        let spec_twice = AgyTurnSpec {
            executable: &exe_twice,
            ..spec_flaky
        };
        let (tx, rx) = mpsc::sync_channel(8);
        let out_twice = pool
            .run_agy_turn(
                "flaky-twice",
                &spec_twice,
                false,
                "hello",
                Some("sid-1b"),
                false,
                None,
                Some(tx),
                &|| true,
                || {},
            )
            .unwrap();
        assert!(out_twice.text.contains("base:hello"));
        let twice_boots: u32 =
            fs::read_to_string(dir.join("mock-agy-handshake_flaky_twice.log.boots"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
        assert_eq!(twice_boots, 3);
        let events: Vec<_> = rx.try_iter().collect();
        assert!(events.iter().any(|e| matches!(
            e,
            LiveEvent::UpstreamRetry {
                attempt: Some(1),
                ..
            }
        )));
        assert!(events.iter().any(|e| matches!(
            e,
            LiveEvent::UpstreamRetry {
                attempt: Some(2),
                ..
            }
        )));
        assert!(
            events
                .iter()
                .any(|e| matches!(e, LiveEvent::UpstreamRecovered))
        );

        // 3. Persistent rpc_error stops after 1 initial + 3 progressive retries (boots == 4).
        let exe_always = write_mock_agy(&dir, "handshake_always_fail");
        let spec_always = AgyTurnSpec {
            executable: &exe_always,
            ..spec_flaky
        };
        let err = pool
            .run_agy_turn(
                "always-fail",
                &spec_always,
                false,
                "hello",
                Some("sid-2"),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap_err();
        assert_eq!(err, "rpc_error");
        let always_boots: u32 =
            fs::read_to_string(dir.join("mock-agy-handshake_always_fail.log.boots"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
        assert_eq!(always_boots, 4);

        // 4. evict_scope_if_idle preserves an active handle and evicts an idle handle.
        let handle = pool
            .acquire_or_spawn_agy("evict-guard", &spec_flaky, false)
            .unwrap();
        assert!(!pool.evict_scope_if_idle("evict-guard"));
        assert!(handle.alive.load(Ordering::Acquire));
        handle.in_flight.store(false, Ordering::Release);
        assert!(pool.evict_scope_if_idle("evict-guard"));
        assert!(!handle.alive.load(Ordering::Acquire));
        assert!(!pool.evict_scope_if_idle("evict-guard"));

        // 3. Failure AFTER session/prompt is sent must NEVER retry (boots == 1).
        let exe_post = write_mock_agy(&dir, "post_prompt_fail");
        let spec_post = AgyTurnSpec {
            executable: &exe_post,
            ..spec_flaky
        };
        let err_post = pool
            .run_agy_turn(
                "post-fail",
                &spec_post,
                false,
                "hello",
                Some("sid-3"),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap_err();
        assert_eq!(err_post, "agy_turn_failed");
        let post_boots: u32 = fs::read_to_string(dir.join("mock-agy-post_prompt_fail.log.boots"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(post_boots, 1);

        pool.shutdown_all();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn detects_schedule_tool_calls_and_maps_idle_timeout_stage() {
        assert_eq!(
            detect_schedule_tool_call(&json!({"rawInput": {"DurationSeconds": 69800}})),
            Some((Some(69800), false))
        );
        assert_eq!(
            detect_schedule_tool_call(&json!({"rawInput": {"DurationSeconds": "120"}})),
            Some((Some(120), false))
        );
        assert_eq!(
            detect_schedule_tool_call(&json!({"rawInput": {"CronExpression": "*/5 * * * *"}})),
            Some((None, true))
        );
        assert_eq!(
            detect_schedule_tool_call(&json!({"kind": "default_api:schedule"})),
            Some((None, false))
        );
        assert_eq!(
            detect_schedule_tool_call(&json!({"name": "schedule"})),
            Some((None, false))
        );
        assert_eq!(
            detect_schedule_tool_call(&json!({"title": "Timer: 15m"})),
            Some((None, false))
        );
        assert_eq!(
            detect_schedule_tool_call(&json!({"title": "Cron: 0 9 * * *"})),
            Some((None, true))
        );
        assert_eq!(
            detect_schedule_tool_call(&json!({"title": "Schedule check"})),
            Some((None, false))
        );
        assert_eq!(
            detect_schedule_tool_call(&json!({"kind": "execute", "title": "echo hi"})),
            None
        );

        let now = Instant::now();
        let empty = HashSet::new();
        assert_eq!(
            resolve_agy_timeout_stage("idle_timeout", Some("schedule"), &empty, false, None, now),
            "idle_timeout_schedule"
        );
        let mut open = HashSet::new();
        open.insert("tc-1".to_owned());
        assert_eq!(
            resolve_agy_timeout_stage("idle_timeout", Some("execute"), &open, false, None, now),
            "idle_timeout_schedule"
        );
        assert_eq!(
            resolve_agy_timeout_stage(
                "idle_timeout",
                Some("execute"),
                &empty,
                false,
                Some(now + Duration::from_secs(60)),
                now,
            ),
            "idle_timeout_schedule"
        );
        assert_eq!(
            resolve_agy_timeout_stage(
                "idle_timeout",
                Some("execute"),
                &empty,
                false,
                Some(now.checked_sub(Duration::from_secs(1)).unwrap_or(now)),
                now,
            ),
            "idle_timeout"
        );
        assert_eq!(
            resolve_agy_timeout_stage("first_timeout", Some("schedule"), &open, true, None, now),
            "first_timeout"
        );
    }

    #[test]
    fn agy_output_accumulator_strips_pre_tool_chatter_preserves_trailing_tool_and_steer_epochs() {
        // 1. Multiple tool_call boundaries strip earlier narration and keep only final report.
        let mut a1 = AgyOutputAccumulator::new(MAX_OUTPUT_CHARS);
        a1.push_chunk("Starting job...");
        a1.on_tool_or_plan();
        a1.push_chunk("Waiting upload...");
        a1.on_tool_or_plan();
        a1.push_chunk("Final report.");
        assert_eq!(a1.finish(), "Final report.");

        // 2. Terminal tool_call_update flips when new non-empty text arrives after completion.
        let mut a2 = AgyOutputAccumulator::new(MAX_OUTPUT_CHARS);
        a2.push_chunk("Job launched...");
        a2.on_tool_or_plan();
        a2.push_chunk("Grading done.");
        assert_eq!(a2.finish(), "Grading done.");

        // 3. Final reply followed by trailing housekeeping tool_call + whitespace stays intact.
        let mut a3 = AgyOutputAccumulator::new(MAX_OUTPUT_CHARS);
        a3.push_chunk("Complete answer.");
        a3.on_tool_or_plan();
        a3.push_chunk("\n  ");
        assert_eq!(a3.finish(), "Complete answer.");

        // 4. Mid-turn Steer (PromptSuperseded) preserves final segment of each epoch joined by \n\n.
        let mut a4 = AgyOutputAccumulator::new(MAX_OUTPUT_CHARS);
        a4.push_chunk("narr1");
        a4.on_tool_or_plan();
        a4.push_chunk("ans1");
        a4.on_prompt_superseded();
        a4.push_chunk("narr2");
        a4.on_tool_or_plan();
        a4.push_chunk("ans2");
        assert_eq!(a4.finish(), "ans1\n\nans2");

        // 5. Multi-chunk text inside a single segment preserves spaces verbatim.
        let mut a5 = AgyOutputAccumulator::new(MAX_OUTPUT_CHARS);
        a5.push_chunk("Hello");
        a5.push_chunk(" ");
        a5.push_chunk("world");
        assert_eq!(a5.finish(), "Hello world");
    }

    #[test]
    fn persistent_agy_deferred_segment_flip_e2e_strips_chatter_and_keeps_trailing_tool_answer() {
        let dir = base_dir("deferred-flip");
        let models = test_models();

        // Case 1: intermediate narration before tool calls is stripped from final reply
        // while still forwarded live via StreamPreview.
        let exe1 = write_mock_agy(&dir, "intermediate_chatter");
        let pool1 = EngineSessionPool::new();
        let (tx1, rx1) = mpsc::sync_channel(64);
        let s1 = AgyTurnSpec {
            guild: Id::new(1).unwrap(),
            owner: Id::new(2).unwrap(),
            bot: Id::new(3).unwrap(),
            channel: Id::new(4).unwrap(),
            profile: Id::new(5).unwrap(),
            worker: Id::new(6).unwrap(),
            conversation: "11111111-2222-3333-4444-555555555555",
            models: &models,
            executable: &exe1,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: std::slice::from_ref(&dir),
            system_prompt_file: None,
            sandbox: true,
            model_override: None,
            planner_override: None,
            effort_override: None,
            dynamic_models: &[],
        };
        let out1 = pool1
            .run_agy_turn(
                "flip-1",
                &s1,
                false,
                "grade",
                Some("11111111-2222-3333-4444-555555555555"),
                false,
                None,
                Some(tx1),
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(out1.text, "Final grading report.");
        let mut previews = Vec::new();
        while let Ok(ev) = rx1.try_recv() {
            if let LiveEvent::StreamPreview { text } = ev {
                previews.push(text);
            }
        }
        assert!(
            previews
                .iter()
                .any(|p| p.contains("Starting background task...")),
            "intermediate narration must still stream to Live Trace: {previews:?}"
        );
        pool1.shutdown_all();

        // Case 2: complete reply before a trailing housekeeping tool call stays intact.
        let exe2 = write_mock_agy(&dir, "trailing_tool");
        let pool2 = EngineSessionPool::new();
        let s2 = AgyTurnSpec {
            executable: &exe2,
            ..s1
        };
        let out2 = pool2
            .run_agy_turn(
                "flip-2",
                &s2,
                false,
                "finish",
                Some("11111111-2222-3333-4444-555555555555"),
                false,
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(out2.text, "Complete final reply.");
        pool2.shutdown_all();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn acp_sync_model_and_effort_fails_closed_without_poisoning_cache() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-agy-sync-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let exe = dir.join("mock_agy_sync.py");
        let log_file = dir.join("calls.log");
        let script = format!(
            r#"#!/usr/bin/env python3
import json, sys
LOG = {log_path:?}
tl_calls = 0
for raw in sys.stdin:
    req = json.loads(raw)
    m = req.get("method")
    rid = req.get("id")
    params = req.get("params") or {{}}
    with open(LOG, "a") as f:
        f.write(json.dumps({{"method": m, "params": params}}) + "\n")
    if m == "initialize":
        sys.stdout.write(json.dumps({{"id": rid, "result": {{"protocolVersion": 1}}}}) + "\n")
    elif m == "session/new":
        sys.stdout.write(json.dumps({{"id": rid, "result": {{"sessionId": "11111111-2222-3333-4444-555555555555", "models": {{"currentModelId": "gemini-4-neon-high"}}}}}}) + "\n")
    elif m == "session/set_model":
        mid = params.get("modelId")
        if mid == "gemini-4-hydrogen-high":
            sys.stdout.write(json.dumps({{"id": rid, "result": {{"models": {{"currentModelId": "gemini-4-neon-high"}}}}}}) + "\n")
        else:
            sys.stdout.write(json.dumps({{"id": rid, "result": {{}}}}) + "\n")
    elif m == "session/set_config_option":
        if params.get("configId") == "thought_level":
            tl_calls += 1
            if tl_calls == 1:
                sys.stdout.write(json.dumps({{"id": rid, "error": {{"code": -32602, "message": "unsupported"}}}}) + "\n")
            else:
                sys.stdout.write(json.dumps({{"id": rid, "result": {{"configOptions": [{{"id": "thought_level", "currentValue": "low"}}]}}}}) + "\n")
        else:
            sys.stdout.write(json.dumps({{"id": rid, "result": {{"configOptions": [{{"id": "model", "currentValue": "wrong-base"}}]}}}}) + "\n")
    sys.stdout.flush()
"#,
            log_path = log_file.to_string_lossy()
        );
        fs::write(&exe, script).unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o755)).unwrap();

        let spec = AgyTurnSpec {
            guild: Id::new(1).unwrap(),
            owner: Id::new(2).unwrap(),
            bot: Id::new(3).unwrap(),
            channel: Id::new(4).unwrap(),
            profile: Id::new(7).unwrap(),
            worker: Id::new(6).unwrap(),
            conversation: "11111111-2222-3333-4444-555555555555",
            models: &[MODEL.to_owned(), PLANNER.to_owned()],
            executable: &exe,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            system_prompt_file: None,
            sandbox: true,
            model_override: Some("gemini-4-neon-high"),
            planner_override: None,
            effort_override: None,
            dynamic_models: &[],
        };
        let handle = AgyAcpHandle::spawn(&spec, false).unwrap();
        // 1. Model mismatch echoed by session/set_model fails closed.
        assert_eq!(
            handle
                .sync_model_and_effort("s", "sid", "gemini-4-hydrogen-high", None)
                .unwrap_err(),
            "model_mismatch"
        );
        assert!(handle.current_model_id.lock().unwrap().is_none());

        // 2. Valid model succeeds, then thought_level error fails closed without poisoning cache.
        assert!(
            handle
                .sync_model_and_effort("s", "sid", "gemini-4-neon-high", Some("low"))
                .is_err()
        );
        assert!(handle.current_thought_level.lock().unwrap().is_none());
        // Retry with same effort runs RPC again and succeeds when server returns matching currentValue.
        assert!(
            handle
                .sync_model_and_effort("s", "sid", "gemini-4-neon-high", Some("low"))
                .is_ok()
        );
        assert_eq!(
            handle.current_thought_level.lock().unwrap().as_deref(),
            Some("low")
        );
        // Mismatching thought_level echoed by server fails closed.
        assert_eq!(
            handle
                .sync_model_and_effort("s", "sid", "gemini-4-neon-high", Some("medium"))
                .unwrap_err(),
            "model_mismatch"
        );
        assert_eq!(
            handle.current_thought_level.lock().unwrap().as_deref(),
            Some("low")
        );
        shutdown_agy_handle(handle, Duration::from_secs(2));

        // 3. Custom non-default orchestrator planner fails closed on ACP.
        let pool = EngineSessionPool::new();
        let bad_orch = AgyTurnSpec {
            model_override: Some(MODEL),
            planner_override: Some("gemini-4-neon-low"),
            ..spec
        };
        assert_eq!(
            pool.run_agy_turn(
                "bad-orch",
                &bad_orch,
                false,
                "hi",
                None,
                false,
                None,
                None,
                &|| true,
                || {}
            )
            .unwrap_err(),
            "model_mismatch"
        );
        pool.shutdown_all();

        // 4. Transcript tail reader ignores pre-turn lines and reads latest PLANNER_RESPONSE model.
        let tr = dir.join("transcript.jsonl");
        let before = "{\"type\":\"PLANNER_RESPONSE\",\"model\":\"gemini-4-neon-high\"}\n";
        fs::write(&tr, before).unwrap();
        let off = before.len() as u64;
        assert_eq!(read_last_agy_planner_model_after(&tr, off), None);
        let after = format!(
            "{before}{{\"type\":\"PLANNER_RESPONSE\",\"model\":\"gemini-4-hydrogen-tiered-xhigh\"}}\n"
        );
        fs::write(&tr, after).unwrap();
        assert_eq!(
            read_last_agy_planner_model_after(&tr, off).as_deref(),
            Some("gemini-4-hydrogen-tiered-xhigh")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn agy_output_accumulator_preserves_substantive_reply_over_trailing_silent_sentinels() {
        // 1. Substantive reply -> tool -> NO_REPLY preserves substantive reply.
        let mut acc1 = AgyOutputAccumulator::new(1024);
        acc1.push_chunk("Complete travel guide.");
        acc1.on_tool_or_plan();
        acc1.push_chunk("NO_REPLY");
        assert_eq!(acc1.finish(), "Complete travel guide.");

        // 2. Substantive reply -> tool -> NO_REPLY -> tool -> SILENT keeps substantive reply.
        let mut acc2 = AgyOutputAccumulator::new(1024);
        acc2.push_chunk("Complete travel guide.");
        acc2.on_tool_or_plan();
        acc2.push_chunk("NO_REPLY");
        acc2.on_tool_or_plan();
        acc2.push_chunk("SILENT");
        assert_eq!(acc2.finish(), "Complete travel guide.");

        // 3. Pure NO_REPLY turn remains NO_REPLY.
        let mut acc3 = AgyOutputAccumulator::new(1024);
        acc3.push_chunk("NO_REPLY");
        assert_eq!(acc3.finish(), "NO_REPLY");

        // 4. Transition narration -> tool -> real final reply keeps only the final reply.
        let mut acc4 = AgyOutputAccumulator::new(1024);
        acc4.push_chunk("Running command...");
        acc4.on_tool_or_plan();
        acc4.push_chunk("All checks passed.");
        assert_eq!(acc4.finish(), "All checks passed.");
    }
}
