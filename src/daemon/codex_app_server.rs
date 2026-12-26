//! Persistent Codex `app-server --stdio` session pool with process-group
//! isolation, idle reaping, config-fingerprint invalidation, native `turn/steer`,
//! graceful `turn/interrupt`, and strict fail-closed disconnect semantics.
use super::engines::{CodexTurnSpec, EngineTurnOutput};
use crate::{
    collab::is_restricted_shared_domain,
    i18n::Locale,
    lane_runtime::{Result, build_sandboxed_command, resolve_tmpdir},
    live_trace::{LiveEvent, redact_and_clip},
    liveness::{LivenessPolicy, LivenessTracker, LivenessVerdict, sample_process_group},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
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

pub(crate) const DEFAULT_IDLE_REAP_TTL: Duration = Duration::from_secs(480);
const REAPER_TICK: Duration = Duration::from_secs(30);
pub(crate) const INTERRUPT_GRACE_TIMEOUT: Duration = Duration::from_secs(4);
pub(crate) const SIGTERM_GRACE_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const RPC_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const STEER_RPC_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const FIRST_STEP_TIMEOUT: Duration = Duration::from_secs(600);
pub(crate) const IDLE_TURN_TIMEOUT: Duration = Duration::from_secs(600);
pub(crate) const COMPACT_MAX_WALL: Duration = Duration::from_secs(13 * 60 + 30);
pub(crate) const DEFAULT_MAX_CONSECUTIVE_API_RETRIES: u32 = 6;
const MAX_TRANSCRIPT_POLL_BYTES: u64 = 512 * 1024;
const MAX_TRANSCRIPT_TAIL_FALLBACK_BYTES: u64 = 64 * 1024;
const MAX_TRANSCRIPT_PARTIAL_BYTES: usize = 64 * 1024;

/// Parse AGY ACP server `CallWithRetry: attempt N failed (...), retrying ...` log lines.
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

/// Find the newest `~/.gemini/antigravity-cli/log/acp-server-*-<pid>.log` for an AGY ACP server.
pub(crate) fn discover_agy_acp_log_path(home: &std::path::Path, pid: i32) -> Option<PathBuf> {
    if pid <= 0 {
        return None;
    }
    let dir = home.join(".gemini/antigravity-cli/log");
    let suffix = format!("-{pid}.log");
    let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
    for entry in fs::read_dir(dir).ok()?.flatten() {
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

/// Shared periodic liveness + transcript-activity + retry-transparency +
/// silence watchdog for persistent engine loops (Codex `app-server` and AGY `acp`).
///
/// Samples child-only CPU on `LivenessPolicy::sample_interval` so background
/// server housekeeping cannot falsely renew idle turns, tails `transcript.jsonl`
/// and optional `acp-server-*.log` from turn-start EOF for upstream API retries/recovery,
/// and trips `Err("api_retry_loop")` if consecutive retries exceed the cap.
pub(crate) struct PersistentTurnWatchdog {
    liveness: LivenessTracker,
    turn_started_at: Instant,
    last_rpc_event_at: Instant,
    last_activity_at: Instant,
    first_timeout: Duration,
    idle_timeout: Duration,
    first_fired: bool,
    transcript_path: Option<PathBuf>,
    transcript_offset: u64,
    transcript_partial: String,
    acp_log_path: Option<PathBuf>,
    acp_log_offset: u64,
    acp_log_partial: String,
    consecutive_api_retries: u32,
    max_consecutive_retries: u32,
    in_retry_state: bool,
}

impl PersistentTurnWatchdog {
    pub(crate) fn new(now: Instant, transcript_path: Option<PathBuf>) -> Self {
        let policy = LivenessPolicy {
            child_only_cpu: true,
            ..LivenessPolicy::default()
        };
        Self::with_config(
            now,
            policy,
            FIRST_STEP_TIMEOUT,
            IDLE_TURN_TIMEOUT,
            transcript_path,
        )
    }

    pub(crate) fn with_config(
        now: Instant,
        policy: LivenessPolicy,
        first_timeout: Duration,
        idle_timeout: Duration,
        transcript_path: Option<PathBuf>,
    ) -> Self {
        // Seek to EOF at turn start so prior turns' `ERROR_MESSAGE` lines never replay.
        let transcript_offset = transcript_path
            .as_deref()
            .and_then(|p| fs::metadata(p).ok())
            .map(|m| m.len())
            .unwrap_or(0);
        Self {
            liveness: LivenessTracker::new(policy, now),
            turn_started_at: now,
            last_rpc_event_at: now,
            last_activity_at: now,
            first_timeout,
            idle_timeout,
            first_fired: false,
            transcript_path,
            transcript_offset,
            transcript_partial: String::new(),
            acp_log_path: None,
            acp_log_offset: 0,
            acp_log_partial: String::new(),
            consecutive_api_retries: 0,
            max_consecutive_retries: DEFAULT_MAX_CONSECUTIVE_API_RETRIES,
            in_retry_state: false,
        }
    }

    pub(crate) fn with_acp_log(mut self, acp_log_path: Option<PathBuf>) -> Self {
        self.acp_log_offset = acp_log_path
            .as_deref()
            .and_then(|p| fs::metadata(p).ok())
            .map(|m| m.len())
            .unwrap_or(0);
        self.acp_log_path = acp_log_path;
        self
    }

    pub(crate) fn with_max_wall(mut self, max_wall: Duration) -> Self {
        self.liveness.set_max_wall(max_wall);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_max_consecutive_retries(mut self, max: u32) -> Self {
        self.max_consecutive_retries = max;
        self
    }

    pub(crate) fn note_rpc_event(
        &mut self,
        now: Instant,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) {
        self.last_rpc_event_at = now;
        self.last_activity_at = now;
        self.consecutive_api_retries = 0;
        if self.in_retry_state {
            self.in_retry_state = false;
            if let Some(tx) = progress_tx {
                let _ = tx.try_send(LiveEvent::UpstreamRecovered);
            }
        }
    }

    pub(crate) fn note_upstream_retry(
        &mut self,
        now: Instant,
        engine: &str,
        scope: &str,
        attempt: Option<u32>,
        raw_reason: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        self.consecutive_api_retries = self.consecutive_api_retries.saturating_add(1);
        self.in_retry_state = true;
        let (parsed_attempt, clean_reason) =
            crate::live_trace::parse_upstream_retry_error(raw_reason);
        let display_attempt = attempt
            .or(parsed_attempt)
            .or(Some(self.consecutive_api_retries));
        if let Some(tx) = progress_tx {
            let _ = tx.try_send(LiveEvent::UpstreamRetry {
                attempt: display_attempt,
                reason: clean_reason.clone(),
            });
        }
        let _ = super::emit(json!({
            "upstream_retry": true,
            "engine": engine,
            "scope": scope,
            "attempt": display_attempt,
            "consecutive": self.consecutive_api_retries,
            "max_consecutive": self.max_consecutive_retries,
            "reason": clean_reason,
        }));
        if self.consecutive_api_retries > self.max_consecutive_retries {
            return Err("api_retry_loop");
        }
        self.last_activity_at = now;
        Ok(())
    }

    fn poll_transcript(
        &mut self,
        now: Instant,
        engine: &str,
        scope: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        let Some(path) = self.transcript_path.clone() else {
            return Ok(());
        };
        let Ok(meta) = fs::metadata(&path) else {
            return Ok(());
        };
        let len = meta.len();
        if len < self.transcript_offset {
            self.transcript_offset = 0;
            self.transcript_partial.clear();
        }
        if len == self.transcript_offset {
            return Ok(());
        }
        let Ok(mut file) = fs::File::open(&path) else {
            return Ok(());
        };
        let jumped = len.saturating_sub(self.transcript_offset) > MAX_TRANSCRIPT_POLL_BYTES;
        if jumped {
            let start = len.saturating_sub(MAX_TRANSCRIPT_TAIL_FALLBACK_BYTES);
            if file.seek(SeekFrom::Start(start)).is_err() {
                return Ok(());
            }
            self.transcript_partial.clear();
        } else if file.seek(SeekFrom::Start(self.transcript_offset)).is_err() {
            return Ok(());
        }
        let mut buf = Vec::new();
        let cap = if jumped {
            MAX_TRANSCRIPT_TAIL_FALLBACK_BYTES
        } else {
            MAX_TRANSCRIPT_POLL_BYTES
        };
        let Ok(read_n) = file.take(cap).read_to_end(&mut buf) else {
            return Ok(());
        };
        if read_n == 0 {
            return Ok(());
        }
        self.transcript_offset = if jumped {
            len
        } else {
            self.transcript_offset.saturating_add(read_n as u64)
        };
        let chunk = String::from_utf8_lossy(&buf);
        if jumped {
            if let Some(nl) = chunk.find('\n') {
                self.transcript_partial.push_str(&chunk[nl + 1..]);
            }
        } else {
            self.transcript_partial.push_str(&chunk);
        }
        while let Some(nl) = self.transcript_partial.find('\n') {
            let line: String = self.transcript_partial.drain(..=nl).collect();
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(trimmed)
                && val["type"].as_str() == Some("ERROR_MESSAGE")
            {
                let raw_err = val["error"].as_str().unwrap_or("");
                self.note_upstream_retry(now, engine, scope, None, raw_err, progress_tx)?;
            } else {
                self.consecutive_api_retries = 0;
                self.last_activity_at = now;
                if self.in_retry_state {
                    self.in_retry_state = false;
                    if let Some(tx) = progress_tx {
                        let _ = tx.try_send(LiveEvent::UpstreamRecovered);
                    }
                }
            }
        }
        if self.transcript_partial.len() > MAX_TRANSCRIPT_PARTIAL_BYTES {
            self.transcript_partial.clear();
        }
        Ok(())
    }

    fn poll_acp_log(
        &mut self,
        now: Instant,
        engine: &str,
        scope: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        let Some(path) = self.acp_log_path.clone() else {
            return Ok(());
        };
        let Ok(meta) = fs::metadata(&path) else {
            return Ok(());
        };
        let len = meta.len();
        if len < self.acp_log_offset {
            self.acp_log_offset = 0;
            self.acp_log_partial.clear();
        }
        if len == self.acp_log_offset {
            return Ok(());
        }
        let Ok(mut file) = fs::File::open(&path) else {
            return Ok(());
        };
        let jumped = len.saturating_sub(self.acp_log_offset) > MAX_TRANSCRIPT_POLL_BYTES;
        if jumped {
            let start = len.saturating_sub(MAX_TRANSCRIPT_TAIL_FALLBACK_BYTES);
            if file.seek(SeekFrom::Start(start)).is_err() {
                return Ok(());
            }
            self.acp_log_partial.clear();
        } else if file.seek(SeekFrom::Start(self.acp_log_offset)).is_err() {
            return Ok(());
        }
        let mut buf = Vec::new();
        let cap = if jumped {
            MAX_TRANSCRIPT_TAIL_FALLBACK_BYTES
        } else {
            MAX_TRANSCRIPT_POLL_BYTES
        };
        let Ok(read_n) = file.take(cap).read_to_end(&mut buf) else {
            return Ok(());
        };
        if read_n == 0 {
            return Ok(());
        }
        self.acp_log_offset = if jumped {
            len
        } else {
            self.acp_log_offset.saturating_add(read_n as u64)
        };
        let chunk = String::from_utf8_lossy(&buf);
        if jumped {
            if let Some(nl) = chunk.find('\n') {
                self.acp_log_partial.push_str(&chunk[nl + 1..]);
            }
        } else {
            self.acp_log_partial.push_str(&chunk);
        }
        while let Some(nl) = self.acp_log_partial.find('\n') {
            let line: String = self.acp_log_partial.drain(..=nl).collect();
            if let Some((attempt, clean_reason)) = parse_acp_log_retry_line(&line) {
                self.note_upstream_retry(now, engine, scope, attempt, &clean_reason, progress_tx)?;
            }
        }
        if self.acp_log_partial.len() > MAX_TRANSCRIPT_PARTIAL_BYTES {
            self.acp_log_partial.clear();
        }
        Ok(())
    }

    pub(crate) fn mark_first_fired(&mut self) {
        self.first_fired = true;
    }

    pub(crate) fn first_fired(&self) -> bool {
        self.first_fired
    }

    pub(crate) fn elapsed_secs(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.turn_started_at)
            .as_secs()
    }

    pub(crate) fn silent_secs(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.last_activity_at)
            .as_secs()
    }

    pub(crate) fn poll(
        &mut self,
        now: Instant,
        pgid: i32,
        output_bytes: u64,
        engine: &str,
        scope: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        if self.liveness.is_sample_due(now) {
            self.poll_transcript(now, engine, scope, progress_tx)?;
            self.poll_acp_log(now, engine, scope, progress_tx)?;
            let snap = sample_process_group(pgid, pgid as u32);
            match self.liveness.evaluate(now, &snap, output_bytes) {
                LivenessVerdict::ActiveRenew { active_cmd, .. } => {
                    self.last_activity_at = now;
                    if now.saturating_duration_since(self.last_rpc_event_at)
                        >= self.liveness.policy().silent_before_renew
                        && let Some(tx) = progress_tx
                    {
                        let _ = tx.try_send(LiveEvent::SubprocessAlive {
                            cmd: active_cmd,
                            renewed: true,
                        });
                    }
                }
                LivenessVerdict::KernelIoHang { .. } => return Err("kernel_io_hang"),
                LivenessVerdict::WallLimitExceeded => return Err("active_wall_limit"),
                LivenessVerdict::IdleNoGrowth | LivenessVerdict::NotDue => {}
            }
        }
        let limit = if self.first_fired {
            self.idle_timeout
        } else {
            self.first_timeout
        };
        if now.saturating_duration_since(self.last_activity_at) >= limit {
            return Err(if self.first_fired {
                "idle_timeout"
            } else {
                "first_timeout"
            });
        }
        Ok(())
    }
}
const MAX_LINE_BYTES: usize = 256 * 1024;
pub(crate) const MAX_OUTPUT_CHARS: usize = 128 * 1024;

/// Enforce all 4 Steer security fences:
/// 1. Allowed surface (`PrivateSolo` or non-restricted Clone Thread)
/// 2. Non-restricted `trust_domain`
/// 3. Direct Owner sender (never peer bots, `peer_bus`, or cron sentinels)
/// 4. No unresolved `batonbird ask` prompt active in the channel/thread
pub fn can_attempt_owner_steer(
    surface_allowed: bool,
    trust_domain: &str,
    is_owner_sender: bool,
    channel_id: u64,
    ask_store: &super::ask::AskStore,
    now: Instant,
) -> bool {
    surface_allowed
        && !is_restricted_shared_domain(trust_domain)
        && is_owner_sender
        && !ask_store.has_pending_for_channel(channel_id, now)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexSessionFingerprint {
    pub executable: PathBuf,
    pub cwd: PathBuf,
    pub codex_home: Option<PathBuf>,
    pub sandbox: bool,
    pub restricted: bool,
    pub add_dirs: Vec<PathBuf>,
}

impl CodexSessionFingerprint {
    pub fn from_spec(spec: &CodexTurnSpec<'_>) -> Self {
        Self {
            executable: spec.executable.to_path_buf(),
            cwd: spec.cwd.to_path_buf(),
            codex_home: spec.codex_home.map(PathBuf::from),
            sandbox: spec.sandbox,
            restricted: spec.restricted,
            add_dirs: spec.add_dirs.to_vec(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SteerOutcome {
    Steered,
    NotSteerable,
}

enum ServerTurnEvent {
    Notification { method: String, params: Value },
    Eof,
}

struct ActiveTurnState {
    thread_id: String,
    turn_id: Option<String>,
    event_tx: mpsc::Sender<ServerTurnEvent>,
    progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
}

struct RpcWaiter {
    response: Option<Value>,
}

type RpcSlot = Arc<(Mutex<RpcWaiter>, Condvar)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodexTurnMode {
    Default,
    Plan,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodexReviewTarget {
    UncommittedChanges,
    Custom(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexCompactOutput {
    pub thread_id: String,
    pub last_tokens: Option<(u64, u64)>,
}

fn build_collaboration_mode(mode: &str, model: &str, effort: &str) -> Value {
    let effort_val = {
        let t = effort.trim();
        if t.is_empty() { Value::Null } else { json!(t) }
    };
    json!({
        "mode": mode,
        "settings": {
            "model": model.trim(),
            "reasoning_effort": effort_val,
            "developer_instructions": Value::Null,
        }
    })
}

struct CodexAppServerHandle {
    fingerprint: CodexSessionFingerprint,
    pgid: i32,
    child: Mutex<Option<Child>>,
    stdin: Mutex<Option<ChildStdin>>,
    alive: AtomicBool,
    next_id: AtomicU64,
    pending_rpc: Mutex<HashMap<u64, RpcSlot>>,
    loaded_thread_id: Mutex<Option<String>>,
    last_turn_was_plan: AtomicBool,
    active_turn: Mutex<Option<ActiveTurnState>>,
    in_flight: AtomicBool,
    last_active_at: Mutex<Instant>,
    shutting_down: AtomicBool,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
}

pub(crate) fn read_bounded_line<R: BufRead>(reader: &mut R, out: &mut String) -> io::Result<usize> {
    out.clear();
    let mut buf = Vec::new();
    let mut total = 0usize;
    let mut overflow = false;
    loop {
        let avail = reader.fill_buf()?;
        if avail.is_empty() {
            break;
        }
        if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
            let chunk = &avail[..=pos];
            if !overflow && buf.len() + chunk.len() <= MAX_LINE_BYTES {
                buf.extend_from_slice(chunk);
            } else {
                overflow = true;
            }
            let n = chunk.len();
            reader.consume(n);
            total += n;
            break;
        }
        let n = avail.len();
        if !overflow && buf.len() + n <= MAX_LINE_BYTES {
            buf.extend_from_slice(avail);
        } else {
            overflow = true;
        }
        reader.consume(n);
        total += n;
    }
    if !overflow && !buf.is_empty() {
        out.push_str(&String::from_utf8_lossy(&buf));
    }
    Ok(total)
}

pub(crate) fn send_raw_json(stdin: &Mutex<Option<ChildStdin>>, payload: &Value) -> bool {
    let Ok(mut line) = serde_json::to_string(payload) else {
        return false;
    };
    line.push('\n');
    let Ok(mut guard) = stdin.lock() else {
        return false;
    };
    let Some(w) = guard.as_mut() else {
        return false;
    };
    w.write_all(line.as_bytes()).is_ok() && w.flush().is_ok()
}

pub(crate) fn kill_process_group(pgid: i32, sig: libc::c_int) {
    if pgid > 0 {
        // SAFETY: `kill(-pgid, sig)` targets only the isolated process group created via `setpgid(0, 0)`.
        unsafe {
            libc::kill(-pgid, sig);
        }
    }
}

fn shutdown_handle(handle: Arc<CodexAppServerHandle>, sigterm_grace: Duration) {
    if handle.shutting_down.swap(true, Ordering::AcqRel) {
        return;
    }
    handle.alive.store(false, Ordering::Release);
    if let Ok(mut guard) = handle.stdin.lock() {
        guard.take();
    }
    // Wake all pending RPC calls immediately.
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
        && let Some(turn) = active.take()
    {
        let _ = turn.event_tx.send(ServerTurnEvent::Eof);
    }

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
    // Final sweep ensures no detached grandchild lingers inside the group.
    kill_process_group(handle.pgid, libc::SIGKILL);
    if let Ok(mut rg) = handle.reader_thread.lock()
        && let Some(jh) = rg.take()
    {
        let _ = jh.join();
    }
}

impl CodexAppServerHandle {
    fn spawn(spec: &CodexTurnSpec<'_>) -> Result<Arc<Self>> {
        let fingerprint = CodexSessionFingerprint::from_spec(spec);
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
        cmd.env("TMPDIR", tmpdir);
        if let Some(ch) = spec.codex_home {
            cmd.env("CODEX_HOME", ch);
        }
        cmd.arg("app-server")
            .arg("--stdio")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // SAFETY: `setpgid(0, 0)` is async-signal-safe and isolates the app-server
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
                .name(format!("codex-stderr-{pgid}"))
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
            loaded_thread_id: Mutex::new(None),
            last_turn_was_plan: AtomicBool::new(false),
            active_turn: Mutex::new(None),
            in_flight: AtomicBool::new(false),
            last_active_at: Mutex::new(Instant::now()),
            shutting_down: AtomicBool::new(false),
            reader_thread: Mutex::new(None),
        });

        let reader_handle = Arc::clone(&handle);
        let jh = thread::Builder::new()
            .name(format!("codex-rpc-{pgid}"))
            .spawn(move || {
                let mut reader = BufReader::new(stdout);
                let mut line = String::new();
                loop {
                    match read_bounded_line(&mut reader, &mut line) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {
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
                                    if let Some(id_num) = id_val.as_u64()
                                        && let Ok(mut pending) = reader_handle.pending_rpc.lock()
                                        && let Some(slot) = pending.remove(&id_num)
                                    {
                                        let (lk, cv) = &*slot;
                                        if let Ok(mut w) = lk.lock() {
                                            w.response = Some(val);
                                            cv.notify_all();
                                        }
                                    }
                                }
                                (Some(id_val), Some(_)) => {
                                    // Never stall if server sends an unexpected client request.
                                    let reply = json!({
                                        "jsonrpc": "2.0",
                                        "id": id_val,
                                        "error": {"code": -32601, "message": "unsupported"}
                                    });
                                    let _ = send_raw_json(&reader_handle.stdin, &reply);
                                }
                                (None, Some(method)) => {
                                    let params = val.get("params").cloned().unwrap_or(Value::Null);
                                    if let Ok(active) = reader_handle.active_turn.lock()
                                        && let Some(turn) = active.as_ref()
                                    {
                                        let _ = turn.event_tx.send(ServerTurnEvent::Notification {
                                            method: method.to_owned(),
                                            params,
                                        });
                                    }
                                }
                                (None, None) => {}
                            }
                        }
                    }
                }
                reader_handle.alive.store(false, Ordering::Release);
                if let Ok(mut pending) = reader_handle.pending_rpc.lock() {
                    for (_, slot) in pending.drain() {
                        let (lk, cv) = &*slot;
                        if let Ok(mut w) = lk.lock() {
                            w.response = Some(Value::Null);
                            cv.notify_all();
                        }
                    }
                }
                if let Ok(active) = reader_handle.active_turn.lock()
                    && let Some(turn) = active.as_ref()
                {
                    let _ = turn.event_tx.send(ServerTurnEvent::Eof);
                }
            })
            .map_err(|_| {
                shutdown_handle(Arc::clone(&handle), SIGTERM_GRACE_TIMEOUT);
                "spawn"
            })?;
        if let Ok(mut rg) = handle.reader_thread.lock() {
            *rg = Some(jh);
        }

        // Perform JSON-RPC `initialize` handshake (opting into experimentalApi for collaborationMode).
        let init_res = handle.rpc_call(
            "initialize",
            json!({
                "clientInfo": {
                    "name": "batonbird",
                    "title": "BatonBird",
                    "version": "0.2"
                },
                "capabilities": {
                    "experimentalApi": true
                }
            }),
            RPC_HANDSHAKE_TIMEOUT,
        );
        if init_res.is_err() {
            shutdown_handle(Arc::clone(&handle), SIGTERM_GRACE_TIMEOUT);
            return Err("codex_init_failed");
        }
        let _ = send_raw_json(
            &handle.stdin,
            &json!({"jsonrpc": "2.0", "method": "initialized", "params": {}}),
        );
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
            return Err("rpc_error");
        }
        Ok(resp.get("result").cloned().unwrap_or(Value::Null))
    }

    fn touch(&self) {
        if let Ok(mut ts) = self.last_active_at.lock() {
            *ts = Instant::now();
        }
    }

    fn is_idle_expired(&self, ttl: Duration, now: Instant) -> bool {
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
}

fn item_summary(item: &Value) -> (String, Option<String>) {
    let raw_type = item["type"].as_str().unwrap_or("item");
    match raw_type {
        "commandExecution" | "command_execution" => {
            let cmd = item["command"]
                .as_str()
                .map(|s| redact_and_clip(s, None, 256));
            ("command_execution".to_owned(), cmd)
        }
        "fileChange" | "file_change" => {
            let files: Vec<String> = item["changes"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|c| c["path"].as_str().or_else(|| c.as_str()))
                        .map(|s| redact_and_clip(s, None, 256))
                        .take(3)
                        .collect()
                })
                .unwrap_or_default();
            let detail = (!files.is_empty()).then(|| files.join(", "));
            ("file_change".to_owned(), detail)
        }
        "mcpToolCall" | "mcp_tool_call" => {
            let tool = item["tool"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or("mcp_tool_call")
                .to_owned();
            let detail = item["server"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            (tool, detail)
        }
        "webSearch" | "web_search" => {
            let query = item["query"].as_str().map(|s| redact_and_clip(s, None, 96));
            ("web_search".to_owned(), query)
        }
        // Keep raw names and never expose private reasoning text.
        other => (other.to_owned(), None),
    }
}

fn extract_agent_text(item: &Value) -> Option<String> {
    if let Some(s) = item["text"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(s.to_owned());
    }
    let parts = item["content"].as_array()?;
    let joined: String = parts
        .iter()
        .filter(|p| p["type"].as_str() == Some("text") || p["type"].as_str() == Some("output_text"))
        .filter_map(|p| p["text"].as_str())
        .collect();
    let trimmed = joined.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

enum SessionBackend {
    Codex(Arc<CodexAppServerHandle>),
    Agy(Arc<super::agy_acp::AgyAcpHandle>),
}

impl SessionBackend {
    fn shutdown(self, grace: Duration) {
        match self {
            Self::Codex(h) => shutdown_handle(h, grace),
            Self::Agy(h) => super::agy_acp::shutdown_agy_handle(h, grace),
        }
    }

    fn is_idle_expired(&self, ttl: Duration, now: Instant) -> bool {
        match self {
            Self::Codex(h) => h.is_idle_expired(ttl, now),
            Self::Agy(h) => h.is_idle_expired(ttl, now),
        }
    }

    fn in_flight(&self) -> bool {
        match self {
            Self::Codex(h) => h.in_flight.load(Ordering::Acquire),
            Self::Agy(h) => h.in_flight.load(Ordering::Acquire),
        }
    }
}

#[derive(Default)]
pub struct EngineSessionPool {
    sessions: Mutex<BTreeMap<String, SessionBackend>>,
}

impl EngineSessionPool {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn has_active_turn(&self, scope_id: &str) -> bool {
        let backend = self
            .sessions
            .lock()
            .ok()
            .and_then(|m| match m.get(scope_id) {
                Some(SessionBackend::Codex(h)) => Some(SessionBackend::Codex(Arc::clone(h))),
                Some(SessionBackend::Agy(h)) => Some(SessionBackend::Agy(Arc::clone(h))),
                None => None,
            });
        let Some(b) = backend else {
            return false;
        };
        match b {
            SessionBackend::Codex(h) => {
                if !h.alive.load(Ordering::Acquire) || !h.in_flight.load(Ordering::Acquire) {
                    return false;
                }
                h.active_turn
                    .lock()
                    .ok()
                    .and_then(|a| a.as_ref().and_then(|t| t.turn_id.as_ref()).map(|_| ()))
                    .is_some()
            }
            SessionBackend::Agy(h) => h.has_active_turn(),
        }
    }

    pub fn try_steer(&self, scope_id: &str, text: &str, locale: Locale) -> SteerOutcome {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return SteerOutcome::NotSteerable;
        }
        let backend = self
            .sessions
            .lock()
            .ok()
            .and_then(|m| match m.get(scope_id) {
                Some(SessionBackend::Codex(h)) => Some(SessionBackend::Codex(Arc::clone(h))),
                Some(SessionBackend::Agy(h)) => Some(SessionBackend::Agy(Arc::clone(h))),
                None => None,
            });
        let Some(b) = backend else {
            return SteerOutcome::NotSteerable;
        };
        match b {
            SessionBackend::Agy(h) => h.try_steer(trimmed, locale),
            SessionBackend::Codex(h) => {
                if !h.alive.load(Ordering::Acquire) || !h.in_flight.load(Ordering::Acquire) {
                    return SteerOutcome::NotSteerable;
                }
                let (thread_id, turn_id, progress_tx) = {
                    let Ok(guard) = h.active_turn.lock() else {
                        return SteerOutcome::NotSteerable;
                    };
                    let Some(turn) = guard.as_ref() else {
                        return SteerOutcome::NotSteerable;
                    };
                    let Some(ref tid) = turn.turn_id else {
                        return SteerOutcome::NotSteerable;
                    };
                    (
                        turn.thread_id.clone(),
                        tid.clone(),
                        turn.progress_tx.clone(),
                    )
                };
                let params = json!({
                    "threadId": thread_id,
                    "expectedTurnId": turn_id,
                    "input": [{"type": "text", "text": trimmed}],
                });
                if h.rpc_call("turn/steer", params, STEER_RPC_TIMEOUT).is_ok() {
                    h.touch();
                    if let Some(tx) = progress_tx {
                        let excerpt = redact_and_clip(trimmed, None, 56);
                        let _ = tx.try_send(LiveEvent::SteerInjected {
                            excerpt: (!excerpt.is_empty()).then_some(excerpt),
                        });
                    }
                    SteerOutcome::Steered
                } else {
                    SteerOutcome::NotSteerable
                }
            }
        }
    }

    pub fn evict_scope(&self, scope_id: &str) {
        let removed = self
            .sessions
            .lock()
            .ok()
            .and_then(|mut m| m.remove(scope_id));
        if let Some(b) = removed {
            b.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
    }

    pub fn reap_idle(&self, idle_ttl: Duration, now: Instant) -> usize {
        let stale: Vec<SessionBackend> = {
            let Ok(mut map) = self.sessions.lock() else {
                return 0;
            };
            let keys: Vec<String> = map
                .iter()
                .filter(|(_, b)| b.is_idle_expired(idle_ttl, now))
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        let count = stale.len();
        for b in stale {
            b.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
        count
    }

    pub fn shutdown_all(&self) {
        let all: Vec<SessionBackend> = {
            let Ok(mut map) = self.sessions.lock() else {
                return;
            };
            std::mem::take(&mut *map).into_values().collect()
        };
        for b in all {
            b.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
    }

    pub fn start_reaper(
        self: &Arc<Self>,
        stopping: Arc<AtomicBool>,
        idle_ttl: Duration,
    ) -> JoinHandle<()> {
        let pool = Arc::clone(self);
        thread::Builder::new()
            .name("engine-session-reaper".to_owned())
            .spawn(move || {
                while !stopping.load(Ordering::Acquire) {
                    let deadline = Instant::now() + REAPER_TICK;
                    while !stopping.load(Ordering::Acquire) && Instant::now() < deadline {
                        thread::sleep(Duration::from_millis(250));
                    }
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    let _ = pool.reap_idle(idle_ttl, Instant::now());
                }
            })
            .expect("spawn engine session reaper")
    }

    pub(crate) fn acquire_or_spawn_agy(
        &self,
        scope_id: &str,
        spec: &crate::lane_runtime::AgyTurnSpec<'_>,
        restricted: bool,
    ) -> Result<Arc<super::agy_acp::AgyAcpHandle>> {
        let want_fp = super::agy_acp::AgySessionFingerprint::from_spec(spec, restricted);
        let stale = {
            let mut map = self.sessions.lock().map_err(|_| "lock")?;
            match map.get(scope_id) {
                Some(SessionBackend::Agy(h))
                    if h.alive.load(Ordering::Acquire)
                        && h.fingerprint == want_fp
                        && !h.in_flight.swap(true, Ordering::AcqRel) =>
                {
                    h.touch();
                    return Ok(Arc::clone(h));
                }
                Some(b) if !b.in_flight() => map.remove(scope_id),
                Some(_) => return Err("agy_session_busy"),
                None => None,
            }
        };
        if let Some(old) = stale {
            old.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
        let spawned = super::agy_acp::AgyAcpHandle::spawn(spec, restricted)?;
        spawned.in_flight.store(true, Ordering::Release);
        let mut map = self.sessions.lock().map_err(|_| {
            super::agy_acp::shutdown_agy_handle(Arc::clone(&spawned), SIGTERM_GRACE_TIMEOUT);
            "lock"
        })?;
        map.insert(
            scope_id.to_owned(),
            SessionBackend::Agy(Arc::clone(&spawned)),
        );
        Ok(spawned)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_agy_turn(
        &self,
        scope_id: &str,
        spec: &crate::lane_runtime::AgyTurnSpec<'_>,
        restricted: bool,
        prompt: &str,
        existing_sid: Option<&str>,
        fork_session: bool,
        system_prompt_append: Option<&str>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
    ) -> Result<EngineTurnOutput> {
        self.run_agy_turn_with_max_wall(
            scope_id,
            spec,
            restricted,
            prompt,
            existing_sid,
            fork_session,
            system_prompt_append,
            progress_tx,
            running,
            on_first_step,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_agy_turn_with_max_wall(
        &self,
        scope_id: &str,
        spec: &crate::lane_runtime::AgyTurnSpec<'_>,
        restricted: bool,
        prompt: &str,
        existing_sid: Option<&str>,
        fork_session: bool,
        system_prompt_append: Option<&str>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
        max_wall: Option<Duration>,
    ) -> Result<EngineTurnOutput> {
        super::agy_acp::run_agy_turn_on_pool(
            self,
            scope_id,
            spec,
            restricted,
            prompt,
            existing_sid,
            fork_session,
            system_prompt_append,
            progress_tx,
            running,
            on_first_step,
            max_wall,
        )
    }

    fn acquire_or_spawn(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
    ) -> Result<Arc<CodexAppServerHandle>> {
        let want_fp = CodexSessionFingerprint::from_spec(spec);
        let stale = {
            let mut map = self.sessions.lock().map_err(|_| "lock")?;
            match map.get(scope_id) {
                Some(SessionBackend::Codex(h))
                    if h.alive.load(Ordering::Acquire)
                        && h.fingerprint == want_fp
                        && !h.in_flight.swap(true, Ordering::AcqRel) =>
                {
                    h.touch();
                    return Ok(Arc::clone(h));
                }
                Some(b) if !b.in_flight() => map.remove(scope_id),
                Some(_) => return Err("codex_session_busy"),
                None => None,
            }
        };
        if let Some(old) = stale {
            old.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
        let spawned = CodexAppServerHandle::spawn(spec)?;
        spawned.in_flight.store(true, Ordering::Release);
        let mut map = self.sessions.lock().map_err(|_| {
            shutdown_handle(Arc::clone(&spawned), SIGTERM_GRACE_TIMEOUT);
            "lock"
        })?;
        map.insert(
            scope_id.to_owned(),
            SessionBackend::Codex(Arc::clone(&spawned)),
        );
        Ok(spawned)
    }

    fn ensure_loaded_thread(
        handle: &CodexAppServerHandle,
        spec: &CodexTurnSpec<'_>,
        developer_instructions: Option<&str>,
        require_existing: bool,
    ) -> Result<String> {
        let sandbox_mode = if spec.sandbox || spec.restricted {
            "read-only"
        } else {
            "danger-full-access"
        };
        let service_tier = if spec.fast && !spec.restricted {
            "fast"
        } else {
            "default"
        };
        let existing_sid = spec.session_id.map(str::trim).filter(|s| !s.is_empty());
        let loaded = handle.loaded_thread_id.lock().ok().and_then(|g| g.clone());

        let thread_id = if spec.fork_session
            && let Some(sid) = existing_sid
        {
            let params = json!({
                "threadId": sid,
                "cwd": spec.cwd.to_string_lossy(),
                "sandbox": sandbox_mode,
                "approvalPolicy": "never",
                "model": spec.model.trim(),
                "serviceTier": service_tier,
            });
            let v = handle.rpc_call("thread/fork", params, RPC_HANDSHAKE_TIMEOUT)?;
            v["thread"]["id"]
                .as_str()
                .map(str::to_owned)
                .ok_or("codex_thread_missing")?
        } else if let Some(sid) = existing_sid {
            if loaded.as_deref() == Some(sid) {
                sid.to_owned()
            } else {
                let params = json!({
                    "threadId": sid,
                    "cwd": spec.cwd.to_string_lossy(),
                    "sandbox": sandbox_mode,
                    "approvalPolicy": "never",
                    "model": spec.model.trim(),
                    "serviceTier": service_tier,
                });
                let v = handle.rpc_call("thread/resume", params, RPC_HANDSHAKE_TIMEOUT)?;
                v["thread"]["id"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| sid.to_owned())
            }
        } else if require_existing {
            return Err("codex_session_missing");
        } else {
            let mut params = json!({
                "cwd": spec.cwd.to_string_lossy(),
                "sandbox": sandbox_mode,
                "approvalPolicy": "never",
                "model": spec.model.trim(),
                "serviceTier": service_tier,
            });
            if let Some(dev) = developer_instructions
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                params["developerInstructions"] = json!(dev);
            }
            let v = handle.rpc_call("thread/start", params, RPC_HANDSHAKE_TIMEOUT)?;
            v["thread"]["id"]
                .as_str()
                .map(str::to_owned)
                .ok_or("codex_thread_missing")?
        };
        if let Ok(mut g) = handle.loaded_thread_id.lock() {
            *g = Some(thread_id.clone());
        }
        Ok(thread_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_codex_turn(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
        prompt: &str,
        developer_instructions: Option<&str>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
    ) -> Result<EngineTurnOutput> {
        self.run_codex_turn_with_mode(
            scope_id,
            spec,
            prompt,
            developer_instructions,
            CodexTurnMode::Default,
            progress_tx,
            running,
            on_first_step,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_codex_turn_with_mode(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
        prompt: &str,
        developer_instructions: Option<&str>,
        mode: CodexTurnMode,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        mut on_first_step: impl FnMut(),
    ) -> Result<EngineTurnOutput> {
        if spec.model.trim().is_empty()
            || spec.model.starts_with('-')
            || spec.model.chars().any(char::is_control)
        {
            return Err("policy");
        }
        if !running() {
            return Err("inactive");
        }
        let handle = self.acquire_or_spawn(scope_id, spec)?;
        struct InFlightReset<'a>(&'a CodexAppServerHandle);
        impl Drop for InFlightReset<'_> {
            fn drop(&mut self) {
                if let Ok(mut active) = self.0.active_turn.lock() {
                    active.take();
                }
                self.0.in_flight.store(false, Ordering::Release);
                self.0.touch();
            }
        }
        let _inflight = InFlightReset(&handle);

        let service_tier = if spec.fast && !spec.restricted {
            "fast"
        } else {
            "default"
        };
        let thread_id =
            match Self::ensure_loaded_thread(&handle, spec, developer_instructions, false) {
                Ok(id) => id,
                Err(e) => {
                    drop(_inflight);
                    self.evict_scope(scope_id);
                    return Err(e);
                }
            };

        // Register turn event channel BEFORE `turn/start` so zero notifications are missed.
        let (event_tx, event_rx) = mpsc::channel();
        if let Ok(mut active) = handle.active_turn.lock() {
            *active = Some(ActiveTurnState {
                thread_id: thread_id.clone(),
                turn_id: None,
                event_tx,
                progress_tx: progress_tx.clone(),
            });
        }

        let mut start_params = json!({
            "threadId": thread_id,
            "input": [{"type": "text", "text": prompt}],
            "approvalPolicy": "never",
            "serviceTier": service_tier,
            "serviceTierForTurn": service_tier,
        });
        match mode {
            CodexTurnMode::Plan => {
                start_params["collaborationMode"] =
                    build_collaboration_mode("plan", spec.model, spec.effort);
            }
            CodexTurnMode::Default => {
                start_params["model"] = json!(spec.model.trim());
                if !spec.effort.trim().is_empty() {
                    start_params["effort"] = json!(spec.effort.trim());
                }
                if handle.last_turn_was_plan.load(Ordering::Acquire) {
                    start_params["collaborationMode"] =
                        build_collaboration_mode("default", spec.model, spec.effort);
                }
            }
        }
        let start_res = match handle.rpc_call("turn/start", start_params, RPC_HANDSHAKE_TIMEOUT) {
            Ok(v) => v,
            Err(e) => {
                drop(_inflight);
                self.evict_scope(scope_id);
                return Err(e);
            }
        };
        handle
            .last_turn_was_plan
            .store(mode == CodexTurnMode::Plan, Ordering::Release);
        let Some(active_turn_id) = start_res["turn"]["id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
        else {
            drop(_inflight);
            self.evict_scope(scope_id);
            return Err("codex_turn_id_missing");
        };
        if let Ok(mut active) = handle.active_turn.lock()
            && let Some(t) = active.as_mut()
        {
            t.turn_id = Some(active_turn_id.clone());
        }
        if let Some(ref tx) = progress_tx {
            let _ = tx.try_send(LiveEvent::ModelInfo {
                model: spec.model.trim().to_owned(),
            });
        }

        // Per-turn state reset.
        let mut step_map: HashMap<String, u64> = HashMap::new();
        let mut next_step: u64 = 1;
        let mut item_deltas: HashMap<String, String> = HashMap::new();
        let mut last_agent_message: Option<String> = None;
        let mut last_final_agent_message: Option<String> = None;
        let mut last_plan_message: Option<String> = None;
        let mut output_bytes: u64 = 0;
        let mut interrupt_sent_at: Option<Instant> = None;
        let mut watchdog =
            PersistentTurnWatchdog::new(Instant::now(), None).with_max_wall(COMPACT_MAX_WALL);

        loop {
            let now = Instant::now();
            if !running() {
                match interrupt_sent_at {
                    None => {
                        interrupt_sent_at = Some(now);
                        let _ = handle.rpc_call(
                            "turn/interrupt",
                            json!({"threadId": thread_id, "turnId": active_turn_id}),
                            STEER_RPC_TIMEOUT,
                        );
                    }
                    Some(sent)
                        if now.saturating_duration_since(sent) >= INTERRUPT_GRACE_TIMEOUT =>
                    {
                        drop(_inflight);
                        self.evict_scope(scope_id);
                        return Err("cancelled");
                    }
                    Some(_) => {}
                }
            } else if let Err(stage) = watchdog.poll(
                now,
                handle.pgid,
                output_bytes,
                "codex",
                scope_id,
                progress_tx.as_ref(),
            ) {
                let _ = super::emit(json!({
                    "engine_timeout": true,
                    "engine": "codex",
                    "stage": stage,
                    "elapsed_secs": watchdog.elapsed_secs(now),
                    "silent_secs": watchdog.silent_secs(now),
                    "first_fired": watchdog.first_fired(),
                    "scope": scope_id,
                }));
                drop(_inflight);
                self.evict_scope(scope_id);
                return Err(stage);
            }

            match event_rx.recv_timeout(Duration::from_millis(150)) {
                Ok(ServerTurnEvent::Eof) => {
                    // Fail-closed: NEVER replay in-flight prompt or steered messages.
                    drop(_inflight);
                    self.evict_scope(scope_id);
                    return Err("stream");
                }
                Ok(ServerTurnEvent::Notification { method, params }) => {
                    if let Some(ev_turn) = params["turnId"]
                        .as_str()
                        .or_else(|| params.pointer("/turn/id").and_then(Value::as_str))
                        && ev_turn != active_turn_id
                    {
                        continue;
                    }
                    if method == "error" {
                        handle.touch();
                        if params["willRetry"].as_bool().unwrap_or(false) {
                            let raw_msg = params
                                .pointer("/error/message")
                                .and_then(Value::as_str)
                                .or_else(|| {
                                    params
                                        .pointer("/error/codexErrorInfo")
                                        .and_then(Value::as_str)
                                })
                                .unwrap_or("upstream error");
                            let err_now = Instant::now();
                            if let Err(stage) = watchdog.note_upstream_retry(
                                err_now,
                                "codex",
                                scope_id,
                                None,
                                raw_msg,
                                progress_tx.as_ref(),
                            ) {
                                let _ = super::emit(json!({
                                    "engine_timeout": true,
                                    "engine": "codex",
                                    "stage": stage,
                                    "elapsed_secs": watchdog.elapsed_secs(err_now),
                                    "silent_secs": watchdog.silent_secs(err_now),
                                    "first_fired": watchdog.first_fired(),
                                    "scope": scope_id,
                                }));
                                drop(_inflight);
                                self.evict_scope(scope_id);
                                return Err(stage);
                            }
                        }
                        continue;
                    }
                    watchdog.note_rpc_event(Instant::now(), progress_tx.as_ref());
                    handle.touch();
                    match method.as_str() {
                        "item/started" => {
                            let item = &params["item"];
                            let raw_type = item["type"].as_str().unwrap_or("item");
                            if matches!(raw_type, "userMessage" | "user_message") {
                                continue;
                            }
                            if !watchdog.first_fired() {
                                watchdog.mark_first_fired();
                                on_first_step();
                            }
                            if matches!(
                                raw_type,
                                "reasoning" | "agentMessage" | "agent_message" | "plan"
                            ) {
                                continue;
                            }
                            let item_id = item["id"].as_str().unwrap_or("");
                            let idx = if !item_id.is_empty() {
                                *step_map.entry(item_id.to_owned()).or_insert_with(|| {
                                    let id = next_step;
                                    next_step += 1;
                                    id
                                })
                            } else {
                                let id = next_step;
                                next_step += 1;
                                id
                            };
                            let (kind, detail) = item_summary(item);
                            if let Some(ref tx) = progress_tx {
                                let _ = tx.try_send(LiveEvent::StepStart {
                                    step_index: Some(idx),
                                    kind,
                                    detail,
                                });
                            }
                        }
                        "item/commandExecution/outputDelta" => {
                            if let Some(delta) = params["delta"].as_str() {
                                output_bytes = output_bytes.saturating_add(delta.len() as u64);
                            }
                        }
                        "item/agentMessage/delta" | "item/plan/delta" => {
                            if !watchdog.first_fired() {
                                watchdog.mark_first_fired();
                                on_first_step();
                            }
                            let item_id = params["itemId"].as_str().unwrap_or("");
                            if let Some(delta) = params["delta"].as_str() {
                                output_bytes = output_bytes.saturating_add(delta.len() as u64);
                                if !item_id.is_empty() {
                                    let buf = item_deltas.entry(item_id.to_owned()).or_default();
                                    if buf.len() + delta.len() <= MAX_OUTPUT_CHARS {
                                        buf.push_str(delta);
                                    }
                                }
                                if let Some(ref tx) = progress_tx {
                                    let _ = tx.try_send(LiveEvent::StreamPreview {
                                        text: delta.to_owned(),
                                    });
                                }
                            }
                        }
                        "item/completed" => {
                            let item = &params["item"];
                            let raw_type = item["type"].as_str().unwrap_or("item");
                            let item_id = item["id"].as_str().unwrap_or("");
                            if raw_type == "plan" {
                                let msg = extract_agent_text(item).or_else(|| {
                                    item_deltas
                                        .get(item_id)
                                        .map(|s| s.trim().to_owned())
                                        .filter(|s| !s.is_empty())
                                });
                                if let Some(m) = msg {
                                    last_plan_message = Some(m);
                                }
                            } else if raw_type == "agentMessage" || raw_type == "agent_message" {
                                let msg = extract_agent_text(item).or_else(|| {
                                    item_deltas
                                        .get(item_id)
                                        .map(|s| s.trim().to_owned())
                                        .filter(|s| !s.is_empty())
                                });
                                if let Some(m) = msg {
                                    if item["phase"].as_str() == Some("final_answer") {
                                        last_final_agent_message = Some(m.clone());
                                    }
                                    last_agent_message = Some(m);
                                }
                            } else if let Some(idx) = step_map.get(item_id).copied() {
                                let status_str = item["status"].as_str().unwrap_or("");
                                let ok = !matches!(status_str, "failed" | "declined" | "error")
                                    && item
                                        .get("exitCode")
                                        .and_then(Value::as_i64)
                                        .is_none_or(|c| c == 0);
                                if let Some(ref tx) = progress_tx {
                                    let _ = tx.try_send(LiveEvent::StepDone {
                                        step_index: Some(idx),
                                        ok,
                                    });
                                }
                            }
                        }
                        "thread/tokenUsage/updated" => {
                            // Heartbeat only; resets idle timer above.
                        }
                        "turn/completed" => {
                            let status = params
                                .pointer("/turn/status")
                                .and_then(Value::as_str)
                                .unwrap_or("completed");
                            return match status {
                                "interrupted" => Err("cancelled"),
                                "failed" => Err("codex_turn_failed"),
                                _ => {
                                    let text = match mode {
                                        CodexTurnMode::Plan => last_plan_message
                                            .or(last_final_agent_message)
                                            .or(last_agent_message)
                                            .unwrap_or_default(),
                                        CodexTurnMode::Default => last_final_agent_message
                                            .or(last_agent_message)
                                            .unwrap_or_default(),
                                    };
                                    Ok(EngineTurnOutput {
                                        text,
                                        session_id: Some(thread_id),
                                    })
                                }
                            };
                        }
                        _ => {}
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    drop(_inflight);
                    self.evict_scope(scope_id);
                    return Err("stream");
                }
            }
        }
    }

    pub fn run_codex_compact(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        mut on_first_step: impl FnMut(),
    ) -> Result<CodexCompactOutput> {
        if spec.session_id.map(str::trim).is_none_or(str::is_empty) {
            return Err("codex_session_missing");
        }
        if !running() {
            return Err("inactive");
        }
        let handle = self.acquire_or_spawn(scope_id, spec)?;
        struct InFlightReset<'a>(&'a CodexAppServerHandle);
        impl Drop for InFlightReset<'_> {
            fn drop(&mut self) {
                if let Ok(mut active) = self.0.active_turn.lock() {
                    active.take();
                }
                self.0.in_flight.store(false, Ordering::Release);
                self.0.touch();
            }
        }
        let _inflight = InFlightReset(&handle);

        let thread_id = match Self::ensure_loaded_thread(&handle, spec, None, true) {
            Ok(id) => id,
            Err(e) => {
                drop(_inflight);
                self.evict_scope(scope_id);
                return Err(e);
            }
        };

        // Register channel BEFORE `thread/compact/start` (`turn_id` stays `None` so compaction is non-steerable).
        let (event_tx, event_rx) = mpsc::channel();
        if let Ok(mut active) = handle.active_turn.lock() {
            *active = Some(ActiveTurnState {
                thread_id: thread_id.clone(),
                turn_id: None,
                event_tx,
                progress_tx: progress_tx.clone(),
            });
        }
        if let Err(e) = handle.rpc_call(
            "thread/compact/start",
            json!({"threadId": thread_id}),
            RPC_HANDSHAKE_TIMEOUT,
        ) {
            drop(_inflight);
            self.evict_scope(scope_id);
            return Err(e);
        }
        if let Some(ref tx) = progress_tx {
            let _ = tx.try_send(LiveEvent::ModelInfo {
                model: spec.model.trim().to_owned(),
            });
        }

        let mut compact_turn_id: Option<String> = None;
        let mut last_tokens: Option<(u64, u64)> = None;
        let mut compact_step_idx: Option<u64> = None;
        let mut interrupt_sent_at: Option<Instant> = None;
        let mut watchdog =
            PersistentTurnWatchdog::new(Instant::now(), None).with_max_wall(COMPACT_MAX_WALL);

        loop {
            let now = Instant::now();
            if !running() {
                match interrupt_sent_at {
                    None => {
                        interrupt_sent_at = Some(now);
                        if let Some(ref tid) = compact_turn_id {
                            let _ = handle.rpc_call(
                                "turn/interrupt",
                                json!({"threadId": thread_id, "turnId": tid}),
                                STEER_RPC_TIMEOUT,
                            );
                        }
                    }
                    Some(sent)
                        if now.saturating_duration_since(sent) >= INTERRUPT_GRACE_TIMEOUT =>
                    {
                        drop(_inflight);
                        self.evict_scope(scope_id);
                        return Err("cancelled");
                    }
                    Some(_) => {}
                }
            } else if let Err(stage) =
                watchdog.poll(now, handle.pgid, 0, "codex", scope_id, progress_tx.as_ref())
            {
                let _ = super::emit(json!({
                    "engine_timeout": true,
                    "engine": "codex",
                    "stage": stage,
                    "elapsed_secs": watchdog.elapsed_secs(now),
                    "silent_secs": watchdog.silent_secs(now),
                    "first_fired": watchdog.first_fired(),
                    "scope": scope_id,
                }));
                drop(_inflight);
                self.evict_scope(scope_id);
                return Err(stage);
            }

            match event_rx.recv_timeout(Duration::from_millis(150)) {
                Ok(ServerTurnEvent::Eof) => {
                    drop(_inflight);
                    self.evict_scope(scope_id);
                    return Err("stream");
                }
                Ok(ServerTurnEvent::Notification { method, params }) => {
                    if let Some(ev_thread) = params["threadId"].as_str()
                        && ev_thread != thread_id
                    {
                        continue;
                    }
                    if method == "error" {
                        handle.touch();
                        if params["willRetry"].as_bool().unwrap_or(false) {
                            let raw_msg = params
                                .pointer("/error/message")
                                .and_then(Value::as_str)
                                .or_else(|| {
                                    params
                                        .pointer("/error/codexErrorInfo")
                                        .and_then(Value::as_str)
                                })
                                .unwrap_or("upstream error");
                            let err_now = Instant::now();
                            if let Err(stage) = watchdog.note_upstream_retry(
                                err_now,
                                "codex",
                                scope_id,
                                None,
                                raw_msg,
                                progress_tx.as_ref(),
                            ) {
                                let _ = super::emit(json!({
                                    "engine_timeout": true,
                                    "engine": "codex",
                                    "stage": stage,
                                    "elapsed_secs": watchdog.elapsed_secs(err_now),
                                    "silent_secs": watchdog.silent_secs(err_now),
                                    "first_fired": watchdog.first_fired(),
                                    "scope": scope_id,
                                }));
                                drop(_inflight);
                                self.evict_scope(scope_id);
                                return Err(stage);
                            }
                        }
                        continue;
                    }
                    watchdog.note_rpc_event(Instant::now(), progress_tx.as_ref());
                    handle.touch();
                    match method.as_str() {
                        "turn/started" => {
                            if compact_turn_id.is_none() {
                                compact_turn_id = params
                                    .pointer("/turn/id")
                                    .and_then(Value::as_str)
                                    .map(str::to_owned);
                            }
                        }
                        "item/started" => {
                            if params["item"]["type"].as_str() == Some("contextCompaction") {
                                if !watchdog.first_fired() {
                                    watchdog.mark_first_fired();
                                    on_first_step();
                                }
                                compact_step_idx = Some(1);
                                if let Some(ref tx) = progress_tx {
                                    let _ = tx.try_send(LiveEvent::StepStart {
                                        step_index: Some(1),
                                        kind: "context_compaction".to_owned(),
                                        detail: None,
                                    });
                                }
                            }
                        }
                        "item/completed" => {
                            if params["item"]["type"].as_str() == Some("contextCompaction")
                                && let Some(idx) = compact_step_idx.take()
                                && let Some(ref tx) = progress_tx
                            {
                                let _ = tx.try_send(LiveEvent::StepDone {
                                    step_index: Some(idx),
                                    ok: true,
                                });
                            }
                        }
                        "thread/tokenUsage/updated" => {
                            let last_total = params
                                .pointer("/tokenUsage/last/totalTokens")
                                .and_then(Value::as_u64);
                            let ctx_win = params
                                .pointer("/tokenUsage/modelContextWindow")
                                .and_then(Value::as_u64);
                            if let (Some(used), Some(win)) = (last_total, ctx_win) {
                                last_tokens = Some((used, win));
                            }
                        }
                        "thread/compacted" => {
                            // Deprecated heartbeat; completion is confirmed by `turn/completed`.
                        }
                        "turn/completed" => {
                            let ev_turn = params
                                .pointer("/turn/id")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            if compact_turn_id
                                .as_deref()
                                .is_some_and(|cid| !ev_turn.is_empty() && ev_turn != cid)
                            {
                                continue;
                            }
                            let status = params
                                .pointer("/turn/status")
                                .and_then(Value::as_str)
                                .unwrap_or("completed");
                            return match status {
                                "interrupted" => Err("cancelled"),
                                "failed" => Err("codex_compact_failed"),
                                _ => {
                                    let _ = super::emit(json!({
                                        "codex_compacted": scope_id,
                                        "thread_id": thread_id,
                                        "elapsed_secs": watchdog.elapsed_secs(Instant::now()),
                                    }));
                                    Ok(CodexCompactOutput {
                                        thread_id,
                                        last_tokens,
                                    })
                                }
                            };
                        }
                        _ => {}
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    drop(_inflight);
                    self.evict_scope(scope_id);
                    return Err("stream");
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_codex_review(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
        target: CodexReviewTarget,
        developer_instructions: Option<&str>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        mut on_first_step: impl FnMut(),
    ) -> Result<EngineTurnOutput> {
        if spec.model.trim().is_empty()
            || spec.model.starts_with('-')
            || spec.model.chars().any(char::is_control)
        {
            return Err("policy");
        }
        let target_json = match target {
            CodexReviewTarget::UncommittedChanges => json!({"type": "uncommittedChanges"}),
            CodexReviewTarget::Custom(instr) => {
                let trimmed = instr.trim();
                if trimmed.is_empty() {
                    return Err("policy");
                }
                json!({"type": "custom", "instructions": trimmed})
            }
        };
        if !running() {
            return Err("inactive");
        }
        let handle = self.acquire_or_spawn(scope_id, spec)?;
        struct InFlightReset<'a>(&'a CodexAppServerHandle);
        impl Drop for InFlightReset<'_> {
            fn drop(&mut self) {
                if let Ok(mut active) = self.0.active_turn.lock() {
                    active.take();
                }
                self.0.in_flight.store(false, Ordering::Release);
                self.0.touch();
            }
        }
        let _inflight = InFlightReset(&handle);

        let thread_id =
            match Self::ensure_loaded_thread(&handle, spec, developer_instructions, false) {
                Ok(id) => id,
                Err(e) => {
                    drop(_inflight);
                    self.evict_scope(scope_id);
                    return Err(e);
                }
            };

        // Keep `active_turn.turn_id = None` so ordinary chat steer cannot inject into a review turn.
        let (event_tx, event_rx) = mpsc::channel();
        if let Ok(mut active) = handle.active_turn.lock() {
            *active = Some(ActiveTurnState {
                thread_id: thread_id.clone(),
                turn_id: None,
                event_tx,
                progress_tx: progress_tx.clone(),
            });
        }
        let start_res = match handle.rpc_call(
            "review/start",
            json!({
                "threadId": thread_id,
                "target": target_json,
                "delivery": "inline",
            }),
            RPC_HANDSHAKE_TIMEOUT,
        ) {
            Ok(v) => v,
            Err(e) => {
                drop(_inflight);
                self.evict_scope(scope_id);
                return Err(e);
            }
        };
        let Some(review_turn_id) = start_res["turn"]["id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
        else {
            drop(_inflight);
            self.evict_scope(scope_id);
            return Err("codex_turn_id_missing");
        };
        if let Some(ref tx) = progress_tx {
            let _ = tx.try_send(LiveEvent::ModelInfo {
                model: spec.model.trim().to_owned(),
            });
        }

        let mut step_map: HashMap<String, u64> = HashMap::new();
        let mut next_step: u64 = 1;
        let mut item_deltas: HashMap<String, String> = HashMap::new();
        let mut last_agent_message: Option<String> = None;
        let mut last_final_agent_message: Option<String> = None;
        let mut last_review_message: Option<String> = None;
        let mut output_bytes: u64 = 0;
        let mut interrupt_sent_at: Option<Instant> = None;
        let mut watchdog =
            PersistentTurnWatchdog::new(Instant::now(), None).with_max_wall(COMPACT_MAX_WALL);

        loop {
            let now = Instant::now();
            if !running() {
                match interrupt_sent_at {
                    None => {
                        interrupt_sent_at = Some(now);
                        let _ = handle.rpc_call(
                            "turn/interrupt",
                            json!({"threadId": thread_id, "turnId": review_turn_id}),
                            STEER_RPC_TIMEOUT,
                        );
                    }
                    Some(sent)
                        if now.saturating_duration_since(sent) >= INTERRUPT_GRACE_TIMEOUT =>
                    {
                        drop(_inflight);
                        self.evict_scope(scope_id);
                        return Err("cancelled");
                    }
                    Some(_) => {}
                }
            } else if let Err(stage) = watchdog.poll(
                now,
                handle.pgid,
                output_bytes,
                "codex",
                scope_id,
                progress_tx.as_ref(),
            ) {
                let _ = super::emit(json!({
                    "engine_timeout": true,
                    "engine": "codex",
                    "stage": stage,
                    "elapsed_secs": watchdog.elapsed_secs(now),
                    "silent_secs": watchdog.silent_secs(now),
                    "first_fired": watchdog.first_fired(),
                    "scope": scope_id,
                }));
                drop(_inflight);
                self.evict_scope(scope_id);
                return Err(stage);
            }

            match event_rx.recv_timeout(Duration::from_millis(150)) {
                Ok(ServerTurnEvent::Eof) => {
                    drop(_inflight);
                    self.evict_scope(scope_id);
                    return Err("stream");
                }
                Ok(ServerTurnEvent::Notification { method, params }) => {
                    let ev_turn = params["turnId"]
                        .as_str()
                        .or_else(|| params.pointer("/turn/id").and_then(Value::as_str));
                    let ev_root = params.pointer("/turn/rootTurnId").and_then(Value::as_str);
                    if method != "turn/completed"
                        && let Some(et) = ev_turn
                        && et != review_turn_id
                        && ev_root != Some(review_turn_id.as_str())
                    {
                        continue;
                    }
                    if method == "error" {
                        handle.touch();
                        if params["willRetry"].as_bool().unwrap_or(false) {
                            let raw_msg = params
                                .pointer("/error/message")
                                .and_then(Value::as_str)
                                .or_else(|| {
                                    params
                                        .pointer("/error/codexErrorInfo")
                                        .and_then(Value::as_str)
                                })
                                .unwrap_or("upstream error");
                            let err_now = Instant::now();
                            if let Err(stage) = watchdog.note_upstream_retry(
                                err_now,
                                "codex",
                                scope_id,
                                None,
                                raw_msg,
                                progress_tx.as_ref(),
                            ) {
                                let _ = super::emit(json!({
                                    "engine_timeout": true,
                                    "engine": "codex",
                                    "stage": stage,
                                    "elapsed_secs": watchdog.elapsed_secs(err_now),
                                    "silent_secs": watchdog.silent_secs(err_now),
                                    "first_fired": watchdog.first_fired(),
                                    "scope": scope_id,
                                }));
                                drop(_inflight);
                                self.evict_scope(scope_id);
                                return Err(stage);
                            }
                        }
                        continue;
                    }
                    watchdog.note_rpc_event(Instant::now(), progress_tx.as_ref());
                    handle.touch();
                    match method.as_str() {
                        "item/started" => {
                            let item = &params["item"];
                            let raw_type = item["type"].as_str().unwrap_or("item");
                            if matches!(
                                raw_type,
                                "userMessage" | "user_message" | "enteredReviewMode"
                            ) {
                                continue;
                            }
                            if !watchdog.first_fired() {
                                watchdog.mark_first_fired();
                                on_first_step();
                            }
                            if matches!(
                                raw_type,
                                "reasoning" | "agentMessage" | "agent_message" | "exitedReviewMode"
                            ) {
                                continue;
                            }
                            let item_id = item["id"].as_str().unwrap_or("");
                            let idx = if !item_id.is_empty() {
                                *step_map.entry(item_id.to_owned()).or_insert_with(|| {
                                    let id = next_step;
                                    next_step += 1;
                                    id
                                })
                            } else {
                                let id = next_step;
                                next_step += 1;
                                id
                            };
                            let (kind, detail) = item_summary(item);
                            if let Some(ref tx) = progress_tx {
                                let _ = tx.try_send(LiveEvent::StepStart {
                                    step_index: Some(idx),
                                    kind,
                                    detail,
                                });
                            }
                        }
                        "item/commandExecution/outputDelta" => {
                            if let Some(delta) = params["delta"].as_str() {
                                output_bytes = output_bytes.saturating_add(delta.len() as u64);
                            }
                        }
                        "item/agentMessage/delta" => {
                            if !watchdog.first_fired() {
                                watchdog.mark_first_fired();
                                on_first_step();
                            }
                            let item_id = params["itemId"].as_str().unwrap_or("");
                            if let Some(delta) = params["delta"].as_str() {
                                output_bytes = output_bytes.saturating_add(delta.len() as u64);
                                if !item_id.is_empty() {
                                    let buf = item_deltas.entry(item_id.to_owned()).or_default();
                                    if buf.len() + delta.len() <= MAX_OUTPUT_CHARS {
                                        buf.push_str(delta);
                                    }
                                }
                                if let Some(ref tx) = progress_tx {
                                    let _ = tx.try_send(LiveEvent::StreamPreview {
                                        text: delta.to_owned(),
                                    });
                                }
                            }
                        }
                        "item/completed" => {
                            let item = &params["item"];
                            let raw_type = item["type"].as_str().unwrap_or("item");
                            let item_id = item["id"].as_str().unwrap_or("");
                            if raw_type == "exitedReviewMode" {
                                if let Some(rev) = item["review"]
                                    .as_str()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                {
                                    last_review_message = Some(rev.to_owned());
                                }
                            } else if raw_type == "agentMessage" || raw_type == "agent_message" {
                                let msg = extract_agent_text(item).or_else(|| {
                                    item_deltas
                                        .get(item_id)
                                        .map(|s| s.trim().to_owned())
                                        .filter(|s| !s.is_empty())
                                });
                                if let Some(m) = msg {
                                    if item["phase"].as_str() == Some("final_answer") {
                                        last_final_agent_message = Some(m.clone());
                                    }
                                    last_agent_message = Some(m);
                                }
                            } else if let Some(idx) = step_map.get(item_id).copied() {
                                let status_str = item["status"].as_str().unwrap_or("");
                                let ok = !matches!(status_str, "failed" | "declined" | "error")
                                    && item
                                        .get("exitCode")
                                        .and_then(Value::as_i64)
                                        .is_none_or(|c| c == 0);
                                if let Some(ref tx) = progress_tx {
                                    let _ = tx.try_send(LiveEvent::StepDone {
                                        step_index: Some(idx),
                                        ok,
                                    });
                                }
                            }
                        }
                        "turn/completed" => {
                            let ev_id = params
                                .pointer("/turn/id")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            if ev_id != review_turn_id {
                                continue;
                            }
                            let status = params
                                .pointer("/turn/status")
                                .and_then(Value::as_str)
                                .unwrap_or("completed");
                            return match status {
                                "interrupted" => Err("cancelled"),
                                "failed" => Err("codex_review_failed"),
                                _ => {
                                    let text = last_final_agent_message
                                        .or(last_agent_message)
                                        .or(last_review_message)
                                        .unwrap_or_default();
                                    Ok(EngineTurnOutput {
                                        text,
                                        session_id: Some(thread_id),
                                    })
                                }
                            };
                        }
                        _ => {}
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    drop(_inflight);
                    self.evict_scope(scope_id);
                    return Err("stream");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    fn write_mock_codex(dir: &std::path::Path, mode: &str) -> PathBuf {
        let script = dir.join(format!("mock-codex-{mode}.py"));
        let log_file = dir.join(format!("mock-codex-{mode}.log"));
        let pid_file = dir.join(format!("mock-child-{mode}.pid"));
        let code = format!(
            r#"#!/usr/bin/env python3
import json, os, subprocess, sys, threading, time

LOG = {log_path:?}
MODE = {mode:?}
PID_FILE = {pid_path:?}
send_lock = threading.Lock()
active_turn = None
steered = []

def log(obj):
    with open(LOG, "a") as f:
        f.write(json.dumps(obj) + "\n")

def send(obj):
    with send_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

def run_turn(tid, turn_id, prompt):
    global active_turn
    if MODE == "eof":
        time.sleep(0.08)
        os._exit(1)
    if MODE == "ignore_interrupt":
        send({{"method":"item/started","params":{{"threadId":tid,"turnId":turn_id,"startedAtMs":1,"item":{{"id":"cmd1","type":"commandExecution","command":"sleep 10"}}}}}})
        time.sleep(30)
        return
    if MODE == "error_retry_loop":
        for i in range(1, 9):
            send({{"method":"error","params":{{"threadId":tid,"turnId":turn_id,"willRetry":True,"error":{{"message":f"Reconnecting... {{i}}/8 stream idle timeout"}}}}}})
        time.sleep(2.0)
        return
    if MODE == "error_retry_then_recover":
        send({{"method":"error","params":{{"threadId":tid,"turnId":turn_id,"willRetry":True,"error":{{"message":"API error (attempt 2): request failed: stream idle timeout (5m0s): context deadline exceeded"}}}}}})
        time.sleep(0.05)
    if MODE == "trace_filter":
        send({{"method":"item/started","params":{{"threadId":tid,"turnId":turn_id,"startedAtMs":1,"item":{{"id":"u1","type":"userMessage"}}}}}})
        send({{"method":"item/completed","params":{{"threadId":tid,"turnId":turn_id,"completedAtMs":2,"item":{{"id":"u1","type":"userMessage","status":"completed"}}}}}})
        send({{"method":"item/started","params":{{"threadId":tid,"turnId":turn_id,"startedAtMs":3,"item":{{"id":"u2","type":"user_message"}}}}}})
        send({{"method":"item/completed","params":{{"threadId":tid,"turnId":turn_id,"completedAtMs":4,"item":{{"id":"u2","type":"user_message","status":"completed"}}}}}})
        send({{"method":"item/started","params":{{"threadId":tid,"turnId":turn_id,"startedAtMs":5,"item":{{"id":"r1","type":"reasoning"}}}}}})
        send({{"method":"item/completed","params":{{"threadId":tid,"turnId":turn_id,"completedAtMs":6,"item":{{"id":"r1","type":"reasoning","status":"completed"}}}}}})
    send({{"method":"item/started","params":{{"threadId":tid,"turnId":turn_id,"startedAtMs":1,"item":{{"id":"cmd1","type":"commandExecution","command":"echo hi"}}}}}})
    send({{"method":"item/commandExecution/outputDelta","params":{{"threadId":tid,"turnId":turn_id,"itemId":"cmd1","delta":"hi\n"}}}})
    send({{"method":"thread/tokenUsage/updated","params":{{"threadId":tid,"turnId":turn_id,"tokenUsage":{{"last":{{"inputTokens":1,"cachedInputTokens":0,"outputTokens":1,"reasoningOutputTokens":0,"totalTokens":2}},"total":{{"inputTokens":1,"cachedInputTokens":0,"outputTokens":1,"reasoningOutputTokens":0,"totalTokens":2}}}}}}}})
    if MODE == "wait_steer":
        deadline = time.time() + 4.0
        while time.time() < deadline and len(steered) < 2:
            time.sleep(0.03)
    elif MODE == "reject_steer":
        time.sleep(1.0)
    elif MODE == "interruptible":
        time.sleep(4.0)
        if active_turn != turn_id:
            return
    elif MODE == "spawn_grandchild":
        p = subprocess.Popen(["sleep", "60"])
        with open(PID_FILE, "w") as pf:
            pf.write(str(p.pid))
    send({{"method":"item/completed","params":{{"threadId":tid,"turnId":turn_id,"completedAtMs":2,"item":{{"id":"cmd1","type":"commandExecution","status":"completed","exitCode":0}}}}}})
    text = f"done:{{prompt}}|steered={{','.join(steered)}}"
    send({{"method":"item/started","params":{{"threadId":tid,"turnId":turn_id,"startedAtMs":3,"item":{{"id":"msg1","type":"agentMessage"}}}}}})
    send({{"method":"item/agentMessage/delta","params":{{"threadId":tid,"turnId":turn_id,"itemId":"msg1","delta":text}}}})
    send({{"method":"item/completed","params":{{"threadId":tid,"turnId":turn_id,"completedAtMs":4,"item":{{"id":"msg1","type":"agentMessage","text":text}}}}}})
    send({{"method":"turn/completed","params":{{"threadId":tid,"turn":{{"id":turn_id,"status":"completed"}}}}}})
    active_turn = None

if sys.argv[1:3] != ["app-server", "--stdio"]:
    sys.exit(2)

log({{"event": "boot", "pid": os.getpid()}})
turn_seq = 0
for raw in sys.stdin:
    req = json.loads(raw)
    log({{"method": req.get("method"), "params": req.get("params")}})
    m = req.get("method")
    rid = req.get("id")
    p = req.get("params") or {{}}
    if m == "initialize":
        send({{"id": rid, "result": {{"serverInfo": {{"name": "mock"}}}}}})
    elif m == "thread/start":
        send({{"id": rid, "result": {{"thread": {{"id": "thr-fresh-1"}}}}}})
    elif m == "thread/resume":
        send({{"id": rid, "result": {{"thread": {{"id": p["threadId"]}}}}}})
    elif m == "thread/fork":
        send({{"id": rid, "result": {{"thread": {{"id": "thr-fork-1"}}}}}})
    elif m == "turn/start":
        turn_seq += 1
        tid = p["threadId"]
        turn_id = f"turn-{{turn_seq}}"
        active_turn = turn_id
        steered.clear()
        prompt = p["input"][0]["text"]
        collab = p.get("collaborationMode")
        send({{"id": rid, "result": {{"turn": {{"id": turn_id, "status": "inProgress"}}}}}})
        if isinstance(collab, dict) and collab.get("mode") == "plan":
            def run_plan(t=tid, tr=turn_id, pr=prompt):
                send({{"method":"item/started","params":{{"threadId":t,"turnId":tr,"item":{{"id":"c1","type":"agentMessage","phase":"commentary"}}}}}})
                send({{"method":"item/completed","params":{{"threadId":t,"turnId":tr,"item":{{"id":"c1","type":"agentMessage","phase":"commentary","text":"Checking files."}}}}}})
                send({{"method":"item/started","params":{{"threadId":t,"turnId":tr,"item":{{"id":"p1","type":"plan"}}}}}})
                send({{"method":"item/plan/delta","params":{{"threadId":t,"turnId":tr,"itemId":"p1","delta":"Plan:\n1. "}}}})
                send({{"method":"item/plan/delta","params":{{"threadId":t,"turnId":tr,"itemId":"p1","delta":pr}}}})
                send({{"method":"item/completed","params":{{"threadId":t,"turnId":tr,"item":{{"id":"p1","type":"plan","text":f"Plan:\n1. {{pr}}"}}}}}})
                send({{"method":"turn/completed","params":{{"threadId":t,"turn":{{"id":tr,"status":"completed"}}}}}})
                globals().__setitem__("active_turn", None)
            threading.Thread(target=run_plan, daemon=True).start()
        else:
            threading.Thread(target=run_turn, args=(tid, turn_id, prompt), daemon=True).start()
    elif m == "thread/compact/start":
        turn_seq += 1
        tid = p["threadId"]
        turn_id = f"compact-{{turn_seq}}"
        send({{"id": rid, "result": {{}}}})
        def run_compact(t=tid, tr=turn_id):
            send({{"method":"turn/started","params":{{"threadId":t,"turn":{{"id":tr,"status":"inProgress"}}}}}})
            send({{"method":"item/started","params":{{"threadId":t,"turnId":tr,"item":{{"id":"cc1","type":"contextCompaction"}}}}}})
            send({{"method":"thread/tokenUsage/updated","params":{{"threadId":t,"turnId":tr,"tokenUsage":{{"last":{{"totalTokens":12000}},"modelContextWindow":258400}}}}}})
            send({{"method":"thread/compacted","params":{{"threadId":t,"turnId":tr}}}})
            send({{"method":"item/completed","params":{{"threadId":t,"turnId":tr,"item":{{"id":"cc1","type":"contextCompaction"}}}}}})
            send({{"method":"turn/completed","params":{{"threadId":t,"turn":{{"id":tr,"status":"completed"}}}}}})
        threading.Thread(target=run_compact, daemon=True).start()
    elif m == "review/start":
        turn_seq += 1
        tid = p["threadId"]
        turn_id = f"review-{{turn_seq}}"
        target = p.get("target") or {{}}
        send({{"id": rid, "result": {{"reviewThreadId": tid, "turn": {{"id": turn_id, "status": "inProgress"}}}}}})
        def run_review(t=tid, tr=turn_id, tgt=target):
            send({{"method":"item/started","params":{{"threadId":t,"turnId":tr,"item":{{"id":"er1","type":"enteredReviewMode"}}}}}})
            send({{"method":"item/completed","params":{{"threadId":t,"turnId":tr,"item":{{"id":"er1","type":"enteredReviewMode"}}}}}})
            send({{"method":"turn/started","params":{{"threadId":t,"turn":{{"id":f"child-{{tr}}","rootTurnId":tr,"status":"inProgress"}}}}}})
            send({{"method":"item/started","params":{{"threadId":t,"turnId":tr,"item":{{"id":"cmd-r","type":"commandExecution","command":"git diff"}}}}}})
            send({{"method":"item/completed","params":{{"threadId":t,"turnId":tr,"item":{{"id":"cmd-r","type":"commandExecution","status":"completed","exitCode":0}}}}}})
            msg = f"reviewed:{{tgt.get('type')}}:{{tgt.get('instructions','')}}"
            send({{"method":"item/started","params":{{"threadId":t,"turnId":tr,"item":{{"id":"xr1","type":"exitedReviewMode"}}}}}})
            send({{"method":"item/completed","params":{{"threadId":t,"turnId":tr,"item":{{"id":"xr1","type":"exitedReviewMode","review":msg}}}}}})
            send({{"method":"turn/completed","params":{{"threadId":t,"turn":{{"id":tr,"status":"completed"}}}}}})
        threading.Thread(target=run_review, daemon=True).start()
    elif m == "turn/steer":
        if MODE == "reject_steer" or p.get("expectedTurnId") != active_turn:
            send({{"id": rid, "error": {{"code": -32000, "message": "activeTurnNotSteerable"}}}})
        else:
            steered.append(p["input"][0]["text"])
            send({{"id": rid, "result": {{"turnId": active_turn}}}})
    elif m == "turn/interrupt":
        if MODE == "ignore_interrupt":
            send({{"id": rid, "result": {{}}}})
        else:
            tid = p["threadId"]
            turn_id = p["turnId"]
            active_turn = None
            send({{"id": rid, "result": {{}}}})
            send({{"method":"turn/completed","params":{{"threadId":tid,"turn":{{"id":turn_id,"status":"interrupted"}}}}}})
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
            std::env::temp_dir().join(format!("batonbird-codex-as-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn persistent_resume_start_double_steer_reject_and_fences() {
        let dir = base_dir("steer");
        let exe = write_mock_codex(&dir, "wait_steer");
        let log_file = dir.join("mock-codex-wait_steer.log");
        let pool = Arc::new(EngineSessionPool::new());
        let (tx, rx) = mpsc::sync_channel(64);
        let pool_bg = Arc::clone(&pool);
        let exe_bg = exe.clone();
        let dir_bg = dir.clone();
        let t = thread::spawn(move || {
            let s = CodexTurnSpec {
                executable: &exe_bg,
                cwd: &dir_bg,
                state_dir: &dir_bg,
                add_dirs: &[],
                codex_home: None,
                model: "gpt-6.3-astra",
                effort: "high",
                fast: true,
                sandbox: false,
                restricted: false,
                session_id: Some("legacy-exec-sid-1"),
                fork_session: false,
            };
            pool_bg.run_codex_turn("clone-1", &s, "initial", None, Some(tx), &|| true, || {})
        });
        let wait_deadline = Instant::now() + Duration::from_secs(3);
        while !pool.has_active_turn("clone-1") && Instant::now() < wait_deadline {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(pool.has_active_turn("clone-1"));
        assert_eq!(
            pool.try_steer("clone-1", "follow-1", Locale::ZhCn),
            SteerOutcome::Steered
        );
        assert_eq!(
            pool.try_steer("clone-1", "follow-2", Locale::ZhCn),
            SteerOutcome::Steered
        );
        let out = t.join().unwrap().unwrap();
        assert_eq!(out.session_id.as_deref(), Some("legacy-exec-sid-1"));
        assert_eq!(out.text, "done:initial|steered=follow-1,follow-2");

        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        let steer_count = events
            .iter()
            .filter(|e| matches!(e, LiveEvent::SteerInjected { .. }))
            .count();
        assert_eq!(steer_count, 2);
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

        let logs = fs::read_to_string(&log_file).unwrap();
        assert!(logs.contains("\"thread/resume\""));
        assert!(logs.contains("\"legacy-exec-sid-1\""));
        assert!(logs.contains("\"turn/steer\""));

        // Verify all 4 security fences.
        let ask = super::super::ask::AskStore::new();
        assert!(can_attempt_owner_steer(
            true,
            "personal",
            true,
            777,
            &ask,
            Instant::now()
        ));
        assert!(!can_attempt_owner_steer(
            false,
            "personal",
            true,
            777,
            &ask,
            Instant::now()
        ));
        assert!(!can_attempt_owner_steer(
            true,
            "family_restricted",
            true,
            777,
            &ask,
            Instant::now()
        ));
        assert!(!can_attempt_owner_steer(
            true,
            "personal",
            false,
            777,
            &ask,
            Instant::now()
        ));
        ask.register(
            super::super::ask::AskPrompt::new(
                String::new(),
                "clone-1".to_owned(),
                777,
                "Approve?".to_owned(),
                None,
                super::super::ask::AskKind::Confirm { danger: true },
                Locale::En,
                60,
                Instant::now(),
            ),
            Instant::now(),
        );
        assert!(!can_attempt_owner_steer(
            true,
            "personal",
            true,
            777,
            &ask,
            Instant::now()
        ));

        // Fresh session + developerInstructions on thread/start, plus sandbox fingerprint rebuild.
        let exe_norm = write_mock_codex(&dir, "normal");
        let log_norm = dir.join("mock-codex-normal.log");
        let fresh_spec = CodexTurnSpec {
            executable: &exe_norm,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            codex_home: None,
            model: "gpt-6.3-astra",
            effort: "high",
            fast: true,
            sandbox: true,
            restricted: false,
            session_id: None,
            fork_session: false,
        };
        let out2 = pool
            .run_codex_turn(
                "clone-2",
                &fresh_spec,
                "hello",
                Some("Be concise"),
                None,
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(out2.session_id.as_deref(), Some("thr-fresh-1"));
        let logs2 = fs::read_to_string(&log_norm).unwrap();
        assert!(logs2.contains("\"thread/start\""));
        assert!(logs2.contains("Be concise"));
        assert_eq!(logs2.matches("\"event\": \"boot\"").count(), 1);

        // Changing sandbox fingerprint respawns a fresh process.
        let unsandboxed = CodexTurnSpec {
            sandbox: false,
            ..fresh_spec
        };
        let _ = pool
            .run_codex_turn("clone-2", &unsandboxed, "next", None, None, &|| true, || {})
            .unwrap();
        let logs3 = fs::read_to_string(&log_norm).unwrap();
        assert_eq!(logs3.matches("\"event\": \"boot\"").count(), 2);

        // Idle reap clears expired handles cleanly.
        let reaped = pool.reap_idle(
            Duration::from_secs(0),
            Instant::now() + Duration::from_secs(1),
        );
        assert_eq!(reaped, 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reject_steer_eof_fail_closed_and_interrupt_recovery() {
        let dir = base_dir("edge");
        let pool = Arc::new(EngineSessionPool::new());

        // 1. Unexpected EOF fails closed with no replay.
        let exe_eof = write_mock_codex(&dir, "eof");
        let s_eof = CodexTurnSpec {
            executable: &exe_eof,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            codex_home: None,
            model: "gpt-6.3-astra",
            effort: "medium",
            fast: false,
            sandbox: false,
            restricted: false,
            session_id: None,
            fork_session: false,
        };
        let err = pool
            .run_codex_turn("eof-1", &s_eof, "once", None, None, &|| true, || {})
            .unwrap_err();
        assert_eq!(err, "stream");

        // 2. activeTurnNotSteerable returns NotSteerable (caller falls back to FIFO).
        let exe_rej = write_mock_codex(&dir, "reject_steer");
        let pool_rej = Arc::clone(&pool);
        let dir_rej = dir.clone();
        let t_rej = thread::spawn(move || {
            let s = CodexTurnSpec {
                executable: &exe_rej,
                cwd: &dir_rej,
                state_dir: &dir_rej,
                add_dirs: &[],
                codex_home: None,
                model: "gpt-6.3-astra",
                effort: "medium",
                fast: false,
                sandbox: false,
                restricted: false,
                session_id: None,
                fork_session: false,
            };
            pool_rej.run_codex_turn("rej-1", &s, "base", None, None, &|| true, || {})
        });
        let wd = Instant::now() + Duration::from_secs(3);
        while !pool.has_active_turn("rej-1") && Instant::now() < wd {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            pool.try_steer("rej-1", "late", Locale::En),
            SteerOutcome::NotSteerable
        );
        let out_rej = t_rej.join().unwrap().unwrap();
        assert_eq!(out_rej.text, "done:base|steered=");

        // 3. Graceful turn/interrupt cancels turn cleanly.
        let exe_int = write_mock_codex(&dir, "interruptible");
        let stop_flag = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop_flag);
        let pool_bg = Arc::clone(&pool);
        let dir_bg = dir.clone();
        let t = thread::spawn(move || {
            let s = CodexTurnSpec {
                executable: &exe_int,
                cwd: &dir_bg,
                state_dir: &dir_bg,
                add_dirs: &[],
                codex_home: None,
                model: "gpt-6.3-astra",
                effort: "medium",
                fast: false,
                sandbox: false,
                restricted: false,
                session_id: None,
                fork_session: false,
            };
            pool_bg.run_codex_turn(
                "int-1",
                &s,
                "long",
                None,
                None,
                &|| !stop_bg.load(Ordering::Acquire),
                || {},
            )
        });
        let wd = Instant::now() + Duration::from_secs(3);
        while !pool.has_active_turn("int-1") && Instant::now() < wd {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(pool.has_active_turn("int-1"));
        stop_flag.store(true, Ordering::Release);
        assert_eq!(t.join().unwrap().unwrap_err(), "cancelled");

        // 4. Grandchild inside isolated -pgid is reaped when handle is reaped.
        let exe_gc = write_mock_codex(&dir, "spawn_grandchild");
        let s_gc = CodexTurnSpec {
            executable: &exe_gc,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            codex_home: None,
            model: "gpt-6.3-astra",
            effort: "medium",
            fast: false,
            sandbox: false,
            restricted: false,
            session_id: None,
            fork_session: false,
        };
        let _ = pool
            .run_codex_turn("gc-1", &s_gc, "spawn", None, None, &|| true, || {})
            .unwrap();
        let child_pid: i32 = fs::read_to_string(dir.join("mock-child-spawn_grandchild.pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        pool.evict_scope("gc-1");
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
    fn filters_internal_trace_items_and_passes_explicit_service_tier() {
        let dir = base_dir("trace-tier");
        let exe = write_mock_codex(&dir, "trace_filter");
        let log_file = dir.join("mock-codex-trace_filter.log");
        let pool = EngineSessionPool::new();
        let (tx, rx) = mpsc::sync_channel(64);
        let first_step_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let first_step_bg = Arc::clone(&first_step_calls);

        // Turn 1: fast=true, restricted=false -> serviceTier="fast"
        let fast_spec = CodexTurnSpec {
            executable: &exe,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            codex_home: None,
            model: "gpt-6.3-astra",
            effort: "high",
            fast: true,
            sandbox: false,
            restricted: false,
            session_id: None,
            fork_session: false,
        };
        let out1 = pool
            .run_codex_turn(
                "tier-1",
                &fast_spec,
                "first",
                None,
                Some(tx),
                &|| true,
                || {
                    first_step_bg.fetch_add(1, Ordering::Relaxed);
                },
            )
            .unwrap();
        assert_eq!(out1.session_id.as_deref(), Some("thr-fresh-1"));
        assert_eq!(first_step_calls.load(Ordering::Relaxed), 1);

        let mut step_starts = Vec::new();
        let mut step_dones = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            match ev {
                LiveEvent::StepStart {
                    step_index,
                    kind,
                    detail,
                } => step_starts.push((step_index, kind, detail)),
                LiveEvent::StepDone { step_index, ok } => step_dones.push((step_index, ok)),
                _ => {}
            }
        }
        assert_eq!(step_starts.len(), 1);
        assert_eq!(step_starts[0].0, Some(1));
        assert!(
            step_starts[0]
                .2
                .as_deref()
                .is_some_and(|d| d.contains("echo hi"))
        );
        assert_eq!(step_dones, vec![(Some(1), true)]);

        // Turn 2: fast=false, restricted=false -> explicitly passes serviceTier="default"
        let default_spec = CodexTurnSpec {
            fast: false,
            session_id: Some("thr-fresh-1"),
            ..fast_spec
        };
        pool.run_codex_turn(
            "tier-1",
            &default_spec,
            "second",
            None,
            None,
            &|| true,
            || {},
        )
        .unwrap();

        // Turn 3: fast=true, restricted=true -> still forced to serviceTier="default"
        let restricted_spec = CodexTurnSpec {
            fast: true,
            restricted: true,
            session_id: None,
            ..fast_spec
        };
        pool.run_codex_turn(
            "tier-restricted",
            &restricted_spec,
            "third",
            None,
            None,
            &|| true,
            || {},
        )
        .unwrap();

        let entries: Vec<Value> = fs::read_to_string(&log_file)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let thread_starts: Vec<&Value> = entries
            .iter()
            .filter(|v| v["method"].as_str() == Some("thread/start"))
            .collect();
        let turn_starts: Vec<&Value> = entries
            .iter()
            .filter(|v| v["method"].as_str() == Some("turn/start"))
            .collect();

        assert_eq!(thread_starts.len(), 2);
        assert_eq!(thread_starts[0]["params"]["serviceTier"], "fast");
        assert_eq!(thread_starts[1]["params"]["serviceTier"], "default");

        assert_eq!(turn_starts.len(), 3);
        assert_eq!(turn_starts[0]["params"]["serviceTier"], "fast");
        assert_eq!(turn_starts[0]["params"]["serviceTierForTurn"], "fast");
        assert_eq!(turn_starts[1]["params"]["serviceTier"], "default");
        assert_eq!(turn_starts[1]["params"]["serviceTierForTurn"], "default");
        assert_eq!(turn_starts[2]["params"]["serviceTier"], "default");
        assert_eq!(turn_starts[2]["params"]["serviceTierForTurn"], "default");

        pool.shutdown_all();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_timeouts_handle_heavy_multimodal_inference() {
        assert_eq!(FIRST_STEP_TIMEOUT, Duration::from_secs(600));
        assert_eq!(IDLE_TURN_TIMEOUT, Duration::from_secs(600));
    }

    #[test]
    fn experimental_api_compact_review_and_plan_auto_reset() {
        let dir = base_dir("v31-ops");
        let exe = write_mock_codex(&dir, "normal");
        let log_file = dir.join("mock-codex-normal.log");
        let pool = EngineSessionPool::new();
        let spec = CodexTurnSpec {
            executable: &exe,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            codex_home: None,
            model: "gpt-6.3-astra",
            effort: "low",
            fast: false,
            sandbox: true,
            restricted: false,
            session_id: None,
            fork_session: false,
        };

        // compact requires an existing session
        assert_eq!(
            pool.run_codex_compact("v31-1", &spec, None, &|| true, || {})
                .unwrap_err(),
            "codex_session_missing"
        );

        // Start thread + turn 1
        let t1 = pool
            .run_codex_turn("v31-1", &spec, "hello", None, None, &|| true, || {})
            .unwrap();
        let sid = t1.session_id.unwrap();
        let spec_s = CodexTurnSpec {
            session_id: Some(&sid),
            ..spec
        };

        // Compact
        let (tx_c, rx_c) = mpsc::sync_channel(16);
        let cmp = pool
            .run_codex_compact("v31-1", &spec_s, Some(tx_c), &|| true, || {})
            .unwrap();
        assert_eq!(cmp.thread_id, sid);
        assert_eq!(cmp.last_tokens, Some((12_000, 258_400)));
        let mut saw_compact_step = false;
        while let Ok(ev) = rx_c.try_recv() {
            if matches!(ev, LiveEvent::StepStart { kind, .. } if kind == "context_compaction") {
                saw_compact_step = true;
            }
        }
        assert!(saw_compact_step);

        // Review uncommittedChanges (falls back to exitedReviewMode.review)
        let (tx_r, rx_r) = mpsc::sync_channel(16);
        let rev1 = pool
            .run_codex_review(
                "v31-1",
                &spec_s,
                CodexReviewTarget::UncommittedChanges,
                None,
                Some(tx_r),
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(rev1.text, "reviewed:uncommittedChanges:");
        let mut saw_git_diff = false;
        while let Ok(ev) = rx_r.try_recv() {
            if let LiveEvent::StepStart { kind, .. } = ev {
                assert_ne!(kind, "enteredReviewMode");
                assert_ne!(kind, "exitedReviewMode");
                if kind == "command_execution" {
                    saw_git_diff = true;
                }
            }
        }
        assert!(saw_git_diff);

        // Review custom
        let rev2 = pool
            .run_codex_review(
                "v31-1",
                &spec_s,
                CodexReviewTarget::Custom("check error handling".to_owned()),
                None,
                None,
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(rev2.text, "reviewed:custom:check error handling");

        // Plan mode returns plan text (not commentary!) and next default turn resets mode
        let plan_out = pool
            .run_codex_turn_with_mode(
                "v31-1",
                &spec_s,
                "outline steps",
                None,
                CodexTurnMode::Plan,
                None,
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(plan_out.text, "Plan:\n1. outline steps");

        let back_out = pool
            .run_codex_turn("v31-1", &spec_s, "back", None, None, &|| true, || {})
            .unwrap();
        assert_eq!(back_out.text, "done:back|steered=");

        let entries: Vec<Value> = fs::read_to_string(&log_file)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let init = entries
            .iter()
            .find(|v| v["method"].as_str() == Some("initialize"))
            .unwrap();
        assert_eq!(init["params"]["capabilities"]["experimentalApi"], true);

        let turns: Vec<&Value> = entries
            .iter()
            .filter(|v| v["method"].as_str() == Some("turn/start"))
            .collect();
        assert_eq!(turns.len(), 3);
        assert!(turns[0]["params"].get("collaborationMode").is_none());
        assert_eq!(turns[1]["params"]["collaborationMode"]["mode"], "plan");
        assert!(turns[1]["params"].get("model").is_none());
        assert_eq!(turns[2]["params"]["collaborationMode"]["mode"], "default");

        pool.shutdown_all();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_watchdog_samples_periodically_tracks_transcript_and_times_out() {
        let dir = base_dir("watchdog-poll");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "{\"step\":1}\n").unwrap();

        let fast_policy = LivenessPolicy {
            sample_interval: Duration::from_millis(80),
            renew_window: Duration::from_millis(300),
            max_wall: Duration::from_secs(10),
            min_cpu_delta_ns: 1_000_000,
            silent_before_renew: Duration::from_millis(100),
            child_only_cpu: false,
        };

        // 1. Transcript growth refreshes activity and avoids idle_timeout past deadline.
        let t0 = Instant::now();
        let mut wd_tr = PersistentTurnWatchdog::with_config(
            t0,
            fast_policy,
            Duration::from_millis(320),
            Duration::from_millis(320),
            Some(tp.clone()),
        );
        wd_tr.mark_first_fired();
        fs::write(&tp, "{\"step\":1}\n{\"step\":2,\"tool\":\"read_file\"}\n").unwrap();
        let t_r1 = t0 + Duration::from_millis(140);
        let r1 = wd_tr.poll(t_r1, 999_999_999, 0, "agy", "test-scope", None);
        assert!(
            r1.is_ok(),
            "unexpected error after transcript growth: {r1:?}"
        );
        // Past original t0 + 320ms, yet still within 320ms of transcript growth.
        let t_r2 = t_r1 + Duration::from_millis(210);
        assert!(t_r2.saturating_duration_since(t0) >= Duration::from_millis(320));
        let r2 = wd_tr.poll(t_r2, 999_999_999, 0, "agy", "test-scope", None);
        assert!(
            r2.is_ok(),
            "transcript growth should have extended idle deadline past original start + 320ms: {r2:?}"
        );
        // After another 150ms with no new transcript write (360ms since t_r1), idle_timeout fires.
        let t_r3 = t_r2 + Duration::from_millis(150);
        assert_eq!(
            wd_tr.poll(t_r3, 999_999_999, 0, "agy", "test-scope", None),
            Err("idle_timeout")
        );

        // 2. Completely silent bogus pgid hits first_timeout and idle_timeout cleanly.
        let t1 = Instant::now();
        let mut wd_first = PersistentTurnWatchdog::with_config(
            t1,
            fast_policy,
            Duration::from_millis(200),
            Duration::from_millis(200),
            None,
        );
        assert!(
            wd_first
                .poll(
                    t1 + Duration::from_millis(90),
                    0,
                    0,
                    "codex",
                    "test-scope",
                    None
                )
                .is_ok()
        );
        assert_eq!(
            wd_first.poll(
                t1 + Duration::from_millis(240),
                0,
                0,
                "codex",
                "test-scope",
                None
            ),
            Err("first_timeout")
        );

        let t2 = Instant::now();
        let mut wd_idle = PersistentTurnWatchdog::with_config(
            t2,
            fast_policy,
            Duration::from_millis(200),
            Duration::from_millis(200),
            None,
        );
        wd_idle.mark_first_fired();
        assert_eq!(
            wd_idle.poll(
                t2 + Duration::from_millis(240),
                0,
                0,
                "codex",
                "test-scope",
                None
            ),
            Err("idle_timeout")
        );

        // 3. Real CPU-active child process group renews past short idle_timeout (baseline bug regression).
        #[cfg(target_os = "macos")]
        {
            let mut busy = std::process::Command::new("/bin/sh");
            busy.args(["-c", "i=0; while [ $i -lt 400000 ]; do i=$((i+1)); done"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            // SAFETY: setpgid(0, 0) is async-signal-safe.
            unsafe {
                busy.pre_exec(|| {
                    if libc::setpgid(0, 0) == 0 {
                        Ok(())
                    } else {
                        Err(io::Error::last_os_error())
                    }
                });
            }
            let mut child = busy.spawn().unwrap();
            let pgid = child.id() as i32;
            let (tx, rx) = mpsc::sync_channel(4);
            let mut wd_cpu = PersistentTurnWatchdog::with_config(
                Instant::now(),
                fast_policy,
                Duration::from_millis(320),
                Duration::from_millis(320),
                None,
            );
            wd_cpu.mark_first_fired();
            let mut renewed = false;
            let deadline = Instant::now() + Duration::from_millis(550);
            while Instant::now() < deadline {
                assert!(
                    wd_cpu
                        .poll(Instant::now(), pgid, 0, "codex", "test-scope", Some(&tx))
                        .is_ok(),
                    "CPU-active child should renew instead of hitting idle_timeout"
                );
                if let Ok(LiveEvent::SubprocessAlive { renewed: true, .. }) = rx.try_recv() {
                    renewed = true;
                }
                thread::sleep(Duration::from_millis(40));
            }
            let _ = child.kill();
            let _ = child.wait();
            assert!(
                renewed,
                "expected periodic sampling to emit SubprocessAlive renewal"
            );
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_watchdog_tracks_agy_retries_recovers_and_trips_circuit_breaker() {
        let dir = base_dir("watchdog-retry");
        let tp = dir.join("transcript.jsonl");
        // Pre-existing ERROR_MESSAGE before turn start must NEVER replay.
        fs::write(
            &tp,
            "{\"type\":\"ERROR_MESSAGE\",\"error\":\"API error (attempt 9): stale\"}\n",
        )
        .unwrap();

        let fast_policy = LivenessPolicy {
            sample_interval: Duration::from_millis(50),
            renew_window: Duration::from_millis(300),
            max_wall: Duration::from_secs(10),
            min_cpu_delta_ns: 1_000_000,
            silent_before_renew: Duration::from_millis(100),
            child_only_cpu: false,
        };
        let t0 = Instant::now();
        let (tx, rx) = mpsc::sync_channel(16);
        let mut wd = PersistentTurnWatchdog::with_config(
            t0,
            fast_policy,
            Duration::from_millis(250),
            Duration::from_millis(250),
            Some(tp.clone()),
        )
        .with_max_consecutive_retries(2);

        // No new line yet -> zero retry events.
        assert!(
            wd.poll(
                t0 + Duration::from_millis(80),
                999_999_999,
                0,
                "agy",
                "scope-1",
                Some(&tx)
            )
            .is_ok()
        );
        assert!(rx.try_recv().is_err());

        // First new ERROR_MESSAGE emits UpstreamRetry and extends silence deadline.
        let mut content = fs::read_to_string(&tp).unwrap();
        content.push_str(
            "{\"type\":\"ERROR_MESSAGE\",\"error\":\"API error (attempt 1): request failed: stream idle timeout (5m0s): context deadline exceeded\"}\n",
        );
        fs::write(&tp, &content).unwrap();
        let t1 = t0 + Duration::from_millis(160);
        assert!(
            wd.poll(t1, 999_999_999, 0, "agy", "scope-1", Some(&tx))
                .is_ok()
        );
        assert_eq!(
            rx.try_recv().unwrap(),
            LiveEvent::UpstreamRetry {
                attempt: Some(1),
                reason: "stream idle timeout (5m0s)".to_owned(),
            }
        );

        // Past original t0 + 250ms, still alive because retry extended activity window.
        let t2 = t1 + Duration::from_millis(120);
        assert!(
            wd.poll(t2, 999_999_999, 0, "agy", "scope-1", Some(&tx))
                .is_ok()
        );

        // PLANNER_RESPONSE resets consecutive counter and emits UpstreamRecovered.
        content.push_str("{\"type\":\"PLANNER_RESPONSE\",\"model\":\"gemini-4\"}\n");
        fs::write(&tp, &content).unwrap();
        let t3 = t2 + Duration::from_millis(80);
        assert!(
            wd.poll(t3, 999_999_999, 0, "agy", "scope-1", Some(&tx))
                .is_ok()
        );
        assert_eq!(rx.try_recv().unwrap(), LiveEvent::UpstreamRecovered);

        // Exceeding max_consecutive_retries (2 -> 3rd consecutive error) trips api_retry_loop.
        content.push_str(
            "{\"type\":\"ERROR_MESSAGE\",\"error\":\"API error (attempt 1): timeout\"}\n\
             {\"type\":\"ERROR_MESSAGE\",\"error\":\"API error (attempt 2): timeout\"}\n\
             {\"type\":\"ERROR_MESSAGE\",\"error\":\"API error (attempt 3): timeout\"}\n",
        );
        fs::write(&tp, &content).unwrap();
        let t4 = t3 + Duration::from_millis(80);
        assert_eq!(
            wd.poll(t4, 999_999_999, 0, "agy", "scope-1", Some(&tx)),
            Err("api_retry_loop")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn codex_error_notification_emits_retry_recovers_and_trips_loop_breaker() {
        let dir = base_dir("codex-retry");
        let exe_rec = write_mock_codex(&dir, "error_retry_then_recover");
        let pool = EngineSessionPool::new();
        let (tx, rx) = mpsc::sync_channel(32);
        let spec_rec = CodexTurnSpec {
            executable: &exe_rec,
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            codex_home: None,
            model: "gpt-6.3-astra",
            effort: "high",
            fast: false,
            sandbox: false,
            restricted: false,
            session_id: None,
            fork_session: false,
        };
        let out = pool
            .run_codex_turn(
                "codex-rec",
                &spec_rec,
                "ping",
                None,
                Some(tx),
                &|| true,
                || {},
            )
            .unwrap();
        assert_eq!(out.text, "done:ping|steered=");
        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        assert!(events.contains(&LiveEvent::UpstreamRetry {
            attempt: Some(2),
            reason: "stream idle timeout (5m0s)".to_owned(),
        }));
        assert!(events.contains(&LiveEvent::UpstreamRecovered));

        let exe_loop = write_mock_codex(&dir, "error_retry_loop");
        let (tx2, rx2) = mpsc::sync_channel(32);
        let spec_loop = CodexTurnSpec {
            executable: &exe_loop,
            ..spec_rec
        };
        let err = pool
            .run_codex_turn(
                "codex-loop",
                &spec_loop,
                "ping",
                None,
                Some(tx2),
                &|| true,
                || {},
            )
            .unwrap_err();
        assert_eq!(err, "api_retry_loop");
        let mut loop_events = Vec::new();
        while let Ok(ev) = rx2.try_recv() {
            loop_events.push(ev);
        }
        let retry_count = loop_events
            .iter()
            .filter(|e| matches!(e, LiveEvent::UpstreamRetry { .. }))
            .count();
        assert_eq!(
            retry_count,
            (DEFAULT_MAX_CONSECUTIVE_API_RETRIES + 1) as usize
        );
        pool.shutdown_all();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_watchdog_tails_acp_call_with_retry_enforces_child_only_cpu_and_compact_wall_cap()
    {
        let dir = base_dir("watchdog-acp-log");
        let log_path = dir.join("acp-server-20261226_120000-42.log");
        // Pre-existing CallWithRetry line must never replay after turn start.
        fs::write(
            &log_path,
            "I1226 17:00:00.000 100 retry.go:64] CallWithRetry: attempt 9 failed (stale error), retrying in 1s\n",
        )
        .unwrap();

        // Parser accepts CallWithRetry only and ignores machine_generate.go lines.
        assert_eq!(
            parse_acp_log_retry_line(
                "I1226 18:05:54.574 2301 retry.go:64] CallWithRetry: attempt 2 failed (request failed: stream idle timeout (5m0s): context deadline exceeded), retrying in 1.29s"
            ),
            Some((Some(2), "stream idle timeout (5m0s)".to_owned()))
        );
        assert_eq!(
            parse_acp_log_retry_line(
                "I1226 17:29:34.608 542 machine_generate.go:599] Run: attempt 1 failed (request failed: stream idle timeout (5m0s): context deadline exceeded), retrying in 4s"
            ),
            None
        );

        let t0 = Instant::now();
        let mut wd = PersistentTurnWatchdog::new(t0, None)
            .with_acp_log(Some(log_path.clone()))
            .with_max_consecutive_retries(1)
            .with_max_wall(Duration::from_secs(120));
        assert!(wd.liveness.policy().child_only_cpu);
        assert_eq!(COMPACT_MAX_WALL, Duration::from_secs(810));

        let (tx, rx) = mpsc::sync_channel(8);
        assert!(
            wd.poll(
                t0 + Duration::from_secs(16),
                999_999_999,
                0,
                "agy",
                "scope-acp",
                Some(&tx)
            )
            .is_ok()
        );
        assert!(rx.try_recv().is_err());

        // Append one machine_generate line (ignored) and one CallWithRetry line (surfaced).
        let mut content = fs::read_to_string(&log_path).unwrap();
        content.push_str(
            "I1226 18:00:00.000 542 machine_generate.go:599] Run: attempt 1 failed (ignored), retrying in 4s\n\
             I1226 18:05:54.574 2301 retry.go:64] CallWithRetry: attempt 1 failed (request failed: stream idle timeout (5m0s): context deadline exceeded), retrying in 1s\n",
        );
        fs::write(&log_path, &content).unwrap();

        assert!(
            wd.poll(
                t0 + Duration::from_secs(32),
                999_999_999,
                0,
                "agy",
                "scope-acp",
                Some(&tx)
            )
            .is_ok()
        );
        assert_eq!(
            rx.try_recv().unwrap(),
            LiveEvent::UpstreamRetry {
                attempt: Some(1),
                reason: "stream idle timeout (5m0s)".to_owned(),
            }
        );

        // Second consecutive CallWithRetry exceeds cap=1 -> api_retry_loop.
        content.push_str(
            "I1226 18:10:56.027 2301 retry.go:64] CallWithRetry: attempt 2 failed (request failed: stream idle timeout (5m0s): context deadline exceeded), retrying in 2s\n",
        );
        fs::write(&log_path, &content).unwrap();
        assert_eq!(
            wd.poll(
                t0 + Duration::from_secs(48),
                999_999_999,
                0,
                "agy",
                "scope-acp",
                Some(&tx)
            ),
            Err("api_retry_loop")
        );

        // Compact wall-clock cap fires cleanly as active_wall_limit.
        let mut wd_wall =
            PersistentTurnWatchdog::new(t0, None).with_max_wall(Duration::from_secs(5));
        assert_eq!(
            wd_wall.poll(
                t0 + Duration::from_secs(6),
                999_999_999,
                0,
                "agy",
                "scope-wall",
                None
            ),
            Err("active_wall_limit")
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
