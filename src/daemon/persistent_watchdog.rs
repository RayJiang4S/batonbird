//! Engine-agnostic persistent session primitives shared by Codex `app-server`
//! and AGY `acp --stdio`: timeout constants, `SteerOutcome`, bounded line/pipe
//! IO, process-group signaling, and periodic liveness + retry watchdog.
use crate::{
    lane_runtime::Result,
    live_trace::LiveEvent,
    liveness::{
        GroupSnapshot, LivenessPolicy, LivenessTracker, LivenessVerdict, sample_process_tree,
    },
};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, BufRead, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    process::ChildStdin,
    sync::{Mutex, mpsc},
    time::{Duration, Instant},
};

pub(crate) const STEER_ACK_EMOJI: &str = "↪️";
pub(crate) const DEFAULT_IDLE_REAP_TTL: Duration = Duration::from_secs(480);
pub(crate) const INTERRUPT_GRACE_TIMEOUT: Duration = Duration::from_secs(4);
pub(crate) const SIGTERM_GRACE_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const RPC_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
pub(crate) const FIRST_STEP_TIMEOUT: Duration = Duration::from_secs(600);
pub(crate) const IDLE_TURN_TIMEOUT: Duration = Duration::from_secs(600);
pub(crate) const COMPACT_MAX_WALL: Duration = Duration::from_secs(13 * 60 + 30);
pub(crate) const DEFAULT_NO_PROGRESS_SPIN_LIMIT: Duration = Duration::from_secs(3600);
pub(crate) const DEFAULT_MAX_CONSECUTIVE_API_RETRIES: u32 = 6;

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TurnWallPolicy {
    /// Ordinary & review turns: no fixed total-elapsed wall cap while
    /// substantive progress continues; stops infinite CPU/heartbeat spins
    /// after `no_progress_limit` without substantive progress.
    ProgressDriven { no_progress_limit: Duration },
    /// Fixed-deadline operations such as `/compact` (`COMPACT_MAX_WALL`).
    FixedWall(Duration),
}
pub(crate) const MAX_OUTPUT_CHARS: usize = 128 * 1024;
pub(crate) const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
const MAX_TRANSCRIPT_POLL_BYTES: u64 = 512 * 1024;
const MAX_TRANSCRIPT_TAIL_FALLBACK_BYTES: u64 = 64 * 1024;
const MAX_TRANSCRIPT_PARTIAL_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BoundedLineRead {
    Eof,
    Line(usize),
    Overflow(usize),
}

pub(crate) type RetryLogParser = fn(&str) -> Option<(Option<u32>, String)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SteerOutcome {
    Steered,
    NotSteerable,
}

pub(crate) fn read_bounded_line_checked<R: BufRead>(
    reader: &mut R,
    out: &mut String,
) -> io::Result<BoundedLineRead> {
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
    if total == 0 {
        return Ok(BoundedLineRead::Eof);
    }
    if overflow {
        return Ok(BoundedLineRead::Overflow(total));
    }
    out.push_str(&String::from_utf8_lossy(&buf));
    Ok(BoundedLineRead::Line(total))
}

pub(crate) fn read_bounded_line<R: BufRead>(reader: &mut R, out: &mut String) -> io::Result<usize> {
    match read_bounded_line_checked(reader, out)? {
        BoundedLineRead::Eof => Ok(0),
        BoundedLineRead::Line(n) | BoundedLineRead::Overflow(n) => Ok(n),
    }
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

/// Shared periodic liveness + transcript-activity + retry-transparency +
/// silence watchdog for persistent engine loops (Codex `app-server` and AGY `acp`).
///
/// Samples child-only CPU on `LivenessPolicy::sample_interval` so background
/// server housekeeping cannot falsely renew idle turns, tails `transcript.jsonl`
/// and an optional engine-supplied retry log from turn-start EOF for upstream
/// API retries/recovery, and trips `Err("api_retry_loop")` if consecutive retries
/// exceed the cap.
pub(crate) struct PersistentTurnWatchdog {
    liveness: LivenessTracker,
    turn_started_at: Instant,
    last_rpc_event_at: Instant,
    last_activity_at: Instant,
    last_progress_at: Instant,
    no_progress_limit: Option<Duration>,
    first_timeout: Duration,
    idle_timeout: Duration,
    first_fired: bool,
    transcript_path: Option<PathBuf>,
    transcript_offset: u64,
    transcript_partial: String,
    retry_log_path: Option<PathBuf>,
    retry_log_offset: u64,
    retry_log_partial: String,
    retry_log_parser: Option<RetryLogParser>,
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
        .with_progress_driven(DEFAULT_NO_PROGRESS_SPIN_LIMIT)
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
            last_progress_at: now,
            no_progress_limit: None,
            first_timeout,
            idle_timeout,
            first_fired: false,
            transcript_path,
            transcript_offset,
            transcript_partial: String::new(),
            retry_log_path: None,
            retry_log_offset: 0,
            retry_log_partial: String::new(),
            retry_log_parser: None,
            consecutive_api_retries: 0,
            max_consecutive_retries: DEFAULT_MAX_CONSECUTIVE_API_RETRIES,
            in_retry_state: false,
        }
    }

    pub(crate) fn with_retry_log(
        mut self,
        retry_log_path: Option<PathBuf>,
        parser: RetryLogParser,
    ) -> Self {
        self.retry_log_offset = retry_log_path
            .as_deref()
            .and_then(|p| fs::metadata(p).ok())
            .map(|m| m.len())
            .unwrap_or(0);
        self.retry_log_path = retry_log_path;
        self.retry_log_parser = Some(parser);
        self
    }

    pub(crate) fn with_progress_driven(mut self, no_progress_limit: Duration) -> Self {
        self.liveness.disable_max_wall();
        self.no_progress_limit = Some(no_progress_limit);
        self
    }

    pub(crate) fn with_max_wall(mut self, max_wall: Duration) -> Self {
        self.liveness.set_max_wall(max_wall);
        self.no_progress_limit = None;
        self
    }

    #[cfg(test)]
    pub(crate) fn wall_policy(&self) -> TurnWallPolicy {
        match self.no_progress_limit {
            Some(no_progress_limit) => TurnWallPolicy::ProgressDriven { no_progress_limit },
            None => TurnWallPolicy::FixedWall(self.liveness.policy().max_wall),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_max_consecutive_retries(mut self, max: u32) -> Self {
        self.max_consecutive_retries = max;
        self
    }

    pub(crate) fn note_rpc_event_kind(
        &mut self,
        now: Instant,
        substantive: bool,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) {
        self.last_rpc_event_at = now;
        self.last_activity_at = now;
        if substantive {
            self.last_progress_at = now;
        }
        self.consecutive_api_retries = 0;
        if self.in_retry_state {
            self.in_retry_state = false;
            if let Some(tx) = progress_tx {
                let _ = tx.try_send(LiveEvent::UpstreamRecovered);
            }
        }
    }

    pub(crate) fn note_rpc_event(
        &mut self,
        now: Instant,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) {
        self.note_rpc_event_kind(now, true, progress_tx);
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
                self.last_progress_at = now;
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

    fn poll_retry_log(
        &mut self,
        now: Instant,
        engine: &str,
        scope: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        let (Some(path), Some(parser)) = (self.retry_log_path.clone(), self.retry_log_parser)
        else {
            return Ok(());
        };
        let Ok(meta) = fs::metadata(&path) else {
            return Ok(());
        };
        let len = meta.len();
        if len < self.retry_log_offset {
            self.retry_log_offset = 0;
            self.retry_log_partial.clear();
        }
        if len == self.retry_log_offset {
            return Ok(());
        }
        let Ok(mut file) = fs::File::open(&path) else {
            return Ok(());
        };
        let jumped = len.saturating_sub(self.retry_log_offset) > MAX_TRANSCRIPT_POLL_BYTES;
        if jumped {
            let start = len.saturating_sub(MAX_TRANSCRIPT_TAIL_FALLBACK_BYTES);
            if file.seek(SeekFrom::Start(start)).is_err() {
                return Ok(());
            }
            self.retry_log_partial.clear();
        } else if file.seek(SeekFrom::Start(self.retry_log_offset)).is_err() {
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
        self.retry_log_offset = if jumped {
            len
        } else {
            self.retry_log_offset.saturating_add(read_n as u64)
        };
        let chunk = String::from_utf8_lossy(&buf);
        if jumped {
            if let Some(nl) = chunk.find('\n') {
                self.retry_log_partial.push_str(&chunk[nl + 1..]);
            }
        } else {
            self.retry_log_partial.push_str(&chunk);
        }
        while let Some(nl) = self.retry_log_partial.find('\n') {
            let line: String = self.retry_log_partial.drain(..=nl).collect();
            if let Some((attempt, clean_reason)) = parser(&line) {
                self.note_upstream_retry(now, engine, scope, attempt, &clean_reason, progress_tx)?;
            }
        }
        if self.retry_log_partial.len() > MAX_TRANSCRIPT_PARTIAL_BYTES {
            self.retry_log_partial.clear();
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

    pub(crate) fn no_progress_secs(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.last_progress_at)
            .as_secs()
    }

    pub(crate) fn poll_tree(
        &mut self,
        now: Instant,
        tree: &crate::platform::process::ProcessTreeHandle,
        output_bytes: u64,
        engine: &str,
        scope: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        self.poll_with_sampler(
            now,
            || sample_process_tree(tree),
            output_bytes,
            engine,
            scope,
            progress_tx,
        )
    }

    #[cfg(test)]
    pub(crate) fn poll(
        &mut self,
        now: Instant,
        pgid: i32,
        output_bytes: u64,
        engine: &str,
        scope: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        self.poll_with_sampler(
            now,
            || crate::liveness::sample_process_group(pgid, pgid as u32),
            output_bytes,
            engine,
            scope,
            progress_tx,
        )
    }

    #[cfg(test)]
    pub(crate) fn poll_with_snapshot(
        &mut self,
        now: Instant,
        snap: &GroupSnapshot,
        output_bytes: u64,
        engine: &str,
        scope: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        self.poll_with_sampler(
            now,
            || snap.clone(),
            output_bytes,
            engine,
            scope,
            progress_tx,
        )
    }

    fn poll_with_sampler(
        &mut self,
        now: Instant,
        sample_fn: impl FnOnce() -> GroupSnapshot,
        output_bytes: u64,
        engine: &str,
        scope: &str,
        progress_tx: Option<&mpsc::SyncSender<LiveEvent>>,
    ) -> Result<()> {
        if self.liveness.is_sample_due(now) {
            self.poll_transcript(now, engine, scope, progress_tx)?;
            self.poll_retry_log(now, engine, scope, progress_tx)?;
            let snap = sample_fn();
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
        if let Some(spin_limit) = self.no_progress_limit
            && now.saturating_duration_since(self.last_progress_at) >= spin_limit
        {
            return Err("stalled_spin_limit");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "macos")]
    use std::{os::unix::process::CommandExt, process::Stdio, thread};

    fn test_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("batonbird-pwd-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn persistent_watchdog_samples_periodically_tracks_transcript_and_times_out() {
        let dir = test_dir("poll");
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
        assert!(
            wd_tr
                .poll(t_r1, 999_999_999, 0, "agy", "test-scope", None)
                .is_ok()
        );
        let t_r2 = t_r1 + Duration::from_millis(210);
        assert!(t_r2.saturating_duration_since(t0) >= Duration::from_millis(320));
        assert!(
            wd_tr
                .poll(t_r2, 999_999_999, 0, "agy", "test-scope", None)
                .is_ok()
        );
        let t_r3 = t_r2 + Duration::from_millis(150);
        assert_eq!(
            wd_tr.poll(t_r3, 999_999_999, 0, "agy", "test-scope", None),
            Err("idle_timeout")
        );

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
                        .is_ok()
                );
                if let Ok(LiveEvent::SubprocessAlive { renewed: true, .. }) = rx.try_recv() {
                    renewed = true;
                }
                thread::sleep(Duration::from_millis(40));
            }
            let _ = child.kill();
            let _ = child.wait();
            assert!(renewed);
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_watchdog_tracks_retries_recovers_and_trips_circuit_breaker() {
        let dir = test_dir("retry");
        let tp = dir.join("transcript.jsonl");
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

        let t2 = t1 + Duration::from_millis(120);
        assert!(
            wd.poll(t2, 999_999_999, 0, "agy", "scope-1", Some(&tx))
                .is_ok()
        );

        content.push_str("{\"type\":\"PLANNER_RESPONSE\",\"model\":\"gemini-4\"}\n");
        fs::write(&tp, &content).unwrap();
        let t3 = t2 + Duration::from_millis(80);
        assert!(
            wd.poll(t3, 999_999_999, 0, "agy", "scope-1", Some(&tx))
                .is_ok()
        );
        assert_eq!(rx.try_recv().unwrap(), LiveEvent::UpstreamRecovered);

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
    fn persistent_watchdog_tails_custom_retry_log_and_enforces_wall_cap() {
        fn sample_parser(line: &str) -> Option<(Option<u32>, String)> {
            let rest = line.strip_prefix("RETRY:")?;
            let (n_s, msg) = rest.split_once(':')?;
            Some((n_s.trim().parse().ok(), msg.trim().to_owned()))
        }
        let dir = test_dir("retry-log");
        let log_path = dir.join("engine.log");
        fs::write(&log_path, "RETRY:9:stale\n").unwrap();

        let t0 = Instant::now();
        let mut wd = PersistentTurnWatchdog::new(t0, None)
            .with_retry_log(Some(log_path.clone()), sample_parser)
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
                "scope-log",
                Some(&tx)
            )
            .is_ok()
        );
        assert!(rx.try_recv().is_err());

        let mut content = fs::read_to_string(&log_path).unwrap();
        content.push_str("IGNORED:noise\nRETRY:1:stream idle timeout (5m0s)\n");
        fs::write(&log_path, &content).unwrap();
        assert!(
            wd.poll(
                t0 + Duration::from_secs(32),
                999_999_999,
                0,
                "agy",
                "scope-log",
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

        content.push_str("RETRY:2:stream idle timeout (5m0s)\n");
        fs::write(&log_path, &content).unwrap();
        assert_eq!(
            wd.poll(
                t0 + Duration::from_secs(48),
                999_999_999,
                0,
                "agy",
                "scope-log",
                Some(&tx)
            ),
            Err("api_retry_loop")
        );

        let mut wd_wall =
            PersistentTurnWatchdog::new(t0, None).with_max_wall(Duration::from_secs(5));
        assert_eq!(
            wd_wall.wall_policy(),
            TurnWallPolicy::FixedWall(Duration::from_secs(5))
        );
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

    #[test]
    fn progress_driven_turn_crosses_810s_and_3600s_while_compact_idle_retry_and_spin_still_stop() {
        let t0 = Instant::now();
        let idle_snap = GroupSnapshot::default();
        let mk_cpu = |child_cpu_ns: u64| GroupSnapshot {
            processes: vec![],
            leader_pid: 0,
            total_cpu_ns: child_cpu_ns,
            child_cpu_ns,
            child_live_count: 1,
            active_child: Some("tool".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 2,
            monotonic_child_accounting: false,
        };

        // 1. Continuous substantive progress crosses 810s, 3600s, and reaches 5400s cleanly.
        let mut wd = PersistentTurnWatchdog::new(t0, None);
        assert_eq!(
            wd.wall_policy(),
            TurnWallPolicy::ProgressDriven {
                no_progress_limit: DEFAULT_NO_PROGRESS_SPIN_LIMIT
            }
        );
        wd.mark_first_fired();
        for step in 1..=18u64 {
            let t = t0 + Duration::from_secs(step * 300);
            wd.note_rpc_event_kind(t, true, None);
            assert!(
                wd.poll_with_snapshot(t, &idle_snap, 0, "codex", "turn-prog", None)
                    .is_ok(),
                "unexpected failure at {}s",
                step * 300
            );
        }
        assert!(
            wd.poll_with_snapshot(
                t0 + Duration::from_secs(811),
                &idle_snap,
                0,
                "codex",
                "turn-prog",
                None
            )
            .is_ok()
        );
        assert!(
            wd.poll_with_snapshot(
                t0 + Duration::from_secs(5400),
                &idle_snap,
                0,
                "codex",
                "turn-prog",
                None
            )
            .is_ok()
        );

        // 2. Long silent single tool step (< 3600s) renewed by child CPU then followed by RPC progress crosses 3600s.
        let mut wd_long_tool = PersistentTurnWatchdog::new(t0, None);
        wd_long_tool.mark_first_fired();
        let mut cpu = 0u64;
        let mut now = t0;
        for cycle in 0..4u64 {
            // 20m of real child CPU growth without RPC events.
            for _ in 0..80u64 {
                now += Duration::from_secs(15);
                cpu += 50_000_000;
                assert!(
                    wd_long_tool
                        .poll_with_snapshot(now, &mk_cpu(cpu), 0, "codex", "long-tool", None)
                        .is_ok(),
                    "cycle {cycle} failed at {}s",
                    now.saturating_duration_since(t0).as_secs()
                );
            }
            // Tool finishes and reports substantive progress.
            wd_long_tool.note_rpc_event_kind(now, true, None);
        }
        assert!(now.saturating_duration_since(t0) >= Duration::from_secs(4800));

        // 3. Infinite CPU spin with ZERO substantive progress stops at no_progress_limit (3600s).
        let mut wd_cpu_spin = PersistentTurnWatchdog::new(t0, None);
        wd_cpu_spin.mark_first_fired();
        let mut spin_cpu = 0u64;
        let mut spin_res = Ok(());
        for tick in 1..=240u64 {
            let t = t0 + Duration::from_secs(tick * 15);
            spin_cpu += 50_000_000;
            let r = wd_cpu_spin.poll_with_snapshot(t, &mk_cpu(spin_cpu), 0, "codex", "spin", None);
            if tick < 240 {
                assert!(r.is_ok(), "CPU spin stopped too early at {}s", tick * 15);
            } else {
                spin_res = r;
            }
        }
        assert_eq!(spin_res, Err("stalled_spin_limit"));

        // 4. Heartbeat-only spin with ZERO substantive progress stops at 3600s.
        let mut wd_hb_spin = PersistentTurnWatchdog::new(t0, None);
        wd_hb_spin.mark_first_fired();
        let mut hb_res = Ok(());
        for tick in 1..=30u64 {
            let t = t0 + Duration::from_secs(tick * 120);
            wd_hb_spin.note_rpc_event_kind(t, false, None);
            let r = wd_hb_spin.poll_with_snapshot(t, &idle_snap, 0, "codex", "hb-spin", None);
            if tick < 30 {
                assert!(
                    r.is_ok(),
                    "heartbeat spin stopped too early at {}s",
                    tick * 120
                );
            } else {
                hb_res = r;
            }
        }
        assert_eq!(hb_res, Err("stalled_spin_limit"));

        // 5. True silence still trips first_timeout / idle_timeout (NOT stalled_spin_limit).
        let mut wd_first = PersistentTurnWatchdog::new(t0, None);
        assert!(
            wd_first
                .poll_with_snapshot(
                    t0 + Duration::from_secs(599),
                    &idle_snap,
                    0,
                    "codex",
                    "silent-first",
                    None
                )
                .is_ok()
        );
        assert_eq!(
            wd_first.poll_with_snapshot(
                t0 + Duration::from_secs(600),
                &idle_snap,
                0,
                "codex",
                "silent-first",
                None
            ),
            Err("first_timeout")
        );

        let mut wd_idle = PersistentTurnWatchdog::new(t0, None);
        wd_idle.mark_first_fired();
        assert_eq!(
            wd_idle.poll_with_snapshot(
                t0 + Duration::from_secs(600),
                &idle_snap,
                0,
                "codex",
                "silent-idle",
                None
            ),
            Err("idle_timeout")
        );

        // 6. Retry loop trips api_retry_loop and does NOT reset last_progress_at.
        let mut wd_retry = PersistentTurnWatchdog::new(t0, None).with_max_consecutive_retries(2);
        wd_retry.mark_first_fired();
        assert!(
            wd_retry
                .note_upstream_retry(
                    t0 + Duration::from_secs(100),
                    "codex",
                    "r",
                    None,
                    "timeout",
                    None
                )
                .is_ok()
        );
        assert_eq!(
            wd_retry.no_progress_secs(t0 + Duration::from_secs(100)),
            100
        );
        assert!(
            wd_retry
                .note_upstream_retry(
                    t0 + Duration::from_secs(200),
                    "codex",
                    "r",
                    None,
                    "timeout",
                    None
                )
                .is_ok()
        );
        assert_eq!(
            wd_retry.note_upstream_retry(
                t0 + Duration::from_secs(300),
                "codex",
                "r",
                None,
                "timeout",
                None
            ),
            Err("api_retry_loop")
        );

        // 7. Compact FixedWall(COMPACT_MAX_WALL) still stops on schedule at 810s even with progress.
        let mut wd_compact = PersistentTurnWatchdog::new(t0, None).with_max_wall(COMPACT_MAX_WALL);
        assert_eq!(
            wd_compact.wall_policy(),
            TurnWallPolicy::FixedWall(COMPACT_MAX_WALL)
        );
        wd_compact.mark_first_fired();
        wd_compact.note_rpc_event_kind(t0 + Duration::from_secs(400), true, None);
        wd_compact.note_rpc_event_kind(t0 + Duration::from_secs(805), true, None);
        assert!(
            wd_compact
                .poll_with_snapshot(
                    t0 + Duration::from_secs(809),
                    &idle_snap,
                    0,
                    "codex",
                    "compact",
                    None
                )
                .is_ok()
        );
        assert_eq!(
            wd_compact.poll_with_snapshot(
                t0 + Duration::from_secs(810),
                &idle_snap,
                0,
                "codex",
                "compact",
                None
            ),
            Err("active_wall_limit")
        );
    }

    #[test]
    fn read_bounded_line_checked_handles_large_valid_line_and_reports_overflow() {
        use std::io::Cursor;
        let big_ok = format!("{{\"ok\":\"{}\"}}\n", "a".repeat(400 * 1024));
        let mut cursor = Cursor::new(big_ok.as_bytes());
        let mut line = String::new();
        assert_eq!(
            read_bounded_line_checked(&mut cursor, &mut line).unwrap(),
            BoundedLineRead::Line(big_ok.len())
        );
        assert!(line.contains("\"ok\""));
        assert_eq!(
            read_bounded_line_checked(&mut cursor, &mut line).unwrap(),
            BoundedLineRead::Eof
        );

        let too_big = format!("{}\n", "x".repeat(MAX_LINE_BYTES + 16));
        let mut cursor_over = Cursor::new(too_big.as_bytes());
        assert_eq!(
            read_bounded_line_checked(&mut cursor_over, &mut line).unwrap(),
            BoundedLineRead::Overflow(too_big.len())
        );
        assert!(line.is_empty());
    }
}
