//! One watchdog per invocation. No background timer, detached pipe reader or
//! dependence on Discord traffic. Only the native decoder can extend a run.
use crate::{
    liveness::{
        LivenessPolicy, LivenessTracker, LivenessVerdict, sample_process_group, sample_process_tree,
    },
    neon::stream::Observation,
    platform::{process::ProcessTreeHandle, process_watch as backend},
};
use std::{
    cell::{Cell, RefCell},
    io::Read,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};

pub type Result<T> = std::result::Result<T, &'static str>;

#[derive(Clone, Copy)]
pub struct Limits {
    pub first: Duration,
    pub idle: Duration,
    pub finish: Duration,
}

pub const LIVE: Limits = Limits {
    first: Duration::from_secs(300),
    idle: Duration::from_secs(600),
    finish: Duration::from_secs(10),
};

type AliveCallback<'a> = &'a dyn Fn(&str, bool);

pub struct Watch<'a> {
    capture: RefCell<backend::Capture>,
    stdout_seen: Cell<bool>,
    stdout_bytes: Cell<u64>,
    limits: Limits,
    expiry: Cell<(Instant, &'static str)>,
    last_step: Cell<Option<u64>>,
    last_event_at: Cell<Instant>,
    pgid: Cell<Option<i32>>,
    tree: RefCell<Option<Arc<ProcessTreeHandle>>>,
    liveness: RefCell<LivenessTracker>,
    renewals: Cell<u32>,
    last_active_cmd: RefCell<Option<String>>,
    on_alive: Option<AliveCallback<'a>>,
    running: &'a dyn Fn() -> bool,
}

impl<'a> Watch<'a> {
    pub fn new(limits: Limits, running: &'a dyn Fn() -> bool) -> Self {
        Self::with_liveness(limits, LivenessPolicy::default(), None, running)
    }

    pub fn with_liveness(
        limits: Limits,
        policy: LivenessPolicy,
        on_alive: Option<AliveCallback<'a>>,
        running: &'a dyn Fn() -> bool,
    ) -> Self {
        let now = Instant::now();
        Self {
            capture: RefCell::default(),
            stdout_seen: Cell::new(false),
            stdout_bytes: Cell::new(0),
            expiry: Cell::new((now + limits.first, "first_timeout")),
            limits,
            running,
            last_step: Cell::new(None),
            last_event_at: Cell::new(now),
            pgid: Cell::new(None),
            tree: RefCell::new(None),
            liveness: RefCell::new(LivenessTracker::new(policy, now)),
            renewals: Cell::new(0),
            last_active_cmd: RefCell::new(None),
            on_alive,
        }
    }

    pub(crate) fn check_liveness(&self) {
        if self.expiry.get().1 != "idle_timeout" {
            return;
        }
        let Some(pgid) = self.pgid.get() else {
            return;
        };
        let now = Instant::now();
        let output_bytes = self
            .stdout_bytes
            .get()
            .saturating_add(self.capture.borrow().total_bytes());
        let snap = if let Some(tree) = self.tree.borrow().as_ref() {
            sample_process_tree(tree)
        } else {
            sample_process_group(pgid, pgid as u32)
        };
        let verdict = self
            .liveness
            .borrow_mut()
            .evaluate(now, &snap, output_bytes);
        match verdict {
            LivenessVerdict::ActiveRenew { active_cmd, .. } => {
                let silent_for = now.saturating_duration_since(self.last_event_at.get());
                let threshold = self.liveness.borrow().policy().silent_before_renew;
                *self.last_active_cmd.borrow_mut() = Some(active_cmd.clone());
                if silent_for >= threshold {
                    let extend = self.limits.idle;
                    let (cur_end, _) = self.expiry.get();
                    let next_end = (now + extend).max(cur_end);
                    self.expiry.set((next_end, "idle_timeout"));
                    self.renewals.set(self.renewals.get().saturating_add(1));
                    if let Some(cb) = self.on_alive {
                        cb(&active_cmd, true);
                    }
                } else if let Some(cb) = self.on_alive {
                    cb(&active_cmd, false);
                }
            }
            LivenessVerdict::KernelIoHang { process } => {
                *self.last_active_cmd.borrow_mut() = Some(process);
                self.expiry.set((now, "kernel_io_hang"));
            }
            LivenessVerdict::WallLimitExceeded => {
                self.expiry.set((now, "active_wall_limit"));
            }
            LivenessVerdict::NotDue | LivenessVerdict::IdleNoGrowth => {}
        }
    }

    pub(crate) fn remaining(&self) -> Result<Duration> {
        if !(self.running)() {
            return Err("inactive");
        }
        let (end, reason) = self.expiry.get();
        end.checked_duration_since(Instant::now()).ok_or(reason)
    }

    pub fn observe(&self, event: Observation<'_>) -> bool {
        if self.remaining().is_err() {
            return false;
        }
        let (delay, reason) = match event {
            Observation::Finished => (self.limits.finish, "exit_timeout"),
            Observation::Focus(_) | Observation::Steps(_) => (self.limits.idle, "idle_timeout"),
            Observation::Step {
                kind, index, delta, ..
            } => {
                if matches!(
                    kind,
                    "user_input" | "system_message" | "heartbeat" | "ping" | "keepalive"
                ) {
                    return false;
                }
                if let Some(i) = index {
                    if self
                        .last_step
                        .get()
                        .is_some_and(|n| i < n || (i == n && !delta))
                    {
                        return false;
                    }
                    self.last_step.set(Some(i));
                } else if !delta {
                    return false;
                }
                (self.limits.idle, "idle_timeout")
            }
        };
        let now = Instant::now();
        self.last_event_at.set(now);
        self.expiry.set((now + delay, reason));
        true
    }

    pub fn diagnostic(&self) -> serde_json::Value {
        let phase = match self.expiry.get().1 {
            "first_timeout" => "start",
            "idle_timeout" => "active",
            _ => "finish",
        };
        serde_json::json!({
            "stderr": self.capture.borrow().summary(),
            "stdout_seen": self.stdout_seen.get(),
            "phase": phase,
            "liveness_renewals": self.renewals.get(),
            "last_active_cmd": self.last_active_cmd.borrow().clone(),
        })
    }

    pub(crate) fn sample_interval(&self) -> Duration {
        self.liveness.borrow().policy().sample_interval
    }

    pub(crate) fn capture(&self) -> &RefCell<backend::Capture> {
        &self.capture
    }

    pub(crate) fn record_stdout_bytes(&self, n: u64) {
        self.stdout_seen.set(true);
        self.stdout_bytes
            .set(self.stdout_bytes.get().saturating_add(n));
    }

    pub(crate) fn set_pgid(&self, pgid: Option<i32>) {
        self.pgid.set(pgid);
    }

    #[allow(dead_code)]
    pub(crate) fn set_tree(&self, tree: Option<Arc<ProcessTreeHandle>>) {
        *self.tree.borrow_mut() = tree;
    }
}

pub fn execute(
    cmd: &mut Command,
    payload: &[u8],
    watch: &Watch<'_>,
    decode: impl FnOnce(&mut dyn Read) -> Result<String>,
) -> Result<String> {
    backend::execute(cmd, payload, watch, decode)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::{
        fs,
        io::{self, BufReader},
        thread,
    };
    fn step(kind: &str, index: u64, delta: bool) -> Observation<'_> {
        Observation::Step {
            kind,
            index: Some(index),
            delta,
            detail: None,
            status: None,
        }
    }
    #[test]
    fn input_echo_and_keepalive_do_not_grant_time_or_revive_expired_work() {
        let w = Watch::new(LIVE, &|| true);
        let first = w.expiry.get();
        for kind in [
            "user_input",
            "system_message",
            "ping",
            "heartbeat",
            "keepalive",
        ] {
            assert!(!w.observe(step(kind, 1, true)));
        }
        assert_eq!(first, w.expiry.get());
        assert!(w.observe(step("thinking", 3, false)));
        let idle = w.expiry.get();
        assert!(!w.observe(step("thinking", 3, false)));
        assert!(!w.observe(step("thinking", 2, true)));
        assert_eq!(idle, w.expiry.get());
        assert!(w.observe(step("agent_response", 3, true)));
        assert!(w.observe(step("tool_call", 4, false)));
        w.expiry
            .set((Instant::now() - Duration::from_secs(1), "idle_timeout"));
        assert!(!w.observe(step("tool_call", 5, false)));
        assert_eq!(w.remaining(), Err("idle_timeout"));
    }

    #[cfg(unix)]
    fn shell(script: &str) -> Command {
        let mut cmd = Command::new("/bin/sh");
        cmd.env_clear()
            .env("PATH", "/usr/bin:/bin")
            .arg("-c")
            .arg(script);
        cmd
    }

    #[cfg(unix)]
    fn consume(r: &mut dyn Read) -> Result<String> {
        let mut s = String::new();
        r.read_to_string(&mut s).map_err(|_| "stream")?;
        Ok(s)
    }

    #[cfg(unix)]
    #[test]
    fn stderr_flood_does_not_block_and_is_never_logged_verbatim() {
        let mut cmd = shell(
            "echo 'secret-fixture: permission denied' >&2; /bin/dd if=/dev/zero bs=65536 count=9 >&2 2>/dev/null; printf verified",
        );
        let w = Watch::new(LIVE, &|| true);
        assert_eq!(execute(&mut cmd, b"", &w, consume).unwrap(), "verified");
        let d = w.diagnostic();
        assert_eq!(d["stderr"]["class"], "permission");
        assert!(d["stderr"]["bytes"].as_u64().unwrap() >= 9 * 65536);
        assert_eq!(d["stderr"]["limited"], true);
        assert_eq!(d["stdout_seen"], true);
        assert!(!d.to_string().contains("secret"));
    }

    #[cfg(unix)]
    #[test]
    fn stderr_is_not_progress_or_a_result() {
        let mut cmd = shell(
            "while true; do echo 'authentication required; private-fixture' >&2; /bin/sleep .02; done",
        );
        let w = Watch::new(
            Limits {
                first: Duration::from_millis(500),
                ..LIVE
            },
            &|| true,
        );
        assert_eq!(execute(&mut cmd, b"", &w, consume), Err("first_timeout"));
        let d = w.diagnostic();
        assert_eq!(d["stdout_seen"], false);
        assert_eq!(d["stderr"]["class"], "auth");
        assert!(d["stderr"]["before_cleanup"].as_u64().unwrap() > 0);
        assert!(!d.to_string().contains("private-fixture"));
    }

    #[cfg(unix)]
    #[test]
    fn nonzero_exit_with_silent_stderr_cannot_look_successful() {
        let mut cmd = shell("exec 2>&-; printf incomplete; exit 2");
        let w = Watch::new(LIVE, &|| true);
        assert_eq!(execute(&mut cmd, b"", &w, consume), Err("exit"));
        assert_eq!(w.diagnostic()["stderr"]["class"], "empty");
    }

    #[cfg(unix)]
    #[test]
    fn no_reader_on_large_stdin_times_out() {
        let w = Watch::new(
            Limits {
                first: Duration::from_millis(300),
                ..LIVE
            },
            &|| true,
        );
        let mut cmd = shell("exec /bin/sleep 40");
        assert_eq!(
            execute(&mut cmd, &vec![b'a'; 2_000_000], &w, |_| panic!(
                "unexpected decode"
            )),
            Err("first_timeout")
        );
    }

    #[cfg(unix)]
    #[test]
    fn shutdown_while_pipe_is_open_reaps_owned_group_only() {
        let file = std::env::temp_dir().join(format!("neon-{}-owned", std::process::id()));
        let mut cmd = shell(r#"trap '' TERM; /bin/sleep 40 & echo "$$ $!" > "$1"; wait"#);
        cmd.arg("fixture").arg(&file);
        let start = Instant::now();
        let enabled = || !file.exists() && start.elapsed() < Duration::from_secs(5);
        let w = Watch::new(LIVE, &enabled);
        assert_eq!(
            execute(&mut cmd, b"", &w, |r| {
                let _ = r.read_to_string(&mut String::new());
                Err("stream")
            }),
            Err("inactive")
        );
        let ids = fs::read_to_string(&file).unwrap();
        fs::remove_file(file).unwrap();
        for id in ids.split_whitespace() {
            let pid = id.parse::<i32>().unwrap();
            let gone = || {
                // SAFETY: signal zero checks existence, without sending any signal.
                (unsafe { libc::kill(pid, 0) }) == -1
                    && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            };
            for _ in 0..100 {
                if gone() {
                    break;
                }
                thread::sleep(Duration::from_millis(20))
            }
            assert!(gone());
        }
    }

    #[cfg(unix)]
    #[test]
    fn partial_output_cannot_renew_deadline() {
        let w = Watch::new(
            Limits {
                first: Duration::from_millis(400),
                ..LIVE
            },
            &|| true,
        );
        let mut cmd = shell("while true; do printf x; /bin/sleep .04; done");
        assert_eq!(
            execute(&mut cmd, b"", &w, |r| {
                let mut line = String::new();
                let _ = std::io::BufRead::read_line(&mut BufReader::new(r), &mut line);
                Err("stream")
            }),
            Err("first_timeout")
        );
    }

    #[cfg(target_os = "macos")]
    #[cfg(unix)]
    #[test]
    fn active_cpu_child_renews_past_idle_deadline_while_sleeping_child_times_out() {
        let short = Limits {
            first: Duration::from_secs(2),
            idle: Duration::from_millis(600),
            finish: Duration::from_secs(2),
        };
        let policy = LivenessPolicy {
            sample_interval: Duration::from_millis(120),
            renew_window: Duration::from_millis(600),
            max_wall: Duration::from_secs(10),
            min_cpu_delta_ns: 5_000_000,
            silent_before_renew: Duration::from_millis(200),
            child_only_cpu: false,
        };
        let alive_hits = Cell::new(0u32);
        let on_alive = |_: &str, renewed: bool| {
            if renewed {
                alive_hits.set(alive_hits.get() + 1);
            }
        };
        let w = Watch::with_liveness(short, policy, Some(&on_alive), &|| true);
        let mut busy =
            shell("i=0; while [ $i -lt 250000 ]; do i=$((i + 1)); done; printf busy_done");
        let got = execute(&mut busy, b"", &w, |r| {
            assert!(w.observe(step("tool_call", 1, false)));
            consume(r)
        })
        .unwrap();
        assert_eq!(got, "busy_done");
        assert!(w.renewals.get() >= 1);
        assert!(alive_hits.get() >= 1);

        let w_idle = Watch::with_liveness(short, policy, None, &|| true);
        let mut sleeper = shell("exec /bin/sleep 40");
        assert_eq!(
            execute(&mut sleeper, b"", &w_idle, |r| {
                assert!(w_idle.observe(step("tool_call", 1, false)));
                consume(r)
            }),
            Err("idle_timeout")
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn normal_short_steps_do_not_increment_liveness_renewals() {
        let policy = LivenessPolicy {
            sample_interval: Duration::from_millis(80),
            renew_window: Duration::from_secs(2),
            max_wall: Duration::from_secs(10),
            min_cpu_delta_ns: 1_000_000,
            silent_before_renew: Duration::from_secs(60),
            child_only_cpu: false,
        };
        let renewed_hits = Cell::new(0u32);
        let on_alive = |_: &str, renewed: bool| {
            if renewed {
                renewed_hits.set(renewed_hits.get() + 1);
            }
        };
        let w = Watch::with_liveness(LIVE, policy, Some(&on_alive), &|| true);
        let mut busy = shell("i=0; while [ $i -lt 150000 ]; do i=$((i + 1)); done; printf ok");
        let got = execute(&mut busy, b"", &w, |r| {
            assert!(w.observe(step("tool_call", 1, false)));
            consume(r)
        })
        .unwrap();
        assert_eq!(got, "ok");
        assert_eq!(w.renewals.get(), 0);
        assert_eq!(renewed_hits.get(), 0);
    }

    #[test]
    fn live_limits_allow_300s_first_step_and_600s_idle() {
        assert_eq!(LIVE.first, Duration::from_secs(300));
        assert_eq!(LIVE.idle, Duration::from_secs(600));
    }
}
