//! One watchdog per invocation. No background timer, detached pipe reader or
//! dependence on Discord traffic. Only the native decoder can extend a run.
use crate::{
    liveness::{LivenessPolicy, LivenessTracker, LivenessVerdict, sample_process_group},
    neon::stream::Observation,
};
#[cfg(unix)]
use std::os::unix::{io::AsRawFd, process::CommandExt};
use std::{
    cell::{Cell, RefCell},
    io::{self, Read, Write},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

#[cfg(unix)]
#[path = "process_watch/diagnostic.rs"]
mod diagnostic;

#[cfg(windows)]
mod diagnostic {
    use std::io::Read;
    use std::process::ChildStderr;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    };
    use std::thread::{self, JoinHandle};

    const LIMIT: usize = 4096;

    #[derive(Default)]
    pub(super) struct Capture {
        bytes: Arc<AtomicU64>,
        before_cleanup: u64,
        prefix: Arc<Mutex<Vec<u8>>>,
        incomplete: Arc<AtomicBool>,
        join: Option<JoinHandle<()>>,
    }

    impl Capture {
        pub fn attach(&mut self, mut pipe: ChildStderr) -> super::Result<()> {
            let bytes = Arc::clone(&self.bytes);
            let prefix = Arc::clone(&self.prefix);
            let incomplete = Arc::clone(&self.incomplete);
            let jh = thread::Builder::new()
                .name("bb-stderr-cap".to_owned())
                .spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match pipe.read(&mut buf) {
                            Ok(0) => break,
                            Ok(n) => {
                                bytes.fetch_add(n as u64, Ordering::Relaxed);
                                if let Ok(mut p) = prefix.lock()
                                    && p.len() < LIMIT
                                {
                                    let take = n.min(LIMIT - p.len());
                                    p.extend_from_slice(&buf[..take]);
                                }
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                            Err(_) => {
                                incomplete.store(true, Ordering::Relaxed);
                                break;
                            }
                        }
                    }
                })
                .map_err(|_| "stderr")?;
            self.join = Some(jh);
            Ok(())
        }

        pub fn total_bytes(&self) -> u64 {
            self.bytes.load(Ordering::Relaxed)
        }

        pub fn drain(&mut self) {}

        pub fn before_cleanup(&mut self) {
            self.before_cleanup = self.total_bytes();
        }

        pub fn finish(&mut self) {
            if let Some(jh) = self.join.take() {
                let _ = jh.join();
            }
        }

        pub fn summary(&self) -> serde_json::Value {
            let total = self.total_bytes();
            let prefix = self.prefix.lock().map(|g| g.clone()).unwrap_or_default();
            let text = String::from_utf8_lossy(&prefix).to_ascii_lowercase();
            let kind = if total == 0 {
                "empty"
            } else if text.contains("authentication required") || text.contains("not logged in") {
                "auth"
            } else if text.contains("permission denied") || text.contains("access is denied") {
                "permission"
            } else if text.contains("connection refused") || text.contains("network is unreachable")
            {
                "network"
            } else if text.contains("interrupted") {
                "interrupted"
            } else {
                "other"
            };
            serde_json::json!({
                "bytes": total,
                "before_cleanup": self.before_cleanup,
                "class": kind,
                "limited": total > LIMIT as u64 || self.incomplete.load(Ordering::Relaxed),
            })
        }
    }
}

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
    capture: RefCell<diagnostic::Capture>,
    stdout_seen: Cell<bool>,
    stdout_bytes: Cell<u64>,
    limits: Limits,
    expiry: Cell<(Instant, &'static str)>,
    last_step: Cell<Option<u64>>,
    last_event_at: Cell<Instant>,
    pgid: Cell<Option<i32>>,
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
            liveness: RefCell::new(LivenessTracker::new(policy, now)),
            renewals: Cell::new(0),
            last_active_cmd: RefCell::new(None),
            on_alive,
        }
    }

    fn check_liveness(&self) {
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
        let snap = sample_process_group(pgid, pgid as u32);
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

    fn remaining(&self) -> Result<Duration> {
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

    #[cfg(unix)]
    fn ready(&self, pipe: &impl AsRawFd, events: libc::c_short) -> io::Result<()> {
        loop {
            let mut fds = [
                libc::pollfd {
                    fd: pipe.as_raw_fd(),
                    events,
                    revents: 0,
                },
                libc::pollfd {
                    fd: self.capture.borrow().fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            self.check_liveness();
            let left = self.remaining().map_err(io::Error::other)?;
            let poll_cap = self
                .liveness
                .borrow()
                .policy()
                .sample_interval
                .min(Duration::from_millis(250));
            let ms = left.min(poll_cap).as_millis().clamp(1, 250) as i32;
            // SAFETY: two live descriptors or a negative (ignored) stderr fd.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, ms) };
            if rc > 0 {
                self.remaining().map_err(io::Error::other)?;
                if fds[1].revents != 0 {
                    self.capture.borrow_mut().drain();
                }
                if fds[0].revents != 0 {
                    return Ok(());
                }
                continue;
            }
            if rc < 0 {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::Interrupted {
                    return Err(e);
                }
            }
        }
    }
}

#[cfg(unix)]
struct Reader<'a> {
    pipe: std::process::ChildStdout,
    watch: &'a Watch<'a>,
}
#[cfg(unix)]
impl Read for Reader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // Single consumer. A read after POLLIN or HUP returns available bytes or EOF.
        self.watch.ready(&self.pipe, libc::POLLIN)?;
        let n = self.pipe.read(buf)?;
        if n > 0 {
            self.watch.stdout_seen.set(true);
            self.watch
                .stdout_bytes
                .set(self.watch.stdout_bytes.get().saturating_add(n as u64));
        }
        Ok(n)
    }
}

#[cfg(unix)]
struct Owned(Child, bool);
#[cfg(unix)]
impl Drop for Owned {
    fn drop(&mut self) {
        if self.1 {
            return;
        }
        // This invocation created its own group. Never signal after wait has
        // released the leader's PID. Descendants can hold the stdout pipe open.
        let pg = self.0.id() as libc::pid_t;
        if pg > 1 {
            // SAFETY: child is the unreaped leader of the dedicated process group.
            unsafe { libc::killpg(pg, libc::SIGTERM) };
            thread::sleep(Duration::from_millis(500));
            // SAFETY: the leader is still unreaped, even if TERM succeeded.
            unsafe { libc::killpg(pg, libc::SIGKILL) };
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(unix)]
pub fn execute(
    cmd: &mut Command,
    payload: &[u8],
    watch: &Watch<'_>,
    decode: impl FnOnce(&mut dyn Read) -> Result<String>,
) -> Result<String> {
    watch.remaining()?;
    let mut child = Owned(
        cmd.process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|_| "start")?,
        false,
    );
    watch
        .capture
        .borrow_mut()
        .attach(child.0.stderr.take().ok_or("stderr")?)?;
    watch.pgid.set(Some(child.0.id() as i32));
    let answer = communicate(&mut child, payload, watch, decode);
    watch.pgid.set(None);
    watch.capture.borrow_mut().before_cleanup();
    drop(child);
    watch.capture.borrow_mut().finish();
    answer
}

#[cfg(unix)]
fn communicate(
    child: &mut Owned,
    payload: &[u8],
    watch: &Watch<'_>,
    decode: impl FnOnce(&mut dyn Read) -> Result<String>,
) -> Result<String> {
    let mut input = child.0.stdin.take().ok_or("stdin")?;
    let pipe = child.0.stdout.take().ok_or("stdout")?;
    let fd = input.as_raw_fd();
    // SAFETY: input owns this descriptor until the write loop completes.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    // SAFETY: only this writer uses the descriptor.
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err("stdin");
    }
    let mut rest = payload;
    while !rest.is_empty() {
        if watch.ready(&input, libc::POLLOUT).is_err() {
            watch.remaining()?;
            return Err("write");
        }
        match input.write(rest) {
            Ok(0) => return Err("write"),
            Ok(n) => rest = &rest[n..],
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                ) =>
            {
                continue;
            }
            Err(_) => return Err("write"),
        }
    }
    drop(input);
    let answer = decode(&mut Reader { pipe, watch });
    watch.remaining()?;
    let answer = answer?;
    loop {
        let left = watch.remaining()?;
        watch.capture.borrow_mut().drain();
        if let Some(status) = child.0.try_wait().map_err(|_| "exit")? {
            child.1 = true;
            return if status.success() {
                Ok(answer)
            } else {
                Err("exit")
            };
        }
        thread::sleep(left.min(Duration::from_millis(10)));
    }
}

#[cfg(windows)]
struct WinOwned {
    child: Child,
    tree: Option<crate::platform::process::ProcessTreeHandle>,
    exited: bool,
}

#[cfg(windows)]
impl Drop for WinOwned {
    fn drop(&mut self) {
        if self.exited {
            return;
        }
        if let Some(ref tree) = self.tree {
            tree.force_kill_tree();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(windows)]
struct ChannelReader<'a> {
    rx: std::sync::mpsc::Receiver<io::Result<Vec<u8>>>,
    pending: Vec<u8>,
    offset: usize,
    eof: bool,
    watch: &'a Watch<'a>,
}

#[cfg(windows)]
impl Read for ChannelReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.offset < self.pending.len() {
            let n = buf.len().min(self.pending.len() - self.offset);
            buf[..n].copy_from_slice(&self.pending[self.offset..self.offset + n]);
            self.offset += n;
            return Ok(n);
        }
        if self.eof {
            return Ok(0);
        }
        loop {
            self.watch.check_liveness();
            let left = self.watch.remaining().map_err(io::Error::other)?;
            let step = left.min(Duration::from_millis(250));
            match self.rx.recv_timeout(step) {
                Ok(Ok(chunk)) if chunk.is_empty() => {
                    self.eof = true;
                    return Ok(0);
                }
                Ok(Ok(chunk)) => {
                    self.watch.stdout_seen.set(true);
                    self.watch.stdout_bytes.set(
                        self.watch
                            .stdout_bytes
                            .get()
                            .saturating_add(chunk.len() as u64),
                    );
                    let n = buf.len().min(chunk.len());
                    buf[..n].copy_from_slice(&chunk[..n]);
                    self.pending = chunk;
                    self.offset = n;
                    return Ok(n);
                }
                Ok(Err(e)) => return Err(e),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    self.eof = true;
                    return Ok(0);
                }
            }
        }
    }
}

#[cfg(windows)]
pub fn execute(
    cmd: &mut Command,
    payload: &[u8],
    watch: &Watch<'_>,
    decode: impl FnOnce(&mut dyn Read) -> Result<String>,
) -> Result<String> {
    use std::sync::mpsc;

    watch.remaining()?;
    crate::platform::process::configure_background_command(cmd);
    let raw_child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|_| "start")?;
    let tree = crate::platform::process::ProcessTreeHandle::attach(&raw_child).ok();
    let mut child = WinOwned {
        child: raw_child,
        tree,
        exited: false,
    };
    watch
        .capture
        .borrow_mut()
        .attach(child.child.stderr.take().ok_or("stderr")?)?;
    watch.pgid.set(Some(child.child.id() as i32));

    let answer = (|| {
        let mut input = child.child.stdin.take().ok_or("stdin")?;
        let mut stdout = child.child.stdout.take().ok_or("stdout")?;
        let (tx, rx) = mpsc::sync_channel::<io::Result<Vec<u8>>>(16);
        let stdout_thread = thread::Builder::new()
            .name("bb-stdout-cap".to_owned())
            .spawn(move || {
                let mut buf = [0u8; 8192];
                loop {
                    match stdout.read(&mut buf) {
                        Ok(0) => {
                            let _ = tx.send(Ok(Vec::new()));
                            break;
                        }
                        Ok(n) => {
                            if tx.send(Ok(buf[..n].to_vec())).is_err() {
                                break;
                            }
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => {
                            let _ = tx.send(Err(e));
                            break;
                        }
                    }
                }
            })
            .map_err(|_| "stdout")?;

        let (write_tx, write_rx) = mpsc::sync_channel::<Result<()>>(1);
        let payload_owned = payload.to_vec();
        let writer_thread = thread::Builder::new()
            .name("bb-stdin-wr".to_owned())
            .spawn(move || {
                let res = input.write_all(&payload_owned).map_err(|_| "write");
                drop(input);
                let _ = write_tx.send(res);
            })
            .map_err(|_| "stdin")?;

        let mut reader = ChannelReader {
            rx,
            pending: Vec::new(),
            offset: 0,
            eof: false,
            watch,
        };
        let decoded = decode(&mut reader);
        drop(reader);
        watch.remaining()?;
        let answer = decoded?;
        let _ = write_rx.recv_timeout(Duration::from_millis(200));
        let _ = writer_thread.join();
        let _ = stdout_thread.join();
        loop {
            let left = watch.remaining()?;
            if let Some(status) = child.child.try_wait().map_err(|_| "exit")? {
                child.exited = true;
                return if status.success() {
                    Ok(answer)
                } else {
                    Err("exit")
                };
            }
            thread::sleep(left.min(Duration::from_millis(10)));
        }
    })();

    watch.pgid.set(None);
    watch.capture.borrow_mut().before_cleanup();
    drop(child);
    watch.capture.borrow_mut().finish();
    answer
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::io::BufReader;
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

    fn shell(script: &str) -> Command {
        let mut cmd = Command::new("/bin/sh");
        cmd.env_clear()
            .env("PATH", "/usr/bin:/bin")
            .arg("-c")
            .arg(script);
        cmd
    }

    fn consume(r: &mut dyn Read) -> Result<String> {
        let mut s = String::new();
        r.read_to_string(&mut s).map_err(|_| "stream")?;
        Ok(s)
    }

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

    #[test]
    fn nonzero_exit_with_silent_stderr_cannot_look_successful() {
        let mut cmd = shell("exec 2>&-; printf incomplete; exit 2");
        let w = Watch::new(LIVE, &|| true);
        assert_eq!(execute(&mut cmd, b"", &w, consume), Err("exit"));
        assert_eq!(w.diagnostic()["stderr"]["class"], "empty");
    }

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
