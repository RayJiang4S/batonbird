//! POSIX process-watch backend: non-blocking stderr capture, `poll()`, and `killpg`.
use crate::process_watch::{Result, Watch};
use std::{
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, RawFd},
        unix::process::CommandExt,
    },
    process::{Child, ChildStderr, Command, Stdio},
    thread,
    time::Duration,
};

const LIMIT: usize = 4096;

#[derive(Default)]
pub(crate) struct Capture {
    pipe: Option<ChildStderr>,
    bytes: u64,
    before_cleanup: u64,
    prefix: Vec<u8>,
    incomplete: bool,
}

impl Capture {
    pub(crate) fn attach(&mut self, pipe: ChildStderr) -> Result<()> {
        let fd = pipe.as_raw_fd();
        // SAFETY: this pipe has a single owner and remains open throughout.
        let ok = unsafe {
            let flags = libc::fcntl(fd, libc::F_GETFL);
            flags >= 0 && libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) >= 0
        };
        if !ok {
            return Err("stderr");
        }
        self.pipe = Some(pipe);
        Ok(())
    }

    pub(crate) fn fd(&self) -> RawFd {
        self.pipe.as_ref().map_or(-1, AsRawFd::as_raw_fd)
    }

    pub(crate) fn total_bytes(&self) -> u64 {
        self.bytes
    }

    pub(crate) fn drain(&mut self) {
        // Bounded per poll so a noisy worker cannot starve deadlines/stdout.
        let mut buf = [0; 8192];
        for _ in 0..16 {
            let Some(pipe) = &mut self.pipe else { break };
            match pipe.read(&mut buf) {
                Ok(0) => self.pipe = None,
                Ok(n) => {
                    self.bytes = self.bytes.saturating_add(n as u64);
                    self.prefix
                        .extend_from_slice(&buf[..n.min(LIMIT - self.prefix.len())]);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.incomplete = true;
                    self.pipe = None;
                }
            }
        }
    }

    pub(crate) fn before_cleanup(&mut self) {
        self.drain();
        self.before_cleanup = self.bytes;
    }

    pub(crate) fn finish(&mut self) {
        self.drain();
        self.incomplete |= self.pipe.take().is_some();
    }

    pub(crate) fn summary(&self) -> serde_json::Value {
        let text = String::from_utf8_lossy(&self.prefix).to_ascii_lowercase();
        let kind = if self.bytes == 0 {
            "empty"
        } else if text.contains("authentication required") || text.contains("not logged in") {
            "auth"
        } else if text.contains("sandbox-exec:") {
            "launch_policy"
        } else if text.contains("permission denied") || text.contains("operation not permitted") {
            "permission"
        } else if text.contains("connection refused") || text.contains("network is unreachable") {
            "network"
        } else if text.contains("interrupted") {
            "interrupted"
        } else {
            "other"
        };
        serde_json::json!({
            "bytes": self.bytes,
            "before_cleanup": self.before_cleanup,
            "class": kind,
            "limited": self.bytes > LIMIT as u64 || self.incomplete
        })
    }
}

fn ready(watch: &Watch<'_>, pipe: &impl AsRawFd, events: libc::c_short) -> io::Result<()> {
    loop {
        let mut fds = [
            libc::pollfd {
                fd: pipe.as_raw_fd(),
                events,
                revents: 0,
            },
            libc::pollfd {
                fd: watch.capture().borrow().fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        watch.check_liveness();
        let left = watch.remaining().map_err(io::Error::other)?;
        let poll_cap = watch.sample_interval().min(Duration::from_millis(250));
        let ms = left.min(poll_cap).as_millis().clamp(1, 250) as i32;
        // SAFETY: two live descriptors or a negative (ignored) stderr fd.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, ms) };
        if rc > 0 {
            watch.remaining().map_err(io::Error::other)?;
            if fds[1].revents != 0 {
                watch.capture().borrow_mut().drain();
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

struct Reader<'a> {
    pipe: std::process::ChildStdout,
    watch: &'a Watch<'a>,
}

impl Read for Reader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // Single consumer. A read after POLLIN or HUP returns available bytes or EOF.
        ready(self.watch, &self.pipe, libc::POLLIN)?;
        let n = self.pipe.read(buf)?;
        if n > 0 {
            self.watch.record_stdout_bytes(n as u64);
        }
        Ok(n)
    }
}

struct Owned(Child, bool);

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

pub(crate) fn execute(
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
        .capture()
        .borrow_mut()
        .attach(child.0.stderr.take().ok_or("stderr")?)?;
    watch.set_pgid(Some(child.0.id() as i32));
    let answer = communicate(&mut child, payload, watch, decode);
    watch.set_pgid(None);
    watch.capture().borrow_mut().before_cleanup();
    drop(child);
    watch.capture().borrow_mut().finish();
    answer
}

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
        if ready(watch, &input, libc::POLLOUT).is_err() {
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
        watch.capture().borrow_mut().drain();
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
