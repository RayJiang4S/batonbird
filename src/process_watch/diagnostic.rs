//! Consume the worker's error pipe alongside stdout. No raw errors, excerpts,
//! arguments or output leave this module, including on a malformed stream.
use std::io::{self, Read};
use std::os::fd::{AsRawFd, RawFd};
use std::process::ChildStderr;

#[derive(Default)]
pub(super) struct Capture {
    pipe: Option<ChildStderr>,
    bytes: u64,
    before_cleanup: u64,
    prefix: Vec<u8>,
    incomplete: bool,
}

const LIMIT: usize = 4096;

impl Capture {
    pub fn attach(&mut self, pipe: ChildStderr) -> super::Result<()> {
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

    pub fn fd(&self) -> RawFd {
        self.pipe.as_ref().map_or(-1, AsRawFd::as_raw_fd)
    }

    pub fn total_bytes(&self) -> u64 {
        self.bytes
    }

    pub fn drain(&mut self) {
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

    pub fn before_cleanup(&mut self) {
        self.drain();
        self.before_cleanup = self.bytes;
    }

    pub fn finish(&mut self) {
        self.drain();
        self.incomplete |= self.pipe.take().is_some();
    }

    pub fn summary(&self) -> serde_json::Value {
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
