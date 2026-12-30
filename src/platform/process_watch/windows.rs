//! Windows process-watch backend: threaded stderr/stdout/stdin pipes and nested Job Objects.
use crate::process_watch::{Result, Watch};
use std::{
    io::{self, Read, Write},
    process::{Child, ChildStderr, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

const LIMIT: usize = 4096;

#[derive(Default)]
pub(crate) struct Capture {
    bytes: Arc<AtomicU64>,
    before_cleanup: u64,
    prefix: Arc<Mutex<Vec<u8>>>,
    incomplete: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl Capture {
    pub(crate) fn attach(&mut self, mut pipe: ChildStderr) -> Result<()> {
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
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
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

    pub(crate) fn total_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn before_cleanup(&mut self) {
        self.before_cleanup = self.total_bytes();
    }

    pub(crate) fn finish(&mut self) {
        if let Some(jh) = self.join.take() {
            let _ = jh.join();
        }
    }

    pub(crate) fn summary(&self) -> serde_json::Value {
        let total = self.total_bytes();
        let prefix = self.prefix.lock().map(|g| g.clone()).unwrap_or_default();
        let text = String::from_utf8_lossy(&prefix).to_ascii_lowercase();
        let kind = if total == 0 {
            "empty"
        } else if text.contains("authentication required") || text.contains("not logged in") {
            "auth"
        } else if text.contains("permission denied") || text.contains("access is denied") {
            "permission"
        } else if text.contains("connection refused") || text.contains("network is unreachable") {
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

struct WinOwned {
    child: Child,
    tree: Option<std::sync::Arc<crate::platform::process::ProcessTreeHandle>>,
    exited: bool,
}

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

struct ChannelReader<'a> {
    rx: mpsc::Receiver<io::Result<Vec<u8>>>,
    pending: Vec<u8>,
    offset: usize,
    eof: bool,
    watch: &'a Watch<'a>,
}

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
            let poll_cap = self.watch.sample_interval().min(Duration::from_millis(250));
            let step = left.min(poll_cap);
            match self.rx.recv_timeout(step) {
                Ok(Ok(chunk)) if chunk.is_empty() => {
                    self.eof = true;
                    return Ok(0);
                }
                Ok(Ok(chunk)) => {
                    self.watch.record_stdout_bytes(chunk.len() as u64);
                    let n = buf.len().min(chunk.len());
                    buf[..n].copy_from_slice(&chunk[..n]);
                    self.pending = chunk;
                    self.offset = n;
                    return Ok(n);
                }
                Ok(Err(e)) => return Err(e),
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.eof = true;
                    return Ok(0);
                }
            }
        }
    }
}

pub(crate) fn execute(
    cmd: &mut Command,
    payload: &[u8],
    watch: &Watch<'_>,
    decode: impl FnOnce(&mut dyn Read) -> Result<String>,
) -> Result<String> {
    watch.remaining()?;
    crate::platform::process::configure_background_command(cmd);
    let raw_child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|_| "start")?;
    let tree = crate::platform::process::ProcessTreeHandle::attach(&raw_child)
        .ok()
        .map(std::sync::Arc::new);
    let mut child = WinOwned {
        child: raw_child,
        tree,
        exited: false,
    };
    watch
        .capture()
        .borrow_mut()
        .attach(child.child.stderr.take().ok_or("stderr")?)?;
    watch.set_pgid(Some(child.child.id() as i32));
    watch.set_tree(child.tree.clone());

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

    watch.set_tree(None);
    watch.set_pgid(None);
    watch.capture().borrow_mut().before_cleanup();
    drop(child);
    watch.capture().borrow_mut().finish();
    answer
}
