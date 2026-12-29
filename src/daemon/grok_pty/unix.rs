//! POSIX `openpty` implementation of the Grok `/usage` collector.
use super::{
    GrokPtyQuota, parse_grok_usage_tui_output, percent_encode_uri_component, strip_ansi_for_tui,
};
use crate::{lane_runtime::resolve_tmpdir, live_trace::now_epoch_secs};
use std::{
    fs,
    os::unix::{
        fs::DirBuilderExt,
        io::{AsRawFd, FromRawFd, OwnedFd},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const MAX_PTY_CAPTURE_BYTES: usize = 256 * 1024;

struct GrokTempGuard {
    tmp_dir: PathBuf,
    session_dir: Option<PathBuf>,
}

impl Drop for GrokTempGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.tmp_dir);
        if let Some(sess) = &self.session_dir {
            let _ = fs::remove_dir_all(sess);
        }
    }
}

/// Collect live 0-Token Grok quota over a native POSIX 120x40 PTY (`libc::openpty`).
/// Unconditionally kills the process group and cleans up temporary & session dirs.
pub(super) fn run_grok_pty_quota(
    grok_bin: &Path,
    state_dir: Option<&Path>,
    timeout: Duration,
) -> Option<GrokPtyQuota> {
    if !grok_bin.is_file() {
        return None;
    }
    let tmp_root = resolve_tmpdir(state_dir);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_dir = tmp_root.join(format!("grok-usage-{}-{nanos}", std::process::id()));
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder.create(&tmp_dir).ok()?;
    let real_tmp = fs::canonicalize(&tmp_dir).unwrap_or_else(|_| tmp_dir.clone());
    let grok_home = std::env::var_os("GROK_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".grok")));
    let session_dir = grok_home.map(|gh| {
        gh.join("sessions")
            .join(percent_encode_uri_component(&real_tmp.to_string_lossy()))
    });
    let _guard = GrokTempGuard {
        tmp_dir,
        session_dir,
    };

    let mut master_raw: libc::c_int = -1;
    let mut slave_raw: libc::c_int = -1;
    let ws = libc::winsize {
        ws_row: 40,
        ws_col: 120,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: valid pointers for `openpty` and `winsize`.
    let rc = unsafe {
        libc::openpty(
            &mut master_raw,
            &mut slave_raw,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &ws as *const libc::winsize as *mut libc::winsize,
        )
    };
    if rc != 0 || master_raw < 0 || slave_raw < 0 {
        return None;
    }
    // Prevent child from inheriting `master` (or duplicate `slave`) across `exec`.
    // SAFETY: `master_raw` and `slave_raw` are valid open fds from `openpty`.
    unsafe {
        let _ = libc::fcntl(master_raw, libc::F_SETFD, libc::FD_CLOEXEC);
        let _ = libc::fcntl(slave_raw, libc::F_SETFD, libc::FD_CLOEXEC);
    }
    // SAFETY: `master_raw` and `slave_raw` are freshly opened owned fds.
    let master = unsafe { OwnedFd::from_raw_fd(master_raw) };
    let slave = unsafe { OwnedFd::from_raw_fd(slave_raw) };
    // SAFETY: valid fd and winsize pointer.
    unsafe {
        let _ = libc::ioctl(slave.as_raw_fd(), libc::TIOCSWINSZ, &ws);
    }

    let stdin_fd = slave.try_clone().ok()?;
    let stdout_fd = slave.try_clone().ok()?;
    let stderr_fd = slave;
    let leader_sock = real_tmp.join("leader.sock");

    let mut cmd = Command::new(grok_bin);
    cmd.args([
        "--no-memory",
        "--no-alt-screen",
        "--cwd",
        &real_tmp.to_string_lossy(),
        "--leader-socket",
        &leader_sock.to_string_lossy(),
    ])
    .current_dir(&real_tmp)
    .stdin(Stdio::from(stdin_fd))
    .stdout(Stdio::from(stdout_fd))
    .stderr(Stdio::from(stderr_fd))
    .env_clear();
    for key in ["HOME", "PATH", "LANG", "GROK_HOME"] {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("TMPDIR", &tmp_root)
        .env("TERM", "xterm-256color")
        .env("COLORTERM", "truecolor")
        .env("COLUMNS", "120")
        .env("LINES", "40");
    // SAFETY: `setsid` and `ioctl(TIOCSCTTY)` are async-signal-safe in child pre_exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            #[allow(clippy::useless_conversion)]
            libc::ioctl(0, libc::TIOCSCTTY.into(), 0);
            Ok(())
        });
    }

    let mut child = cmd.spawn().ok()?;
    // Release parent's copies of the slave PTY fds immediately so EOF/SIGHUP work cleanly.
    drop(cmd);
    let child_pid = child.id() as libc::pid_t;
    let start = Instant::now();
    let mut captured = Vec::<u8>::new();
    let mut buf = [0u8; 8192];
    let mut sent_usage = false;
    let mut found_at: Option<Instant> = None;

    while start.elapsed() < timeout {
        let mut pfd = libc::pollfd {
            fd: master.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid single `pollfd` pointer.
        let ready = unsafe { libc::poll(&mut pfd, 1, 150) };
        if ready > 0 && (pfd.revents & (libc::POLLIN | libc::POLLHUP)) != 0 {
            // SAFETY: valid fd and buffer.
            let n = unsafe {
                libc::read(
                    master.as_raw_fd(),
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                )
            };
            if n <= 0 {
                break;
            }
            let take = (n as usize).min(MAX_PTY_CAPTURE_BYTES.saturating_sub(captured.len()));
            captured.extend_from_slice(&buf[..take]);
            let clean = strip_ansi_for_tui(&String::from_utf8_lossy(&captured));
            if !sent_usage
                && (clean.contains('❯')
                    || clean.contains("Help improve Grok")
                    || clean.contains("Grok"))
            {
                let cmd_bytes = b"/usage\r";
                // SAFETY: valid master fd.
                unsafe {
                    let _ = libc::write(
                        master.as_raw_fd(),
                        cmd_bytes.as_ptr() as *const libc::c_void,
                        cmd_bytes.len(),
                    );
                }
                sent_usage = true;
            }
            if sent_usage {
                let has_window = clean.contains("Weekly limit") || clean.contains("Monthly limit");
                let has_done = clean.contains("Resets:") || clean.contains('%');
                let has_terminal = clean.contains("Usage limits are managed by your team.")
                    || clean.contains("No billing data available.")
                    || clean.contains("Couldn't load usage");
                if (has_window && has_done) || has_terminal {
                    if let Some(t) = found_at {
                        if t.elapsed() >= Duration::from_millis(350) {
                            break;
                        }
                    } else {
                        found_at = Some(Instant::now());
                    }
                }
            }
        } else if !sent_usage && start.elapsed() >= Duration::from_millis(1500) {
            let cmd_bytes = b"/usage\r";
            // SAFETY: valid master fd.
            unsafe {
                let _ = libc::write(
                    master.as_raw_fd(),
                    cmd_bytes.as_ptr() as *const libc::c_void,
                    cmd_bytes.len(),
                );
            }
            sent_usage = true;
        }
        if found_at.is_some_and(|t| t.elapsed() >= Duration::from_millis(350)) {
            break;
        }
    }

    // Brief drain after finding usage frame.
    if found_at.is_some() {
        let drain_end = Instant::now() + Duration::from_millis(150);
        while Instant::now() < drain_end {
            let mut pfd = libc::pollfd {
                fd: master.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: valid pollfd.
            if unsafe { libc::poll(&mut pfd, 1, 50) } <= 0 {
                break;
            }
            // SAFETY: valid fd and buffer.
            let n = unsafe {
                libc::read(
                    master.as_raw_fd(),
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                )
            };
            if n <= 0 {
                break;
            }
            let take = (n as usize).min(MAX_PTY_CAPTURE_BYTES.saturating_sub(captured.len()));
            captured.extend_from_slice(&buf[..take]);
        }
    }

    // Graceful interrupt, then close PTY master BEFORE waiting so macOS XNU
    // `ttyclose()`/`ttydrain()` can never deadlock the exiting child in `?Es`.
    let ctrl = b"\x1b\x03";
    // SAFETY: valid master fd.
    unsafe {
        let _ = libc::write(
            master.as_raw_fd(),
            ctrl.as_ptr() as *const libc::c_void,
            ctrl.len(),
        );
    }
    drop(master);

    // SAFETY: terminate owned process group and child pid.
    unsafe {
        let _ = libc::kill(-child_pid, libc::SIGTERM);
        let _ = libc::kill(child_pid, libc::SIGTERM);
    }
    let term_deadline = Instant::now() + Duration::from_millis(600);
    let mut exited = false;
    while Instant::now() < term_deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            exited = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    if !exited {
        // SAFETY: force-kill owned process group and child pid.
        unsafe {
            let _ = libc::kill(-child_pid, libc::SIGKILL);
            let _ = libc::kill(child_pid, libc::SIGKILL);
        }
        // Bounded wait so a stuck kernel state can never freeze `/quota` forever.
        let kill_deadline = Instant::now() + Duration::from_millis(1500);
        while Instant::now() < kill_deadline {
            if matches!(child.try_wait(), Ok(Some(_))) {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    let text = String::from_utf8_lossy(&captured);
    parse_grok_usage_tui_output(&text, now_epoch_secs())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pty_collector_never_deadlocks_on_unread_slave_output() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("batonbird-grok-pty-test-{}", std::process::id()));
        let _ = fs::create_dir_all(&dir);
        let fake_grok = dir.join("fake-grok.sh");
        let script = "#!/bin/sh\n\
trap 'printf \"shutting down...\\n\"' TERM INT\n\
printf '❯ Grok\\n'\n\
IFS= read -r _line\n\
printf 'Weekly limit (SuperGrok Heavy) ██░░░░░░░░ 12%% used\\nResets: Tomorrow at 9:00 AM\\n'\n\
i=0\n\
while [ $i -lt 50 ]; do\n\
  printf 'trailing-tui-redraw-line-%d\\n' \"$i\"\n\
  i=$((i + 1))\n\
done\n\
sleep 15\n";
        fs::write(&fake_grok, script).unwrap();
        let mut perms = fs::metadata(&fake_grok).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&fake_grok, perms).unwrap();

        let t0 = Instant::now();
        let res = run_grok_pty_quota(&fake_grok, Some(&dir), Duration::from_secs(6));
        let elapsed = t0.elapsed();
        let _ = fs::remove_dir_all(&dir);

        assert!(
            elapsed < Duration::from_secs(6),
            "PTY collector hung for {elapsed:?}"
        );
        let q = res.expect("should parse fake grok usage");
        assert_eq!(q.remaining_pct, 88);
        assert_eq!(q.plan_type.as_deref(), Some("SuperGrok Heavy"));
    }
}
