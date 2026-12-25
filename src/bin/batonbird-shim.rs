//! Minimal, unchanging parent launcher for macOS TCC stability.
//!
//! Spawns the target executable as a child process and stays alive (**never**
//! calls `exec` to replace itself) so the shim's code-directory hash stays
//! constant across hot deploys of the main binary. Forwards `SIGTERM`,
//! `SIGINT`, and `SIGHUP` to the child and passes through its exit status.
//!
//! Usage:
//!   batonbird-shim --check <abs_executable>
//!   batonbird-shim [--] <abs_executable> [args...]

use std::{
    ffi::OsString,
    io,
    path::{Component, Path, PathBuf},
    process::ExitCode,
};

const MAX_TARGET_BYTES: usize = 4096;

#[cfg(unix)]
mod unix_shim {
    use super::*;
    use std::{
        fs,
        os::unix::{ffi::OsStrExt, fs::PermissionsExt, process::ExitStatusExt},
        process::Command,
        sync::atomic::{AtomicI32, Ordering},
    };

    static CHILD_PID: AtomicI32 = AtomicI32::new(0);

    extern "C" fn forward_signal(sig: libc::c_int) {
        let pid = CHILD_PID.load(Ordering::Acquire);
        if pid > 0 {
            // SAFETY: `kill` is async-signal-safe and `pid > 0` targets only
            // the live spawned child owned by this launcher.
            unsafe {
                libc::kill(pid, sig);
            }
        }
    }

    pub(super) fn install_signal_handlers() {
        for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            // SAFETY: `forward_signal` only loads an AtomicI32 and calls kill(2).
            unsafe {
                libc::signal(sig, forward_signal as *const () as libc::sighandler_t);
            }
        }
    }

    pub(super) fn validate_target_and_args(
        target_raw: &OsString,
        args: &[OsString],
    ) -> Result<PathBuf, &'static str> {
        let raw_bytes = target_raw.as_bytes();
        if raw_bytes.is_empty() || raw_bytes.len() > MAX_TARGET_BYTES {
            return Err("target_length");
        }
        let target_str = target_raw.to_str().ok_or("target_utf8")?;
        if target_str.chars().any(char::is_control) {
            return Err("target_control_char");
        }
        let path = Path::new(target_str);
        if !path.is_absolute() {
            return Err("target_not_absolute");
        }
        if path.components().any(|c| matches!(c, Component::ParentDir)) {
            return Err("target_parent_dir");
        }
        let meta = fs::metadata(path).map_err(|_| "target_missing")?;
        if !meta.is_file() {
            return Err("target_not_file");
        }
        if meta.permissions().mode() & 0o111 == 0 {
            return Err("target_not_executable");
        }
        for arg in args {
            if arg.as_bytes().contains(&0) {
                return Err("arg_nul_byte");
            }
        }
        Ok(path.to_path_buf())
    }

    pub(super) fn run_child(target: &Path, args: &[OsString]) -> Result<u8, &'static str> {
        install_signal_handlers();
        let mut child = Command::new(target)
            .args(args)
            .spawn()
            .map_err(|_| "spawn_failed")?;
        let pid = i32::try_from(child.id()).map_err(|_| "child_pid")?;
        CHILD_PID.store(pid, Ordering::Release);
        let status = loop {
            match child.wait() {
                Ok(status) => break status,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    CHILD_PID.store(0, Ordering::Release);
                    return Err("wait_failed");
                }
            }
        };
        CHILD_PID.store(0, Ordering::Release);
        if let Some(code) = status.code() {
            return Ok(if code == 0 {
                0
            } else {
                u8::try_from(code & 0xff)
                    .ok()
                    .filter(|v| *v != 0)
                    .unwrap_or(1)
            });
        }
        if let Some(sig) = status.signal() {
            return Ok((128u32.saturating_add(sig.max(0) as u32)).min(255) as u8);
        }
        Ok(1)
    }

    #[cfg(test)]
    pub(super) fn forward_signal_to_pid(pid: i32, sig: libc::c_int) -> bool {
        if pid <= 0 {
            return false;
        }
        // SAFETY: sends the requested signal to the caller-owned test child PID.
        unsafe { libc::kill(pid, sig) == 0 }
    }
}

fn parse_invocation(
    raw_args: &[OsString],
) -> Result<(bool, OsString, Vec<OsString>), &'static str> {
    if raw_args.is_empty() {
        return Err("missing_target");
    }
    if raw_args[0] == "--check" {
        if raw_args.len() != 2 {
            return Err("check_args");
        }
        return Ok((true, raw_args[1].clone(), Vec::new()));
    }
    let slice = if raw_args[0] == "--" {
        &raw_args[1..]
    } else {
        raw_args
    };
    let Some((first, rest)) = slice.split_first() else {
        return Err("missing_target");
    };
    Ok((false, first.clone(), rest.to_vec()))
}

fn main() -> ExitCode {
    #[cfg(not(unix))]
    {
        eprintln!("shim: unsupported_platform");
        return ExitCode::FAILURE;
    }
    #[cfg(unix)]
    {
        let raw_args: Vec<OsString> = std::env::args_os().skip(1).collect();
        let (check_only, target_raw, args) = match parse_invocation(&raw_args) {
            Ok(parsed) => parsed,
            Err(reason) => {
                eprintln!("shim: {reason}");
                return ExitCode::FAILURE;
            }
        };
        let target = match unix_shim::validate_target_and_args(&target_raw, &args) {
            Ok(path) => path,
            Err(reason) => {
                eprintln!("shim: {reason}");
                return ExitCode::FAILURE;
            }
        };
        if check_only {
            println!("{{\"shim_check\":true}}");
            return ExitCode::SUCCESS;
        }
        match unix_shim::run_child(&target, &args) {
            Ok(code) => ExitCode::from(code),
            Err(reason) => {
                eprintln!("shim: {reason}");
                ExitCode::FAILURE
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::PermissionsExt,
        process::{Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn validates_target_path_and_rejects_relative_control_parent_or_non_exec() {
        let dir = std::env::temp_dir().join(format!("batonbird-shim-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let non_exec = dir.join("plain");
        fs::write(&non_exec, "#!/bin/sh\nexit 0\n").unwrap();
        let mut perms = fs::metadata(&non_exec).unwrap().permissions();
        perms.set_mode(0o644);
        fs::set_permissions(&non_exec, perms).unwrap();

        let ok_exec = dir.join("runner");
        fs::write(&ok_exec, "#!/bin/sh\nexit 0\n").unwrap();
        let mut exec_perms = fs::metadata(&ok_exec).unwrap().permissions();
        exec_perms.set_mode(0o755);
        fs::set_permissions(&ok_exec, exec_perms).unwrap();

        assert_eq!(
            unix_shim::validate_target_and_args(&OsString::from("relative/bin"), &[]),
            Err("target_not_absolute")
        );
        assert_eq!(
            unix_shim::validate_target_and_args(&OsString::from("/bin/../bin/sh"), &[]),
            Err("target_parent_dir")
        );
        assert_eq!(
            unix_shim::validate_target_and_args(&OsString::from("/bin/sh\n"), &[]),
            Err("target_control_char")
        );
        assert_eq!(
            unix_shim::validate_target_and_args(&OsString::from(&dir), &[]),
            Err("target_not_file")
        );
        assert_eq!(
            unix_shim::validate_target_and_args(&OsString::from(&non_exec), &[]),
            Err("target_not_executable")
        );
        assert_eq!(
            unix_shim::validate_target_and_args(&OsString::from(dir.join("missing")), &[]),
            Err("target_missing")
        );
        assert_eq!(
            unix_shim::validate_target_and_args(
                &OsString::from(&ok_exec),
                &[OsString::from("--flag")]
            )
            .unwrap(),
            ok_exec
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn spawns_child_without_exec_and_preserves_exit_codes() {
        let dir = std::env::temp_dir().join(format!("batonbird-shim-ppid-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let ppid_file = dir.join("ppid");
        let args = vec![
            OsString::from("-c"),
            OsString::from("printf '%s' \"$PPID\" > \"$1\"; exit 42"),
            OsString::from("shim-test"),
            OsString::from(&ppid_file),
        ];
        let code = unix_shim::run_child(Path::new("/bin/sh"), &args).unwrap();
        assert_eq!(code, 42);
        let recorded: u32 = fs::read_to_string(&ppid_file).unwrap().parse().unwrap();
        assert_eq!(recorded, std::process::id());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn forwards_sigterm_to_child_and_exits_cleanly() {
        let dir = std::env::temp_dir().join(format!("batonbird-shim-term-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let ready = dir.join("ready");
        let shim_bin = std::env::current_exe()
            .unwrap()
            .parent()
            .and_then(|p| p.parent())
            .map(|p| p.join("batonbird-shim"));
        // Verify direct signal forwarding helper against a live trapping child.
        let mut child = Command::new("/bin/sh")
            .args([
                "-c",
                "trap 'exit 77' TERM; printf ok > \"$1\"; while true; do /bin/sleep 0.1; done",
                "shim-term",
            ])
            .arg(&ready)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while !ready.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(ready.exists());
        assert!(unix_shim::forward_signal_to_pid(
            child.id() as i32,
            libc::SIGTERM
        ));
        let status = child.wait().unwrap();
        assert_eq!(status.code(), Some(77));

        // If the compiled shim binary sits alongside deps/, also verify end-to-end.
        if let Some(bin) = shim_bin.filter(|p| p.is_file()) {
            let ready2 = dir.join("ready2");
            let mut shim_child = Command::new(&bin)
                .args([
                    "/bin/sh",
                    "-c",
                    "trap 'exit 77' TERM; printf ok > \"$1\"; while true; do /bin/sleep 0.1; done",
                    "shim-e2e",
                ])
                .arg(&ready2)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let d2 = Instant::now() + Duration::from_secs(3);
            while !ready2.exists() && Instant::now() < d2 {
                thread::sleep(Duration::from_millis(20));
            }
            assert!(ready2.exists());
            assert!(unix_shim::forward_signal_to_pid(
                shim_child.id() as i32,
                libc::SIGTERM
            ));
            let s2 = shim_child.wait().unwrap();
            assert_eq!(s2.code(), Some(77));
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
