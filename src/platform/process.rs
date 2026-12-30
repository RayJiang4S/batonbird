//! Subprocess environment sanitization, background creation flags, and process-tree lifecycle.
use crate::{lane_runtime::Result, platform::paths::resolve_tmpdir};
use std::{
    ffi::OsStr,
    path::Path,
    process::{Child, Command},
};

#[cfg(windows)]
pub const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Safe command-line UTF-16 budget before spilling payload text to an inbox file.
#[cfg(windows)]
pub const MAX_CMDLINE_UTF16_UNITS: Option<usize> = Some(24_000);
#[cfg(not(windows))]
pub const MAX_CMDLINE_UTF16_UNITS: Option<usize> = None;

#[cfg(windows)]
const WINDOWS_ESSENTIAL_ENV_VARS: &[&str] = &[
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "PATHEXT",
    "PATH",
    "USERPROFILE",
    "HOMEDRIVE",
    "HOMEPATH",
    "APPDATA",
    "LOCALAPPDATA",
    "PROGRAMDATA",
    "PROGRAMFILES",
    "PROGRAMFILES(X86)",
    "COMMONPROGRAMFILES",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
    "OS",
    "LANG",
    "LC_ALL",
    "HOME",
];

/// Hide console windows for background helper subprocesses on Windows.
pub fn configure_background_command(cmd: &mut Command) {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    #[cfg(not(windows))]
    {
        let _ = cmd;
    }
}

/// Replace bare `env_clear()` with a sanitized platform-aware subprocess environment.
pub fn apply_clean_subprocess_env(
    cmd: &mut Command,
    state_dir: Option<&Path>,
    extra_keys: &[&str],
    extra_pairs: &[(&str, &OsStr)],
) {
    cmd.env_clear();
    #[cfg(unix)]
    {
        for key in ["HOME", "PATH", "LANG"] {
            if let Some(val) = std::env::var_os(key) {
                cmd.env(key, val);
            }
        }
        for key in extra_keys {
            if let Some(val) = std::env::var_os(key) {
                cmd.env(key, val);
            }
        }
        let tmpdir = std::env::var_os("TMPDIR")
            .map(std::path::PathBuf::from)
            .filter(|p| p.is_dir())
            .unwrap_or_else(|| resolve_tmpdir(state_dir));
        cmd.env("TMPDIR", tmpdir);
    }
    #[cfg(windows)]
    {
        for key in WINDOWS_ESSENTIAL_ENV_VARS {
            if let Some(val) = std::env::var_os(key) {
                cmd.env(key, val);
            }
        }
        if std::env::var_os("HOME").is_none()
            && let Some(profile) = std::env::var_os("USERPROFILE")
        {
            cmd.env("HOME", profile);
        }
        for key in extra_keys {
            if let Some(val) = std::env::var_os(key) {
                cmd.env(key, val);
            }
        }
        let tmpdir = resolve_tmpdir(state_dir);
        cmd.env("TEMP", &tmpdir);
        cmd.env("TMP", &tmpdir);
        cmd.env("TMPDIR", &tmpdir);
    }
    for (k, v) in extra_pairs {
        cmd.env(k, v);
    }
    configure_background_command(cmd);
}

/// Isolate a long-lived child process in its own process group (Unix) or
/// configure windowless spawning before Job Object attachment (Windows).
pub fn prepare_isolated_process_group(cmd: &mut Command) {
    #[cfg(unix)]
    {
        use std::{io, os::unix::process::CommandExt};
        // SAFETY: `setpgid(0, 0)` is async-signal-safe and isolates the child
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
    }
    #[cfg(windows)]
    {
        configure_background_command(cmd);
    }
}

#[cfg(windows)]
struct JobHandle(windows_sys::Win32::Foundation::HANDLE);

#[cfg(windows)]
// SAFETY: Job Object handle is owned exclusively and closed once on drop.
unsafe impl Send for JobHandle {}
#[cfg(windows)]
// SAFETY: Job Object termination syscalls are safe across threads.
unsafe impl Sync for JobHandle {}

#[cfg(windows)]
impl Drop for JobHandle {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: exclusively owned handle created via `CreateJobObjectW`.
            unsafe {
                windows_sys::Win32::Foundation::CloseHandle(self.0);
            }
        }
    }
}

/// Cross-platform handle for terminating an entire spawned process tree cleanly.
pub struct ProcessTreeHandle {
    pid: u32,
    #[cfg(windows)]
    job: Option<JobHandle>,
}

impl ProcessTreeHandle {
    pub fn attach(child: &Child) -> Result<Self> {
        let pid = child.id();
        #[cfg(unix)]
        {
            Ok(Self { pid })
        }
        #[cfg(windows)]
        {
            use std::{mem::size_of, os::windows::io::AsRawHandle, ptr::null};
            use windows_sys::Win32::System::JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
                SetInformationJobObject,
            };

            // SAFETY: creates an anonymous Job Object with KILL_ON_JOB_CLOSE.
            let raw_job = unsafe { CreateJobObjectW(null(), null()) };
            if raw_job.is_null() {
                return Err("spawn");
            }
            let job = JobHandle(raw_job);
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            // SAFETY: valid info struct matching `size_of`.
            let set_ok = unsafe {
                SetInformationJobObject(
                    job.0,
                    JobObjectExtendedLimitInformation,
                    (&info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            };
            if set_ok == 0 {
                return Err("spawn");
            }
            // SAFETY: attaches newly spawned child handle to nested Job Object.
            let assigned = unsafe { AssignProcessToJobObject(job.0, child.as_raw_handle()) };
            if assigned == 0 {
                return Err("spawn");
            }
            Ok(Self {
                pid,
                job: Some(job),
            })
        }
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn pgid(&self) -> i32 {
        i32::try_from(self.pid).unwrap_or(0)
    }

    pub fn request_graceful_stop(&self) {
        #[cfg(unix)]
        {
            let pgid = self.pgid();
            if pgid > 0 {
                // SAFETY: targets only the isolated process group created via `setpgid(0, 0)`.
                unsafe {
                    libc::kill(-pgid, libc::SIGTERM);
                }
            }
        }
    }

    #[cfg(windows)]
    pub(crate) fn job_raw_handle(&self) -> Option<windows_sys::Win32::Foundation::HANDLE> {
        self.job.as_ref().map(|j| j.0)
    }

    pub fn force_kill_tree(&self) {
        #[cfg(unix)]
        {
            let pgid = self.pgid();
            let (desc_pids, desc_pgids) =
                crate::platform::liveness::descendant_pids_and_pgids(self.pid, pgid);
            // SAFETY: `getpid`/`getpgrp` have no preconditions.
            let (my_pid, my_pgid) = unsafe { (libc::getpid(), libc::getpgrp()) };
            if pgid > 1 && pgid != my_pgid {
                // SAFETY: targets only the isolated process group created via `setpgid(0, 0)`.
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
            }
            for d_pgid in desc_pgids {
                if d_pgid > 1 && d_pgid != pgid && d_pgid != my_pgid {
                    // SAFETY: targets only verified descendant process groups of `self.pid`.
                    unsafe {
                        libc::kill(-d_pgid, libc::SIGKILL);
                    }
                }
            }
            for d_pid in desc_pids {
                if d_pid > 1 && d_pid != my_pid {
                    // SAFETY: targets only verified descendant PIDs of `self.pid`.
                    unsafe {
                        libc::kill(d_pid, libc::SIGKILL);
                    }
                }
            }
        }
        #[cfg(windows)]
        {
            if let Some(ref job) = self.job {
                // SAFETY: terminates all processes inside this owned nested Job Object.
                unsafe {
                    windows_sys::Win32::System::JobObjects::TerminateJobObject(job.0, 1);
                }
            }
        }
    }
}

/// Check whether a process with `pid` is currently alive.
pub fn process_exists(pid: u32) -> bool {
    if pid <= 1 {
        return false;
    }
    #[cfg(unix)]
    {
        let Ok(raw_pid) = i32::try_from(pid) else {
            return false;
        };
        // SAFETY: signal 0 probes existence without delivering a signal.
        unsafe {
            libc::kill(raw_pid, 0) == 0
                || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
        }
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::{
            Foundation::{CloseHandle, STILL_ACTIVE},
            System::Threading::{
                GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
            },
        };
        // SAFETY: read-only process handle query.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return false;
        }
        let mut exit_code: u32 = 0;
        let ok = unsafe { GetExitCodeProcess(handle, &mut exit_code) };
        unsafe {
            CloseHandle(handle);
        }
        ok != 0 && exit_code == STILL_ACTIVE as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_subprocess_env_sets_tmp_and_extra_vars() {
        let mut cmd = Command::new(if cfg!(windows) { "cmd" } else { "/usr/bin/env" });
        apply_clean_subprocess_env(&mut cmd, None, &[], &[("BB_TEST_ENV", OsStr::new("ok"))]);
        let envs: Vec<_> = cmd.get_envs().collect();
        assert!(
            envs.iter()
                .any(|(k, v)| *k == "BB_TEST_ENV" && *v == Some(OsStr::new("ok")))
        );
        #[cfg(windows)]
        {
            assert!(envs.iter().any(|(k, _)| *k == "TEMP"));
            assert!(envs.iter().any(|(k, _)| *k == "TMP"));
        }
        #[cfg(unix)]
        {
            assert!(envs.iter().any(|(k, _)| *k == "TMPDIR"));
        }
    }
}
