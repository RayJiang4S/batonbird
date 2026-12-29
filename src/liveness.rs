//! Process-tree liveness sampling and active-phase lease renewal.
//! On macOS, uses native `libproc` syscalls directly (zero subprocess spawn,
//! safe under `launchd` and `sandbox-exec`).
use std::time::{Duration, Instant};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessSample {
    pub pid: u32,
    pub name: String,
    pub cpu_ns: u64,
    pub zombie: bool,
    pub uninterruptible: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupSnapshot {
    pub processes: Vec<ProcessSample>,
    pub total_cpu_ns: u64,
    pub child_cpu_ns: u64,
    pub child_live_count: usize,
    pub active_child: Option<String>,
    pub any_uninterruptible_hang: bool,
    pub live_count: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LivenessPolicy {
    pub sample_interval: Duration,
    pub renew_window: Duration,
    pub max_wall: Duration,
    pub min_cpu_delta_ns: u64,
    pub silent_before_renew: Duration,
    pub child_only_cpu: bool,
}

impl Default for LivenessPolicy {
    fn default() -> Self {
        Self {
            sample_interval: Duration::from_secs(15),
            renew_window: Duration::from_secs(180),
            max_wall: Duration::from_secs(3600),
            min_cpu_delta_ns: 10_000_000, // 10ms CPU growth per interval
            silent_before_renew: Duration::from_secs(60),
            child_only_cpu: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LivenessVerdict {
    NotDue,
    ActiveRenew {
        active_cmd: String,
        elapsed: Duration,
        cpu_delta_ns: u64,
        output_delta: u64,
    },
    IdleNoGrowth,
    KernelIoHang {
        process: String,
    },
    WallLimitExceeded,
}

pub struct LivenessTracker {
    policy: LivenessPolicy,
    hard_wall: Option<Duration>,
    started_at: Instant,
    last_sampled_at: Instant,
    last_cpu_ns: u64,
    last_output_bytes: u64,
    consecutive_hang_samples: u32,
    has_baseline: bool,
}

impl LivenessTracker {
    pub fn new(policy: LivenessPolicy, started_at: Instant) -> Self {
        Self {
            policy,
            hard_wall: Some(policy.max_wall),
            started_at,
            last_sampled_at: started_at,
            last_cpu_ns: 0,
            last_output_bytes: 0,
            consecutive_hang_samples: 0,
            has_baseline: false,
        }
    }

    pub fn policy(&self) -> LivenessPolicy {
        self.policy
    }

    pub fn set_max_wall(&mut self, max_wall: Duration) {
        self.policy.max_wall = max_wall;
        self.hard_wall = Some(max_wall);
    }

    pub fn disable_max_wall(&mut self) {
        self.hard_wall = None;
    }

    /// Return true when a process-group sample or max-wall check is due.
    pub fn is_sample_due(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.last_sampled_at) >= self.policy.sample_interval
            || self
                .hard_wall
                .is_some_and(|w| now.saturating_duration_since(self.started_at) >= w)
    }

    pub fn evaluate(
        &mut self,
        now: Instant,
        snap: &GroupSnapshot,
        output_bytes: u64,
    ) -> LivenessVerdict {
        let elapsed = now.saturating_duration_since(self.started_at);
        if self.hard_wall.is_some_and(|w| elapsed >= w) {
            return LivenessVerdict::WallLimitExceeded;
        }
        if now.saturating_duration_since(self.last_sampled_at) < self.policy.sample_interval {
            return LivenessVerdict::NotDue;
        }
        self.last_sampled_at = now;

        let effective_cpu_ns = if self.policy.child_only_cpu {
            snap.child_cpu_ns
        } else {
            snap.total_cpu_ns
        };
        let effective_live = if self.policy.child_only_cpu {
            snap.child_live_count
        } else {
            snap.live_count
        };

        if !self.has_baseline {
            self.has_baseline = true;
            self.last_cpu_ns = effective_cpu_ns;
            self.last_output_bytes = output_bytes;
            if snap.any_uninterruptible_hang {
                self.consecutive_hang_samples = 1;
            }
            return LivenessVerdict::IdleNoGrowth;
        }

        let cpu_delta_ns = effective_cpu_ns.saturating_sub(self.last_cpu_ns);
        let output_delta = output_bytes.saturating_sub(self.last_output_bytes);
        self.last_cpu_ns = effective_cpu_ns;
        self.last_output_bytes = output_bytes;

        if snap.any_uninterruptible_hang
            && cpu_delta_ns < self.policy.min_cpu_delta_ns
            && output_delta == 0
        {
            self.consecutive_hang_samples = self.consecutive_hang_samples.saturating_add(1);
            if self.consecutive_hang_samples >= 2 {
                return LivenessVerdict::KernelIoHang {
                    process: snap
                        .active_child
                        .clone()
                        .unwrap_or_else(|| "unknown".to_owned()),
                };
            }
            return LivenessVerdict::IdleNoGrowth;
        }

        self.consecutive_hang_samples = 0;
        if (effective_live > 0 && cpu_delta_ns >= self.policy.min_cpu_delta_ns)
            || (snap.live_count > 0 && output_delta > 0)
        {
            return LivenessVerdict::ActiveRenew {
                active_cmd: snap
                    .active_child
                    .clone()
                    .unwrap_or_else(|| "worker".to_owned()),
                elapsed,
                cpu_delta_ns,
                output_delta,
            };
        }
        LivenessVerdict::IdleNoGrowth
    }
}

#[cfg(target_os = "macos")]
mod macos_proc {
    use super::{GroupSnapshot, ProcessSample};
    use std::ffi::{CStr, c_char, c_int, c_void};

    const PROC_PGRP_ONLY: u32 = 2;
    const PROC_PIDTBSDINFO: c_int = 3;
    const PROC_PIDTASKINFO: c_int = 4;
    const PROC_PIDTHREADINFO: c_int = 5;
    const PROC_PIDLISTTHREADS: c_int = 6;
    const SZOMB: u32 = 5;
    const TH_STATE_UNINTERRUPTIBLE: i32 = 4;

    const BSD_INFO_SIZE: usize = 136;
    const TASK_INFO_SIZE: usize = 96;
    const THREAD_INFO_SIZE: usize = 112;

    #[repr(C)]
    struct MachTimebaseInfo {
        numer: u32,
        denom: u32,
    }

    unsafe extern "C" {
        fn proc_listpids(
            p_type: u32,
            typeinfo: u32,
            buffer: *mut c_void,
            buffersize: c_int,
        ) -> c_int;
        fn proc_pidinfo(
            pid: c_int,
            flavor: c_int,
            arg: u64,
            buffer: *mut c_void,
            buffersize: c_int,
        ) -> c_int;
        fn proc_name(pid: c_int, buffer: *mut c_void, buffersize: u32) -> c_int;
        fn mach_timebase_info(info: *mut MachTimebaseInfo) -> c_int;
    }

    fn ticks_to_ns(ticks: u64) -> u64 {
        let mut info = MachTimebaseInfo { numer: 1, denom: 1 };
        // SAFETY: valid pointer to stack struct.
        let rc = unsafe { mach_timebase_info(&mut info) };
        if rc != 0 || info.denom == 0 {
            return ticks;
        }
        ((u128::from(ticks) * u128::from(info.numer)) / u128::from(info.denom)) as u64
    }

    fn read_u32(buf: &[u8], offset: usize) -> u32 {
        buf.get(offset..offset + 4)
            .and_then(|s| s.try_into().ok())
            .map_or(0, u32::from_ne_bytes)
    }

    fn read_i32(buf: &[u8], offset: usize) -> i32 {
        buf.get(offset..offset + 4)
            .and_then(|s| s.try_into().ok())
            .map_or(0, i32::from_ne_bytes)
    }

    fn read_u64(buf: &[u8], offset: usize) -> u64 {
        buf.get(offset..offset + 8)
            .and_then(|s| s.try_into().ok())
            .map_or(0, u64::from_ne_bytes)
    }

    fn read_cstr(slice: &[u8]) -> String {
        let nul = slice.iter().position(|&b| b == 0).unwrap_or(slice.len());
        String::from_utf8_lossy(&slice[..nul]).trim().to_owned()
    }

    fn thread_all_uninterruptible(pid: c_int) -> bool {
        let mut threads = [0u64; 32];
        let buf_bytes = std::mem::size_of_val(&threads) as c_int;
        // SAFETY: valid buffer pointer and exact byte length.
        let ret = unsafe {
            proc_pidinfo(
                pid,
                PROC_PIDLISTTHREADS,
                0,
                threads.as_mut_ptr().cast(),
                buf_bytes,
            )
        };
        if ret <= 0 {
            return false;
        }
        let count = (ret as usize / std::mem::size_of::<u64>()).min(threads.len());
        if count == 0 {
            return false;
        }
        let mut info = [0u8; THREAD_INFO_SIZE];
        let mut inspected = 0usize;
        for &tid in &threads[..count] {
            // SAFETY: valid buffer pointer and exact struct size verified against SDK.
            let n = unsafe {
                proc_pidinfo(
                    pid,
                    PROC_PIDTHREADINFO,
                    tid,
                    info.as_mut_ptr().cast(),
                    THREAD_INFO_SIZE as c_int,
                )
            };
            if n == THREAD_INFO_SIZE as c_int {
                inspected += 1;
                if read_i32(&info, 24) != TH_STATE_UNINTERRUPTIBLE {
                    return false;
                }
            }
        }
        inspected > 0
    }

    pub fn sample(pgid: i32, leader_pid: u32) -> GroupSnapshot {
        if pgid <= 0 {
            return GroupSnapshot::default();
        }
        let mut pids = [0 as c_int; 128];
        let bytes = std::mem::size_of_val(&pids) as c_int;
        // SAFETY: valid buffer pointer and exact byte length.
        let ret =
            unsafe { proc_listpids(PROC_PGRP_ONLY, pgid as u32, pids.as_mut_ptr().cast(), bytes) };
        if ret <= 0 {
            return GroupSnapshot::default();
        }
        let count = (ret as usize / std::mem::size_of::<c_int>()).min(pids.len());
        let mut processes = Vec::new();
        let mut total_cpu_ns = 0u64;
        let mut child_cpu_ns = 0u64;
        let mut child_live_count = 0usize;
        let mut live_count = 0usize;
        let mut uninterruptible_count = 0usize;
        let mut best_child: Option<(u64, String)> = None;
        let mut leader_name: Option<String> = None;

        for &pid in &pids[..count] {
            if pid <= 0 {
                continue;
            }
            let mut bsd = [0u8; BSD_INFO_SIZE];
            // SAFETY: valid buffer and SDK-verified size (`sizeof(struct proc_bsdinfo) == 136`).
            let bsd_ret = unsafe {
                proc_pidinfo(
                    pid,
                    PROC_PIDTBSDINFO,
                    0,
                    bsd.as_mut_ptr().cast(),
                    BSD_INFO_SIZE as c_int,
                )
            };
            if bsd_ret != BSD_INFO_SIZE as c_int {
                continue;
            }
            let zombie = read_u32(&bsd, 4) == SZOMB;
            let mut name = read_cstr(&bsd[64..96]); // pbi_name[32]
            if name.is_empty() {
                name = read_cstr(&bsd[48..64]); // pbi_comm[16]
            }
            if name.is_empty() {
                let mut nbuf = [0 as c_char; 64];
                // SAFETY: valid NUL-terminated output buffer.
                let nret = unsafe { proc_name(pid, nbuf.as_mut_ptr().cast(), nbuf.len() as u32) };
                if nret > 0 {
                    // SAFETY: `proc_name` writes a NUL-terminated C string into `nbuf`.
                    name = unsafe { CStr::from_ptr(nbuf.as_ptr()) }
                        .to_string_lossy()
                        .trim()
                        .to_owned();
                }
            }
            if name.is_empty() {
                name = format!("pid-{pid}");
            }

            let mut task = [0u8; TASK_INFO_SIZE];
            // SAFETY: valid buffer and SDK-verified size (`sizeof(struct proc_taskinfo) == 96`).
            let task_ret = unsafe {
                proc_pidinfo(
                    pid,
                    PROC_PIDTASKINFO,
                    0,
                    task.as_mut_ptr().cast(),
                    TASK_INFO_SIZE as c_int,
                )
            };
            let (cpu_ns, running, threadnum) = if task_ret == TASK_INFO_SIZE as c_int {
                let raw_ticks = read_u64(&task, 16).saturating_add(read_u64(&task, 24));
                (
                    ticks_to_ns(raw_ticks),
                    read_i32(&task, 88),
                    read_i32(&task, 84),
                )
            } else {
                (0, 0, 0)
            };
            total_cpu_ns = total_cpu_ns.saturating_add(cpu_ns);

            let uninterruptible =
                !zombie && running == 0 && threadnum > 0 && thread_all_uninterruptible(pid);
            if !zombie {
                live_count += 1;
                if uninterruptible {
                    uninterruptible_count += 1;
                }
                if pid as u32 == leader_pid {
                    leader_name = Some(name.clone());
                } else {
                    child_cpu_ns = child_cpu_ns.saturating_add(cpu_ns);
                    child_live_count = child_live_count.saturating_add(1);
                    if best_child.as_ref().is_none_or(|(best, _)| cpu_ns >= *best) {
                        best_child = Some((cpu_ns, name.clone()));
                    }
                }
            }
            processes.push(ProcessSample {
                pid: pid as u32,
                name,
                cpu_ns,
                zombie,
                uninterruptible,
            });
        }

        let active_child = best_child.map(|(_, n)| n).or(leader_name);
        let any_uninterruptible_hang = live_count > 0 && uninterruptible_count == live_count;
        GroupSnapshot {
            processes,
            total_cpu_ns,
            child_cpu_ns,
            child_live_count,
            active_child,
            any_uninterruptible_hang,
            live_count,
        }
    }
}

#[cfg(windows)]
mod windows_proc {
    use super::{GroupSnapshot, ProcessSample};
    use windows_sys::Win32::{
        Foundation::{CloseHandle, FILETIME, STILL_ACTIVE},
        System::Threading::{
            GetExitCodeProcess, GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        },
    };

    fn filetime_to_ns(ft: FILETIME) -> u64 {
        let ticks = (u64::from(ft.dwHighDateTime) << 32) | u64::from(ft.dwLowDateTime);
        ticks.saturating_mul(100)
    }

    pub(super) fn sample(leader_pid: u32) -> GroupSnapshot {
        if leader_pid <= 1 {
            return GroupSnapshot::default();
        }
        // SAFETY: read-only query of child leader process times.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, leader_pid) };
        if handle.is_null() {
            return GroupSnapshot::default();
        }
        let mut exit_code: u32 = 0;
        let mut creation: FILETIME = unsafe { std::mem::zeroed() };
        let mut exit: FILETIME = unsafe { std::mem::zeroed() };
        let mut kernel: FILETIME = unsafe { std::mem::zeroed() };
        let mut user: FILETIME = unsafe { std::mem::zeroed() };
        let ok_exit = unsafe { GetExitCodeProcess(handle, &mut exit_code) };
        let ok_time =
            unsafe { GetProcessTimes(handle, &mut creation, &mut exit, &mut kernel, &mut user) };
        unsafe {
            CloseHandle(handle);
        }
        if ok_exit == 0 || exit_code != STILL_ACTIVE as u32 || ok_time == 0 {
            return GroupSnapshot::default();
        }
        let cpu_ns = filetime_to_ns(kernel).saturating_add(filetime_to_ns(user));
        GroupSnapshot {
            processes: vec![ProcessSample {
                pid: leader_pid,
                name: "worker".to_owned(),
                cpu_ns,
                zombie: false,
                uninterruptible: false,
            }],
            total_cpu_ns: cpu_ns,
            child_cpu_ns: 0,
            child_live_count: 0,
            active_child: Some("worker".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 1,
        }
    }
}

/// Sample all processes in `pgid` using native OS APIs without spawning a subprocess.
pub fn sample_process_group(pgid: i32, leader_pid: u32) -> GroupSnapshot {
    #[cfg(target_os = "macos")]
    {
        macos_proc::sample(pgid, leader_pid)
    }
    #[cfg(windows)]
    {
        let _ = pgid;
        windows_proc::sample(leader_pid)
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
        let _ = (pgid, leader_pid);
        GroupSnapshot::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(cpu_ns: u64, live_count: usize, hang: bool, child: &str) -> GroupSnapshot {
        GroupSnapshot {
            processes: Vec::new(),
            total_cpu_ns: cpu_ns,
            child_cpu_ns: 0,
            child_live_count: 0,
            active_child: Some(child.to_owned()),
            any_uninterruptible_hang: hang,
            live_count,
        }
    }

    #[test]
    fn tracker_renews_on_cpu_or_output_and_stops_on_idle_hang_or_wall_limit() {
        let t0 = Instant::now();
        let policy = LivenessPolicy {
            sample_interval: Duration::from_secs(10),
            renew_window: Duration::from_secs(180),
            max_wall: Duration::from_secs(100),
            min_cpu_delta_ns: 1_000,
            silent_before_renew: Duration::from_secs(60),
            child_only_cpu: false,
        };
        let mut tr = LivenessTracker::new(policy, t0);
        // Too early.
        assert_eq!(
            tr.evaluate(
                t0 + Duration::from_secs(5),
                &snap(500, 1, false, "rustc"),
                0
            ),
            LivenessVerdict::NotDue
        );
        // Baseline establishes initial counters.
        assert_eq!(
            tr.evaluate(
                t0 + Duration::from_secs(10),
                &snap(500, 1, false, "rustc"),
                10
            ),
            LivenessVerdict::IdleNoGrowth
        );
        // CPU growth triggers renewal.
        assert!(matches!(
            tr.evaluate(t0 + Duration::from_secs(20), &snap(5_000, 1, false, "rustc"), 10),
            LivenessVerdict::ActiveRenew { active_cmd, cpu_delta_ns: 4_500, .. } if active_cmd == "rustc"
        ));
        // Output growth alone also triggers renewal.
        assert!(matches!(
            tr.evaluate(t0 + Duration::from_secs(30), &snap(5_100, 1, false, "cargo"), 200),
            LivenessVerdict::ActiveRenew { active_cmd, output_delta: 190, .. } if active_cmd == "cargo"
        ));
        // Zero growth returns IdleNoGrowth.
        assert_eq!(
            tr.evaluate(
                t0 + Duration::from_secs(40),
                &snap(5_100, 1, false, "sleep"),
                200
            ),
            LivenessVerdict::IdleNoGrowth
        );
        // Two consecutive uninterruptible samples trigger KernelIoHang.
        assert_eq!(
            tr.evaluate(
                t0 + Duration::from_secs(50),
                &snap(5_100, 1, true, "ls"),
                200
            ),
            LivenessVerdict::IdleNoGrowth
        );
        assert_eq!(
            tr.evaluate(
                t0 + Duration::from_secs(60),
                &snap(5_100, 1, true, "ls"),
                200
            ),
            LivenessVerdict::KernelIoHang {
                process: "ls".to_owned()
            }
        );
        // Extreme total runtime triggers WallLimitExceeded.
        assert_eq!(
            tr.evaluate(
                t0 + Duration::from_secs(100),
                &snap(99_999, 1, false, "rustc"),
                500
            ),
            LivenessVerdict::WallLimitExceeded
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn sample_process_group_observes_current_process_cpu() {
        // SAFETY: `getpgrp` and `getpid` have no preconditions.
        let pgid = unsafe { libc::getpgrp() };
        let pid = unsafe { libc::getpid() } as u32;
        let snap = sample_process_group(pgid, pid);
        assert!(snap.live_count >= 1);
        assert!(snap.total_cpu_ns > 0);
        assert!(snap.active_child.is_some());
    }

    #[test]
    fn child_only_cpu_ignores_leader_housekeeping_and_renews_on_active_child() {
        let t0 = Instant::now();
        let policy = LivenessPolicy {
            sample_interval: Duration::from_secs(10),
            renew_window: Duration::from_secs(180),
            max_wall: Duration::from_secs(100),
            min_cpu_delta_ns: 1_000,
            silent_before_renew: Duration::from_secs(60),
            child_only_cpu: true,
        };
        let mut tr = LivenessTracker::new(policy, t0);
        let mk = |total_cpu_ns: u64, child_cpu_ns: u64, child_live_count: usize| GroupSnapshot {
            processes: Vec::new(),
            total_cpu_ns,
            child_cpu_ns,
            child_live_count,
            active_child: Some("agy".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 1 + child_live_count,
        };
        // Baseline.
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(10), &mk(1_000, 0, 0), 0),
            LivenessVerdict::IdleNoGrowth
        );
        // Leader housekeeping CPU grows massively, but zero child processes -> no renewal.
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(20), &mk(500_000, 0, 0), 0),
            LivenessVerdict::IdleNoGrowth
        );
        // Real active child CPU growth -> renews.
        assert!(matches!(
            tr.evaluate(t0 + Duration::from_secs(30), &mk(550_000, 20_000, 1), 0),
            LivenessVerdict::ActiveRenew {
                cpu_delta_ns: 20_000,
                ..
            }
        ));
        // Updating max_wall trips WallLimitExceeded early.
        tr.set_max_wall(Duration::from_secs(35));
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(40), &mk(560_000, 20_000, 1), 0),
            LivenessVerdict::WallLimitExceeded
        );
    }

    #[test]
    fn disable_max_wall_allows_progress_past_3600s_while_preserving_hang_detection() {
        let t0 = Instant::now();
        let mut tr = LivenessTracker::new(
            LivenessPolicy {
                child_only_cpu: true,
                ..LivenessPolicy::default()
            },
            t0,
        );
        tr.disable_max_wall();
        let mk = |child_cpu_ns: u64, hang: bool| GroupSnapshot {
            processes: vec![],
            total_cpu_ns: child_cpu_ns,
            child_cpu_ns,
            child_live_count: 1,
            active_child: Some("tool".to_owned()),
            any_uninterruptible_hang: hang,
            live_count: 2,
        };
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(15), &mk(1_000, false), 0),
            LivenessVerdict::IdleNoGrowth
        );
        // Past 3600s with real CPU growth -> ActiveRenew, NOT WallLimitExceeded.
        assert!(matches!(
            tr.evaluate(t0 + Duration::from_secs(3605), &mk(50_000_000, false), 0),
            LivenessVerdict::ActiveRenew { .. }
        ));
        // Idle still returns IdleNoGrowth past 3600s.
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(3620), &mk(50_000_000, false), 0),
            LivenessVerdict::IdleNoGrowth
        );
        // Kernel I/O hang detection still trips after two consecutive samples.
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(3635), &mk(50_000_000, true), 0),
            LivenessVerdict::IdleNoGrowth
        );
        assert!(matches!(
            tr.evaluate(t0 + Duration::from_secs(3650), &mk(50_000_000, true), 0),
            LivenessVerdict::KernelIoHang { .. }
        ));
    }
}
