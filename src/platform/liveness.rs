//! Platform-native process-group CPU & hang sampling (macOS libproc / Windows GetProcessTimes).
use crate::liveness::GroupSnapshot;
#[cfg(any(target_os = "macos", windows))]
use crate::liveness::ProcessSample;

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

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;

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
}
