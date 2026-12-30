//! Platform-native process-tree CPU & hang sampling (macOS libproc, Linux /proc, Windows Job Objects).
use crate::liveness::GroupSnapshot;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use crate::liveness::ProcessSample;
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[cfg(any(target_os = "macos", target_os = "linux"))]
const MAX_TREE_PIDS: usize = 256;

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[derive(Clone, Debug, PartialEq, Eq)]
struct LinuxProcStat {
    pid: i32,
    name: String,
    state: u8,
    ppid: i32,
    pgid: i32,
    utime_ticks: u64,
    stime_ticks: u64,
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_linux_proc_stat(raw: &str) -> Option<LinuxProcStat> {
    let open = raw.find('(')?;
    let close = raw.rfind(')')?;
    if close <= open {
        return None;
    }
    let pid: i32 = raw[..open].trim().parse().ok()?;
    let name = raw[open + 1..close].trim().to_owned();
    let fields: Vec<&str> = raw[close + 1..].split_whitespace().collect();
    if fields.len() <= 12 {
        return None;
    }
    let state = fields[0].as_bytes().first().copied().unwrap_or(0);
    let ppid: i32 = fields[1].parse().ok()?;
    let pgid: i32 = fields[2].parse().ok()?;
    let utime_ticks: u64 = fields[11].parse().ok()?;
    let stime_ticks: u64 = fields[12].parse().ok()?;
    Some(LinuxProcStat {
        pid,
        name,
        state,
        ppid,
        pgid,
        utime_ticks,
        stime_ticks,
    })
}

#[cfg(target_os = "macos")]
mod macos_proc {
    use super::{BTreeMap, BTreeSet, GroupSnapshot, MAX_TREE_PIDS, ProcessSample, VecDeque};
    use std::ffi::{CStr, c_char, c_int, c_void};

    const PROC_ALL_PIDS: u32 = 1;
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

    fn collect_tree_bsd(pgid: i32, leader_pid: u32) -> Vec<(c_int, [u8; BSD_INFO_SIZE])> {
        if pgid <= 0 && leader_pid <= 1 {
            return Vec::new();
        }
        // SAFETY: querying required byte count with null buffer is documented libproc usage.
        let needed = unsafe { proc_listpids(PROC_ALL_PIDS, 0, std::ptr::null_mut(), 0) };
        let cap = if needed > 0 {
            ((needed as usize / std::mem::size_of::<c_int>()).saturating_mul(2)).clamp(256, 8192)
        } else {
            1024
        };
        let mut pids = vec![0 as c_int; cap];
        let bytes = (pids.len() * std::mem::size_of::<c_int>()) as c_int;
        // SAFETY: valid writable buffer pointer and exact byte length.
        let ret = unsafe { proc_listpids(PROC_ALL_PIDS, 0, pids.as_mut_ptr().cast(), bytes) };
        if ret <= 0 {
            return Vec::new();
        }
        let count = (ret as usize / std::mem::size_of::<c_int>()).min(pids.len());
        let mut info_map: BTreeMap<c_int, [u8; BSD_INFO_SIZE]> = BTreeMap::new();
        let mut children: BTreeMap<c_int, Vec<c_int>> = BTreeMap::new();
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
            let ppid = read_u32(&bsd, 16) as c_int; // pbi_ppid
            children.entry(ppid).or_default().push(pid);
            info_map.insert(pid, bsd);
        }

        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::new();
        if leader_pid > 1 {
            let root = leader_pid as c_int;
            if info_map.contains_key(&root) && visited.insert(root) {
                queue.push_back(root);
            }
        }
        if pgid > 0 {
            let target_pgid = pgid as u32;
            for (&pid, bsd) in &info_map {
                if visited.len() >= MAX_TREE_PIDS {
                    break;
                }
                if read_u32(bsd, 100) == target_pgid && visited.insert(pid) {
                    queue.push_back(pid);
                }
            }
        }
        while let Some(cur) = queue.pop_front() {
            if visited.len() >= MAX_TREE_PIDS {
                break;
            }
            if let Some(kids) = children.get(&cur) {
                for &kid in kids {
                    if visited.len() >= MAX_TREE_PIDS {
                        break;
                    }
                    if visited.insert(kid) {
                        queue.push_back(kid);
                    }
                }
            }
        }
        visited
            .into_iter()
            .filter_map(|pid| info_map.get(&pid).map(|bsd| (pid, *bsd)))
            .collect()
    }

    pub(super) fn descendant_pids_and_pgids(
        leader_pid: u32,
        leader_pgid: i32,
    ) -> (Vec<i32>, Vec<i32>) {
        let mut desc_pids = Vec::new();
        let mut pgid_set = BTreeSet::new();
        for (pid, bsd) in collect_tree_bsd(leader_pgid, leader_pid) {
            if pid as u32 == leader_pid {
                continue;
            }
            desc_pids.push(pid);
            let p_pgid = read_u32(&bsd, 100) as i32; // pbi_pgid
            if p_pgid > 1 {
                pgid_set.insert(p_pgid);
            }
        }
        (desc_pids, pgid_set.into_iter().collect())
    }

    pub fn sample(pgid: i32, leader_pid: u32) -> GroupSnapshot {
        let tree = collect_tree_bsd(pgid, leader_pid);
        if tree.is_empty() {
            return GroupSnapshot::default();
        }
        let mut processes = Vec::new();
        let mut total_cpu_ns = 0u64;
        let mut child_cpu_ns = 0u64;
        let mut child_live_count = 0usize;
        let mut live_count = 0usize;
        let mut uninterruptible_count = 0usize;
        let mut best_child: Option<(u64, String)> = None;
        let mut leader_name: Option<String> = None;

        for (pid, bsd) in tree {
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
            leader_pid,
            total_cpu_ns,
            child_cpu_ns,
            child_live_count,
            active_child,
            any_uninterruptible_hang,
            live_count,
            monotonic_child_accounting: false,
        }
    }
}

#[cfg(target_os = "linux")]
mod linux_proc {
    use super::{
        BTreeMap, BTreeSet, GroupSnapshot, LinuxProcStat, MAX_TREE_PIDS, ProcessSample, VecDeque,
        parse_linux_proc_stat,
    };
    use std::fs;

    fn ticks_to_ns(ticks: u64) -> u64 {
        // SAFETY: `sysconf(_SC_CLK_TCK)` has no preconditions.
        let clk = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        let hz = if clk > 0 { clk as u64 } else { 100 };
        ((u128::from(ticks) * 1_000_000_000u128) / u128::from(hz)) as u64
    }

    fn collect_tree_stats(pgid: i32, leader_pid: u32) -> Vec<LinuxProcStat> {
        if pgid <= 0 && leader_pid <= 1 {
            return Vec::new();
        }
        let Ok(entries) = fs::read_dir("/proc") else {
            return Vec::new();
        };
        let mut info_map: BTreeMap<i32, LinuxProcStat> = BTreeMap::new();
        let mut children: BTreeMap<i32, Vec<i32>> = BTreeMap::new();
        for entry in entries.flatten() {
            let fname = entry.file_name();
            let Some(s) = fname.to_str() else {
                continue;
            };
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let Ok(raw) = fs::read_to_string(entry.path().join("stat")) else {
                continue;
            };
            let Some(stat) = parse_linux_proc_stat(&raw) else {
                continue;
            };
            children.entry(stat.ppid).or_default().push(stat.pid);
            info_map.insert(stat.pid, stat);
        }

        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::new();
        if leader_pid > 1 {
            let root = leader_pid as i32;
            if info_map.contains_key(&root) && visited.insert(root) {
                queue.push_back(root);
            }
        }
        if pgid > 0 {
            for (&pid, st) in &info_map {
                if visited.len() >= MAX_TREE_PIDS {
                    break;
                }
                if st.pgid == pgid && visited.insert(pid) {
                    queue.push_back(pid);
                }
            }
        }
        while let Some(cur) = queue.pop_front() {
            if visited.len() >= MAX_TREE_PIDS {
                break;
            }
            if let Some(kids) = children.get(&cur) {
                for &kid in kids {
                    if visited.len() >= MAX_TREE_PIDS {
                        break;
                    }
                    if visited.insert(kid) {
                        queue.push_back(kid);
                    }
                }
            }
        }
        visited
            .into_iter()
            .filter_map(|pid| info_map.remove(&pid))
            .collect()
    }

    pub(super) fn descendant_pids_and_pgids(
        leader_pid: u32,
        leader_pgid: i32,
    ) -> (Vec<i32>, Vec<i32>) {
        let mut desc_pids = Vec::new();
        let mut pgid_set = BTreeSet::new();
        for st in collect_tree_stats(leader_pgid, leader_pid) {
            if st.pid as u32 == leader_pid {
                continue;
            }
            desc_pids.push(st.pid);
            if st.pgid > 1 {
                pgid_set.insert(st.pgid);
            }
        }
        (desc_pids, pgid_set.into_iter().collect())
    }

    pub fn sample(pgid: i32, leader_pid: u32) -> GroupSnapshot {
        let tree = collect_tree_stats(pgid, leader_pid);
        if tree.is_empty() {
            return GroupSnapshot::default();
        }
        let mut processes = Vec::new();
        let mut total_cpu_ns = 0u64;
        let mut child_cpu_ns = 0u64;
        let mut child_live_count = 0usize;
        let mut live_count = 0usize;
        let mut uninterruptible_count = 0usize;
        let mut best_child: Option<(u64, String)> = None;
        let mut leader_name: Option<String> = None;

        for st in tree {
            let zombie = st.state == b'Z';
            let uninterruptible = st.state == b'D';
            let cpu_ns = ticks_to_ns(st.utime_ticks.saturating_add(st.stime_ticks));
            total_cpu_ns = total_cpu_ns.saturating_add(cpu_ns);
            let name = if st.name.is_empty() {
                format!("pid-{}", st.pid)
            } else {
                st.name
            };
            if !zombie {
                live_count += 1;
                if uninterruptible {
                    uninterruptible_count += 1;
                }
                if st.pid as u32 == leader_pid {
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
                pid: st.pid as u32,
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
            leader_pid,
            total_cpu_ns,
            child_cpu_ns,
            child_live_count,
            active_child,
            any_uninterruptible_hang,
            live_count,
            monotonic_child_accounting: false,
        }
    }
}

#[cfg(windows)]
mod windows_proc {
    use super::{GroupSnapshot, ProcessSample};
    use crate::platform::process::ProcessTreeHandle;
    use std::{mem::size_of, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{CloseHandle, FILETIME, STILL_ACTIVE},
        System::{
            JobObjects::{
                JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
                QueryInformationJobObject,
            },
            Threading::{
                GetExitCodeProcess, GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
            },
        },
    };

    fn filetime_to_ns(ft: FILETIME) -> u64 {
        let ticks = (u64::from(ft.dwHighDateTime) << 32) | u64::from(ft.dwLowDateTime);
        ticks.saturating_mul(100)
    }

    fn query_leader_status(leader_pid: u32) -> (bool, u64) {
        if leader_pid <= 1 {
            return (false, 0);
        }
        // SAFETY: read-only query of child leader process times.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, leader_pid) };
        if handle.is_null() {
            return (false, 0);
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
        let alive = ok_exit != 0 && exit_code == STILL_ACTIVE as u32;
        let cpu_ns = if ok_time != 0 {
            filetime_to_ns(kernel).saturating_add(filetime_to_ns(user))
        } else {
            0
        };
        (alive, cpu_ns)
    }

    pub(super) fn sample(leader_pid: u32) -> GroupSnapshot {
        let (alive, cpu_ns) = query_leader_status(leader_pid);
        if !alive {
            return GroupSnapshot::default();
        }
        GroupSnapshot {
            processes: vec![ProcessSample {
                pid: leader_pid,
                name: "worker".to_owned(),
                cpu_ns,
                zombie: false,
                uninterruptible: false,
            }],
            leader_pid,
            total_cpu_ns: cpu_ns,
            child_cpu_ns: 0,
            child_live_count: 0,
            active_child: Some("worker".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 1,
            monotonic_child_accounting: false,
        }
    }

    pub(super) fn sample_tree(tree: &ProcessTreeHandle) -> GroupSnapshot {
        let leader_pid = tree.pid();
        let (leader_alive, leader_cpu_ns) = query_leader_status(leader_pid);
        if let Some(job) = tree.job_raw_handle() {
            let mut acct: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { std::mem::zeroed() };
            // SAFETY: valid owned Job Object handle and exact struct size.
            let ok = unsafe {
                QueryInformationJobObject(
                    job,
                    JobObjectBasicAccountingInformation,
                    (&mut acct as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                    size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    null_mut(),
                )
            };
            if ok != 0 {
                let job_user_ns = u64::try_from(acct.TotalUserTime)
                    .unwrap_or(0)
                    .saturating_mul(100);
                let job_kern_ns = u64::try_from(acct.TotalKernelTime)
                    .unwrap_or(0)
                    .saturating_mul(100);
                let total_cpu_ns = job_user_ns.saturating_add(job_kern_ns).max(leader_cpu_ns);
                let child_cpu_ns = total_cpu_ns.saturating_sub(leader_cpu_ns);
                let active_procs = acct.ActiveProcesses as usize;
                let leader_cnt = usize::from(leader_alive);
                let live_count = active_procs.max(leader_cnt);
                let child_live_count = active_procs.saturating_sub(leader_cnt);
                return GroupSnapshot {
                    processes: Vec::new(),
                    leader_pid,
                    total_cpu_ns,
                    child_cpu_ns,
                    child_live_count,
                    active_child: (live_count > 0).then(|| "worker".to_owned()),
                    any_uninterruptible_hang: false,
                    live_count,
                    monotonic_child_accounting: true,
                };
            }
        }
        sample(leader_pid)
    }
}

/// Sample all processes in the descendant tree / process group using native OS
/// APIs without spawning a subprocess.
pub fn sample_process_group(pgid: i32, leader_pid: u32) -> GroupSnapshot {
    #[cfg(target_os = "macos")]
    {
        macos_proc::sample(pgid, leader_pid)
    }
    #[cfg(target_os = "linux")]
    {
        linux_proc::sample(pgid, leader_pid)
    }
    #[cfg(windows)]
    {
        let _ = pgid;
        windows_proc::sample(leader_pid)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = (pgid, leader_pid);
        GroupSnapshot::default()
    }
}

/// Sample an owned process tree handle (uses Job Object accounting on Windows
/// and PPID-descendant + PGID union traversal on macOS/Linux).
pub fn sample_process_tree(tree: &crate::platform::process::ProcessTreeHandle) -> GroupSnapshot {
    #[cfg(windows)]
    {
        windows_proc::sample_tree(tree)
    }
    #[cfg(not(windows))]
    {
        sample_process_group(tree.pgid(), tree.pid())
    }
}

#[cfg(unix)]
pub(crate) fn descendant_pids_and_pgids(leader_pid: u32, leader_pgid: i32) -> (Vec<i32>, Vec<i32>) {
    #[cfg(target_os = "macos")]
    {
        macos_proc::descendant_pids_and_pgids(leader_pid, leader_pgid)
    }
    #[cfg(target_os = "linux")]
    {
        linux_proc::descendant_pids_and_pgids(leader_pid, leader_pgid)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (leader_pid, leader_pgid);
        (Vec::new(), Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_linux_proc_stat_handles_parens_spaces_and_states() {
        let raw =
            "4242 (my worker (v2)) D 100 4243 4243 0 -1 4194304 10 0 0 0 125 75 0 0 20 0 1 0 999";
        let st = parse_linux_proc_stat(raw).expect("stat should parse");
        assert_eq!(st.pid, 4242);
        assert_eq!(st.name, "my worker (v2)");
        assert_eq!(st.state, b'D');
        assert_eq!(st.ppid, 100);
        assert_eq!(st.pgid, 4243);
        assert_eq!(st.utime_ticks, 125);
        assert_eq!(st.stime_ticks, 75);

        let z_raw = "4243 (done) Z 100 4243 4243 0 -1 0 0 0 0 0 10 5 0 0 20 0 1 0 1000";
        let z = parse_linux_proc_stat(z_raw).expect("zombie stat should parse");
        assert_eq!(z.state, b'Z');
        assert!(parse_linux_proc_stat("bad stat line").is_none());
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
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

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn sample_process_tree_tracks_and_reaps_escaped_pgid_child() {
        use crate::liveness::{LivenessPolicy, LivenessTracker, LivenessVerdict};
        use crate::platform::process::{
            ProcessTreeHandle, prepare_isolated_process_group, process_exists,
        };
        use std::{
            io::{BufRead, BufReader},
            process::{Command, Stdio},
            time::{Duration, Instant},
        };

        let mut cmd = Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("set -m; (while :; do :; done) >/dev/null 2>&1 & echo $!; wait")
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        prepare_isolated_process_group(&mut cmd);
        let mut child = cmd.spawn().expect("spawn sh");
        let tree = ProcessTreeHandle::attach(&child).expect("attach tree");
        let stdout = child.stdout.take().expect("stdout");
        let mut line = String::new();
        BufReader::new(stdout)
            .read_line(&mut line)
            .expect("pid line");
        let escaped_pid: u32 = line.trim().parse().expect("parse escaped child pid");
        assert!(process_exists(escaped_pid), "escaped child should be alive");

        let t0 = Instant::now();
        let mut tracker = LivenessTracker::new(
            LivenessPolicy {
                sample_interval: Duration::from_millis(20),
                min_cpu_delta_ns: 1_000_000,
                child_only_cpu: true,
                ..LivenessPolicy::default()
            },
            t0,
        );
        // Baseline sample.
        let s0 = sample_process_tree(&tree);
        assert!(
            s0.child_live_count >= 1,
            "expected escaped child in tree snapshot, got {s0:?}"
        );
        assert_eq!(
            tracker.evaluate(t0 + Duration::from_millis(30), &s0, 0),
            LivenessVerdict::IdleNoGrowth
        );

        std::thread::sleep(Duration::from_millis(120));
        let s1 = sample_process_tree(&tree);
        assert!(
            s1.child_live_count >= 1 && s1.child_cpu_ns > 0,
            "expected escaped child CPU growth, got {s1:?}"
        );
        let verdict = tracker.evaluate(t0 + Duration::from_millis(160), &s1, 0);
        assert!(
            matches!(verdict, LivenessVerdict::ActiveRenew { .. }),
            "expected ActiveRenew for escaped PGID child, got {verdict:?}"
        );

        tree.force_kill_tree();
        let _ = child.wait();
        let deadline = Instant::now() + Duration::from_secs(2);
        while process_exists(escaped_pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !process_exists(escaped_pid),
            "escaped grandchild pid {escaped_pid} should be reaped by force_kill_tree"
        );
    }

    #[cfg(windows)]
    #[test]
    fn sample_process_tree_uses_job_object_accounting_on_windows() {
        use crate::platform::process::{ProcessTreeHandle, configure_background_command};
        use std::process::{Command, Stdio};

        let mut cmd = Command::new("cmd");
        cmd.args(["/C", "for /L %i in (1,1,2000) do @rem"])
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        configure_background_command(&mut cmd);
        let mut child = cmd.spawn().expect("spawn cmd");
        let tree = ProcessTreeHandle::attach(&child).expect("attach job");
        let snap = sample_process_tree(&tree);
        assert!(snap.monotonic_child_accounting);
        assert!(snap.live_count >= 1 || child.try_wait().ok().flatten().is_some());
        tree.force_kill_tree();
        let _ = child.wait();
    }
}
