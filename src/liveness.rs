//! Process-tree liveness sampling and active-phase lease renewal.
//! On macOS, uses native `libproc` syscalls directly (zero subprocess spawn,
//! safe under `launchd` and `sandbox-exec`).
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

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
    pub leader_pid: u32,
    pub total_cpu_ns: u64,
    pub child_cpu_ns: u64,
    pub child_live_count: usize,
    pub active_child: Option<String>,
    pub any_uninterruptible_hang: bool,
    pub live_count: usize,
    pub monotonic_child_accounting: bool,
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
    last_pid_cpu_ns: BTreeMap<u32, u64>,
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
            last_pid_cpu_ns: BTreeMap::new(),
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
            self.last_pid_cpu_ns.clear();
            for p in snap.processes.iter().filter(|p| {
                !p.zombie
                    && (!self.policy.child_only_cpu
                        || snap.leader_pid == 0
                        || p.pid != snap.leader_pid)
            }) {
                self.last_pid_cpu_ns.insert(p.pid, p.cpu_ns);
            }
            self.last_output_bytes = output_bytes;
            if snap.any_uninterruptible_hang {
                self.consecutive_hang_samples = 1;
            }
            return LivenessVerdict::IdleNoGrowth;
        }

        let cpu_delta_ns = if !snap.processes.is_empty() {
            let mut next_pid_cpu = BTreeMap::new();
            let mut delta = 0u64;
            for p in snap.processes.iter().filter(|p| {
                !p.zombie
                    && (!self.policy.child_only_cpu
                        || snap.leader_pid == 0
                        || p.pid != snap.leader_pid)
            }) {
                let inc = match self.last_pid_cpu_ns.get(&p.pid) {
                    Some(&prev) => p.cpu_ns.saturating_sub(prev),
                    None => p.cpu_ns,
                };
                delta = delta.saturating_add(inc);
                next_pid_cpu.insert(p.pid, p.cpu_ns);
            }
            self.last_pid_cpu_ns = next_pid_cpu;
            delta
        } else {
            self.last_pid_cpu_ns.clear();
            effective_cpu_ns.saturating_sub(self.last_cpu_ns)
        };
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
        let has_live_for_cpu = if self.policy.child_only_cpu {
            effective_live > 0 || (snap.live_count > 0 && snap.monotonic_child_accounting)
        } else {
            effective_live > 0
        };
        if (has_live_for_cpu && cpu_delta_ns >= self.policy.min_cpu_delta_ns)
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

pub use crate::platform::liveness::{sample_process_group, sample_process_tree};

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(cpu_ns: u64, live_count: usize, hang: bool, child: &str) -> GroupSnapshot {
        GroupSnapshot {
            processes: Vec::new(),
            leader_pid: 0,
            total_cpu_ns: cpu_ns,
            child_cpu_ns: 0,
            child_live_count: 0,
            active_child: Some(child.to_owned()),
            any_uninterruptible_hang: hang,
            live_count,
            monotonic_child_accounting: false,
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
            leader_pid: 0,
            total_cpu_ns,
            child_cpu_ns,
            child_live_count,
            active_child: Some("agy".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 1 + child_live_count,
            monotonic_child_accounting: false,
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
            leader_pid: 0,
            total_cpu_ns: child_cpu_ns,
            child_cpu_ns,
            child_live_count: 1,
            active_child: Some("tool".to_owned()),
            any_uninterruptible_hang: hang,
            live_count: 2,
            monotonic_child_accounting: false,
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

    #[test]
    fn per_pid_delta_prevents_short_lived_child_exit_from_hiding_cpu_growth() {
        let t0 = Instant::now();
        let policy = LivenessPolicy {
            sample_interval: Duration::from_secs(10),
            min_cpu_delta_ns: 10_000_000,
            child_only_cpu: true,
            ..LivenessPolicy::default()
        };
        let mut tr = LivenessTracker::new(policy, t0);
        let mk_proc = |pid: u32, name: &str, cpu_ns: u64| ProcessSample {
            pid,
            name: name.to_owned(),
            cpu_ns,
            zombie: false,
            uninterruptible: false,
        };

        // Tick 1 (baseline): leader=100 (100ms), child rustc #1=101 (500ms).
        let s1 = GroupSnapshot {
            processes: vec![
                mk_proc(100, "agy", 100_000_000),
                mk_proc(101, "rustc", 500_000_000),
            ],
            leader_pid: 100,
            total_cpu_ns: 600_000_000,
            child_cpu_ns: 500_000_000,
            child_live_count: 1,
            active_child: Some("rustc".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 2,
            monotonic_child_accounting: false,
        };
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(10), &s1, 0),
            LivenessVerdict::IdleNoGrowth
        );

        // Tick 2: rustc #1 exited, rustc #2=102 spawned with 120ms (sum drops 500ms -> 120ms).
        // Leader burned 900ms housekeeping (must be ignored).
        let s2 = GroupSnapshot {
            processes: vec![
                mk_proc(100, "agy", 1_000_000_000),
                mk_proc(102, "rustc", 120_000_000),
            ],
            leader_pid: 100,
            total_cpu_ns: 1_120_000_000,
            child_cpu_ns: 120_000_000,
            child_live_count: 1,
            active_child: Some("rustc".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 2,
            monotonic_child_accounting: false,
        };
        assert!(matches!(
            tr.evaluate(t0 + Duration::from_secs(20), &s2, 0),
            LivenessVerdict::ActiveRenew {
                active_cmd,
                cpu_delta_ns: 120_000_000,
                ..
            } if active_cmd == "rustc"
        ));

        // Tick 3: child 102 stays stuck at 120ms while leader burns another 900ms -> IdleNoGrowth.
        let s3 = GroupSnapshot {
            processes: vec![
                mk_proc(100, "agy", 1_900_000_000),
                mk_proc(102, "rustc", 120_000_000),
            ],
            leader_pid: 100,
            total_cpu_ns: 2_020_000_000,
            child_cpu_ns: 120_000_000,
            child_live_count: 1,
            active_child: Some("rustc".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 2,
            monotonic_child_accounting: false,
        };
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(30), &s3, 0),
            LivenessVerdict::IdleNoGrowth
        );
    }

    #[test]
    fn monotonic_child_accounting_renews_even_when_child_already_exited() {
        let t0 = Instant::now();
        let policy = LivenessPolicy {
            sample_interval: Duration::from_secs(10),
            min_cpu_delta_ns: 10_000_000,
            child_only_cpu: true,
            ..LivenessPolicy::default()
        };
        let mut tr = LivenessTracker::new(policy, t0);
        let mk = |child_cpu_ns: u64| GroupSnapshot {
            processes: Vec::new(),
            leader_pid: 100,
            total_cpu_ns: child_cpu_ns,
            child_cpu_ns,
            child_live_count: 0,
            active_child: Some("worker".to_owned()),
            any_uninterruptible_hang: false,
            live_count: 1,
            monotonic_child_accounting: true,
        };
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(10), &mk(5_000_000), 0),
            LivenessVerdict::IdleNoGrowth
        );
        assert!(matches!(
            tr.evaluate(t0 + Duration::from_secs(20), &mk(45_000_000), 0),
            LivenessVerdict::ActiveRenew {
                cpu_delta_ns: 40_000_000,
                ..
            }
        ));
        assert_eq!(
            tr.evaluate(t0 + Duration::from_secs(30), &mk(45_000_000), 0),
            LivenessVerdict::IdleNoGrowth
        );
    }
}
