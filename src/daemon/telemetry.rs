//! Runtime health, reconnect, queue, and in-flight telemetry snapshots.
use crate::{
    daemon_config::{DaemonRuntimeSpec, LaneMode, RouteSurfaceSpec, ValidatedDaemon},
    desktop_pull::DesktopHub,
    live_trace::now_epoch_secs,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

fn work_idle_bell() -> &'static (Mutex<u64>, Condvar) {
    static WORK_IDLE_BELL: OnceLock<(Mutex<u64>, Condvar)> = OnceLock::new();
    WORK_IDLE_BELL.get_or_init(|| (Mutex::new(0), Condvar::new()))
}

pub(crate) fn notify_work_idle_changed() {
    let (lock, cvar) = work_idle_bell();
    if let Ok(mut g) = lock.lock() {
        *g = g.saturating_add(1);
        cvar.notify_all();
    }
}

pub(crate) fn work_idle_gen() -> u64 {
    work_idle_bell().0.lock().map(|g| *g).unwrap_or(0)
}

pub(crate) fn wait_work_idle_signal(last_gen: u64, timeout: Duration) -> u64 {
    let (lock, cvar) = work_idle_bell();
    let Ok(guard) = lock.lock() else {
        std::thread::sleep(timeout);
        return last_gen;
    };
    let (g, _) = cvar
        .wait_timeout_while(guard, timeout, |cur| *cur == last_gen)
        .unwrap_or_else(|e| e.into_inner());
    *g
}

struct RuntimeEventCounters {
    trace_post_ok: AtomicU64,
    trace_post_fail: AtomicU64,
    trace_edit_ok: AtomicU64,
    trace_edit_fail: AtomicU64,
    trace_delete_ok: AtomicU64,
    trace_delete_fail: AtomicU64,
    trace_stale_collapsed: AtomicU64,
    trace_orphan_recovered: AtomicU64,
    mirror_sent: AtomicU64,
    mirror_fail: AtomicU64,
    mirror_skipped: AtomicU64,
    stdout_rotations: AtomicU64,
    ingress_accepted: AtomicU64,
    stt_ok: AtomicU64,
    stt_retries: AtomicU64,
    stt_429: AtomicU64,
    stt_fail_open: AtomicU64,
    live_renames: AtomicU64,
}

static RUNTIME_COUNTERS: RuntimeEventCounters = RuntimeEventCounters {
    trace_post_ok: AtomicU64::new(0),
    trace_post_fail: AtomicU64::new(0),
    trace_edit_ok: AtomicU64::new(0),
    trace_edit_fail: AtomicU64::new(0),
    trace_delete_ok: AtomicU64::new(0),
    trace_delete_fail: AtomicU64::new(0),
    trace_stale_collapsed: AtomicU64::new(0),
    trace_orphan_recovered: AtomicU64::new(0),
    mirror_sent: AtomicU64::new(0),
    mirror_fail: AtomicU64::new(0),
    mirror_skipped: AtomicU64::new(0),
    stdout_rotations: AtomicU64::new(0),
    ingress_accepted: AtomicU64::new(0),
    stt_ok: AtomicU64::new(0),
    stt_retries: AtomicU64::new(0),
    stt_429: AtomicU64::new(0),
    stt_fail_open: AtomicU64::new(0),
    live_renames: AtomicU64::new(0),
};

pub(crate) fn record_trace_post(ok: bool) {
    if ok {
        RUNTIME_COUNTERS
            .trace_post_ok
            .fetch_add(1, Ordering::Relaxed);
    } else {
        RUNTIME_COUNTERS
            .trace_post_fail
            .fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn record_trace_edit(ok: bool) {
    if ok {
        RUNTIME_COUNTERS
            .trace_edit_ok
            .fetch_add(1, Ordering::Relaxed);
    } else {
        RUNTIME_COUNTERS
            .trace_edit_fail
            .fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn record_trace_delete(ok: bool) {
    if ok {
        RUNTIME_COUNTERS
            .trace_delete_ok
            .fetch_add(1, Ordering::Relaxed);
    } else {
        RUNTIME_COUNTERS
            .trace_delete_fail
            .fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn record_trace_stale_collapsed() {
    RUNTIME_COUNTERS
        .trace_stale_collapsed
        .fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_trace_orphan_recovered() {
    RUNTIME_COUNTERS
        .trace_orphan_recovered
        .fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_mirror_sent() {
    RUNTIME_COUNTERS.mirror_sent.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_mirror_fail() {
    RUNTIME_COUNTERS.mirror_fail.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_mirror_skipped() {
    RUNTIME_COUNTERS
        .mirror_skipped
        .fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_stdout_rotation() {
    RUNTIME_COUNTERS
        .stdout_rotations
        .fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_ingress_accepted() {
    RUNTIME_COUNTERS
        .ingress_accepted
        .fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_stt_ok() {
    RUNTIME_COUNTERS.stt_ok.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_stt_retry() {
    RUNTIME_COUNTERS.stt_retries.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_stt_429() {
    RUNTIME_COUNTERS.stt_429.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_stt_fail_open() {
    RUNTIME_COUNTERS
        .stt_fail_open
        .fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_live_rename() {
    RUNTIME_COUNTERS
        .live_renames
        .fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn runtime_counters_snapshot() -> Value {
    json!({
        "trace_post_ok": RUNTIME_COUNTERS.trace_post_ok.load(Ordering::Relaxed),
        "trace_post_fail": RUNTIME_COUNTERS.trace_post_fail.load(Ordering::Relaxed),
        "trace_edit_ok": RUNTIME_COUNTERS.trace_edit_ok.load(Ordering::Relaxed),
        "trace_edit_fail": RUNTIME_COUNTERS.trace_edit_fail.load(Ordering::Relaxed),
        "trace_delete_ok": RUNTIME_COUNTERS.trace_delete_ok.load(Ordering::Relaxed),
        "trace_delete_fail": RUNTIME_COUNTERS.trace_delete_fail.load(Ordering::Relaxed),
        "trace_stale_collapsed": RUNTIME_COUNTERS.trace_stale_collapsed.load(Ordering::Relaxed),
        "trace_orphan_recovered": RUNTIME_COUNTERS.trace_orphan_recovered.load(Ordering::Relaxed),
        "mirror_sent": RUNTIME_COUNTERS.mirror_sent.load(Ordering::Relaxed),
        "mirror_fail": RUNTIME_COUNTERS.mirror_fail.load(Ordering::Relaxed),
        "mirror_skipped": RUNTIME_COUNTERS.mirror_skipped.load(Ordering::Relaxed),
        "stdout_rotations": RUNTIME_COUNTERS.stdout_rotations.load(Ordering::Relaxed),
        "ingress_accepted": RUNTIME_COUNTERS.ingress_accepted.load(Ordering::Relaxed),
        "stt_ok": RUNTIME_COUNTERS.stt_ok.load(Ordering::Relaxed),
        "stt_retries": RUNTIME_COUNTERS.stt_retries.load(Ordering::Relaxed),
        "stt_429": RUNTIME_COUNTERS.stt_429.load(Ordering::Relaxed),
        "stt_fail_open": RUNTIME_COUNTERS.stt_fail_open.load(Ordering::Relaxed),
        "live_renames": RUNTIME_COUNTERS.live_renames.load(Ordering::Relaxed),
    })
}

type VerifiedModelsMap = (BTreeMap<String, String>, BTreeMap<String, String>);

fn global_verified_models() -> &'static Mutex<VerifiedModelsMap> {
    static GLOBAL_VERIFIED_MODELS: OnceLock<Mutex<VerifiedModelsMap>> = OnceLock::new();
    GLOBAL_VERIFIED_MODELS.get_or_init(|| Mutex::new((BTreeMap::new(), BTreeMap::new())))
}

pub(crate) fn record_global_lane_verified_model(lane_key: &str, model: &str) {
    let trimmed = model.trim();
    if trimmed.is_empty() {
        return;
    }
    if let Ok(mut g) = global_verified_models().lock() {
        g.0.insert(lane_key.to_owned(), trimmed.to_owned());
    }
}

pub(crate) fn record_global_clone_verified_model(clone_id: &str, model: &str) {
    let trimmed = model.trim();
    if trimmed.is_empty() {
        return;
    }
    if let Ok(mut g) = global_verified_models().lock() {
        g.1.insert(clone_id.to_owned(), trimmed.to_owned());
    }
}

pub(crate) struct BotTelemetry {
    online: AtomicBool,
    reconnects: AtomicU64,
    last_online_epoch: AtomicI64,
}

pub(crate) struct LaneTelemetry {
    queued: AtomicUsize,
    in_flight_count: AtomicUsize,
    in_flight_started_epoch: AtomicI64,
    turns_ok: AtomicU64,
    turns_err: AtomicU64,
    consecutive_err: AtomicU64,
    last_verified_model: Mutex<Option<String>>,
}

impl LaneTelemetry {
    pub(crate) fn is_in_flight(&self) -> bool {
        self.in_flight_count.load(Ordering::Acquire) > 0
    }

    pub(crate) fn in_flight_started_epoch(&self) -> Option<i64> {
        let ep = self.in_flight_started_epoch.load(Ordering::Acquire);
        (ep > 0).then_some(ep)
    }

    pub(crate) fn enter_in_flight(&self) -> LaneInFlightGuard<'_> {
        if self.in_flight_count.fetch_add(1, Ordering::AcqRel) == 0 {
            self.in_flight_started_epoch
                .store(now_epoch_secs(), Ordering::Release);
        }
        super::cockpit::notify_cockpit_dirty();
        LaneInFlightGuard(self)
    }

    pub(crate) fn consecutive_errors(&self) -> u64 {
        self.consecutive_err.load(Ordering::Acquire)
    }

    pub(crate) fn queued(&self) -> usize {
        self.queued.load(Ordering::Acquire)
    }
}

pub(crate) struct DaemonTelemetry {
    started_at: Instant,
    started_epoch: i64,
    uptime_offset_secs: AtomicU64,
    drain_latch: Mutex<()>,
    draining: AtomicBool,
    shutdown_requested: AtomicBool,
    shutdown_grace_secs: AtomicU64,
    resume_catchup_gen: AtomicU64,
    bots: BTreeMap<String, BotTelemetry>,
    pub(crate) lanes: BTreeMap<String, LaneTelemetry>,
    clone_verified_models: Mutex<BTreeMap<String, String>>,
}

impl DaemonTelemetry {
    pub(crate) fn new(daemon: &ValidatedDaemon) -> Self {
        let mut bots = BTreeMap::new();
        for bot in daemon.enabled_bots() {
            bots.insert(
                bot.actor_key.clone(),
                BotTelemetry {
                    online: AtomicBool::new(false),
                    reconnects: AtomicU64::new(0),
                    last_online_epoch: AtomicI64::new(0),
                },
            );
        }
        let mut lanes = BTreeMap::new();
        for route in &daemon.routes {
            lanes.insert(
                route.spec.lane_key.clone(),
                LaneTelemetry {
                    queued: AtomicUsize::new(0),
                    in_flight_count: AtomicUsize::new(0),
                    in_flight_started_epoch: AtomicI64::new(0),
                    turns_ok: AtomicU64::new(0),
                    turns_err: AtomicU64::new(0),
                    consecutive_err: AtomicU64::new(0),
                    last_verified_model: Mutex::new(None),
                },
            );
        }
        Self {
            started_at: Instant::now(),
            started_epoch: now_epoch_secs(),
            uptime_offset_secs: AtomicU64::new(0),
            drain_latch: Mutex::new(()),
            draining: AtomicBool::new(false),
            shutdown_requested: AtomicBool::new(false),
            shutdown_grace_secs: AtomicU64::new(12),
            resume_catchup_gen: AtomicU64::new(0),
            bots,
            lanes,
            clone_verified_models: Mutex::new(BTreeMap::new()),
        }
    }

    #[cfg(test)]
    pub(crate) fn record_lane_verified_model(&self, lane_key: &str, model: &str) {
        let trimmed = model.trim();
        if trimmed.is_empty() {
            return;
        }
        if let Some(l) = self.lanes.get(lane_key)
            && let Ok(mut g) = l.last_verified_model.lock()
        {
            *g = Some(trimmed.to_owned());
        }
    }

    #[cfg(test)]
    pub(crate) fn record_clone_verified_model(&self, clone_id: &str, model: &str) {
        let trimmed = model.trim();
        if trimmed.is_empty() {
            return;
        }
        if let Ok(mut g) = self.clone_verified_models.lock() {
            g.insert(clone_id.to_owned(), trimmed.to_owned());
        }
    }

    pub(crate) fn uptime_secs(&self) -> u64 {
        self.started_at
            .elapsed()
            .as_secs()
            .saturating_add(self.uptime_offset_secs.load(Ordering::Relaxed))
    }

    pub(crate) fn lock_drain_latch(&self) -> std::sync::MutexGuard<'_, ()> {
        self.drain_latch.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
    pub(crate) fn advance_uptime_for_test(&self, secs: u64) {
        self.uptime_offset_secs.fetch_add(secs, Ordering::Relaxed);
    }

    pub(crate) fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub(crate) fn set_draining(&self, draining: bool) {
        self.draining.store(draining, Ordering::Release);
    }

    pub(crate) fn request_shutdown(&self, grace_secs: u64) {
        self.shutdown_grace_secs
            .store(grace_secs.clamp(0, 60), Ordering::Release);
        self.draining.store(true, Ordering::Release);
        self.shutdown_requested.store(true, Ordering::Release);
    }

    pub(crate) fn is_shutdown_requested(&self) -> bool {
        self.shutdown_requested.load(Ordering::Acquire)
    }

    pub(crate) fn shutdown_grace_secs(&self) -> u64 {
        self.shutdown_grace_secs.load(Ordering::Acquire)
    }

    pub(crate) fn bump_resume_catchup(&self) {
        self.resume_catchup_gen.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn resume_catchup_gen(&self) -> u64 {
        self.resume_catchup_gen.load(Ordering::Acquire)
    }

    pub(crate) fn active_work_summary(
        &self,
        daemon: &ValidatedDaemon,
        clones: &super::clone::CloneRegistry,
        hub: Option<&DesktopHub>,
    ) -> (usize, Vec<String>, Vec<String>, Vec<String>) {
        let mut total_queued = 0usize;
        let mut in_flight_lanes = Vec::new();
        for route in &daemon.routes {
            if let Some(lt) = self.lanes.get(&route.spec.lane_key) {
                total_queued = total_queued.saturating_add(lt.queued.load(Ordering::Acquire));
                if lt.is_in_flight() {
                    in_flight_lanes.push(route.spec.lane_key.clone());
                }
            }
        }
        let in_flight_clones = clones.in_flight_ids();
        let desktop_in_flight: Vec<String> = hub
            .map(DesktopHub::bot_statuses)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|d| {
                (!d["in_flight"].is_null())
                    .then(|| d["bot"].as_str().map(str::to_owned))
                    .flatten()
            })
            .collect();
        (
            total_queued,
            in_flight_lanes,
            in_flight_clones,
            desktop_in_flight,
        )
    }

    pub(crate) fn has_active_work(
        &self,
        daemon: &ValidatedDaemon,
        clones: &super::clone::CloneRegistry,
        hub: Option<&DesktopHub>,
    ) -> bool {
        let (queued, lanes, clones_busy, desktop_busy) =
            self.active_work_summary(daemon, clones, hub);
        queued > 0 || !lanes.is_empty() || !clones_busy.is_empty() || !desktop_busy.is_empty()
    }

    pub(crate) fn set_bot_online(&self, actor_key: &str, online: bool) {
        if let Some(b) = self.bots.get(actor_key) {
            b.online.store(online, Ordering::Release);
            if online {
                b.last_online_epoch
                    .store(now_epoch_secs(), Ordering::Release);
            }
        }
    }

    pub(crate) fn bot_online_map(&self) -> BTreeMap<String, bool> {
        self.bots
            .iter()
            .map(|(k, b)| (k.clone(), b.online.load(Ordering::Acquire)))
            .collect()
    }

    pub(crate) fn inc_bot_reconnects(&self, actor_key: &str) {
        if let Some(b) = self.bots.get(actor_key) {
            b.reconnects.fetch_add(1, Ordering::AcqRel);
        }
    }

    pub(crate) fn inc_lane_queued(&self, lane_key: &str) {
        if let Some(l) = self.lanes.get(lane_key) {
            l.queued.fetch_add(1, Ordering::AcqRel);
        }
    }

    pub(crate) fn dec_lane_queued(&self, lane_key: &str) {
        if let Some(l) = self.lanes.get(lane_key) {
            atomic_saturating_dec(&l.queued);
        }
    }

    pub(crate) fn enter_queued(self: &Arc<Self>, lane_key: &str) -> LaneQueuedGuard {
        self.inc_lane_queued(lane_key);
        LaneQueuedGuard {
            telemetry: Arc::clone(self),
            lane_key: lane_key.to_owned(),
        }
    }

    pub(crate) fn record_turn_result(&self, lane_key: &str, ok: bool) {
        if let Some(l) = self.lanes.get(lane_key) {
            if ok {
                l.turns_ok.fetch_add(1, Ordering::AcqRel);
                l.consecutive_err.store(0, Ordering::Release);
            } else {
                l.turns_err.fetch_add(1, Ordering::AcqRel);
                l.consecutive_err.fetch_add(1, Ordering::AcqRel);
            }
        }
    }

    pub(crate) fn health_summary(&self, daemon: &ValidatedDaemon) -> (u64, bool, usize, usize) {
        let legacy_guard_ok = daemon.check_daemon_legacy_guard().is_ok();
        let mut bots_total = 0usize;
        let mut bots_online = 0usize;
        let mut all_live_bots_online = true;
        for bot in daemon.enabled_bots() {
            bots_total = bots_total.saturating_add(1);
            let has_live_route = daemon
                .routes
                .iter()
                .any(|r| r.spec.mode.is_live() && r.bot.actor_key == bot.actor_key);
            let online = self
                .bots
                .get(&bot.actor_key)
                .is_some_and(|b| b.online.load(Ordering::Acquire));
            if online {
                bots_online = bots_online.saturating_add(1);
            }
            if has_live_route && !online {
                all_live_bots_online = false;
            }
        }
        (
            self.started_at.elapsed().as_secs(),
            legacy_guard_ok && all_live_bots_online,
            bots_online,
            bots_total,
        )
    }

    pub(crate) fn snapshot(
        &self,
        daemon: &ValidatedDaemon,
        hub: Option<&DesktopHub>,
        socket_path: &Path,
    ) -> Value {
        self.snapshot_with_clones(daemon, hub, &[], socket_path)
    }

    pub(crate) fn snapshot_with_clones(
        &self,
        daemon: &ValidatedDaemon,
        hub: Option<&DesktopHub>,
        in_flight_clones: &[String],
        socket_path: &Path,
    ) -> Value {
        let legacy_guard_ok = daemon.check_daemon_legacy_guard().is_ok();
        let desktop = hub.map(DesktopHub::bot_statuses).unwrap_or_default();
        let mut all_live_bots_online = true;
        let mut bots_json = Vec::new();
        for bot in daemon.enabled_bots() {
            let has_live_route = daemon
                .routes
                .iter()
                .any(|r| r.spec.mode.is_live() && r.bot.actor_key == bot.actor_key);
            let bt = self.bots.get(&bot.actor_key);
            let online = bt.is_some_and(|b| b.online.load(Ordering::Acquire));
            let reconnects = bt
                .map(|b| b.reconnects.load(Ordering::Acquire))
                .unwrap_or(0);
            let last_online_epoch = bt
                .map(|b| b.last_online_epoch.load(Ordering::Acquire))
                .unwrap_or(0);
            if has_live_route && !online {
                all_live_bots_online = false;
            }
            bots_json.push(json!({
                "actor_key": bot.actor_key,
                "bot_id": bot.bot.get(),
                "has_live_route": has_live_route,
                "online": online,
                "reconnects": reconnects,
                "last_online_epoch": last_online_epoch,
            }));
        }
        let (global_lanes, global_clones) = global_verified_models()
            .lock()
            .map(|g| (g.0.clone(), g.1.clone()))
            .unwrap_or_default();
        let mut verified_clone_models = global_clones;
        if let Ok(local_clones) = self.clone_verified_models.lock() {
            for (k, v) in local_clones.iter() {
                verified_clone_models.insert(k.clone(), v.clone());
            }
        }
        let mut total_queued = 0usize;
        let mut in_flight_lanes = Vec::new();
        let mut lanes_json = Vec::new();
        for route in &daemon.routes {
            let lt = self.lanes.get(&route.spec.lane_key);
            let queued = lt.map(|l| l.queued.load(Ordering::Acquire)).unwrap_or(0);
            let in_flight = lt.is_some_and(LaneTelemetry::is_in_flight);
            let turns_ok = lt.map(|l| l.turns_ok.load(Ordering::Acquire)).unwrap_or(0);
            let turns_err = lt.map(|l| l.turns_err.load(Ordering::Acquire)).unwrap_or(0);
            let consecutive_err = lt.map(LaneTelemetry::consecutive_errors).unwrap_or(0);
            let last_verified_model = lt
                .and_then(|l| l.last_verified_model.lock().ok().and_then(|g| g.clone()))
                .or_else(|| global_lanes.get(&route.spec.lane_key).cloned());
            total_queued = total_queued.saturating_add(queued);
            if in_flight {
                in_flight_lanes.push(route.spec.lane_key.clone());
            }
            let (surface_kind, require_mention) = match &route.spec.surface {
                RouteSurfaceSpec::PrivateSolo => ("private_solo", false),
                RouteSurfaceSpec::PrivateCollab { .. } => ("private_collab", false),
                RouteSurfaceSpec::SharedLocked {
                    require_mention, ..
                } => ("shared_locked", *require_mention),
            };
            let (runtime_kind, sandbox) = match &route.spec.runtime {
                DaemonRuntimeSpec::Agy { sandbox, .. } => ("agy", *sandbox),
                DaemonRuntimeSpec::Codex { .. } => ("codex", false),
                DaemonRuntimeSpec::DesktopPull { .. } => ("desktop_pull", false),
            };
            let mode = match route.spec.mode {
                LaneMode::Active => "active",
                LaneMode::Shadow => "shadow",
                LaneMode::Disabled => "disabled",
            };
            lanes_json.push(json!({
                "lane_key": route.spec.lane_key,
                "bot": route.bot.actor_key,
                "channel": route.spec.channel.get(),
                "surface": surface_kind,
                "require_mention": require_mention,
                "runtime": runtime_kind,
                "sandbox": sandbox,
                "mode": mode,
                "queued": queued,
                "in_flight": in_flight,
                "turns_ok": turns_ok,
                "turns_err": turns_err,
                "consecutive_err": consecutive_err,
                "last_verified_model": last_verified_model,
            }));
        }
        let desktop_in_flight = desktop.iter().any(|d| !d["in_flight"].is_null());
        let desktop_busy = desktop
            .iter()
            .any(|d| d["pending"].as_u64().unwrap_or(0) > 0 || !d["in_flight"].is_null());
        let any_in_flight =
            !in_flight_lanes.is_empty() || !in_flight_clones.is_empty() || desktop_in_flight;
        let idle = total_queued == 0 && !any_in_flight && !desktop_busy;
        let healthy = legacy_guard_ok && all_live_bots_online;
        let trusted_admin_bots = daemon.config.trusted_admin_bot_strings();
        let trusted_delegates = daemon.config.trusted_delegate_audit_json();
        let mut out = json!({
            "ok": true,
            "pid": std::process::id(),
            "started_epoch": self.started_epoch,
            "uptime_secs": self.uptime_secs(),
            "healthy": healthy,
            "idle": idle,
            "draining": self.is_draining(),
            "any_in_flight": any_in_flight,
            "in_flight_lanes": in_flight_lanes,
            "in_flight_clones": in_flight_clones,
            "verified_clone_models": verified_clone_models,
            "legacy_guard_ok": legacy_guard_ok,
            "trusted_admin_bot_count": trusted_admin_bots.len(),
            "trusted_admin_bots": trusted_admin_bots,
            "trusted_delegate_count": trusted_delegates.len(),
            "trusted_delegates": trusted_delegates,
            "media": daemon.media_audit_json(),
            "ingress": daemon.ingress_audit_json(),
            "socket": socket_path.to_string_lossy(),
            "bots": bots_json,
            "lanes": lanes_json,
            "desktop": desktop,
            "disk_free_bytes": crate::platform::fs::disk_free_bytes(&daemon.config.state_dir),
            "runtime_stats": runtime_counters_snapshot(),
        });
        if let Some(h) = hub
            && let Some(obj) = out.as_object_mut()
        {
            obj.insert("sidecar".to_owned(), h.sidecar_status_json());
        }
        out
    }
}

pub(crate) struct LaneQueuedGuard {
    telemetry: Arc<DaemonTelemetry>,
    lane_key: String,
}

impl Drop for LaneQueuedGuard {
    fn drop(&mut self) {
        self.telemetry.dec_lane_queued(&self.lane_key);
        notify_work_idle_changed();
    }
}

fn atomic_saturating_dec(atom: &AtomicUsize) -> usize {
    let mut cur = atom.load(Ordering::Acquire);
    loop {
        let target = cur.saturating_sub(1);
        match atom.compare_exchange_weak(cur, target, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return target,
            Err(next) => cur = next,
        }
    }
}

pub(crate) struct LaneInFlightGuard<'a>(pub(crate) &'a LaneTelemetry);

impl Drop for LaneInFlightGuard<'_> {
    fn drop(&mut self) {
        if atomic_saturating_dec(&self.0.in_flight_count) == 0 {
            self.0.in_flight_started_epoch.store(0, Ordering::Release);
            notify_work_idle_changed();
        }
        super::cockpit::notify_cockpit_dirty();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::DaemonConfig;
    use std::fs;

    #[test]
    fn concurrent_in_flight_guards_keep_lane_busy_until_all_release() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-telemetry-refcount-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "lead", "bot": 20, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "lead-solo",
                "channel": 200,
                "bot_actor": "lead",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let tel = DaemonTelemetry::new(&daemon);
        let lane = &tel.lanes["lead-solo"];
        let sock = dir.join("d.sock");

        assert!(!lane.is_in_flight());
        assert_eq!(
            tel.snapshot(&daemon, None, &sock)["lanes"][0]["in_flight"],
            false
        );
        assert_eq!(tel.snapshot(&daemon, None, &sock)["idle"], true);

        let g1 = lane.enter_in_flight();
        assert!(lane.is_in_flight());
        let g2 = lane.enter_in_flight();
        assert!(lane.is_in_flight());
        assert_eq!(
            tel.snapshot(&daemon, None, &sock)["lanes"][0]["in_flight"],
            true
        );
        assert_eq!(tel.snapshot(&daemon, None, &sock)["idle"], false);

        drop(g1);
        assert!(lane.is_in_flight());
        assert_eq!(
            tel.snapshot(&daemon, None, &sock)["lanes"][0]["in_flight"],
            true
        );
        assert_eq!(tel.snapshot(&daemon, None, &sock)["idle"], false);

        drop(g2);
        assert!(!lane.is_in_flight());
        assert_eq!(
            tel.snapshot(&daemon, None, &sock)["lanes"][0]["in_flight"],
            false
        );
        assert_eq!(tel.snapshot(&daemon, None, &sock)["idle"], true);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_with_clones_tracks_any_in_flight_lanes_and_clones() {
        let dir =
            std::env::temp_dir().join(format!("batonbird-telemetry-clones-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "lead", "bot": 20, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "lead-solo",
                "channel": 200,
                "bot_actor": "lead",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let tel = DaemonTelemetry::new(&daemon);
        let sock = dir.join("d.sock");

        // All clear.
        let s0 = tel.snapshot_with_clones(&daemon, None, &[], &sock);
        assert_eq!(s0["idle"], true);
        assert_eq!(s0["any_in_flight"], false);
        assert_eq!(s0["in_flight_lanes"], json!([]));
        assert_eq!(s0["in_flight_clones"], json!([]));
        assert_eq!(s0["trusted_admin_bot_count"], 0);
        assert_eq!(s0["trusted_admin_bots"], json!([]));
        assert_eq!(s0["trusted_delegate_count"], 0);
        assert_eq!(s0["trusted_delegates"], json!([]));
        assert_eq!(s0["media"]["audio"]["enabled"], false);
        assert_eq!(s0["media"]["audio"]["echo_transcript"], "reply_subtext");

        // Only clone in flight -> idle=false, any_in_flight=true.
        let clones = vec!["clone-1".to_owned()];
        let s1 = tel.snapshot_with_clones(&daemon, None, &clones, &sock);
        assert_eq!(s1["idle"], false);
        assert_eq!(s1["any_in_flight"], true);
        assert_eq!(s1["in_flight_lanes"], json!([]));
        assert_eq!(s1["in_flight_clones"], json!(["clone-1"]));

        // Lane also in flight.
        let g = tel.lanes["lead-solo"].enter_in_flight();
        let s2 = tel.snapshot_with_clones(&daemon, None, &clones, &sock);
        assert_eq!(s2["idle"], false);
        assert_eq!(s2["any_in_flight"], true);
        assert_eq!(s2["in_flight_lanes"], json!(["lead-solo"]));
        assert_eq!(s2["in_flight_clones"], json!(["clone-1"]));

        drop(g);
        let s3 = tel.snapshot_with_clones(&daemon, None, &[], &sock);
        assert_eq!(s3["idle"], true);
        assert_eq!(s3["any_in_flight"], false);
        assert_eq!(s3["in_flight_lanes"], json!([]));
        assert_eq!(s3["in_flight_clones"], json!([]));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn runtime_counters_snapshot_increments_cleanly() {
        let before = runtime_counters_snapshot();
        record_trace_post(true);
        record_trace_post(false);
        record_trace_edit(true);
        record_trace_edit(false);
        record_trace_delete(true);
        record_trace_delete(false);
        record_trace_stale_collapsed();
        record_trace_orphan_recovered();
        record_mirror_sent();
        record_mirror_fail();
        record_mirror_skipped();
        record_stdout_rotation();
        record_ingress_accepted();
        record_stt_ok();
        record_stt_retry();
        record_stt_429();
        record_stt_fail_open();
        record_live_rename();
        let after = runtime_counters_snapshot();
        for key in [
            "trace_post_ok",
            "trace_post_fail",
            "trace_edit_ok",
            "trace_edit_fail",
            "trace_delete_ok",
            "trace_delete_fail",
            "trace_stale_collapsed",
            "trace_orphan_recovered",
            "mirror_sent",
            "mirror_fail",
            "mirror_skipped",
            "stdout_rotations",
            "ingress_accepted",
            "stt_ok",
            "stt_retries",
            "stt_429",
            "stt_fail_open",
            "live_renames",
        ] {
            let b = before[key].as_u64().unwrap();
            let a = after[key].as_u64().unwrap();
            assert!(a > b, "counter {key} did not increment: {b} -> {a}");
        }
    }

    #[test]
    fn snapshot_with_clones_exposes_verified_lane_and_clone_models() {
        let dir =
            std::env::temp_dir().join(format!("batonbird-telemetry-models-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "lead", "bot": 20, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "lead-model-test",
                "channel": 200,
                "bot_actor": "lead",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let tel = DaemonTelemetry::new(&daemon);
        tel.record_lane_verified_model("lead-model-test", "gemini-4-neon-high");
        tel.record_clone_verified_model("clone-test-1", "gpt-6.3-astra");
        let snap = tel.snapshot_with_clones(&daemon, None, &[], &dir.join("d.sock"));
        assert_eq!(
            snap["lanes"][0]["last_verified_model"],
            json!("gemini-4-neon-high")
        );
        assert_eq!(
            snap["verified_clone_models"]["clone-test-1"],
            json!("gpt-6.3-astra")
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
