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
    sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    time::Instant,
};

pub(crate) struct BotTelemetry {
    online: AtomicBool,
    reconnects: AtomicU64,
    last_online_epoch: AtomicI64,
}

pub(crate) struct LaneTelemetry {
    queued: AtomicUsize,
    pub(crate) in_flight: AtomicBool,
    turns_ok: AtomicU64,
    turns_err: AtomicU64,
    consecutive_err: AtomicU64,
}

impl LaneTelemetry {
    pub(crate) fn consecutive_errors(&self) -> u64 {
        self.consecutive_err.load(Ordering::Acquire)
    }
}

pub(crate) struct DaemonTelemetry {
    started_at: Instant,
    started_epoch: i64,
    bots: BTreeMap<String, BotTelemetry>,
    pub(crate) lanes: BTreeMap<String, LaneTelemetry>,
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
                    in_flight: AtomicBool::new(false),
                    turns_ok: AtomicU64::new(0),
                    turns_err: AtomicU64::new(0),
                    consecutive_err: AtomicU64::new(0),
                },
            );
        }
        Self {
            started_at: Instant::now(),
            started_epoch: now_epoch_secs(),
            bots,
            lanes,
        }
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
            let _ = l
                .queued
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    Some(n.saturating_sub(1))
                });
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

    pub(crate) fn snapshot(
        &self,
        daemon: &ValidatedDaemon,
        hub: Option<&DesktopHub>,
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
        let mut total_queued = 0usize;
        let mut any_in_flight = false;
        let mut lanes_json = Vec::new();
        for route in &daemon.routes {
            let lt = self.lanes.get(&route.spec.lane_key);
            let queued = lt.map(|l| l.queued.load(Ordering::Acquire)).unwrap_or(0);
            let in_flight = lt.is_some_and(|l| l.in_flight.load(Ordering::Acquire));
            let turns_ok = lt.map(|l| l.turns_ok.load(Ordering::Acquire)).unwrap_or(0);
            let turns_err = lt.map(|l| l.turns_err.load(Ordering::Acquire)).unwrap_or(0);
            let consecutive_err = lt.map(LaneTelemetry::consecutive_errors).unwrap_or(0);
            total_queued = total_queued.saturating_add(queued);
            if in_flight {
                any_in_flight = true;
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
            }));
        }
        let desktop_busy = desktop
            .iter()
            .any(|d| d["pending"].as_u64().unwrap_or(0) > 0 || !d["in_flight"].is_null());
        let idle = total_queued == 0 && !any_in_flight && !desktop_busy;
        let healthy = legacy_guard_ok && all_live_bots_online;
        json!({
            "ok": true,
            "pid": std::process::id(),
            "started_epoch": self.started_epoch,
            "uptime_secs": self.started_at.elapsed().as_secs(),
            "healthy": healthy,
            "idle": idle,
            "legacy_guard_ok": legacy_guard_ok,
            "socket": socket_path.to_string_lossy(),
            "bots": bots_json,
            "lanes": lanes_json,
            "desktop": desktop,
        })
    }
}

pub(crate) struct LaneInFlightGuard<'a>(pub(crate) &'a LaneTelemetry);

impl Drop for LaneInFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.in_flight.store(false, Ordering::Release);
    }
}
