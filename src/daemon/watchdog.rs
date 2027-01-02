//! Lightweight background watchdog with clear alert ownership:
//! - Infrastructure / runtime faults (desktop waiter offline >3m, headless
//!   consecutive failures >=2) -> `#🐦·接力鸟` (`batonbird` solo channel).
//! - Strategy / quota alerts (pool redline <=15%, reset recovery >=95%) -> primary desktop solo channel.
use super::{
    quota::{QuotaPool, QuotaSnapshot, QuotaStore},
    telemetry::DaemonTelemetry,
};
use crate::{
    daemon_config::{DaemonRuntimeSpec, RouteSurfaceSpec, ValidatedDaemon},
    desktop_pull::DesktopHub,
    discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
    i18n,
    lane_runtime::resolve_tmpdir,
    live_trace::now_epoch_secs,
    preview::DiscordPreview,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    num::NonZeroU64 as Id,
    path::Path,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const WATCHDOG_INTERVAL: Duration = Duration::from_secs(60);
const QUOTA_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(300);
const TMP_CLEANUP_INTERVAL: Duration = Duration::from_secs(600);
const TMP_STALE_AGE: Duration = Duration::from_secs(600);
const STDOUT_ROTATE_MAX_BYTES: u64 = 16 * 1024 * 1024;
const STARTUP_GRACE_SECS: u64 = 90;
const DESKTOP_OFFLINE_ALERT_SECS: i64 = 180;
const REMOTE_ALERT_SECS: i64 = 180;
const SAME_OWNER_OFFLINE_ALERT_SECS: i64 = 300;
const DESKTOP_TRANSCRIPT_ACTIVE_WINDOW: Duration = Duration::from_secs(240);
const HEADLESS_CONSECUTIVE_FAIL_THRESHOLD: u64 = 2;
const QUOTA_REDLINE_PCT: u8 = 15;
const QUOTA_RECOVERED_PCT: u8 = 95;

pub(crate) struct WatchdogContext {
    pub(crate) daemon: Arc<ValidatedDaemon>,
    pub(crate) hub: Option<Arc<DesktopHub>>,
    pub(crate) telemetry: Arc<DaemonTelemetry>,
    pub(crate) quota_store: Arc<QuotaStore>,
    pub(crate) overrides: Option<Arc<super::overrides::RuntimeOverridesStore>>,
    pub(crate) federation: Option<Arc<super::federation::FederationManager>>,
    pub(crate) clients: BTreeMap<String, Arc<DiscordPreview>>,
    pub(crate) stopping: Arc<AtomicBool>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct OperationalHealthMetrics {
    pub(crate) desktop_waiters_online: usize,
    pub(crate) desktop_waiters_total: usize,
    pub(crate) offline_waiters: Vec<String>,
    pub(crate) api_retry_waiters: Vec<String>,
    pub(crate) degraded_lanes: Vec<String>,
    pub(crate) active_routes: usize,
    pub(crate) active_clones: usize,
    pub(crate) active_count: usize,
    pub(crate) pending_ask_count: usize,
    pub(crate) active_actors: Vec<String>,
}

pub(crate) fn collect_operational_health_with_work(
    daemon: &ValidatedDaemon,
    hub: Option<&DesktopHub>,
    telemetry: &DaemonTelemetry,
    clones: Option<&super::clone::CloneRegistry>,
    ask_store: Option<&super::ask::AskStore>,
    trace_registry: Option<&super::trace_observer::ActiveTraceRegistry>,
) -> OperationalHealthMetrics {
    let mut out = OperationalHealthMetrics::default();
    let mut active_route_set: BTreeSet<String> = BTreeSet::new();
    let mut active_clone_set: BTreeSet<String> = BTreeSet::new();
    if let Some(hub) = hub {
        for st in hub.bot_statuses() {
            let Some(bot) = st["bot"].as_str() else {
                continue;
            };
            let has_in_flight = !st["in_flight"].is_null();
            let active_trace = st["active_trace"].as_bool().unwrap_or(false);
            let run_running = st["run_state"].as_str() == Some("RUN_STATE_RUNNING");
            if !daemon.bots.contains_key(bot) {
                if (has_in_flight || active_trace || run_running)
                    && let Some(clones) = clones
                {
                    for rec in clones.find_active_by_desktop_actor(bot) {
                        active_clone_set.insert(rec.clone_id);
                    }
                }
                continue;
            }
            out.desktop_waiters_total = out.desktop_waiters_total.saturating_add(1);
            let online = st["waiter_online"].as_bool().unwrap_or(false);
            if has_in_flight || active_trace || run_running {
                active_route_set.insert(bot.to_owned());
            }
            let transcript = resolve_bot_transcript_path(daemon, None, bot);
            if is_desktop_bot_effectively_active(
                online,
                has_in_flight || run_running,
                active_trace,
                transcript.as_deref(),
                DESKTOP_TRANSCRIPT_ACTIVE_WINDOW,
            ) {
                out.desktop_waiters_online = out.desktop_waiters_online.saturating_add(1);
            } else {
                if transcript.as_deref().is_some_and(|p| {
                    crate::desktop_pull::transcript_tail_has_error_loop(
                        p,
                        crate::desktop_pull::CONSECUTIVE_ERROR_THRESHOLD,
                    )
                }) {
                    out.api_retry_waiters.push(bot.to_owned());
                }
                out.offline_waiters.push(bot.to_owned());
            }
        }
    }
    for (lane_key, lt) in &telemetry.lanes {
        if lt.is_in_flight() {
            active_route_set.insert(lane_key.clone());
        }
        if lt.consecutive_errors() >= HEADLESS_CONSECUTIVE_FAIL_THRESHOLD {
            out.degraded_lanes.push(lane_key.clone());
        }
    }
    if let Some(clones) = clones {
        for cid in clones.in_flight_ids() {
            active_clone_set.insert(cid);
        }
    }
    if let Some(reg) = trace_registry {
        for entry in reg.list() {
            let matched_clone = clones.and_then(|c| {
                c.find_by_thread_id(entry.channel_id)
                    .or_else(|| c.get(&entry.actor_key))
                    .or_else(|| {
                        c.find_active_by_desktop_actor(&entry.actor_key)
                            .into_iter()
                            .next()
                    })
            });
            if let Some(rec) = matched_clone {
                active_clone_set.insert(rec.clone_id);
            } else if !entry.actor_key.trim().is_empty() {
                active_route_set.insert(entry.actor_key);
            }
        }
    }
    out.active_routes = active_route_set.len();
    out.active_clones = active_clone_set.len();
    out.active_count = out.active_routes.saturating_add(out.active_clones);
    out.active_actors = active_route_set
        .into_iter()
        .chain(active_clone_set)
        .take(16)
        .collect();
    if let Some(asks) = ask_store {
        out.pending_ask_count = asks.list_pending(Instant::now()).len();
    }
    out
}

type AlertTarget<'a> = (&'a Arc<DiscordPreview>, Id);

pub(crate) fn resolve_alert_targets<'a>(
    daemon: &ValidatedDaemon,
    clients: &'a BTreeMap<String, Arc<DiscordPreview>>,
) -> (Option<AlertTarget<'a>>, Option<AlertTarget<'a>>) {
    if !daemon.config.watchdog.notify_discord {
        return (None, None);
    }
    let infra_target = if let Some(ref actor) = daemon.config.watchdog.infra_actor {
        find_solo_target(daemon, clients, actor.trim())
    } else {
        find_solo_target(daemon, clients, "batonbird")
            .or_else(|| first_live_solo_target(daemon, clients, false))
    };
    let strategy_target = if let Some(ref actor) = daemon.config.watchdog.strategy_actor {
        find_solo_target(daemon, clients, actor.trim())
    } else {
        first_live_solo_target(daemon, clients, true).or(infra_target)
    };
    (infra_target, strategy_target)
}

#[derive(Default)]
struct RemoteHealthTracker {
    down_since: BTreeMap<String, i64>,
    alerted_down: BTreeSet<String>,
    waiter_offline_since: BTreeMap<String, i64>,
    alerted_waiter_offline: BTreeSet<String>,
    degraded_since: BTreeMap<String, i64>,
    alerted_degraded: BTreeSet<String>,
}

impl RemoteHealthTracker {
    fn evaluate(
        &mut self,
        probed: &[serde_json::Value],
        now: i64,
        locale: i18n::Locale,
    ) -> Vec<String> {
        let mut alerts = Vec::new();
        for node in probed {
            let Some(node_id) = node["node_id"].as_str() else {
                continue;
            };
            let reachable = node["reachable"] == true;
            let healthy = node["healthy"] == true;
            if !reachable || !healthy {
                self.waiter_offline_since.remove(node_id);
                self.alerted_waiter_offline.remove(node_id);
                self.degraded_since.remove(node_id);
                self.alerted_degraded.remove(node_id);
                let first_seen = *self.down_since.entry(node_id.to_owned()).or_insert(now);
                let threshold_secs = if node["trust_tier"].as_str() == Some("same_owner") {
                    SAME_OWNER_OFFLINE_ALERT_SECS
                } else {
                    REMOTE_ALERT_SECS
                };
                if now - first_seen >= threshold_secs && !self.alerted_down.contains(node_id) {
                    self.alerted_down.insert(node_id.to_owned());
                    let mins = ((now - first_seen) / 60).max(1);
                    let detail = if !reachable {
                        node["error"].as_str().unwrap_or("unreachable").to_owned()
                    } else {
                        let online = node["bots_online"].as_u64().unwrap_or(0);
                        let total = node["bots_total"].as_u64().unwrap_or(0);
                        format!("bots={online}/{total}")
                    };
                    alerts.push(i18n::watchdog_remote_node_down(
                        locale, node_id, &detail, mins,
                    ));
                }
                continue;
            }

            self.down_since.remove(node_id);
            if self.alerted_down.remove(node_id) {
                alerts.push(i18n::watchdog_remote_node_recovered(locale, node_id));
            }

            let offline_waiters: Vec<&str> = node["offline_waiters"]
                .as_array()
                .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
                .unwrap_or_default();
            if offline_waiters.is_empty() {
                self.waiter_offline_since.remove(node_id);
                if self.alerted_waiter_offline.remove(node_id) {
                    alerts.push(i18n::watchdog_remote_desktop_recovered(locale, node_id));
                }
            } else {
                let first_seen = *self
                    .waiter_offline_since
                    .entry(node_id.to_owned())
                    .or_insert(now);
                if now - first_seen >= REMOTE_ALERT_SECS
                    && !self.alerted_waiter_offline.contains(node_id)
                {
                    self.alerted_waiter_offline.insert(node_id.to_owned());
                    let mins = ((now - first_seen) / 60).max(1);
                    let api_retry_set: BTreeSet<&str> = node["api_retry_waiters"]
                        .as_array()
                        .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
                        .unwrap_or_default();
                    let has_retry_overlap =
                        offline_waiters.iter().any(|w| api_retry_set.contains(w));
                    if has_retry_overlap {
                        let details: Vec<String> = offline_waiters
                            .iter()
                            .map(|w| {
                                if api_retry_set.contains(w) {
                                    match locale {
                                        i18n::Locale::En => format!(
                                            "`{w}` (API retry loop — compact/rotate context)"
                                        ),
                                        i18n::Locale::ZhCn => format!(
                                            "`{w}`（云端 API 连续重试，建议压缩/轮转上下文）"
                                        ),
                                    }
                                } else {
                                    match locale {
                                        i18n::Locale::En => format!("`{w}` (listener detached)"),
                                        i18n::Locale::ZhCn => format!("`{w}`（监听未挂载）"),
                                    }
                                }
                            })
                            .collect();
                        let sep = locale.pick(", ", "；");
                        alerts.push(i18n::watchdog_remote_desktop_offline_detailed(
                            locale,
                            node_id,
                            &details.join(sep),
                            mins,
                        ));
                    } else {
                        alerts.push(i18n::watchdog_remote_desktop_offline(
                            locale,
                            node_id,
                            &offline_waiters.join(", "),
                            mins,
                        ));
                    }
                }
            }

            let degraded_lanes: Vec<&str> = node["degraded_lanes"]
                .as_array()
                .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
                .unwrap_or_default();
            if degraded_lanes.is_empty() {
                self.degraded_since.remove(node_id);
                if self.alerted_degraded.remove(node_id) {
                    alerts.push(i18n::watchdog_remote_lanes_recovered(locale, node_id));
                }
            } else {
                let first_seen = *self.degraded_since.entry(node_id.to_owned()).or_insert(now);
                if now - first_seen >= REMOTE_ALERT_SECS && !self.alerted_degraded.contains(node_id)
                {
                    self.alerted_degraded.insert(node_id.to_owned());
                    let mins = ((now - first_seen) / 60).max(1);
                    alerts.push(i18n::watchdog_remote_lanes_degraded(
                        locale,
                        node_id,
                        &degraded_lanes.join(", "),
                        mins,
                    ));
                }
            }
        }
        alerts
    }
}

fn first_live_solo_target<'a>(
    daemon: &ValidatedDaemon,
    clients: &'a BTreeMap<String, Arc<DiscordPreview>>,
    prefer_desktop: bool,
) -> Option<(&'a Arc<DiscordPreview>, Id)> {
    daemon.routes.iter().find_map(|r| {
        if !r.spec.mode.is_live() || !matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo) {
            return None;
        }
        if prefer_desktop && !matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
            return None;
        }
        let api = clients.get(&r.bot.actor_key)?;
        Some((api, r.spec.channel))
    })
}

fn find_solo_target<'a>(
    daemon: &ValidatedDaemon,
    clients: &'a BTreeMap<String, Arc<DiscordPreview>>,
    actor_key: &str,
) -> Option<(&'a Arc<DiscordPreview>, Id)> {
    let ch = daemon.routes.iter().find_map(|r| {
        (r.spec.mode.is_live()
            && r.bot.actor_key == actor_key
            && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo))
        .then_some(r.spec.channel)
    })?;
    let api = clients.get(actor_key)?;
    Some((api, ch))
}

fn send_silent_alert(api: &DiscordPreview, channel: Id, text: &str) {
    let _ = api.send_standalone_segment(channel, text, FLAG_SUPPRESS_NOTIFICATIONS, None, &[]);
}

fn pool_min_remaining(snap: &QuotaSnapshot, pool: QuotaPool) -> Option<u8> {
    match pool {
        QuotaPool::Gemini => match (&snap.agy_gemini_5h, &snap.agy_gemini_weekly) {
            (Some(a), Some(b)) => Some(a.remaining_pct.min(b.remaining_pct)),
            (Some(a), None) | (None, Some(a)) => Some(a.remaining_pct),
            (None, None) => None,
        },
        QuotaPool::Claude => match (&snap.agy_claude_5h, &snap.agy_claude_weekly) {
            (Some(a), Some(b)) => Some(a.remaining_pct.min(b.remaining_pct)),
            (Some(a), None) | (None, Some(a)) => Some(a.remaining_pct),
            (None, None) => None,
        },
        QuotaPool::Codex => {
            if snap.codex_stale {
                return None;
            }
            match (&snap.codex_primary, &snap.codex_secondary) {
                (Some(a), Some(b)) => Some(a.remaining_pct.min(b.remaining_pct)),
                (Some(a), None) | (None, Some(a)) => Some(a.remaining_pct),
                (None, None) => None,
            }
        }
        QuotaPool::Grok => {
            if snap.grok_stale {
                return None;
            }
            snap.grok_weekly.as_ref().map(|b| b.remaining_pct)
        }
    }
}

fn pool_name(pool: QuotaPool) -> &'static str {
    match pool {
        QuotaPool::Gemini => "Gemini（AGY）",
        QuotaPool::Claude => "Claude & GPT（AGY）",
        QuotaPool::Codex => "Codex",
        QuotaPool::Grok => "Grok",
    }
}

fn resolve_bot_transcript_path(
    daemon: &ValidatedDaemon,
    overrides: Option<&super::overrides::RuntimeOverridesStore>,
    bot: &str,
) -> Option<PathBuf> {
    daemon.routes.iter().find_map(|r| {
        if r.spec.mode.is_live()
            && r.bot.actor_key == bot
            && matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
        {
            let ov = overrides.and_then(|s| s.get(&r.spec.lane_key));
            super::overrides::effective_route_desktop_transcript_path(r, ov.as_ref())
        } else {
            None
        }
    })
}

pub(crate) fn is_desktop_bot_effectively_active(
    waiter_online: bool,
    has_in_flight: bool,
    active_trace: bool,
    transcript_path: Option<&Path>,
    active_window: Duration,
) -> bool {
    waiter_online
        || has_in_flight
        || active_trace
        || crate::desktop_pull::is_transcript_recently_active(transcript_path, active_window)
}

/// Remove only stale, empty `.tmp*` or `batonbird-desktop-ipc-timeout-*` directories.
/// Never touches symlinks, non-empty directories, or unrelated paths.
pub(crate) fn cleanup_stale_tmp_dirs(tmp_dir: &Path, max_age: Duration) -> usize {
    let Ok(entries) = fs::read_dir(tmp_dir) else {
        return 0;
    };
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with(".tmp") && !name.starts_with("batonbird-desktop-ipc-timeout-") {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        let stale = meta
            .modified()
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age >= max_age);
        if !stale {
            continue;
        }
        let is_empty = fs::read_dir(&path)
            .ok()
            .is_some_and(|mut it| it.next().is_none());
        if is_empty && fs::remove_dir(&path).is_ok() {
            removed += 1;
        }
    }
    removed
}

fn cleanup_daemon_tmpdirs(state_dir: &Path) -> usize {
    let mut dirs = vec![resolve_tmpdir(Some(state_dir))];
    let fallback = resolve_tmpdir(None);
    if !dirs.contains(&fallback) {
        dirs.push(fallback);
    }
    dirs.iter()
        .map(|d| cleanup_stale_tmp_dirs(d, TMP_STALE_AGE))
        .sum()
}

fn maybe_rotate_stdout_log(max_bytes: u64) {
    if let Some(prev_bytes) = crate::platform::log_rotate::maybe_rotate_stdout_log(max_bytes) {
        super::telemetry::record_stdout_rotation();
        let _ = super::emit(serde_json::json!({
            "stdout_log_rotated": true,
            "prev_bytes": prev_bytes,
        }));
    }
}

pub(crate) fn spawn_watchdog(ctx: WatchdogContext) -> Option<JoinHandle<()>> {
    thread::Builder::new()
        .name("daemon-watchdog".to_owned())
        .spawn(move || run_watchdog_loop(ctx))
        .ok()
}

fn run_watchdog_loop(ctx: WatchdogContext) {
    let started_at = Instant::now();
    let mut offline_since: BTreeMap<String, i64> = BTreeMap::new();
    let mut alerted_offline: BTreeSet<String> = BTreeSet::new();
    let mut alerted_fail_lanes: BTreeSet<String> = BTreeSet::new();
    let mut redline_pools: BTreeSet<&'static str> = BTreeSet::new();
    let mut remote_tracker = RemoteHealthTracker::default();
    let mut last_quota_keepalive: Option<Instant> = None;
    let _ = cleanup_daemon_tmpdirs(&ctx.daemon.config.state_dir);
    let _ = super::ingress::dispatch::cleanup_stale_ingress_tmp(
        &ctx.daemon.config.state_dir,
        Duration::from_secs(3600),
    );
    maybe_rotate_stdout_log(STDOUT_ROTATE_MAX_BYTES);
    let mut last_tmp_cleanup = Instant::now();

    while !ctx.stopping.load(Ordering::Acquire) {
        let deadline = Instant::now() + WATCHDOG_INTERVAL;
        while !ctx.stopping.load(Ordering::Acquire) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(250));
        }
        if ctx.stopping.load(Ordering::Acquire) {
            break;
        }
        if started_at.elapsed().as_secs() < STARTUP_GRACE_SECS {
            continue;
        }

        let now = now_epoch_secs();
        if last_tmp_cleanup.elapsed() >= TMP_CLEANUP_INTERVAL {
            let _ = cleanup_daemon_tmpdirs(&ctx.daemon.config.state_dir);
            let _ = super::ingress::dispatch::cleanup_stale_ingress_tmp(
                &ctx.daemon.config.state_dir,
                Duration::from_secs(3600),
            );
            let mut archived_ids = std::collections::BTreeSet::new();
            let mut active_actors = std::collections::BTreeSet::new();
            let mut active_clone_ids = std::collections::BTreeSet::new();
            if let Ok(clones) = super::clone::CloneRegistry::open(&ctx.daemon.config.state_dir) {
                for c in clones.list(None, true) {
                    if c.status == super::clone::CloneStatus::Archived {
                        archived_ids.insert(c.clone_id);
                    } else {
                        active_clone_ids.insert(c.clone_id.clone());
                        active_actors.insert(c.clone_id);
                    }
                }
            }
            if let Some(ig_store) = super::image_guard::global_store() {
                let ig_pruned = ig_store.prune_stale(&active_clone_ids);
                if ig_pruned > 0 {
                    let _ = super::emit(serde_json::json!({"image_guard_stale_pruned": ig_pruned}));
                }
            }
            for k in ctx.daemon.bots.keys() {
                active_actors.insert(k.clone());
            }
            let _ = super::ir::IrStore::prune_stale(
                &ctx.daemon.config.state_dir,
                &archived_ids,
                &active_actors,
            );
            let _ = super::teleport::TeleportStateStore::prune_stale(&ctx.daemon.config.state_dir);
            maybe_rotate_stdout_log(STDOUT_ROTATE_MAX_BYTES);
            last_tmp_cleanup = Instant::now();
        }
        let (infra_target, strategy_target) = resolve_alert_targets(&ctx.daemon, &ctx.clients);

        // 1. Desktop waiter offline check -> `#🐦·接力鸟`
        if let Some(hub) = ctx.hub.as_deref() {
            for st in hub.bot_statuses() {
                let Some(bot) = st["bot"].as_str() else {
                    continue;
                };
                if !ctx.daemon.bots.contains_key(bot) {
                    continue;
                }
                let online = st["waiter_online"].as_bool().unwrap_or(false);
                let is_push = st["desktop_delivery"].as_str() == Some("push");
                let has_in_flight = !st["in_flight"].is_null();
                let active_trace = st["active_trace"].as_bool().unwrap_or(false);
                let transcript =
                    resolve_bot_transcript_path(&ctx.daemon, ctx.overrides.as_deref(), bot);
                let effectively_active = is_desktop_bot_effectively_active(
                    online,
                    has_in_flight,
                    active_trace,
                    transcript.as_deref(),
                    DESKTOP_TRANSCRIPT_ACTIVE_WINDOW,
                );
                if effectively_active {
                    offline_since.remove(bot);
                    if online
                        && alerted_offline.remove(bot)
                        && let Some((api, ch)) = infra_target
                    {
                        let label = ctx
                            .daemon
                            .bots
                            .get(bot)
                            .and_then(|b| b.display_name.as_deref())
                            .unwrap_or(bot);
                        send_silent_alert(
                            api,
                            ch,
                            &i18n::watchdog_desktop_recovered(
                                ctx.daemon.default_locale,
                                label,
                                bot,
                            ),
                        );
                    }
                } else {
                    let first_seen = *offline_since.entry(bot.to_owned()).or_insert(now);
                    if now - first_seen >= DESKTOP_OFFLINE_ALERT_SECS
                        && !alerted_offline.contains(bot)
                    {
                        alerted_offline.insert(bot.to_owned());
                        if let Some((api, ch)) = infra_target {
                            let label = ctx
                                .daemon
                                .bots
                                .get(bot)
                                .and_then(|b| b.display_name.as_deref())
                                .unwrap_or(bot);
                            let mins = ((now - first_seen) / 60).max(1);
                            send_silent_alert(
                                api,
                                ch,
                                &i18n::watchdog_desktop_offline_for_delivery(
                                    ctx.daemon.default_locale,
                                    label,
                                    bot,
                                    mins,
                                    is_push,
                                ),
                            );
                        }
                    }
                }
            }
        }

        // 2. Headless consecutive failure check
        for (lane_key, lt) in &ctx.telemetry.lanes {
            let streak = lt.consecutive_errors();
            if streak >= HEADLESS_CONSECUTIVE_FAIL_THRESHOLD {
                if !alerted_fail_lanes.contains(lane_key) {
                    alerted_fail_lanes.insert(lane_key.clone());
                    if let Some((api, ch)) = infra_target {
                        send_silent_alert(
                            api,
                            ch,
                            &i18n::watchdog_headless_failures(
                                ctx.daemon.default_locale,
                                lane_key,
                                streak,
                            ),
                        );
                    }
                }
            } else if streak == 0 {
                alerted_fail_lanes.remove(lane_key);
            }
        }

        // 3. 5-minute 0-Token quota keepalive + redline/recovery check -> strategy channel
        if last_quota_keepalive.is_none_or(|t| t.elapsed() >= QUOTA_KEEPALIVE_INTERVAL) {
            let _ = ctx.quota_store.get_or_refresh();
            last_quota_keepalive = Some(Instant::now());
        }
        if let Some((snap, _)) = ctx.quota_store.cached_latest()
            && let Some((api, ch)) = strategy_target
        {
            for pool in [
                QuotaPool::Gemini,
                QuotaPool::Claude,
                QuotaPool::Codex,
                QuotaPool::Grok,
            ] {
                let name = pool_name(pool);
                let Some(pct) = pool_min_remaining(&snap, pool) else {
                    continue;
                };
                if pct <= QUOTA_REDLINE_PCT && !redline_pools.contains(name) {
                    redline_pools.insert(name);
                    send_silent_alert(
                        api,
                        ch,
                        &i18n::watchdog_quota_redline(ctx.daemon.default_locale, name, pct),
                    );
                } else if pct >= QUOTA_RECOVERED_PCT && redline_pools.remove(name) {
                    send_silent_alert(
                        api,
                        ch,
                        &i18n::watchdog_quota_recovered(ctx.daemon.default_locale, name, pct),
                    );
                }
            }
        }

        // 4. Pull federated remote node health -> centralized `infra_target`
        if let (Some(fed), Some((api, ch))) = (ctx.federation.as_deref(), infra_target)
            && fed.has_nodes()
        {
            let probed = fed.probe_all_nodes_health();
            for msg in remote_tracker.evaluate(&probed, now, ctx.daemon.default_locale) {
                send_silent_alert(api, ch, &msg);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;

    #[test]
    fn desktop_effective_activity_prevents_false_offline_alerts() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-wd-activity-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let fresh_tr = dir.join("fresh.jsonl");
        fs::write(&fresh_tr, "{}\n").unwrap();
        let stale_tr = dir.join("stale.jsonl");
        fs::write(&stale_tr, "{}\n").unwrap();

        let win = Duration::from_secs(240);
        // Active waiter, in_flight, active_trace, or fresh transcript all suppress offline alert.
        assert!(is_desktop_bot_effectively_active(
            true, false, false, None, win
        ));
        assert!(is_desktop_bot_effectively_active(
            false, true, false, None, win
        ));
        assert!(is_desktop_bot_effectively_active(
            false, false, true, None, win
        ));
        assert!(is_desktop_bot_effectively_active(
            false,
            false,
            false,
            Some(&fresh_tr),
            win
        ));
        // Missing or stale transcript with no waiter/in_flight/trace is truly inactive.
        assert!(!is_desktop_bot_effectively_active(
            false, false, false, None, win
        ));
        assert!(!is_desktop_bot_effectively_active(
            false,
            false,
            false,
            Some(&dir.join("missing.jsonl")),
            win
        ));
        // Make stale_tr older than 240s using Duration::ZERO as the active window.
        assert!(!is_desktop_bot_effectively_active(
            false,
            false,
            false,
            Some(&stale_tr),
            Duration::ZERO
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cleanup_stale_tmp_dirs_removes_only_empty_matching_stale_dirs() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-wd-tmpclean-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let empty_tmp = dir.join(".tmpABCDEF");
        let empty_ipc = dir.join("batonbird-desktop-ipc-timeout-123");
        let nonempty_tmp = dir.join(".tmpKEEP");
        let other_dir = dir.join("unrelated-empty");
        #[cfg(unix)]
        let link_tmp = dir.join(".tmpLINK");
        fs::create_dir(&empty_tmp).unwrap();
        fs::create_dir(&empty_ipc).unwrap();
        fs::create_dir(&nonempty_tmp).unwrap();
        fs::write(nonempty_tmp.join("file.txt"), b"busy").unwrap();
        fs::create_dir(&other_dir).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&other_dir, &link_tmp).unwrap();

        // With high max_age, nothing is stale yet (protects fresh dirs).
        assert_eq!(cleanup_stale_tmp_dirs(&dir, Duration::from_secs(600)), 0);
        assert!(empty_tmp.exists());
        assert!(empty_ipc.exists());

        // With max_age = 0, only empty matching dirs are removed.
        assert_eq!(cleanup_stale_tmp_dirs(&dir, Duration::ZERO), 2);
        assert!(!empty_tmp.exists());
        assert!(!empty_ipc.exists());
        assert!(nonempty_tmp.exists());
        assert!(other_dir.exists());
        #[cfg(unix)]
        assert!(link_tmp.symlink_metadata().is_ok());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_alert_targets_honors_notify_discord_and_explicit_actors() {
        use crate::daemon_config::DaemonConfig;
        use serde_json::json;

        let dir = std::env::temp_dir().join(format!("batonbird-wd-targets-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let make_daemon = |watchdog_val: serde_json::Value| {
            let doc = json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": dir.join("state"),
                "watchdog": watchdog_val,
                "bots": [
                    {"actor_key": "ops", "bot": 20, "keychain_service": "s", "keychain_account": "a"},
                    {"actor_key": "lead", "bot": 21, "keychain_service": "s", "keychain_account": "b"}
                ],
                "routes": [
                    {
                        "lane_key": "ops-solo",
                        "channel": 200,
                        "bot_actor": "ops",
                        "surface": {"kind": "private_solo"},
                        "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q1"), "conversation": "11111111-2222-3333-4444-555555555555"}
                    },
                    {
                        "lane_key": "lead-solo",
                        "channel": 201,
                        "bot_actor": "lead",
                        "surface": {"kind": "private_solo"},
                        "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q2"), "conversation": "22222222-2222-3333-4444-555555555555"}
                    }
                ]
            });
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap()
        };
        struct DummyDiscord(u64);
        impl ureq::middleware::Middleware for DummyDiscord {
            fn handle(
                &self,
                _: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let body = format!(r#"{{"id":"{}","bot":true}}"#, self.0);
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(body.into_bytes()))?)
            }
        }
        let mut clients = BTreeMap::new();
        for (k, id) in [("ops", 20u64), ("lead", 21u64)] {
            clients.insert(
                k.to_owned(),
                Arc::new(
                    DiscordPreview::connect(
                        crate::preview::PreviewHttp::fixture(DummyDiscord(id)),
                        Id::new(id).unwrap(),
                        |_| false,
                    )
                    .unwrap(),
                ),
            );
        }

        // Edge host: notify_discord=false suppresses both targets.
        let edge = make_daemon(json!({"notify_discord": false}));
        let (ei, es) = resolve_alert_targets(&edge, &clients);
        assert!(ei.is_none() && es.is_none());

        // Central host: explicit infra_actor & strategy_actor route precisely.
        let central = make_daemon(json!({
            "notify_discord": true,
            "infra_actor": "ops",
            "strategy_actor": "lead"
        }));
        let (ci, cs) = resolve_alert_targets(&central, &clients);
        assert_eq!(ci.unwrap().1.get(), 200);
        assert_eq!(cs.unwrap().1.get(), 201);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn collect_operational_health_reports_waiters_and_degraded_lanes() {
        use crate::daemon_config::DaemonConfig;
        use serde_json::json;

        let dir = std::env::temp_dir().join(format!("batonbird-wd-ops-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let fresh_tr = dir.join("fresh.jsonl");
        fs::write(&fresh_tr, "{}\n").unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "busy", "bot": 20, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "down", "bot": 21, "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [
                {
                    "lane_key": "busy-solo",
                    "channel": 200,
                    "bot_actor": "busy",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q1"),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "transcript_path": fresh_tr
                    }
                },
                {
                    "lane_key": "down-solo",
                    "channel": 201,
                    "bot_actor": "down",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q2"),
                        "conversation": "22222222-2222-3333-4444-555555555555"
                    }
                }
            ]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let mut queues = BTreeMap::new();
        queues.insert(
            "busy".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q1")).unwrap(),
        );
        queues.insert(
            "down".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q2")).unwrap(),
        );
        let hub = DesktopHub::new(queues);
        let tel = DaemonTelemetry::new(&daemon);
        tel.record_turn_result("down-solo", false);
        tel.record_turn_result("down-solo", false);

        let metrics =
            collect_operational_health_with_work(&daemon, Some(&hub), &tel, None, None, None);
        assert_eq!(metrics.desktop_waiters_total, 2);
        assert_eq!(metrics.desktop_waiters_online, 1);
        assert_eq!(metrics.offline_waiters, vec!["down"]);
        assert_eq!(metrics.degraded_lanes, vec!["down-solo"]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn remote_health_tracker_handles_hysteresis_dedupe_and_recovery() {
        use serde_json::json;

        let mut tracker = RemoteHealthTracker::default();
        let down = [json!({"node_id": "host-b", "reachable": false, "error": "timeout"})];
        // Under 180s hysteresis -> silent.
        assert!(tracker.evaluate(&down, 100, i18n::Locale::En).is_empty());
        assert!(tracker.evaluate(&down, 279, i18n::Locale::En).is_empty());
        // At 180s -> one alert, deduped on next tick.
        let a1 = tracker.evaluate(&down, 280, i18n::Locale::En);
        assert_eq!(a1.len(), 1);
        assert!(a1[0].contains("host-b") && a1[0].contains("timeout"));
        assert!(tracker.evaluate(&down, 340, i18n::Locale::En).is_empty());

        // Recovery clears down alert.
        let ok = [json!({
            "node_id": "host-b",
            "reachable": true,
            "healthy": true,
            "offline_waiters": [],
            "degraded_lanes": []
        })];
        let rec1 = tracker.evaluate(&ok, 400, i18n::Locale::En);
        assert_eq!(rec1.len(), 1);
        assert!(rec1[0].contains("recovered"));

        // Healthy node with offline_waiters & degraded_lanes alerts after 180s and recovers cleanly.
        let sub_bad = [json!({
            "node_id": "host-b",
            "reachable": true,
            "healthy": true,
            "offline_waiters": ["lead"],
            "degraded_lanes": ["worker-solo"]
        })];
        assert!(
            tracker
                .evaluate(&sub_bad, 500, i18n::Locale::ZhCn)
                .is_empty()
        );
        let sub_alerts = tracker.evaluate(&sub_bad, 680, i18n::Locale::ZhCn);
        assert_eq!(sub_alerts.len(), 2);
        assert!(sub_alerts.iter().any(|m| m.contains("远端桌面监听掉线")));
        assert!(sub_alerts.iter().any(|m| m.contains("远端车道连续失败")));
        assert!(
            tracker
                .evaluate(&sub_bad, 740, i18n::Locale::ZhCn)
                .is_empty()
        );
        let sub_rec = tracker.evaluate(&ok, 800, i18n::Locale::ZhCn);
        assert_eq!(sub_rec.len(), 2);
        assert!(sub_rec.iter().any(|m| m.contains("远端桌面监听已恢复")));
        assert!(sub_rec.iter().any(|m| m.contains("远端车道已恢复")));
    }

    #[test]
    fn collect_operational_health_splits_active_routes_and_clones() {
        use crate::daemon::clone::{CloneRecord, CloneRegistry, CloneStatus};
        use crate::daemon::engines::ActiveEngine;
        use crate::daemon::trace_observer::{
            ActiveTraceEntry, ActiveTraceRegistry, TraceRuntimeKind,
        };
        use crate::daemon_config::DaemonConfig;
        use serde_json::json;
        use std::sync::atomic::Ordering;

        let dir = std::env::temp_dir().join(format!(
            "batonbird-wd-split-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead", "bot": 20, "display_name": "Lead", "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [
                {
                    "lane_key": "lead-solo",
                    "channel": 100,
                    "bot_actor": "lead",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead"),
                        "conversation": "11111111-2222-3333-4444-555555555555"
                    }
                }
            ]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let mut queues = BTreeMap::new();
        queues.insert(
            "lead".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-lead")).unwrap(),
        );
        queues.insert(
            "proxy-worker".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-proxy")).unwrap(),
        );
        let hub = DesktopHub::new(queues);
        let tel = DaemonTelemetry::new(&daemon);
        let clones = CloneRegistry::open(&dir.join("state")).unwrap();
        clones
            .insert(CloneRecord {
                clone_id: "clone-hl".to_owned(),
                owner_bot: "lead".to_owned(),
                parent_channel: 100,
                thread_id: 501,
                name: "Secret Headless Title".to_owned(),
                engine: ActiveEngine::Codex,
                model: None,
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
                status: CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: BTreeSet::new(),
                linked_roots: BTreeSet::new(),
                created_epoch: 100,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: None,
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::All,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();
        clones
            .insert(CloneRecord {
                clone_id: "clone-dpx".to_owned(),
                owner_bot: "lead".to_owned(),
                parent_channel: 100,
                thread_id: 502,
                name: "Secret Proxy Title".to_owned(),
                engine: ActiveEngine::Agy,
                model: None,
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
                status: CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: BTreeSet::new(),
                linked_roots: BTreeSet::new(),
                created_epoch: 100,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: Some("proxy-worker".to_owned()),
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::All,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();
        clones
            .in_flight_flag("clone-hl")
            .store(true, Ordering::Release);
        let traces = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        traces.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 9001,
            actor_key: "lead".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: 1_700_000_000,
            is_v2: true,
            header_note: None,
        });
        traces.register(ActiveTraceEntry {
            channel_id: 502,
            card_msg_id: 9002,
            actor_key: "proxy-worker".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: 1_700_000_010,
            is_v2: true,
            header_note: None,
        });

        let metrics = collect_operational_health_with_work(
            &daemon,
            Some(&hub),
            &tel,
            Some(&clones),
            None,
            Some(&traces),
        );
        // `proxy-worker` must NOT inflate desktop_waiters_total or offline_waiters.
        assert_eq!(metrics.desktop_waiters_total, 1);
        assert_eq!(metrics.active_routes, 1);
        assert_eq!(metrics.active_clones, 2);
        assert_eq!(metrics.active_count, 3);
        assert_eq!(metrics.active_actors, vec!["lead", "clone-dpx", "clone-hl"]);
        assert!(metrics.active_actors.iter().all(|a| !a.contains("Secret")));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn api_retry_waiters_detected_and_reported_distinctly() {
        use crate::daemon_config::DaemonConfig;
        use serde_json::json;

        let dir = std::env::temp_dir().join(format!(
            "batonbird-wd-retry-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let tp_retry = dir.join("retry.jsonl");
        fs::write(
            &tp_retry,
            concat!(
                r#"{"type":"ERROR_MESSAGE","error":"stream idle timeout"}"#,
                "\n",
                r#"{"type":"ERROR_MESSAGE","error":"stream idle timeout"}"#,
                "\n",
                r#"{"type":"ERROR_MESSAGE","error":"stream idle timeout"}"#,
                "\n"
            ),
        )
        .unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "retry-bot", "bot": 20, "display_name": "Retry", "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "plain-bot", "bot": 21, "display_name": "Plain", "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [
                {
                    "lane_key": "retry-solo",
                    "channel": 100,
                    "bot_actor": "retry-bot",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-r"),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "transcript_path": tp_retry
                    }
                },
                {
                    "lane_key": "plain-solo",
                    "channel": 101,
                    "bot_actor": "plain-bot",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-p"),
                        "conversation": "22222222-2222-3333-4444-555555555555"
                    }
                }
            ]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let mut queues = BTreeMap::new();
        queues.insert(
            "retry-bot".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-r")).unwrap(),
        );
        queues.insert(
            "plain-bot".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-p")).unwrap(),
        );
        let hub = DesktopHub::new(queues);
        let tel = DaemonTelemetry::new(&daemon);
        let ops = collect_operational_health_with_work(&daemon, Some(&hub), &tel, None, None, None);
        assert_eq!(ops.offline_waiters, vec!["plain-bot", "retry-bot"]);
        assert_eq!(ops.api_retry_waiters, vec!["retry-bot"]);

        // RemoteHealthTracker distinguishes retry-stuck vs plain detached waiter (ZhCn + En).
        let node = [json!({
            "node_id": "host-b",
            "reachable": true,
            "healthy": true,
            "offline_waiters": ["plain-bot", "retry-bot"],
            "api_retry_waiters": ["retry-bot"],
            "degraded_lanes": []
        })];
        let mut tr_zh = RemoteHealthTracker::default();
        assert!(tr_zh.evaluate(&node, 100, i18n::Locale::ZhCn).is_empty());
        let zh_alerts = tr_zh.evaluate(&node, 280, i18n::Locale::ZhCn);
        assert_eq!(zh_alerts.len(), 1);
        assert!(zh_alerts[0].contains("云端 API 连续重试"));
        assert!(zh_alerts[0].contains("监听未挂载"));

        let mut tr_en = RemoteHealthTracker::default();
        assert!(tr_en.evaluate(&node, 100, i18n::Locale::En).is_empty());
        let en_alerts = tr_en.evaluate(&node, 280, i18n::Locale::En);
        assert_eq!(en_alerts.len(), 1);
        assert!(en_alerts[0].contains("API retry loop"));
        assert!(en_alerts[0].contains("listener detached"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn same_owner_dead_mans_switch_uses_300s_threshold_and_edges_only() {
        let mut tracker = RemoteHealthTracker::default();
        let down_same_owner = vec![serde_json::json!({
            "node_id": "workstation",
            "trust_tier": "same_owner",
            "reachable": false,
            "healthy": false,
            "error": "tunnel_disconnected",
        })];
        let down_cross_owner = vec![serde_json::json!({
            "node_id": "partner",
            "trust_tier": "cross_owner_peer",
            "reachable": false,
            "healthy": false,
            "error": "timeout",
        })];
        // First seen at t=100.
        assert!(
            tracker
                .evaluate(&down_same_owner, 100, i18n::Locale::En)
                .is_empty()
        );
        assert!(
            tracker
                .evaluate(&down_cross_owner, 100, i18n::Locale::En)
                .is_empty()
        );
        // At t=280 (180s elapsed): cross_owner alerts, same_owner stays quiet.
        let at_280_cross = tracker.evaluate(&down_cross_owner, 280, i18n::Locale::En);
        assert_eq!(at_280_cross.len(), 1);
        assert!(at_280_cross[0].contains("partner"));
        assert!(
            tracker
                .evaluate(&down_same_owner, 280, i18n::Locale::En)
                .is_empty()
        );
        // At t=340 (240s elapsed): same_owner still quiet (<300s).
        assert!(
            tracker
                .evaluate(&down_same_owner, 340, i18n::Locale::En)
                .is_empty()
        );
        // At t=400 (300s elapsed): same_owner fires ONCE.
        let at_400 = tracker.evaluate(&down_same_owner, 400, i18n::Locale::En);
        assert_eq!(at_400.len(), 1);
        assert!(at_400[0].contains("workstation"));
        // Subsequent polls do not spam.
        assert!(
            tracker
                .evaluate(&down_same_owner, 460, i18n::Locale::En)
                .is_empty()
        );
        assert!(
            tracker
                .evaluate(&down_same_owner, 520, i18n::Locale::En)
                .is_empty()
        );
        // Recovery emits ONE recovery notification.
        let up_same_owner = vec![serde_json::json!({
            "node_id": "workstation",
            "trust_tier": "same_owner",
            "reachable": true,
            "healthy": true,
            "bots_online": 2,
            "bots_total": 2,
        })];
        let rec = tracker.evaluate(&up_same_owner, 540, i18n::Locale::En);
        assert_eq!(rec.len(), 1);
        assert!(rec[0].contains("workstation"));
        assert!(
            tracker
                .evaluate(&up_same_owner, 600, i18n::Locale::En)
                .is_empty()
        );
    }
}
