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
const STARTUP_GRACE_SECS: u64 = 90;
const DESKTOP_OFFLINE_ALERT_SECS: i64 = 180;
const DESKTOP_TRANSCRIPT_ACTIVE_WINDOW: Duration = Duration::from_secs(240);
const HEADLESS_CONSECUTIVE_FAIL_THRESHOLD: u64 = 2;
const QUOTA_REDLINE_PCT: u8 = 15;
const QUOTA_RECOVERED_PCT: u8 = 95;

pub(crate) struct WatchdogContext {
    pub(crate) daemon: Arc<ValidatedDaemon>,
    pub(crate) hub: Option<Arc<DesktopHub>>,
    pub(crate) telemetry: Arc<DaemonTelemetry>,
    pub(crate) quota_store: Arc<QuotaStore>,
    pub(crate) clients: BTreeMap<String, Arc<DiscordPreview>>,
    pub(crate) stopping: Arc<AtomicBool>,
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

fn resolve_bot_transcript_path<'a>(daemon: &'a ValidatedDaemon, bot: &str) -> Option<&'a Path> {
    daemon.routes.iter().find_map(|r| {
        if r.spec.mode.is_live()
            && r.bot.actor_key == bot
            && let DaemonRuntimeSpec::DesktopPull {
                transcript_path, ..
            } = &r.spec.runtime
        {
            transcript_path.as_deref()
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
    let mut last_quota_keepalive: Option<Instant> = None;
    let _ = cleanup_daemon_tmpdirs(&ctx.daemon.config.state_dir);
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
            last_tmp_cleanup = Instant::now();
        }
        let infra_target = find_solo_target(&ctx.daemon, &ctx.clients, "batonbird")
            .or_else(|| first_live_solo_target(&ctx.daemon, &ctx.clients, false));
        let strategy_target =
            first_live_solo_target(&ctx.daemon, &ctx.clients, true).or(infra_target);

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
                let has_in_flight = !st["in_flight"].is_null();
                let active_trace = st["active_trace"].as_bool().unwrap_or(false);
                let transcript = resolve_bot_transcript_path(&ctx.daemon, bot);
                let effectively_active = is_desktop_bot_effectively_active(
                    online,
                    has_in_flight,
                    active_trace,
                    transcript,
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
                                &i18n::watchdog_desktop_offline(
                                    ctx.daemon.default_locale,
                                    label,
                                    bot,
                                    mins,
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;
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
        let link_tmp = dir.join(".tmpLINK");
        fs::create_dir(&empty_tmp).unwrap();
        fs::create_dir(&empty_ipc).unwrap();
        fs::create_dir(&nonempty_tmp).unwrap();
        fs::write(nonempty_tmp.join("file.txt"), b"busy").unwrap();
        fs::create_dir(&other_dir).unwrap();
        symlink(&other_dir, &link_tmp).unwrap();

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
        assert!(link_tmp.symlink_metadata().is_ok());

        let _ = fs::remove_dir_all(&dir);
    }
}
