//! 0-Token quota collection, SWR caching, stale detection, heterogeneous
//! single-engine auto-visibility, and mobile-friendly Embed/bar formatting
//! for AGY, Codex, and Grok Build.
use crate::{
    daemon_config::{DaemonRuntimeSpec, HotDaemonState, ValidatedDaemon},
    i18n::Locale,
    lane_runtime::{Result, build_sandboxed_command},
    live_trace::now_epoch_secs,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, Mutex, RwLock, mpsc},
    thread,
    time::{Duration, Instant, SystemTime},
};

const AGY_USAGE_TIMEOUT: Duration = Duration::from_secs(12);
const CODEX_APP_SERVER_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_QUOTA_FILE_BYTES: u64 = 128 * 1024;
const MAX_ROLLOUT_TAIL_BYTES: u64 = 256 * 1024;
pub(crate) const LOW_QUOTA_PCT: u8 = 15;
pub(crate) const WARN_QUOTA_PCT: u8 = 25;
const HEALTHY_POOL_PCT: u8 = 80;
const STALE_OBSERVATION_SECS: i64 = 24 * 3600;
pub const COLOR_GREEN: u32 = 0x2ECC71;
pub const COLOR_AMBER: u32 = 0xF39C12;
pub const COLOR_RED: u32 = 0xE74C3C;
pub const QUOTA_REFRESH_CUSTOM_ID: &str = "bb:quota_refresh";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuotaView {
    Overview,
    Agy,
    Codex,
    Grok,
}

impl QuotaView {
    pub fn parse(raw: &str) -> Self {
        match raw {
            "agy" => Self::Agy,
            "codex" => Self::Codex,
            "grok" => Self::Grok,
            _ => Self::Overview,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Overview => "overview",
            Self::Agy => "agy",
            Self::Codex => "codex",
            Self::Grok => "grok",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuotaPool {
    Gemini,
    Claude,
    Grok,
    Codex,
}

impl QuotaPool {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Gemini => "gemini",
            Self::Claude => "claude",
            Self::Grok => "grok",
            Self::Codex => "codex",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuotaBucket {
    pub remaining_pct: u8,
    pub reset_time: Option<String>,
    pub reset_epoch: Option<i64>,
    pub window_mins: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QuotaSnapshot {
    pub fetched_epoch: i64,
    pub agy_detected: bool,
    pub codex_detected: bool,
    pub grok_detected: bool,
    pub agy_gemini_5h: Option<QuotaBucket>,
    pub agy_gemini_weekly: Option<QuotaBucket>,
    pub agy_claude_5h: Option<QuotaBucket>,
    pub agy_claude_weekly: Option<QuotaBucket>,
    pub agy_error: Option<String>,
    pub grok_weekly: Option<QuotaBucket>,
    pub grok_observed_at: Option<String>,
    pub grok_observed_epoch: Option<i64>,
    pub grok_plan: Option<String>,
    pub grok_stale: bool,
    pub codex_primary: Option<QuotaBucket>,
    pub codex_secondary: Option<QuotaBucket>,
    pub codex_plan: Option<String>,
    pub codex_observed_at: Option<String>,
    pub codex_observed_epoch: Option<i64>,
    pub codex_stale: bool,
}

impl QuotaSnapshot {
    pub fn has_agy(&self) -> bool {
        self.agy_detected
            || self.agy_gemini_5h.is_some()
            || self.agy_gemini_weekly.is_some()
            || self.agy_claude_5h.is_some()
            || self.agy_claude_weekly.is_some()
            || self.agy_error.is_some()
    }

    pub fn has_codex(&self) -> bool {
        self.codex_detected
            || self.codex_primary.is_some()
            || self.codex_secondary.is_some()
            || self.codex_stale
    }

    pub fn has_grok(&self) -> bool {
        self.grok_detected || self.grok_weekly.is_some() || self.grok_stale
    }
}

struct CachedQuota {
    fetched_at: Instant,
    snapshot: QuotaSnapshot,
    collected_disabled: BTreeSet<String>,
}

pub struct QuotaStore {
    ttl: Duration,
    agy_executable: Option<PathBuf>,
    grok_executable: Option<PathBuf>,
    codex_executable: Option<PathBuf>,
    codex_sessions_dir: Option<PathBuf>,
    codex_auth_paths: Vec<PathBuf>,
    agy_explicit: bool,
    codex_explicit: bool,
    grok_explicit: bool,
    hot: Option<Arc<RwLock<HotDaemonState>>>,
    static_disabled_pools: BTreeSet<String>,
    state_dir: Option<PathBuf>,
    grok_cache_paths: Vec<PathBuf>,
    codex_cache_paths: Vec<PathBuf>,
    grok_pty_probe: bool,
    cache: Mutex<Option<CachedQuota>>,
    refresh_lock: Mutex<()>,
}

impl QuotaStore {
    pub fn new(
        ttl: Duration,
        agy_executable: Option<PathBuf>,
        grok_cache_path: PathBuf,
        codex_cache_path: PathBuf,
    ) -> Self {
        Self::new_with_candidates(
            ttl,
            agy_executable,
            vec![grok_cache_path],
            vec![codex_cache_path],
        )
    }

    pub fn new_with_candidates(
        ttl: Duration,
        agy_executable: Option<PathBuf>,
        grok_cache_paths: Vec<PathBuf>,
        codex_cache_paths: Vec<PathBuf>,
    ) -> Self {
        Self {
            ttl,
            agy_executable,
            grok_executable: None,
            codex_executable: None,
            codex_sessions_dir: None,
            codex_auth_paths: Vec::new(),
            agy_explicit: false,
            codex_explicit: false,
            grok_explicit: false,
            hot: None,
            static_disabled_pools: BTreeSet::new(),
            state_dir: None,
            grok_cache_paths,
            codex_cache_paths,
            grok_pty_probe: true,
            cache: Mutex::new(None),
            refresh_lock: Mutex::new(()),
        }
    }

    pub fn from_daemon(daemon: &ValidatedDaemon) -> Self {
        let home = crate::platform::paths::user_home_dir();
        let agy_executable = daemon
            .config
            .quota
            .agy_executable
            .clone()
            .or_else(|| {
                daemon.routes.iter().find_map(|r| match &r.spec.runtime {
                    DaemonRuntimeSpec::Agy { executable, .. } => Some(executable.clone()),
                    _ => None,
                })
            })
            .or_else(crate::platform::paths::find_agy_binary)
            .or_else(|| {
                let brew = PathBuf::from("/opt/homebrew/bin/agy");
                brew.is_file().then_some(brew)
            });
        let grok_executable = daemon
            .config
            .quota
            .grok_executable
            .clone()
            .or_else(crate::platform::paths::find_grok_binary);
        let codex_executable = daemon
            .routes
            .iter()
            .find_map(|r| match &r.spec.runtime {
                DaemonRuntimeSpec::Codex { executable, .. } => Some(executable.clone()),
                _ => None,
            })
            .or_else(crate::platform::paths::find_codex_binary)
            .or_else(|| {
                let brew = PathBuf::from("/opt/homebrew/bin/codex");
                brew.is_file().then_some(brew)
            })
            .or_else(|| {
                let usr_local = PathBuf::from("/usr/local/bin/codex");
                usr_local.is_file().then_some(usr_local)
            });
        let codex_sessions_dir = home.as_ref().map(|h| h.join(".codex/sessions"));
        let grok_cache_paths = match daemon.config.quota.grok_cache_path.clone() {
            Some(p) => vec![p],
            None => match &home {
                Some(h) => vec![
                    h.join(".local/state/batonbird/quota/grok.json"),
                    h.join(".cache/batonbird/grok-quota.json"),
                ],
                None => Vec::new(),
            },
        };
        let codex_cache_paths = match daemon.config.quota.codex_cache_path.clone() {
            Some(p) => vec![p],
            None => match &home {
                Some(h) => vec![
                    h.join(".local/state/batonbird/quota/codex.json"),
                    h.join(".cache/batonbird/codex-quota.json"),
                ],
                None => Vec::new(),
            },
        };
        let mut codex_auth_paths = Vec::new();
        if let Some(ch) = std::env::var_os("CODEX_HOME").filter(|v| !v.is_empty()) {
            codex_auth_paths.push(PathBuf::from(ch).join("auth.json"));
        }
        if let Some(ref h) = home {
            codex_auth_paths.push(h.join(".codex/auth.json"));
        }
        let agy_explicit = daemon.config.quota.agy_executable.is_some()
            || daemon.routes.iter().any(|r| {
                matches!(
                    r.spec.runtime,
                    DaemonRuntimeSpec::Agy { .. } | DaemonRuntimeSpec::DesktopPull { .. }
                )
            });
        let codex_explicit = daemon.config.quota.codex_cache_path.is_some()
            || daemon
                .routes
                .iter()
                .any(|r| matches!(r.spec.runtime, DaemonRuntimeSpec::Codex { .. }));
        let grok_explicit = daemon.config.quota.grok_executable.is_some()
            || daemon.config.quota.grok_cache_path.is_some();
        let mut store = Self::new_with_candidates(
            Duration::from_secs(daemon.config.quota.cache_ttl_secs),
            agy_executable,
            grok_cache_paths,
            codex_cache_paths,
        );
        store.grok_executable = grok_executable;
        store.codex_executable = codex_executable;
        store.codex_sessions_dir = codex_sessions_dir;
        store.codex_auth_paths = codex_auth_paths;
        store.agy_explicit = agy_explicit;
        store.codex_explicit = codex_explicit;
        store.grok_explicit = grok_explicit;
        store.hot = Some(Arc::clone(&daemon.hot));
        store.static_disabled_pools = daemon.effective_disabled_quota_pools();
        store.state_dir = Some(daemon.config.state_dir.clone());
        store.grok_pty_probe = daemon.config.quota.grok_pty_probe;
        store
    }

    fn effective_disabled_pools(&self) -> BTreeSet<String> {
        if let Some(ref hot) = self.hot
            && let Ok(g) = hot.read()
        {
            return g.disabled_quota_pools.clone();
        }
        self.static_disabled_pools.clone()
    }

    fn codex_has_local_auth_or_sessions(&self) -> bool {
        if std::env::var_os("OPENAI_API_KEY").is_some_and(|v| !v.is_empty()) {
            return true;
        }
        if self
            .codex_auth_paths
            .iter()
            .any(|p| fs::metadata(p).is_ok_and(|m| m.is_file() && m.len() > 0))
        {
            return true;
        }
        if let Some(sessions_dir) = self.codex_sessions_dir.as_deref() {
            let mut files = Vec::new();
            collect_rollout_files(sessions_dir, 4, &mut files);
            if !files.is_empty() {
                return true;
            }
        }
        false
    }

    /// Non-blocking cache peek returning `(snapshot, is_fresh)` without discarding stale entries.
    pub fn cached_latest(&self) -> Option<(QuotaSnapshot, bool)> {
        let disabled = self.effective_disabled_pools();
        let guard = self.cache.lock().ok()?;
        let entry = guard.as_ref()?;
        let mut snap = entry.snapshot.clone();
        strip_disabled_pools(&mut snap, &disabled);
        let fresh = entry.fetched_at.elapsed() <= self.ttl && entry.collected_disabled == disabled;
        Some((snap, fresh))
    }

    /// Non-blocking cache peek returning only fresh snapshots.
    pub fn cached_if_fresh(&self) -> Option<QuotaSnapshot> {
        self.cached_latest()
            .and_then(|(snap, fresh)| fresh.then_some(snap))
    }

    #[cfg(test)]
    pub(crate) fn attach_hot_for_test(&mut self, hot: Arc<RwLock<HotDaemonState>>) {
        self.hot = Some(hot);
    }

    #[cfg(test)]
    pub(crate) fn seed_cache_for_test(&self, snapshot: QuotaSnapshot) {
        if let Ok(mut guard) = self.cache.lock() {
            *guard = Some(CachedQuota {
                fetched_at: Instant::now(),
                snapshot,
                collected_disabled: self.effective_disabled_pools(),
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn seed_stale_cache_for_test(&self, snapshot: QuotaSnapshot) {
        if let Ok(mut guard) = self.cache.lock() {
            let stale_at = Instant::now()
                .checked_sub(self.ttl + Duration::from_secs(5))
                .unwrap_or_else(Instant::now);
            *guard = Some(CachedQuota {
                fetched_at: stale_at,
                snapshot,
                collected_disabled: self.effective_disabled_pools(),
            });
        }
    }

    /// Return fresh cached snapshot or perform a single-flight bounded 0-Token refresh.
    pub fn get_or_refresh(&self) -> QuotaSnapshot {
        if let Some(fresh) = self.cached_if_fresh() {
            return fresh;
        }
        let _refresh_guard = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(fresh) = self.cached_if_fresh() {
            return fresh;
        }
        self.collect_and_store()
    }

    /// Bypass the 60s TTL cache and collect fresh 0-Token quota readings (serialized).
    pub fn force_refresh(&self) -> QuotaSnapshot {
        let _refresh_guard = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.collect_and_store()
    }

    fn collect_and_store(&self) -> QuotaSnapshot {
        let (snapshot, disabled) = self.collect_now_with_disabled();
        if let Ok(mut guard) = self.cache.lock() {
            *guard = Some(CachedQuota {
                fetched_at: Instant::now(),
                snapshot: snapshot.clone(),
                collected_disabled: disabled,
            });
        }
        snapshot
    }

    fn collect_now_with_disabled(&self) -> (QuotaSnapshot, BTreeSet<String>) {
        let now_epoch = now_epoch_secs();
        let disabled = self.effective_disabled_pools();
        let agy_disabled = disabled.contains("agy");
        let grok_disabled = disabled.contains("grok");
        let codex_disabled = disabled.contains("codex");
        let agy_installed =
            !agy_disabled && self.agy_executable.as_deref().is_some_and(Path::is_file);
        let grok_installed =
            !grok_disabled && self.grok_executable.as_deref().is_some_and(Path::is_file);
        let codex_installed =
            !codex_disabled && self.codex_executable.as_deref().is_some_and(Path::is_file);
        let codex_should_probe_rpc =
            codex_installed && (self.codex_explicit || self.codex_has_local_auth_or_sessions());
        let (agy_res, grok_res, codex_res) = thread::scope(|s| {
            let h_agy = s.spawn(|| {
                if !agy_installed {
                    return None;
                }
                let exe = self.agy_executable.as_deref()?;
                Some(
                    match run_agy_usage(exe, self.state_dir.as_deref(), AGY_USAGE_TIMEOUT) {
                        Ok(raw) => match parse_agy_usage_json(&raw) {
                            Some(parsed) => Ok(parsed),
                            None => Err("解析失败".to_owned()),
                        },
                        Err(reason) => Err(reason.to_owned()),
                    },
                )
            });

            let h_grok = s.spawn(|| {
                if grok_disabled {
                    return None;
                }
                // Grok 2-tier 0-Token collection: optional native POSIX PTY `/usage` -> local JSON cache fallback.
                if self.grok_pty_probe
                    && let Some(exe) = self.grok_executable.as_deref().filter(|p| p.is_file())
                    && let Some(g) = super::grok_pty::run_grok_pty_quota(
                        exe,
                        self.state_dir.as_deref(),
                        super::grok_pty::GROK_PTY_TIMEOUT,
                    )
                {
                    return Some((
                        QuotaBucket {
                            remaining_pct: g.remaining_pct,
                            reset_time: None,
                            reset_epoch: g.reset_epoch,
                            window_mins: Some(g.window_mins),
                        },
                        None,
                        Some(now_epoch),
                        g.plan_type,
                        false,
                    ));
                }
                if let Some(raw) = self
                    .grok_cache_paths
                    .iter()
                    .find_map(|p| read_bounded_utf8(p, MAX_QUOTA_FILE_BYTES))
                    && let Some((bucket, observed, plan)) = parse_grok_cache_json(&raw)
                {
                    let obs_epoch = observed.as_deref().and_then(parse_iso8601_utc_epoch);
                    let stale = is_snapshot_stale(now_epoch, obs_epoch, &[bucket.reset_epoch]);
                    return Some((bucket, observed, obs_epoch, plan, stale));
                }
                None
            });

            let h_codex = s.spawn(|| {
                if codex_disabled {
                    return None;
                }
                // Codex 3-tier 0-Token collection: app-server RPC (only when explicit or auth/sessions exist) -> rollout-*.jsonl -> JSON cache.
                if codex_should_probe_rpc
                    && let Some(exe) = self.codex_executable.as_deref().filter(|p| p.is_file())
                    && let Some((primary, secondary, plan)) = run_codex_app_server_quota(
                        exe,
                        self.state_dir.as_deref(),
                        CODEX_APP_SERVER_TIMEOUT,
                    )
                {
                    let stale = is_snapshot_stale(
                        now_epoch,
                        Some(now_epoch),
                        &[
                            primary.reset_epoch,
                            secondary.as_ref().and_then(|s| s.reset_epoch),
                        ],
                    );
                    return Some((primary, secondary, plan, None, Some(now_epoch), stale));
                }
                if let Some(sessions_dir) = self.codex_sessions_dir.as_deref()
                    && let Some((primary, secondary, plan, obs_epoch)) =
                        read_codex_rollout_quota(sessions_dir)
                {
                    let stale = is_snapshot_stale(
                        now_epoch,
                        obs_epoch,
                        &[
                            primary.reset_epoch,
                            secondary.as_ref().and_then(|s| s.reset_epoch),
                        ],
                    );
                    return Some((primary, secondary, plan, None, obs_epoch, stale));
                }
                if let Some(raw) = self
                    .codex_cache_paths
                    .iter()
                    .find_map(|p| read_bounded_utf8(p, MAX_QUOTA_FILE_BYTES))
                    && let Some((bucket, observed)) = parse_codex_cache_json(&raw)
                {
                    let obs_epoch = observed.as_deref().and_then(parse_iso8601_utc_epoch);
                    let stale = is_snapshot_stale(now_epoch, obs_epoch, &[bucket.reset_epoch]);
                    return Some((bucket, None, None, observed, obs_epoch, stale));
                }
                None
            });

            (
                h_agy
                    .join()
                    .unwrap_or_else(|_| agy_installed.then(|| Err("采集异常".to_owned()))),
                h_grok.join().ok().flatten(),
                h_codex.join().ok().flatten(),
            )
        });

        let mut snap = QuotaSnapshot {
            fetched_epoch: now_epoch,
            agy_detected: !agy_disabled
                && (matches!(agy_res, Some(Ok(_))) || (agy_installed && self.agy_explicit)),
            grok_detected: !grok_disabled
                && (grok_res.is_some() || (grok_installed && self.grok_explicit)),
            codex_detected: !codex_disabled
                && (codex_res.is_some() || (codex_installed && self.codex_explicit)),
            ..QuotaSnapshot::default()
        };
        if let Some(res) = agy_res {
            match res {
                Ok(parsed) => {
                    snap.agy_gemini_5h = parsed.agy_gemini_5h;
                    snap.agy_gemini_weekly = parsed.agy_gemini_weekly;
                    snap.agy_claude_5h = parsed.agy_claude_5h;
                    snap.agy_claude_weekly = parsed.agy_claude_weekly;
                }
                Err(err) => {
                    if snap.agy_detected {
                        snap.agy_error = Some(err);
                    }
                }
            }
        }
        if let Some((bucket, observed, obs_epoch, plan, stale)) = grok_res {
            snap.grok_weekly = Some(bucket);
            snap.grok_observed_at = observed;
            snap.grok_observed_epoch = obs_epoch;
            snap.grok_plan = plan;
            snap.grok_stale = stale;
        }
        if let Some((primary, secondary, plan, observed, obs_epoch, stale)) = codex_res {
            snap.codex_primary = Some(primary);
            snap.codex_secondary = secondary;
            snap.codex_plan = plan;
            snap.codex_observed_at = observed;
            snap.codex_observed_epoch = obs_epoch;
            snap.codex_stale = stale;
        }
        (snap, disabled)
    }
}

fn strip_disabled_pools(snap: &mut QuotaSnapshot, disabled: &BTreeSet<String>) {
    if disabled.contains("agy") {
        snap.agy_detected = false;
        snap.agy_gemini_5h = None;
        snap.agy_gemini_weekly = None;
        snap.agy_claude_5h = None;
        snap.agy_claude_weekly = None;
        snap.agy_error = None;
    }
    if disabled.contains("codex") {
        snap.codex_detected = false;
        snap.codex_primary = None;
        snap.codex_secondary = None;
        snap.codex_plan = None;
        snap.codex_observed_at = None;
        snap.codex_observed_epoch = None;
        snap.codex_stale = false;
    }
    if disabled.contains("grok") {
        snap.grok_detected = false;
        snap.grok_weekly = None;
        snap.grok_observed_at = None;
        snap.grok_observed_epoch = None;
        snap.grok_plan = None;
        snap.grok_stale = false;
    }
}

fn read_bounded_utf8(path: &Path, limit: u64) -> Option<String> {
    let file = fs::File::open(path).ok()?;
    let mut buf = Vec::new();
    file.take(limit).read_to_end(&mut buf).ok()?;
    String::from_utf8(buf).ok()
}

fn run_agy_usage(executable: &Path, state_dir: Option<&Path>, timeout: Duration) -> Result<String> {
    let mut cmd = build_sandboxed_command(executable, true).map_err(|_| "agy_sandbox_failed")?;
    cmd.args(["usage", "--json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    crate::platform::process::apply_clean_subprocess_env(&mut cmd, state_dir, &[], &[]);
    let mut child = cmd.spawn().map_err(|_| "agy_spawn_failed")?;
    let reader = child.stdout.take().map(|stdout| {
        thread::spawn(move || {
            let mut out = String::new();
            let _ = stdout.take(MAX_QUOTA_FILE_BYTES).read_to_string(&mut out);
            out
        })
    });
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let out = reader.and_then(|h| h.join().ok()).unwrap_or_default();
                if !status.success() {
                    return Err("agy_usage_failed");
                }
                return Ok(out);
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("agy_usage_timeout");
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("agy_wait_failed");
            }
        }
    }
}

fn parse_codex_rpc_window(
    win: &Value,
    used_key: &str,
    mins_key: &str,
    reset_key: &str,
) -> Option<QuotaBucket> {
    if !win.is_object() {
        return None;
    }
    let used = win[used_key].as_f64()?;
    if !used.is_finite() {
        return None;
    }
    let remaining_pct = (100.0 - used).round().clamp(0.0, 100.0) as u8;
    let window_mins = win[mins_key].as_u64();
    let reset_epoch = win[reset_key]
        .as_i64()
        .or_else(|| win[reset_key].as_f64().map(|v| v as i64));
    Some(QuotaBucket {
        remaining_pct,
        reset_time: None,
        reset_epoch,
        window_mins,
    })
}

/// Parse JSON-RPC response line (`id == 2`) from `codex app-server`.
pub fn parse_codex_app_server_response(
    raw: &str,
) -> Option<(QuotaBucket, Option<QuotaBucket>, Option<String>)> {
    let val: Value = serde_json::from_str(raw.trim()).ok()?;
    if val["id"] != 2 {
        return None;
    }
    let rl = val.pointer("/result/rateLimits")?;
    let primary = parse_codex_rpc_window(
        &rl["primary"],
        "usedPercent",
        "windowDurationMins",
        "resetsAt",
    )?;
    let secondary = parse_codex_rpc_window(
        &rl["secondary"],
        "usedPercent",
        "windowDurationMins",
        "resetsAt",
    );
    let plan = non_empty_str(&rl["planType"]);
    Some((primary, secondary, plan))
}

fn run_codex_app_server_quota(
    executable: &Path,
    state_dir: Option<&Path>,
    timeout: Duration,
) -> Option<(QuotaBucket, Option<QuotaBucket>, Option<String>)> {
    let mut cmd = Command::new(executable);
    cmd.arg("app-server")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    crate::platform::process::apply_clean_subprocess_env(&mut cmd, state_dir, &[], &[]);
    let mut child = cmd.spawn().ok()?;
    let mut stdin = child.stdin.take()?;
    let reqs = concat!(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"clientInfo":{"name":"batonbird","version":"0.1"}}}"#,
        "\n",
        r#"{"jsonrpc":"2.0","id":2,"method":"account/rateLimits/read","params":{}}"#,
        "\n"
    );
    if stdin.write_all(reqs.as_bytes()).is_err() || stdin.flush().is_err() {
        let _ = child.kill();
        let _ = child.wait();
        return None;
    }
    let stdout = child.stdout.take()?;
    let (tx, rx) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines().map_while(std::result::Result::ok) {
            if let Some(parsed) = parse_codex_app_server_response(&line) {
                let _ = tx.send(parsed);
                return;
            }
        }
    });
    let result = rx.recv_timeout(timeout).ok();
    drop(stdin);
    let _ = child.kill();
    let _ = child.wait();
    result
}

type CodexRolloutQuota = (
    QuotaBucket,
    Option<QuotaBucket>,
    Option<String>,
    Option<i64>,
);

/// Parse one Codex `rollout-*.jsonl` line for `event_msg` / `token_count` / `rate_limits`.
pub fn parse_codex_rollout_line(line: &str) -> Option<CodexRolloutQuota> {
    let trimmed = line.trim();
    if trimmed.is_empty() || !trimmed.contains("rate_limits") || !trimmed.contains("token_count") {
        return None;
    }
    let val: Value = serde_json::from_str(trimmed).ok()?;
    if val["type"].as_str() != Some("event_msg")
        || val.pointer("/payload/type").and_then(Value::as_str) != Some("token_count")
    {
        return None;
    }
    let rl = val.pointer("/payload/rate_limits")?;
    let primary = parse_codex_rpc_window(
        &rl["primary"],
        "used_percent",
        "window_minutes",
        "resets_at",
    )?;
    let secondary = parse_codex_rpc_window(
        &rl["secondary"],
        "used_percent",
        "window_minutes",
        "resets_at",
    );
    let plan = non_empty_str(&rl["plan_type"]);
    let obs_epoch = val["timestamp"].as_str().and_then(parse_iso8601_utc_epoch);
    Some((primary, secondary, plan, obs_epoch))
}

fn collect_rollout_files(dir: &Path, depth: usize, out: &mut Vec<(SystemTime, PathBuf)>) {
    if depth == 0 {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rollout_files(&path, depth - 1, out);
        } else if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("rollout-") && n.ends_with(".jsonl"))
        {
            let mtime = entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            out.push((mtime, path));
        }
    }
}

pub fn read_codex_rollout_quota(sessions_dir: &Path) -> Option<CodexRolloutQuota> {
    let mut files = Vec::new();
    collect_rollout_files(sessions_dir, 4, &mut files);
    files.sort_by_key(|a| std::cmp::Reverse(a.0));
    for (_, path) in files.into_iter().take(5) {
        let Ok(mut file) = fs::File::open(&path) else {
            continue;
        };
        let Ok(meta) = file.metadata() else {
            continue;
        };
        let start = meta.len().saturating_sub(MAX_ROLLOUT_TAIL_BYTES);
        if file.seek(SeekFrom::Start(start)).is_err() {
            continue;
        }
        let mut buf = Vec::new();
        if file
            .take(MAX_ROLLOUT_TAIL_BYTES)
            .read_to_end(&mut buf)
            .is_err()
        {
            continue;
        }
        let text = String::from_utf8_lossy(&buf);
        for line in text.lines().rev() {
            if let Some(parsed) = parse_codex_rollout_line(line) {
                return Some(parsed);
            }
        }
    }
    None
}

/// Convert Gregorian calendar date to days since Unix epoch (Howard Hinnant algorithm).
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = month;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Convert days since Unix epoch to `(year, month, day)`.
pub(crate) fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

/// Parse ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SS[.fff](Z|+HH:MM|-HH:MM)`) into Unix epoch seconds.
pub fn parse_iso8601_utc_epoch(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.len() < 19 {
        return None;
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: i64 = s[5..7].parse().ok()?;
    let day: i64 = s[8..10].parse().ok()?;
    let hour: i64 = s[11..13].parse().ok()?;
    let min: i64 = s[14..16].parse().ok()?;
    let sec: i64 = s[17..19].parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=60).contains(&sec)
    {
        return None;
    }
    let mut rest = &s[19..];
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits = after_dot.bytes().take_while(|b| b.is_ascii_digit()).count();
        rest = &after_dot[digits..];
    }
    let offset_secs = if rest.is_empty() || rest == "Z" || rest == "z" {
        0i64
    } else if (rest.starts_with('+') || rest.starts_with('-')) && rest.len() >= 6 {
        let sign = if rest.starts_with('+') { 1i64 } else { -1i64 };
        let oh: i64 = rest[1..3].parse().ok()?;
        let om: i64 = rest[4..6].parse().ok()?;
        sign * (oh * 3600 + om * 60)
    } else {
        return None;
    };
    let days = days_from_civil(year, month, day);
    Some(days * 86_400 + hour * 3600 + min * 60 + sec - offset_secs)
}

fn local_calendar_parts(epoch_secs: i64) -> (i64, i64, i64, i64, i64) {
    if let Some((y, m, d, h, min, _sec)) = crate::platform::time::local_calendar_hms(epoch_secs) {
        return (
            i64::from(y),
            i64::from(m),
            i64::from(d),
            i64::from(h),
            i64::from(min),
        );
    }
    let days = epoch_secs.div_euclid(86_400);
    let secs_of_day = epoch_secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    (y, m, d, secs_of_day / 3600, (secs_of_day % 3600) / 60)
}

/// Format Unix epoch with an explicit fixed UTC offset (seconds) as `MM-DD HH:MM`.
pub fn format_mmdd_hhmm_with_offset(epoch_secs: i64, offset_secs: i64) -> String {
    let shifted = epoch_secs + offset_secs;
    let days = shifted.div_euclid(86_400);
    let secs_of_day = shifted.rem_euclid(86_400);
    let (_, month, day) = civil_from_days(days);
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
    format!("{month:02}-{day:02} {hour:02}:{min:02}")
}

/// Format Unix epoch in the host OS local timezone as `MM-DD HH:MM`.
pub fn format_local_mmdd_hhmm(epoch_secs: i64) -> String {
    let (_, month, day, hour, min) = local_calendar_parts(epoch_secs);
    format!("{month:02}-{day:02} {hour:02}:{min:02}")
}

pub fn format_zh_countdown(now_epoch: i64, reset_epoch: i64) -> String {
    let diff = reset_epoch - now_epoch;
    if diff <= 0 {
        return "即将重置".to_owned();
    }
    let days = diff / 86_400;
    let hours = (diff % 86_400) / 3600;
    let mins = (diff % 3600) / 60;
    if days > 0 && hours > 0 {
        format!("还剩 {days}天{hours}小时")
    } else if days > 0 {
        format!("还剩 {days}天")
    } else if hours > 0 && mins > 0 {
        format!("还剩 {hours}小时{mins}分")
    } else if hours > 0 {
        format!("还剩 {hours}小时")
    } else {
        format!("还剩 {}分", mins.max(1))
    }
}

/// Format Unix epoch with an explicit fixed UTC offset (seconds) as `MM/DD HH:MM`.
pub fn format_slash_mmdd_hhmm_with_offset(epoch_secs: i64, offset_secs: i64) -> String {
    let shifted = epoch_secs + offset_secs;
    let days = shifted.div_euclid(86_400);
    let secs_of_day = shifted.rem_euclid(86_400);
    let (_, month, day) = civil_from_days(days);
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
    format!("{month:02}/{day:02} {hour:02}:{min:02}")
}

/// Format Unix epoch in the host OS local timezone as `MM/DD HH:MM`.
pub fn format_local_slash_mmdd_hhmm(epoch_secs: i64) -> String {
    let (_, month, day, hour, min) = local_calendar_parts(epoch_secs);
    format!("{month:02}/{day:02} {hour:02}:{min:02}")
}

/// Format reset time compactly with a fixed UTC offset: `HH:MM` if same day, else `MM/DD HH:MM`.
pub fn format_compact_reset_with_offset(
    reset_epoch: i64,
    now_epoch: i64,
    offset_secs: i64,
) -> String {
    let r = reset_epoch + offset_secs;
    let n = now_epoch + offset_secs;
    if r.div_euclid(86_400) == n.div_euclid(86_400) {
        let secs_of_day = r.rem_euclid(86_400);
        let hour = secs_of_day / 3600;
        let min = (secs_of_day % 3600) / 60;
        format!("{hour:02}:{min:02}")
    } else {
        format_slash_mmdd_hhmm_with_offset(reset_epoch, offset_secs)
    }
}

/// Format reset time compactly in host OS local timezone: `HH:MM` if same calendar day, else `MM/DD HH:MM`.
pub fn format_local_compact_reset(reset_epoch: i64, now_epoch: i64) -> String {
    let (ry, rm, rd, rh, rmin) = local_calendar_parts(reset_epoch);
    let (ny, nm, nd, _, _) = local_calendar_parts(now_epoch);
    if (ry, rm, rd) == (ny, nm, nd) {
        format!("{rh:02}:{rmin:02}")
    } else {
        format!("{rm:02}/{rd:02} {rh:02}:{rmin:02}")
    }
}

pub fn format_progress_bar(remaining_pct: u8) -> String {
    if remaining_pct == 0 {
        return "⬜".repeat(10);
    }
    let filled = ((u16::from(remaining_pct) + 5) / 10).clamp(1, 10) as usize;
    let block = if remaining_pct >= 50 {
        "🟩"
    } else if remaining_pct >= 20 {
        "🟨"
    } else {
        "🟥"
    };
    format!("{}{}", block.repeat(filled), "⬜".repeat(10 - filled))
}

pub fn format_window_label(window_mins: Option<u64>, default_label: &str) -> String {
    match window_mins {
        Some(300) => "5小时".to_owned(),
        Some(1440) => "24小时".to_owned(),
        Some(10080) => "周限额".to_owned(),
        Some(m) if m > 0 && m.is_multiple_of(60) => format!("{}小时", m / 60),
        Some(m) if m > 0 => format!("{m}分钟"),
        _ => default_label.to_owned(),
    }
}

pub fn is_snapshot_stale(
    now_epoch: i64,
    observed_epoch: Option<i64>,
    reset_epochs: &[Option<i64>],
) -> bool {
    if reset_epochs
        .iter()
        .flatten()
        .any(|reset| *reset < now_epoch)
    {
        return true;
    }
    observed_epoch.is_some_and(|obs| now_epoch.saturating_sub(obs) > STALE_OBSERVATION_SECS)
}

fn fraction_to_pct(val: &Value) -> Option<u8> {
    let f = val.as_f64()?;
    if !f.is_finite() {
        return None;
    }
    Some((f * 100.0).round().clamp(0.0, 100.0) as u8)
}

fn percent_to_pct(val: &Value) -> Option<u8> {
    let f = val.as_f64()?;
    if !f.is_finite() {
        return None;
    }
    Some(f.round().clamp(0.0, 100.0) as u8)
}

fn non_empty_str(val: &Value) -> Option<String> {
    val.as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

pub fn parse_agy_usage_json(raw: &str) -> Option<QuotaSnapshot> {
    let val: Value = serde_json::from_str(raw).ok()?;
    let groups = val.pointer("/command/data/groups")?.as_array()?;
    let mut snap = QuotaSnapshot::default();
    for group in groups {
        let Some(buckets) = group["buckets"].as_array() else {
            continue;
        };
        for bucket in buckets {
            let id = bucket["id"].as_str().unwrap_or("");
            let Some(remaining_pct) = fraction_to_pct(&bucket["remaining_fraction"]) else {
                continue;
            };
            let reset_time = non_empty_str(&bucket["reset_time"]);
            let reset_epoch = reset_time.as_deref().and_then(parse_iso8601_utc_epoch);
            let window_mins = match id {
                "gemini-5h" | "3p-5h" => Some(300),
                "gemini-weekly" | "3p-weekly" => Some(10080),
                _ => None,
            };
            let entry = QuotaBucket {
                remaining_pct,
                reset_time,
                reset_epoch,
                window_mins,
            };
            match id {
                "gemini-5h" => snap.agy_gemini_5h = Some(entry),
                "gemini-weekly" => snap.agy_gemini_weekly = Some(entry),
                "3p-5h" => snap.agy_claude_5h = Some(entry),
                "3p-weekly" => snap.agy_claude_weekly = Some(entry),
                _ => {}
            }
        }
    }
    Some(snap)
}

pub fn parse_grok_cache_json(raw: &str) -> Option<(QuotaBucket, Option<String>, Option<String>)> {
    let val: Value = serde_json::from_str(raw).ok()?;
    let win = val["windows"].as_array()?.first()?;
    let remaining_pct = percent_to_pct(&win["remaining_percent"])?;
    let reset_time = non_empty_str(&win["reset_time"]);
    let reset_epoch = reset_time.as_deref().and_then(parse_iso8601_utc_epoch);
    let bucket = QuotaBucket {
        remaining_pct,
        reset_time,
        reset_epoch,
        window_mins: Some(10080),
    };
    Some((
        bucket,
        non_empty_str(&val["observed_at"]),
        non_empty_str(&val["plan_type"]),
    ))
}

pub fn parse_codex_cache_json(raw: &str) -> Option<(QuotaBucket, Option<String>)> {
    let val: Value = serde_json::from_str(raw).ok()?;
    let (pct, reset_time) = if let Some(win) = val["windows"].as_array().and_then(|a| a.first()) {
        (
            percent_to_pct(&win["remaining_percent"])?,
            non_empty_str(&win["reset_time"]),
        )
    } else {
        (
            percent_to_pct(&val["remaining_percent"])?,
            non_empty_str(&val["reset_time"]),
        )
    };
    let reset_epoch = reset_time.as_deref().and_then(parse_iso8601_utc_epoch);
    Some((
        QuotaBucket {
            remaining_pct: pct,
            reset_time,
            reset_epoch,
            window_mins: None,
        },
        non_empty_str(&val["observed_at"]),
    ))
}

pub fn format_pool_badge(snap: &QuotaSnapshot, pool: QuotaPool) -> Option<String> {
    match pool {
        QuotaPool::Gemini => match (&snap.agy_gemini_5h, &snap.agy_gemini_weekly) {
            (Some(h5), Some(wk)) => Some(format!(
                "[Gemini {}%/{}%]",
                h5.remaining_pct, wk.remaining_pct
            )),
            (Some(h5), None) => Some(format!("[Gemini 5h {}%]", h5.remaining_pct)),
            (None, Some(wk)) => Some(format!("[Gemini 周 {}%]", wk.remaining_pct)),
            (None, None) => None,
        },
        QuotaPool::Claude => match (&snap.agy_claude_5h, &snap.agy_claude_weekly) {
            (Some(h5), Some(wk)) => Some(format!(
                "[Claude {}%/{}%]",
                h5.remaining_pct, wk.remaining_pct
            )),
            (Some(h5), None) => Some(format!("[Claude 5h {}%]", h5.remaining_pct)),
            (None, Some(wk)) => Some(format!("[Claude 周 {}%]", wk.remaining_pct)),
            (None, None) => None,
        },
        QuotaPool::Grok if snap.grok_stale => None,
        QuotaPool::Grok => snap
            .grok_weekly
            .as_ref()
            .map(|wk| format!("[Grok {}%]", wk.remaining_pct)),
        QuotaPool::Codex if snap.codex_stale => None,
        QuotaPool::Codex => snap
            .codex_primary
            .as_ref()
            .map(|p| format!("[Codex {}%]", p.remaining_pct)),
    }
}

pub fn pool_for_model(model: &str, runtime_kind: &str) -> QuotaPool {
    let lower = model.to_ascii_lowercase();
    if runtime_kind == "codex" {
        QuotaPool::Codex
    } else if runtime_kind == "grok" || lower.starts_with("grok-") {
        QuotaPool::Grok
    } else if lower.starts_with("claude") || lower.starts_with("gpt") {
        QuotaPool::Claude
    } else {
        QuotaPool::Gemini
    }
}

fn low_mark(pct: u8) -> &'static str {
    if pct < LOW_QUOTA_PCT { " ⚠️" } else { "" }
}

pub fn is_pool_low(snap: &QuotaSnapshot, pool: QuotaPool) -> bool {
    match pool {
        QuotaPool::Gemini => [snap.agy_gemini_5h.as_ref(), snap.agy_gemini_weekly.as_ref()]
            .into_iter()
            .flatten()
            .any(|b| b.remaining_pct < LOW_QUOTA_PCT),
        QuotaPool::Claude => [snap.agy_claude_5h.as_ref(), snap.agy_claude_weekly.as_ref()]
            .into_iter()
            .flatten()
            .any(|b| b.remaining_pct < LOW_QUOTA_PCT),
        QuotaPool::Grok => {
            !snap.grok_stale
                && snap
                    .grok_weekly
                    .as_ref()
                    .is_some_and(|b| b.remaining_pct < LOW_QUOTA_PCT)
        }
        QuotaPool::Codex => {
            !snap.codex_stale
                && snap
                    .codex_primary
                    .as_ref()
                    .is_some_and(|b| b.remaining_pct < LOW_QUOTA_PCT)
        }
    }
}

fn is_pool_healthy(snap: &QuotaSnapshot, pool: QuotaPool) -> bool {
    let buckets: Vec<&QuotaBucket> = match pool {
        QuotaPool::Gemini => [snap.agy_gemini_5h.as_ref(), snap.agy_gemini_weekly.as_ref()]
            .into_iter()
            .flatten()
            .collect(),
        QuotaPool::Claude => [snap.agy_claude_5h.as_ref(), snap.agy_claude_weekly.as_ref()]
            .into_iter()
            .flatten()
            .collect(),
        QuotaPool::Grok if snap.grok_stale => Vec::new(),
        QuotaPool::Grok => snap.grok_weekly.iter().collect(),
        QuotaPool::Codex if snap.codex_stale => Vec::new(),
        QuotaPool::Codex => snap.codex_primary.iter().collect(),
    };
    !buckets.is_empty() && buckets.iter().all(|b| b.remaining_pct >= HEALTHY_POOL_PCT)
}

pub fn alternate_healthy_pool_hint(snap: &QuotaSnapshot, low_pool: QuotaPool) -> Option<String> {
    alternate_healthy_pool_hint_in(snap, low_pool, Locale::ZhCn)
}

pub fn alternate_healthy_pool_hint_in(
    snap: &QuotaSnapshot,
    low_pool: QuotaPool,
    locale: Locale,
) -> Option<String> {
    if !is_pool_low(snap, low_pool) {
        return None;
    }
    match low_pool {
        QuotaPool::Gemini if is_pool_healthy(snap, QuotaPool::Claude) => Some(
            locale
                .pick(
                    "(Claude pool is healthy — switch anytime via /model)",
                    "（Claude 池余量充足，可随时 /model 切用）",
                )
                .to_owned(),
        ),
        QuotaPool::Claude if is_pool_healthy(snap, QuotaPool::Gemini) => Some(
            locale
                .pick(
                    "(Gemini pool is healthy — switch anytime via /model)",
                    "（Gemini 池余量充足，可随时 /model 切用）",
                )
                .to_owned(),
        ),
        _ => None,
    }
}

pub fn build_quota_refresh_components(disabled: bool) -> Value {
    build_quota_view_components_in(QuotaView::Overview, disabled, Locale::ZhCn)
}

pub fn build_quota_view_components(active: QuotaView, disabled: bool) -> Value {
    build_quota_view_components_in(active, disabled, Locale::ZhCn)
}

pub fn build_quota_view_components_in(active: QuotaView, disabled: bool, locale: Locale) -> Value {
    build_quota_view_components_filtered(active, true, true, true, disabled, locale)
}

pub fn build_quota_view_components_for_snapshot(
    snap: &QuotaSnapshot,
    active: QuotaView,
    disabled: bool,
) -> Value {
    build_quota_view_components_for_snapshot_in(snap, active, disabled, Locale::ZhCn)
}

pub fn build_quota_view_components_for_snapshot_in(
    snap: &QuotaSnapshot,
    active: QuotaView,
    disabled: bool,
    locale: Locale,
) -> Value {
    build_quota_view_components_filtered(
        active,
        snap.has_agy(),
        snap.has_codex(),
        snap.has_grok(),
        disabled,
        locale,
    )
}

fn build_quota_view_components_filtered(
    active: QuotaView,
    show_agy: bool,
    show_codex: bool,
    show_grok: bool,
    disabled: bool,
    locale: Locale,
) -> Value {
    let btn = |label: &str, view: QuotaView| {
        json!({
            "type": 2,
            "style": if active == view { 1 } else { 2 },
            "label": label,
            "custom_id": format!("bb:quota_view:{}", view.as_str()),
            "disabled": disabled
        })
    };
    let mut buttons = vec![btn(locale.pick("Overview", "总览"), QuotaView::Overview)];
    if show_agy {
        buttons.push(btn("AGY", QuotaView::Agy));
    }
    if show_codex {
        buttons.push(btn("Codex", QuotaView::Codex));
    }
    if show_grok {
        buttons.push(btn("Grok", QuotaView::Grok));
    }
    buttons.push(json!({
        "type": 2,
        "style": 2,
        "label": locale.pick("🔄 Refresh", "🔄 刷新"),
        "custom_id": format!("{QUOTA_REFRESH_CUSTOM_ID}:{}", active.as_str()),
        "disabled": disabled
    }));
    json!([{
        "type": 1,
        "components": buttons
    }])
}

pub(crate) fn pool_min_pct(snap: &QuotaSnapshot, pool: QuotaPool) -> Option<u8> {
    let buckets: Vec<&QuotaBucket> = match pool {
        QuotaPool::Gemini => [snap.agy_gemini_5h.as_ref(), snap.agy_gemini_weekly.as_ref()]
            .into_iter()
            .flatten()
            .collect(),
        QuotaPool::Claude => [snap.agy_claude_5h.as_ref(), snap.agy_claude_weekly.as_ref()]
            .into_iter()
            .flatten()
            .collect(),
        QuotaPool::Grok if snap.grok_stale => Vec::new(),
        QuotaPool::Grok => snap.grok_weekly.iter().collect(),
        QuotaPool::Codex if snap.codex_stale => Vec::new(),
        QuotaPool::Codex => [snap.codex_primary.as_ref(), snap.codex_secondary.as_ref()]
            .into_iter()
            .flatten()
            .collect(),
    };
    buckets.into_iter().map(|b| b.remaining_pct).min()
}

pub(crate) fn pool_color(snap: Option<&QuotaSnapshot>, pool: QuotaPool) -> u32 {
    let Some(min) = snap.and_then(|s| pool_min_pct(s, pool)) else {
        return COLOR_AMBER;
    };
    if min < LOW_QUOTA_PCT {
        COLOR_RED
    } else if min < WARN_QUOTA_PCT {
        COLOR_AMBER
    } else {
        COLOR_GREEN
    }
}

fn grok_heading(plan: Option<&str>) -> String {
    match plan.map(str::trim).filter(|s| !s.is_empty()) {
        Some(p)
            if p.to_ascii_lowercase().starts_with("grok")
                || p.to_ascii_lowercase().starts_with("supergrok") =>
        {
            format!("🚀 {p}")
        }
        Some(p) => format!("🚀 Grok {p}"),
        None => "🚀 Grok".to_owned(),
    }
}

fn format_window_tag_in(window_mins: Option<u64>, locale: Locale) -> &'static str {
    match (window_mins, locale) {
        (Some(m), Locale::En) if m >= 40_000 => " · Monthly",
        (Some(m), Locale::En) if m >= 7_200 => " · Weekly",
        (Some(300), Locale::En) => " · 5h",
        (Some(m), Locale::ZhCn) if m >= 40_000 => " · 月额度",
        (Some(m), Locale::ZhCn) if m >= 7_200 => " · 周额度",
        (Some(300), Locale::ZhCn) => " · 5小时",
        _ => "",
    }
}

fn format_mobile_window_block_in(
    heading: Option<&str>,
    primary: &QuotaBucket,
    five_h: Option<&QuotaBucket>,
    now_epoch: i64,
    locale: Locale,
) -> String {
    let mut lines = Vec::new();
    if let Some(h) = heading {
        lines.push(format!(
            "**{h}{}**",
            format_window_tag_in(primary.window_mins, locale)
        ));
    }
    let bar = format_progress_bar(primary.remaining_pct);
    lines.push(format!(
        "{bar} **{}%**{}",
        primary.remaining_pct,
        low_mark(primary.remaining_pct)
    ));
    if let Some(ep) = primary.reset_epoch.or_else(|| {
        primary
            .reset_time
            .as_deref()
            .and_then(parse_iso8601_utc_epoch)
    }) {
        let stamp = format_local_slash_mmdd_hhmm(ep);
        let cd = locale.format_countdown(ep - now_epoch);
        lines.push(match locale {
            Locale::En => format!("Resets {stamp} · {cd}"),
            Locale::ZhCn => format!("{stamp} 重置 · {cd}"),
        });
    }
    if let Some(f5) = five_h {
        let reset_str = f5
            .reset_epoch
            .or_else(|| f5.reset_time.as_deref().and_then(parse_iso8601_utc_epoch))
            .map(|ep| match locale {
                Locale::En => format!(" · resets {}", format_local_compact_reset(ep, now_epoch)),
                Locale::ZhCn => format!(" · {} 重置", format_local_compact_reset(ep, now_epoch)),
            })
            .unwrap_or_default();
        lines.push(match locale {
            Locale::En => format!(
                "5h: {}%{}{reset_str}",
                f5.remaining_pct,
                low_mark(f5.remaining_pct)
            ),
            Locale::ZhCn => format!(
                "5小时：{}%{}{reset_str}",
                f5.remaining_pct,
                low_mark(f5.remaining_pct)
            ),
        });
    }
    lines.join("\n")
}

fn format_stale_line_in(
    observed_epoch: Option<i64>,
    reset_epoch: Option<i64>,
    locale: Locale,
) -> String {
    let stamp = observed_epoch
        .or(reset_epoch)
        .map(format_local_mmdd_hhmm)
        .unwrap_or_else(|| locale.pick("unknown time", "未知时间").to_owned());
    match locale {
        Locale::En => format!("⚪ Snapshot stale ({stamp}, pending refresh)"),
        Locale::ZhCn => format!("⚪ 快照已过期（{stamp}，待重新采样）"),
    }
}

pub(crate) fn format_pool_detail_value_in(
    snap: &QuotaSnapshot,
    pool: QuotaPool,
    now_epoch: i64,
    locale: Locale,
) -> String {
    match pool {
        QuotaPool::Gemini => {
            if let Some(err) = &snap.agy_error {
                return match locale {
                    Locale::En => format!("⚪ Unavailable ({err})"),
                    Locale::ZhCn => format!("⚪ 暂不可用（{err}）"),
                };
            }
            match (&snap.agy_gemini_weekly, &snap.agy_gemini_5h) {
                (Some(wk), f5) => {
                    format_mobile_window_block_in(None, wk, f5.as_ref(), now_epoch, locale)
                }
                (None, Some(f5)) => {
                    format_mobile_window_block_in(None, f5, None, now_epoch, locale)
                }
                (None, None) => locale.pick("⚪ No data", "⚪ 暂无数据").to_owned(),
            }
        }
        QuotaPool::Claude => {
            if let Some(err) = &snap.agy_error {
                return match locale {
                    Locale::En => format!("⚪ Unavailable ({err})"),
                    Locale::ZhCn => format!("⚪ 暂不可用（{err}）"),
                };
            }
            match (&snap.agy_claude_weekly, &snap.agy_claude_5h) {
                (Some(wk), f5) => {
                    format_mobile_window_block_in(None, wk, f5.as_ref(), now_epoch, locale)
                }
                (None, Some(f5)) => {
                    format_mobile_window_block_in(None, f5, None, now_epoch, locale)
                }
                (None, None) => locale.pick("⚪ No data", "⚪ 暂无数据").to_owned(),
            }
        }
        QuotaPool::Codex => {
            if snap.codex_stale {
                format_stale_line_in(
                    snap.codex_observed_epoch,
                    snap.codex_primary.as_ref().and_then(|b| b.reset_epoch),
                    locale,
                )
            } else if let Some(p) = &snap.codex_primary {
                let (primary, five_h) = if p.window_mins == Some(300) {
                    match &snap.codex_secondary {
                        Some(sec) => (sec, Some(p)),
                        None => (p, None),
                    }
                } else {
                    (
                        p,
                        snap.codex_secondary
                            .as_ref()
                            .filter(|s| s.window_mins == Some(300)),
                    )
                };
                format_mobile_window_block_in(None, primary, five_h, now_epoch, locale)
            } else {
                locale.pick("⚪ No data", "⚪ 暂无数据").to_owned()
            }
        }
        QuotaPool::Grok => {
            if snap.grok_stale {
                format_stale_line_in(
                    snap.grok_observed_epoch,
                    snap.grok_weekly.as_ref().and_then(|b| b.reset_epoch),
                    locale,
                )
            } else if let Some(wk) = &snap.grok_weekly {
                format_mobile_window_block_in(None, wk, None, now_epoch, locale)
            } else {
                locale
                    .pick("⚪ Local snapshot missing", "⚪ 本地快照缺失")
                    .to_owned()
            }
        }
    }
}

pub(crate) fn format_pool_section_with_heading_in(
    snap: &QuotaSnapshot,
    pool: QuotaPool,
    now_epoch: i64,
    locale: Locale,
) -> String {
    match pool {
        QuotaPool::Gemini => {
            let title = locale.pick("💎 Gemini (AGY)", "💎 Gemini（AGY）");
            if let Some(err) = &snap.agy_error {
                return match locale {
                    Locale::En => format!("**{title}**\n⚪ Unavailable ({err})"),
                    Locale::ZhCn => format!("**{title}**\n⚪ 暂不可用（{err}）"),
                };
            }
            match (&snap.agy_gemini_weekly, &snap.agy_gemini_5h) {
                (Some(wk), f5) => {
                    format_mobile_window_block_in(Some(title), wk, f5.as_ref(), now_epoch, locale)
                }
                (None, Some(f5)) => {
                    format_mobile_window_block_in(Some(title), f5, None, now_epoch, locale)
                }
                (None, None) => {
                    format!("**{title}**\n{}", locale.pick("⚪ No data", "⚪ 暂无数据"))
                }
            }
        }
        QuotaPool::Claude => {
            let title = locale.pick("🟠 Claude & GPT (AGY)", "🟠 Claude & GPT（AGY）");
            if let Some(err) = &snap.agy_error {
                return match locale {
                    Locale::En => format!("**{title}**\n⚪ Unavailable ({err})"),
                    Locale::ZhCn => format!("**{title}**\n⚪ 暂不可用（{err}）"),
                };
            }
            match (&snap.agy_claude_weekly, &snap.agy_claude_5h) {
                (Some(wk), f5) => {
                    format_mobile_window_block_in(Some(title), wk, f5.as_ref(), now_epoch, locale)
                }
                (None, Some(f5)) => {
                    format_mobile_window_block_in(Some(title), f5, None, now_epoch, locale)
                }
                (None, None) => {
                    format!("**{title}**\n{}", locale.pick("⚪ No data", "⚪ 暂无数据"))
                }
            }
        }
        QuotaPool::Codex => {
            let head = match snap.codex_plan.as_deref() {
                Some(p) => format!("⚡ Codex {p}"),
                None => "⚡ Codex".to_owned(),
            };
            if snap.codex_stale {
                return format!(
                    "**{head}**\n{}",
                    format_stale_line_in(
                        snap.codex_observed_epoch,
                        snap.codex_primary.as_ref().and_then(|b| b.reset_epoch),
                        locale,
                    )
                );
            }
            match &snap.codex_primary {
                Some(p) => {
                    let (primary, five_h) = if p.window_mins == Some(300) {
                        match &snap.codex_secondary {
                            Some(sec) => (sec, Some(p)),
                            None => (p, None),
                        }
                    } else {
                        (
                            p,
                            snap.codex_secondary
                                .as_ref()
                                .filter(|s| s.window_mins == Some(300)),
                        )
                    };
                    format_mobile_window_block_in(Some(&head), primary, five_h, now_epoch, locale)
                }
                None => format!("**{head}**\n{}", locale.pick("⚪ No data", "⚪ 暂无数据")),
            }
        }
        QuotaPool::Grok => {
            let head = grok_heading(snap.grok_plan.as_deref());
            if snap.grok_stale {
                return format!(
                    "**{head}**\n{}",
                    format_stale_line_in(
                        snap.grok_observed_epoch,
                        snap.grok_weekly.as_ref().and_then(|b| b.reset_epoch),
                        locale,
                    )
                );
            }
            match &snap.grok_weekly {
                Some(wk) => format_mobile_window_block_in(Some(&head), wk, None, now_epoch, locale),
                None => format!(
                    "**{head}**\n{}",
                    locale.pick("⚪ Local snapshot missing", "⚪ 本地快照缺失")
                ),
            }
        }
    }
}

pub fn build_quota_embed(snap: &QuotaSnapshot, view: QuotaView) -> Value {
    build_quota_embed_at_in(snap, view, now_epoch_secs(), Locale::ZhCn)
}

pub fn build_quota_v2_panel_in(snap: &QuotaSnapshot, locale: Locale) -> Value {
    build_quota_v2_panel_at_in(snap, now_epoch_secs(), locale)
}

pub fn build_quota_v2_panel_at_in(snap: &QuotaSnapshot, now_epoch: i64, locale: Locale) -> Value {
    build_quota_v2_panel_with_remote_at_in(snap, &[], now_epoch, locale)
}

pub fn build_quota_v2_panel_with_remote_at_in(
    snap: &QuotaSnapshot,
    remote_nodes: &[(String, std::result::Result<Value, String>)],
    now_epoch: i64,
    locale: Locale,
) -> Value {
    let age = now_epoch.saturating_sub(snap.fetched_epoch).max(0);
    let footer = match locale {
        Locale::En => format!("Cached {age}s · 0-Token · Only visible to you"),
        Locale::ZhCn => format!("缓存 {age}s · 0-Token · 仅自己可见"),
    };
    let mut visible_pools = Vec::new();
    if snap.has_agy() {
        visible_pools.push(QuotaPool::Gemini);
        visible_pools.push(QuotaPool::Claude);
    }
    if snap.has_codex() {
        visible_pools.push(QuotaPool::Codex);
    }
    if snap.has_grok() {
        visible_pools.push(QuotaPool::Grok);
    }
    let refresh_row = json!({
        "type": 1,
        "components": [{
            "type": 2,
            "style": 2,
            "label": locale.pick("🔄 Refresh", "🔄 刷新"),
            "custom_id": "bb:quota_refresh:overview"
        }]
    });
    let title = locale.pick("📊 Live Quota Overview", "📊 实时额度总览");
    if visible_pools.is_empty() && remote_nodes.is_empty() {
        return crate::components_v2::card_container_v2(
            COLOR_AMBER,
            None,
            title,
            locale.pick(
                "⚪ No installed AI CLI (AGY / Codex / Grok) or local quota cache detected on this host.",
                "⚪ 本机未检测到已安装的 AI CLI（AGY / Codex / Grok）或本地额度缓存。",
            ),
            None,
            Vec::new(),
            Some(&footer),
            &[refresh_row],
        );
    }
    let mins: Vec<u8> = visible_pools
        .iter()
        .filter_map(|&p| pool_min_pct(snap, p))
        .collect();
    let any_remote_err = remote_nodes.iter().any(|(_, r)| r.is_err());
    let color = if snap.agy_error.is_some() || mins.iter().any(|&m| m < LOW_QUOTA_PCT) {
        COLOR_RED
    } else if any_remote_err
        || (snap.has_codex() && snap.codex_stale)
        || (snap.has_grok() && snap.grok_stale)
        || mins.iter().any(|&m| m < WARN_QUOTA_PCT)
    {
        COLOR_AMBER
    } else {
        COLOR_GREEN
    };
    let mut header_lines = Vec::new();
    if snap.has_agy() {
        if let Some(hint) = alternate_healthy_pool_hint_in(snap, QuotaPool::Gemini, locale) {
            header_lines.push(match locale {
                Locale::En => format!("⚠️ Gemini pool low {hint}"),
                Locale::ZhCn => format!("⚠️ Gemini 池偏低{hint}"),
            });
        } else if let Some(hint) = alternate_healthy_pool_hint_in(snap, QuotaPool::Claude, locale) {
            header_lines.push(match locale {
                Locale::En => format!("⚠️ Claude pool low {hint}"),
                Locale::ZhCn => format!("⚠️ Claude 池偏低{hint}"),
            });
        }
    }
    let mut extra = Vec::with_capacity(
        visible_pools
            .len()
            .saturating_add(remote_nodes.len())
            .saturating_mul(2),
    );
    if !remote_nodes.is_empty() {
        extra.push(crate::components_v2::text_display(
            locale.pick("**🖥️ Local Node**", "**🖥️ 本机节点**"),
        ));
    }
    if visible_pools.is_empty() {
        extra.push(crate::components_v2::text_display(locale.pick(
            "⚪ No local quota cache detected.",
            "⚪ 本机暂无额度缓存。",
        )));
    } else {
        for (idx, &p) in visible_pools.iter().enumerate() {
            if idx > 0 {
                extra.push(crate::components_v2::separator(true));
            }
            let section = format_pool_section_with_heading_in(snap, p, now_epoch, locale);
            extra.push(crate::components_v2::text_display(section));
        }
    }
    for (node_id, res) in remote_nodes {
        extra.push(crate::components_v2::separator(true));
        let block = match res {
            Ok(body) => {
                let mut lines = vec![match locale {
                    Locale::En => format!("**🖥️ Node `{node_id}`**"),
                    Locale::ZhCn => format!("**🖥️ 节点 `{node_id}`**"),
                }];
                if let Some(err) = body["agy_error"].as_str().filter(|s| !s.is_empty()) {
                    lines.push(match locale {
                        Locale::En => format!("⚪ AGY unavailable ({err})"),
                        Locale::ZhCn => format!("⚪ AGY 暂不可用（{err}）"),
                    });
                }
                if let Some(pools) = body["pools"].as_array()
                    && !pools.is_empty()
                {
                    for p in pools {
                        if let Some(sec) = p["section"].as_str() {
                            lines.push(sec.to_owned());
                        }
                    }
                } else {
                    lines.push(
                        locale
                            .pick(
                                "⚪ No cached quota on this node yet.",
                                "⚪ 该节点暂无缓存额度。",
                            )
                            .to_owned(),
                    );
                }
                lines.join("\n\n")
            }
            Err(err) => match locale {
                Locale::En => format!("**🖥️ Node `{node_id}`**\n🔴 Degraded / offline (`{err}`)"),
                Locale::ZhCn => format!("**🖥️ 节点 `{node_id}`**\n🔴 离线或超时（`{err}`）"),
            },
        };
        extra.push(crate::components_v2::text_display(block));
    }
    crate::components_v2::card_container_v2(
        color,
        None,
        title,
        &header_lines.join("\n"),
        None,
        extra,
        Some(&footer),
        &[refresh_row],
    )
}

pub fn build_quota_embed_in(snap: &QuotaSnapshot, view: QuotaView, locale: Locale) -> Value {
    build_quota_embed_at_in(snap, view, now_epoch_secs(), locale)
}

pub fn build_quota_embed_at(snap: &QuotaSnapshot, view: QuotaView, now_epoch: i64) -> Value {
    build_quota_embed_at_in(snap, view, now_epoch, Locale::ZhCn)
}

pub fn build_quota_embed_at_in(
    snap: &QuotaSnapshot,
    view: QuotaView,
    now_epoch: i64,
    locale: Locale,
) -> Value {
    let age = now_epoch.saturating_sub(snap.fetched_epoch).max(0);
    let footer = json!({
        "text": match locale {
            Locale::En => format!("Cached {age}s · 0-Token · Only visible to you"),
            Locale::ZhCn => format!("缓存 {age}s · 0-Token · 仅自己可见"),
        }
    });
    let agy_hint = alternate_healthy_pool_hint_in(snap, QuotaPool::Gemini, locale)
        .map(|h| match locale {
            Locale::En => format!("⚠️ Gemini pool low {h}"),
            Locale::ZhCn => format!("⚠️ Gemini 池偏低{h}"),
        })
        .or_else(|| {
            alternate_healthy_pool_hint_in(snap, QuotaPool::Claude, locale).map(|h| match locale {
                Locale::En => format!("⚠️ Claude pool low {h}"),
                Locale::ZhCn => format!("⚠️ Claude 池偏低{h}"),
            })
        });

    match view {
        QuotaView::Overview => {
            let mut visible_pools = Vec::new();
            if snap.has_agy() {
                visible_pools.push(QuotaPool::Gemini);
                visible_pools.push(QuotaPool::Claude);
            }
            if snap.has_codex() {
                visible_pools.push(QuotaPool::Codex);
            }
            if snap.has_grok() {
                visible_pools.push(QuotaPool::Grok);
            }
            if visible_pools.is_empty() {
                return json!({
                    "title": locale.pick("📊 Live Quota Overview", "📊 实时额度总览"),
                    "color": COLOR_AMBER,
                    "description": locale.pick(
                        "⚪ No installed AI CLI (AGY / Codex / Grok) or local quota cache detected on this host.",
                        "⚪ 本机未检测到已安装的 AI CLI（AGY / Codex / Grok）或本地额度缓存。"
                    ),
                    "footer": footer
                });
            }
            let mins: Vec<u8> = visible_pools
                .iter()
                .filter_map(|&p| pool_min_pct(snap, p))
                .collect();
            let color = if snap.agy_error.is_some() || mins.iter().any(|&m| m < LOW_QUOTA_PCT) {
                COLOR_RED
            } else if (snap.has_codex() && snap.codex_stale)
                || (snap.has_grok() && snap.grok_stale)
                || mins.iter().any(|&m| m < WARN_QUOTA_PCT)
            {
                COLOR_AMBER
            } else {
                COLOR_GREEN
            };
            let mut sections = Vec::new();
            if snap.has_agy()
                && let Some(hint) = agy_hint
            {
                sections.push(hint);
            }
            for p in visible_pools {
                sections.push(format_pool_section_with_heading_in(
                    snap, p, now_epoch, locale,
                ));
            }
            json!({
                "title": locale.pick("📊 Live Quota Overview", "📊 实时额度总览"),
                "color": color,
                "description": sections.join("\n\n"),
                "footer": footer
            })
        }
        QuotaView::Agy => {
            let color = if snap.agy_error.is_some()
                || is_pool_low(snap, QuotaPool::Gemini)
                || is_pool_low(snap, QuotaPool::Claude)
            {
                COLOR_RED
            } else if pool_min_pct(snap, QuotaPool::Gemini).is_some_and(|m| m < WARN_QUOTA_PCT)
                || pool_min_pct(snap, QuotaPool::Claude).is_some_and(|m| m < WARN_QUOTA_PCT)
            {
                COLOR_AMBER
            } else {
                COLOR_GREEN
            };
            let mut sections = Vec::new();
            if let Some(hint) = agy_hint {
                sections.push(hint);
            }
            sections.push(format_pool_section_with_heading_in(
                snap,
                QuotaPool::Gemini,
                now_epoch,
                locale,
            ));
            sections.push(format_pool_section_with_heading_in(
                snap,
                QuotaPool::Claude,
                now_epoch,
                locale,
            ));
            json!({
                "title": locale.pick("💎 AGY Quota Details", "💎 AGY 额度详情"),
                "color": color,
                "description": sections.join("\n\n"),
                "footer": footer
            })
        }
        QuotaView::Codex => {
            let color = if snap.codex_stale {
                COLOR_AMBER
            } else {
                pool_color(Some(snap), QuotaPool::Codex)
            };
            let mut desc =
                format_pool_section_with_heading_in(snap, QuotaPool::Codex, now_epoch, locale);
            if !snap.codex_stale
                && let Some(obs) = snap.codex_observed_epoch
            {
                let stamp = format_local_slash_mmdd_hhmm(obs);
                desc.push_str(&match locale {
                    Locale::En => format!("\nSampled: {stamp}"),
                    Locale::ZhCn => format!("\n数据采样：{stamp}"),
                });
            }
            let title = match (snap.codex_plan.as_deref(), locale) {
                (Some(p), Locale::En) => format!("⚡ Codex Quota Details ({p})"),
                (None, Locale::En) => "⚡ Codex Quota Details".to_owned(),
                (Some(p), Locale::ZhCn) => format!("⚡ Codex 额度详情（{p}）"),
                (None, Locale::ZhCn) => "⚡ Codex 额度详情".to_owned(),
            };
            json!({
                "title": title,
                "color": color,
                "description": desc,
                "footer": footer
            })
        }
        QuotaView::Grok => {
            let color = if snap.grok_stale {
                COLOR_AMBER
            } else {
                pool_color(Some(snap), QuotaPool::Grok)
            };
            let mut desc =
                format_pool_section_with_heading_in(snap, QuotaPool::Grok, now_epoch, locale);
            if !snap.grok_stale
                && let Some(obs) = snap.grok_observed_epoch
            {
                let stamp = format_local_slash_mmdd_hhmm(obs);
                desc.push_str(&match locale {
                    Locale::En => format!("\nSampled: {stamp}"),
                    Locale::ZhCn => format!("\n数据采样：{stamp}"),
                });
            }
            let title = match (snap.grok_plan.as_deref(), locale) {
                (Some(p), Locale::En) => format!("🚀 Grok Quota Details ({p})"),
                (None, Locale::En) => "🚀 Grok Quota Details".to_owned(),
                (Some(p), Locale::ZhCn) => format!("🚀 Grok 额度详情（{p}）"),
                (None, Locale::ZhCn) => "🚀 Grok 额度详情".to_owned(),
            };
            json!({
                "title": title,
                "color": color,
                "description": desc,
                "footer": footer
            })
        }
    }
}

fn format_bar_line(label: &str, bucket: &QuotaBucket, now_epoch: i64) -> String {
    let bar = format_progress_bar(bucket.remaining_pct);
    let reset_part = bucket
        .reset_epoch
        .or_else(|| {
            bucket
                .reset_time
                .as_deref()
                .and_then(parse_iso8601_utc_epoch)
        })
        .map(|ep| {
            format!(
                " · {} 重置 · {}",
                format_local_mmdd_hhmm(ep),
                format_zh_countdown(now_epoch, ep)
            )
        })
        .unwrap_or_default();
    format!(
        "{label} `{bar}` **{}%**{}{reset_part}",
        bucket.remaining_pct,
        low_mark(bucket.remaining_pct)
    )
}

fn format_stale_line(observed_epoch: Option<i64>, reset_epoch: Option<i64>) -> String {
    let stamp = observed_epoch
        .or(reset_epoch)
        .map(format_local_mmdd_hhmm)
        .unwrap_or_else(|| "未知时间".to_owned());
    format!("⚪ 快照已过期（{stamp}，待重新采样）")
}

pub fn format_quota_card(snap: &QuotaSnapshot) -> String {
    format_quota_card_at(snap, now_epoch_secs())
}

pub fn format_quota_card_at(snap: &QuotaSnapshot, now_epoch: i64) -> String {
    let mut lines = vec!["**0-Token 实时额度总览**".to_owned()];
    let mut hints = Vec::new();
    let show_agy = snap.has_agy();
    let show_codex = snap.has_codex();
    let show_grok = snap.has_grok();

    if !show_agy && !show_codex && !show_grok {
        lines.push(String::new());
        lines.push(
            "⚪ 本机未检测到已安装的 AI CLI（AGY / Codex / Grok）或本地额度缓存。".to_owned(),
        );
    }

    if show_agy {
        // 1. Gemini (AGY)
        lines.push(String::new());
        lines.push("💎 **Gemini（AGY）**".to_owned());
        if let Some(err) = &snap.agy_error {
            lines.push(format!("⚪ 暂不可用（{err}）"));
        } else {
            if let Some(b) = &snap.agy_gemini_5h {
                lines.push(format_bar_line("5小时", b, now_epoch));
            }
            if let Some(b) = &snap.agy_gemini_weekly {
                lines.push(format_bar_line("周限额", b, now_epoch));
            }
            if snap.agy_gemini_5h.is_none() && snap.agy_gemini_weekly.is_none() {
                lines.push("⚪ 暂无数据".to_owned());
            }
        }

        // 2. Claude & GPT (AGY)
        lines.push(String::new());
        lines.push("🟠 **Claude & GPT（AGY）**".to_owned());
        if let Some(err) = &snap.agy_error {
            lines.push(format!("⚪ 暂不可用（{err}）"));
        } else {
            if let Some(b) = &snap.agy_claude_5h {
                lines.push(format_bar_line("5小时", b, now_epoch));
            }
            if let Some(b) = &snap.agy_claude_weekly {
                lines.push(format_bar_line("周限额", b, now_epoch));
            }
            if snap.agy_claude_5h.is_none() && snap.agy_claude_weekly.is_none() {
                lines.push("⚪ 暂无数据".to_owned());
            }
            if let Some(h) = alternate_healthy_pool_hint(snap, QuotaPool::Gemini) {
                hints.push(format!("Gemini 池偏低{h}"));
            } else if let Some(h) = alternate_healthy_pool_hint(snap, QuotaPool::Claude) {
                hints.push(format!("Claude 池偏低{h}"));
            }
        }
    }

    if show_codex {
        // 3. Codex
        lines.push(String::new());
        let codex_plan = snap
            .codex_plan
            .as_deref()
            .map(|p| format!("（{p}）"))
            .unwrap_or_default();
        lines.push(format!("⚡ **Codex{codex_plan}**"));
        if snap.codex_stale {
            lines.push(format_stale_line(
                snap.codex_observed_epoch,
                snap.codex_primary.as_ref().and_then(|b| b.reset_epoch),
            ));
        } else if let Some(p) = &snap.codex_primary {
            let lbl = format_window_label(p.window_mins, "主窗口");
            lines.push(format_bar_line(&lbl, p, now_epoch));
            if let Some(sec) = &snap.codex_secondary {
                let slbl = format_window_label(sec.window_mins, "副窗口");
                lines.push(format_bar_line(&slbl, sec, now_epoch));
            }
        } else {
            lines.push("⚪ 暂无数据".to_owned());
        }
    }

    if show_grok {
        // 4. Grok
        lines.push(String::new());
        let grok_plan = snap
            .grok_plan
            .as_deref()
            .map(|p| format!("（{p}）"))
            .unwrap_or_default();
        lines.push(format!("𝕏 **Grok{grok_plan}**"));
        if snap.grok_stale {
            lines.push(format_stale_line(
                snap.grok_observed_epoch,
                snap.grok_weekly.as_ref().and_then(|b| b.reset_epoch),
            ));
        } else if let Some(wk) = &snap.grok_weekly {
            let lbl = format_window_label(wk.window_mins, "周限额");
            lines.push(format_bar_line(&lbl, wk, now_epoch));
        } else {
            lines.push("⚪ 本地快照缺失".to_owned());
        }
    }

    if !hints.is_empty() {
        lines.push(String::new());
        for hint in hints {
            lines.push(format!("⚠️ {hint}"));
        }
    }

    let age = now_epoch.saturating_sub(snap.fetched_epoch).max(0);
    lines.push(format!(
        "-# 缓存 {age}s · 仅自己可见 · 无自动切换/无额外扣费"
    ));
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_quota_payloads_and_format_badges() {
        let agy_raw = json!({
            "command": {
                "data": {
                    "groups": [
                        {
                            "name": "Gemini Models",
                            "buckets": [
                                {"id":"gemini-5h","remaining_fraction":0.7072,"reset_time":"2026-12-25T14:28:00Z"},
                                {"id":"gemini-weekly","remaining_fraction":0.7921,"reset_time":"2026-12-27T00:48:01Z"}
                            ]
                        },
                        {
                            "name": "Claude and GPT models",
                            "buckets": [
                                {"id":"3p-5h","remaining_fraction":1.0},
                                {"id":"3p-weekly","remaining_fraction":0.995}
                            ]
                        }
                    ]
                }
            }
        })
        .to_string();
        let mut snap = parse_agy_usage_json(&agy_raw).unwrap();
        assert_eq!(snap.agy_gemini_5h.as_ref().unwrap().remaining_pct, 71);
        assert_eq!(snap.agy_gemini_weekly.as_ref().unwrap().remaining_pct, 79);
        assert_eq!(snap.agy_claude_5h.as_ref().unwrap().remaining_pct, 100);
        assert_eq!(snap.agy_claude_weekly.as_ref().unwrap().remaining_pct, 100);

        let grok_raw = json!({
            "plan_type":"ultra",
            "observed_at":"2026-12-25T12:00:00Z",
            "windows":[{"id":"weekly","remaining_percent":91.53,"reset_time":"2026-12-30T12:00:00Z"}]
        })
        .to_string();
        let (gw, obs, plan) = parse_grok_cache_json(&grok_raw).unwrap();
        snap.grok_weekly = Some(gw);
        snap.grok_observed_at = obs;
        snap.grok_plan = plan;

        let codex_raw = json!({
            "observed_at":"2026-12-25T12:01:00Z",
            "windows":[{"remaining_percent":84.2,"reset_time":"2026-12-26T00:00:00Z"}]
        })
        .to_string();
        let (cw, cobs) = parse_codex_cache_json(&codex_raw).unwrap();
        snap.codex_primary = Some(cw);
        snap.codex_observed_at = cobs;

        assert_eq!(
            format_pool_badge(&snap, QuotaPool::Gemini).as_deref(),
            Some("[Gemini 71%/79%]")
        );
        assert_eq!(
            format_pool_badge(&snap, QuotaPool::Claude).as_deref(),
            Some("[Claude 100%/100%]")
        );
        assert_eq!(
            format_pool_badge(&snap, QuotaPool::Grok).as_deref(),
            Some("[Grok 92%]")
        );
        assert_eq!(
            format_pool_badge(&snap, QuotaPool::Codex).as_deref(),
            Some("[Codex 84%]")
        );
        let now = parse_iso8601_utc_epoch("2026-12-25T13:00:00Z").unwrap();
        let card = format_quota_card_at(&snap, now);
        assert!(card.contains("💎 **Gemini（AGY）**"));
        assert!(card.contains("🟠 **Claude & GPT（AGY）**"));
        assert!(card.contains("⚡ **Codex**"));
        assert!(card.contains("𝕏 **Grok（ultra）**"));
        assert!(card.contains("🟩🟩🟩🟩🟩🟩🟩⬜⬜⬜"));
        let weekly_ep = parse_iso8601_utc_epoch("2026-12-27T00:48:01Z").unwrap();
        let h5_ep = parse_iso8601_utc_epoch("2026-12-25T14:28:00Z").unwrap();
        let weekly_dash = format_local_mmdd_hhmm(weekly_ep);
        let weekly_slash = format_local_slash_mmdd_hhmm(weekly_ep);
        let h5_compact = format_local_compact_reset(h5_ep, now);
        assert!(card.contains(&format!("{weekly_dash} 重置 · 还剩 1天11小时")));
        assert!(!card.contains("00:48:01Z"));
        let embed = build_quota_embed_at(&snap, QuotaView::Overview, now);
        let desc = embed["description"].as_str().unwrap();
        assert!(desc.contains(&format!(
            "**💎 Gemini（AGY） · 周额度**\n🟩🟩🟩🟩🟩🟩🟩🟩⬜⬜ **79%**\n{weekly_slash} 重置 · 还剩 1天11小时\n5小时：71% · {h5_compact} 重置"
        )));
        assert!(desc.contains("**🚀 Grok ultra · 周额度**"));
        let comps = build_quota_refresh_components(false);
        assert_eq!(
            comps[0]["components"][4]["custom_id"],
            "bb:quota_refresh:overview"
        );
    }

    #[test]
    fn time_bar_codex_parsers_and_stale_snapshot_detection() {
        let ep = parse_iso8601_utc_epoch("2026-12-27T00:48:01Z").unwrap();
        assert_eq!(format_mmdd_hhmm_with_offset(ep, 8 * 3600), "12-27 08:48");
        assert_eq!(
            format_slash_mmdd_hhmm_with_offset(ep, 8 * 3600),
            "12/27 08:48"
        );
        assert_eq!(format_mmdd_hhmm_with_offset(ep, 0), "12-27 00:48");
        assert_eq!(format_slash_mmdd_hhmm_with_offset(ep, 0), "12/27 00:48");
        assert_eq!(format_mmdd_hhmm_with_offset(ep, -5 * 3600), "12-26 19:48");
        assert_eq!(
            format_slash_mmdd_hhmm_with_offset(ep, -5 * 3600),
            "12/26 19:48"
        );
        let now = parse_iso8601_utc_epoch("2026-12-25T13:00:00Z").unwrap();
        let same_day = parse_iso8601_utc_epoch("2026-12-27T02:30:00Z").unwrap();
        assert_eq!(format_compact_reset_with_offset(same_day, ep, 0), "02:30");
        assert_eq!(
            format_compact_reset_with_offset(same_day, ep, -5 * 3600),
            "21:30"
        );
        assert_eq!(
            format_compact_reset_with_offset(same_day, ep, 8 * 3600),
            "10:30"
        );
        let next_day_utc = parse_iso8601_utc_epoch("2026-12-27T23:30:00Z").unwrap();
        assert_eq!(
            format_compact_reset_with_offset(next_day_utc, ep, 0),
            "23:30"
        );
        assert_eq!(
            format_compact_reset_with_offset(next_day_utc, ep, 8 * 3600),
            "12/28 07:30"
        );
        // Host-local formatters match local_calendar_parts on any timezone.
        let (_, m, d, h, min) = local_calendar_parts(ep);
        assert_eq!(
            format_local_mmdd_hhmm(ep),
            format!("{m:02}-{d:02} {h:02}:{min:02}")
        );
        assert_eq!(
            format_local_slash_mmdd_hhmm(ep),
            format!("{m:02}/{d:02} {h:02}:{min:02}")
        );
        let (_, m2, d2, h2, min2) = local_calendar_parts(same_day);
        if (m, d) == (m2, d2) {
            assert_eq!(
                format_local_compact_reset(same_day, ep),
                format!("{h2:02}:{min2:02}")
            );
        } else {
            assert_eq!(
                format_local_compact_reset(same_day, ep),
                format!("{m2:02}/{d2:02} {h2:02}:{min2:02}")
            );
        }
        assert_eq!(format_zh_countdown(now, ep), "还剩 1天11小时");
        assert_eq!(format_zh_countdown(now, now - 10), "即将重置");
        assert_eq!(format_progress_bar(0), "⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜");
        assert_eq!(format_progress_bar(15), "🟥🟥⬜⬜⬜⬜⬜⬜⬜⬜");
        assert_eq!(format_progress_bar(35), "🟨🟨🟨🟨⬜⬜⬜⬜⬜⬜");
        assert_eq!(format_progress_bar(71), "🟩🟩🟩🟩🟩🟩🟩⬜⬜⬜");
        assert_eq!(format_progress_bar(79), "🟩🟩🟩🟩🟩🟩🟩🟩⬜⬜");
        assert_eq!(format_progress_bar(100), "🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩");

        let rpc = r#"{"id":2,"result":{"rateLimits":{"planType":"pro","primary":{"usedPercent":6,"windowDurationMins":10080,"resetsAt":1798769029},"secondary":{"usedPercent":25,"windowDurationMins":300,"resetsAt":1798220000}}}}"#;
        let (p, s, plan) = parse_codex_app_server_response(rpc).unwrap();
        assert_eq!(p.remaining_pct, 94);
        assert_eq!(p.window_mins, Some(10080));
        assert_eq!(s.unwrap().remaining_pct, 75);
        assert_eq!(plan.as_deref(), Some("pro"));

        let dir =
            std::env::temp_dir().join(format!("batonbird-codex-rollout-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sub = dir.join("2026/12/25");
        fs::create_dir_all(&sub).unwrap();
        let line = r#"{"timestamp":"2026-12-25T10:41:15.590Z","type":"event_msg","payload":{"type":"token_count","rate_limits":{"plan_type":"pro","primary":{"used_percent":12.0,"window_minutes":10080,"resets_at":1798769029},"secondary":null}}}"#;
        fs::write(sub.join("rollout-abc.jsonl"), format!("{line}\n")).unwrap();
        let (rp, rs, rplan, robs) = read_codex_rollout_quota(&dir).unwrap();
        assert_eq!(rp.remaining_pct, 88);
        assert!(rs.is_none());
        assert_eq!(rplan.as_deref(), Some("pro"));
        assert!(robs.is_some());
        let _ = fs::remove_dir_all(&dir);

        // Stale by reset_time < now or observed > 24h omits badge & renders honest placeholder.
        let old_obs = parse_iso8601_utc_epoch("2026-12-15T16:47:14Z").unwrap();
        assert!(is_snapshot_stale(now, Some(old_obs), &[None]));
        assert!(is_snapshot_stale(now, Some(now), &[Some(now - 1)]));
        assert!(!is_snapshot_stale(
            now,
            Some(now - 300),
            &[Some(now + 3600)]
        ));

        let stale_snap = QuotaSnapshot {
            fetched_epoch: now,
            grok_weekly: Some(QuotaBucket {
                remaining_pct: 91,
                reset_time: None,
                reset_epoch: Some(old_obs + 604_800),
                window_mins: Some(10080),
            }),
            grok_observed_epoch: Some(old_obs),
            grok_plan: Some("ultra".to_owned()),
            grok_stale: true,
            codex_primary: Some(QuotaBucket {
                remaining_pct: 50,
                reset_time: None,
                reset_epoch: Some(now - 60),
                window_mins: Some(10080),
            }),
            codex_observed_epoch: Some(old_obs),
            codex_stale: true,
            ..QuotaSnapshot::default()
        };
        assert_eq!(format_pool_badge(&stale_snap, QuotaPool::Grok), None);
        assert_eq!(format_pool_badge(&stale_snap, QuotaPool::Codex), None);
        let stale_card = format_quota_card_at(&stale_snap, now);
        let old_obs_local = format_local_mmdd_hhmm(old_obs);
        assert!(stale_card.contains(&format!("⚪ 快照已过期（{old_obs_local}，待重新采样）")));
        assert!(!stale_card.contains("91%"));
        assert!(!stale_card.contains("50%"));
    }

    #[test]
    fn quota_store_cached_latest_preserves_stale_snapshot_for_swr() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-swr-quota-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let store = QuotaStore::new(
            Duration::from_secs(60),
            None,
            dir.join("missing-grok.json"),
            dir.join("missing-codex.json"),
        );
        assert!(store.cached_latest().is_none());
        assert!(store.cached_if_fresh().is_none());

        let snap = QuotaSnapshot {
            fetched_epoch: now_epoch_secs() - 120,
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 64,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            ..QuotaSnapshot::default()
        };
        store.seed_stale_cache_for_test(snap.clone());
        assert!(store.cached_if_fresh().is_none());
        let (latest, is_fresh) = store.cached_latest().expect("stale retained");
        assert!(!is_fresh);
        assert_eq!(latest.agy_gemini_weekly.unwrap().remaining_pct, 64);

        store.seed_cache_for_test(snap);
        let (_, is_fresh_now) = store.cached_latest().unwrap();
        assert!(is_fresh_now);
        assert!(store.cached_if_fresh().is_some());
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn quota_auto_visibility_for_agy_only_codex_only_all_three_and_empty_host() {
        use std::os::unix::fs::PermissionsExt;

        let base = std::env::temp_dir().join(format!(
            "batonbird-hetero-quota-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let now = now_epoch_secs();
        let future_iso = "2099-01-02T00:00:00Z";
        let future_epoch = parse_iso8601_utc_epoch(future_iso).unwrap();

        // 1. AGY-only host via real collect_now() with mock `agy` executable
        let agy_bin = base.join("mock-agy");
        let agy_payload = json!({
            "command": {
                "data": {
                    "groups": [
                        {
                            "buckets": [
                                {"id": "gemini-5h", "remaining_fraction": 0.85, "reset_time": future_iso},
                                {"id": "gemini-weekly", "remaining_fraction": 0.72, "reset_time": future_iso}
                            ]
                        },
                        {
                            "buckets": [
                                {"id": "3p-5h", "remaining_fraction": 0.90, "reset_time": future_iso},
                                {"id": "3p-weekly", "remaining_fraction": 0.88, "reset_time": future_iso}
                            ]
                        }
                    ]
                }
            }
        });
        fs::write(&agy_bin, format!("#!/bin/sh\necho '{}'\n", agy_payload)).unwrap();
        fs::set_permissions(&agy_bin, fs::Permissions::from_mode(0o755)).unwrap();

        let agy_store = QuotaStore::new(
            Duration::from_secs(60),
            Some(agy_bin),
            base.join("missing-grok.json"),
            base.join("missing-codex.json"),
        );
        let agy_snap = agy_store.force_refresh();
        assert!(agy_snap.has_agy());
        assert!(!agy_snap.has_codex());
        assert!(!agy_snap.has_grok());
        assert!(agy_snap.agy_error.is_none());

        for locale in [Locale::ZhCn, Locale::En] {
            let emb = build_quota_embed_at_in(&agy_snap, QuotaView::Overview, now, locale);
            assert_eq!(emb["color"], COLOR_GREEN);
            let desc = emb["description"].as_str().unwrap();
            assert!(desc.contains("Gemini"));
            assert!(desc.contains("Claude"));
            assert!(!desc.contains("Codex"));
            assert!(!desc.contains("Grok"));
            assert!(!desc.contains("未配置 agy 路径"));
            assert!(!desc.contains("暂无数据"));
            assert!(!desc.contains("本地快照缺失"));
            let comps = build_quota_view_components_for_snapshot_in(
                &agy_snap,
                QuotaView::Overview,
                false,
                locale,
            );
            let labels: Vec<&str> = comps[0]["components"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c["label"].as_str().unwrap())
                .collect();
            assert_eq!(labels.len(), 3);
            assert_eq!(labels[1], "AGY");
        }
        let agy_card = format_quota_card_at(&agy_snap, now);
        assert!(agy_card.contains("Gemini"));
        assert!(agy_card.contains("Claude"));
        assert!(!agy_card.contains("Codex"));
        assert!(!agy_card.contains("Grok"));

        // 2. Codex-only host via real collect_now() with cache and no agy/grok
        let sessions_dir = base.join("codex-sessions");
        let day_dir = sessions_dir.join("2026/12/26");
        fs::create_dir_all(&day_dir).unwrap();
        let rollout_line = json!({
            "timestamp": "2026-12-26T00:00:00Z",
            "type": "event_msg",
            "payload": {
                "type": "token_count",
                "rate_limits": {
                    "plan_type": "pro",
                    "primary": {"used_percent": 15.0, "window_minutes": 10080, "resets_at": future_epoch},
                    "secondary": {"used_percent": 10.0, "window_minutes": 300, "resets_at": future_epoch}
                }
            }
        });
        let codex_cache = base.join("codex-cache.json");
        fs::write(
            &codex_cache,
            json!({
                "windows": [{"remaining_percent": 82.0, "reset_time": future_iso}]
            })
            .to_string(),
        )
        .unwrap();
        fs::write(
            day_dir.join("rollout-only.jsonl"),
            format!("{rollout_line}\n"),
        )
        .unwrap();

        let mut codex_store = QuotaStore::new(
            Duration::from_secs(60),
            None,
            base.join("missing-grok.json"),
            codex_cache,
        );
        let codex_snap = codex_store.force_refresh();
        assert!(!codex_snap.has_agy());
        assert!(codex_snap.has_codex());
        assert!(!codex_snap.has_grok());
        assert!(codex_snap.agy_error.is_none());

        for locale in [Locale::ZhCn, Locale::En] {
            let emb = build_quota_embed_at_in(&codex_snap, QuotaView::Overview, now, locale);
            assert_eq!(emb["color"], COLOR_GREEN);
            let desc = emb["description"].as_str().unwrap();
            assert!(desc.contains("Codex"));
            assert!(!desc.contains("Gemini"));
            assert!(!desc.contains("Claude"));
            assert!(!desc.contains("Grok"));
            assert!(!desc.contains("未配置 agy 路径"));
            let comps = build_quota_view_components_for_snapshot_in(
                &codex_snap,
                QuotaView::Overview,
                false,
                locale,
            );
            let labels: Vec<&str> = comps[0]["components"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c["label"].as_str().unwrap())
                .collect();
            assert_eq!(labels.len(), 3);
            assert_eq!(labels[1], "Codex");
        }
        let codex_card = format_quota_card_at(&codex_snap, now);
        assert!(codex_card.contains("Codex"));
        assert!(!codex_card.contains("Gemini"));
        assert!(!codex_card.contains("Claude"));
        assert!(!codex_card.contains("Grok"));

        // Also ensure collect_now() reads rollout dir without emitting agy_error when agy is absent.
        codex_store.codex_sessions_dir = Some(sessions_dir);
        codex_store.codex_cache_paths = Vec::new();
        let rollout_snap = codex_store.force_refresh();
        assert!(!rollout_snap.has_agy());
        assert!(rollout_snap.has_codex());
        assert!(!rollout_snap.has_grok());
        assert!(rollout_snap.agy_error.is_none());

        // 3. All 3 engines installed
        let all_snap = QuotaSnapshot {
            fetched_epoch: now,
            agy_detected: true,
            codex_detected: true,
            grok_detected: true,
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 80,
                reset_time: None,
                reset_epoch: Some(future_epoch),
                window_mins: Some(10_080),
            }),
            agy_claude_weekly: Some(QuotaBucket {
                remaining_pct: 90,
                reset_time: None,
                reset_epoch: Some(future_epoch),
                window_mins: Some(10_080),
            }),
            codex_primary: Some(QuotaBucket {
                remaining_pct: 75,
                reset_time: None,
                reset_epoch: Some(future_epoch),
                window_mins: Some(10_080),
            }),
            grok_weekly: Some(QuotaBucket {
                remaining_pct: 70,
                reset_time: None,
                reset_epoch: Some(future_epoch),
                window_mins: Some(10_080),
            }),
            ..QuotaSnapshot::default()
        };
        let all_emb = build_quota_embed_at_in(&all_snap, QuotaView::Overview, now, Locale::ZhCn);
        assert_eq!(all_emb["color"], COLOR_GREEN);
        let all_desc = all_emb["description"].as_str().unwrap();
        assert!(all_desc.contains("Gemini"));
        assert!(all_desc.contains("Claude"));
        assert!(all_desc.contains("Codex"));
        assert!(all_desc.contains("Grok"));
        let all_btns = build_quota_view_components_for_snapshot_in(
            &all_snap,
            QuotaView::Overview,
            false,
            Locale::En,
        );
        assert_eq!(all_btns[0]["components"].as_array().unwrap().len(), 5);

        // 4. Zero engines installed
        let empty_store = QuotaStore::new(
            Duration::from_secs(60),
            None,
            base.join("missing-grok.json"),
            base.join("missing-codex.json"),
        );
        let empty_snap = empty_store.force_refresh();
        assert!(!empty_snap.has_agy());
        assert!(!empty_snap.has_codex());
        assert!(!empty_snap.has_grok());
        assert!(empty_snap.agy_error.is_none());
        let empty_emb = build_quota_embed_at_in(&empty_snap, QuotaView::Overview, now, Locale::En);
        assert_eq!(empty_emb["color"], COLOR_AMBER);
        assert!(
            empty_emb["description"]
                .as_str()
                .unwrap()
                .contains("No installed AI CLI")
        );
        let empty_btns = build_quota_view_components_for_snapshot_in(
            &empty_snap,
            QuotaView::Overview,
            false,
            Locale::En,
        );
        assert_eq!(empty_btns[0]["components"].as_array().unwrap().len(), 2);

        let empty_card = format_quota_card_at(&empty_snap, now);
        assert!(empty_card.contains("未检测到已安装的 AI CLI"));

        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn grok_pty_probe_false_skips_binary_and_uses_cache() {
        let base =
            std::env::temp_dir().join(format!("batonbird-grok-probe-off-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let marker = base.join("should-not-exist");
        let fake_grok = base.join("fake-grok.sh");
        fs::write(
            &fake_grok,
            format!("#!/bin/sh\ntouch '{}'\nexit 1\n", marker.display()),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = fs::metadata(&fake_grok).unwrap().permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&fake_grok, perms).unwrap();
        }
        let grok_cache = base.join("grok.json");
        let now_s = "2026-12-26T14:00:00Z";
        let reset_s = "2027-01-01T00:00:00Z";
        fs::write(
            &grok_cache,
            format!(
                r#"{{"windows":[{{"remaining_percent":64,"reset_time":"{reset_s}"}}],"observed_at":"{now_s}","plan_type":"SuperGrok"}}"#
            ),
        )
        .unwrap();

        let mut store = QuotaStore::new(
            Duration::from_secs(60),
            None,
            grok_cache,
            base.join("missing-codex.json"),
        );
        store.grok_executable = Some(fake_grok);
        store.grok_pty_probe = false;
        let snap = store.force_refresh();
        assert!(
            !marker.exists(),
            "grok_pty_probe=false must never spawn grok binary"
        );
        assert_eq!(snap.grok_weekly.as_ref().map(|b| b.remaining_pct), Some(64));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn quota_v2_panel_renders_flat_pool_sections_without_collapsibles() {
        let now = 1_700_000_000;
        let snap = QuotaSnapshot {
            fetched_epoch: now - 10,
            agy_detected: true,
            codex_detected: true,
            grok_detected: true,
            agy_gemini_5h: Some(QuotaBucket {
                remaining_pct: 12,
                reset_time: None,
                reset_epoch: Some(now + 3600),
                window_mins: Some(300),
            }),
            agy_gemini_weekly: None,
            agy_claude_5h: Some(QuotaBucket {
                remaining_pct: 85,
                reset_time: None,
                reset_epoch: Some(now + 3600),
                window_mins: Some(300),
            }),
            agy_claude_weekly: None,
            agy_error: None,
            grok_weekly: Some(QuotaBucket {
                remaining_pct: 90,
                reset_time: None,
                reset_epoch: Some(now + 86400),
                window_mins: Some(10080),
            }),
            grok_observed_at: None,
            grok_observed_epoch: Some(now),
            grok_plan: None,
            grok_stale: true,
            codex_primary: Some(QuotaBucket {
                remaining_pct: 70,
                reset_time: None,
                reset_epoch: Some(now + 3600),
                window_mins: Some(300),
            }),
            codex_secondary: None,
            codex_plan: None,
            codex_observed_at: None,
            codex_observed_epoch: Some(now),
            codex_stale: false,
        };
        let v2 = build_quota_v2_panel_at_in(&snap, now, Locale::En);
        assert!(
            crate::components_v2::count_v2_components(&v2)
                <= crate::components_v2::MAX_V2_COMPONENTS
        );
        let children = v2[0]["components"].as_array().unwrap();
        assert!(
            children.iter().all(|c| c["type"] != 24),
            "flat /quota panel must not emit collapsible type:24 drawers"
        );
        let all_text = children
            .iter()
            .filter(|c| c["type"] == 10)
            .filter_map(|c| c["content"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        for expected in [
            "Gemini (AGY)",
            "Claude & GPT (AGY)",
            "Codex",
            "Grok",
            "12%",
            "85%",
            "70%",
            "Resets ",
            "Snapshot stale",
        ] {
            assert!(
                all_text.contains(expected),
                "missing `{expected}` in flat EN panel:\n{all_text}"
            );
        }
        assert!(
            all_text.contains('🟥') && all_text.contains('🟩'),
            "expected progress bar squares directly in flat EN panel:\n{all_text}"
        );

        let v2_zh = build_quota_v2_panel_at_in(&snap, now, Locale::ZhCn);
        assert!(
            crate::components_v2::count_v2_components(&v2_zh)
                <= crate::components_v2::MAX_V2_COMPONENTS
        );
        let children_zh = v2_zh[0]["components"].as_array().unwrap();
        assert!(children_zh.iter().all(|c| c["type"] != 24));
        let all_text_zh = children_zh
            .iter()
            .filter(|c| c["type"] == 10)
            .filter_map(|c| c["content"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(all_text_zh.contains("重置"), "{all_text_zh}");
        assert!(all_text_zh.contains("快照已过期"), "{all_text_zh}");
    }

    #[test]
    fn stray_unconfigured_codex_binary_is_hidden_and_disabled_pools_strip_cache() {
        let dir = std::env::temp_dir().join(format!(
            "bb-quota-ghost-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let fake_codex = dir.join("codex-bin");
        fs::write(&fake_codex, b"not-executed").unwrap();

        let mut store = QuotaStore::new(
            Duration::from_secs(60),
            None,
            dir.join("missing-grok.json"),
            dir.join("missing-codex.json"),
        );
        store.codex_executable = Some(fake_codex.clone());
        store.codex_sessions_dir = Some(dir.join("empty-sessions"));
        store.codex_auth_paths = vec![dir.join("missing-auth.json")];
        store.codex_explicit = false;
        let snap = store.get_or_refresh();
        assert!(
            !snap.has_codex(),
            "stray unconfigured binary must stay hidden"
        );

        // Even when explicit or cached, `disabled_pools: ["codex"]` suppresses Codex completely.
        let mut hot_state = HotDaemonState {
            route_deliveries: std::collections::BTreeMap::new(),
            route_reply_modes: std::collections::BTreeMap::new(),
            route_desktop_models: std::collections::BTreeMap::new(),
            ephemeral_deliveries: std::collections::BTreeMap::new(),
            local_peers: std::collections::BTreeMap::new(),
            lifecycle_hooks: Vec::new(),
            reaction_hooks: Vec::new(),
            peer_bus: crate::daemon_config::PeerBusConfig::default(),
            jobs_dir: None,
            disabled_quota_pools: BTreeSet::new(),
            media: crate::daemon_config::MediaConfig::default(),
            delivery_model_badge: crate::daemon_config::ModelBadgeMode::default(),
            route_model_badges: std::collections::BTreeMap::new(),
            federation_display_name: None,
            federation_node_display_names: std::collections::BTreeMap::new(),
            ingress_aliases: std::collections::BTreeMap::new(),
            ingress_limits: crate::daemon_config::IngressRateLimitConfig::default(),
            ingress_token_limits: std::collections::BTreeMap::new(),
            ingress_echo_audio: true,
            ingress_wait_route_ms: crate::daemon_config::DEFAULT_INGRESS_WAIT_ROUTE_MS,
            ingress_channel_names: std::collections::BTreeMap::new(),
        };
        hot_state.disabled_quota_pools.clear();
        let hot = Arc::new(RwLock::new(hot_state));
        store.codex_explicit = true;
        store.hot = Some(Arc::clone(&hot));
        store.seed_cache_for_test(QuotaSnapshot {
            fetched_epoch: now_epoch_secs(),
            agy_detected: true,
            codex_detected: true,
            codex_primary: Some(QuotaBucket {
                remaining_pct: 50,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            ..QuotaSnapshot::default()
        });
        assert!(store.cached_latest().unwrap().0.has_codex());
        hot.write()
            .unwrap()
            .disabled_quota_pools
            .insert("codex".to_owned());
        let (stripped, fresh) = store.cached_latest().unwrap();
        assert!(
            !stripped.has_codex(),
            "disabled pool must be stripped immediately"
        );
        assert!(!fresh, "cache marked stale when disabled set changes");
        let after = store.force_refresh();
        assert!(!after.has_codex(), "force_refresh must skip disabled pool");
        let _ = fs::remove_dir_all(&dir);
    }
}
