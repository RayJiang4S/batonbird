//! Minimal 0-Token Ephemeral Discord slash commands (`/status`, `/model`,
//! `/quota`, `/stop`), startup Guild Bulk Overwrite definitions, persistent
//! `<state_dir>/runtime-overrides.json`, and shared 60s TTL quota cache.
use super::{
    engines::{
        ActiveEngine, DEFAULT_CODEX_EFFORT, DEFAULT_CODEX_MODEL, DEFAULT_GROK_EFFORT,
        DEFAULT_GROK_MODEL,
    },
    model_catalog::{AgyModelCatalog, ModelCatalogStore, ModelGroup},
    telemetry::DaemonTelemetry,
};
use crate::{
    collab::{CollabLedger, is_restricted_shared_domain},
    daemon_config::{
        BotSpec, CompiledRoute, DaemonRuntimeSpec, RouteSurfaceSpec, SlashCommandKind,
        ValidatedDaemon,
    },
    desktop_pull::{DesktopHub, read_latest_transcript_model_info},
    i18n::Locale,
    lane_runtime::{
        ButtonAction, ParsedButtonInteraction, Result, build_sandboxed_command, ensure_private_dir,
        resolve_tmpdir,
    },
    live_trace::now_epoch_secs,
    neon::{MODEL, default_planner_for_agy_model, is_allowed_grok_model, is_valid_effort},
    preview::DiscordPreview,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    num::NonZeroU64 as Id,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime},
};

const AGY_USAGE_TIMEOUT: Duration = Duration::from_secs(12);
const CODEX_APP_SERVER_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_QUOTA_FILE_BYTES: u64 = 128 * 1024;
const MAX_ROLLOUT_TAIL_BYTES: u64 = 256 * 1024;
const MAX_DISCORD_CHOICE_NAME: usize = 100;
const OVERRIDES_FILE: &str = "runtime-overrides.json";
const LOW_QUOTA_PCT: u8 = 15;
const WARN_QUOTA_PCT: u8 = 25;
const HEALTHY_POOL_PCT: u8 = 80;
const STALE_OBSERVATION_SECS: i64 = 24 * 3600;
const BEIJING_OFFSET_SECS: i64 = 8 * 3600;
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

struct CachedQuota {
    fetched_at: Instant,
    snapshot: QuotaSnapshot,
}

pub struct QuotaStore {
    ttl: Duration,
    agy_executable: Option<PathBuf>,
    grok_executable: Option<PathBuf>,
    codex_executable: Option<PathBuf>,
    codex_sessions_dir: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    grok_cache_paths: Vec<PathBuf>,
    codex_cache_paths: Vec<PathBuf>,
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
            state_dir: None,
            grok_cache_paths,
            codex_cache_paths,
            cache: Mutex::new(None),
            refresh_lock: Mutex::new(()),
        }
    }

    pub fn from_daemon(daemon: &ValidatedDaemon) -> Self {
        let home = std::env::var_os("HOME").map(PathBuf::from);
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
            .or_else(|| {
                home.as_ref()
                    .map(|h| h.join(".local/bin/agy"))
                    .filter(|p| p.is_file())
            });
        let grok_executable = daemon.config.quota.grok_executable.clone().or_else(|| {
            home.as_ref()
                .map(|h| h.join(".grok/bin/grok"))
                .filter(|p| p.is_file())
        });
        let codex_executable = daemon
            .routes
            .iter()
            .find_map(|r| match &r.spec.runtime {
                DaemonRuntimeSpec::Codex { executable, .. } => Some(executable.clone()),
                _ => None,
            })
            .or_else(|| {
                home.as_ref()
                    .map(|h| h.join(".local/bin/codex"))
                    .filter(|p| p.is_file())
            })
            .or_else(|| {
                let brew = PathBuf::from("/opt/homebrew/bin/codex");
                brew.is_file().then_some(brew)
            });
        let codex_sessions_dir = home.as_ref().map(|h| h.join(".codex/sessions"));
        let grok_cache_paths = match daemon.config.quota.grok_cache_path.clone() {
            Some(p) => vec![p],
            None => match &home {
                Some(h) => vec![
                    h.join(".local/state/batonbird/quota/grok.json"),
                    h.join(".local/share/agent-relay/grok-quota-cache.json"),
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
                    h.join(".local/share/agent-relay/codex-quota-cache.json"),
                    h.join(".cache/batonbird/codex-quota.json"),
                ],
                None => Vec::new(),
            },
        };
        let mut store = Self::new_with_candidates(
            Duration::from_secs(daemon.config.quota.cache_ttl_secs),
            agy_executable,
            grok_cache_paths,
            codex_cache_paths,
        );
        store.grok_executable = grok_executable;
        store.codex_executable = codex_executable;
        store.codex_sessions_dir = codex_sessions_dir;
        store.state_dir = Some(daemon.config.state_dir.clone());
        store
    }

    /// Non-blocking cache peek returning `(snapshot, is_fresh)` without discarding stale entries.
    pub fn cached_latest(&self) -> Option<(QuotaSnapshot, bool)> {
        let guard = self.cache.lock().ok()?;
        let entry = guard.as_ref()?;
        Some((
            entry.snapshot.clone(),
            entry.fetched_at.elapsed() <= self.ttl,
        ))
    }

    /// Non-blocking cache peek returning only fresh snapshots.
    pub fn cached_if_fresh(&self) -> Option<QuotaSnapshot> {
        self.cached_latest()
            .and_then(|(snap, fresh)| fresh.then_some(snap))
    }

    #[cfg(test)]
    pub(crate) fn seed_cache_for_test(&self, snapshot: QuotaSnapshot) {
        if let Ok(mut guard) = self.cache.lock() {
            *guard = Some(CachedQuota {
                fetched_at: Instant::now(),
                snapshot,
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
        let snapshot = self.collect_now();
        if let Ok(mut guard) = self.cache.lock() {
            *guard = Some(CachedQuota {
                fetched_at: Instant::now(),
                snapshot: snapshot.clone(),
            });
        }
        snapshot
    }

    fn collect_now(&self) -> QuotaSnapshot {
        let now_epoch = now_epoch_secs();
        let (agy_res, grok_res, codex_res) = thread::scope(|s| {
            let h_agy = s.spawn(|| match &self.agy_executable {
                Some(exe) if exe.is_file() => {
                    match run_agy_usage(exe, self.state_dir.as_deref(), AGY_USAGE_TIMEOUT) {
                        Ok(raw) => match parse_agy_usage_json(&raw) {
                            Some(parsed) => Ok(parsed),
                            None => Err("解析失败".to_owned()),
                        },
                        Err(reason) => Err(reason.to_owned()),
                    }
                }
                _ => Err("未配置 agy 路径".to_owned()),
            });

            let h_grok = s.spawn(|| {
                // Grok 2-tier 0-Token collection: native POSIX PTY `/usage` -> local JSON cache fallback.
                if let Some(exe) = self.grok_executable.as_deref().filter(|p| p.is_file())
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
                // Codex 3-tier 0-Token collection: app-server RPC -> rollout-*.jsonl -> JSON cache.
                if let Some(exe) = self.codex_executable.as_deref().filter(|p| p.is_file())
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
                h_agy.join().unwrap_or_else(|_| Err("采集异常".to_owned())),
                h_grok.join().ok().flatten(),
                h_codex.join().ok().flatten(),
            )
        });

        let mut snap = QuotaSnapshot {
            fetched_epoch: now_epoch,
            ..QuotaSnapshot::default()
        };
        match agy_res {
            Ok(parsed) => {
                snap.agy_gemini_5h = parsed.agy_gemini_5h;
                snap.agy_gemini_weekly = parsed.agy_gemini_weekly;
                snap.agy_claude_5h = parsed.agy_claude_5h;
                snap.agy_claude_weekly = parsed.agy_claude_weekly;
            }
            Err(err) => {
                snap.agy_error = Some(err);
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
        snap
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
        .stderr(Stdio::null())
        .env_clear();
    for key in ["HOME", "PATH", "LANG"] {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("TMPDIR", resolve_tmpdir(state_dir));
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
        .stderr(Stdio::null())
        .env_clear();
    for key in ["HOME", "PATH", "LANG"] {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("TMPDIR", resolve_tmpdir(state_dir));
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
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = month;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Convert days since Unix epoch to `(year, month, day)`.
fn civil_from_days(z: i64) -> (i64, i64, i64) {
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

/// Format Unix epoch as Beijing time (`UTC+8`) `MM-DD HH:MM`.
pub fn format_beijing_mmdd_hhmm(epoch_secs: i64) -> String {
    let bj = epoch_secs + BEIJING_OFFSET_SECS;
    let days = bj.div_euclid(86_400);
    let secs_of_day = bj.rem_euclid(86_400);
    let (_, month, day) = civil_from_days(days);
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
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

/// Format Unix epoch as Beijing time (`UTC+8`) `MM/DD HH:MM`.
pub fn format_beijing_slash_mmdd_hhmm(epoch_secs: i64) -> String {
    let bj = epoch_secs + BEIJING_OFFSET_SECS;
    let days = bj.div_euclid(86_400);
    let secs_of_day = bj.rem_euclid(86_400);
    let (_, month, day) = civil_from_days(days);
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
    format!("{month:02}/{day:02} {hour:02}:{min:02}")
}

/// Format reset time compactly: `HH:MM` when same Beijing calendar day, else `MM/DD HH:MM`.
pub fn format_beijing_compact_reset(reset_epoch: i64, now_epoch: i64) -> String {
    let bj_r = reset_epoch + BEIJING_OFFSET_SECS;
    let bj_n = now_epoch + BEIJING_OFFSET_SECS;
    if bj_r.div_euclid(86_400) == bj_n.div_euclid(86_400) {
        let secs_of_day = bj_r.rem_euclid(86_400);
        let hour = secs_of_day / 3600;
        let min = (secs_of_day % 3600) / 60;
        format!("{hour:02}:{min:02}")
    } else {
        format_beijing_slash_mmdd_hhmm(reset_epoch)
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
    let btn = |label: &str, view: QuotaView| {
        json!({
            "type": 2,
            "style": if active == view { 1 } else { 2 },
            "label": label,
            "custom_id": format!("bb:quota_view:{}", view.as_str()),
            "disabled": disabled
        })
    };
    json!([{
        "type": 1,
        "components": [
            btn(locale.pick("Overview", "总览"), QuotaView::Overview),
            btn("AGY", QuotaView::Agy),
            btn("Codex", QuotaView::Codex),
            btn("Grok", QuotaView::Grok),
            {
                "type": 2,
                "style": 2,
                "label": locale.pick("🔄 Refresh", "🔄 刷新"),
                "custom_id": format!("{QUOTA_REFRESH_CUSTOM_ID}:{}", active.as_str()),
                "disabled": disabled
            }
        ]
    }])
}

fn pool_min_pct(snap: &QuotaSnapshot, pool: QuotaPool) -> Option<u8> {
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

fn pool_color(snap: Option<&QuotaSnapshot>, pool: QuotaPool) -> u32 {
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

fn human_bot_title(bot: &BotSpec) -> String {
    if let Some(name) = bot
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return name.to_owned();
    }
    match bot.actor_key.as_str() {
        "batonbird" => "🐦 接力鸟".to_owned(),
        other => other.to_owned(),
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
        let stamp = format_beijing_slash_mmdd_hhmm(ep);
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
                Locale::En => format!(" · resets {}", format_beijing_compact_reset(ep, now_epoch)),
                Locale::ZhCn => format!(" · {} 重置", format_beijing_compact_reset(ep, now_epoch)),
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
        .map(format_beijing_mmdd_hhmm)
        .unwrap_or_else(|| locale.pick("unknown time", "未知时间").to_owned());
    match locale {
        Locale::En => format!("⚪ Snapshot stale ({stamp}, pending refresh)"),
        Locale::ZhCn => format!("⚪ 快照已过期（{stamp}，待重新采样）"),
    }
}

fn format_pool_detail_value_in(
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

fn format_pool_section_with_heading_in(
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
            let mins: Vec<u8> = [
                QuotaPool::Gemini,
                QuotaPool::Claude,
                QuotaPool::Codex,
                QuotaPool::Grok,
            ]
            .into_iter()
            .filter_map(|p| pool_min_pct(snap, p))
            .collect();
            let color = if snap.agy_error.is_some() || mins.iter().any(|&m| m < LOW_QUOTA_PCT) {
                COLOR_RED
            } else if snap.codex_stale
                || snap.grok_stale
                || mins.iter().any(|&m| m < WARN_QUOTA_PCT)
            {
                COLOR_AMBER
            } else {
                COLOR_GREEN
            };
            let mut sections = Vec::new();
            if let Some(hint) = agy_hint {
                sections.push(hint);
            }
            for p in [
                QuotaPool::Gemini,
                QuotaPool::Claude,
                QuotaPool::Codex,
                QuotaPool::Grok,
            ] {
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
                let stamp = format_beijing_slash_mmdd_hhmm(obs);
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
                let stamp = format_beijing_slash_mmdd_hhmm(obs);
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
                format_beijing_mmdd_hhmm(ep),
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
        .map(format_beijing_mmdd_hhmm)
        .unwrap_or_else(|| "未知时间".to_owned());
    format!("⚪ 快照已过期（{stamp}，待重新采样）")
}

pub fn format_quota_card(snap: &QuotaSnapshot) -> String {
    format_quota_card_at(snap, now_epoch_secs())
}

pub fn format_quota_card_at(snap: &QuotaSnapshot, now_epoch: i64) -> String {
    let mut lines = vec!["**0-Token 实时额度总览**".to_owned()];
    let mut hints = Vec::new();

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

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneRuntimeOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<ActiveEngine>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fast: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub engine_sessions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_active_engine: Option<ActiveEngine>,
    pub updated_epoch: i64,
}

/// Persistent `0600` per-lane runtime override store kept strictly separate
/// from declarative `daemon.json`.
pub struct RuntimeOverridesStore {
    path: PathBuf,
    state: Mutex<BTreeMap<String, LaneRuntimeOverride>>,
}

impl RuntimeOverridesStore {
    pub fn open(state_dir: &Path) -> Self {
        let path = state_dir.join(OVERRIDES_FILE);
        let state = if path.exists() {
            fs::read(&path)
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .unwrap_or_default()
        } else {
            BTreeMap::new()
        };
        Self {
            path,
            state: Mutex::new(state),
        }
    }

    pub fn get(&self, lane_key: &str) -> Option<LaneRuntimeOverride> {
        self.state.lock().ok()?.get(lane_key).cloned()
    }

    pub fn set_for_lanes(&self, lane_keys: &[String], mut ov: LaneRuntimeOverride) -> Result<()> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        // Preserve per-engine sessions & last_active_engine if caller constructed a fresh struct.
        if let Some(existing) = lane_keys.first().and_then(|k| map.get(k)) {
            if ov.engine_sessions.is_empty() && !existing.engine_sessions.is_empty() {
                ov.engine_sessions = existing.engine_sessions.clone();
            }
            if ov.last_active_engine.is_none() {
                ov.last_active_engine = existing.last_active_engine;
            }
        }
        for k in lane_keys {
            map.insert(k.clone(), ov.clone());
        }
        self.persist_locked(&map)
    }

    /// Persist a single engine's session ID and mark it as `last_active_engine`
    /// without disturbing other engines' saved sessions or active model overrides.
    pub fn record_engine_session(
        &self,
        lane_keys: &[String],
        engine: ActiveEngine,
        session_id: Option<&str>,
    ) -> Result<()> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        let now = now_epoch_secs();
        let clean_sid = session_id.map(str::trim).filter(|s| !s.is_empty());
        for k in lane_keys {
            let entry = map.entry(k.clone()).or_insert_with(|| LaneRuntimeOverride {
                updated_epoch: now,
                ..LaneRuntimeOverride::default()
            });
            if let Some(sid) = clean_sid {
                entry
                    .engine_sessions
                    .insert(engine.as_str().to_owned(), sid.to_owned());
            }
            entry.last_active_engine = Some(engine);
            entry.updated_epoch = now;
        }
        self.persist_locked(&map)
    }

    /// Reset active engine/model/effort/fast overrides to route defaults while
    /// preserving saved `engine_sessions` so switching back later resumes seamlessly.
    pub fn reset_for_lanes(&self, lane_keys: &[String]) -> Result<bool> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        let mut changed = false;
        let now = now_epoch_secs();
        for k in lane_keys {
            let Some(existing) = map.get(k).cloned() else {
                continue;
            };
            let had_active = existing.engine.is_some()
                || existing.model.is_some()
                || existing.planner.is_some()
                || existing.effort.is_some()
                || existing.fast.is_some();
            if !had_active {
                continue;
            }
            changed = true;
            if existing.engine_sessions.is_empty() {
                map.remove(k);
            } else {
                map.insert(
                    k.clone(),
                    LaneRuntimeOverride {
                        engine: None,
                        model: None,
                        planner: None,
                        effort: None,
                        fast: None,
                        engine_sessions: existing.engine_sessions,
                        last_active_engine: existing.last_active_engine,
                        updated_epoch: now,
                    },
                );
            }
        }
        if changed {
            self.persist_locked(&map)?;
        }
        Ok(changed)
    }

    fn persist_locked(&self, map: &BTreeMap<String, LaneRuntimeOverride>) -> Result<()> {
        let parent = self.path.parent().ok_or("override_path")?;
        ensure_private_dir(parent)?;
        let bytes = serde_json::to_vec_pretty(map).map_err(|_| "override_encode")?;
        let tmp = parent.join(format!(
            ".{OVERRIDES_FILE}.{}.{}.tmp",
            std::process::id(),
            now_epoch_secs()
        ));
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|_| "override_write")?;
            file.write_all(&bytes).map_err(|_| "override_write")?;
            file.write_all(b"\n").map_err(|_| "override_write")?;
            file.sync_all().map_err(|_| "override_write")?;
        }
        fs::rename(&tmp, &self.path).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            "override_rename"
        })
    }
}

/// Build Discord Guild application command definitions for `sync_guild_commands`.
/// Primary descriptions use concise English; `description_localizations` and
/// `name_localizations` supply `zh-CN` and `zh-TW` natively for Discord clients.
pub fn build_guild_command_defs(cmds: &[SlashCommandKind]) -> Vec<Value> {
    cmds.iter()
        .map(|cmd| match cmd {
            SlashCommandKind::Status => json!({
                "name": "status",
                "type": 1,
                "description": "0-Token live status and quota summary for this channel or all assistants",
                "description_localizations": {
                    "zh-CN": "0-Token 查看当前车道或全机运行状态与额度摘要",
                    "zh-TW": "0-Token 查看目前車道或全機執行狀態與額度摘要"
                },
                "options": [
                    {
                        "name": "scope",
                        "description": "Scope (defaults to current channel)",
                        "description_localizations": {
                            "zh-CN": "查看范围（默认当前频道）",
                            "zh-TW": "查看範圍（預設目前頻道）"
                        },
                        "type": 3,
                        "required": false,
                        "choices": [
                            {
                                "name": "current - This channel",
                                "name_localizations": {
                                    "zh-CN": "current - 当前频道",
                                    "zh-TW": "current - 目前頻道"
                                },
                                "value": "current"
                            },
                            {
                                "name": "all - All assistants",
                                "name_localizations": {
                                    "zh-CN": "all - 全机总览",
                                    "zh-TW": "all - 全機總覽"
                                },
                                "value": "all"
                            }
                        ]
                    }
                ]
            }),
            SlashCommandKind::Model => json!({
                "name": "model",
                "type": 1,
                "description": "Open model, effort, and engine selector (live for headless, read-only for desktop)",
                "description_localizations": {
                    "zh-CN": "打开当前频道模型与思考强度选型卡（无头热切，桌面只读）",
                    "zh-TW": "開啟目前頻道模型與思考強度選型卡（無頭熱切，桌面唯讀）"
                }
            }),
            SlashCommandKind::Quota => json!({
                "name": "quota",
                "type": 1,
                "description": "0-Token live quota balances and reset countdowns for AGY, Codex, and Grok",
                "description_localizations": {
                    "zh-CN": "0-Token 查看 AGY / Grok / Codex 实时额度余量与重置时间",
                    "zh-TW": "0-Token 查看 AGY / Grok / Codex 即時額度餘量與重設時間"
                }
            }),
            SlashCommandKind::Stop => json!({
                "name": "stop",
                "type": 1,
                "description": "Safely interrupt the active headless turn or trigger collab channel brake",
                "description_localizations": {
                    "zh-CN": "立即安全中断当前无头任务或触发协作频道急刹",
                    "zh-TW": "立即安全中斷目前無頭任務或觸發協作頻道急煞"
                }
            }),
            SlashCommandKind::Jobs => json!({
                "name": "jobs",
                "type": 1,
                "description": "0-Token scheduled jobs dashboard (by assistant, cadence, tier, or issues)",
                "description_localizations": {
                    "zh-CN": "0-Token 查看全机自动化定时任务多维看板（按助理/周期/档位/异常）",
                    "zh-TW": "0-Token 查看全機自動化排程任務多維看板（按助理/週期/檔位/異常）"
                }
            }),
            SlashCommandKind::Compact => json!({
                "name": "compact",
                "type": 1,
                "description": "Compact the current session context natively (owner-only, idle session)",
                "description_localizations": {
                    "zh-CN": "原生压缩当前会话上下文（仅主人，需会话空闲）",
                    "zh-TW": "原生壓縮目前工作階段上下文（僅主人，需工作階段空閒）"
                },
                "options": [
                    {
                        "name": "focus",
                        "description": "Optional note on what to preserve (supported on AGY; ignored by Codex)",
                        "description_localizations": {
                            "zh-CN": "可选保留说明（AGY 支持；Codex 原生压缩会忽略）",
                            "zh-TW": "可選保留說明（AGY 支援；Codex 原生壓縮會忽略）"
                        },
                        "type": 3,
                        "required": false
                    }
                ]
            }),
            SlashCommandKind::Cmd => json!({
                "name": "cmd",
                "type": 1,
                "description": "Run a native engine command (candidates dynamically match this channel's engine)",
                "description_localizations": {
                    "zh-CN": "执行当前引擎原生命令（候选列表随当前频道引擎动态切换）",
                    "zh-TW": "執行目前引擎原生命令（候選清單隨目前頻道引擎動態切換）"
                },
                "options": [
                    {
                        "name": "command",
                        "description": "Native command for the current engine",
                        "description_localizations": {
                            "zh-CN": "当前引擎支持的原生命令",
                            "zh-TW": "目前引擎支援的原生命令"
                        },
                        "type": 3,
                        "required": true,
                        "autocomplete": true
                    },
                    {
                        "name": "prompt",
                        "description": "Optional or required prompt depending on the command",
                        "description_localizations": {
                            "zh-CN": "命令说明或指令（视命令而定是否必填）",
                            "zh-TW": "命令說明或指令（視命令而定是否必填）"
                        },
                        "type": 3,
                        "required": false
                    }
                ]
            }),
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlashInteractionKind {
    Command,
    Autocomplete,
}

#[derive(Clone, Debug)]
pub struct ParsedSlashInteraction {
    pub kind: SlashInteractionKind,
    pub interaction_id: String,
    pub application_id: String,
    pub token: String,
    pub channel_id: u64,
    pub is_owner: bool,
    pub locale: Option<String>,
    pub guild_locale: Option<String>,
    pub command_name: String,
    pub string_options: BTreeMap<String, String>,
    pub bool_options: BTreeMap<String, bool>,
    pub focused_value: String,
}

pub fn parse_slash_interaction(
    frame: &Value,
    guild: Id,
    owner: Id,
) -> Option<ParsedSlashInteraction> {
    if frame["op"] != 0 || frame["t"] != "INTERACTION_CREATE" {
        return None;
    }
    let d = &frame["d"];
    let kind = match d["type"].as_u64()? {
        2 => SlashInteractionKind::Command,
        4 => SlashInteractionKind::Autocomplete,
        _ => return None,
    };
    if d["guild_id"].as_str() != Some(guild.to_string().as_str()) {
        return None;
    }
    let interaction_id = d["id"].as_str()?.to_owned();
    let application_id = d["application_id"].as_str()?.to_owned();
    let token = d["token"].as_str()?.to_owned();
    let channel_id = d["channel_id"].as_str()?.parse::<u64>().ok()?;
    let actor = d
        .pointer("/member/user")
        .or_else(|| d.get("user"))
        .filter(|v| v.is_object())?;
    let is_owner = actor["bot"] != true && actor["id"].as_str() == Some(owner.to_string().as_str());
    let command_name = d["data"]["name"].as_str()?.to_owned();

    let mut string_options = BTreeMap::new();
    let mut bool_options = BTreeMap::new();
    let mut focused_value = String::new();
    if let Some(opts) = d["data"]["options"].as_array() {
        for opt in opts {
            let Some(name) = opt["name"].as_str() else {
                continue;
            };
            if let Some(s) = opt["value"].as_str() {
                string_options.insert(name.to_owned(), s.to_owned());
                if opt["focused"] == true {
                    focused_value = s.to_owned();
                }
            } else if let Some(b) = opt["value"].as_bool() {
                bool_options.insert(name.to_owned(), b);
            }
        }
    }
    Some(ParsedSlashInteraction {
        kind,
        interaction_id,
        application_id,
        token,
        channel_id,
        is_owner,
        locale: d["locale"].as_str().map(str::to_owned),
        guild_locale: d["guild_locale"].as_str().map(str::to_owned),
        command_name,
        string_options,
        bool_options,
        focused_value,
    })
}

pub(crate) struct SlashContext<'a> {
    pub(crate) daemon: &'a Arc<ValidatedDaemon>,
    pub(crate) api: &'a Arc<DiscordPreview>,
    pub(crate) live_routes: &'a [CompiledRoute],
    pub(crate) cancellers: &'a BTreeMap<String, Arc<AtomicBool>>,
    pub(crate) collab_ledger: Option<&'a Arc<Mutex<CollabLedger>>>,
    pub(crate) desktop_hub: Option<&'a Arc<DesktopHub>>,
    pub(crate) telemetry: &'a Arc<DaemonTelemetry>,
    pub(crate) overrides: &'a Arc<RuntimeOverridesStore>,
    pub(crate) quota_store: &'a Arc<QuotaStore>,
    pub(crate) model_catalog: &'a Arc<ModelCatalogStore>,
    pub(crate) pagination: &'a Arc<super::pagination::PaginationStore>,
    pub(crate) clones: Option<&'a Arc<super::clone::CloneRegistry>>,
    pub(crate) ipc_ctx: Option<&'a Arc<super::desktop_ipc::DesktopIpcContext>>,
    pub(crate) socket_path: &'a Path,
}

fn split_trailing_badge(s: &str, max_chars: usize) -> Option<(&str, &str)> {
    // 1. Trailing `[...]` badge (with optional warning marker), preceded by space.
    let without_warn = s.strip_suffix(" ⚠️").unwrap_or(s);
    if without_warn.ends_with(']')
        && let Some(open) = without_warn.rfind(" [")
    {
        let tail = &s[open..];
        if open > 0 && tail.chars().count() * 2 <= max_chars {
            return Some((s[..open].trim_end(), tail));
        }
    }
    // 2. Trailing `（...）` or `(...)` badge (e.g. `（当前）`, ` (current)`).
    for (open_ch, close_ch) in [('（', '）'), ('(', ')')] {
        if s.ends_with(close_ch)
            && let Some(open_idx) = s.rfind(open_ch)
        {
            let start_idx = if open_idx > 0 && s[..open_idx].ends_with(' ') {
                open_idx - 1
            } else {
                open_idx
            };
            let tail = &s[start_idx..];
            if start_idx > 0 && tail.chars().count() * 2 <= max_chars {
                return Some((s[..start_idx].trim_end(), tail));
            }
        }
    }
    // 3. Trailing ` · <suffix>` (e.g. ` · low/medium/high/xhigh`).
    if let Some(sep_idx) = s.rfind(" · ") {
        let tail = &s[sep_idx..];
        if sep_idx > 0 && tail.chars().count() * 2 <= max_chars {
            return Some((s[..sep_idx].trim_end(), tail));
        }
    }
    None
}

/// Truncate Discord option/choice labels while preserving trailing badges such
/// as `（当前）`, `(current)`, `[Gemini 71%/79%] ⚠️`, or ` · low/medium/high`.
pub(crate) fn truncate_choice_name_with_limit(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    if max_chars <= 1 {
        return "…".to_owned();
    }
    if let Some((head, tail)) = split_trailing_badge(s, max_chars) {
        let tail_len = tail.chars().count();
        if tail_len + 2 <= max_chars {
            let head_budget = max_chars - tail_len - 1;
            let kept: String = head.chars().take(head_budget).collect();
            return format!("{}…{tail}", kept.trim_end());
        }
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

fn truncate_choice_name(s: &str) -> String {
    truncate_choice_name_with_limit(s, MAX_DISCORD_CHOICE_NAME)
}

/// Full-guild single-entry route lookup:
/// 1. Exact `channel_id` in caller bot's `live_routes`;
/// 2. Exact `channel_id` in any live route across `daemon.routes` (allows single-entry
///    `lead-main` to operate every sibling bot's channel);
/// 3. Exact `channel_id` in any route across `daemon.routes`;
/// 4. Fallback to caller's `PrivateSolo` or first route.
fn find_target_route<'a>(
    daemon: &'a ValidatedDaemon,
    live_routes: &'a [CompiledRoute],
    channel_id: u64,
) -> Option<&'a CompiledRoute> {
    live_routes
        .iter()
        .find(|r| r.spec.channel.get() == channel_id)
        .or_else(|| {
            daemon
                .routes
                .iter()
                .find(|r| r.spec.mode.is_live() && r.spec.channel.get() == channel_id)
        })
        .or_else(|| {
            daemon
                .routes
                .iter()
                .find(|r| r.spec.channel.get() == channel_id)
        })
        .or_else(|| {
            live_routes
                .iter()
                .find(|r| matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo))
        })
        .or_else(|| live_routes.first())
        .or_else(|| daemon.routes.first())
}

const JOBS_DISPATCH_COOLDOWN: Duration = Duration::from_secs(30);
static JOBS_DISPATCH_COOLDOWNS: std::sync::OnceLock<
    Mutex<std::collections::HashMap<String, Instant>>,
> = std::sync::OnceLock::new();

fn check_and_record_jobs_cooldown(
    map: &mut std::collections::HashMap<String, Instant>,
    job_id: &str,
    now: Instant,
    window: Duration,
) -> Option<u64> {
    if map.len() > 64 {
        map.retain(|_, ts| now.saturating_duration_since(*ts) < window);
    }
    if let Some(prev) = map.get(job_id) {
        let elapsed = now.saturating_duration_since(*prev);
        if elapsed < window {
            return Some(window.saturating_sub(elapsed).as_secs().max(1));
        }
    }
    map.insert(job_id.to_owned(), now);
    None
}

fn find_owner_solo_channel(daemon: &ValidatedDaemon, owner_actor: &str) -> Option<u64> {
    daemon
        .routes
        .iter()
        .find(|r| {
            r.spec.bot_actor == owner_actor
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
        })
        .or_else(|| {
            daemon
                .routes
                .iter()
                .find(|r| r.spec.bot_actor == owner_actor)
        })
        .map(|r| r.spec.channel.get())
}

fn find_target_route_or_clone(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    channel_id: u64,
) -> Option<CompiledRoute> {
    if let Some(reg) = clones
        && let Some(rec) = reg.find_by_thread_id(channel_id)
        && let Some(synth) = super::clone::synthesize_compiled_route(daemon, &rec)
    {
        return Some(synth);
    }
    find_target_route(daemon, live_routes, channel_id).cloned()
}

fn find_route_or_clone_by_lane_key(
    daemon: &ValidatedDaemon,
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    lane_key: &str,
) -> Option<CompiledRoute> {
    if let Some(r) = find_route_by_lane_key(daemon, lane_key) {
        return Some(r.clone());
    }
    let reg = clones?;
    let rec = reg.get(lane_key)?;
    super::clone::synthesize_compiled_route(daemon, &rec)
}

fn lane_in_flight(
    telemetry: &DaemonTelemetry,
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    lane_key: &str,
) -> bool {
    telemetry
        .lanes
        .get(lane_key)
        .is_some_and(super::telemetry::LaneTelemetry::is_in_flight)
        || clones.is_some_and(|reg| reg.is_in_flight(lane_key))
}

fn sync_clone_override(
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    overrides: &RuntimeOverridesStore,
    lane_key: &str,
) {
    if let Some(reg) = clones
        && reg.get(lane_key).is_some()
    {
        let _ = reg.sync_override_from_slash(lane_key, overrides.get(lane_key));
    }
}

fn find_route_by_lane_key<'a>(
    daemon: &'a ValidatedDaemon,
    lane_key: &str,
) -> Option<&'a CompiledRoute> {
    daemon.routes.iter().find(|r| r.spec.lane_key == lane_key)
}

pub fn default_engine_for_route(route: &CompiledRoute) -> ActiveEngine {
    match &route.spec.runtime {
        DaemonRuntimeSpec::Codex { .. } => ActiveEngine::Codex,
        _ => ActiveEngine::Agy,
    }
}

pub fn effective_engine_for_route(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
) -> ActiveEngine {
    ov.and_then(|o| o.engine)
        .unwrap_or_else(|| default_engine_for_route(route))
}

pub fn has_active_override(route: &CompiledRoute, ov: Option<&LaneRuntimeOverride>) -> bool {
    let Some(o) = ov else {
        return false;
    };
    let default_eng = default_engine_for_route(route);
    o.engine.is_some_and(|e| e != default_eng)
        || o.model.is_some()
        || o.planner.is_some()
        || o.effort.is_some()
        || o.fast.is_some()
}

pub(crate) fn sibling_lane_keys(daemon: &ValidatedDaemon, target: &CompiledRoute) -> Vec<String> {
    let target_conv = match &target.spec.runtime {
        DaemonRuntimeSpec::Agy { conversation, .. } => Some(("agy", conversation.as_str())),
        DaemonRuntimeSpec::Codex {
            session_id: Some(s),
            ..
        } => Some(("codex", s.as_str())),
        _ => None,
    };
    let Some((kind, conv)) = target_conv else {
        return vec![target.spec.lane_key.clone()];
    };
    let siblings: Vec<String> = daemon
        .routes
        .iter()
        .filter(|r| {
            r.bot.actor_key == target.bot.actor_key
                && match (&r.spec.runtime, kind) {
                    (DaemonRuntimeSpec::Agy { conversation, .. }, "agy") => conversation == conv,
                    (
                        DaemonRuntimeSpec::Codex {
                            session_id: Some(s),
                            ..
                        },
                        "codex",
                    ) => s == conv,
                    _ => false,
                }
        })
        .map(|r| r.spec.lane_key.clone())
        .collect();
    if siblings.is_empty() {
        vec![target.spec.lane_key.clone()]
    } else {
        siblings
    }
}

pub fn build_model_autocomplete_choices(
    route: &CompiledRoute,
    catalog: &AgyModelCatalog,
    focused: &str,
    cached_quota: Option<&QuotaSnapshot>,
) -> Vec<Value> {
    let q = focused.trim().to_ascii_lowercase();
    let mut choices = Vec::new();
    match &route.spec.runtime {
        DaemonRuntimeSpec::Agy { .. } => {
            for group in &catalog.groups {
                if !q.is_empty()
                    && !group.base_id.to_ascii_lowercase().contains(&q)
                    && !group.display_name.to_ascii_lowercase().contains(&q)
                {
                    continue;
                }
                let badge = cached_quota
                    .and_then(|s| {
                        let b = format_pool_badge(s, group.pool)?;
                        let warn = if is_pool_low(s, group.pool) {
                            " ⚠️"
                        } else {
                            ""
                        };
                        Some(format!(" {b}{warn}"))
                    })
                    .unwrap_or_default();
                let name = truncate_choice_name(&format!("{}{badge}", group.display_name));
                choices.push(json!({"name": name, "value": group.base_id}));
            }
            if q.is_empty() || "reset".contains(&q) || "恢复".contains(&q) {
                choices.push(json!({"name": "reset（恢复默认基线）", "value": "reset"}));
            }
        }
        DaemonRuntimeSpec::Codex { model, .. } => {
            let badge = cached_quota
                .and_then(|s| {
                    let b = format_pool_badge(s, QuotaPool::Codex)?;
                    let warn = if is_pool_low(s, QuotaPool::Codex) {
                        " ⚠️"
                    } else {
                        ""
                    };
                    Some(format!(" {b}{warn}"))
                })
                .unwrap_or_default();
            if q.is_empty() || model.to_ascii_lowercase().contains(&q) {
                choices.push(json!({
                    "name": truncate_choice_name(&format!("{model}{badge}")),
                    "value": model,
                }));
            }
            if q.is_empty() || "reset".contains(&q) {
                choices.push(json!({"name": "reset（恢复默认基线）", "value": "reset"}));
            }
        }
        DaemonRuntimeSpec::DesktopPull { .. } => {
            choices.push(json!({
                "name": "桌面会话只读（请在 Antigravity 客户端切换）",
                "value": "readonly"
            }));
        }
    }
    choices.truncate(25);
    choices
}

fn short_id(id: &str) -> &str {
    if id.len() > 8 { &id[..8] } else { id }
}

fn effective_lane_model_and_pool(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    catalog: &AgyModelCatalog,
) -> (String, String, Option<String>, QuotaPool, Option<bool>) {
    match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull {
            conversation,
            transcript_path,
            ..
        } => {
            let raw_model = transcript_path
                .as_deref()
                .and_then(read_latest_transcript_model_info);
            let (label, pool) = match raw_model {
                Some(info) => {
                    let pool = pool_for_model(&info.model, "desktop_pull");
                    (
                        catalog.format_effective_label(&info.model, None, info.effort.as_deref()),
                        pool,
                    )
                }
                None => ("等待会话同步".to_owned(), QuotaPool::Gemini),
            };
            (
                "桌面协同".to_owned(),
                label,
                Some(short_id(conversation).to_owned()),
                pool,
                None,
            )
        }
        DaemonRuntimeSpec::Agy {
            conversation,
            sandbox,
            ..
        } => {
            let eng = effective_engine_for_route(route, ov);
            match eng {
                ActiveEngine::Agy => {
                    let model = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
                    let planner = ov
                        .and_then(|o| o.planner.as_deref())
                        .or_else(|| default_planner_for_agy_model(model));
                    let label = catalog.format_effective_label(
                        model,
                        planner,
                        ov.and_then(|o| o.effort.as_deref()),
                    );
                    let rt_desc = if *sandbox {
                        "💎 AGY 沙箱"
                    } else {
                        "💎 AGY 直连"
                    };
                    (
                        rt_desc.to_owned(),
                        label,
                        Some(short_id(conversation).to_owned()),
                        pool_for_model(model, "agy"),
                        None,
                    )
                }
                ActiveEngine::Codex => {
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(DEFAULT_CODEX_MODEL);
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(DEFAULT_CODEX_EFFORT);
                    let eff_fast = ov.and_then(|o| o.fast).unwrap_or(false);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("codex"))
                        .map(|s| short_id(s).to_owned());
                    let rt_desc = if *sandbox {
                        "⚡ Codex 沙箱"
                    } else {
                        "⚡ Codex 直连"
                    };
                    (
                        rt_desc.to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        QuotaPool::Codex,
                        Some(eff_fast),
                    )
                }
                ActiveEngine::Grok => {
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(DEFAULT_GROK_MODEL);
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(DEFAULT_GROK_EFFORT);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("grok"))
                        .map(|s| short_id(s).to_owned());
                    let rt_desc = if *sandbox {
                        "🚀 Grok 沙箱"
                    } else {
                        "🚀 Grok 直连"
                    };
                    (
                        rt_desc.to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        QuotaPool::Grok,
                        None,
                    )
                }
            }
        }
        DaemonRuntimeSpec::Codex {
            model,
            effort,
            fast,
            session_id,
            ..
        } => {
            let eng = effective_engine_for_route(route, ov);
            match eng {
                ActiveEngine::Codex => {
                    let eff_model = ov.and_then(|o| o.model.as_deref()).unwrap_or(model);
                    let eff_effort = ov.and_then(|o| o.effort.as_deref()).unwrap_or(effort);
                    let eff_fast = ov.and_then(|o| o.fast).unwrap_or(*fast);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("codex"))
                        .map(String::as_str)
                        .or(session_id.as_deref())
                        .map(|s| short_id(s).to_owned());
                    (
                        "⚡ Codex 直连".to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        QuotaPool::Codex,
                        Some(eff_fast),
                    )
                }
                ActiveEngine::Agy => {
                    let eff_model = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
                    let planner = ov
                        .and_then(|o| o.planner.as_deref())
                        .or_else(|| default_planner_for_agy_model(eff_model));
                    let label = catalog.format_effective_label(
                        eff_model,
                        planner,
                        ov.and_then(|o| o.effort.as_deref()),
                    );
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("agy"))
                        .map(|s| short_id(s).to_owned());
                    (
                        "💎 AGY 直连".to_owned(),
                        label,
                        sid,
                        pool_for_model(eff_model, "agy"),
                        None,
                    )
                }
                ActiveEngine::Grok => {
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(DEFAULT_GROK_MODEL);
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(DEFAULT_GROK_EFFORT);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("grok"))
                        .map(|s| short_id(s).to_owned());
                    (
                        "🚀 Grok 直连".to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        QuotaPool::Grok,
                        None,
                    )
                }
            }
        }
    }
}

pub(crate) fn status_action_rows_in(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    channel_id: u64,
    scope: &str,
    locale: Locale,
) -> Value {
    if scope != "current" {
        return json!([]);
    }
    if clones.is_some_and(|reg| reg.find_by_thread_id(channel_id).is_some()) {
        return json!([]);
    }
    let Some(route) = find_target_route(daemon, live_routes, channel_id) else {
        return json!([]);
    };
    if !matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
        || is_restricted_shared_domain(&route.spec.trust_domain)
    {
        return json!([]);
    }
    json!([{
        "type": 1,
        "components": [{
            "type": 2,
            "style": 2,
            "label": crate::i18n::spawn_clone_button_label(locale),
            "custom_id": format!("bb:clone_modal:{}", route.bot.actor_key)
        }]
    }])
}

#[cfg(test)]
pub(crate) fn build_status_embed_at(
    ctx: &SlashContext<'_>,
    channel_id: u64,
    scope: &str,
    now_epoch: i64,
) -> Value {
    let quota = ctx.quota_store.cached_latest().map(|(s, _)| s);
    build_status_embed_with_quota(
        ctx.daemon,
        ctx.live_routes,
        ctx.clones,
        ctx.telemetry,
        ctx.desktop_hub,
        ctx.overrides,
        ctx.model_catalog,
        ctx.socket_path,
        channel_id,
        scope,
        quota.as_ref(),
        now_epoch,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_status_embed_with_quota(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    telemetry: &DaemonTelemetry,
    desktop_hub: Option<&Arc<DesktopHub>>,
    overrides: &RuntimeOverridesStore,
    model_catalog: &ModelCatalogStore,
    socket_path: &Path,
    channel_id: u64,
    scope: &str,
    quota: Option<&QuotaSnapshot>,
    now_epoch: i64,
) -> Value {
    build_status_embed_with_quota_in(
        daemon,
        live_routes,
        clones,
        telemetry,
        desktop_hub,
        overrides,
        model_catalog,
        socket_path,
        channel_id,
        scope,
        quota,
        now_epoch,
        Locale::ZhCn,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_status_embed_with_quota_in(
    daemon: &ValidatedDaemon,
    live_routes: &[CompiledRoute],
    clones: Option<&Arc<super::clone::CloneRegistry>>,
    telemetry: &DaemonTelemetry,
    desktop_hub: Option<&Arc<DesktopHub>>,
    overrides: &RuntimeOverridesStore,
    model_catalog: &ModelCatalogStore,
    socket_path: &Path,
    channel_id: u64,
    scope: &str,
    quota: Option<&QuotaSnapshot>,
    now_epoch: i64,
    locale: Locale,
) -> Value {
    let snap = telemetry.snapshot(daemon, desktop_hub.map(Arc::as_ref), socket_path);
    let catalog = model_catalog.cached_agy();

    if scope == "all" {
        let uptime = snap["uptime_secs"].as_u64().unwrap_or(0);
        let healthy = snap["healthy"] == true;
        let idle = snap["idle"] == true;
        let mut seen_bots = std::collections::BTreeSet::new();
        let mut bot_lines = Vec::new();
        for route in &daemon.routes {
            if !seen_bots.insert(route.bot.actor_key.clone()) {
                continue;
            }
            let bot_online = snap["bots"]
                .as_array()
                .and_then(|arr| {
                    arr.iter()
                        .find(|b| b["actor_key"].as_str() == Some(&route.bot.actor_key))
                })
                .is_some_and(|b| b["online"] == true);
            let lane_busy = snap["lanes"]
                .as_array()
                .and_then(|arr| {
                    arr.iter().find(|l| {
                        l["bot"].as_str() == Some(&route.bot.actor_key)
                            && (l["in_flight"] == true || l["queued"].as_u64().unwrap_or(0) > 0)
                    })
                })
                .is_some();
            let dot = if !bot_online {
                "🔴"
            } else if lane_busy {
                "🟡"
            } else {
                "🟢"
            };
            let state_text = if !bot_online {
                locale.pick("Offline", "离线")
            } else if lane_busy {
                locale.pick("Running", "执行中")
            } else {
                locale.pick("Idle", "空闲")
            };
            let ov = overrides.get(&route.spec.lane_key);
            let (_, model_label, _, _, _) =
                effective_lane_model_and_pool(route, ov.as_ref(), &catalog);
            bot_lines.push(format!(
                "{dot} **{}** · {state_text} · `{model_label}`",
                human_bot_title(&route.bot)
            ));
        }
        let color = if !healthy {
            COLOR_RED
        } else if !idle {
            COLOR_AMBER
        } else {
            COLOR_GREEN
        };
        let mut desc = match locale {
            Locale::En => format!(
                "Status: {} · Uptime {}\n\n{}",
                if healthy {
                    "All healthy"
                } else {
                    "Offline member detected"
                },
                locale.format_uptime(uptime),
                bot_lines.join("\n")
            ),
            Locale::ZhCn => format!(
                "运行状态：{} · 已持续运行 {}\n\n{}",
                if healthy {
                    "全部正常"
                } else {
                    "存在离线成员"
                },
                locale.format_uptime(uptime),
                bot_lines.join("\n")
            ),
        };
        if let Some(q) = quota {
            let badges: Vec<String> = [
                QuotaPool::Gemini,
                QuotaPool::Claude,
                QuotaPool::Codex,
                QuotaPool::Grok,
            ]
            .into_iter()
            .filter_map(|p| {
                let b = format_pool_badge(q, p)?;
                let w = if is_pool_low(q, p) { " ⚠️" } else { "" };
                Some(format!("{b}{w}"))
            })
            .collect();
            if !badges.is_empty() {
                desc.push_str(&match locale {
                    Locale::En => format!("\n\nQuota: {}", badges.join(" ")),
                    Locale::ZhCn => format!("\n\n额度速览：{}", badges.join(" ")),
                });
            }
        }
        return json!({
            "title": locale.pick("📡 All Assistants Overview", "📡 全机运行总览"),
            "color": color,
            "description": crate::live_trace::shorten_long_paths_in_text(&desc),
            "footer": {"text": locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见")}
        });
    }

    let Some(target_owned) = find_target_route_or_clone(daemon, live_routes, clones, channel_id)
    else {
        return json!({
            "title": locale.pick("⚪ No Assistant Bound", "⚪ 未找到绑定负责人"),
            "color": COLOR_AMBER,
            "description": locale.pick(
                "No active assistant is bound to this channel.",
                "当前频道暂未绑定活跃负责人。"
            ),
            "footer": {"text": locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见")}
        });
    };
    let target = &target_owned;
    let ov = overrides.get(&target.spec.lane_key);
    let lane_tel = snap["lanes"]
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .find(|l| l["lane_key"].as_str() == Some(&target.spec.lane_key))
        })
        .cloned()
        .unwrap_or(Value::Null);
    let bot_online = snap["bots"]
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .find(|b| b["actor_key"].as_str() == Some(&target.bot.actor_key))
        })
        .is_some_and(|b| b["online"] == true);
    let queued = lane_tel["queued"].as_u64().unwrap_or(0);
    let in_flight =
        lane_tel["in_flight"] == true || lane_in_flight(telemetry, clones, &target.spec.lane_key);
    let (rt_desc, model_label, conv_short, pool, fast_opt) =
        effective_lane_model_and_pool(target, ov.as_ref(), &catalog);

    let desktop_proxy_actor = clones
        .and_then(|reg| reg.get(&target.spec.lane_key))
        .and_then(|rec| rec.desktop_actor);
    let status_val = if let Some(ref actor) = desktop_proxy_actor {
        let st = desktop_hub.and_then(|h| {
            h.bot_statuses()
                .into_iter()
                .find(|s| s["bot"].as_str() == Some(actor.as_str()))
        });
        let consumer_online = st
            .as_ref()
            .is_some_and(|s| s["waiter_online"].as_bool() == Some(true));
        let busy = st.as_ref().is_some_and(|s| !s["in_flight"].is_null());
        if !consumer_online {
            match locale {
                Locale::En => format!("🔴 Desktop proxy offline (`batonbird wait {actor}`)"),
                Locale::ZhCn => format!("🔴 桌面代理离线（`batonbird wait {actor}`）"),
            }
        } else if busy {
            match locale {
                Locale::En => format!("🟡 Desktop proxy online · Running (`{actor}`)"),
                Locale::ZhCn => format!("🟡 桌面代理在线 · 执行中（`{actor}`）"),
            }
        } else {
            match locale {
                Locale::En => format!("🟢 Desktop proxy online · Idle (`{actor}`)"),
                Locale::ZhCn => format!("🟢 桌面代理在线 · 空闲（`{actor}`）"),
            }
        }
    } else if !bot_online {
        match locale {
            Locale::En => format!("🔴 Offline ({rt_desc})"),
            Locale::ZhCn => format!("🔴 离线（{rt_desc}）"),
        }
    } else if in_flight {
        match locale {
            Locale::En => format!("🟡 Online · Running ({rt_desc})"),
            Locale::ZhCn => format!("🟡 在线 · 执行中（{rt_desc}）"),
        }
    } else if queued > 0 {
        match locale {
            Locale::En => format!("🟡 Online · {queued} queued ({rt_desc})"),
            Locale::ZhCn => format!("🟡 在线 · 排队 {queued} 条（{rt_desc}）"),
        }
    } else {
        match locale {
            Locale::En => format!("🟢 Online · Idle ({rt_desc})"),
            Locale::ZhCn => format!("🟢 在线 · 空闲（{rt_desc}）"),
        }
    };
    let mut model_val = if has_active_override(target, ov.as_ref()) {
        format!("`{model_label}` · {}", locale.pick("overridden", "已切换"))
    } else {
        format!("`{model_label}`")
    };
    if let Some(fast) = fast_opt {
        model_val.push_str(&format!(
            "\n⚡ Fast: {}",
            if fast {
                locale.pick("On", "开启")
            } else {
                locale.pick("Off", "关闭")
            }
        ));
    }
    let pool_val = match quota {
        Some(q) => {
            let mut txt = format_pool_detail_value_in(q, pool, now_epoch, locale);
            if let Some(hint) = alternate_healthy_pool_hint_in(q, pool, locale) {
                txt.push_str(&format!("\n⚠️ {hint}"));
            }
            txt
        }
        None => locale
            .pick("⚪ Fetching live quota…", "⚪ 正在获取实时额度…")
            .to_owned(),
    };
    let p_min = quota.and_then(|q| pool_min_pct(q, pool));
    let color = if !bot_online || p_min.is_some_and(|m| m < LOW_QUOTA_PCT) {
        COLOR_RED
    } else if in_flight || queued > 0 || p_min.is_some_and(|m| m < WARN_QUOTA_PCT) {
        COLOR_AMBER
    } else {
        COLOR_GREEN
    };
    let footer_text = match (conv_short, locale) {
        (Some(cid), Locale::En) => format!("Session {cid} · 0-Token · Only visible to you"),
        (None, Locale::En) => "0-Token · Only visible to you".to_owned(),
        (Some(cid), Locale::ZhCn) => format!("会话 {cid} · 0-Token · 仅自己可见"),
        (None, Locale::ZhCn) => "0-Token · 仅自己可见".to_owned(),
    };
    let clone_rec = clones.and_then(|reg| reg.get(&target.spec.lane_key));
    let ctx_usage = super::context_tokens::resolve_target_context_tokens(
        target,
        ov.as_ref(),
        clone_rec.as_ref(),
    );
    let status_val = crate::live_trace::shorten_long_paths_in_text(&status_val);
    let pool_val = crate::live_trace::shorten_long_paths_in_text(&pool_val);
    let mut fields = vec![
        json!({"name": locale.pick("Status", "运行状态"), "value": status_val, "inline": true}),
        json!({"name": locale.pick("Model", "当前模型"), "value": model_val, "inline": true}),
    ];
    if let Some(usage) = ctx_usage {
        let mut val = format!("`{}`", usage.format_compact());
        if usage.post_checkpoint {
            val.push_str(locale.pick(" · compacted", " · 已压缩"));
        }
        fields.push(json!({
            "name": locale.pick("Context", "上下文水位"),
            "value": val,
            "inline": true
        }));
    }
    fields.push(json!({
        "name": locale.pick("Quota Pool", "所属额度池"),
        "value": pool_val,
        "inline": false
    }));
    json!({
        "title": match locale {
            Locale::En => format!("{} · Status", human_bot_title(&target.bot)),
            Locale::ZhCn => format!("{} · 运行状态", human_bot_title(&target.bot)),
        },
        "color": color,
        "fields": fields,
        "footer": {"text": footer_text}
    })
}

fn default_model_and_effort_for_engine(
    route: &CompiledRoute,
    engine: ActiveEngine,
) -> (String, String) {
    match engine {
        ActiveEngine::Agy => (MODEL.to_owned(), "high".to_owned()),
        ActiveEngine::Codex => match &route.spec.runtime {
            DaemonRuntimeSpec::Codex { model, effort, .. } => (model.clone(), effort.clone()),
            _ => (
                DEFAULT_CODEX_MODEL.to_owned(),
                DEFAULT_CODEX_EFFORT.to_owned(),
            ),
        },
        ActiveEngine::Grok => (
            DEFAULT_GROK_MODEL.to_owned(),
            DEFAULT_GROK_EFFORT.to_owned(),
        ),
    }
}

fn saved_sessions_summary(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
) -> Option<String> {
    let sessions = ov.map(|o| &o.engine_sessions);
    let has_agy_saved = matches!(route.spec.runtime, DaemonRuntimeSpec::Agy { .. })
        || sessions.is_some_and(|m| m.contains_key("agy"));
    let has_codex_saved = matches!(
        route.spec.runtime,
        DaemonRuntimeSpec::Codex {
            session_id: Some(_),
            ..
        }
    ) || sessions.is_some_and(|m| m.contains_key("codex"));
    let has_grok_saved = sessions.is_some_and(|m| m.contains_key("grok"));
    let extra_count =
        usize::from(has_agy_saved) + usize::from(has_codex_saved) + usize::from(has_grok_saved);
    if extra_count < 2 {
        return None;
    }
    let mut parts = Vec::new();
    if has_agy_saved {
        parts.push("AGY ✅");
    }
    if has_codex_saved {
        parts.push("Codex ✅");
    }
    if has_grok_saved {
        parts.push("Grok ✅");
    }
    Some(format!(
        "-# 会话保留：{}（切回无缝续聊）",
        parts.join(" · ")
    ))
}

fn build_engine_row_in(
    target: &CompiledRoute,
    active_engine: ActiveEngine,
    has_override: bool,
    locale: Locale,
) -> Value {
    let eng_btn = |eng: ActiveEngine, label: &str| {
        json!({
            "type": 2,
            "style": if active_engine == eng { 1 } else { 2 },
            "label": label,
            "custom_id": format!("bb:model_eng:{}:{}", target.spec.lane_key, eng.as_str())
        })
    };
    json!({
        "type": 1,
        "components": [
            eng_btn(ActiveEngine::Agy, "💎 AGY"),
            eng_btn(ActiveEngine::Codex, "⚡ Codex"),
            eng_btn(ActiveEngine::Grok, "🚀 Grok"),
            {
                "type": 2,
                "style": 2,
                "label": locale.pick("Reset", "恢复默认"),
                "custom_id": format!("bb:model_reset:{}", target.spec.lane_key),
                "disabled": !has_override
            }
        ]
    })
}

fn build_catalog_select_options(
    models: &[ModelGroup],
    cur_id: &str,
    quota: Option<&QuotaSnapshot>,
) -> Vec<Value> {
    let mut opts: Vec<Value> = models
        .iter()
        .take(25)
        .map(|g| {
            let desc = quota
                .and_then(|q| {
                    let b = format_pool_badge(q, g.pool)?;
                    Some(truncate_choice_name(&format!(
                        "{b} · {}",
                        g.efforts.join("/")
                    )))
                })
                .unwrap_or_else(|| truncate_choice_name(&format!("档位：{}", g.efforts.join("/"))));
            json!({
                "label": truncate_choice_name(&g.display_name),
                "value": g.base_id,
                "description": desc,
                "default": g.base_id == cur_id
            })
        })
        .collect();
    if opts.is_empty() {
        opts.push(json!({
            "label": truncate_choice_name(cur_id),
            "value": cur_id,
            "description": "当前模型",
            "default": true
        }));
    } else if !opts.iter().any(|o| o["default"] == true)
        && let Some(first) = opts.first_mut()
    {
        first["default"] = json!(true);
    }
    opts
}

/// Build single-layer colored Embed card + flat 3-row controls for `/model`.
/// Row 1: Engine buttons (`💎 AGY` / `⚡ Codex` / `🚀 Grok` + `恢复默认`).
/// Row 2: `StringSelect` (active engine's dynamic model catalog + pool badge).
/// Row 3: Effort buttons (plus `⚡ Fast` on Codex).
/// DesktopPull lanes return zero controls (read-only).
#[allow(clippy::too_many_arguments)]
pub fn build_model_panel(
    target: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    model_catalog: &ModelCatalogStore,
    quota: Option<&QuotaSnapshot>,
    in_flight: bool,
    notice: Option<&str>,
    now_epoch: i64,
) -> (Value, Value) {
    build_model_panel_in(
        target,
        ov,
        model_catalog,
        quota,
        in_flight,
        notice,
        now_epoch,
        Locale::ZhCn,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_model_panel_in(
    target: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    model_catalog: &ModelCatalogStore,
    quota: Option<&QuotaSnapshot>,
    in_flight: bool,
    notice: Option<&str>,
    now_epoch: i64,
    locale: Locale,
) -> (Value, Value) {
    let catalog = model_catalog.cached_agy();
    let (rt_desc, model_label, _, pool, fast_opt) =
        effective_lane_model_and_pool(target, ov, &catalog);
    let override_active = has_active_override(target, ov);
    let title = match locale {
        Locale::En => format!("{} · Model Settings", human_bot_title(&target.bot)),
        Locale::ZhCn => format!("{} · 模型配置", human_bot_title(&target.bot)),
    };
    let mut model_val = if override_active {
        format!(
            "{rt_desc}\n`{model_label}` · {}",
            locale.pick("overridden", "已切换")
        )
    } else {
        format!(
            "{rt_desc}\n`{model_label}` · {}",
            locale.pick("default", "默认")
        )
    };
    if let Some(fast) = fast_opt {
        model_val.push_str(&format!(
            "\n⚡ Fast: {}",
            if fast {
                locale.pick("On", "开启")
            } else {
                locale.pick("Off", "关闭")
            }
        ));
    }
    let pool_val = match quota {
        Some(q) => {
            let mut txt = format_pool_detail_value_in(q, pool, now_epoch, locale);
            if let Some(hint) = alternate_healthy_pool_hint_in(q, pool, locale) {
                txt.push_str(&format!("\n⚠️ {hint}"));
            }
            txt
        }
        None => locale
            .pick("⚪ Fetching live quota…", "⚪ 正在获取实时额度…")
            .to_owned(),
    };
    let color = if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        pool_color(quota, pool)
    } else if in_flight {
        COLOR_AMBER
    } else {
        pool_color(quota, pool)
    };

    let mut desc_parts = Vec::new();
    if let Some(n) = notice.filter(|s| !s.trim().is_empty()) {
        desc_parts.push(n.to_owned());
    }
    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        desc_parts.push(
            locale
                .pick(
                    "Desktop sessions are managed directly in the Antigravity client; switch models in the desktop UI.",
                    "桌面协同会话由 Antigravity 客户端直接管理，请在桌面端切换模型。",
                )
                .to_owned(),
        );
    } else {
        if let Some(sess_line) = saved_sessions_summary(target, ov) {
            desc_parts.push(sess_line);
        }
        if in_flight {
            desc_parts.push(
                locale
                    .pick(
                        "⏳ A turn is currently running; use `/stop` to apply immediately.",
                        "⏳ 当前正在执行中，如需立即生效可先敲 `/stop`。",
                    )
                    .to_owned(),
            );
        }
    }
    let mut embed = json!({
        "title": title,
        "color": color,
        "fields": [
            {"name": locale.pick("Engine / Model", "当前引擎 / 模型"), "value": model_val, "inline": true},
            {"name": locale.pick("Quota Pool", "所属额度池"), "value": pool_val, "inline": false}
        ],
        "footer": {"text": locale.pick(
            "Applies on next message · Saved sessions kept intact · Only visible to you",
            "切换后下一条消息生效 · 原引擎会话保留不删 · 仅自己可见"
        )}
    });
    if !desc_parts.is_empty() {
        embed["description"] = json!(desc_parts.join("\n"));
    }

    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        return (embed, json!([]));
    }

    let active_engine = effective_engine_for_route(target, ov);
    let row1 = build_engine_row_in(target, active_engine, override_active, locale);
    let (row2, row3) = match active_engine {
        ActiveEngine::Agy => {
            let cur_cli = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
            let cur_planner = ov
                .and_then(|o| o.planner.as_deref())
                .or_else(|| default_planner_for_agy_model(cur_cli));
            let (cur_base, cur_eff) = if crate::neon::is_agy_orchestrator(cur_cli) {
                let eff = cur_planner
                    .and_then(|p| super::model_catalog::split_model_effort_suffix(p).1)
                    .unwrap_or("high");
                (cur_cli, eff)
            } else {
                let (b, e) = super::model_catalog::split_model_effort_suffix(cur_cli);
                (b, e.unwrap_or("high"))
            };
            let options = build_catalog_select_options(&catalog.groups, cur_base, quota);
            let supported = catalog
                .find_group(cur_base)
                .map(|g| g.efforts.as_slice())
                .unwrap_or(&[]);
            let mut eff_btns = Vec::new();
            for (eff, label) in [
                ("low", "Low"),
                ("medium", "Medium"),
                ("high", "High"),
                ("xhigh", "XHigh"),
            ] {
                if !supported.is_empty() && !supported.iter().any(|e| e == eff) {
                    continue;
                }
                eff_btns.push(json!({
                    "type": 2,
                    "style": if cur_eff == eff { 1 } else { 2 },
                    "label": label,
                    "custom_id": format!("bb:model_eff:{}:{eff}", target.spec.lane_key)
                }));
            }
            (
                json!({
                    "type": 1,
                    "components": [{
                        "type": 3,
                        "custom_id": format!("bb:model_sel:{}", target.spec.lane_key),
                        "placeholder": locale.pick("Select AGY model…", "选择 AGY 模型..."),
                        "options": options
                    }]
                }),
                json!({"type": 1, "components": eff_btns}),
            )
        }
        ActiveEngine::Codex => {
            let (def_m, def_e) = default_model_and_effort_for_engine(target, ActiveEngine::Codex);
            let cur_m = ov.and_then(|o| o.model.as_deref()).unwrap_or(&def_m);
            let cur_e = ov.and_then(|o| o.effort.as_deref()).unwrap_or(&def_e);
            let cur_f = ov
                .and_then(|o| o.fast)
                .unwrap_or(match &target.spec.runtime {
                    DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                    _ => false,
                });
            let restricted = is_restricted_shared_domain(&target.spec.trust_domain)
                || matches!(target.spec.surface, RouteSurfaceSpec::SharedLocked { .. });
            let codex_models = model_catalog.cached_codex();
            let options = build_catalog_select_options(&codex_models, cur_m, quota);
            let mut eff_btns = Vec::new();
            for (eff, label) in [
                ("low", "Low"),
                ("medium", "Medium"),
                ("high", "High"),
                ("xhigh", "XHigh"),
            ] {
                eff_btns.push(json!({
                    "type": 2,
                    "style": if cur_e == eff { 1 } else { 2 },
                    "label": label,
                    "custom_id": format!("bb:model_eff:{}:{eff}", target.spec.lane_key)
                }));
            }
            eff_btns.push(json!({
                "type": 2,
                "style": if cur_f { 1 } else { 2 },
                "label": "⚡ Fast",
                "custom_id": format!("bb:model_fast:{}", target.spec.lane_key),
                "disabled": restricted
            }));
            (
                json!({
                    "type": 1,
                    "components": [{
                        "type": 3,
                        "custom_id": format!("bb:model_sel:{}", target.spec.lane_key),
                        "placeholder": locale.pick("Select Codex model…", "选择 Codex 模型..."),
                        "options": options
                    }]
                }),
                json!({"type": 1, "components": eff_btns}),
            )
        }
        ActiveEngine::Grok => {
            let cur_m = ov
                .and_then(|o| o.model.as_deref())
                .unwrap_or(DEFAULT_GROK_MODEL);
            let cur_e = ov
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(DEFAULT_GROK_EFFORT);
            let grok_models = model_catalog.cached_grok();
            let options = build_catalog_select_options(&grok_models, cur_m, quota);
            let mut eff_btns = Vec::new();
            for (eff, label) in [("low", "Low"), ("medium", "Medium"), ("high", "High")] {
                eff_btns.push(json!({
                    "type": 2,
                    "style": if cur_e == eff { 1 } else { 2 },
                    "label": label,
                    "custom_id": format!("bb:model_eff:{}:{eff}", target.spec.lane_key)
                }));
            }
            (
                json!({
                    "type": 1,
                    "components": [{
                        "type": 3,
                        "custom_id": format!("bb:model_sel:{}", target.spec.lane_key),
                        "placeholder": locale.pick("Select Grok model…", "选择 Grok 模型..."),
                        "options": options
                    }]
                }),
                json!({"type": 1, "components": eff_btns}),
            )
        }
    };
    (embed, json!([row1, row2, row3]))
}

pub fn apply_engine_switch(
    daemon: &ValidatedDaemon,
    target: &CompiledRoute,
    overrides: &RuntimeOverridesStore,
    in_flight: bool,
    new_engine: ActiveEngine,
) -> String {
    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        return format!(
            "桌面车道 `{}` 不支持跨引擎热切，请在 Antigravity 客户端 UI 操作。",
            target.spec.lane_key
        );
    }
    let siblings = sibling_lane_keys(daemon, target);
    let current = overrides.get(&target.spec.lane_key);
    let prev_engine = effective_engine_for_route(target, current.as_ref());
    if prev_engine == new_engine {
        return format!(
            "当前已处于 {} {} 引擎。",
            new_engine.icon(),
            new_engine.display_name()
        );
    }
    let (def_model, def_effort) = default_model_and_effort_for_engine(target, new_engine);
    let (model, planner, effort) = match new_engine {
        ActiveEngine::Agy => (
            Some(def_model.clone()),
            default_planner_for_agy_model(&def_model).map(str::to_owned),
            None,
        ),
        ActiveEngine::Codex | ActiveEngine::Grok => {
            (Some(def_model.clone()), None, Some(def_effort.clone()))
        }
    };
    let next = LaneRuntimeOverride {
        engine: Some(new_engine),
        model,
        planner,
        effort,
        fast: None,
        engine_sessions: current
            .as_ref()
            .map(|c| c.engine_sessions.clone())
            .unwrap_or_default(),
        last_active_engine: current.and_then(|c| c.last_active_engine),
        updated_epoch: now_epoch_secs(),
    };
    if overrides.set_for_lanes(&siblings, next).is_err() {
        return "写入 `runtime-overrides.json` 失败。".to_owned();
    }
    let busy_note = if in_flight {
        "\n- ⏳ 当前车道正在执行中，如需立即生效可先敲 `/stop`。"
    } else {
        ""
    };
    format!(
        "✅ 已切换引擎：{} {} → {} {}（默认 `{def_model} · {def_effort}`；原引擎会话已完整保留，切回可无缝续聊）{busy_note}\n-# 同步 {} 条共享会话车道 · 已写入 `runtime-overrides.json`（0600）",
        prev_engine.icon(),
        prev_engine.display_name(),
        new_engine.icon(),
        new_engine.display_name(),
        siblings.len()
    )
}

#[allow(clippy::too_many_arguments)]
pub fn apply_model_command(
    daemon: &ValidatedDaemon,
    target: &CompiledRoute,
    overrides: &RuntimeOverridesStore,
    catalog: &AgyModelCatalog,
    in_flight: bool,
    model_arg: Option<&str>,
    effort_arg: Option<&str>,
    fast_arg: Option<bool>,
) -> String {
    let siblings = sibling_lane_keys(daemon, target);
    let current = overrides.get(&target.spec.lane_key);
    let no_args = model_arg.is_none() && effort_arg.is_none() && fast_arg.is_none();
    let busy_note = if in_flight {
        "\n- ⏳ 当前车道正在执行中，如需立即生效可先敲 `/stop` 中断当前回合。"
    } else {
        ""
    };

    if no_args {
        return match &target.spec.runtime {
            DaemonRuntimeSpec::Agy { .. } => {
                let model = current
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .unwrap_or(MODEL);
                let planner = current
                    .as_ref()
                    .and_then(|o| o.planner.as_deref())
                    .or_else(|| default_planner_for_agy_model(model));
                let label = catalog.format_effective_label(
                    model,
                    planner,
                    current.as_ref().and_then(|o| o.effort.as_deref()),
                );
                let names: Vec<&str> = catalog
                    .groups
                    .iter()
                    .map(|g| g.display_name.as_str())
                    .collect();
                format!(
                    "**当前 AGY 车道配置** (`{}`)\n- 模型：`{label}` | fast：`N/A`\n- 可选：{}\n-# 恢复默认敲 `/model reset`",
                    target.spec.lane_key,
                    names.join("、")
                )
            }
            DaemonRuntimeSpec::Codex {
                model,
                effort,
                fast,
                ..
            } => {
                let m = current
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .unwrap_or(model);
                let e = current
                    .as_ref()
                    .and_then(|o| o.effort.as_deref())
                    .unwrap_or(effort);
                let f = current.as_ref().and_then(|o| o.fast).unwrap_or(*fast);
                format!(
                    "**当前 Codex 车道配置** (`{}`)\n- 模型：`{m} · {e}` | fast：`{f}`",
                    target.spec.lane_key
                )
            }
            DaemonRuntimeSpec::DesktopPull {
                transcript_path, ..
            } => {
                let latest = transcript_path
                    .as_deref()
                    .and_then(read_latest_transcript_model_info)
                    .map(|info| {
                        catalog.format_effective_label(&info.model, None, info.effort.as_deref())
                    })
                    .unwrap_or_else(|| "未知".to_owned());
                format!(
                    "**当前桌面车道为只读** (`{}`)\n- 最新 transcript 模型：`{latest}`\n- 如需切换模型，请直接在 Antigravity 客户端 UI 操作。",
                    target.spec.lane_key
                )
            }
        };
    }

    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        return format!(
            "桌面车道 `{}` 不支持远程热切模型，请在 Antigravity 客户端 UI 中切换。",
            target.spec.lane_key
        );
    }

    let active_engine = effective_engine_for_route(target, current.as_ref());
    if model_arg.is_some_and(|m| m.trim().eq_ignore_ascii_case("reset")) {
        let (_, before_label, _, _, _) =
            effective_lane_model_and_pool(target, current.as_ref(), catalog);
        let (_, baseline_label, _, _, _) = effective_lane_model_and_pool(target, None, catalog);
        return match overrides.reset_for_lanes(&siblings) {
            Ok(true) => format!(
                "✅ 已切换：{before_label} → {baseline_label}（已恢复默认，下一条消息生效）{busy_note}"
            ),
            Ok(false) => format!(
                "当前 `{}` 已处于默认基线 `{baseline_label}`。",
                target.spec.lane_key
            ),
            Err(_) => "写入覆盖状态失败，请检查 state_dir 权限。".to_owned(),
        };
    }

    if let Some(e) = effort_arg
        && !is_valid_effort(e)
    {
        return format!("不支持的 effort `{e}`（可选：none/low/medium/high/xhigh/max）。");
    }

    match active_engine {
        ActiveEngine::Agy => {
            let cur_m = current
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.model.as_deref());
            let cur_p = current
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.planner.as_deref());
            let before_label = catalog.format_effective_label(
                cur_m.unwrap_or(MODEL),
                cur_p.or_else(|| default_planner_for_agy_model(cur_m.unwrap_or(MODEL))),
                current.as_ref().and_then(|o| o.effort.as_deref()),
            );
            let fast_note = if fast_arg.is_some() {
                "\n- ⚠️ AGY 无独立 `fast` 布尔开关，已忽略 `fast` 参数（可改用 `effort` 或低延迟模型）。"
            } else {
                ""
            };
            if model_arg.is_none() && effort_arg.is_none() {
                return format!("未产生有效变更{fast_note}");
            }
            let resolved = match catalog.resolve_selection(model_arg, effort_arg, cur_m, cur_p) {
                Ok(r) => r,
                Err(msg) => return msg,
            };
            let preserved_engine = current.as_ref().and_then(|o| o.engine);
            let preserved_sessions = current
                .as_ref()
                .map(|o| o.engine_sessions.clone())
                .unwrap_or_default();
            let preserved_last = current.as_ref().and_then(|o| o.last_active_engine);
            // Store `effort: None` so suffixed normal models and orchestrators never emit `--effort`.
            let next = LaneRuntimeOverride {
                engine: preserved_engine,
                model: Some(resolved.cli_model),
                planner: resolved.planner,
                effort: None,
                fast: None,
                engine_sessions: preserved_sessions,
                last_active_engine: preserved_last,
                updated_epoch: now_epoch_secs(),
            };
            if overrides.set_for_lanes(&siblings, next).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            format!(
                "✅ 已切换：{before_label} → {}（下一条消息生效；恢复默认敲 /model reset）{busy_note}{fast_note}\n-# 同步 {} 条共享会话车道 · 已写入 `runtime-overrides.json`（0600），未改 `daemon.json`",
                resolved.display_label,
                siblings.len()
            )
        }
        ActiveEngine::Codex => {
            let (def_m, def_e) = default_model_and_effort_for_engine(target, ActiveEngine::Codex);
            let def_f = match &target.spec.runtime {
                DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                _ => false,
            };
            let restricted = is_restricted_shared_domain(&target.spec.trust_domain)
                || matches!(target.spec.surface, RouteSurfaceSpec::SharedLocked { .. });
            if restricted && fast_arg == Some(true) {
                return "受限/共享车道永久禁止开启 `fast: true`。".to_owned();
            }
            let before_m = current
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .unwrap_or(&def_m);
            let before_e = current
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(&def_e);
            let before_label = format!("{before_m} · {before_e}");
            let mut next = current.unwrap_or_default();
            if let Some(raw) = model_arg {
                let trimmed = raw.trim();
                if trimmed.is_empty()
                    || trimmed.starts_with('-')
                    || trimmed.chars().any(char::is_control)
                {
                    return "非法模型名称。".to_owned();
                }
                next.model = Some(trimmed.to_owned());
            }
            if let Some(e) = effort_arg {
                next.effort = Some(e.to_owned());
            }
            if let Some(f) = fast_arg {
                next.fast = Some(f);
            }
            next.updated_epoch = now_epoch_secs();
            if overrides.set_for_lanes(&siblings, next.clone()).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            let m = next.model.as_deref().unwrap_or(&def_m);
            let e = next.effort.as_deref().unwrap_or(&def_e);
            let f = next.fast.unwrap_or(def_f);
            format!(
                "✅ 已切换：{before_label} → {m} · {e}（fast={f}，下一条消息生效；恢复默认敲 /model reset）{busy_note}"
            )
        }
        ActiveEngine::Grok => {
            let before_m = current
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .unwrap_or(DEFAULT_GROK_MODEL);
            let before_e = current
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(DEFAULT_GROK_EFFORT);
            let before_label = format!("{before_m} · {before_e}");
            let mut next = current.unwrap_or_default();
            next.engine = Some(ActiveEngine::Grok);
            next.planner = None;
            next.fast = None;
            if let Some(raw) = model_arg {
                let trimmed = raw.trim();
                if validate_grok_model_switch(trimmed).is_err() {
                    return format!("Grok 仅允许 `grok-*` 模型（已拦截 `{trimmed}` 防额外扣费）。");
                }
                next.model = Some(trimmed.to_owned());
            }
            if let Some(e) = effort_arg {
                next.effort = Some(e.to_owned());
            }
            next.updated_epoch = now_epoch_secs();
            if overrides.set_for_lanes(&siblings, next.clone()).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            let m = next.model.as_deref().unwrap_or(DEFAULT_GROK_MODEL);
            let e = next.effort.as_deref().unwrap_or(DEFAULT_GROK_EFFORT);
            format!(
                "✅ 已切换：{before_label} → {m} · {e}（下一条消息生效；恢复默认敲 /model reset）{busy_note}"
            )
        }
    }
}

pub fn validate_grok_model_switch(model: &str) -> Result<()> {
    if is_allowed_grok_model(model.trim()) {
        Ok(())
    } else {
        Err("grok_model_not_allowed")
    }
}

#[allow(clippy::too_many_arguments)]
fn respond_model_panel_with_swr_in(
    ctx: &SlashContext<'_>,
    interaction_id: &str,
    application_id: &str,
    token: &str,
    target: &CompiledRoute,
    in_flight: bool,
    notice: Option<&str>,
    is_component_update: bool,
    locale: Locale,
) {
    let cached = ctx.quota_store.cached_latest();
    let updated_ov = ctx.overrides.get(&target.spec.lane_key);
    match cached {
        Some((snap, true)) => {
            let (embed, comps) = build_model_panel_in(
                target,
                updated_ov.as_ref(),
                ctx.model_catalog,
                Some(&snap),
                in_flight,
                notice,
                now_epoch_secs(),
                locale,
            );
            let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
            if is_component_update {
                let _ = ctx.api.respond_interaction_update_v2(
                    interaction_id,
                    token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                );
            } else {
                let _ = ctx
                    .api
                    .respond_interaction_ephemeral_v2(interaction_id, token, &v2);
            }
        }
        Some((stale, false)) => {
            let (embed, comps) = build_model_panel_in(
                target,
                updated_ov.as_ref(),
                ctx.model_catalog,
                Some(&stale),
                in_flight,
                notice,
                now_epoch_secs(),
                locale,
            );
            let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
            let sent = if is_component_update {
                ctx.api.respond_interaction_update_v2(
                    interaction_id,
                    token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                )
            } else {
                ctx.api
                    .respond_interaction_ephemeral_v2(interaction_id, token, &v2)
            };
            if !sent {
                return;
            }
            let api = Arc::clone(ctx.api);
            let quota_store = Arc::clone(ctx.quota_store);
            let overrides = Arc::clone(ctx.overrides);
            let catalog = Arc::clone(ctx.model_catalog);
            let target_owned = target.clone();
            let notice_owned = notice.map(str::to_owned);
            let app_id = application_id.to_owned();
            let tok = token.to_owned();
            let _ = thread::Builder::new()
                .name("model-quota-swr".to_owned())
                .spawn(move || {
                    let fresh = quota_store.get_or_refresh();
                    let latest_ov = overrides.get(&target_owned.spec.lane_key);
                    let (fresh_embed, fresh_comps) = build_model_panel_in(
                        &target_owned,
                        latest_ov.as_ref(),
                        &catalog,
                        Some(&fresh),
                        in_flight,
                        notice_owned.as_deref(),
                        now_epoch_secs(),
                        locale,
                    );
                    let fresh_v2 =
                        crate::components_v2::embed_to_v2_components(&fresh_embed, &fresh_comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
                });
        }
        None => {
            let deferred = if is_component_update {
                ctx.api
                    .respond_interaction_deferred_update(interaction_id, token)
            } else {
                ctx.api
                    .respond_interaction_deferred_ephemeral(interaction_id, token)
            };
            if !deferred {
                return;
            }
            let api = Arc::clone(ctx.api);
            let quota_store = Arc::clone(ctx.quota_store);
            let overrides = Arc::clone(ctx.overrides);
            let catalog = Arc::clone(ctx.model_catalog);
            let target_owned = target.clone();
            let notice_owned = notice.map(str::to_owned);
            let app_id = application_id.to_owned();
            let tok = token.to_owned();
            let _ = thread::Builder::new()
                .name("model-quota-cold".to_owned())
                .spawn(move || {
                    let fresh = quota_store.get_or_refresh();
                    let latest_ov = overrides.get(&target_owned.spec.lane_key);
                    let (fresh_embed, fresh_comps) = build_model_panel_in(
                        &target_owned,
                        latest_ov.as_ref(),
                        &catalog,
                        Some(&fresh),
                        in_flight,
                        notice_owned.as_deref(),
                        now_epoch_secs(),
                        locale,
                    );
                    let fresh_v2 =
                        crate::components_v2::embed_to_v2_components(&fresh_embed, &fresh_comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
                });
        }
    }
}

pub(crate) fn handle_slash_interaction(ctx: &SlashContext<'_>, parsed: ParsedSlashInteraction) {
    let locale = ctx
        .daemon
        .locale_setting
        .resolve_interaction(parsed.locale.as_deref(), parsed.guild_locale.as_deref());
    if !parsed.is_owner {
        match parsed.kind {
            SlashInteractionKind::Command => {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick(
                        "Only the owner can use this slash command.",
                        "仅限 Owner 使用此斜线命令。",
                    ),
                );
            }
            SlashInteractionKind::Autocomplete => {
                let _ = ctx.api.respond_interaction_autocomplete(
                    &parsed.interaction_id,
                    &parsed.token,
                    &[],
                );
            }
        }
        return;
    }

    if parsed.kind == SlashInteractionKind::Autocomplete {
        let choices = if parsed.command_name == "model" {
            let quota = ctx.quota_store.cached_latest().map(|(s, _)| s);
            let catalog = ctx.model_catalog.cached_agy();
            find_target_route_or_clone(ctx.daemon, ctx.live_routes, ctx.clones, parsed.channel_id)
                .map(|r| {
                    build_model_autocomplete_choices(
                        &r,
                        &catalog,
                        &parsed.focused_value,
                        quota.as_ref(),
                    )
                })
                .unwrap_or_default()
        } else if parsed.command_name == "cmd" {
            super::slash_exec::build_cmd_autocomplete_choices(
                ctx.daemon,
                ctx.clones,
                ctx.overrides,
                parsed.channel_id,
                &parsed.focused_value,
                locale,
            )
        } else {
            Vec::new()
        };
        let _ = ctx.api.respond_interaction_autocomplete(
            &parsed.interaction_id,
            &parsed.token,
            &choices,
        );
        return;
    }

    match parsed.command_name.as_str() {
        "status" => {
            let scope = parsed
                .string_options
                .get("scope")
                .map(String::as_str)
                .unwrap_or("current");
            let status_rows = status_action_rows_in(
                ctx.daemon,
                ctx.live_routes,
                ctx.clones,
                parsed.channel_id,
                scope,
                locale,
            );
            match ctx.quota_store.cached_latest() {
                Some((snap, true)) => {
                    let embed = build_status_embed_with_quota_in(
                        ctx.daemon,
                        ctx.live_routes,
                        ctx.clones,
                        ctx.telemetry,
                        ctx.desktop_hub,
                        ctx.overrides,
                        ctx.model_catalog,
                        ctx.socket_path,
                        parsed.channel_id,
                        scope,
                        Some(&snap),
                        now_epoch_secs(),
                        locale,
                    );
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &status_rows);
                    let _ = ctx.api.respond_interaction_ephemeral_v2(
                        &parsed.interaction_id,
                        &parsed.token,
                        &v2,
                    );
                }
                Some((stale, false)) => {
                    let embed = build_status_embed_with_quota_in(
                        ctx.daemon,
                        ctx.live_routes,
                        ctx.clones,
                        ctx.telemetry,
                        ctx.desktop_hub,
                        ctx.overrides,
                        ctx.model_catalog,
                        ctx.socket_path,
                        parsed.channel_id,
                        scope,
                        Some(&stale),
                        now_epoch_secs(),
                        locale,
                    );
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &status_rows);
                    if !ctx.api.respond_interaction_ephemeral_v2(
                        &parsed.interaction_id,
                        &parsed.token,
                        &v2,
                    ) {
                        return;
                    }
                    let api = Arc::clone(ctx.api);
                    let daemon = Arc::clone(ctx.daemon);
                    let live_routes = ctx.live_routes.to_vec();
                    let clones_bg = ctx.clones.cloned();
                    let telemetry = Arc::clone(ctx.telemetry);
                    let desktop_hub = ctx.desktop_hub.cloned();
                    let overrides = Arc::clone(ctx.overrides);
                    let quota_store = Arc::clone(ctx.quota_store);
                    let model_catalog = Arc::clone(ctx.model_catalog);
                    let socket_path = ctx.socket_path.to_path_buf();
                    let ch_id = parsed.channel_id;
                    let scope_owned = scope.to_owned();
                    let app_id = parsed.application_id;
                    let tok = parsed.token;
                    let _ = thread::Builder::new()
                        .name("status-quota-swr".to_owned())
                        .spawn(move || {
                            let fresh = quota_store.get_or_refresh();
                            let fresh_embed = build_status_embed_with_quota_in(
                                &daemon,
                                &live_routes,
                                clones_bg.as_ref(),
                                &telemetry,
                                desktop_hub.as_ref(),
                                &overrides,
                                &model_catalog,
                                &socket_path,
                                ch_id,
                                &scope_owned,
                                Some(&fresh),
                                now_epoch_secs(),
                                locale,
                            );
                            let fresh_v2 = crate::components_v2::embed_to_v2_components(
                                &fresh_embed,
                                &status_rows,
                            );
                            let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
                        });
                }
                None => {
                    if !ctx.api.respond_interaction_deferred_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                    ) {
                        return;
                    }
                    let api = Arc::clone(ctx.api);
                    let daemon = Arc::clone(ctx.daemon);
                    let live_routes = ctx.live_routes.to_vec();
                    let clones_bg = ctx.clones.cloned();
                    let telemetry = Arc::clone(ctx.telemetry);
                    let desktop_hub = ctx.desktop_hub.cloned();
                    let overrides = Arc::clone(ctx.overrides);
                    let quota_store = Arc::clone(ctx.quota_store);
                    let model_catalog = Arc::clone(ctx.model_catalog);
                    let socket_path = ctx.socket_path.to_path_buf();
                    let ch_id = parsed.channel_id;
                    let scope_owned = scope.to_owned();
                    let app_id = parsed.application_id;
                    let tok = parsed.token;
                    let _ = thread::Builder::new()
                        .name("status-quota-cold".to_owned())
                        .spawn(move || {
                            let fresh = quota_store.get_or_refresh();
                            let fresh_embed = build_status_embed_with_quota_in(
                                &daemon,
                                &live_routes,
                                clones_bg.as_ref(),
                                &telemetry,
                                desktop_hub.as_ref(),
                                &overrides,
                                &model_catalog,
                                &socket_path,
                                ch_id,
                                &scope_owned,
                                Some(&fresh),
                                now_epoch_secs(),
                                locale,
                            );
                            let fresh_v2 = crate::components_v2::embed_to_v2_components(
                                &fresh_embed,
                                &status_rows,
                            );
                            let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
                        });
                }
            }
        }
        "model" => {
            let Some(target) = find_target_route_or_clone(
                ctx.daemon,
                ctx.live_routes,
                ctx.clones,
                parsed.channel_id,
            ) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick(
                        "No active assistant is bound to this channel.",
                        "当前频道未绑定活跃负责人。",
                    ),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let model_arg = parsed.string_options.get("model").map(String::as_str);
            let effort_arg = parsed.string_options.get("effort").map(String::as_str);
            let fast_arg = parsed.bool_options.get("fast").copied();
            let notice =
                (model_arg.is_some() || effort_arg.is_some() || fast_arg.is_some()).then(|| {
                    let msg = apply_model_command(
                        ctx.daemon,
                        &target,
                        ctx.overrides,
                        &catalog,
                        in_flight,
                        model_arg,
                        effort_arg,
                        fast_arg,
                    );
                    sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
                    msg
                });
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                notice.as_deref(),
                false,
                locale,
            );
        }
        "quota" => {
            let comps = build_quota_view_components_in(QuotaView::Overview, false, locale);
            if let Some(cached) = ctx.quota_store.cached_if_fresh() {
                let embed = build_quota_embed_in(&cached, QuotaView::Overview, locale);
                let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                let _ = ctx.api.respond_interaction_ephemeral_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    &v2,
                );
                return;
            }
            if !ctx
                .api
                .respond_interaction_deferred_ephemeral(&parsed.interaction_id, &parsed.token)
            {
                return;
            }
            let api = Arc::clone(ctx.api);
            let store = Arc::clone(ctx.quota_store);
            let app_id = parsed.application_id;
            let token = parsed.token;
            let _ = thread::Builder::new()
                .name("quota-refresh".to_owned())
                .spawn(move || {
                    let snap = store.get_or_refresh();
                    let embed = build_quota_embed_in(&snap, QuotaView::Overview, locale);
                    let comps = build_quota_view_components_in(QuotaView::Overview, false, locale);
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                });
        }
        "stop" => {
            let Some(target) = find_target_route_or_clone(
                ctx.daemon,
                ctx.live_routes,
                ctx.clones,
                parsed.channel_id,
            ) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick(
                        "No active assistant is bound to this channel.",
                        "当前频道未绑定活跃负责人。",
                    ),
                );
                return;
            };
            let reply = if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
                let busy = ctx
                    .desktop_hub
                    .and_then(|h| h.in_flight(&target.bot.actor_key))
                    .is_some();
                if busy {
                    locale
                        .pick(
                            "Desktop session is busy; stop it in the Antigravity desktop UI (queue head kept safe).",
                            "桌面会话正在运行中，请在 Antigravity 客户端 UI 点击停止（已保留队头安全）。",
                        )
                        .to_owned()
                } else {
                    locale
                        .pick("Desktop lane is idle.", "当前桌面车道空闲，无需停止。")
                        .to_owned()
                }
            } else if matches!(target.spec.surface, RouteSurfaceSpec::PrivateCollab { .. }) {
                if let Some(ledger_m) = ctx.collab_ledger
                    && let Ok(mut ledger) = ledger_m.lock()
                    && let Ok(msg_id) = parsed.interaction_id.parse::<u64>()
                {
                    let _ = ledger.trigger_owner_brake(parsed.channel_id, msg_id, "/stop");
                }
                for r in &ctx.daemon.routes {
                    if r.spec.mode.is_live()
                        && r.spec.channel.get() == parsed.channel_id
                        && let Some(flag) = ctx.cancellers.get(&r.spec.lane_key)
                    {
                        flag.store(true, Ordering::Release);
                    }
                }
                locale
                    .pick(
                        "⏹ Collaboration brake engaged; stop signal sent.",
                        "⏹ 已触发协作频道急刹并请求中断在途任务。",
                    )
                    .to_owned()
            } else {
                if let Some(flag) = ctx.cancellers.get(&target.spec.lane_key) {
                    flag.store(true, Ordering::Release);
                } else if let Some(reg) = ctx.clones {
                    reg.cancel(&target.spec.lane_key);
                }
                let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
                let title = human_bot_title(&target.bot);
                if in_flight {
                    match locale {
                        Locale::En => {
                            format!("⏹ Stop signal sent to **{title}**; interrupting safely…")
                        }
                        Locale::ZhCn => {
                            format!("⏹ 已向 **{title}** 发送停止信号，正在安全中断…")
                        }
                    }
                } else {
                    match locale {
                        Locale::En => format!("**{title}** is currently idle."),
                        Locale::ZhCn => format!("当前 **{title}** 空闲（已置位取消标记防护）。"),
                    }
                }
            };
            let stop_v2 = crate::components_v2::status_notice_card(
                COLOR_AMBER,
                locale.pick("⏹ Control", "⏹ 任务控制"),
                &reply,
                locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
            );
            let _ = ctx.api.respond_interaction_ephemeral_v2(
                &parsed.interaction_id,
                &parsed.token,
                &stop_v2,
            );
        }
        "jobs" => {
            let jobs_dir = ctx
                .daemon
                .config
                .quota
                .jobs_dir
                .clone()
                .or_else(super::jobs::default_scheduled_jobs_dir);
            let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let v2 = super::jobs::build_jobs_v2_panel_in(
                &snap,
                super::jobs::JobsView::Overview,
                "all",
                Some(ctx.daemon),
                locale,
                Some(ctx.pagination),
            );
            let _ = ctx.api.respond_interaction_ephemeral_v2(
                &parsed.interaction_id,
                &parsed.token,
                &v2,
            );
        }
        "compact" => {
            super::slash_exec::handle_compact_slash(ctx, parsed, locale);
        }
        "cmd" => {
            super::slash_exec::handle_cmd_slash(ctx, parsed, locale);
        }
        _ => {
            let _ = ctx.api.respond_interaction_ephemeral(
                &parsed.interaction_id,
                &parsed.token,
                locale.pick("Unknown command.", "未识别的命令。"),
            );
        }
    }
}

pub(crate) fn handle_component_interaction(
    ctx: &SlashContext<'_>,
    parsed: ParsedButtonInteraction,
) {
    let locale = ctx
        .daemon
        .locale_setting
        .resolve_interaction(parsed.locale.as_deref(), parsed.guild_locale.as_deref());
    match parsed.action {
        ButtonAction::QuotaView { view } => {
            let qv = QuotaView::parse(&view);
            if let Some(cached) = ctx.quota_store.cached_if_fresh() {
                let embed = build_quota_embed_in(&cached, qv, locale);
                let comps = build_quota_view_components_in(qv, false, locale);
                let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                let _ = ctx.api.respond_interaction_update_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                );
                return;
            }
            if !ctx
                .api
                .respond_interaction_deferred_update(&parsed.interaction_id, &parsed.token)
            {
                return;
            }
            let api = Arc::clone(ctx.api);
            let store = Arc::clone(ctx.quota_store);
            let app_id = parsed.application_id;
            let token = parsed.token;
            let _ = thread::Builder::new()
                .name("quota-view-refresh".to_owned())
                .spawn(move || {
                    let snap = store.get_or_refresh();
                    let embed = build_quota_embed_in(&snap, qv, locale);
                    let comps = build_quota_view_components_in(qv, false, locale);
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                });
        }
        ButtonAction::QuotaRefresh { view } => {
            let qv = QuotaView::parse(&view);
            if !ctx
                .api
                .respond_interaction_deferred_update(&parsed.interaction_id, &parsed.token)
            {
                return;
            }
            let api = Arc::clone(ctx.api);
            let store = Arc::clone(ctx.quota_store);
            let app_id = parsed.application_id;
            let token = parsed.token;
            let _ = thread::Builder::new()
                .name("quota-btn-refresh".to_owned())
                .spawn(move || {
                    let snap = store.force_refresh();
                    let embed = build_quota_embed_in(&snap, qv, locale);
                    let comps = build_quota_view_components_in(qv, false, locale);
                    let v2 = crate::components_v2::embed_to_v2_components(&embed, &comps);
                    let _ = api.patch_interaction_original_v2(&app_id, &token, &v2);
                });
        }
        ButtonAction::ModelEngine { lane_key, engine } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Target lane not found.", "未找到目标车道。"),
                );
                return;
            };
            let Some(new_eng) = ActiveEngine::parse(&engine) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    locale.pick("Unsupported engine.", "不支持的引擎标识。"),
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let notice =
                apply_engine_switch(ctx.daemon, &target, ctx.overrides, in_flight, new_eng);
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelSelect { lane_key, value } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    "未找到目标车道。",
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let notice = apply_model_command(
                ctx.daemon,
                &target,
                ctx.overrides,
                &catalog,
                in_flight,
                Some(&value),
                None,
                None,
            );
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelEffort { lane_key, effort } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    "未找到目标车道。",
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let notice = apply_model_command(
                ctx.daemon,
                &target,
                ctx.overrides,
                &catalog,
                in_flight,
                None,
                Some(&effort),
                None,
            );
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelReset { lane_key } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    "未找到目标车道。",
                );
                return;
            };
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let notice = apply_model_command(
                ctx.daemon,
                &target,
                ctx.overrides,
                &catalog,
                in_flight,
                Some("reset"),
                None,
                None,
            );
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::ModelFastToggle { lane_key } => {
            let Some(target) = find_route_or_clone_by_lane_key(ctx.daemon, ctx.clones, &lane_key)
            else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    "未找到目标车道。",
                );
                return;
            };
            let current_fast = ctx
                .overrides
                .get(&target.spec.lane_key)
                .and_then(|o| o.fast)
                .unwrap_or(match &target.spec.runtime {
                    DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                    _ => false,
                });
            let in_flight = lane_in_flight(ctx.telemetry, ctx.clones, &target.spec.lane_key);
            let catalog = ctx.model_catalog.cached_agy();
            let notice = apply_model_command(
                ctx.daemon,
                &target,
                ctx.overrides,
                &catalog,
                in_flight,
                None,
                None,
                Some(!current_fast),
            );
            sync_clone_override(ctx.clones, ctx.overrides, &target.spec.lane_key);
            respond_model_panel_with_swr_in(
                ctx,
                &parsed.interaction_id,
                &parsed.application_id,
                &parsed.token,
                &target,
                in_flight,
                Some(&notice),
                true,
                locale,
            );
        }
        ButtonAction::JobsOwner { view, owner }
        | ButtonAction::JobsView { view, owner }
        | ButtonAction::JobsRefresh { view, owner } => {
            let jobs_dir = ctx
                .daemon
                .config
                .quota
                .jobs_dir
                .clone()
                .or_else(super::jobs::default_scheduled_jobs_dir);
            let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let jv = super::jobs::JobsView::parse(&view);
            let v2 = super::jobs::build_jobs_v2_panel_in(
                &snap,
                jv,
                &owner,
                Some(ctx.daemon),
                locale,
                Some(ctx.pagination),
            );
            let _ = ctx.api.respond_interaction_update_v2(
                &parsed.interaction_id,
                &parsed.token,
                crate::components_v2::FLAG_EPHEMERAL,
                &v2,
            );
        }
        ButtonAction::PageTurn {
            namespace,
            token,
            page,
        } => {
            if let Some(v2) = ctx.pagination.render_page(&namespace, &token, page) {
                let _ = ctx.api.respond_interaction_update_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                );
            } else {
                let expired = crate::components_v2::status_notice_card(
                    COLOR_AMBER,
                    locale.pick("⏳ Expired", "⏳ 已过期"),
                    crate::i18n::pagination_expired_notice(locale),
                    locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                );
                let _ = ctx.api.respond_interaction_ephemeral_v2(
                    &parsed.interaction_id,
                    &parsed.token,
                    &expired,
                );
            }
        }
        ButtonAction::JobsDispatch {
            view: _,
            owner: _,
            job_id,
        } => {
            let jobs_dir = ctx
                .daemon
                .config
                .quota
                .jobs_dir
                .clone()
                .or_else(super::jobs::default_scheduled_jobs_dir);
            let snap = super::jobs::load_jobs_snapshot(jobs_dir.as_deref());
            let Some(job) = snap.entries.iter().find(|j| j.id == job_id) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    &match locale {
                        Locale::En => format!(
                            "⚠️ Scheduled job `{job_id}` not found. Click **Refresh** first."
                        ),
                        Locale::ZhCn => {
                            format!("⚠️ 未找到定时任务 `{job_id}`，请先点击「🔄 刷新」。")
                        }
                    },
                );
                return;
            };
            if !job.health.is_issue() {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    &match locale {
                        Locale::En => format!(
                            "ℹ️ Job **{}** (`{}`) is already healthy; no dispatch needed.",
                            job.title, job.id
                        ),
                        Locale::ZhCn => format!(
                            "ℹ️ 任务「{}」（`{}`）当前已恢复正常，无需派发排查。",
                            job.title, job.id
                        ),
                    },
                );
                return;
            }
            let Some(ch_id) = find_owner_solo_channel(ctx.daemon, &job.owner) else {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    &match locale {
                        Locale::En => format!(
                            "⚠️ Owner `{}` for job **{}** is not connected to BatonBird.",
                            job.owner, job.title
                        ),
                        Locale::ZhCn => format!(
                            "⚠️ 任务「{}」归属负责人 `{}` 尚未接入接力鸟，无法自动派发。",
                            job.title, job.owner
                        ),
                    },
                );
                return;
            };
            let owner_label =
                super::jobs::owner_display_label_in(&job.owner, Some(ctx.daemon), locale);
            let cooldowns = JOBS_DISPATCH_COOLDOWNS
                .get_or_init(|| Mutex::new(std::collections::HashMap::new()));
            if let Ok(mut map) = cooldowns.lock()
                && let Some(rem) = check_and_record_jobs_cooldown(
                    &mut map,
                    &job.id,
                    Instant::now(),
                    JOBS_DISPATCH_COOLDOWN,
                )
            {
                let _ = ctx.api.respond_interaction_ephemeral(
                    &parsed.interaction_id,
                    &parsed.token,
                    &match locale {
                        Locale::En => format!(
                            "⏳ Job **{}** was just dispatched to {owner_label} ({rem}s cooldown left). Progress will appear in <#{ch_id}>.",
                            job.title
                        ),
                        Locale::ZhCn => format!(
                            "⏳ 任务「{}」刚刚已派给 {owner_label} 排查（冷却还剩 {rem}s），进展会直接出现在 <#{ch_id}>，无需重复点击。",
                            job.title
                        ),
                    },
                );
                return;
            }
            let prompt = super::jobs::build_job_troubleshoot_prompt_in(job, locale);
            let req = crate::desktop_pull::DesktopIpcRequest::Notify {
                bot: job.owner.clone(),
                from: Some("jobs-panel".to_owned()),
                text: prompt,
                silent: false,
            };
            match crate::desktop_pull::ipc_call_with_timeout(
                ctx.socket_path,
                &req,
                Duration::from_secs(2),
            ) {
                Ok(resp) if resp["ok"] == true => {
                    let suffix = if resp["mode"] == "desktop_pull" && resp["delivered_now"] == false
                    {
                        locale.pick(
                            " (desktop session busy or offline; safely queued)",
                            "（桌面会话当前忙碌或离线，已安全入队，恢复后自动投递）",
                        )
                    } else {
                        ""
                    };
                    let msg = match locale {
                        Locale::En => format!(
                            "✅ Dispatched **{}** (`{}`) to {owner_label}; updates will appear in <#{ch_id}>!{suffix}",
                            job.title, job.id
                        ),
                        Locale::ZhCn => format!(
                            "✅ 已派 {owner_label} 排查「{}」（`{}`），进展会直接出现在 <#{ch_id}>！{suffix}",
                            job.title, job.id
                        ),
                    };
                    let _ = ctx.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        &msg,
                    );
                    let _ = super::emit(json!({
                        "jobs_dispatch": job.id,
                        "owner": job.owner,
                        "channel": ch_id,
                        "ok": true,
                    }));
                }
                Ok(resp) => {
                    if let Ok(mut map) = cooldowns.lock() {
                        map.remove(&job.id);
                    }
                    let err = resp["error"].as_str().unwrap_or("notify_failed");
                    let _ = ctx.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        &format!(
                            "❌ 派发「{}」给 {owner_label} 失败（{err}），请稍后重试。",
                            job.title
                        ),
                    );
                }
                Err(reason) => {
                    if let Ok(mut map) = cooldowns.lock() {
                        map.remove(&job.id);
                    }
                    let _ = ctx.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        &format!(
                            "❌ 派发「{}」给 {owner_label} 失败（{reason}），请稍后重试。",
                            job.title
                        ),
                    );
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::{DaemonConfig, default_slash_commands};
    use std::os::unix::fs::PermissionsExt;

    fn sample_daemon(dir: &Path) -> ValidatedDaemon {
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key":"batonbird","display_name":"接力鸟","bot":2,"keychain_service":"s","keychain_account":"b"},
                {"actor_key":"lead-main","display_name":"主控助理","bot":40,"keychain_service":"s","keychain_account":"a"}
            ],
            "routes": [
                {
                    "lane_key":"batonbird-solo",
                    "channel":100,
                    "bot_actor":"batonbird",
                    "surface":{"kind":"private_solo"},
                    "runtime":{"kind":"agy","cwd":dir,"executable":"/usr/bin/true","conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
                },
                {
                    "lane_key":"batonbird-collab",
                    "channel":500,
                    "bot_actor":"batonbird",
                    "surface":{"kind":"private_collab","peers":["lead-main"]},
                    "runtime":{"kind":"agy","cwd":dir,"executable":"/usr/bin/true","conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
                },
                {
                    "lane_key":"lead-main-solo",
                    "channel":200,
                    "bot_actor":"lead-main",
                    "surface":{"kind":"private_solo"},
                    "runtime":{"kind":"desktop_pull","queue_dir":dir.join("q"),"conversation":"aaaa-bbbb","transcript_path":dir.join("transcript.jsonl")}
                },
                {
                    "lane_key":"family-codex",
                    "channel":300,
                    "bot_actor":"batonbird",
                    "trust_domain":"family_restricted",
                    "surface":{"kind":"shared_locked","allowed_senders":[1]},
                    "runtime":{"kind":"codex","cwd":dir,"executable":"/usr/bin/true","codex_home":dir.join("cx"),"model":"gpt-5-codex","effort":"medium","fast":false}
                }
            ]
        });
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn command_defs_match_seven_minimal_ephemeral_commands() {
        let defs = build_guild_command_defs(&default_slash_commands());
        let names: Vec<&str> = defs.iter().map(|d| d["name"].as_str().unwrap()).collect();
        assert_eq!(
            names,
            vec!["status", "model", "quota", "stop", "jobs", "compact", "cmd"]
        );
        assert!(defs[1].get("options").is_none());
        assert_eq!(defs[6]["options"][0]["autocomplete"], true);
        assert!(build_guild_command_defs(&[]).is_empty());

        let all_defs = build_guild_command_defs(&[
            SlashCommandKind::Status,
            SlashCommandKind::Model,
            SlashCommandKind::Quota,
            SlashCommandKind::Stop,
            SlashCommandKind::Jobs,
            SlashCommandKind::Compact,
            SlashCommandKind::Cmd,
        ]);
        for def in &all_defs {
            let desc = def["description"].as_str().unwrap();
            assert!(
                desc.is_ascii(),
                "primary description should be English: {desc}"
            );
            assert!(def["description_localizations"]["zh-CN"].as_str().is_some());
            assert!(def["description_localizations"]["zh-TW"].as_str().is_some());
        }
        let choices = all_defs[0]["options"][0]["choices"].as_array().unwrap();
        assert_eq!(choices.len(), 2);
        assert!(choices[0]["name_localizations"]["zh-CN"].as_str().is_some());
        assert!(choices[1]["name_localizations"]["zh-TW"].as_str().is_some());
    }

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
        assert!(card.contains("12-27 08:48 重置 · 还剩 1天11小时"));
        assert!(!card.contains("00:48:01Z"));
        let embed = build_quota_embed_at(&snap, QuotaView::Overview, now);
        let desc = embed["description"].as_str().unwrap();
        assert!(desc.contains("**💎 Gemini（AGY） · 周额度**\n🟩🟩🟩🟩🟩🟩🟩🟩⬜⬜ **79%**\n12/27 08:48 重置 · 还剩 1天11小时\n5小时：71% · 22:28 重置"));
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
        assert_eq!(format_beijing_mmdd_hhmm(ep), "12-27 08:48");
        assert_eq!(format_beijing_slash_mmdd_hhmm(ep), "12/27 08:48");
        let now = parse_iso8601_utc_epoch("2026-12-25T13:00:00Z").unwrap();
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
        assert!(stale_card.contains("⚪ 快照已过期（12-16 00:47，待重新采样）"));
        assert!(!stale_card.contains("91%"));
        assert!(!stale_card.contains("50%"));
    }

    #[test]
    fn runtime_overrides_persist_0600_and_model_switch_rules_enforce_guardrails() {
        let dir = std::env::temp_dir().join(format!("batonbird-slash-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = sample_daemon(&dir);
        let store = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let catalog = crate::daemon::model_catalog::fallback_agy_catalog();

        let solo = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "batonbird-solo")
            .unwrap();
        let msg = apply_model_command(
            &daemon,
            solo,
            &store,
            &catalog,
            true,
            Some("claude-opus-5-5"),
            Some("medium"),
            Some(true),
        );
        assert!(msg.contains("已切换：Orchestrator (Neon) · high → Claude Opus 5.5 · medium（下一条消息生效；恢复默认敲 /model reset）"));
        assert!(msg.contains("`/stop`"));
        assert!(msg.contains("已忽略 `fast`"));
        assert!(msg.contains("同步 2 条共享会话车道"));

        let ov_path = daemon.config.state_dir.join(OVERRIDES_FILE);
        let mode = fs::metadata(&ov_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let reloaded = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let solo_ov = reloaded.get("batonbird-solo").unwrap();
        assert_eq!(solo_ov.model.as_deref(), Some("claude-opus-5-5-medium"));
        assert_eq!(solo_ov.planner, None);
        assert_eq!(solo_ov.effort, None);
        assert!(solo_ov.fast.is_none());
        assert_eq!(
            reloaded.get("batonbird-collab").unwrap().model.as_deref(),
            Some("claude-opus-5-5-medium")
        );

        // Orchestrator effort switches planner strength without setting `effort`.
        let orch_msg = apply_model_command(
            &daemon,
            solo,
            &reloaded,
            &catalog,
            false,
            Some("gemini-pro-orchestrator-neon"),
            Some("xhigh"),
            None,
        );
        assert!(
            orch_msg.contains("已切换：Claude Opus 5.5 · medium → Orchestrator (Neon) · xhigh")
        );
        let orch_ov = reloaded.get("batonbird-solo").unwrap();
        assert_eq!(
            orch_ov.model.as_deref(),
            Some("gemini-pro-orchestrator-neon")
        );
        assert_eq!(orch_ov.planner.as_deref(), Some("gemini-4-neon-xhigh"));
        assert_eq!(orch_ov.effort, None);

        // Reset restores both sibling lanes with before -> after diff.
        let reset_msg = apply_model_command(
            &daemon,
            solo,
            &reloaded,
            &catalog,
            false,
            Some("reset"),
            None,
            None,
        );
        assert!(
            reset_msg.contains("已切换：Orchestrator (Neon) · xhigh → Orchestrator (Neon) · high")
        );
        assert!(reloaded.get("batonbird-solo").is_none());
        assert!(reloaded.get("batonbird-collab").is_none());

        // DesktopPull is strictly read-only.
        let desktop = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "lead-main-solo")
            .unwrap();
        let desk_msg = apply_model_command(
            &daemon,
            desktop,
            &reloaded,
            &catalog,
            false,
            Some("neon"),
            None,
            None,
        );
        assert!(desk_msg.contains("不支持远程热切"));

        // SharedLocked Codex rejects fast=true.
        let codex = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "family-codex")
            .unwrap();
        let fast_err = apply_model_command(
            &daemon,
            codex,
            &reloaded,
            &catalog,
            false,
            None,
            None,
            Some(true),
        );
        assert!(fast_err.contains("禁止开启 `fast: true`"));

        // Grok allowlist strictly enforces grok-* prefix.
        assert!(validate_grok_model_switch("grok-4.7-build-fast").is_ok());
        assert!(validate_grok_model_switch("claude-opus-5-5").is_err());

        // Grouped autocomplete returns 8 base models + reset with pool badges & low-quota warning.
        let snap = QuotaSnapshot {
            fetched_epoch: now_epoch_secs(),
            agy_gemini_5h: Some(QuotaBucket {
                remaining_pct: 12,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 79,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            agy_claude_5h: Some(QuotaBucket {
                remaining_pct: 100,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_claude_weekly: Some(QuotaBucket {
                remaining_pct: 100,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            ..QuotaSnapshot::default()
        };
        let choices = build_model_autocomplete_choices(solo, &catalog, "", Some(&snap));
        assert_eq!(choices.len(), 9);
        assert!(choices.iter().any(|c| {
            c["name"]
                .as_str()
                .is_some_and(|n| n.contains("Orchestrator (Neon) [Gemini 12%/79%] ⚠️"))
        }));
        assert!(choices.iter().any(|c| {
            c["name"]
                .as_str()
                .is_some_and(|n| n.contains("Claude Opus 5.5 [Claude 100%/100%]"))
        }));
        assert!(
            choices
                .iter()
                .all(|c| c["name"].as_str().unwrap().chars().count() <= MAX_DISCORD_CHOICE_NAME)
        );
        let card = format_quota_card(&snap);
        assert!(card.contains("**12%** ⚠️"));
        assert!(card.contains("Claude 池余量充足"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_slash_interaction_distinguishes_owner_and_autocomplete() {
        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();
        let cmd_frame = json!({
            "op": 0,
            "t": "INTERACTION_CREATE",
            "d": {
                "id": "555",
                "application_id": "2",
                "token": "tok_ok",
                "type": 2,
                "guild_id": "3",
                "channel_id": "100",
                "member": {"user": {"id": "1", "bot": false}},
                "data": {
                    "name": "model",
                    "options": [
                        {"name": "model", "value": "claude-opus-5-5"},
                        {"name": "fast", "value": false}
                    ]
                }
            }
        });
        let p = parse_slash_interaction(&cmd_frame, guild, owner).unwrap();
        assert_eq!(p.kind, SlashInteractionKind::Command);
        assert!(p.is_owner);
        assert_eq!(p.command_name, "model");
        assert_eq!(
            p.string_options.get("model").map(String::as_str),
            Some("claude-opus-5-5")
        );
        assert_eq!(p.bool_options.get("fast").copied(), Some(false));

        let auto_frame = json!({
            "op": 0,
            "t": "INTERACTION_CREATE",
            "d": {
                "id": "556",
                "application_id": "2",
                "token": "tok_auto",
                "type": 4,
                "guild_id": "3",
                "channel_id": "100",
                "member": {"user": {"id": "99", "bot": false}},
                "data": {
                    "name": "model",
                    "options": [{"name": "model", "value": "cla", "focused": true}]
                }
            }
        });
        let a = parse_slash_interaction(&auto_frame, guild, owner).unwrap();
        assert_eq!(a.kind, SlashInteractionKind::Autocomplete);
        assert!(!a.is_owner);
        assert_eq!(a.focused_value, "cla");
    }

    #[test]
    fn status_command_formats_desktop_transcript_model_and_cached_quota_footer() {
        let dir = std::env::temp_dir().join(format!("batonbird-slash-stat-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("transcript.jsonl"),
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        )
        .unwrap();
        let daemon = Arc::new(sample_daemon(&dir));
        let store = Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir));
        let quota_store = Arc::new(QuotaStore::new(
            Duration::from_secs(60),
            None,
            dir.join("missing-grok.json"),
            dir.join("missing-codex.json"),
        ));
        quota_store.seed_cache_for_test(QuotaSnapshot {
            fetched_epoch: now_epoch_secs(),
            agy_gemini_5h: Some(QuotaBucket {
                remaining_pct: 10,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 77,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            agy_claude_5h: Some(QuotaBucket {
                remaining_pct: 100,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_claude_weekly: Some(QuotaBucket {
                remaining_pct: 100,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            ..QuotaSnapshot::default()
        });
        let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(1200), None));
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let live_routes: Vec<CompiledRoute> = daemon
            .routes
            .iter()
            .filter(|r| r.bot.actor_key == "lead-main")
            .cloned()
            .collect();
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture({
                    struct Me;
                    impl ureq::middleware::Middleware for Me {
                        fn handle(
                            &self,
                            _req: ureq::http::Request<ureq::SendBody>,
                            _: ureq::middleware::MiddlewareNext,
                        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error>
                        {
                            let body = json!({"id":"40","bot":true}).to_string();
                            Ok(ureq::http::Response::builder()
                                .status(200)
                                .body(ureq::Body::builder().data(body.into_bytes()))?)
                        }
                    }
                    Me
                }),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let cancellers = BTreeMap::new();
        let pagination = Arc::new(super::super::pagination::PaginationStore::new());
        let sock = dir.join("d.sock");
        let ctx = SlashContext {
            daemon: &daemon,
            api: &api,
            live_routes: &live_routes,
            cancellers: &cancellers,
            collab_ledger: None,
            desktop_hub: None,
            telemetry: &telemetry,
            overrides: &store,
            quota_store: &quota_store,
            model_catalog: &model_catalog,
            pagination: &pagination,
            clones: None,
            ipc_ctx: None,
            socket_path: &sock,
        };
        let cur = build_status_embed_at(&ctx, 200, "current", now_epoch_secs());
        assert_eq!(cur["title"], "主控助理 · 运行状态");
        assert_eq!(cur["color"], COLOR_RED);
        let cur_s = cur.to_string();
        assert!(cur_s.contains("桌面协同"));
        assert!(cur_s.contains("Gemini Neon · high"));
        assert!(!cur_s.contains("DesktopPull"));
        assert!(!cur_s.contains("lead-main-solo"));
        assert!(!cur_s.contains("fast"));
        assert!(cur_s.contains("Claude 池余量充足"));
        assert!(
            cur["footer"]["text"]
                .as_str()
                .unwrap()
                .contains("0-Token · 仅自己可见")
        );

        // Cross-bot single-entry lookup: `lead-main` in channel 100 resolves `batonbird-solo`!
        let cross = build_status_embed_at(&ctx, 100, "current", now_epoch_secs());
        assert_eq!(cross["title"], "接力鸟 · 运行状态");
        assert!(cross.to_string().contains("Orchestrator (Neon) · high"));
        assert!(!cross.to_string().contains("planner"));
        assert!(!cross.to_string().contains("fast"));

        let all = build_status_embed_at(&ctx, 200, "all", now_epoch_secs());
        assert_eq!(all["title"], "📡 全机运行总览");
        assert!(all["description"].as_str().unwrap().contains("接力鸟"));
        assert!(all["description"].as_str().unwrap().contains("主控助理"));
        assert!(
            !all["description"]
                .as_str()
                .unwrap()
                .contains("batonbird-solo")
        );

        // Quota embed views & 5-button single row.
        let q_snap = quota_store.cached_if_fresh().unwrap();
        let q_ov = build_quota_embed_at(&q_snap, QuotaView::Overview, now_epoch_secs());
        assert_eq!(q_ov["title"], "📊 实时额度总览");
        assert_eq!(q_ov["color"], COLOR_RED);
        let q_desc = q_ov["description"].as_str().unwrap();
        assert!(q_desc.contains("💎 Gemini（AGY）"));
        assert!(q_desc.contains("🟠 Claude & GPT（AGY）"));
        assert!(q_desc.contains("⚡ Codex"));
        assert!(q_desc.contains("🚀 Grok"));
        let q_comps = build_quota_view_components(QuotaView::Codex, false);
        let q_btns = q_comps[0]["components"].as_array().unwrap();
        assert_eq!(q_btns.len(), 5);
        assert_eq!(q_btns[2]["style"], 1);
        assert_eq!(q_btns[4]["custom_id"], "bb:quota_refresh:codex");
        let q_codex = build_quota_embed_at(&q_snap, QuotaView::Codex, now_epoch_secs());
        assert_eq!(q_codex["title"], "⚡ Codex 额度详情");

        // Model panel: headless AGY has 3 rows (Engine+Reset / Select / Effort); DesktopPull has 0 controls.
        let bb_solo = find_target_route(&daemon, &live_routes, 100).unwrap();
        assert_eq!(bb_solo.spec.lane_key, "batonbird-solo");
        let (m_embed, m_comps) = build_model_panel(
            bb_solo,
            None,
            &model_catalog,
            Some(&q_snap),
            false,
            None,
            now_epoch_secs(),
        );
        assert_eq!(m_embed["title"], "接力鸟 · 模型配置");
        assert_eq!(m_comps.as_array().unwrap().len(), 3);
        let eng_btns = m_comps[0]["components"].as_array().unwrap();
        assert_eq!(eng_btns.len(), 4);
        assert!(
            eng_btns
                .iter()
                .any(|b| b["label"] == "💎 AGY" && b["style"] == 1)
        );
        assert!(
            eng_btns
                .iter()
                .any(|b| b["label"] == "恢复默认" && b["disabled"] == true)
        );
        assert_eq!(m_comps[1]["components"][0]["type"], 3);
        let opts = m_comps[1]["components"][0]["options"].as_array().unwrap();
        assert!(
            opts.iter()
                .any(|o| o["value"] == MODEL && o["default"] == true)
        );
        let eff_btns = m_comps[2]["components"].as_array().unwrap();
        assert!(
            eff_btns
                .iter()
                .any(|b| b["label"] == "High" && b["style"] == 1)
        );

        let desktop_route = find_target_route(&daemon, &live_routes, 200).unwrap();
        let (_, d_comps) = build_model_panel(
            desktop_route,
            None,
            &model_catalog,
            Some(&q_snap),
            false,
            None,
            now_epoch_secs(),
        );
        assert_eq!(d_comps, json!([]));

        let codex_route = find_route_by_lane_key(&daemon, "family-codex").unwrap();
        let (_, c_comps) = build_model_panel(
            codex_route,
            None,
            &model_catalog,
            Some(&q_snap),
            false,
            None,
            now_epoch_secs(),
        );
        let c_btns = c_comps[2]["components"].as_array().unwrap();
        assert!(
            c_btns
                .iter()
                .any(|b| b["label"] == "⚡ Fast" && b["disabled"] == true)
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cross_engine_switching_persists_separate_sessions_and_survives_reset() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-cross-eng-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = sample_daemon(&dir);
        let store = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let solo = find_route_by_lane_key(&daemon, "batonbird-solo").unwrap();
        let siblings = sibling_lane_keys(&daemon, solo);
        assert_eq!(siblings.len(), 2);

        // Save AGY session, switch to Codex, save Codex session, switch to Grok, save Grok session.
        store
            .record_engine_session(&siblings, ActiveEngine::Agy, Some("agy-sess-1"))
            .unwrap();
        let msg_codex = apply_engine_switch(&daemon, solo, &store, false, ActiveEngine::Codex);
        assert!(msg_codex.contains("AGY → ⚡ Codex"));
        store
            .record_engine_session(&siblings, ActiveEngine::Codex, Some("codex-sess-2"))
            .unwrap();

        let msg_grok = apply_engine_switch(&daemon, solo, &store, false, ActiveEngine::Grok);
        assert!(msg_grok.contains("Codex → 🚀 Grok"));
        store
            .record_engine_session(&siblings, ActiveEngine::Grok, Some("grok-sess-3"))
            .unwrap();

        let model_catalog = ModelCatalogStore::new(Duration::from_secs(1200), None);
        let grok_ov = store.get("batonbird-solo").unwrap();
        let (g_embed, g_comps) = build_model_panel(
            solo,
            Some(&grok_ov),
            &model_catalog,
            None,
            false,
            None,
            now_epoch_secs(),
        );
        assert!(
            g_embed["description"]
                .as_str()
                .unwrap()
                .contains("AGY ✅ · Codex ✅ · Grok ✅")
        );
        assert_eq!(g_comps.as_array().unwrap().len(), 3);
        assert!(
            g_comps[0]["components"]
                .as_array()
                .unwrap()
                .iter()
                .any(|b| b["label"] == "🚀 Grok" && b["style"] == 1)
        );
        let bad_grok = apply_model_command(
            &daemon,
            solo,
            &store,
            &model_catalog.cached_agy(),
            false,
            Some("claude-opus-5-5"),
            None,
            None,
        );
        assert!(bad_grok.contains("grok-*"));

        // Reset restores default AGY engine while keeping all 3 engine_sessions intact!
        let _ = apply_model_command(
            &daemon,
            solo,
            &store,
            &model_catalog.cached_agy(),
            false,
            Some("reset"),
            None,
            None,
        );
        let after_reset = store.get("batonbird-solo").unwrap();
        assert_eq!(after_reset.engine, None);
        assert_eq!(after_reset.model, None);
        assert_eq!(
            after_reset.engine_sessions.get("agy").map(String::as_str),
            Some("agy-sess-1")
        );
        assert_eq!(
            after_reset.engine_sessions.get("codex").map(String::as_str),
            Some("codex-sess-2")
        );
        assert_eq!(
            after_reset.engine_sessions.get("grok").map(String::as_str),
            Some("grok-sess-3")
        );
        assert_eq!(after_reset.last_active_engine, Some(ActiveEngine::Grok));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn jobs_dispatch_cooldown_blocks_within_window_and_allows_after() {
        let mut map = std::collections::HashMap::new();
        let t0 = Instant::now();
        let w = Duration::from_secs(30);
        assert_eq!(
            check_and_record_jobs_cooldown(&mut map, "job-a", t0, w),
            None
        );
        assert!(
            check_and_record_jobs_cooldown(&mut map, "job-a", t0 + Duration::from_secs(5), w)
                .is_some()
        );
        assert_eq!(
            check_and_record_jobs_cooldown(&mut map, "job-b", t0 + Duration::from_secs(5), w),
            None
        );
        assert_eq!(
            check_and_record_jobs_cooldown(&mut map, "job-a", t0 + Duration::from_secs(31), w),
            None
        );
    }

    #[test]
    fn jobs_dispatch_component_sends_notify_and_replies_ephemeral() {
        let unique = format!(
            "bb-jdisp-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = PathBuf::from("/tmp").join(unique);
        let jobs_dir = dir.join("sj");
        fs::create_dir_all(jobs_dir.join("jobs")).unwrap();
        fs::create_dir_all(jobs_dir.join("state")).unwrap();
        let job_id = format!("batonbird-test-job-{}", std::process::id());
        fs::write(
            jobs_dir.join("jobs/batonbird.json"),
            format!(
                r#"{{"owner":"batonbird","jobs":[{{"id":"{job_id}","owner":"batonbird","title":"接力鸟测试告警","tier":"T0","cron":"0 9 * * *","enabled":true}}]}}"#
            ),
        )
        .unwrap();
        fs::write(
            jobs_dir.join("state/last-run.json"),
            format!(
                r#"{{"{job_id}":{{"timestamp":"2026-12-25 22:00:00+08:00","status":"FAILED","rc":2,"log":"/tmp/test-job.log"}}}}"#
            ),
        )
        .unwrap();

        let mut daemon = sample_daemon(&dir);
        daemon.config.quota.jobs_dir = Some(jobs_dir);
        let daemon = Arc::new(daemon);
        let live_routes: Vec<CompiledRoute> = daemon.routes.clone();
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let store = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
        let quota_store = Arc::new(QuotaStore::new(
            Duration::from_secs(60),
            None,
            dir.join("missing-grok.json"),
            dir.join("missing-codex.json"),
        ));
        let model_catalog = Arc::new(ModelCatalogStore::new(Duration::from_secs(1200), None));

        let captured_ephemeral = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured_ephemeral_srv = Arc::clone(&captured_ephemeral);
        struct CaptureMw(Arc<Mutex<Vec<String>>>);
        impl ureq::middleware::Middleware for CaptureMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                if path.ends_with("/callback") {
                    let mut buf = Vec::new();
                    let _ = req.into_body().into_reader().read_to_end(&mut buf);
                    self.0
                        .lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&buf).into_owned());
                }
                let body = json!({"id":"40","bot":true}).to_string();
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(body.into_bytes()))?)
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(CaptureMw(captured_ephemeral_srv)),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        );

        let captured_notify = Arc::new(Mutex::new(None::<Value>));
        let captured_notify_srv = Arc::clone(&captured_notify);
        let sock = dir.join("d.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        let srv = thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut line = String::new();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let _ = reader.read_line(&mut line);
                if let Ok(val) = serde_json::from_str::<Value>(line.trim()) {
                    *captured_notify_srv.lock().unwrap() = Some(val);
                }
                let _ = stream.write_all(
                    br#"{"ok":true,"bot":"batonbird","mode":"headless_agy","dispatched":true}"#,
                );
                let _ = stream.write_all(b"\n");
                let _ = stream.flush();
            }
        });

        let cancellers = BTreeMap::new();
        let pagination = Arc::new(super::super::pagination::PaginationStore::new());
        let ctx = SlashContext {
            daemon: &daemon,
            api: &api,
            live_routes: &live_routes,
            cancellers: &cancellers,
            collab_ledger: None,
            desktop_hub: None,
            telemetry: &telemetry,
            overrides: &store,
            quota_store: &quota_store,
            model_catalog: &model_catalog,
            pagination: &pagination,
            clones: None,
            ipc_ctx: None,
            socket_path: &sock,
        };
        let parsed = ParsedButtonInteraction {
            interaction_id: "555".to_owned(),
            application_id: "40".to_owned(),
            token: "tok".to_owned(),
            guild_id: 3,
            channel_id: 200,
            message_id: 999,
            user_id: 1,
            is_owner: true,
            locale: None,
            guild_locale: None,
            message_flags: 0,
            original_content: String::new(),
            action: ButtonAction::JobsDispatch {
                view: "overview".to_owned(),
                owner: "all".to_owned(),
                job_id: job_id.clone(),
            },
        };
        handle_component_interaction(&ctx, parsed);
        let _ = srv.join();

        let notify = captured_notify
            .lock()
            .unwrap()
            .clone()
            .expect("notify sent");
        assert_eq!(notify["op"], "notify");
        assert_eq!(notify["bot"], "batonbird");
        assert_eq!(notify["from"], "jobs-panel");
        let text = notify["text"].as_str().unwrap();
        assert!(text.contains(&job_id));
        assert!(text.contains("接力鸟测试告警"));
        assert!(text.contains("FAILED"));
        assert!(text.contains("2026-12-25 22:00:00+08:00"));
        assert!(text.contains("/tmp/test-job.log"));
        let callbacks = captured_ephemeral.lock().unwrap();
        assert_eq!(callbacks.len(), 1);
        assert!(callbacks[0].contains("接力鸟"));
        assert!(callbacks[0].contains("<#100>"));
        drop(callbacks);

        let _ = fs::remove_dir_all(&dir);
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

    #[test]
    fn slash_lookup_and_model_switch_resolve_clone_threads() {
        use super::super::clone::{CloneRecord, CloneRegistry, CloneStatus};

        let dir = std::env::temp_dir().join(format!(
            "batonbird-slash-clone-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let cfg = crate::daemon_config::DaemonConfig::from_json_bytes(
            &serde_json::to_vec(&json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": dir.join("state"),
                "bots": [
                    {"actor_key": "lead-main", "bot": 40, "display_name": "主控助理", "keychain_service": "s", "keychain_account": "a"}
                ],
                "routes": [
                    {
                        "lane_key": "lead-main-solo",
                        "channel": 200,
                        "bot_actor": "lead-main",
                        "surface": {"kind": "private_solo"},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": dir.join("q"),
                            "conversation": "11111111-2222-3333-4444-555555555555"
                        }
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let daemon = Arc::new(ValidatedDaemon::compile(cfg).unwrap());
        let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
        clones
            .insert(CloneRecord {
                clone_id: "clone-lead-main-deadbeef".to_owned(),
                owner_bot: "lead-main".to_owned(),
                parent_channel: 200,
                thread_id: 9999,
                name: "排障分身".to_owned(),
                engine: ActiveEngine::Agy,
                model: Some(MODEL.to_owned()),
                planner: Some(crate::neon::PLANNER.to_owned()),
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
                linked_clones: std::collections::BTreeSet::new(),
                linked_roots: std::collections::BTreeSet::new(),
                created_epoch: 100,
                archived_epoch: None,
                watermark: 9999,
                desktop_actor: None,
                pending_fork: false,
                transport: None,
            })
            .unwrap();
        let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
        let resolved = find_target_route_or_clone(&daemon, &daemon.routes, Some(&clones), 9999)
            .expect("clone thread resolved");
        assert_eq!(resolved.spec.lane_key, "clone-lead-main-deadbeef");

        let msg = apply_engine_switch(&daemon, &resolved, &overrides, false, ActiveEngine::Codex);
        assert!(msg.contains("Codex"));
        sync_clone_override(Some(&clones), &overrides, "clone-lead-main-deadbeef");
        assert_eq!(
            clones.get("clone-lead-main-deadbeef").unwrap().engine,
            ActiveEngine::Codex
        );
        assert!(!clones.cancel("clone-lead-main-deadbeef"));
        let cancel_flag = clones.canceller_for("clone-lead-main-deadbeef");
        assert!(clones.cancel("clone-lead-main-deadbeef"));
        assert!(cancel_flag.load(Ordering::Acquire));

        // /status embeds [🧬 Spawn Clone] only on main solo channel (not `all`, not clone thread).
        let main_rows = status_action_rows_in(
            &daemon,
            &daemon.routes,
            Some(&clones),
            200,
            "current",
            Locale::En,
        );
        assert_eq!(
            main_rows[0]["components"][0]["custom_id"],
            "bb:clone_modal:lead-main"
        );
        assert_eq!(
            status_action_rows_in(
                &daemon,
                &daemon.routes,
                Some(&clones),
                200,
                "all",
                Locale::En
            ),
            json!([])
        );
        assert_eq!(
            status_action_rows_in(
                &daemon,
                &daemon.routes,
                Some(&clones),
                9999,
                "current",
                Locale::En
            ),
            json!([])
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn bilingual_panels_render_en_and_zh_cn() {
        let now = 1_798_200_000i64;
        let snap = QuotaSnapshot {
            fetched_epoch: now - 5,
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 80,
                reset_time: None,
                reset_epoch: Some(now + 7200),
                window_mins: Some(10_080),
            }),
            ..Default::default()
        };
        let en_q = build_quota_embed_at_in(&snap, QuotaView::Overview, now, Locale::En);
        assert_eq!(en_q["title"], "📊 Live Quota Overview");
        assert!(en_q["description"].as_str().unwrap().contains("Resets "));
        assert!(
            en_q["footer"]["text"]
                .as_str()
                .unwrap()
                .contains("Cached 5s")
        );
        let en_btns = build_quota_view_components_in(QuotaView::Overview, false, Locale::En);
        assert_eq!(en_btns[0]["components"][0]["label"], "Overview");
        assert_eq!(en_btns[0]["components"][4]["label"], "🔄 Refresh");

        let zh_q = build_quota_embed_at_in(&snap, QuotaView::Overview, now, Locale::ZhCn);
        assert_eq!(zh_q["title"], "📊 实时额度总览");
        assert!(zh_q["description"].as_str().unwrap().contains("重置"));
        let zh_btns = build_quota_view_components_in(QuotaView::Overview, false, Locale::ZhCn);
        assert_eq!(zh_btns[0]["components"][0]["label"], "总览");
        assert_eq!(zh_btns[0]["components"][4]["label"], "🔄 刷新");

        // Verify /jobs bilingual panel
        let jsnap = super::super::jobs::JobsSnapshot {
            entries: vec![],
            source_missing: true,
        };
        let (en_j, en_jc) = super::super::jobs::build_jobs_panel_in(
            &jsnap,
            super::super::jobs::JobsView::Overview,
            "all",
            None,
            Locale::En,
        );
        assert!(en_j["title"].as_str().unwrap().contains("Scheduled Jobs"));
        assert_eq!(en_jc[1]["components"][0]["label"], "📊 Overview");

        let (zh_j, zh_jc) = super::super::jobs::build_jobs_panel_in(
            &jsnap,
            super::super::jobs::JobsView::Overview,
            "all",
            None,
            Locale::ZhCn,
        );
        assert!(zh_j["title"].as_str().unwrap().contains("自动化任务看板"));
        assert_eq!(zh_jc[1]["components"][0]["label"], "📊 总览");
    }

    #[test]
    fn truncate_choice_name_preserves_trailing_badges() {
        let zh_cur = truncate_choice_name_with_limit(
            "Super Long Model Display Name For Mobile Dropdown（当前）",
            28,
        );
        assert!(zh_cur.ends_with("（当前）"), "got: {zh_cur}");
        assert!(zh_cur.contains('…'));
        assert!(zh_cur.chars().count() <= 28);

        let en_cur = truncate_choice_name_with_limit(
            "Super Long Model Display Name For Mobile Dropdown (current)",
            30,
        );
        assert!(en_cur.ends_with(" (current)"), "got: {en_cur}");
        assert!(en_cur.contains('…'));
        assert!(en_cur.chars().count() <= 30);

        let quota_badge = truncate_choice_name_with_limit(
            "Super Long Orchestrator Model Name [Gemini 12%/79%] ⚠️",
            44,
        );
        assert!(
            quota_badge.ends_with(" [Gemini 12%/79%] ⚠️"),
            "got: {quota_badge}"
        );
        assert!(quota_badge.contains('…'));
        assert!(quota_badge.chars().count() <= 44);

        let effort_tail = truncate_choice_name_with_limit(
            "[Gemini 71%/79%] Extra Verbose Pool Details · low/medium/high",
            40,
        );
        assert!(
            effort_tail.ends_with(" · low/medium/high"),
            "got: {effort_tail}"
        );
        assert!(effort_tail.contains('…'));
        assert!(effort_tail.chars().count() <= 40);

        assert_eq!(
            truncate_choice_name_with_limit("Short（当前）", 40),
            "Short（当前）"
        );
    }
}
