//! Capability-token authentication, persistent daily budget / soft-warning limiter,
//! 10-minute idempotency cache, and consecutive-401 burst tracker for External Voice Ingress.
use crate::{
    daemon_config::{IngressRateLimitConfig, IngressTokenConfig, ValidatedDaemon},
    lane_runtime::Result,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

pub const MIN_INGRESS_TOKEN_BYTES: usize = 32;
pub const IDEMPOTENCY_TTL: Duration = Duration::from_secs(10 * 60);
pub const MAX_IDEMPOTENCY_ENTRIES: usize = 512;
pub const AUTH_BURST_THRESHOLD: u32 = 10;
pub const AUTH_BURST_ALERT_COOLDOWN: Duration = Duration::from_secs(3600);
const WINDOW_MINUTE_SECS: i64 = 60;
const WINDOW_HOUR_SECS: i64 = 3600;

/// Resolve raw token secret bytes from Keychain/CredMan or environment variable.
pub(crate) fn load_token_secret(tok: &IngressTokenConfig) -> Result<Vec<u8>> {
    if let Some(ref s) = tok.token_secret {
        let raw = crate::platform::secrets::load_secret(&s.service, &s.account)
            .map_err(|_| "ingress_token_unavailable")?;
        let bytes = raw.trim().as_bytes().to_vec();
        if bytes.len() < MIN_INGRESS_TOKEN_BYTES {
            return Err("ingress_token_too_short");
        }
        return Ok(bytes);
    }
    if let Some(ref env_name) = tok.token_env {
        let raw = std::env::var(env_name).map_err(|_| "ingress_token_unavailable")?;
        let trimmed = raw.trim();
        if trimmed.bytes().any(|b| b.is_ascii_whitespace()) {
            return Err("ingress_token_invalid");
        }
        let bytes = trimmed.as_bytes().to_vec();
        if bytes.len() < MIN_INGRESS_TOKEN_BYTES {
            return Err("ingress_token_too_short");
        }
        return Ok(bytes);
    }
    Err("ingress_token_unavailable")
}

/// Live `--check` validation confirming all configured ingress token secrets exist and are `>= 32` bytes.
pub(crate) fn verify_ingress_credentials(daemon: &ValidatedDaemon) -> Result<()> {
    let Some(ref cfg) = daemon.config.ingress else {
        return Ok(());
    };
    if !cfg.enabled {
        return Ok(());
    }
    for tok in &cfg.tokens {
        let _ = load_token_secret(tok)?;
    }
    Ok(())
}

/// Loaded capability-token registry enforcing constant-time Bearer verification across all tokens.
/// Raw plaintext secrets are HMAC-digested with an ephemeral random key at load time and dropped.
pub struct IngressTokenRegistry {
    key: ring::hmac::Key,
    entries: Vec<(IngressTokenConfig, ring::hmac::Tag)>,
}

impl IngressTokenRegistry {
    fn ephemeral_key() -> Result<ring::hmac::Key> {
        let rng = ring::rand::SystemRandom::new();
        ring::hmac::Key::generate(ring::hmac::HMAC_SHA256, &rng)
            .map_err(|_| "ingress_hmac_key_failed")
    }

    pub fn open(daemon: &ValidatedDaemon) -> Result<Self> {
        let key = Self::ephemeral_key()?;
        let Some(ref cfg) = daemon.config.ingress else {
            return Ok(Self {
                key,
                entries: Vec::new(),
            });
        };
        if !cfg.enabled {
            return Ok(Self {
                key,
                entries: Vec::new(),
            });
        }
        let mut entries = Vec::with_capacity(cfg.tokens.len());
        for tok in &cfg.tokens {
            let secret = load_token_secret(tok)?;
            let tag = ring::hmac::sign(&key, &secret);
            entries.push((tok.clone(), tag));
        }
        Ok(Self { key, entries })
    }

    #[cfg(test)]
    pub fn from_fixtures(entries: Vec<(IngressTokenConfig, Vec<u8>)>) -> Self {
        let key = Self::ephemeral_key().expect("ephemeral hmac key");
        let digested = entries
            .into_iter()
            .map(|(cfg, secret)| {
                let tag = ring::hmac::sign(&key, &secret);
                (cfg, tag)
            })
            .collect();
        Self {
            key,
            entries: digested,
        }
    }

    /// Constant-time match of a raw bearer token across every configured entry (no early exit).
    pub fn authenticate(&self, presented: &str) -> Option<IngressTokenConfig> {
        let trimmed = presented.trim();
        if trimmed.is_empty() || trimmed.len() > 512 {
            return None;
        }
        let candidate = trimmed.as_bytes();
        let mut matched: Option<&IngressTokenConfig> = None;
        for (cfg, tag) in &self.entries {
            if ring::hmac::verify(&self.key, candidate, tag.as_ref()).is_ok() {
                matched = Some(cfg);
            }
        }
        matched.cloned()
    }
}

/// Persistent UTC-day budget ledger stored at `<state_dir>/ingress/budget.json` (`0600`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct DailyTokenBudget {
    day: String,
    turns: u32,
    audio_bytes: u64,
    soft_warned: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PersistedBudgetState {
    version: u32,
    #[serde(default)]
    tokens: BTreeMap<String, DailyTokenBudget>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SoftWarnInfo {
    pub token_id: String,
    pub turns_used: u32,
    pub max_turns: u32,
    pub bytes_used: u64,
    pub max_bytes: u64,
    pub percent: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LimitDecision {
    Allowed {
        soft_warn: Option<SoftWarnInfo>,
    },
    Denied {
        reason: &'static str,
        retry_after_secs: u64,
    },
}

struct LimiterInner {
    persisted: PersistedBudgetState,
    recent_requests: BTreeMap<String, VecDeque<i64>>,
}

pub struct IngressLimiter {
    path: PathBuf,
    inner: Mutex<LimiterInner>,
}

fn utc_day(epoch: i64) -> String {
    let rfc = crate::daemon::wake::format_utc_rfc3339(epoch);
    rfc.get(..10).unwrap_or("1970-01-01").to_owned()
}

fn secs_until_next_utc_day(epoch: i64) -> u64 {
    let rem = epoch.rem_euclid(86_400) as u64;
    (86_400 - rem).max(1)
}

impl IngressLimiter {
    pub fn open(state_dir: &Path) -> Result<Self> {
        let dir = state_dir.join("ingress");
        crate::platform::fs::ensure_private_dir(&dir)?;
        let path = dir.join("budget.json");
        let persisted = if path.exists() {
            fs::read(&path)
                .ok()
                .and_then(|raw| serde_json::from_slice::<PersistedBudgetState>(&raw).ok())
                .filter(|s| s.version == 1)
                .unwrap_or(PersistedBudgetState {
                    version: 1,
                    tokens: BTreeMap::new(),
                })
        } else {
            PersistedBudgetState {
                version: 1,
                tokens: BTreeMap::new(),
            }
        };
        Ok(Self {
            path,
            inner: Mutex::new(LimiterInner {
                persisted,
                recent_requests: BTreeMap::new(),
            }),
        })
    }

    fn persist_locked(&self, state: &PersistedBudgetState) {
        if let Ok(bytes) = serde_json::to_vec(state) {
            let _ = crate::platform::fs::write_private_file_atomic(&self.path, &bytes);
        }
    }

    /// Atomically check per-minute, per-hour, daily turns, and daily audio bytes limits,
    /// recording usage on allow and persisting daily totals across restarts.
    pub fn check_and_record(
        &self,
        token_id: &str,
        audio_bytes: u64,
        limits: &IngressRateLimitConfig,
        now_epoch: i64,
    ) -> LimitDecision {
        let Ok(mut g) = self.inner.lock() else {
            return LimitDecision::Denied {
                reason: "limiter_unavailable",
                retry_after_secs: 5,
            };
        };
        let today = utc_day(now_epoch);
        let entry = g
            .persisted
            .tokens
            .entry(token_id.to_owned())
            .or_insert_with(|| DailyTokenBudget {
                day: today.clone(),
                turns: 0,
                audio_bytes: 0,
                soft_warned: false,
            });
        if entry.day != today {
            entry.day = today;
            entry.turns = 0;
            entry.audio_bytes = 0;
            entry.soft_warned = false;
        }
        let next_turns = entry.turns.saturating_add(1);
        let next_bytes = entry.audio_bytes.saturating_add(audio_bytes);
        if next_turns > limits.max_turns_per_day {
            return LimitDecision::Denied {
                reason: "daily_turn_limit_exceeded",
                retry_after_secs: secs_until_next_utc_day(now_epoch),
            };
        }
        if next_bytes > limits.max_audio_bytes_per_day {
            return LimitDecision::Denied {
                reason: "daily_audio_budget_exceeded",
                retry_after_secs: secs_until_next_utc_day(now_epoch),
            };
        }

        let window = g.recent_requests.entry(token_id.to_owned()).or_default();
        while window
            .front()
            .is_some_and(|&ts| now_epoch.saturating_sub(ts) >= WINDOW_HOUR_SECS)
        {
            window.pop_front();
        }
        let hour_count = window.len() as u32;
        if hour_count >= limits.max_requests_per_hour {
            let oldest = window.front().copied().unwrap_or(now_epoch);
            let wait = (WINDOW_HOUR_SECS - now_epoch.saturating_sub(oldest)).max(1) as u64;
            return LimitDecision::Denied {
                reason: "hourly_rate_limit_exceeded",
                retry_after_secs: wait,
            };
        }
        let min_count = window
            .iter()
            .rev()
            .take_while(|&&ts| now_epoch.saturating_sub(ts) < WINDOW_MINUTE_SECS)
            .count() as u32;
        if min_count >= limits.max_requests_per_minute {
            let min_oldest = window
                .iter()
                .rev()
                .take(min_count as usize)
                .next_back()
                .copied()
                .unwrap_or(now_epoch);
            let wait = (WINDOW_MINUTE_SECS - now_epoch.saturating_sub(min_oldest)).max(1) as u64;
            return LimitDecision::Denied {
                reason: "minute_rate_limit_exceeded",
                retry_after_secs: wait,
            };
        }

        window.push_back(now_epoch);
        let entry = g
            .persisted
            .tokens
            .get_mut(token_id)
            .expect("entry inserted above");
        entry.turns = next_turns;
        entry.audio_bytes = next_bytes;

        let mut soft_warn = None;
        if limits.soft_warn_percent > 0 && !entry.soft_warned {
            let turn_pct =
                u128::from(entry.turns) * 100 / u128::from(limits.max_turns_per_day.max(1));
            let byte_pct = u128::from(entry.audio_bytes) * 100
                / u128::from(limits.max_audio_bytes_per_day.max(1));
            let pct = turn_pct.max(byte_pct).min(100) as u8;
            if pct >= limits.soft_warn_percent {
                entry.soft_warned = true;
                soft_warn = Some(SoftWarnInfo {
                    token_id: token_id.to_owned(),
                    turns_used: entry.turns,
                    max_turns: limits.max_turns_per_day,
                    bytes_used: entry.audio_bytes,
                    max_bytes: limits.max_audio_bytes_per_day,
                    percent: pct,
                });
            }
        }
        self.persist_locked(&g.persisted);
        LimitDecision::Allowed { soft_warn }
    }
}

#[derive(Debug, Clone)]
enum IdemSlotState {
    Pending,
    Ready(serde_json::Value),
    Aborted,
}

type InFlightSlot = Arc<(Mutex<IdemSlotState>, Condvar)>;

#[derive(Debug, Clone)]
enum IdempotencyEntry {
    InProgress(Instant, InFlightSlot),
    Completed(Instant, serde_json::Value),
}

type IdempotencyMap = BTreeMap<(String, String), IdempotencyEntry>;

/// Result of atomically claiming or waiting on an idempotency key.
pub enum IdempotencyClaim {
    Acquired(IdempotencyGuard),
    Hit(serde_json::Value),
    InFlightTimeout,
}

/// RAII ownership handle for an in-progress idempotency key.
/// Dropping without calling [`Self::complete`] removes the slot (only if still owned)
/// and wakes waiting callers so they can retry cleanly.
pub struct IdempotencyGuard {
    entries: Arc<Mutex<IdempotencyMap>>,
    key: (String, String),
    slot: InFlightSlot,
    finished: bool,
}

impl IdempotencyGuard {
    pub fn complete(mut self, response: serde_json::Value, now: Instant) {
        if let Ok(mut map) = self.entries.lock() {
            while map.len() >= MAX_IDEMPOTENCY_ENTRIES && !map.contains_key(&self.key) {
                let oldest = evict_candidate_key(&map);
                if let Some(k) = oldest {
                    map.remove(&k);
                } else {
                    break;
                }
            }
            map.insert(
                self.key.clone(),
                IdempotencyEntry::Completed(now, response.clone()),
            );
        }
        let (lock, cvar) = &*self.slot;
        let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
        *st = IdemSlotState::Ready(response);
        cvar.notify_all();
        self.finished = true;
    }
}

impl Drop for IdempotencyGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Ok(mut map) = self.entries.lock()
            && matches!(
                map.get(&self.key),
                Some(IdempotencyEntry::InProgress(_, existing)) if Arc::ptr_eq(existing, &self.slot)
            )
        {
            map.remove(&self.key);
        }
        let (lock, cvar) = &*self.slot;
        let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(*st, IdemSlotState::Pending) {
            *st = IdemSlotState::Aborted;
            cvar.notify_all();
        }
    }
}

fn entry_ts(entry: &IdempotencyEntry) -> Instant {
    match entry {
        IdempotencyEntry::InProgress(ts, _) | IdempotencyEntry::Completed(ts, _) => *ts,
    }
}

fn evict_candidate_key(map: &IdempotencyMap) -> Option<(String, String)> {
    map.iter()
        .filter(|(_, e)| matches!(e, IdempotencyEntry::Completed(..)))
        .min_by_key(|(_, e)| entry_ts(e))
        .or_else(|| map.iter().min_by_key(|(_, e)| entry_ts(e)))
        .map(|(k, _)| k.clone())
}

/// 10-minute idempotency cache keyed by `(token_id, idempotency_key)` to prevent mobile retries
/// from double-posting or double-consuming quota. Uses two-state `InProgress` + `Condvar`
/// reservation to eliminate TOCTOU races across concurrent retries.
pub struct IdempotencyCache {
    entries: Arc<Mutex<IdempotencyMap>>,
    ttl: Duration,
}

impl Default for IdempotencyCache {
    fn default() -> Self {
        Self::new(IDEMPOTENCY_TTL)
    }
}

impl IdempotencyCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            entries: Arc::new(Mutex::new(BTreeMap::new())),
            ttl,
        }
    }

    pub fn claim_or_get(
        &self,
        token_id: &str,
        key: &str,
        now: Instant,
        wait_timeout: Duration,
    ) -> IdempotencyClaim {
        let map_key = (token_id.to_owned(), key.to_owned());
        let deadline = Instant::now() + wait_timeout;
        loop {
            let wait_slot = {
                let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
                map.retain(|_, entry| now.saturating_duration_since(entry_ts(entry)) <= self.ttl);
                match map.get(&map_key) {
                    Some(IdempotencyEntry::Completed(_, val)) => {
                        return IdempotencyClaim::Hit(val.clone());
                    }
                    Some(IdempotencyEntry::InProgress(_, slot)) => Arc::clone(slot),
                    None => {
                        while map.len() >= MAX_IDEMPOTENCY_ENTRIES {
                            if let Some(k) = evict_candidate_key(&map) {
                                map.remove(&k);
                            } else {
                                break;
                            }
                        }
                        let slot: InFlightSlot =
                            Arc::new((Mutex::new(IdemSlotState::Pending), Condvar::new()));
                        map.insert(
                            map_key.clone(),
                            IdempotencyEntry::InProgress(now, Arc::clone(&slot)),
                        );
                        return IdempotencyClaim::Acquired(IdempotencyGuard {
                            entries: Arc::clone(&self.entries),
                            key: map_key,
                            slot,
                            finished: false,
                        });
                    }
                }
            };
            let (lock, cvar) = &*wait_slot;
            let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                match &*st {
                    IdemSlotState::Ready(val) => return IdempotencyClaim::Hit(val.clone()),
                    IdemSlotState::Aborted => break,
                    IdemSlotState::Pending => {
                        let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                            return IdempotencyClaim::InFlightTimeout;
                        };
                        let (next, res) = cvar
                            .wait_timeout(st, rem)
                            .unwrap_or_else(|e| e.into_inner());
                        st = next;
                        if res.timed_out() && matches!(*st, IdemSlotState::Pending) {
                            return IdempotencyClaim::InFlightTimeout;
                        }
                    }
                }
            }
            drop(st);
            if deadline.checked_duration_since(Instant::now()).is_none() {
                return IdempotencyClaim::InFlightTimeout;
            }
        }
    }

    #[cfg(test)]
    pub fn get(&self, token_id: &str, key: &str, now: Instant) -> Option<serde_json::Value> {
        let mut map = self.entries.lock().ok()?;
        map.retain(|_, entry| now.saturating_duration_since(entry_ts(entry)) <= self.ttl);
        match map.get(&(token_id.to_owned(), key.to_owned())) {
            Some(IdempotencyEntry::Completed(_, val)) => Some(val.clone()),
            _ => None,
        }
    }

    #[cfg(test)]
    pub fn insert(&self, token_id: &str, key: &str, response: serde_json::Value, now: Instant) {
        let Ok(mut map) = self.entries.lock() else {
            return;
        };
        map.retain(|_, entry| now.saturating_duration_since(entry_ts(entry)) <= self.ttl);
        while map.len() >= MAX_IDEMPOTENCY_ENTRIES {
            if let Some(k) = evict_candidate_key(&map) {
                map.remove(&k);
            } else {
                break;
            }
        }
        let map_key = (token_id.to_owned(), key.to_owned());
        let prev = map.insert(map_key, IdempotencyEntry::Completed(now, response.clone()));
        drop(map);
        if let Some(IdempotencyEntry::InProgress(_, slot)) = prev {
            let (lock, cvar) = &*slot;
            let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
            *st = IdemSlotState::Ready(response);
            cvar.notify_all();
        }
    }
}

/// Tracks consecutive `401` responses and triggers a rate-limited (`<= 1/hr`) security alert.
#[derive(Default)]
struct AuthBurstState {
    consecutive_failures: u32,
    last_alert_at: Option<Instant>,
}

pub struct AuthBurstTracker {
    state: Mutex<AuthBurstState>,
}

impl Default for AuthBurstTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl AuthBurstTracker {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(AuthBurstState::default()),
        }
    }

    pub fn record_success(&self) {
        if let Ok(mut s) = self.state.lock() {
            s.consecutive_failures = 0;
        }
    }

    /// Returns `Some(count)` when crossing the burst threshold and the 1-hour alert cooldown allows it.
    pub fn record_failure(&self, now: Instant) -> Option<u32> {
        let Ok(mut s) = self.state.lock() else {
            return None;
        };
        s.consecutive_failures = s.consecutive_failures.saturating_add(1);
        if s.consecutive_failures >= AUTH_BURST_THRESHOLD {
            let cooled = s
                .last_alert_at
                .is_none_or(|t| now.saturating_duration_since(t) >= AUTH_BURST_ALERT_COOLDOWN);
            if cooled {
                s.last_alert_at = Some(now);
                let count = s.consecutive_failures;
                let _ = crate::daemon::emit(json!({
                    "ingress_auth_burst": true,
                    "count": count,
                }));
                return Some(count);
            }
        }
        None
    }
}

/// Extract a raw bearer token from `Authorization: Bearer <token>`.
pub fn extract_bearer_token(headers: &BTreeMap<String, String>) -> Option<&str> {
    let raw = headers.get("authorization")?;
    let mut parts = raw.split_whitespace();
    let scheme = parts.next()?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let tok = parts.next()?;
    if parts.next().is_some() || tok.is_empty() {
        return None;
    }
    Some(tok)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn idempotency_claim_or_get_waits_for_inflight_and_hits_completed() {
        let cache = Arc::new(IdempotencyCache::new(Duration::from_secs(60)));
        let now = Instant::now();
        let guard = match cache.claim_or_get("tok-1", "k-1", now, Duration::from_secs(2)) {
            IdempotencyClaim::Acquired(g) => g,
            _ => panic!("expected Acquired"),
        };
        let c2 = Arc::clone(&cache);
        let h = thread::spawn(move || {
            c2.claim_or_get("tok-1", "k-1", Instant::now(), Duration::from_secs(2))
        });
        thread::sleep(Duration::from_millis(40));
        guard.complete(json!({"ok": true, "request_id": "r1"}), Instant::now());
        match h.join().unwrap() {
            IdempotencyClaim::Hit(v) => assert_eq!(v["request_id"], "r1"),
            _ => panic!("expected Hit"),
        }
    }

    #[test]
    fn idempotency_drop_without_complete_aborts_and_wakes_waiter_to_acquire() {
        let cache = Arc::new(IdempotencyCache::new(Duration::from_secs(60)));
        let guard = match cache.claim_or_get("tok-1", "k-2", Instant::now(), Duration::from_secs(2))
        {
            IdempotencyClaim::Acquired(g) => g,
            _ => panic!("expected Acquired"),
        };
        let c2 = Arc::clone(&cache);
        let h = thread::spawn(move || {
            c2.claim_or_get("tok-1", "k-2", Instant::now(), Duration::from_secs(2))
        });
        thread::sleep(Duration::from_millis(40));
        drop(guard);
        match h.join().unwrap() {
            IdempotencyClaim::Acquired(g2) => {
                g2.complete(json!({"ok": true, "attempt": 2}), Instant::now());
                assert_eq!(
                    cache.get("tok-1", "k-2", Instant::now()).unwrap()["attempt"],
                    2
                );
            }
            _ => panic!("expected Acquired after drop abort"),
        }
    }

    #[test]
    fn idempotency_waiter_times_out_with_inflight_timeout() {
        let cache = IdempotencyCache::new(Duration::from_secs(60));
        let guard = match cache.claim_or_get("tok-1", "k-3", Instant::now(), Duration::from_secs(1))
        {
            IdempotencyClaim::Acquired(g) => g,
            _ => panic!("expected Acquired"),
        };
        assert!(matches!(
            cache.claim_or_get("tok-1", "k-3", Instant::now(), Duration::from_millis(50)),
            IdempotencyClaim::InFlightTimeout
        ));
        drop(guard);
    }
}
