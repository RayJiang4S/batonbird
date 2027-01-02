//! Pluggable inbound media preprocessing pipeline (voice STT + zero-token image metadata).
//!
//! Zero new Rust crates, zero non-PAL OS `#[cfg]`, fail-open on STT failures so
//! inbound Discord messages are never dropped.
pub mod cli_hook;
pub mod gemini;
pub mod image_meta;
pub mod openai_compat;
pub mod placeholder;
pub mod retain;
pub mod webhook_echo;

use crate::{
    daemon_config::{EchoTranscriptMode, MediaAudioProviderSpec, MediaConfig, SecretRefConfig},
    i18n::Locale,
    lane_runtime::{AttachmentError, AttachmentMeta},
    preview::DiscordPreview,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fs,
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{Condvar, Mutex, OnceLock},
    time::{Duration, Instant},
};
use ureq::Agent;

pub use image_meta::{ImageAttachmentInfo, ImageDimensions};

const DEFAULT_SEMAPHORE_WAIT: Duration = Duration::from_secs(15);
const TRACE_PREVIEW_MAX_CHARS: usize = 400;
const REPLY_SUBTEXT_MAX_CHARS: usize = 1_500;
pub const TRANSCRIPT_INLINE_FULL_MAX_CHARS: usize = 500;
pub const TRANSCRIPT_COLLAPSED_PREVIEW_CHARS: usize = 400;
pub const TRANSCRIPT_EXPAND_INLINE_MAX_CHARS: usize = 1_750;
pub const TRANSCRIPT_PAGE_CHUNK_CHARS: usize = 1_400;
const TRANSCRIPT_ECHO_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_TRANSCRIPT_ECHO_ENTRIES: usize = 256;
const SIDE_CACHE_SUFFIX: &str = ".transcript.json";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AudioTranscriptResult {
    pub text: String,
    pub provider_kind: String,
    pub model: String,
    pub duration_secs: Option<u32>,
    pub elapsed_ms: u64,
    pub cached: bool,
    pub truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AudioPreprocessOutcome {
    Transcribed(AudioTranscriptResult),
    Failed { reason: String },
    Skipped { reason: String },
}

#[derive(Clone, Debug)]
pub struct PreprocessedAttachment {
    pub meta: AttachmentMeta,
    pub download: std::result::Result<PathBuf, AttachmentError>,
    pub audio: Option<AudioPreprocessOutcome>,
    pub image: Option<ImageAttachmentInfo>,
}

#[derive(Clone, Debug, Default)]
pub struct MediaPreprocessBatch {
    pub items: Vec<PreprocessedAttachment>,
    pub primary_transcript: Option<String>,
    pub primary_audio: Option<AudioTranscriptResult>,
    pub primary_audio_error: Option<String>,
    pub any_audio_attempted: bool,
}

#[derive(Clone, Debug)]
pub struct TranscriptEchoEntry {
    pub channel_id: u64,
    pub full_text: String,
    pub duration_secs: Option<u32>,
    pub is_steer: bool,
    pub locale: Locale,
    created_at: Instant,
}

/// Bounded in-memory store backing interactive voice transcript expand/collapse
/// buttons (`bb:stt_toggle:<token>:<expand|collapse>`) plus the shared Owner-branded
/// Channel Webhook cache (`BatonBird Voice Echo`).
pub struct TranscriptEchoStore {
    entries: Mutex<std::collections::BTreeMap<String, TranscriptEchoEntry>>,
    next_id: std::sync::atomic::AtomicU64,
    ttl: Duration,
    webhook_cache: webhook_echo::EchoWebhookCache,
}

impl Default for TranscriptEchoStore {
    fn default() -> Self {
        Self::new()
    }
}

impl TranscriptEchoStore {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(std::collections::BTreeMap::new()),
            next_id: std::sync::atomic::AtomicU64::new(1),
            ttl: TRANSCRIPT_ECHO_TTL,
            webhook_cache: webhook_echo::EchoWebhookCache::new(),
        }
    }

    pub(crate) fn webhook_cache(&self) -> &webhook_echo::EchoWebhookCache {
        &self.webhook_cache
    }

    pub fn insert(
        &self,
        channel_id: u64,
        full_text: String,
        duration_secs: Option<u32>,
        is_steer: bool,
        locale: Locale,
    ) -> String {
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let token = format!("t{id:x}");
        let now = Instant::now();
        if let Ok(mut map) = self.entries.lock() {
            map.retain(|_, v| now.duration_since(v.created_at) <= self.ttl);
            while map.len() >= MAX_TRANSCRIPT_ECHO_ENTRIES {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, v)| v.created_at)
                    .map(|(k, _)| k.clone());
                if let Some(k) = oldest {
                    map.remove(&k);
                } else {
                    break;
                }
            }
            map.insert(
                token.clone(),
                TranscriptEchoEntry {
                    channel_id,
                    full_text,
                    duration_secs,
                    is_steer,
                    locale,
                    created_at: now,
                },
            );
        }
        token
    }

    pub fn get_for_channel(&self, token: &str, channel_id: u64) -> Option<TranscriptEchoEntry> {
        let now = Instant::now();
        let mut map = self.entries.lock().ok()?;
        map.retain(|_, v| now.duration_since(v.created_at) <= self.ttl);
        let entry = map.get(token)?;
        (entry.channel_id == channel_id).then(|| entry.clone())
    }
}

struct MediaSemaphoreState {
    in_flight: usize,
}

pub(crate) struct MediaSemaphore {
    lock: Mutex<MediaSemaphoreState>,
    cvar: Condvar,
}

pub(crate) struct MediaSlotGuard<'a> {
    sem: &'a MediaSemaphore,
}

impl Drop for MediaSlotGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut g) = self.sem.lock.lock() {
            g.in_flight = g.in_flight.saturating_sub(1);
            self.sem.cvar.notify_one();
        }
    }
}

impl MediaSemaphore {
    pub(crate) const fn new() -> Self {
        Self {
            lock: Mutex::new(MediaSemaphoreState { in_flight: 0 }),
            cvar: Condvar::new(),
        }
    }

    pub(crate) fn acquire(&self, limit: usize, timeout: Duration) -> Option<MediaSlotGuard<'_>> {
        let cap = limit.max(1);
        let deadline = Instant::now() + timeout;
        let mut g = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        while g.in_flight >= cap {
            let rem = deadline.checked_duration_since(Instant::now())?;
            let (next, res) = self
                .cvar
                .wait_timeout(g, rem)
                .unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() && g.in_flight >= cap {
                return None;
            }
        }
        g.in_flight += 1;
        Some(MediaSlotGuard { sem: self })
    }
}

fn global_media_semaphore() -> &'static MediaSemaphore {
    static SEM: OnceLock<MediaSemaphore> = OnceLock::new();
    SEM.get_or_init(MediaSemaphore::new)
}

pub(crate) fn is_loopback_http_url(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    let Some(rest) = lower.strip_prefix("http://") else {
        return false;
    };
    let host_port = rest.split('/').next().unwrap_or("");
    host_port == "127.0.0.1"
        || host_port.starts_with("127.0.0.1:")
        || host_port == "localhost"
        || host_port.starts_with("localhost:")
        || host_port == "[::1]"
        || host_port.starts_with("[::1]:")
}

pub(crate) fn build_media_http_agent(base_url: &str, timeout: Duration) -> Agent {
    let allow_http = is_loopback_http_url(base_url);
    Agent::config_builder()
        .https_only(!allow_http)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(timeout))
        .max_response_header_size(16_384)
        .build()
        .into()
}

pub(crate) const STT_RETRY_BACKOFFS: &[Duration] = &[
    Duration::from_millis(1000),
    Duration::from_millis(2500),
    Duration::from_millis(5000),
];
pub(crate) const STT_MULTI_PROVIDER_429_BACKOFFS: &[Duration] = &[Duration::from_millis(1000)];
pub(crate) const STT_PROVIDER_429_COOLDOWN: Duration = Duration::from_secs(60);
const MAX_PROVIDER_COOLDOWN_ENTRIES: usize = 64;
pub(crate) const MAX_STT_RETRY_AFTER: Duration = Duration::from_secs(8);
pub(crate) const MAX_STT_RETRY_BUDGET: Duration = Duration::from_secs(15);
pub(crate) const STT_QUOTA_BREAKER_THRESHOLD: Duration = Duration::from_secs(60);
pub(crate) const MAX_STT_QUOTA_COOLDOWN: Duration = Duration::from_secs(3600);
const MAX_PARSED_RETRY_AFTER_SECS: u64 = 7 * 24 * 3600;

struct CooldownEntry {
    until: Instant,
    hard_skip: bool,
    reset_at: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct ProviderCooldownMap {
    until: Mutex<std::collections::BTreeMap<String, CooldownEntry>>,
}

impl ProviderCooldownMap {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn is_cooling(&self, key: &str, now: Instant) -> bool {
        let mut map = self.until.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, e| e.until > now);
        map.contains_key(key)
    }

    pub(crate) fn hard_skip_reset_remaining_secs(&self, key: &str, now: Instant) -> Option<u64> {
        let mut map = self.until.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, e| e.until > now);
        let entry = map.get(key)?;
        if !entry.hard_skip {
            return None;
        }
        let rem = entry
            .reset_at
            .map_or(entry.until.saturating_duration_since(now), |r| {
                r.saturating_duration_since(now)
            });
        Some(rem.as_secs())
    }

    fn insert_entry(&self, key: &str, entry: CooldownEntry, now: Instant) {
        let mut map = self.until.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, e| e.until > now);
        while map.len() >= MAX_PROVIDER_COOLDOWN_ENTRIES && !map.contains_key(key) {
            let earliest = map
                .iter()
                .min_by_key(|(_, e)| e.until)
                .map(|(k, _)| k.clone());
            if let Some(k) = earliest {
                map.remove(&k);
            } else {
                break;
            }
        }
        map.insert(key.to_owned(), entry);
    }

    pub(crate) fn mark_cooldown(&self, key: &str, dur: Duration, now: Instant) {
        self.insert_entry(
            key,
            CooldownEntry {
                until: now + dur,
                hard_skip: false,
                reset_at: None,
            },
            now,
        );
    }

    pub(crate) fn mark_quota_cooldown(&self, key: &str, raw_retry_after: Duration, now: Instant) {
        let bounded = raw_retry_after
            .max(STT_QUOTA_BREAKER_THRESHOLD)
            .min(MAX_STT_QUOTA_COOLDOWN);
        self.insert_entry(
            key,
            CooldownEntry {
                until: now + bounded,
                hard_skip: true,
                reset_at: Some(now + raw_retry_after),
            },
            now,
        );
    }

    pub(crate) fn clear(&self, key: &str) {
        let mut map = self.until.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(key);
    }
}

fn global_provider_cooldowns() -> &'static ProviderCooldownMap {
    static MAP: OnceLock<ProviderCooldownMap> = OnceLock::new();
    MAP.get_or_init(ProviderCooldownMap::new)
}

fn provider_cooldown_key(provider: &MediaAudioProviderSpec) -> String {
    match provider {
        MediaAudioProviderSpec::GeminiInteractions {
            base_url, model, ..
        } => format!("gemini_interactions|{base_url}|{model}"),
        MediaAudioProviderSpec::OpenaiCompatible {
            base_url, model, ..
        } => format!("openai_compatible|{base_url}|{model}"),
        MediaAudioProviderSpec::Cli { command, .. } => {
            format!("cli|{}", command.display())
        }
    }
}

fn provider_short_label(provider: &MediaAudioProviderSpec) -> &'static str {
    match provider {
        MediaAudioProviderSpec::GeminiInteractions { .. } => "gemini_interactions",
        MediaAudioProviderSpec::OpenaiCompatible { .. } => "openai_compatible",
        MediaAudioProviderSpec::Cli { .. } => "cli",
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SttAttemptError {
    pub(crate) code: String,
    pub(crate) retry_after: Option<Duration>,
}

impl SttAttemptError {
    pub(crate) fn new(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            retry_after: None,
        }
    }

    pub(crate) fn with_retry_after(code: impl Into<String>, retry_after: Option<Duration>) -> Self {
        Self {
            code: code.into(),
            retry_after,
        }
    }
}

/// Parse a numeric `Retry-After` HTTP header (integer seconds only), ignoring HTTP-dates,
/// negatives, or zero. Values are NOT clamped to `MAX_STT_RETRY_AFTER` here so the daily-quota
/// circuit breaker (`> 60s`) can inspect the full server reset window; callers clamp sleep
/// delays to `MAX_STT_RETRY_AFTER`.
pub(crate) fn parse_retry_after_seconds(raw: Option<&str>) -> Option<Duration> {
    let secs = raw?.trim().parse::<u64>().ok()?;
    if secs == 0 {
        return None;
    }
    Some(Duration::from_secs(secs.min(MAX_PARSED_RETRY_AFTER_SECS)))
}

/// Transient transport/server/rate-limit errors safe to retry for idempotent read-only STT.
/// Client 4xx errors (`400`, `401`, `403`, `404`, `413`, `415`, etc.) are NEVER retried.
pub(crate) fn is_retryable_stt_error(err: &str) -> bool {
    if matches!(err, "network_error" | "read_failed") {
        return true;
    }
    if let Some(code_str) = err.strip_prefix("http_")
        && let Ok(code) = code_str.parse::<u16>()
    {
        return code == 408 || code == 429 || (500..=599).contains(&code);
    }
    false
}

/// Execute an idempotent STT call with bounded retries, optional capped `Retry-After` respect,
/// and strict total `timeout` enforcement. Never sleeps past `timeout` and preserves the exact
/// last failure reason if the deadline expires; callers construct a fresh HTTP `Agent` per attempt
/// so broken keep-alive/proxy TLS connections are never reused.
#[cfg(test)]
pub(crate) fn retry_stt_with_deadline<F>(
    provider_label: &str,
    timeout: Duration,
    backoffs: &[Duration],
    attempt: F,
) -> std::result::Result<String, String>
where
    F: FnMut(Duration) -> std::result::Result<String, SttAttemptError>,
{
    retry_stt_with_deadline_and_cap(
        provider_label,
        timeout,
        backoffs,
        MAX_STT_RETRY_AFTER,
        attempt,
    )
}

#[cfg(test)]
pub(crate) fn retry_stt_with_deadline_and_cap<F>(
    provider_label: &str,
    timeout: Duration,
    backoffs: &[Duration],
    max_retry_after: Duration,
    attempt: F,
) -> std::result::Result<String, String>
where
    F: FnMut(Duration) -> std::result::Result<String, SttAttemptError>,
{
    retry_stt_with_deadline_and_sem(
        provider_label,
        timeout,
        backoffs,
        None,
        max_retry_after,
        None,
        attempt,
    )
}

/// Execute an idempotent STT call with bounded retries, optional capped `Retry-After` respect,
/// optional shorter `http_429` backoff cap when failover providers remain, per-attempt
/// semaphore acquisition (slot is released BEFORE sleeping between retries), daily-quota
/// circuit breaking (`Retry-After > 60s` -> instant `http_429_quota:<secs>`), and a cumulative
/// sleep budget (`MAX_STT_RETRY_BUDGET = 15s`).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn retry_stt_with_deadline_and_sem<F>(
    provider_label: &str,
    timeout: Duration,
    backoffs: &[Duration],
    retry_429_backoffs: Option<&[Duration]>,
    max_retry_after: Duration,
    sem: Option<(&MediaSemaphore, usize, Duration)>,
    attempt: F,
) -> std::result::Result<String, String>
where
    F: FnMut(Duration) -> std::result::Result<String, SttAttemptError>,
{
    retry_stt_with_budget_and_hooks(
        provider_label,
        timeout,
        backoffs,
        retry_429_backoffs,
        max_retry_after,
        MAX_STT_RETRY_BUDGET,
        sem,
        None,
        attempt,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn retry_stt_with_budget_and_hooks<F>(
    provider_label: &str,
    timeout: Duration,
    backoffs: &[Duration],
    retry_429_backoffs: Option<&[Duration]>,
    max_retry_after: Duration,
    max_retry_budget: Duration,
    sem: Option<(&MediaSemaphore, usize, Duration)>,
    mut on_retry: Option<&mut dyn FnMut(&str)>,
    mut attempt: F,
) -> std::result::Result<String, String>
where
    F: FnMut(Duration) -> std::result::Result<String, SttAttemptError>,
{
    let deadline = Instant::now() + timeout;
    let mut slept_budget = Duration::ZERO;
    let mut last_err: Option<String> = None;
    for idx in 0..=backoffs.len() {
        let rem = match deadline.checked_duration_since(Instant::now()) {
            Some(d) if !d.is_zero() => d,
            _ if idx == 0 => timeout.max(Duration::from_millis(1)),
            _ => return Err(last_err.unwrap_or_else(|| "network_error".to_owned())),
        };
        let slot = if let Some((s, limit, wait)) = sem {
            let Some(g) = s.acquire(limit, wait.min(rem)) else {
                return Err("concurrency_timeout".to_owned());
            };
            Some(g)
        } else {
            None
        };
        let call_rem = match deadline.checked_duration_since(Instant::now()) {
            Some(d) if !d.is_zero() => d,
            _ if idx == 0 && sem.is_none() => timeout.max(Duration::from_millis(1)),
            _ if sem.is_some() => return Err("concurrency_timeout".to_owned()),
            _ => return Err(last_err.unwrap_or_else(|| "network_error".to_owned())),
        };
        let outcome = attempt(call_rem);
        drop(slot);
        match outcome {
            Ok(text) => return Ok(text),
            Err(err) => {
                if err.code == "http_429" {
                    crate::daemon::telemetry::record_stt_429();
                    if let Some(ra) = err.retry_after
                        && ra > STT_QUOTA_BREAKER_THRESHOLD
                    {
                        let cooldown_secs = ra.min(MAX_STT_QUOTA_COOLDOWN).as_secs();
                        let _ = crate::daemon::emit(json!({
                            "media_stt_quota_breaker": true,
                            "provider": provider_label,
                            "retry_after_secs": ra.as_secs(),
                            "cooldown_secs": cooldown_secs,
                        }));
                        return Err(format!("http_429_quota:{}", ra.as_secs()));
                    }
                }
                let effective_backoffs = if err.code == "http_429" {
                    retry_429_backoffs.unwrap_or(backoffs)
                } else {
                    backoffs
                };
                if idx >= effective_backoffs.len() || !is_retryable_stt_error(&err.code) {
                    return Err(err.code);
                }
                let delay = err.retry_after.map_or(effective_backoffs[idx], |ra| {
                    effective_backoffs[idx].max(ra.min(max_retry_after))
                });
                let Some(after_rem) = deadline.checked_duration_since(Instant::now()) else {
                    return Err(err.code);
                };
                if after_rem <= delay || slept_budget.saturating_add(delay) > max_retry_budget {
                    return Err(err.code);
                }
                if let Some(cb) = on_retry.as_deref_mut() {
                    cb(&err.code);
                }
                crate::daemon::telemetry::record_stt_retry();
                let _ = crate::daemon::emit(json!({
                    "media_stt_retry": true,
                    "provider": provider_label,
                    "attempt": idx + 1,
                    "reason": err.code,
                    "backoff_ms": delay.as_millis() as u64,
                    "retry_after_ms": err.retry_after.map(|d| d.as_millis() as u64),
                }));
                slept_budget = slept_budget.saturating_add(delay);
                last_err = Some(err.code);
                std::thread::sleep(delay);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| "network_error".to_owned()))
}

/// Pure-Rust RFC 4648 standard Base64 encoder (zero extra dependencies).
pub fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut i = 0usize;
    while i < input.len() {
        let b0 = input[i];
        let b1 = if i + 1 < input.len() { input[i + 1] } else { 0 };
        let b2 = if i + 2 < input.len() { input[i + 2] } else { 0 };
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if i + 1 < input.len() {
            out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if i + 2 < input.len() {
            out.push(TABLE[(b2 & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        i += 3;
    }
    out
}

/// Pure-Rust RFC 4648 standard Base64 decoder (rejects invalid characters and bad padding).
pub fn base64_decode(input: &str) -> Option<Vec<u8>> {
    fn val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let clean: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if clean.is_empty() {
        return Some(Vec::new());
    }
    if !clean.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(clean.len() / 4 * 3);
    for (idx, chunk) in clean.as_chunks::<4>().0.iter().enumerate() {
        let is_last = idx + 1 == clean.len() / 4;
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return None;
            }
            break;
        }
        let c = val(chunk[2])?;
        out.push(((b & 0x0f) << 4) | (c >> 2));
        if chunk[3] == b'=' {
            if !is_last {
                return None;
            }
            break;
        }
        let d = val(chunk[3])?;
        out.push(((c & 0x03) << 6) | d);
    }
    Some(out)
}

pub fn resolve_provider_api_key(
    secret: Option<&SecretRefConfig>,
    env_name: Option<&str>,
) -> std::result::Result<Option<String>, String> {
    if let Some(s) = secret {
        let token = crate::platform::secrets::load_secret(&s.service, &s.account)
            .map_err(|_| "secret_unavailable".to_owned())?;
        return Ok(Some(token));
    }
    if let Some(name) = env_name.map(str::trim).filter(|s| !s.is_empty()) {
        let val = std::env::var(name).map_err(|_| "env_secret_missing".to_owned())?;
        let trimmed = val.trim();
        if trimmed.is_empty() || trimmed.bytes().any(|b| b.is_ascii_whitespace()) {
            return Err("env_secret_invalid".to_owned());
        }
        return Ok(Some(trimmed.to_owned()));
    }
    Ok(None)
}

/// Live `--check` verification that all referenced STT credentials exist without printing them.
pub fn verify_media_credentials(cfg: &MediaConfig) -> crate::lane_runtime::Result<()> {
    if !cfg.audio.enabled {
        return Ok(());
    }
    for provider in &cfg.audio.providers {
        match provider {
            MediaAudioProviderSpec::GeminiInteractions {
                api_key_secret,
                api_key_env,
                ..
            } => {
                let key = resolve_provider_api_key(api_key_secret.as_ref(), api_key_env.as_deref())
                    .map_err(|_| "media_credential_missing")?;
                if key.is_none() {
                    return Err("media_credential_missing");
                }
            }
            MediaAudioProviderSpec::OpenaiCompatible {
                base_url,
                api_key_secret,
                api_key_env,
                ..
            } => {
                let key = resolve_provider_api_key(api_key_secret.as_ref(), api_key_env.as_deref())
                    .map_err(|_| "media_credential_missing")?;
                if base_url.trim().to_ascii_lowercase().starts_with("https://") && key.is_none() {
                    return Err("media_credential_missing");
                }
            }
            MediaAudioProviderSpec::Cli { .. } => {}
        }
    }
    Ok(())
}

fn sanitize_and_clip_transcript(raw: &str, max_chars: usize) -> (String, bool) {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c == '\n' || c == '\t' || !c.is_control() {
                c
            } else {
                ' '
            }
        })
        .collect();
    let trimmed = cleaned.trim();
    let mut out = String::new();
    let mut truncated = false;
    for (count, ch) in trimmed.chars().enumerate() {
        if count >= max_chars {
            truncated = true;
            break;
        }
        out.push(ch);
    }
    (out.trim().to_owned(), truncated)
}

fn sidecar_cache_path(audio_path: &Path) -> PathBuf {
    let mut os = audio_path.as_os_str().to_os_string();
    os.push(SIDE_CACHE_SUFFIX);
    PathBuf::from(os)
}

fn load_cached_transcript(audio_path: &Path) -> Option<AudioTranscriptResult> {
    let raw = fs::read(sidecar_cache_path(audio_path)).ok()?;
    let mut res: AudioTranscriptResult = serde_json::from_slice(&raw).ok()?;
    if res.text.trim().is_empty() {
        return None;
    }
    res.cached = true;
    Some(res)
}

fn save_cached_transcript(audio_path: &Path, res: &AudioTranscriptResult) {
    let Ok(bytes) = serde_json::to_vec(res) else {
        return;
    };
    let _ = crate::platform::fs::write_private_file_atomic(&sidecar_cache_path(audio_path), &bytes);
}

#[allow(clippy::too_many_arguments)]
fn run_provider_once<FSecret>(
    provider: &MediaAudioProviderSpec,
    audio_path: &Path,
    audio_bytes: &[u8],
    meta: &AttachmentMeta,
    default_timeout: Duration,
    max_transcript_chars: usize,
    state_dir: &Path,
    retry_429_backoffs: Option<&[Duration]>,
    sem: Option<(&MediaSemaphore, usize, Duration)>,
    on_retry: Option<&mut dyn FnMut(&str)>,
    resolve_secret: &FSecret,
) -> std::result::Result<(String, &'static str, String), String>
where
    FSecret:
        Fn(Option<&SecretRefConfig>, Option<&str>) -> std::result::Result<Option<String>, String>,
{
    let mime = gemini::normalize_audio_mime(meta.content_type.as_deref(), audio_path);
    match provider {
        MediaAudioProviderSpec::GeminiInteractions {
            base_url,
            model,
            api_key_secret,
            api_key_env,
            mode,
            language_codes,
            custom_vocabulary,
            diarization,
            word_timestamps,
            timeout_secs,
        } => {
            let api_key = resolve_secret(api_key_secret.as_ref(), api_key_env.as_deref())?
                .ok_or_else(|| "secret_missing".to_owned())?;
            let timeout = timeout_secs
                .map(Duration::from_secs)
                .unwrap_or(default_timeout);
            let text = gemini::transcribe_gemini_with_opts(
                base_url,
                &api_key,
                model,
                audio_bytes,
                mime,
                *mode,
                language_codes,
                custom_vocabulary,
                *diarization,
                *word_timestamps,
                timeout,
                retry_429_backoffs,
                sem,
                on_retry,
            )?;
            Ok((text, "gemini_interactions", model.clone()))
        }
        MediaAudioProviderSpec::OpenaiCompatible {
            base_url,
            model,
            api_key_secret,
            api_key_env,
            language,
            prompt,
            timeout_secs,
        } => {
            let api_key = resolve_secret(api_key_secret.as_ref(), api_key_env.as_deref())?;
            let timeout = timeout_secs
                .map(Duration::from_secs)
                .unwrap_or(default_timeout);
            let text = openai_compat::transcribe_openai_with_opts(
                base_url,
                api_key.as_deref(),
                model,
                &meta.filename,
                mime,
                audio_bytes,
                language.as_deref(),
                prompt.as_deref(),
                timeout,
                retry_429_backoffs,
                sem,
                on_retry,
            )?;
            Ok((text, "openai_compatible", model.clone()))
        }
        MediaAudioProviderSpec::Cli {
            command,
            args,
            timeout_secs,
        } => {
            let timeout = timeout_secs
                .map(Duration::from_secs)
                .unwrap_or(default_timeout);
            let _slot = if let Some((s, limit, wait)) = sem {
                let Some(g) = s.acquire(limit, wait.min(timeout)) else {
                    return Err("concurrency_timeout".to_owned());
                };
                Some(g)
            } else {
                None
            };
            let text = cli_hook::transcribe_cli(
                command,
                args,
                audio_path,
                mime,
                max_transcript_chars,
                timeout,
                state_dir,
            )?;
            let label = command
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("cli")
                .to_owned();
            Ok((text, "cli", label))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn transcribe_audio_with_runner_detailed<FRun>(
    cfg: &MediaConfig,
    audio_path: &Path,
    meta: &AttachmentMeta,
    cooldowns: &ProviderCooldownMap,
    cache_sidecar: bool,
    mut run_provider: FRun,
) -> AudioPreprocessOutcome
where
    FRun: FnMut(
        &MediaAudioProviderSpec,
        &[u8],
        Option<&[Duration]>,
    ) -> std::result::Result<(String, &'static str, String), String>,
{
    if !cfg.audio.enabled {
        return AudioPreprocessOutcome::Skipped {
            reason: "disabled".to_owned(),
        };
    }
    if cache_sidecar && let Some(cached) = load_cached_transcript(audio_path) {
        return AudioPreprocessOutcome::Transcribed(cached);
    }
    if meta.size > cfg.audio.max_bytes {
        return AudioPreprocessOutcome::Skipped {
            reason: "exceeds_max_bytes".to_owned(),
        };
    }
    if let Some(dur) = meta.duration_secs
        && dur > cfg.audio.max_duration_secs
    {
        return AudioPreprocessOutcome::Skipped {
            reason: "exceeds_max_duration".to_owned(),
        };
    }
    let Ok(audio_bytes) = fs::read(audio_path) else {
        return AudioPreprocessOutcome::Failed {
            reason: "audio_read_failed".to_owned(),
        };
    };
    if audio_bytes.is_empty() {
        return AudioPreprocessOutcome::Skipped {
            reason: "empty_audio".to_owned(),
        };
    }
    if audio_bytes.len() as u64 > cfg.audio.max_bytes {
        return AudioPreprocessOutcome::Skipped {
            reason: "exceeds_max_bytes".to_owned(),
        };
    }
    let started = Instant::now();
    let has_multiple_providers = cfg.audio.providers.len() > 1;
    let now = Instant::now();
    let ordered: Vec<&MediaAudioProviderSpec> = if has_multiple_providers {
        let mut ready = Vec::with_capacity(cfg.audio.providers.len());
        let mut cooled = Vec::new();
        for p in &cfg.audio.providers {
            if cooldowns.is_cooling(&provider_cooldown_key(p), now) {
                cooled.push(p);
            } else {
                ready.push(p);
            }
        }
        ready.extend(cooled);
        ready
    } else {
        cfg.audio.providers.iter().collect()
    };
    let mut last_err = "no_providers".to_owned();
    for (pos, provider) in ordered.iter().enumerate() {
        let pkey = provider_cooldown_key(provider);
        let has_more_providers = pos + 1 < ordered.len();
        if let Some(rem_secs) = cooldowns.hard_skip_reset_remaining_secs(&pkey, Instant::now()) {
            let _ = crate::daemon::emit(json!({
                "media_stt_quota_breaker_skip": true,
                "provider": provider_short_label(provider),
                "reset_remaining_secs": rem_secs,
            }));
            last_err = format!("http_429_quota:{rem_secs}");
            continue;
        }
        let retry_429_backoffs = has_more_providers.then_some(STT_MULTI_PROVIDER_429_BACKOFFS);
        match run_provider(provider, &audio_bytes, retry_429_backoffs) {
            Ok((raw_text, kind, model)) => {
                cooldowns.clear(&pkey);
                let (text, truncated) =
                    sanitize_and_clip_transcript(&raw_text, cfg.audio.max_transcript_chars);
                if text.is_empty() {
                    last_err = "empty_transcript".to_owned();
                    if has_more_providers {
                        let _ = crate::daemon::emit(json!({
                            "media_stt_provider_fallback": true,
                            "from_provider": provider_short_label(provider),
                            "to_provider": provider_short_label(ordered[pos + 1]),
                            "reason": "empty_transcript",
                        }));
                    }
                    continue;
                }
                crate::daemon::telemetry::record_stt_ok();
                let res = AudioTranscriptResult {
                    text,
                    provider_kind: kind.to_owned(),
                    model,
                    duration_secs: meta.duration_secs,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                    cached: false,
                    truncated,
                };
                if cache_sidecar {
                    save_cached_transcript(audio_path, &res);
                }
                return AudioPreprocessOutcome::Transcribed(res);
            }
            Err(err) => {
                let quota_secs = crate::i18n::parse_stt_quota_reset_secs(&err);
                let cooled_secs = if let Some(raw_secs) = quota_secs {
                    let dur =
                        Duration::from_secs(raw_secs.max(STT_QUOTA_BREAKER_THRESHOLD.as_secs()));
                    cooldowns.mark_quota_cooldown(&pkey, dur, Instant::now());
                    dur.min(MAX_STT_QUOTA_COOLDOWN).as_secs()
                } else if err == "http_429" && has_multiple_providers {
                    cooldowns.mark_cooldown(&pkey, STT_PROVIDER_429_COOLDOWN, Instant::now());
                    STT_PROVIDER_429_COOLDOWN.as_secs()
                } else {
                    0
                };
                if has_more_providers {
                    let _ = crate::daemon::emit(json!({
                        "media_stt_provider_fallback": true,
                        "from_provider": provider_short_label(provider),
                        "to_provider": provider_short_label(ordered[pos + 1]),
                        "reason": err,
                        "cooled_secs": cooled_secs,
                    }));
                }
                last_err = err;
            }
        }
    }
    AudioPreprocessOutcome::Failed { reason: last_err }
}

#[cfg(test)]
pub(crate) fn transcribe_audio_with_runner<FRun>(
    cfg: &MediaConfig,
    audio_path: &Path,
    meta: &AttachmentMeta,
    sem: &MediaSemaphore,
    wait_timeout: Duration,
    mut run_provider: FRun,
) -> AudioPreprocessOutcome
where
    FRun: FnMut(
        &MediaAudioProviderSpec,
        &[u8],
    ) -> std::result::Result<(String, &'static str, String), String>,
{
    let cooldowns = ProviderCooldownMap::new();
    transcribe_audio_with_runner_detailed(cfg, audio_path, meta, &cooldowns, true, |p, b, _| {
        let Some(_slot) = sem.acquire(cfg.concurrency, wait_timeout) else {
            return Err("concurrency_timeout".to_owned());
        };
        run_provider(p, b)
    })
}

/// Run ordered STT providers on a local audio file (used by External Voice Ingress).
/// Skips writing `<audio>.transcript.json` sidecar caches so ephemeral ingress transcripts
/// (especially remote/company turns) never linger in `ingress/tmp/`.
pub(crate) fn transcribe_audio_file_with_retry_hook(
    cfg: &MediaConfig,
    state_dir: &Path,
    audio_path: &Path,
    meta: &AttachmentMeta,
    mut on_retry: Option<&mut dyn FnMut(&str)>,
) -> AudioPreprocessOutcome {
    let default_timeout = Duration::from_secs(cfg.audio.timeout_secs);
    let sem = global_media_semaphore();
    transcribe_audio_with_runner_detailed(
        cfg,
        audio_path,
        meta,
        global_provider_cooldowns(),
        false,
        |provider, bytes, retry_429_backoffs| {
            let has_hook = on_retry.is_some();
            let mut relay = |reason: &str| {
                if let Some(cb) = on_retry.as_deref_mut() {
                    cb(reason);
                }
            };
            run_provider_once(
                provider,
                audio_path,
                bytes,
                meta,
                default_timeout,
                cfg.audio.max_transcript_chars,
                state_dir,
                retry_429_backoffs,
                Some((sem, cfg.concurrency, DEFAULT_SEMAPHORE_WAIT)),
                has_hook.then_some(&mut relay as &mut dyn FnMut(&str)),
                &resolve_provider_api_key,
            )
        },
    )
}

pub(crate) struct NativeVoiceProgressContext {
    pub(crate) api: std::sync::Arc<DiscordPreview>,
    pub(crate) echo_store: std::sync::Arc<TranscriptEchoStore>,
    pub(crate) channel_id: Id,
    pub(crate) webhook: Option<placeholder::VoicePlaceholderWebhookSpec>,
    pub(crate) locale: Locale,
}

impl NativeVoiceProgressContext {
    pub(crate) fn new(
        api: std::sync::Arc<DiscordPreview>,
        echo_store: std::sync::Arc<TranscriptEchoStore>,
        channel_id: Id,
        mode: EchoTranscriptMode,
        recovery_replay_attempt: u8,
        webhook_target: Option<webhook_echo::OwnerTranscriptWebhookTarget<'_>>,
        locale: Locale,
    ) -> Self {
        let webhook = (mode == EchoTranscriptMode::ReplySubtext && recovery_replay_attempt == 0)
            .then_some(webhook_target)
            .flatten()
            .map(|wt| placeholder::VoicePlaceholderWebhookSpec {
                actor_key: wt.actor_key.to_owned(),
                owner_id: wt.owner_id,
                parent_channel: wt.parent_channel,
                thread_id: wt.thread_id,
                is_ingress: false,
            });
        Self {
            api,
            echo_store,
            channel_id,
            webhook,
            locale,
        }
    }
}

/// Preprocess downloaded turn attachments while driving unified progressive voice UX
/// (`0ms + 8s` typing keepalive, optional `0.8s` Owner Webhook placeholder, and single
/// retry-state `PATCH`). Returns any posted placeholder handle for in-place settlement.
pub(crate) fn preprocess_downloaded_attachments_with_voice_ui(
    cfg: &MediaConfig,
    state_dir: &Path,
    downloaded: &[(
        AttachmentMeta,
        std::result::Result<PathBuf, AttachmentError>,
    )],
    voice_ui: Option<NativeVoiceProgressContext>,
    mut on_audio_start: impl FnMut(),
    mut on_audio_retry: impl FnMut(&str),
) -> (
    MediaPreprocessBatch,
    Option<placeholder::PostedVoicePlaceholder>,
) {
    let total_images_in_turn = downloaded
        .iter()
        .filter(|(m, r)| r.is_ok() && m.is_image())
        .count();
    let has_audio_to_transcribe =
        cfg.audio.enabled && downloaded.iter().any(|(m, r)| r.is_ok() && m.is_audio());
    let placeholder_handle = if has_audio_to_transcribe {
        on_audio_start();
        voice_ui.map(|ui| {
            let tag = format!("ch{}", ui.channel_id.get());
            placeholder::VoicePlaceholderHandle::spawn(
                &tag,
                placeholder::VoicePlaceholderSpec {
                    api: ui.api,
                    echo_store: ui.echo_store,
                    channel_id: ui.channel_id,
                    webhook: ui.webhook,
                    delay: placeholder::VOICE_PLACEHOLDER_DELAY,
                    typing_interval: crate::lane_runtime::TYPING_INTERVAL,
                    locale: ui.locale,
                },
            )
        })
    } else {
        None
    };

    let default_timeout = Duration::from_secs(cfg.audio.timeout_secs);
    let mut items = Vec::with_capacity(downloaded.len());
    let mut primary_transcript: Option<String> = None;
    let mut primary_audio: Option<AudioTranscriptResult> = None;
    let mut primary_audio_error: Option<String> = None;

    for (meta, res) in downloaded {
        let image = match res {
            Ok(path) if meta.is_image() => Some(image_meta::inspect_image_file(
                path,
                meta,
                total_images_in_turn,
            )),
            _ => None,
        };
        let audio = match res {
            Ok(path) if meta.is_audio() && cfg.audio.enabled => {
                let sem = global_media_semaphore();
                let outcome = transcribe_audio_with_runner_detailed(
                    cfg,
                    path,
                    meta,
                    global_provider_cooldowns(),
                    true,
                    |provider, bytes, retry_429_backoffs| {
                        let mut retry_cb = |reason: &str| {
                            if let Some(ref ph) = placeholder_handle {
                                ph.notify_retry(reason);
                            }
                            on_audio_retry(reason);
                        };
                        run_provider_once(
                            provider,
                            path,
                            bytes,
                            meta,
                            default_timeout,
                            cfg.audio.max_transcript_chars,
                            state_dir,
                            retry_429_backoffs,
                            Some((sem, cfg.concurrency, DEFAULT_SEMAPHORE_WAIT)),
                            Some(&mut retry_cb),
                            &resolve_provider_api_key,
                        )
                    },
                );
                match &outcome {
                    AudioPreprocessOutcome::Transcribed(t) => {
                        if primary_transcript.is_none() {
                            primary_transcript = Some(t.text.clone());
                            primary_audio = Some(t.clone());
                        }
                        let _ = super::emit(json!({
                            "media_audio_transcribed": true,
                            "provider": t.provider_kind,
                            "model": t.model,
                            "duration_secs": t.duration_secs,
                            "elapsed_ms": t.elapsed_ms,
                            "cached": t.cached,
                            "chars": t.text.chars().count(),
                            "truncated": t.truncated,
                        }));
                    }
                    AudioPreprocessOutcome::Failed { reason } => {
                        crate::daemon::telemetry::record_stt_fail_open();
                        if primary_audio_error.is_none() {
                            primary_audio_error = Some(reason.clone());
                        }
                        let _ = super::emit(json!({
                            "media_preprocess_failed": true,
                            "kind": "audio",
                            "reason": reason,
                        }));
                    }
                    AudioPreprocessOutcome::Skipped { .. } => {}
                }
                Some(outcome)
            }
            _ => None,
        };
        items.push(PreprocessedAttachment {
            meta: meta.clone(),
            download: res.clone(),
            audio,
            image,
        });
    }

    let posted_placeholder = placeholder_handle.and_then(|ph| ph.take_or_cancel());
    (
        MediaPreprocessBatch {
            items,
            primary_transcript,
            primary_audio,
            primary_audio_error,
            any_audio_attempted: has_audio_to_transcribe,
        },
        posted_placeholder,
    )
}

/// Preprocess downloaded turn attachments:
/// - Always computes zero-token pure-Rust image metadata (`WxH` + `[heavy_image]`).
/// - Optionally runs ordered audio STT providers when `cfg.audio.enabled` is true.
/// - Emits sanitized JSONL audit events (`media_audio_transcribed` / `media_preprocess_failed`).
#[cfg(test)]
pub fn preprocess_downloaded_attachments(
    cfg: &MediaConfig,
    state_dir: &Path,
    downloaded: &[(
        AttachmentMeta,
        std::result::Result<PathBuf, AttachmentError>,
    )],
    on_audio_start: impl FnMut(),
) -> MediaPreprocessBatch {
    preprocess_downloaded_attachments_with_voice_ui(
        cfg,
        state_dir,
        downloaded,
        None,
        on_audio_start,
        |_| {},
    )
    .0
}

fn collapse_and_clip(raw: &str, max_chars: usize) -> String {
    let flat = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = flat.chars();
    let taken: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{taken}…")
    } else {
        taken
    }
}

pub fn transcribing_status_text(locale: Locale) -> String {
    locale
        .pick("🎙️ Transcribing voice…", "🎙️ 正在转写语音…")
        .to_owned()
}

pub fn format_trace_transcript_preview(text: &str, locale: Locale) -> String {
    let clipped = collapse_and_clip(text, TRACE_PREVIEW_MAX_CHARS);
    match locale {
        Locale::En => format!("🎙️ {clipped}"),
        Locale::ZhCn => format!("🎙️ {clipped}"),
    }
}

pub fn format_trace_transcript_header_note(text: &str, locale: Locale) -> String {
    let clipped = collapse_and_clip(text, TRACE_PREVIEW_MAX_CHARS);
    match locale {
        Locale::En => format!("-# 🎙️ {clipped}"),
        Locale::ZhCn => format!("-# 🎙️ {clipped}"),
    }
}

pub fn format_reply_subtext_echo(text: &str, locale: Locale) -> String {
    let clipped = collapse_and_clip(text, REPLY_SUBTEXT_MAX_CHARS);
    match locale {
        Locale::En => format!("-# 🎙️ {clipped}"),
        Locale::ZhCn => format!("-# 🎙️ {clipped}"),
    }
}

fn clip_chars_with_ellipsis(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    let mut chars = trimmed.chars();
    let taken: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{taken}…")
    } else {
        taken
    }
}

fn format_blockquote(text: &str) -> String {
    text.trim()
        .lines()
        .map(|ln| format!("> {ln}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_duration_short(secs: u32) -> String {
    if secs >= 60 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{secs}s")
    }
}

fn format_echo_header(
    duration_secs: Option<u32>,
    is_steer: bool,
    total_chars: usize,
    show_total: bool,
    locale: Locale,
) -> String {
    let mut parts = vec![locale.pick("🎙️ Transcript", "🎙️ 语音转写").to_owned()];
    if let Some(d) = duration_secs.filter(|s| *s > 0) {
        parts.push(format_duration_short(d));
    }
    if is_steer {
        parts.push(locale.pick("Follow-up", "追加指令").to_owned());
    }
    if show_total {
        parts.push(match locale {
            Locale::En => format!("{total_chars} chars"),
            Locale::ZhCn => format!("共 {total_chars} 字"),
        });
    }
    format!("-# {}", parts.join(" · "))
}

pub fn format_echo_collapsed_message(
    entry: &TranscriptEchoEntry,
    token: &str,
) -> (String, Vec<serde_json::Value>) {
    let total_chars = entry.full_text.chars().count();
    let header = format_echo_header(
        entry.duration_secs,
        entry.is_steer,
        total_chars,
        true,
        entry.locale,
    );
    let preview = clip_chars_with_ellipsis(&entry.full_text, TRANSCRIPT_COLLAPSED_PREVIEW_CHARS);
    let mut content = format!("{header}\n{}", format_blockquote(&preview));
    if content.encode_utf16().count() > 1950 {
        let flat = collapse_and_clip(&entry.full_text, TRANSCRIPT_COLLAPSED_PREVIEW_CHARS);
        content = format!("{header}\n> {flat}");
        if content.encode_utf16().count() > 1950 {
            let tighter = collapse_and_clip(&entry.full_text, 200);
            content = format!("{header}\n> {tighter}");
        }
    }
    let label = match entry.locale {
        Locale::En => format!("📜 Show full transcript ({total_chars} chars)"),
        Locale::ZhCn => format!("📜 展开完整转写（共 {total_chars} 字）"),
    };
    let components = vec![json!({
        "type": 1,
        "components": [{
            "type": 2,
            "style": 2,
            "label": label,
            "custom_id": format!("bb:stt_toggle:{token}:expand")
        }]
    })];
    (content, components)
}

pub fn format_echo_expanded_message(
    entry: &TranscriptEchoEntry,
    token: &str,
) -> (String, Vec<serde_json::Value>) {
    let total_chars = entry.full_text.chars().count();
    let header = format_echo_header(
        entry.duration_secs,
        entry.is_steer,
        total_chars,
        true,
        entry.locale,
    );
    let content = format!("{header}\n{}", format_blockquote(&entry.full_text));
    let label = entry
        .locale
        .pick("📂 Collapse transcript", "📂 收起转写")
        .to_owned();
    let components = vec![json!({
        "type": 1,
        "components": [{
            "type": 2,
            "style": 2,
            "label": label,
            "custom_id": format!("bb:stt_toggle:{token}:collapse")
        }]
    })];
    (content, components)
}

pub fn split_transcript_chunks(text: &str, max_chars: usize) -> Vec<String> {
    let limit = max_chars.max(1);
    let mut remaining = text.trim();
    if remaining.is_empty() {
        return Vec::new();
    }
    let mut chunks = Vec::new();
    while !remaining.is_empty() {
        if remaining.chars().count() <= limit {
            chunks.push(remaining.to_owned());
            break;
        }
        let hard_byte = remaining
            .char_indices()
            .nth(limit)
            .map_or(remaining.len(), |(idx, _)| idx);
        let window = &remaining[..hard_byte];
        let min_break = hard_byte / 2;
        let split_at = window
            .rfind('\n')
            .filter(|i| *i >= min_break)
            .map(|i| i + 1)
            .or_else(|| {
                window
                    .rfind(['。', '！', '？', '；', '.', '!', '?', ';'])
                    .filter(|i| *i >= min_break)
                    .map(|i| {
                        let ch_len = window[i..].chars().next().map_or(1, char::len_utf8);
                        i + ch_len
                    })
            })
            .or_else(|| {
                window
                    .rfind(char::is_whitespace)
                    .filter(|i| *i >= min_break)
                    .map(|i| i + 1)
            })
            .unwrap_or(hard_byte);
        let piece = remaining[..split_at].trim();
        if !piece.is_empty() {
            chunks.push(piece.to_owned());
        }
        remaining = remaining[split_at..].trim_start();
    }
    chunks
}

/// Build `(content, components)` for an L3 silent voice transcript echo, reusing the
/// golden 500-char inline / collapsible button rule backed by `TranscriptEchoStore`.
pub(crate) fn build_transcript_echo_payload(
    echo_store: &TranscriptEchoStore,
    channel_id: u64,
    res: &AudioTranscriptResult,
    is_steer: bool,
    locale: Locale,
) -> Option<(String, Vec<serde_json::Value>)> {
    let text = res.text.trim();
    if text.is_empty() {
        return None;
    }
    let total_chars = text.chars().count();
    if total_chars <= TRANSCRIPT_INLINE_FULL_MAX_CHARS {
        let header = format_echo_header(res.duration_secs, is_steer, total_chars, false, locale);
        let inline_candidate = format!("{header}\n{}", format_blockquote(text));
        if inline_candidate.encode_utf16().count() <= 1950 {
            return Some((inline_candidate, Vec::new()));
        }
    }
    let token = echo_store.insert(
        channel_id,
        text.to_owned(),
        res.duration_secs,
        is_steer,
        locale,
    );
    let entry = TranscriptEchoEntry {
        channel_id,
        full_text: text.to_owned(),
        duration_secs: res.duration_secs,
        is_steer,
        locale,
        created_at: Instant::now(),
    };
    Some(format_echo_collapsed_message(&entry, &token))
}

/// Emit an L3 silent voice transcript echo (`flags: 4096`) under the golden
/// threshold rule (Option C):
/// - `<= 500` chars: 100% full text inline with zero buttons;
/// - `> 500` chars: 400-char preview + in-place Expand/Collapse button backed by
///   `TranscriptEchoStore` (overflowing `> 1750` chars into ephemeral `stt` pages).
/// - When `webhook_target` is `Some` (strictly Owner-authored voice messages only),
///   attempts the shared `BatonBird Voice Echo` Channel Webhook first (no reply arrow,
///   preserving `components` and `flags: 4096`) and falls back silently to Bot `reply`
///   on `403`/cooldown/failure.
#[allow(clippy::too_many_arguments)]
pub fn emit_transcript_echo_if_needed(
    api: &DiscordPreview,
    echo_store: &TranscriptEchoStore,
    channel: Id,
    reply_to: Id,
    mode: EchoTranscriptMode,
    audio: Option<&AudioTranscriptResult>,
    is_steer: bool,
    locale: Locale,
    webhook_target: Option<webhook_echo::OwnerTranscriptWebhookTarget<'_>>,
) {
    if mode != EchoTranscriptMode::ReplySubtext {
        return;
    }
    let Some(res) = audio else {
        return;
    };
    let Some((content, components)) =
        build_transcript_echo_payload(echo_store, channel.get(), res, is_steer, locale)
    else {
        return;
    };
    if let Some(target) = webhook_target {
        let profile = echo_store
            .webhook_cache()
            .get_or_fetch_owner_profile(api, target.owner_id);
        let owner_name = profile
            .as_ref()
            .map(|p| p.display_name.as_str())
            .unwrap_or_else(|| locale.pick("Owner", "主人"));
        let avatar_url = profile.as_ref().and_then(|p| p.avatar_url.as_deref());
        if let Some(creds) =
            echo_store
                .webhook_cache()
                .resolve_webhook(api, target.actor_key, target.parent_channel)
        {
            let username =
                webhook_echo::format_native_transcript_webhook_username(owner_name, locale);
            match api.send_webhook_message(
                &creds,
                channel,
                target.thread_id,
                &username,
                avatar_url,
                &content,
                crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                &components,
                &[],
            ) {
                crate::preview::WebhookSendOutcome::Sent(_) => return,
                crate::preview::WebhookSendOutcome::NotFoundOrInvalid => {
                    echo_store
                        .webhook_cache()
                        .invalidate_webhook(target.actor_key, target.parent_channel.get());
                    let _ = crate::daemon::emit(json!({
                        "transcript_webhook_fallback": true,
                        "channel": channel.get(),
                        "reason": "webhook_invalid",
                    }));
                }
                crate::preview::WebhookSendOutcome::Failed => {
                    let _ = crate::daemon::emit(json!({
                        "transcript_webhook_fallback": true,
                        "channel": channel.get(),
                        "reason": "webhook_send_failed",
                    }));
                }
            }
        }
    }
    let _ = api.send_reply_with_components(
        channel,
        reply_to,
        &content,
        crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
        false,
        &components,
    );
}

/// Settle a native Discord voice message placeholder (if posted) or emit a fresh L3 silent
/// echo / Fail-Open bilingual subtext notice. Preserves strict owner-only webhook isolation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_native_voice_echo_or_fail_open_if_needed(
    api: &DiscordPreview,
    echo_store: &TranscriptEchoStore,
    channel: Id,
    reply_to: Id,
    mode: EchoTranscriptMode,
    audio: Option<&AudioTranscriptResult>,
    audio_error: Option<&str>,
    is_steer: bool,
    locale: Locale,
    webhook_target: Option<webhook_echo::OwnerTranscriptWebhookTarget<'_>>,
    placeholder: Option<placeholder::PostedVoicePlaceholder>,
) {
    if mode != EchoTranscriptMode::ReplySubtext {
        if let Some(ph) = placeholder {
            placeholder::cleanup_placeholder(ph);
        }
        return;
    }
    if let Some(res) = audio {
        if let Some(ph) = placeholder {
            if let Some((content, components)) =
                build_transcript_echo_payload(echo_store, channel.get(), res, is_steer, locale)
            {
                match api.edit_webhook_message(
                    &ph.creds,
                    ph.message_id,
                    ph.thread_id,
                    &content,
                    &components,
                    &[],
                ) {
                    crate::preview::WebhookSendOutcome::Sent(_) => return,
                    crate::preview::WebhookSendOutcome::NotFoundOrInvalid => {
                        echo_store
                            .webhook_cache()
                            .invalidate_webhook(&ph.actor_key, ph.parent_channel.get());
                    }
                    crate::preview::WebhookSendOutcome::Failed => {
                        placeholder::cleanup_placeholder(ph);
                    }
                }
            } else {
                placeholder::cleanup_placeholder(ph);
            }
        }
        emit_transcript_echo_if_needed(
            api,
            echo_store,
            channel,
            reply_to,
            mode,
            Some(res),
            is_steer,
            locale,
            webhook_target,
        );
        return;
    }
    let Some(reason) = audio_error else {
        if let Some(ph) = placeholder {
            placeholder::cleanup_placeholder(ph);
        }
        return;
    };
    let notice = crate::i18n::stt_fail_open_echo_subtext(reason, locale);
    if let Some(ph) = placeholder {
        match api.edit_webhook_message(&ph.creds, ph.message_id, ph.thread_id, &notice, &[], &[]) {
            crate::preview::WebhookSendOutcome::Sent(_) => return,
            crate::preview::WebhookSendOutcome::NotFoundOrInvalid => {
                echo_store
                    .webhook_cache()
                    .invalidate_webhook(&ph.actor_key, ph.parent_channel.get());
            }
            crate::preview::WebhookSendOutcome::Failed => {
                placeholder::cleanup_placeholder(ph);
            }
        }
    }
    if let Some(target) = webhook_target {
        let profile = echo_store
            .webhook_cache()
            .get_or_fetch_owner_profile(api, target.owner_id);
        let owner_name = profile
            .as_ref()
            .map(|p| p.display_name.as_str())
            .unwrap_or_else(|| locale.pick("Owner", "主人"));
        let avatar_url = profile.as_ref().and_then(|p| p.avatar_url.as_deref());
        if let Some(creds) =
            echo_store
                .webhook_cache()
                .resolve_webhook(api, target.actor_key, target.parent_channel)
        {
            let username =
                webhook_echo::format_native_transcript_webhook_username(owner_name, locale);
            match api.send_webhook_message(
                &creds,
                channel,
                target.thread_id,
                &username,
                avatar_url,
                &notice,
                crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                &[],
                &[],
            ) {
                crate::preview::WebhookSendOutcome::Sent(_) => return,
                crate::preview::WebhookSendOutcome::NotFoundOrInvalid => {
                    echo_store
                        .webhook_cache()
                        .invalidate_webhook(target.actor_key, target.parent_channel.get());
                }
                crate::preview::WebhookSendOutcome::Failed => {}
            }
        }
    }
    let _ = api.send_reply_with_components(
        channel,
        reply_to,
        &notice,
        crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
        false,
        &[],
    );
}

/// Emit an L3 silent subtext echo (`flags: 4096`) when `echo_transcript == ReplySubtext`.
#[allow(dead_code)]
pub fn emit_reply_subtext_echo_if_needed(
    api: &DiscordPreview,
    channel: Id,
    reply_to: Id,
    mode: EchoTranscriptMode,
    primary_transcript: Option<&str>,
    locale: Locale,
) {
    if mode != EchoTranscriptMode::ReplySubtext {
        return;
    }
    let Some(text) = primary_transcript.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    let line = format_reply_subtext_echo(text, locale);
    let _ = api.send_reply_segment(
        channel,
        reply_to,
        &line,
        crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
        false,
        &[],
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::{GeminiTranscribeMode, MediaAudioConfig};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    fn mk_audio_meta(name: &str, size: u64, dur: Option<u32>) -> AttachmentMeta {
        AttachmentMeta {
            id: Id::new(10).unwrap(),
            filename: name.to_owned(),
            content_type: Some("audio/ogg; codecs=opus".to_owned()),
            size,
            url: "https://cdn.discordapp.com/attachments/1/2/voice-message.ogg".to_owned(),
            duration_secs: dur,
            is_voice_message: true,
        }
    }

    fn mk_cfg(enabled: bool, providers: Vec<MediaAudioProviderSpec>) -> MediaConfig {
        MediaConfig {
            concurrency: 2,
            retain_media: false,
            retain_dir: None,
            audio: MediaAudioConfig {
                enabled,
                echo_transcript: EchoTranscriptMode::Trace,
                max_bytes: 1024,
                max_duration_secs: 60,
                timeout_secs: 10,
                max_transcript_chars: 12,
                providers,
            },
            image_guard: crate::daemon_config::MediaImageGuardConfig::default(),
        }
    }

    #[test]
    fn base64_encode_matches_rfc4648_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foob"), "Zm9vYg==");
        assert_eq!(base64_encode(b"fooba"), "Zm9vYmE=");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        for sample in [
            &b""[..],
            b"f",
            b"fo",
            b"foo",
            b"foob",
            b"fooba",
            b"foobar",
            &[0u8, 1, 2, 254, 255][..],
        ] {
            let enc = base64_encode(sample);
            assert_eq!(base64_decode(&enc).as_deref(), Some(sample));
        }
        assert!(base64_decode("abc").is_none());
        assert!(base64_decode("Zm=v").is_none());
        assert!(base64_decode("****").is_none());
    }

    #[test]
    fn semaphore_bounds_concurrency_and_queues_cleanly() {
        let sem = Arc::new(MediaSemaphore::new());
        let active = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..5 {
            let s = Arc::clone(&sem);
            let a = Arc::clone(&active);
            let m = Arc::clone(&max_seen);
            handles.push(std::thread::spawn(move || {
                let _guard = s.acquire(2, Duration::from_secs(5)).unwrap();
                let cur = a.fetch_add(1, Ordering::SeqCst) + 1;
                m.fetch_max(cur, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(30));
                a.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert!(max_seen.load(Ordering::SeqCst) <= 2);
    }

    #[test]
    fn audio_fallback_cache_limits_and_fail_open_work() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-media-mod-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let audio = dir.join("voice.ogg");
        fs::write(&audio, b"OggS123456").unwrap();

        let p1 = MediaAudioProviderSpec::GeminiInteractions {
            base_url: "https://generativelanguage.googleapis.com".to_owned(),
            model: "gemini-3.5-transcribe".to_owned(),
            api_key_secret: None,
            api_key_env: Some("TEST_KEY".to_owned()),
            mode: GeminiTranscribeMode::Smart,
            language_codes: vec![],
            custom_vocabulary: vec![],
            diarization: false,
            word_timestamps: false,
            timeout_secs: None,
        };
        let p2 = MediaAudioProviderSpec::OpenaiCompatible {
            base_url: "https://api.openai.com/v1".to_owned(),
            model: "gpt-4o-transcribe".to_owned(),
            api_key_secret: None,
            api_key_env: Some("TEST_OAI".to_owned()),
            language: None,
            prompt: None,
            timeout_secs: None,
        };
        let cfg = mk_cfg(true, vec![p1.clone(), p2.clone()]);
        let sem = MediaSemaphore::new();

        // Limits skip before calling any provider.
        let mut called = 0usize;
        let skip_bytes = transcribe_audio_with_runner(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 2048, Some(10)),
            &sem,
            Duration::from_secs(1),
            |_, _| {
                called += 1;
                Ok(("x".to_owned(), "g", "m".to_owned()))
            },
        );
        assert!(matches!(skip_bytes, AudioPreprocessOutcome::Skipped { .. }));
        let skip_dur = transcribe_audio_with_runner(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(90)),
            &sem,
            Duration::from_secs(1),
            |_, _| {
                called += 1;
                Ok(("x".to_owned(), "g", "m".to_owned()))
            },
        );
        assert!(matches!(skip_dur, AudioPreprocessOutcome::Skipped { .. }));
        assert_eq!(called, 0);

        // Provider 1 fails -> Provider 2 succeeds + truncates + writes sidecar cache.
        let mut attempts = 0usize;
        let ok = transcribe_audio_with_runner(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(12)),
            &sem,
            Duration::from_secs(1),
            |p, _| {
                attempts += 1;
                match p {
                    MediaAudioProviderSpec::GeminiInteractions { .. } => Err("http_429".to_owned()),
                    MediaAudioProviderSpec::OpenaiCompatible { .. } => Ok((
                        "hello\x07world-truncated".to_owned(),
                        "openai_compatible",
                        "gpt-4o-transcribe".to_owned(),
                    )),
                    MediaAudioProviderSpec::Cli { .. } => unreachable!(),
                }
            },
        );
        assert_eq!(attempts, 2);
        match ok {
            AudioPreprocessOutcome::Transcribed(t) => {
                assert_eq!(t.provider_kind, "openai_compatible");
                assert_eq!(t.text, "hello world-");
                assert!(t.truncated);
                assert!(!t.cached);
            }
            other => panic!("unexpected {other:?}"),
        }

        // Second call hits `.transcript.json` cache with 0 provider calls.
        let mut cached_calls = 0usize;
        let hit = transcribe_audio_with_runner(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(12)),
            &sem,
            Duration::from_secs(1),
            |_, _| {
                cached_calls += 1;
                Err("should_not_run".to_owned())
            },
        );
        assert_eq!(cached_calls, 0);
        assert!(matches!(
            hit,
            AudioPreprocessOutcome::Transcribed(ref t) if t.cached && t.text == "hello world-"
        ));

        // All providers fail on an uncached file -> fail-open Failed.
        let audio2 = dir.join("voice2.ogg");
        fs::write(&audio2, b"OggS99").unwrap();
        let failed = transcribe_audio_with_runner(
            &cfg,
            &audio2,
            &mk_audio_meta("voice2.ogg", 6, Some(5)),
            &sem,
            Duration::from_secs(1),
            |_, _| Err("network_error".to_owned()),
        );
        assert_eq!(
            failed,
            AudioPreprocessOutcome::Failed {
                reason: "network_error".to_owned()
            }
        );

        assert!(!is_loopback_http_url("https://api.openai.com/v1"));
        assert!(!is_loopback_http_url("http://example.com/v1"));
        assert!(is_loopback_http_url("http://127.0.0.1:8080/v1"));
        assert!(is_loopback_http_url("http://localhost:11434/v1"));
        assert!(is_loopback_http_url("http://[::1]:9000/v1"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn option_c_transcript_echo_inline_toggle_chunks_and_store_isolation() {
        use std::io::Read;
        let store = TranscriptEchoStore::new();
        let posts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        struct PostCapMw(Arc<Mutex<Vec<String>>>);
        impl ureq::middleware::Middleware for PostCapMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let method = req.method().to_string();
                let path = req.uri().path().to_owned();
                if method == "POST" {
                    let mut buf = Vec::new();
                    let _ = req.into_body().into_reader().read_to_end(&mut buf);
                    self.0
                        .lock()
                        .unwrap()
                        .push(format!("{method} {path} {}", String::from_utf8_lossy(&buf)));
                }
                let body = if method == "GET" {
                    json!({"id":"40","bot":true}).to_string()
                } else {
                    json!({"id":"900001","bot":true}).to_string()
                };
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(body.into_bytes()))?)
            }
        }
        let api = DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(PostCapMw(Arc::clone(&posts))),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap();
        let ch = Id::new(100).unwrap();
        let msg = Id::new(200).unwrap();

        // <= 500 chars: full inline silent reply, zero components.
        let short_res = AudioTranscriptResult {
            text: "短".repeat(500),
            provider_kind: "gemini_interactions".to_owned(),
            model: "gemini-3.5-transcribe".to_owned(),
            duration_secs: Some(25),
            elapsed_ms: 100,
            cached: false,
            truncated: false,
        };
        emit_transcript_echo_if_needed(
            &api,
            &store,
            ch,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&short_res),
            false,
            Locale::ZhCn,
            None,
        );
        let p0 = posts.lock().unwrap()[0].clone();
        assert!(p0.contains(&short_res.text));
        assert!(p0.contains("\"flags\":4096"));
        assert!(!p0.contains("bb:stt_toggle:"));

        // > 500 chars: collapsed preview + expand button + Steer label.
        let long_res = AudioTranscriptResult {
            text: "长".repeat(620),
            provider_kind: "gemini_interactions".to_owned(),
            model: "gemini-3.5-transcribe".to_owned(),
            duration_secs: Some(75),
            elapsed_ms: 200,
            cached: false,
            truncated: false,
        };
        emit_transcript_echo_if_needed(
            &api,
            &store,
            ch,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&long_res),
            true,
            Locale::ZhCn,
            None,
        );
        let p1 = posts.lock().unwrap()[1].clone();
        assert!(p1.contains("追加指令"));
        assert!(p1.contains("1m15s"));
        assert!(p1.contains("共 620 字"));
        assert!(p1.contains("bb:stt_toggle:t1:expand"));
        assert!(store.get_for_channel("t1", 100).is_some());
        assert!(store.get_for_channel("t1", 999).is_none());

        // Pathological many-newline <= 500 chars still respects UTF-16 budget safely.
        let nl_res = AudioTranscriptResult {
            text: "a\n".repeat(490),
            provider_kind: "gemini_interactions".to_owned(),
            model: "gemini-3.5-transcribe".to_owned(),
            duration_secs: Some(10),
            elapsed_ms: 50,
            cached: false,
            truncated: false,
        };
        emit_transcript_echo_if_needed(
            &api,
            &store,
            ch,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&nl_res),
            false,
            Locale::En,
            None,
        );
        assert_eq!(posts.lock().unwrap().len(), 3);

        let chunks = split_transcript_chunks(
            &format!("{}\n\n{}", "甲".repeat(800), "乙".repeat(800)),
            1400,
        );
        assert_eq!(chunks.len(), 2);
        assert!(chunks.iter().all(|c| c.chars().count() <= 1400));
    }

    #[test]
    fn native_transcript_webhook_echo_owner_only_shared_cache_thread_fallbacks_and_loop_guard() {
        use std::io::Read;
        struct WhRec {
            method: String,
            path: String,
            has_auth: bool,
            body: String,
        }
        struct NativeWhMw {
            calls: Arc<Mutex<Vec<WhRec>>>,
            list_status: Arc<Mutex<u16>>,
            exec_status: Arc<Mutex<u16>>,
        }
        impl ureq::middleware::Middleware for NativeWhMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody<'_>>,
                _: ureq::middleware::MiddlewareNext<'_>,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path_q = req
                    .uri()
                    .path_and_query()
                    .map(|p| p.as_str().to_owned())
                    .unwrap_or_else(|| req.uri().path().to_owned());
                let has_auth = req.headers().contains_key("authorization");
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                let body = String::from_utf8_lossy(&buf).into_owned();
                self.calls.lock().unwrap().push(WhRec {
                    method: method.clone(),
                    path: path_q.clone(),
                    has_auth,
                    body,
                });
                if path_q == "/api/v10/users/@me" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(r#"{"id":"10","bot":true}"#))?);
                }
                if method == "GET" && path_q == "/api/v10/users/1" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(
                            r#"{"id":"1","username":"owner","global_name":"OwnerDisplay","avatar":"avhash99"}"#,
                        ))?);
                }
                if path_q.ends_with("/webhooks") {
                    let st = *self.list_status.lock().unwrap();
                    if st == 403 {
                        return Ok(ureq::http::Response::builder()
                            .status(403)
                            .body(ureq::Body::builder().data(r#"{"code":50013}"#))?);
                    }
                    if method == "GET" {
                        return Ok(ureq::http::Response::builder()
                            .status(200)
                            .body(ureq::Body::builder().data("[]"))?);
                    }
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(r#"{"id":"8001","token":"native-wh-tok-1"}"#),
                    )?);
                }
                if path_q.starts_with("/api/v10/webhooks/8001/") {
                    let st = *self.exec_status.lock().unwrap();
                    if st != 200 {
                        return Ok(ureq::http::Response::builder()
                            .status(st)
                            .body(ureq::Body::builder().data("{}"))?);
                    }
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(r#"{"id":"999999"}"#))?);
                }
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"888888"}"#))?)
            }
        }

        let calls = Arc::new(Mutex::new(Vec::<WhRec>::new()));
        let list_status = Arc::new(Mutex::new(200u16));
        let exec_status = Arc::new(Mutex::new(200u16));
        let api = DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(NativeWhMw {
                calls: Arc::clone(&calls),
                list_status: Arc::clone(&list_status),
                exec_status: Arc::clone(&exec_status),
            }),
            Id::new(10).unwrap(),
            |_| false,
        )
        .unwrap();
        let store = TranscriptEchoStore::new();
        let owner = Id::new(1).unwrap();
        let other = Id::new(77).unwrap();
        let ch = Id::new(200).unwrap();
        let msg = Id::new(500).unwrap();

        // 0. Strict owner-only origin gate.
        assert!(webhook_echo::is_owner_inbound_origin(
            &crate::lane_runtime::InboundOrigin::SoloOwner,
            owner
        ));
        assert!(webhook_echo::is_owner_inbound_origin(
            &crate::lane_runtime::InboundOrigin::CollabOwner,
            owner
        ));
        assert!(webhook_echo::is_owner_inbound_origin(
            &crate::lane_runtime::InboundOrigin::SharedHuman {
                sender_id: owner,
                require_mention: true,
            },
            owner
        ));
        assert!(!webhook_echo::is_owner_inbound_origin(
            &crate::lane_runtime::InboundOrigin::SharedHuman {
                sender_id: other,
                require_mention: true,
            },
            owner
        ));
        assert!(!webhook_echo::is_owner_inbound_origin(
            &crate::lane_runtime::InboundOrigin::SoloDelegate { sender_id: other },
            owner
        ));
        assert!(!webhook_echo::is_owner_inbound_origin(
            &crate::lane_runtime::InboundOrigin::CollabPeer {
                actor_key: "peer".to_owned(),
                bot_id: Id::new(20).unwrap(),
                is_notify: false,
            },
            owner
        ));

        let long_tr = AudioTranscriptResult {
            text: "语".repeat(580),
            provider_kind: "gemini_interactions".to_owned(),
            model: "gemini-3.5-transcribe".to_owned(),
            duration_secs: Some(33),
            elapsed_ms: 100,
            cached: false,
            truncated: false,
        };
        let short_tr = AudioTranscriptResult {
            text: "你好世界".to_owned(),
            provider_kind: "gemini_interactions".to_owned(),
            model: "gemini-3.5-transcribe".to_owned(),
            duration_secs: Some(4),
            elapsed_ms: 80,
            cached: false,
            truncated: false,
        };

        // 1. Owner solo channel (> 500 chars) uses webhook with `with_components=true`,
        //    no Bot Authorization header, L3 flags, disabled mentions, and expand button.
        let solo_target = webhook_echo::OwnerTranscriptWebhookTarget {
            actor_key: "builder",
            owner_id: owner,
            parent_channel: ch,
            thread_id: None,
        };
        emit_transcript_echo_if_needed(
            &api,
            &store,
            ch,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&long_tr),
            false,
            Locale::ZhCn,
            Some(solo_target),
        );
        {
            let rec = calls.lock().unwrap();
            assert!(
                rec.iter()
                    .any(|r| r.method == "GET" && r.path == "/api/v10/users/1")
            );
            assert!(
                rec.iter()
                    .any(|r| r.method == "GET" && r.path == "/api/v10/channels/200/webhooks")
            );
            assert!(
                rec.iter()
                    .any(|r| r.method == "POST" && r.path == "/api/v10/channels/200/webhooks")
            );
            let exec = rec
                .iter()
                .find(|r| r.path.starts_with("/api/v10/webhooks/8001/"))
                .expect("native transcript sent via webhook");
            assert!(!exec.has_auth);
            assert!(exec.path.contains("wait=true"));
            assert!(exec.path.contains("with_components=true"));
            assert!(exec.body.contains("OwnerDisplay · 语音转写"));
            assert!(
                exec.body
                    .contains("https://cdn.discordapp.com/avatars/1/avhash99.png")
            );
            assert!(exec.body.contains("\"flags\":4096"));
            assert!(exec.body.contains("\"parse\":[]"));
            assert!(exec.body.contains("bb:stt_toggle:"));
            assert!(
                !rec.iter()
                    .any(|r| r.path == "/api/v10/channels/200/messages")
            );
        }

        // 2. Shared cache: External Voice Ingress immediately reuses the warmed webhook
        //    on the same channel with ZERO extra `/users` or `/webhooks` calls.
        calls.lock().unwrap().clear();
        let _ = crate::daemon::ingress::dispatch::send_echo_message(
            &api,
            &store,
            "builder",
            owner,
            ch,
            None,
            ch,
            "快捷语音",
            Some(&short_tr),
            true,
            false,
            None,
            Locale::ZhCn,
        )
        .unwrap();
        {
            let rec = calls.lock().unwrap();
            assert!(
                !rec.iter()
                    .any(|r| r.path == "/api/v10/users/1" || r.path.ends_with("/webhooks"))
            );
            assert!(
                rec.iter()
                    .any(|r| r.path.starts_with("/api/v10/webhooks/8001/")
                        && r.body.contains("OwnerDisplay · 快捷语音"))
            );
        }

        // 3. Owner Clone Thread resolves webhook on `parent_channel` and sends `?thread_id=`.
        calls.lock().unwrap().clear();
        let tid = Id::new(9100).unwrap();
        let thread_target = webhook_echo::OwnerTranscriptWebhookTarget {
            actor_key: "coordinator",
            owner_id: owner,
            parent_channel: Id::new(100).unwrap(),
            thread_id: Some(tid),
        };
        emit_transcript_echo_if_needed(
            &api,
            &store,
            tid,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&short_tr),
            false,
            Locale::En,
            Some(thread_target),
        );
        {
            let rec = calls.lock().unwrap();
            assert!(
                rec.iter()
                    .any(|r| r.method == "GET" && r.path == "/api/v10/channels/100/webhooks")
            );
            let exec = rec
                .iter()
                .find(|r| r.path.starts_with("/api/v10/webhooks/8001/"))
                .expect("thread transcript sent via webhook");
            assert!(exec.path.contains("thread_id=9100"));
            assert!(exec.body.contains("OwnerDisplay · Voice Transcript"));
        }

        // 4. Non-owner sender (`webhook_target = None`) NEVER touches `/users` or `/webhooks`
        //    and stays strictly on Bot `reply` with `message_reference`.
        calls.lock().unwrap().clear();
        emit_transcript_echo_if_needed(
            &api,
            &store,
            ch,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&short_tr),
            false,
            Locale::ZhCn,
            None,
        );
        {
            let rec = calls.lock().unwrap();
            assert!(
                !rec.iter()
                    .any(|r| r.path == "/api/v10/users/1" || r.path.contains("/webhooks"))
            );
            let bot_reply = rec
                .iter()
                .find(|r| r.path == "/api/v10/channels/200/messages")
                .expect("non-owner stays on bot reply");
            assert!(bot_reply.body.contains("\"message_reference\""));
        }

        // 5. 404 stale webhook invalidates cache and falls back cleanly to Bot `reply`.
        calls.lock().unwrap().clear();
        *exec_status.lock().unwrap() = 404;
        emit_transcript_echo_if_needed(
            &api,
            &store,
            ch,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&short_tr),
            false,
            Locale::ZhCn,
            Some(solo_target),
        );
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.path == "/api/v10/channels/200/messages"
                    && r.body.contains("\"message_reference\""))
        );

        // 6. 403 Missing `Manage Webhooks` caches 15m cooldown and falls back to Bot `reply`.
        calls.lock().unwrap().clear();
        *list_status.lock().unwrap() = 403;
        let ch_403 = Id::new(300).unwrap();
        let target_403 = webhook_echo::OwnerTranscriptWebhookTarget {
            actor_key: "builder",
            owner_id: owner,
            parent_channel: ch_403,
            thread_id: None,
        };
        emit_transcript_echo_if_needed(
            &api,
            &store,
            ch_403,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&short_tr),
            false,
            Locale::ZhCn,
            Some(target_403),
        );
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.path == "/api/v10/channels/300/webhooks")
        );
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.path == "/api/v10/channels/300/messages")
        );

        calls.lock().unwrap().clear();
        emit_transcript_echo_if_needed(
            &api,
            &store,
            ch_403,
            msg,
            EchoTranscriptMode::ReplySubtext,
            Some(&short_tr),
            false,
            Locale::ZhCn,
            Some(target_403),
        );
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.path.ends_with("/webhooks"))
        );
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.path == "/api/v10/channels/300/messages")
        );

        // 7. Loop prevention: webhook-authored transcript frames are ignored by all inbound filters.
        let wh_frame = json!({
            "t": "MESSAGE_CREATE",
            "d": {
                "id": "9999999999",
                "guild_id": "3",
                "channel_id": "200",
                "webhook_id": "8001",
                "author": {"id": "8001", "bot": true, "username": "OwnerDisplay · 语音转写"},
                "content": "> 你好世界",
                "attachments": [],
                "mentions": [],
                "edited_timestamp": null
            }
        });
        assert!(
            crate::lane_runtime::select_solo_or_delegate_inbound(
                &wh_frame,
                Id::new(3).unwrap(),
                ch,
                owner,
                Id::new(10).unwrap(),
                &std::collections::BTreeSet::new(),
                0,
            )
            .is_none()
        );
        assert!(
            crate::lane_runtime::select_shared_inbound(
                &wh_frame,
                Id::new(3).unwrap(),
                ch,
                Id::new(10).unwrap(),
                &[owner],
                true,
                0,
            )
            .is_none()
        );
    }

    #[test]
    fn stt_retry_ladder_retry_after_cap_and_last_error_preservation() {
        assert_eq!(
            STT_RETRY_BACKOFFS,
            &[
                Duration::from_millis(1000),
                Duration::from_millis(2500),
                Duration::from_millis(5000),
            ]
        );
        assert_eq!(parse_retry_after_seconds(None), None);
        assert_eq!(parse_retry_after_seconds(Some("")), None);
        assert_eq!(parse_retry_after_seconds(Some("0")), None);
        assert_eq!(parse_retry_after_seconds(Some("-3")), None);
        assert_eq!(
            parse_retry_after_seconds(Some("Wed, 21 Oct 2015 07:28:00 GMT")),
            None
        );
        assert_eq!(
            parse_retry_after_seconds(Some(" 3 ")),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            parse_retry_after_seconds(Some("120")),
            Some(Duration::from_secs(120))
        );
        assert_eq!(
            parse_retry_after_seconds(Some("18580")),
            Some(Duration::from_secs(18580))
        );

        // 4-attempt recovery: 429 -> 429 -> 429 -> 200 succeeds on attempt 4.
        let fast = [
            Duration::from_millis(2),
            Duration::from_millis(4),
            Duration::from_millis(6),
        ];
        let mut n = 0usize;
        let ok = retry_stt_with_deadline("test", Duration::from_secs(5), &fast, |_| {
            n += 1;
            if n < 4 {
                Err(SttAttemptError::new("http_429"))
            } else {
                Ok("ok-4th".to_owned())
            }
        })
        .unwrap();
        assert_eq!(ok, "ok-4th");
        assert_eq!(n, 4);

        // All 4 attempts return http_429 -> preserves exact "http_429".
        let mut n = 0usize;
        let err = retry_stt_with_deadline("test", Duration::from_secs(5), &fast, |_| {
            n += 1;
            Err(SttAttemptError::new("http_429"))
        })
        .unwrap_err();
        assert_eq!(err, "http_429");
        assert_eq!(n, 4);

        // Deadline expiring right after http_429 sleep must preserve "http_429", not "network_error".
        let mut n = 0usize;
        let err_dl = retry_stt_with_deadline(
            "test",
            Duration::from_millis(40),
            &[Duration::from_millis(15), Duration::from_millis(15)],
            |_| {
                n += 1;
                if n == 1 {
                    std::thread::sleep(Duration::from_millis(28));
                }
                Err(SttAttemptError::new("http_429"))
            },
        )
        .unwrap_err();
        assert_eq!(err_dl, "http_429");

        // Retry-After is respected up to max_retry_after cap without exceeding deadline.
        let started = Instant::now();
        let mut n = 0usize;
        let ok_cap = retry_stt_with_deadline_and_cap(
            "test",
            Duration::from_secs(2),
            &[Duration::from_millis(2)],
            Duration::from_millis(35),
            |_| {
                n += 1;
                if n == 1 {
                    Err(SttAttemptError::with_retry_after(
                        "http_429",
                        Some(Duration::from_secs(30)),
                    ))
                } else {
                    Ok("capped".to_owned())
                }
            },
        )
        .unwrap();
        assert_eq!(ok_cap, "capped");
        assert_eq!(n, 2);
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(30), "elapsed={elapsed:?}");
        assert!(elapsed < Duration::from_millis(500), "elapsed={elapsed:?}");
    }

    #[test]
    fn stt_retry_releases_media_semaphore_slot_during_backoff_sleep() {
        use std::sync::{Arc, atomic::AtomicBool};
        let sem = Arc::new(MediaSemaphore::new());
        let entered_sleep = Arc::new(AtomicBool::new(false));
        let waiter_acquired = Arc::new(AtomicBool::new(false));
        let sem_bg = Arc::clone(&sem);
        let sleep_flag = Arc::clone(&entered_sleep);
        let waiter_flag = Arc::clone(&waiter_acquired);

        let handle = std::thread::spawn(move || {
            let mut n = 0usize;
            retry_stt_with_deadline_and_sem(
                "test",
                Duration::from_secs(2),
                &[Duration::from_millis(120)],
                None,
                MAX_STT_RETRY_AFTER,
                Some((&sem_bg, 1, Duration::from_secs(1))),
                |_| {
                    n += 1;
                    if n == 1 {
                        sleep_flag.store(true, std::sync::atomic::Ordering::Release);
                        Err(SttAttemptError::new("http_429"))
                    } else {
                        Ok("recovered".to_owned())
                    }
                },
            )
            .unwrap()
        });

        let wait_dl = Instant::now() + Duration::from_secs(1);
        while !entered_sleep.load(std::sync::atomic::Ordering::Acquire) && Instant::now() < wait_dl
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(20));
        if let Some(_g) = sem.acquire(1, Duration::from_millis(40)) {
            waiter_flag.store(true, std::sync::atomic::Ordering::Release);
        }
        assert!(
            waiter_acquired.load(std::sync::atomic::Ordering::Acquire),
            "semaphore slot must be free during retry backoff sleep"
        );
        assert_eq!(handle.join().unwrap(), "recovered");
    }

    #[test]
    fn stt_multi_provider_429_fast_failover_and_cooldown_reordering() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-stt-cooldn-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::create_dir_all(&dir);
        let audio = dir.join("voice.ogg");
        fs::write(&audio, b"OggS123456").unwrap();

        let mut cfg = MediaConfig::default();
        cfg.audio.enabled = true;
        cfg.audio.providers = vec![
            MediaAudioProviderSpec::GeminiInteractions {
                base_url: "https://example.invalid".to_owned(),
                model: "gemini-primary".to_owned(),
                api_key_secret: None,
                api_key_env: Some("DUMMY_G".to_owned()),
                mode: crate::daemon_config::GeminiTranscribeMode::default(),
                language_codes: Vec::new(),
                custom_vocabulary: Vec::new(),
                diarization: false,
                word_timestamps: false,
                timeout_secs: None,
            },
            MediaAudioProviderSpec::OpenaiCompatible {
                base_url: "https://backup.invalid".to_owned(),
                model: "backup-stt".to_owned(),
                api_key_secret: None,
                api_key_env: Some("DUMMY_O".to_owned()),
                language: None,
                prompt: None,
                timeout_secs: None,
            },
        ];

        let cooldowns = ProviderCooldownMap::new();
        let mut seen_order = Vec::new();
        let mut saw_fast_429_cap = false;
        let out1 = transcribe_audio_with_runner_detailed(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(5)),
            &cooldowns,
            false,
            |p, _, retry_429| {
                seen_order.push(provider_short_label(p));
                match p {
                    MediaAudioProviderSpec::GeminiInteractions { .. } => {
                        saw_fast_429_cap = retry_429 == Some(STT_MULTI_PROVIDER_429_BACKOFFS);
                        Err("http_429".to_owned())
                    }
                    MediaAudioProviderSpec::OpenaiCompatible { .. } => {
                        assert!(retry_429.is_none());
                        Ok((
                            "backup ok".to_owned(),
                            "openai_compatible",
                            "backup-stt".to_owned(),
                        ))
                    }
                    MediaAudioProviderSpec::Cli { .. } => unreachable!(),
                }
            },
        );
        assert!(matches!(out1, AudioPreprocessOutcome::Transcribed(_)));
        assert!(saw_fast_429_cap);
        assert_eq!(seen_order, vec!["gemini_interactions", "openai_compatible"]);

        // On next call within cooldown window, backup is tried FIRST and primary is demoted.
        let mut order2 = Vec::new();
        let out2 = transcribe_audio_with_runner_detailed(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(5)),
            &cooldowns,
            false,
            |p, _, _| {
                order2.push(provider_short_label(p));
                Ok((
                    "from backup".to_owned(),
                    "openai_compatible",
                    "backup-stt".to_owned(),
                ))
            },
        );
        assert!(matches!(out2, AudioPreprocessOutcome::Transcribed(_)));
        assert_eq!(order2, vec!["openai_compatible"]);

        // Verify single-provider keeps full retry schedule (4 attempts on persistent 429).
        let mut single_attempts = 0usize;
        let err = retry_stt_with_deadline_and_sem(
            "gemini_interactions",
            Duration::from_secs(2),
            &[
                Duration::from_millis(1),
                Duration::from_millis(1),
                Duration::from_millis(1),
            ],
            None,
            MAX_STT_RETRY_AFTER,
            None,
            |_| {
                single_attempts += 1;
                Err(SttAttemptError::new("http_429"))
            },
        )
        .unwrap_err();
        assert_eq!(err, "http_429");
        assert_eq!(single_attempts, 4);

        // And multi-provider cap stops after 2 attempts (initial + 1 short retry) on http_429.
        let mut multi_attempts = 0usize;
        let err_m = retry_stt_with_deadline_and_sem(
            "gemini_interactions",
            Duration::from_secs(2),
            &[
                Duration::from_millis(1),
                Duration::from_millis(1),
                Duration::from_millis(1),
            ],
            Some(&[Duration::from_millis(1)]),
            MAX_STT_RETRY_AFTER,
            None,
            |_| {
                multi_attempts += 1;
                Err(SttAttemptError::new("http_429"))
            },
        )
        .unwrap_err();
        assert_eq!(err_m, "http_429");
        assert_eq!(multi_attempts, 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stt_daily_quota_breaker_retry_budget_and_red_counters() {
        let before = crate::daemon::telemetry::runtime_counters_snapshot();
        // 1. Daily quota circuit breaker (Retry-After > 60s) fails immediately with 0 retries.
        let mut attempts = 0usize;
        let mut retry_hooks = 0usize;
        let mut cb = |_: &str| retry_hooks += 1;
        let err = retry_stt_with_budget_and_hooks(
            "gemini_interactions",
            Duration::from_secs(30),
            STT_RETRY_BACKOFFS,
            None,
            MAX_STT_RETRY_AFTER,
            MAX_STT_RETRY_BUDGET,
            None,
            Some(&mut cb),
            |_| {
                attempts += 1;
                Err(SttAttemptError::with_retry_after(
                    "http_429",
                    Some(Duration::from_secs(18580)),
                ))
            },
        )
        .unwrap_err();
        assert_eq!(err, "http_429_quota:18580");
        assert_eq!(attempts, 1);
        assert_eq!(retry_hooks, 0);

        // 2. Cumulative sleep budget stops repeated 8s Retry-After after 1 full sleep (2 attempts).
        let mut budget_attempts = 0usize;
        let mut budget_hooks = 0usize;
        let mut bcb = |_: &str| budget_hooks += 1;
        let budget_err = retry_stt_with_budget_and_hooks(
            "gemini_interactions",
            Duration::from_secs(30),
            &[
                Duration::from_millis(2),
                Duration::from_millis(2),
                Duration::from_millis(2),
            ],
            None,
            Duration::from_millis(40),
            Duration::from_millis(60),
            None,
            Some(&mut bcb),
            |_| {
                budget_attempts += 1;
                Err(SttAttemptError::with_retry_after(
                    "http_429",
                    Some(Duration::from_millis(40)),
                ))
            },
        )
        .unwrap_err();
        assert_eq!(budget_err, "http_429");
        assert_eq!(budget_attempts, 2);
        assert_eq!(budget_hooks, 1);

        // 3. Single-provider quota cooldown skips HTTP calls for up to 1h and auto-reprobes after.
        let dir = std::env::temp_dir().join(format!(
            "batonbird-stt-quota-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::create_dir_all(&dir);
        let audio = dir.join("voice.ogg");
        fs::write(&audio, b"OggS123456").unwrap();

        let mut cfg = MediaConfig::default();
        cfg.audio.enabled = true;
        cfg.audio.providers = vec![MediaAudioProviderSpec::GeminiInteractions {
            base_url: "https://quota.invalid".to_owned(),
            model: "gemini-quota".to_owned(),
            api_key_secret: None,
            api_key_env: Some("DUMMY_Q".to_owned()),
            mode: crate::daemon_config::GeminiTranscribeMode::default(),
            language_codes: Vec::new(),
            custom_vocabulary: Vec::new(),
            diarization: false,
            word_timestamps: false,
            timeout_secs: None,
        }];
        let cooldowns = ProviderCooldownMap::new();
        let mut hits = 0usize;
        let out1 = transcribe_audio_with_runner_detailed(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(5)),
            &cooldowns,
            false,
            |_, _, _| {
                hits += 1;
                Err("http_429_quota:18580".to_owned())
            },
        );
        assert!(matches!(
            out1,
            AudioPreprocessOutcome::Failed { ref reason } if reason == "http_429_quota:18580"
        ));
        assert_eq!(hits, 1);

        let out2 = transcribe_audio_with_runner_detailed(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(5)),
            &cooldowns,
            false,
            |_, _, _| {
                hits += 1;
                Ok((
                    "unexpected".to_owned(),
                    "gemini_interactions",
                    "m".to_owned(),
                ))
            },
        );
        assert!(matches!(
            out2,
            AudioPreprocessOutcome::Failed { ref reason }
                if crate::i18n::parse_stt_quota_reset_secs(reason).is_some_and(|s| s > 18000)
        ));
        assert_eq!(hits, 1, "provider in quota cooldown must not be called");

        // Cooldown is capped at MAX_STT_QUOTA_COOLDOWN (1h) for automatic re-probe.
        let pkey = provider_cooldown_key(&cfg.audio.providers[0]);
        let after_1h = Instant::now() + MAX_STT_QUOTA_COOLDOWN + Duration::from_secs(1);
        assert_eq!(
            cooldowns.hard_skip_reset_remaining_secs(&pkey, after_1h),
            None
        );
        cooldowns.clear(&pkey);
        let out3 = transcribe_audio_with_runner_detailed(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(5)),
            &cooldowns,
            false,
            |_, _, _| {
                hits += 1;
                Ok(("ok!".to_owned(), "gemini_interactions", "m".to_owned()))
            },
        );
        assert!(matches!(out3, AudioPreprocessOutcome::Transcribed(_)));
        assert_eq!(hits, 2);

        // Native preprocess_downloaded_attachments records stt_fail_open on Failed.
        let mut fail_cfg = MediaConfig::default();
        fail_cfg.audio.enabled = true;
        fail_cfg.audio.providers = Vec::new();
        let batch = preprocess_downloaded_attachments(
            &fail_cfg,
            &dir,
            &[(mk_audio_meta("voice.ogg", 10, Some(5)), Ok(audio.clone()))],
            || {},
        );
        assert_eq!(batch.primary_audio_error.as_deref(), Some("no_providers"));

        let after = crate::daemon::telemetry::runtime_counters_snapshot();
        assert!(after["stt_ok"].as_u64().unwrap() > before["stt_ok"].as_u64().unwrap());
        assert!(after["stt_429"].as_u64().unwrap() > before["stt_429"].as_u64().unwrap());
        assert!(after["stt_retries"].as_u64().unwrap() > before["stt_retries"].as_u64().unwrap());
        assert!(
            after["stt_fail_open"].as_u64().unwrap() > before["stt_fail_open"].as_u64().unwrap()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn native_voice_fail_open_patches_placeholder_and_isolates_non_owner() {
        use std::io::Read;
        #[derive(Clone, Debug)]
        struct Rec {
            method: String,
            path: String,
            body: String,
        }
        struct Mw {
            calls: Arc<Mutex<Vec<Rec>>>,
        }
        impl ureq::middleware::Middleware for Mw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody<'_>>,
                _next: ureq::middleware::MiddlewareNext<'_>,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req
                    .uri()
                    .path_and_query()
                    .map(|p| p.as_str().to_owned())
                    .unwrap_or_else(|| req.uri().path().to_owned());
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                self.calls.lock().unwrap().push(Rec {
                    method: method.clone(),
                    path: path.clone(),
                    body: String::from_utf8_lossy(&buf).into_owned(),
                });
                if path == "/api/v10/users/@me" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(r#"{"id":"10","bot":true}"#))?);
                }
                if method == "GET" && path == "/api/v10/users/1" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(
                            r#"{"id":"1","username":"owner","global_name":"Owner","avatar":null}"#,
                        ),
                    )?);
                }
                if path.ends_with("/webhooks") {
                    if method == "GET" {
                        return Ok(ureq::http::Response::builder()
                            .status(200)
                            .body(ureq::Body::builder().data("[]"))?);
                    }
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(r#"{"id":"9001","token":"tok9"}"#))?);
                }
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"6001"}"#))?)
            }
        }
        let calls = Arc::new(Mutex::new(Vec::<Rec>::new()));
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(Mw {
                    calls: Arc::clone(&calls),
                }),
                Id::new(10).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let store = TranscriptEchoStore::new();
        let ch = Id::new(200).unwrap();
        let msg = Id::new(500).unwrap();
        let owner = Id::new(1).unwrap();
        let wh_target = webhook_echo::OwnerTranscriptWebhookTarget {
            actor_key: "bot",
            owner_id: owner,
            parent_channel: ch,
            thread_id: None,
        };
        let ph = placeholder::PostedVoicePlaceholder {
            api: Arc::clone(&api),
            creds: crate::preview::ChannelWebhookCreds {
                id: "9001".to_owned(),
                token: "tok9".to_owned(),
            },
            message_id: Id::new(6001).unwrap(),
            parent_channel: ch,
            thread_id: None,
            actor_key: "bot".to_owned(),
            target_channel_id: 200,
        };
        // 1. Fail-Open patches posted Owner Webhook placeholder in place.
        emit_native_voice_echo_or_fail_open_if_needed(
            &api,
            &store,
            ch,
            msg,
            EchoTranscriptMode::ReplySubtext,
            None,
            Some("http_429_quota:18580"),
            false,
            Locale::ZhCn,
            Some(wh_target),
            Some(ph),
        );
        // 2. Non-owner fast Fail-Open skips webhook and sends silent Bot reply.
        emit_native_voice_echo_or_fail_open_if_needed(
            &api,
            &store,
            ch,
            msg,
            EchoTranscriptMode::ReplySubtext,
            None,
            Some("http_429"),
            false,
            Locale::ZhCn,
            None,
            None,
        );
        let snap = calls.lock().unwrap();
        assert!(snap.iter().any(|r| r.method == "PATCH"
            && r.path.starts_with("/api/v10/webhooks/9001/")
            && r.body.contains("语音转写今日额度已用完（约 5 小时后重置）")));
        assert!(snap.iter().any(|r| {
            r.method == "POST"
                && r.path == "/api/v10/channels/200/messages"
                && r.body
                    .contains("语音接口限流繁忙（429），已直传原声给助手处理")
                && r.body.contains("4096")
        }));
    }
}
