//! Zero-token AGY image pressure sentinel and idle auto-compact scheduler.
//!
//! Scans Antigravity `transcript.jsonl` files backward in bounded chunks to count
//! all `status == "DONE"` image attachments (`USER_INPUT.media` and `GENERIC.media`
//! with `mime_type` starting with `"image/"`) accumulated since the latest
//! `CHECKPOINT` (`status == "DONE"`). Applies edge-triggered reminders for users
//! and 5-gate idle auto-compact with a failure circuit breaker for eligible
//! headless AGY routes and Clone Threads.
//!
//! Note: Codex rollout JSONL files inline base64 images (up to ~8 MiB per line in
//! multi-hundred-MiB logs), so this sentinel intentionally scopes itself to AGY
//! transcripts to preserve deterministic millisecond-grade 0-token scanning.
use super::{
    clone::CloneStatus,
    context_tokens::{self, format_token_count},
    engines::ActiveEngine,
    overrides::{clean_session_id, effective_engine_for_route},
    slash_exec::{self, ExactSlashTarget},
};
use crate::{
    daemon_config::{DaemonRuntimeSpec, MediaImageGuardConfig, RouteSurfaceSpec},
    i18n::Locale,
    live_trace::now_epoch_secs,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, UNIX_EPOCH},
};

pub const IMAGE_SCAN_CHUNK_BYTES: usize = 256 * 1024;
pub const IMAGE_SCAN_MAX_BYTES: u64 = 8 * 1024 * 1024;
const IMAGE_GUARD_STATE_FILE: &str = "image-guard-state.json";
const IMAGE_GUARD_STATE_VERSION: u8 = 1;
const SCAN_INTERVAL: Duration = Duration::from_secs(30);
const SCAN_TICK: Duration = Duration::from_millis(500);
const OPEN_CHAIN_MAX_AGE_SECS: i64 = 3600;
const FLAG_SUPPRESS_NOTIFICATIONS: u64 = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImagePressureSnapshot {
    pub image_count: usize,
    pub other_media_count: usize,
    pub checkpoint_step: i64,
    pub hit_scan_cap: bool,
    pub transcript_mtime_epoch: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct ScopeImageGuardState {
    #[serde(default = "default_uncompacted_step")]
    last_seen_checkpoint_step: i64,
    #[serde(default)]
    warned_checkpoint_step: Option<i64>,
    #[serde(default)]
    cooldown_until_epoch: i64,
    #[serde(default)]
    last_auto_compact_epoch: i64,
}

fn default_uncompacted_step() -> i64 {
    -1
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ImageGuardPersistedState {
    #[serde(default = "default_state_version")]
    version: u8,
    #[serde(default)]
    scopes: BTreeMap<String, ScopeImageGuardState>,
}

fn default_state_version() -> u8 {
    IMAGE_GUARD_STATE_VERSION
}

impl Default for ImageGuardPersistedState {
    fn default() -> Self {
        Self {
            version: IMAGE_GUARD_STATE_VERSION,
            scopes: BTreeMap::new(),
        }
    }
}

#[derive(Default)]
struct ImageGuardInner {
    persisted: ImageGuardPersistedState,
    last_activity_epoch: BTreeMap<String, i64>,
}

/// Thread-safe, `0600`-persisted state store backing reminder deduplication,
/// failure circuit-breaker cooldowns, and in-memory idle tracking.
pub struct ImageGuardStore {
    state_path: Option<PathBuf>,
    inner: Mutex<ImageGuardInner>,
}

static GLOBAL_STORE: OnceLock<Mutex<Option<Arc<ImageGuardStore>>>> = OnceLock::new();

fn global_slot() -> &'static Mutex<Option<Arc<ImageGuardStore>>> {
    GLOBAL_STORE.get_or_init(|| Mutex::new(None))
}

pub(crate) fn install_global_store(store: Arc<ImageGuardStore>) {
    if let Ok(mut slot) = global_slot().lock() {
        *slot = Some(store);
    }
}

pub(crate) fn global_store() -> Option<Arc<ImageGuardStore>> {
    global_slot().lock().ok().and_then(|s| s.clone())
}

impl ImageGuardStore {
    pub fn open(state_dir: &Path) -> Self {
        let path = state_dir.join(IMAGE_GUARD_STATE_FILE);
        let persisted = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<ImageGuardPersistedState>(&bytes).ok())
            .unwrap_or_default();
        Self {
            state_path: Some(path),
            inner: Mutex::new(ImageGuardInner {
                persisted,
                last_activity_epoch: BTreeMap::new(),
            }),
        }
    }

    pub fn in_memory() -> Self {
        Self {
            state_path: None,
            inner: Mutex::new(ImageGuardInner::default()),
        }
    }

    fn persist_locked(&self, persisted: &ImageGuardPersistedState) {
        let Some(ref path) = self.state_path else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = crate::lane_runtime::ensure_private_dir(parent);
        }
        if let Ok(mut bytes) = serde_json::to_vec_pretty(persisted) {
            bytes.push(b'\n');
            let _ = crate::platform::fs::write_private_file_atomic(path, &bytes);
        }
    }

    fn rollover_if_new_checkpoint(entry: &mut ScopeImageGuardState, checkpoint_step: i64) -> bool {
        if checkpoint_step >= 0 && checkpoint_step != entry.last_seen_checkpoint_step {
            entry.last_seen_checkpoint_step = checkpoint_step;
            entry.warned_checkpoint_step = None;
            entry.cooldown_until_epoch = 0;
            return true;
        }
        false
    }

    /// Record turn activity strictly in memory (zero disk writes per turn).
    pub fn record_activity(&self, scope_key: &str, now_epoch: i64) {
        if scope_key.is_empty() || now_epoch <= 0 {
            return;
        }
        if let Ok(mut guard) = self.inner.lock() {
            let prev = guard
                .last_activity_epoch
                .get(scope_key)
                .copied()
                .unwrap_or(0);
            if now_epoch >= prev {
                guard
                    .last_activity_epoch
                    .insert(scope_key.to_owned(), now_epoch);
            }
        }
    }

    pub fn last_activity_epoch(&self, scope_key: &str) -> i64 {
        self.inner
            .lock()
            .ok()
            .and_then(|g| g.last_activity_epoch.get(scope_key).copied())
            .unwrap_or(0)
    }

    pub fn cooldown_until_epoch(&self, scope_key: &str) -> i64 {
        self.inner
            .lock()
            .ok()
            .and_then(|g| {
                g.persisted
                    .scopes
                    .get(scope_key)
                    .map(|e| e.cooldown_until_epoch)
            })
            .unwrap_or(0)
    }

    pub fn record_auto_compact_success(&self, scope_key: &str, new_cp_step: i64, now_epoch: i64) {
        if let Ok(mut guard) = self.inner.lock() {
            let entry = guard
                .persisted
                .scopes
                .entry(scope_key.to_owned())
                .or_default();
            entry.last_seen_checkpoint_step = new_cp_step;
            entry.warned_checkpoint_step = None;
            entry.cooldown_until_epoch = 0;
            entry.last_auto_compact_epoch = now_epoch;
            self.persist_locked(&guard.persisted);
        }
    }

    pub fn record_auto_compact_failure(&self, scope_key: &str, cp_step: i64, cooldown_until: i64) {
        if let Ok(mut guard) = self.inner.lock() {
            let entry = guard
                .persisted
                .scopes
                .entry(scope_key.to_owned())
                .or_default();
            if cp_step >= 0 {
                entry.last_seen_checkpoint_step = cp_step;
            }
            entry.cooldown_until_epoch = cooldown_until;
            self.persist_locked(&guard.persisted);
        }
    }

    /// Prune persisted and in-memory `clone:<id>` entries whose clone ID is no longer active.
    /// Solo-route keys (without `clone:` prefix) are preserved; disk writes occur only when
    /// `persisted.scopes` actually shrinks.
    pub fn prune_stale(&self, active_clone_ids: &std::collections::BTreeSet<String>) -> usize {
        let Ok(mut guard) = self.inner.lock() else {
            return 0;
        };
        let before_persisted = guard.persisted.scopes.len();
        guard.persisted.scopes.retain(|k, _| {
            k.strip_prefix("clone:")
                .is_none_or(|cid| active_clone_ids.contains(cid))
        });
        let removed_persisted = before_persisted.saturating_sub(guard.persisted.scopes.len());
        guard.last_activity_epoch.retain(|k, _| {
            k.strip_prefix("clone:")
                .is_none_or(|cid| active_clone_ids.contains(cid))
        });
        if removed_persisted > 0 {
            self.persist_locked(&guard.persisted);
        }
        removed_persisted
    }

    /// Evaluate the optional reply footer notice for one outbound turn.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_reply_footer(
        &self,
        scope_key: &str,
        transcript_path: &Path,
        is_desktop: bool,
        supports_headless_compact: bool,
        cfg: &MediaImageGuardConfig,
        locale: Locale,
        now_epoch: i64,
    ) -> Option<String> {
        if !cfg.enabled {
            return None;
        }
        let snap = scan_agy_image_pressure(transcript_path)?;
        self.evaluate_snapshot_footer(
            scope_key,
            &snap,
            is_desktop,
            supports_headless_compact,
            cfg,
            locale,
            now_epoch,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn evaluate_snapshot_footer(
        &self,
        scope_key: &str,
        snap: &ImagePressureSnapshot,
        is_desktop: bool,
        supports_headless_compact: bool,
        cfg: &MediaImageGuardConfig,
        locale: Locale,
        now_epoch: i64,
    ) -> Option<String> {
        if !cfg.enabled {
            return None;
        }
        let Ok(mut guard) = self.inner.lock() else {
            return None;
        };
        let mut dirty = false;
        let in_cooldown = {
            let entry = guard
                .persisted
                .scopes
                .entry(scope_key.to_owned())
                .or_default();
            if Self::rollover_if_new_checkpoint(entry, snap.checkpoint_step) {
                dirty = true;
            }
            entry.cooldown_until_epoch > now_epoch
        };

        let n = snap.image_count;
        if n < cfg.warn_images {
            if dirty {
                self.persist_locked(&guard.persisted);
            }
            return None;
        }

        if n < cfg.high_images {
            let should_warn = {
                let entry = guard
                    .persisted
                    .scopes
                    .entry(scope_key.to_owned())
                    .or_default();
                if entry.warned_checkpoint_step == Some(snap.checkpoint_step) {
                    false
                } else {
                    entry.warned_checkpoint_step = Some(snap.checkpoint_step);
                    dirty = true;
                    true
                }
            };
            if dirty {
                self.persist_locked(&guard.persisted);
            }
            if !should_warn {
                return None;
            }
            return Some(match locale {
                Locale::ZhCn => {
                    format!("-# 🖼️ 自上次压缩已累计 {n} 张图片，方便时可 /compact 轻装一下")
                }
                Locale::En => format!(
                    "-# 🖼️ {n} images accumulated since last compact — run /compact when convenient"
                ),
            });
        }

        if dirty {
            self.persist_locked(&guard.persisted);
        }

        if is_desktop {
            return Some(match locale {
                Locale::ZhCn => format!(
                    "-# ⚠️ 自上次压缩已累计 {n} 张图片，接近超时风险区，建议尽快在桌面端输入一次 /compact 卸掉历史图片（不丢文字记忆）"
                ),
                Locale::En => format!(
                    "-# ⚠️ {n} images accumulated since last compact (timeout risk) — run /compact in Antigravity Desktop to shed old images (text memory intact)"
                ),
            });
        }

        if !supports_headless_compact || !cfg.auto_compact_headless || in_cooldown {
            return Some(match locale {
                Locale::ZhCn => format!(
                    "-# ⚠️ 自上次压缩已累计 {n} 张图片，建议尽快敲一次 /compact 卸掉历史图片（不丢文字记忆）"
                ),
                Locale::En => format!(
                    "-# ⚠️ {n} images accumulated since last compact — run /compact soon to shed old images (text memory intact)"
                ),
            });
        }

        let wait_secs = if n >= cfg.urgent_images {
            cfg.urgent_idle_secs
        } else {
            cfg.idle_debounce_secs
        };
        let wait_label = format_idle_wait(wait_secs, locale);
        Some(match locale {
            Locale::ZhCn => format!("-# 🖼️ 已累计 {n} 张图片 · 空闲 {wait_label} 后将自动轻装"),
            Locale::En => {
                format!("-# 🖼️ {n} images accumulated · auto-compacts after {wait_label} idle")
            }
        })
    }
}

fn format_idle_wait(secs: u64, locale: Locale) -> String {
    if secs.is_multiple_of(60) && secs >= 60 {
        let mins = secs / 60;
        match locale {
            Locale::ZhCn => format!("{mins} 分钟"),
            Locale::En => format!("{mins}m"),
        }
    } else {
        match locale {
            Locale::ZhCn => format!("{secs} 秒"),
            Locale::En => format!("{secs}s"),
        }
    }
}

fn count_media_record_line(line: &[u8]) -> Option<(Option<i64>, usize, usize)> {
    let trimmed = line.trim_ascii();
    if trimmed.is_empty() {
        return None;
    }
    let has_cp = trimmed.windows(10).any(|w| w == b"CHECKPOINT");
    let has_media = trimmed.windows(5).any(|w| w == b"media");
    if !has_cp && !has_media {
        return None;
    }
    let val: Value = serde_json::from_slice(trimmed).ok()?;
    let rec_type = val["type"].as_str()?;
    let status = val["status"].as_str()?;
    if status != "DONE" {
        return None;
    }
    if rec_type == "CHECKPOINT" {
        let step = val["step_index"].as_i64().unwrap_or(0);
        return Some((Some(step), 0, 0));
    }
    if rec_type != "USER_INPUT" && rec_type != "GENERIC" {
        return None;
    }
    let items = val["media"].as_array()?;
    let mut imgs = 0usize;
    let mut other = 0usize;
    for item in items {
        if let Some(obj) = item.as_object() {
            let mime = obj
                .get("mime_type")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase())
                .unwrap_or_default();
            if mime.starts_with("image/") {
                imgs = imgs.saturating_add(1);
            } else {
                other = other.saturating_add(1);
            }
        }
    }
    Some((None, imgs, other))
}

/// Scan an AGY `transcript.jsonl` backward in `256 KiB` chunks (capped at `8 MiB`)
/// to count all `status == "DONE"` images accumulated since the latest
/// `CHECKPOINT` (`status == "DONE"`).
pub fn scan_agy_image_pressure(path: &Path) -> Option<ImagePressureSnapshot> {
    scan_agy_image_pressure_with_limits(path, IMAGE_SCAN_CHUNK_BYTES, IMAGE_SCAN_MAX_BYTES)
}

pub(crate) fn scan_agy_image_pressure_with_limits(
    path: &Path,
    chunk_size: usize,
    max_bytes: u64,
) -> Option<ImagePressureSnapshot> {
    let mut file = File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    let file_len = meta.len();
    let transcript_mtime_epoch = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    if file_len == 0 {
        return Some(ImagePressureSnapshot {
            image_count: 0,
            other_media_count: 0,
            checkpoint_step: -1,
            hit_scan_cap: false,
            transcript_mtime_epoch,
        });
    }

    let step_bytes = chunk_size.max(64) as u64;
    let mut offset = file_len;
    let mut scanned: u64 = 0;
    let mut carry: Vec<u8> = Vec::new();
    let mut image_count: usize = 0;
    let mut other_media_count: usize = 0;
    let mut checkpoint_step: i64 = -1;
    let mut found_checkpoint = false;

    while offset > 0 && scanned < max_bytes {
        let remaining_cap = max_bytes - scanned;
        let read_len = offset.min(step_bytes).min(remaining_cap) as usize;
        let new_offset = offset - read_len as u64;
        let mut buf = vec![0u8; read_len + carry.len()];
        file.seek(SeekFrom::Start(new_offset)).ok()?;
        file.read_exact(&mut buf[..read_len]).ok()?;
        if !carry.is_empty() {
            buf[read_len..].copy_from_slice(&carry);
            carry.clear();
        }
        offset = new_offset;
        scanned += read_len as u64;

        let parse_slice = if new_offset > 0 {
            if let Some(nl) = buf.iter().position(|&b| b == b'\n') {
                carry.extend_from_slice(&buf[..nl]);
                &buf[nl + 1..]
            } else {
                carry.extend_from_slice(&buf);
                continue;
            }
        } else {
            &buf[..]
        };

        for line in parse_slice.split(|&b| b == b'\n').rev() {
            if let Some((cp, imgs, other)) = count_media_record_line(line) {
                if let Some(cp_step) = cp {
                    checkpoint_step = cp_step;
                    found_checkpoint = true;
                    break;
                }
                image_count = image_count.saturating_add(imgs);
                other_media_count = other_media_count.saturating_add(other);
            }
        }
        if found_checkpoint {
            break;
        }
    }

    let hit_scan_cap = !found_checkpoint && offset > 0;
    Some(ImagePressureSnapshot {
        image_count,
        other_media_count,
        checkpoint_step,
        hit_scan_cap,
        transcript_mtime_epoch,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AutoCompactGateInput {
    pub enabled: bool,
    pub auto_compact_headless: bool,
    pub image_count: usize,
    pub now_epoch: i64,
    pub last_activity_epoch: i64,
    pub transcript_mtime_epoch: i64,
    pub in_flight: bool,
    pub queued: usize,
    pub has_pending_ask: bool,
    pub has_open_peer_chain: bool,
    pub cooldown_until_epoch: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutoCompactSkipReason {
    Disabled,
    BelowHighThreshold,
    IdleDebounce,
    BusyOrQueued,
    PendingAsk,
    OpenPeerChain,
    Cooldown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutoCompactGateDecision {
    Eligible {
        required_idle_secs: u64,
        is_urgent: bool,
    },
    Skip(AutoCompactSkipReason),
}

/// Evaluate all 5 safety gates for headless idle auto-compact.
pub fn evaluate_auto_compact_gates(
    input: &AutoCompactGateInput,
    cfg: &MediaImageGuardConfig,
) -> AutoCompactGateDecision {
    if !input.enabled || !input.auto_compact_headless {
        return AutoCompactGateDecision::Skip(AutoCompactSkipReason::Disabled);
    }
    if input.image_count < cfg.high_images {
        return AutoCompactGateDecision::Skip(AutoCompactSkipReason::BelowHighThreshold);
    }
    let is_urgent = input.image_count >= cfg.urgent_images;
    let required_idle_secs = if is_urgent {
        cfg.urgent_idle_secs
    } else {
        cfg.idle_debounce_secs
    };
    let last_active = input.last_activity_epoch.max(input.transcript_mtime_epoch);
    if last_active <= 0 || input.now_epoch.saturating_sub(last_active) < required_idle_secs as i64 {
        return AutoCompactGateDecision::Skip(AutoCompactSkipReason::IdleDebounce);
    }
    if input.in_flight || input.queued > 0 {
        return AutoCompactGateDecision::Skip(AutoCompactSkipReason::BusyOrQueued);
    }
    if input.has_pending_ask {
        return AutoCompactGateDecision::Skip(AutoCompactSkipReason::PendingAsk);
    }
    if input.has_open_peer_chain {
        return AutoCompactGateDecision::Skip(AutoCompactSkipReason::OpenPeerChain);
    }
    if input.cooldown_until_epoch > input.now_epoch {
        return AutoCompactGateDecision::Skip(AutoCompactSkipReason::Cooldown);
    }
    AutoCompactGateDecision::Eligible {
        required_idle_secs,
        is_urgent,
    }
}

pub fn format_auto_compact_receipt(
    before_images: usize,
    before_tokens: Option<u64>,
    after_tokens: Option<u64>,
    locale: Locale,
) -> String {
    match (before_tokens, after_tokens, locale) {
        (Some(b), Some(a), Locale::ZhCn) => format!(
            "🗜️ 空闲自动轻装完成：已卸掉 {before_images} 张历史图片（{} → {}），文字记忆完好",
            format_token_count(b),
            format_token_count(a),
        ),
        (Some(b), Some(a), Locale::En) => format!(
            "🗜️ Idle auto-compact complete: shed {before_images} historical images ({} → {}); text memory intact.",
            format_token_count(b),
            format_token_count(a),
        ),
        (_, _, Locale::ZhCn) => {
            format!("🗜️ 空闲自动轻装完成：已卸掉 {before_images} 张历史图片，文字记忆完好")
        }
        (_, _, Locale::En) => format!(
            "🗜️ Idle auto-compact complete: shed {before_images} historical images; text memory intact."
        ),
    }
}

pub(crate) fn resolve_agy_transcript_for_route(
    route: &crate::daemon_config::CompiledRoute,
    ov: Option<&super::overrides::LaneRuntimeOverride>,
) -> Option<(PathBuf, bool)> {
    let home = crate::platform::paths::user_home_dir();
    if let DaemonRuntimeSpec::DesktopPull { .. } = &route.spec.runtime {
        if let Some(p) = super::overrides::effective_route_desktop_transcript_path(route, ov) {
            return Some((p, true));
        }
        let h = home.as_deref()?;
        let conv = super::overrides::effective_route_desktop_conversation(route, ov)?;
        let p = context_tokens::agy_desktop_transcript_path(h, &conv)?;
        return Some((p, true));
    }
    let active_engine = effective_engine_for_route(route, ov);
    if active_engine != ActiveEngine::Agy || ov.is_some_and(|o| o.fresh_engines.contains("agy")) {
        return None;
    }
    let sid = ov
        .and_then(|o| o.engine_sessions.get("agy").map(String::as_str))
        .and_then(clean_session_id)
        .or_else(|| match &route.spec.runtime {
            DaemonRuntimeSpec::Agy { conversation, .. } => clean_session_id(conversation),
            _ => None,
        })?;
    let h = home.as_deref()?;
    let p = context_tokens::agy_headless_transcript_path(h, sid)?;
    Some((p, false))
}

pub(crate) fn resolve_agy_transcript_for_clone(
    rec: &super::clone::CloneRecord,
    ov: Option<&super::overrides::LaneRuntimeOverride>,
) -> Option<PathBuf> {
    if rec.desktop_actor.is_some() {
        return None;
    }
    let active_engine = ov.and_then(|o| o.engine).unwrap_or(rec.engine);
    if active_engine != ActiveEngine::Agy || ov.is_some_and(|o| o.fresh_engines.contains("agy")) {
        return None;
    }
    let sid = ov
        .and_then(|o| o.engine_sessions.get("agy").map(String::as_str))
        .and_then(clean_session_id)
        .or_else(|| {
            rec.engine_sessions
                .get("agy")
                .map(String::as_str)
                .and_then(clean_session_id)
        })?;
    let h = crate::platform::paths::user_home_dir()?;
    context_tokens::agy_headless_transcript_path(&h, sid)
}

pub(crate) fn has_open_peer_chain_for_actor(
    ctx: &super::desktop_ipc::DesktopIpcContext,
    actor: &str,
    channel_id: u64,
    now_epoch: i64,
) -> bool {
    let Some(ref ledger_m) = ctx.collab_ledger else {
        return false;
    };
    let Ok(ledger) = ledger_m.lock() else {
        return true; // fail closed if lock poisoned
    };
    let matches_actor = |chains: Vec<crate::collab::OpenChainSummary>| {
        chains
            .into_iter()
            .any(|c| c.from.as_deref() == Some(actor) || c.to.as_deref() == Some(actor))
    };
    matches_actor(ledger.open_chains(
        super::peer_bus::LOCAL_BUS_SURFACE_ID,
        now_epoch,
        OPEN_CHAIN_MAX_AGE_SECS,
    )) || matches_actor(ledger.open_chains(channel_id, now_epoch, OPEN_CHAIN_MAX_AGE_SECS))
}

fn has_pending_ask_for_target(
    ctx: &super::desktop_ipc::DesktopIpcContext,
    channel_id: u64,
    actor: &str,
) -> bool {
    ctx.ask_store
        .list_pending(Instant::now())
        .into_iter()
        .any(|a| a.channel_id == channel_id || a.actor == actor)
}

struct ResetBoolGuard(Arc<AtomicBool>);

impl Drop for ResetBoolGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn try_auto_compact_one(
    ctx: &Arc<super::desktop_ipc::DesktopIpcContext>,
    target: ExactSlashTarget,
    transcript_path: &Path,
    cfg: &MediaImageGuardConfig,
    now_epoch: i64,
) {
    let scope_key = if target.is_clone() {
        format!("clone:{}", target.lane_key())
    } else {
        format!("route:{}", target.lane_key())
    };
    let actor_key = if target.is_clone() {
        target.lane_key().to_owned()
    } else {
        target.bot_actor().to_owned()
    };
    let channel_id = target.channel_id();
    let Some(snap) = scan_agy_image_pressure(transcript_path) else {
        return;
    };
    let in_flight = if target.is_clone() {
        ctx.clones.is_in_flight(target.lane_key())
    } else {
        ctx.telemetry
            .lanes
            .get(target.lane_key())
            .is_some_and(|l| l.is_in_flight())
    };
    let queued = if target.is_clone() {
        0
    } else {
        ctx.telemetry
            .lanes
            .get(target.lane_key())
            .map(|l| l.queued())
            .unwrap_or(0)
    };
    let gate_in = AutoCompactGateInput {
        enabled: cfg.enabled,
        auto_compact_headless: cfg.auto_compact_headless,
        image_count: snap.image_count,
        now_epoch,
        last_activity_epoch: ctx.image_guard.last_activity_epoch(&scope_key),
        transcript_mtime_epoch: snap.transcript_mtime_epoch,
        in_flight,
        queued,
        has_pending_ask: has_pending_ask_for_target(ctx, channel_id, &actor_key),
        has_open_peer_chain: has_open_peer_chain_for_actor(ctx, &actor_key, channel_id, now_epoch),
        cooldown_until_epoch: ctx.image_guard.cooldown_until_epoch(&scope_key),
    };
    let AutoCompactGateDecision::Eligible { is_urgent, .. } =
        evaluate_auto_compact_gates(&gate_in, cfg)
    else {
        return;
    };

    let plan = match slash_exec::validate_compact_request(
        Some(&target),
        &ctx.overrides,
        false,
        None,
        ctx.daemon.default_locale,
    ) {
        Ok(p) if p.engine == ActiveEngine::Agy => p,
        _ => return,
    };
    let (lock_kind, lock_key) = if target.is_clone() {
        ("clone", target.lane_key())
    } else {
        ("bot", target.bot_actor())
    };
    let Some(_conv_guard) = ctx.conv_locks.try_lock(lock_kind, lock_key) else {
        return;
    };
    // Double-check after acquiring lock in case a manual /compact or new turn landed.
    let Some(rescan) = scan_agy_image_pressure(transcript_path) else {
        return;
    };
    if rescan.image_count < cfg.high_images || rescan.checkpoint_step != snap.checkpoint_step {
        return;
    }
    let _route_guard = (!target.is_clone())
        .then(|| {
            ctx.telemetry
                .lanes
                .get(target.lane_key())
                .map(|l| l.enter_in_flight())
        })
        .flatten();
    let _clone_guard = target
        .is_clone()
        .then(|| ctx.clones.enter_in_flight(target.lane_key()));
    let cancel_flag = if target.is_clone() {
        ctx.clones.canceller_for(target.lane_key())
    } else {
        ctx.lane_contexts
            .get(target.lane_key())
            .map(|lc| Arc::clone(&lc.active_cancelled))
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)))
    };
    cancel_flag.store(false, Ordering::Release);
    let _cancel_guard = ResetBoolGuard(Arc::clone(&cancel_flag));

    let before_tokens = slash_exec::resolve_target_context(&ctx.daemon, &target, &ctx.overrides)
        .map(|u| u.used_tokens);
    let synth_id = Id::new(now_epoch.max(1) as u64).unwrap_or(Id::MIN);
    let running = || {
        ctx.live.load(Ordering::Acquire)
            && !super::is_hard_stopping()
            && !cancel_flag.load(Ordering::Acquire)
    };
    let res = slash_exec::run_agy_for_slash(
        &ctx.daemon,
        &target,
        &ctx.overrides,
        &ctx.model_catalog,
        &ctx.session_pool,
        plan.transport,
        Some(&plan.session_id),
        "/compact",
        synth_id,
        None,
        &running,
        true,
        Some(super::persistent_watchdog::COMPACT_MAX_WALL),
    );
    let done_epoch = now_epoch_secs();
    let after_scan = scan_agy_image_pressure(transcript_path);
    let checkpoint_advanced = after_scan
        .as_ref()
        .is_some_and(|a| a.checkpoint_step > rescan.checkpoint_step);

    match (res, checkpoint_advanced, after_scan) {
        (Ok(_), true, Some(after)) => {
            ctx.image_guard.record_auto_compact_success(
                &scope_key,
                after.checkpoint_step,
                done_epoch,
            );
            let after_tokens =
                slash_exec::resolve_target_context(&ctx.daemon, &target, &ctx.overrides)
                    .map(|u| u.used_tokens);
            let receipt = format_auto_compact_receipt(
                rescan.image_count,
                before_tokens,
                after_tokens,
                ctx.daemon.default_locale,
            );
            if let (Some(api), Some(ch)) =
                (ctx.clients.get(target.bot_actor()), Id::new(channel_id))
            {
                let _ = api.send_standalone_segment(
                    ch,
                    &receipt,
                    FLAG_SUPPRESS_NOTIFICATIONS,
                    None,
                    &[],
                );
            }
            let _ = super::emit(serde_json::json!({
                "image_guard_auto_compact": true,
                "ok": true,
                "scope": scope_key,
                "urgent": is_urgent,
                "before_images": rescan.image_count,
                "after_images": after.image_count,
                "before_checkpoint": rescan.checkpoint_step,
                "after_checkpoint": after.checkpoint_step,
            }));
        }
        (run_res, _, _) => {
            let reason = match run_res {
                Err(e) => e,
                Ok(_) => "no_new_checkpoint",
            };
            let cooldown_until = done_epoch.saturating_add(cfg.failure_cooldown_secs as i64);
            ctx.image_guard.record_auto_compact_failure(
                &scope_key,
                rescan.checkpoint_step,
                cooldown_until,
            );
            let _ = super::emit(serde_json::json!({
                "image_guard_auto_compact": true,
                "ok": false,
                "scope": scope_key,
                "urgent": is_urgent,
                "before_images": rescan.image_count,
                "reason": reason,
                "cooldown_until_epoch": cooldown_until,
            }));
        }
    }
}

fn scan_once(ctx: &Arc<super::desktop_ipc::DesktopIpcContext>) {
    let cfg = ctx.daemon.hot_media().image_guard;
    if !cfg.enabled
        || !cfg.auto_compact_headless
        || ctx.telemetry.is_draining()
        || super::is_hard_stopping()
        || !ctx.live.load(Ordering::Acquire)
    {
        return;
    }
    let now_epoch = now_epoch_secs();
    for route in &ctx.daemon.routes {
        if !route.spec.mode.is_live()
            || !matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
            || matches!(route.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
            || crate::collab::is_restricted_shared_domain(&route.spec.trust_domain)
        {
            continue;
        }
        let ov = ctx.overrides.get(&route.spec.lane_key);
        let Some((tp, false)) = resolve_agy_transcript_for_route(route, ov.as_ref()) else {
            continue;
        };
        try_auto_compact_one(
            ctx,
            ExactSlashTarget::Route(Box::new(route.clone())),
            &tp,
            &cfg,
            now_epoch,
        );
        if super::is_hard_stopping() || ctx.telemetry.is_draining() {
            return;
        }
    }
    for rec in ctx.clones.list(None, false) {
        if rec.status != CloneStatus::Active
            || rec.desktop_actor.is_some()
            || crate::collab::is_restricted_shared_domain(&rec.trust_domain)
        {
            continue;
        }
        let ov = ctx.overrides.get(&rec.clone_id);
        let Some(tp) = resolve_agy_transcript_for_clone(&rec, ov.as_ref()) else {
            continue;
        };
        try_auto_compact_one(
            ctx,
            ExactSlashTarget::Clone(Box::new(rec)),
            &tp,
            &cfg,
            now_epoch,
        );
        if super::is_hard_stopping() || ctx.telemetry.is_draining() {
            return;
        }
    }
}

pub(crate) fn spawn_image_guard_scanner(
    ctx: Arc<super::desktop_ipc::DesktopIpcContext>,
    stopping: Arc<AtomicBool>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("image-guard".to_owned())
        .spawn(move || {
            let ticks = (SCAN_INTERVAL.as_millis() / SCAN_TICK.as_millis()).max(1);
            while !stopping.load(Ordering::Acquire) {
                for _ in 0..ticks {
                    if stopping.load(Ordering::Acquire) {
                        return;
                    }
                    thread::sleep(SCAN_TICK);
                }
                if stopping.load(Ordering::Acquire) {
                    return;
                }
                scan_once(&ctx);
            }
        })
        .expect("spawn image-guard")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-img-guard-{tag}-{}-{}",
            std::process::id(),
            now_epoch_secs()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn img_rec(step: i64, rec_type: &str, status: &str, mimes: &[&str]) -> String {
        let media: Vec<Value> = mimes
            .iter()
            .map(|m| json!({"mime_type": m, "uri": "/tmp/asset"}))
            .collect();
        json!({
            "step_index": step,
            "type": rec_type,
            "status": status,
            "media": media,
        })
        .to_string()
    }

    #[test]
    fn reverse_chunked_scan_handles_large_tail_split_chunks_checkpoints_and_filtering() {
        let dir = temp_dir("scan");
        let path = dir.join("transcript.jsonl");
        let mut f = File::create(&path).unwrap();

        // Pre-checkpoint images must NOT be counted after DONE CHECKPOINT.
        writeln!(
            f,
            "{}",
            img_rec(1, "USER_INPUT", "DONE", &["image/png", "image/jpeg"])
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({"step_index": 5, "type": "CHECKPOINT", "status": "DONE"})
        )
        .unwrap();
        // >1.2 MiB of filler lines after checkpoint so 64 KiB fixed tails would miss images.
        writeln!(
            f,
            "{}",
            img_rec(
                6,
                "USER_INPUT",
                "DONE",
                &["image/png", "image/jpeg", "image/webp"]
            )
        )
        .unwrap();
        let big_pad = "x".repeat(4096);
        for i in 0..320 {
            writeln!(
                f,
                "{}",
                json!({"step_index": 10 + i, "type": "PLANNER_RESPONSE", "status": "DONE", "content": big_pad})
            )
            .unwrap();
        }
        // Non-DONE checkpoint must NOT stop scanning.
        writeln!(
            f,
            "{}",
            json!({"step_index": 400, "type": "CHECKPOINT", "status": "ERROR"})
        )
        .unwrap();
        // Tool ERROR with media must be ignored; non-image media counted separately; extensionless HEIC counted.
        writeln!(f, "{}", img_rec(401, "GENERIC", "ERROR", &["image/png"])).unwrap();
        writeln!(
            f,
            "{}",
            img_rec(
                402,
                "GENERIC",
                "DONE",
                &["image/heic", "audio/ogg", "application/pdf"]
            )
        )
        .unwrap();
        writeln!(f, "{}", img_rec(403, "GENERIC", "DONE", &["image/png"])).unwrap();
        f.flush().unwrap();
        drop(f);

        let snap = scan_agy_image_pressure_with_limits(&path, 64, 4 * 1024 * 1024).unwrap();
        assert_eq!(snap.checkpoint_step, 5);
        assert_eq!(snap.image_count, 5); // 3 user + 1 heic + 1 png
        assert_eq!(snap.other_media_count, 2); // audio/ogg + pdf
        assert!(!snap.hit_scan_cap);

        // Scan cap smaller than tail stops safely and sets hit_scan_cap.
        let capped = scan_agy_image_pressure_with_limits(&path, 1024, 16 * 1024).unwrap();
        assert!(capped.hit_scan_cap);
        assert_eq!(capped.checkpoint_step, -1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reminder_dedupe_persists_across_reload_and_resets_on_new_checkpoint() {
        let dir = temp_dir("persist");
        let cfg = MediaImageGuardConfig::default();
        let store = ImageGuardStore::open(&dir);

        let snap_99 = ImagePressureSnapshot {
            image_count: 99,
            other_media_count: 0,
            checkpoint_step: 10,
            hit_scan_cap: false,
            transcript_mtime_epoch: 1000,
        };
        assert!(
            store
                .evaluate_snapshot_footer(
                    "route:a",
                    &snap_99,
                    false,
                    true,
                    &cfg,
                    Locale::ZhCn,
                    1000
                )
                .is_none()
        );

        let snap_102 = ImagePressureSnapshot {
            image_count: 102,
            ..snap_99.clone()
        };
        let first = store
            .evaluate_snapshot_footer("route:a", &snap_102, false, true, &cfg, Locale::ZhCn, 1010)
            .expect("first 100+ warning");
        assert!(first.contains("102 张图片"), "{first}");
        // Same checkpoint suppresses duplicate warnings even after reopen.
        let reopened = ImageGuardStore::open(&dir);
        assert!(
            reopened
                .evaluate_snapshot_footer(
                    "route:a",
                    &snap_102,
                    false,
                    true,
                    &cfg,
                    Locale::ZhCn,
                    1020
                )
                .is_none()
        );
        // New checkpoint resets warning state.
        let snap_new_cp = ImagePressureSnapshot {
            image_count: 101,
            checkpoint_step: 50,
            ..snap_99
        };
        let after_cp = reopened
            .evaluate_snapshot_footer(
                "route:a",
                &snap_new_cp,
                false,
                true,
                &cfg,
                Locale::ZhCn,
                1030,
            )
            .expect("warning after new checkpoint");
        assert!(after_cp.contains("101 张图片"), "{after_cp}");

        // Desktop 200+ warns on EVERY turn until a new checkpoint appears.
        let snap_205 = ImagePressureSnapshot {
            image_count: 205,
            checkpoint_step: 50,
            other_media_count: 0,
            hit_scan_cap: false,
            transcript_mtime_epoch: 1040,
        };
        let d1 = reopened
            .evaluate_snapshot_footer(
                "route:desk",
                &snap_205,
                true,
                false,
                &cfg,
                Locale::ZhCn,
                1040,
            )
            .unwrap();
        let d2 = reopened
            .evaluate_snapshot_footer(
                "route:desk",
                &snap_205,
                true,
                false,
                &cfg,
                Locale::ZhCn,
                1045,
            )
            .unwrap();
        assert!(d1.contains("桌面端输入一次 /compact"), "{d1}");
        assert_eq!(d1, d2);

        // Headless 208 shows gentle auto-compact ETA; 265 switches to urgent ETA; cooldown falls back to manual reminder.
        let snap_208 = ImagePressureSnapshot {
            image_count: 208,
            ..snap_205.clone()
        };
        let h_norm = reopened
            .evaluate_snapshot_footer("route:h", &snap_208, false, true, &cfg, Locale::ZhCn, 1050)
            .unwrap();
        assert!(h_norm.contains("15 分钟"), "{h_norm}");
        let snap_265 = ImagePressureSnapshot {
            image_count: 265,
            ..snap_205
        };
        let h_urg = reopened
            .evaluate_snapshot_footer("route:h", &snap_265, false, true, &cfg, Locale::ZhCn, 1050)
            .unwrap();
        assert!(h_urg.contains("2 分钟"), "{h_urg}");
        reopened.record_auto_compact_failure("route:h", 50, 4650);
        let h_cool = reopened
            .evaluate_snapshot_footer("route:h", &snap_265, false, true, &cfg, Locale::ZhCn, 1100)
            .unwrap();
        assert!(h_cool.contains("建议尽快敲一次 /compact"), "{h_cool}");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(dir.join(IMAGE_GUARD_STATE_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn five_safety_gates_enforce_debounce_busy_ask_chain_cooldown_and_urgent_window() {
        let cfg = MediaImageGuardConfig::default();
        let base = AutoCompactGateInput {
            enabled: true,
            auto_compact_headless: true,
            image_count: 210,
            now_epoch: 10_000,
            last_activity_epoch: 9_000,
            transcript_mtime_epoch: 8_500,
            in_flight: false,
            queued: 0,
            has_pending_ask: false,
            has_open_peer_chain: false,
            cooldown_until_epoch: 0,
        };
        assert_eq!(
            evaluate_auto_compact_gates(&base, &cfg),
            AutoCompactGateDecision::Eligible {
                required_idle_secs: 900,
                is_urgent: false,
            }
        );
        // Gate 1: recent activity resets idle timer.
        assert_eq!(
            evaluate_auto_compact_gates(
                &AutoCompactGateInput {
                    last_activity_epoch: 9_500,
                    ..base.clone()
                },
                &cfg
            ),
            AutoCompactGateDecision::Skip(AutoCompactSkipReason::IdleDebounce)
        );
        // Urgent (260+) shortens debounce to 120s.
        assert_eq!(
            evaluate_auto_compact_gates(
                &AutoCompactGateInput {
                    image_count: 260,
                    last_activity_epoch: 9_800,
                    ..base.clone()
                },
                &cfg
            ),
            AutoCompactGateDecision::Eligible {
                required_idle_secs: 120,
                is_urgent: true,
            }
        );
        // Gate 2: busy or queued.
        assert_eq!(
            evaluate_auto_compact_gates(
                &AutoCompactGateInput {
                    in_flight: true,
                    ..base.clone()
                },
                &cfg
            ),
            AutoCompactGateDecision::Skip(AutoCompactSkipReason::BusyOrQueued)
        );
        assert_eq!(
            evaluate_auto_compact_gates(
                &AutoCompactGateInput {
                    queued: 1,
                    ..base.clone()
                },
                &cfg
            ),
            AutoCompactGateDecision::Skip(AutoCompactSkipReason::BusyOrQueued)
        );
        // Gate 3: pending ask.
        assert_eq!(
            evaluate_auto_compact_gates(
                &AutoCompactGateInput {
                    has_pending_ask: true,
                    ..base.clone()
                },
                &cfg
            ),
            AutoCompactGateDecision::Skip(AutoCompactSkipReason::PendingAsk)
        );
        // Gate 4: open peer chain.
        assert_eq!(
            evaluate_auto_compact_gates(
                &AutoCompactGateInput {
                    has_open_peer_chain: true,
                    ..base.clone()
                },
                &cfg
            ),
            AutoCompactGateDecision::Skip(AutoCompactSkipReason::OpenPeerChain)
        );
        // Gate 5: failure cooldown circuit breaker.
        assert_eq!(
            evaluate_auto_compact_gates(
                &AutoCompactGateInput {
                    cooldown_until_epoch: 10_001,
                    ..base
                },
                &cfg
            ),
            AutoCompactGateDecision::Skip(AutoCompactSkipReason::Cooldown)
        );
        let rcpt = format_auto_compact_receipt(208, Some(245_000), Some(16_000), Locale::ZhCn);
        assert_eq!(
            rcpt,
            "🗜️ 空闲自动轻装完成：已卸掉 208 张历史图片（245K → 16K），文字记忆完好"
        );
    }

    #[test]
    fn prune_stale_removes_only_archived_clone_scopes_and_persists_when_shrunk() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-ig-prune-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::create_dir_all(&dir);
        let store = ImageGuardStore::open(&dir);
        store.record_activity("clone:active-1", 100);
        store.record_activity("clone:gone-1", 100);
        store.record_activity("solo-lane", 100);
        store.record_auto_compact_success("clone:active-1", 10, 100);
        store.record_auto_compact_success("clone:gone-1", 11, 100);
        store.record_auto_compact_success("solo-lane", 12, 100);

        let mut active = std::collections::BTreeSet::new();
        active.insert("active-1".to_owned());
        let removed = store.prune_stale(&active);
        assert_eq!(removed, 1);
        assert_eq!(store.last_activity_epoch("clone:active-1"), 100);
        assert_eq!(store.last_activity_epoch("clone:gone-1"), 0);
        assert_eq!(store.last_activity_epoch("solo-lane"), 100);

        let reloaded = ImageGuardStore::open(&dir);
        let g = reloaded.inner.lock().unwrap();
        assert!(g.persisted.scopes.contains_key("clone:active-1"));
        assert!(!g.persisted.scopes.contains_key("clone:gone-1"));
        assert!(g.persisted.scopes.contains_key("solo-lane"));
        drop(g);
        assert_eq!(reloaded.prune_stale(&active), 0);
        let _ = fs::remove_dir_all(&dir);
    }
}
