//! Phase 4 Clone (`分身`) Thread lifecycle:
//! - `spawn`: Discord Thread under owner bot's main channel, `0600` `clones.json`
//!   persistence, workspace/rules/domain inheritance, fresh isolated engine
//!   session (AGY / Codex / Grok), and foreground first-turn execution.
//! - `list` / `link` / `unlink`: 3-tier `peer_bus` topology with explicit
//!   same-domain bilateral links for cross-owner clones.
//! - `archive` / `revive`: soft archive (`archived: true, locked: true`),
//!   bilateral link revocation, intact disk sessions, optional `handback`
//!   summary to owner, and lossless in-place revive.
use super::{
    desktop_ipc::DesktopIpcContext,
    engines::{
        self, ActiveEngine, CodexTurnSpec, DEFAULT_CODEX_EFFORT, DEFAULT_CODEX_MODEL,
        DEFAULT_GROK_EFFORT, DEFAULT_GROK_MODEL, EngineTurnOutput, GrokTurnSpec,
    },
    overrides::{LaneRuntimeOverride, RuntimeOverridesStore},
    turn::{ConversationLocks, LaneContext},
};
use crate::{
    collab::is_restricted_shared_domain,
    daemon_config::{
        CompiledRoute, DaemonRuntimeSpec, LaneMode, LifecycleHookEvent, RouteSpec,
        RouteSurfaceSpec, ValidatedDaemon,
    },
    discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
    lane_runtime::{
        AgyTurnSpec, InboundMessage, InboundOrigin, ProgressHandle, Result,
        attachment_only_failure_notice, build_prompt_with_media_in, download_attachments,
        ensure_private_dir, format_delegate_prompt_prefix, format_quote_block_with_delegates,
        resolve_delegate_display_label, run_agy_turn_with_session, verify_authoritative_matches,
        verify_explicit_bot_mention,
    },
    live_trace::now_epoch_secs,
    neon::{MODEL, PLANNER, default_planner_for_agy_model, is_valid_effort},
    presentation::{RenderContext, render_for_discord_delivery_with_options},
    preview::DiscordPreview,
};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const CLONES_FILE: &str = "clones.json";
const MAX_CLONE_ID_LEN: usize = 48;
pub(crate) const PLACEHOLDER_AGY_CONV_ID: &str = "00000000-0000-4000-8000-000000000001";
pub const DEFAULT_THREAD_AUTO_ARCHIVE_MINS: u32 = 10080;
pub const ARCHIVED_THREAD_PREFIX: &str = "✅ ";

pub fn is_valid_auto_archive_mins(mins: u32) -> bool {
    matches!(mins, 60 | 1440 | 4320 | 10080)
}

/// Strip one or more leading `✅` markers and trailing spaces so stored
/// `CloneRecord.name` values stay clean and revive titles never drift.
pub fn strip_archived_title_prefix(name: &str) -> String {
    let mut cur = name.trim();
    while let Some(rest) = cur.strip_prefix('✅') {
        cur = rest.trim_start();
    }
    cur.to_owned()
}

/// Idempotently format a Clone Thread title for archived/locked state,
/// respecting Discord's 100-character channel name limit.
pub fn format_archived_thread_title(name: &str) -> String {
    let clean = strip_archived_title_prefix(name);
    let prefix_chars = ARCHIVED_THREAD_PREFIX.chars().count();
    let max_body = 100usize.saturating_sub(prefix_chars);
    let body: String = clean.chars().take(max_body).collect();
    format!("{ARCHIVED_THREAD_PREFIX}{}", body.trim_end())
}

#[derive(Clone, Copy, Debug)]
struct ThreadSyncGuard {
    in_progress: bool,
    expected_locked: Option<bool>,
    suppress_all_until: Option<Instant>,
    until: Instant,
}

struct RenameSyncGuard {
    expected_name: String,
    until: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadUpdateEvent {
    pub guild_id: u64,
    pub thread_id: u64,
    pub name: Option<String>,
    pub archived: bool,
    pub locked: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadSyncDecision {
    IgnoredNotManaged,
    IgnoredWrongOwner,
    IgnoredSuppressed,
    IgnoredColdSleep,
    IgnoredAlreadyInState,
    SyncedArchive,
    SyncedRevive,
    SyncedRename,
}

pub fn parse_thread_update_event(frame: &Value, expected_guild: Id) -> Option<ThreadUpdateEvent> {
    if frame["t"].as_str() != Some("THREAD_UPDATE") {
        return None;
    }
    let d = frame.get("d")?;
    let guild_id = d["guild_id"].as_str()?.parse::<u64>().ok()?;
    if guild_id != expected_guild.get() {
        return None;
    }
    let thread_id = d["id"].as_str()?.parse::<u64>().ok().filter(|id| *id > 0)?;
    let name = d["name"].as_str().map(str::to_owned);
    let meta = d.get("thread_metadata");
    let archived = meta.and_then(|m| m["archived"].as_bool()).unwrap_or(false);
    let locked = meta.and_then(|m| m["locked"].as_bool()).unwrap_or(false);
    Some(ThreadUpdateEvent {
        guild_id,
        thread_id,
        name,
        archived,
        locked,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CloneStatus {
    Active,
    Standby,
    Archived,
}

impl CloneStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Standby => "standby",
            Self::Archived => "archived",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloneRecord {
    pub clone_id: String,
    pub owner_bot: String,
    pub parent_channel: u64,
    pub thread_id: u64,
    pub name: String,
    pub engine: ActiveEngine,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub planner: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub fast: Option<bool>,
    pub trust_domain: String,
    pub status: CloneStatus,
    #[serde(default)]
    pub engine_sessions: BTreeMap<String, String>,
    #[serde(default)]
    pub last_active_engine: Option<ActiveEngine>,
    pub cwd: PathBuf,
    #[serde(default)]
    pub add_dirs: Vec<PathBuf>,
    #[serde(default)]
    pub system_prompt_file: Option<PathBuf>,
    #[serde(default)]
    pub sandbox: bool,
    #[serde(default)]
    pub linked_clones: BTreeSet<String>,
    #[serde(default)]
    pub linked_roots: BTreeSet<String>,
    pub created_epoch: i64,
    #[serde(default)]
    pub archived_epoch: Option<i64>,
    #[serde(default)]
    pub watermark: u64,
    #[serde(default)]
    pub desktop_actor: Option<String>,
    #[serde(default)]
    pub desktop_conversation: Option<String>,
    #[serde(default)]
    pub desktop_transcript_path: Option<PathBuf>,
    #[serde(default)]
    pub pending_fork: bool,
    #[serde(default)]
    pub transport: Option<crate::daemon_config::TransportMode>,
    #[serde(default)]
    pub mirror_desktop_turns: bool,
    #[serde(default)]
    pub mirror_scope: crate::daemon_config::MirrorScope,
    #[serde(default)]
    pub desktop_delivery: crate::daemon_config::DesktopDeliveryMode,
    #[serde(default)]
    pub desktop_reply_mode: crate::daemon_config::DesktopReplyMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_brief: Option<String>,
    #[serde(default)]
    pub fencing_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub teleport_id: Option<String>,
    #[serde(default)]
    pub pending_ir_hydration: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct CloneRegistryState {
    version: u32,
    clones: BTreeMap<String, CloneRecord>,
}

/// Read active Clone Thread records from `<state_dir>/clones.json` without creating or modifying
/// any files (used by read-only `--offline-check` and `--check` naming lint).
pub(crate) fn load_active_clones_readonly(state_dir: &Path) -> Vec<CloneRecord> {
    let path = state_dir.join(CLONES_FILE);
    let Ok(raw) = fs::read(&path) else {
        return Vec::new();
    };
    let Ok(parsed) = serde_json::from_slice::<CloneRegistryState>(&raw) else {
        return Vec::new();
    };
    if parsed.version != 1 {
        return Vec::new();
    }
    parsed
        .clones
        .into_values()
        .filter(|c| c.status == CloneStatus::Active)
        .collect()
}

fn clone_name_warnings_for(
    ctx: &DesktopIpcContext,
    rec: &CloneRecord,
) -> Vec<super::ingress::lint::NamingWarning> {
    let active_local = ctx.clones.list(None, false);
    let remote_nodes = ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let aliases = ctx.daemon.hot_ingress_aliases();
    let channel_names = ctx.merged_channel_names_snapshot();
    super::ingress::lint::lint_clone_name(
        &ctx.daemon,
        &rec.clone_id,
        &rec.name,
        &rec.owner_bot,
        rec.parent_channel,
        &active_local,
        &remote_nodes,
        &aliases,
        &channel_names,
    )
}

/// Persistent `0600` registry for active and archived Clone Threads.
pub struct CloneRegistry {
    path: PathBuf,
    state: Mutex<CloneRegistryState>,
    cancellers: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
    in_flight: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
    in_flight_started: Mutex<BTreeMap<String, Arc<std::sync::atomic::AtomicI64>>>,
    thread_sync_guards: Mutex<BTreeMap<u64, ThreadSyncGuard>>,
    rename_sync_guards: Mutex<BTreeMap<u64, RenameSyncGuard>>,
}

pub(crate) struct FlagGuard(pub(crate) Arc<AtomicBool>);

impl Drop for FlagGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
        super::cockpit::notify_cockpit_dirty();
        super::telemetry::notify_work_idle_changed();
    }
}

pub(crate) struct CloneInFlightGuard {
    flag: Arc<AtomicBool>,
    started: Arc<std::sync::atomic::AtomicI64>,
}

impl Drop for CloneInFlightGuard {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
        self.started.store(0, Ordering::Release);
        super::cockpit::notify_cockpit_dirty();
        super::telemetry::notify_work_idle_changed();
    }
}

fn resolve_clone_transport(
    engine: ActiveEngine,
    is_desktop_proxy: bool,
    explicit: Option<crate::daemon_config::TransportMode>,
) -> Option<crate::daemon_config::TransportMode> {
    if is_desktop_proxy {
        return None;
    }
    match explicit {
        Some(mode) => Some(mode),
        None if matches!(engine, ActiveEngine::Codex | ActiveEngine::Agy) => {
            Some(crate::daemon_config::TransportMode::Persistent)
        }
        None => None,
    }
}

impl CloneRegistry {
    pub fn open(state_dir: &Path) -> Result<Self> {
        ensure_private_dir(state_dir)?;
        let path = state_dir.join(CLONES_FILE);
        let state = if path.exists() {
            let raw = fs::read(&path).map_err(|_| "clones_read")?;
            let parsed: CloneRegistryState =
                serde_json::from_slice(&raw).map_err(|_| "clones_corrupt")?;
            if parsed.version != 1 {
                return Err("clones_version");
            }
            parsed
        } else {
            CloneRegistryState {
                version: 1,
                clones: BTreeMap::new(),
            }
        };
        Ok(Self {
            path,
            state: Mutex::new(state),
            cancellers: Mutex::new(BTreeMap::new()),
            in_flight: Mutex::new(BTreeMap::new()),
            in_flight_started: Mutex::new(BTreeMap::new()),
            thread_sync_guards: Mutex::new(BTreeMap::new()),
            rename_sync_guards: Mutex::new(BTreeMap::new()),
        })
    }

    fn persist_locked(&self, state: &CloneRegistryState) -> Result<()> {
        let parent = self.path.parent().ok_or("clones_path")?;
        ensure_private_dir(parent)?;
        let bytes = serde_json::to_vec_pretty(state).map_err(|_| "clones_encode")?;
        let mut buf = bytes;
        buf.push(b'\n');
        crate::platform::fs::write_private_file_atomic(&self.path, &buf).map_err(|_| "clones_write")
    }

    pub fn generate_clone_id(&self, daemon: &ValidatedDaemon, owner_bot: &str) -> String {
        let safe_owner: String = owner_bot
            .to_ascii_lowercase()
            .chars()
            .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '-')
            .take(24)
            .collect();
        let owner_part = if safe_owner.is_empty() {
            "bot"
        } else {
            safe_owner.trim_matches('-')
        };
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let rng = SystemRandom::new();
        for attempt in 0..32u32 {
            let mut buf = [0u8; 4];
            if rng.fill(&mut buf).is_err() {
                let t = now_epoch_secs() as u32 ^ attempt;
                buf = t.to_le_bytes();
            }
            let suffix = format!("{:02x}{:02x}{:02x}{:02x}", buf[0], buf[1], buf[2], buf[3]);
            let mut candidate = format!("clone-{owner_part}-{suffix}");
            if candidate.len() > MAX_CLONE_ID_LEN {
                let trim = candidate.len() - MAX_CLONE_ID_LEN;
                let max_owner = owner_part.len().saturating_sub(trim);
                candidate = format!(
                    "clone-{}-{suffix}",
                    owner_part[..max_owner].trim_matches('-')
                );
            }
            let collides = state.clones.contains_key(&candidate)
                || daemon.bots.contains_key(&candidate)
                || daemon.hot_local_peer(&candidate).is_some()
                || daemon.routes.iter().any(|r| r.spec.lane_key == candidate);
            if !collides {
                return candidate;
            }
        }
        format!("clone-{owner_part}-{}", now_epoch_secs())
    }

    pub fn insert(&self, record: CloneRecord) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        state.clones.insert(record.clone_id.clone(), record);
        self.persist_locked(&state)?;
        drop(state);
        super::federation::notify_topology_dirty();
        Ok(())
    }

    pub fn get(&self, clone_id: &str) -> Option<CloneRecord> {
        self.state.lock().ok()?.clones.get(clone_id).cloned()
    }

    pub fn find_by_thread_id(&self, thread_id: u64) -> Option<CloneRecord> {
        self.state
            .lock()
            .ok()?
            .clones
            .values()
            .find(|c| c.thread_id == thread_id)
            .cloned()
    }

    pub fn find_active_by_thread_id(&self, thread_id: u64) -> Option<CloneRecord> {
        self.state
            .lock()
            .ok()?
            .clones
            .values()
            .find(|c| c.thread_id == thread_id && c.status == CloneStatus::Active)
            .cloned()
    }

    pub fn list(&self, owner_filter: Option<&str>, include_archived: bool) -> Vec<CloneRecord> {
        let Ok(state) = self.state.lock() else {
            return Vec::new();
        };
        state
            .clones
            .values()
            .filter(|c| {
                (include_archived || c.status == CloneStatus::Active)
                    && owner_filter.is_none_or(|o| c.owner_bot == o)
            })
            .cloned()
            .collect()
    }

    pub fn update_session_and_engine(
        &self,
        clone_id: &str,
        engine: ActiveEngine,
        session_id: Option<&str>,
    ) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        rec.engine = engine;
        rec.last_active_engine = Some(engine);
        if let Some(sid) = session_id.map(str::trim).filter(|s| !s.is_empty()) {
            rec.engine_sessions
                .insert(engine.as_str().to_owned(), sid.to_owned());
        }
        self.persist_locked(&state)
    }

    pub fn clear_engine_session(
        &self,
        clone_id: &str,
        engine: ActiveEngine,
    ) -> Result<Option<String>> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        let prev = rec.engine_sessions.remove(engine.as_str());
        rec.pending_fork = false;
        self.persist_locked(&state)?;
        Ok(prev)
    }

    pub fn rotate_desktop_conversation(
        &self,
        clone_id: &str,
        new_conv: &str,
        new_transcript_path: Option<PathBuf>,
    ) -> Result<(Option<String>, CloneRecord)> {
        let clean = new_conv.trim();
        if clean.is_empty() || !crate::neon::NeonRoot::valid_id(clean) {
            return Err("clone_conversation_invalid");
        }
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        if rec.desktop_actor.is_none() {
            return Err("clone_not_desktop");
        }
        let prev = rec.desktop_conversation.replace(clean.to_owned());
        rec.desktop_transcript_path = new_transcript_path;
        let updated = rec.clone();
        self.persist_locked(&state)?;
        Ok((prev, updated))
    }

    pub fn sync_override_from_slash(
        &self,
        clone_id: &str,
        ov: Option<LaneRuntimeOverride>,
    ) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Ok(());
        };
        if let Some(o) = ov {
            let all_active_none = o.engine.is_none()
                && o.model.is_none()
                && o.planner.is_none()
                && o.effort.is_none()
                && o.fast.is_none();
            if all_active_none {
                rec.engine = ActiveEngine::Agy;
            } else if let Some(e) = o.engine {
                rec.engine = e;
            }
            rec.model = o.model;
            rec.planner = o.planner;
            rec.effort = o.effort;
            rec.fast = o.fast;
            for (k, v) in o.engine_sessions {
                rec.engine_sessions.insert(k, v);
            }
            if o.last_active_engine.is_some() {
                rec.last_active_engine = o.last_active_engine;
            }
        } else {
            rec.engine = ActiveEngine::Agy;
            rec.model = None;
            rec.planner = None;
            rec.effort = None;
            rec.fast = None;
        }
        self.persist_locked(&state)
    }

    pub fn update_watermark(&self, clone_id: &str, msg_id: u64) {
        if let Ok(mut state) = self.state.lock()
            && let Some(rec) = state.clones.get_mut(clone_id)
            && msg_id > rec.watermark
        {
            rec.watermark = msg_id;
            let _ = self.persist_locked(&state);
        }
    }

    pub fn clear_pending_fork(&self, clone_id: &str) {
        if let Ok(mut state) = self.state.lock()
            && let Some(rec) = state.clones.get_mut(clone_id)
            && rec.pending_fork
        {
            rec.pending_fork = false;
            let _ = self.persist_locked(&state);
        }
    }

    pub fn set_transport(
        &self,
        clone_id: &str,
        transport: crate::daemon_config::TransportMode,
    ) -> Result<CloneRecord> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        rec.transport = Some(transport);
        let out = rec.clone();
        self.persist_locked(&state)?;
        Ok(out)
    }

    pub fn find_active_by_desktop_actor(&self, actor: &str) -> Vec<CloneRecord> {
        let Ok(state) = self.state.lock() else {
            return Vec::new();
        };
        state
            .clones
            .values()
            .filter(|c| {
                c.status == CloneStatus::Active && c.desktop_actor.as_deref() == Some(actor)
            })
            .cloned()
            .collect()
    }

    pub fn validate_custom_slug(
        &self,
        daemon: &ValidatedDaemon,
        slug: &str,
        desktop_actor: Option<&str>,
    ) -> Result<String> {
        let clean = slug.trim();
        let valid = !clean.is_empty()
            && clean.len() <= MAX_CLONE_ID_LEN
            && !clean.starts_with('-')
            && !clean.ends_with('-')
            && clean
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if !valid {
            return Err("bad_slug");
        }
        let state = self.state.lock().map_err(|_| "clones_lock")?;
        if state.clones.contains_key(clean) {
            return Err("clone_slug_exists");
        }
        if daemon.bots.contains_key(clean) || daemon.routes.iter().any(|r| r.spec.lane_key == clean)
        {
            return Err("clone_slug_collision");
        }
        if daemon.hot_local_peer(clean).is_some() && desktop_actor != Some(clean) {
            return Err("clone_slug_collision");
        }
        Ok(clean.to_owned())
    }

    pub fn link_peer(&self, daemon: &ValidatedDaemon, peer_a: &str, peer_b: &str) -> Result<()> {
        if peer_a == peer_b {
            return Err("clone_link_self");
        }
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        match (
            state.clones.contains_key(peer_a),
            state.clones.contains_key(peer_b),
        ) {
            (true, true) => {
                let Some(a) = state.clones.get(peer_a) else {
                    return Err("clone_not_found");
                };
                let Some(b) = state.clones.get(peer_b) else {
                    return Err("clone_not_found");
                };
                if a.status != CloneStatus::Active || b.status != CloneStatus::Active {
                    return Err("clone_archived");
                }
                if is_restricted_shared_domain(&a.trust_domain)
                    || is_restricted_shared_domain(&b.trust_domain)
                {
                    return Err("clone_domain_restricted");
                }
                if a.trust_domain != b.trust_domain {
                    return Err("clone_link_domain_mismatch");
                }
                if let Some(a_mut) = state.clones.get_mut(peer_a) {
                    a_mut.linked_clones.insert(peer_b.to_owned());
                }
                if let Some(b_mut) = state.clones.get_mut(peer_b) {
                    b_mut.linked_clones.insert(peer_a.to_owned());
                }
                self.persist_locked(&state)
            }
            (true, false) | (false, true) => {
                let (clone_id, root_id) = if state.clones.contains_key(peer_a) {
                    (peer_a, peer_b)
                } else {
                    (peer_b, peer_a)
                };
                let is_root_bot = daemon.bots.get(root_id).is_some_and(|b| b.enabled)
                    && daemon.actor_solo_channel(root_id).is_some();
                if !is_root_bot {
                    return Err("clone_not_found");
                }
                let root_dom = daemon
                    .actor_trust_domain(root_id)
                    .ok_or("clone_not_found")?;
                let Some(c) = state.clones.get(clone_id) else {
                    return Err("clone_not_found");
                };
                if c.status != CloneStatus::Active {
                    return Err("clone_archived");
                }
                if is_restricted_shared_domain(&c.trust_domain)
                    || is_restricted_shared_domain(root_dom)
                {
                    return Err("clone_domain_restricted");
                }
                if c.trust_domain != root_dom {
                    return Err("clone_link_domain_mismatch");
                }
                if root_id == c.owner_bot {
                    return Ok(());
                }
                if let Some(c_mut) = state.clones.get_mut(clone_id) {
                    c_mut.linked_roots.insert(root_id.to_owned());
                }
                self.persist_locked(&state)
            }
            (false, false) => Err("clone_not_found"),
        }
    }

    pub fn link(&self, clone_a: &str, clone_b: &str) -> Result<()> {
        if clone_a == clone_b {
            return Err("clone_link_self");
        }
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(a) = state.clones.get(clone_a) else {
            return Err("clone_not_found");
        };
        let Some(b) = state.clones.get(clone_b) else {
            return Err("clone_not_found");
        };
        if a.status != CloneStatus::Active || b.status != CloneStatus::Active {
            return Err("clone_archived");
        }
        if is_restricted_shared_domain(&a.trust_domain)
            || is_restricted_shared_domain(&b.trust_domain)
        {
            return Err("clone_domain_restricted");
        }
        if a.trust_domain != b.trust_domain {
            return Err("clone_link_domain_mismatch");
        }
        if let Some(a_mut) = state.clones.get_mut(clone_a) {
            a_mut.linked_clones.insert(clone_b.to_owned());
        }
        if let Some(b_mut) = state.clones.get_mut(clone_b) {
            b_mut.linked_clones.insert(clone_a.to_owned());
        }
        self.persist_locked(&state)
    }

    pub fn unlink(&self, clone_a: &str, clone_b: &str) -> Result<bool> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        if !state.clones.contains_key(clone_a) && !state.clones.contains_key(clone_b) {
            return Err("clone_not_found");
        }
        let mut changed = false;
        if let Some(a) = state.clones.get_mut(clone_a) {
            changed |= a.linked_clones.remove(clone_b);
            changed |= a.linked_roots.remove(clone_b);
        }
        if let Some(b) = state.clones.get_mut(clone_b) {
            changed |= b.linked_clones.remove(clone_a);
            changed |= b.linked_roots.remove(clone_a);
        }
        if changed {
            self.persist_locked(&state)?;
        }
        Ok(changed)
    }

    fn prune_idle_clone_runtime_entries(&self, clone_id: &str) {
        if let Ok(mut map) = self.cancellers.lock()
            && let Some(flag) = map.get(clone_id)
            && !flag.load(Ordering::Acquire)
            && Arc::strong_count(flag) == 1
        {
            map.remove(clone_id);
        }
        if let Ok(mut map) = self.in_flight.lock()
            && let Some(flag) = map.get(clone_id)
            && !flag.load(Ordering::Acquire)
            && Arc::strong_count(flag) == 1
        {
            map.remove(clone_id);
        }
        if let Ok(mut map) = self.in_flight_started.lock()
            && let Some(ts) = map.get(clone_id)
            && Arc::strong_count(ts) == 1
        {
            map.remove(clone_id);
        }
    }

    pub fn archive(&self, clone_id: &str) -> Result<CloneRecord> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        if !state.clones.contains_key(clone_id) {
            return Err("clone_not_found");
        }
        let now = now_epoch_secs();
        let peers: Vec<String> = state
            .clones
            .get_mut(clone_id)
            .map(|rec| {
                rec.status = CloneStatus::Archived;
                rec.archived_epoch = Some(now);
                let removed: Vec<String> = rec.linked_clones.iter().cloned().collect();
                rec.linked_clones.clear();
                rec.linked_roots.clear();
                removed
            })
            .unwrap_or_default();
        for peer_id in peers {
            if let Some(peer) = state.clones.get_mut(&peer_id) {
                peer.linked_clones.remove(clone_id);
            }
        }
        for other in state.clones.values_mut() {
            other.linked_clones.remove(clone_id);
        }
        let out = state
            .clones
            .get(clone_id)
            .cloned()
            .ok_or("clone_not_found")?;
        self.persist_locked(&state)?;
        drop(state);
        self.prune_idle_clone_runtime_entries(clone_id);
        super::federation::notify_topology_dirty();
        Ok(out)
    }

    pub fn archive_if_active(&self, clone_id: &str) -> Result<Option<CloneRecord>> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get(clone_id) else {
            return Err("clone_not_found");
        };
        if rec.status != CloneStatus::Active {
            return Ok(None);
        }
        let now = now_epoch_secs();
        let peers: Vec<String> = state
            .clones
            .get_mut(clone_id)
            .map(|r| {
                r.status = CloneStatus::Archived;
                r.archived_epoch = Some(now);
                let removed: Vec<String> = r.linked_clones.iter().cloned().collect();
                r.linked_clones.clear();
                r.linked_roots.clear();
                removed
            })
            .unwrap_or_default();
        for peer_id in peers {
            if let Some(peer) = state.clones.get_mut(&peer_id) {
                peer.linked_clones.remove(clone_id);
            }
        }
        for other in state.clones.values_mut() {
            other.linked_clones.remove(clone_id);
        }
        let out = state
            .clones
            .get(clone_id)
            .cloned()
            .ok_or("clone_not_found")?;
        self.persist_locked(&state)?;
        drop(state);
        self.prune_idle_clone_runtime_entries(clone_id);
        super::federation::notify_topology_dirty();
        Ok(Some(out))
    }

    pub fn revive(&self, clone_id: &str) -> Result<CloneRecord> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        rec.status = CloneStatus::Active;
        rec.archived_epoch = None;
        let out = rec.clone();
        self.persist_locked(&state)?;
        drop(state);
        super::federation::notify_topology_dirty();
        Ok(out)
    }

    pub fn revive_if_archived(&self, clone_id: &str) -> Result<Option<CloneRecord>> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        if rec.status != CloneStatus::Archived {
            return Ok(None);
        }
        rec.status = CloneStatus::Active;
        rec.archived_epoch = None;
        let out = rec.clone();
        self.persist_locked(&state)?;
        drop(state);
        super::federation::notify_topology_dirty();
        Ok(Some(out))
    }

    pub fn set_standby(
        &self,
        clone_id: &str,
        teleport_id: &str,
        fencing_epoch: u64,
    ) -> Result<CloneRecord> {
        if self.is_in_flight(clone_id) {
            return Err("clone_busy");
        }
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        if rec.status != CloneStatus::Active {
            return Err("clone_not_active");
        }
        rec.status = CloneStatus::Standby;
        rec.teleport_id = Some(teleport_id.to_owned());
        rec.fencing_epoch = fencing_epoch.max(rec.fencing_epoch);
        let out = rec.clone();
        self.persist_locked(&state)?;
        drop(state);
        super::federation::notify_topology_dirty();
        Ok(out)
    }

    pub fn restore_from_standby(
        &self,
        clone_id: &str,
        new_fencing_epoch: u64,
    ) -> Result<CloneRecord> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        if rec.status != CloneStatus::Standby {
            return Err("clone_not_standby");
        }
        if new_fencing_epoch < rec.fencing_epoch {
            return Err("fencing_epoch_stale");
        }
        rec.status = CloneStatus::Active;
        rec.fencing_epoch = new_fencing_epoch;
        let out = rec.clone();
        self.persist_locked(&state)?;
        drop(state);
        super::federation::notify_topology_dirty();
        Ok(out)
    }

    pub fn insert_staged_standby(&self, mut rec: CloneRecord) -> Result<CloneRecord> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        if state.clones.contains_key(&rec.clone_id) {
            return Err("clone_exists");
        }
        rec.status = CloneStatus::Standby;
        rec.pending_ir_hydration = true;
        let out = rec.clone();
        state.clones.insert(rec.clone_id.clone(), rec);
        self.persist_locked(&state)?;
        Ok(out)
    }

    pub fn activate_staged(&self, clone_id: &str, fencing_epoch: u64) -> Result<CloneRecord> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        if rec.status != CloneStatus::Standby {
            return Err("clone_not_standby");
        }
        if fencing_epoch < rec.fencing_epoch {
            return Err("fencing_epoch_stale");
        }
        rec.status = CloneStatus::Active;
        rec.fencing_epoch = fencing_epoch;
        let out = rec.clone();
        self.persist_locked(&state)?;
        drop(state);
        super::federation::notify_topology_dirty();
        Ok(out)
    }

    pub fn deactivate_to_standby(&self, clone_id: &str, fencing_epoch: u64) -> Result<CloneRecord> {
        if self.is_in_flight(clone_id) {
            return Err("clone_busy");
        }
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        if rec.status == CloneStatus::Archived {
            return Err("clone_archived");
        }
        if fencing_epoch < rec.fencing_epoch {
            return Err("fencing_epoch_stale");
        }
        rec.status = CloneStatus::Standby;
        rec.fencing_epoch = fencing_epoch;
        let out = rec.clone();
        self.persist_locked(&state)?;
        drop(state);
        super::federation::notify_topology_dirty();
        Ok(out)
    }

    pub fn archive_from_standby(&self, clone_id: &str) -> Result<CloneRecord> {
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        if !matches!(rec.status, CloneStatus::Standby | CloneStatus::Active) {
            return Err("clone_already_archived");
        }
        rec.status = CloneStatus::Archived;
        rec.archived_epoch = Some(now_epoch_secs());
        let out = rec.clone();
        self.persist_locked(&state)?;
        drop(state);
        self.prune_idle_clone_runtime_entries(clone_id);
        super::federation::notify_topology_dirty();
        Ok(out)
    }

    pub fn set_pending_ir_hydration(&self, clone_id: &str, pending: bool) {
        if let Ok(mut state) = self.state.lock()
            && let Some(rec) = state.clones.get_mut(clone_id)
            && rec.pending_ir_hydration != pending
        {
            rec.pending_ir_hydration = pending;
            let _ = self.persist_locked(&state);
        }
    }

    pub fn begin_thread_sync(&self, thread_id: u64, now: Instant) {
        if let Ok(mut guards) = self.thread_sync_guards.lock() {
            guards.retain(|_, g| now < g.until);
            guards.insert(
                thread_id,
                ThreadSyncGuard {
                    in_progress: true,
                    expected_locked: None,
                    suppress_all_until: None,
                    until: now + Duration::from_secs(15),
                },
            );
        }
    }

    pub fn finish_thread_sync(
        &self,
        thread_id: u64,
        expected_locked: bool,
        brief_unarchive_used: bool,
        now: Instant,
    ) {
        if let Ok(mut guards) = self.thread_sync_guards.lock() {
            guards.retain(|_, g| now < g.until);
            guards.insert(
                thread_id,
                ThreadSyncGuard {
                    in_progress: false,
                    expected_locked: Some(expected_locked),
                    suppress_all_until: brief_unarchive_used
                        .then_some(now + Duration::from_millis(350)),
                    until: now + Duration::from_secs(8),
                },
            );
        }
    }

    pub fn should_suppress_thread_update(
        &self,
        thread_id: u64,
        incoming_locked: bool,
        now: Instant,
    ) -> bool {
        let Ok(guards) = self.thread_sync_guards.lock() else {
            return false;
        };
        let Some(g) = guards.get(&thread_id) else {
            return false;
        };
        if now >= g.until {
            return false;
        }
        if g.in_progress {
            return true;
        }
        if g.suppress_all_until.is_some_and(|u| now < u) {
            return true;
        }
        g.expected_locked == Some(incoming_locked)
    }

    pub fn begin_rename_sync(&self, thread_id: u64, expected_name: &str, now: Instant) {
        if let Ok(mut guards) = self.rename_sync_guards.lock() {
            guards.retain(|_, g| now < g.until);
            guards.insert(
                thread_id,
                RenameSyncGuard {
                    expected_name: expected_name.trim().to_owned(),
                    until: now + Duration::from_secs(15),
                },
            );
        }
    }

    pub fn finish_rename_sync(&self, thread_id: u64, expected_name: &str, now: Instant) {
        if let Ok(mut guards) = self.rename_sync_guards.lock() {
            guards.retain(|_, g| now < g.until);
            guards.insert(
                thread_id,
                RenameSyncGuard {
                    expected_name: expected_name.trim().to_owned(),
                    until: now + Duration::from_secs(8),
                },
            );
        }
    }

    pub fn clear_rename_sync(&self, thread_id: u64) {
        if let Ok(mut guards) = self.rename_sync_guards.lock() {
            guards.remove(&thread_id);
        }
    }

    pub fn should_suppress_rename_event(
        &self,
        thread_id: u64,
        incoming_name: &str,
        now: Instant,
    ) -> bool {
        let Ok(guards) = self.rename_sync_guards.lock() else {
            return false;
        };
        let Some(g) = guards.get(&thread_id) else {
            return false;
        };
        now < g.until && g.expected_name == incoming_name.trim()
    }

    pub fn rename(&self, clone_id: &str, new_name: &str) -> Result<(String, CloneRecord)> {
        let trimmed = new_name.trim();
        if trimmed.is_empty()
            || trimmed.chars().count() > 100
            || trimmed.chars().any(char::is_control)
        {
            return Err("clone_name_invalid");
        }
        let mut state = self.state.lock().map_err(|_| "clones_lock")?;
        let Some(rec) = state.clones.get_mut(clone_id) else {
            return Err("clone_not_found");
        };
        if rec.status != CloneStatus::Active {
            return Err("clone_archived");
        }
        let old_name = std::mem::replace(&mut rec.name, trimmed.to_owned());
        let out = rec.clone();
        self.persist_locked(&state)?;
        drop(state);
        super::cockpit::notify_cockpit_dirty();
        super::federation::notify_topology_dirty();
        Ok((old_name, out))
    }

    pub fn canceller_for(&self, clone_id: &str) -> Arc<AtomicBool> {
        let mut map = self.cancellers.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry(clone_id.to_owned())
                .or_insert_with(|| Arc::new(AtomicBool::new(false))),
        )
    }

    pub fn cancel(&self, clone_id: &str) -> bool {
        let map = self.cancellers.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(flag) = map.get(clone_id) {
            flag.store(true, Ordering::Release);
            true
        } else {
            false
        }
    }

    pub fn in_flight_flag(&self, clone_id: &str) -> Arc<AtomicBool> {
        let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry(clone_id.to_owned())
                .or_insert_with(|| Arc::new(AtomicBool::new(false))),
        )
    }

    pub(crate) fn enter_in_flight(&self, clone_id: &str) -> CloneInFlightGuard {
        let flag = self.in_flight_flag(clone_id);
        let started = {
            let mut map = self
                .in_flight_started
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            Arc::clone(
                map.entry(clone_id.to_owned())
                    .or_insert_with(|| Arc::new(std::sync::atomic::AtomicI64::new(0))),
            )
        };
        flag.store(true, Ordering::Release);
        started.store(now_epoch_secs(), Ordering::Release);
        super::cockpit::notify_cockpit_dirty();
        CloneInFlightGuard { flag, started }
    }

    pub(crate) fn in_flight_started_epoch(&self, clone_id: &str) -> Option<i64> {
        let ep = self
            .in_flight_started
            .lock()
            .ok()?
            .get(clone_id)?
            .load(Ordering::Acquire);
        (ep > 0).then_some(ep)
    }

    pub fn is_in_flight(&self, clone_id: &str) -> bool {
        self.in_flight
            .lock()
            .ok()
            .and_then(|m| m.get(clone_id).map(|f| f.load(Ordering::Acquire)))
            .unwrap_or(false)
    }

    pub fn in_flight_ids(&self) -> Vec<String> {
        self.in_flight
            .lock()
            .map(|m| {
                m.iter()
                    .filter(|(_, flag)| flag.load(Ordering::Acquire))
                    .map(|(id, _)| id.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

pub struct InheritedCloneContext {
    pub parent_channel: Id,
    pub trust_domain: String,
    pub cwd: PathBuf,
    pub add_dirs: Vec<PathBuf>,
    pub system_prompt_file: Option<PathBuf>,
    pub sandbox: bool,
    pub agy_executable: PathBuf,
    pub profile: Id,
    pub worker: Id,
    pub models: Vec<String>,
}

pub(crate) fn fallback_agy_executable(daemon: &ValidatedDaemon) -> PathBuf {
    if let Some(exe) = daemon.config.quota.agy_executable.clone()
        && exe.is_file()
    {
        return exe;
    }
    if let Some(exe) = daemon.routes.iter().find_map(|r| match &r.spec.runtime {
        DaemonRuntimeSpec::Agy { executable, .. } => Some(executable.clone()),
        _ => None,
    }) {
        return exe;
    }
    crate::platform::paths::find_agy_binary().unwrap_or_else(|| PathBuf::from("agy"))
}

pub(crate) fn fallback_agy_ids(
    daemon: &ValidatedDaemon,
    owner_bot_id: Id,
) -> (Id, Id, Vec<String>) {
    if let Some((profile, worker, models)) =
        daemon.routes.iter().find_map(|r| match &r.spec.runtime {
            DaemonRuntimeSpec::Agy {
                profile,
                worker,
                models,
                ..
            } => Some((*profile, *worker, models.clone())),
            _ => None,
        })
    {
        return (profile, worker, models);
    }
    (
        owner_bot_id,
        Id::MIN,
        vec![MODEL.to_owned(), PLANNER.to_owned()],
    )
}

pub fn inherit_owner_context(
    daemon: &ValidatedDaemon,
    owner_bot: &str,
) -> Result<InheritedCloneContext> {
    let route = daemon
        .routes
        .iter()
        .find(|r| {
            r.spec.mode.is_live()
                && r.bot.actor_key == owner_bot
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
        })
        .ok_or("clone_owner_unknown")?;
    if is_restricted_shared_domain(&route.spec.trust_domain) {
        return Err("clone_domain_restricted");
    }
    let agy_executable = fallback_agy_executable(daemon);
    let (fb_profile, fb_worker, fb_models) = fallback_agy_ids(daemon, route.bot.bot);
    match &route.spec.runtime {
        DaemonRuntimeSpec::Agy {
            cwd,
            executable,
            profile,
            worker,
            models,
            add_dirs,
            system_prompt_file,
            sandbox,
            ..
        } => Ok(InheritedCloneContext {
            parent_channel: route.spec.channel,
            trust_domain: route.spec.trust_domain.clone(),
            cwd: cwd.clone(),
            add_dirs: add_dirs.clone(),
            system_prompt_file: system_prompt_file.clone(),
            sandbox: *sandbox,
            agy_executable: executable.clone(),
            profile: *profile,
            worker: *worker,
            models: models.clone(),
        }),
        DaemonRuntimeSpec::Codex { cwd, .. } => Ok(InheritedCloneContext {
            parent_channel: route.spec.channel,
            trust_domain: route.spec.trust_domain.clone(),
            cwd: cwd.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            agy_executable,
            profile: fb_profile,
            worker: fb_worker,
            models: fb_models,
        }),
        DaemonRuntimeSpec::DesktopPull { workspace_root, .. } => {
            let cwd = workspace_root
                .clone()
                .filter(|p| p.is_dir())
                .or_else(crate::platform::paths::user_home_dir)
                .unwrap_or_else(std::env::temp_dir);
            let sys_rules = cwd.join("SYSTEM_RULES.md");
            Ok(InheritedCloneContext {
                parent_channel: route.spec.channel,
                trust_domain: route.spec.trust_domain.clone(),
                cwd,
                add_dirs: Vec::new(),
                system_prompt_file: sys_rules.is_file().then_some(sys_rules),
                sandbox: false,
                agy_executable,
                profile: fb_profile,
                worker: fb_worker,
                models: fb_models,
            })
        }
    }
}

fn is_valid_dynamic_desktop_actor(actor: &str) -> bool {
    let b = actor.as_bytes();
    !b.is_empty()
        && b.len() <= MAX_CLONE_ID_LEN
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-' || *c == b'_')
}

pub(crate) fn resolve_clone_desktop_meta(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> Option<(PathBuf, Option<PathBuf>, Option<PathBuf>)> {
    resolve_clone_desktop_meta_with_overrides(daemon, None, rec)
}

pub(crate) fn resolve_clone_desktop_meta_with_overrides(
    daemon: &ValidatedDaemon,
    overrides: Option<&super::overrides::RuntimeOverridesStore>,
    rec: &CloneRecord,
) -> Option<(PathBuf, Option<PathBuf>, Option<PathBuf>)> {
    let actor = rec.desktop_actor.as_deref()?;
    if let Some((q, tp, ws)) = resolve_desktop_actor_meta(daemon, actor) {
        let ov_tp = overrides.and_then(|store| {
            if let Some(lp) = daemon.hot_local_peer(actor).filter(|p| p.enabled) {
                let ov = store.get(&super::overrides::local_peer_override_key(actor));
                return ov
                    .as_ref()
                    .filter(|o| o.desktop_conversation.is_some())
                    .and_then(|o| {
                        super::overrides::effective_local_peer_desktop_transcript_path(&lp, Some(o))
                    });
            }
            daemon.routes.iter().find_map(|r| {
                if !r.spec.mode.is_live() || r.bot.actor_key != actor {
                    return None;
                }
                let ov = store.get(&r.spec.lane_key)?;
                ov.desktop_conversation.as_ref()?;
                super::overrides::effective_route_desktop_transcript_path(r, Some(&ov))
            })
        });
        return Some((
            q,
            rec.desktop_transcript_path.clone().or(ov_tp).or(tp),
            ws.or_else(|| Some(rec.cwd.clone())),
        ));
    }
    let fallback_tp = rec.desktop_transcript_path.clone().or_else(|| {
        let conv = rec.desktop_conversation.as_deref()?;
        let home = crate::platform::paths::user_home_dir()?;
        super::context_tokens::agy_desktop_transcript_path(&home, conv)
    });
    Some((
        daemon.config.state_dir.join("queues").join(actor),
        fallback_tp,
        Some(rec.cwd.clone()),
    ))
}

pub(crate) fn resolve_actor_conversation(
    daemon: &ValidatedDaemon,
    actor: &str,
    explicit_conv: Option<&str>,
    explicit_transcript: Option<&Path>,
) -> Option<String> {
    resolve_actor_conversation_with_overrides(
        daemon,
        None,
        actor,
        explicit_conv,
        explicit_transcript,
    )
}

pub(crate) fn resolve_actor_conversation_with_overrides(
    daemon: &ValidatedDaemon,
    overrides: Option<&super::overrides::RuntimeOverridesStore>,
    actor: &str,
    explicit_conv: Option<&str>,
    explicit_transcript: Option<&Path>,
) -> Option<String> {
    if let Some(conv) = explicit_conv.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(conv.to_owned());
    }
    if let Some(tp) = explicit_transcript
        && let Some(conv) = crate::daemon_config::extract_conversation_id_from_transcript_path(tp)
    {
        return Some(conv);
    }
    if let Some(lp) = daemon.hot_local_peer(actor)
        && lp.enabled
    {
        let ov = overrides.and_then(|s| s.get(&super::overrides::local_peer_override_key(actor)));
        if let Some(conv) =
            super::overrides::effective_local_peer_desktop_conversation(&lp, ov.as_ref())
        {
            return Some(conv);
        }
    }
    daemon.routes.iter().find_map(|r| {
        if !r.spec.mode.is_live() || r.bot.actor_key != actor {
            return None;
        }
        let ov = overrides.and_then(|s| s.get(&r.spec.lane_key));
        super::overrides::effective_route_desktop_conversation(r, ov.as_ref())
    })
}

pub(crate) fn effective_clone_desktop_conversation(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> Option<String> {
    effective_clone_desktop_conversation_with_overrides(daemon, None, rec)
}

pub(crate) fn effective_clone_desktop_conversation_with_overrides(
    daemon: &ValidatedDaemon,
    overrides: Option<&super::overrides::RuntimeOverridesStore>,
    rec: &CloneRecord,
) -> Option<String> {
    let actor = rec.desktop_actor.as_deref()?;
    resolve_actor_conversation_with_overrides(
        daemon,
        overrides,
        actor,
        rec.desktop_conversation.as_deref(),
        rec.desktop_transcript_path.as_deref(),
    )
}

pub(crate) fn effective_clone_desktop_delivery(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> crate::daemon_config::DesktopDeliveryMode {
    use crate::daemon_config::DesktopDeliveryMode;
    let Some(actor) = rec.desktop_actor.as_deref() else {
        return rec.desktop_delivery;
    };
    if let Some(ov) = daemon.ephemeral_delivery(actor) {
        return ov;
    }
    if rec.desktop_delivery == DesktopDeliveryMode::Push {
        return DesktopDeliveryMode::Push;
    }
    if daemon
        .hot_local_peer(actor)
        .is_some_and(|lp| lp.enabled && lp.delivery == DesktopDeliveryMode::Push)
    {
        return DesktopDeliveryMode::Push;
    }
    if daemon.routes.iter().any(|r| {
        r.spec.mode == crate::daemon_config::LaneMode::Active
            && r.bot.actor_key == actor
            && matches!(
                r.spec.runtime,
                DaemonRuntimeSpec::DesktopPull { delivery, .. }
                    if daemon.effective_route_delivery(&r.spec.lane_key, actor, delivery)
                        == DesktopDeliveryMode::Push
            )
    }) {
        return DesktopDeliveryMode::Push;
    }
    DesktopDeliveryMode::Pull
}

pub(crate) fn effective_clone_desktop_reply_mode(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> crate::daemon_config::DesktopReplyMode {
    use crate::daemon_config::DesktopReplyMode;
    if crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
        return DesktopReplyMode::Manual;
    }
    if rec.desktop_reply_mode == DesktopReplyMode::Auto {
        return DesktopReplyMode::Auto;
    }
    if let Some(actor) = rec.desktop_actor.as_deref()
        && daemon
            .hot_local_peer(actor)
            .is_some_and(|lp| lp.enabled && lp.desktop_reply_mode == DesktopReplyMode::Auto)
    {
        return DesktopReplyMode::Auto;
    }
    DesktopReplyMode::Manual
}

fn actor_has_active_push_source(ctx: &DesktopIpcContext, actor: &str) -> bool {
    use crate::daemon_config::DesktopDeliveryMode;
    if let Some(ov) = ctx.daemon.ephemeral_delivery(actor) {
        return ov == DesktopDeliveryMode::Push;
    }
    if ctx.daemon.routes.iter().any(|r| {
        r.spec.mode == crate::daemon_config::LaneMode::Active
            && r.bot.actor_key == actor
            && matches!(
                r.spec.runtime,
                DaemonRuntimeSpec::DesktopPull { delivery, .. }
                    if ctx.daemon.effective_route_delivery(&r.spec.lane_key, actor, delivery)
                        == DesktopDeliveryMode::Push
            )
    }) {
        return true;
    }
    if ctx
        .daemon
        .hot_local_peer(actor)
        .is_some_and(|lp| lp.enabled && lp.delivery == DesktopDeliveryMode::Push)
    {
        return true;
    }
    ctx.clones
        .find_active_by_desktop_actor(actor)
        .into_iter()
        .any(|c| c.desktop_delivery == DesktopDeliveryMode::Push)
}

pub(crate) fn sync_push_actor_state(ctx: &DesktopIpcContext, actor: &str) {
    if let Some(hub) = ctx.hub.as_ref() {
        hub.set_push_actor(actor, actor_has_active_push_source(ctx, actor));
    }
}

pub(crate) fn resolve_desktop_actor_meta(
    daemon: &ValidatedDaemon,
    actor: &str,
) -> Option<(PathBuf, Option<PathBuf>, Option<PathBuf>)> {
    if let Some(lp) = daemon.hot_local_peer(actor)
        && lp.enabled
    {
        return Some((
            lp.queue_dir.clone(),
            lp.transcript_path.clone(),
            lp.workspace_root.clone(),
        ));
    }
    daemon.routes.iter().find_map(|r| {
        if !r.spec.mode.is_live() || r.bot.actor_key != actor {
            return None;
        }
        match &r.spec.runtime {
            DaemonRuntimeSpec::DesktopPull {
                queue_dir,
                transcript_path,
                workspace_root,
                ..
            } => Some((
                queue_dir.clone(),
                transcript_path.clone(),
                workspace_root.clone(),
            )),
            _ => None,
        }
    })
}

/// Build a synthetic `CompiledRoute` so existing `/status`, `/model`, and `/stop`
/// handlers work unchanged inside Clone Threads.
pub fn synthesize_compiled_route(
    daemon: &ValidatedDaemon,
    rec: &CloneRecord,
) -> Option<CompiledRoute> {
    let mut bot = daemon.bots.get(&rec.owner_bot)?.clone();
    bot.display_name = Some(format!("🧬 {}", rec.name));
    let thread_id = Id::new(rec.thread_id)?;
    let runtime = if let Some(ref actor) = rec.desktop_actor {
        let (queue_dir, transcript_path, ws_opt) = resolve_clone_desktop_meta(daemon, rec)
            .unwrap_or_else(|| {
                (
                    daemon.config.state_dir.join("queues").join(actor),
                    None,
                    Some(rec.cwd.clone()),
                )
            });
        DaemonRuntimeSpec::DesktopPull {
            queue_dir,
            conversation: rec
                .desktop_conversation
                .clone()
                .unwrap_or_else(|| actor.clone()),
            transcript_path,
            workspace_root: ws_opt.or_else(|| Some(rec.cwd.clone())),
            offline_notice_delay_secs: None,
            mirror_desktop_turns: rec.mirror_desktop_turns,
            mirror_scope: rec.mirror_scope,
            delivery: rec.desktop_delivery,
            desktop_reply_mode: rec.desktop_reply_mode,
            desktop_model: rec
                .model
                .as_deref()
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                .map(str::to_owned)
                .or_else(|| {
                    daemon
                        .hot_local_peer(actor)
                        .and_then(|lp| lp.desktop_model)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                }),
        }
    } else {
        let (profile, worker, mut models) = fallback_agy_ids(daemon, bot.bot);
        if let Some(m) = rec
            .model
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
            && !models.iter().any(|existing| existing == m)
        {
            models.insert(0, m.to_owned());
        }
        let agy_exe = fallback_agy_executable(daemon);
        let conv = rec
            .engine_sessions
            .get("agy")
            .cloned()
            .unwrap_or_else(|| PLACEHOLDER_AGY_CONV_ID.to_owned());
        DaemonRuntimeSpec::Agy {
            cwd: rec.cwd.clone(),
            executable: agy_exe,
            conversation: conv,
            profile,
            worker,
            models,
            add_dirs: rec.add_dirs.clone(),
            system_prompt_file: rec.system_prompt_file.clone(),
            sandbox: rec.sandbox,
            transport: rec
                .transport
                .unwrap_or(crate::daemon_config::TransportMode::OneShot),
        }
    };
    let spec = RouteSpec {
        lane_key: rec.clone_id.clone(),
        channel: thread_id,
        bot_actor: rec.owner_bot.clone(),
        trust_domain: rec.trust_domain.clone(),
        mode: if rec.status == CloneStatus::Active {
            LaneMode::Active
        } else {
            LaneMode::Disabled
        },
        model_badge: None,
        surface: RouteSurfaceSpec::PrivateSolo,
        runtime,
    };
    Some(CompiledRoute {
        spec,
        bot,
        collab: None,
    })
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn build_clone_identity_prompt(
    rec: &CloneRecord,
    owner_label: &str,
    locale: crate::i18n::Locale,
) -> String {
    build_clone_identity_prompt_with_policy(
        rec,
        owner_label,
        crate::daemon_config::CloneToRootPolicy::OwnerOnly,
        &[],
        locale,
    )
}

pub fn build_clone_identity_prompt_with_policy(
    rec: &CloneRecord,
    owner_label: &str,
    policy: crate::daemon_config::CloneToRootPolicy,
    allow_roots: &[String],
    locale: crate::i18n::Locale,
) -> String {
    use crate::daemon_config::CloneToRootPolicy;
    let peer_line = match (locale, policy) {
        (crate::i18n::Locale::En, CloneToRootPolicy::OwnerOnly) => format!(
            "Peer routing: you can directly contact your owner (`{}`) and sibling clones; contacting other root bots or foreign clones requires your owner or an explicit `clone link`.",
            rec.owner_bot
        ),
        (crate::i18n::Locale::ZhCn, CloneToRootPolicy::OwnerOnly) => format!(
            "协作路由：你可以直连本尊（`{}`）和同本尊兄弟分身；联系其他本尊或异本尊分身需经本尊转交或先建 `clone link`。",
            rec.owner_bot
        ),
        (crate::i18n::Locale::En, CloneToRootPolicy::Allowlist) => format!(
            "Peer routing: you can directly contact your owner (`{}`), sibling clones, and allowlisted same-domain root bots ({}); contacting foreign clones requires an explicit `clone link`.",
            rec.owner_bot,
            allow_roots.join(", ")
        ),
        (crate::i18n::Locale::ZhCn, CloneToRootPolicy::Allowlist) => format!(
            "协作路由：你可以直连本尊（`{}`）、同本尊兄弟分身及同域白名单本尊（{}）；联系异本尊分身仍需显式 `clone link`。",
            rec.owner_bot,
            allow_roots.join("、")
        ),
        (crate::i18n::Locale::En, CloneToRootPolicy::SameDomain) => {
            "Peer routing: you can directly contact any same-domain non-restricted root bot in 1 hop; contacting foreign clones still requires an explicit `clone link`."
                .to_owned()
        }
        (crate::i18n::Locale::ZhCn, CloneToRootPolicy::SameDomain) => {
            "协作路由：你可以 1 跳直连同域内任意非受限本尊（如反馈或跨助理咨询）；联系其他本尊名下的分身仍需显式 `clone link`。"
                .to_owned()
        }
    };
    match locale {
        crate::i18n::Locale::En => format!(
            "[CLONE_CONTEXT | clone_id={} | owner={}({}) | name={}]\n\
             You are an independent Clone Thread spawned by {} (`{}`) for \"{}\".\n\
             You inherit the same workspace (`{}`), extra directories, and system rules, with an isolated context.\n\
             {peer_line}\n\
             Before archiving, summarize clearly: (1) core results and evidence; (2) pitfalls encountered; (3) reusable skill or workflow improvements for your owner.",
            rec.clone_id,
            rec.owner_bot,
            owner_label,
            rec.name,
            owner_label,
            rec.owner_bot,
            rec.name,
            rec.cwd.display()
        ),
        crate::i18n::Locale::ZhCn => format!(
            "[CLONE_CONTEXT | clone_id={} | owner={}({}) | name={}]\n\
             你是 {}（`{}`）针对「{}」孵化的独立分身（Clone Thread）。\n\
             你继承了本尊同等级的工作目录（`{}`）、附加目录与系统守则权限，上下文与本尊完全独立。\n\
             {peer_line}\n\
             在结案回收前，请务必清晰总结：① 核心成果与证据；② 遇到的踩坑；③ 可沉淀的 Skill / 流程优化建议，供本尊吸收复盘。",
            rec.clone_id,
            rec.owner_bot,
            owner_label,
            rec.name,
            owner_label,
            rec.owner_bot,
            rec.name,
            rec.cwd.display()
        ),
    }
}

/// Match an owner or authorized `trusted_delegates` (`@self_bot`) `MESSAGE_CREATE`
/// frame targeting an active Clone Thread owned by `bot_actor`.
pub fn select_clone_thread_inbound(
    frame: &Value,
    clones: &CloneRegistry,
    guild: Id,
    owner: Id,
    bot_actor: &str,
) -> Option<(CloneRecord, InboundMessage)> {
    select_clone_thread_inbound_inner(frame, None, clones, guild, owner, None, bot_actor)
}

pub fn select_clone_thread_inbound_with_delegates(
    frame: &Value,
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    guild: Id,
    owner: Id,
    bot_id: Id,
    bot_actor: &str,
) -> Option<(CloneRecord, InboundMessage)> {
    select_clone_thread_inbound_inner(
        frame,
        Some(daemon),
        clones,
        guild,
        owner,
        Some(bot_id),
        bot_actor,
    )
}

fn select_clone_thread_inbound_inner(
    frame: &Value,
    daemon: Option<&ValidatedDaemon>,
    clones: &CloneRegistry,
    guild: Id,
    owner: Id,
    bot_id: Option<Id>,
    bot_actor: &str,
) -> Option<(CloneRecord, InboundMessage)> {
    if frame["t"] != "MESSAGE_CREATE" {
        return None;
    }
    let d = &frame["d"];
    if d["guild_id"].as_str()?.parse::<u64>().ok()? != guild.get() {
        return None;
    }
    let ch_id = d["channel_id"].as_str()?.parse::<u64>().ok()?;
    let rec = clones.find_active_by_thread_id(ch_id)?;
    if rec.owner_bot != bot_actor {
        return None;
    }
    if d["author"]["bot"] == true
        || d.get("webhook_id").is_some()
        || !d["edited_timestamp"].is_null()
    {
        return None;
    }
    let author_id = d["author"]["id"].as_str()?.parse::<Id>().ok()?;
    let origin = if author_id == owner {
        InboundOrigin::SoloOwner
    } else if let (Some(dm), Some(bid)) = (daemon, bot_id)
        && dm.is_delegate_for_clone(author_id.get(), &rec.owner_bot, &rec.trust_domain)
        && verify_explicit_bot_mention(d, bid)
    {
        InboundOrigin::SoloDelegate {
            sender_id: author_id,
        }
    } else {
        return None;
    };
    let msg_id = d["id"].as_str()?.parse::<u64>().ok()?;
    if msg_id <= rec.watermark.max(rec.thread_id) {
        return None;
    }
    let content = d["content"].as_str().unwrap_or("").to_owned();
    let msg_type = d["type"].as_u64().unwrap_or(0);
    let reference_id = d
        .pointer("/message_reference/message_id")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<Id>().ok());
    let msg_flags = d["flags"].as_u64().unwrap_or(0);
    let attachments: Vec<crate::lane_runtime::AttachmentMeta> = d["attachments"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    crate::lane_runtime::parse_attachment_meta_with_msg_flags(item, msg_flags)
                })
                .collect()
        })
        .unwrap_or_default();
    if content.trim().is_empty() && attachments.is_empty() {
        return None;
    }
    let msg = InboundMessage {
        channel: Id::new(ch_id)?,
        id: Id::new(msg_id)?,
        content,
        msg_type,
        reference_id,
        attachments,
        origin,
        recovery_replay_attempt: 0,
    };
    Some((rec, msg))
}

pub(crate) fn clone_state_dir(daemon: &ValidatedDaemon, clone_id: &str) -> PathBuf {
    daemon.config.state_dir.join("clones").join(clone_id)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CloneTurnNotifyMode {
    /// Owner posted directly in the Clone Thread: L1 reply (`flags = 0`, `replied_user`)
    /// and L1 failure (`<@owner>`).
    OwnerDirect { reply_to: Id },
    /// Trusted delegate posted `@Bot` in the Clone Thread: L1 reply back to delegate,
    /// failure alerts the delegate (not owner), and Cockpit uses `ClearStaleOnly`.
    DelegateDirect { reply_to: Id, sender_id: Id },
    /// Owner resolved an interactive `ask` prompt or a peer `escalate` woke the clone:
    /// non-silent standalone reply (`flags = 0`, no reply anchor) and L1 failure (`<@owner>`).
    OwnerInteractive,
    /// Authenticated External Voice Ingress turn: references the bot-authored L3 echo with
    /// `replied_user: false` and explicit `mention_owner` so the owner receives an L1 mobile push.
    ExternalIngress { reply_to: Option<Id>, owner_id: u64 },
    /// Background internal choreography (`peer_bus` non-escalate non-handback, `clone spawn` initial brief):
    /// L3 silent reply (`flags = 4096` all segments, zero owner mention).
    /// `alert_owner_on_failure = true` for `clone spawn`, `false` for `peer_bus` (which auto-escalates to initiator).
    BackgroundSilent { alert_owner_on_failure: bool },
    /// Background `peer_bus` handback into a clone: L3 silent (`flags = 4096`, no owner mention),
    /// refreshes an existing unread `ok: true` entry in-place without creating a new unread entry.
    BackgroundHandback,
}

impl CloneTurnNotifyMode {
    pub(crate) fn reply_base_flags(self) -> u64 {
        match self {
            Self::BackgroundSilent { .. } | Self::BackgroundHandback => FLAG_SUPPRESS_NOTIFICATIONS,
            Self::OwnerDirect { .. }
            | Self::DelegateDirect { .. }
            | Self::OwnerInteractive
            | Self::ExternalIngress { .. } => 0,
        }
    }

    pub(crate) fn reply_anchor(self, notify_replied_user: bool) -> Option<(Id, bool)> {
        match self {
            Self::OwnerDirect { reply_to } | Self::DelegateDirect { reply_to, .. } => {
                Some((reply_to, notify_replied_user))
            }
            Self::ExternalIngress { reply_to, .. } => reply_to.map(|id| (id, false)),
            Self::OwnerInteractive | Self::BackgroundSilent { .. } | Self::BackgroundHandback => {
                None
            }
        }
    }

    pub(crate) fn mention_owner(self) -> Option<u64> {
        match self {
            Self::ExternalIngress { owner_id, .. } => Some(owner_id),
            _ => None,
        }
    }

    pub(crate) fn failure_alert_owner(self) -> bool {
        matches!(
            self,
            Self::OwnerDirect { .. }
                | Self::OwnerInteractive
                | Self::ExternalIngress { .. }
                | Self::BackgroundSilent {
                    alert_owner_on_failure: true
                }
        )
    }

    pub(crate) fn failure_mention_user(self, owner_uid: u64) -> Option<u64> {
        match self {
            Self::DelegateDirect { sender_id, .. } => Some(sender_id.get()),
            _ => self.failure_alert_owner().then_some(owner_uid),
        }
    }

    pub(crate) fn failure_flags(self) -> u64 {
        match self {
            Self::DelegateDirect { .. } => 0,
            _ if self.failure_alert_owner() => 0,
            _ => FLAG_SUPPRESS_NOTIFICATIONS,
        }
    }

    pub(crate) fn cockpit_success_policy(self) -> super::cockpit::CockpitCompletionPolicy {
        match self {
            Self::OwnerDirect { .. }
            | Self::OwnerInteractive
            | Self::ExternalIngress { .. }
            | Self::BackgroundSilent {
                alert_owner_on_failure: true,
            } => super::cockpit::CockpitCompletionPolicy::InsertOrRefresh,
            Self::BackgroundHandback => {
                super::cockpit::CockpitCompletionPolicy::RefreshExistingOnly
            }
            Self::DelegateDirect { .. }
            | Self::BackgroundSilent {
                alert_owner_on_failure: false,
            } => super::cockpit::CockpitCompletionPolicy::ClearStaleOnly,
        }
    }
}

fn cleanup_archived_clone_turn(
    api: &DiscordPreview,
    thread_ch: Id,
    clone_id: &str,
    msg_id: u64,
    progress_card: Option<Id>,
    run_ok: bool,
) {
    if let Some(card) = progress_card {
        // Pure DELETE only: never fall back to PATCH/POST because Discord unarchives on edit/post.
        let deleted = api.delete_message(thread_ch, card);
        super::telemetry::record_trace_delete(deleted);
        super::trace_observer::unregister_global_trace(card.get());
    }
    let _ = super::emit(json!({
        "clone_turn_archived_mid_turn": clone_id,
        "msg_id": msg_id,
        "run_ok": run_ok,
    }));
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_clone_turn(
    daemon: &Arc<ValidatedDaemon>,
    clones: &Arc<CloneRegistry>,
    api: &Arc<DiscordPreview>,
    conv_locks: &Arc<ConversationLocks>,
    overrides: &Arc<RuntimeOverridesStore>,
    model_catalog: &Arc<super::model_catalog::ModelCatalogStore>,
    session_pool: &Arc<super::session_pool::EngineSessionPool>,
    live: &Arc<AtomicBool>,
    clone_id: &str,
    msg_id: u64,
    prompt: &str,
    header_note: Option<String>,
    notify_mode: CloneTurnNotifyMode,
) -> Result<(String, Option<Id>)> {
    execute_clone_turn_with_trace_status(
        daemon,
        clones,
        api,
        conv_locks,
        overrides,
        model_catalog,
        session_pool,
        live,
        clone_id,
        msg_id,
        prompt,
        header_note,
        None,
        notify_mode,
    )
}

pub(crate) struct CloneRestartContext {
    pub(crate) msg: Option<InboundMessage>,
    pub(crate) sender_id: u64,
    pub(crate) is_delegate: bool,
    pub(crate) peer_bus: Option<super::restart_recovery::PeerBusRecoveryMeta>,
    pub(crate) recovery_replay_attempt: u8,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_clone_turn_with_peer_recovery(
    daemon: &Arc<ValidatedDaemon>,
    clones: &Arc<CloneRegistry>,
    api: &Arc<DiscordPreview>,
    conv_locks: &Arc<ConversationLocks>,
    overrides: &Arc<RuntimeOverridesStore>,
    model_catalog: &Arc<super::model_catalog::ModelCatalogStore>,
    session_pool: &Arc<super::session_pool::EngineSessionPool>,
    live: &Arc<AtomicBool>,
    clone_id: &str,
    msg_id: u64,
    prompt: &str,
    header_note: Option<String>,
    notify_mode: CloneTurnNotifyMode,
    peer_bus: Option<super::restart_recovery::PeerBusRecoveryMeta>,
    recovery_replay_attempt: u8,
) -> Result<(String, Option<Id>)> {
    let restart_ctx = peer_bus.map(|meta| CloneRestartContext {
        msg: None,
        sender_id: 0,
        is_delegate: false,
        peer_bus: Some(meta),
        recovery_replay_attempt,
    });
    execute_clone_turn_inner(
        daemon,
        clones,
        api,
        conv_locks,
        overrides,
        model_catalog,
        session_pool,
        live,
        clone_id,
        msg_id,
        prompt,
        header_note,
        None,
        notify_mode,
        restart_ctx,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_clone_turn_with_trace_status(
    daemon: &Arc<ValidatedDaemon>,
    clones: &Arc<CloneRegistry>,
    api: &Arc<DiscordPreview>,
    conv_locks: &Arc<ConversationLocks>,
    overrides: &Arc<RuntimeOverridesStore>,
    model_catalog: &Arc<super::model_catalog::ModelCatalogStore>,
    session_pool: &Arc<super::session_pool::EngineSessionPool>,
    live: &Arc<AtomicBool>,
    clone_id: &str,
    msg_id: u64,
    prompt: &str,
    header_note: Option<String>,
    initial_trace_status: Option<String>,
    notify_mode: CloneTurnNotifyMode,
) -> Result<(String, Option<Id>)> {
    execute_clone_turn_inner(
        daemon,
        clones,
        api,
        conv_locks,
        overrides,
        model_catalog,
        session_pool,
        live,
        clone_id,
        msg_id,
        prompt,
        header_note,
        initial_trace_status,
        notify_mode,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_clone_turn_inner(
    daemon: &Arc<ValidatedDaemon>,
    clones: &Arc<CloneRegistry>,
    api: &Arc<DiscordPreview>,
    conv_locks: &Arc<ConversationLocks>,
    overrides: &Arc<RuntimeOverridesStore>,
    model_catalog: &Arc<super::model_catalog::ModelCatalogStore>,
    session_pool: &Arc<super::session_pool::EngineSessionPool>,
    live: &Arc<AtomicBool>,
    clone_id: &str,
    msg_id: u64,
    prompt: &str,
    header_note: Option<String>,
    initial_trace_status: Option<String>,
    notify_mode: CloneTurnNotifyMode,
    restart_ctx: Option<CloneRestartContext>,
) -> Result<(String, Option<Id>)> {
    let rec = clones.get(clone_id).ok_or("clone_not_found")?;
    if rec.status != CloneStatus::Active {
        return Err("clone_archived");
    }
    let thread_ch = Id::new(rec.thread_id).ok_or("clone_thread_invalid")?;
    let synth_id = Id::new(msg_id.max(1)).ok_or("clone_msg_id")?;
    let state_dir = clone_state_dir(daemon, clone_id);
    ensure_private_dir(&state_dir)?;

    let _conv_guard = conv_locks.lock("clone", clone_id);
    let _in_flight_guard = clones.enter_in_flight(clone_id);

    let cancel_flag = clones.canceller_for(clone_id);
    cancel_flag.store(false, Ordering::Release);
    let _cancel_guard = FlagGuard(Arc::clone(&cancel_flag));

    // Re-read latest record inside lock.
    let rec = clones.get(clone_id).ok_or("clone_not_found")?;
    let ov = overrides.get(clone_id);
    let active_engine = ov.as_ref().and_then(|o| o.engine).unwrap_or(rec.engine);
    let last_active = ov
        .as_ref()
        .and_then(|o| o.last_active_engine)
        .or(rec.last_active_engine);
    let existing_sid = ov
        .as_ref()
        .and_then(|o| o.engine_sessions.get(active_engine.as_str()).cloned())
        .or_else(|| rec.engine_sessions.get(active_engine.as_str()).cloned());
    let is_fresh = existing_sid.is_none();

    let owner_label = daemon.actor_display_name(&rec.owner_bot);
    let peer_recovery_guard = restart_ctx
        .as_ref()
        .is_some_and(|r| r.peer_bus.is_some() && r.recovery_replay_attempt > 0)
        && !prompt.trim_start().starts_with("[SYSTEM_RECOVERY]");
    let guarded_prompt = if peer_recovery_guard {
        format!(
            "{}\n\n{prompt}",
            super::restart_recovery::format_recovery_guardrail_prefix(daemon.default_locale)
        )
    } else {
        prompt.to_owned()
    };
    let base_prompt = if is_fresh {
        let pb = daemon.hot_peer_bus();
        format!(
            "{}\n\n{guarded_prompt}",
            build_clone_identity_prompt_with_policy(
                &rec,
                &owner_label,
                pb.clone_to_root_policy,
                &pb.allow_clone_to_roots,
                daemon.default_locale,
            )
        )
    } else {
        guarded_prompt
    };
    let agy_transport = rec
        .transport
        .unwrap_or(crate::daemon_config::TransportMode::OneShot);
    let agy_persistent_fresh = active_engine == ActiveEngine::Agy
        && is_fresh
        && agy_transport == crate::daemon_config::TransportMode::Persistent;
    let source_session_id = last_active.and_then(|prev| {
        ov.as_ref()
            .and_then(|o| o.engine_sessions.get(prev.as_str()).map(String::as_str))
            .or_else(|| rec.engine_sessions.get(prev.as_str()).map(String::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
    });
    let effective_prompt = engines::build_handoff_prompt_with_context(
        &daemon.config.state_dir,
        clone_id,
        active_engine,
        is_fresh,
        last_active,
        if agy_persistent_fresh {
            None
        } else {
            rec.system_prompt_file.as_deref()
        },
        &base_prompt,
        &engines::HandoffContext {
            initial_brief: rec.initial_brief.as_deref(),
            source_session_id,
            codex_home: None,
            cwd: Some(&rec.cwd),
            restricted_or_sandbox: rec.sandbox
                || crate::collab::is_restricted_shared_domain(&rec.trust_domain),
            pending_ir_hydration: rec.pending_ir_hydration,
        },
    )?;

    let progress = ProgressHandle::start_standalone_with_stop(
        Arc::clone(api),
        thread_ch,
        synth_id,
        Some(rec.cwd.clone()),
        header_note.clone(),
        Some(clone_id.to_owned()),
    );
    if let (Some(status), Some(tx)) = (initial_trace_status, progress.sender()) {
        let _ = tx.try_send(crate::live_trace::LiveEvent::EphemeralStatus { text: Some(status) });
    }
    let running = || {
        live.load(Ordering::Acquire)
            && !super::is_hard_stopping()
            && !cancel_flag.load(Ordering::Acquire)
    };
    let cid_owned = clone_id.to_owned();
    let mut requested_model_str = String::new();
    let mut requested_planner_opt: Option<String> = None;
    let mut requested_effort_opt: Option<String> = None;
    let run_result: Result<EngineTurnOutput> = (|| match active_engine {
        ActiveEngine::Agy => {
            let (profile, worker, models) = fallback_agy_ids(
                daemon,
                daemon
                    .bots
                    .get(&rec.owner_bot)
                    .map(|b| b.bot)
                    .ok_or("clone_owner_unknown")?,
            );
            let bot_id = daemon
                .bots
                .get(&rec.owner_bot)
                .map(|b| b.bot)
                .ok_or("clone_owner_unknown")?;
            let agy_exe = fallback_agy_executable(daemon);
            let dynamic_models = model_catalog.all_agy_raw_ids();
            let model_ov = ov
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.model.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Agy)
                        .then_some(rec.model.as_deref())
                        .flatten()
                });
            let planner_ov = ov
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.planner.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Agy)
                        .then_some(rec.planner.as_deref())
                        .flatten()
                });
            let effort_ov = ov
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.effort.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Agy)
                        .then_some(rec.effort.as_deref())
                        .flatten()
                });
            let conv_str = existing_sid.as_deref().unwrap_or(PLACEHOLDER_AGY_CONV_ID);
            let spec = AgyTurnSpec {
                guild: daemon.config.guild,
                owner: daemon.config.owner,
                bot: bot_id,
                channel: thread_ch,
                profile,
                worker,
                conversation: conv_str,
                models: &models,
                executable: &agy_exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                system_prompt_file: if agy_transport
                    == crate::daemon_config::TransportMode::Persistent
                {
                    rec.system_prompt_file.as_deref()
                } else {
                    None // already included in `effective_prompt` for fresh OneShot turns
                },
                sandbox: rec.sandbox,
                model_override: model_ov,
                planner_override: planner_ov,
                effort_override: effort_ov,
                dynamic_models: &dynamic_models,
            };
            let resolved_sel = crate::lane_runtime::resolve_agy_acp_selection(&spec).ok();
            requested_model_str = resolved_sel
                .as_ref()
                .map(|r| r.model.clone())
                .unwrap_or_else(|| model_ov.unwrap_or(crate::neon::MODEL).to_owned());
            requested_planner_opt = resolved_sel
                .as_ref()
                .and_then(|r| r.planner.clone())
                .or_else(|| planner_ov.map(str::to_owned));
            requested_effort_opt = resolved_sel
                .as_ref()
                .and_then(|r| r.effort.clone())
                .or_else(|| effort_ov.map(str::to_owned));
            match agy_transport {
                crate::daemon_config::TransportMode::Persistent => {
                    let sys_append = if is_fresh {
                        crate::lane_runtime::load_system_prompt_prefix(
                            rec.system_prompt_file.as_deref(),
                        )?
                    } else {
                        None
                    };
                    session_pool.run_agy_turn(
                        clone_id,
                        &spec,
                        false,
                        &effective_prompt,
                        existing_sid.as_deref(),
                        rec.pending_fork && active_engine == rec.engine,
                        sys_append.as_deref(),
                        progress.sender(),
                        &running,
                        || {
                            let _ = super::emit(
                                json!({"clone_first_step": cid_owned, "msg_id": msg_id}),
                            );
                        },
                    )
                }
                crate::daemon_config::TransportMode::OneShot => {
                    session_pool.evict_scope_if_idle(clone_id);
                    let (text, conv_id) = run_agy_turn_with_session(
                        &spec,
                        synth_id,
                        &effective_prompt,
                        is_fresh,
                        progress.sender(),
                        &running,
                        || {
                            let _ = super::emit(
                                json!({"clone_first_step": cid_owned, "msg_id": msg_id}),
                            );
                        },
                    )?;
                    let observed_model = crate::lane_runtime::resolve_agy_acp_selection(&spec)
                        .ok()
                        .map(|r| r.model);
                    Ok(EngineTurnOutput {
                        text,
                        session_id: Some(conv_id),
                        observed_model,
                    })
                }
            }
        }
        ActiveEngine::Codex => {
            let exe = engines::resolve_codex_executable(None);
            let model = ov
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Codex)
                        .then_some(rec.model.as_deref())
                        .flatten()
                })
                .unwrap_or(DEFAULT_CODEX_MODEL);
            let effort = ov
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Codex)
                        .then_some(rec.effort.as_deref())
                        .flatten()
                })
                .unwrap_or(DEFAULT_CODEX_EFFORT);
            let fast = ov
                .as_ref()
                .and_then(|o| o.fast)
                .or_else(|| {
                    (rec.engine == ActiveEngine::Codex)
                        .then_some(rec.fast)
                        .flatten()
                })
                .unwrap_or(false);
            requested_model_str = model.to_owned();
            requested_effort_opt = Some(effort.to_owned());
            let spec = CodexTurnSpec {
                executable: &exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                codex_home: None,
                model,
                effort,
                fast,
                sandbox: rec.sandbox,
                restricted: false,
                session_id: existing_sid.as_deref(),
                fork_session: rec.pending_fork && active_engine == rec.engine,
            };
            match rec
                .transport
                .unwrap_or(crate::daemon_config::TransportMode::OneShot)
            {
                crate::daemon_config::TransportMode::Persistent => session_pool.run_codex_turn(
                    clone_id,
                    &spec,
                    &effective_prompt,
                    None,
                    progress.sender(),
                    &running,
                    || {
                        let _ =
                            super::emit(json!({"clone_first_step": cid_owned, "msg_id": msg_id}));
                    },
                ),
                crate::daemon_config::TransportMode::OneShot => {
                    session_pool.evict_scope_if_idle(clone_id);
                    engines::run_codex_turn(
                        &spec,
                        &effective_prompt,
                        progress.sender(),
                        &running,
                        || {
                            let _ = super::emit(
                                json!({"clone_first_step": cid_owned, "msg_id": msg_id}),
                            );
                        },
                    )
                }
            }
        }
        ActiveEngine::Grok => {
            session_pool.evict_scope_if_idle(clone_id);
            let exe = engines::resolve_grok_executable(None);
            let model = ov
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Grok)
                        .then_some(rec.model.as_deref())
                        .flatten()
                })
                .unwrap_or(DEFAULT_GROK_MODEL);
            let effort = ov
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Grok)
                        .then_some(rec.effort.as_deref())
                        .flatten()
                })
                .unwrap_or(DEFAULT_GROK_EFFORT);
            requested_model_str = model.to_owned();
            requested_effort_opt = Some(effort.to_owned());
            let spec = GrokTurnSpec {
                executable: &exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                model,
                effort,
                sandbox: rec.sandbox,
                restricted: false,
                session_id: existing_sid.as_deref(),
                fork_session: rec.pending_fork && active_engine == rec.engine,
            };
            engines::run_grok_turn(
                &spec,
                &effective_prompt,
                progress.sender(),
                &running,
                || {
                    let _ = super::emit(json!({"clone_first_step": cid_owned, "msg_id": msg_id}));
                },
            )
        }
    })();

    let is_silent_no_reply = run_result.as_ref().is_ok_and(|out| {
        let t = out.text.trim();
        t.is_empty() || t.eq_ignore_ascii_case("NO_REPLY") || t.eq_ignore_ascii_case("SILENT")
    });
    let progress_card = progress.finish_with_v2_outcome(run_result.as_ref().err().copied());
    if clones
        .get(clone_id)
        .is_some_and(|r| r.status != CloneStatus::Active)
    {
        cleanup_archived_clone_turn(
            api,
            thread_ch,
            clone_id,
            msg_id,
            progress_card.map(|(card, _, _, _)| card),
            run_result.is_ok(),
        );
        return Err("clone_archived");
    }
    let interrupted_by_restart = run_result.is_err()
        && (super::is_hard_stopping() || super::STOPPING.load(Ordering::Acquire))
        && !cancel_flag.load(Ordering::Acquire);
    let saved_restart_attempt = if interrupted_by_restart && let Some(ref rctx) = restart_ctx {
        let pending = if let Some(ref m) = rctx.msg {
            super::restart_recovery::PendingRestartRecovery {
                version: super::restart_recovery::RESTART_RECOVERY_VERSION,
                msg_id: m.id.get(),
                channel_id: m.channel.get(),
                sender_id: rctx.sender_id,
                msg_type: m.msg_type,
                is_delegate: rctx.is_delegate,
                is_clone: true,
                lane_or_clone_key: clone_id.to_owned(),
                bot_actor: rec.owner_bot.clone(),
                interrupted_epoch: crate::live_trace::now_epoch_secs(),
                replay_count: m.recovery_replay_attempt,
                content: m.content.clone(),
                reference_id: m.reference_id.map(Id::get),
                attachments: m.attachments.clone(),
                trace_card_id: progress_card.as_ref().map(|(c, _, _, _)| c.get()),
                peer_bus: None,
            }
        } else if let Some(ref pb_meta) = rctx.peer_bus
            && matches!(pb_meta.intent.as_str(), "dispatch" | "followup")
        {
            super::restart_recovery::PendingRestartRecovery {
                version: super::restart_recovery::RESTART_RECOVERY_VERSION,
                msg_id,
                channel_id: thread_ch.get(),
                sender_id: 0,
                msg_type: 0,
                is_delegate: false,
                is_clone: true,
                lane_or_clone_key: clone_id.to_owned(),
                bot_actor: rec.owner_bot.clone(),
                interrupted_epoch: crate::live_trace::now_epoch_secs(),
                replay_count: rctx.recovery_replay_attempt,
                content: prompt.to_owned(),
                reference_id: None,
                attachments: Vec::new(),
                trace_card_id: progress_card.as_ref().map(|(c, _, _, _)| c.get()),
                peer_bus: Some(pb_meta.clone()),
            }
        } else {
            return Err("restarting");
        };
        let attempt = pending.replay_count;
        let _ = super::restart_recovery::save_pending_restart(&state_dir, &pending);
        Some(attempt)
    } else {
        None
    };
    if let Some((card, ref summary, ref silent_receipt, ref failure_v2)) = progress_card {
        if run_result.is_ok() {
            if is_silent_no_reply && let Some(receipt) = silent_receipt.as_deref() {
                let _ = api.trace_collapse_v2(thread_ch, synth_id, card, receipt);
            } else {
                let _ = api.trace_delete_or_collapse_v2_by_id(thread_ch, card, summary);
            }
        } else if !interrupted_by_restart && let Some(v2) = failure_v2 {
            let _ = api.trace_finalize_v2(thread_ch, synth_id, card, v2);
        } else if let Some(attempt) = saved_restart_attempt {
            if attempt < super::restart_recovery::RESTART_RECOVERY_MAX_AUTO_REPLAYS {
                let _ = api.trace_collapse_v2(
                    thread_ch,
                    synth_id,
                    card,
                    crate::i18n::restart_auto_resuming_notice(daemon.default_locale),
                );
            } else {
                let rows = super::restart_recovery::build_manual_resume_row(
                    clone_id,
                    msg_id,
                    daemon.default_locale,
                );
                let _ = api.trace_collapse_v2_with_components(
                    thread_ch,
                    synth_id,
                    card,
                    crate::i18n::restart_paused_duplicate_guard_notice(daemon.default_locale),
                    &rows,
                );
            }
        } else {
            let collapse_summary = super::turn::select_collapse_summary_with_context(
                summary,
                interrupted_by_restart,
                header_note.as_deref(),
                daemon.default_locale,
            );
            let _ = api.trace_collapse_v2(thread_ch, synth_id, card, &collapse_summary);
        }
    }
    let out = match run_result {
        Ok(o) => {
            if let Some(pending) = super::restart_recovery::load_pending_restart(&state_dir)
                && pending.msg_id <= msg_id
            {
                super::restart_recovery::clear_pending_restart(&state_dir);
            }
            if let Some(ref vm) = o.observed_model {
                super::telemetry::record_global_clone_verified_model(clone_id, vm);
            }
            o
        }
        Err(reason) => {
            if interrupted_by_restart {
                return Err("restarting");
            }
            if let Some(pending) = super::restart_recovery::load_pending_restart(&state_dir)
                && pending.msg_id <= msg_id
            {
                super::restart_recovery::clear_pending_restart(&state_dir);
            }
            let _ = super::emit(json!({
                "clone_turn_failed": clone_id,
                "owner": rec.owner_bot,
                "engine": active_engine.as_str(),
                "transport": rec
                    .transport
                    .unwrap_or(crate::daemon_config::TransportMode::OneShot)
                    .as_str(),
                "msg_id": msg_id,
                "reason": reason,
            }));
            if !crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
                super::cockpit::record_recent_completion(
                    &rec.owner_bot,
                    rec.thread_id,
                    None,
                    true,
                    false,
                    Some(reason),
                );
            }
            let mention_uid = notify_mode.failure_mention_user(daemon.config.owner.get());
            let notice = crate::lane_runtime::append_owner_subtext_mention(
                crate::lane_runtime::failure_notice_in(reason, daemon.default_locale),
                mention_uid,
            );
            let _ = api.send_standalone_segment(
                thread_ch,
                &notice,
                notify_mode.failure_flags(),
                mention_uid,
                &[],
            );
            return Err(reason);
        }
    };

    let _ = clones.update_session_and_engine(clone_id, active_engine, out.session_id.as_deref());
    if active_engine == rec.engine && rec.pending_fork {
        clones.clear_pending_fork(clone_id);
    }
    let _ = overrides.record_engine_session(
        &[clone_id.to_owned()],
        active_engine,
        out.session_id.as_deref(),
    );
    engines::record_handoff_turn(
        &daemon.config.state_dir,
        clone_id,
        active_engine,
        prompt,
        &out.text,
    );
    engines::consume_handoff_summary(&daemon.config.state_dir, clone_id);
    if rec.pending_ir_hydration {
        clones.set_pending_ir_hydration(clone_id, false);
    }

    let trimmed = out.text.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("NO_REPLY")
        || trimmed.eq_ignore_ascii_case("SILENT")
    {
        if !crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
            let _ = super::cockpit::clear_stale_failure_for_channel(rec.thread_id);
        }
        return Ok((trimmed.to_owned(), None));
    }
    let badge_dec = {
        let scope_key = format!("clone:{clone_id}");
        let now = crate::live_trace::now_epoch_secs();
        let ig = super::image_guard::global_store();
        if let Some(ref store) = ig {
            store.record_activity(&scope_key, now);
        }
        let base = super::model_badge::resolve_headless_executed_badge(
            active_engine,
            &requested_model_str,
            requested_planner_opt.as_deref(),
            requested_effort_opt.as_deref(),
            out.observed_model.as_deref(),
        )
        .map(|executed| {
            let baseline = super::model_badge::format_headless_badge_model(
                active_engine,
                &requested_model_str,
                requested_planner_opt.as_deref(),
                requested_effort_opt.as_deref(),
            );
            super::model_badge::evaluate_turn(
                &scope_key,
                daemon.effective_clone_model_badge(&rec.owner_bot),
                &executed,
                baseline.as_deref(),
                daemon.default_locale,
            )
        });
        let ov_now = overrides.get(clone_id);
        let notice = ig.and_then(|store| {
            super::image_guard::resolve_agy_transcript_for_clone(&rec, ov_now.as_ref()).and_then(
                |tp| {
                    store.evaluate_reply_footer(
                        &scope_key,
                        &tp,
                        false,
                        active_engine == ActiveEngine::Agy,
                        &daemon.hot_media().image_guard,
                        daemon.default_locale,
                        now,
                    )
                },
            )
        });
        super::model_badge::BadgeDecoration::with_footer_notice(base, notice)
    };
    let home_dir = crate::platform::paths::user_home_dir();
    let full_text = match header_note {
        Some(ref hdr) if !hdr.trim().is_empty() => format!("{hdr}\n\n{trimmed}"),
        _ => trimmed.to_owned(),
    };
    let (body_for_render, trailing_dec) =
        if header_note.as_deref().is_some_and(|h| h.starts_with("-# ")) {
            match badge_dec.as_ref() {
                Some(dec) => (
                    super::model_badge::apply_decoration_to_top_header_text(&full_text, dec),
                    None,
                ),
                None => (full_text, None),
            }
        } else {
            (full_text, badge_dec.as_ref())
        };
    let plan = render_for_discord_delivery_with_options(
        &body_for_render,
        &RenderContext {
            engine: active_engine.render_engine(),
            workspace_root: Some(&rec.cwd),
            home_dir: home_dir.as_deref(),
        },
        daemon.default_locale,
        daemon.config.delivery.max_inline_chars,
        daemon.config.delivery.render_diagrams,
    );
    let base_flags = notify_mode.reply_base_flags();
    let reply_anchor = notify_mode.reply_anchor(daemon.config.notify_replied_user);
    if clones
        .get(clone_id)
        .is_some_and(|r| r.status != CloneStatus::Active)
    {
        cleanup_archived_clone_turn(api, thread_ch, clone_id, msg_id, None, true);
        return Err("clone_archived");
    }
    let sent_ids = super::turn::send_standalone_with_options_and_decoration(
        api,
        thread_ch,
        &plan,
        base_flags,
        None,
        notify_mode.mention_owner(),
        reply_anchor,
        trailing_dec,
    )?;
    let first_sent_id = sent_ids.first().copied();
    if !crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
        let summary = super::cockpit::extract_cockpit_summary(trimmed, 36).or_else(|| {
            header_note
                .as_deref()
                .and_then(|h| super::cockpit::extract_cockpit_summary(h, 36))
        });
        super::cockpit::apply_completion_policy(
            notify_mode.cockpit_success_policy(),
            &rec.owner_bot,
            rec.thread_id,
            first_sent_id.map(Id::get),
            true,
            summary.as_deref(),
        );
    }
    if let Some(last) = sent_ids.last() {
        clones.update_watermark(clone_id, last.get());
    }
    // Restrained quick-archive card (#4): only when a clone reply explicitly ends with `[完结]`.
    if crate::lane_runtime::leading_terminal_prefix(trimmed) == Some("[完结]") {
        let loc = daemon.default_locale;
        let line = match loc {
            crate::i18n::Locale::En => format!("-# 🧬 **{}** marked complete", rec.name),
            crate::i18n::Locale::ZhCn => format!("-# 🧬 **{}** 已标注 `[完结]`", rec.name),
        };
        let card = crate::lane_runtime::build_clone_archive_v2_card(clone_id, &line, false, loc);
        if let Some(cid) = api.send_standalone_v2(thread_ch, &card, true) {
            clones.update_watermark(clone_id, cid.get());
        }
    }
    Ok((trimmed.to_owned(), first_sent_id))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_owner_clone_turn(
    daemon: Arc<ValidatedDaemon>,
    clones: Arc<CloneRegistry>,
    api: Arc<DiscordPreview>,
    conv_locks: Arc<ConversationLocks>,
    overrides: Arc<RuntimeOverridesStore>,
    model_catalog: Arc<super::model_catalog::ModelCatalogStore>,
    echo_store: Arc<super::media::TranscriptEchoStore>,
    session_pool: Arc<super::session_pool::EngineSessionPool>,
    ask_store: Arc<super::ask::AskStore>,
    live: Arc<AtomicBool>,
    rec: CloneRecord,
    msg: InboundMessage,
) {
    let (sender_id, is_delegate) = match msg.origin {
        InboundOrigin::SoloDelegate { sender_id } => (sender_id, true),
        _ => (daemon.config.owner, false),
    };
    let cid = rec.clone_id.clone();
    let _ = thread::Builder::new()
        .name(format!("clone-msg-{cid}"))
        .spawn(move || {
            let Some(authoritative) = (match api.fetch_message_resilient(msg.channel, msg.id) {
                Ok(val) => Some(val),
                Err(err) => {
                    let reason = crate::preview::ScopeCheckFailure::Fetch(err).to_diagnostic_json();
                    let _ = super::emit(json!({
                        "authoritative_readback_failed": msg.id,
                        "channel": msg.channel,
                        "clone_id": cid,
                        "reason": reason["reason"],
                    }));
                    if !is_delegate
                        && matches!(
                            err,
                            crate::preview::ScopeFetchError::Transient
                                | crate::preview::ScopeFetchError::RateLimited
                        )
                    {
                        let notice =
                            crate::i18n::transient_scope_error_notice(daemon.default_locale);
                        let _ = api.send_standalone_segment(msg.channel, notice, 0, None, &[]);
                    }
                    None
                }
            }) else {
                return;
            };
            if !verify_authoritative_matches(&authoritative, &msg) {
                return;
            }
            if authoritative["author"]["id"].as_str() != Some(sender_id.to_string().as_str())
                || authoritative["author"]["bot"] == true
            {
                return;
            }
            let Some(owner_bot_id) = daemon.bots.get(&rec.owner_bot).map(|b| b.bot) else {
                return;
            };
            if is_delegate && !verify_explicit_bot_mention(&authoritative, owner_bot_id) {
                return;
            }
            if is_delegate {
                let mut evt = json!({
                    "delegate_turn_started": msg.id,
                    "clone_id": cid,
                    "bot": rec.owner_bot,
                    "channel": msg.channel,
                    "sender_id": sender_id,
                    "acting_user": sender_id,
                    "resource_owner": daemon.config.owner,
                });
                if let Some(lbl) = daemon.delegate_label(sender_id.get()) {
                    evt["delegate_label"] = json!(lbl);
                }
                let _ = super::emit(evt);
            }
            let state_dir = clone_state_dir(&daemon, &cid);
            let entered_phase = if msg.recovery_replay_attempt == 0 {
                "entered".to_owned()
            } else {
                format!("entered-r{}", msg.recovery_replay_attempt)
            };
            if !matches!(
                crate::lane_runtime::reserve_turn_phase(&state_dir, msg.id, &entered_phase),
                Ok(true)
            ) {
                return;
            }
            if let Some(pending) = super::restart_recovery::load_pending_restart(&state_dir)
                && msg.id.get() > pending.msg_id
            {
                super::restart_recovery::clear_pending_restart(&state_dir);
            }
            let saved = if msg.attachments.is_empty() {
                Vec::new()
            } else {
                download_attachments(&state_dir, msg.id, &msg.attachments)
            };
            if let Some(notice) =
                attachment_only_failure_notice(&msg.content, &saved, daemon.default_locale)
            {
                let _ = api.send_reply_segment(
                    msg.channel,
                    msg.id,
                    &notice,
                    0,
                    daemon.config.notify_replied_user,
                    &[],
                );
                clones.update_watermark(&cid, msg.id.get());
                let _ = super::emit(json!({
                    "clone_attachment_rejected": cid,
                    "msg_id": msg.id,
                    "failures": crate::lane_runtime::summarize_attachment_failures(&saved),
                }));
                return;
            }
            let bot_label = format!("🧬 {}", rec.name);
            let del_labels = daemon.delegate_label_map();
            let quote = msg.reference_id.and_then(|ref_id| {
                let ref_msg = api.fetch_message_optional(msg.channel, ref_id)?;
                Some(format_quote_block_with_delegates(
                    &ref_msg,
                    daemon.config.owner,
                    owner_bot_id,
                    Some(&bot_label),
                    &del_labels,
                ))
            });
            let media_cfg = daemon.hot_media();
            let media_batch = super::media::preprocess_downloaded_attachments(
                &media_cfg,
                &state_dir,
                &saved,
                || {
                    if let Some(tid) = Id::new(rec.thread_id) {
                        let _ = api.trigger_typing(tid);
                    }
                },
            );
            super::media::retain::retain_batch_async(
                &media_cfg,
                &daemon.config.state_dir,
                "discord",
                &rec.clone_id,
                msg.id.get(),
                &media_batch,
            );
            let stt_trace_preview = if media_cfg.audio.echo_transcript
                == crate::daemon_config::EchoTranscriptMode::Trace
            {
                media_batch.primary_transcript.as_deref().map(|t| {
                    super::media::format_trace_transcript_preview(t, daemon.default_locale)
                })
            } else {
                None
            };
            let raw_prompt_inner = build_prompt_with_media_in(
                &msg.content,
                quote.as_deref(),
                &media_batch.items,
                daemon.default_locale,
            );
            let raw_prompt = if msg.recovery_replay_attempt > 0 {
                format!(
                    "{}\n\n{raw_prompt_inner}",
                    super::restart_recovery::format_recovery_guardrail_prefix(
                        daemon.default_locale
                    )
                )
            } else {
                raw_prompt_inner
            };
            let prompt = if is_delegate {
                let speaker = resolve_delegate_display_label(
                    daemon.delegate_label(sender_id.get()),
                    &authoritative,
                    sender_id,
                );
                let prefix = format_delegate_prompt_prefix(
                    sender_id,
                    &speaker,
                    daemon.config.owner,
                    daemon.default_locale,
                );
                format!("{prefix}\n\n{raw_prompt}")
            } else {
                raw_prompt
            };
            if msg.recovery_replay_attempt == 0
                && !is_delegate
                && session_pool.has_active_turn(&cid)
                && super::codex_app_server::can_attempt_owner_steer(
                    true,
                    &rec.trust_domain,
                    true,
                    rec.thread_id,
                    &ask_store,
                    Instant::now(),
                )
                && session_pool.try_steer(&cid, &prompt, daemon.default_locale)
                    == super::persistent_watchdog::SteerOutcome::Steered
            {
                if media_batch.any_audio_attempted {
                    let wh_target = super::media::webhook_echo::is_owner_inbound_origin(
                        &msg.origin,
                        daemon.config.owner,
                    )
                    .then(|| {
                        super::media::webhook_echo::OwnerTranscriptWebhookTarget {
                            actor_key: &rec.owner_bot,
                            owner_id: daemon.config.owner,
                            parent_channel: Id::new(rec.parent_channel).unwrap_or(msg.channel),
                            thread_id: Some(msg.channel),
                        }
                    });
                    super::media::emit_transcript_echo_if_needed(
                        &api,
                        &echo_store,
                        msg.channel,
                        msg.id,
                        media_cfg.audio.echo_transcript,
                        media_batch.primary_audio.as_ref(),
                        true,
                        daemon.default_locale,
                        wh_target,
                    );
                }
                clones.update_watermark(&cid, msg.id.get());
                if let Some(tid) = Id::new(rec.thread_id) {
                    let _ =
                        api.add_reaction(tid, msg.id, super::persistent_watchdog::STEER_ACK_EMOJI);
                }
                let _ = super::emit(json!({"clone_steered": cid, "msg_id": msg.id}));
                return;
            }
            if media_batch.any_audio_attempted && msg.recovery_replay_attempt == 0 {
                let wh_target = super::media::webhook_echo::is_owner_inbound_origin(
                    &msg.origin,
                    daemon.config.owner,
                )
                .then(|| {
                    super::media::webhook_echo::OwnerTranscriptWebhookTarget {
                        actor_key: &rec.owner_bot,
                        owner_id: daemon.config.owner,
                        parent_channel: Id::new(rec.parent_channel).unwrap_or(msg.channel),
                        thread_id: Some(msg.channel),
                    }
                });
                super::media::emit_transcript_echo_if_needed(
                    &api,
                    &echo_store,
                    msg.channel,
                    msg.id,
                    media_cfg.audio.echo_transcript,
                    media_batch.primary_audio.as_ref(),
                    false,
                    daemon.default_locale,
                    wh_target,
                );
            }
            clones.update_watermark(&cid, msg.id.get());
            let notify_mode = if is_delegate {
                CloneTurnNotifyMode::DelegateDirect {
                    reply_to: msg.id,
                    sender_id,
                }
            } else {
                CloneTurnNotifyMode::OwnerDirect { reply_to: msg.id }
            };
            let _ = execute_clone_turn_inner(
                &daemon,
                &clones,
                &api,
                &conv_locks,
                &overrides,
                &model_catalog,
                &session_pool,
                &live,
                &cid,
                msg.id.get(),
                &prompt,
                None,
                stt_trace_preview,
                notify_mode,
                Some(CloneRestartContext {
                    recovery_replay_attempt: msg.recovery_replay_attempt,
                    msg: Some(msg),
                    sender_id: sender_id.get(),
                    is_delegate,
                    peer_bus: None,
                }),
            );
        });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_owner_clone_desktop_proxy_turn(
    daemon: Arc<ValidatedDaemon>,
    clones: Arc<CloneRegistry>,
    api: Arc<DiscordPreview>,
    desktop_hub: Arc<crate::desktop_pull::DesktopHub>,
    echo_store: Arc<super::media::TranscriptEchoStore>,
    rec: CloneRecord,
    msg: InboundMessage,
) {
    let Some(desktop_actor) = rec.desktop_actor.clone() else {
        return;
    };
    let (sender_id, is_delegate) = match msg.origin {
        InboundOrigin::SoloDelegate { sender_id } => (sender_id, true),
        _ => (daemon.config.owner, false),
    };
    let cid = rec.clone_id.clone();
    let _ = thread::Builder::new()
        .name(format!("clone-dpx-{cid}"))
        .spawn(move || {
            let Some(authoritative) = (match api.fetch_message_resilient(msg.channel, msg.id) {
                Ok(val) => Some(val),
                Err(err) => {
                    let reason = crate::preview::ScopeCheckFailure::Fetch(err).to_diagnostic_json();
                    let _ = super::emit(json!({
                        "authoritative_readback_failed": msg.id,
                        "channel": msg.channel,
                        "clone_id": cid,
                        "reason": reason["reason"],
                    }));
                    if !is_delegate
                        && matches!(
                            err,
                            crate::preview::ScopeFetchError::Transient
                                | crate::preview::ScopeFetchError::RateLimited
                        )
                    {
                        let notice =
                            crate::i18n::transient_scope_error_notice(daemon.default_locale);
                        let _ = api.send_standalone_segment(msg.channel, notice, 0, None, &[]);
                    }
                    None
                }
            }) else {
                return;
            };
            if !verify_authoritative_matches(&authoritative, &msg) {
                return;
            }
            if authoritative["author"]["id"].as_str() != Some(sender_id.to_string().as_str())
                || authoritative["author"]["bot"] == true
            {
                return;
            }
            let Some(owner_bot_id) = daemon.bots.get(&rec.owner_bot).map(|b| b.bot) else {
                return;
            };
            if is_delegate && !verify_explicit_bot_mention(&authoritative, owner_bot_id) {
                return;
            }
            if is_delegate {
                let mut evt = json!({
                    "delegate_turn_started": msg.id,
                    "clone_id": cid,
                    "bot": rec.owner_bot,
                    "channel": msg.channel,
                    "sender_id": sender_id,
                    "acting_user": sender_id,
                    "resource_owner": daemon.config.owner,
                    "desktop_proxy": true,
                });
                if let Some(lbl) = daemon.delegate_label(sender_id.get()) {
                    evt["delegate_label"] = json!(lbl);
                }
                let _ = super::emit(evt);
            }
            let state_dir = clone_state_dir(&daemon, &cid);
            let saved = if msg.attachments.is_empty() {
                Vec::new()
            } else {
                download_attachments(&state_dir, msg.id, &msg.attachments)
            };
            if let Some(notice) =
                attachment_only_failure_notice(&msg.content, &saved, daemon.default_locale)
            {
                let _ = api.send_reply_segment(
                    msg.channel,
                    msg.id,
                    &notice,
                    0,
                    daemon.config.notify_replied_user,
                    &[],
                );
                clones.update_watermark(&cid, msg.id.get());
                let _ = super::emit(json!({
                    "clone_attachment_rejected": cid,
                    "msg_id": msg.id,
                    "failures": crate::lane_runtime::summarize_attachment_failures(&saved),
                }));
                return;
            }
            let bot_label = format!("🧬 {}", rec.name);
            let del_labels = daemon.delegate_label_map();
            let quote = msg.reference_id.and_then(|ref_id| {
                let ref_msg = api.fetch_message_optional(msg.channel, ref_id)?;
                Some(format_quote_block_with_delegates(
                    &ref_msg,
                    daemon.config.owner,
                    owner_bot_id,
                    Some(&bot_label),
                    &del_labels,
                ))
            });
            let media_cfg = daemon.hot_media();
            let media_batch = super::media::preprocess_downloaded_attachments(
                &media_cfg,
                &state_dir,
                &saved,
                || {
                    if let Some(tid) = Id::new(rec.thread_id) {
                        let _ = api.trigger_typing(tid);
                    }
                },
            );
            if media_batch.any_audio_attempted && msg.recovery_replay_attempt == 0 {
                let wh_target = super::media::webhook_echo::is_owner_inbound_origin(
                    &msg.origin,
                    daemon.config.owner,
                )
                .then(|| {
                    super::media::webhook_echo::OwnerTranscriptWebhookTarget {
                        actor_key: &rec.owner_bot,
                        owner_id: daemon.config.owner,
                        parent_channel: Id::new(rec.parent_channel).unwrap_or(msg.channel),
                        thread_id: Some(msg.channel),
                    }
                });
                super::media::emit_transcript_echo_if_needed(
                    &api,
                    &echo_store,
                    msg.channel,
                    msg.id,
                    media_cfg.audio.echo_transcript,
                    media_batch.primary_audio.as_ref(),
                    false,
                    daemon.default_locale,
                    wh_target,
                );
            }
            super::media::retain::retain_batch_async(
                &media_cfg,
                &daemon.config.state_dir,
                "discord",
                &rec.clone_id,
                msg.id.get(),
                &media_batch,
            );
            let trace_header_note = if media_cfg.audio.echo_transcript
                == crate::daemon_config::EchoTranscriptMode::Trace
            {
                media_batch.primary_transcript.as_deref().map(|t| {
                    super::media::format_trace_transcript_header_note(t, daemon.default_locale)
                })
            } else {
                None
            };
            let effective_content = if msg.content.trim().is_empty() {
                media_batch
                    .primary_transcript
                    .clone()
                    .unwrap_or_else(|| msg.content.clone())
            } else {
                msg.content.clone()
            };
            let raw_prompt = build_prompt_with_media_in(
                &msg.content,
                quote.as_deref(),
                &media_batch.items,
                daemon.default_locale,
            );
            let (prompt, sender_label) = if is_delegate {
                let speaker = resolve_delegate_display_label(
                    daemon.delegate_label(sender_id.get()),
                    &authoritative,
                    sender_id,
                );
                let prefix = format_delegate_prompt_prefix(
                    sender_id,
                    &speaker,
                    daemon.config.owner,
                    daemon.default_locale,
                );
                (format!("{prefix}\n\n{raw_prompt}"), speaker)
            } else {
                (raw_prompt, "Owner".to_owned())
            };
            clones.update_watermark(&cid, msg.id.get());
            let (_, transcript_path, ws_opt) = resolve_clone_desktop_meta(&daemon, &rec)
                .unwrap_or((PathBuf::new(), None, Some(rec.cwd.clone())));
            let item = crate::desktop_pull::DesktopQueueItem {
                seq: 0,
                bot: desktop_actor,
                lane_key: cid,
                guild: daemon.config.guild.get(),
                channel: rec.thread_id,
                channel_alias: Some(rec.clone_id.clone()),
                msg_id: msg.id.get(),
                reference_id: msg.reference_id.map(Id::get),
                received_epoch: now_epoch_secs(),
                sender_id: sender_id.get(),
                sender_is_bot: false,
                sender_actor: None,
                sender_label,
                content: effective_content,
                prompt,
                is_collab: false,
                deliver_to_home: false,
                one_way_wakeup: false,
                hop: 0,
                effective_max_hops: 0,
                chain_root: msg.id.get(),
                trace_channel: rec.thread_id,
                trace_card_id: None,
                offline_notified: false,
                ping_owner_on_reply: false,
            };
            let _ = desktop_hub.enqueue_inbound(
                item,
                api,
                transcript_path,
                ws_opt.or_else(|| Some(rec.cwd.clone())),
                trace_header_note,
                crate::desktop_pull::DEFAULT_OFFLINE_NOTICE_DELAY,
            );
        });
}

fn add_owner_to_clone_thread(api: &DiscordPreview, thread_id: Id, owner_id: Id, op: &str) {
    if let Err(err) = api.add_thread_member(thread_id, owner_id) {
        let _ = super::emit(json!({
            "clone_thread_member_warn": true,
            "op": op,
            "thread_id": thread_id.get(),
            "owner": owner_id.get(),
            "error": err,
        }));
    }
}

fn sync_desktop_conversation_annotations_async(
    ctx: &Arc<DesktopIpcContext>,
    rec: &CloneRecord,
    title: Option<String>,
    archived: Option<bool>,
) {
    if rec.desktop_actor.is_none() || (title.is_none() && archived.is_none()) {
        return;
    }
    let Some(hub) = ctx.hub.as_ref().cloned() else {
        return;
    };
    if !hub.is_sidecar_healthy() {
        return;
    }
    let Some(conversation_id) =
        effective_clone_desktop_conversation_with_overrides(&ctx.daemon, Some(&ctx.overrides), rec)
    else {
        return;
    };
    let clone_id = rec.clone_id.clone();
    let _ = thread::Builder::new()
        .name(format!("desktop-sync-{clone_id}"))
        .spawn(move || {
            let cmd = crate::desktop_pull::SidecarCommandKind::UpdateConversation {
                conversation_id: conversation_id.clone(),
                title,
                archived,
            };
            match hub.execute_sidecar_command(cmd, Duration::from_secs(10)) {
                Ok(_) => {
                    let _ = super::emit(json!({
                        "desktop_conv_sync_ok": clone_id,
                        "conversation_id": conversation_id,
                    }));
                }
                Err(err) => {
                    let _ = super::emit(json!({
                        "desktop_conv_sync_warn": clone_id,
                        "conversation_id": conversation_id,
                        "error": err,
                    }));
                }
            }
        });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_clone_spawn(
    ctx: &Arc<DesktopIpcContext>,
    owner: &str,
    name: &str,
    engine_raw: &str,
    model_opt: Option<&str>,
    effort_opt: Option<&str>,
    auto_archive_mins_opt: Option<u32>,
    transport_opt: Option<&str>,
    desktop: bool,
    project_id_opt: Option<&str>,
    mirror_desktop_turns: bool,
    mirror_scope_opt: Option<&str>,
    brief: &str,
) -> Value {
    let res: Result<Value> = (|| {
        let owner = owner.trim();
        let name = strip_archived_title_prefix(name);
        let brief = brief.trim();
        if name.is_empty() || name.chars().count() > 100 || name.chars().any(char::is_control) {
            return Err("clone_name_invalid");
        }
        if brief.is_empty() {
            return Err("missing_brief");
        }
        let auto_archive_mins = match auto_archive_mins_opt {
            Some(v) if !is_valid_auto_archive_mins(v) => return Err("bad_auto_archive"),
            Some(v) => v,
            None => DEFAULT_THREAD_AUTO_ARCHIVE_MINS,
        };
        if desktop {
            if effort_opt.is_some() || transport_opt.is_some() {
                return Err("desktop_spawn_flag_conflict");
            }
            let mirror_scope = match mirror_scope_opt {
                Some(raw) => {
                    crate::daemon_config::MirrorScope::parse(raw).ok_or("bad_mirror_scope")?
                }
                None => crate::daemon_config::MirrorScope::default(),
            };
            let clean_project_opt = match project_id_opt.map(str::trim).filter(|s| !s.is_empty()) {
                Some(pid) => {
                    if pid.len() > 128 || pid.chars().any(char::is_control) {
                        return Err("bad_project_id");
                    }
                    Some(pid.to_owned())
                }
                None => None,
            };
            let inherited = inherit_owner_context(&ctx.daemon, owner)?;
            let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
            if !hub.is_sidecar_healthy() {
                return Err("sidecar_offline");
            }
            let api = ctx
                .clients
                .get(owner)
                .cloned()
                .ok_or("clone_owner_offline")?;

            // Inherit projectId / environmentId from owner's desktop conversation when omitted.
            let (project_id, environment_id) = if let Some(pid) = clean_project_opt {
                (Some(pid), None)
            } else if let Some(owner_conv) = resolve_actor_conversation_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                owner,
                None,
                None,
            ) {
                match hub.execute_sidecar_command(
                    crate::desktop_pull::SidecarCommandKind::GetConversation {
                        conversation_id: owner_conv,
                    },
                    Duration::from_secs(6),
                ) {
                    Ok(info) => (
                        info.get("project_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned),
                        info.get("environment_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned),
                    ),
                    Err(_) => (None, None),
                }
            } else {
                (None, None)
            };

            let clone_id = ctx.clones.generate_clone_id(&ctx.daemon, owner);
            let thread_id = api
                .create_thread(inherited.parent_channel, &name, auto_archive_mins)
                .ok_or("discord_thread_create_failed")?;
            add_owner_to_clone_thread(&api, thread_id, ctx.daemon.config.owner, "spawn");

            let owner_label = ctx.daemon.actor_display_name(owner);
            let intro = match ctx.daemon.default_locale {
                crate::i18n::Locale::En => format!(
                    "-# 🧬 Desktop clone spawned · `{clone_id}` · owner {owner_label} · desktop_push\n**Brief**\n{brief}"
                ),
                crate::i18n::Locale::ZhCn => format!(
                    "-# 🧬 桌面分身已孵化 · `{clone_id}` · 归属 {owner_label} · desktop_push\n**派单背景**\n{brief}"
                ),
            };
            let first_msg = api.send_standalone_segment(
                thread_id,
                &intro,
                FLAG_SUPPRESS_NOTIFICATIONS,
                None,
                &[],
            );
            let trigger_id = first_msg.map(Id::get).unwrap_or(thread_id.get());

            // Finding #2 invariant: CreateConversation MUST carry a non-empty prompt so
            // subsequent agentapi send-message (without --as-user) wakes the session reliably.
            let bootstrap_prompt = format!(
                "{} | kind=clone_spawn | clone={clone_id} | owner={owner} | thread={thread_id}]\n\
You are BatonBird desktop clone `{clone_id}` (owner `{owner}`, Discord thread `{thread_id}`). \
Delivery mode is `desktop_push`: reply via `batonbird send {clone_id} --stdin` or \
`batonbird reply {clone_id} --reply-to <msg_id> --stdin`, and finish turns directly without running `batonbird wait`.\n\n\
**Brief**\n{brief}",
                super::sidecar::BOOTSTRAP_PROMPT_MARKER
            );
            let created = match hub.execute_sidecar_command(
                crate::desktop_pull::SidecarCommandKind::CreateConversation {
                    project_id: project_id.clone(),
                    environment_id: environment_id.clone(),
                    title: Some(name.clone()),
                    tags: vec![
                        "batonbird".to_owned(),
                        format!("owner:{owner}"),
                        format!("clone:{clone_id}"),
                    ],
                    model: model_opt.map(str::to_owned),
                    prompt: bootstrap_prompt,
                },
                Duration::from_secs(25),
            ) {
                Ok(v) => v,
                Err(_) => {
                    let _ = archive_and_rename_thread(&api, thread_id, &name, None);
                    return Err("desktop_conversation_create_failed");
                }
            };
            let conv_id = created
                .get("conversation_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| crate::neon::NeonRoot::valid_id(s))
                .ok_or("desktop_conversation_create_failed")?
                .to_owned();
            let resolved_project_id = created
                .get("project_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or(project_id);
            let desktop_transcript_path = crate::platform::paths::user_home_dir()
                .and_then(|h| super::context_tokens::agy_desktop_transcript_path(&h, &conv_id));
            let q_dir = ctx.daemon.config.state_dir.join("queues").join(&clone_id);
            hub.ensure_queue(&clone_id, &q_dir)?;

            let initial_brief = Some(crate::live_trace::redact_and_clip(
                brief,
                Some(&inherited.cwd),
                1500,
            ));
            let rec = CloneRecord {
                clone_id: clone_id.clone(),
                owner_bot: owner.to_owned(),
                parent_channel: inherited.parent_channel.get(),
                thread_id: thread_id.get(),
                name: name.to_owned(),
                engine: ActiveEngine::Agy,
                model: model_opt.map(str::to_owned),
                planner: None,
                effort: None,
                fast: None,
                trust_domain: inherited.trust_domain,
                status: CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: inherited.cwd,
                add_dirs: inherited.add_dirs,
                system_prompt_file: inherited.system_prompt_file,
                sandbox: inherited.sandbox,
                linked_clones: BTreeSet::new(),
                linked_roots: BTreeSet::new(),
                created_epoch: now_epoch_secs(),
                archived_epoch: None,
                watermark: trigger_id,
                desktop_actor: Some(clone_id.clone()),
                desktop_conversation: Some(conv_id.clone()),
                desktop_transcript_path,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns,
                mirror_scope,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Push,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            };
            ctx.clones.insert(rec.clone())?;
            sync_push_actor_state(ctx, &clone_id);
            hub.notify_sidecar();
            let name_warnings = clone_name_warnings_for(ctx, &rec);
            let mut resp = json!({
                "ok": true,
                "mode": "desktop_push",
                "clone": rec,
                "conversation_id": conv_id,
                "project_id": resolved_project_id,
                "thread_url": crate::lane_runtime::discord_jump_url(ctx.daemon.config.guild, thread_id, thread_id),
            });
            if !name_warnings.is_empty() {
                resp["name_warnings"] = json!(name_warnings);
            }
            return Ok(resp);
        }
        let explicit_transport = match transport_opt {
            Some(raw) => {
                Some(crate::daemon_config::TransportMode::parse(raw).ok_or("bad_transport")?)
            }
            None => None,
        };
        let engine = ActiveEngine::parse(engine_raw).ok_or("clone_engine_invalid")?;
        let transport = resolve_clone_transport(engine, false, explicit_transport);
        if let Some(e) = effort_opt
            && !is_valid_effort(e)
        {
            return Err("clone_effort_invalid");
        }
        if engine == ActiveEngine::Grok
            && let Some(m) = model_opt
            && !crate::neon::is_allowed_grok_model(m.trim())
        {
            return Err("grok_model_not_allowed");
        }
        let inherited = inherit_owner_context(&ctx.daemon, owner)?;
        let api = ctx
            .clients
            .get(owner)
            .cloned()
            .ok_or("clone_owner_offline")?;
        let thread_id = api
            .create_thread(inherited.parent_channel, &name, auto_archive_mins)
            .ok_or("discord_thread_create_failed")?;
        add_owner_to_clone_thread(&api, thread_id, ctx.daemon.config.owner, "spawn");
        let clone_id = ctx.clones.generate_clone_id(&ctx.daemon, owner);
        let (model, planner, effort) = match engine {
            ActiveEngine::Agy => {
                let m = model_opt
                    .map(str::to_owned)
                    .unwrap_or_else(|| MODEL.to_owned());
                let p = default_planner_for_agy_model(&m).map(str::to_owned);
                (Some(m), p, None)
            }
            ActiveEngine::Codex => (
                Some(
                    model_opt
                        .map(str::to_owned)
                        .unwrap_or_else(|| DEFAULT_CODEX_MODEL.to_owned()),
                ),
                None,
                Some(
                    effort_opt
                        .map(str::to_owned)
                        .unwrap_or_else(|| DEFAULT_CODEX_EFFORT.to_owned()),
                ),
            ),
            ActiveEngine::Grok => (
                Some(
                    model_opt
                        .map(str::to_owned)
                        .unwrap_or_else(|| DEFAULT_GROK_MODEL.to_owned()),
                ),
                None,
                Some(
                    effort_opt
                        .map(str::to_owned)
                        .unwrap_or_else(|| DEFAULT_GROK_EFFORT.to_owned()),
                ),
            ),
        };
        let initial_brief = Some(crate::live_trace::redact_and_clip(
            brief,
            Some(&inherited.cwd),
            1500,
        ));
        let rec = CloneRecord {
            clone_id: clone_id.clone(),
            owner_bot: owner.to_owned(),
            parent_channel: inherited.parent_channel.get(),
            thread_id: thread_id.get(),
            name: name.to_owned(),
            engine,
            model: model.clone(),
            planner: planner.clone(),
            effort: effort.clone(),
            fast: None,
            trust_domain: inherited.trust_domain,
            status: CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: inherited.cwd,
            add_dirs: inherited.add_dirs,
            system_prompt_file: inherited.system_prompt_file,
            sandbox: inherited.sandbox,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: now_epoch_secs(),
            archived_epoch: None,
            watermark: thread_id.get(),
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::default(),
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        ctx.clones.insert(rec.clone())?;
        let differs_from_agy_baseline = engine != ActiveEngine::Agy
            || model.as_deref() != Some(MODEL)
            || planner.as_deref() != default_planner_for_agy_model(MODEL)
            || effort.is_some();
        if differs_from_agy_baseline {
            let _ = ctx.overrides.set_for_lanes(
                std::slice::from_ref(&clone_id),
                LaneRuntimeOverride {
                    engine: Some(engine),
                    model,
                    planner,
                    effort,
                    fast: None,
                    engine_sessions: BTreeMap::new(),
                    fresh_engines: std::collections::BTreeSet::new(),
                    last_active_engine: None,
                    updated_epoch: now_epoch_secs(),
                    ..LaneRuntimeOverride::default()
                },
            );
        }

        let owner_label = ctx.daemon.actor_display_name(owner);
        let intro = match ctx.daemon.default_locale {
            crate::i18n::Locale::En => format!(
                "-# 🧬 Clone spawned · `{clone_id}` · owner {owner_label} · {} {}\n**Brief**\n{brief}",
                engine.icon(),
                engine.display_name(),
            ),
            crate::i18n::Locale::ZhCn => format!(
                "-# 🧬 分身已孵化 · `{clone_id}` · 归属 {owner_label} · {} {}\n**派单背景**\n{brief}",
                engine.icon(),
                engine.display_name(),
            ),
        };
        let first_msg =
            api.send_standalone_segment(thread_id, &intro, FLAG_SUPPRESS_NOTIFICATIONS, None, &[]);
        let trigger_id = first_msg.map(Id::get).unwrap_or(thread_id.get());
        ctx.clones.update_watermark(&clone_id, trigger_id);

        // Kick off first isolated execution turn visibly in the new Thread.
        let daemon_bg = Arc::clone(&ctx.daemon);
        let clones_bg = Arc::clone(&ctx.clones);
        let conv_bg = Arc::clone(&ctx.conv_locks);
        let ov_bg = Arc::clone(&ctx.overrides);
        let cat_bg = Arc::clone(&ctx.model_catalog);
        let sp_bg = Arc::clone(&ctx.session_pool);
        let live_bg = Arc::clone(&ctx.live);
        let cid_bg = clone_id.clone();
        let brief_bg = brief.to_owned();
        let hdr_bg = match ctx.daemon.default_locale {
            crate::i18n::Locale::En => format!("-# From {owner_label} · dispatch"),
            crate::i18n::Locale::ZhCn => format!("-# 来自 {owner_label} 派单"),
        };
        let _ = thread::Builder::new()
            .name(format!("clone-spawn-{clone_id}"))
            .spawn(move || {
                let _ = execute_clone_turn(
                    &daemon_bg,
                    &clones_bg,
                    &api,
                    &conv_bg,
                    &ov_bg,
                    &cat_bg,
                    &sp_bg,
                    &live_bg,
                    &cid_bg,
                    trigger_id,
                    &brief_bg,
                    Some(hdr_bg),
                    CloneTurnNotifyMode::BackgroundSilent {
                        alert_owner_on_failure: true,
                    },
                );
            });

        let name_warnings = clone_name_warnings_for(ctx, &rec);
        let mut resp = json!({
            "ok": true,
            "clone": rec,
            "thread_url": crate::lane_runtime::discord_jump_url(ctx.daemon.config.guild, thread_id, thread_id),
        });
        if !name_warnings.is_empty() {
            resp["name_warnings"] = json!(name_warnings);
        }
        Ok(resp)
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_clone_list(
    ctx: &DesktopIpcContext,
    owner_filter: Option<&str>,
    include_archived: bool,
) -> Value {
    let clones = ctx.clones.list(owner_filter, include_archived);
    json!({
        "ok": true,
        "count": clones.len(),
        "clones": clones,
    })
}

pub(crate) fn handle_clone_link(ctx: &DesktopIpcContext, clone_a: &str, clone_b: &str) -> Value {
    ctx.clones
        .link_peer(&ctx.daemon, clone_a.trim(), clone_b.trim())
        .map(|_| {
            json!({
                "ok": true,
                "linked": [clone_a.trim(), clone_b.trim()],
            })
        })
        .unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_clone_unlink(ctx: &DesktopIpcContext, clone_a: &str, clone_b: &str) -> Value {
    ctx.clones
        .unlink(clone_a.trim(), clone_b.trim())
        .map(|removed| {
            json!({
                "ok": true,
                "unlinked": [clone_a.trim(), clone_b.trim()],
                "removed": removed,
            })
        })
        .unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

/// Rename a thread with `✅ ` prefix BEFORE archiving+locking so Discord
/// never rejects `PATCH name` with 50083. Deduplicates when the title already
/// carries `✅ `, gracefully skips title decoration on 429, and only uses a
/// brief unarchive when rename returns a non-429 failure (e.g. already closed).
/// Returns `(thread_archived, thread_locked, did_brief_unarchive)`.
fn archive_and_rename_thread(
    api: &DiscordPreview,
    tid: Id,
    clean_name: &str,
    current_title: Option<&str>,
) -> (bool, bool, bool) {
    let archived_title = format_archived_thread_title(clean_name);
    let already_prefixed = current_title
        .is_some_and(|t| t.trim() == archived_title || t.trim_start().starts_with('✅'));
    let mut did_brief_unarchive = false;
    if !already_prefixed {
        match api.rename_thread_ex(tid, &archived_title) {
            crate::preview::ThreadRenameOutcome::Renamed => {}
            crate::preview::ThreadRenameOutcome::RateLimited => {
                // Gracefully skip title decoration without wasting a brief unarchive.
            }
            crate::preview::ThreadRenameOutcome::Failed => {
                if api.modify_thread_state(tid, false, false).is_some() {
                    did_brief_unarchive = true;
                    let _ = api.rename_thread_ex(tid, &archived_title);
                }
            }
        }
    }
    match api.modify_thread_state(tid, true, true) {
        Some(applied_locked) => (true, applied_locked, did_brief_unarchive),
        None => (false, false, did_brief_unarchive),
    }
}

/// Unlock and unarchive a thread FIRST, then restore its clean title without
/// any `✅ ` prefix (skipping the rename call when already clean).
fn revive_and_restore_thread_title(
    api: &DiscordPreview,
    tid: Id,
    clean_name: &str,
    current_title: Option<&str>,
) -> bool {
    let ok = api.modify_thread_state(tid, false, false).is_some();
    let already_clean = current_title.is_some_and(|t| !t.trim_start().starts_with('✅'));
    let clean = strip_archived_title_prefix(clean_name);
    if !already_clean && !clean.is_empty() {
        let _ = api.rename_thread_ex(tid, &clean);
    }
    ok
}

fn apply_native_lock_sync(
    ctx: &Arc<DesktopIpcContext>,
    archived_rec: &CloneRecord,
    ev: &ThreadUpdateEvent,
) {
    let needs_prefix = !ev
        .name
        .as_deref()
        .is_some_and(|n| n.trim_start().starts_with('✅'));
    let mut applied_locked = ev.locked;
    let mut did_brief_unarchive = false;
    if (needs_prefix || !ev.archived)
        && let Some(api) = ctx.clients.get(&archived_rec.owner_bot)
        && let Some(tid) = Id::new(archived_rec.thread_id)
    {
        let (_, locked_after, brief_unarch) =
            archive_and_rename_thread(api, tid, &archived_rec.name, ev.name.as_deref());
        applied_locked = locked_after;
        did_brief_unarchive = brief_unarch;
    }
    ctx.clones.finish_thread_sync(
        archived_rec.thread_id,
        applied_locked,
        did_brief_unarchive,
        Instant::now(),
    );
    let body = crate::i18n::clone_native_lock_handback(
        ctx.daemon.default_locale,
        &archived_rec.name,
        &archived_rec.clone_id,
    );
    // Item 5 Option A: manual Discord thread lock posts a 0-Token L3 silent
    // receipt in the parent channel instead of waking the owner bot's LLM via
    // peer_bus (CLI/agent `clone archive` still dispatches a normal handback).
    let receipt_line = format!("-# 🗄️ {body}");
    let receipt = ctx.clients.get(&archived_rec.owner_bot).and_then(|api| {
        let parent_ch = Id::new(archived_rec.parent_channel)?;
        let mid = api.send_standalone_segment(
            parent_ch,
            &receipt_line,
            FLAG_SUPPRESS_NOTIFICATIONS,
            None,
            &[],
        )?;
        Some(super::lifecycle_hooks::LifecycleReceiptTarget::PlainText {
            channel: parent_ch,
            message_id: mid,
            base_content: receipt_line.clone(),
        })
    });
    let _ = super::emit(json!({
        "clone_native_lock_silent_archive": archived_rec.clone_id,
        "owner_bot": archived_rec.owner_bot,
        "parent_channel": archived_rec.parent_channel,
    }));
    ctx.lifecycle_runner.spawn_hooks(
        &ctx.daemon.hot_lifecycle_hooks(),
        LifecycleHookEvent::CloneArchive,
        super::lifecycle_hooks::LifecycleHookTrigger::ThreadLock,
        archived_rec.clone(),
        None,
        ctx.daemon.config.state_dir.clone(),
        ctx.clients.get(&archived_rec.owner_bot).cloned(),
        receipt,
    );
}

fn apply_native_unlock_sync(
    ctx: &Arc<DesktopIpcContext>,
    revived_rec: &CloneRecord,
    current_title: Option<&str>,
) {
    if let Some(api) = ctx.clients.get(&revived_rec.owner_bot)
        && let Some(tid) = Id::new(revived_rec.thread_id)
    {
        let _ = revive_and_restore_thread_title(api, tid, &revived_rec.name, current_title);
        ctx.clones
            .finish_thread_sync(revived_rec.thread_id, false, false, Instant::now());
        let notice = crate::i18n::clone_native_unlock_notice(
            ctx.daemon.default_locale,
            &revived_rec.name,
            &revived_rec.clone_id,
        );
        let receipt = api
            .send_standalone_segment(tid, &notice, FLAG_SUPPRESS_NOTIFICATIONS, None, &[])
            .map(|mid| {
                ctx.clones
                    .update_watermark(&revived_rec.clone_id, mid.get());
                super::lifecycle_hooks::LifecycleReceiptTarget::PlainText {
                    channel: tid,
                    message_id: mid,
                    base_content: notice,
                }
            });
        ctx.lifecycle_runner.spawn_hooks(
            &ctx.daemon.hot_lifecycle_hooks(),
            LifecycleHookEvent::CloneRevive,
            super::lifecycle_hooks::LifecycleHookTrigger::ThreadUnlock,
            revived_rec.clone(),
            None,
            ctx.daemon.config.state_dir.clone(),
            Some(Arc::clone(api)),
            receipt,
        );
    } else {
        ctx.clones
            .finish_thread_sync(revived_rec.thread_id, false, false, Instant::now());
        ctx.lifecycle_runner.spawn_hooks(
            &ctx.daemon.hot_lifecycle_hooks(),
            LifecycleHookEvent::CloneRevive,
            super::lifecycle_hooks::LifecycleHookTrigger::ThreadUnlock,
            revived_rec.clone(),
            None,
            ctx.daemon.config.state_dir.clone(),
            None,
            None,
        );
    }
}

fn cleanup_archived_clone_desktop_queue(ctx: &DesktopIpcContext, actor: &str) {
    let is_route = ctx.daemon.routes.iter().any(|r| r.bot.actor_key == actor);
    let is_local_peer = ctx
        .daemon
        .hot_enabled_local_peers()
        .iter()
        .any(|lp| lp.actor_key == actor);
    let shared_by_active_clone = ctx
        .clones
        .list(None, false)
        .iter()
        .any(|c| c.status == CloneStatus::Active && c.desktop_actor.as_deref() == Some(actor));
    if !is_route
        && !is_local_peer
        && !shared_by_active_clone
        && let Some(hub) = ctx.hub.as_ref()
    {
        hub.remove_queue_if_idle(actor);
    }
}

fn post_clone_rename_warning(
    ctx: &Arc<DesktopIpcContext>,
    owner_bot: &str,
    thread_id: u64,
    clone_id: &str,
    notice: &str,
) {
    if let Some(api) = ctx.clients.get(owner_bot)
        && let Some(tid) = Id::new(thread_id)
        && let Some(mid) =
            api.send_standalone_segment(tid, notice, FLAG_SUPPRESS_NOTIFICATIONS, None, &[])
    {
        ctx.clones.update_watermark(clone_id, mid.get());
    }
}

/// Synchronize native Discord Thread state changes (`Lock` / `Unlock` / `Close` / manual rename)
/// with `CloneRegistry`. Cold sleep (`archived: true, locked: false` on an Active clone with an
/// unchanged title) leaves `clones.json` untouched so replying wakes it seamlessly.
pub(crate) fn handle_thread_update_sync(
    ctx: &Arc<DesktopIpcContext>,
    bot_actor_key: &str,
    ev: &ThreadUpdateEvent,
    now: Instant,
) -> ThreadSyncDecision {
    let Some(rec) = ctx.clones.find_by_thread_id(ev.thread_id) else {
        return ThreadSyncDecision::IgnoredNotManaged;
    };
    if rec.owner_bot != bot_actor_key {
        return ThreadSyncDecision::IgnoredWrongOwner;
    }
    if ctx
        .clones
        .should_suppress_thread_update(ev.thread_id, ev.locked, now)
    {
        return ThreadSyncDecision::IgnoredSuppressed;
    }
    match (rec.status, ev.archived, ev.locked) {
        (CloneStatus::Standby, _, _) => ThreadSyncDecision::IgnoredSuppressed,
        (CloneStatus::Active, _, true) => {
            let Ok(Some(archived_rec)) = ctx.clones.archive_if_active(&rec.clone_id) else {
                return ThreadSyncDecision::IgnoredAlreadyInState;
            };
            ctx.session_pool.evict_scope(&archived_rec.clone_id);
            ctx.wakes
                .cancel_wakes_for_target(&archived_rec.clone_id, "clone_archived");
            engines::HandoffMemoryStore::cleanup_actor(
                &ctx.daemon.config.state_dir,
                &archived_rec.clone_id,
            );
            if let Some(ref ledger_arc) = ctx.collab_ledger
                && let Ok(mut ledger) = ledger_arc.lock()
            {
                let now_epoch = crate::live_trace::now_epoch_secs();
                let _ = ledger.close_chains_for_actor(
                    super::peer_bus::LOCAL_BUS_SURFACE_ID,
                    &archived_rec.clone_id,
                    now_epoch,
                );
                if let Some(ref actor) = archived_rec.desktop_actor {
                    let _ = ledger.close_chains_for_actor(
                        super::peer_bus::LOCAL_BUS_SURFACE_ID,
                        actor,
                        now_epoch,
                    );
                }
            }
            if let Some(ref actor) = archived_rec.desktop_actor {
                if let Some(hub) = ctx.hub.as_ref() {
                    let _ = hub.abort_active_for_archive(actor, archived_rec.thread_id, false);
                }
                sync_push_actor_state(ctx, actor);
                cleanup_archived_clone_desktop_queue(ctx, actor);
            }
            let _ = super::cockpit::mark_channel_seen(archived_rec.thread_id);
            super::federation::notify_topology_dirty();
            ctx.clones.begin_thread_sync(ev.thread_id, now);
            #[cfg(test)]
            {
                apply_native_lock_sync(ctx, &archived_rec, ev);
            }
            #[cfg(not(test))]
            {
                let ctx_bg = Arc::clone(ctx);
                let ev_bg = ev.clone();
                let cid = archived_rec.clone_id.clone();
                let _ = thread::Builder::new()
                    .name(format!("thread-lock-sync-{cid}"))
                    .spawn(move || apply_native_lock_sync(&ctx_bg, &archived_rec, &ev_bg));
            }
            ThreadSyncDecision::SyncedArchive
        }
        (CloneStatus::Active, archived, false) => {
            let new_name = ev
                .name
                .as_deref()
                .map(str::trim)
                .filter(|n| {
                    !n.is_empty() && n.chars().count() <= 100 && !n.chars().any(char::is_control)
                })
                .filter(|n| *n != rec.name);
            if let Some(new_name) = new_name {
                if ctx
                    .clones
                    .should_suppress_rename_event(ev.thread_id, new_name, now)
                {
                    return ThreadSyncDecision::IgnoredSuppressed;
                }
                let Ok((_old_name, updated)) = ctx.clones.rename(&rec.clone_id, new_name) else {
                    return ThreadSyncDecision::IgnoredAlreadyInState;
                };
                sync_desktop_conversation_annotations_async(
                    ctx,
                    &updated,
                    Some(updated.name.clone()),
                    None,
                );
                let warnings = clone_name_warnings_for(ctx, &updated);
                let warning_codes: Vec<String> = warnings.iter().map(|w| w.code.clone()).collect();
                if !warnings.is_empty() {
                    let notice = crate::i18n::clone_live_rename_warning_subtext(
                        ctx.daemon.default_locale,
                        &warnings,
                    );
                    #[cfg(test)]
                    {
                        post_clone_rename_warning(
                            ctx,
                            &updated.owner_bot,
                            updated.thread_id,
                            &updated.clone_id,
                            &notice,
                        );
                    }
                    #[cfg(not(test))]
                    {
                        let ctx_bg = Arc::clone(ctx);
                        let owner_bg = updated.owner_bot.clone();
                        let cid_bg = updated.clone_id.clone();
                        let tid_bg = updated.thread_id;
                        let _ = thread::Builder::new()
                            .name(format!("thread-rename-lint-{cid_bg}"))
                            .spawn(move || {
                                post_clone_rename_warning(
                                    &ctx_bg, &owner_bg, tid_bg, &cid_bg, &notice,
                                );
                            });
                    }
                }
                super::telemetry::record_live_rename();
                let _ = super::emit(json!({
                    "clone_thread_renamed_sync": updated.clone_id,
                    "thread_id": updated.thread_id,
                    "owner_bot": updated.owner_bot,
                    "warnings_count": warnings.len(),
                    "warning_codes": warning_codes,
                }));
                return ThreadSyncDecision::SyncedRename;
            }
            if archived {
                ThreadSyncDecision::IgnoredColdSleep
            } else {
                ThreadSyncDecision::IgnoredAlreadyInState
            }
        }
        (CloneStatus::Archived, _, false) => {
            let Ok(Some(revived_rec)) = ctx.clones.revive_if_archived(&rec.clone_id) else {
                return ThreadSyncDecision::IgnoredAlreadyInState;
            };
            super::federation::notify_topology_dirty();
            if let Some(ref actor) = revived_rec.desktop_actor {
                if let Some(hub) = ctx.hub.as_ref()
                    && let Some((q_dir, _, _)) =
                        resolve_clone_desktop_meta(&ctx.daemon, &revived_rec)
                {
                    let _ = hub.ensure_queue(actor, &q_dir);
                }
                sync_push_actor_state(ctx, actor);
                sync_desktop_conversation_annotations_async(ctx, &revived_rec, None, Some(false));
            }
            ctx.clones.begin_thread_sync(ev.thread_id, now);
            #[cfg(test)]
            {
                apply_native_unlock_sync(ctx, &revived_rec, ev.name.as_deref());
            }
            #[cfg(not(test))]
            {
                let ctx_bg = Arc::clone(ctx);
                let cid = revived_rec.clone_id.clone();
                let cur_title = ev.name.clone();
                let _ = thread::Builder::new()
                    .name(format!("thread-unlock-sync-{cid}"))
                    .spawn(move || {
                        apply_native_unlock_sync(&ctx_bg, &revived_rec, cur_title.as_deref())
                    });
            }
            ThreadSyncDecision::SyncedRevive
        }
        (CloneStatus::Archived, _, true) => ThreadSyncDecision::IgnoredAlreadyInState,
    }
}

pub(crate) fn handle_clone_archive_core(
    ctx: &Arc<DesktopIpcContext>,
    clone_id: &str,
    summary_opt: Option<&str>,
    fire_cli_hook: bool,
) -> (Value, Option<CloneRecord>) {
    let mut transitioned: Option<CloneRecord> = None;
    let res: Result<Value> = (|| {
        let prev_status = ctx.clones.get(clone_id.trim()).map(|r| r.status);
        let rec = ctx.clones.archive(clone_id.trim())?;
        ctx.session_pool.evict_scope(&rec.clone_id);
        ctx.wakes
            .cancel_wakes_for_target(&rec.clone_id, "clone_archived");
        engines::HandoffMemoryStore::cleanup_actor(&ctx.daemon.config.state_dir, &rec.clone_id);
        if let Some(ref ledger_arc) = ctx.collab_ledger
            && let Ok(mut ledger) = ledger_arc.lock()
        {
            let now_epoch = crate::live_trace::now_epoch_secs();
            let _ = ledger.close_chains_for_actor(
                super::peer_bus::LOCAL_BUS_SURFACE_ID,
                &rec.clone_id,
                now_epoch,
            );
            if let Some(ref actor) = rec.desktop_actor {
                let _ = ledger.close_chains_for_actor(
                    super::peer_bus::LOCAL_BUS_SURFACE_ID,
                    actor,
                    now_epoch,
                );
            }
        }
        if let Some(ref actor) = rec.desktop_actor {
            if let Some(hub) = ctx.hub.as_ref() {
                let _ = hub.abort_active_for_archive(actor, rec.thread_id, true);
            }
            sync_push_actor_state(ctx, actor);
            cleanup_archived_clone_desktop_queue(ctx, actor);
        }
        let _ = super::cockpit::mark_channel_seen(rec.thread_id);
        super::restart_recovery::clear_pending_restart(&clone_state_dir(
            &ctx.daemon,
            &rec.clone_id,
        ));
        let mut thread_archived = false;
        let mut thread_locked = false;
        if let Some(api) = ctx.clients.get(&rec.owner_bot)
            && let Some(tid) = Id::new(rec.thread_id)
        {
            let assumed_title = (prev_status == Some(CloneStatus::Archived))
                .then(|| format_archived_thread_title(&rec.name));
            ctx.clones.begin_thread_sync(rec.thread_id, Instant::now());
            let (arch, locked, brief_unarch) =
                archive_and_rename_thread(api, tid, &rec.name, assumed_title.as_deref());
            thread_archived = arch;
            thread_locked = locked;
            ctx.clones.finish_thread_sync(
                rec.thread_id,
                thread_locked,
                brief_unarch,
                Instant::now(),
            );
        }
        let mut handback_ok = false;
        if let Some(summary) = summary_opt.map(str::trim).filter(|s| !s.is_empty()) {
            let body = format!(
                "分身「{}」（`{}`）已软归档并结案回收：\n\n{summary}",
                rec.name, rec.clone_id
            );
            let hb = super::peer_bus::dispatch_peer_send_inner(
                ctx,
                &rec.clone_id,
                &rec.owner_bot,
                "handback",
                Some(&rec.clone_id),
                &body,
                true,
                true,
            );
            handback_ok = hb.is_ok_and(|v| v["ok"] == true);
        }
        if prev_status == Some(CloneStatus::Active) {
            sync_desktop_conversation_annotations_async(ctx, &rec, None, Some(true));
            if fire_cli_hook {
                ctx.lifecycle_runner.spawn_hooks(
                    &ctx.daemon.hot_lifecycle_hooks(),
                    LifecycleHookEvent::CloneArchive,
                    super::lifecycle_hooks::LifecycleHookTrigger::Cli,
                    rec.clone(),
                    summary_opt.map(str::to_owned),
                    ctx.daemon.config.state_dir.clone(),
                    ctx.clients.get(&rec.owner_bot).cloned(),
                    None,
                );
            }
            transitioned = Some(rec.clone());
        }
        Ok(json!({
            "ok": true,
            "clone_id": rec.clone_id,
            "owner_bot": rec.owner_bot,
            "thread_id": rec.thread_id,
            "status": "archived",
            "thread_archived": thread_archived,
            "thread_locked": thread_locked,
            "handback_sent": handback_ok,
        }))
    })();
    (
        res.unwrap_or_else(|e| json!({"ok": false, "error": e})),
        transitioned,
    )
}

pub(crate) fn handle_clone_archive(
    ctx: &Arc<DesktopIpcContext>,
    clone_id: &str,
    summary_opt: Option<&str>,
) -> Value {
    handle_clone_archive_core(ctx, clone_id, summary_opt, true).0
}

pub(crate) fn handle_clone_revive(ctx: &Arc<DesktopIpcContext>, clone_id: &str) -> Value {
    let res: Result<Value> = (|| {
        let prev_status = ctx.clones.get(clone_id.trim()).map(|r| r.status);
        let rec = ctx.clones.revive(clone_id.trim())?;
        if let Some(ref actor) = rec.desktop_actor {
            if let Some(hub) = ctx.hub.as_ref()
                && let Some((q_dir, _, _)) = resolve_clone_desktop_meta(&ctx.daemon, &rec)
            {
                hub.ensure_queue(actor, &q_dir)?;
            }
            sync_push_actor_state(ctx, actor);
        }
        let mut thread_revived = false;
        if let Some(api) = ctx.clients.get(&rec.owner_bot)
            && let Some(tid) = Id::new(rec.thread_id)
        {
            let assumed_title =
                (prev_status == Some(CloneStatus::Active)).then_some(rec.name.as_str());
            ctx.clones.begin_thread_sync(rec.thread_id, Instant::now());
            thread_revived = revive_and_restore_thread_title(api, tid, &rec.name, assumed_title);
            ctx.clones
                .finish_thread_sync(rec.thread_id, false, false, Instant::now());
        }
        if prev_status == Some(CloneStatus::Archived) {
            sync_desktop_conversation_annotations_async(ctx, &rec, None, Some(false));
            ctx.lifecycle_runner.spawn_hooks(
                &ctx.daemon.hot_lifecycle_hooks(),
                LifecycleHookEvent::CloneRevive,
                super::lifecycle_hooks::LifecycleHookTrigger::Cli,
                rec.clone(),
                None,
                ctx.daemon.config.state_dir.clone(),
                ctx.clients.get(&rec.owner_bot).cloned(),
                None,
            );
        }
        Ok(json!({
            "ok": true,
            "clone_id": rec.clone_id,
            "owner_bot": rec.owner_bot,
            "thread_id": rec.thread_id,
            "status": "active",
            "thread_revived": thread_revived,
            "engine_sessions": rec.engine_sessions,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_clone_rename(
    ctx: &Arc<DesktopIpcContext>,
    clone_id: &str,
    new_name: &str,
) -> Value {
    let res: Result<Value> = (|| {
        let cid = clone_id.trim();
        let trimmed = strip_archived_title_prefix(new_name);
        if trimmed.is_empty()
            || trimmed.chars().count() > 100
            || trimmed.chars().any(char::is_control)
        {
            return Err("clone_name_invalid");
        }
        let rec = ctx.clones.get(cid).ok_or("clone_not_found")?;
        if rec.status != CloneStatus::Active {
            return Err("clone_archived");
        }
        let api = ctx
            .clients
            .get(&rec.owner_bot)
            .ok_or("clone_owner_offline")?;
        let tid = Id::new(rec.thread_id).ok_or("clone_thread_invalid")?;
        ctx.clones
            .begin_rename_sync(rec.thread_id, &trimmed, Instant::now());
        if !api.rename_thread(tid, &trimmed) {
            ctx.clones.clear_rename_sync(rec.thread_id);
            return Err("discord_thread_rename_failed");
        }
        let (old_name, updated) = match ctx.clones.rename(cid, &trimmed) {
            Ok(pair) => {
                ctx.clones
                    .finish_rename_sync(rec.thread_id, &trimmed, Instant::now());
                pair
            }
            Err(e) => {
                ctx.clones.clear_rename_sync(rec.thread_id);
                return Err(e);
            }
        };
        sync_desktop_conversation_annotations_async(
            ctx,
            &updated,
            Some(updated.name.clone()),
            None,
        );
        let name_warnings = clone_name_warnings_for(ctx, &updated);
        let mut resp = json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "thread_id": updated.thread_id,
            "old_name": old_name,
            "new_name": updated.name,
            "thread_renamed": true,
        });
        if !name_warnings.is_empty() {
            resp["name_warnings"] = json!(name_warnings);
        }
        Ok(resp)
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_clone_adopt(
    ctx: &Arc<DesktopIpcContext>,
    owner: &str,
    name: &str,
    thread_id_opt: Option<u64>,
    cwd_opt: Option<&Path>,
    trust_domain_opt: Option<&str>,
    slug_opt: Option<&str>,
    engine_opt: Option<&str>,
    session_id_opt: Option<&str>,
    model_opt: Option<&str>,
    effort_opt: Option<&str>,
    fork: bool,
    desktop_actor_opt: Option<&str>,
    desktop_conversation_opt: Option<&str>,
    desktop_transcript_opt: Option<&Path>,
    auto_archive_mins_opt: Option<u32>,
    transport_opt: Option<&str>,
    mirror_desktop_turns: bool,
    mirror_scope_opt: Option<&str>,
    desktop_delivery_opt: Option<&str>,
) -> Value {
    let res: Result<Value> = (|| {
        let owner = owner.trim();
        let name = strip_archived_title_prefix(name);
        if name.is_empty() || name.chars().count() > 100 || name.chars().any(char::is_control) {
            return Err("clone_name_invalid");
        }
        let auto_archive_mins = match auto_archive_mins_opt {
            Some(v) if !is_valid_auto_archive_mins(v) => return Err("bad_auto_archive"),
            Some(v) => v,
            None => DEFAULT_THREAD_AUTO_ARCHIVE_MINS,
        };
        let explicit_transport = match transport_opt {
            Some(raw) => {
                Some(crate::daemon_config::TransportMode::parse(raw).ok_or("bad_transport")?)
            }
            None => None,
        };
        let inherited = inherit_owner_context(&ctx.daemon, owner)?;
        let trust_domain = trust_domain_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&inherited.trust_domain)
            .to_owned();
        if is_restricted_shared_domain(&trust_domain) {
            return Err("clone_domain_restricted");
        }
        let cwd = match cwd_opt {
            Some(p) => {
                if !p.is_absolute()
                    || p.components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                {
                    return Err("clone_cwd_invalid");
                }
                p.to_path_buf()
            }
            None => inherited.cwd,
        };

        let desktop_actor = desktop_actor_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let has_headless = engine_opt.is_some() || session_id_opt.is_some() || fork;
        if desktop_actor.is_some() && has_headless {
            return Err("adopt_mode_conflict");
        }
        if desktop_actor.is_none() && engine_opt.is_none() {
            return Err("missing_adopt_mode");
        }
        if mirror_desktop_turns && desktop_actor.is_none() {
            return Err("clone_mirror_requires_desktop_actor");
        }
        let mirror_scope = match mirror_scope_opt {
            Some(raw) => {
                if desktop_actor.is_none() {
                    return Err("clone_mirror_requires_desktop_actor");
                }
                crate::daemon_config::MirrorScope::parse(raw).ok_or("bad_mirror_scope")?
            }
            None => crate::daemon_config::MirrorScope::default(),
        };
        let desktop_delivery = match desktop_delivery_opt {
            Some(raw) => {
                if desktop_actor.is_none() {
                    return Err("clone_delivery_requires_desktop_actor");
                }
                crate::daemon_config::DesktopDeliveryMode::parse(raw)
                    .ok_or("bad_desktop_delivery")?
            }
            None => crate::daemon_config::DesktopDeliveryMode::default(),
        };
        let desktop_conversation = match desktop_conversation_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(conv) => {
                if desktop_actor.is_none() {
                    return Err("clone_mirror_requires_desktop_actor");
                }
                if !crate::neon::NeonRoot::valid_id(conv) {
                    return Err("clone_conversation_invalid");
                }
                Some(conv.to_owned())
            }
            None => None,
        };
        let desktop_transcript_path = match desktop_transcript_opt {
            Some(p) => {
                if desktop_actor.is_none() {
                    return Err("clone_mirror_requires_desktop_actor");
                }
                if !p.is_absolute()
                    || p.components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                {
                    return Err("clone_transcript_invalid");
                }
                Some(p.to_path_buf())
            }
            None => None,
        };

        let (
            mode_label,
            engine,
            model,
            planner,
            effort,
            engine_sessions,
            pending_fork,
            effective_transport,
        ) = if let Some(ref actor) = desktop_actor {
            if let Some((q_dir, _, _)) = resolve_desktop_actor_meta(&ctx.daemon, actor) {
                if let Some(hub) = ctx.hub.as_ref() {
                    hub.ensure_queue(actor, &q_dir)?;
                }
            } else {
                if desktop_conversation.is_none() && desktop_transcript_path.is_none() {
                    return Err("clone_desktop_actor_unknown");
                }
                if !is_valid_dynamic_desktop_actor(actor) {
                    return Err("clone_desktop_actor_invalid");
                }
                if ctx.daemon.bots.contains_key(actor)
                    || ctx.daemon.routes.iter().any(|r| r.spec.lane_key == *actor)
                    || !ctx.clones.find_active_by_desktop_actor(actor).is_empty()
                {
                    return Err("clone_desktop_actor_conflict");
                }
                let q_dir = ctx.daemon.config.state_dir.join("queues").join(actor);
                let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
                hub.ensure_queue(actor, &q_dir)?;
            }
            if desktop_delivery == crate::daemon_config::DesktopDeliveryMode::Push
                && resolve_actor_conversation(
                    &ctx.daemon,
                    actor,
                    desktop_conversation.as_deref(),
                    desktop_transcript_path.as_deref(),
                )
                .is_none()
            {
                return Err("clone_missing_desktop_conversation");
            }
            (
                "desktop_proxy",
                ActiveEngine::Agy,
                None,
                None,
                None,
                BTreeMap::new(),
                false,
                resolve_clone_transport(ActiveEngine::Agy, true, explicit_transport),
            )
        } else {
            let eng = ActiveEngine::parse(engine_opt.ok_or("clone_engine_invalid")?)
                .ok_or("clone_engine_invalid")?;
            let eff_transport = resolve_clone_transport(eng, false, explicit_transport);
            let caps = eng.capabilities(
                eff_transport.unwrap_or(crate::daemon_config::TransportMode::OneShot),
            );
            if fork && !caps.supports_fork() {
                return Err(if eng == ActiveEngine::Agy {
                    "fork_unsupported_for_agy"
                } else {
                    "fork_unsupported"
                });
            }
            let sid = session_id_opt
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                .ok_or("missing_session_id")?;
            if eng == ActiveEngine::Agy && !crate::neon::NeonRoot::valid_id(sid) {
                return Err("clone_session_id_invalid");
            }
            if let Some(e) = effort_opt
                && !is_valid_effort(e)
            {
                return Err("clone_effort_invalid");
            }
            if eng == ActiveEngine::Grok
                && let Some(m) = model_opt
                && !crate::neon::is_allowed_grok_model(m.trim())
            {
                return Err("grok_model_not_allowed");
            }
            let (m, p, e) = match eng {
                ActiveEngine::Agy => {
                    let m = model_opt
                        .map(str::to_owned)
                        .unwrap_or_else(|| MODEL.to_owned());
                    let p = default_planner_for_agy_model(&m).map(str::to_owned);
                    (Some(m), p, None)
                }
                ActiveEngine::Codex => (
                    Some(
                        model_opt
                            .map(str::to_owned)
                            .unwrap_or_else(|| DEFAULT_CODEX_MODEL.to_owned()),
                    ),
                    None,
                    Some(
                        effort_opt
                            .map(str::to_owned)
                            .unwrap_or_else(|| DEFAULT_CODEX_EFFORT.to_owned()),
                    ),
                ),
                ActiveEngine::Grok => (
                    Some(
                        model_opt
                            .map(str::to_owned)
                            .unwrap_or_else(|| DEFAULT_GROK_MODEL.to_owned()),
                    ),
                    None,
                    Some(
                        effort_opt
                            .map(str::to_owned)
                            .unwrap_or_else(|| DEFAULT_GROK_EFFORT.to_owned()),
                    ),
                ),
            };
            let mut sessions = BTreeMap::new();
            sessions.insert(eng.as_str().to_owned(), sid.to_owned());
            let p_fork = fork
                && (matches!(eng, ActiveEngine::Codex | ActiveEngine::Grok)
                    || (eng == ActiveEngine::Agy
                        && eff_transport == Some(crate::daemon_config::TransportMode::Persistent)));
            ("headless", eng, m, p, e, sessions, p_fork, eff_transport)
        };

        let clone_id = match slug_opt {
            Some(slug) => {
                ctx.clones
                    .validate_custom_slug(&ctx.daemon, slug, desktop_actor.as_deref())?
            }
            None => ctx.clones.generate_clone_id(&ctx.daemon, owner),
        };

        let api = ctx.clients.get(owner).cloned();
        let (thread_id, created_thread) = match thread_id_opt {
            Some(raw_tid) => {
                let tid = Id::new(raw_tid).ok_or("clone_thread_invalid")?;
                if ctx.clones.find_active_by_thread_id(tid.get()).is_some() {
                    return Err("clone_thread_already_bound");
                }
                if let Some(ref client) = api {
                    let _ = client.modify_thread_state(tid, false, false);
                    if let Some(mins) = auto_archive_mins_opt {
                        let _ = client.update_thread_auto_archive(tid, mins);
                    }
                    add_owner_to_clone_thread(client, tid, ctx.daemon.config.owner, "adopt");
                }
                (tid, false)
            }
            None => {
                let client = api.as_ref().ok_or("clone_owner_offline")?;
                let tid = client
                    .create_thread(inherited.parent_channel, &name, auto_archive_mins)
                    .ok_or("discord_thread_create_failed")?;
                add_owner_to_clone_thread(client, tid, ctx.daemon.config.owner, "adopt");
                (tid, true)
            }
        };

        let rec = CloneRecord {
            clone_id: clone_id.clone(),
            owner_bot: owner.to_owned(),
            parent_channel: inherited.parent_channel.get(),
            thread_id: thread_id.get(),
            name: name.to_owned(),
            engine,
            model: model.clone(),
            planner: planner.clone(),
            effort: effort.clone(),
            fast: None,
            trust_domain,
            status: CloneStatus::Active,
            engine_sessions: engine_sessions.clone(),
            last_active_engine: (!engine_sessions.is_empty()).then_some(engine),
            cwd,
            add_dirs: inherited.add_dirs,
            system_prompt_file: inherited.system_prompt_file,
            sandbox: inherited.sandbox,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: now_epoch_secs(),
            archived_epoch: None,
            watermark: thread_id.get(),
            desktop_actor: desktop_actor.clone(),
            desktop_conversation,
            desktop_transcript_path,
            pending_fork,
            transport: effective_transport,
            mirror_desktop_turns,
            mirror_scope,
            desktop_delivery,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        ctx.clones.insert(rec.clone())?;
        if let Some(ref actor) = desktop_actor {
            sync_push_actor_state(ctx, actor);
        }
        if desktop_actor.is_none() {
            let _ = ctx.overrides.set_for_lanes(
                std::slice::from_ref(&clone_id),
                LaneRuntimeOverride {
                    engine: Some(engine),
                    model,
                    planner,
                    effort,
                    fast: None,
                    engine_sessions,
                    fresh_engines: std::collections::BTreeSet::new(),
                    last_active_engine: Some(engine),
                    updated_epoch: now_epoch_secs(),
                    ..LaneRuntimeOverride::default()
                },
            );
        }

        // Zero-token adopt: never kick off an empty AI turn on bind.
        Ok(json!({
            "ok": true,
            "mode": mode_label,
            "created_thread": created_thread,
            "clone": rec,
            "thread_url": crate::lane_runtime::discord_jump_url(ctx.daemon.config.guild, thread_id, thread_id),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

/// Toggle `desktop_delivery` (`pull` | `push`) for an active `desktop_actor` Clone Thread
/// with zero daemon restart.
pub(crate) fn handle_clone_desktop_delivery(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    delivery_raw: &str,
) -> Value {
    let res: Result<Value> = (|| {
        let mode = crate::daemon_config::DesktopDeliveryMode::parse(delivery_raw)
            .ok_or("bad_desktop_delivery")?;
        let (updated, actor) = {
            let mut state = ctx.clones.state.lock().map_err(|_| "clone_lock")?;
            let rec = state.clones.get_mut(clone_id).ok_or("clone_not_found")?;
            if rec.status != CloneStatus::Active {
                return Err("clone_archived");
            }
            let actor = rec
                .desktop_actor
                .clone()
                .ok_or("clone_delivery_requires_desktop_actor")?;
            if mode == crate::daemon_config::DesktopDeliveryMode::Push
                && effective_clone_desktop_conversation(&ctx.daemon, rec).is_none()
            {
                return Err("clone_missing_desktop_conversation");
            }
            rec.desktop_delivery = mode;
            let updated = rec.clone();
            ctx.clones.persist_locked(&state)?;
            (updated, actor)
        };
        sync_push_actor_state(ctx, &actor);
        Ok(json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "desktop_actor": actor,
            "desktop_delivery": updated.desktop_delivery.as_str(),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

/// Toggle `mirror_desktop_turns` (and optional `mirror_scope`) for an existing `desktop_actor` Clone Thread.
pub(crate) fn handle_clone_mirror(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    enabled: bool,
    scope_opt: Option<&str>,
) -> Value {
    let res: Result<Value> = (|| {
        let parsed_scope = match scope_opt {
            Some(raw) => {
                Some(crate::daemon_config::MirrorScope::parse(raw).ok_or("bad_mirror_scope")?)
            }
            None => None,
        };
        let mut state = ctx.clones.state.lock().map_err(|_| "clone_lock")?;
        let rec = state.clones.get_mut(clone_id).ok_or("clone_not_found")?;
        if (enabled || parsed_scope.is_some()) && rec.desktop_actor.is_none() {
            return Err("clone_mirror_requires_desktop_actor");
        }
        if enabled && is_restricted_shared_domain(&rec.trust_domain) {
            return Err("clone_domain_restricted");
        }
        rec.mirror_desktop_turns = enabled;
        if let Some(sc) = parsed_scope {
            rec.mirror_scope = sc;
        }
        let updated = rec.clone();
        ctx.clones.persist_locked(&state)?;
        Ok(json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "mirror_desktop_turns": updated.mirror_desktop_turns,
            "mirror_scope": updated.mirror_scope.as_str(),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

fn generate_handoff_summary_best_effort(
    ctx: &DesktopIpcContext,
    rec: &CloneRecord,
    prev_engine: ActiveEngine,
    seeded: &LaneRuntimeOverride,
) -> Option<String> {
    let sid = seeded
        .engine_sessions
        .get(prev_engine.as_str())
        .or_else(|| rec.engine_sessions.get(prev_engine.as_str()))
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let state_dir = clone_state_dir(&ctx.daemon, &rec.clone_id);
    if ensure_private_dir(&state_dir).is_err() {
        return None;
    }
    let prompt = "Produce a concise one-shot handoff summary (<= 2500 chars) for the next AI engine taking over this task. \
                  Cover strictly: (1) Goal & constraints, (2) Completed work & verified evidence, \
                  (3) Key decisions & dead ends avoided, (4) Modified files / current state, (5) Immediate next steps. \
                  Read-only: do NOT edit files or run mutating commands.";
    let running = Arc::new(AtomicBool::new(true));
    let running_wd = Arc::clone(&running);
    let _ = thread::Builder::new()
        .name("bb-handoff-sum-wd".to_owned())
        .spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(45);
            while running_wd.load(Ordering::Acquire) && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(200));
            }
            running_wd.store(false, Ordering::Release);
        });
    let check_running = || running.load(Ordering::Acquire);
    let out = match prev_engine {
        ActiveEngine::Codex => {
            let exe = engines::resolve_codex_executable(None);
            let model = seeded
                .model
                .as_deref()
                .or(rec.model.as_deref())
                .unwrap_or(DEFAULT_CODEX_MODEL);
            let effort = seeded
                .effort
                .as_deref()
                .or(rec.effort.as_deref())
                .unwrap_or(DEFAULT_CODEX_EFFORT);
            let spec = CodexTurnSpec {
                executable: &exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                codex_home: None,
                model,
                effort,
                fast: false,
                sandbox: true,
                restricted: false,
                session_id: Some(sid),
                fork_session: false,
            };
            engines::run_codex_turn(&spec, prompt, None, &check_running, || {})
                .ok()
                .map(|o| o.text)
        }
        ActiveEngine::Agy => {
            let route = synthesize_compiled_route(&ctx.daemon, rec)?;
            let bot_id = route.bot.bot;
            let (profile, worker, models) = fallback_agy_ids(&ctx.daemon, bot_id);
            let agy_exe = fallback_agy_executable(&ctx.daemon);
            let dynamic_models = ctx.model_catalog.all_agy_raw_ids();
            let thread_ch = Id::new(rec.thread_id)?;
            let synth_id = Id::new(now_epoch_secs().max(1) as u64)?;
            let spec = AgyTurnSpec {
                guild: ctx.daemon.config.guild,
                owner: ctx.daemon.config.owner,
                bot: bot_id,
                channel: thread_ch,
                profile,
                worker,
                conversation: sid,
                models: &models,
                executable: &agy_exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                system_prompt_file: None,
                sandbox: true,
                model_override: seeded.model.as_deref().or(rec.model.as_deref()),
                planner_override: seeded.planner.as_deref().or(rec.planner.as_deref()),
                effort_override: seeded.effort.as_deref().or(rec.effort.as_deref()),
                dynamic_models: &dynamic_models,
            };
            run_agy_turn_with_session(&spec, synth_id, prompt, false, None, &check_running, || {})
                .ok()
                .map(|(t, _)| t)
        }
        ActiveEngine::Grok => {
            let exe = engines::resolve_grok_executable(None);
            let model = seeded
                .model
                .as_deref()
                .or(rec.model.as_deref())
                .unwrap_or(DEFAULT_GROK_MODEL);
            let effort = seeded
                .effort
                .as_deref()
                .or(rec.effort.as_deref())
                .unwrap_or(DEFAULT_GROK_EFFORT);
            let spec = GrokTurnSpec {
                executable: &exe,
                cwd: &rec.cwd,
                state_dir: &state_dir,
                add_dirs: &rec.add_dirs,
                model,
                effort,
                sandbox: true,
                restricted: false,
                session_id: Some(sid),
                fork_session: false,
            };
            engines::run_grok_turn(&spec, prompt, None, &check_running, || {})
                .ok()
                .map(|o| o.text)
        }
    };
    running.store(false, Ordering::Release);
    out.map(|t| t.trim().to_owned()).filter(|t| !t.is_empty())
}

#[cfg(test)]
pub(crate) fn handle_clone_switch(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    engine_raw: &str,
    model_opt: Option<&str>,
    effort_opt: Option<&str>,
) -> Value {
    handle_clone_switch_ex(
        ctx, clone_id, engine_raw, model_opt, effort_opt, None, false,
    )
}

pub(crate) fn handle_clone_switch_ex(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    engine_raw: &str,
    model_opt: Option<&str>,
    effort_opt: Option<&str>,
    handoff_text: Option<&str>,
    handoff_summary: bool,
) -> Value {
    let res: Result<Value> = (|| {
        let cid = clone_id.trim();
        let rec = ctx.clones.get(cid).ok_or("clone_not_found")?;
        if rec.status != CloneStatus::Active {
            return Err("clone_archived");
        }
        if rec.desktop_actor.is_some() {
            return Err("clone_desktop_proxy_unsupported");
        }
        let new_engine = ActiveEngine::parse(engine_raw).ok_or("clone_engine_invalid")?;
        if let Some(e) = effort_opt
            && !is_valid_effort(e)
        {
            return Err("clone_effort_invalid");
        }
        if new_engine == ActiveEngine::Grok
            && let Some(m) = model_opt
            && !crate::neon::is_allowed_grok_model(m.trim())
        {
            return Err("grok_model_not_allowed");
        }
        if new_engine == ActiveEngine::Agy
            && rec.transport == Some(crate::daemon_config::TransportMode::Persistent)
            && (model_opt.is_some() || effort_opt.is_some())
        {
            let catalog = ctx.model_catalog.cached_agy();
            let cur_ov = ctx.overrides.get(cid);
            let cur_m = cur_ov
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.model.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Agy)
                        .then_some(rec.model.as_deref())
                        .flatten()
                });
            let cur_p = cur_ov
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.planner.as_deref())
                .or_else(|| {
                    (rec.engine == ActiveEngine::Agy)
                        .then_some(rec.planner.as_deref())
                        .flatten()
                });
            if let Ok(resolved) = catalog.resolve_selection_in(
                model_opt,
                effort_opt,
                cur_m,
                cur_p,
                ctx.daemon.default_locale,
            ) && crate::neon::is_agy_orchestrator(&resolved.cli_model)
                && resolved.planner.as_deref()
                    != crate::neon::default_planner_for_agy_model(&resolved.cli_model)
            {
                return Err("acp_custom_orchestrator_planner_unsupported");
            }
        }
        let target = synthesize_compiled_route(&ctx.daemon, &rec).ok_or("clone_route_invalid")?;

        // Seed overrides store from persisted CloneRecord so switching a freshly
        // spawned/adopted Codex or Grok clone accurately preserves prev_engine and sessions.
        let mut seeded = ctx
            .overrides
            .get(cid)
            .unwrap_or_else(|| LaneRuntimeOverride {
                engine: Some(rec.engine),
                model: rec.model.clone(),
                planner: rec.planner.clone(),
                effort: rec.effort.clone(),
                fast: rec.fast,
                engine_sessions: rec.engine_sessions.clone(),
                fresh_engines: std::collections::BTreeSet::new(),
                last_active_engine: rec.last_active_engine,
                updated_epoch: now_epoch_secs(),
                ..LaneRuntimeOverride::default()
            });
        let mut dirty = ctx.overrides.get(cid).is_none();
        if seeded.engine.is_none() {
            seeded.engine = Some(rec.engine);
            dirty = true;
        }
        for (k, v) in &rec.engine_sessions {
            if !seeded.engine_sessions.contains_key(k) {
                seeded.engine_sessions.insert(k.clone(), v.clone());
                dirty = true;
            }
        }
        if dirty {
            ctx.overrides
                .set_for_lanes(&[cid.to_owned()], seeded.clone())
                .map_err(|_| "override_write_failed")?;
        }

        let prev_engine = seeded.engine.unwrap_or(rec.engine);
        let prev_model = seeded.model.clone().or_else(|| rec.model.clone());
        let prev_effort = seeded.effort.clone().or_else(|| rec.effort.clone());
        let in_flight = ctx.clones.is_in_flight(cid);
        let mut handoff_summary_saved = false;
        let mut handoff_summary_generated = false;
        if let Some(txt) = handoff_text.map(str::trim).filter(|s| !s.is_empty()) {
            engines::HandoffMemoryStore::save_summary(&ctx.daemon.config.state_dir, cid, txt)?;
            handoff_summary_saved = true;
        } else if handoff_summary
            && prev_engine != new_engine
            && !in_flight
            && let Some(summary) =
                generate_handoff_summary_best_effort(ctx, &rec, prev_engine, &seeded)
            && engines::HandoffMemoryStore::save_summary(
                &ctx.daemon.config.state_dir,
                cid,
                &summary,
            )
            .is_ok()
        {
            handoff_summary_saved = true;
            handoff_summary_generated = true;
        }
        let mut notices = Vec::new();
        let mut ir_fidelity: Option<super::ir::FidelityLevel> = None;
        let mut ir_events_count: Option<usize> = None;
        let mut ir_stripped_envelopes: Option<usize> = None;
        if prev_engine != new_engine {
            let prev_sid = seeded
                .engine_sessions
                .get(prev_engine.as_str())
                .map(String::as_str);
            let local_node = ctx
                .federation
                .as_ref()
                .map(|f| f.config.node_id.as_str())
                .unwrap_or("local");
            if !(rec.sandbox || crate::collab::is_restricted_shared_domain(&rec.trust_domain))
                && let Ok((manifest, evs)) =
                    super::ir::build_and_persist_canonical_ir(&super::ir::IrBuildInput {
                        state_dir: &ctx.daemon.config.state_dir,
                        actor_id: cid,
                        display_name: &rec.name,
                        owner_bot: &rec.owner_bot,
                        trust_domain: &rec.trust_domain,
                        source_node: local_node,
                        source_engine: prev_engine,
                        source_session_id: prev_sid,
                        target_engine: new_engine,
                        target_node: local_node,
                        model: model_opt.or(prev_model.as_deref()),
                        effort: effort_opt.or(prev_effort.as_deref()),
                        transport: rec.transport.map(|t| t.as_str()),
                        cwd: &rec.cwd,
                        codex_home: None,
                        system_prompt_file: rec.system_prompt_file.as_deref(),
                        initial_brief: rec.initial_brief.as_deref(),
                        fencing_epoch: rec.fencing_epoch,
                        restricted_or_sandbox: false,
                        explicit_transcript: None,
                    })
            {
                ir_fidelity = Some(manifest.fidelity);
                ir_events_count = Some(evs.len());
                ir_stripped_envelopes = Some(manifest.stripped_handoff_envelopes);
                ctx.clones.set_pending_ir_hydration(cid, true);
            }
            ctx.session_pool.evict_scope_if_idle(cid);
            notices.push(super::slash_model::apply_engine_switch(
                &ctx.daemon,
                &target,
                &ctx.overrides,
                in_flight,
                new_engine,
            ));
            if let Some(fid) = ir_fidelity {
                let loc = ctx.daemon.default_locale;
                notices.push(format!(
                    "{}: {} — {}",
                    loc.pick("Fidelity", "保真等级"),
                    fid.badge(loc),
                    fid.explanation(loc)
                ));
            }
        }
        if model_opt.is_some() || effort_opt.is_some() {
            let catalog = ctx.model_catalog.cached_agy();
            notices.push(super::slash_model::apply_model_command(
                &ctx.daemon,
                &target,
                &ctx.overrides,
                &catalog,
                in_flight,
                model_opt,
                effort_opt,
                None,
            ));
        }
        if notices.is_empty() {
            notices.push(format!(
                "当前已处于 {} {} 引擎。",
                new_engine.icon(),
                new_engine.display_name()
            ));
        }
        ctx.clones
            .sync_override_from_slash(cid, ctx.overrides.get(cid))?;
        let updated = ctx.clones.get(cid).ok_or("clone_not_found")?;
        if prev_engine != new_engine || model_opt.is_some() || effort_opt.is_some() {
            let expected_label = updated.model.as_deref().and_then(|m| {
                super::model_badge::format_headless_badge_model(
                    updated.engine,
                    m,
                    updated.planner.as_deref(),
                    updated.effort.as_deref(),
                )
            });
            super::model_badge::record_intentional_switch(
                &format!("clone:{cid}"),
                expected_label.as_deref(),
            );
        }
        Ok(json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "previous_engine": prev_engine.as_str(),
            "previous_model": prev_model,
            "previous_effort": prev_effort,
            "engine": updated.engine.as_str(),
            "model": updated.model,
            "planner": updated.planner,
            "effort": updated.effort,
            "engine_sessions": updated.engine_sessions,
            "in_flight": in_flight,
            "effective_on": if in_flight { "next_turn" } else { "immediate" },
            "handoff_summary_saved": handoff_summary_saved,
            "handoff_summary_generated": handoff_summary_generated,
            "fidelity": ir_fidelity.map(super::ir::FidelityLevel::as_str),
            "fidelity_badge": ir_fidelity.map(|f| f.badge(ctx.daemon.default_locale)),
            "fidelity_notice": ir_fidelity.map(|f| f.explanation(ctx.daemon.default_locale)),
            "ir_events": ir_events_count,
            "ir_stripped_envelopes": ir_stripped_envelopes,
            "notice": notices.join("\n"),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_clone_transport(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    transport_raw: &str,
) -> Value {
    let res: Result<Value> = (|| {
        let cid = clone_id.trim();
        let mode =
            crate::daemon_config::TransportMode::parse(transport_raw).ok_or("bad_transport")?;
        let in_flight = ctx.clones.is_in_flight(cid);
        let updated = ctx.clones.set_transport(cid, mode)?;
        if mode == crate::daemon_config::TransportMode::OneShot {
            ctx.session_pool.evict_scope_if_idle(cid);
        }
        Ok(json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "transport": mode.as_str(),
            "in_flight": in_flight,
            "effective_on": if in_flight { "next_turn" } else { "immediate" },
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

// Keep unused imports clean in case of feature/test builds.
#[allow(dead_code)]
fn _keep_lane_ctx(_: &LaneContext) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::DaemonConfig;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-clone-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn make_daemon(dir: &Path) -> ValidatedDaemon {
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead-main", "bot": 40, "display_name": "👑 主控助理", "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "batonbird", "bot": 2, "display_name": "🐦 接力鸟", "keychain_service": "s", "keychain_account": "b"},
                {"actor_key": "lead-work", "bot": 50, "display_name": "💼 工作助理", "keychain_service": "s", "keychain_account": "j"}
            ],
            "routes": [
                {
                    "lane_key": "lead-main-solo",
                    "channel": 100,
                    "bot_actor": "lead-main",
                    "trust_domain": "personal",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead-main"),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "workspace_root": dir
                    }
                },
                {
                    "lane_key": "batonbird-solo",
                    "channel": 200,
                    "bot_actor": "batonbird",
                    "trust_domain": "personal",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": crate::platform::paths::test_dummy_executable(),
                        "conversation": "22222222-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": [MODEL, PLANNER],
                        "add_dirs": [dir]
                    }
                },
                {
                    "lane_key": "lead-work-solo",
                    "channel": 300,
                    "bot_actor": "lead-work",
                    "trust_domain": "company",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead-work"),
                        "conversation": "33333333-2222-3333-4444-555555555555",
                        "workspace_root": dir
                    }
                }
            ]
        });
        ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn registry_persists_0600_inherits_context_and_handles_link_archive_revive() {
        let dir = temp_dir("reg");
        let daemon = make_daemon(&dir);
        let reg = CloneRegistry::open(&dir.join("state")).unwrap();

        let inherited = inherit_owner_context(&daemon, "batonbird").unwrap();
        assert_eq!(inherited.parent_channel.get(), 200);
        assert_eq!(inherited.trust_domain, "personal");
        assert_eq!(inherited.add_dirs, vec![dir.clone()]);

        let id_a = reg.generate_clone_id(&daemon, "lead-main");
        let id_b = reg.generate_clone_id(&daemon, "batonbird");
        let id_co = reg.generate_clone_id(&daemon, "lead-work");
        assert!(id_a.starts_with("clone-lead-main-"));
        assert!(!id_a.contains(':'));

        let make_rec = |cid: &str, owner: &str, tid: u64, dom: &str| CloneRecord {
            clone_id: cid.to_owned(),
            owner_bot: owner.to_owned(),
            parent_channel: 100,
            thread_id: tid,
            name: format!("分身-{cid}"),
            engine: ActiveEngine::Agy,
            model: Some(MODEL.to_owned()),
            planner: Some(PLANNER.to_owned()),
            effort: None,
            fast: None,
            trust_domain: dom.to_owned(),
            status: CloneStatus::Active,
            engine_sessions: BTreeMap::from([(
                "agy".to_owned(),
                "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee".to_owned(),
            )]),
            last_active_engine: Some(ActiveEngine::Agy),
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: 100,
            archived_epoch: None,
            watermark: tid,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::default(),
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        reg.insert(make_rec(&id_a, "lead-main", 1001, "personal"))
            .unwrap();
        reg.insert(make_rec(&id_b, "batonbird", 1002, "personal"))
            .unwrap();
        reg.insert(make_rec(&id_co, "lead-work", 1003, "company"))
            .unwrap();

        // Cross-domain link rejected.
        assert_eq!(
            reg.link(&id_a, &id_co).unwrap_err(),
            "clone_link_domain_mismatch"
        );
        // Same-domain link succeeds bilaterally.
        reg.link(&id_a, &id_b).unwrap();
        assert!(reg.get(&id_a).unwrap().linked_clones.contains(&id_b));
        assert!(reg.get(&id_b).unwrap().linked_clones.contains(&id_a));

        // Archive removes links from both sides while keeping engine_sessions intact.
        let archived = reg.archive(&id_a).unwrap();
        assert_eq!(archived.status, CloneStatus::Archived);
        assert!(archived.linked_clones.is_empty());
        assert!(reg.get(&id_b).unwrap().linked_clones.is_empty());
        assert_eq!(
            archived.engine_sessions.get("agy").map(String::as_str),
            Some("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
        );

        // Revive restores Active and keeps intact session.
        let revived = reg.revive(&id_a).unwrap();
        assert_eq!(revived.status, CloneStatus::Active);
        assert!(revived.archived_epoch.is_none());
        assert_eq!(
            revived.engine_sessions.get("agy").map(String::as_str),
            Some("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
        );

        // Synthesized route works for slash commands.
        let synth = synthesize_compiled_route(&daemon, &revived).unwrap();
        assert_eq!(synth.spec.lane_key, id_a);
        assert_eq!(synth.spec.channel.get(), 1001);

        // Reopen from disk confirms persistence & 0600 permissions.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(dir.join("state").join(CLONES_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let reopened = CloneRegistry::open(&dir.join("state")).unwrap();
        assert_eq!(reopened.list(None, true).len(), 3);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn select_clone_thread_inbound_matches_owner_and_ignores_archived_or_bots() {
        let dir = temp_dir("inbound");
        let reg = CloneRegistry::open(&dir.join("state")).unwrap();
        reg.insert(CloneRecord {
            clone_id: "clone-lead-main-abcd1234".to_owned(),
            owner_bot: "lead-main".to_owned(),
            parent_channel: 100,
            thread_id: 9001,
            name: "测试分身".to_owned(),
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
            watermark: 9005,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::default(),
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        })
        .unwrap();

        let owner_msg = json!({
            "t": "MESSAGE_CREATE",
            "d": {
                "id": "9010",
                "guild_id": "3",
                "channel_id": "9001",
                "author": {"id": "1", "bot": false},
                "content": "继续排查"
            }
        });
        let matched = select_clone_thread_inbound(
            &owner_msg,
            &reg,
            Id::new(3).unwrap(),
            Id::new(1).unwrap(),
            "lead-main",
        )
        .unwrap();
        assert_eq!(matched.0.clone_id, "clone-lead-main-abcd1234");
        assert_eq!(matched.1.id.get(), 9010);

        // Wrong owner bot ignores it.
        assert!(
            select_clone_thread_inbound(
                &owner_msg,
                &reg,
                Id::new(3).unwrap(),
                Id::new(1).unwrap(),
                "batonbird",
            )
            .is_none()
        );

        // Archived clone ignores new messages.
        reg.archive("clone-lead-main-abcd1234").unwrap();
        assert!(
            select_clone_thread_inbound(
                &owner_msg,
                &reg,
                Id::new(3).unwrap(),
                Id::new(1).unwrap(),
                "lead-main",
            )
            .is_none()
        );

        // Authorized delegate with explicit @bot wakes active clone; no mention or restricted domain rejects.
        reg.revive("clone-lead-main-abcd1234").unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "trusted_delegates": [{"user": 77, "all_private_solo": true}],
            "bots": [
                {"actor_key": "lead-main", "bot": 40, "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [{
                "lane_key": "lead-solo",
                "channel": 100,
                "bot_actor": "lead-main",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q"),
                    "conversation": "11111111-1111-1111-1111-111111111111"
                }
            }]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let del_no_mention = json!({
            "t": "MESSAGE_CREATE",
            "d": {
                "id": "9011",
                "guild_id": "3",
                "channel_id": "9001",
                "author": {"id": "77", "bot": false},
                "content": "just watching",
                "mentions": []
            }
        });
        assert!(
            select_clone_thread_inbound_with_delegates(
                &del_no_mention,
                &daemon,
                &reg,
                Id::new(3).unwrap(),
                Id::new(1).unwrap(),
                Id::new(40).unwrap(),
                "lead-main",
            )
            .is_none()
        );
        let del_with_mention = json!({
            "t": "MESSAGE_CREATE",
            "d": {
                "id": "9012",
                "guild_id": "3",
                "channel_id": "9001",
                "author": {"id": "77", "bot": false},
                "content": "<@40> help check",
                "mentions": [{"id": "40"}]
            }
        });
        let del_matched = select_clone_thread_inbound_with_delegates(
            &del_with_mention,
            &daemon,
            &reg,
            Id::new(3).unwrap(),
            Id::new(1).unwrap(),
            Id::new(40).unwrap(),
            "lead-main",
        )
        .unwrap();
        assert_eq!(
            del_matched.1.origin,
            InboundOrigin::SoloDelegate {
                sender_id: Id::new(77).unwrap()
            }
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn adopt_mode_a_existing_thread_and_mode_b_desktop_proxy_roundtrip() {
        use crate::{
            daemon::desktop_ipc::handle_desktop_send,
            desktop_pull::{DesktopHub, DesktopQueue},
            preview::PreviewHttp,
        };
        use std::io::Read;
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };

        struct AdoptMw(Arc<Mutex<Vec<(String, String, Value)>>>);
        impl Middleware for AdoptMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().to_string();
                let path = req.uri().path().to_owned();
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"50","bot":true}"#.to_vec()))?);
                }
                if method == "GET" && path.contains("/channels/300") && !path.contains("/messages/")
                {
                    let body = json!({"id":"300","guild_id":"3","type":0,"permission_overwrites":[{"id":"3","type":0,"allow":"0","deny":"1024"},{"id":"1","type":1,"allow":"68608","deny":"0"},{"id":"50","type":1,"allow":"68608","deny":"0"}]}).to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "GET" && path == "/api/v10/guilds/3" {
                    return Ok(Response::builder().status(200).body(
                        Body::builder().data(
                            br#"{"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if method == "GET" && path == "/api/v10/guilds/3/members/50" {
                    return Ok(Response::builder().status(200).body(
                        Body::builder().data(
                            br#"{"user":{"id":"50","bot":true},"roles":[],"communication_disabled_until":null}"#.to_vec(),
                        ),
                    )?);
                }
                if method == "GET" && path == "/api/v10/guilds/3/roles" {
                    return Ok(Response::builder().status(200).body(
                        Body::builder().data(br#"[{"id":"3","permissions":"0"}]"#.to_vec()),
                    )?);
                }
                let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                let orig_msg = json!({
                    "id": "8900",
                    "channel_id": "8888",
                    "guild_id": "3",
                    "content": "查下结算",
                    "author": {"id": "1", "bot": false},
                    "type": 0,
                    "edited_timestamp": null,
                    "tts": false,
                    "mention_everyone": false,
                    "attachments": []
                });
                let reply_msg = json!({
                    "id": "9001",
                    "channel_id": "8888",
                    "guild_id": "3",
                    "content": "代理回复已送达",
                    "author": {"id": "50", "bot": true},
                    "type": 19,
                    "flags": 0,
                    "timestamp": "2026-12-26T00:00:00Z",
                    "edited_timestamp": null,
                    "tts": false,
                    "mention_everyone": false,
                    "embeds": [],
                    "attachments": [],
                    "nonce": "bb:r:8900",
                    "message_reference": {"message_id": "8900", "channel_id": "8888", "guild_id": "3"},
                    "referenced_message": orig_msg
                });
                if method == "GET" && path == "/api/v10/channels/8888/messages/8900" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(orig_msg.to_string().into_bytes()))?);
                }
                if method == "GET" && path == "/api/v10/channels/8888/messages" {
                    let body = json!([reply_msg, orig_msg]).to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                self.0
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone(), payload));
                if method == "PUT" && path.contains("/thread-members/") {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(Vec::new()))?);
                }
                if method == "POST" && path.ends_with("/threads") {
                    return Ok(Response::builder()
                        .status(201)
                        .body(Body::builder().data(br#"{"id":"8888","type":11}"#.to_vec()))?);
                }
                let body = reply_msg.to_string();
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?)
            }
        }

        let dir = temp_dir("adopt");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead-work", "bot": 50, "display_name": "💼 工作助理", "keychain_service": "s", "keychain_account": "j"}
            ],
            "routes": [
                {
                    "lane_key": "lead-work-solo",
                    "channel": 300,
                    "bot_actor": "lead-work",
                    "trust_domain": "company",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead-work"),
                        "conversation": "33333333-2222-3333-4444-555555555555",
                        "workspace_root": dir
                    }
                }
            ],
            "local_peers": [
                {
                    "actor_key": "billing-sync",
                    "display_name": "账单同步",
                    "trust_domain": "company",
                    "queue_dir": dir.join("q-billing")
                }
            ]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(AdoptMw(Arc::clone(&calls))),
                Id::new(50).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let mut clients = BTreeMap::new();
        clients.insert("lead-work".to_owned(), Arc::clone(&api));
        let mut qs = BTreeMap::new();
        qs.insert(
            "billing-sync".to_owned(),
            DesktopQueue::open(&dir.join("q-billing")).unwrap(),
        );
        let hub = Arc::new(DesktopHub::new(qs));
        let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
        let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
        let model_catalog = Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
            &daemon,
        ));
        let telemetry = Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon));
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: Some(Arc::clone(&hub)),
            telemetry,
            socket_path: dir.join("d.sock"),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::new(ConversationLocks::default()),
            overrides,
            model_catalog,
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(super::super::ask::AskStore::new()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        });

        // Mode A: adopt existing Codex session into an existing Thread ID (no create_thread POST!).
        let mode_a = handle_clone_adopt(
            &ctx,
            "lead-work",
            "DemoProject",
            Some(7777),
            None,
            None,
            Some("demo-project"),
            Some("codex"),
            Some("codex-sess-999"),
            None,
            None,
            true,
            None,
            None,
            None,
            None,
            None,
            false,
            None,
            None,
        );
        assert_eq!(mode_a["ok"], true);
        assert_eq!(mode_a["mode"], "headless");
        assert_eq!(mode_a["created_thread"], false);
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "POST" && p.ends_with("/threads"))
        );
        let rec_a = clones.get("demo-project").unwrap();
        assert_eq!(
            rec_a.engine_sessions.get("codex").map(String::as_str),
            Some("codex-sess-999")
        );
        assert!(rec_a.pending_fork);

        // Mode B: adopt desktop_actor into a newly created Thread.
        let mode_b = handle_clone_adopt(
            &ctx,
            "lead-work",
            "账单同步",
            None,
            None,
            None,
            Some("billing-sync"),
            None,
            None,
            None,
            None,
            false,
            Some("billing-sync"),
            None,
            None,
            None,
            None,
            true,
            None,
            None,
        );
        assert_eq!(mode_b["ok"], true);
        assert_eq!(mode_b["mode"], "desktop_proxy");
        assert_eq!(mode_b["created_thread"], true);
        assert_eq!(mode_b["clone"]["thread_id"], 8888);
        assert_eq!(mode_b["clone"]["desktop_actor"], "billing-sync");
        assert_eq!(mode_b["clone"]["mirror_desktop_turns"], true);
        assert_eq!(mode_b["clone"]["mirror_scope"], "all");
        {
            let recorded = calls.lock().unwrap();
            assert!(
                recorded
                    .iter()
                    .any(|(m, p, _)| m == "PUT" && p == "/api/v10/channels/7777/thread-members/1")
            );
            assert!(
                recorded
                    .iter()
                    .any(|(m, p, _)| m == "PUT" && p == "/api/v10/channels/8888/thread-members/1")
            );
        }
        let toggled_off = handle_clone_mirror(&ctx, "billing-sync", false, None);
        assert_eq!(toggled_off["ok"], true);
        assert_eq!(toggled_off["mirror_desktop_turns"], false);
        assert_eq!(toggled_off["mirror_scope"], "all");
        let toggled_headless = handle_clone_mirror(&ctx, "demo-project", true, None);
        assert_eq!(toggled_headless["ok"], false);
        assert_eq!(
            toggled_headless["error"],
            "clone_mirror_requires_desktop_actor"
        );
        let toggled_all = handle_clone_mirror(&ctx, "billing-sync", true, Some("all"));
        assert_eq!(toggled_all["ok"], true);
        assert_eq!(toggled_all["mirror_scope"], "all");

        // Unknown desktop_actor without conversation/transcript still fails closed.
        let missing_dyn = handle_clone_adopt(
            &ctx,
            "lead-work",
            "Missing",
            None,
            None,
            None,
            Some("missing-dyn"),
            None,
            None,
            None,
            None,
            false,
            Some("nonexistent-actor"),
            None,
            None,
            None,
            None,
            false,
            None,
            None,
        );
        assert_eq!(missing_dyn["ok"], false);
        assert_eq!(missing_dyn["error"], "clone_desktop_actor_unknown");

        // Dynamic zero-restart desktop_actor with conversation + mirror_scope=all succeeds and registers queue.
        let dyn_tp = dir.join("dyn-transcript.jsonl");
        let dyn_ok = handle_clone_adopt(
            &ctx,
            "lead-work",
            "动态桌面分身",
            Some(8899),
            None,
            None,
            Some("dyn-worker"),
            None,
            None,
            None,
            None,
            false,
            Some("dyn-worker"),
            Some("11111111-2222-3333-4444-555555555555"),
            Some(&dyn_tp),
            None,
            None,
            true,
            Some("all"),
            None,
        );
        assert_eq!(dyn_ok["ok"], true, "{dyn_ok}");
        assert_eq!(dyn_ok["clone"]["mirror_scope"], "all");
        let dyn_rec = clones.get("dyn-worker").unwrap();
        let (dyn_qdir, resolved_tp, _) = resolve_clone_desktop_meta(&daemon, &dyn_rec).unwrap();
        assert_eq!(dyn_qdir, daemon.config.state_dir.join("queues/dyn-worker"));
        assert_eq!(resolved_tp.as_deref(), Some(dyn_tp.as_path()));
        assert!(
            hub.bot_statuses()
                .iter()
                .any(|s| s["bot"].as_str() == Some("dyn-worker"))
        );
        let dyn_synth = synthesize_compiled_route(&daemon, &dyn_rec).unwrap();
        assert!(matches!(
            dyn_synth.spec.runtime,
            DaemonRuntimeSpec::DesktopPull {
                mirror_desktop_turns: true,
                mirror_scope: crate::daemon_config::MirrorScope::All,
                ..
            }
        ));
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "POST" && p.ends_with("/threads"))
        );

        // Synthetic route for Mode B clone is DesktopPull so /model is read-only.
        let rec_b = clones.get("billing-sync").unwrap();
        let synth = synthesize_compiled_route(&daemon, &rec_b).unwrap();
        assert!(matches!(
            synth.spec.runtime,
            DaemonRuntimeSpec::DesktopPull { .. }
        ));

        // Enqueue inbound message into billing-sync, claim via wait, and reply back to Thread 8888 via owner bot.
        let item = crate::desktop_pull::DesktopQueueItem {
            seq: 0,
            bot: "billing-sync".to_owned(),
            lane_key: "billing-sync".to_owned(),
            guild: 3,
            channel: 8888,
            channel_alias: Some("billing-sync".to_owned()),
            msg_id: 8900,
            reference_id: None,
            received_epoch: now_epoch_secs(),
            sender_id: 1,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "查下结算".to_owned(),
            prompt: "查下结算".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            one_way_wakeup: false,
            hop: 0,
            effective_max_hops: 0,
            chain_root: 8900,
            trace_channel: 8888,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        hub.enqueue_inbound(
            item,
            api,
            None,
            Some(dir.clone()),
            None,
            std::time::Duration::from_secs(60),
        )
        .unwrap();
        let claimed = hub
            .wait_for_next(
                "billing-sync",
                true,
                Some(std::time::Duration::from_secs(1)),
                &ctx.stopping,
            )
            .unwrap();
        assert_eq!(claimed["ok"], true);
        let reply_res = handle_desktop_send(
            &ctx,
            &hub,
            "billing-sync",
            None,
            Some(8900),
            Some("代理回复已送达"),
            None,
            None,
            false,
            false,
            true,
        )
        .unwrap();
        assert_eq!(reply_res["ok"], true);
        assert_eq!(reply_res["channel"], 8888);
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "POST" && p == "/api/v10/channels/8888/messages")
        );

        // Soft archive & revive preserve Mode B binding and Mode A session intact.
        assert_eq!(
            clones.archive("billing-sync").unwrap().status,
            CloneStatus::Archived
        );
        assert_eq!(
            clones.revive("billing-sync").unwrap().status,
            CloneStatus::Active
        );
        assert_eq!(
            clones
                .get("demo-project")
                .unwrap()
                .engine_sessions
                .get("codex")
                .map(String::as_str),
            Some("codex-sess-999")
        );

        // AGY --fork with explicit one_shot must fail-closed without inserting a clone record.
        let agy_fork = handle_clone_adopt(
            &ctx,
            "lead-work",
            "AgyForkBad",
            Some(9999),
            None,
            None,
            Some("agy-fork-bad"),
            Some("agy"),
            Some("11111111-2222-3333-4444-555555555555"),
            None,
            None,
            true,
            None,
            None,
            None,
            None,
            Some("one_shot"),
            false,
            None,
            None,
        );
        assert_eq!(agy_fork["ok"], false);
        assert_eq!(agy_fork["error"], "fork_unsupported_for_agy");
        assert!(clones.get("agy-fork-bad").is_none());

        // Grok --fork is rejected cleanly via EngineCapabilities.
        let grok_fork = handle_clone_adopt(
            &ctx,
            "lead-work",
            "GrokForkBad",
            Some(9997),
            None,
            None,
            Some("grok-fork-bad"),
            Some("grok"),
            Some("grok-sess-1"),
            None,
            None,
            true,
            None,
            None,
            None,
            None,
            None,
            false,
            None,
            None,
        );
        assert_eq!(grok_fork["ok"], false);
        assert_eq!(grok_fork["error"], "fork_unsupported");
        assert!(clones.get("grok-fork-bad").is_none());

        // AGY --fork with omitted transport defaults to Persistent and sets pending_fork.
        let agy_fork_acp = handle_clone_adopt(
            &ctx,
            "lead-work",
            "AgyForkAcp",
            Some(9998),
            None,
            None,
            Some("agy-fork-acp"),
            Some("agy"),
            Some("11111111-2222-3333-4444-555555555555"),
            None,
            None,
            true,
            None,
            None,
            None,
            None,
            None,
            false,
            None,
            None,
        );
        assert_eq!(agy_fork_acp["ok"], true);
        let rec_acp = clones.get("agy-fork-acp").unwrap();
        assert!(rec_acp.pending_fork);
        assert_eq!(
            rec_acp.transport,
            Some(crate::daemon_config::TransportMode::Persistent)
        );
        // Verify default transport resolution matrix.
        assert_eq!(
            resolve_clone_transport(ActiveEngine::Codex, false, None),
            Some(crate::daemon_config::TransportMode::Persistent)
        );
        assert_eq!(
            resolve_clone_transport(ActiveEngine::Agy, false, None),
            Some(crate::daemon_config::TransportMode::Persistent)
        );
        assert_eq!(
            resolve_clone_transport(
                ActiveEngine::Codex,
                false,
                Some(crate::daemon_config::TransportMode::OneShot),
            ),
            Some(crate::daemon_config::TransportMode::OneShot)
        );
        assert_eq!(
            resolve_clone_transport(ActiveEngine::Grok, false, None),
            None
        );
        assert_eq!(resolve_clone_transport(ActiveEngine::Agy, true, None), None);
        assert_eq!(
            clones.get("demo-project").unwrap().transport,
            Some(crate::daemon_config::TransportMode::Persistent)
        );
        // Verify clones.json backward-compat when `linked_roots` is omitted.
        let mut legacy_val = serde_json::to_value(&rec_acp).unwrap();
        legacy_val.as_object_mut().unwrap().remove("linked_roots");
        let parsed_legacy: CloneRecord = serde_json::from_value(legacy_val).unwrap();
        assert!(parsed_legacy.linked_roots.is_empty());

        // clone switch cycles codex -> grok -> agy -> codex preserving engine_sessions.
        let sw_grok = handle_clone_switch(&ctx, "demo-project", "grok", None, Some("high"));
        assert_eq!(sw_grok["ok"], true);
        assert_eq!(sw_grok["previous_engine"], "codex");
        assert_eq!(sw_grok["engine"], "grok");
        assert_eq!(sw_grok["effort"], "high");
        assert_eq!(sw_grok["engine_sessions"]["codex"], "codex-sess-999");
        assert_eq!(sw_grok["in_flight"], false);
        assert_eq!(sw_grok["effective_on"], "immediate");

        // In-flight clone switch/transport report `next_turn` without evicting live work.
        {
            let _busy = clones.enter_in_flight("demo-project");
            let sw_busy = handle_clone_switch(&ctx, "demo-project", "agy", None, None);
            assert_eq!(sw_busy["ok"], true);
            assert_eq!(sw_busy["previous_engine"], "grok");
            assert_eq!(sw_busy["engine"], "agy");
            assert_eq!(sw_busy["in_flight"], true);
            assert_eq!(sw_busy["effective_on"], "next_turn");
            assert_eq!(sw_busy["engine_sessions"]["codex"], "codex-sess-999");

            let tr_busy = handle_clone_transport(&ctx, "demo-project", "one_shot");
            assert_eq!(tr_busy["ok"], true);
            assert_eq!(tr_busy["transport"], "one_shot");
            assert_eq!(tr_busy["in_flight"], true);
            assert_eq!(tr_busy["effective_on"], "next_turn");
        }
        let tr_idle = handle_clone_transport(&ctx, "demo-project", "persistent");
        assert_eq!(tr_idle["ok"], true);
        assert_eq!(tr_idle["in_flight"], false);
        assert_eq!(tr_idle["effective_on"], "immediate");

        let sw_codex = handle_clone_switch(&ctx, "demo-project", "codex", Some("gpt-5.4"), None);
        assert_eq!(sw_codex["ok"], true);
        assert_eq!(sw_codex["previous_engine"], "agy");
        assert_eq!(sw_codex["engine"], "codex");
        assert_eq!(sw_codex["model"], "gpt-5.4");
        assert_eq!(sw_codex["in_flight"], false);
        assert_eq!(sw_codex["effective_on"], "immediate");
        assert_eq!(sw_codex["engine_sessions"]["codex"], "codex-sess-999");

        // desktop_proxy clone rejects clone switch.
        let sw_proxy = handle_clone_switch(&ctx, "billing-sync", "grok", None, None);
        assert_eq!(sw_proxy["ok"], false);
        assert_eq!(sw_proxy["error"], "clone_desktop_proxy_unsupported");

        // Archive with summary delivers auto-handback to owner queue (handback_sent == true),
        // while manual peer send from an archived clone remains blocked.
        let mut qs2 = BTreeMap::new();
        qs2.insert(
            "lead-work".to_owned(),
            DesktopQueue::open(&dir.join("q-lead-work")).unwrap(),
        );
        let hub2 = Arc::new(DesktopHub::new(qs2));
        let ctx_arch = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&ctx.daemon),
            hub: Some(Arc::clone(&hub2)),
            telemetry: Arc::clone(&ctx.telemetry),
            socket_path: ctx.socket_path.clone(),
            clients: ctx.clients.clone(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::clone(&ctx.conv_locks),
            overrides: Arc::clone(&ctx.overrides),
            model_catalog: Arc::clone(&ctx.model_catalog),
            explicit_handbacks: Arc::clone(&ctx.explicit_handbacks),
            ask_store: Arc::clone(&ctx.ask_store),
            session_pool: Arc::clone(&ctx.session_pool),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::clone(&ctx.live),
            stopping: Arc::clone(&ctx.stopping),
        });
        let arch = handle_clone_archive(&ctx_arch, "demo-project", Some("夜间验收通过"));
        assert_eq!(arch["ok"], true);
        assert_eq!(arch["handback_sent"], true);
        assert_eq!(hub2.bot_statuses()[0]["pending"], 1);
        let manual_after_arch = super::super::peer_bus::handle_peer_send(
            &ctx_arch,
            "demo-project",
            "lead-work",
            "followup",
            None,
            "归档后手动发信应被拦",
            true,
        );
        assert_eq!(manual_after_arch["ok"], false);
        assert_eq!(manual_after_arch["error"], "peer_bus_clone_archived");
        let sw_arch = handle_clone_switch(&ctx_arch, "demo-project", "grok", None, None);
        assert_eq!(sw_arch["ok"], false);
        assert_eq!(sw_arch["error"], "clone_archived");

        // Rename active clone succeeds and updates registry + Discord thread; archived fails.
        let rn_arch = handle_clone_rename(&ctx_arch, "demo-project", "新标题");
        assert_eq!(rn_arch["ok"], false);
        assert_eq!(rn_arch["error"], "clone_archived");
        let _ = handle_clone_revive(&ctx_arch, "demo-project");
        let rn_ok = handle_clone_rename(&ctx_arch, "demo-project", "缺陷复盘");
        assert_eq!(rn_ok["ok"], true);
        assert_eq!(rn_ok["new_name"], "缺陷复盘");
        assert_eq!(rn_ok["thread_renamed"], true);
        assert_eq!(clones.get("demo-project").unwrap().name, "缺陷复盘");
        let rn_bad = handle_clone_rename(&ctx_arch, "demo-project", "   ");
        assert_eq!(rn_bad["ok"], false);
        assert_eq!(rn_bad["error"], "clone_name_invalid");

        // Verify V2.4 default 7-day auto-archive, title prefix helpers, and
        // THREAD_UPDATE bidirectional sync + anti-loop guards.
        assert_eq!(DEFAULT_THREAD_AUTO_ARCHIVE_MINS, 10080);
        assert_eq!(format_archived_thread_title("缺陷复盘"), "✅ 缺陷复盘");
        assert_eq!(
            format_archived_thread_title("✅ ✅ 缺陷复盘"),
            "✅ 缺陷复盘"
        );
        assert_eq!(strip_archived_title_prefix("✅ ✅ 缺陷复盘"), "缺陷复盘");
        let long_title = "a".repeat(120);
        let truncated = format_archived_thread_title(&long_title);
        assert!(truncated.starts_with("✅ "));
        assert_eq!(truncated.chars().count(), 100);

        let create_post = calls
            .lock()
            .unwrap()
            .iter()
            .find(|(m, p, _)| m == "POST" && p.ends_with("/threads"))
            .map(|(_, _, b)| b.clone())
            .unwrap();
        assert_eq!(create_post["auto_archive_duration"], 10080);

        // Wrong owner bot is ignored.
        let ev_cold = ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 7777,
            name: Some("缺陷复盘".to_owned()),
            archived: true,
            locked: false,
        };
        assert_eq!(
            handle_thread_update_sync(&ctx_arch, "other-bot", &ev_cold, Instant::now()),
            ThreadSyncDecision::IgnoredWrongOwner
        );
        // Cold sleep (archived: true, locked: false) keeps clone Active.
        // Pass a timestamp past the post-revive echo window so cold sleep is exercised directly.
        let after_guard = Instant::now() + Duration::from_secs(10);
        assert_eq!(
            handle_thread_update_sync(&ctx_arch, "lead-work", &ev_cold, after_guard),
            ThreadSyncDecision::IgnoredColdSleep
        );
        assert_eq!(
            clones.get("demo-project").unwrap().status,
            CloneStatus::Active
        );

        // Native Lock archives, strips bilateral links, renames with `✅ `,
        // and posts 1 silent L3 parent receipt WITHOUT waking the owner bot LLM.
        let before_hb = hub2.bot_statuses()[0]["pending"].as_u64().unwrap_or(0);
        let ev_lock = ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 7777,
            name: Some("缺陷复盘".to_owned()),
            archived: true,
            locked: true,
        };
        calls.lock().unwrap().clear();
        assert_eq!(
            handle_thread_update_sync(&ctx_arch, "lead-work", &ev_lock, Instant::now()),
            ThreadSyncDecision::SyncedArchive
        );
        assert_eq!(
            clones.get("demo-project").unwrap().status,
            CloneStatus::Archived
        );
        assert_eq!(
            hub2.bot_statuses()[0]["pending"].as_u64().unwrap_or(0),
            before_hb
        );
        // Duplicate echo right after Lock is suppressed without a second silent receipt.
        assert_eq!(
            handle_thread_update_sync(&ctx_arch, "lead-work", &ev_lock, Instant::now()),
            ThreadSyncDecision::IgnoredSuppressed
        );
        assert_eq!(
            hub2.bot_statuses()[0]["pending"].as_u64().unwrap_or(0),
            before_hb
        );
        // Confirm rename happened BEFORE archive+lock, and 1 silent L3 receipt landed on parent channel 300.
        let lock_calls = calls.lock().unwrap().clone();
        let silent_receipts: Vec<_> = lock_calls
            .iter()
            .filter(|(m, p, b)| {
                m == "POST"
                    && p == "/api/v10/channels/300/messages"
                    && b.get("flags") == Some(&json!(FLAG_SUPPRESS_NOTIFICATIONS))
            })
            .collect();
        assert_eq!(silent_receipts.len(), 1);
        assert!(
            silent_receipts[0].2["content"]
                .as_str()
                .unwrap_or("")
                .starts_with("-# 🗄️ ")
        );
        let rename_pos = lock_calls
            .iter()
            .position(|(m, p, b)| {
                m == "PATCH" && p == "/api/v10/channels/7777" && b.get("name").is_some()
            })
            .unwrap();
        let arch_pos = lock_calls
            .iter()
            .position(|(m, p, b)| {
                m == "PATCH"
                    && p == "/api/v10/channels/7777"
                    && b.get("locked") == Some(&json!(true))
            })
            .unwrap();
        assert!(rename_pos < arch_pos);
        assert_eq!(lock_calls[rename_pos].2["name"], "✅ 缺陷复盘");

        // Opposite action (native Unlock) is NOT blocked by echo guard: revives and strips prefix.
        calls.lock().unwrap().clear();
        let ev_unlock = ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 7777,
            name: Some("✅ 缺陷复盘".to_owned()),
            archived: false,
            locked: false,
        };
        assert_eq!(
            handle_thread_update_sync(&ctx_arch, "lead-work", &ev_unlock, Instant::now()),
            ThreadSyncDecision::SyncedRevive
        );
        assert_eq!(
            clones.get("demo-project").unwrap().status,
            CloneStatus::Active
        );
        assert_eq!(clones.get("demo-project").unwrap().name, "缺陷复盘");
        let unlock_calls = calls.lock().unwrap().clone();
        let unarch_pos = unlock_calls
            .iter()
            .position(|(m, p, b)| {
                m == "PATCH"
                    && p == "/api/v10/channels/7777"
                    && b.get("locked") == Some(&json!(false))
            })
            .unwrap();
        let restore_pos = unlock_calls
            .iter()
            .position(|(m, p, b)| {
                m == "PATCH" && p == "/api/v10/channels/7777" && b.get("name").is_some()
            })
            .unwrap();
        assert!(unarch_pos < restore_pos);
        assert_eq!(unlock_calls[restore_pos].2["name"], "缺陷复盘");

        // Live THREAD_UPDATE manual rename sync + 0-token L3 subtext lint + CLI anti-duplicate.
        let t_rename = Instant::now() + Duration::from_secs(10);
        calls.lock().unwrap().clear();
        let topo_before = crate::daemon::federation::topology_dirty_gen();
        let ev_ren_ok = ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 7777,
            name: Some("支付链路压测复盘".to_owned()),
            archived: false,
            locked: false,
        };
        assert_eq!(
            handle_thread_update_sync(&ctx_arch, "lead-work", &ev_ren_ok, t_rename),
            ThreadSyncDecision::SyncedRename
        );
        assert_eq!(clones.get("demo-project").unwrap().name, "支付链路压测复盘");
        let persisted: Value = serde_json::from_slice(&fs::read(&clones.path).unwrap()).unwrap();
        assert_eq!(
            persisted["clones"]["demo-project"]["name"],
            "支付链路压测复盘"
        );
        assert!(crate::daemon::federation::topology_dirty_gen() > topo_before);
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
        );
        // Replaying the same synced title is a no-op.
        assert_eq!(
            handle_thread_update_sync(&ctx_arch, "lead-work", &ev_ren_ok, t_rename),
            ThreadSyncDecision::IgnoredAlreadyInState
        );

        // Non-compliant manual rename emits exactly 1 silent L3 `-# ⚠️ ` subtext.
        let topo_before_bad = crate::daemon::federation::topology_dirty_gen();
        let ev_ren_bad = ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 7777,
            name: Some("🚀短".to_owned()),
            archived: false,
            locked: false,
        };
        assert_eq!(
            handle_thread_update_sync(&ctx_arch, "lead-work", &ev_ren_bad, t_rename),
            ThreadSyncDecision::SyncedRename
        );
        assert_eq!(clones.get("demo-project").unwrap().name, "🚀短");
        assert!(crate::daemon::federation::topology_dirty_gen() > topo_before_bad);
        let warn_posts: Vec<_> = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
            .cloned()
            .collect();
        assert_eq!(warn_posts.len(), 1);
        assert_eq!(warn_posts[0].2["flags"], json!(FLAG_SUPPRESS_NOTIFICATIONS));
        assert!(
            warn_posts[0].2["content"]
                .as_str()
                .unwrap_or("")
                .starts_with("-# ⚠️ ")
        );

        // Anti-duplicate: mid-PATCH echo with expected name is suppressed (0 L3 posts).
        calls.lock().unwrap().clear();
        clones.thread_sync_guards.lock().unwrap().clear();
        clones.begin_rename_sync(7777, "🔧短", t_rename);
        let ev_mid_echo = ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 7777,
            name: Some("🔧短".to_owned()),
            archived: false,
            locked: false,
        };
        assert_eq!(
            handle_thread_update_sync(
                &ctx_arch,
                "lead-work",
                &ev_mid_echo,
                t_rename + Duration::from_secs(1)
            ),
            ThreadSyncDecision::IgnoredSuppressed
        );
        clones.clear_rename_sync(7777);
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
        );

        // CLI `handle_clone_rename` returns JSON `name_warnings` and suppresses its own echo.
        let rn_warn = handle_clone_rename(&ctx_arch, "demo-project", "🎯短");
        assert_eq!(rn_warn["ok"], true);
        assert!(
            rn_warn["name_warnings"]
                .as_array()
                .is_some_and(|a| !a.is_empty())
        );
        let ev_cli_echo = ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 7777,
            name: Some("🎯短".to_owned()),
            archived: false,
            locked: false,
        };
        assert!(matches!(
            handle_thread_update_sync(
                &ctx_arch,
                "lead-work",
                &ev_cli_echo,
                Instant::now() + Duration::from_secs(1)
            ),
            ThreadSyncDecision::IgnoredAlreadyInState | ThreadSyncDecision::IgnoredSuppressed
        ));
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
        );

        // Manual rename within 8s to a DIFFERENT risky title is NOT suppressed.
        let ev_diff_bad = ThreadUpdateEvent {
            guild_id: 3,
            thread_id: 7777,
            name: Some("🔥旧".to_owned()),
            archived: false,
            locked: false,
        };
        assert_eq!(
            handle_thread_update_sync(
                &ctx_arch,
                "lead-work",
                &ev_diff_bad,
                Instant::now() + Duration::from_secs(2)
            ),
            ThreadSyncDecision::SyncedRename
        );
        let diff_posts: Vec<_> = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p == "/api/v10/channels/7777/messages")
            .cloned()
            .collect();
        assert_eq!(diff_posts.len(), 1);
        assert_eq!(diff_posts[0].2["flags"], json!(FLAG_SUPPRESS_NOTIFICATIONS));
        assert!(
            diff_posts[0].2["content"]
                .as_str()
                .unwrap_or("")
                .starts_with("-# ⚠️ ")
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn thread_sync_guard_handles_403_fallback_without_false_revive() {
        let dir = std::env::temp_dir().join(format!("batonbird-sync-guard-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let clones = CloneRegistry::open(&dir).unwrap();
        let t0 = Instant::now();
        // Simulate archive 403 fallback where Discord only accepted `archived: true, locked: false`.
        clones.begin_thread_sync(7777, t0);
        assert!(clones.should_suppress_thread_update(7777, false, t0 + Duration::from_secs(1)));
        assert!(clones.should_suppress_thread_update(7777, true, t0 + Duration::from_secs(1)));
        clones.finish_thread_sync(7777, false, false, t0 + Duration::from_secs(1));
        assert!(clones.should_suppress_thread_update(7777, false, t0 + Duration::from_secs(3)));
        assert!(!clones.should_suppress_thread_update(7777, true, t0 + Duration::from_secs(3)));
        // After TTL expires, nothing is suppressed.
        assert!(!clones.should_suppress_thread_update(7777, false, t0 + Duration::from_secs(10)));
        // Brief unarchive guard suppresses transient frames briefly (<= 500ms)
        // while allowing a real Unlock 1s later to revive immediately.
        clones.finish_thread_sync(7777, true, true, t0 + Duration::from_secs(10));
        assert!(clones.should_suppress_thread_update(
            7777,
            false,
            t0 + Duration::from_secs(10) + Duration::from_millis(100)
        ));
        assert!(clones.should_suppress_thread_update(
            7777,
            true,
            t0 + Duration::from_secs(10) + Duration::from_millis(100)
        ));
        assert!(!clones.should_suppress_thread_update(
            7777,
            false,
            t0 + Duration::from_secs(10) + Duration::from_millis(500)
        ));
        assert!(!clones.should_suppress_thread_update(7777, false, t0 + Duration::from_secs(11)));
        assert!(clones.should_suppress_thread_update(7777, true, t0 + Duration::from_secs(11)));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn dedup_rename_and_429_skip_and_fast_unlock_after_lock() {
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };
        struct ArchiveMw {
            calls: Arc<Mutex<Vec<(String, String, Value)>>>,
            fail_first_rename: bool,
            rate_limit_rename: bool,
        }
        impl Middleware for ArchiveMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                let mut bytes = Vec::new();
                let _ = std::io::Read::read_to_end(&mut req.into_body().into_reader(), &mut bytes);
                let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                let mut calls = self.calls.lock().unwrap();
                calls.push((method.clone(), path.clone(), body.clone()));
                let rename_count = calls
                    .iter()
                    .filter(|(m, _, b)| m == "PATCH" && b.get("name").is_some())
                    .count();
                drop(calls);
                if method == "GET" && path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))?);
                }
                if method == "PATCH" && body.get("name").is_some() {
                    if self.rate_limit_rename {
                        return Ok(Response::builder().status(429).body(
                            Body::builder().data(
                                br#"{"message":"rate limited","retry_after":590.0,"global":false}"#
                                    .to_vec(),
                            ),
                        )?);
                    }
                    if self.fail_first_rename && rename_count == 1 {
                        return Ok(Response::builder()
                            .status(400)
                            .body(Body::builder().data(br#"{"code":50083}"#.to_vec()))?);
                    }
                }
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"7777"}"#.to_vec()))?)
            }
        }

        let tid = Id::new(7777).unwrap();
        // 1. Deduplicated archive & revive skip redundant PATCH name calls.
        let calls1 = Arc::new(Mutex::new(Vec::new()));
        let api1 = DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(ArchiveMw {
                calls: Arc::clone(&calls1),
                fail_first_rename: false,
                rate_limit_rename: false,
            }),
            Id::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        assert_eq!(
            archive_and_rename_thread(&api1, tid, "Audit", Some("✅ Audit")),
            (true, true, false)
        );
        assert!(revive_and_restore_thread_title(
            &api1,
            tid,
            "Audit",
            Some("Audit")
        ));
        assert!(
            calls1
                .lock()
                .unwrap()
                .iter()
                .all(|(_, _, b)| b.get("name").is_none())
        );

        // 2. Rename 429 skips decoration gracefully and leaves global cooldown clear.
        let calls2 = Arc::new(Mutex::new(Vec::new()));
        let api2 = DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(ArchiveMw {
                calls: Arc::clone(&calls2),
                fail_first_rename: false,
                rate_limit_rename: true,
            }),
            Id::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        assert_eq!(
            archive_and_rename_thread(&api2, tid, "Audit", Some("Audit")),
            (true, true, false)
        );
        assert!(api2.blocked_until().is_none());

        // 3. Brief unarchive during archive does not block genuine Unlock 1s later.
        let calls3 = Arc::new(Mutex::new(Vec::new()));
        let api3 = DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(ArchiveMw {
                calls: Arc::clone(&calls3),
                fail_first_rename: true,
                rate_limit_rename: false,
            }),
            Id::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let dir =
            std::env::temp_dir().join(format!("batonbird-fast-unlock-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let clones = CloneRegistry::open(&dir).unwrap();
        let t0 = Instant::now();
        let (_, locked, brief_unarch) =
            archive_and_rename_thread(&api3, tid, "Audit", Some("Audit"));
        assert!(locked && brief_unarch);
        clones.finish_thread_sync(tid.get(), locked, brief_unarch, t0);
        // Echo at 100ms is suppressed; genuine Unlock at 1s passes through.
        assert!(clones.should_suppress_thread_update(
            tid.get(),
            false,
            t0 + Duration::from_millis(100)
        ));
        assert!(!clones.should_suppress_thread_update(
            tid.get(),
            false,
            t0 + Duration::from_secs(1)
        ));
        assert!(clones.should_suppress_thread_update(tid.get(), true, t0 + Duration::from_secs(1)));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_thread_update_event_validates_guild_and_metadata() {
        let guild = Id::new(3).unwrap();
        let frame = json!({
            "t": "THREAD_UPDATE",
            "d": {
                "id": "7777",
                "guild_id": "3",
                "name": "✅ API Audit",
                "thread_metadata": {"archived": true, "locked": true}
            }
        });
        let ev = parse_thread_update_event(&frame, guild).unwrap();
        assert_eq!(ev.thread_id, 7777);
        assert_eq!(ev.name.as_deref(), Some("✅ API Audit"));
        assert!(ev.archived && ev.locked);
        assert!(parse_thread_update_event(&frame, Id::new(9).unwrap()).is_none());
    }

    #[test]
    fn in_flight_ids_returns_sorted_active_clones_and_clears() {
        let dir =
            std::env::temp_dir().join(format!("batonbird-clone-inflight-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let clones = CloneRegistry::open(&dir).unwrap();
        assert!(clones.in_flight_ids().is_empty());

        let f_b = clones.in_flight_flag("clone-b");
        let f_a = clones.in_flight_flag("clone-a");
        let f_c = clones.in_flight_flag("clone-c");
        f_b.store(true, Ordering::Release);
        f_a.store(true, Ordering::Release);
        f_c.store(false, Ordering::Release);
        assert_eq!(clones.in_flight_ids(), vec!["clone-a", "clone-b"]);

        f_a.store(false, Ordering::Release);
        assert_eq!(clones.in_flight_ids(), vec!["clone-b"]);

        f_b.store(false, Ordering::Release);
        assert!(clones.in_flight_ids().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_clone_identity_prompt_en_has_no_cjk() {
        let rec = CloneRecord {
            clone_id: "c-en".to_owned(),
            owner_bot: "owner".to_owned(),
            thread_id: 12345,
            parent_channel: 100,
            name: "Audit".to_owned(),
            engine: ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            transport: None,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            trust_domain: "personal".to_owned(),
            cwd: PathBuf::from("/tmp"),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            status: CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            pending_fork: false,
            linked_clones: std::collections::BTreeSet::new(),
            linked_roots: std::collections::BTreeSet::new(),
            watermark: 0,
            created_epoch: 1,
            archived_epoch: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::default(),
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        let en = build_clone_identity_prompt(&rec, "Owner", crate::i18n::Locale::En);
        assert!(en.contains("independent Clone Thread"));
        assert!(!en.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)));
        let zh = build_clone_identity_prompt(&rec, "主人", crate::i18n::Locale::ZhCn);
        assert!(zh.contains("独立分身"));

        for (policy, allow, needle_en, needle_zh) in [
            (
                crate::daemon_config::CloneToRootPolicy::OwnerOnly,
                vec![],
                "requires your owner or an explicit `clone link`",
                "需经本尊转交或先建 `clone link`",
            ),
            (
                crate::daemon_config::CloneToRootPolicy::Allowlist,
                vec!["batonbird".to_owned()],
                "allowlisted same-domain root bots (batonbird)",
                "同域白名单本尊（batonbird）",
            ),
            (
                crate::daemon_config::CloneToRootPolicy::SameDomain,
                vec![],
                "any same-domain non-restricted root bot in 1 hop",
                "1 跳直连同域内任意非受限本尊",
            ),
        ] {
            let p_en = build_clone_identity_prompt_with_policy(
                &rec,
                "Owner",
                policy,
                &allow,
                crate::i18n::Locale::En,
            );
            assert!(p_en.contains(needle_en));
            assert!(!p_en.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)));
            let p_zh = build_clone_identity_prompt_with_policy(
                &rec,
                "主人",
                policy,
                &allow,
                crate::i18n::Locale::ZhCn,
            );
            assert!(p_zh.contains(needle_zh));
        }
    }

    #[test]
    fn clone_spawn_and_adopt_add_owner_as_thread_member_and_tolerate_403() {
        use std::io::Read;
        struct MemberMock {
            member_status: Arc<std::sync::atomic::AtomicU16>,
            calls: Arc<Mutex<Vec<(String, String)>>>,
        }
        impl ureq::middleware::Middleware for MemberMock {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if path == "/api/v10/users/@me" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(br#"{"id":"50","bot":true}"#.to_vec()),
                    )?);
                }
                self.calls
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone()));
                if method == "POST" && path.ends_with("/threads") {
                    let body = if self.member_status.load(Ordering::Acquire) == 204 {
                        br#"{"id":"9101","type":11}"#.to_vec()
                    } else {
                        br#"{"id":"9102","type":11}"#.to_vec()
                    };
                    return Ok(ureq::http::Response::builder()
                        .status(201)
                        .body(ureq::Body::builder().data(body))?);
                }
                if method == "PUT" && path.contains("/thread-members/") {
                    let code = self.member_status.load(Ordering::Acquire);
                    return Ok(ureq::http::Response::builder()
                        .status(code)
                        .body(ureq::Body::builder().data(Vec::new()))?);
                }
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(br#"{"id":"9999"}"#.to_vec()))?)
            }
        }
        let dir = temp_dir("spawn-member");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 42,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead-work", "bot": 50, "display_name": "Lead", "keychain_service": "s", "keychain_account": "j"}
            ],
            "routes": [{
                "lane_key": "lead-work-solo",
                "channel": 300,
                "bot_actor": "lead-work",
                "trust_domain": "company",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-lead-work"),
                    "conversation": "33333333-2222-3333-4444-555555555555",
                    "workspace_root": dir
                }
            }]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let member_status = Arc::new(std::sync::atomic::AtomicU16::new(204));
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(MemberMock {
                    member_status: Arc::clone(&member_status),
                    calls: Arc::clone(&calls),
                }),
                Id::new(50).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let mut clients = BTreeMap::new();
        clients.insert("lead-work".to_owned(), api);
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: None,
            telemetry: Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("d.sock"),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::new(CloneRegistry::open(&dir.join("state")).unwrap()),
            conv_locks: Arc::new(ConversationLocks::default()),
            overrides: Arc::new(RuntimeOverridesStore::open(&dir.join("state"))),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
                &daemon,
            )),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(super::super::ask::AskStore::new()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(false)),
            stopping: Arc::new(AtomicBool::new(false)),
        });

        let ok_204 = handle_clone_spawn(
            &ctx,
            "lead-work",
            "Spawn Ok",
            "codex",
            None,
            None,
            None,
            None,
            false,
            None,
            false,
            None,
            "Check sidebar",
        );
        assert_eq!(ok_204["ok"], true);
        assert_eq!(ok_204["clone"]["thread_id"], 9101);

        member_status.store(403, Ordering::Release);
        let ok_403_spawn = handle_clone_spawn(
            &ctx,
            "lead-work",
            "Spawn Warn",
            "codex",
            None,
            None,
            None,
            None,
            false,
            None,
            false,
            None,
            "Tolerate 403",
        );
        assert_eq!(ok_403_spawn["ok"], true);
        assert_eq!(ok_403_spawn["clone"]["thread_id"], 9102);

        let ok_403_adopt = handle_clone_adopt(
            &ctx,
            "lead-work",
            "Adopt Warn",
            Some(9200),
            None,
            None,
            Some("adopt-warn"),
            Some("codex"),
            Some("codex-sess-1"),
            None,
            None,
            false,
            None,
            None,
            None,
            None,
            None,
            false,
            None,
            None,
        );
        assert_eq!(ok_403_adopt["ok"], true);

        let recorded = calls.lock().unwrap();
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "PUT" && p == "/api/v10/channels/9101/thread-members/42")
        );
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "PUT" && p == "/api/v10/channels/9102/thread-members/42")
        );
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "PUT" && p == "/api/v10/channels/9200/thread-members/42")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn thread_cold_sleep_skips_lifecycle_hook_while_lock_and_unlock_fire() {
        use std::os::unix::fs::PermissionsExt;

        let dir = temp_dir("thread-lifecycle-hooks");
        let archive_json = dir.join("archive.json");
        let revive_json = dir.join("revive.json");
        let archive_script = dir.join("archive.sh");
        let revive_script = dir.join("revive.sh");
        fs::write(
            &archive_script,
            format!("#!/bin/sh\ncat > '{}'\n", archive_json.display()),
        )
        .unwrap();
        fs::write(
            &revive_script,
            format!("#!/bin/sh\ncat > '{}'\n", revive_json.display()),
        )
        .unwrap();
        fs::set_permissions(&archive_script, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&revive_script, fs::Permissions::from_mode(0o755)).unwrap();

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "lifecycle_hooks": [
                {"event": "clone_archive", "command": [archive_script]},
                {"event": "clone_revive", "command": [revive_script]}
            ],
            "bots": [
                {"actor_key": "lead", "bot": 2, "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [{
                "lane_key": "lead-work",
                "channel": 100,
                "bot_actor": "lead",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let clones = Arc::new(CloneRegistry::open(&daemon.config.state_dir).unwrap());
        clones
            .insert(CloneRecord {
                clone_id: "hook-clone".to_owned(),
                owner_bot: "lead".to_owned(),
                parent_channel: 100,
                thread_id: 7777,
                name: "Hook Clone".to_owned(),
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
                created_epoch: 1,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: None,
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: None,
            telemetry: Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("desktop.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::new(ConversationLocks::default()),
            overrides: Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir)),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
                &daemon,
            )),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(
                super::super::ask::AskStore::open(&daemon.config.state_dir).unwrap(),
            ),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        });

        let now = Instant::now();
        assert_eq!(
            handle_thread_update_sync(
                &ctx,
                "lead",
                &ThreadUpdateEvent {
                    guild_id: 3,
                    thread_id: 7777,
                    name: Some("Hook Clone".to_owned()),
                    archived: true,
                    locked: false,
                },
                now,
            ),
            ThreadSyncDecision::IgnoredColdSleep
        );
        thread::sleep(Duration::from_millis(120));
        assert!(!archive_json.exists());
        assert!(!revive_json.exists());

        assert_eq!(
            handle_thread_update_sync(
                &ctx,
                "lead",
                &ThreadUpdateEvent {
                    guild_id: 3,
                    thread_id: 7777,
                    name: Some("Hook Clone".to_owned()),
                    archived: true,
                    locked: true,
                },
                now + Duration::from_secs(1),
            ),
            ThreadSyncDecision::SyncedArchive
        );
        let mut archived_ev: Option<Value> = None;
        for _ in 0..60 {
            if let Ok(raw) = fs::read_to_string(&archive_json)
                && let Ok(val) = serde_json::from_str::<Value>(&raw)
            {
                archived_ev = Some(val);
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
        let archived_ev = archived_ev.expect("archive hook payload should be written");
        assert_eq!(archived_ev["event"], "clone_archive");
        assert_eq!(archived_ev["trigger"], "thread_lock");
        assert!(!revive_json.exists());

        assert_eq!(
            handle_thread_update_sync(
                &ctx,
                "lead",
                &ThreadUpdateEvent {
                    guild_id: 3,
                    thread_id: 7777,
                    name: Some("✅ Hook Clone".to_owned()),
                    archived: false,
                    locked: false,
                },
                now + Duration::from_secs(20),
            ),
            ThreadSyncDecision::SyncedRevive
        );
        let mut revived_ev: Option<Value> = None;
        for _ in 0..60 {
            if let Ok(raw) = fs::read_to_string(&revive_json)
                && let Ok(val) = serde_json::from_str::<Value>(&raw)
            {
                revived_ev = Some(val);
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
        let revived_ev = revived_ev.expect("revive hook payload should be written");
        assert_eq!(revived_ev["event"], "clone_revive");
        assert_eq!(revived_ev["trigger"], "thread_unlock");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clone_turn_notify_mode_locks_all_four_cells() {
        let mid = Id::new(42).unwrap();
        let owner_direct = CloneTurnNotifyMode::OwnerDirect { reply_to: mid };
        assert_eq!(owner_direct.reply_base_flags(), 0);
        assert_eq!(owner_direct.reply_anchor(true), Some((mid, true)));
        assert_eq!(owner_direct.reply_anchor(false), Some((mid, false)));
        assert!(owner_direct.failure_alert_owner());
        assert_eq!(owner_direct.failure_flags(), 0);

        let interactive = CloneTurnNotifyMode::OwnerInteractive;
        assert_eq!(interactive.reply_base_flags(), 0);
        assert_eq!(interactive.reply_anchor(true), None);
        assert!(interactive.failure_alert_owner());
        assert_eq!(interactive.failure_flags(), 0);

        let bg_peer = CloneTurnNotifyMode::BackgroundSilent {
            alert_owner_on_failure: false,
        };
        assert_eq!(bg_peer.reply_base_flags(), FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(bg_peer.reply_anchor(true), None);
        assert!(!bg_peer.failure_alert_owner());
        assert_eq!(bg_peer.failure_flags(), FLAG_SUPPRESS_NOTIFICATIONS);

        let bg_spawn = CloneTurnNotifyMode::BackgroundSilent {
            alert_owner_on_failure: true,
        };
        assert_eq!(bg_spawn.reply_base_flags(), FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(bg_spawn.reply_anchor(true), None);
        assert!(bg_spawn.failure_alert_owner());
        assert_eq!(bg_spawn.failure_flags(), 0);

        let bg_handback = CloneTurnNotifyMode::BackgroundHandback;
        assert_eq!(bg_handback.reply_base_flags(), FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(bg_handback.reply_anchor(true), None);
        assert!(!bg_handback.failure_alert_owner());
        assert_eq!(bg_handback.failure_flags(), FLAG_SUPPRESS_NOTIFICATIONS);

        let del = Id::new(77).unwrap();
        let delegate_direct = CloneTurnNotifyMode::DelegateDirect {
            reply_to: mid,
            sender_id: del,
        };
        assert_eq!(delegate_direct.reply_base_flags(), 0);
        assert_eq!(delegate_direct.reply_anchor(true), Some((mid, true)));
        assert!(!delegate_direct.failure_alert_owner());
        assert_eq!(delegate_direct.failure_mention_user(1), Some(77));
        assert_eq!(delegate_direct.failure_flags(), 0);
        assert_eq!(
            delegate_direct.cockpit_success_policy(),
            super::super::cockpit::CockpitCompletionPolicy::ClearStaleOnly
        );

        assert_eq!(
            owner_direct.cockpit_success_policy(),
            super::super::cockpit::CockpitCompletionPolicy::InsertOrRefresh
        );
        assert_eq!(
            interactive.cockpit_success_policy(),
            super::super::cockpit::CockpitCompletionPolicy::InsertOrRefresh
        );
        assert_eq!(
            bg_spawn.cockpit_success_policy(),
            super::super::cockpit::CockpitCompletionPolicy::InsertOrRefresh
        );
        assert_eq!(
            bg_handback.cockpit_success_policy(),
            super::super::cockpit::CockpitCompletionPolicy::RefreshExistingOnly
        );
        assert_eq!(
            bg_peer.cockpit_success_policy(),
            super::super::cockpit::CockpitCompletionPolicy::ClearStaleOnly
        );
    }

    #[cfg(unix)]
    #[test]
    fn mid_turn_archived_clone_suppresses_posts_patches_and_recent_completion() {
        use std::os::unix::fs::PermissionsExt;
        use ureq::http::{Response, Uri};
        use ureq::middleware::MiddlewareNext;
        use ureq::{Body, SendBody};

        #[derive(Clone)]
        struct RecordingMw {
            calls: Arc<Mutex<Vec<(String, String)>>>,
            delete_status: u16,
            delete_body: &'static [u8],
        }

        impl ureq::middleware::Middleware for RecordingMw {
            fn handle(
                &self,
                request: ureq::http::Request<SendBody<'_>>,
                next: MiddlewareNext<'_>,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let _ = next;
                let method = request.method().as_str().to_owned();
                let path = request
                    .uri()
                    .path_and_query()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| request.uri().to_string());
                self.calls
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone()));
                if method == "DELETE" {
                    return Ok(Response::builder()
                        .status(self.delete_status)
                        .body(Body::builder().data(self.delete_body.to_vec()))?);
                }
                if method == "GET" && path.contains("/users/@me") {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))?);
                }
                let _: Uri = request.uri().clone();
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"99999"}"#.to_vec()))?)
            }
        }

        // 1. cleanup_archived_clone_turn sends ONLY DELETE even when Discord returns 400 / 50083.
        let calls_del = Arc::new(Mutex::new(Vec::new()));
        let api_del = DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(RecordingMw {
                calls: Arc::clone(&calls_del),
                delete_status: 400,
                delete_body: br#"{"code":50083,"message":"Thread is archived"}"#,
            }),
            Id::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let tid = Id::new(8899001122).unwrap();
        calls_del.lock().unwrap().clear();
        cleanup_archived_clone_turn(&api_del, tid, "c-arch", 101, Id::new(8899001999), false);
        let recorded = calls_del.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, "DELETE");
        assert!(recorded[0].1.contains("/messages/8899001999"));

        // 2. execute_clone_turn where the clone is archived mid-turn returns Err("clone_archived"),
        //    emits zero POST/PATCH calls, and records zero recent_completions entry for that thread.
        let dir = std::env::temp_dir().join(format!(
            "batonbird-midturn-arch-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("state")).unwrap();

        let started_flag = dir.join("started.flag");
        let archived_flag = dir.join("archived.flag");
        let fake_agy = dir.join("fake-agy.sh");
        fs::write(
            &fake_agy,
            format!(
                "#!/bin/sh\ntouch {}\ni=0\nwhile [ ! -f {} ] && [ \"$i\" -lt 200 ]; do\n  sleep 0.02\n  i=$((i+1))\ndone\nexit 137\n",
                started_flag.display(),
                archived_flag.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "quota": {"agy_executable": fake_agy},
            "bots": [{"actor_key": "ops", "bot": 11, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "ops-solo",
                "channel": 200,
                "bot_actor": "ops",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": dir,
                    "executable": fake_agy,
                    "conversation": "11111111-2222-3333-4444-555555555555",
                    "profile": 7,
                    "worker": 6,
                    "models": ["neon"]
                }
            }]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                crate::daemon_config::DaemonConfig::from_json_bytes(
                    &serde_json::to_vec(&doc).unwrap(),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let clones = Arc::new(CloneRegistry::open(&dir.join("state")).unwrap());
        let unique_tid = 777000000000000000 + (std::process::id() as u64);
        let rec = CloneRecord {
            clone_id: "c-self".to_owned(),
            owner_bot: "ops".to_owned(),
            parent_channel: 200,
            thread_id: unique_tid,
            name: "Self Archive".to_owned(),
            engine: ActiveEngine::Agy,
            model: Some("neon".to_owned()),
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
            created_epoch: 1,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: Some(crate::daemon_config::TransportMode::OneShot),
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        clones.insert(rec).unwrap();

        let calls_turn = Arc::new(Mutex::new(Vec::new()));
        let api_turn = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(RecordingMw {
                    calls: Arc::clone(&calls_turn),
                    delete_status: 400,
                    delete_body: br#"{"code":50083}"#,
                }),
                Id::new(11).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let clones_bg = Arc::clone(&clones);
        let started_bg = started_flag.clone();
        let archived_bg = archived_flag.clone();
        let archiver = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !started_bg.exists() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(10));
            }
            let _ = clones_bg.archive("c-self");
            let _ = fs::write(&archived_bg, b"1");
        });
        let overrides = Arc::new(RuntimeOverridesStore::open(&dir.join("state")));
        let conv_locks = Arc::new(ConversationLocks::default());
        let model_catalog = Arc::new(super::super::model_catalog::ModelCatalogStore::new(
            Duration::from_secs(60),
            None,
        ));
        let session_pool = Arc::new(super::super::session_pool::EngineSessionPool::new());
        let live = Arc::new(AtomicBool::new(true));
        let res = execute_clone_turn(
            &daemon,
            &clones,
            &api_turn,
            &conv_locks,
            &overrides,
            &model_catalog,
            &session_pool,
            &live,
            "c-self",
            707,
            "archive yourself",
            None,
            CloneTurnNotifyMode::OwnerDirect {
                reply_to: Id::new(707).unwrap(),
            },
        );
        archiver.join().unwrap();
        assert_eq!(res.unwrap_err(), "clone_archived");
        let turn_calls = calls_turn.lock().unwrap().clone();
        assert!(
            turn_calls
                .iter()
                .all(|(m, p)| !(m == "POST" && p.contains("/messages"))
                    && !(m == "PATCH" && p.contains("/messages"))),
            "archived clone must not POST or PATCH messages: {turn_calls:?}"
        );
        assert!(
            !super::super::cockpit::mark_channel_seen_in_global_for_test(unique_tid),
            "archived clone must not record a recent_completion"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn archive_cancels_wakes_cleans_dynamic_queue_and_wake_auth_enforces_domain() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-clone-wake-cleanup-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("state")).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 1,
            "owner": 9,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead", "bot": 2, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "fam", "bot": 3, "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [
                {
                    "lane_key": "lead-solo",
                    "channel": 100,
                    "bot_actor": "lead",
                    "trust_domain": "personal",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead"),
                        "conversation": "11111111-2222-3333-4444-555555555555"
                    }
                },
                {
                    "lane_key": "fam-solo",
                    "channel": 101,
                    "bot_actor": "fam",
                    "trust_domain": "family_restricted",
                    "surface": {
                        "kind": "shared_locked",
                        "allowed_senders": [9],
                        "require_mention": true
                    },
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-fam"),
                        "conversation": "22222222-3333-4444-5555-666666666666"
                    }
                }
            ]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let clones = Arc::new(CloneRegistry::open(&daemon.config.state_dir).unwrap());
        let mk_clone = |cid: &str, tid: u64, actor: &str, domain: &str| CloneRecord {
            clone_id: cid.to_owned(),
            owner_bot: "lead".to_owned(),
            parent_channel: 100,
            thread_id: tid,
            name: cid.to_owned(),
            engine: ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: domain.to_owned(),
            status: CloneStatus::Active,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: 1,
            archived_epoch: None,
            watermark: 0,
            desktop_actor: Some(actor.to_owned()),
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        clones
            .insert(mk_clone("c-dyn", 8001, "dyn-actor-1", "personal"))
            .unwrap();
        clones
            .insert(mk_clone("c-shared-route", 8002, "lead", "personal"))
            .unwrap();
        clones
            .insert(mk_clone(
                "c-restricted",
                8003,
                "dyn-actor-2",
                "family_restricted",
            ))
            .unwrap();

        let mut queues = BTreeMap::new();
        queues.insert(
            "lead".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-lead")).unwrap(),
        );
        queues.insert(
            "dyn-actor-1".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-dyn-1")).unwrap(),
        );
        let hub = Arc::new(crate::desktop_pull::DesktopHub::new(queues));

        #[derive(Clone)]
        struct OkFixtureMw;
        impl ureq::middleware::Middleware for OkFixtureMw {
            fn handle(
                &self,
                request: ureq::http::Request<ureq::SendBody<'_>>,
                next: ureq::middleware::MiddlewareNext<'_>,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let _ = next;
                let path = request.uri().path();
                let data = if path.contains("/users/@me") {
                    br#"{"id":"2","bot":true}"#.to_vec()
                } else {
                    br#"{"id":"8001","archived":true,"locked":true}"#.to_vec()
                };
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(data))?)
            }
        }
        let api_lead = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(OkFixtureMw),
                Id::new(2).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let mut clients = BTreeMap::new();
        clients.insert("lead".to_owned(), api_lead);

        let wakes =
            Arc::new(super::super::wake::WakeStore::open(&daemon.config.state_dir).unwrap());
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: Some(Arc::clone(&hub)),
            telemetry: Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("desktop.sock"),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::new(ConversationLocks::default()),
            overrides: Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir)),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
                &daemon,
            )),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(
                super::super::ask::AskStore::open(&daemon.config.state_dir).unwrap(),
            ),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::clone(&wakes),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        });

        // Auth checks: self-wake allowed for active personal clone & root bot; denied for restricted
        assert!(super::super::wake::authorize_wake_pair(&ctx, "lead", "lead").is_ok());
        assert!(super::super::wake::authorize_wake_pair(&ctx, "c-dyn", "c-dyn").is_ok());
        assert_eq!(
            super::super::wake::authorize_wake_pair(&ctx, "fam", "fam").err(),
            Some("wake_domain_restricted")
        );
        assert_eq!(
            super::super::wake::authorize_wake_pair(&ctx, "c-restricted", "c-restricted").err(),
            Some("wake_domain_restricted")
        );
        assert!(super::super::wake::authorize_wake_pair(&ctx, "c-dyn", "lead").is_ok());

        // Schedule a pending wake targeting c-dyn
        let now = crate::live_trace::now_epoch_secs();
        let added = super::super::wake::handle_wake_add(
            &ctx,
            "c-dyn",
            None,
            None,
            Some(300),
            None,
            Some("Check later"),
            "self check",
        );
        assert_eq!(added["ok"], true);
        assert_eq!(wakes.list_pending(Some("c-dyn")).len(), 1);

        // Seed an unread completion for c-dyn; archiving must clear it.
        super::super::cockpit::record_recent_completion(
            "lead",
            8001,
            Some(999),
            true,
            true,
            Some("pending unread"),
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(8001),
            1
        );

        // Archiving c-dyn cancels pending wake, clears unread completion, and drops idle dynamic queue from bot_statuses()
        let arch = handle_clone_archive(&ctx, "c-dyn", None);
        assert_eq!(arch["ok"], true);
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(8001),
            0
        );
        assert!(wakes.list_pending(Some("c-dyn")).is_empty());
        assert!(!hub.bot_statuses().iter().any(|s| s["bot"] == "dyn-actor-1"));

        // Archived clone rejects new self-wake and claimed wake skips without reviving
        assert_eq!(
            super::super::wake::authorize_wake_pair(&ctx, "c-dyn", "c-dyn").err(),
            Some("wake_target_archived")
        );
        let ghost = super::super::wake::WakeRecord {
            id: "w-ghost".to_owned(),
            from: "c-dyn".to_owned(),
            to: "c-dyn".to_owned(),
            intent: "dispatch".to_owned(),
            title: None,
            body: "should skip".to_owned(),
            created_at: now,
            fire_at: now - 10,
            status: super::super::wake::WakeStatus::Pending,
            fired_at: None,
            cancelled_at: None,
            note: None,
        };
        wakes.add_record(ghost, now).unwrap();
        let (due, _) = wakes.claim_due_wakes(now);
        assert_eq!(due.len(), 1);
        super::super::wake::dispatch_claimed_wake(Arc::clone(&ctx), due[0].0.clone(), 10);
        assert_eq!(clones.get("c-dyn").unwrap().status, CloneStatus::Archived);
        let all = wakes.list_records(Some("c-dyn"), true);
        let ghost_after = all.iter().find(|r| r.id == "w-ghost").unwrap();
        assert_eq!(
            ghost_after.status,
            super::super::wake::WakeStatus::SkippedArchived
        );

        // Archiving a clone sharing configured route `lead` MUST preserve `lead`'s queue
        let arch2 = handle_clone_archive(&ctx, "c-shared-route", None);
        assert_eq!(arch2["ok"], true);
        assert!(hub.bot_statuses().iter().any(|s| s["bot"] == "lead"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn desktop_clone_self_archive_aborts_trace_and_settles_in_flight_even_for_local_peer() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-clone-self-archive-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("state")).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 1,
            "owner": 9,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead", "bot": 2, "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [
                {
                    "lane_key": "lead-solo",
                    "channel": 100,
                    "bot_actor": "lead",
                    "trust_domain": "personal",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead"),
                        "conversation": "11111111-2222-3333-4444-555555555555"
                    }
                }
            ],
            "local_peers": [
                {
                    "actor_key": "peer-desk",
                    "display_name": "Peer Desk",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-peer"),
                    "enabled": true,
                    "conversation": "22222222-3333-4444-5555-666666666666",
                    "delivery": "push",
                    "desktop_reply_mode": "auto"
                }
            ]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let clones = Arc::new(CloneRegistry::open(&daemon.config.state_dir).unwrap());
        clones
            .insert(CloneRecord {
                clone_id: "peer-desk-thread".to_owned(),
                owner_bot: "lead".to_owned(),
                parent_channel: 100,
                thread_id: 8101,
                name: "Peer Desk".to_owned(),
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
                created_epoch: 1,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: Some("peer-desk".to_owned()),
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns: true,
                mirror_scope: crate::daemon_config::MirrorScope::All,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();

        let mut q_peer = crate::desktop_pull::DesktopQueue::open(&dir.join("q-peer")).unwrap();
        let item_peer = crate::desktop_pull::DesktopQueueItem {
            seq: 0,
            bot: "peer-desk".to_owned(),
            lane_key: "peer-desk-thread".to_owned(),
            guild: 1,
            channel: 8101,
            channel_alias: Some("peer-desk-thread".to_owned()),
            msg_id: 5001,
            sender_id: 9,
            sender_label: "Owner".to_owned(),
            sender_is_bot: false,
            sender_actor: None,
            content: "done, archive".to_owned(),
            prompt: "done, archive".to_owned(),
            reference_id: None,
            received_epoch: 1_798_500_000,
            is_collab: false,
            deliver_to_home: false,
            one_way_wakeup: false,
            hop: 0,
            effective_max_hops: 0,
            chain_root: 5001,
            trace_channel: 8101,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        assert!(q_peer.enqueue(item_peer).unwrap().is_some());
        let claimed = q_peer.claim_next("peer-desk").unwrap().unwrap();
        assert_eq!(claimed.msg_id, 5001);

        let mut q_lead = crate::desktop_pull::DesktopQueue::open(&dir.join("q-lead")).unwrap();
        let item_lead = crate::desktop_pull::DesktopQueueItem {
            seq: 0,
            bot: "lead".to_owned(),
            lane_key: "lead-solo".to_owned(),
            guild: 1,
            channel: 100,
            channel_alias: Some("lead-solo".to_owned()),
            msg_id: 6001,
            sender_id: 9,
            sender_label: "Owner".to_owned(),
            sender_is_bot: false,
            sender_actor: None,
            content: "keep running".to_owned(),
            prompt: "keep running".to_owned(),
            reference_id: None,
            received_epoch: 1_798_500_000,
            is_collab: false,
            deliver_to_home: false,
            one_way_wakeup: false,
            hop: 0,
            effective_max_hops: 0,
            chain_root: 6001,
            trace_channel: 100,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        assert!(q_lead.enqueue(item_lead).unwrap().is_some());
        assert!(q_lead.claim_next("lead").unwrap().is_some());

        let mut queues = BTreeMap::new();
        queues.insert("lead".to_owned(), q_lead);
        queues.insert("peer-desk".to_owned(), q_peer);
        let hub = Arc::new(crate::desktop_pull::DesktopHub::new(queues));

        let http_calls = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        #[derive(Clone)]
        struct ArchiveTraceMw(Arc<std::sync::Mutex<Vec<(String, String)>>>);
        impl ureq::middleware::Middleware for ArchiveTraceMw {
            fn handle(
                &self,
                request: ureq::http::Request<ureq::SendBody<'_>>,
                _: ureq::middleware::MiddlewareNext<'_>,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let method = request.method().to_string();
                let path = request.uri().path().to_owned();
                if path != "/api/v10/users/@me" {
                    self.0.lock().unwrap().push((method.clone(), path.clone()));
                }
                let (status, data) = if path == "/api/v10/users/@me" {
                    (200, br#"{"id":"2","bot":true}"#.to_vec())
                } else if method == "DELETE" {
                    (204, Vec::new())
                } else {
                    (
                        200,
                        br#"{"id":"8101","archived":true,"locked":true}"#.to_vec(),
                    )
                };
                Ok(ureq::http::Response::builder()
                    .status(status)
                    .body(ureq::Body::builder().data(data))?)
            }
        }
        let api_lead = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(ArchiveTraceMw(Arc::clone(&http_calls))),
                Id::new(2).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let sess_peer = crate::desktop_pull::DesktopTraceSession::start_with_test_timing(
            Arc::clone(&api_lead),
            Id::new(8101).unwrap(),
            Id::new(5001).unwrap(),
            Id::new(9200),
            "peer-desk".to_owned(),
            crate::desktop_pull::TraceTimingConfig {
                poll_interval: Duration::from_millis(20),
                progress_patch_interval: Duration::from_millis(20),
                idle_patch_interval: Duration::from_secs(60),
                transient_backoff_override: Some(Duration::from_secs(60)),
                post_retry_cooldown: Duration::from_secs(60),
            },
        );
        hub.insert_test_trace(
            "peer-desk",
            Id::new(8101).unwrap(),
            Id::new(5001).unwrap(),
            Arc::clone(&api_lead),
            sess_peer,
        );
        let mut clients = BTreeMap::new();
        clients.insert("lead".to_owned(), api_lead);

        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: Some(Arc::clone(&hub)),
            telemetry: Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("desktop.sock"),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::new(ConversationLocks::default()),
            overrides: Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir)),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
                &daemon,
            )),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(
                super::super::ask::AskStore::open(&daemon.config.state_dir).unwrap(),
            ),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::open(&daemon.config.state_dir).unwrap()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        });

        let arch = handle_clone_archive(&ctx, "peer-desk-thread", None);
        assert_eq!(arch["ok"], true);
        assert!(hub.in_flight("peer-desk").is_none());
        assert!(!hub.has_active_trace("peer-desk"));
        // Unrelated route `lead` stays completely untouched.
        assert_eq!(hub.in_flight("lead").map(|i| i.msg_id), Some(6001));
        // Open trace card 9200 was deleted cleanly without firing message PATCHes on 9200.
        let calls = http_calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|(m, p)| m == "DELETE" && p == "/api/v10/channels/8101/messages/9200")
        );
        assert!(
            !calls
                .iter()
                .any(|(m, p)| m == "PATCH" && p == "/api/v10/channels/8101/messages/9200")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clone_switch_persists_canonical_ir_and_strips_nested_envelopes() {
        let dir = temp_dir("switch-ir");
        let state_dir = dir.join("state");
        let ws = dir.join("ws");
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&ws).unwrap();
        let cfg = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": state_dir,
            "bots": [{
                "actor_key": "lead-work",
                "bot": 10,
                "display_name": "Lead Work",
                "keychain_service": "s",
                "keychain_account": "a"
            }],
            "routes": [{
                "lane_key": "lead-work-solo",
                "channel": 200,
                "bot_actor": "lead-work",
                "trust_domain": "work",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": ws,
                    "executable": crate::platform::paths::test_dummy_executable(),
                    "conversation": "22222222-2222-3333-4444-555555555555",
                    "profile": 7,
                    "worker": 6,
                    "models": [MODEL, PLANNER],
                    "transport": "persistent"
                }
            }]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&cfg).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let clones = Arc::new(CloneRegistry::open(&state_dir).unwrap());
        clones
            .insert(CloneRecord {
                clone_id: "c-ir-sw".to_owned(),
                owner_bot: "lead-work".to_owned(),
                parent_channel: 200,
                thread_id: 9101,
                name: "IR Switch Test".to_owned(),
                engine: ActiveEngine::Agy,
                model: None,
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "work".to_owned(),
                status: CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: Some(ActiveEngine::Agy),
                cwd: ws.clone(),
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
                transport: Some(crate::daemon_config::TransportMode::Persistent),
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::All,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: Some("Keep SOP intact".to_owned()),
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();
        // Seed handoff history containing a nested envelope from an earlier switch.
        engines::record_handoff_turn(
            &state_dir,
            "c-ir-sw",
            ActiveEngine::Agy,
            "[CROSS_ENGINE_HANDOFF | from=codex | target=agy]\nold envelope\n[/CROSS_ENGINE_HANDOFF]\nActual request: preserve audit trail",
            "Done: audit trail preserved.",
        );
        let ctx = DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: None,
            telemetry: Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("desktop.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::new(ConversationLocks::default()),
            overrides: Arc::new(RuntimeOverridesStore::open(&state_dir)),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
                &daemon,
            )),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(super::super::ask::AskStore::new()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        };
        // First switch has no native transcript -> honestly reports L3 fallback while still stripping nested envelopes.
        let sw = handle_clone_switch_ex(&ctx, "c-ir-sw", "codex", None, None, None, false);
        assert_eq!(sw["ok"], true, "switch failed: {sw}");
        assert_eq!(sw["fidelity"], "L3");
        assert!(sw["ir_events"].as_u64().unwrap() >= 1);
        assert!(sw["ir_stripped_envelopes"].as_u64().unwrap() >= 1);
        assert!(clones.get("c-ir-sw").unwrap().pending_ir_hydration);
        let saved_evs = super::super::ir::IrStore::load_events(&state_dir, "c-ir-sw");
        assert!(
            saved_evs
                .iter()
                .any(|e| e.text.contains("preserve audit trail"))
        );
        assert!(
            !saved_evs
                .iter()
                .any(|e| e.text.contains("CROSS_ENGINE_HANDOFF"))
        );
        // Switching again without a native transcript must NOT silently promote L3 to L2.
        let sw_l3_again = handle_clone_switch_ex(&ctx, "c-ir-sw", "grok", None, None, None, false);
        assert_eq!(sw_l3_again["ok"], true);
        assert_eq!(sw_l3_again["fidelity"], "L3");
        // Seed an L2 archive and confirm subsequent switch preserves L2 honestly.
        let mut man = super::super::ir::IrStore::load_manifest(&state_dir, "c-ir-sw").unwrap();
        man.fidelity = super::super::ir::FidelityLevel::L2SemanticIr;
        super::super::ir::IrStore::save(&state_dir, &man, &saved_evs).unwrap();
        let sw_l2 = handle_clone_switch_ex(&ctx, "c-ir-sw", "agy", None, None, None, false);
        assert_eq!(sw_l2["ok"], true);
        assert_eq!(sw_l2["fidelity"], "L2");
        // Workspace cwd stays strictly free of cold IR files.
        assert!(!ws.join("ir").exists());
        let _ = fs::remove_dir_all(&dir);
    }
}
