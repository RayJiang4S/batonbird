use super::super::desktop_ipc::DesktopIpcContext;
use super::super::engines::ActiveEngine;
use super::super::overrides::LaneRuntimeOverride;
use super::CLONES_FILE;
use super::MAX_CLONE_ID_LEN;
use super::RenameSyncGuard;
use super::ThreadSyncGuard;
use crate::collab::is_restricted_shared_domain;
use crate::daemon_config::ValidatedDaemon;
use crate::lane_runtime::Result;
use crate::lane_runtime::ensure_private_dir;
use crate::live_trace::now_epoch_secs;
use ring::rand::{SecureRandom, SystemRandom};
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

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
pub(super) struct CloneRegistryState {
    version: u32,
    pub(super) clones: BTreeMap<String, CloneRecord>,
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

pub(super) fn clone_name_warnings_for(
    ctx: &DesktopIpcContext,
    rec: &CloneRecord,
) -> Vec<super::super::ingress::lint::NamingWarning> {
    let active_local = ctx.clones.list(None, false);
    let remote_nodes = ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let aliases = ctx.daemon.hot_ingress_aliases();
    let channel_names = ctx.merged_channel_names_snapshot();
    super::super::ingress::lint::lint_clone_name(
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
    pub(super) path: PathBuf,
    pub(super) state: Mutex<CloneRegistryState>,
    cancellers: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
    in_flight: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
    in_flight_started: Mutex<BTreeMap<String, Arc<std::sync::atomic::AtomicI64>>>,
    pub(super) thread_sync_guards: Mutex<BTreeMap<u64, ThreadSyncGuard>>,
    rename_sync_guards: Mutex<BTreeMap<u64, RenameSyncGuard>>,
}

pub(crate) struct FlagGuard(pub(crate) Arc<AtomicBool>);

impl Drop for FlagGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
        super::super::cockpit::notify_cockpit_dirty();
        super::super::telemetry::notify_work_idle_changed();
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
        super::super::cockpit::notify_cockpit_dirty();
        super::super::telemetry::notify_work_idle_changed();
    }
}

pub(super) fn resolve_clone_transport(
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

    pub(super) fn persist_locked(&self, state: &CloneRegistryState) -> Result<()> {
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::federation::notify_topology_dirty();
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
        super::super::cockpit::notify_cockpit_dirty();
        super::super::federation::notify_topology_dirty();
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
        super::super::cockpit::notify_cockpit_dirty();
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
