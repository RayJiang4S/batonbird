use super::super::ask::AskStore;
use super::super::check::check_cockpit_scope;
use super::super::clone::CloneRegistry;
use super::super::federation::FederationManager;
use super::super::telemetry::DaemonTelemetry;
use super::super::trace_observer::ActiveTraceRegistry;
use super::render::render_cockpit_v2;
use super::snapshot::{CockpitSnapshot, collect_cockpit_snapshot};
use super::state::{
    CockpitStateStore, RecentCompletionRecord, bind_global_clones, bind_global_store,
    clear_recent_in, prune_and_collect_recent_items_from_ring, recent_completions_ring,
    record_remote_recent_cleared, signal_pair,
};
use super::{MAX_RECENT_COMPLETIONS, RECENT_COMPLETION_TTL_SECS};
use crate::daemon_config::CockpitConfig;
use crate::daemon_config::ValidatedDaemon;
use crate::desktop_pull::DesktopHub;
use crate::live_trace::now_epoch_secs;
use crate::preview::DiscordPreview;
use crate::preview::PatchV2Outcome;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

#[derive(Clone, Default)]
pub(crate) struct CockpitSyncState {
    pub(crate) last_content: Option<Value>,
    pub(crate) last_change_epoch: Option<i64>,
    pub(crate) inline_gen: u64,
}

/// Perform one fail-closed sync cycle (scope check -> content-hash dedupe
/// BEFORE attaching footer timestamp -> `PATCH` or recreate on `404` ->
/// persist `cockpit.json`).
pub(crate) fn sync_cockpit_once(
    daemon: &ValidatedDaemon,
    cfg: &CockpitConfig,
    api: &DiscordPreview,
    store: &CockpitStateStore,
    sync: &mut CockpitSyncState,
    snap: &CockpitSnapshot,
    force_refresh: bool,
) -> &'static str {
    if !check_cockpit_scope(daemon, api, cfg) {
        let _ = super::super::emit(json!({"cockpit_scope_denied": cfg.channel.get()}));
        return "scope_denied";
    }
    let content_fingerprint = render_cockpit_v2(snap, daemon.default_locale, None);
    if !force_refresh && sync.last_content.as_ref() == Some(&content_fingerprint) {
        return "unchanged";
    }
    let change_ep = now_epoch_secs();
    let rendered = render_cockpit_v2(snap, daemon.default_locale, Some(change_ep));
    if let Some(msg_id) = store.message_id() {
        match api.patch_v2_message_checked(cfg.channel, msg_id, &rendered) {
            PatchV2Outcome::Ok => {
                sync.last_content = Some(content_fingerprint);
                sync.last_change_epoch = Some(change_ep);
                let _ = store.set_message_and_change_epoch(None, change_ep);
                return "patched";
            }
            PatchV2Outcome::NotFound => {
                // Deleted externally — fall through to post a fresh silent card.
            }
            PatchV2Outcome::Failed => {
                let _ = super::super::emit(json!({"cockpit_patch_failed": msg_id.get()}));
                return "patch_failed";
            }
        }
    }
    if let Some(new_id) = api.trace_post_standalone_v2_unanchored(cfg.channel, &rendered) {
        let _ = store.set_message_and_change_epoch(Some(new_id.get()), change_ep);
        sync.last_content = Some(content_fingerprint);
        sync.last_change_epoch = Some(change_ep);
        let _ = super::super::emit(json!({
            "cockpit_posted": new_id.get(),
            "channel": cfg.channel.get(),
        }));
        "posted"
    } else {
        let _ = super::super::emit(json!({"cockpit_post_failed": cfg.channel.get()}));
        "post_failed"
    }
}

pub(crate) struct CockpitController {
    pub(super) daemon: Arc<ValidatedDaemon>,
    pub(super) cfg: CockpitConfig,
    pub(super) hub: Option<Arc<DesktopHub>>,
    pub(super) telemetry: Arc<DaemonTelemetry>,
    pub(super) clones: Arc<CloneRegistry>,
    pub(super) ask_store: Arc<AskStore>,
    pub(super) trace_registry: Arc<ActiveTraceRegistry>,
    pub(super) federation: Option<Arc<FederationManager>>,
    pub(super) store: Arc<CockpitStateStore>,
    pub(super) sync: Arc<Mutex<CockpitSyncState>>,
}

impl CockpitController {
    /// Request an immediate manual refresh (including remote federation health probe).
    pub(crate) fn request_force_refresh(&self) {
        let (lock, cvar) = signal_pair();
        if let Ok(mut st) = lock.lock() {
            st.force_gen = st.force_gen.saturating_add(1);
            st.dirty_gen = st.dirty_gen.saturating_add(1);
            cvar.notify_all();
        }
    }

    /// Request an immediate sync without probing remote federation.
    pub(crate) fn request_immediate_sync(&self) {
        let (lock, cvar) = signal_pair();
        if let Ok(mut st) = lock.lock() {
            st.dirty_gen = st.dirty_gen.saturating_add(1);
            cvar.notify_all();
        }
    }

    /// Return a fresh cockpit snapshot with zero remote network probes.
    pub(crate) fn snapshot_no_probe(&self) -> CockpitSnapshot {
        collect_cockpit_snapshot(
            &self.daemon,
            self.hub.as_deref(),
            &self.telemetry,
            &self.clones,
            &self.ask_store,
            &self.trace_registry,
            self.federation.as_deref(),
            self.cfg.include_federation,
            Instant::now(),
        )
    }

    /// Clear unread completions in memory and render a fresh Components V2
    /// cockpit payload with zero network probes so `bb:cockpit_clear_recent`
    /// can reply instantaneously via Discord `type: 7` (`UPDATE_MESSAGE`).
    /// Idempotent even when already empty (dismisses stale buttons).
    pub(crate) fn clear_recent_and_render_v2(&self) -> Option<Value> {
        let change_ep = now_epoch_secs();
        if let Ok(mut ring) = recent_completions_ring().lock() {
            let _ = clear_recent_in(&mut ring);
        }
        if let Some(ref fed) = self.federation {
            let node_ids: Vec<String> = fed
                .same_owner_nodes()
                .into_iter()
                .map(|n| n.node_id.clone())
                .collect();
            if !node_ids.is_empty() {
                record_remote_recent_cleared(&node_ids, change_ep);
                let fed_bg = Arc::clone(fed);
                let _ = thread::Builder::new()
                    .name("bb-cockpit-clr".to_owned())
                    .spawn(move || {
                        let _ = super::super::federation::control::fanout_same_owner_readonly(
                            &fed_bg,
                            super::super::federation::control::PATH_CONTROL_COCKPIT_CLEAR_RECENT,
                            &json!({}),
                            Duration::from_secs(3),
                        );
                    });
            }
        }
        let snap = self.snapshot_no_probe();
        let content_fingerprint = render_cockpit_v2(&snap, self.daemon.default_locale, None);
        let rendered = render_cockpit_v2(&snap, self.daemon.default_locale, Some(change_ep));
        if let Ok(mut g) = self.sync.lock() {
            g.last_content = Some(content_fingerprint);
            g.last_change_epoch = Some(change_ep);
            g.inline_gen = g.inline_gen.saturating_add(1);
        }
        let _ = self.store.set_recent_and_change_epoch(&[], change_ep);
        Some(rendered)
    }

    /// Drop the cached sync fingerprint and wake the background loop after an
    /// inline `UPDATE_MESSAGE` response fails so the next sync re-patches.
    pub(crate) fn invalidate_sync_cache_and_request_sync(&self) {
        if let Ok(mut g) = self.sync.lock() {
            g.last_content = None;
            g.inline_gen = g.inline_gen.saturating_add(1);
        }
        self.request_immediate_sync();
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_cockpit(
    daemon: Arc<ValidatedDaemon>,
    hub: Option<Arc<DesktopHub>>,
    telemetry: Arc<DaemonTelemetry>,
    clones: Arc<CloneRegistry>,
    ask_store: Arc<AskStore>,
    trace_registry: Arc<ActiveTraceRegistry>,
    federation: Option<Arc<FederationManager>>,
    clients: &BTreeMap<String, Arc<DiscordPreview>>,
    stopping: Arc<AtomicBool>,
) -> Option<(Arc<CockpitController>, JoinHandle<()>)> {
    let cfg = daemon.config.cockpit.clone()?;
    if !cfg.enabled {
        return None;
    }
    let api = clients.get(cfg.bot.trim()).cloned()?;
    let store = match CockpitStateStore::open(&daemon.config.state_dir, cfg.channel.get()) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            let _ = super::super::emit(json!({"cockpit_init_failed": e}));
            return None;
        }
    };
    // Seed unread-completions ring from disk, pruning expired, archived, or disabled entries.
    let now_ep = now_epoch_secs();
    let cutoff = now_ep.saturating_sub(RECENT_COMPLETION_TTL_SECS);
    let loaded_recent = store.recent_completions();
    let mut seeded_ring: VecDeque<RecentCompletionRecord> = loaded_recent
        .iter()
        .filter(|r| r.ended_epoch > cutoff && r.channel_id != 0)
        .take(MAX_RECENT_COMPLETIONS)
        .cloned()
        .collect();
    let (_, pruned_mutated) =
        prune_and_collect_recent_items_from_ring(&mut seeded_ring, &daemon, &clones, now_ep);
    let pruned_recent: Vec<RecentCompletionRecord> = seeded_ring.into_iter().collect();
    if let Ok(mut ring) = recent_completions_ring().lock() {
        ring.clear();
        for item in &pruned_recent {
            ring.push_back(item.clone());
        }
    }
    if pruned_mutated || pruned_recent.len() != loaded_recent.len() {
        let _ = store.set_recent_completions(&pruned_recent);
    }
    bind_global_store(Arc::clone(&store));
    bind_global_clones(Arc::clone(&clones));

    let _ = signal_pair();
    let saved_change = store.last_change_epoch();
    let sync_shared = Arc::new(Mutex::new(CockpitSyncState {
        last_content: None,
        last_change_epoch: (saved_change > 0).then_some(saved_change),
        inline_gen: 0,
    }));
    let controller = Arc::new(CockpitController {
        daemon: Arc::clone(&daemon),
        cfg: cfg.clone(),
        hub: hub.clone(),
        telemetry: Arc::clone(&telemetry),
        clones: Arc::clone(&clones),
        ask_store: Arc::clone(&ask_store),
        trace_registry: Arc::clone(&trace_registry),
        federation: federation.clone(),
        store: Arc::clone(&store),
        sync: Arc::clone(&sync_shared),
    });
    let debounce = Duration::from_secs(cfg.debounce_secs);
    let interval = Duration::from_secs(cfg.refresh_interval_secs);

    let handle = thread::Builder::new()
        .name("live-cockpit".to_owned())
        .spawn(move || {
            let mut seen_dirty = 0u64;
            let mut seen_force = 0u64;
            // Initial render/sync on boot.
            let initial_snap = collect_cockpit_snapshot(
                &daemon,
                hub.as_deref(),
                &telemetry,
                &clones,
                &ask_store,
                &trace_registry,
                federation.as_deref(),
                cfg.include_federation,
                Instant::now(),
            );
            let (mut local_sync, start_gen) = sync_shared
                .lock()
                .map(|g| (g.clone(), g.inline_gen))
                .unwrap_or_else(|_| (CockpitSyncState::default(), 0));
            let _ = sync_cockpit_once(
                &daemon,
                &cfg,
                &api,
                &store,
                &mut local_sync,
                &initial_snap,
                false,
            );
            if let Ok(mut g) = sync_shared.lock()
                && g.inline_gen == start_gen
            {
                *g = local_sync;
            }

            while !stopping.load(Ordering::Acquire) {
                let (lock, cvar) = signal_pair();
                let mut is_force = false;
                let mut is_dirty = false;
                if let Ok(guard) = lock.lock() {
                    let (g, _) = cvar
                        .wait_timeout_while(guard, interval, |st| {
                            !stopping.load(Ordering::Acquire)
                                && st.dirty_gen == seen_dirty
                                && st.force_gen == seen_force
                        })
                        .unwrap_or_else(|e| e.into_inner());
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    is_force = g.force_gen != seen_force;
                    is_dirty = g.dirty_gen != seen_dirty;
                    seen_force = g.force_gen;
                    seen_dirty = g.dirty_gen;
                }
                if is_dirty && !is_force {
                    super::super::sleep_interruptible(debounce);
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    if let Ok(g) = signal_pair().0.lock() {
                        is_force = g.force_gen != seen_force;
                        seen_force = g.force_gen;
                        seen_dirty = g.dirty_gen;
                    }
                }
                if is_force
                    && cfg.include_federation
                    && let Some(ref fed) = federation
                {
                    let _ = fed.probe_all_nodes_health();
                }
                let snap = collect_cockpit_snapshot(
                    &daemon,
                    hub.as_deref(),
                    &telemetry,
                    &clones,
                    &ask_store,
                    &trace_registry,
                    federation.as_deref(),
                    cfg.include_federation,
                    Instant::now(),
                );
                let (mut local_sync, start_gen) = sync_shared
                    .lock()
                    .map(|g| (g.clone(), g.inline_gen))
                    .unwrap_or_else(|_| (CockpitSyncState::default(), 0));
                let _ = sync_cockpit_once(
                    &daemon,
                    &cfg,
                    &api,
                    &store,
                    &mut local_sync,
                    &snap,
                    is_force,
                );
                if let Ok(mut g) = sync_shared.lock()
                    && g.inline_gen == start_gen
                {
                    *g = local_sync;
                }
            }
        })
        .ok()?;
    Some((controller, handle))
}
