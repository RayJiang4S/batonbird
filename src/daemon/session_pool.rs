//! Engine-agnostic persistent session pool coordinating live backend handles,
//! idle reaping, mid-turn `Steer` routing, and clean shutdown across engines.
use super::{
    agy_acp::{AgyAcpHandle, AgySessionFingerprint, run_agy_turn_on_pool, shutdown_agy_handle},
    codex_app_server::{
        CodexAppServerHandle, CodexCompactOutput, CodexReviewTarget, CodexSessionFingerprint,
        CodexTurnMode, codex_handle_has_active_turn, run_codex_compact_on_pool,
        run_codex_review_on_pool, run_codex_turn_on_pool, shutdown_handle, try_steer_codex_handle,
    },
    engines::{CodexTurnSpec, EngineTurnOutput},
    persistent_watchdog::{SIGTERM_GRACE_TIMEOUT, SteerOutcome},
};
use crate::{
    i18n::Locale,
    lane_runtime::{AgyTurnSpec, Result},
    live_trace::LiveEvent,
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const REAPER_TICK: Duration = Duration::from_secs(30);

enum SessionBackend {
    Codex(Arc<CodexAppServerHandle>),
    Agy(Arc<AgyAcpHandle>),
}

impl SessionBackend {
    fn shutdown(self, grace: Duration) {
        match self {
            Self::Codex(h) => shutdown_handle(h, grace),
            Self::Agy(h) => shutdown_agy_handle(h, grace),
        }
    }

    fn is_idle_expired(&self, ttl: Duration, now: Instant) -> bool {
        match self {
            Self::Codex(h) => h.is_idle_expired(ttl, now),
            Self::Agy(h) => h.is_idle_expired(ttl, now),
        }
    }

    fn in_flight(&self) -> bool {
        match self {
            Self::Codex(h) => h.in_flight.load(Ordering::Acquire),
            Self::Agy(h) => h.in_flight.load(Ordering::Acquire),
        }
    }
}

#[derive(Default)]
pub struct EngineSessionPool {
    sessions: Mutex<BTreeMap<String, SessionBackend>>,
}

impl EngineSessionPool {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn has_active_turn(&self, scope_id: &str) -> bool {
        let backend = self
            .sessions
            .lock()
            .ok()
            .and_then(|m| match m.get(scope_id) {
                Some(SessionBackend::Codex(h)) => Some(SessionBackend::Codex(Arc::clone(h))),
                Some(SessionBackend::Agy(h)) => Some(SessionBackend::Agy(Arc::clone(h))),
                None => None,
            });
        let Some(b) = backend else {
            return false;
        };
        match b {
            SessionBackend::Codex(h) => codex_handle_has_active_turn(&h),
            SessionBackend::Agy(h) => h.has_active_turn(),
        }
    }

    pub fn try_steer(&self, scope_id: &str, text: &str, locale: Locale) -> SteerOutcome {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return SteerOutcome::NotSteerable;
        }
        let backend = self
            .sessions
            .lock()
            .ok()
            .and_then(|m| match m.get(scope_id) {
                Some(SessionBackend::Codex(h)) => Some(SessionBackend::Codex(Arc::clone(h))),
                Some(SessionBackend::Agy(h)) => Some(SessionBackend::Agy(Arc::clone(h))),
                None => None,
            });
        let Some(b) = backend else {
            return SteerOutcome::NotSteerable;
        };
        match b {
            SessionBackend::Agy(h) => h.try_steer(trimmed, locale),
            SessionBackend::Codex(h) => try_steer_codex_handle(&h, trimmed),
        }
    }

    pub fn evict_scope(&self, scope_id: &str) {
        let removed = self
            .sessions
            .lock()
            .ok()
            .and_then(|mut m| m.remove(scope_id));
        if let Some(b) = removed {
            b.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
    }

    /// Evict and shut down the pooled backend for `scope_id` only if it is
    /// currently idle (`!in_flight`). Never interrupts an active turn.
    pub fn evict_scope_if_idle(&self, scope_id: &str) -> bool {
        let removed = {
            let Ok(mut map) = self.sessions.lock() else {
                return false;
            };
            match map.get(scope_id) {
                Some(b) if !b.in_flight() => map.remove(scope_id),
                _ => None,
            }
        };
        if let Some(b) = removed {
            b.shutdown(SIGTERM_GRACE_TIMEOUT);
            true
        } else {
            false
        }
    }

    pub fn reap_idle(&self, idle_ttl: Duration, now: Instant) -> usize {
        let stale: Vec<SessionBackend> = {
            let Ok(mut map) = self.sessions.lock() else {
                return 0;
            };
            let keys: Vec<String> = map
                .iter()
                .filter(|(_, b)| b.is_idle_expired(idle_ttl, now))
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        let count = stale.len();
        for b in stale {
            b.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
        count
    }

    pub fn shutdown_all(&self) {
        let all: Vec<SessionBackend> = {
            let Ok(mut map) = self.sessions.lock() else {
                return;
            };
            std::mem::take(&mut *map).into_values().collect()
        };
        for b in all {
            b.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
    }

    pub fn start_reaper(
        self: &Arc<Self>,
        stopping: Arc<AtomicBool>,
        idle_ttl: Duration,
    ) -> JoinHandle<()> {
        let pool = Arc::clone(self);
        thread::Builder::new()
            .name("engine-session-reaper".to_owned())
            .spawn(move || {
                while !stopping.load(Ordering::Acquire) {
                    let deadline = Instant::now() + REAPER_TICK;
                    while !stopping.load(Ordering::Acquire) && Instant::now() < deadline {
                        thread::sleep(Duration::from_millis(250));
                    }
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    let _ = pool.reap_idle(idle_ttl, Instant::now());
                }
            })
            .expect("spawn engine session reaper")
    }

    pub(crate) fn acquire_or_spawn_agy(
        &self,
        scope_id: &str,
        spec: &AgyTurnSpec<'_>,
        restricted: bool,
    ) -> Result<Arc<AgyAcpHandle>> {
        let want_fp = AgySessionFingerprint::from_spec(spec, restricted);
        let stale = {
            let mut map = self.sessions.lock().map_err(|_| "lock")?;
            match map.get(scope_id) {
                Some(SessionBackend::Agy(h))
                    if h.alive.load(Ordering::Acquire)
                        && h.fingerprint == want_fp
                        && !h.in_flight.swap(true, Ordering::AcqRel) =>
                {
                    h.touch();
                    return Ok(Arc::clone(h));
                }
                Some(b) if !b.in_flight() => map.remove(scope_id),
                Some(_) => return Err("agy_session_busy"),
                None => None,
            }
        };
        if let Some(old) = stale {
            old.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
        let spawned = AgyAcpHandle::spawn(spec, restricted)?;
        spawned.in_flight.store(true, Ordering::Release);
        let mut map = self.sessions.lock().map_err(|_| {
            shutdown_agy_handle(Arc::clone(&spawned), SIGTERM_GRACE_TIMEOUT);
            "lock"
        })?;
        map.insert(
            scope_id.to_owned(),
            SessionBackend::Agy(Arc::clone(&spawned)),
        );
        Ok(spawned)
    }

    pub(crate) fn acquire_or_spawn_codex(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
    ) -> Result<Arc<CodexAppServerHandle>> {
        let want_fp = CodexSessionFingerprint::from_spec(spec);
        let stale = {
            let mut map = self.sessions.lock().map_err(|_| "lock")?;
            match map.get(scope_id) {
                Some(SessionBackend::Codex(h))
                    if h.alive.load(Ordering::Acquire)
                        && h.fingerprint == want_fp
                        && !h.in_flight.swap(true, Ordering::AcqRel) =>
                {
                    h.touch();
                    return Ok(Arc::clone(h));
                }
                Some(b) if !b.in_flight() => map.remove(scope_id),
                Some(_) => return Err("codex_session_busy"),
                None => None,
            }
        };
        if let Some(old) = stale {
            old.shutdown(SIGTERM_GRACE_TIMEOUT);
        }
        let spawned = CodexAppServerHandle::spawn(spec)?;
        spawned.in_flight.store(true, Ordering::Release);
        let mut map = self.sessions.lock().map_err(|_| {
            shutdown_handle(Arc::clone(&spawned), SIGTERM_GRACE_TIMEOUT);
            "lock"
        })?;
        map.insert(
            scope_id.to_owned(),
            SessionBackend::Codex(Arc::clone(&spawned)),
        );
        Ok(spawned)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_agy_turn(
        &self,
        scope_id: &str,
        spec: &AgyTurnSpec<'_>,
        restricted: bool,
        prompt: &str,
        existing_sid: Option<&str>,
        fork_session: bool,
        system_prompt_append: Option<&str>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
    ) -> Result<EngineTurnOutput> {
        self.run_agy_turn_with_max_wall(
            scope_id,
            spec,
            restricted,
            prompt,
            existing_sid,
            fork_session,
            system_prompt_append,
            progress_tx,
            running,
            on_first_step,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_agy_turn_with_max_wall(
        &self,
        scope_id: &str,
        spec: &AgyTurnSpec<'_>,
        restricted: bool,
        prompt: &str,
        existing_sid: Option<&str>,
        fork_session: bool,
        system_prompt_append: Option<&str>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
        max_wall: Option<Duration>,
    ) -> Result<EngineTurnOutput> {
        run_agy_turn_on_pool(
            self,
            scope_id,
            spec,
            restricted,
            prompt,
            existing_sid,
            fork_session,
            system_prompt_append,
            progress_tx,
            running,
            on_first_step,
            max_wall,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_codex_turn(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
        prompt: &str,
        developer_instructions: Option<&str>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
    ) -> Result<EngineTurnOutput> {
        self.run_codex_turn_with_mode(
            scope_id,
            spec,
            prompt,
            developer_instructions,
            CodexTurnMode::Default,
            progress_tx,
            running,
            on_first_step,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_codex_turn_with_mode(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
        prompt: &str,
        developer_instructions: Option<&str>,
        mode: CodexTurnMode,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
    ) -> Result<EngineTurnOutput> {
        run_codex_turn_on_pool(
            self,
            scope_id,
            spec,
            prompt,
            developer_instructions,
            mode,
            progress_tx,
            running,
            on_first_step,
        )
    }

    pub fn run_codex_compact(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
    ) -> Result<CodexCompactOutput> {
        run_codex_compact_on_pool(self, scope_id, spec, progress_tx, running, on_first_step)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_codex_review(
        &self,
        scope_id: &str,
        spec: &CodexTurnSpec<'_>,
        target: CodexReviewTarget,
        developer_instructions: Option<&str>,
        progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
        running: &dyn Fn() -> bool,
        on_first_step: impl FnMut(),
    ) -> Result<EngineTurnOutput> {
        run_codex_review_on_pool(
            self,
            scope_id,
            spec,
            target,
            developer_instructions,
            progress_tx,
            running,
            on_first_step,
        )
    }
}
