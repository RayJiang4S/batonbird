//! Background 0-token live trace driver fed by manual progress updates and
//! optional Antigravity `transcript.jsonl` tailing.
use super::{
    ActorDisplayResolver, apply_silent_outcome_from_record, parse_transcript_record,
    resolve_silent_outcome,
};
use crate::{
    lane_runtime::{PROGRESS_CARD_DELAY, PROGRESS_PATCH_INTERVAL, TYPING_INTERVAL},
    live_trace::{LiveEvent, LiveTraceCard, SilentFinishOutcome},
    preview::{DiscordPreview, TracePatchOutcome},
};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    num::NonZeroU64 as Id,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

const TRANSCRIPT_POLL_INTERVAL: Duration = Duration::from_millis(350);
const IDLE_HEARTBEAT_PATCH_INTERVAL: Duration = Duration::from_secs(15);
const POST_RETRY_COOLDOWN: Duration = Duration::from_secs(15);
const TRACE_STALE_ACTIVE_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const TRACE_STALE_WAIT_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Progressive backoff applied after transient trace PATCH failures.
pub(crate) fn transient_patch_backoff(failures: u32) -> Duration {
    match failures {
        0 => Duration::ZERO,
        1 => Duration::from_secs(5),
        2 => Duration::from_secs(15),
        3 => Duration::from_secs(30),
        _ => Duration::from_secs(60),
    }
}

#[derive(Clone, Copy)]
pub(crate) struct TraceTimingConfig {
    pub(crate) poll_interval: Duration,
    pub(crate) progress_patch_interval: Duration,
    pub(crate) idle_patch_interval: Duration,
    pub(crate) transient_backoff_override: Option<Duration>,
    pub(crate) post_retry_cooldown: Duration,
}

impl Default for TraceTimingConfig {
    fn default() -> Self {
        Self {
            poll_interval: TRANSCRIPT_POLL_INTERVAL,
            progress_patch_interval: PROGRESS_PATCH_INTERVAL,
            idle_patch_interval: IDLE_HEARTBEAT_PATCH_INTERVAL,
            transient_backoff_override: None,
            post_retry_cooldown: POST_RETRY_COOLDOWN,
        }
    }
}

/// Background 0-token live trace driver fed by manual `progress` events and
/// optional Antigravity `transcript.jsonl` tailing (seeked to EOF on start).
pub type TraceFinishOutcome = (Id, String, Option<String>);
pub type TraceFinishV2Outcome = (Id, String, Option<String>, Option<Value>);

/// Seed state extracted from an in-flight desktop transcript across a daemon
/// restart so a resumed `DesktopTraceSession` preserves elapsed time, header,
/// model, plan steps, and recent tool activity without blanking the card.
#[derive(Clone, Debug, Default)]
pub struct InitialTraceSeed {
    pub started_epoch: i64,
    pub header_note: Option<String>,
    pub model: Option<String>,
    pub focus: Option<String>,
    pub steps: Option<Vec<crate::live_trace::PlanStep>>,
    pub recent_tool_calls: Vec<(String, String)>,
    pub current_turn_step_count: usize,
}

pub struct DesktopTraceSession {
    done: Arc<AtomicBool>,
    succeeded: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
    abandoned: Arc<AtomicBool>,
    suppress_http_on_exit: Arc<AtomicBool>,
    sidecar_running: Arc<AtomicBool>,
    card_id_shared: Arc<AtomicU64>,
    tx: mpsc::SyncSender<LiveEvent>,
    thread: Option<thread::JoinHandle<Option<TraceFinishV2Outcome>>>,
}

impl Drop for DesktopTraceSession {
    fn drop(&mut self) {
        if self.thread.take().is_some() {
            self.abandoned.store(true, Ordering::Release);
            self.done.store(true, Ordering::Release);
        }
    }
}

impl DesktopTraceSession {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        standalone: bool,
        existing_card: Option<Id>,
        transcript_path: Option<PathBuf>,
    ) -> Self {
        Self::start_ex(
            api,
            channel,
            original,
            workspace_root,
            header_note,
            standalone,
            existing_card,
            transcript_path,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn start_ex(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        standalone: bool,
        existing_card: Option<Id>,
        transcript_path: Option<PathBuf>,
        lazy_post: bool,
    ) -> Self {
        Self::start_with_actor(
            api,
            channel,
            original,
            workspace_root,
            header_note,
            standalone,
            existing_card,
            transcript_path,
            lazy_post,
            String::new(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn start_with_actor(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        standalone: bool,
        existing_card: Option<Id>,
        transcript_path: Option<PathBuf>,
        lazy_post: bool,
        actor_key: String,
    ) -> Self {
        Self::start_with_actor_and_resolver(
            api,
            channel,
            original,
            workspace_root,
            header_note,
            standalone,
            existing_card,
            transcript_path,
            lazy_post,
            actor_key,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn start_with_actor_and_resolver(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        standalone: bool,
        existing_card: Option<Id>,
        transcript_path: Option<PathBuf>,
        lazy_post: bool,
        actor_key: String,
        actor_resolver: Option<ActorDisplayResolver>,
    ) -> Self {
        Self::start_resumed(
            api,
            channel,
            original,
            workspace_root,
            header_note,
            standalone,
            existing_card,
            transcript_path,
            lazy_post,
            actor_key,
            actor_resolver,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn start_resumed(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        standalone: bool,
        existing_card: Option<Id>,
        transcript_path: Option<PathBuf>,
        lazy_post: bool,
        actor_key: String,
        actor_resolver: Option<ActorDisplayResolver>,
        seed: Option<InitialTraceSeed>,
        initial_tail_offset: Option<u64>,
    ) -> Self {
        Self::start_inner(
            api,
            channel,
            original,
            workspace_root,
            header_note,
            standalone,
            existing_card,
            transcript_path,
            lazy_post,
            actor_key,
            actor_resolver,
            seed,
            initial_tail_offset,
            TraceTimingConfig::default(),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_with_test_timing(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        existing_card: Option<Id>,
        actor_key: String,
        timing: TraceTimingConfig,
    ) -> Self {
        Self::start_inner(
            api,
            channel,
            original,
            None,
            None,
            false,
            existing_card,
            None,
            true,
            actor_key,
            None,
            None,
            Some(0),
            timing,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start_inner(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        standalone: bool,
        existing_card: Option<Id>,
        transcript_path: Option<PathBuf>,
        lazy_post: bool,
        actor_key: String,
        actor_resolver: Option<ActorDisplayResolver>,
        seed: Option<InitialTraceSeed>,
        initial_tail_offset: Option<u64>,
        timing: TraceTimingConfig,
    ) -> Self {
        let done = Arc::new(AtomicBool::new(false));
        let done_bg = Arc::clone(&done);
        let succeeded = Arc::new(AtomicBool::new(false));
        let succeeded_bg = Arc::clone(&succeeded);
        let finished = Arc::new(AtomicBool::new(false));
        let finished_bg = Arc::clone(&finished);
        let abandoned = Arc::new(AtomicBool::new(false));
        let abandoned_bg = Arc::clone(&abandoned);
        let suppress_http_on_exit = Arc::new(AtomicBool::new(false));
        let suppress_http_bg = Arc::clone(&suppress_http_on_exit);
        let sidecar_running = Arc::new(AtomicBool::new(false));
        let sidecar_running_bg = Arc::clone(&sidecar_running);
        let card_id_shared = Arc::new(AtomicU64::new(existing_card.map_or(0, Id::get)));
        let card_id_bg = Arc::clone(&card_id_shared);
        let (tx, rx) = mpsc::sync_channel::<LiveEvent>(32);

        let thread = thread::spawn(move || {
            let started = Instant::now();
            let mut last_activity_at = started;
            let mut waiting_since: Option<Instant> = None;
            let mut self_settled = false;
            let mut stale_mode: Option<bool> = None;
            let mut consecutive_patch_failures: u32 = 0;
            let mut permanent_patch_error: Option<(u16, Option<u64>)> = None;
            let mut last_post_fail: Option<Instant> = None;
            let mut last_typing = Instant::now();
            if !lazy_post {
                let _ = api.trigger_typing(channel);
            }
            let has_seed = seed.is_some();
            let mut step_seq = 0u64;
            let mut trace = if let Some(s) = seed {
                let started_epoch = if s.started_epoch > 0 {
                    s.started_epoch
                } else {
                    crate::live_trace::now_epoch_secs()
                };
                let recent_count = s.recent_tool_calls.len();
                let prior = s.current_turn_step_count.saturating_sub(recent_count);
                let mut t = LiveTraceCard::with_start(workspace_root, started_epoch, started)
                    .with_locale(crate::i18n::process_locale())
                    .with_adopted(existing_card.is_some())
                    .with_header_note(s.header_note.or(header_note))
                    .with_prior_steps(prior);
                if let Some(m) = s.model {
                    t.apply(LiveEvent::ModelInfo { model: m }, started);
                }
                if let Some(f) = s.focus {
                    t.apply(LiveEvent::FocusUpdate { focus: f }, started);
                }
                if let Some(steps) = s.steps {
                    t.apply(LiveEvent::StepsUpdate { steps }, started);
                }
                for (idx, (kind, detail)) in s.recent_tool_calls.into_iter().enumerate() {
                    let sidx = (prior + idx + 1) as u64;
                    t.apply(
                        LiveEvent::StepStart {
                            step_index: Some(sidx),
                            kind,
                            detail: Some(detail),
                        },
                        started,
                    );
                }
                step_seq = s.current_turn_step_count as u64;
                t
            } else {
                LiveTraceCard::new(workspace_root)
                    .with_locale(crate::i18n::process_locale())
                    .with_header_note(header_note)
            };
            let mut card = existing_card;
            let mut adopted_awaiting_data =
                existing_card.is_some() && !trace.has_meaningful_activity();
            let mut last_rendered: Option<Value> = None;
            let mut last_patch = Instant::now();
            let mut pending_subagents: Vec<Option<String>> = Vec::new();
            let mut pending_background_task = false;
            let mut pending_background_label: Option<String> = None;
            let mut last_had_non_self_cmd = false;
            let mut last_non_self_cmd_label: Option<String> = None;
            let mut silent_outcome = SilentFinishOutcome::HandledSilently;

            // If the transcript already exists at turn start, seek to EOF (or resume offset).
            let mut tail_offset = initial_tail_offset.unwrap_or_else(|| {
                transcript_path
                    .as_deref()
                    .and_then(|p| fs::metadata(p).ok())
                    .map(|m| m.len())
                    .unwrap_or(0)
            });
            let mut partial = String::new();

            let drain_transcript = |trace: &mut LiveTraceCard,
                                    silent_outcome: &mut SilentFinishOutcome,
                                    tail_offset: &mut u64,
                                    partial: &mut String,
                                    step_seq: &mut u64,
                                    pending_subagents: &mut Vec<Option<String>>,
                                    pending_background_task: &mut bool,
                                    pending_background_label: &mut Option<String>,
                                    last_had_non_self_cmd: &mut bool,
                                    last_non_self_cmd_label: &mut Option<String>,
                                    last_activity_at: &mut Instant,
                                    waiting_since: &mut Option<Instant>,
                                    self_settled: &mut bool,
                                    allow_self_settle: bool| {
                if let Some(ref path) = transcript_path
                    && let Ok(mut file) = File::open(path)
                    && let Ok(meta) = file.metadata()
                {
                    if meta.len() < *tail_offset {
                        *tail_offset = 0;
                        partial.clear();
                    }
                    if meta.len() > *tail_offset && file.seek(SeekFrom::Start(*tail_offset)).is_ok()
                    {
                        let mut buf = Vec::new();
                        if let Ok(read_n) = file.read_to_end(&mut buf)
                            && read_n > 0
                        {
                            *tail_offset = tail_offset.saturating_add(read_n as u64);
                            let chunk = String::from_utf8_lossy(&buf);
                            partial.push_str(&chunk);
                            while let Some(nl) = partial.find('\n') {
                                let line: String = partial.drain(..=nl).collect();
                                let rec = parse_transcript_record(&line);
                                let now = Instant::now();
                                if rec.generic_background_running {
                                    if *last_had_non_self_cmd {
                                        *pending_background_task = true;
                                        *pending_background_label = last_non_self_cmd_label
                                            .clone()
                                            .or(rec.generic_background_label);
                                        *last_activity_at = now;
                                    }
                                    continue;
                                }
                                if let Some((attempt, reason)) = rec.api_retry {
                                    *waiting_since = None;
                                    *last_activity_at = now;
                                    trace.apply(LiveEvent::UpstreamRetry { attempt, reason }, now);
                                    continue;
                                }
                                apply_silent_outcome_from_record(
                                    silent_outcome,
                                    &rec.peer_sends,
                                    rec.scheduled_timer_secs,
                                );
                                if rec.has_progress {
                                    *last_had_non_self_cmd = rec.has_non_self_run_command;
                                    *last_non_self_cmd_label = rec.last_non_self_cmd_label;
                                    *last_activity_at = now;
                                    trace.apply(LiveEvent::UpstreamRecovered, now);
                                }
                                if !rec.subagent_waits.is_empty() {
                                    pending_subagents.extend(rec.subagent_waits);
                                    *last_activity_at = now;
                                }
                                if let Some(model) = rec.model {
                                    trace.apply(LiveEvent::ModelInfo { model }, now);
                                }
                                if let Some(focus) = rec.focus {
                                    trace.apply(LiveEvent::FocusUpdate { focus }, now);
                                }
                                if let Some(steps) = rec.steps {
                                    trace.apply(LiveEvent::StepsUpdate { steps }, now);
                                }
                                let saw_tools = !rec.tool_calls.is_empty();
                                if saw_tools {
                                    *waiting_since = None;
                                    *last_activity_at = now;
                                }
                                for (name, detail) in rec.tool_calls {
                                    *step_seq = step_seq.saturating_add(1);
                                    trace.apply(
                                        LiveEvent::StepStart {
                                            step_index: Some(*step_seq),
                                            kind: name,
                                            detail: Some(detail),
                                        },
                                        now,
                                    );
                                }
                                if rec.has_progress && !saw_tools {
                                    if !pending_subagents.is_empty() || *pending_background_task {
                                        let loc = crate::i18n::process_locale();
                                        let wait_label =
                                            crate::daemon::trace_observer::format_waiting_label(
                                                loc,
                                                pending_subagents,
                                                *pending_background_task,
                                                pending_background_label.as_deref(),
                                            );
                                        trace.apply(
                                            LiveEvent::EphemeralStatus {
                                                text: Some(wait_label),
                                            },
                                            now,
                                        );
                                        waiting_since.get_or_insert(now);
                                    } else if allow_self_settle
                                        && lazy_post
                                        && !done_bg.load(Ordering::Acquire)
                                        && rec.turn_finished
                                        && !rec.has_self_wait
                                        && !rec.has_self_reply_or_send
                                        && rec.scheduled_timer_secs.is_none()
                                    {
                                        *self_settled = true;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            };

            while !done_bg.load(Ordering::Acquire) {
                match rx.recv_timeout(timing.poll_interval) {
                    Ok(ev) => {
                        let now = Instant::now();
                        last_activity_at = now;
                        trace.apply(ev, now);
                        while let Ok(more) = rx.try_recv() {
                            trace.apply(more, now);
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
                if done_bg.load(Ordering::Acquire) {
                    break;
                }

                drain_transcript(
                    &mut trace,
                    &mut silent_outcome,
                    &mut tail_offset,
                    &mut partial,
                    &mut step_seq,
                    &mut pending_subagents,
                    &mut pending_background_task,
                    &mut pending_background_label,
                    &mut last_had_non_self_cmd,
                    &mut last_non_self_cmd_label,
                    &mut last_activity_at,
                    &mut waiting_since,
                    &mut self_settled,
                    true,
                );
                if self_settled || done_bg.load(Ordering::Acquire) {
                    break;
                }

                let now = Instant::now();
                if card.is_some() {
                    if let Some(ws) = waiting_since
                        && now.saturating_duration_since(ws.max(last_activity_at))
                            >= TRACE_STALE_WAIT_TIMEOUT
                    {
                        stale_mode = Some(true);
                        break;
                    }
                    if waiting_since.is_none()
                        && now.saturating_duration_since(last_activity_at)
                            >= TRACE_STALE_ACTIVE_TIMEOUT
                    {
                        stale_mode = Some(false);
                        break;
                    }
                }
                if (!lazy_post || trace.has_meaningful_activity())
                    && now.duration_since(last_typing) >= TYPING_INTERVAL
                {
                    let _ = api.trigger_typing(channel);
                    last_typing = now;
                }
                let ready_to_post = if lazy_post || has_seed {
                    trace.has_meaningful_activity()
                } else {
                    now.duration_since(started) >= PROGRESS_CARD_DELAY
                };
                if trace.has_meaningful_activity() {
                    adopted_awaiting_data = false;
                }
                if card.is_none()
                    && ready_to_post
                    && last_post_fail.is_none_or(|t| {
                        now.saturating_duration_since(t) >= timing.post_retry_cooldown
                    })
                {
                    let v2 = trace.render_running_v2(now, &[]);
                    let posted = if standalone {
                        api.trace_post_standalone_v2_with_components(channel, original, &v2)
                    } else {
                        api.trace_post_v2_with_components(channel, original, &v2)
                    };
                    if let Some(id) = posted {
                        crate::daemon::trace_observer::register_global_trace(
                            crate::daemon::trace_observer::ActiveTraceEntry {
                                channel_id: channel.get(),
                                card_msg_id: id.get(),
                                actor_key: if actor_key.is_empty() {
                                    channel.to_string()
                                } else {
                                    actor_key.clone()
                                },
                                runtime_kind:
                                    crate::daemon::trace_observer::TraceRuntimeKind::Desktop,
                                started_epoch: crate::live_trace::now_epoch_secs(),
                                is_v2: true,
                                header_note: trace.header_note().map(str::to_owned),
                            },
                        );
                        card = Some(id);
                        card_id_bg.store(id.get(), Ordering::Release);
                        last_rendered = Some(v2);
                        trace.mark_clean();
                        last_patch = now;
                        consecutive_patch_failures = 0;
                        last_post_fail = None;
                    } else {
                        last_post_fail = Some(now);
                    }
                } else if let Some(id) = card {
                    if adopted_awaiting_data {
                        continue;
                    }
                    let patch_interval = if consecutive_patch_failures > 0 {
                        timing
                            .transient_backoff_override
                            .unwrap_or_else(|| transient_patch_backoff(consecutive_patch_failures))
                    } else if trace.is_dirty() {
                        timing.progress_patch_interval
                    } else {
                        timing.idle_patch_interval
                    };
                    if now.duration_since(last_patch) >= patch_interval {
                        let v2 = trace.render_running_v2(now, &[]);
                        let changed = last_rendered.as_ref().is_none_or(|prev| prev != &v2);
                        if trace.is_dirty() || changed {
                            match api.trace_patch_v2_checked(channel, original, id, &v2) {
                                TracePatchOutcome::Ok => {
                                    last_rendered = Some(v2);
                                    trace.mark_clean();
                                    last_patch = now;
                                    consecutive_patch_failures = 0;
                                }
                                TracePatchOutcome::Permanent {
                                    status,
                                    discord_code,
                                } => {
                                    permanent_patch_error = Some((status, discord_code));
                                    break;
                                }
                                TracePatchOutcome::Transient { .. } => {
                                    consecutive_patch_failures =
                                        consecutive_patch_failures.saturating_add(1);
                                    last_patch = now;
                                }
                            }
                        }
                    }
                }
            }

            if suppress_http_bg.load(Ordering::Acquire) {
                if let Some(card_id) = card {
                    crate::daemon::trace_observer::unregister_global_trace(card_id.get());
                }
                finished_bg.store(true, Ordering::Release);
                crate::daemon::cockpit::notify_cockpit_dirty();
                crate::daemon::telemetry::notify_work_idle_changed();
                return None;
            }
            if let Some((status, discord_code)) = permanent_patch_error {
                if let Some(card_id) = card {
                    crate::daemon::trace_observer::unregister_global_trace(card_id.get());
                    let mut obj = json!({
                        "trace_circuit_broken": actor_key,
                        "channel": channel.get(),
                        "card": card_id.get(),
                        "status": status,
                    });
                    if let Some(code) = discord_code {
                        obj["discord_code"] = json!(code);
                    }
                    let _ = crate::daemon::emit(obj);
                }
                finished_bg.store(true, Ordering::Release);
                crate::daemon::cockpit::notify_cockpit_dirty();
                crate::daemon::telemetry::notify_work_idle_changed();
                return None;
            }

            // Final non-blocking drain so outcomes emitted alongside `wait --replace` are captured.
            drain_transcript(
                &mut trace,
                &mut silent_outcome,
                &mut tail_offset,
                &mut partial,
                &mut step_seq,
                &mut pending_subagents,
                &mut pending_background_task,
                &mut pending_background_label,
                &mut last_had_non_self_cmd,
                &mut last_non_self_cmd_label,
                &mut last_activity_at,
                &mut waiting_since,
                &mut self_settled,
                false,
            );

            let now = Instant::now();
            if let Some(is_waiting) = stale_mode {
                if let Some(card_id) = card {
                    let mut wait_target = {
                        let named: Vec<&str> = pending_subagents
                            .iter()
                            .filter_map(|s| s.as_deref().map(str::trim).filter(|v| !v.is_empty()))
                            .collect();
                        if !named.is_empty() {
                            Some(named.join(", "))
                        } else if pending_background_task
                            && pending_background_label
                                .as_deref()
                                .is_some_and(|s| !s.trim().is_empty())
                        {
                            pending_background_label.clone()
                        } else if pending_subagents.len() > 1 {
                            Some(format!("{} subagents", pending_subagents.len()))
                        } else if !pending_subagents.is_empty() {
                            Some("subagent".to_owned())
                        } else {
                            pending_background_label.clone()
                        }
                    };
                    if !is_waiting
                        && wait_target.is_none()
                        && !trace.has_steps()
                        && sidecar_running_bg.load(Ordering::Acquire)
                    {
                        wait_target = Some(
                            crate::i18n::stale_desktop_model_running_hint(
                                crate::i18n::process_locale(),
                            )
                            .to_owned(),
                        );
                    }
                    let card_v2 = trace.render_stale_v2_card_with_mode(
                        now,
                        is_waiting,
                        wait_target.as_deref(),
                    );
                    let _ = api.trace_finalize_v2_by_id(channel, card_id, &card_v2);
                    crate::daemon::trace_observer::unregister_global_trace(card_id.get());
                    crate::daemon::telemetry::record_trace_stale_collapsed();
                    crate::daemon::cockpit::record_soft_stale_completion(
                        if actor_key.is_empty() {
                            "desktop"
                        } else {
                            actor_key.as_str()
                        },
                        channel.get(),
                        Some(card_id.get()),
                        false,
                        trace.header_note(),
                    );
                    let _ = crate::daemon::emit(json!({
                        "trace_stale_collapsed": actor_key,
                        "mode": if is_waiting { "waiting_quiet" } else { "active_stalled" },
                    }));
                }
                finished_bg.store(true, Ordering::Release);
                crate::daemon::cockpit::notify_cockpit_dirty();
                crate::daemon::telemetry::notify_work_idle_changed();
                return None;
            }
            if self_settled || abandoned_bg.load(Ordering::Acquire) {
                let ended_epoch = crate::live_trace::now_epoch_secs();
                let summary = trace.render_final_summary(ended_epoch, now, true);
                if let Some(card_id) = card {
                    if self_settled {
                        let resolved_outcome =
                            resolve_silent_outcome(&silent_outcome, actor_resolver.as_ref());
                        if let Some(receipt) =
                            trace.render_silent_outcome_summary(now, &resolved_outcome)
                        {
                            let _ = api.trace_collapse_v2(channel, original, card_id, &receipt);
                        } else {
                            let _ =
                                api.trace_delete_or_collapse_v2_by_id(channel, card_id, &summary);
                        }
                        crate::daemon::trace_observer::unregister_global_trace(card_id.get());
                        crate::daemon::cockpit::clear_stale_failure_for_channel(channel.get());
                    } else {
                        let _ = api.trace_delete_or_collapse_v2_by_id(channel, card_id, &summary);
                        crate::daemon::trace_observer::unregister_global_trace(card_id.get());
                    }
                }
                finished_bg.store(true, Ordering::Release);
                crate::daemon::cockpit::notify_cockpit_dirty();
                crate::daemon::telemetry::notify_work_idle_changed();
                return None;
            }
            let ok = succeeded_bg.load(Ordering::Acquire);
            let ended_epoch = crate::live_trace::now_epoch_secs();
            let summary = trace.render_final_summary(ended_epoch, now, ok);
            let resolved_outcome = resolve_silent_outcome(&silent_outcome, actor_resolver.as_ref());
            let silent_receipt = ok
                .then(|| trace.render_silent_outcome_summary(now, &resolved_outcome))
                .flatten();
            let failure_v2 = (!ok).then(|| trace.render_failure_v2_card(ended_epoch, now, None));
            finished_bg.store(true, Ordering::Release);
            crate::daemon::cockpit::notify_cockpit_dirty();
            crate::daemon::telemetry::notify_work_idle_changed();
            card.map(|id| (id, summary, silent_receipt, failure_v2))
        });

        Self {
            done,
            succeeded,
            finished,
            abandoned,
            suppress_http_on_exit,
            sidecar_running,
            card_id_shared,
            tx,
            thread: Some(thread),
        }
    }

    pub fn is_active(&self) -> bool {
        !self.finished.load(Ordering::Acquire)
    }

    pub fn set_sidecar_running(&self, running: bool) {
        self.sidecar_running.store(running, Ordering::Release);
    }

    /// Stop this trace session immediately for thread archive without issuing any
    /// final PATCH/DELETE calls from the worker thread; returns the tracked card ID if any.
    pub fn abort_for_archive(mut self) -> Option<Id> {
        self.suppress_http_on_exit.store(true, Ordering::Release);
        self.abandoned.store(true, Ordering::Release);
        self.done.store(true, Ordering::Release);
        if let Some(h) = self.thread.take() {
            let _ = h.join();
        }
        Id::new(self.card_id_shared.load(Ordering::Acquire))
    }

    pub fn push_progress(&self, text: &str) {
        let _ = self.tx.try_send(LiveEvent::EphemeralStatus {
            text: Some(text.to_owned()),
        });
    }

    pub fn finish(self, succeeded: bool) -> Option<(Id, String)> {
        self.finish_with_receipt(succeeded)
            .map(|(id, summary, _)| (id, summary))
    }

    pub fn finish_with_receipt(self, succeeded: bool) -> Option<(Id, String, Option<String>)> {
        self.finish_with_v2_receipt(succeeded)
            .map(|(id, summary, receipt, _)| (id, summary, receipt))
    }

    pub fn finish_with_v2_receipt(
        mut self,
        succeeded: bool,
    ) -> Option<(Id, String, Option<String>, Option<Value>)> {
        self.succeeded.store(succeeded, Ordering::Release);
        self.done.store(true, Ordering::Release);
        self.thread.take().and_then(|h| h.join().ok().flatten())
    }
}
