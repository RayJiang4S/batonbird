//! Persistent active-trace ledger (`<state_dir>/active-traces.json`, `0600`)
//! and pluggable passive read-only file-tail observer for desktop sessions.
//!
//! Guarantees zero blind spots and zero zombie cards across daemon restarts:
//! - Headless/Clone orphan cards interrupted by a restart collapse immediately
//!   to `-# ⚠️ 后台服务热重启，本轮任务已中断`.
//! - Desktop in-flight cards are adopted in-place by the passive observer.
//! - Passive observer strictly enforces privacy isolation: only `SYSTEM_MESSAGE`
//!   turns open a Discord Components V2 trace card; direct desktop `USER` turns stay silent.
use super::clone::CloneRegistry;
use crate::{
    daemon_config::{DaemonRuntimeSpec, RouteSurfaceSpec, ValidatedDaemon},
    desktop_pull::{
        ActorDisplayResolver, DesktopHub, apply_silent_outcome_from_record,
        classify_generic_background_task, is_self_relay_command_str, is_uuid_like,
        parse_system_message_envelope, parse_transcript_record, resolve_silent_outcome,
    },
    lane_runtime::{PROGRESS_PATCH_INTERVAL, Result, ensure_private_dir},
    live_trace::{LiveEvent, LiveTraceCard, PlanStep, SilentFinishOutcome, now_epoch_secs},
    preview::DiscordPreview,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const ACTIVE_TRACES_FILE: &str = "active-traces.json";
const OBSERVER_STAT_INTERVAL: Duration = Duration::from_secs(1);
const INITIAL_TAIL_SCAN_BYTES: u64 = 64 * 1024;
const ADOPTED_FRESH_MAX_AGE_SECS: u64 = 60;
const ADOPTED_STALE_CLEANUP_SECS: i64 = 6 * 3600;
pub(crate) const STALE_WAIT_TIMEOUT: Duration = Duration::from_secs(10 * 60);
pub(crate) const STALE_ACTIVE_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const IDLE_HEARTBEAT_PATCH_INTERVAL: Duration = Duration::from_secs(15);
const WAIT_RACE_SUPPRESS_WINDOW: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceRuntimeKind {
    Headless,
    Clone,
    Desktop,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveTraceEntry {
    pub channel_id: u64,
    pub card_msg_id: u64,
    pub actor_key: String,
    pub runtime_kind: TraceRuntimeKind,
    pub started_epoch: i64,
    #[serde(default)]
    pub is_v2: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header_note: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct ActiveTracesState {
    version: u32,
    entries: BTreeMap<u64, ActiveTraceEntry>,
}

/// Persistent `0600` ledger of currently active Components V2 trace cards.
pub struct ActiveTraceRegistry {
    path: PathBuf,
    state: Mutex<ActiveTracesState>,
}

impl ActiveTraceRegistry {
    pub fn open(state_dir: &Path) -> Result<Self> {
        ensure_private_dir(state_dir)?;
        let path = state_dir.join(ACTIVE_TRACES_FILE);
        let state = if path.exists() {
            let raw = fs::read(&path).map_err(|_| "active_traces_read")?;
            serde_json::from_slice::<ActiveTracesState>(&raw).unwrap_or(ActiveTracesState {
                version: 1,
                entries: BTreeMap::new(),
            })
        } else {
            ActiveTracesState {
                version: 1,
                entries: BTreeMap::new(),
            }
        };
        Ok(Self {
            path,
            state: Mutex::new(state),
        })
    }

    fn persist_locked(&self, state: &ActiveTracesState) -> Result<()> {
        let parent = self.path.parent().ok_or("active_traces_path")?;
        ensure_private_dir(parent)?;
        let bytes = serde_json::to_vec_pretty(state).map_err(|_| "active_traces_encode")?;
        let mut buf = bytes;
        buf.push(b'\n');
        crate::platform::fs::write_private_file_atomic(&self.path, &buf)
            .map_err(|_| "active_traces_write")
    }

    pub fn register(&self, entry: ActiveTraceEntry) {
        if entry.card_msg_id == 0 || entry.channel_id == 0 {
            return;
        }
        if let Ok(mut state) = self.state.lock() {
            state.version = 1;
            state.entries.insert(entry.card_msg_id, entry);
            let _ = self.persist_locked(&state);
        }
        super::cockpit::notify_cockpit_dirty();
    }

    pub fn unregister(&self, card_msg_id: u64) {
        let mut removed = false;
        if let Ok(mut state) = self.state.lock()
            && state.entries.remove(&card_msg_id).is_some()
        {
            let _ = self.persist_locked(&state);
            removed = true;
        }
        if removed {
            super::cockpit::notify_cockpit_dirty();
        }
    }

    pub fn list(&self) -> Vec<ActiveTraceEntry> {
        self.state
            .lock()
            .map(|s| s.entries.values().cloned().collect())
            .unwrap_or_default()
    }
}

static GLOBAL_TRACE_REGISTRY: OnceLock<Mutex<Option<Arc<ActiveTraceRegistry>>>> = OnceLock::new();

pub fn install_global_registry(reg: Arc<ActiveTraceRegistry>) {
    let slot = GLOBAL_TRACE_REGISTRY.get_or_init(|| Mutex::new(None));
    if let Ok(mut guard) = slot.lock() {
        *guard = Some(reg);
    }
}

#[cfg(test)]
pub(crate) fn install_global_registry_for_test(
    reg: Arc<ActiveTraceRegistry>,
) -> std::sync::MutexGuard<'static, ()> {
    static TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let guard = TEST_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_global_registry(reg);
    guard
}

pub(crate) fn global_trace_registry() -> Option<Arc<ActiveTraceRegistry>> {
    GLOBAL_TRACE_REGISTRY
        .get()?
        .lock()
        .ok()
        .and_then(|g| g.clone())
}

pub fn register_global_trace(entry: ActiveTraceEntry) {
    let Some(slot) = GLOBAL_TRACE_REGISTRY.get() else {
        return;
    };
    if let Ok(guard) = slot.lock()
        && let Some(reg) = guard.as_ref()
    {
        reg.register(entry);
    }
}

pub fn unregister_global_trace(card_msg_id: u64) {
    let Some(slot) = GLOBAL_TRACE_REGISTRY.get() else {
        return;
    };
    if let Ok(guard) = slot.lock()
        && let Some(reg) = guard.as_ref()
    {
        reg.unregister(card_msg_id);
    }
}

fn resolve_desktop_client<'a>(
    daemon: &ValidatedDaemon,
    clients: &'a BTreeMap<String, Arc<DiscordPreview>>,
    entry: &ActiveTraceEntry,
) -> Option<&'a Arc<DiscordPreview>> {
    clients.get(&entry.actor_key).or_else(|| {
        daemon
            .routes
            .iter()
            .find(|r| r.spec.channel.get() == entry.channel_id)
            .and_then(|r| clients.get(&r.bot.actor_key))
    })
}

fn collapse_and_unregister_desktop(
    daemon: &ValidatedDaemon,
    clients: &BTreeMap<String, Arc<DiscordPreview>>,
    registry: &ActiveTraceRegistry,
    entry: &ActiveTraceEntry,
) {
    if let (Some(ch), Some(card)) = (Id::new(entry.channel_id), Id::new(entry.card_msg_id))
        && let Some(api) = resolve_desktop_client(daemon, clients, entry)
    {
        let done_notice = crate::live_trace::format_notice_with_context(
            crate::i18n::adopted_finished_notice(crate::i18n::process_locale()),
            entry.header_note.as_deref(),
        );
        let _ = api.trace_delete_or_collapse_by_id(ch, card, entry.is_v2, &done_notice);
    }
    registry.unregister(entry.card_msg_id);
}

/// Reconcile any leftover trace cards recorded before a daemon restart.
/// - `Headless` and `Clone` orphans collapse immediately to `i18n::restart_orphan_notice`.
/// - `Desktop` entries eligible for passive adoption return keyed by `actor_key`;
///   ineligible (e.g. legacy channel-ID keys) or >6h stale entries collapse immediately.
pub(crate) fn reconcile_startup_traces(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    clients: &BTreeMap<String, Arc<DiscordPreview>>,
    registry: &ActiveTraceRegistry,
) -> BTreeMap<String, ActiveTraceEntry> {
    let mut eligible_desktop_actors: BTreeSet<String> = daemon
        .routes
        .iter()
        .filter(|r| {
            r.spec.mode.is_live()
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                && matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
        })
        .map(|r| r.bot.actor_key.clone())
        .collect();
    for rec in clones.list(None, false) {
        if rec.status == super::clone::CloneStatus::Active
            && let Some(ref actor) = rec.desktop_actor
        {
            eligible_desktop_actors.insert(actor.clone());
        }
    }
    let now_epoch = now_epoch_secs();
    let mut adopted_desktop: BTreeMap<String, ActiveTraceEntry> = BTreeMap::new();
    for entry in registry.list() {
        let (Some(ch), Some(card)) = (Id::new(entry.channel_id), Id::new(entry.card_msg_id)) else {
            registry.unregister(entry.card_msg_id);
            continue;
        };
        match entry.runtime_kind {
            TraceRuntimeKind::Headless => {
                let api = clients.get(&entry.actor_key).or_else(|| {
                    daemon
                        .routes
                        .iter()
                        .find(|r| r.spec.lane_key == entry.actor_key)
                        .and_then(|r| clients.get(&r.bot.actor_key))
                });
                if let Some(api) = api {
                    let notice = crate::live_trace::format_notice_with_context(
                        crate::i18n::restart_orphan_notice(crate::i18n::process_locale()),
                        entry.header_note.as_deref(),
                    );
                    if entry.is_v2 {
                        let _ = api.trace_collapse_v2_by_id(ch, card, &notice);
                    } else {
                        let _ = api.trace_collapse_by_id(ch, card, &notice);
                    }
                    super::telemetry::record_trace_orphan_recovered();
                    let _ = super::emit(serde_json::json!({
                        "trace_orphan_recovered": entry.actor_key,
                        "kind": "headless",
                    }));
                }
                registry.unregister(entry.card_msg_id);
            }
            TraceRuntimeKind::Clone => {
                let api = clones
                    .get(&entry.actor_key)
                    .and_then(|c| clients.get(&c.owner_bot));
                if let Some(api) = api {
                    let notice = crate::live_trace::format_notice_with_context(
                        crate::i18n::restart_orphan_notice(crate::i18n::process_locale()),
                        entry.header_note.as_deref(),
                    );
                    if entry.is_v2 {
                        let _ = api.trace_collapse_v2_by_id(ch, card, &notice);
                    } else {
                        let _ = api.trace_collapse_by_id(ch, card, &notice);
                    }
                    super::telemetry::record_trace_orphan_recovered();
                    let _ = super::emit(serde_json::json!({
                        "trace_orphan_recovered": entry.actor_key,
                        "kind": "clone",
                    }));
                }
                registry.unregister(entry.card_msg_id);
            }
            TraceRuntimeKind::Desktop => {
                if !eligible_desktop_actors.contains(&entry.actor_key)
                    || now_epoch.saturating_sub(entry.started_epoch) > ADOPTED_STALE_CLEANUP_SECS
                {
                    collapse_and_unregister_desktop(daemon, clients, registry, &entry);
                    continue;
                }
                // Keep only the newest card per desktop bot; collapse any older duplicate.
                if let Some(prev) = adopted_desktop.insert(entry.actor_key.clone(), entry.clone()) {
                    if prev.started_epoch > entry.started_epoch {
                        collapse_and_unregister_desktop(daemon, clients, registry, &entry);
                        adopted_desktop.insert(prev.actor_key.clone(), prev);
                    } else {
                        collapse_and_unregister_desktop(daemon, clients, registry, &prev);
                    }
                }
            }
        }
    }
    adopted_desktop
}

// ============================================================================
// Pluggable Transcript Observer (`TranscriptParser` trait)
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnOrigin {
    Unknown,
    User,
    SystemMessage,
}

pub(crate) fn build_actor_display_resolver(
    daemon: &Arc<ValidatedDaemon>,
    clones: &Arc<CloneRegistry>,
) -> ActorDisplayResolver {
    let daemon = Arc::clone(daemon);
    let clones = Arc::clone(clones);
    Arc::new(move |actor: &str| {
        clones
            .get(actor)
            .map(|c| format!("🧬 {}", c.name))
            .unwrap_or_else(|| daemon.actor_display_name(actor))
    })
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObservedTranscriptEvent {
    pub origin_change: Option<TurnOrigin>,
    pub trigger_kind: Option<crate::i18n::PassiveTriggerKind>,
    pub structured_header: Option<String>,
    pub model: Option<String>,
    pub focus: Option<String>,
    pub steps: Option<Vec<PlanStep>>,
    pub tool_calls: Vec<(String, String)>,
    pub api_retry: Option<(Option<u32>, String)>,
    pub recovered: bool,
    pub turn_finished: bool,
    pub subagent_waits: Vec<Option<String>>,
    pub has_non_self_run_command: bool,
    pub last_non_self_cmd_label: Option<String>,
    pub has_self_wait: bool,
    pub has_self_reply_or_send: bool,
    pub generic_background_running: bool,
    pub generic_background_explicit: bool,
    pub generic_background_label: Option<String>,
    pub generic_step_completed: bool,
    pub generic_step_failed: bool,
    pub explicit_silent_finish: bool,
    pub scheduled_timer_secs: Option<u64>,
    pub peer_sends: Vec<(String, String, bool)>,
}

/// Classify a `SYSTEM_MESSAGE` strictly by structural markers (never copies body text).
pub fn classify_system_message_trigger(content: &str) -> crate::i18n::PassiveTriggerKind {
    classify_system_message_trigger_ex("", content)
}

pub fn classify_system_message_trigger_ex(
    sender: &str,
    body: &str,
) -> crate::i18n::PassiveTriggerKind {
    use crate::i18n::PassiveTriggerKind;
    let lower_body = body.to_ascii_lowercase();
    let lower_sender = sender.to_ascii_lowercase();
    if body.contains("[PEER_BUS") || lower_body.contains("peer_bus") {
        PassiveTriggerKind::PeerBus
    } else if body.contains("[LOCAL_NOTIFY") || lower_body.contains("local_notify") {
        PassiveTriggerKind::LocalNotify
    } else if is_uuid_like(sender)
        || lower_body.contains("subagent")
        || lower_body.contains("conversation://")
    {
        PassiveTriggerKind::SubagentCallback
    } else if lower_body.contains("finished with result")
        || lower_body.contains("background task")
        || lower_body.contains("task id")
    {
        PassiveTriggerKind::BackgroundTaskCallback
    } else if sender.contains("/task-")
        || lower_sender.contains("cron")
        || lower_sender.contains("timer")
        || lower_sender.contains("schedule")
        || lower_body.starts_with("cron:")
        || lower_body.starts_with("timer:")
        || lower_body.contains("cron")
        || lower_body.contains("timer")
        || lower_body.contains("schedule")
    {
        PassiveTriggerKind::ScheduledTrigger
    } else {
        PassiveTriggerKind::GenericSystem
    }
}

/// Extract strictly sanitized structured sender + intent metadata from the
/// opening `[PEER_BUS | ...]` or `[LOCAL_NOTIFY | ...]` bracket header only.
/// Never inspects message body lines, paths, URLs, or secrets.
fn extract_structured_system_header(body: &str, locale: crate::i18n::Locale) -> Option<String> {
    let header_line = body
        .lines()
        .map(str::trim_start)
        .find(|l| l.starts_with("[PEER_BUS |") || l.starts_with("[LOCAL_NOTIFY |"))?;
    let end = header_line.find(']')?;
    let inside = &header_line[1..end];
    let is_local_notify = inside.starts_with("LOCAL_NOTIFY");
    let mut sender: Option<String> = None;
    let mut intent: Option<&str> = None;
    for part in inside.split('|').skip(1).map(str::trim) {
        if let Some(raw_from) = part.strip_prefix("from=") {
            let trimmed = raw_from.trim();
            let chosen = if let Some((_, rest)) = trimmed.split_once('(') {
                rest.strip_suffix(')').unwrap_or(rest).trim()
            } else {
                trimmed
            };
            let clean: String = chosen
                .chars()
                .filter(|c| !c.is_control() && *c != ']' && *c != '|')
                .collect::<String>()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            if !clean.is_empty() && !clean.contains('=') {
                sender = Some(clean);
            }
        } else if let Some(raw_intent) = part.strip_prefix("intent=") {
            intent = Some(raw_intent.trim());
        }
    }
    let sender = sender?;
    if is_local_notify {
        Some(crate::i18n::passive_local_notify_header(locale, &sender))
    } else {
        Some(crate::i18n::passive_peer_bus_header(
            locale, &sender, intent,
        ))
    }
}

/// Snapshot of the current tail window used for safe hot-restart card adoption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitialTailSnapshot {
    pub file_len: u64,
    pub last_origin: TurnOrigin,
    pub last_turn_finished: bool,
    pub last_model: Option<String>,
    pub trigger_kind: Option<crate::i18n::PassiveTriggerKind>,
    pub structured_header: Option<String>,
    pub current_focus: Option<String>,
    pub current_steps: Option<Vec<PlanStep>>,
    pub recent_tool_calls: Vec<(String, String)>,
    pub current_turn_step_count: usize,
    pub silent_peer_sends: Vec<(String, String, bool)>,
    pub silent_timer_secs: Option<u64>,
}

impl Default for InitialTailSnapshot {
    fn default() -> Self {
        Self {
            file_len: 0,
            last_origin: TurnOrigin::Unknown,
            last_turn_finished: true,
            last_model: None,
            trigger_kind: None,
            structured_header: None,
            current_focus: None,
            current_steps: None,
            recent_tool_calls: Vec::new(),
            current_turn_step_count: 0,
            silent_peer_sends: Vec::new(),
            silent_timer_secs: None,
        }
    }
}

/// Pluggable parser interface so AGY `transcript.jsonl` and future Codex
/// desktop `rollout-*.jsonl` share the exact same observer runtime.
pub trait TranscriptParser: Send + Sync {
    fn parse_line(&self, line: &str) -> ObservedTranscriptEvent;
}

/// Antigravity desktop `transcript.jsonl` parser.
/// Strictly ignores `thinking` / `thought` / `reasoning` / `content`.
pub struct AgyTranscriptParser;

impl TranscriptParser for AgyTranscriptParser {
    fn parse_line(&self, line: &str) -> ObservedTranscriptEvent {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return ObservedTranscriptEvent::default();
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            return ObservedTranscriptEvent::default();
        };
        match val["type"].as_str() {
            Some("USER_INPUT" | "USER") => ObservedTranscriptEvent {
                origin_change: Some(TurnOrigin::User),
                ..ObservedTranscriptEvent::default()
            },
            Some("SYSTEM_MESSAGE") => {
                let env = parse_system_message_envelope(&val);
                let loc = crate::i18n::process_locale();
                let structured_header = extract_structured_system_header(&env.body, loc);
                ObservedTranscriptEvent {
                    origin_change: Some(TurnOrigin::SystemMessage),
                    trigger_kind: Some(classify_system_message_trigger_ex(&env.sender, &env.body)),
                    structured_header,
                    ..ObservedTranscriptEvent::default()
                }
            }
            Some("ERROR_MESSAGE") => ObservedTranscriptEvent {
                api_retry: Some(crate::live_trace::parse_upstream_retry_error(
                    val["error"].as_str().unwrap_or(""),
                )),
                ..ObservedTranscriptEvent::default()
            },
            Some("GENERIC") => {
                let rec = parse_transcript_record(trimmed);
                let (running, explicit) = classify_generic_background_task(&val);
                let status = val["status"].as_str();
                let generic_step_completed = !running && status != Some("RUNNING");
                let generic_step_failed = generic_step_completed
                    && (matches!(status, Some("ERROR" | "CANCELED" | "CANCELLED"))
                        || val["content"].as_str().is_some_and(|c| {
                            c.contains("Command exited with code ")
                                && !c.contains("Command exited with code 0")
                        }));
                ObservedTranscriptEvent {
                    generic_background_running: running,
                    generic_background_explicit: explicit,
                    generic_background_label: rec.generic_background_label,
                    generic_step_completed,
                    generic_step_failed,
                    ..ObservedTranscriptEvent::default()
                }
            }
            Some("PLANNER_RESPONSE") => {
                let rec = parse_transcript_record(trimmed);
                let raw_calls = val["tool_calls"].as_array();
                let raw_count = raw_calls.map_or(0, Vec::len);
                let has_self_call = raw_calls.is_some_and(|calls| {
                    calls.iter().any(|c| {
                        let cmdline = c["args"]["CommandLine"]
                            .as_str()
                            .map(crate::desktop_pull::unquote_json_string)
                            .unwrap_or_default();
                        c["name"].as_str() == Some("schedule")
                            || is_self_relay_command_str(&cmdline)
                            || crate::desktop_pull::arg_is_true(&c["args"]["IsDaemon"])
                    })
                });
                let has_plan_meta = rec.focus.is_some() || rec.steps.is_some();
                let turn_finished = (raw_count == 0 && !has_plan_meta)
                    || (has_self_call && rec.tool_calls.is_empty() && !has_plan_meta);
                let explicit_silent_finish = turn_finished
                    && val["content"]
                        .as_str()
                        .is_some_and(super::desktop_mirror::is_explicit_silent_directive);
                ObservedTranscriptEvent {
                    origin_change: None,
                    trigger_kind: None,
                    model: rec.model,
                    focus: rec.focus,
                    steps: rec.steps,
                    tool_calls: rec.tool_calls,
                    api_retry: None,
                    recovered: true,
                    turn_finished,
                    subagent_waits: rec.subagent_waits,
                    has_non_self_run_command: rec.has_non_self_run_command,
                    last_non_self_cmd_label: rec.last_non_self_cmd_label,
                    has_self_wait: rec.has_self_wait,
                    has_self_reply_or_send: rec.has_self_reply_or_send,
                    generic_background_running: false,
                    generic_background_explicit: false,
                    generic_background_label: None,
                    generic_step_completed: false,
                    generic_step_failed: false,
                    explicit_silent_finish,
                    scheduled_timer_secs: rec.scheduled_timer_secs,
                    peer_sends: rec.peer_sends,
                    structured_header: None,
                }
            }
            _ => ObservedTranscriptEvent::default(),
        }
    }
}

/// Bounded 64 KiB tail scan capturing turn state and safe progress metadata
/// for the current unfinished turn so restart adoption never blanks live cards.
pub fn scan_initial_transcript_tail(
    path: &Path,
    parser: &dyn TranscriptParser,
) -> InitialTailSnapshot {
    let Ok(mut file) = File::open(path) else {
        return InitialTailSnapshot::default();
    };
    let Ok(meta) = file.metadata() else {
        return InitialTailSnapshot::default();
    };
    let len = meta.len();
    let start = len.saturating_sub(INITIAL_TAIL_SCAN_BYTES);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return InitialTailSnapshot {
            file_len: len,
            ..InitialTailSnapshot::default()
        };
    }
    let mut buf = Vec::new();
    let _ = file.take(INITIAL_TAIL_SCAN_BYTES).read_to_end(&mut buf);
    let text = String::from_utf8_lossy(&buf);
    let mut snap = InitialTailSnapshot {
        file_len: len,
        ..InitialTailSnapshot::default()
    };
    for (idx, line) in text.lines().enumerate() {
        if start > 0 && idx == 0 {
            continue; // skip potentially truncated first line
        }
        let ev = parser.parse_line(line);
        if let Some(o) = ev.origin_change {
            snap.last_origin = o;
            snap.last_turn_finished = false;
            snap.trigger_kind = (o == TurnOrigin::SystemMessage)
                .then_some(ev.trigger_kind)
                .flatten();
            snap.structured_header = (o == TurnOrigin::SystemMessage)
                .then_some(ev.structured_header)
                .flatten();
            snap.current_focus = None;
            snap.current_steps = None;
            snap.recent_tool_calls.clear();
            snap.current_turn_step_count = 0;
            snap.silent_peer_sends.clear();
            snap.silent_timer_secs = None;
        }
        if !ev.peer_sends.is_empty() {
            snap.silent_peer_sends.extend(ev.peer_sends);
        }
        if let Some(secs) = ev.scheduled_timer_secs {
            snap.silent_timer_secs = Some(secs);
        }
        if let Some(m) = ev.model {
            snap.last_model = Some(crate::desktop_pull::merge_trace_model(
                snap.last_model.as_deref(),
                &m,
            ));
        }
        if let Some(f) = ev.focus {
            snap.current_focus = Some(f);
            snap.last_turn_finished = false;
        }
        if let Some(s) = ev.steps {
            snap.current_steps = Some(s);
            snap.last_turn_finished = false;
        }
        if !ev.tool_calls.is_empty() {
            snap.last_turn_finished = false;
            for tc in ev.tool_calls {
                snap.current_turn_step_count = snap.current_turn_step_count.saturating_add(1);
                snap.recent_tool_calls.push(tc);
                if snap.recent_tool_calls.len() > 3 {
                    let drop_n = snap.recent_tool_calls.len() - 3;
                    snap.recent_tool_calls.drain(..drop_n);
                }
            }
        }
        if ev.turn_finished {
            snap.last_turn_finished = true;
        }
    }
    snap
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ObserverTaskState {
    Idle,
    Active,
    Waiting { since: Instant },
}

pub(crate) fn format_waiting_label(
    locale: crate::i18n::Locale,
    pending_subagents: &[Option<String>],
    pending_background_task: bool,
    pending_background_label: Option<&str>,
) -> String {
    let named: Vec<&str> = pending_subagents
        .iter()
        .filter_map(|s| s.as_deref().map(str::trim).filter(|v| !v.is_empty()))
        .collect();
    if named.len() > 1 {
        crate::i18n::waiting_subagent_multi(locale, named.len())
    } else if let Some(first) = named.first() {
        crate::i18n::waiting_subagent_single(locale, Some(*first))
    } else if pending_background_task
        && pending_background_label.is_some_and(|s| !s.trim().is_empty())
    {
        crate::i18n::waiting_background_task_detail(locale, pending_background_label)
    } else if pending_subagents.len() > 1 {
        crate::i18n::waiting_subagent_multi(locale, pending_subagents.len())
    } else if !pending_subagents.is_empty() {
        crate::i18n::waiting_subagent_single(locale, None)
    } else {
        crate::i18n::waiting_background_task_detail(locale, pending_background_label)
    }
}

pub(crate) struct PassiveObserverState {
    bot_key: String,
    channel: Id,
    workspace_root: Option<PathBuf>,
    reader: crate::desktop_pull::IncrementalTranscriptReader,
    parser: Arc<dyn TranscriptParser>,
    last_origin: TurnOrigin,
    last_model: Option<String>,
    trace: Option<LiveTraceCard>,
    active_card: Option<Id>,
    active_card_is_v2: bool,
    adopted_awaiting_data: bool,
    last_rendered: Option<Value>,
    last_patch: Instant,
    consecutive_patch_failures: u32,
    #[cfg(test)]
    transient_backoff_override: Option<Duration>,
    step_seq: u64,
    last_fold_gen: u64,
    last_channel_reply_gen: u64,
    task_state: ObserverTaskState,
    last_activity_at: Instant,
    pending_subagents: Vec<Option<String>>,
    pending_background_task: bool,
    pending_background_label: Option<String>,
    last_had_non_self_cmd: bool,
    last_non_self_cmd_label: Option<String>,
    last_batch_had_self_wait: bool,
    suppress_new_cards_this_turn: bool,
    recent_wait_fold_at: Option<Instant>,
    last_progress_gen: u64,
    first_meaningful_at: Option<Instant>,
    card_post_delay: Duration,
    stale_wait_timeout: Duration,
    stale_active_timeout: Duration,
    silent_outcome: SilentFinishOutcome,
    actor_resolver: Option<ActorDisplayResolver>,
    sidecar_running: bool,
}

impl PassiveObserverState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        bot_key: String,
        channel: Id,
        workspace_root: Option<PathBuf>,
        transcript_path: PathBuf,
        parser: Arc<dyn TranscriptParser>,
        adopted: Option<ActiveTraceEntry>,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        initial_fold_gen: u64,
        now: Instant,
    ) -> Self {
        let snap = scan_initial_transcript_tail(&transcript_path, parser.as_ref());
        let file_age_secs = fs::metadata(&transcript_path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .map_or(u64::MAX, |d| d.as_secs());

        let loc = crate::i18n::process_locale();
        let mut active_card = None;
        let mut active_card_is_v2 = false;
        let mut adopted_awaiting_data = false;
        let mut trace = None;
        let mut last_origin = snap.last_origin;
        let mut step_seq = 0u64;
        if let Some(entry) = adopted
            && let (Some(ch), Some(card)) = (Id::new(entry.channel_id), Id::new(entry.card_msg_id))
        {
            if snap.last_turn_finished
                || snap.last_origin == TurnOrigin::User
                || file_age_secs > ADOPTED_FRESH_MAX_AGE_SECS
            {
                let done_notice = crate::live_trace::format_notice_with_context(
                    crate::i18n::adopted_finished_notice(loc),
                    entry.header_note.as_deref(),
                );
                let _ = api.trace_delete_or_collapse_by_id(ch, card, entry.is_v2, &done_notice);
                registry.unregister(entry.card_msg_id);
            } else {
                let restored_header = entry.header_note.clone().or_else(|| {
                    snap.structured_header.clone().or_else(|| {
                        snap.trigger_kind
                            .map(|k| crate::i18n::passive_trigger_header(loc, k).to_owned())
                    })
                });
                let is_generic = restored_header
                    .as_deref()
                    .is_some_and(crate::i18n::is_generic_passive_trigger_header);
                let recent_count = snap.recent_tool_calls.len();
                let prior = snap.current_turn_step_count.saturating_sub(recent_count);
                let mut t =
                    LiveTraceCard::with_start(workspace_root.clone(), entry.started_epoch, now)
                        .with_locale(loc)
                        .with_adopted(true)
                        .with_header_note(restored_header)
                        .with_generic_header(is_generic)
                        .with_prior_steps(prior);
                if let Some(ref m) = snap.last_model {
                    t.apply(LiveEvent::ModelInfo { model: m.clone() }, now);
                }
                if let Some(ref f) = snap.current_focus {
                    t.apply(LiveEvent::FocusUpdate { focus: f.clone() }, now);
                }
                if let Some(ref steps) = snap.current_steps {
                    t.apply(
                        LiveEvent::StepsUpdate {
                            steps: steps.clone(),
                        },
                        now,
                    );
                }
                for (idx, (kind, detail)) in snap.recent_tool_calls.iter().enumerate() {
                    let sidx = (prior + idx + 1) as u64;
                    t.apply(
                        LiveEvent::StepStart {
                            step_index: Some(sidx),
                            kind: kind.clone(),
                            detail: Some(detail.clone()),
                        },
                        now,
                    );
                }
                adopted_awaiting_data = !t.has_meaningful_activity();
                step_seq = snap.current_turn_step_count as u64;
                active_card = Some(card);
                active_card_is_v2 = entry.is_v2;
                trace = Some(t);
                last_origin = TurnOrigin::SystemMessage;
            }
        }
        let mut silent_outcome = SilentFinishOutcome::HandledSilently;
        if active_card.is_some() {
            apply_silent_outcome_from_record(
                &mut silent_outcome,
                &snap.silent_peer_sends,
                snap.silent_timer_secs,
            );
        }
        Self {
            bot_key,
            channel,
            workspace_root,
            reader: crate::desktop_pull::IncrementalTranscriptReader::new(
                transcript_path,
                snap.file_len,
            ),
            parser,
            last_origin,
            last_model: snap.last_model,
            trace,
            active_card,
            active_card_is_v2,
            adopted_awaiting_data,
            last_rendered: None,
            last_patch: now,
            consecutive_patch_failures: 0,
            #[cfg(test)]
            transient_backoff_override: None,
            step_seq,
            last_fold_gen: initial_fold_gen,
            last_channel_reply_gen: 0,
            task_state: if active_card.is_some() {
                ObserverTaskState::Active
            } else {
                ObserverTaskState::Idle
            },
            last_activity_at: now,
            pending_subagents: Vec::new(),
            pending_background_task: false,
            pending_background_label: None,
            last_had_non_self_cmd: false,
            last_non_self_cmd_label: None,
            last_batch_had_self_wait: false,
            suppress_new_cards_this_turn: false,
            recent_wait_fold_at: None,
            last_progress_gen: 0,
            first_meaningful_at: None,
            card_post_delay: crate::lane_runtime::PROGRESS_CARD_DELAY,
            stale_wait_timeout: STALE_WAIT_TIMEOUT,
            stale_active_timeout: STALE_ACTIVE_TIMEOUT,
            silent_outcome,
            actor_resolver: None,
            sidecar_running: false,
        }
    }

    pub(crate) fn set_sidecar_running(&mut self, running: bool) {
        self.sidecar_running = running;
    }

    pub(crate) fn tail_offset(&self) -> u64 {
        self.reader.offset()
    }

    pub(crate) fn sync_tail_offset(&mut self, offset: u64) {
        self.reader.sync_offset(offset);
    }

    pub(crate) fn with_actor_resolver(mut self, resolver: ActorDisplayResolver) -> Self {
        self.actor_resolver = Some(resolver);
        self
    }

    /// Scan already-read transcript lines without re-opening disk so an early
    /// `wait --replace` fold never misses `schedule` / `peer send` emitted in
    /// the same final tool batch.
    fn scan_lines_for_silent_outcome(&mut self, lines: &[String]) {
        for line in lines {
            let ev = self.parser.parse_line(line);
            if ev.origin_change.is_some() {
                break;
            }
            apply_silent_outcome_from_record(
                &mut self.silent_outcome,
                &ev.peer_sends,
                ev.scheduled_timer_secs,
            );
        }
    }

    pub(crate) fn with_initial_reply_gen(mut self, reply_gen: u64) -> Self {
        self.last_channel_reply_gen = reply_gen;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_transient_backoff(mut self, delay: Duration) -> Self {
        self.transient_backoff_override = Some(delay);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_card_delay(mut self, delay: Duration) -> Self {
        self.card_post_delay = delay;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_stale_timeout(mut self, timeout: Duration) -> Self {
        self.stale_wait_timeout = timeout;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_stale_active_timeout(mut self, timeout: Duration) -> Self {
        self.stale_active_timeout = timeout;
        self
    }

    fn reset_wait_state(&mut self) {
        self.task_state = ObserverTaskState::Idle;
        self.pending_subagents.clear();
        self.pending_background_task = false;
        self.pending_background_label = None;
        self.last_had_non_self_cmd = false;
        self.last_non_self_cmd_label = None;
        self.last_batch_had_self_wait = false;
    }

    fn ensure_trace(&mut self, now: Instant) -> &mut LiveTraceCard {
        let ws = self.workspace_root.clone();
        let model = self.last_model.clone();
        self.trace.get_or_insert_with(|| {
            let mut t = LiveTraceCard::new(ws).with_locale(crate::i18n::process_locale());
            if let Some(ref m) = model {
                t.apply(LiveEvent::ModelInfo { model: m.clone() }, now);
            }
            t
        })
    }

    fn post_or_patch_now(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        now: Instant,
    ) {
        let Some(trace) = self.trace.as_ref() else {
            return;
        };
        if self.active_card.is_none() {
            if !trace.has_meaningful_activity() {
                return;
            }
            let v2 = trace.render_running_v2(now, &[]);
            if let Some(card_id) = api.trace_post_standalone_v2_unanchored(self.channel, &v2) {
                registry.register(ActiveTraceEntry {
                    channel_id: self.channel.get(),
                    card_msg_id: card_id.get(),
                    actor_key: self.bot_key.clone(),
                    runtime_kind: TraceRuntimeKind::Desktop,
                    started_epoch: now_epoch_secs(),
                    is_v2: true,
                    header_note: trace.header_note().map(str::to_owned),
                });
                self.active_card = Some(card_id);
                self.active_card_is_v2 = true;
                self.adopted_awaiting_data = false;
                if let Some(t) = self.trace.as_mut() {
                    t.mark_clean();
                }
                self.last_rendered = Some(v2);
                self.last_patch = now;
                self.consecutive_patch_failures = 0;
            }
            return;
        }
        // Never overwrite an existing pre-restart Discord card with an empty placeholder.
        if self.adopted_awaiting_data && !trace.has_meaningful_activity() {
            return;
        }
        if trace.has_meaningful_activity() {
            self.adopted_awaiting_data = false;
        }
        let Some(card_id) = self.active_card else {
            return;
        };
        let outcome = if self.active_card_is_v2 {
            let v2 = trace.render_running_v2(now, &[]);
            let changed = self.last_rendered.as_ref().is_none_or(|prev| prev != &v2);
            if !changed {
                return;
            }
            let out = api.trace_patch_v2_by_id_checked(self.channel, card_id, &v2);
            if out == crate::preview::TracePatchOutcome::Ok {
                self.last_rendered = Some(v2);
            }
            out
        } else {
            let (content, embed) = trace.render_running_embed(now);
            let out = api.trace_patch_embed_by_id_checked(self.channel, card_id, &content, &embed);
            if out == crate::preview::TracePatchOutcome::Ok {
                self.last_rendered = Some(embed);
            }
            out
        };
        match outcome {
            crate::preview::TracePatchOutcome::Ok => {
                if let Some(t) = self.trace.as_mut() {
                    t.mark_clean();
                }
                self.last_patch = now;
                self.consecutive_patch_failures = 0;
            }
            crate::preview::TracePatchOutcome::Permanent {
                status,
                discord_code,
            } => {
                registry.unregister(card_id.get());
                let mut obj = serde_json::json!({
                    "trace_circuit_broken": self.bot_key,
                    "channel": self.channel.get(),
                    "card": card_id.get(),
                    "status": status,
                });
                if let Some(code) = discord_code {
                    obj["discord_code"] = serde_json::json!(code);
                }
                let _ = super::emit(obj);
                self.active_card = None;
                self.active_card_is_v2 = false;
                self.adopted_awaiting_data = false;
                self.trace = None;
                self.last_rendered = None;
                self.first_meaningful_at = None;
                self.consecutive_patch_failures = 0;
                self.suppress_new_cards_this_turn = true;
                self.silent_outcome = SilentFinishOutcome::HandledSilently;
                self.reset_wait_state();
            }
            crate::preview::TracePatchOutcome::Transient { .. } => {
                self.consecutive_patch_failures = self.consecutive_patch_failures.saturating_add(1);
                self.last_patch = now;
            }
        }
    }

    fn current_wait_target(&self) -> Option<String> {
        let named: Vec<&str> = self
            .pending_subagents
            .iter()
            .filter_map(|s| s.as_deref().map(str::trim).filter(|v| !v.is_empty()))
            .collect();
        if !named.is_empty() {
            return Some(named.join(", "));
        }
        if self.pending_background_task
            && self
                .pending_background_label
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
        {
            return self.pending_background_label.clone();
        }
        if self.pending_subagents.len() > 1 {
            return Some(format!("{} subagents", self.pending_subagents.len()));
        }
        if !self.pending_subagents.is_empty() {
            return Some("subagent".to_owned());
        }
        self.pending_background_label.clone()
    }

    fn collapse_stale(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        is_waiting: bool,
        now: Instant,
    ) {
        if let Some(card_id) = self.active_card.take() {
            let mut wait_target = self.current_wait_target();
            let loc = crate::i18n::process_locale();
            if !is_waiting
                && wait_target.is_none()
                && self.trace.as_ref().is_none_or(|t| !t.has_steps())
                && self.sidecar_running
            {
                wait_target = Some(crate::i18n::stale_desktop_model_running_hint(loc).to_owned());
            }
            let fallback_notice = if is_waiting {
                crate::i18n::stale_wait_quiet_notice(loc)
            } else {
                crate::i18n::stale_active_stalled_notice(loc)
            };
            if self.active_card_is_v2 {
                let card_v2 = self
                    .trace
                    .as_ref()
                    .map(|t| {
                        t.render_stale_v2_card_with_mode(now, is_waiting, wait_target.as_deref())
                    })
                    .unwrap_or_else(|| crate::components_v2::collapsed_subtext(fallback_notice));
                let _ = api.trace_finalize_v2_by_id(self.channel, card_id, &card_v2);
            } else {
                let summary = self
                    .trace
                    .as_ref()
                    .map(|t| {
                        t.render_stale_summary_with_mode(now, is_waiting, wait_target.as_deref())
                    })
                    .unwrap_or_else(|| fallback_notice.to_owned());
                let _ = api.trace_collapse_by_id(self.channel, card_id, &summary);
            }
            super::telemetry::record_trace_stale_collapsed();
            super::cockpit::record_soft_stale_completion(
                &self.bot_key,
                self.channel.get(),
                Some(card_id.get()),
                false,
                self.trace.as_ref().and_then(|t| t.header_note()),
            );
            let _ = super::emit(serde_json::json!({
                "trace_stale_collapsed": self.bot_key,
                "mode": if is_waiting { "waiting_quiet" } else { "active_stalled" },
            }));
            registry.unregister(card_id.get());
        }
        self.active_card_is_v2 = false;
        self.adopted_awaiting_data = false;
        self.trace = None;
        self.last_rendered = None;
        self.first_meaningful_at = None;
        self.consecutive_patch_failures = 0;
        self.silent_outcome = SilentFinishOutcome::HandledSilently;
        self.reset_wait_state();
    }

    fn delete_active(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        now: Instant,
    ) {
        if let Some(card_id) = self.active_card.take() {
            let fallback = self
                .trace
                .as_ref()
                .map(|t| t.render_final_summary(now_epoch_secs(), now, true))
                .unwrap_or_else(|| {
                    crate::i18n::process_locale()
                        .pick("-# ☑️ Handled silently", "-# ☑️ 已静默处理")
                        .to_owned()
                });
            let _ = api.trace_delete_or_collapse_by_id(
                self.channel,
                card_id,
                self.active_card_is_v2,
                &fallback,
            );
            registry.unregister(card_id.get());
        }
        self.active_card_is_v2 = false;
        self.adopted_awaiting_data = false;
        self.trace = None;
        self.last_rendered = None;
        self.first_meaningful_at = None;
        self.consecutive_patch_failures = 0;
        self.silent_outcome = SilentFinishOutcome::HandledSilently;
        self.reset_wait_state();
    }

    fn finish_silent_active(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        now: Instant,
    ) {
        let resolved = resolve_silent_outcome(&self.silent_outcome, self.actor_resolver.as_ref());
        if let Some(card_id) = self.active_card.take() {
            if let Some(receipt) = self
                .trace
                .as_ref()
                .and_then(|t| t.render_silent_outcome_summary(now, &resolved))
            {
                if self.active_card_is_v2 {
                    let _ = api.trace_collapse_v2_by_id(self.channel, card_id, &receipt);
                } else {
                    let _ = api.trace_collapse_by_id(self.channel, card_id, &receipt);
                }
            } else {
                let fallback = self
                    .trace
                    .as_ref()
                    .map(|t| t.render_final_summary(now_epoch_secs(), now, true))
                    .unwrap_or_else(|| {
                        crate::i18n::process_locale()
                            .pick("-# ☑️ Handled silently", "-# ☑️ 已静默处理")
                            .to_owned()
                    });
                let _ = api.trace_delete_or_collapse_by_id(
                    self.channel,
                    card_id,
                    self.active_card_is_v2,
                    &fallback,
                );
            }
            registry.unregister(card_id.get());
        }
        self.active_card_is_v2 = false;
        self.adopted_awaiting_data = false;
        self.trace = None;
        self.last_rendered = None;
        self.first_meaningful_at = None;
        self.consecutive_patch_failures = 0;
        self.silent_outcome = SilentFinishOutcome::HandledSilently;
        self.reset_wait_state();
        super::cockpit::clear_stale_failure_for_channel(self.channel.get());
    }

    #[cfg(test)]
    pub(crate) fn tick(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        explicit_active: bool,
        fold_gen: u64,
        now: Instant,
    ) {
        self.tick_with_progress(api, registry, explicit_active, (fold_gen, true), None, now);
    }

    #[cfg(test)]
    pub(crate) fn tick_with_progress(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        explicit_active: bool,
        fold_state: (u64, bool),
        passive_progress: Option<(u64, String)>,
        now: Instant,
    ) {
        self.tick_with_signals(
            api,
            registry,
            explicit_active,
            fold_state,
            self.last_channel_reply_gen,
            passive_progress,
            now,
        );
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn tick_with_signals(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        explicit_active: bool,
        fold_state: (u64, bool),
        channel_reply_gen: u64,
        passive_progress: Option<(u64, String)>,
        now: Instant,
    ) {
        self.tick_with_signals_and_peer_outcomes(
            api,
            registry,
            explicit_active,
            fold_state,
            channel_reply_gen,
            passive_progress,
            &[],
            now,
        );
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn tick_with_signals_and_peer_outcomes(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        explicit_active: bool,
        fold_state: (u64, bool),
        channel_reply_gen: u64,
        passive_progress: Option<(u64, String)>,
        peer_outcomes: &[SilentFinishOutcome],
        now: Instant,
    ) {
        let batch = self.reader.poll();
        self.tick_with_pre_read_batch(
            api,
            registry,
            explicit_active,
            fold_state,
            channel_reply_gen,
            passive_progress,
            peer_outcomes,
            &batch,
            now,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn tick_with_pre_read_batch(
        &mut self,
        api: &DiscordPreview,
        registry: &ActiveTraceRegistry,
        explicit_active: bool,
        fold_state: (u64, bool),
        channel_reply_gen: u64,
        passive_progress: Option<(u64, String)>,
        peer_outcomes: &[SilentFinishOutcome],
        batch: &crate::desktop_pull::TranscriptPollBatch,
        now: Instant,
    ) {
        self.reader.sync_offset(batch.offset);
        let mut peer_outcomes_consumed = false;
        let merge_outcomes = |target: &mut SilentFinishOutcome, consumed: &mut bool| {
            if !*consumed && !peer_outcomes.is_empty() {
                for o in peer_outcomes {
                    target.merge(o.clone());
                }
                *consumed = true;
            }
        };

        if channel_reply_gen != self.last_channel_reply_gen {
            self.last_channel_reply_gen = channel_reply_gen;
            self.suppress_new_cards_this_turn = true;
            if self.active_card.is_some() {
                self.delete_active(api, registry, now);
            }
        }

        let (fold_gen, replied_in_channel) = fold_state;
        if fold_gen != self.last_fold_gen {
            self.last_fold_gen = fold_gen;
            if replied_in_channel {
                self.suppress_new_cards_this_turn = true;
                if self.active_card.is_some() {
                    self.delete_active(api, registry, now);
                }
            } else {
                self.recent_wait_fold_at = Some(now);
                if self.active_card.is_some() {
                    self.scan_lines_for_silent_outcome(&batch.lines);
                    if self.last_origin == TurnOrigin::SystemMessage && !explicit_active {
                        merge_outcomes(&mut self.silent_outcome, &mut peer_outcomes_consumed);
                    }
                    self.finish_silent_active(api, registry, now);
                } else {
                    self.trace = None;
                    self.first_meaningful_at = None;
                    self.silent_outcome = SilentFinishOutcome::HandledSilently;
                    self.reset_wait_state();
                    super::cockpit::clear_stale_failure_for_channel(self.channel.get());
                }
            }
        }

        if explicit_active && self.active_card.is_some() {
            self.delete_active(api, registry, now);
        }

        if let Some((prog_gen, text)) = passive_progress
            && prog_gen != self.last_progress_gen
        {
            self.last_progress_gen = prog_gen;
            if !explicit_active
                && self.last_origin != TurnOrigin::User
                && !self.suppress_new_cards_this_turn
            {
                self.last_activity_at = now;
                let trace = self.ensure_trace(now);
                trace.apply(LiveEvent::EphemeralStatus { text: Some(text) }, now);
                if matches!(self.task_state, ObserverTaskState::Idle) {
                    self.task_state = ObserverTaskState::Active;
                }
                self.post_or_patch_now(api, registry, now);
            }
        }

        let mut force_patch_wait = false;
        for line in &batch.lines {
            let ev = self.parser.parse_line(line);
            if let Some(m) = ev.model.clone() {
                self.last_model = Some(crate::desktop_pull::merge_trace_model(
                    self.last_model.as_deref(),
                    &m,
                ));
            }
            if let Some(new_origin) = ev.origin_change {
                if new_origin == TurnOrigin::SystemMessage
                    && matches!(self.task_state, ObserverTaskState::Waiting { .. })
                    && self.active_card.is_some()
                    && !explicit_active
                {
                    // Single-card continuity: keep current card alive across subagent callbacks.
                    self.last_origin = TurnOrigin::SystemMessage;
                    self.task_state = ObserverTaskState::Active;
                    self.last_activity_at = now;
                    self.pending_subagents.clear();
                    self.pending_background_task = false;
                    self.pending_background_label = None;
                    self.last_had_non_self_cmd = false;
                    self.last_non_self_cmd_label = None;
                    self.last_batch_had_self_wait = false;
                    continue;
                }
                if self.active_card.is_some() {
                    if self.suppress_new_cards_this_turn {
                        self.delete_active(api, registry, now);
                    } else {
                        merge_outcomes(&mut self.silent_outcome, &mut peer_outcomes_consumed);
                        self.finish_silent_active(api, registry, now);
                    }
                } else {
                    self.first_meaningful_at = None;
                    self.silent_outcome = SilentFinishOutcome::HandledSilently;
                    self.reset_wait_state();
                }
                self.last_origin = new_origin;
                self.step_seq = 0;
                self.adopted_awaiting_data = false;
                self.suppress_new_cards_this_turn = false;
                self.recent_wait_fold_at = None;
                self.last_activity_at = now;
                let loc = crate::i18n::process_locale();
                self.trace =
                    (new_origin == TurnOrigin::SystemMessage && !explicit_active).then(|| {
                        let is_generic =
                            ev.structured_header.is_none() && ev.trigger_kind.is_some();
                        let hdr = ev.structured_header.or_else(|| {
                            ev.trigger_kind
                                .map(|k| crate::i18n::passive_trigger_header(loc, k).to_owned())
                        });
                        let mut t = LiveTraceCard::new(self.workspace_root.clone())
                            .with_locale(loc)
                            .with_header_note(hdr)
                            .with_generic_header(is_generic);
                        if let Some(ref m) = self.last_model {
                            t.apply(LiveEvent::ModelInfo { model: m.clone() }, now);
                        }
                        t
                    });
                continue;
            }
            // Strict privacy isolation: never push Discord updates on direct desktop USER turns
            // or while an explicit `DesktopTraceSession` already owns this bot.
            if explicit_active || self.last_origin != TurnOrigin::SystemMessage {
                continue;
            }
            if ev.generic_background_running {
                if self.last_had_non_self_cmd
                    && (!self.last_batch_had_self_wait || ev.generic_background_explicit)
                {
                    self.pending_background_task = true;
                    self.pending_background_label = self
                        .last_non_self_cmd_label
                        .clone()
                        .or(ev.generic_background_label);
                    self.last_activity_at = now;
                }
                continue;
            }
            if ev.generic_step_completed {
                if let Some(ref mut trace) = self.trace {
                    trace.apply(
                        LiveEvent::StepDone {
                            step_index: None,
                            ok: !ev.generic_step_failed,
                        },
                        now,
                    );
                }
                self.last_activity_at = now;
                continue;
            }
            let saw_planner_progress = ev.recovered;
            let saw_tools = !ev.tool_calls.is_empty();
            apply_silent_outcome_from_record(
                &mut self.silent_outcome,
                &ev.peer_sends,
                ev.scheduled_timer_secs,
            );
            if saw_planner_progress {
                self.last_had_non_self_cmd = ev.has_non_self_run_command;
                self.last_non_self_cmd_label = ev.last_non_self_cmd_label;
                self.last_batch_had_self_wait = ev.has_self_wait;
                if ev.has_self_reply_or_send {
                    self.suppress_new_cards_this_turn = true;
                }
                self.last_activity_at = now;
            }
            if !ev.subagent_waits.is_empty() {
                self.pending_subagents.extend(ev.subagent_waits);
                self.last_activity_at = now;
            }
            let next_step_base = self.step_seq;
            let mut added_steps = 0u64;
            let has_meaningful = {
                let trace = self.ensure_trace(now);
                if let Some(m) = ev.model {
                    trace.apply(LiveEvent::ModelInfo { model: m }, now);
                }
                if ev.recovered {
                    trace.apply(LiveEvent::UpstreamRecovered, now);
                }
                if let Some((attempt, reason)) = ev.api_retry {
                    trace.apply(LiveEvent::UpstreamRetry { attempt, reason }, now);
                }
                if let Some(focus) = ev.focus {
                    trace.apply(LiveEvent::FocusUpdate { focus }, now);
                }
                if let Some(steps) = ev.steps {
                    trace.apply(LiveEvent::StepsUpdate { steps }, now);
                }
                for (name, detail) in ev.tool_calls {
                    added_steps = added_steps.saturating_add(1);
                    trace.apply(
                        LiveEvent::StepStart {
                            step_index: Some(next_step_base.saturating_add(added_steps)),
                            kind: name,
                            detail: Some(detail),
                        },
                        now,
                    );
                }
                trace.has_meaningful_activity()
            };
            self.step_seq = next_step_base.saturating_add(added_steps);
            if saw_tools && matches!(self.task_state, ObserverTaskState::Idle) {
                self.task_state = ObserverTaskState::Active;
            }
            let recent_wait_race = self
                .recent_wait_fold_at
                .is_some_and(|t| now.saturating_duration_since(t) <= WAIT_RACE_SUPPRESS_WINDOW);
            if self.active_card.is_none()
                && has_meaningful
                && !self.suppress_new_cards_this_turn
                && !(ev.has_self_wait && recent_wait_race)
            {
                let first_at = *self.first_meaningful_at.get_or_insert(now);
                if now.saturating_duration_since(first_at) >= self.card_post_delay {
                    self.post_or_patch_now(api, registry, now);
                }
            }
            if ev.turn_finished {
                if ev.explicit_silent_finish {
                    if self.active_card.is_some() {
                        if self.suppress_new_cards_this_turn {
                            self.delete_active(api, registry, now);
                            super::cockpit::clear_stale_failure_for_channel(self.channel.get());
                        } else {
                            merge_outcomes(&mut self.silent_outcome, &mut peer_outcomes_consumed);
                            self.finish_silent_active(api, registry, now);
                        }
                    } else {
                        self.trace = None;
                        self.first_meaningful_at = None;
                        self.silent_outcome = SilentFinishOutcome::HandledSilently;
                        self.reset_wait_state();
                        super::cockpit::clear_stale_failure_for_channel(self.channel.get());
                    }
                } else if !self.pending_subagents.is_empty() || self.pending_background_task {
                    let wait_label = format_waiting_label(
                        crate::i18n::process_locale(),
                        &self.pending_subagents,
                        self.pending_background_task,
                        self.pending_background_label.as_deref(),
                    );
                    let trace = self.ensure_trace(now);
                    trace.apply(
                        LiveEvent::EphemeralStatus {
                            text: Some(wait_label),
                        },
                        now,
                    );
                    self.task_state = ObserverTaskState::Waiting { since: now };
                    self.last_activity_at = now;
                    force_patch_wait = true;
                } else if self.active_card.is_some() {
                    if self.suppress_new_cards_this_turn {
                        self.delete_active(api, registry, now);
                        super::cockpit::clear_stale_failure_for_channel(self.channel.get());
                    } else {
                        merge_outcomes(&mut self.silent_outcome, &mut peer_outcomes_consumed);
                        self.finish_silent_active(api, registry, now);
                    }
                } else {
                    self.trace = None;
                    self.first_meaningful_at = None;
                    self.silent_outcome = SilentFinishOutcome::HandledSilently;
                    self.reset_wait_state();
                    super::cockpit::clear_stale_failure_for_channel(self.channel.get());
                }
            }
        }

        if !explicit_active && self.last_origin == TurnOrigin::SystemMessage {
            merge_outcomes(&mut self.silent_outcome, &mut peer_outcomes_consumed);
        }

        if let ObserverTaskState::Waiting { since } = self.task_state
            && !explicit_active
            && now.saturating_duration_since(since.max(self.last_activity_at))
                >= self.stale_wait_timeout
        {
            self.collapse_stale(api, registry, true, now);
            return;
        }

        if matches!(self.task_state, ObserverTaskState::Active)
            && self.active_card.is_some()
            && !explicit_active
            && now.saturating_duration_since(self.last_activity_at) >= self.stale_active_timeout
        {
            self.collapse_stale(api, registry, false, now);
            return;
        }

        let transient_backoff = if self.consecutive_patch_failures > 0 {
            let default =
                crate::desktop_pull::transient_patch_backoff(self.consecutive_patch_failures);
            #[cfg(test)]
            let eff = self.transient_backoff_override.unwrap_or(default);
            #[cfg(not(test))]
            let eff = default;
            Some(eff)
        } else {
            None
        };

        if force_patch_wait
            && !explicit_active
            && transient_backoff.is_none_or(|b| now.duration_since(self.last_patch) >= b)
        {
            self.post_or_patch_now(api, registry, now);
            return;
        }

        if !explicit_active
            && self.active_card.is_none()
            && !self.suppress_new_cards_this_turn
            && let Some(first_at) = self.first_meaningful_at
            && now.saturating_duration_since(first_at) >= self.card_post_delay
            && self
                .trace
                .as_ref()
                .is_some_and(LiveTraceCard::has_meaningful_activity)
        {
            self.post_or_patch_now(api, registry, now);
            return;
        }

        let patch_interval = if let Some(b) = transient_backoff {
            b
        } else if self.trace.as_ref().is_some_and(LiveTraceCard::is_dirty) {
            PROGRESS_PATCH_INTERVAL
        } else {
            IDLE_HEARTBEAT_PATCH_INTERVAL
        };
        if !explicit_active
            && self.active_card.is_some()
            && now.duration_since(self.last_patch) >= patch_interval
        {
            self.post_or_patch_now(api, registry, now);
        }
    }
}

/// Spawn one 1s `stat()` passive observer thread per live `desktop_pull` bot
/// that configures `transcript_path` (or `mirror_desktop_turns: true`), plus
/// one shared supervisor thread for active `desktop_actor` Clone Threads with
/// `mirror_desktop_turns: true`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_passive_observers(
    daemon: &Arc<ValidatedDaemon>,
    clones: &Arc<CloneRegistry>,
    overrides: Arc<super::overrides::RuntimeOverridesStore>,
    clients: &BTreeMap<String, Arc<DiscordPreview>>,
    hub: Option<Arc<DesktopHub>>,
    registry: Arc<ActiveTraceRegistry>,
    mirror_cursors: Arc<super::desktop_mirror::MirrorCursorStore>,
    mut adopted: BTreeMap<String, ActiveTraceEntry>,
    stopping: Arc<AtomicBool>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    let actor_resolver = build_actor_display_resolver(daemon, clones);
    let mut mirrored_solo_keys: BTreeSet<(u64, PathBuf)> = BTreeSet::new();
    for route in &daemon.routes {
        if !route.spec.mode.is_live()
            || !matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
        {
            continue;
        }
        let DaemonRuntimeSpec::DesktopPull {
            conversation,
            transcript_path,
            workspace_root,
            mirror_desktop_turns,
            mirror_scope,
            delivery,
            desktop_reply_mode,
            desktop_model,
            ..
        } = &route.spec.runtime
        else {
            continue;
        };
        let route_desktop_model = desktop_model.clone();
        let mirror_scope = *mirror_scope;
        let mirror_enabled = *mirror_desktop_turns;
        let route_default_delivery = *delivery;
        let route_default_reply_mode = *desktop_reply_mode;
        let lane_key = route.spec.lane_key.clone();
        let initial_ov = overrides.get(&lane_key);
        let eff_tp =
            super::overrides::effective_route_desktop_transcript_path(route, initial_ov.as_ref());
        let is_restricted = crate::collab::is_restricted_shared_domain(&route.spec.trust_domain);
        let resolved_tp = eff_tp.or_else(|| {
            if !is_restricted {
                crate::platform::paths::user_home_dir().and_then(|h| {
                    super::context_tokens::agy_desktop_transcript_path(&h, conversation)
                })
            } else {
                None
            }
        });
        let Some(initial_path) = resolved_tp else {
            continue;
        };
        let bot_key = route.bot.actor_key.clone();
        let Some(api) = clients.get(&bot_key).cloned() else {
            continue;
        };
        let ch = route.spec.channel;
        let ws = workspace_root.clone();
        let reg = Arc::clone(&registry);
        let hub_bg = hub.clone();
        let stop = Arc::clone(&stopping);
        let adopted_entry = adopted.remove(&bot_key);
        let enable_mirror = mirror_enabled && !is_restricted;
        let can_attach_bridge = !is_restricted;
        let owner_id = Some(daemon.config.owner.get());
        let daemon_bg = Arc::clone(daemon);
        if enable_mirror {
            mirrored_solo_keys.insert((ch.get(), initial_path.clone()));
        }
        let cursors_bg = Arc::clone(&mirror_cursors);
        let locale = daemon.default_locale;
        let max_inline_chars = daemon.config.delivery.max_inline_chars;
        let render_diagrams = daemon.config.delivery.render_diagrams;
        let has_explicit_tp = transcript_path.is_some()
            || initial_ov
                .as_ref()
                .is_some_and(|o| o.desktop_conversation.is_some());
        let parser: Arc<dyn TranscriptParser> = Arc::new(AgyTranscriptParser);
        let resolver_bg = Arc::clone(&actor_resolver);
        let route_bg = route.clone();
        let overrides_bg = Arc::clone(&overrides);

        if has_explicit_tp && let Some(ref h) = hub_bg {
            h.register_passive_observed_actor(&bot_key);
        }

        let init_fold = hub_bg
            .as_deref()
            .map(|h| h.passive_fold_state(&bot_key).0)
            .unwrap_or(0);
        let init_reply_gen = hub_bg
            .as_deref()
            .map(|h| h.channel_reply_gen(ch.get()))
            .unwrap_or(0);
        let init_auto_reply = can_attach_bridge
            && daemon_bg.effective_route_delivery(&lane_key, &bot_key, route_default_delivery)
                == crate::daemon_config::DesktopDeliveryMode::Push
            && daemon_bg.effective_route_reply_mode(&lane_key, route_default_reply_mode)
                == crate::daemon_config::DesktopReplyMode::Auto;
        let init_route_mode = daemon_bg.effective_route_model_badge(&lane_key);
        let init_route_expected = daemon_bg
            .effective_route_desktop_model(&lane_key, desktop_model.as_deref())
            .or_else(|| initial_ov.as_ref().and_then(|o| o.model.clone()));
        let init_route_expected_lbl = init_route_expected
            .as_deref()
            .and_then(|m| super::model_badge::format_agy_badge_model(m, None));
        let mut init_mirror = can_attach_bridge.then(|| {
            let mut m = super::desktop_mirror::DesktopMirrorState::new(
                format!("route:{bot_key}"),
                ch,
                initial_path.clone(),
                ws.clone(),
                &cursors_bg,
                init_reply_gen,
            )
            .with_scope(mirror_scope)
            .with_max_inline_chars(max_inline_chars)
            .with_render_diagrams(render_diagrams)
            .with_auto_reply_context(Some(bot_key.clone()), None, owner_id)
            .with_mirror_enabled(enable_mirror)
            .with_auto_reply_enabled(init_auto_reply)
            .with_badge_scope_key(format!("route:{lane_key}"))
            .with_image_guard(
                super::image_guard::global_store()
                    .unwrap_or_else(|| Arc::new(super::image_guard::ImageGuardStore::in_memory())),
                daemon_bg.hot_media().image_guard,
            );
            m.set_model_badge_config(init_route_mode, init_route_expected_lbl);
            m
        });
        let mut resume_offset: Option<u64> = None;
        let mut route_adopted_entry: Option<ActiveTraceEntry> = None;
        if init_auto_reply && let (Some(m), Some(h)) = (init_mirror.as_mut(), hub_bg.as_deref()) {
            match m.recover_in_flight_auto_reply_on_startup(
                &api,
                &cursors_bg,
                init_reply_gen,
                locale,
                Instant::now(),
                h,
                None,
            ) {
                super::desktop_mirror::StartupAutoReplyRecovery::ResumedActive {
                    item,
                    mut seed,
                    scan_end_offset,
                } => {
                    let prev_entry = adopted_entry;
                    if let Some(ref entry) = prev_entry {
                        if entry.started_epoch > 0 {
                            seed.started_epoch = entry.started_epoch;
                        }
                        if entry.header_note.is_some() {
                            seed.header_note = entry.header_note.clone();
                        }
                    }
                    let resumed = h.resume_in_flight_trace(
                        &item,
                        Arc::clone(&api),
                        ws.clone(),
                        Some(initial_path.clone()),
                        prev_entry.as_ref().and_then(|e| Id::new(e.card_msg_id)),
                        seed,
                        Some(scan_end_offset),
                    );
                    if !resumed && let Some(old) = prev_entry {
                        collapse_and_unregister_desktop(daemon, clients, &registry, &old);
                    }
                    resume_offset = Some(scan_end_offset);
                }
                super::desktop_mirror::StartupAutoReplyRecovery::DeliveredMissed {
                    scan_end_offset,
                    ..
                }
                | super::desktop_mirror::StartupAutoReplyRecovery::SettledWithoutSend {
                    scan_end_offset,
                    ..
                } => {
                    if let Some(old) = adopted_entry {
                        collapse_and_unregister_desktop(daemon, clients, &registry, &old);
                    }
                    resume_offset = Some(scan_end_offset);
                }
                super::desktop_mirror::StartupAutoReplyRecovery::None => {
                    route_adopted_entry = adopted_entry;
                }
            }
        } else if !init_auto_reply
            && let Some(h) = hub_bg.as_deref()
            && let Some(item) = h.in_flight(&bot_key).filter(|i| !i.one_way_wakeup)
            && adopted_entry.is_some()
        {
            let snap = scan_initial_transcript_tail(&initial_path, parser.as_ref());
            let file_age_secs = fs::metadata(&initial_path)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .map_or(u64::MAX, |d| d.as_secs());
            if !snap.last_turn_finished && file_age_secs <= ADOPTED_FRESH_MAX_AGE_SECS {
                let prev_entry = adopted_entry.expect("checked is_some");
                let seed = crate::desktop_pull::InitialTraceSeed {
                    started_epoch: if prev_entry.started_epoch > 0 {
                        prev_entry.started_epoch
                    } else {
                        item.received_epoch
                    },
                    header_note: prev_entry.header_note.clone(),
                    model: snap.last_model,
                    focus: snap.current_focus,
                    steps: snap.current_steps,
                    recent_tool_calls: snap.recent_tool_calls,
                    current_turn_step_count: snap.current_turn_step_count,
                };
                let resumed = h.resume_in_flight_trace(
                    &item,
                    Arc::clone(&api),
                    ws.clone(),
                    Some(initial_path.clone()),
                    Id::new(prev_entry.card_msg_id),
                    seed,
                    Some(snap.file_len),
                );
                if !resumed {
                    collapse_and_unregister_desktop(daemon, clients, &registry, &prev_entry);
                }
                resume_offset = Some(snap.file_len);
            } else {
                route_adopted_entry = adopted_entry;
            }
        } else {
            route_adopted_entry = adopted_entry;
        }

        if let Ok(handle) = thread::Builder::new()
            .name(format!("passive-obs-{bot_key}"))
            .spawn(move || {
                let mut current_path = initial_path;
                let mut state = has_explicit_tp.then(|| {
                    PassiveObserverState::new(
                        bot_key.clone(),
                        ch,
                        ws.clone(),
                        current_path.clone(),
                        Arc::clone(&parser),
                        route_adopted_entry,
                        &api,
                        &reg,
                        init_fold,
                        Instant::now(),
                    )
                    .with_initial_reply_gen(init_reply_gen)
                    .with_actor_resolver(Arc::clone(&resolver_bg))
                });
                if let (Some(obs), Some(off)) = (state.as_mut(), resume_offset) {
                    obs.sync_tail_offset(off);
                }
                let mut mirror = init_mirror;
                let init_offset = resume_offset
                    .or_else(|| state.as_ref().map(PassiveObserverState::tail_offset))
                    .or_else(|| mirror.as_ref().map(|m| m.tail_offset()))
                    .unwrap_or_else(|| fs::metadata(&current_path).map(|m| m.len()).unwrap_or(0));
                if let Some(ref mut m) = mirror {
                    m.sync_tail_offset(init_offset);
                }
                let mut shared_reader = crate::desktop_pull::IncrementalTranscriptReader::new(
                    current_path.clone(),
                    init_offset,
                );
                while !stop.load(Ordering::Acquire) {
                    thread::sleep(OBSERVER_STAT_INTERVAL);
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    let explicit_active = hub_bg.as_deref().is_some_and(|h| {
                        h.has_active_trace(&bot_key) || h.in_flight(&bot_key).is_some()
                    });
                    let fold_state = hub_bg
                        .as_deref()
                        .map(|h| h.passive_fold_state(&bot_key))
                        .unwrap_or((0, true));
                    let reply_gen = hub_bg
                        .as_deref()
                        .map(|h| h.channel_reply_gen(ch.get()))
                        .unwrap_or(0);
                    let passive_prog = hub_bg.as_deref().and_then(|h| h.passive_progress(&bot_key));
                    let ov_now = overrides_bg.get(&lane_key);
                    if let Some(desired_path) =
                        super::overrides::effective_route_desktop_transcript_path(
                            &route_bg,
                            ov_now.as_ref(),
                        )
                        && desired_path != current_path
                    {
                        if let Some(ref mut obs) = state {
                            obs.delete_active(&api, &reg, Instant::now());
                        }
                        current_path = desired_path;
                        cursors_bg.reset(&format!("route:{bot_key}"));
                        state = Some(
                            PassiveObserverState::new(
                                bot_key.clone(),
                                ch,
                                ws.clone(),
                                current_path.clone(),
                                Arc::clone(&parser),
                                None,
                                &api,
                                &reg,
                                fold_state.0,
                                Instant::now(),
                            )
                            .with_initial_reply_gen(reply_gen)
                            .with_actor_resolver(Arc::clone(&resolver_bg)),
                        );
                        if can_attach_bridge {
                            let auto_reply_now = daemon_bg.effective_route_delivery(
                                &lane_key,
                                &bot_key,
                                route_default_delivery,
                            )
                                == crate::daemon_config::DesktopDeliveryMode::Push
                                && daemon_bg.effective_route_reply_mode(
                                    &lane_key,
                                    route_default_reply_mode,
                                ) == crate::daemon_config::DesktopReplyMode::Auto;
                            let mut new_m = super::desktop_mirror::DesktopMirrorState::new(
                                format!("route:{bot_key}"),
                                ch,
                                current_path.clone(),
                                ws.clone(),
                                &cursors_bg,
                                reply_gen,
                            )
                            .with_scope(mirror_scope)
                            .with_max_inline_chars(max_inline_chars)
                            .with_render_diagrams(render_diagrams)
                            .with_auto_reply_context(Some(bot_key.clone()), None, owner_id)
                            .with_mirror_enabled(enable_mirror)
                            .with_auto_reply_enabled(auto_reply_now)
                            .with_badge_scope_key(format!("route:{lane_key}"));
                            let exp_lbl = ov_now
                                .as_ref()
                                .and_then(|o| o.model.clone())
                                .filter(|m| crate::neon::is_valid_desktop_model(m))
                                .or_else(|| {
                                    daemon_bg.effective_route_desktop_model(
                                        &lane_key,
                                        route_desktop_model.as_deref(),
                                    )
                                })
                                .and_then(|m| super::model_badge::format_agy_badge_model(&m, None));
                            new_m.set_model_badge_config(
                                daemon_bg.effective_route_model_badge(&lane_key),
                                exp_lbl,
                            );
                            if let Some(ig) = super::image_guard::global_store() {
                                new_m =
                                    new_m.with_image_guard(ig, daemon_bg.hot_media().image_guard);
                            }
                            mirror = Some(new_m);
                        }
                        let new_offset = state
                            .as_ref()
                            .map(PassiveObserverState::tail_offset)
                            .or_else(|| mirror.as_ref().map(|m| m.tail_offset()))
                            .unwrap_or_else(|| {
                                fs::metadata(&current_path).map(|m| m.len()).unwrap_or(0)
                            });
                        if let Some(ref mut m) = mirror {
                            m.sync_tail_offset(new_offset);
                        }
                        shared_reader = crate::desktop_pull::IncrementalTranscriptReader::new(
                            current_path.clone(),
                            new_offset,
                        );
                    }
                    let auto_reply_now = mirror.is_some()
                        && daemon_bg.effective_route_delivery(
                            &lane_key,
                            &bot_key,
                            route_default_delivery,
                        ) == crate::daemon_config::DesktopDeliveryMode::Push
                        && daemon_bg
                            .effective_route_reply_mode(&lane_key, route_default_reply_mode)
                            == crate::daemon_config::DesktopReplyMode::Auto;
                    let run_mirror = mirror.is_some() && (enable_mirror || auto_reply_now);
                    let shared_batch =
                        (state.is_some() || run_mirror).then(|| shared_reader.poll());
                    if let (Some(obs), Some(batch)) = (state.as_mut(), shared_batch.as_ref()) {
                        let peer_outcomes = hub_bg
                            .as_deref()
                            .map(|h| h.take_passive_peer_outcomes(&bot_key))
                            .unwrap_or_default();
                        obs.set_sidecar_running(
                            hub_bg
                                .as_deref()
                                .is_some_and(|h| h.is_actor_running_authoritative(&bot_key)),
                        );
                        obs.tick_with_pre_read_batch(
                            &api,
                            &reg,
                            explicit_active,
                            fold_state,
                            reply_gen,
                            passive_prog,
                            &peer_outcomes,
                            batch,
                            Instant::now(),
                        );
                    }
                    if let Some(ref mut m) = mirror {
                        let exp_lbl = ov_now
                            .as_ref()
                            .and_then(|o| o.model.clone())
                            .filter(|m| crate::neon::is_valid_desktop_model(m))
                            .or_else(|| {
                                daemon_bg.effective_route_desktop_model(
                                    &lane_key,
                                    route_desktop_model.as_deref(),
                                )
                            })
                            .and_then(|m| super::model_badge::format_agy_badge_model(&m, None));
                        m.set_model_badge_config(
                            daemon_bg.effective_route_model_badge(&lane_key),
                            exp_lbl,
                        );
                        m.set_image_guard_config(daemon_bg.hot_media().image_guard);
                        m.set_mirror_enabled(enable_mirror);
                        m.set_auto_reply_enabled(auto_reply_now);
                        if let Some(batch) = shared_batch.as_ref() {
                            if run_mirror {
                                m.tick_at_with_pre_read_batch(
                                    &api,
                                    &cursors_bg,
                                    reply_gen,
                                    locale,
                                    Instant::now(),
                                    hub_bg.as_deref(),
                                    None,
                                    batch,
                                );
                            } else {
                                m.sync_tail_offset(batch.offset);
                            }
                        }
                    }
                }
            })
        {
            handles.push(handle);
        }
    }
    let mut initial_clone_mirrors: BTreeMap<String, super::desktop_mirror::DesktopMirrorState> =
        BTreeMap::new();
    {
        let locale = daemon.default_locale;
        let max_inline_chars = daemon.config.delivery.max_inline_chars;
        let render_diagrams = daemon.config.delivery.render_diagrams;
        let owner_id = Some(daemon.config.owner.get());
        for rec in clones.list(None, false) {
            if rec.status != super::clone::CloneStatus::Active
                || crate::collab::is_restricted_shared_domain(&rec.trust_domain)
            {
                continue;
            }
            let eff_auto_reply = super::clone::effective_clone_desktop_delivery(daemon, &rec)
                == crate::daemon_config::DesktopDeliveryMode::Push
                && super::clone::effective_clone_desktop_reply_mode(daemon, &rec)
                    == crate::daemon_config::DesktopReplyMode::Auto;
            if !rec.mirror_desktop_turns && !eff_auto_reply {
                continue;
            }
            let Some(ref actor_key) = rec.desktop_actor else {
                continue;
            };
            let Some(thread_id) = Id::new(rec.thread_id) else {
                continue;
            };
            let Some(api) = clients.get(&rec.owner_bot) else {
                continue;
            };
            let Some((_, tp_opt, ws_opt)) = super::clone::resolve_clone_desktop_meta_with_overrides(
                daemon,
                Some(&overrides),
                &rec,
            ) else {
                continue;
            };
            let Some(tp) = tp_opt else {
                continue;
            };
            if mirrored_solo_keys.contains(&(thread_id.get(), tp.clone())) {
                continue;
            }
            let reply_gen = hub
                .as_deref()
                .map(|h| h.channel_reply_gen(thread_id.get()))
                .unwrap_or(0);
            let ws_dir = ws_opt.or_else(|| Some(rec.cwd.clone()));
            let mut m = super::desktop_mirror::DesktopMirrorState::new(
                format!("clone:{}", rec.clone_id),
                thread_id,
                tp.clone(),
                ws_dir.clone(),
                &mirror_cursors,
                reply_gen,
            )
            .with_scope(rec.mirror_scope)
            .with_max_inline_chars(max_inline_chars)
            .with_render_diagrams(render_diagrams)
            .with_auto_reply_context(
                Some(actor_key.clone()),
                Some(rec.clone_id.clone()),
                owner_id,
            )
            .with_mirror_enabled(rec.mirror_desktop_turns)
            .with_auto_reply_enabled(eff_auto_reply)
            .with_badge_scope_key(format!("clone:{}", rec.clone_id));
            let clone_exp_lbl = overrides
                .get(&rec.clone_id)
                .and_then(|o| o.model)
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                .or_else(|| {
                    rec.model
                        .clone()
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                })
                .or_else(|| {
                    daemon
                        .hot_local_peer(actor_key)
                        .and_then(|lp| lp.desktop_model)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                })
                .and_then(|m| super::model_badge::format_agy_badge_model(&m, None));
            m.set_model_badge_config(
                daemon.effective_clone_model_badge(&rec.owner_bot),
                clone_exp_lbl,
            );
            if let Some(ig) = super::image_guard::global_store() {
                m = m.with_image_guard(ig, daemon.hot_media().image_guard);
            }
            if eff_auto_reply && let Some(h) = hub.as_deref() {
                match m.recover_in_flight_auto_reply_on_startup(
                    api,
                    &mirror_cursors,
                    reply_gen,
                    locale,
                    Instant::now(),
                    h,
                    Some(clones.as_ref()),
                ) {
                    super::desktop_mirror::StartupAutoReplyRecovery::ResumedActive {
                        item,
                        mut seed,
                        scan_end_offset,
                    } => {
                        let prev_entry = adopted.remove(actor_key);
                        if let Some(ref entry) = prev_entry {
                            if entry.started_epoch > 0 {
                                seed.started_epoch = entry.started_epoch;
                            }
                            if entry.header_note.is_some() {
                                seed.header_note = entry.header_note.clone();
                            }
                        }
                        let resumed = h.resume_in_flight_trace(
                            &item,
                            Arc::clone(api),
                            ws_dir,
                            Some(tp),
                            prev_entry.as_ref().and_then(|e| Id::new(e.card_msg_id)),
                            seed,
                            Some(scan_end_offset),
                        );
                        if !resumed && let Some(old) = prev_entry {
                            collapse_and_unregister_desktop(daemon, clients, &registry, &old);
                        }
                    }
                    super::desktop_mirror::StartupAutoReplyRecovery::DeliveredMissed { .. }
                    | super::desktop_mirror::StartupAutoReplyRecovery::SettledWithoutSend {
                        ..
                    } => {
                        if let Some(old) = adopted.remove(actor_key) {
                            collapse_and_unregister_desktop(daemon, clients, &registry, &old);
                        }
                    }
                    super::desktop_mirror::StartupAutoReplyRecovery::None => {}
                }
            }
            initial_clone_mirrors.insert(rec.clone_id.clone(), m);
        }
    }
    for (_, leftover) in adopted {
        collapse_and_unregister_desktop(daemon, clients, &registry, &leftover);
    }

    // Shared 1s supervisor thread for active `desktop_actor` Clone Threads with `mirror_desktop_turns: true`.
    let daemon_sup = Arc::clone(daemon);
    let clones_sup = Arc::clone(clones);
    let overrides_sup = Arc::clone(&overrides);
    let clients_sup = clients.clone();
    let hub_sup = hub;
    let cursors_sup = mirror_cursors;
    let stop_sup = stopping;
    if let Ok(handle) = thread::Builder::new()
        .name("clone-desktop-mirror".to_owned())
        .spawn(move || {
            let mut active_mirrors: BTreeMap<String, super::desktop_mirror::DesktopMirrorState> =
                initial_clone_mirrors;
            let locale = daemon_sup.default_locale;
            let max_inline_chars = daemon_sup.config.delivery.max_inline_chars;
            let render_diagrams = daemon_sup.config.delivery.render_diagrams;
            let owner_id = Some(daemon_sup.config.owner.get());
            while !stop_sup.load(Ordering::Acquire) {
                thread::sleep(OBSERVER_STAT_INTERVAL);
                if stop_sup.load(Ordering::Acquire) {
                    break;
                }
                let mut live_ids = BTreeSet::new();
                for rec in clones_sup.list(None, false) {
                    if rec.status != super::clone::CloneStatus::Active
                        || crate::collab::is_restricted_shared_domain(&rec.trust_domain)
                    {
                        continue;
                    }
                    let eff_auto_reply =
                        super::clone::effective_clone_desktop_delivery(&daemon_sup, &rec)
                            == crate::daemon_config::DesktopDeliveryMode::Push
                            && super::clone::effective_clone_desktop_reply_mode(&daemon_sup, &rec)
                                == crate::daemon_config::DesktopReplyMode::Auto;
                    if !rec.mirror_desktop_turns && !eff_auto_reply {
                        continue;
                    }
                    let Some(ref actor_key) = rec.desktop_actor else {
                        continue;
                    };
                    let Some(thread_id) = Id::new(rec.thread_id) else {
                        continue;
                    };
                    let Some(api) = clients_sup.get(&rec.owner_bot) else {
                        continue;
                    };
                    let Some((_, tp_opt, ws_opt)) =
                        super::clone::resolve_clone_desktop_meta_with_overrides(
                            &daemon_sup,
                            Some(&overrides_sup),
                            &rec,
                        )
                    else {
                        continue;
                    };
                    let Some(tp) = tp_opt else {
                        continue;
                    };
                    if mirrored_solo_keys.contains(&(thread_id.get(), tp.clone())) {
                        continue;
                    }
                    live_ids.insert(rec.clone_id.clone());
                    let reply_gen = hub_sup
                        .as_deref()
                        .map(|h| h.channel_reply_gen(thread_id.get()))
                        .unwrap_or(0);
                    let clone_exp_lbl = overrides_sup
                        .get(&rec.clone_id)
                        .and_then(|o| o.model)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .or_else(|| {
                            rec.model
                                .clone()
                                .filter(|m| crate::neon::is_valid_desktop_model(m))
                        })
                        .or_else(|| {
                            daemon_sup
                                .hot_local_peer(actor_key)
                                .and_then(|lp| lp.desktop_model)
                                .filter(|m| crate::neon::is_valid_desktop_model(m))
                        })
                        .and_then(|m| super::model_badge::format_agy_badge_model(&m, None));
                    let clone_badge_mode = daemon_sup.effective_clone_model_badge(&rec.owner_bot);
                    let entry = active_mirrors
                        .entry(rec.clone_id.clone())
                        .or_insert_with(|| {
                            super::desktop_mirror::DesktopMirrorState::new(
                                format!("clone:{}", rec.clone_id),
                                thread_id,
                                tp.clone(),
                                ws_opt.clone().or_else(|| Some(rec.cwd.clone())),
                                &cursors_sup,
                                reply_gen,
                            )
                            .with_scope(rec.mirror_scope)
                            .with_max_inline_chars(max_inline_chars)
                            .with_render_diagrams(render_diagrams)
                            .with_auto_reply_context(
                                Some(actor_key.clone()),
                                Some(rec.clone_id.clone()),
                                owner_id,
                            )
                            .with_mirror_enabled(rec.mirror_desktop_turns)
                            .with_auto_reply_enabled(eff_auto_reply)
                            .with_badge_scope_key(format!("clone:{}", rec.clone_id))
                        });
                    if entry.channel() != thread_id || entry.transcript_path() != tp.as_path() {
                        if entry.transcript_path() != tp.as_path() {
                            cursors_sup.reset(&format!("clone:{}", rec.clone_id));
                        }
                        *entry = super::desktop_mirror::DesktopMirrorState::new(
                            format!("clone:{}", rec.clone_id),
                            thread_id,
                            tp,
                            ws_opt.or_else(|| Some(rec.cwd.clone())),
                            &cursors_sup,
                            reply_gen,
                        )
                        .with_scope(rec.mirror_scope)
                        .with_max_inline_chars(max_inline_chars)
                        .with_render_diagrams(render_diagrams)
                        .with_auto_reply_context(
                            Some(actor_key.clone()),
                            Some(rec.clone_id.clone()),
                            owner_id,
                        )
                        .with_mirror_enabled(rec.mirror_desktop_turns)
                        .with_auto_reply_enabled(eff_auto_reply)
                        .with_badge_scope_key(format!("clone:{}", rec.clone_id))
                        .with_image_guard(
                            super::image_guard::global_store().unwrap_or_else(|| {
                                Arc::new(super::image_guard::ImageGuardStore::in_memory())
                            }),
                            daemon_sup.hot_media().image_guard,
                        );
                    } else {
                        if entry.scope() != rec.mirror_scope {
                            entry.set_scope(rec.mirror_scope);
                        }
                        entry.set_mirror_enabled(rec.mirror_desktop_turns);
                        entry.set_auto_reply_enabled(eff_auto_reply);
                    }
                    entry.set_model_badge_config(clone_badge_mode, clone_exp_lbl);
                    entry.set_image_guard_config(daemon_sup.hot_media().image_guard);
                    entry.tick_with_context(
                        api,
                        &cursors_sup,
                        reply_gen,
                        locale,
                        hub_sup.as_deref(),
                        Some(&clones_sup),
                    );
                }
                active_mirrors.retain(|cid, _| live_ids.contains(cid));
            }
        })
    {
        handles.push(handle);
    }
    handles
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::preview::PreviewHttp;
    use serde_json::json;
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };

    struct MockDiscord(Arc<Mutex<Vec<(String, String, Value)>>>);
    impl Middleware for MockDiscord {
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
                    .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
            }
            let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
            self.0
                .lock()
                .unwrap()
                .push((method.clone(), path.clone(), payload));
            if method == "DELETE" {
                return Ok(Response::builder()
                    .status(204)
                    .body(Body::builder().data(Vec::new()))?);
            }
            let ch_id = path
                .strip_prefix("/api/v10/channels/")
                .and_then(|rest| rest.split('/').next())
                .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
                .unwrap_or("100");
            let body = format!(r#"{{"id":"5001","channel_id":"{ch_id}"}}"#).into_bytes();
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(body))?)
        }
    }

    fn v2_container(payload: &Value) -> &Value {
        payload["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == 17)
            .expect("expected Components V2 container")
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-obs-{tag}-{}-{}",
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

    fn mock_api(log: Arc<Mutex<Vec<(String, String, Value)>>>) -> Arc<DiscordPreview> {
        Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(MockDiscord(log)),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        )
    }

    fn append_line(path: &Path, line: &str) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{line}").unwrap();
    }

    #[test]
    fn privacy_gate_stays_silent_on_user_input_and_tracks_system_message() {
        let dir = temp_dir("privacy");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);

        // USER_INPUT turn -> strictly silent even with real tool calls.
        append_line(&tp, r#"{"type":"USER_INPUT","content":"private question"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/secret/file.md\""}}]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(1));
        assert!(calls.lock().unwrap().is_empty());
        assert!(reg.list().is_empty());

        // SYSTEM_MESSAGE turn -> posts Components V2 trace card and registers in active-traces.json.
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>cron</SYSTEM_MESSAGE>"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"update_steps","args":{"steps":"[{\"status\":\"in_progress\",\"title\":\"Run check\"}]"}},{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(2));
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].0, "POST");
            assert_eq!(
                recorded[0].2["flags"],
                crate::components_v2::FLAGS_V2_SILENT
            );
            assert!(recorded[0].2.get("content").is_none());
            assert!(recorded[0].2.get("embeds").is_none());
            assert_eq!(recorded[0].2["components"][0]["type"], 10);
            assert_eq!(v2_container(&recorded[0].2)["accent_color"], 0x3498DB);
        }
        assert_eq!(reg.list().len(), 1);
        assert_eq!(reg.list()[0].card_msg_id, 5001);
        assert!(reg.list()[0].is_v2);

        // Yielding to explicit session deletes the silent passive V2 card.
        obs.tick(&api, &reg, true, 0, t0 + Duration::from_secs(3));
        assert!(reg.list().is_empty());
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[1].0, "DELETE");
        assert!(recorded[1].1.ends_with("/5001"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn system_message_turn_finishes_and_collapses_on_empty_tool_calls() {
        let dir = temp_dir("finish");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);

        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"timer"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"ls"}}]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(1));
        assert_eq!(obs.active_card.map(Id::get), Some(5001));

        // Final PLANNER_RESPONSE with empty tool_calls deletes the silent passive card (Plan A).
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(2));
        assert!(obs.active_card.is_none());
        assert!(reg.list().is_empty());
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.last().unwrap().0, "DELETE");
        assert!(recorded.last().unwrap().1.ends_with("/5001"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconcile_cleans_headless_clone_orphans_and_adopts_desktop_card() {
        let dir = temp_dir("reconcile");
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        reg.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 2001,
            actor_key: "batonbird-solo".to_owned(),
            runtime_kind: TraceRuntimeKind::Headless,
            started_epoch: now_epoch_secs(),
            is_v2: false,
            header_note: Some("-# 📨 Build sync".to_owned()),
        });
        reg.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 2002,
            actor_key: "lead-main".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: now_epoch_secs(),
            is_v2: true,
            header_note: None,
        });

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead-main", "bot": 40, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "batonbird", "bot": 2, "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [
                {
                    "lane_key": "lead-main-solo",
                    "channel": 100,
                    "bot_actor": "lead-main",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-lead-main"), "conversation": "11111111-2222-3333-4444-555555555555", "transcript_path": dir.join("desktop-transcript.jsonl")}
                },
                {
                    "lane_key": "batonbird-solo",
                    "channel": 200,
                    "bot_actor": "batonbird",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "agy", "cwd": dir, "executable": crate::platform::paths::test_dummy_executable(), "conversation": "22222222-2222-3333-4444-555555555555", "profile": 7, "worker": 6, "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]}
                }
            ]
        });
        let daemon = crate::daemon_config::ValidatedDaemon::compile(
            crate::daemon_config::DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
                .unwrap(),
        )
        .unwrap();
        let clones = CloneRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut clients = BTreeMap::new();
        clients.insert("lead-main".to_owned(), Arc::clone(&api));
        clients.insert("batonbird".to_owned(), Arc::clone(&api));

        let adopted = reconcile_startup_traces(&daemon, &clones, &clients, &reg);
        assert!(adopted.contains_key("lead-main"));
        assert_eq!(adopted["lead-main"].card_msg_id, 2002);
        // Headless orphan collapsed immediately with preserved context.
        {
            let recorded = calls.lock().unwrap();
            let expected = crate::live_trace::format_notice_with_context(
                crate::i18n::restart_orphan_notice(crate::i18n::process_locale()),
                Some("-# 📨 Build sync"),
            );
            assert!(recorded.iter().any(|(m, p, b)| {
                m == "PATCH"
                    && p.ends_with("/2001")
                    && b["content"].as_str() == Some(expected.as_str())
                    && b["embeds"] == json!([])
            }));
        }
        assert_eq!(reg.list().len(), 1);
        assert_eq!(reg.list()[0].card_msg_id, 2002);

        // Adopt in-flight Desktop card and verify silent completion deletes the exact same card ID.
        let tp = dir.join("desktop-transcript.jsonl");
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer_bus"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/x.rs\""}}]}"#,
        );
        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            Some(adopted["lead-main"].clone()),
            &api,
            &reg,
            0,
            Instant::now(),
        );
        assert_eq!(obs.active_card.map(Id::get), Some(2002));
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(
            &api,
            &reg,
            false,
            0,
            Instant::now() + Duration::from_secs(1),
        );
        assert!(obs.active_card.is_none());
        assert!(reg.list().is_empty());
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "DELETE" && p.ends_with("/2002"))
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_observer_surfaces_retry_only_on_system_message_turns() {
        let dir = temp_dir("retry-privacy");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);

        // USER turn + ERROR_MESSAGE must remain completely silent.
        append_line(&tp, r#"{"type":"USER_INPUT","content":"hi"}"#);
        append_line(
            &tp,
            r#"{"type":"ERROR_MESSAGE","error":"API error (attempt 1): stream idle timeout (5m0s)"}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(1));
        assert!(obs.active_card.is_none());
        assert!(calls.lock().unwrap().is_empty());

        // SYSTEM_MESSAGE turn with isolated ERROR_MESSAGE alone does not open unsolicited card.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"timer"}"#);
        append_line(
            &tp,
            r#"{"type":"ERROR_MESSAGE","error":"API error (attempt 1): stream idle timeout (5m0s)"}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(2));
        assert!(obs.active_card.is_none());

        // Once active card opens, ERROR_MESSAGE flips it amber and PLANNER_RESPONSE recovers it.
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"ls"}}]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(3));
        assert_eq!(obs.active_card.map(Id::get), Some(5001));

        append_line(
            &tp,
            r#"{"type":"ERROR_MESSAGE","error":"API error (attempt 2): request failed: stream idle timeout (5m0s): context deadline exceeded"}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(10));
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(last.0, "PATCH");
            assert_eq!(
                v2_container(&last.2)["accent_color"],
                crate::live_trace::TRACE_RETRY_EMBED_COLOR
            );
        }

        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(15));
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(last.0, "PATCH");
            assert_eq!(
                v2_container(&last.2)["accent_color"],
                crate::live_trace::TRACE_EMBED_COLOR
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn explicit_state_machine_waiting_continuity_privacy_stale_and_passive_progress() {
        let dir = temp_dir("state-machine");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_stale_timeout(Duration::from_secs(30))
        .with_card_delay(Duration::ZERO);

        // 1. Self-relay `batonbird wait --replace` + GENERIC RUNNING must NOT trigger Waiting.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"timer"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird wait lead-main --replace"}}]}"#,
        );
        append_line(&tp, r#"{"type":"GENERIC","status":"RUNNING"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(1));
        assert!(obs.active_card.is_none());
        assert_eq!(obs.task_state, ObserverTaskState::Idle);

        // 2. Single subagent invocation -> enters Waiting state instead of falsely completing.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"invoke_subagent","args":{"Role":"\"Browser\"","Prompt":"\"secret\""}}]}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(2));
        assert_eq!(obs.active_card.map(Id::get), Some(5001));
        assert!(matches!(obs.task_state, ObserverTaskState::Waiting { .. }));
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            let body_txt = v2_container(&last.2)["components"][0]["content"]
                .as_str()
                .unwrap();
            assert!(
                body_txt.contains("Browser") && body_txt.contains("⏳"),
                "expected waiting banner, got: {body_txt}"
            );
            assert!(!body_txt.contains("secret"));
        }

        // 3. Single-card continuity: subagent callback SYSTEM_MESSAGE reuses card 5001!
        let posts_before = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "POST")
            .count();
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"subagent done"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"send_message","args":{"Recipient":"\"11111111-2222\"","Message":"\"private\""}},{"name":"send_message","args":{"Recipient":"\"33333333-4444\"","Message":"\"private2\""}}]}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(4));
        let posts_after = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "POST")
            .count();
        assert_eq!(posts_before, posts_after, "must reuse existing card");
        assert!(matches!(obs.task_state, ObserverTaskState::Waiting { .. }));
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            let body_txt = v2_container(&last.2)["components"][0]["content"]
                .as_str()
                .unwrap();
            assert!(
                body_txt.contains("2 "),
                "expected multi-subagent count, got: {body_txt}"
            );
            assert!(!body_txt.contains("private"));
        }

        // 4. `batonbird progress` updates passive card ephemeral line without opening a new card.
        obs.tick_with_progress(
            &api,
            &reg,
            false,
            (0, true),
            Some((7, "Stage 2/5 synced".to_owned())),
            t0 + Duration::from_secs(6),
        );
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            let body_txt = v2_container(&last.2)["components"][0]["content"]
                .as_str()
                .unwrap();
            assert!(body_txt.contains("Stage 2/5 synced"), "got: {body_txt}");
        }

        // 5. STALE timeout collapses honestly — NEVER claims completed.
        obs.tick_with_progress(
            &api,
            &reg,
            false,
            (0, true),
            Some((7, "Stage 2/5 synced".to_owned())),
            t0 + Duration::from_secs(40),
        );
        assert!(obs.active_card.is_none());
        assert_eq!(obs.task_state, ObserverTaskState::Idle);
        assert!(reg.list().is_empty());
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(last.0, "PATCH");
            let comp0 = &last.2["components"][0];
            assert_eq!(comp0["type"], 17);
            assert_eq!(
                comp0["accent_color"],
                crate::live_trace::TRACE_WAITING_COLLAPSE_COLOR
            );
            let txt = comp0["components"][0]["content"].as_str().unwrap();
            assert!(
                txt.contains("⏳"),
                "waiting quiet collapse must be calm honest notice, got: {txt}"
            );
            assert!(!txt.contains("✅"));
            assert!(
                comp0["components"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["type"] == 24 && c["items"][0]["expanded"] == false)
            );
        }

        // 6. Real background task (with Timer alongside) enters Waiting with readable label,
        //    and USER_INPUT arriving during Waiting collapses immediately (privacy gate).
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"cron"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"python3 upload.py","toolSummary":"\"Upload batch\""}},{"name":"schedule","args":{"DurationSeconds":900}}]}"#,
        );
        append_line(
            &tp,
            r#"{"type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: c/t-1\nTask Description: python3 upload.py\n"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: c/t-2\nTask Description: Timer: 15m, Prompt: check\n"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(42));
        assert!(obs.active_card.is_some());
        assert!(matches!(obs.task_state, ObserverTaskState::Waiting { .. }));
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            let body_txt = v2_container(&last.2)["components"][0]["content"]
                .as_str()
                .unwrap();
            assert!(
                body_txt.contains("Upload batch"),
                "expected readable background task label, got: {body_txt}"
            );
        }

        append_line(&tp, r#"{"type":"USER_INPUT","content":"local chat"}"#);
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(43));
        assert!(obs.active_card.is_none());
        assert_eq!(obs.task_state, ObserverTaskState::Idle);

        // 7. `fold_gen` (batonbird reply/send) cleanly deletes the active Waiting card.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"cargo check"}}]}"#,
        );
        append_line(&tp, r#"{"type":"GENERIC","status":"RUNNING"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(45));
        assert!(matches!(obs.task_state, ObserverTaskState::Waiting { .. }));
        obs.tick(&api, &reg, false, 1, t0 + Duration::from_secs(46));
        assert!(obs.active_card.is_none());
        assert_eq!(obs.task_state, ObserverTaskState::Idle);
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(last.0, "DELETE", "fold_gen must delete active Waiting card");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn generic_done_background_task_enters_waiting_and_skips_self_relay() {
        let dir = temp_dir("generic-done-bg");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_stale_timeout(Duration::from_secs(30))
        .with_card_delay(Duration::ZERO);

        // 1. Self-relay `batonbird wait` with GENERIC DONE + marker must NOT enter Waiting.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"timer"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"python3 -c 'print(1)'"}}]}"#,
        );
        append_line(
            &tp,
            r#"{"type":"GENERIC","status":"DONE","content":"Created At: 2026-12-26\nTool is running as a background task with task id: c/task-1\nTask Description: batonbird wait lead-main --replace\n"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(1));
        assert_eq!(obs.task_state, ObserverTaskState::Idle);

        // 2. Non-self run_command + GENERIC DONE with marker enters Waiting, reuses card on callback, then finishes.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"dispatch"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"python3 upload.py","toolSummary":"Upload images"}}]}"#,
        );
        append_line(
            &tp,
            r#"{"type":"GENERIC","status":"DONE","content":"Created At: 2026-12-26\nTool is running as a background task with task id: c/task-2\nTask Description: python3 upload.py\n"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(2));
        assert_eq!(obs.active_card.map(Id::get), Some(5001));
        assert!(matches!(obs.task_state, ObserverTaskState::Waiting { .. }));
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            let body_txt = v2_container(&last.2)["components"][0]["content"]
                .as_str()
                .unwrap();
            assert!(
                body_txt.contains("⏳"),
                "expected Waiting banner, got: {body_txt}"
            );
        }

        let posts_before = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "POST")
            .count();
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"Task id c/task-2 finished"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(4));
        let posts_after = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "POST")
            .count();
        assert_eq!(posts_before, posts_after, "must reuse card 5001");
        assert!(obs.active_card.is_none());
        assert_eq!(obs.task_state, ObserverTaskState::Idle);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconcile_collapses_legacy_channel_id_and_stale_desktop_entries_and_leftovers() {
        let dir = temp_dir("reconcile-stale");
        let reg = Arc::new(ActiveTraceRegistry::open(&dir.join("state")).unwrap());
        let now = now_epoch_secs();
        // Legacy desktop entry whose actor_key was recorded as channel_id "100".
        reg.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 3001,
            actor_key: "100".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: now,
            is_v2: true,
            header_note: None,
        });
        // Stale desktop entry (>6h old).
        reg.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 3002,
            actor_key: "lead-main".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: now - ADOPTED_STALE_CLEANUP_SECS - 10,
            is_v2: true,
            header_note: None,
        });
        // Unadopted leftover entry drained by spawn_passive_observers.
        reg.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 3003,
            actor_key: "ghost".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: now,
            is_v2: true,
            header_note: None,
        });

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead-main", "bot": 40, "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [
                {
                    "lane_key": "lead-main-solo",
                    "channel": 100,
                    "bot_actor": "lead-main",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-lead"), "conversation": "11111111-2222-3333-4444-555555555555", "transcript_path": dir.join("t.jsonl")}
                }
            ]
        });
        let daemon = crate::daemon_config::ValidatedDaemon::compile(
            crate::daemon_config::DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
                .unwrap(),
        )
        .unwrap();
        let clones = CloneRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut clients = BTreeMap::new();
        clients.insert("lead-main".to_owned(), Arc::clone(&api));

        let adopted = reconcile_startup_traces(&daemon, &clones, &clients, &reg);
        assert!(adopted.is_empty());
        assert!(reg.list().is_empty());
        {
            let recorded = calls.lock().unwrap();
            for id in ["3001", "3002", "3003"] {
                assert!(
                    recorded
                        .iter()
                        .any(|(m, p, _)| m == "DELETE" && p.ends_with(id)),
                    "expected DELETE for {id}, got: {recorded:?}"
                );
            }
        }

        // Also test explicit leftover drain in spawn_passive_observers.
        reg.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 3004,
            actor_key: "orphan".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: now,
            is_v2: true,
            header_note: None,
        });
        let mut leftover_map = BTreeMap::new();
        leftover_map.insert(
            "orphan".to_owned(),
            ActiveTraceEntry {
                channel_id: 100,
                card_msg_id: 3004,
                actor_key: "orphan".to_owned(),
                runtime_kind: TraceRuntimeKind::Desktop,
                started_epoch: now,
                is_v2: true,
                header_note: None,
            },
        );
        let stopping = Arc::new(AtomicBool::new(true));
        let daemon_arc = Arc::new(daemon);
        let clones_arc = Arc::new(clones);
        let cursors_arc = Arc::new(
            crate::daemon::desktop_mirror::MirrorCursorStore::open(&dir.join("state")).unwrap(),
        );
        let handles = spawn_passive_observers(
            &daemon_arc,
            &clones_arc,
            Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(
                &dir.join("state"),
            )),
            &clients,
            None,
            Arc::clone(&reg),
            cursors_arc,
            leftover_map,
            stopping,
        );
        for h in handles {
            let _ = h.join();
        }
        assert!(reg.list().is_empty());
        let recorded = calls.lock().unwrap();
        assert!(
            recorded
                .iter()
                .any(|(m, p, _)| m == "DELETE" && p.ends_with("3004"))
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn adopted_card_restores_header_focus_steps_and_never_blank_overwrites() {
        let dir = temp_dir("adopted-preserve");
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        // Case 1: Rich restoration of header_note, focus, steps, and prior step count.
        let tp1 = dir.join("rich.jsonl");
        fs::write(&tp1, "").unwrap();
        append_line(
            &tp1,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS | from=a]"}"#,
        );
        append_line(
            &tp1,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"update_focus","args":{"focus":"\"Syncing release\""}},{"name":"read_file","args":{"Path":"\"/tmp/1.rs\""}},{"name":"read_file","args":{"Path":"\"/tmp/2.rs\""}},{"name":"read_file","args":{"Path":"\"/tmp/3.rs\""}},{"name":"read_file","args":{"Path":"\"/tmp/4.rs\""}}]}"#,
        );
        let mut obs_rich = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp1,
            Arc::new(AgyTranscriptParser),
            Some(ActiveTraceEntry {
                channel_id: 100,
                card_msg_id: 7001,
                actor_key: "lead-main".to_owned(),
                runtime_kind: TraceRuntimeKind::Desktop,
                started_epoch: now_epoch_secs(),
                is_v2: true,
                header_note: Some("-# From Alpha · Sync v0.8.1".to_owned()),
            }),
            &api,
            &reg,
            0,
            t0,
        );
        assert!(!obs_rich.adopted_awaiting_data);
        obs_rich.tick(&api, &reg, false, 0, t0 + Duration::from_secs(5));
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(last.0, "PATCH");
            assert!(last.1.ends_with("/7001"));
            assert_eq!(
                last.2["components"][0]["content"],
                "-# From Alpha · Sync v0.8.1"
            );
            let cont = v2_container(&last.2);
            let body_txt = cont["components"][0]["content"].as_str().unwrap();
            assert!(body_txt.contains("Syncing release"), "got: {body_txt}");
            assert!(body_txt.contains("4.rs"), "got: {body_txt}");
            assert!(
                !body_txt.contains("1.rs"),
                "only latest 3 tool calls should be replayed: {body_txt}"
            );
            let footer_txt = cont["components"][2]["content"].as_str().unwrap();
            assert!(
                footer_txt.contains("4 "),
                "footer must preserve total count=4: {footer_txt}"
            );
        }

        // Case 2: 0-step adopted card must NOT overwrite Discord with blank placeholder until real activity arrives.
        calls.lock().unwrap().clear();
        let tp2 = dir.join("empty.jsonl");
        fs::write(&tp2, "").unwrap();
        append_line(&tp2, r#"{"type":"SYSTEM_MESSAGE","content":"generic"}"#);
        let mut obs_empty = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp2.clone(),
            Arc::new(AgyTranscriptParser),
            Some(ActiveTraceEntry {
                channel_id: 100,
                card_msg_id: 7002,
                actor_key: "lead-main".to_owned(),
                runtime_kind: TraceRuntimeKind::Desktop,
                started_epoch: now_epoch_secs(),
                is_v2: true,
                header_note: Some("-# 📨 Keep me".to_owned()),
            }),
            &api,
            &reg,
            0,
            t0,
        );
        assert!(obs_empty.adopted_awaiting_data);
        obs_empty.tick(&api, &reg, false, 0, t0 + Duration::from_secs(5));
        assert!(
            calls.lock().unwrap().is_empty(),
            "adopted empty card must skip blank PATCH"
        );
        append_line(
            &tp2,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/next.rs\""}}]}"#,
        );
        obs_empty.tick(&api, &reg, false, 0, t0 + Duration::from_secs(10));
        assert!(!obs_empty.adopted_awaiting_data);
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].0, "PATCH");
            assert!(recorded[0].1.ends_with("/7002"));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_observer_deletes_on_both_silent_and_replied_fold() {
        let dir = temp_dir("fold-modes");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"cron"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick_with_progress(&api, &reg, false, (0, false), None, t0);
        assert!(obs.active_card.is_some());

        // Silent fold (replied_in_channel = false) -> DELETE.
        obs.tick_with_progress(
            &api,
            &reg,
            false,
            (1, false),
            None,
            t0 + Duration::from_secs(1),
        );
        assert!(obs.active_card.is_none());
        assert_eq!(calls.lock().unwrap().last().unwrap().0, "DELETE");

        // Second turn with replied fold (replied_in_channel = true) -> DELETE as well.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer_bus"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/b.rs\""}}]}"#,
        );
        obs.tick_with_progress(
            &api,
            &reg,
            false,
            (1, false),
            None,
            t0 + Duration::from_secs(2),
        );
        assert!(obs.active_card.is_some());
        obs.tick_with_progress(
            &api,
            &reg,
            false,
            (2, true),
            None,
            t0 + Duration::from_secs(3),
        );
        assert!(obs.active_card.is_none());
        assert_eq!(calls.lock().unwrap().last().unwrap().0, "DELETE");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_observer_classifies_system_message_triggers_without_leaking_body() {
        use crate::i18n::PassiveTriggerKind;
        assert_eq!(
            classify_system_message_trigger("[PEER_BUS | from=a] secret token"),
            PassiveTriggerKind::PeerBus
        );
        assert_eq!(
            classify_system_message_trigger("[LOCAL_NOTIFY | from=s] private"),
            PassiveTriggerKind::LocalNotify
        );
        assert_eq!(
            classify_system_message_trigger("Message from subagent sender=abc"),
            PassiveTriggerKind::SubagentCallback
        );
        assert_eq!(
            classify_system_message_trigger("Tool is running as a background task with task id: 1"),
            PassiveTriggerKind::BackgroundTaskCallback
        );
        assert_eq!(
            classify_system_message_trigger("cron schedule fired"),
            PassiveTriggerKind::ScheduledTrigger
        );
        assert_eq!(
            classify_system_message_trigger_ex("conv-1/task-7110", "check rollout progress"),
            PassiveTriggerKind::ScheduledTrigger
        );
        assert_eq!(
            classify_system_message_trigger_ex(
                "12345678-1234-1234-1234-1234567890ab",
                "subagent finished"
            ),
            PassiveTriggerKind::SubagentCallback
        );
        assert_eq!(
            classify_system_message_trigger("completely opaque secret text"),
            PassiveTriggerKind::GenericSystem
        );

        let dir = temp_dir("classify-privacy");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();
        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] SUPER_SECRET_PAYLOAD_XYZ"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick(&api, &reg, false, 0, t0);
        let serialized = calls.lock().unwrap()[0].2.to_string();
        assert!(!serialized.contains("SUPER_SECRET_PAYLOAD_XYZ"));
        let expected_hdr = crate::i18n::passive_trigger_header(
            crate::i18n::process_locale(),
            PassiveTriggerKind::PeerBus,
        );
        assert!(serialized.contains(expected_hdr), "got: {serialized}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parallel_wait_peer_send_reply_race_never_posts_lagging_or_stuck_card() {
        let dir = temp_dir("parallel-race");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        // Ordering A: IPC `reply` + `wait --replace` fold arrives 0.26s BEFORE poll reads transcript batch.
        let mut obs_a = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        );
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        obs_a.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        // Reply arrives + silent wait fold fires before transcript lines are read.
        obs_a.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            1,
            None,
            t0 + Duration::from_millis(200),
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"/bin/batonbird wait lead-main --replace","toolSummary":"Wait"}},{"name":"run_command","args":{"CommandLine":"batonbird peer send --from lead-main --to worker --intent handback","toolSummary":"Send handback"}},{"name":"run_command","args":{"CommandLine":"batonbird reply lead-main --reply-to 123","toolSummary":"Reply"}}]}"#,
        );
        append_line(
            &tp,
            r#"{"type":"GENERIC","status":"RUNNING","content":"waiting"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs_a.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            1,
            None,
            t0 + Duration::from_millis(460),
        );
        assert!(obs_a.active_card.is_none());
        assert_eq!(obs_a.task_state, ObserverTaskState::Idle);
        assert!(
            calls.lock().unwrap().is_empty(),
            "must never post lagging card"
        );

        // Ordering B: transcript batch arrives BEFORE IPC fold.
        let tp_b = dir.join("transcript-b.jsonl");
        fs::write(&tp_b, "").unwrap();
        let mut obs_b = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp_b.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        );
        append_line(&tp_b, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp_b,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird wait lead-main --replace"}},{"name":"run_command","args":{"CommandLine":"python3 helper.py","toolSummary":"Send handback"}},{"name":"run_command","args":{"CommandLine":"batonbird reply lead-main --reply-to 123"}}]}"#,
        );
        append_line(
            &tp_b,
            r#"{"type":"GENERIC","status":"RUNNING","content":"listening"}"#,
        );
        append_line(
            &tp_b,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs_b.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(1),
        );
        assert!(obs_b.active_card.is_none());
        assert_eq!(obs_b.task_state, ObserverTaskState::Idle);
        assert!(calls.lock().unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn active_card_already_open_closes_cleanly_after_parallel_wait_and_reply() {
        let dir = temp_dir("open-card-parallel-close");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        assert_eq!(obs.active_card.map(Id::get), Some(5001));

        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird wait lead-main --replace"}},{"name":"run_command","args":{"CommandLine":"batonbird peer send --from lead-main --to w --intent handback"}},{"name":"run_command","args":{"CommandLine":"batonbird reply lead-main --reply-to 123"}}]}"#,
        );
        append_line(
            &tp,
            r#"{"type":"GENERIC","status":"RUNNING","content":"waiting"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(2),
        );
        assert!(obs.active_card.is_none());
        assert_eq!(obs.task_state, ObserverTaskState::Idle);
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.last().unwrap().0, "DELETE");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn early_wait_replace_at_turn_start_still_allows_subsequent_work_card() {
        let dir = temp_dir("early-wait");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird wait lead-main --replace"}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            t0 + Duration::from_millis(100),
        );
        assert!(obs.active_card.is_none());

        // Subsequent real work step must still open a live trace card.
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/work.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            t0 + Duration::from_millis(500),
        );
        assert_eq!(obs.active_card.map(Id::get), Some(5001));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_active_card_without_turn_finished_collapses_after_timeout() {
        let dir = temp_dir("stale-active");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_stale_active_timeout(Duration::from_secs(20))
        .with_card_delay(Duration::ZERO);

        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"cron"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        assert_eq!(obs.active_card.map(Id::get), Some(5001));
        assert_eq!(obs.task_state, ObserverTaskState::Active);

        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(25),
        );
        assert!(obs.active_card.is_none());
        assert_eq!(obs.task_state, ObserverTaskState::Idle);
        let last_payload = calls.lock().unwrap().last().unwrap().2.clone();
        let comp0 = &last_payload["components"][0];
        assert_eq!(comp0["type"], 17);
        assert_eq!(
            comp0["accent_color"],
            crate::live_trace::TRACE_RETRY_EMBED_COLOR
        );
        let txt = comp0["components"][0]["content"].as_str().unwrap();
        assert!(
            txt.contains("⚠️") && txt.contains("15m"),
            "expected active stalled collapse, got: {txt}"
        );
        assert!(
            comp0["components"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["type"] == 24 && c["items"][0]["expanded"] == false)
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn relay_wait_and_is_daemon_commands_never_open_card_or_stall_in_waiting() {
        let dir = temp_dir("relay-wait-daemon");
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        // Case 1: `bridge-relay wait` with `"IsDaemon": "true"` + GENERIC RUNNING + turn end -> 0 cards, Idle.
        let tp1 = dir.join("c1.jsonl");
        fs::write(&tp1, "").unwrap();
        let mut obs1 = PassiveObserverState::new(
            "worker".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp1.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_stale_timeout(Duration::from_secs(10));
        append_line(&tp1, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp1,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"PATH=\"$HOME/.local/bin:$PATH\" bridge-relay wait factory --replace","IsDaemon":"true"}}]}"#,
        );
        append_line(
            &tp1,
            r#"{"type":"GENERIC","status":"RUNNING","content":"Task Description: PATH=\"$HOME/.local/bin:$PATH\" bridge-relay wait factory --replace\n"}"#,
        );
        append_line(
            &tp1,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs1.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        obs1.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(20),
        );
        assert!(obs1.active_card.is_none());
        assert_eq!(obs1.task_state, ObserverTaskState::Idle);
        assert!(calls.lock().unwrap().is_empty());

        // Case 2: Same `bridge-relay wait` command WITHOUT IsDaemon -> still 0 cards, Idle.
        let tp2 = dir.join("c2.jsonl");
        fs::write(&tp2, "").unwrap();
        let mut obs2 = PassiveObserverState::new(
            "worker".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp2.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        );
        append_line(&tp2, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp2,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"PATH=\"$HOME/.local/bin:$PATH\" bridge-relay wait factory --replace"}}]}"#,
        );
        append_line(
            &tp2,
            r#"{"type":"GENERIC","status":"RUNNING","content":"Task Description: PATH=\"$HOME/.local/bin:$PATH\" bridge-relay wait factory --replace\n"}"#,
        );
        append_line(
            &tp2,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs2.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        assert!(obs2.active_card.is_none());
        assert_eq!(obs2.task_state, ObserverTaskState::Idle);
        assert!(calls.lock().unwrap().is_empty());

        // Case 3: Real read_file opens card, then daemon `bridge-relay wait` + turn end deletes card (Plan A).
        let tp3 = dir.join("c3.jsonl");
        fs::write(&tp3, "").unwrap();
        let mut obs3 = PassiveObserverState::new(
            "worker".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp3.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_stale_timeout(Duration::from_secs(10))
        .with_card_delay(Duration::ZERO);
        append_line(&tp3, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp3,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs3.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        assert_eq!(obs3.active_card.map(Id::get), Some(5001));
        append_line(
            &tp3,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"bridge-relay wait factory --replace","IsDaemon":"true"}}]}"#,
        );
        append_line(
            &tp3,
            r#"{"type":"GENERIC","status":"RUNNING","content":"waiting"}"#,
        );
        append_line(
            &tp3,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs3.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(1),
        );
        assert!(obs3.active_card.is_none());
        assert_eq!(obs3.task_state, ObserverTaskState::Idle);
        assert_eq!(calls.lock().unwrap().last().unwrap().0, "DELETE");

        // Case 4: Standing `schedule` cron AND one-shot `schedule` Timer with `batonbird wait` -> 0 cards, Idle.
        calls.lock().unwrap().clear();
        let tp4 = dir.join("c4.jsonl");
        fs::write(&tp4, "").unwrap();
        let mut obs4 = PassiveObserverState::new(
            "worker".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp4.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        );
        append_line(&tp4, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp4,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"schedule","args":{"CronExpression":"\"0 9 * * *\"","IsDaemon":"true"}}]}"#,
        );
        append_line(
            &tp4,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs4.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        assert!(obs4.active_card.is_none());
        assert_eq!(obs4.task_state, ObserverTaskState::Idle);
        assert!(calls.lock().unwrap().is_empty());

        // Case 5: `batonbird wait` + one-shot `schedule(DurationSeconds=900)` + `GENERIC Timer: 15m` -> 0 cards, Idle even after 15m.
        append_line(
            &tp4,
            r#"{"type":"SYSTEM_MESSAGE","content":"[Message] timestamp=2026-12-27T03:00:00Z sender=conv-1/task-9 priority=MESSAGE_PRIORITY_HIGH content=check"}"#,
        );
        append_line(
            &tp4,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird wait worker --replace"}},{"name":"schedule","args":{"DurationSeconds":900,"Prompt":"check progress"}}]}"#,
        );
        append_line(
            &tp4,
            r#"{"type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-1/task-99\nTask Description: Timer: 15m, Prompt: check progress\n"}"#,
        );
        append_line(
            &tp4,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs4.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(1),
        );
        obs4.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(905),
        );
        assert!(obs4.active_card.is_none());
        assert_eq!(obs4.task_state, ObserverTaskState::Idle);
        assert!(calls.lock().unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_observer_3s_debounce_and_subject_gated_silent_receipt() {
        let dir = temp_dir("debounce-4cell");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "lead-main".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        );

        // Cell A: sub-3s generic turn finishes without ever flashing a card.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"cron"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/fast.rs\""}}]}"#,
        );
        obs.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(2),
        );
        assert!(obs.active_card.is_none());
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_millis(2500),
        );
        assert!(calls.lock().unwrap().is_empty());

        // Cell B: >=3s generic silent turn WITH `focus` -> posts at 3s, collapses to 1-line PATCH with subject.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"cron"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"update_focus","args":{"focus":"\"Audit queue health\""}},{"name":"read_file","args":{"Path":"\"/tmp/q.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(10),
        );
        assert!(obs.active_card.is_none());
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(13),
        );
        assert_eq!(obs.active_card.map(Id::get), Some(5001));
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(15),
        );
        assert!(obs.active_card.is_none());
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(last.0, "PATCH");
            let txt = last.2["components"][0]["content"].as_str().unwrap();
            assert!(
                txt.contains("☑️") && txt.contains("Audit queue health"),
                "expected 1-line silent receipt with focus subject, got: {txt}"
            );
            assert!(!txt.contains("gemini-4-neon-high"));
            assert!(!txt.contains("✅"));
        }

        // Cell C: >=3s generic silent turn WITHOUT `focus`/`plan_steps` -> DELETE.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"cron"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/g.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(20),
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(23),
        );
        assert!(obs.active_card.is_some());
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(24),
        );
        assert_eq!(calls.lock().unwrap().last().unwrap().0, "DELETE");

        // Cell D: >=3s replied turn WITH `focus` -> DELETE (reply itself is the receipt).
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"update_focus","args":{"focus":"\"Answer owner\""}},{"name":"read_file","args":{"Path":"\"/tmp/r.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(30),
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(33),
        );
        assert!(obs.active_card.is_some());
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            1,
            None,
            t0 + Duration::from_secs(34),
        );
        assert!(obs.active_card.is_none());
        assert_eq!(calls.lock().unwrap().last().unwrap().0, "DELETE");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_observer_preserves_orchestrator_model_across_worker_turns() {
        let dir = temp_dir("trace-orch-worker");
        let transcript = dir.join("transcript.jsonl");
        let content = concat!(
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-pro-orchestrator","tool_calls":[]}"#,
            "\n",
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-flash-worker-agy","tool_calls":[]}"#,
            "\n",
        );
        fs::write(&transcript, content).unwrap();
        let snap = scan_initial_transcript_tail(&transcript, &AgyTranscriptParser);
        assert_eq!(
            snap.last_model.as_deref(),
            Some(crate::neon::CARBON_ORCHESTRATOR)
        );

        let worker_only = dir.join("worker_only.jsonl");
        fs::write(
            &worker_only,
            "{\"type\":\"PLANNER_RESPONSE\",\"model\":\"gemini-flash-worker-agy\",\"tool_calls\":[]}\n",
        )
        .unwrap();
        let snap_worker = scan_initial_transcript_tail(&worker_only, &AgyTranscriptParser);
        assert_eq!(snap_worker.last_model.as_deref(), Some(crate::neon::MODEL));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_observer_four_state_silent_receipts_and_no_cockpit_pollution() {
        let dir = temp_dir("trace-4state-silent");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();
        let ch_id = 4013u64;
        let resolver: ActorDisplayResolver = Arc::new(|k| match k {
            "ops" => "🛠️ Ops".to_owned(),
            "lead" => "👑 Lead".to_owned(),
            other => other.to_owned(),
        });

        let mut obs = PassiveObserverState::new(
            "worker".to_owned(),
            Id::new(ch_id).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO)
        .with_actor_resolver(resolver);

        // Case 1: non-silent dispatch + timer -> peer_bus already posted receipt, so delete card (no duplicate/no timer).
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=lead"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird peer send --from worker --to ops --intent dispatch --stdin <<'EOF'\nsecret body\nEOF"}},{"name":"schedule","args":{"DurationSeconds":900,"Prompt":"SECRET_PROMPT"}}]}"#,
        );
        obs.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        assert!(obs.active_card.is_some());
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(5),
        );
        assert_eq!(
            calls.lock().unwrap().last().unwrap().0,
            "DELETE",
            "non-silent dispatch must delete trace card instead of duplicating peer_bus receipt"
        );

        // Case 1b: --silent dispatch + timer -> RelayedTo wins and collapses to single receipt.
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=lead"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird peer send --from worker --to ops --intent dispatch --silent --stdin <<'EOF'\nsecret body\nEOF"}},{"name":"schedule","args":{"DurationSeconds":900,"Prompt":"SECRET_PROMPT"}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(6),
        );
        assert!(obs.active_card.is_some());
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(8),
        );
        {
            let recorded = calls.lock().unwrap();
            let txt = recorded.last().unwrap().2["components"][0]["content"]
                .as_str()
                .unwrap();
            assert!(
                txt.contains("📤") && txt.contains("🛠️ Ops"),
                "expected relayed receipt with resolved name, got: {txt}"
            );
            assert!(!txt.contains("⏳"));
            assert!(!txt.contains("✅"));
            assert!(!txt.contains("secret"));
        }

        // Case 2: timer-only turn with fold_gen arriving BEFORE poll reads final batch -> DELETE (0 residue, no timer noise).
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=lead"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(10),
        );
        assert!(obs.active_card.is_some());
        // Final batch emitted alongside `wait --replace`; fold_gen arrives before next poll.
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"schedule","args":{"DurationSeconds":900,"Prompt":"NEVER_READ"}},{"name":"run_command","args":{"CommandLine":"batonbird wait worker --replace"}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            t0 + Duration::from_secs(15),
        );
        assert_eq!(
            calls.lock().unwrap().last().unwrap().0,
            "DELETE",
            "timer-only turn from peek race guard must delete trace card with zero residue"
        );

        // Case 3: handback silent turn -> RepliedSilentlyTo.
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=lead"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"batonbird peer send --from worker --to lead --intent handback --stdin <<'EOF'\nbody\nEOF"}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            t0 + Duration::from_secs(20),
        );
        assert!(obs.active_card.is_some());
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            t0 + Duration::from_secs(24),
        );
        {
            let recorded = calls.lock().unwrap();
            let txt = recorded.last().unwrap().2["components"][0]["content"]
                .as_str()
                .unwrap();
            assert!(
                txt.contains("📨") && txt.contains("👑 Lead"),
                "expected silent reply receipt, got: {txt}"
            );
        }

        // Case 3b: generic-header silent turn whose transcript command had no parseable peer_sends
        // (e.g. truncated past `batonbird peer send`) still collapses to `📨` via authoritative peer_outcomes.
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"The following is a <SYSTEM_MESSAGE>\n<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-28T12:40:00Z sender=conv-1/task-99 priority=MESSAGE_PRIORITY_HIGH content=done\n</SYSTEM_MESSAGE>"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"\"git push origin main\n<truncated 509 bytes>"}}]}"#,
        );
        obs.tick_with_signals_and_peer_outcomes(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            &[],
            t0 + Duration::from_secs(26),
        );
        assert!(obs.active_card.is_some());
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals_and_peer_outcomes(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            &[SilentFinishOutcome::RepliedSilentlyTo {
                target: "lead".to_owned(),
            }],
            t0 + Duration::from_secs(30),
        );
        {
            let recorded = calls.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(
                last.0, "PATCH",
                "authoritative peer outcome must collapse instead of deleting generic card"
            );
            let txt = last.2["components"][0]["content"].as_str().unwrap();
            assert!(
                txt.contains("📨") && txt.contains("👑 Lead"),
                "expected silent reply receipt from authoritative peer outcome, got: {txt}"
            );
        }

        // Case 4: pure silent turn with concrete focus -> HandledSilently, never pollutes cockpit.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"cron"}"#);
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"update_focus","args":{"focus":"\"Check log rotation\""}},{"name":"read_file","args":{"Path":"\"/tmp/b.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            t0 + Duration::from_secs(30),
        );
        assert!(obs.active_card.is_some());
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (1, false),
            0,
            None,
            t0 + Duration::from_secs(34),
        );
        {
            let recorded = calls.lock().unwrap();
            let txt = recorded.last().unwrap().2["components"][0]["content"]
                .as_str()
                .unwrap();
            assert!(
                txt.contains("☑️") && txt.contains("Check log rotation"),
                "expected handled silently receipt, got: {txt}"
            );
            assert!(!txt.contains("✅"));
        }
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_id),
            0,
            "silent folded receipts must never pollute Live Cockpit unread completions"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn collapse_stale_auto_heals_on_silent_completion_but_not_explicit_handoff_or_hard_error() {
        let dir = temp_dir("trace-soft-stale-heal");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();
        let ch_soft = 4981u64;
        let ch_hard = 4982u64;
        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(ch_soft);
        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(ch_hard);

        let mut obs = PassiveObserverState::new(
            "worker".to_owned(),
            Id::new(ch_soft).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);

        // 1. Soft stale timeout records 1 entry; explicit_active handoff (delete_active) must NOT clear it.
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=lead"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        assert!(obs.active_card.is_some());
        obs.collapse_stale(&api, &reg, false, t0 + Duration::from_secs(901));
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_soft),
            1
        );

        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=lead"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/b.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(905),
        );
        assert!(obs.active_card.is_some());
        // Explicit active handoff calls delete_active, which must NOT auto-clear soft_stale.
        obs.tick_with_signals(
            &api,
            &reg,
            true,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(906),
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_soft),
            1
        );

        // 2. Subsequent healthy finish_silent_active auto-clears soft_stale.
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/c.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(910),
        );
        obs.finish_silent_active(&api, &reg, t0 + Duration::from_secs(912));
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_soft),
            0
        );

        // 3. Second soft_stale auto-clears on a fast no-card ev.turn_finished silent turn.
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=lead"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/d.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(920),
        );
        obs.collapse_stale(&api, &reg, true, t0 + Duration::from_secs(1521));
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_soft),
            1
        );
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=lead"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(1525),
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_soft),
            0
        );

        // 4. Hard error (ok=false, soft_stale=false) is NOT cleared by silent completion.
        super::super::cockpit::record_recent_completion(
            "worker",
            ch_hard,
            Some(12345),
            false,
            false,
            Some("engine boom"),
        );
        let mut obs_hard = PassiveObserverState::new(
            "worker".to_owned(),
            Id::new(ch_hard).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] from=cron"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-neon-high","tool_calls":[]}"#,
        );
        obs_hard.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(1530),
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_hard),
            1
        );

        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(ch_soft);
        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(ch_hard);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn structured_peer_bus_and_local_notify_headers_sanitize_and_never_leak_body() {
        let parser = AgyTranscriptParser;
        // Bare [PEER_BUS] without from= keeps generic trigger header (no structured override).
        let bare = parser
            .parse_line(r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS] SUPER_SECRET_PAYLOAD"}"#);
        assert_eq!(
            bare.trigger_kind,
            Some(crate::i18n::PassiveTriggerKind::PeerBus)
        );
        assert!(bare.structured_header.is_none());

        // Structured [PEER_BUS | from=...| intent=...] extracts only display name + closed intent word.
        let env_line = r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS | from=alpha(Alpha Bot) | intent=handback | thread=t-1]\nSECRET_BODY_DO_NOT_LEAK token=abc123"}"#;
        let ev = parser.parse_line(env_line);
        let hdr = ev.structured_header.expect("expected structured header");
        assert!(hdr.contains("Alpha Bot"), "hdr={hdr}");
        assert!(!hdr.contains("SECRET_BODY"), "hdr={hdr}");
        assert!(!hdr.contains("token="), "hdr={hdr}");

        // Direct helper check for both locales and LOCAL_NOTIFY.
        assert_eq!(
            extract_structured_system_header(
                "[PEER_BUS | from=ops(Ops Lead) | intent=dispatch]\nPRIVATE_PATH=/etc/passwd",
                crate::i18n::Locale::ZhCn
            )
            .as_deref(),
            Some("-# 📨 来自 Ops Lead 派单")
        );
        assert_eq!(
            extract_structured_system_header(
                "[LOCAL_NOTIFY | from=watcher]\nPRIVATE_BODY",
                crate::i18n::Locale::En
            )
            .as_deref(),
            Some("-# 🔔 Notice from watcher")
        );
        assert_eq!(
            extract_structured_system_header(
                "[PEER_BUS | from=ops | intent=evil_custom_payload]\nPRIVATE",
                crate::i18n::Locale::En
            )
            .as_deref(),
            Some("-# 📨 From ops · collab")
        );
    }

    #[test]
    fn passive_observer_adaptive_patch_interval_throttles_idle_ticks() {
        let dir = temp_dir("adaptive-patch");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();
        let mut obs = PassiveObserverState::new(
            "worker".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);
        append_line(
            &tp,
            r#"{"type":"SYSTEM_MESSAGE","content":"[PEER_BUS | from=lead | intent=dispatch]"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/a.rs\""}}]}"#,
        );
        obs.tick_with_signals(&api, &reg, false, (0, false), 0, None, t0);
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, _, _)| m == "POST")
                .count(),
            1
        );
        let patches_before = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "PATCH")
            .count();

        // At +3s with NO new events, clean trace must wait for 15s idle heartbeat.
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(3),
        );
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, _, _)| m == "PATCH")
                .count(),
            patches_before,
            "idle tick at +3s must not PATCH"
        );

        // At +16s, idle heartbeat PATCH fires once.
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(16),
        );
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, _, _)| m == "PATCH")
                .count(),
            patches_before + 1,
            "idle tick at +16s must send heartbeat PATCH"
        );

        // Adding a new tool call marks dirty and PATCHes at +3s (fast cadence).
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","tool_calls":[{"name":"read_file","args":{"Path":"\"/tmp/b.rs\""}}]}"#,
        );
        obs.tick_with_signals(
            &api,
            &reg,
            false,
            (0, false),
            0,
            None,
            t0 + Duration::from_secs(19),
        );
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, _, _)| m == "PATCH")
                .count(),
            patches_before + 2,
            "dirty tick at +3s must PATCH promptly"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn shared_incremental_reader_fans_out_single_read_to_observer_and_mirror() {
        let dir = temp_dir("shared-fanout");
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let ch = Id::new(100).unwrap();
        let reg = ActiveTraceRegistry::open(&dir).unwrap();
        let cursors = super::super::desktop_mirror::MirrorCursorStore::open(&dir).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();

        let mut obs = PassiveObserverState::new(
            "bot-a".to_owned(),
            ch,
            Some(dir.clone()),
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);
        let mut mirror = super::super::desktop_mirror::DesktopMirrorState::new(
            "route:bot-a".to_owned(),
            ch,
            tp.clone(),
            Some(dir.clone()),
            &cursors,
            0,
        )
        .with_mirror_enabled(true);
        let mut reader =
            crate::desktop_pull::IncrementalTranscriptReader::new(tp.clone(), obs.tail_offset());
        mirror.sync_tail_offset(obs.tail_offset());

        // Write a desktop user turn + final reply and deliver through ONE poll().
        append_line(
            &tp,
            r#"{"type":"USER_INPUT","step_index":1,"source":"USER_EXPLICIT","status":"DONE","content":"Hello from desktop"}"#,
        );
        append_line(
            &tp,
            r#"{"type":"PLANNER_RESPONSE","step_index":2,"status":"DONE","content":"Reply from desktop"}"#,
        );
        let batch = reader.poll();
        assert_eq!(batch.lines.len(), 2);

        obs.tick_with_pre_read_batch(&api, &reg, false, (0, false), 0, None, &[], &batch, t0);
        mirror.tick_at_with_pre_read_batch(
            &api,
            &cursors,
            0,
            crate::i18n::Locale::En,
            t0,
            None,
            None,
            &batch,
        );
        assert_eq!(obs.tail_offset(), batch.offset);
        assert_eq!(mirror.tail_offset(), batch.offset);
        assert_eq!(cursors.get("route:bot-a"), 2);

        // Both user prompt and assistant reply mirrored from the single shared read.
        let posts: Vec<_> = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p == "/api/v10/channels/100/messages")
            .map(|(_, _, body)| body["content"].as_str().unwrap_or("").to_owned())
            .collect();
        assert_eq!(
            posts.len(),
            2,
            "expected mirrored prompt + reply: {posts:?}"
        );
        assert!(posts[0].contains("Hello from desktop"));
        assert!(posts[1].contains("Reply from desktop"));

        // Second poll sees nothing new.
        assert!(reader.poll().lines.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconcile_startup_traces_includes_active_desktop_clones_and_resumed_as_user_turn_keeps_card()
    {
        let dir = temp_dir("reconcile-desktop-clone-and-as-user");
        let state_dir = dir.join("state");
        let q_dir = dir.join("q-derived");
        let tp = dir.join("as-user-transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&state_dir).unwrap();
        let now = now_epoch_secs();
        // Derived-transcript route card + active desktop clone card.
        reg.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 9001,
            actor_key: "lead-derived".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: now - 20,
            is_v2: true,
            header_note: Some("-# active route".to_owned()),
        });
        reg.register(ActiveTraceEntry {
            channel_id: 101,
            card_msg_id: 9002,
            actor_key: "clone-desk".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: now - 15,
            is_v2: true,
            header_note: Some("-# active clone".to_owned()),
        });

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": state_dir,
            "bots": [
                {"actor_key": "lead-derived", "bot": 40, "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [
                {
                    "lane_key": "lead-derived-solo",
                    "channel": 100,
                    "bot_actor": "lead-derived",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": q_dir,
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "delivery": "push",
                        "desktop_reply_mode": "auto"
                    }
                }
            ]
        });
        let daemon = crate::daemon_config::ValidatedDaemon::compile(
            crate::daemon_config::DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
                .unwrap(),
        )
        .unwrap();
        let clones = CloneRegistry::open(&state_dir).unwrap();
        clones
            .insert(super::super::clone::CloneRecord {
                clone_id: "clone-desk".to_owned(),
                owner_bot: "lead-derived".to_owned(),
                parent_channel: 100,
                thread_id: 101,
                name: "Desk Clone".to_owned(),
                engine: super::super::engines::ActiveEngine::Agy,
                model: None,
                planner: None,
                effort: None,
                fast: Some(false),
                trust_domain: "private_solo".to_owned(),
                status: super::super::clone::CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: BTreeSet::new(),
                linked_roots: BTreeSet::new(),
                created_epoch: now - 60,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: Some("clone-desk".to_owned()),
                desktop_conversation: Some("22222222-2222-3333-4444-555555555555".to_owned()),
                desktop_transcript_path: Some(tp.clone()),
                pending_fork: false,
                transport: None,
                mirror_desktop_turns: true,
                mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();

        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let mut clients = BTreeMap::new();
        clients.insert("lead-derived".to_owned(), Arc::clone(&api));

        let adopted = reconcile_startup_traces(&daemon, &clones, &clients, &reg);
        assert_eq!(
            adopted.get("lead-derived").map(|e| e.card_msg_id),
            Some(9001)
        );
        assert_eq!(adopted.get("clone-desk").map(|e| e.card_msg_id), Some(9002));
        assert!(
            calls.lock().unwrap().is_empty(),
            "neither derived-transcript route nor active desktop clone card may be collapsed"
        );

        // Verify resumed `--as-user` USER_INPUT turn keeps card 9001 alive inside DesktopHub.
        let mut q = crate::desktop_pull::DesktopQueue::open(&q_dir).unwrap();
        let item = crate::desktop_pull::DesktopQueueItem {
            seq: 1,
            bot: "lead-derived".to_owned(),
            lane_key: "lead-derived-solo".to_owned(),
            guild: 3,
            channel: 100,
            channel_alias: None,
            msg_id: 9101,
            sender_id: 1,
            sender_label: "Owner".to_owned(),
            sender_is_bot: false,
            sender_actor: None,
            content: "long task".to_owned(),
            prompt: "long task".to_owned(),
            reference_id: None,
            received_epoch: now - 20,
            is_collab: false,
            deliver_to_home: false,
            one_way_wakeup: false,
            hop: 0,
            effective_max_hops: 0,
            chain_root: 9101,
            trace_channel: 100,
            trace_card_id: Some(9001),
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        q.enqueue(item.clone()).unwrap();
        let _ = q.claim_next_push_with_policy("lead-derived", true).unwrap();
        let mut queues = BTreeMap::new();
        queues.insert("lead-derived".to_owned(), q);
        let hub = DesktopHub::new(queues);
        let entry = &adopted["lead-derived"];
        let resumed = hub.resume_in_flight_trace(
            &item,
            Arc::clone(&api),
            Some(dir.clone()),
            Some(tp),
            Id::new(entry.card_msg_id),
            crate::desktop_pull::InitialTraceSeed {
                started_epoch: entry.started_epoch,
                header_note: entry.header_note.clone(),
                model: Some("gemini-4-neon-high".to_owned()),
                focus: None,
                steps: None,
                recent_tool_calls: vec![("read_file".to_owned(), "src/main.rs".to_owned())],
                current_turn_step_count: 3,
            },
            Some(0),
        );
        assert!(resumed);
        assert!(hub.has_active_trace("lead-derived"));
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "DELETE" && p.ends_with("/9001")),
            "resumed --as-user turn must preserve pre-restart trace card"
        );
        let _ = hub.finish_active_trace("lead-derived", true);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_observer_circuit_breaks_permanent_error_and_backs_off_transient_patch() {
        use std::sync::atomic::AtomicUsize;
        let dir = std::env::temp_dir().join(format!(
            "batonbird-obs-circuit-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir).unwrap();

        let mode = Arc::new(AtomicUsize::new(0)); // 0=ok, 1=503 transient, 2=400/50083 permanent
        let patch_hits = Arc::new(AtomicUsize::new(0));
        let mode_c = Arc::clone(&mode);
        let hits_c = Arc::clone(&patch_hits);
        struct CircuitMw {
            mode: Arc<AtomicUsize>,
            hits: Arc<AtomicUsize>,
        }
        impl ureq::middleware::Middleware for CircuitMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody<'_>>,
                _: ureq::middleware::MiddlewareNext<'_>,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let path = req.uri().path();
                let method = req.method().as_str();
                if path == "/api/v10/users/@me" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(r#"{"id":"11","bot":true}"#))
                        .unwrap());
                }
                if method == "POST" && path == "/api/v10/channels/100/messages" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(r#"{"id":"9100"}"#))
                        .unwrap());
                }
                if method == "PATCH" {
                    self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    return match self.mode.load(std::sync::atomic::Ordering::SeqCst) {
                        1 => Ok(ureq::http::Response::builder()
                            .status(503)
                            .body(ureq::Body::builder().data(r#"{"message":"busy"}"#))
                            .unwrap()),
                        2 => Ok(ureq::http::Response::builder()
                            .status(400)
                            .body(
                                ureq::Body::builder()
                                    .data(r#"{"message":"Thread is archived","code":50083}"#),
                            )
                            .unwrap()),
                        _ => Ok(ureq::http::Response::builder()
                            .status(200)
                            .body(ureq::Body::builder().data(r#"{"id":"9100"}"#))
                            .unwrap()),
                    };
                }
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{}"#))
                    .unwrap())
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(CircuitMw {
                    mode: mode_c,
                    hits: hits_c,
                }),
                Id::new(11).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let t0 = Instant::now();
        let parser: Arc<dyn TranscriptParser> = Arc::new(AgyTranscriptParser);
        let mut obs = PassiveObserverState::new(
            "desk".to_owned(),
            Id::new(100).unwrap(),
            None,
            tp.clone(),
            parser,
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO)
        .with_transient_backoff(Duration::from_secs(10));

        // Append SYSTEM_MESSAGE + step 1 to post card 9100.
        fs::write(
            &tp,
            "{\"step_index\":0,\"type\":\"SYSTEM_MESSAGE\",\"content\":\"[PEER_BUS] wake\"}\n{\"step_index\":1,\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"tool_calls\":[{\"name\":\"read_file\",\"args\":{\"Path\":\"a.rs\"}}]}\n",
        )
        .unwrap();
        obs.tick(&api, &reg, false, 0, t0);
        assert_eq!(obs.active_card.map(Id::get), Some(9100));
        assert!(reg.list().iter().any(|e| e.card_msg_id == 9100));

        // Switch to 503 transient failure: first patch fails and sets backoff (10s).
        mode.store(1, std::sync::atomic::Ordering::SeqCst);
        let mut f = fs::OpenOptions::new().append(true).open(&tp).unwrap();
        use std::io::Write;
        writeln!(
            f,
            "{{\"step_index\":2,\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"tool_calls\":[{{\"name\":\"read_file\",\"args\":{{\"Path\":\"b.rs\"}}}}]}}"
        )
        .unwrap();
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(3));
        assert_eq!(patch_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(obs.consecutive_patch_failures, 1);

        // Within backoff window (even past normal PROGRESS_PATCH_INTERVAL), no retry is fired.
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(7));
        assert_eq!(patch_hits.load(std::sync::atomic::Ordering::SeqCst), 1);

        // After backoff expires, 400/50083 permanent error triggers circuit break & unregister.
        mode.store(2, std::sync::atomic::Ordering::SeqCst);
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(14));
        assert_eq!(patch_hits.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert!(obs.active_card.is_none());
        assert!(obs.suppress_new_cards_this_turn);
        assert!(!reg.list().iter().any(|e| e.card_msg_id == 9100));

        // Subsequent updates inside the same turn do not emit more PATCHes or recreate cards.
        writeln!(
            f,
            "{{\"step_index\":3,\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"tool_calls\":[{{\"name\":\"read_file\",\"args\":{{\"Path\":\"c.rs\"}}}}]}}"
        )
        .unwrap();
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(30));
        assert_eq!(patch_hits.load(std::sync::atomic::Ordering::SeqCst), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn explicit_silent_finish_wait_target_priority_and_generic_step_done() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-obs-v0203-{}-{}",
            std::process::id(),
            now_epoch_secs()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();
        let mut obs = PassiveObserverState::new(
            "lead".to_owned(),
            Id::new(200).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);

        // 1. Background task + anonymous send_message (`None`) -> background task label wins.
        append_line(&tp, r#"{"type":"SYSTEM_MESSAGE","content":"peer"}"#);
        append_line(
            &tp,
            r#"{"step_index":1,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"\"./weekly.sh\"","toolSummary":"\"Run weekly-governance early\""}},{"name":"send_message","args":{"Recipient":"\"1af51022-24ec-4f4a\"","Message":"\"msg\""}}]}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":2,"type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: f/task-1"}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":3,"type":"GENERIC","status":"DONE","content":"Message sent"}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(1));
        assert_eq!(
            obs.current_wait_target().as_deref(),
            Some("Run weekly-governance early")
        );
        let wlbl = format_waiting_label(
            crate::i18n::Locale::ZhCn,
            &[None],
            true,
            Some("Run weekly-governance early"),
        );
        assert!(wlbl.contains("Run weekly-governance early"), "got: {wlbl}");
        assert!(!wlbl.contains("subagent"), "got: {wlbl}");

        // 2. Sync GENERIC exit=0 completes step (renders `✓` instead of `▸`),
        //    and explicit `[NO_MIRROR]` finish settles card immediately.
        append_line(
            &tp,
            r#"{"step_index":4,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"\"ls\"","toolSummary":"\"Check stats tooling\""}}]}"#,
        );
        append_line(
            &tp,
            r#"{"step_index":5,"type":"GENERIC","status":"DONE","content":"Command exited with code 0"}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(2));
        let last_step_ok = obs
            .trace
            .as_ref()
            .and_then(|t| {
                t.render_stale_v2_card_with_mode(
                    t0 + Duration::from_secs(3),
                    true,
                    Some("Run weekly-governance early"),
                )[0]["components"]
                    .as_array()
                    .cloned()
            })
            .map(|cs| serde_json::to_string(&cs).unwrap())
            .unwrap_or_default();
        assert!(
            last_step_ok.contains("✓"),
            "expected checkmark in {last_step_ok}"
        );

        append_line(
            &tp,
            r#"{"step_index":6,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[],"content":"[NO_MIRROR] Acked silently."}"#,
        );
        obs.tick(&api, &reg, false, 0, t0 + Duration::from_secs(4));
        assert!(
            obs.active_card.is_none(),
            "explicit [NO_MIRROR] must settle passive card immediately"
        );
        assert_eq!(obs.task_state, ObserverTaskState::Idle);
        let _ = calls;

        // 3. Non-zero exit marks step failed (`✕`).
        let ev_fail = AgyTranscriptParser.parse_line(
            r#"{"step_index":7,"type":"GENERIC","status":"DONE","content":"Command exited with code 2"}"#,
        );
        assert!(ev_fail.generic_step_completed);
        assert!(ev_fail.generic_step_failed);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_active_collapse_reports_sidecar_running_only_when_zero_steps_and_running() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-obs-running-hint-{}-{}",
            std::process::id(),
            now_epoch_secs()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let tp = dir.join("transcript.jsonl");
        fs::write(&tp, "").unwrap();
        let reg = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = mock_api(Arc::clone(&calls));
        let t0 = Instant::now();
        let mut obs = PassiveObserverState::new(
            "lead".to_owned(),
            Id::new(201).unwrap(),
            None,
            tp.clone(),
            Arc::new(AgyTranscriptParser),
            None,
            &api,
            &reg,
            0,
            t0,
        )
        .with_card_delay(Duration::ZERO);

        // With sidecar_running=true and zero steps, 15m active collapse reports RUN_STATE_RUNNING.
        obs.active_card = Some(Id::new(901).unwrap());
        obs.active_card_is_v2 = true;
        obs.trace = Some(LiveTraceCard::with_start(None, now_epoch_secs(), t0));
        obs.set_sidecar_running(true);
        obs.collapse_stale(&api, &reg, false, t0 + Duration::from_secs(901));
        let first_patch = calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(m, p, _)| m == "PATCH" && p.ends_with("/messages/901"))
            .map(|(_, _, b)| b.to_string())
            .unwrap_or_default();
        assert!(
            first_patch.contains("RUN_STATE_RUNNING"),
            "expected RUN_STATE_RUNNING hint in {first_patch}"
        );

        // With sidecar_running=false and zero steps, it must NOT falsely claim RUN_STATE_RUNNING.
        calls.lock().unwrap().clear();
        obs.active_card = Some(Id::new(902).unwrap());
        obs.active_card_is_v2 = true;
        obs.trace = Some(LiveTraceCard::with_start(None, now_epoch_secs(), t0));
        obs.set_sidecar_running(false);
        obs.collapse_stale(&api, &reg, false, t0 + Duration::from_secs(901));
        let second_patch = calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(m, p, _)| m == "PATCH" && p.ends_with("/messages/902"))
            .map(|(_, _, b)| b.to_string())
            .unwrap_or_default();
        assert!(
            !second_patch.contains("RUN_STATE_RUNNING"),
            "unexpected RUN_STATE_RUNNING hint in {second_patch}"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
