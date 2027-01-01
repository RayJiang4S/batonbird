//! Central coordinator owning queues, waiters, Sidecar push state, inbound
//! auto-reply fingerprints, peer outcomes, and live trace session lifecycle.
use super::{
    ActorDisplayResolver, DesktopQueue, DesktopQueueItem, DesktopTraceSession, InitialTraceSeed,
    PersistedAutoReplyMeta, TRANSCRIPT_ACTIVE_WINDOW, is_transcript_recently_active,
};
use crate::{lane_runtime::Result, live_trace::SilentFinishOutcome, preview::DiscordPreview};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

pub(super) enum WaitOutcome {
    Pending,
    Delivered(Box<DesktopQueueItem>),
    Replaced,
    Stopping,
}

type WaitSignal = Arc<(Mutex<WaitOutcome>, Condvar)>;

pub(super) struct ActiveWaiter {
    generation: u64,
    pub(super) signal: WaitSignal,
}

pub(super) fn notify_waiter(signal: &WaitSignal, outcome: WaitOutcome) -> bool {
    let (lock, cvar) = &**signal;
    if let Ok(mut guard) = lock.lock() {
        *guard = outcome;
        cvar.notify_one();
        true
    } else {
        false
    }
}

pub(super) fn should_post_offline_notice(
    still_pending: bool,
    waiter_online: bool,
    in_flight_busy: bool,
) -> bool {
    still_pending && !waiter_online && !in_flight_busy
}

pub(super) fn finish_trace_session(
    item: &DesktopQueueItem,
    sess: DesktopTraceSession,
    api: Option<Arc<DiscordPreview>>,
    succeeded: bool,
    replied_in_channel: bool,
) -> Option<(Id, Id, String)> {
    if succeeded {
        crate::daemon::cockpit::clear_stale_failure_for_channel(item.trace_channel);
    }
    let (card_id, summary, silent_receipt, failure_v2) = sess.finish_with_v2_receipt(succeeded)?;
    let api = api?;
    let (Some(ch), Some(orig)) = (Id::new(item.trace_channel), Id::new(item.msg_id)) else {
        return None;
    };
    if succeeded {
        if !replied_in_channel && let Some(ref receipt) = silent_receipt {
            let _ = api.trace_collapse_v2(ch, orig, card_id, receipt);
        } else {
            let _ = api.trace_delete_or_collapse_v2_by_id(ch, card_id, &summary);
        }
    } else if let Some(ref v2) = failure_v2 {
        let _ = api.trace_finalize_v2(ch, orig, card_id, v2);
    } else {
        let _ = api.trace_collapse_v2(ch, orig, card_id, &summary);
    }
    crate::daemon::trace_observer::unregister_global_trace(card_id.get());
    Some((ch, card_id, summary))
}

type SettledInFlight = (
    DesktopQueueItem,
    Option<DesktopTraceSession>,
    Option<Arc<DiscordPreview>>,
);

pub(super) struct TraceConfig {
    pub(super) api: Arc<DiscordPreview>,
    pub(super) transcript_path: Option<PathBuf>,
    pub(super) workspace_root: Option<PathBuf>,
    pub(super) header_note: Option<String>,
}

pub(super) const RECENT_DISPATCHED_CAP: usize = 16;
const UNREPLIED_GUARD_TTL_SECS: i64 = 15 * 60;
pub(super) const SIDECAR_HEARTBEAT_TTL: Duration = Duration::from_secs(45);
pub(super) const SIDECAR_CONV_STATE_TTL: Duration = Duration::from_secs(30);
pub(super) const SIDECAR_PUSH_ACK_TIMEOUT: Duration = Duration::from_secs(30);
const SIDECAR_POLL_MAX_BATCH: usize = 8;
pub(super) const SIDECAR_COMMAND_QUEUE_CAP: usize = 16;
pub(super) const PUSH_BACKOFF_STEPS_SECS: [u64; 4] = [2, 5, 15, 30];
pub(super) const AUTO_REPLY_PUSH_TTL: Duration = Duration::from_secs(30 * 60);
pub(super) const AUTO_REPLY_PUSH_CAP_PER_ACTOR: usize = 16;
const AUTO_REPLY_PREFIX_FP_CHARS: usize = 256;
const REHYDRATE_AUTO_REPLY_MAX_AGE_SECS: i64 = 2 * 3600;
pub(super) const ONE_WAY_IDLE_SETTLE_GRACE: Duration = Duration::from_secs(15);
pub(super) const ORPHAN_IN_FLIGHT_IDLE_GRACE: Duration = Duration::from_secs(60);

pub(super) fn fnv1a_normalized(text: &str) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    let mut first_line = true;
    for line in text.replace("\r\n", "\n").trim().split('\n') {
        if !first_line {
            hash ^= b'\n' as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        first_line = false;
        let trimmed = line.trim_end_matches([' ', '\t']);
        for &b in trimmed.as_bytes() {
            hash ^= b as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
    }
    hash
}

/// Deterministic 64-bit FNV-1a fingerprint over normalized inbound Discord text
/// (`\r\n` -> `\n`, per-line trailing horizontal whitespace stripped, outer
/// whitespace trimmed) for exact anti-echo matching against `USER_EXPLICIT`
/// transcript entries injected via `agentapi send-message --as-user`.
pub(crate) fn normalize_inbound_fingerprint(text: &str) -> u64 {
    fnv1a_normalized(text)
}

/// Deterministic prefix fingerprint over the first 256 normalized characters
/// (only emitted when text exceeds 256 characters) as a bounded fallback when
/// `transcript_full.jsonl` lags behind a truncated compact `USER_INPUT` record.
pub(crate) fn normalize_inbound_prefix_fingerprint(text: &str) -> Option<(usize, u64)> {
    let normalized = text
        .replace("\r\n", "\n")
        .trim()
        .split('\n')
        .map(|l| l.trim_end_matches([' ', '\t']))
        .collect::<Vec<_>>()
        .join("\n");
    if normalized.chars().count() < AUTO_REPLY_PREFIX_FP_CHARS {
        return None;
    }
    let prefix: String = normalized
        .chars()
        .take(AUTO_REPLY_PREFIX_FP_CHARS)
        .collect();
    Some((AUTO_REPLY_PREFIX_FP_CHARS, fnv1a_normalized(&prefix)))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SidecarCommandKind {
    GetConversation {
        conversation_id: String,
    },
    CreateConversation {
        #[serde(default)]
        project_id: Option<String>,
        #[serde(default)]
        environment_id: Option<String>,
        #[serde(default)]
        title: Option<String>,
        #[serde(default)]
        tags: Vec<String>,
        #[serde(default)]
        model: Option<String>,
        prompt: String,
    },
    UpdateConversation {
        conversation_id: String,
        #[serde(default)]
        title: Option<String>,
        #[serde(default)]
        archived: Option<bool>,
    },
    GetConversationMetadata {
        conversation_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarCommandJob {
    pub cmd_id: u64,
    pub command: SidecarCommandKind,
}

type SidecarCommandWaiter = Arc<(Mutex<Option<std::result::Result<Value, String>>>, Condvar)>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarWatchTarget {
    pub actor: String,
    pub conversation_id: String,
    pub delivery: String,
    #[serde(default)]
    pub as_user_human: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_user_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_user_model_source: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarConvState {
    pub actor: String,
    pub conversation_id: String,
    pub run_state: String,
    pub reachable: bool,
    #[serde(default)]
    pub update_time: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarDeliveryItem {
    pub actor: String,
    pub conversation_id: String,
    pub msg_id: u64,
    pub channel: u64,
    pub one_way_wakeup: bool,
    pub sender_label: String,
    pub title: String,
    pub content: String,
    #[serde(default)]
    pub as_user: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

struct PendingSidecarPush {
    item: DesktopQueueItem,
    conversation_id: String,
    claimed_at: Instant,
    as_user: bool,
}

#[derive(Clone, Debug)]
pub(super) struct PendingAutoReply {
    pub(super) channel: u64,
    pub(super) msg_id: u64,
    pub(super) fingerprint: u64,
    pub(super) prefix_fingerprint: Option<(usize, u64)>,
    pub(super) pushed_at: Instant,
    pub(super) reply_gen_at_push: u64,
    pub(super) matched_step: Option<u64>,
    pub(super) reply_user_id: Option<u64>,
    pub(super) ping_owner_on_reply: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct UnrepliedHumanTurn {
    msg_id: u64,
    channel: u64,
    claimed_epoch: i64,
    notified: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DesktopGuardState {
    pub has_waiter: bool,
    pub pending_count: usize,
    pub draining: bool,
    pub unreplied_human_turn: Option<(u64, u64)>,
}

pub(super) struct ActiveTraceMeta {
    channel: Id,
    pub(super) orig_msg_id: Id,
    api: Arc<DiscordPreview>,
    one_way_wakeup: bool,
    pub(super) started_at: Instant,
}

pub(super) fn finish_displaced_trace(displaced: Option<(DesktopTraceSession, ActiveTraceMeta)>) {
    if let Some((sess, meta)) = displaced
        && sess.is_active()
        && let Some((card_id, summary)) = sess.finish(true)
    {
        let _ = meta
            .api
            .trace_delete_or_collapse_v2_by_id(meta.channel, card_id, &summary);
        crate::daemon::trace_observer::unregister_global_trace(card_id.get());
    }
}

const MAX_REPLY_GEN_HISTORY_PER_CHANNEL: usize = 16;

pub(super) struct HubInner {
    pub(super) queues: BTreeMap<String, DesktopQueue>,
    pub(super) waiters: BTreeMap<String, ActiveWaiter>,
    traces: BTreeMap<String, DesktopTraceSession>,
    pub(super) trace_meta: BTreeMap<String, ActiveTraceMeta>,
    pub(super) trace_configs: BTreeMap<String, TraceConfig>,
    recent_items: BTreeMap<String, VecDeque<DesktopQueueItem>>,
    unreplied_human_turns: BTreeMap<String, UnrepliedHumanTurn>,
    passive_fold_state: BTreeMap<String, (u64, bool)>,
    passive_peer_outcomes: BTreeMap<String, Vec<(Instant, SilentFinishOutcome)>>,
    passive_observed_actors: std::collections::BTreeSet<String>,
    channel_reply_gen: BTreeMap<u64, u64>,
    channel_reply_gen_history: BTreeMap<u64, VecDeque<(u64, Option<u64>)>>,
    passive_progress: BTreeMap<String, (u64, String)>,
    push_actors: std::collections::BTreeSet<String>,
    sidecar_last_seen: Option<Instant>,
    sidecar_version: Option<String>,
    sidecar_conv_states: BTreeMap<String, (SidecarConvState, Instant)>,
    pub(super) sidecar_idle_since: BTreeMap<String, Instant>,
    sidecar_inflight_pushes: BTreeMap<(String, u64), PendingSidecarPush>,
    sidecar_target_models: BTreeMap<String, (Option<String>, String)>,
    pub(super) auto_reply_pushes: BTreeMap<String, VecDeque<PendingAutoReply>>,
    next_sidecar_cmd_id: u64,
    pending_sidecar_commands: VecDeque<SidecarCommandJob>,
    inflight_sidecar_commands: BTreeMap<u64, SidecarCommandWaiter>,
    pub(super) push_backoff: BTreeMap<String, (u32, Instant)>,
    next_gen: u64,
}

fn record_recent_item_locked(inner: &mut HubInner, item: &DesktopQueueItem) {
    if item.one_way_wakeup {
        return;
    }
    if !item.sender_is_bot {
        inner.unreplied_human_turns.insert(
            item.bot.clone(),
            UnrepliedHumanTurn {
                msg_id: item.msg_id,
                channel: item.channel,
                claimed_epoch: crate::live_trace::now_epoch_secs(),
                notified: false,
            },
        );
    }
    let buf = inner.recent_items.entry(item.bot.clone()).or_default();
    buf.retain(|existing| existing.msg_id != item.msg_id);
    buf.push_back(item.clone());
    while buf.len() > RECENT_DISPATCHED_CAP {
        buf.pop_front();
    }
}

fn rehydrate_persisted_in_flight_locked(inner: &mut HubInner, bot: &str, now: Instant) {
    let now_epoch = crate::live_trace::now_epoch_secs();
    let Some(q) = inner.queues.get(bot) else {
        return;
    };
    let Some(item) = q.in_flight(bot) else {
        return;
    };
    if item.one_way_wakeup {
        return;
    }
    if let Some(meta) = q.in_flight_auto_reply(bot)
        && meta.matched_user_step.is_none()
        && (item.received_epoch <= 0
            || now_epoch.saturating_sub(item.received_epoch) <= REHYDRATE_AUTO_REPLY_MAX_AGE_SECS)
    {
        let reply_gen_at_push = inner
            .channel_reply_gen
            .get(&meta.channel)
            .copied()
            .unwrap_or(0);
        let buf = inner.auto_reply_pushes.entry(bot.to_owned()).or_default();
        if !buf.iter().any(|e| e.msg_id == meta.msg_id) {
            while buf.len() >= AUTO_REPLY_PUSH_CAP_PER_ACTOR {
                buf.pop_front();
            }
            buf.push_back(PendingAutoReply {
                channel: meta.channel,
                msg_id: meta.msg_id,
                fingerprint: meta.fingerprint,
                prefix_fingerprint: meta.prefix_fingerprint,
                pushed_at: now,
                reply_gen_at_push,
                matched_step: None,
                reply_user_id: meta
                    .reply_user_id
                    .or((item.sender_id != 0).then_some(item.sender_id)),
                ping_owner_on_reply: meta.ping_owner_on_reply || item.ping_owner_on_reply,
            });
        }
    }
    if !item.sender_is_bot
        && item.received_epoch > 0
        && now_epoch.saturating_sub(item.received_epoch) <= UNREPLIED_GUARD_TTL_SECS
    {
        inner.unreplied_human_turns.insert(
            bot.to_owned(),
            UnrepliedHumanTurn {
                msg_id: item.msg_id,
                channel: item.channel,
                claimed_epoch: item.received_epoch,
                notified: false,
            },
        );
    }
}

/// Coordinates persistent queues, blocking `wait` consumers, 3s offline notices,
/// and 0-token `DesktopTraceSession` cards across all `desktop_pull` bots.
pub struct DesktopHub {
    pub(super) inner: Mutex<HubInner>,
    draining: AtomicBool,
    sidecar_signal: Arc<(Mutex<u64>, Condvar)>,
    actor_resolver: Option<ActorDisplayResolver>,
}

impl DesktopHub {
    pub fn new(queues: BTreeMap<String, DesktopQueue>) -> Self {
        let now = Instant::now();
        let bots: Vec<String> = queues.keys().cloned().collect();
        let mut inner = HubInner {
            queues,
            waiters: BTreeMap::new(),
            traces: BTreeMap::new(),
            trace_meta: BTreeMap::new(),
            trace_configs: BTreeMap::new(),
            recent_items: BTreeMap::new(),
            unreplied_human_turns: BTreeMap::new(),
            passive_fold_state: BTreeMap::new(),
            passive_peer_outcomes: BTreeMap::new(),
            passive_observed_actors: std::collections::BTreeSet::new(),
            channel_reply_gen: BTreeMap::new(),
            channel_reply_gen_history: BTreeMap::new(),
            passive_progress: BTreeMap::new(),
            push_actors: std::collections::BTreeSet::new(),
            sidecar_last_seen: None,
            sidecar_version: None,
            sidecar_conv_states: BTreeMap::new(),
            sidecar_idle_since: BTreeMap::new(),
            sidecar_inflight_pushes: BTreeMap::new(),
            sidecar_target_models: BTreeMap::new(),
            auto_reply_pushes: BTreeMap::new(),
            next_sidecar_cmd_id: 1,
            pending_sidecar_commands: VecDeque::new(),
            inflight_sidecar_commands: BTreeMap::new(),
            push_backoff: BTreeMap::new(),
            next_gen: 1,
        };
        for bot in bots {
            rehydrate_persisted_in_flight_locked(&mut inner, &bot, now);
        }
        Self {
            inner: Mutex::new(inner),
            draining: AtomicBool::new(false),
            sidecar_signal: Arc::new((Mutex::new(0), Condvar::new())),
            actor_resolver: None,
        }
    }

    pub fn notify_sidecar(&self) {
        let (lock, cvar) = &*self.sidecar_signal;
        if let Ok(mut generation) = lock.lock() {
            *generation = generation.saturating_add(1);
            cvar.notify_all();
        }
    }

    pub fn register_passive_observed_actor(&self, bot: &str) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.passive_observed_actors.insert(bot.to_owned());
        }
    }

    pub fn authoritative_idle_state(&self, actor: &str) -> Option<(bool, Instant)> {
        let inner = self.inner.lock().ok()?;
        let (st, ts) = inner.sidecar_conv_states.get(actor)?;
        if !st.reachable || ts.elapsed() > SIDECAR_CONV_STATE_TTL {
            return None;
        }
        Some((st.run_state == "RUN_STATE_IDLE", *ts))
    }

    pub fn set_push_actor(&self, bot: &str, is_push: bool) {
        if let Ok(mut inner) = self.inner.lock() {
            if is_push {
                inner.push_actors.insert(bot.to_owned());
            } else {
                inner.push_actors.remove(bot);
            }
        }
        self.notify_sidecar();
    }

    pub fn is_push_actor(&self, bot: &str) -> bool {
        self.inner
            .lock()
            .ok()
            .is_some_and(|inner| inner.push_actors.contains(bot))
    }

    pub fn is_sidecar_healthy(&self) -> bool {
        self.inner.lock().ok().is_some_and(|inner| {
            inner
                .sidecar_last_seen
                .is_some_and(|ts| ts.elapsed() <= SIDECAR_HEARTBEAT_TTL)
        })
    }

    pub fn sidecar_status_json(&self) -> Value {
        let Ok(inner) = self.inner.lock() else {
            return json!({"connected": false, "push_actors": []});
        };
        let last_seen_secs = inner.sidecar_last_seen.map(|ts| ts.elapsed().as_secs());
        let connected = last_seen_secs.is_some_and(|s| s <= SIDECAR_HEARTBEAT_TTL.as_secs());
        let push_actors: Vec<String> = inner.push_actors.iter().cloned().collect();
        let tracked = inner
            .sidecar_conv_states
            .values()
            .filter(|(_, ts)| ts.elapsed() <= SIDECAR_CONV_STATE_TTL)
            .count();
        let mut as_user_models = serde_json::Map::new();
        for (actor, (model, source)) in &inner.sidecar_target_models {
            as_user_models.insert(
                actor.clone(),
                json!({
                    "model": model,
                    "source": source,
                }),
            );
        }
        json!({
            "connected": connected,
            "last_seen_secs": last_seen_secs,
            "version": inner.sidecar_version,
            "push_actors": push_actors,
            "inflight_pushes": inner.sidecar_inflight_pushes.len(),
            "tracked_conversations": tracked,
            "as_user_models": as_user_models,
        })
    }

    fn record_sidecar_target_models_locked(inner: &mut HubInner, targets: &[SidecarWatchTarget]) {
        inner.sidecar_target_models.clear();
        for t in targets {
            if t.delivery == "push" && t.as_user_human {
                let source = t.as_user_model_source.clone().unwrap_or_else(|| {
                    if t.as_user_model.is_some() {
                        "explicit".to_owned()
                    } else {
                        "unresolved".to_owned()
                    }
                });
                inner
                    .sidecar_target_models
                    .insert(t.actor.clone(), (t.as_user_model.clone(), source));
            }
        }
    }

    fn sweep_stale_sidecar_pushes_locked(inner: &mut HubInner, now: Instant) {
        let expired: Vec<(String, u64)> = inner
            .sidecar_inflight_pushes
            .iter()
            .filter(|(_, p)| now.duration_since(p.claimed_at) >= SIDECAR_PUSH_ACK_TIMEOUT)
            .map(|(k, _)| k.clone())
            .collect();
        for key in expired {
            if let Some(pending) = inner.sidecar_inflight_pushes.remove(&key) {
                let actor = key.0.clone();
                if let Some(q) = inner.queues.get_mut(&actor) {
                    let _ = q.requeue_front(&actor, pending.item);
                }
                let prev_fails = inner.push_backoff.get(&actor).map_or(0, |(f, _)| *f);
                let step = PUSH_BACKOFF_STEPS_SECS
                    [(prev_fails as usize).min(PUSH_BACKOFF_STEPS_SECS.len() - 1)];
                inner.push_backoff.insert(
                    actor,
                    (
                        prev_fails.saturating_add(1),
                        now + Duration::from_secs(step),
                    ),
                );
            }
        }
    }

    fn drain_sidecar_batch_locked(
        &self,
        inner: &mut HubInner,
        targets: &[SidecarWatchTarget],
        locale: crate::i18n::Locale,
        now: Instant,
    ) -> Vec<SidecarDeliveryItem> {
        let mut batch = Vec::new();
        if self.is_draining() {
            return batch;
        }
        for target in targets {
            if batch.len() >= SIDECAR_POLL_MAX_BATCH {
                break;
            }
            if target.delivery != "push" {
                continue;
            }
            let actor = target.actor.as_str();
            if inner
                .sidecar_inflight_pushes
                .keys()
                .any(|(a, _)| a == actor)
            {
                continue;
            }
            if inner
                .push_backoff
                .get(actor)
                .is_some_and(|(_, retry_at)| now < *retry_at)
            {
                continue;
            }
            let has_pending = inner
                .queues
                .get(actor)
                .is_some_and(|q| q.pending_count(actor) > 0);
            if !has_pending {
                continue;
            }
            let actor_running = inner
                .sidecar_conv_states
                .get(actor)
                .is_some_and(|(st, ts)| {
                    st.reachable
                        && now.saturating_duration_since(*ts) <= SIDECAR_CONV_STATE_TTL
                        && matches!(
                            st.run_state.as_str(),
                            "RUN_STATE_RUNNING" | "RUN_STATE_CANCELLING"
                        )
                });
            let claimed = inner.queues.get_mut(actor).and_then(|q| {
                q.claim_next_push_with_policy(actor, !actor_running)
                    .ok()
                    .flatten()
            });
            if let Some((item, displaced)) = claimed {
                if let Some(prev) = displaced {
                    record_recent_item_locked(inner, &prev);
                }
                let (as_user, model) = if target.as_user_human && !item.one_way_wakeup {
                    let valid_model = target
                        .as_user_model
                        .as_deref()
                        .map(str::trim)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(str::to_owned);
                    if let Some(m) = valid_model {
                        (true, Some(m))
                    } else {
                        let _ = crate::daemon::emit(json!({
                            "sidecar_as_user_model_unresolved_fallback": true,
                            "actor": actor,
                            "conversation_id": target.conversation_id,
                            "msg_id": item.msg_id,
                        }));
                        (false, None)
                    }
                } else {
                    (false, None)
                };
                let (title, content) =
                    crate::daemon::sidecar::format_push_payload_with_mode(&item, locale, as_user);
                let msg_id = item.msg_id;
                let channel = item.channel;
                let one_way_wakeup = item.one_way_wakeup;
                let sender_label = item.sender_label.clone();
                inner.sidecar_idle_since.remove(actor);
                if as_user {
                    let reply_gen_at_push =
                        inner.channel_reply_gen.get(&channel).copied().unwrap_or(0);
                    let fp = normalize_inbound_fingerprint(&content);
                    let prefix_fingerprint = normalize_inbound_prefix_fingerprint(&content);
                    if let Some(queue) = inner.queues.get_mut(actor) {
                        let _ = queue.set_in_flight_auto_reply(
                            actor,
                            PersistedAutoReplyMeta {
                                msg_id,
                                channel,
                                fingerprint: fp,
                                prefix_fingerprint,
                                matched_user_step: None,
                                reply_user_id: (item.sender_id != 0).then_some(item.sender_id),
                                ping_owner_on_reply: item.ping_owner_on_reply,
                            },
                        );
                    }
                    let q = inner.auto_reply_pushes.entry(actor.to_owned()).or_default();
                    q.retain(|e| now.duration_since(e.pushed_at) <= AUTO_REPLY_PUSH_TTL);
                    while q.len() >= AUTO_REPLY_PUSH_CAP_PER_ACTOR {
                        q.pop_front();
                    }
                    q.push_back(PendingAutoReply {
                        channel,
                        msg_id,
                        fingerprint: fp,
                        prefix_fingerprint,
                        pushed_at: now,
                        reply_gen_at_push,
                        matched_step: None,
                        reply_user_id: (item.sender_id != 0).then_some(item.sender_id),
                        ping_owner_on_reply: item.ping_owner_on_reply,
                    });
                }
                inner.sidecar_inflight_pushes.insert(
                    (actor.to_owned(), msg_id),
                    PendingSidecarPush {
                        item,
                        conversation_id: target.conversation_id.clone(),
                        claimed_at: now,
                        as_user,
                    },
                );
                batch.push(SidecarDeliveryItem {
                    actor: actor.to_owned(),
                    conversation_id: target.conversation_id.clone(),
                    msg_id,
                    channel,
                    one_way_wakeup,
                    sender_label,
                    title,
                    content,
                    as_user,
                    model,
                });
            }
        }
        batch
    }

    pub fn sidecar_poll(
        &self,
        targets: &[SidecarWatchTarget],
        locale: crate::i18n::Locale,
        timeout: Duration,
        sidecar_version: Option<&str>,
        stopping: &AtomicBool,
    ) -> Value {
        self.sidecar_poll_with_resolver(
            || targets.to_vec(),
            locale,
            timeout,
            sidecar_version,
            stopping,
        )
    }

    pub fn sidecar_poll_with_resolver<F>(
        &self,
        mut resolve_targets: F,
        locale: crate::i18n::Locale,
        timeout: Duration,
        sidecar_version: Option<&str>,
        stopping: &AtomicBool,
    ) -> Value
    where
        F: FnMut() -> Vec<SidecarWatchTarget>,
    {
        let now = Instant::now();
        let start_gen = self.sidecar_signal.0.lock().map(|g| *g).unwrap_or(0);
        let initial_targets = resolve_targets();
        let (initial_items, initial_commands) = if let Ok(mut inner) = self.inner.lock() {
            inner.sidecar_last_seen = Some(now);
            if let Some(ver) = sidecar_version.map(str::trim).filter(|s| !s.is_empty()) {
                inner.sidecar_version = Some(ver.to_owned());
            }
            Self::record_sidecar_target_models_locked(&mut inner, &initial_targets);
            Self::sweep_stale_sidecar_pushes_locked(&mut inner, now);
            let items = self.drain_sidecar_batch_locked(&mut inner, &initial_targets, locale, now);
            let mut cmds = Vec::new();
            while cmds.len() < SIDECAR_POLL_MAX_BATCH {
                let Some(job) = inner.pending_sidecar_commands.pop_front() else {
                    break;
                };
                cmds.push(job);
            }
            (items, cmds)
        } else {
            (Vec::new(), Vec::new())
        };
        let (items, commands, watch_targets) = if !initial_items.is_empty()
            || !initial_commands.is_empty()
            || timeout.is_zero()
            || stopping.load(Ordering::Acquire)
        {
            (initial_items, initial_commands, initial_targets)
        } else {
            let (lock, cvar) = &*self.sidecar_signal;
            if let Ok(guard) = lock.lock() {
                let _ = cvar.wait_timeout_while(guard, timeout, |g| {
                    *g == start_gen && !stopping.load(Ordering::Acquire)
                });
            }
            let wake_now = Instant::now();
            let wake_targets = resolve_targets();
            if let Ok(mut inner) = self.inner.lock() {
                inner.sidecar_last_seen = Some(wake_now);
                Self::record_sidecar_target_models_locked(&mut inner, &wake_targets);
                Self::sweep_stale_sidecar_pushes_locked(&mut inner, wake_now);
                let items =
                    self.drain_sidecar_batch_locked(&mut inner, &wake_targets, locale, wake_now);
                let mut cmds = Vec::new();
                while cmds.len() < SIDECAR_POLL_MAX_BATCH {
                    let Some(job) = inner.pending_sidecar_commands.pop_front() else {
                        break;
                    };
                    cmds.push(job);
                }
                (items, cmds, wake_targets)
            } else {
                (Vec::new(), Vec::new(), wake_targets)
            }
        };
        json!({
            "ok": true,
            "daemon_version": crate::daemon::VERSION,
            "items": items,
            "commands": commands,
            "watch_targets": watch_targets,
        })
    }

    pub fn is_actor_running_authoritative(&self, actor: &str) -> bool {
        let Ok(inner) = self.inner.lock() else {
            return false;
        };
        let Some((st, ts)) = inner.sidecar_conv_states.get(actor) else {
            return false;
        };
        st.reachable
            && ts.elapsed() <= SIDECAR_CONV_STATE_TTL
            && matches!(
                st.run_state.as_str(),
                "RUN_STATE_RUNNING" | "RUN_STATE_CANCELLING"
            )
    }

    /// Dispatch a validated command through the connected Antigravity Sidecar
    /// and block up to `timeout` for its correlated result.
    pub fn execute_sidecar_command(
        &self,
        command: SidecarCommandKind,
        timeout: Duration,
    ) -> std::result::Result<Value, String> {
        if !self.is_sidecar_healthy() {
            return Err("sidecar_offline".to_owned());
        }
        match &command {
            SidecarCommandKind::CreateConversation { prompt, .. } if prompt.trim().is_empty() => {
                return Err("empty_prompt".to_owned());
            }
            SidecarCommandKind::UpdateConversation {
                title, archived, ..
            } if title.is_none() && archived.is_none() => {
                return Err("empty_annotations".to_owned());
            }
            _ => {}
        }
        let waiter: SidecarCommandWaiter = Arc::new((Mutex::new(None), Condvar::new()));
        let cmd_id = {
            let Ok(mut inner) = self.inner.lock() else {
                return Err("desktop_hub_lock".to_owned());
            };
            if inner.pending_sidecar_commands.len() >= SIDECAR_COMMAND_QUEUE_CAP {
                return Err("sidecar_command_queue_full".to_owned());
            }
            let id = inner.next_sidecar_cmd_id;
            inner.next_sidecar_cmd_id = inner.next_sidecar_cmd_id.saturating_add(1);
            inner.pending_sidecar_commands.push_back(SidecarCommandJob {
                cmd_id: id,
                command,
            });
            inner
                .inflight_sidecar_commands
                .insert(id, Arc::clone(&waiter));
            id
        };
        self.notify_sidecar();

        let (lock, cvar) = &*waiter;
        let deadline = Instant::now() + timeout;
        let mut guard = match lock.lock() {
            Ok(g) => g,
            Err(_) => return Err("sidecar_wait_lock".to_owned()),
        };
        while guard.is_none() {
            let now = Instant::now();
            if now >= deadline {
                if let Ok(mut inner) = self.inner.lock() {
                    inner.inflight_sidecar_commands.remove(&cmd_id);
                    inner
                        .pending_sidecar_commands
                        .retain(|job| job.cmd_id != cmd_id);
                }
                return Err("sidecar_command_timeout".to_owned());
            }
            let rem = deadline.saturating_duration_since(now);
            guard = match cvar.wait_timeout(guard, rem) {
                Ok((g, _)) => g,
                Err(_) => return Err("sidecar_wait_lock".to_owned()),
            };
        }
        guard
            .take()
            .unwrap_or_else(|| Err("sidecar_command_failed".to_owned()))
    }

    pub fn complete_sidecar_command(
        &self,
        cmd_id: u64,
        ok: bool,
        error: Option<String>,
        payload: Option<Value>,
    ) -> Value {
        let waiter = {
            let Ok(mut inner) = self.inner.lock() else {
                return json!({"ok": false, "error": "desktop_hub_lock"});
            };
            inner.sidecar_last_seen = Some(Instant::now());
            inner.inflight_sidecar_commands.remove(&cmd_id)
        };
        if let Some(w) = waiter {
            let (lock, cvar) = &*w;
            if let Ok(mut slot) = lock.lock() {
                *slot = Some(if ok {
                    Ok(payload.unwrap_or_else(|| json!({})))
                } else {
                    Err(error.unwrap_or_else(|| "sidecar_command_failed".to_owned()))
                });
                cvar.notify_all();
            }
            json!({"ok": true})
        } else {
            json!({"ok": true, "stale": true})
        }
    }

    pub fn sidecar_ack(&self, actor: &str, msg_id: u64, ok: bool, error: Option<&str>) -> Value {
        let now = Instant::now();
        let (resp, emit_payload, displaced_trace) = {
            let Ok(mut inner) = self.inner.lock() else {
                return json!({"ok": false, "error": "desktop_hub_lock"});
            };
            inner.sidecar_last_seen = Some(now);
            let Some(pending) = inner
                .sidecar_inflight_pushes
                .remove(&(actor.to_owned(), msg_id))
            else {
                return json!({"ok": true, "stale": true});
            };
            if ok {
                inner.push_backoff.remove(actor);
                inner.sidecar_idle_since.remove(actor);
                record_recent_item_locked(&mut inner, &pending.item);
                let displaced = if pending.item.one_way_wakeup
                    && inner.passive_observed_actors.contains(actor)
                {
                    inner.trace_configs.remove(&format!("{actor}:{msg_id}"));
                    None
                } else {
                    self.start_trace_locked(&mut inner, &pending.item)
                };
                (
                    json!({"ok": true}),
                    json!({
                        "desktop_pushed": msg_id,
                        "bot": actor,
                        "conversation": pending.conversation_id,
                        "one_way_wakeup": pending.item.one_way_wakeup,
                        "as_user": pending.as_user,
                    }),
                    displaced,
                )
            } else {
                if let Some(q) = inner.auto_reply_pushes.get_mut(actor) {
                    q.retain(|e| !(e.msg_id == msg_id && e.matched_step.is_none()));
                }
                if let Some(q) = inner.queues.get_mut(actor) {
                    let _ = q.requeue_front(actor, pending.item);
                }
                let prev_fails = inner.push_backoff.get(actor).map_or(0, |(f, _)| *f);
                let step = PUSH_BACKOFF_STEPS_SECS
                    [(prev_fails as usize).min(PUSH_BACKOFF_STEPS_SECS.len() - 1)];
                inner.push_backoff.insert(
                    actor.to_owned(),
                    (
                        prev_fails.saturating_add(1),
                        now + Duration::from_secs(step),
                    ),
                );
                (
                    json!({"ok": true, "requeued": true}),
                    json!({
                        "desktop_push_failed": msg_id,
                        "bot": actor,
                        "error": error.unwrap_or("unknown"),
                    }),
                    None,
                )
            }
        };
        finish_displaced_trace(displaced_trace);
        let _ = crate::daemon::emit(emit_payload);
        crate::daemon::cockpit::notify_cockpit_dirty();
        resp
    }

    pub fn match_pushed_inbound_user_input(
        &self,
        actor: &str,
        step_index: u64,
        fingerprint: u64,
    ) -> Option<(u64, u64, u64)> {
        self.match_pushed_inbound_user_input_ex(actor, step_index, fingerprint, None)
    }

    pub fn match_pushed_inbound_user_input_ex(
        &self,
        actor: &str,
        step_index: u64,
        fingerprint: u64,
        truncated_prefix_fp: Option<u64>,
    ) -> Option<(u64, u64, u64)> {
        self.match_pushed_inbound_user_input_with_sender(
            actor,
            step_index,
            fingerprint,
            truncated_prefix_fp,
        )
        .map(|(msg_id, channel, reply_gen, _)| (msg_id, channel, reply_gen))
    }

    pub fn match_pushed_inbound_user_input_with_sender(
        &self,
        actor: &str,
        step_index: u64,
        fingerprint: u64,
        truncated_prefix_fp: Option<u64>,
    ) -> Option<(u64, u64, u64, Option<u64>)> {
        let now = Instant::now();
        let mut inner = self.inner.lock().ok()?;
        let q = inner.auto_reply_pushes.get_mut(actor)?;
        q.retain(|e| now.duration_since(e.pushed_at) <= AUTO_REPLY_PUSH_TTL);
        if let Some(existing) = q.iter().find(|e| e.matched_step == Some(step_index)) {
            return Some((
                existing.msg_id,
                existing.channel,
                existing.reply_gen_at_push,
                existing.reply_user_id,
            ));
        }
        let found_idx = q
            .iter()
            .position(|e| e.matched_step.is_none() && e.fingerprint == fingerprint)
            .or_else(|| {
                let pfp = truncated_prefix_fp?;
                q.iter().position(|e| {
                    e.matched_step.is_none()
                        && e.prefix_fingerprint.is_some_and(|(_, fp)| fp == pfp)
                })
            })?;
        let found = q.get_mut(found_idx)?;
        found.matched_step = Some(step_index);
        let msg_id = found.msg_id;
        let channel = found.channel;
        let reply_gen_at_push = found.reply_gen_at_push;
        let reply_user_id = found.reply_user_id;
        if let Some(queue) = inner.queues.get_mut(actor) {
            let _ = queue.set_in_flight_matched_user_step(actor, msg_id, step_index);
        }
        Some((msg_id, channel, reply_gen_at_push, reply_user_id))
    }

    pub(crate) fn should_ping_owner_on_reply(&self, actor: &str, msg_id: u64) -> bool {
        let Ok(inner) = self.inner.lock() else {
            return false;
        };
        if inner.auto_reply_pushes.get(actor).is_some_and(|q| {
            q.iter()
                .any(|e| e.msg_id == msg_id && e.ping_owner_on_reply)
        }) {
            return true;
        }
        inner
            .queues
            .get(actor)
            .and_then(|q| q.in_flight(actor))
            .is_some_and(|it| it.msg_id == msg_id && it.ping_owner_on_reply)
    }

    pub fn sidecar_report_states(&self, states: Vec<SidecarConvState>) -> Value {
        self.sidecar_report_states_with_settled(states).0
    }

    pub fn sidecar_report_states_with_settled(
        &self,
        states: Vec<SidecarConvState>,
    ) -> (Value, Vec<String>) {
        let now = Instant::now();
        let mut dirty = false;
        let mut should_wake_sidecar = false;
        let mut settled_actors: Vec<String> = Vec::new();
        let mut settled_traces: Vec<(DesktopTraceSession, ActiveTraceMeta)> = Vec::new();
        let mut finished_dead_traces: Vec<DesktopTraceSession> = Vec::new();
        let mut settled_orphans: Vec<(String, u64)> = Vec::new();
        let now_epoch = crate::live_trace::now_epoch_secs();
        if let Ok(mut inner) = self.inner.lock() {
            inner.sidecar_last_seen = Some(now);
            for st in states {
                let actor = st.actor.clone();
                let prev_run_state = inner
                    .sidecar_conv_states
                    .get(&actor)
                    .map(|(old, _)| old.run_state.clone());
                let state_changed = prev_run_state.as_deref() != Some(st.run_state.as_str());
                if state_changed {
                    dirty = true;
                }
                let finished_one_way = prev_run_state.as_deref() == Some("RUN_STATE_RUNNING")
                    && st.run_state == "RUN_STATE_IDLE";
                let is_idle_reachable = st.reachable && st.run_state == "RUN_STATE_IDLE";
                if finished_one_way && st.reachable {
                    settled_actors.push(actor.clone());
                }
                let idle_since = if is_idle_reachable {
                    Some(*inner.sidecar_idle_since.entry(actor.clone()).or_insert(now))
                } else {
                    inner.sidecar_idle_since.remove(&actor);
                    None
                };
                if is_idle_reachable
                    && (state_changed || finished_one_way)
                    && inner
                        .queues
                        .get(&actor)
                        .is_some_and(|q| q.pending_count(&actor) > 0)
                {
                    should_wake_sidecar = true;
                }
                let is_running_now = st.reachable
                    && matches!(
                        st.run_state.as_str(),
                        "RUN_STATE_RUNNING" | "RUN_STATE_CANCELLING"
                    );
                inner.sidecar_conv_states.insert(actor.clone(), (st, now));
                if let Some(sess) = inner.traces.get(&actor) {
                    sess.set_sidecar_running(is_running_now);
                }
                let should_settle_trace = is_idle_reachable
                    && inner.trace_meta.get(&actor).is_some_and(|m| {
                        m.one_way_wakeup
                            && (finished_one_way
                                || now.saturating_duration_since(m.started_at)
                                    >= ONE_WAY_IDLE_SETTLE_GRACE)
                    });
                if should_settle_trace
                    && let (Some(sess), Some(meta)) =
                        (inner.traces.remove(&actor), inner.trace_meta.remove(&actor))
                {
                    settled_traces.push((sess, meta));
                }
                if inner.traces.get(&actor).is_some_and(|s| !s.is_active()) {
                    if let Some(dead) = inner.traces.remove(&actor) {
                        finished_dead_traces.push(dead);
                    }
                    inner.trace_meta.remove(&actor);
                    dirty = true;
                }
                if let Some(idle_at) = idle_since
                    && inner.push_actors.contains(&actor)
                    && now.saturating_duration_since(idle_at) >= ORPHAN_IN_FLIGHT_IDLE_GRACE
                    && !inner
                        .traces
                        .get(&actor)
                        .is_some_and(DesktopTraceSession::is_active)
                    && !inner
                        .sidecar_inflight_pushes
                        .keys()
                        .any(|(a, _)| a == &actor)
                {
                    if let Some(q) = inner.auto_reply_pushes.get_mut(&actor) {
                        q.retain(|e| now.duration_since(e.pushed_at) <= AUTO_REPLY_PUSH_TTL);
                    }
                    let orphan_id = inner
                        .queues
                        .get(&actor)
                        .and_then(|q| q.in_flight(&actor))
                        .filter(|item| {
                            item.received_epoch <= 0
                                || now_epoch.saturating_sub(item.received_epoch)
                                    >= ORPHAN_IN_FLIGHT_IDLE_GRACE.as_secs() as i64
                        })
                        .filter(|item| {
                            !inner
                                .auto_reply_pushes
                                .get(&actor)
                                .is_some_and(|q| q.iter().any(|e| e.msg_id == item.msg_id))
                        })
                        .map(|item| item.msg_id);
                    if let Some(mid) = orphan_id
                        && let Some(q) = inner.queues.get_mut(&actor)
                        && q.complete_in_flight(&actor, Some(mid))
                            .ok()
                            .flatten()
                            .is_some()
                    {
                        if inner
                            .unreplied_human_turns
                            .get(&actor)
                            .is_some_and(|u| u.msg_id == mid)
                        {
                            inner.unreplied_human_turns.remove(&actor);
                        }
                        dirty = true;
                        settled_orphans.push((actor, mid));
                    }
                }
            }
        }
        drop(finished_dead_traces);
        for (actor, mid) in settled_orphans {
            let _ = crate::daemon::emit(json!({
                "desktop_orphan_in_flight_settled": mid,
                "actor": actor,
            }));
        }
        for (sess, meta) in settled_traces {
            crate::daemon::cockpit::clear_stale_failure_for_channel(meta.channel.get());
            if let Some((card_id, summary, silent_receipt)) = sess.finish_with_receipt(true) {
                if let Some(ref receipt) = silent_receipt {
                    let _ = meta.api.trace_collapse_v2(
                        meta.channel,
                        meta.orig_msg_id,
                        card_id,
                        receipt,
                    );
                } else {
                    let _ =
                        meta.api
                            .trace_delete_or_collapse_v2_by_id(meta.channel, card_id, &summary);
                }
                crate::daemon::trace_observer::unregister_global_trace(card_id.get());
            }
        }
        if should_wake_sidecar {
            self.notify_sidecar();
        }
        crate::daemon::telemetry::notify_work_idle_changed();
        if dirty {
            crate::daemon::cockpit::notify_cockpit_dirty();
        }
        (json!({"ok": true}), settled_actors)
    }

    pub fn with_actor_resolver(mut self, resolver: ActorDisplayResolver) -> Self {
        self.actor_resolver = Some(resolver);
        self
    }

    pub fn set_draining(&self, draining: bool) {
        self.draining.store(draining, Ordering::Release);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    /// Dynamically register a durable `DesktopQueue` for `bot` if absent,
    /// enabling zero-restart `clone adopt --desktop-actor`.
    pub fn ensure_queue(&self, bot: &str, queue_dir: &Path) -> Result<()> {
        let mut inner = self.inner.lock().map_err(|_| "desktop_hub_lock")?;
        if inner.queues.contains_key(bot) {
            return Ok(());
        }
        let queue = DesktopQueue::open(queue_dir)?;
        inner.queues.insert(bot.to_owned(), queue);
        rehydrate_persisted_in_flight_locked(&mut inner, bot, Instant::now());
        Ok(())
    }

    /// Remove an idle dynamic clone queue from in-memory maps without touching
    /// on-disk queue data (so `clone revive` restores seamlessly).
    pub fn remove_queue_if_idle(&self, bot: &str) -> bool {
        let Ok(mut inner) = self.inner.lock() else {
            return false;
        };
        let Some(q) = inner.queues.get(bot) else {
            return false;
        };
        let is_busy = q.pending_count(bot) > 0
            || q.in_flight(bot).is_some()
            || inner
                .traces
                .get(bot)
                .is_some_and(DesktopTraceSession::is_active)
            || inner.waiters.contains_key(bot)
            || inner.sidecar_inflight_pushes.keys().any(|(a, _)| a == bot);
        if is_busy {
            return false;
        }
        inner.queues.remove(bot);
        inner.push_actors.remove(bot);
        inner.passive_observed_actors.remove(bot);
        inner.sidecar_conv_states.remove(bot);
        inner.push_backoff.remove(bot);
        inner.trace_meta.remove(bot);
        inner.trace_configs.remove(bot);
        inner.unreplied_human_turns.remove(bot);
        inner.passive_fold_state.remove(bot);
        inner.passive_peer_outcomes.remove(bot);
        inner.passive_progress.remove(bot);
        inner.recent_items.remove(bot);
        true
    }

    /// Wake idle waiting desktop consumers for any items queued durably while draining.
    pub fn deliver_pending_on_undrain(&self) {
        let mut displaced_traces = Vec::new();
        if let Ok(mut inner) = self.inner.lock() {
            let bots: Vec<String> = inner.waiters.keys().cloned().collect();
            for bot_key in bots {
                let can_claim = inner.queues.get(&bot_key).is_some_and(|q| {
                    q.in_flight(&bot_key).is_none() && q.pending_count(&bot_key) > 0
                });
                if !can_claim {
                    continue;
                }
                let Some(waiter) = inner.waiters.remove(&bot_key) else {
                    continue;
                };
                let claimed = inner
                    .queues
                    .get_mut(&bot_key)
                    .and_then(|q| q.claim_next(&bot_key).ok().flatten());
                if let Some(item) = claimed {
                    let fallback = item.clone();
                    record_recent_item_locked(&mut inner, &item);
                    if let Some(d) = self.start_trace_locked(&mut inner, &item) {
                        displaced_traces.push(d);
                    }
                    if !notify_waiter(&waiter.signal, WaitOutcome::Delivered(Box::new(item)))
                        && let Some(q) = inner.queues.get_mut(&bot_key)
                    {
                        let _ = q.requeue_front(&bot_key, fallback);
                    }
                } else {
                    inner.waiters.insert(bot_key, waiter);
                }
            }
        }
        for d in displaced_traces {
            finish_displaced_trace(Some(d));
        }
        self.notify_sidecar();
    }

    pub fn bump_passive_fold(&self, bot: &str) {
        self.bump_passive_fold_with_reply(bot, true);
    }

    pub fn bump_passive_fold_with_reply(&self, bot: &str, replied_in_channel: bool) {
        if let Ok(mut inner) = self.inner.lock() {
            let next = inner
                .passive_fold_state
                .get(bot)
                .map(|(g, _)| g.saturating_add(1))
                .unwrap_or(1);
            inner
                .passive_fold_state
                .insert(bot.to_owned(), (next, replied_in_channel));
        }
    }

    pub fn passive_fold_state(&self, bot: &str) -> (u64, bool) {
        self.inner
            .lock()
            .ok()
            .and_then(|inner| inner.passive_fold_state.get(bot).copied())
            .unwrap_or((0, true))
    }

    pub fn bump_channel_reply_gen(&self, channel_id: u64) {
        self.bump_channel_reply_gen_for(channel_id, None);
    }

    pub fn bump_channel_reply_gen_for(&self, channel_id: u64, target_msg_id: Option<u64>) {
        if let Ok(mut inner) = self.inner.lock() {
            let entry = inner.channel_reply_gen.entry(channel_id).or_insert(0);
            *entry = entry.saturating_add(1);
            let next_gen = *entry;
            let hist = inner
                .channel_reply_gen_history
                .entry(channel_id)
                .or_default();
            while hist.len() >= MAX_REPLY_GEN_HISTORY_PER_CHANNEL {
                hist.pop_front();
            }
            hist.push_back((next_gen, target_msg_id));
        }
    }

    pub fn has_manual_reply_since(
        &self,
        channel_id: u64,
        since_gen: u64,
        for_msg_id: Option<u64>,
    ) -> bool {
        let Ok(inner) = self.inner.lock() else {
            return true;
        };
        let cur = inner
            .channel_reply_gen
            .get(&channel_id)
            .copied()
            .unwrap_or(0);
        if cur <= since_gen {
            return false;
        }
        let Some(target) = for_msg_id else {
            return true;
        };
        let Some(hist) = inner.channel_reply_gen_history.get(&channel_id) else {
            return true;
        };
        let Some(&(oldest_gen, _)) = hist.front() else {
            return true;
        };
        // Fail closed if the bounded ring evicted entries after `since_gen`.
        if oldest_gen > since_gen.saturating_add(1) {
            return true;
        }
        hist.iter()
            .filter(|(g, _)| *g > since_gen)
            .any(|(_, tid)| tid.is_none() || *tid == Some(target))
    }

    pub fn channel_reply_gen(&self, channel_id: u64) -> u64 {
        self.inner
            .lock()
            .ok()
            .and_then(|inner| inner.channel_reply_gen.get(&channel_id).copied())
            .unwrap_or(0)
    }

    pub fn passive_progress(&self, bot: &str) -> Option<(u64, String)> {
        self.inner
            .lock()
            .ok()
            .and_then(|inner| inner.passive_progress.get(bot).cloned())
    }

    pub fn record_peer_send_outcome(&self, actor: &str, to: &str, intent: &str, is_silent: bool) {
        let outcome = match intent {
            "dispatch" | "followup" => {
                if is_silent {
                    SilentFinishOutcome::RelayedTo {
                        target: to.to_owned(),
                    }
                } else {
                    SilentFinishOutcome::DispatchedWithReceipt
                }
            }
            "handback" | "notify" | "escalate" => SilentFinishOutcome::RepliedSilentlyTo {
                target: to.to_owned(),
            },
            _ => return,
        };
        const TTL: Duration = Duration::from_secs(300);
        const MAX_PER_ACTOR: usize = 16;
        let now = Instant::now();
        if let Ok(mut inner) = self.inner.lock() {
            let buf = inner
                .passive_peer_outcomes
                .entry(actor.to_owned())
                .or_default();
            buf.retain(|(ts, _)| now.saturating_duration_since(*ts) <= TTL);
            buf.push((now, outcome));
            if buf.len() > MAX_PER_ACTOR {
                let drop_n = buf.len() - MAX_PER_ACTOR;
                buf.drain(..drop_n);
            }
        }
    }

    pub fn take_passive_peer_outcomes(&self, actor: &str) -> Vec<SilentFinishOutcome> {
        const TTL: Duration = Duration::from_secs(300);
        let now = Instant::now();
        self.inner
            .lock()
            .ok()
            .and_then(|mut inner| inner.passive_peer_outcomes.remove(actor))
            .map(|buf| {
                buf.into_iter()
                    .filter(|(ts, _)| now.saturating_duration_since(*ts) <= TTL)
                    .map(|(_, o)| o)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn enqueue_inbound(
        self: &Arc<Self>,
        item: DesktopQueueItem,
        api: Arc<DiscordPreview>,
        transcript_path: Option<PathBuf>,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        offline_delay: Duration,
    ) -> Result<bool> {
        let Some(trace_ch) = Id::new(item.trace_channel) else {
            return Err("desktop_trace_channel");
        };
        let _ = api.trigger_typing(trace_ch);

        let bot_key = item.bot.clone();
        let msg_id = item.msg_id;
        let orig_id = Id::new(msg_id);
        let standalone = item.deliver_to_home && item.is_collab;

        let (delivered_now, displaced_trace) = {
            let mut inner = self.inner.lock().map_err(|_| "desktop_hub_lock")?;
            let q = inner
                .queues
                .get_mut(&bot_key)
                .ok_or("desktop_bot_unknown")?;
            let Some(enqueued) = q.enqueue(item)? else {
                return Ok(false);
            };
            inner.trace_configs.insert(
                format!("{bot_key}:{msg_id}"),
                TraceConfig {
                    api: Arc::clone(&api),
                    transcript_path: transcript_path.clone(),
                    workspace_root: workspace_root.clone(),
                    header_note: header_note.clone(),
                },
            );
            if let Some(waiter) = inner.waiters.remove(&bot_key) {
                let claimed = inner
                    .queues
                    .get_mut(&bot_key)
                    .ok_or("desktop_bot_unknown")?
                    .claim_next(&bot_key)?;
                if let Some(claimed) = claimed {
                    if notify_waiter(
                        &waiter.signal,
                        WaitOutcome::Delivered(Box::new(claimed.clone())),
                    ) {
                        record_recent_item_locked(&mut inner, &claimed);
                        let displaced = if orig_id.is_some() {
                            self.start_trace_locked(&mut inner, &claimed)
                        } else {
                            None
                        };
                        (true, displaced)
                    } else {
                        if let Some(q) = inner.queues.get_mut(&bot_key) {
                            let _ = q.requeue_front(&bot_key, claimed);
                        }
                        (false, None)
                    }
                } else {
                    inner.waiters.insert(bot_key.clone(), waiter);
                    (false, None)
                }
            } else {
                let _ = enqueued;
                (false, None)
            }
        };
        finish_displaced_trace(displaced_trace);

        if !delivered_now {
            let skip_offline_notice = self.inner.lock().ok().is_some_and(|inner| {
                inner.push_actors.contains(&bot_key)
                    && inner
                        .sidecar_last_seen
                        .is_some_and(|ts| ts.elapsed() <= SIDECAR_HEARTBEAT_TTL)
            });
            if skip_offline_notice {
                self.notify_sidecar();
                return Ok(true);
            }
            let hub = Arc::clone(self);
            let bot_bg = bot_key.clone();
            let transcript_bg = transcript_path.clone();
            thread::spawn(move || {
                let deadline = Instant::now() + offline_delay;
                while Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(100));
                    if let Ok(inner) = hub.inner.lock()
                        && inner
                            .queues
                            .get(&bot_bg)
                            .is_none_or(|q| !q.has_pending(&bot_bg, msg_id))
                    {
                        return;
                    }
                }
                let should_post = hub
                    .inner
                    .lock()
                    .ok()
                    .map(|inner| {
                        let still_pending = inner
                            .queues
                            .get(&bot_bg)
                            .is_some_and(|q| q.has_pending(&bot_bg, msg_id));
                        let sidecar_ok = inner.push_actors.contains(&bot_bg)
                            && inner
                                .sidecar_last_seen
                                .is_some_and(|ts| ts.elapsed() <= SIDECAR_HEARTBEAT_TTL);
                        let waiter_online = inner.waiters.contains_key(&bot_bg) || sidecar_ok;
                        let in_flight_busy = inner
                            .queues
                            .get(&bot_bg)
                            .is_some_and(|q| q.in_flight(&bot_bg).is_some());
                        should_post_offline_notice(still_pending, waiter_online, in_flight_busy)
                    })
                    .unwrap_or(false);
                if !should_post {
                    return;
                }
                let Some(orig) = Id::new(msg_id) else {
                    return;
                };
                let loc = crate::i18n::process_locale();
                let notice = if is_transcript_recently_active(
                    transcript_bg.as_deref(),
                    TRANSCRIPT_ACTIVE_WINDOW,
                ) {
                    crate::i18n::busy_queued_notice(loc)
                } else {
                    crate::i18n::offline_queued_notice(loc)
                };
                let notice_v2 = crate::components_v2::collapsed_subtext(notice);
                let posted = if standalone {
                    api.trace_post_standalone_v2_with_components(trace_ch, orig, &notice_v2)
                } else {
                    api.trace_post_v2_with_components(trace_ch, orig, &notice_v2)
                };
                if let Some(card) = posted
                    && let Ok(mut inner) = hub.inner.lock()
                    && let Some(q) = inner.queues.get_mut(&bot_bg)
                {
                    let _ = q.set_trace_card(&bot_bg, msg_id, card.get(), true);
                }
            });
        }

        Ok(true)
    }

    /// Enqueue a local sentinel / internal notification directly to a `desktop_pull`
    /// bot without triggering Discord typing or eager trace-card reply anchors.
    pub fn enqueue_local_notify(&self, item: DesktopQueueItem) -> Result<bool> {
        self.enqueue_local_notify_inner(item, None)
    }

    /// Enqueue a local notification with lazy `transcript.jsonl` watching so real
    /// tool activity automatically opens a standalone `LiveTraceCard` in the home channel.
    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_local_notify_traced(
        &self,
        item: DesktopQueueItem,
        api: Arc<DiscordPreview>,
        transcript_path: Option<PathBuf>,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
    ) -> Result<bool> {
        self.enqueue_local_notify_inner(
            item,
            Some(TraceConfig {
                api,
                transcript_path,
                workspace_root,
                header_note,
            }),
        )
    }

    fn enqueue_local_notify_inner(
        &self,
        item: DesktopQueueItem,
        trace_cfg: Option<TraceConfig>,
    ) -> Result<bool> {
        let bot_key = item.bot.clone();
        let msg_id = item.msg_id;
        let mut inner = self.inner.lock().map_err(|_| "desktop_hub_lock")?;
        let enqueued = {
            let q = inner
                .queues
                .get_mut(&bot_key)
                .ok_or("desktop_bot_unknown")?;
            q.enqueue(item)?
        };
        if enqueued.is_none() {
            return Ok(false);
        }
        if let Some(cfg) = trace_cfg {
            inner
                .trace_configs
                .insert(format!("{bot_key}:{msg_id}"), cfg);
        }
        if !self.is_draining()
            && let Some(waiter) = inner.waiters.remove(&bot_key)
        {
            let claimed = inner
                .queues
                .get_mut(&bot_key)
                .ok_or("desktop_bot_unknown")?
                .claim_next(&bot_key)?;
            if let Some(claimed) = claimed {
                let displaced = self.start_trace_locked(&mut inner, &claimed);
                if notify_waiter(&waiter.signal, WaitOutcome::Delivered(Box::new(claimed))) {
                    drop(inner);
                    finish_displaced_trace(displaced);
                    return Ok(true);
                }
                drop(inner);
                finish_displaced_trace(displaced);
                return Ok(false);
            } else {
                inner.waiters.insert(bot_key, waiter);
            }
        }
        drop(inner);
        self.notify_sidecar();
        Ok(false)
    }

    pub fn wait_for_next(
        &self,
        bot: &str,
        replace: bool,
        timeout: Option<Duration>,
        stopping: &AtomicBool,
    ) -> Result<Value> {
        self.bump_passive_fold_with_reply(bot, false);
        let (stale_turn, orphan_trace, displaced_trace, next_step) = {
            let mut inner = self.inner.lock().map_err(|_| "desktop_hub_lock")?;
            if !inner.queues.contains_key(bot) {
                return Err("desktop_bot_unknown");
            }
            if let Some(prev) = inner.waiters.remove(bot) {
                if !replace {
                    inner.waiters.insert(bot.to_owned(), prev);
                    return Err("waiter_already_active");
                }
                let _ = notify_waiter(&prev.signal, WaitOutcome::Replaced);
            }
            let stale_turn = self.take_in_flight_locked(&mut inner, bot)?;
            let orphan_trace = if stale_turn.is_none() {
                inner.traces.remove(bot).zip(inner.trace_meta.remove(bot))
            } else {
                None
            };
            let claimed = if self.is_draining() {
                None
            } else {
                inner
                    .queues
                    .get_mut(bot)
                    .ok_or("desktop_bot_unknown")?
                    .claim_next(bot)?
            };
            if let Some(item) = claimed {
                record_recent_item_locked(&mut inner, &item);
                let displaced = self.start_trace_locked(&mut inner, &item);
                (
                    stale_turn,
                    orphan_trace,
                    displaced,
                    Ok(json!({"ok": true, "item": item})),
                )
            } else {
                let signal = Arc::new((Mutex::new(WaitOutcome::Pending), Condvar::new()));
                let generation = inner.next_gen;
                inner.next_gen = inner.next_gen.saturating_add(1);
                inner.waiters.insert(
                    bot.to_owned(),
                    ActiveWaiter {
                        generation,
                        signal: Arc::clone(&signal),
                    },
                );
                (stale_turn, orphan_trace, None, Err((generation, signal)))
            }
        };

        finish_displaced_trace(displaced_trace);
        if let Some((item, Some(sess), api)) = stale_turn {
            let _ = finish_trace_session(&item, sess, api, true, false);
        } else if let Some((sess, meta)) = orphan_trace
            && let Some((card_id, summary, silent_receipt)) = sess.finish_with_receipt(true)
        {
            if let Some(ref receipt) = silent_receipt {
                let _ =
                    meta.api
                        .trace_collapse_v2(meta.channel, meta.orig_msg_id, card_id, receipt);
            } else {
                let _ = meta
                    .api
                    .trace_delete_or_collapse_v2_by_id(meta.channel, card_id, &summary);
            }
        }

        let (generation, signal) = match next_step {
            Ok(delivered) => return Ok(delivered),
            Err(wait_state) => wait_state,
        };

        // Zero-idle Condvar wait: no periodic polling while idle.
        let (lock, cvar) = &*signal;
        let mut guard = lock.lock().map_err(|_| "desktop_hub_lock")?;
        let outcome = if let Some(dur) = timeout {
            let (g, _) = cvar
                .wait_timeout_while(guard, dur, |o| {
                    matches!(o, WaitOutcome::Pending) && !stopping.load(Ordering::Acquire)
                })
                .map_err(|_| "desktop_hub_lock")?;
            guard = g;
            std::mem::replace(&mut *guard, WaitOutcome::Pending)
        } else {
            guard = cvar
                .wait_while(guard, |o| {
                    matches!(o, WaitOutcome::Pending) && !stopping.load(Ordering::Acquire)
                })
                .map_err(|_| "desktop_hub_lock")?;
            std::mem::replace(&mut *guard, WaitOutcome::Pending)
        };
        drop(guard);

        match outcome {
            WaitOutcome::Delivered(item) => Ok(json!({"ok": true, "item": item})),
            WaitOutcome::Replaced => Ok(json!({"ok": false, "error": "replaced"})),
            WaitOutcome::Stopping => {
                self.remove_waiter_if_gen(bot, generation);
                Ok(json!({"ok": false, "error": "stopping"}))
            }
            WaitOutcome::Pending => {
                self.remove_waiter_if_gen(bot, generation);
                if stopping.load(Ordering::Acquire) {
                    Ok(json!({"ok": false, "error": "stopping"}))
                } else {
                    Ok(json!({"ok": false, "error": "timeout"}))
                }
            }
        }
    }

    pub fn has_active_trace(&self, bot: &str) -> bool {
        self.inner.lock().ok().is_some_and(|inner| {
            inner
                .traces
                .get(bot)
                .is_some_and(DesktopTraceSession::is_active)
        })
    }

    fn remove_waiter_if_gen(&self, bot: &str, generation: u64) {
        if let Ok(mut inner) = self.inner.lock()
            && inner
                .waiters
                .get(bot)
                .is_some_and(|w| w.generation == generation)
        {
            inner.waiters.remove(bot);
        }
    }

    pub(super) fn start_trace_locked(
        &self,
        inner: &mut HubInner,
        item: &DesktopQueueItem,
    ) -> Option<(DesktopTraceSession, ActiveTraceMeta)> {
        let key = format!("{}:{}", item.bot, item.msg_id);
        let cfg = inner.trace_configs.remove(&key)?;
        if item.one_way_wakeup
            && inner
                .traces
                .get(&item.bot)
                .is_some_and(DesktopTraceSession::is_active)
            && inner
                .trace_meta
                .get(&item.bot)
                .is_some_and(|m| !m.one_way_wakeup)
        {
            return None;
        }
        let (Some(ch), Some(orig)) = (Id::new(item.trace_channel), Id::new(item.msg_id)) else {
            return None;
        };
        let displaced = inner
            .traces
            .remove(&item.bot)
            .zip(inner.trace_meta.remove(&item.bot));
        let lazy = item.one_way_wakeup;
        let standalone = lazy || (item.deliver_to_home && item.is_collab);
        let sess = DesktopTraceSession::start_with_actor_and_resolver(
            Arc::clone(&cfg.api),
            ch,
            orig,
            cfg.workspace_root.clone(),
            cfg.header_note.clone(),
            standalone,
            (!lazy)
                .then_some(item.trace_card_id.and_then(Id::new))
                .flatten(),
            cfg.transcript_path.clone(),
            lazy,
            item.bot.clone(),
            self.actor_resolver.clone(),
        );
        let init_running = inner
            .sidecar_conv_states
            .get(&item.bot)
            .filter(|(_, ts)| ts.elapsed() <= SIDECAR_CONV_STATE_TTL)
            .is_some_and(|(st, _)| {
                st.reachable
                    && matches!(
                        st.run_state.as_str(),
                        "RUN_STATE_RUNNING" | "RUN_STATE_CANCELLING"
                    )
            });
        sess.set_sidecar_running(init_running);
        inner.traces.insert(item.bot.clone(), sess);
        inner.trace_meta.insert(
            item.bot.clone(),
            ActiveTraceMeta {
                channel: ch,
                orig_msg_id: orig,
                api: Arc::clone(&cfg.api),
                one_way_wakeup: item.one_way_wakeup,
                started_at: Instant::now(),
            },
        );
        displaced
    }

    /// Finish any active trace session: delete on clean success (falling back
    /// to 1-line collapse if DELETE fails), or collapse on failure.
    pub fn finish_active_trace(&self, bot: &str, succeeded: bool) -> Option<(Id, Id, String)> {
        self.finish_active_trace_ex(bot, succeeded, true)
    }

    pub fn finish_active_trace_ex(
        &self,
        bot: &str,
        succeeded: bool,
        _delete_card: bool,
    ) -> Option<(Id, Id, String)> {
        let (sess, meta) = {
            let mut inner = self.inner.lock().ok()?;
            let sess = inner.traces.remove(bot)?;
            let meta = inner.trace_meta.remove(bot)?;
            (sess, meta)
        };
        let (card_id, summary) = sess.finish(succeeded)?;
        if succeeded {
            let _ = meta
                .api
                .trace_delete_or_collapse_v2_by_id(meta.channel, card_id, &summary);
        } else {
            let _ = meta
                .api
                .trace_collapse_v2(meta.channel, meta.orig_msg_id, card_id, &summary);
        }
        crate::daemon::trace_observer::unregister_global_trace(card_id.get());
        Some((meta.channel, card_id, summary))
    }

    /// Finish an active trace only when its channel matches `channel`: delete
    /// on clean success (collapse fallback), or collapse on failure.
    /// Prevents replies on another channel/thread from disturbing an unrelated trace.
    pub fn finish_active_trace_for_channel(
        &self,
        bot: &str,
        channel: Id,
        succeeded: bool,
    ) -> Option<(Id, Id, String)> {
        let (sess, meta) = {
            let mut inner = self.inner.lock().ok()?;
            if !inner
                .trace_meta
                .get(bot)
                .is_some_and(|m| m.channel == channel)
            {
                return None;
            }
            let sess = inner.traces.remove(bot)?;
            let meta = inner.trace_meta.remove(bot)?;
            (sess, meta)
        };
        let (card_id, summary) = sess.finish(succeeded)?;
        if succeeded {
            let _ = meta
                .api
                .trace_delete_or_collapse_v2_by_id(meta.channel, card_id, &summary);
        } else {
            let _ = meta
                .api
                .trace_collapse_v2(meta.channel, meta.orig_msg_id, card_id, &summary);
        }
        crate::daemon::trace_observer::unregister_global_trace(card_id.get());
        Some((meta.channel, card_id, summary))
    }

    /// Abort any active trace session and settle any `in_flight` queue entry bound
    /// to `channel` for `actor` when archiving a desktop-proxy Clone Thread.
    /// Never disturbs unrelated channels sharing the same desktop actor.
    pub fn abort_active_for_archive(
        &self,
        actor: &str,
        channel: u64,
        delete_card_if_open: bool,
    ) -> bool {
        let (removed_sess, removed_meta, cleared_any) = {
            let Ok(mut inner) = self.inner.lock() else {
                return false;
            };
            let mut cleared = false;
            let mut settled_in_flight = false;
            if let Some(q) = inner.queues.get_mut(actor)
                && let Some(item) = q.in_flight(actor)
                && (item.channel == channel || item.trace_channel == channel)
            {
                let mid = item.msg_id;
                let _ = q.complete_in_flight(actor, Some(mid));
                inner.trace_configs.remove(&format!("{actor}:{mid}"));
                settled_in_flight = true;
                cleared = true;
            }
            let trace_matches = inner
                .trace_meta
                .get(actor)
                .is_some_and(|m| m.channel.get() == channel);
            let (sess, meta) = if trace_matches || settled_in_flight {
                let s = inner.traces.remove(actor);
                let m = inner.trace_meta.remove(actor);
                if s.is_some() || m.is_some() {
                    cleared = true;
                }
                (s, m)
            } else {
                (None, None)
            };
            if inner
                .unreplied_human_turns
                .get(actor)
                .is_some_and(|u| u.channel == channel)
            {
                inner.unreplied_human_turns.remove(actor);
                cleared = true;
            }
            if let Some(q) = inner.auto_reply_pushes.get_mut(actor) {
                let before = q.len();
                q.retain(|e| e.channel != channel);
                if q.len() != before {
                    cleared = true;
                }
            }
            (sess, meta, cleared)
        };
        if let Some(sess) = removed_sess {
            let card_opt = sess.abort_for_archive();
            if delete_card_if_open && let (Some(card_id), Some(m)) = (card_opt, &removed_meta) {
                let _ = m.api.delete_message(m.channel, card_id);
            }
        }
        self.bump_passive_fold(actor);
        if cleared_any {
            self.notify_sidecar();
            crate::daemon::cockpit::notify_cockpit_dirty();
            crate::daemon::telemetry::notify_work_idle_changed();
        }
        cleared_any
    }

    #[cfg(test)]
    pub(crate) fn insert_test_trace(
        &self,
        actor: &str,
        channel: Id,
        orig_msg_id: Id,
        api: Arc<DiscordPreview>,
        sess: DesktopTraceSession,
    ) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.traces.insert(actor.to_owned(), sess);
            inner.trace_meta.insert(
                actor.to_owned(),
                ActiveTraceMeta {
                    channel,
                    orig_msg_id,
                    api,
                    one_way_wakeup: false,
                    started_at: Instant::now(),
                },
            );
        }
    }

    pub fn in_flight(&self, bot: &str) -> Option<DesktopQueueItem> {
        self.inner.lock().ok()?.queues.get(bot)?.in_flight(bot)
    }

    pub fn in_flight_auto_reply(&self, bot: &str) -> Option<PersistedAutoReplyMeta> {
        self.inner
            .lock()
            .ok()?
            .queues
            .get(bot)?
            .in_flight_auto_reply(bot)
    }

    /// Persist `matched_user_step` for an in-flight auto-reply item, creating
    /// metadata on demand when upgrading an active pre-WAL `in_flight` item.
    pub fn mark_in_flight_matched_user_step(
        &self,
        bot: &str,
        msg_id: u64,
        channel: u64,
        fingerprint: u64,
        prefix_fingerprint: Option<(usize, u64)>,
        step_index: u64,
    ) {
        if let Ok(mut inner) = self.inner.lock()
            && let Some(queue) = inner.queues.get_mut(bot)
        {
            if queue
                .in_flight_auto_reply(bot)
                .is_some_and(|m| m.msg_id == msg_id)
            {
                let _ = queue.set_in_flight_matched_user_step(bot, msg_id, step_index);
            } else {
                let reply_user_id = queue
                    .in_flight(bot)
                    .filter(|it| it.msg_id == msg_id && it.sender_id != 0)
                    .map(|it| it.sender_id);
                let ping_owner_on_reply = queue
                    .in_flight(bot)
                    .is_some_and(|it| it.msg_id == msg_id && it.ping_owner_on_reply);
                let _ = queue.set_in_flight_auto_reply(
                    bot,
                    PersistedAutoReplyMeta {
                        msg_id,
                        channel,
                        fingerprint,
                        prefix_fingerprint,
                        matched_user_step: Some(step_index),
                        reply_user_id,
                        ping_owner_on_reply,
                    },
                );
            }
        }
    }

    /// Resume a `DesktopTraceSession` for an already `in_flight` item after a
    /// daemon restart without displacing any newer active trace.
    #[allow(clippy::too_many_arguments)]
    pub fn resume_in_flight_trace(
        &self,
        item: &DesktopQueueItem,
        api: Arc<DiscordPreview>,
        workspace_root: Option<PathBuf>,
        transcript_path: Option<PathBuf>,
        existing_card: Option<Id>,
        seed: InitialTraceSeed,
        initial_tail_offset: Option<u64>,
    ) -> bool {
        let (Some(ch), Some(orig)) = (Id::new(item.trace_channel), Id::new(item.msg_id)) else {
            return false;
        };
        let resumed = {
            let Ok(mut inner) = self.inner.lock() else {
                return false;
            };
            if inner.traces.contains_key(&item.bot) {
                return false;
            }
            let matches_in_flight = inner
                .queues
                .get(&item.bot)
                .and_then(|q| q.in_flight(&item.bot))
                .is_some_and(|cur| cur.msg_id == item.msg_id);
            if !matches_in_flight {
                return false;
            }
            let standalone = item.deliver_to_home && item.is_collab;
            let header_note = seed.header_note.clone();
            let sess = DesktopTraceSession::start_resumed(
                Arc::clone(&api),
                ch,
                orig,
                workspace_root,
                header_note,
                standalone,
                existing_card,
                transcript_path,
                false,
                item.bot.clone(),
                self.actor_resolver.clone(),
                Some(seed),
                initial_tail_offset,
            );
            let init_running = inner
                .sidecar_conv_states
                .get(&item.bot)
                .filter(|(_, ts)| ts.elapsed() <= SIDECAR_CONV_STATE_TTL)
                .is_some_and(|(st, _)| {
                    st.reachable
                        && matches!(
                            st.run_state.as_str(),
                            "RUN_STATE_RUNNING" | "RUN_STATE_CANCELLING"
                        )
                });
            sess.set_sidecar_running(init_running);
            inner.traces.insert(item.bot.clone(), sess);
            inner.trace_meta.insert(
                item.bot.clone(),
                ActiveTraceMeta {
                    channel: ch,
                    orig_msg_id: orig,
                    api,
                    one_way_wakeup: false,
                    started_at: Instant::now(),
                },
            );
            true
        };
        if resumed {
            crate::daemon::cockpit::notify_cockpit_dirty();
            crate::daemon::telemetry::notify_work_idle_changed();
        }
        resumed
    }

    pub fn in_flight_items(&self) -> Vec<DesktopQueueItem> {
        let Ok(inner) = self.inner.lock() else {
            return Vec::new();
        };
        inner
            .queues
            .iter()
            .filter_map(|(bot, q)| q.in_flight(bot))
            .collect()
    }

    pub fn recent_item(&self, bot: &str, msg_id: u64) -> Option<DesktopQueueItem> {
        self.inner
            .lock()
            .ok()?
            .recent_items
            .get(bot)?
            .iter()
            .rev()
            .find(|i| i.msg_id == msg_id)
            .cloned()
    }

    pub fn bot_statuses(&self) -> Vec<Value> {
        let Ok(inner) = self.inner.lock() else {
            return Vec::new();
        };
        let sidecar_healthy = inner
            .sidecar_last_seen
            .is_some_and(|ts| ts.elapsed() <= SIDECAR_HEARTBEAT_TTL);
        inner
            .queues
            .iter()
            .map(|(bot, queue)| {
                let is_push = inner.push_actors.contains(bot);
                let fresh_state = inner
                    .sidecar_conv_states
                    .get(bot)
                    .filter(|(_, ts)| ts.elapsed() <= SIDECAR_CONV_STATE_TTL)
                    .map(|(st, _)| st);
                let run_state = fresh_state.map(|s| s.run_state.as_str());
                let conv_reachable = fresh_state.map(|s| s.reachable);
                let sidecar_running = fresh_state.is_some_and(|s| {
                    s.reachable
                        && matches!(
                            s.run_state.as_str(),
                            "RUN_STATE_RUNNING" | "RUN_STATE_CANCELLING"
                        )
                });
                let waiter_online = if is_push {
                    sidecar_healthy && conv_reachable.unwrap_or(true)
                } else {
                    inner.waiters.contains_key(bot)
                };
                json!({
                    "bot": bot,
                    "desktop_delivery": if is_push { "push" } else { "pull" },
                    "waiter_online": waiter_online,
                    "run_state": run_state,
                    "sidecar_running": sidecar_running,
                    "conv_reachable": conv_reachable,
                    "pending": queue.pending_count(bot),
                    "in_flight": queue.in_flight(bot).map(|i| i.msg_id),
                    "active_trace": inner.traces.get(bot).is_some_and(DesktopTraceSession::is_active),
                })
            })
            .collect()
    }

    pub fn push_progress(
        &self,
        bot: &str,
        for_msg: Option<u64>,
        text: &str,
    ) -> Result<&'static str> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Err("missing_text");
        }
        let mut inner = self.inner.lock().map_err(|_| "desktop_hub_lock")?;
        if !inner.queues.contains_key(bot) {
            return Err("desktop_bot_unknown");
        }
        let _ = for_msg;
        if let Some(sess) = inner.traces.get(bot) {
            sess.push_progress(trimmed);
            return Ok("explicit");
        }
        let prog_gen = inner.next_gen;
        inner.next_gen = inner.next_gen.saturating_add(1);
        inner
            .passive_progress
            .insert(bot.to_owned(), (prog_gen, trimmed.to_owned()));
        Ok("passive")
    }

    fn take_in_flight_locked(
        &self,
        inner: &mut HubInner,
        bot: &str,
    ) -> Result<Option<SettledInFlight>> {
        let Some(item) = inner
            .queues
            .get_mut(bot)
            .ok_or("desktop_bot_unknown")?
            .complete_in_flight(bot, None)?
        else {
            return Ok(None);
        };
        record_recent_item_locked(inner, &item);
        let sess = inner.traces.remove(bot);
        let meta = inner.trace_meta.remove(bot);
        let cfg = inner
            .trace_configs
            .remove(&format!("{bot}:{}", item.msg_id));
        crate::daemon::cockpit::notify_cockpit_dirty();
        crate::daemon::telemetry::notify_work_idle_changed();
        Ok(Some((
            item,
            sess,
            meta.map(|m| m.api).or_else(|| cfg.map(|c| c.api)),
        )))
    }

    pub fn complete_turn(
        &self,
        bot: &str,
        msg_id: Option<u64>,
        succeeded: bool,
    ) -> Option<(Id, Id, String)> {
        self.complete_turn_ex(bot, msg_id, succeeded, true)
    }

    pub fn complete_turn_ex(
        &self,
        bot: &str,
        msg_id: Option<u64>,
        succeeded: bool,
        replied_in_channel: bool,
    ) -> Option<(Id, Id, String)> {
        let (item, trace_sess, api) = {
            let mut inner = self.inner.lock().ok()?;
            let q = inner.queues.get_mut(bot)?;
            let item = q.complete_in_flight(bot, msg_id).ok().flatten()?;
            if succeeded
                && inner
                    .unreplied_human_turns
                    .get(bot)
                    .is_some_and(|u| u.msg_id == item.msg_id)
            {
                inner.unreplied_human_turns.remove(bot);
            }
            let sess = inner.traces.remove(bot);
            let meta = inner.trace_meta.remove(bot);
            let cfg = inner
                .trace_configs
                .remove(&format!("{bot}:{}", item.msg_id));
            (
                item,
                sess,
                meta.map(|m| m.api).or_else(|| cfg.map(|c| c.api)),
            )
        };
        self.notify_sidecar();
        crate::daemon::cockpit::notify_cockpit_dirty();
        crate::daemon::telemetry::notify_work_idle_changed();
        if let Some(sess) = trace_sess {
            return finish_trace_session(&item, sess, api, succeeded, replied_in_channel);
        }
        None
    }

    pub fn clear_unreplied_human_turn(
        &self,
        bot: &str,
        channel: Option<u64>,
        reply_to: Option<u64>,
    ) {
        if let Ok(mut inner) = self.inner.lock() {
            let should_remove = inner.unreplied_human_turns.get(bot).is_some_and(|u| {
                reply_to.is_some_and(|m| m == u.msg_id)
                    || channel.is_some_and(|c| c == u.channel)
                    || (reply_to.is_none() && channel.is_none())
            });
            if should_remove {
                inner.unreplied_human_turns.remove(bot);
            }
        }
    }

    pub fn inspect_desktop_guard(
        &self,
        bot: &str,
        has_pending_async: bool,
        now_epoch: i64,
    ) -> DesktopGuardState {
        let draining = self.is_draining();
        let Ok(mut inner) = self.inner.lock() else {
            return DesktopGuardState {
                draining,
                ..DesktopGuardState::default()
            };
        };
        let has_waiter = inner.waiters.contains_key(bot);
        let pending_count = inner.queues.get(bot).map_or(0, |q| q.pending_count(bot));
        let unreplied_human_turn = if has_pending_async {
            None
        } else if let Some(u) = inner.unreplied_human_turns.get_mut(bot) {
            if now_epoch.saturating_sub(u.claimed_epoch) > UNREPLIED_GUARD_TTL_SECS {
                inner.unreplied_human_turns.remove(bot);
                None
            } else if !u.notified {
                u.notified = true;
                Some((u.msg_id, u.channel))
            } else {
                None
            }
        } else {
            None
        };
        DesktopGuardState {
            has_waiter,
            pending_count,
            draining,
            unreplied_human_turn,
        }
    }

    pub fn shutdown_waiters(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            let waiters = std::mem::take(&mut inner.waiters);
            for (_, w) in waiters {
                let _ = notify_waiter(&w.signal, WaitOutcome::Stopping);
            }
        }
        self.notify_sidecar();
    }
}
