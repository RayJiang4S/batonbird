//! Per-conversation serialization locks, turn execution, and collab failure wakeup.
use super::{
    engines::{
        self, ActiveEngine, CodexTurnSpec, DEFAULT_CODEX_EFFORT, DEFAULT_CODEX_MODEL,
        DEFAULT_GROK_EFFORT, DEFAULT_GROK_MODEL, EngineTurnOutput, GrokTurnSpec,
    },
    overrides::{
        RuntimeOverridesStore, clean_session_id, effective_engine_for_route, sibling_lane_keys,
    },
};
use crate::{
    collab::{
        AdmitError, AdmittedTurn, CollabLedger, EscalationReason, OutboundDirective,
        OwnerCollabCommand, PeerAdmitRequest, format_budget_warning, format_peer_envelope,
        normalize_for_loop_detect, parse_owner_collab_command,
    },
    daemon_config::{CompiledRoute, DaemonRuntimeSpec, RouteSurfaceSpec, ValidatedDaemon},
    desktop_pull::{DEFAULT_OFFLINE_NOTICE_DELAY, DesktopHub, DesktopQueueItem},
    discord::{ReservedFollowup, ReservedHomeSegment, ReservedReply},
    discord_projection::{
        FLAG_SUPPRESS_EMBEDS, FLAG_SUPPRESS_NOTIFICATIONS, SplitReplyError, post_collab_with_flags,
        post_collab_with_options, post_followup_with_flags, post_with_options,
        split_reply_owned_with_first_limit, split_reply_typed,
    },
    lane_runtime::{
        AgyTurnSpec, InboundMessage, InboundOrigin, ProgressHandle, Result, TURN_MARKER_MAX_KEEP,
        TURN_MARKER_RETENTION_SECS, apply_collab_directive, attachment_only_failure_notice,
        build_collab_escalation_components, build_prompt_with_media_in, discord_jump_url,
        download_attachments, extract_deterministic_summary, format_bridge_receipt,
        format_delegate_prompt_prefix, format_escalation_notice, format_failure_wakeup_notice,
        format_home_collab_header, format_quote_block_with_delegates, leading_terminal_prefix,
        parse_collab_handoff, peer_display_label, prune_turn_phase_markers, reserve_turn_phase,
        resolve_delegate_display_label, run_agy_turn_with_session, save_watermark,
        strip_peer_bot_mentions, verify_authoritative_matches, verify_explicit_bot_mention,
        verify_peer_target, wire_text,
    },
    live_trace::now_epoch_secs,
    presentation::{
        CodeAttachment, DeliveryPlan, RenderContext, RenderEngine,
        render_for_discord_delivery_with_options, suppress_embeds_for_text,
    },
    preview::{DiscordPreview, ScopeCheckFailure, ScopeFetchError},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

type ConvSlot = Arc<(Mutex<bool>, Condvar)>;

type ConvLocksTable = Arc<Mutex<BTreeMap<(String, String), ConvSlot>>>;

/// Global per-`(runtime_kind, conversation_id)` mutex table preventing two lanes
/// that share one conversation UUID (e.g. `batonbird-solo` + `batonbird-collab`)
/// from launching overlapping CLI processes that deadlock on session locks.
#[derive(Default)]
pub struct ConversationLocks {
    locks: ConvLocksTable,
}

pub struct ConversationLockGuard {
    table: ConvLocksTable,
    key: (String, String),
    slot: ConvSlot,
}

impl Drop for ConversationLockGuard {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.slot;
        if let Ok(mut held) = lock.lock() {
            *held = false;
            cvar.notify_one();
        }
        // Evict idle entry only when the map and this guard are the sole strong owners
        // and no waiter has acquired the slot in the meantime.
        let mut map = self.table.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = map.get(&self.key)
            && Arc::ptr_eq(existing, &self.slot)
            && Arc::strong_count(existing) == 2
            && existing.0.try_lock().is_ok_and(|g| !*g)
        {
            map.remove(&self.key);
        }
    }
}

impl ConversationLocks {
    pub fn lock(&self, runtime_kind: &str, conversation_id: &str) -> ConversationLockGuard {
        let key = (runtime_kind.to_owned(), conversation_id.to_owned());
        let slot = {
            let mut map = self.locks.lock().unwrap_or_else(|e| e.into_inner());
            Arc::clone(
                map.entry(key.clone())
                    .or_insert_with(|| Arc::new((Mutex::new(false), Condvar::new()))),
            )
        };
        let (lock, cvar) = &*slot;
        let mut held = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *held {
            held = cvar.wait(held).unwrap_or_else(|e| e.into_inner());
        }
        *held = true;
        drop(held);
        ConversationLockGuard {
            table: Arc::clone(&self.locks),
            key,
            slot,
        }
    }

    pub fn try_lock(
        &self,
        runtime_kind: &str,
        conversation_id: &str,
    ) -> Option<ConversationLockGuard> {
        let key = (runtime_kind.to_owned(), conversation_id.to_owned());
        let slot = {
            let mut map = self.locks.lock().unwrap_or_else(|e| e.into_inner());
            Arc::clone(
                map.entry(key.clone())
                    .or_insert_with(|| Arc::new((Mutex::new(false), Condvar::new()))),
            )
        };
        let (lock, _) = &*slot;
        let mut held = lock.lock().ok()?;
        if *held {
            return None;
        }
        *held = true;
        drop(held);
        Some(ConversationLockGuard {
            table: Arc::clone(&self.locks),
            key,
            slot,
        })
    }
}

pub(crate) struct HomeTarget {
    pub(crate) channel: Id,
    pub(crate) state_dir: PathBuf,
    pub(crate) watermark: Arc<AtomicU64>,
}

pub(crate) struct LaneContext {
    pub(crate) daemon: Arc<ValidatedDaemon>,
    pub(crate) route: CompiledRoute,
    pub(crate) api: Arc<DiscordPreview>,
    pub(crate) state_dir: PathBuf,
    pub(crate) watermark: Arc<AtomicU64>,
    pub(crate) home: Option<HomeTarget>,
    pub(crate) collab_ledger: Option<Arc<Mutex<CollabLedger>>>,
    pub(crate) desktop_hub: Option<Arc<DesktopHub>>,
    pub(crate) conv_locks: Arc<ConversationLocks>,
    pub(crate) overrides: Arc<RuntimeOverridesStore>,
    pub(crate) model_catalog: Arc<super::model_catalog::ModelCatalogStore>,
    pub(crate) echo_store: Arc<super::media::TranscriptEchoStore>,
    pub(crate) session_pool: Arc<super::session_pool::EngineSessionPool>,
    pub(crate) image_guard: Arc<super::image_guard::ImageGuardStore>,
    pub(crate) active_cancelled: Arc<AtomicBool>,
    pub(crate) live: Arc<AtomicBool>,
}

struct ActiveResetGuard<'a>(&'a AtomicBool);

impl Drop for ActiveResetGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Compute Discord message flags for one segment of a reply.
/// Continuation segments (`part_index > 0`) always add `FLAG_SUPPRESS_NOTIFICATIONS`
/// (`4096`) so one turn produces at most one phone notification.
pub(crate) fn segment_flags(base_flags: u64, part_index: usize, text: &str) -> u64 {
    base_flags
        | if part_index > 0 {
            FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        }
        | if suppress_embeds_for_text(text) {
            FLAG_SUPPRESS_EMBEDS
        } else {
            0
        }
}

/// Send a final standalone message using `DeliveryPlan`.
/// Tries the compact overflow `.md`/`.diff`/`.txt` attachment first when present;
/// if multipart upload fails for any reason, transparently falls back to normal
/// segmented text (without attachments) so messages are never lost.
pub(crate) fn send_standalone_with_overflow_fallback(
    api: &DiscordPreview,
    channel: Id,
    plan: &DeliveryPlan,
    base_flags: u64,
    mention_bot: Option<u64>,
) -> Result<Vec<Id>> {
    send_standalone_with_options(api, channel, plan, base_flags, mention_bot, None, None)
}

/// Send a standalone or reply-anchored final message using `DeliveryPlan`:
/// - When `reply_anchor = Some((anchor, notify_replied_user))`, segment 0 uses
///   `send_reply_segment` (zero `@owner` text clutter + native app badge when
///   `notify_replied_user && (flags & 4096) == 0`); continuations stay L3 silent.
/// - When `mention_owner = Some(uid)` (L1 proactive `--mention owner` / failure
///   or L2 `--badge-only`), reserves UTF-16 budget on segment 0 and appends a
///   single bottom `-# <@uid>` subtext line with `allowed_mentions.users: [uid]`.
/// - `mention_bot` keeps peer bot mention semantics on segment 0 only.
#[allow(clippy::too_many_arguments)]
pub(crate) fn send_standalone_with_options(
    api: &DiscordPreview,
    channel: Id,
    plan: &DeliveryPlan,
    base_flags: u64,
    mention_bot: Option<u64>,
    mention_owner: Option<u64>,
    reply_anchor: Option<(Id, bool)>,
) -> Result<Vec<Id>> {
    send_standalone_with_options_and_decoration(
        api,
        channel,
        plan,
        base_flags,
        mention_bot,
        mention_owner,
        reply_anchor,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn send_standalone_with_options_and_decoration(
    api: &DiscordPreview,
    channel: Id,
    plan: &DeliveryPlan,
    base_flags: u64,
    mention_bot: Option<u64>,
    mention_owner: Option<u64>,
    reply_anchor: Option<(Id, bool)>,
    decoration: Option<&super::model_badge::BadgeDecoration>,
) -> Result<Vec<Id>> {
    let suppress_owner_text = reply_anchor.is_some_and(|(_, ping)| ping);
    let eff_owner = if suppress_owner_text {
        None
    } else {
        mention_owner.filter(|id| *id != 0)
    };
    let users = eff_owner.as_slice();
    send_standalone_with_mentions_and_decoration(
        api,
        channel,
        plan,
        base_flags,
        mention_bot,
        users,
        reply_anchor,
        decoration,
    )
}

/// Send a standalone or reply-anchored final message using `DeliveryPlan`:
/// - `mention_users` receives bottom `-# <@missing...>` subtext ONLY for UIDs
///   not already inline in **segment 0** (UTF-16 budget reserved on segment 0)
///   and populates segment 0 `allowed_mentions.users`.
/// - `mention_bot` keeps peer bot mention semantics on segment 0 only (without
///   appending a bottom subtext line).
/// - Continuations (`idx >= 1`) stay L3 silent with `allowed_mentions.parse: []`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn send_standalone_with_mentions(
    api: &DiscordPreview,
    channel: Id,
    plan: &DeliveryPlan,
    base_flags: u64,
    mention_bot: Option<u64>,
    mention_users: &[u64],
    reply_anchor: Option<(Id, bool)>,
) -> Result<Vec<Id>> {
    send_standalone_with_mentions_and_decoration(
        api,
        channel,
        plan,
        base_flags,
        mention_bot,
        mention_users,
        reply_anchor,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn send_standalone_with_mentions_and_decoration(
    api: &DiscordPreview,
    channel: Id,
    plan: &DeliveryPlan,
    base_flags: u64,
    mention_bot: Option<u64>,
    mention_users: &[u64],
    reply_anchor: Option<(Id, bool)>,
    decoration: Option<&super::model_badge::BadgeDecoration>,
) -> Result<Vec<Id>> {
    let eff_users = crate::lane_runtime::dedup_mention_users(mention_users);
    let mut seg0_allowed = eff_users.clone();
    if let Some(bot_id) = mention_bot.filter(|id| *id != 0)
        && !seg0_allowed.contains(&bot_id)
        && seg0_allowed.len() < crate::lane_runtime::MAX_USER_MENTIONS
    {
        seg0_allowed.push(bot_id);
    }
    let suffix_utf16 = crate::lane_runtime::users_subtext_mention(&eff_users)
        .map(|s| s.encode_utf16().count() + 1)
        .unwrap_or(0);

    if let Some(ref pkg) = plan.overflow {
        let base_sum =
            crate::lane_runtime::append_user_subtext_mentions(&pkg.summary_text, &eff_users);
        let sum_opt = match decoration {
            Some(dec) => super::model_badge::try_apply_decoration_to_summary(&base_sum, dec),
            None => (base_sum.encode_utf16().count() <= 2000).then_some(base_sum),
        };
        if let Some(sum_text) = sum_opt {
            let seg_flags = segment_flags(base_flags, 0, &sum_text);
            let sent = if let Some((anchor, ping)) = reply_anchor {
                api.send_reply_segment_with_mentions(
                    channel,
                    anchor,
                    &sum_text,
                    seg_flags,
                    ping,
                    &seg0_allowed,
                    std::slice::from_ref(&pkg.attachment),
                )
                .or_else(|| {
                    api.send_standalone_segment_with_mentions(
                        channel,
                        &sum_text,
                        seg_flags,
                        &seg0_allowed,
                        std::slice::from_ref(&pkg.attachment),
                    )
                })
            } else {
                api.send_standalone_segment_with_mentions(
                    channel,
                    &sum_text,
                    seg_flags,
                    &seg0_allowed,
                    std::slice::from_ref(&pkg.attachment),
                )
            };
            if let Some(sent_id) = sent {
                return Ok(vec![sent_id]);
            }
        }
    }
    let raw_parts = split_reply_owned_with_first_limit(
        wire_text(&plan.inline.text),
        2000usize.saturating_sub(suffix_utf16),
    )
    .map_err(|_| "split_reply_failed")?;
    let mut parts =
        crate::lane_runtime::append_user_subtext_to_first_segment(raw_parts, &eff_users);
    if let Some(dec) = decoration {
        parts = super::model_badge::append_decoration_to_segments(parts, dec);
    }
    let mut sent_ids = Vec::with_capacity(parts.len());
    for (idx, part) in parts.iter().enumerate() {
        let seg_flags = segment_flags(base_flags, idx, part);
        let seg_mentions: &[u64] = if idx == 0 { &seg0_allowed } else { &[] };
        let seg_att: &[CodeAttachment] = if idx == 0 && plan.overflow.is_none() {
            &plan.inline.attachments
        } else {
            &[]
        };
        let sent = if idx == 0
            && let Some((anchor, ping)) = reply_anchor
        {
            api.send_reply_segment_with_mentions(
                channel,
                anchor,
                part,
                seg_flags,
                ping,
                seg_mentions,
                seg_att,
            )
            .or_else(|| {
                (!seg_att.is_empty()).then(|| {
                    api.send_reply_segment_with_mentions(
                        channel,
                        anchor,
                        part,
                        seg_flags,
                        ping,
                        seg_mentions,
                        &[],
                    )
                })?
            })
            .or_else(|| {
                api.send_standalone_segment_with_mentions(
                    channel,
                    part,
                    seg_flags,
                    seg_mentions,
                    &[],
                )
            })
        } else {
            api.send_standalone_segment_with_mentions(
                channel,
                part,
                seg_flags,
                seg_mentions,
                seg_att,
            )
            .or_else(|| {
                (!seg_att.is_empty()).then(|| {
                    api.send_standalone_segment_with_mentions(
                        channel,
                        part,
                        seg_flags,
                        seg_mentions,
                        &[],
                    )
                })?
            })
        }
        .ok_or("discord_send_failed")?;
        sent_ids.push(sent);
    }
    Ok(sent_ids)
}

pub(crate) fn bump_watermark(wm: &AtomicU64, state_dir: &Path, id: Id) {
    let prev = wm.fetch_max(id.get(), Ordering::AcqRel);
    if id.get() > prev {
        let _ = save_watermark(state_dir, id.get());
    }
}

pub(crate) fn notify_collab_held_failure(
    ctx: &LaneContext,
    msg: &InboundMessage,
    initiator_bot: Option<u64>,
    reason: &str,
    jump_url: Option<&str>,
    chain_root: u64,
) -> bool {
    if ctx.route.collab.is_none() || super::STOPPING.load(Ordering::Acquire) {
        return false;
    }
    let Some(peer_bot) = initiator_bot else {
        // Owner-initiated collab failure: L1 bottom subtext mention so owner gets red badge.
        if !matches!(
            reserve_turn_phase(&ctx.state_dir, msg.id, "held-wakeup-sent"),
            Ok(true)
        ) {
            return false;
        }
        let owner_uid = ctx.daemon.config.owner.get();
        let home_ch = ctx.home.as_ref().map(|h| h.channel).unwrap_or(msg.channel);
        let base_text = format_failure_wakeup_notice(None, reason, home_ch, jump_url, false);
        let text = crate::lane_runtime::append_owner_subtext_mention(&base_text, Some(owner_uid));
        let flags = if suppress_embeds_for_text(&text) {
            FLAG_SUPPRESS_EMBEDS
        } else {
            0
        };
        let Some(rid) =
            ctx.api
                .send_standalone_segment(msg.channel, &text, flags, Some(owner_uid), &[])
        else {
            return false;
        };
        bump_watermark(&ctx.watermark, &ctx.state_dir, rid);
        return true;
    };
    if !matches!(
        reserve_turn_phase(&ctx.state_dir, msg.id, "held-wakeup-sent"),
        Ok(true)
    ) {
        return false;
    }
    let home_ch = ctx.home.as_ref().map(|h| h.channel).unwrap_or(msg.channel);
    let text = format_failure_wakeup_notice(Some(peer_bot), reason, home_ch, jump_url, false);
    let flags = FLAG_SUPPRESS_NOTIFICATIONS
        | if suppress_embeds_for_text(&text) {
            FLAG_SUPPRESS_EMBEDS
        } else {
            0
        };
    let Some(rid) = ctx.api.post_collab_interactive(
        msg.channel,
        msg.id,
        &text,
        flags,
        Some(peer_bot),
        &json!([]),
    ) else {
        return false;
    };
    if let Some(ledger_mutex) = &ctx.collab_ledger
        && let Ok(mut ledger) = ledger_mutex.lock()
    {
        let _ = ledger.record_outbound(msg.channel.get(), rid.get(), chain_root, 0, true);
    }
    bump_watermark(&ctx.watermark, &ctx.state_dir, rid);
    let _ = super::emit(json!({
        "held_wakeup_sent": msg.id,
        "lane": ctx.route.spec.lane_key,
        "channel": msg.channel,
        "reply": rid,
        "stage": reason,
    }));
    true
}

fn extract_headless_common(
    route: &CompiledRoute,
) -> Option<(&Path, &[PathBuf], Option<&Path>, bool)> {
    match &route.spec.runtime {
        DaemonRuntimeSpec::Agy {
            cwd,
            add_dirs,
            system_prompt_file,
            sandbox,
            ..
        } => Some((
            cwd.as_path(),
            add_dirs.as_slice(),
            system_prompt_file.as_deref(),
            *sandbox,
        )),
        DaemonRuntimeSpec::Codex { cwd, .. } => Some((cwd.as_path(), &[], None, false)),
        DaemonRuntimeSpec::DesktopPull { .. } => None,
    }
}

fn resolve_agy_runtime_for_route(
    daemon: &ValidatedDaemon,
    route: &CompiledRoute,
) -> Result<(
    PathBuf,
    Id,
    Id,
    Vec<String>,
    crate::daemon_config::TransportMode,
)> {
    match &route.spec.runtime {
        DaemonRuntimeSpec::Agy {
            executable,
            profile,
            worker,
            models,
            transport,
            ..
        } => Ok((
            executable.clone(),
            *profile,
            *worker,
            models.clone(),
            *transport,
        )),
        DaemonRuntimeSpec::Codex { .. } => {
            let (profile, worker, models) = super::clone::fallback_agy_ids(daemon, route.bot.bot);
            let executable = super::clone::fallback_agy_executable(daemon);
            Ok((
                executable,
                profile,
                worker,
                models,
                crate::daemon_config::TransportMode::OneShot,
            ))
        }
        DaemonRuntimeSpec::DesktopPull { .. } => Err("runtime_unsupported"),
    }
}

struct HeadlessTurnModelMeta {
    engine: ActiveEngine,
    requested_model: String,
    requested_planner: Option<String>,
    requested_effort: Option<String>,
    observed_model: Option<String>,
}

impl HeadlessTurnModelMeta {
    fn evaluate_badge(
        &self,
        scope_key: &str,
        mode: crate::daemon_config::ModelBadgeMode,
        locale: crate::i18n::Locale,
    ) -> Option<super::model_badge::BadgeDecoration> {
        let executed = super::model_badge::resolve_headless_executed_badge(
            self.engine,
            &self.requested_model,
            self.requested_planner.as_deref(),
            self.requested_effort.as_deref(),
            self.observed_model.as_deref(),
        )?;
        let baseline = super::model_badge::format_headless_badge_model(
            self.engine,
            &self.requested_model,
            self.requested_planner.as_deref(),
            self.requested_effort.as_deref(),
        );
        Some(super::model_badge::evaluate_turn(
            scope_key,
            mode,
            &executed,
            baseline.as_deref(),
            locale,
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn run_headless_engine_turn(
    ctx: &LaneContext,
    _bot_guard: &ConversationLockGuard,
    msg_id: Id,
    channel: Id,
    prompt: &str,
    progress_tx: Option<std::sync::mpsc::SyncSender<crate::live_trace::LiveEvent>>,
    running: &dyn Fn() -> bool,
    on_first_step: impl FnMut(),
) -> Result<(EngineTurnOutput, RenderEngine, HeadlessTurnModelMeta)> {
    let guild = ctx.daemon.config.guild;
    let owner = ctx.daemon.config.owner;
    let bot_id = ctx.route.bot.bot;
    let (cwd, add_dirs, system_prompt_file, sandbox) =
        extract_headless_common(&ctx.route).ok_or("runtime_unsupported")?;
    let restricted = crate::collab::is_restricted_shared_domain(&ctx.route.spec.trust_domain)
        || matches!(
            ctx.route.spec.surface,
            RouteSurfaceSpec::SharedLocked { .. }
        );

    let ov = ctx.overrides.get(&ctx.route.spec.lane_key);
    let active_engine = effective_engine_for_route(&ctx.route, ov.as_ref());
    let siblings = sibling_lane_keys(&ctx.daemon, &ctx.route);
    let last_active = ov.as_ref().and_then(|o| o.last_active_engine);

    let force_fresh = ov
        .as_ref()
        .is_some_and(|o| o.fresh_engines.contains(active_engine.as_str()));
    let existing_sid: Option<String> = if force_fresh {
        None
    } else {
        ov.as_ref()
            .and_then(|o| {
                o.engine_sessions
                    .get(active_engine.as_str())
                    .and_then(|s| clean_session_id(s))
                    .map(str::to_owned)
            })
            .or_else(|| {
                active_engine
                    .adapter()
                    .configured_session_id(&ctx.route.spec.runtime)
                    .map(str::to_owned)
            })
    };

    let agy_persistent_fresh = active_engine == ActiveEngine::Agy
        && existing_sid.is_none()
        && matches!(
            ctx.route.spec.runtime,
            DaemonRuntimeSpec::Agy {
                transport: crate::daemon_config::TransportMode::Persistent,
                ..
            }
        );
    let codex_home_opt = match &ctx.route.spec.runtime {
        DaemonRuntimeSpec::Codex { codex_home, .. } => Some(codex_home.as_path()),
        _ => None,
    };
    let source_session_id = last_active.and_then(|prev| {
        ov.as_ref()
            .and_then(|o| o.engine_sessions.get(prev.as_str()).map(String::as_str))
            .and_then(clean_session_id)
            .or_else(|| {
                prev.adapter()
                    .configured_session_id(&ctx.route.spec.runtime)
            })
    });
    let effective_prompt = engines::build_handoff_prompt_with_context(
        &ctx.daemon.config.state_dir,
        &ctx.route.bot.actor_key,
        active_engine,
        existing_sid.is_none(),
        last_active,
        if agy_persistent_fresh {
            None
        } else {
            system_prompt_file
        },
        prompt,
        &engines::HandoffContext {
            initial_brief: None,
            source_session_id,
            codex_home: codex_home_opt,
            cwd: Some(cwd),
            restricted_or_sandbox: restricted || sandbox,
            pending_ir_hydration: false,
        },
    )?;

    let (out, requested_model, requested_planner, requested_effort) = match active_engine {
        ActiveEngine::Agy => {
            let (executable, profile, worker, models, transport) =
                resolve_agy_runtime_for_route(&ctx.daemon, &ctx.route)?;
            let dynamic_models = ctx.model_catalog.all_agy_raw_ids();
            let agy_ov = ov
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy));
            let spec = AgyTurnSpec {
                guild,
                owner,
                bot: bot_id,
                channel,
                profile,
                worker,
                conversation: existing_sid
                    .as_deref()
                    .unwrap_or(super::clone::PLACEHOLDER_AGY_CONV_ID),
                models: &models,
                executable: &executable,
                cwd,
                state_dir: &ctx.state_dir,
                add_dirs,
                system_prompt_file,
                sandbox,
                model_override: agy_ov.and_then(|o| o.model.as_deref()),
                planner_override: agy_ov.and_then(|o| o.planner.as_deref()),
                effort_override: agy_ov.and_then(|o| o.effort.as_deref()),
                dynamic_models: &dynamic_models,
            };
            let resolved_sel = crate::lane_runtime::resolve_agy_acp_selection(&spec).ok();
            let req_m = resolved_sel
                .as_ref()
                .map(|r| r.model.clone())
                .unwrap_or_else(|| {
                    agy_ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(crate::neon::MODEL)
                        .to_owned()
                });
            let req_p = resolved_sel
                .as_ref()
                .and_then(|r| r.planner.clone())
                .or_else(|| agy_ov.and_then(|o| o.planner.as_deref()).map(str::to_owned));
            let req_e = resolved_sel
                .as_ref()
                .and_then(|r| r.effort.clone())
                .or_else(|| agy_ov.and_then(|o| o.effort.as_deref()).map(str::to_owned));
            let turn_out = match transport {
                crate::daemon_config::TransportMode::Persistent => {
                    let resume_sid = existing_sid
                        .as_deref()
                        .filter(|s| crate::neon::NeonRoot::valid_id(s));
                    let sys_append = if resume_sid.is_none() {
                        crate::lane_runtime::load_system_prompt_prefix(system_prompt_file)?
                    } else {
                        None
                    };
                    ctx.session_pool.run_agy_turn(
                        &ctx.route.bot.actor_key,
                        &spec,
                        restricted,
                        &effective_prompt,
                        resume_sid,
                        false,
                        sys_append.as_deref(),
                        progress_tx,
                        running,
                        on_first_step,
                    )?
                }
                crate::daemon_config::TransportMode::OneShot => {
                    let (text, conv_id) = run_agy_turn_with_session(
                        &spec,
                        msg_id,
                        &effective_prompt,
                        existing_sid.is_none(),
                        progress_tx,
                        running,
                        on_first_step,
                    )?;
                    let observed_model = resolved_sel.as_ref().map(|r| r.model.clone());
                    EngineTurnOutput {
                        text,
                        session_id: Some(conv_id),
                        observed_model,
                    }
                }
            };
            (turn_out, req_m, req_p, req_e)
        }
        ActiveEngine::Codex => {
            let (cfg_exe, cfg_home, def_m, def_e, def_f, cfg_transport) =
                match &ctx.route.spec.runtime {
                    DaemonRuntimeSpec::Codex {
                        executable,
                        codex_home,
                        model,
                        effort,
                        fast,
                        transport,
                        ..
                    } => (
                        Some(executable.as_path()),
                        Some(codex_home.as_path()),
                        model.as_str(),
                        effort.as_str(),
                        *fast,
                        *transport,
                    ),
                    _ => (
                        None,
                        None,
                        DEFAULT_CODEX_MODEL,
                        DEFAULT_CODEX_EFFORT,
                        false,
                        crate::daemon_config::TransportMode::OneShot,
                    ),
                };
            let exe = engines::resolve_codex_executable(cfg_exe);
            let model = ov
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .unwrap_or(def_m);
            let effort = ov
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(def_e);
            let fast = !restricted && ov.as_ref().and_then(|o| o.fast).unwrap_or(def_f);
            let spec = CodexTurnSpec {
                executable: &exe,
                cwd,
                state_dir: &ctx.state_dir,
                add_dirs,
                codex_home: cfg_home,
                model,
                effort,
                fast,
                sandbox,
                restricted,
                session_id: existing_sid.as_deref(),
                fork_session: false,
            };
            let turn_out = match cfg_transport {
                crate::daemon_config::TransportMode::Persistent => {
                    let dev_inst = if existing_sid.is_none() {
                        crate::lane_runtime::load_system_prompt_prefix(system_prompt_file)?
                    } else {
                        None
                    };
                    ctx.session_pool.run_codex_turn(
                        &ctx.route.bot.actor_key,
                        &spec,
                        &effective_prompt,
                        dev_inst.as_deref(),
                        progress_tx,
                        running,
                        on_first_step,
                    )?
                }
                crate::daemon_config::TransportMode::OneShot => engines::run_codex_turn(
                    &spec,
                    &effective_prompt,
                    progress_tx,
                    running,
                    on_first_step,
                )?,
            };
            (turn_out, model.to_owned(), None, Some(effort.to_owned()))
        }
        ActiveEngine::Grok => {
            let exe = engines::resolve_grok_executable(None);
            let model = ov
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .unwrap_or(DEFAULT_GROK_MODEL);
            let effort = ov
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(DEFAULT_GROK_EFFORT);
            let spec = GrokTurnSpec {
                executable: &exe,
                cwd,
                state_dir: &ctx.state_dir,
                add_dirs,
                model,
                effort,
                sandbox,
                restricted,
                session_id: existing_sid.as_deref(),
                fork_session: false,
            };
            let turn_out = engines::run_grok_turn(
                &spec,
                &effective_prompt,
                progress_tx,
                running,
                on_first_step,
            )?;
            (turn_out, model.to_owned(), None, Some(effort.to_owned()))
        }
    };

    if let Some(ref vm) = out.observed_model {
        super::telemetry::record_global_lane_verified_model(&ctx.route.spec.lane_key, vm);
    }
    let meta = HeadlessTurnModelMeta {
        engine: active_engine,
        requested_model,
        requested_planner,
        requested_effort,
        observed_model: out.observed_model.clone(),
    };
    let _ =
        ctx.overrides
            .record_engine_session(&siblings, active_engine, out.session_id.as_deref());
    engines::record_handoff_turn(
        &ctx.daemon.config.state_dir,
        &ctx.route.bot.actor_key,
        active_engine,
        prompt,
        &out.text,
    );
    engines::consume_handoff_summary(&ctx.daemon.config.state_dir, &ctx.route.bot.actor_key);
    Ok((out, active_engine.render_engine(), meta))
}

/// Acquire the per-bot serialization lock BEFORE clearing `active_cancelled`,
/// switching telemetry from `queued` to `in_flight`, or posting any trace card.
fn acquire_queued_headless_slot<'a>(
    ctx: &'a LaneContext,
    telemetry: &'a super::telemetry::DaemonTelemetry,
    queued_guard: Option<super::telemetry::LaneQueuedGuard>,
) -> Result<(
    ConversationLockGuard,
    Option<super::telemetry::LaneInFlightGuard<'a>>,
    ActiveResetGuard<'a>,
)> {
    let bot_guard = ctx.conv_locks.lock("bot", &ctx.route.bot.actor_key);
    let in_flight_guard = telemetry
        .lanes
        .get(&ctx.route.spec.lane_key)
        .map(super::telemetry::LaneTelemetry::enter_in_flight);
    drop(queued_guard);
    if !ctx.live.load(Ordering::Acquire) || super::is_hard_stopping() {
        return Err("restarting");
    }
    ctx.active_cancelled.store(false, Ordering::Release);
    let reset = ActiveResetGuard(&ctx.active_cancelled);
    Ok((bot_guard, in_flight_guard, reset))
}

/// Execute a local sentinel wakeup turn on a headless solo lane (AGY / Codex / Grok).
/// Serializes on `conv_locks` before touching cancel flags or posting trace cards,
/// and posts the formatted reply to the bot's solo channel unless empty/silent.
pub(crate) fn execute_local_notify_agy(
    ctx: &LaneContext,
    telemetry: &super::telemetry::DaemonTelemetry,
    queued_guard: Option<super::telemetry::LaneQueuedGuard>,
    notify_id: u64,
    from: &str,
    text: &str,
    silent: bool,
) -> Result<()> {
    execute_local_notify_agy_with_header(
        ctx,
        telemetry,
        queued_guard,
        notify_id,
        from,
        text,
        silent,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_local_notify_agy_with_header(
    ctx: &LaneContext,
    telemetry: &super::telemetry::DaemonTelemetry,
    queued_guard: Option<super::telemetry::LaneQueuedGuard>,
    notify_id: u64,
    from: &str,
    text: &str,
    silent: bool,
    header_override: Option<String>,
) -> Result<()> {
    let (cwd, _, _, _) = extract_headless_common(&ctx.route).ok_or("runtime_unsupported")?;
    let channel = ctx.route.spec.channel;
    let synth_id = Id::new(notify_id.max(1)).ok_or("notify_id")?;

    let (bot_guard, _in_flight_guard, _reset) =
        acquire_queued_headless_slot(ctx, telemetry, queued_guard)?;

    let loc = ctx.daemon.default_locale;
    let note = if let Some(h) = header_override {
        h
    } else {
        let base_note = if from == "jobs-panel" {
            loc.pick(
                "-# 🔧 Dispatched from `/jobs` troubleshooting panel",
                "-# 🔧 来自 `/jobs` 一键排查派发",
            )
            .to_owned()
        } else {
            match loc {
                crate::i18n::Locale::En => format!("-# 🔔 Local sentinel wakeup from {from}"),
                crate::i18n::Locale::ZhCn => format!("-# 🔔 来自 {from} 后台哨兵唤醒"),
            }
        };
        let subject = crate::live_trace::extract_task_subject(
            text,
            Some(cwd),
            crate::live_trace::DEFAULT_TASK_SUBJECT_COLS,
        );
        crate::live_trace::compose_header_note(&base_note, subject.as_deref())
    };
    let progress = ProgressHandle::start_standalone_with_stop(
        Arc::clone(&ctx.api),
        channel,
        synth_id,
        Some(cwd.to_path_buf()),
        Some(note.clone()),
        Some(ctx.route.spec.lane_key.clone()),
    );
    let prompt_hint = loc.pick(
        "(Notice: local sentinel wakeup. Handle it directly and output a concise result; if no Discord message is needed, reply only `NO_REPLY`.)",
        "（提示：以下为本机哨兵唤醒通知，请直接处理并输出精简结果；若无需向 Discord 发送消息请仅回复 `NO_REPLY`。）",
    );
    let prompt = format!("[LOCAL_NOTIFY | from={from}]\n{prompt_hint}\n\n{text}");
    let lane_key = ctx.route.spec.lane_key.clone();
    let run_result = run_headless_engine_turn(
        ctx,
        &bot_guard,
        synth_id,
        channel,
        &prompt,
        progress.sender(),
        &|| {
            ctx.live.load(Ordering::Acquire)
                && !super::is_hard_stopping()
                && !ctx.active_cancelled.load(Ordering::Acquire)
        },
        || {
            let _ = super::emit(json!({"local_notify_first_step": notify_id, "lane": lane_key}));
        },
    );
    let is_silent_no_reply = run_result.as_ref().is_ok_and(|(out, _, _)| {
        let t = out.text.trim();
        t.is_empty() || t.eq_ignore_ascii_case("NO_REPLY") || t.eq_ignore_ascii_case("SILENT")
    });
    let progress_card = progress.finish_with_v2_outcome(run_result.as_ref().err().copied());
    let interrupted_by_restart = run_result.is_err()
        && (super::is_hard_stopping() || super::STOPPING.load(Ordering::Acquire))
        && !ctx.active_cancelled.load(Ordering::Acquire);
    if let Some((card, ref summary, ref silent_receipt, ref failure_v2)) = progress_card {
        if run_result.is_ok() {
            if is_silent_no_reply && let Some(receipt) = silent_receipt.as_deref() {
                let _ = ctx.api.trace_collapse_v2(channel, synth_id, card, receipt);
            } else {
                let _ = ctx
                    .api
                    .trace_delete_or_collapse_v2_by_id(channel, card, summary);
            }
        } else if !interrupted_by_restart && let Some(v2) = failure_v2 {
            let _ = ctx.api.trace_finalize_v2(channel, synth_id, card, v2);
        } else {
            let collapse_summary = select_collapse_summary_with_context(
                summary,
                interrupted_by_restart,
                Some(&note),
                ctx.daemon.default_locale,
            );
            let _ = ctx
                .api
                .trace_collapse_v2(channel, synth_id, card, &collapse_summary);
        }
    }
    let (out, render_engine, model_meta) = run_result?;
    let trimmed = out.text.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("NO_REPLY")
        || trimmed.eq_ignore_ascii_case("SILENT")
    {
        super::cockpit::clear_stale_failure_for_channel(channel.get());
        return Ok(());
    }
    let badge_dec = super::model_badge::BadgeDecoration::with_footer_notice(
        model_meta.evaluate_badge(
            &format!("route:{}", ctx.route.spec.lane_key),
            ctx.daemon
                .effective_route_model_badge(&ctx.route.spec.lane_key),
            ctx.daemon.default_locale,
        ),
        {
            let scope_key = format!("route:{}", ctx.route.spec.lane_key);
            let now = crate::live_trace::now_epoch_secs();
            ctx.image_guard.record_activity(&scope_key, now);
            let ov = ctx.overrides.get(&ctx.route.spec.lane_key);
            super::image_guard::resolve_agy_transcript_for_route(&ctx.route, ov.as_ref()).and_then(
                |(tp, is_desk)| {
                    ctx.image_guard.evaluate_reply_footer(
                        &scope_key,
                        &tp,
                        is_desk,
                        !is_desk && model_meta.engine == ActiveEngine::Agy,
                        &ctx.daemon.hot_media().image_guard,
                        ctx.daemon.default_locale,
                        now,
                    )
                },
            )
        },
    );
    let home_dir = crate::platform::paths::user_home_dir();
    let plan = render_for_discord_delivery_with_options(
        trimmed,
        &RenderContext {
            engine: render_engine,
            workspace_root: Some(cwd),
            home_dir: home_dir.as_deref(),
        },
        ctx.daemon.default_locale,
        ctx.daemon.config.delivery.max_inline_chars,
        ctx.daemon.config.delivery.render_diagrams,
    );
    let base_flags = if silent {
        FLAG_SUPPRESS_NOTIFICATIONS
    } else {
        0
    };
    let sent_ids = send_standalone_with_options_and_decoration(
        &ctx.api,
        channel,
        &plan,
        base_flags,
        None,
        None,
        None,
        badge_dec.as_ref(),
    )?;
    if let Some(last) = sent_ids.last() {
        bump_watermark(&ctx.watermark, &ctx.state_dir, *last);
    }
    sync_headless_outbound_cockpit(
        &ctx.route.spec.surface,
        super::cockpit::CockpitCompletionPolicy::InsertOrRefresh,
        &ctx.route.bot.actor_key,
        channel.get(),
        sent_ids.first().copied(),
        trimmed,
    );
    Ok(())
}

fn sync_headless_outbound_cockpit(
    surface: &RouteSurfaceSpec,
    policy: super::cockpit::CockpitCompletionPolicy,
    actor_key: &str,
    channel_id: u64,
    first_sent_id: Option<Id>,
    reply_text: &str,
) {
    if !matches!(surface, RouteSurfaceSpec::PrivateSolo) {
        let _ = super::cockpit::clear_stale_failure_for_channel(channel_id);
        return;
    }
    let summary = super::cockpit::extract_cockpit_summary(reply_text, 36);
    super::cockpit::apply_completion_policy(
        policy,
        actor_key,
        channel_id,
        first_sent_id.map(Id::get),
        false,
        summary.as_deref(),
    );
}

pub(crate) fn select_collapse_summary(
    summary: &str,
    interrupted_by_restart: bool,
    locale: crate::i18n::Locale,
) -> &str {
    if interrupted_by_restart {
        crate::i18n::restart_orphan_notice(locale)
    } else {
        summary
    }
}

pub(crate) fn select_collapse_summary_with_context(
    summary: &str,
    interrupted_by_restart: bool,
    header_note: Option<&str>,
    locale: crate::i18n::Locale,
) -> String {
    if interrupted_by_restart {
        crate::live_trace::format_notice_with_context(
            crate::i18n::restart_orphan_notice(locale),
            header_note,
        )
    } else {
        summary.to_owned()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PeerReplyNotify {
    /// Standard internal peer choreography (`dispatch`/`followup`/`handback`/`notify`,
    /// or federation replies): foreground-visible with `FLAG_SUPPRESS_NOTIFICATIONS`
    /// (`4096`) on all segments.
    SuppressPush,
    /// Escalation (`PeerIntent::Escalate`, non-reply): breaks silence (`flags = 0` on segment 0).
    AllowPush,
}

pub(crate) fn peer_reply_notify_for_intent(
    intent: super::peer_bus::PeerIntent,
    is_reply: bool,
) -> PeerReplyNotify {
    if !is_reply && intent == super::peer_bus::PeerIntent::Escalate {
        PeerReplyNotify::AllowPush
    } else {
        PeerReplyNotify::SuppressPush
    }
}

pub(crate) fn peer_cockpit_policy_for_intent(
    intent: super::peer_bus::PeerIntent,
    is_reply: bool,
) -> super::cockpit::CockpitCompletionPolicy {
    if !is_reply && intent == super::peer_bus::PeerIntent::Escalate {
        super::cockpit::CockpitCompletionPolicy::InsertOrRefresh
    } else if is_reply || intent == super::peer_bus::PeerIntent::Handback {
        super::cockpit::CockpitCompletionPolicy::RefreshExistingOnly
    } else {
        super::cockpit::CockpitCompletionPolicy::ClearStaleOnly
    }
}

pub(crate) fn peer_reply_base_flags(notify: PeerReplyNotify) -> u64 {
    match notify {
        PeerReplyNotify::SuppressPush => FLAG_SUPPRESS_NOTIFICATIONS,
        PeerReplyNotify::AllowPush => 0,
    }
}

pub(crate) fn collab_turn_base_flags(
    out_silent: bool,
    is_collab: bool,
    sender_is_bot: bool,
    escalated: bool,
) -> u64 {
    if out_silent || (is_collab && sender_is_bot && !escalated) {
        FLAG_SUPPRESS_NOTIFICATIONS
    } else {
        0
    }
}

/// Execute a local structured peer-bus turn on a headless solo lane, keeping
/// 100% foreground transparency (`LiveTraceCard` + `⏹ 停止` + full reply) and
/// returning `(reply_text, first_sent_msg_id)` for automatic `handback`/`escalate`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_peer_bus_headless(
    ctx: &LaneContext,
    telemetry: &super::telemetry::DaemonTelemetry,
    queued_guard: Option<super::telemetry::LaneQueuedGuard>,
    msg_id: u64,
    from_label: &str,
    intent_label: &str,
    subject: Option<&str>,
    thread_id: &str,
    hop: Option<(u32, u32)>,
    prompt: &str,
    reply_notify: PeerReplyNotify,
    cockpit_policy: super::cockpit::CockpitCompletionPolicy,
) -> Result<(String, Option<Id>)> {
    execute_peer_bus_headless_with_recovery(
        ctx,
        telemetry,
        queued_guard,
        msg_id,
        from_label,
        intent_label,
        subject,
        thread_id,
        hop,
        prompt,
        reply_notify,
        cockpit_policy,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_peer_bus_headless_with_recovery(
    ctx: &LaneContext,
    telemetry: &super::telemetry::DaemonTelemetry,
    queued_guard: Option<super::telemetry::LaneQueuedGuard>,
    msg_id: u64,
    from_label: &str,
    intent_label: &str,
    subject: Option<&str>,
    thread_id: &str,
    hop: Option<(u32, u32)>,
    prompt: &str,
    reply_notify: PeerReplyNotify,
    cockpit_policy: super::cockpit::CockpitCompletionPolicy,
    peer_recovery: Option<(&super::restart_recovery::PeerBusRecoveryMeta, u8)>,
) -> Result<(String, Option<Id>)> {
    let (cwd, _, _, _) = extract_headless_common(&ctx.route).ok_or("runtime_unsupported")?;
    let channel = ctx.route.spec.channel;
    let synth_id = Id::new(msg_id.max(1)).ok_or("peer_bus_msg_id")?;

    let (bot_guard, _in_flight_guard, _reset) =
        acquire_queued_headless_slot(ctx, telemetry, queued_guard)?;

    let _ = thread_id;
    let _ = hop;
    let header_note = match ctx.daemon.default_locale {
        crate::i18n::Locale::En => format!("-# From {from_label} · {intent_label}"),
        crate::i18n::Locale::ZhCn => format!("-# 来自 {from_label} {intent_label}"),
    };
    let trace_header_note = crate::live_trace::compose_header_note(&header_note, subject);
    let effective_prompt = if peer_recovery.is_some_and(|(_, attempt)| attempt > 0)
        && !prompt.trim_start().starts_with("[SYSTEM_RECOVERY]")
    {
        format!(
            "{}\n\n{prompt}",
            super::restart_recovery::format_recovery_guardrail_prefix(ctx.daemon.default_locale)
        )
    } else {
        prompt.to_owned()
    };
    let progress = ProgressHandle::start_standalone_with_stop(
        Arc::clone(&ctx.api),
        channel,
        synth_id,
        Some(cwd.to_path_buf()),
        Some(trace_header_note.clone()),
        Some(ctx.route.spec.lane_key.clone()),
    );
    let lane_key = ctx.route.spec.lane_key.clone();
    let run_result = run_headless_engine_turn(
        ctx,
        &bot_guard,
        synth_id,
        channel,
        &effective_prompt,
        progress.sender(),
        &|| {
            ctx.live.load(Ordering::Acquire)
                && !super::is_hard_stopping()
                && !ctx.active_cancelled.load(Ordering::Acquire)
        },
        || {
            let _ = super::emit(json!({"peer_bus_first_step": msg_id, "lane": lane_key}));
        },
    );
    let is_silent_no_reply = run_result.as_ref().is_ok_and(|(out, _, _)| {
        let t = out.text.trim();
        t.is_empty() || t.eq_ignore_ascii_case("NO_REPLY") || t.eq_ignore_ascii_case("SILENT")
    });
    let progress_card = progress.finish_with_v2_outcome(run_result.as_ref().err().copied());
    let interrupted_by_restart = run_result.is_err()
        && (super::is_hard_stopping() || super::STOPPING.load(Ordering::Acquire))
        && !ctx.active_cancelled.load(Ordering::Acquire);
    let saved_restart_attempt = if interrupted_by_restart
        && let Some((meta, attempt)) = peer_recovery
        && matches!(meta.intent.as_str(), "dispatch" | "followup")
    {
        let rec = super::restart_recovery::PendingRestartRecovery {
            version: super::restart_recovery::RESTART_RECOVERY_VERSION,
            msg_id,
            channel_id: channel.get(),
            sender_id: 0,
            msg_type: 0,
            is_delegate: false,
            is_clone: false,
            lane_or_clone_key: lane_key.clone(),
            bot_actor: meta.to_actor.clone(),
            interrupted_epoch: crate::live_trace::now_epoch_secs(),
            replay_count: attempt,
            content: prompt.to_owned(),
            reference_id: None,
            attachments: Vec::new(),
            trace_card_id: progress_card.as_ref().map(|(c, _, _, _)| c.get()),
            peer_bus: Some(meta.clone()),
        };
        let _ = super::restart_recovery::save_pending_restart(&ctx.state_dir, &rec);
        Some(attempt)
    } else {
        None
    };
    if let Some((card, ref summary, ref silent_receipt, ref failure_v2)) = progress_card {
        if run_result.is_ok() {
            if is_silent_no_reply && let Some(receipt) = silent_receipt.as_deref() {
                let _ = ctx.api.trace_collapse_v2(channel, synth_id, card, receipt);
            } else {
                let _ = ctx
                    .api
                    .trace_delete_or_collapse_v2_by_id(channel, card, summary);
            }
        } else if !interrupted_by_restart && let Some(v2) = failure_v2 {
            let _ = ctx.api.trace_finalize_v2(channel, synth_id, card, v2);
        } else if let Some(attempt) = saved_restart_attempt {
            if attempt < super::restart_recovery::RESTART_RECOVERY_MAX_AUTO_REPLAYS {
                let _ = ctx.api.trace_collapse_v2(
                    channel,
                    synth_id,
                    card,
                    crate::i18n::restart_auto_resuming_notice(ctx.daemon.default_locale),
                );
            } else {
                let rows = super::restart_recovery::build_manual_resume_row(
                    &lane_key,
                    msg_id,
                    ctx.daemon.default_locale,
                );
                let _ = ctx.api.trace_collapse_v2_with_components(
                    channel,
                    synth_id,
                    card,
                    crate::i18n::restart_paused_duplicate_guard_notice(ctx.daemon.default_locale),
                    &rows,
                );
            }
        } else {
            let collapse_summary = select_collapse_summary_with_context(
                summary,
                interrupted_by_restart,
                Some(&trace_header_note),
                ctx.daemon.default_locale,
            );
            let _ = ctx
                .api
                .trace_collapse_v2(channel, synth_id, card, &collapse_summary);
        }
    }
    let (out, render_engine, model_meta) = match run_result {
        Ok(v) => {
            if let Some(pending) = super::restart_recovery::load_pending_restart(&ctx.state_dir)
                && pending.msg_id == msg_id
            {
                super::restart_recovery::clear_pending_restart(&ctx.state_dir);
            }
            v
        }
        Err(reason) => {
            if interrupted_by_restart {
                return Err("restarting");
            }
            return Err(reason);
        }
    };
    let trimmed = out.text.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("NO_REPLY")
        || trimmed.eq_ignore_ascii_case("SILENT")
    {
        super::cockpit::clear_stale_failure_for_channel(channel.get());
        return Ok((trimmed.to_owned(), None));
    }
    let badge_dec = super::model_badge::BadgeDecoration::with_footer_notice(
        model_meta.evaluate_badge(
            &format!("route:{}", ctx.route.spec.lane_key),
            ctx.daemon
                .effective_route_model_badge(&ctx.route.spec.lane_key),
            ctx.daemon.default_locale,
        ),
        {
            let scope_key = format!("route:{}", ctx.route.spec.lane_key);
            let now = crate::live_trace::now_epoch_secs();
            ctx.image_guard.record_activity(&scope_key, now);
            let ov = ctx.overrides.get(&ctx.route.spec.lane_key);
            super::image_guard::resolve_agy_transcript_for_route(&ctx.route, ov.as_ref()).and_then(
                |(tp, is_desk)| {
                    ctx.image_guard.evaluate_reply_footer(
                        &scope_key,
                        &tp,
                        is_desk,
                        !is_desk && model_meta.engine == ActiveEngine::Agy,
                        &ctx.daemon.hot_media().image_guard,
                        ctx.daemon.default_locale,
                        now,
                    )
                },
            )
        },
    );
    let home_dir = crate::platform::paths::user_home_dir();
    let full_text = format!("{header_note}\n\n{trimmed}");
    let (body_for_render, trailing_dec) = if header_note.starts_with("-# ") {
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
            engine: render_engine,
            workspace_root: Some(cwd),
            home_dir: home_dir.as_deref(),
        },
        ctx.daemon.default_locale,
        ctx.daemon.config.delivery.max_inline_chars,
        ctx.daemon.config.delivery.render_diagrams,
    );
    let base_flags = peer_reply_base_flags(reply_notify);
    let sent_ids = send_standalone_with_options_and_decoration(
        &ctx.api,
        channel,
        &plan,
        base_flags,
        None,
        None,
        None,
        trailing_dec,
    )?;
    let first_sent_id = sent_ids.first().copied();
    if let Some(last) = sent_ids.last() {
        bump_watermark(&ctx.watermark, &ctx.state_dir, *last);
    }
    sync_headless_outbound_cockpit(
        &ctx.route.spec.surface,
        cockpit_policy,
        &ctx.route.bot.actor_key,
        channel.get(),
        first_sent_id,
        trimmed,
    );
    Ok((trimmed.to_owned(), first_sent_id))
}

/// Direct headless solo-lane turn triggered by authenticated External Voice Ingress.
/// Skips Gateway owner-author readback (the echoed prompt message is authored by the Bot),
/// replies referencing `echo_msg_id` with `replied_user: false` + explicit `mention_owner`
/// so the owner reliably receives a native L1 mobile notification and badge.
pub(crate) fn execute_ingress_headless_turn(
    ctx: &LaneContext,
    telemetry: &super::telemetry::DaemonTelemetry,
    queued_guard: Option<super::telemetry::LaneQueuedGuard>,
    synth_msg_id: u64,
    echo_msg_id: Option<Id>,
    prompt: &str,
) -> Result<(String, Option<Id>)> {
    let (cwd, _, _, _) = extract_headless_common(&ctx.route).ok_or("runtime_unsupported")?;
    let channel = ctx.route.spec.channel;
    let owner = ctx.daemon.config.owner;
    let anchor_id = echo_msg_id
        .or_else(|| Id::new(synth_msg_id.max(1)))
        .ok_or("ingress_msg_id")?;

    let (bot_guard, _in_flight_guard, _reset) =
        acquire_queued_headless_slot(ctx, telemetry, queued_guard)?;
    let progress = ProgressHandle::start_standalone_with_stop(
        Arc::clone(&ctx.api),
        channel,
        anchor_id,
        Some(cwd.to_path_buf()),
        None,
        Some(ctx.route.spec.lane_key.clone()),
    );
    let lane_key = ctx.route.spec.lane_key.clone();
    let run_result = run_headless_engine_turn(
        ctx,
        &bot_guard,
        anchor_id,
        channel,
        prompt,
        progress.sender(),
        &|| {
            ctx.live.load(Ordering::Acquire)
                && !super::is_hard_stopping()
                && !ctx.active_cancelled.load(Ordering::Acquire)
        },
        || {
            let _ = super::emit(json!({"ingress_first_step": synth_msg_id, "lane": lane_key}));
        },
    );
    let is_silent_no_reply = run_result.as_ref().is_ok_and(|(out, _, _)| {
        let t = out.text.trim();
        t.is_empty() || t.eq_ignore_ascii_case("NO_REPLY") || t.eq_ignore_ascii_case("SILENT")
    });
    let progress_card = progress.finish_with_v2_outcome(run_result.as_ref().err().copied());
    if let Some((card, ref summary, ref silent_receipt, ref failure_v2)) = progress_card {
        if run_result.is_ok() {
            if is_silent_no_reply && let Some(receipt) = silent_receipt.as_deref() {
                let _ = ctx.api.trace_collapse_v2(channel, anchor_id, card, receipt);
            } else {
                let _ = ctx
                    .api
                    .trace_delete_or_collapse_v2_by_id(channel, card, summary);
            }
        } else if let Some(v2) = failure_v2 {
            let _ = ctx.api.trace_finalize_v2(channel, anchor_id, card, v2);
        }
    }
    let (out, render_engine, model_meta) = run_result?;
    let trimmed = out.text.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("NO_REPLY")
        || trimmed.eq_ignore_ascii_case("SILENT")
    {
        super::cockpit::clear_stale_failure_for_channel(channel.get());
        return Ok((trimmed.to_owned(), None));
    }
    let badge_dec = super::model_badge::BadgeDecoration::with_footer_notice(
        model_meta.evaluate_badge(
            &format!("route:{}", ctx.route.spec.lane_key),
            ctx.daemon
                .effective_route_model_badge(&ctx.route.spec.lane_key),
            ctx.daemon.default_locale,
        ),
        {
            let scope_key = format!("route:{}", ctx.route.spec.lane_key);
            let now = crate::live_trace::now_epoch_secs();
            ctx.image_guard.record_activity(&scope_key, now);
            let ov = ctx.overrides.get(&ctx.route.spec.lane_key);
            super::image_guard::resolve_agy_transcript_for_route(&ctx.route, ov.as_ref()).and_then(
                |(tp, is_desk)| {
                    ctx.image_guard.evaluate_reply_footer(
                        &scope_key,
                        &tp,
                        is_desk,
                        !is_desk && model_meta.engine == ActiveEngine::Agy,
                        &ctx.daemon.hot_media().image_guard,
                        ctx.daemon.default_locale,
                        now,
                    )
                },
            )
        },
    );
    let home_dir = crate::platform::paths::user_home_dir();
    let plan = render_for_discord_delivery_with_options(
        trimmed,
        &RenderContext {
            engine: render_engine,
            workspace_root: Some(cwd),
            home_dir: home_dir.as_deref(),
        },
        ctx.daemon.default_locale,
        ctx.daemon.config.delivery.max_inline_chars,
        ctx.daemon.config.delivery.render_diagrams,
    );
    let reply_anchor = echo_msg_id.map(|id| (id, false));
    let sent_ids = send_standalone_with_options_and_decoration(
        &ctx.api,
        channel,
        &plan,
        0,
        None,
        Some(owner.get()),
        reply_anchor,
        badge_dec.as_ref(),
    )?;
    let first_sent_id = sent_ids.first().copied();
    if let Some(last) = sent_ids.last() {
        bump_watermark(&ctx.watermark, &ctx.state_dir, *last);
    }
    sync_headless_outbound_cockpit(
        &ctx.route.spec.surface,
        super::cockpit::CockpitCompletionPolicy::InsertOrRefresh,
        &ctx.route.bot.actor_key,
        channel.get(),
        first_sent_id,
        trimmed,
    );
    Ok((trimmed.to_owned(), first_sent_id))
}

pub(crate) fn execute_lane_turn(ctx: &LaneContext, msg: InboundMessage) -> Result<()> {
    let initiator_bot = match &msg.origin {
        InboundOrigin::CollabPeer { bot_id, .. } => Some(bot_id.get()),
        _ => None,
    };
    let chain_root = msg.reference_id.map(Id::get).unwrap_or(msg.id.get());
    let res = execute_lane_turn_inner(ctx, msg.clone());
    if let Err(reason) = res
        && initiator_bot.is_some()
        && ctx.route.collab.is_some()
        && !super::STOPPING.load(Ordering::Acquire)
    {
        notify_collab_held_failure(ctx, &msg, initiator_bot, reason, None, chain_root);
    }
    res
}

fn execute_lane_turn_inner(ctx: &LaneContext, msg: InboundMessage) -> Result<()> {
    let guild = ctx.daemon.config.guild;
    let owner = ctx.daemon.config.owner;
    let bot_id = ctx.route.bot.bot;
    let active = || {
        ctx.live.load(Ordering::Acquire)
            && !super::is_hard_stopping()
            && ctx.daemon.check_daemon_legacy_guard().is_ok()
    };
    let collab_route = ctx.route.collab.as_ref();
    let is_collab = collab_route.is_some();
    let route_to_home = collab_route.is_some_and(|r| r.deliver_to_home) && ctx.home.is_some();
    if !active() {
        return Err("validation");
    }
    if let Err(err) = super::check::check_route_scope_diagnosed(&ctx.daemon, &ctx.api, &ctx.route) {
        super::check::report_route_scope_denied(&ctx.route, &err);
        if matches!(&msg.origin, InboundOrigin::SoloOwner)
            && matches!(
                err,
                ScopeCheckFailure::Fetch(ScopeFetchError::Transient | ScopeFetchError::RateLimited)
            )
        {
            let notice = crate::i18n::transient_scope_error_notice(ctx.daemon.default_locale);
            let _ = ctx
                .api
                .send_standalone_segment(msg.channel, notice, 0, None, &[]);
        }
        return Err("validation");
    }
    if route_to_home
        && let Some(home) = &ctx.home
        && !super::check::check_solo_channel_scope(
            &ctx.daemon,
            &ctx.api,
            home.channel.get(),
            bot_id.get(),
        )
    {
        return Err("validation");
    }
    let peer_sender = match &msg.origin {
        InboundOrigin::CollabPeer {
            actor_key,
            bot_id,
            is_notify,
        } => Some((actor_key.clone(), *bot_id, *is_notify)),
        _ => None,
    };
    let is_solo_delegate = matches!(msg.origin, InboundOrigin::SoloDelegate { .. });
    let (sender_id, sender_is_bot, shared_require_mention) = match &msg.origin {
        InboundOrigin::CollabPeer { bot_id, .. } => (*bot_id, true, false),
        InboundOrigin::SharedHuman {
            sender_id,
            require_mention,
        } => (*sender_id, false, *require_mention),
        InboundOrigin::SoloDelegate { sender_id } => (*sender_id, false, false),
        InboundOrigin::SoloOwner | InboundOrigin::CollabOwner => (owner, false, false),
    };
    let authoritative = match if sender_is_bot {
        ctx.api
            .fetch_verified_peer_message_diagnosed(guild, msg.channel, sender_id, msg.id)
    } else {
        ctx.api
            .fetch_verified_message_diagnosed(guild, msg.channel, sender_id, msg.id)
    } {
        Ok(val) => val,
        Err(err) => {
            let reason = ScopeCheckFailure::Fetch(err).to_diagnostic_json();
            let _ = super::emit(json!({
                "authoritative_readback_failed": msg.id,
                "channel": msg.channel,
                "lane": ctx.route.spec.lane_key,
                "reason": reason["reason"],
            }));
            if matches!(&msg.origin, InboundOrigin::SoloOwner)
                && matches!(
                    err,
                    ScopeFetchError::Transient | ScopeFetchError::RateLimited
                )
            {
                let notice = crate::i18n::transient_scope_error_notice(ctx.daemon.default_locale);
                let _ = ctx
                    .api
                    .send_standalone_segment(msg.channel, notice, 0, None, &[]);
            }
            return Err("validation");
        }
    };
    if !verify_authoritative_matches(&authoritative, &msg) {
        let _ = super::emit(json!({
            "authoritative_readback_failed": msg.id,
            "channel": msg.channel,
            "lane": ctx.route.spec.lane_key,
            "reason": "content_mismatch",
        }));
        return Err("validation");
    }
    if !active() {
        return Err("validation");
    }
    if is_solo_delegate && !verify_explicit_bot_mention(&authoritative, bot_id) {
        return Ok(());
    }
    if (sender_is_bot || shared_require_mention)
        && !verify_peer_target(
            &ctx.api,
            msg.channel,
            bot_id,
            &authoritative,
            msg.reference_id,
        )
    {
        if sender_is_bot {
            return Err("validation");
        }
        return Ok(());
    }

    let entered_phase = if msg.recovery_replay_attempt == 0 {
        "entered".to_owned()
    } else {
        format!("entered-r{}", msg.recovery_replay_attempt)
    };
    let mark =
        |phase: &str| reserve_turn_phase(&ctx.state_dir, msg.id, phase).map_err(|_| "record");
    if !mark(&entered_phase)? {
        return Ok(());
    }
    if let Some(pending) = super::restart_recovery::load_pending_restart(&ctx.state_dir)
        && msg.id.get() > pending.msg_id
    {
        super::restart_recovery::clear_pending_restart(&ctx.state_dir);
    }
    bump_watermark(&ctx.watermark, &ctx.state_dir, msg.id);

    if is_solo_delegate {
        let mut evt = json!({
            "delegate_turn_started": msg.id,
            "lane": ctx.route.spec.lane_key,
            "bot": ctx.route.bot.actor_key,
            "channel": msg.channel,
            "sender_id": sender_id,
            "acting_user": sender_id,
            "resource_owner": ctx.daemon.config.owner,
        });
        if let Some(lbl) = ctx.daemon.delegate_label(sender_id.get()) {
            evt["delegate_label"] = json!(lbl);
        }
        let _ = super::emit(evt);
    }
    if matches!(msg.origin, InboundOrigin::SoloOwner)
        && let Some(ledger_mutex) = &ctx.collab_ledger
        && let Ok(mut ledger) = ledger_mutex.lock()
    {
        let _ = ledger.refresh_auto_turns_from_solo_owner();
    }

    let initiator_bot = peer_sender.as_ref().map(|(_, bid, _)| bid.get());
    let is_desktop_pull = matches!(
        ctx.route.spec.runtime,
        DaemonRuntimeSpec::DesktopPull { .. }
    );
    let Some(admission) = admit_collab_inbound(
        ctx,
        collab_route,
        &msg,
        &peer_sender,
        initiator_bot,
        is_desktop_pull,
    )?
    else {
        return Ok(());
    };
    let admitted_turn = admission.admitted_turn;
    let one_way_wakeup = admission.one_way_wakeup;

    if is_desktop_pull {
        return enqueue_desktop_pull_turn(
            ctx,
            collab_route,
            &msg,
            &authoritative,
            &peer_sender,
            sender_id,
            sender_is_bot,
            is_collab,
            route_to_home,
            admitted_turn.as_ref(),
            one_way_wakeup,
            &mark,
        );
    }

    let (cwd, _, _, _) = extract_headless_common(&ctx.route).ok_or("runtime_unsupported")?;

    let _ = super::emit(json!({
        "started": msg.id,
        "lane": ctx.route.spec.lane_key,
        "bot": ctx.route.bot.actor_key,
        "channel": msg.channel,
    }));

    let quote_block = msg.reference_id.and_then(|ref_id| {
        let inline = authoritative
            .get("referenced_message")
            .filter(|v| {
                v.is_object()
                    && v["id"].as_str() == Some(ref_id.to_string().as_str())
                    && v["channel_id"].as_str() == Some(msg.channel.to_string().as_str())
            })
            .cloned();
        let quote = inline.or_else(|| ctx.api.fetch_message_optional(msg.channel, ref_id))?;
        let bot_label = ctx
            .route
            .bot
            .display_name
            .as_deref()
            .or(Some(ctx.route.bot.actor_key.as_str()));
        let del_labels = ctx.daemon.delegate_label_map();
        Some(format_quote_block_with_delegates(
            &quote,
            owner,
            bot_id,
            bot_label,
            &del_labels,
        ))
    });
    let downloaded = download_attachments(&ctx.state_dir, msg.id, &msg.attachments);
    if let Some(notice) =
        attachment_only_failure_notice(&msg.content, &downloaded, ctx.daemon.default_locale)
    {
        let flags = if sender_is_bot {
            FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        };
        let ping = !sender_is_bot && ctx.daemon.config.notify_replied_user;
        let _ = ctx
            .api
            .send_reply_segment(msg.channel, msg.id, &notice, flags, ping, &[]);
        bump_watermark(&ctx.watermark, &ctx.state_dir, msg.id);
        let _ = super::emit(json!({
            "attachment_rejected": msg.id,
            "lane": ctx.route.spec.lane_key,
            "channel": msg.channel,
            "failures": crate::lane_runtime::summarize_attachment_failures(&downloaded),
        }));
        return Ok(());
    }
    let bot_guard = ctx.conv_locks.lock("bot", &ctx.route.bot.actor_key);
    if !active() {
        return Err("restarting");
    }
    ctx.active_cancelled.store(false, Ordering::Release);
    let _reset = ActiveResetGuard(&ctx.active_cancelled);
    let bridge_url = discord_jump_url(guild, msg.channel, msg.id);
    let sender_label = match (collab_route, &peer_sender) {
        (Some(route), Some((actor_key, _, _))) => peer_display_label(
            actor_key,
            route.peer_names.get(actor_key).map(String::as_str),
        ),
        _ => "Owner".to_owned(),
    };
    let trace_channel = if route_to_home {
        ctx.home.as_ref().map(|h| h.channel).unwrap_or(msg.channel)
    } else {
        msg.channel
    };
    let media_cfg = ctx.daemon.hot_media();
    let echo_mode = media_cfg.audio.echo_transcript;
    let is_trace_mode = echo_mode == crate::daemon_config::EchoTranscriptMode::Trace;
    let make_progress = || {
        if route_to_home {
            let note = format!("-# 📥 来自 {sender_label} 协作派单 · [桥接原帖]({bridge_url})");
            ProgressHandle::start_standalone_with_stop(
                Arc::clone(&ctx.api),
                trace_channel,
                msg.id,
                Some(cwd.to_path_buf()),
                Some(note),
                Some(ctx.route.spec.lane_key.clone()),
            )
        } else {
            ProgressHandle::start_with_stop(
                Arc::clone(&ctx.api),
                trace_channel,
                msg.id,
                Some(cwd.to_path_buf()),
                Some(ctx.route.spec.lane_key.clone()),
            )
        }
    };
    let wh_target =
        super::media::webhook_echo::is_owner_inbound_origin(&msg.origin, ctx.daemon.config.owner)
            .then(
                || super::media::webhook_echo::OwnerTranscriptWebhookTarget {
                    actor_key: &ctx.route.bot.actor_key,
                    owner_id: ctx.daemon.config.owner,
                    parent_channel: msg.channel,
                    thread_id: None,
                },
            );
    let (progress, media_batch, voice_placeholder) = if is_trace_mode {
        let progress = make_progress();
        let mut retry_shown = false;
        let (media_batch, ph) = super::media::preprocess_downloaded_attachments_with_voice_ui(
            &media_cfg,
            &ctx.state_dir,
            &downloaded,
            None,
            || {
                let _ = ctx.api.trigger_typing(trace_channel);
                if let Some(tx) = progress.sender() {
                    let _ = tx.try_send(crate::live_trace::LiveEvent::EphemeralStatus {
                        text: Some(super::media::transcribing_status_text(
                            ctx.daemon.default_locale,
                        )),
                    });
                }
            },
            |reason| {
                if !retry_shown {
                    retry_shown = true;
                    if let Some(tx) = progress.sender() {
                        let _ = tx.try_send(crate::live_trace::LiveEvent::EphemeralStatus {
                            text: Some(crate::i18n::stt_retrying_ephemeral_status(
                                reason,
                                ctx.daemon.default_locale,
                            )),
                        });
                    }
                }
            },
        );
        (progress, media_batch, ph)
    } else {
        let voice_ui = super::media::NativeVoiceProgressContext::new(
            Arc::clone(&ctx.api),
            Arc::clone(&ctx.echo_store),
            msg.channel,
            echo_mode,
            msg.recovery_replay_attempt,
            wh_target,
            ctx.daemon.default_locale,
        );
        let (media_batch, ph) = super::media::preprocess_downloaded_attachments_with_voice_ui(
            &media_cfg,
            &ctx.state_dir,
            &downloaded,
            Some(voice_ui),
            || {},
            |_| {},
        );
        let progress = make_progress();
        (progress, media_batch, ph)
    };
    if media_batch.any_audio_attempted {
        if let Some(tx) = progress.sender() {
            let status_text = match echo_mode {
                crate::daemon_config::EchoTranscriptMode::Trace => {
                    media_batch.primary_transcript.as_deref().map(|t| {
                        super::media::format_trace_transcript_preview(t, ctx.daemon.default_locale)
                    })
                }
                _ => None,
            };
            let _ =
                tx.try_send(crate::live_trace::LiveEvent::EphemeralStatus { text: status_text });
        }
        if msg.recovery_replay_attempt == 0 {
            super::media::emit_native_voice_echo_or_fail_open_if_needed(
                &ctx.api,
                &ctx.echo_store,
                msg.channel,
                msg.id,
                echo_mode,
                media_batch.primary_audio.as_ref(),
                media_batch.primary_audio_error.as_deref(),
                false,
                ctx.daemon.default_locale,
                wh_target,
                voice_placeholder,
            );
        } else if let Some(ph) = voice_placeholder {
            super::media::placeholder::cleanup_placeholder(ph);
        }
    } else if let Some(ph) = voice_placeholder {
        super::media::placeholder::cleanup_placeholder(ph);
    }
    super::media::retain::retain_batch_async(
        &media_cfg,
        &ctx.daemon.config.state_dir,
        "discord",
        &ctx.route.bot.actor_key,
        msg.id.get(),
        &media_batch,
    );
    let raw_base_prompt_inner = build_prompt_with_media_in(
        &msg.content,
        quote_block.as_deref(),
        &media_batch.items,
        ctx.daemon.default_locale,
    );
    let raw_base_prompt = if msg.recovery_replay_attempt > 0 {
        format!(
            "{}\n\n{raw_base_prompt_inner}",
            super::restart_recovery::format_recovery_guardrail_prefix(ctx.daemon.default_locale)
        )
    } else {
        raw_base_prompt_inner
    };
    let base_prompt = if is_solo_delegate {
        let speaker = resolve_delegate_display_label(
            ctx.daemon.delegate_label(sender_id.get()),
            &authoritative,
            sender_id,
        );
        let prefix =
            format_delegate_prompt_prefix(sender_id, &speaker, owner, ctx.daemon.default_locale);
        format!("{prefix}\n\n{raw_base_prompt}")
    } else {
        raw_base_prompt
    };
    let prompt = match (collab_route, &peer_sender, &admitted_turn) {
        (Some(_route), Some((actor_key, bid, _)), Some(admitted)) => {
            let env = format_peer_envelope(
                actor_key,
                bid.get(),
                admitted.hop,
                admitted.effective_max_hops,
                admitted.chain_root,
                &base_prompt,
            );
            let hint = if admitted.can_handoff_to_bot {
                format!(
                    "（协作协议：若需对方继续处理，请在首行以 @{actor_key} 开头；若已完成或仅同步结论，请在首行以 [完结] 或 [通知] 开头。）"
                )
            } else {
                "（协作协议：本轮已达自动协作上限，请直接给出收束结论，勿继续 @ 对方；系统会自动交由主人决策。）".to_owned()
            };
            if let Some(warn) = format_budget_warning(admitted.remaining_budget) {
                format!("{env}\n\n{hint}\n{warn}")
            } else {
                format!("{env}\n\n{hint}")
            }
        }
        (Some(route), None, None) => {
            let peers = route
                .peers
                .keys()
                .map(|k| format!("@{k}"))
                .collect::<Vec<_>>()
                .join(" / ");
            format!(
                "[协作频道 #{ch}]\n{base_prompt}\n\n（协作协议：如需唤起白名单同行 Bot（{peers}）继续协作，请在首行以对方 @标识 开头；普通回复或收束可正常回复，或以 [完结] / [通知] 开头。）",
                ch = msg.channel
            )
        }
        _ => base_prompt,
    };

    let lane_key = ctx.route.spec.lane_key.clone();
    let engine_res = run_headless_engine_turn(
        ctx,
        &bot_guard,
        msg.id,
        msg.channel,
        &prompt,
        progress.sender(),
        &|| {
            ctx.live.load(Ordering::Acquire)
                && !super::is_hard_stopping()
                && !ctx.active_cancelled.load(Ordering::Acquire)
        },
        || {
            let _ = super::emit(json!({"first_step": msg.id, "lane": lane_key}));
        },
    );
    let progress_card = progress.finish_err(engine_res.as_ref().err().copied());
    let (run_result, render_engine, model_meta) = match engine_res {
        Ok((out, re, meta)) => (Ok(out.text), re, Some(meta)),
        Err(e) => (
            Err(e),
            effective_engine_for_route(
                &ctx.route,
                ctx.overrides.get(&ctx.route.spec.lane_key).as_ref(),
            )
            .render_engine(),
            None,
        ),
    };

    if ctx.active_cancelled.load(Ordering::Acquire) {
        let _ = mark("braked");
        super::restart_recovery::clear_pending_restart(&ctx.state_dir);
        if let Some((card, ref summary)) = progress_card {
            let _ = ctx
                .api
                .trace_collapse_v2(trace_channel, msg.id, card, summary);
        }
        if let Some(ledger_mutex) = &ctx.collab_ledger
            && let Ok(mut ledger) = ledger_mutex.lock()
        {
            let chain_root = admitted_turn
                .as_ref()
                .map(|t| t.chain_root)
                .unwrap_or(msg.id.get());
            let _ = ledger.mark_chain_escalated(
                msg.channel.get(),
                chain_root,
                EscalationReason::OwnerBrake,
                true,
            );
        }
        if sender_is_bot && active() {
            let home_ch = ctx.home.as_ref().map(|h| h.channel).unwrap_or(msg.channel);
            let esc_text = format_escalation_notice(
                initiator_bot,
                &EscalationReason::OwnerBrake,
                home_ch,
                None,
                "主人触发 🟥 急刹中断当前执行",
            );
            let esc_flags = if suppress_embeds_for_text(&esc_text) {
                FLAG_SUPPRESS_EMBEDS
            } else {
                0
            };
            let esc_req = post_collab_with_flags(
                msg.channel.get(),
                msg.id.get(),
                &esc_text,
                esc_flags,
                initiator_bot,
            );
            let _ = ReservedReply {
                bot: bot_id,
                guild,
                channel: msg.channel,
                sender: sender_id,
                original: msg.id,
                question: &msg.content,
                answer: &esc_text,
            }
            .deliver_collab_with_options(
                &ctx.api,
                &json!({"bot": bot_id.get(), "request": esc_req}),
                sender_is_bot,
                esc_flags,
                initiator_bot,
                &[],
                || {
                    active()
                        && super::check::check_route_scope(&ctx.daemon, &ctx.api, &ctx.route)
                        && active()
                },
            );
        }
        return super::emit(json!({
            "collab_interrupted": msg.id,
            "lane": ctx.route.spec.lane_key,
            "channel": msg.channel,
        }));
    }

    if (super::is_hard_stopping() || super::STOPPING.load(Ordering::Acquire)) && run_result.is_err()
    {
        let _ = mark("restarting");
        let recoverable = matches!(ctx.route.spec.surface, RouteSurfaceSpec::PrivateSolo)
            && matches!(
                msg.origin,
                InboundOrigin::SoloOwner | InboundOrigin::SoloDelegate { .. }
            );
        if recoverable {
            let rec = super::restart_recovery::PendingRestartRecovery {
                version: super::restart_recovery::RESTART_RECOVERY_VERSION,
                msg_id: msg.id.get(),
                channel_id: msg.channel.get(),
                sender_id: sender_id.get(),
                msg_type: msg.msg_type,
                is_delegate: is_solo_delegate,
                is_clone: false,
                lane_or_clone_key: ctx.route.spec.lane_key.clone(),
                bot_actor: ctx.route.bot.actor_key.clone(),
                interrupted_epoch: crate::live_trace::now_epoch_secs(),
                replay_count: msg.recovery_replay_attempt,
                content: msg.content.clone(),
                reference_id: msg.reference_id.map(Id::get),
                attachments: msg.attachments.clone(),
                trace_card_id: progress_card.as_ref().map(|(c, _)| c.get()),
                peer_bus: None,
            };
            let _ = super::restart_recovery::save_pending_restart(&ctx.state_dir, &rec);
        }
        if let Some((card, _)) = progress_card {
            if recoverable {
                if msg.recovery_replay_attempt
                    < super::restart_recovery::RESTART_RECOVERY_MAX_AUTO_REPLAYS
                {
                    let _ = ctx.api.trace_collapse_v2(
                        trace_channel,
                        msg.id,
                        card,
                        crate::i18n::restart_auto_resuming_notice(ctx.daemon.default_locale),
                    );
                } else {
                    let rows = super::restart_recovery::build_manual_resume_row(
                        &ctx.route.spec.lane_key,
                        msg.id.get(),
                        ctx.daemon.default_locale,
                    );
                    let _ = ctx.api.trace_collapse_v2_with_components(
                        trace_channel,
                        msg.id,
                        card,
                        crate::i18n::restart_paused_duplicate_guard_notice(
                            ctx.daemon.default_locale,
                        ),
                        &rows,
                    );
                }
            } else {
                let _ = ctx.api.trace_collapse_v2(
                    trace_channel,
                    msg.id,
                    card,
                    crate::i18n::restart_orphan_notice(ctx.daemon.default_locale),
                );
            }
        }
        return Err("restarting");
    }

    let failure = run_result.as_ref().err().copied();
    let home_dir = crate::platform::paths::user_home_dir();

    if route_to_home {
        return deliver_collab_to_home(
            ctx,
            collab_route,
            &msg,
            cwd,
            render_engine,
            home_dir.as_deref(),
            &sender_label,
            &bridge_url,
            initiator_bot,
            sender_id,
            sender_is_bot,
            admitted_turn.as_ref(),
            progress_card,
            trace_channel,
            run_result,
            failure,
            &mark,
            &active,
        );
    }

    deliver_inline_turn(
        ctx,
        collab_route,
        &msg,
        cwd,
        render_engine,
        home_dir.as_deref(),
        initiator_bot,
        sender_id,
        sender_is_bot,
        is_collab,
        admitted_turn.as_ref(),
        progress_card,
        trace_channel,
        run_result,
        failure,
        model_meta.as_ref(),
        &mark,
        &active,
    )
}

struct CollabAdmission {
    admitted_turn: Option<AdmittedTurn>,
    one_way_wakeup: bool,
}

fn admit_collab_inbound(
    ctx: &LaneContext,
    collab_route: Option<&crate::lane_runtime::CollabRoute>,
    msg: &InboundMessage,
    peer_sender: &Option<(String, Id, bool)>,
    initiator_bot: Option<u64>,
    is_desktop_pull: bool,
) -> Result<Option<CollabAdmission>> {
    let mut admitted_turn: Option<AdmittedTurn> = None;
    let mut one_way_wakeup = false;
    if let Some(route) = collab_route {
        let mut inbound_escalation: Option<(u64, EscalationReason)> = None;
        {
            let ledger_mutex = ctx.collab_ledger.as_ref().ok_or("record")?;
            let mut ledger = ledger_mutex.lock().map_err(|_| "record")?;
            match &peer_sender {
                None => {
                    let cmd = parse_owner_collab_command(&msg.content);
                    let extra = ledger
                        .apply_owner_command(
                            msg.channel.get(),
                            msg.id.get(),
                            msg.reference_id.map(Id::get),
                            cmd,
                        )
                        .map_err(|_| "record")?;
                    if cmd == OwnerCollabCommand::HardClose {
                        ctx.active_cancelled.store(true, Ordering::Release);
                        let _ = super::emit(json!({
                            "collab_owner_closed": msg.id,
                            "lane": ctx.route.spec.lane_key,
                            "channel": msg.channel,
                        }));
                        return Ok(None);
                    }
                    if extra > 0 {
                        let _ = super::emit(json!({
                            "collab_owner_resumed": msg.id,
                            "lane": ctx.route.spec.lane_key,
                            "channel": msg.channel,
                            "extra_turns": extra,
                        }));
                    }
                }
                Some((actor_key, _, is_notify)) => {
                    let inbound_hash = normalize_for_loop_detect(&msg.content);
                    let admitted = ledger
                        .admit_peer_turn(PeerAdmitRequest {
                            surface: &route.surface,
                            msg_id: msg.id.get(),
                            reply_to: msg.reference_id.map(Id::get),
                            is_notify: *is_notify,
                            limits: route.limits,
                            sender_actor: Some(actor_key.as_str()),
                            receiver_actor: Some(route.self_actor.actor_key.as_str()),
                            normalized_content_hash: (!inbound_hash.is_empty())
                                .then_some(inbound_hash.as_str()),
                            now_epoch: now_epoch_secs(),
                            per_chain_auto_turns: false,
                        })
                        .map_err(|_| "record")?;
                    match admitted {
                        Ok(turn) => admitted_turn = Some(turn),
                        Err(AdmitError::NotifyTerminal) if is_desktop_pull && *is_notify => {
                            // Wake the desktop coordinator once for `[完结]` / `[升级人工]` / `[失败通知]`,
                            // while keeping the chain closed so no auto-loop can start.
                            one_way_wakeup = true;
                        }
                        Err(AdmitError::NotifyTerminal | AdmitError::Duplicate) => {
                            let _ = super::emit(json!({
                                "collab_ignored": msg.id,
                                "lane": ctx.route.spec.lane_key,
                                "channel": msg.channel,
                            }));
                            return Ok(None);
                        }
                        Err(AdmitError::BrakeActive) => {
                            let _ = super::emit(json!({
                                "collab_braked": msg.id,
                                "lane": ctx.route.spec.lane_key,
                                "channel": msg.channel,
                            }));
                            return Ok(None);
                        }
                        Err(AdmitError::EscalatedToHuman { chain_root, .. }) => {
                            let _ = super::emit(json!({
                                "collab_escalated_frozen": msg.id,
                                "lane": ctx.route.spec.lane_key,
                                "chain_root": chain_root,
                                "channel": msg.channel,
                            }));
                            return Ok(None);
                        }
                        Err(AdmitError::HopLimitExceeded { hop, max_hops }) => {
                            let root = msg.reference_id.map(Id::get).unwrap_or(msg.id.get());
                            let reason = EscalationReason::HopLimitReached { hop, max_hops };
                            let _ = ledger.mark_chain_escalated(
                                msg.channel.get(),
                                root,
                                reason.clone(),
                                true,
                            );
                            inbound_escalation = Some((root, reason));
                        }
                        Err(AdmitError::AutoTurnLimitExceeded { turns, max_turns }) => {
                            let root = msg.reference_id.map(Id::get).unwrap_or(msg.id.get());
                            let reason =
                                EscalationReason::AutoTurnLimitReached { turns, max_turns };
                            let _ = ledger.mark_chain_escalated(
                                msg.channel.get(),
                                root,
                                reason.clone(),
                                true,
                            );
                            inbound_escalation = Some((root, reason));
                        }
                        Err(AdmitError::HighFrequencyLoop {
                            chain_root,
                            count,
                            window_secs,
                        }) => {
                            let reason = EscalationReason::HighFrequencyLoop { count, window_secs };
                            let _ = ledger.mark_chain_escalated(
                                msg.channel.get(),
                                chain_root,
                                reason.clone(),
                                true,
                            );
                            inbound_escalation = Some((chain_root, reason));
                        }
                        Err(AdmitError::RepeatedOutput {
                            chain_root,
                            actor_key,
                            repeats,
                        }) => {
                            let reason = EscalationReason::RepeatedOutput { actor_key, repeats };
                            let _ = ledger.mark_chain_escalated(
                                msg.channel.get(),
                                chain_root,
                                reason.clone(),
                                true,
                            );
                            inbound_escalation = Some((chain_root, reason));
                        }
                        Err(_) => {
                            let _ = super::emit(json!({
                                "collab_rejected": msg.id,
                                "lane": ctx.route.spec.lane_key,
                                "channel": msg.channel,
                            }));
                            return Ok(None);
                        }
                    }
                }
            }
        }
        if let Some((chain_root, esc_reason)) = inbound_escalation {
            let home_ch = ctx.home.as_ref().map(|h| h.channel).unwrap_or(msg.channel);
            let esc_text = format_escalation_notice(
                initiator_bot,
                &esc_reason,
                home_ch,
                None,
                "入站消息触发护栏熔断",
            );
            let esc_flags = if suppress_embeds_for_text(&esc_text) {
                FLAG_SUPPRESS_EMBEDS
            } else {
                0
            };
            let comps = build_collab_escalation_components(chain_root, false);
            if let Some(rid) = ctx.api.post_collab_interactive(
                msg.channel,
                msg.id,
                &esc_text,
                esc_flags,
                initiator_bot,
                &comps,
            ) {
                if let Some(ledger_mutex) = &ctx.collab_ledger
                    && let Ok(mut ledger) = ledger_mutex.lock()
                {
                    let _ =
                        ledger.record_outbound(msg.channel.get(), rid.get(), chain_root, 0, false);
                }
                bump_watermark(&ctx.watermark, &ctx.state_dir, rid);
            }
            let _ = super::emit(json!({
                "collab_escalated": msg.id,
                "lane": ctx.route.spec.lane_key,
                "chain_root": chain_root,
                "channel": msg.channel,
                "reason": esc_reason.summary_zh(),
            }));
            return Ok(None);
        }
    }
    Ok(Some(CollabAdmission {
        admitted_turn,
        one_way_wakeup,
    }))
}

#[allow(clippy::too_many_arguments)]
fn enqueue_desktop_pull_turn(
    ctx: &LaneContext,
    collab_route: Option<&crate::lane_runtime::CollabRoute>,
    msg: &InboundMessage,
    authoritative: &Value,
    peer_sender: &Option<(String, Id, bool)>,
    sender_id: Id,
    sender_is_bot: bool,
    is_collab: bool,
    route_to_home: bool,
    admitted_turn: Option<&AdmittedTurn>,
    one_way_wakeup: bool,
    mark: &dyn Fn(&str) -> Result<bool>,
) -> Result<()> {
    let guild = ctx.daemon.config.guild;
    let owner = ctx.daemon.config.owner;
    let bot_id = ctx.route.bot.bot;
    if let DaemonRuntimeSpec::DesktopPull {
        transcript_path,
        workspace_root,
        offline_notice_delay_secs,
        ..
    } = &ctx.route.spec.runtime
    {
        let hub = ctx.desktop_hub.as_ref().ok_or("desktop_hub_missing")?;
        let quote_block = msg.reference_id.and_then(|ref_id| {
            let inline = authoritative
                .get("referenced_message")
                .filter(|v| {
                    v.is_object()
                        && v["id"].as_str() == Some(ref_id.to_string().as_str())
                        && v["channel_id"].as_str() == Some(msg.channel.to_string().as_str())
                })
                .cloned();
            let quote = inline.or_else(|| ctx.api.fetch_message_optional(msg.channel, ref_id))?;
            let bot_label = ctx
                .route
                .bot
                .display_name
                .as_deref()
                .or(Some(ctx.route.bot.actor_key.as_str()));
            let del_labels = ctx.daemon.delegate_label_map();
            Some(format_quote_block_with_delegates(
                &quote,
                owner,
                bot_id,
                bot_label,
                &del_labels,
            ))
        });
        let downloaded = download_attachments(&ctx.state_dir, msg.id, &msg.attachments);
        if let Some(notice) =
            attachment_only_failure_notice(&msg.content, &downloaded, ctx.daemon.default_locale)
        {
            let flags = if sender_is_bot {
                FLAG_SUPPRESS_NOTIFICATIONS
            } else {
                0
            };
            let ping = !sender_is_bot && ctx.daemon.config.notify_replied_user;
            let _ = ctx
                .api
                .send_reply_segment(msg.channel, msg.id, &notice, flags, ping, &[]);
            bump_watermark(&ctx.watermark, &ctx.state_dir, msg.id);
            let _ = super::emit(json!({
                "attachment_rejected": msg.id,
                "lane": ctx.route.spec.lane_key,
                "channel": msg.channel,
                "failures": crate::lane_runtime::summarize_attachment_failures(&downloaded),
            }));
            return Ok(());
        }
        let media_cfg = ctx.daemon.hot_media();
        let wh_target = super::media::webhook_echo::is_owner_inbound_origin(
            &msg.origin,
            ctx.daemon.config.owner,
        )
        .then(
            || super::media::webhook_echo::OwnerTranscriptWebhookTarget {
                actor_key: &ctx.route.bot.actor_key,
                owner_id: ctx.daemon.config.owner,
                parent_channel: msg.channel,
                thread_id: None,
            },
        );
        let voice_ui = super::media::NativeVoiceProgressContext::new(
            Arc::clone(&ctx.api),
            Arc::clone(&ctx.echo_store),
            msg.channel,
            media_cfg.audio.echo_transcript,
            msg.recovery_replay_attempt,
            wh_target,
            ctx.daemon.default_locale,
        );
        let (media_batch, voice_placeholder) =
            super::media::preprocess_downloaded_attachments_with_voice_ui(
                &media_cfg,
                &ctx.state_dir,
                &downloaded,
                Some(voice_ui),
                || {},
                |_| {},
            );
        if media_batch.any_audio_attempted && msg.recovery_replay_attempt == 0 {
            super::media::emit_native_voice_echo_or_fail_open_if_needed(
                &ctx.api,
                &ctx.echo_store,
                msg.channel,
                msg.id,
                media_cfg.audio.echo_transcript,
                media_batch.primary_audio.as_ref(),
                media_batch.primary_audio_error.as_deref(),
                false,
                ctx.daemon.default_locale,
                wh_target,
                voice_placeholder,
            );
        } else if let Some(ph) = voice_placeholder {
            super::media::placeholder::cleanup_placeholder(ph);
        }
        super::media::retain::retain_batch_async(
            &media_cfg,
            &ctx.daemon.config.state_dir,
            "discord",
            &ctx.route.bot.actor_key,
            msg.id.get(),
            &media_batch,
        );
        let is_solo_delegate = matches!(msg.origin, InboundOrigin::SoloDelegate { .. });
        let raw_base_prompt = build_prompt_with_media_in(
            &msg.content,
            quote_block.as_deref(),
            &media_batch.items,
            ctx.daemon.default_locale,
        );
        let base_prompt = if is_solo_delegate {
            let speaker = resolve_delegate_display_label(
                ctx.daemon.delegate_label(sender_id.get()),
                authoritative,
                sender_id,
            );
            let prefix = format_delegate_prompt_prefix(
                sender_id,
                &speaker,
                owner,
                ctx.daemon.default_locale,
            );
            format!("{prefix}\n\n{raw_base_prompt}")
        } else {
            raw_base_prompt
        };
        let prompt = match (collab_route, &peer_sender, &admitted_turn) {
            (Some(_route), Some((actor_key, bid, _)), Some(admitted)) => {
                let env = format_peer_envelope(
                    actor_key,
                    bid.get(),
                    admitted.hop,
                    admitted.effective_max_hops,
                    admitted.chain_root,
                    &base_prompt,
                );
                let hint = if admitted.can_handoff_to_bot {
                    format!(
                        "（协作协议：若需对方继续处理，请在首行以 @{actor_key} 开头；若已完成或仅同步结论，请在首行以 [完结] 或 [通知] 开头。）"
                    )
                } else {
                    "（协作协议：本轮已达自动协作上限，请直接给出收束结论，勿继续 @ 对方；系统会自动交由主人决策。）".to_owned()
                };
                if let Some(warn) = format_budget_warning(admitted.remaining_budget) {
                    format!("{env}\n\n{hint}\n{warn}")
                } else {
                    format!("{env}\n\n{hint}")
                }
            }
            (Some(_route), Some((actor_key, bid, _)), None) if one_way_wakeup => {
                format!(
                    "[PEER_DISCORD | from={actor_key}(bot={bid}) | one_way_wakeup=true]\n（提示：此消息为单向终结/升级/失败唤醒，链路已关闭，请勿自动回环续聊。）\n\n{base_prompt}"
                )
            }
            _ => base_prompt,
        };
        let sender_label = match (collab_route, &peer_sender) {
            (Some(route), Some((actor_key, _, _))) => peer_display_label(
                actor_key,
                route.peer_names.get(actor_key).map(String::as_str),
            ),
            _ if sender_id != owner => resolve_delegate_display_label(
                ctx.daemon.delegate_label(sender_id.get()),
                authoritative,
                sender_id,
            ),
            _ => "Owner".to_owned(),
        };
        let bridge_url = discord_jump_url(guild, msg.channel, msg.id);
        let trace_channel = if route_to_home {
            ctx.home.as_ref().map(|h| h.channel).unwrap_or(msg.channel)
        } else if one_way_wakeup {
            ctx.home
                .as_ref()
                .map(|h| h.channel)
                .or_else(|| {
                    ctx.daemon.routes.iter().find_map(|r| {
                        (r.bot.actor_key == ctx.route.bot.actor_key
                            && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo))
                        .then_some(r.spec.channel)
                    })
                })
                .unwrap_or(msg.channel)
        } else {
            msg.channel
        };
        let header_note = if route_to_home {
            Some(format!(
                "-# 📥 来自 {sender_label} 协作派单 · [桥接原帖]({bridge_url})"
            ))
        } else if one_way_wakeup {
            Some(format!(
                "-# 📥 来自 {sender_label} 协作回执处理 · [桥接原帖]({bridge_url})"
            ))
        } else if media_cfg.audio.echo_transcript == crate::daemon_config::EchoTranscriptMode::Trace
        {
            media_batch.primary_transcript.as_deref().map(|t| {
                super::media::format_trace_transcript_header_note(t, ctx.daemon.default_locale)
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
        let alias = match &ctx.route.spec.surface {
            RouteSurfaceSpec::PrivateSolo => "solo".to_owned(),
            RouteSurfaceSpec::PrivateCollab { .. } => "collab".to_owned(),
            RouteSurfaceSpec::SharedLocked { .. } => "shared".to_owned(),
        };
        let (hop, effective_max_hops, chain_root) = admitted_turn
            .as_ref()
            .map(|t| (t.hop, t.effective_max_hops, t.chain_root))
            .unwrap_or((0, 0, msg.id.get()));
        let item = DesktopQueueItem {
            seq: 0,
            bot: ctx.route.bot.actor_key.clone(),
            lane_key: ctx.route.spec.lane_key.clone(),
            guild: guild.get(),
            channel: msg.channel.get(),
            channel_alias: Some(alias),
            msg_id: msg.id.get(),
            sender_id: sender_id.get(),
            sender_label,
            sender_is_bot,
            sender_actor: peer_sender.as_ref().map(|(k, _, _)| k.clone()),
            content: effective_content,
            prompt,
            reference_id: msg.reference_id.map(Id::get),
            received_epoch: now_epoch_secs(),
            is_collab,
            deliver_to_home: route_to_home,
            one_way_wakeup,
            hop,
            effective_max_hops,
            chain_root,
            trace_channel: trace_channel.get(),
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let delay = offline_notice_delay_secs
            .map(Duration::from_secs)
            .unwrap_or(DEFAULT_OFFLINE_NOTICE_DELAY);
        let eff_transcript = super::overrides::effective_route_desktop_transcript_path(
            &ctx.route,
            ctx.overrides.get(&ctx.route.spec.lane_key).as_ref(),
        )
        .or_else(|| transcript_path.clone());
        hub.enqueue_inbound(
            item,
            Arc::clone(&ctx.api),
            eff_transcript,
            workspace_root.clone(),
            header_note,
            delay,
        )?;
        let _ = mark("queued");
        let _ = prune_turn_phase_markers(
            &ctx.state_dir,
            std::time::SystemTime::now(),
            Duration::from_secs(TURN_MARKER_RETENTION_SECS),
            TURN_MARKER_MAX_KEEP,
        );
        return super::emit(json!({
            "desktop_queued": msg.id,
            "lane": ctx.route.spec.lane_key,
            "bot": ctx.route.bot.actor_key,
            "one_way_wakeup": one_way_wakeup,
        }));
    }
    Err("runtime_unsupported")
}

fn split_error_fallback_notice(err: SplitReplyError, locale: crate::i18n::Locale) -> &'static str {
    match err {
        SplitReplyError::Oversize => locale.pick(
            "Reply exceeded the auto-split limit. Please ask me for a shorter summary (no need to re-run the task).",
            "本轮回复过长（超过自动分段上限），请让我精简复述。无需重新执行任务。",
        ),
        SplitReplyError::NoReply => locale.pick(
            "The model returned only a silent marker (`NO_REPLY`) with no visible reply; please follow up if you expected an answer.",
            "本轮模型仅返回了静默标记（`NO_REPLY`），未输出可见正文；若预期应有答复请直接追问。",
        ),
        SplitReplyError::Empty | SplitReplyError::Invalid => locale.pick(
            "No deliverable text was produced for this turn; please retry or ask me to restate.",
            "本轮未产生可投递的有效文本，请重试或让我重述。",
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn deliver_collab_to_home(
    ctx: &LaneContext,
    collab_route: Option<&crate::lane_runtime::CollabRoute>,
    msg: &InboundMessage,
    cwd: &Path,
    render_engine: RenderEngine,
    home_dir: Option<&Path>,
    sender_label: &str,
    bridge_url: &str,
    initiator_bot: Option<u64>,
    sender_id: Id,
    sender_is_bot: bool,
    admitted_turn: Option<&AdmittedTurn>,
    progress_card: Option<(Id, String)>,
    trace_channel: Id,
    run_result: Result<String>,
    failure: Option<&'static str>,
    mark: &dyn Fn(&str) -> Result<bool>,
    active: &dyn Fn() -> bool,
) -> Result<()> {
    let guild = ctx.daemon.config.guild;
    let bot_id = ctx.route.bot.bot;
    let route = collab_route.ok_or("validation")?;
    let home = ctx.home.as_ref().ok_or("validation")?;
    let hop_badge = admitted_turn
        .as_ref()
        .map(|t| (t.hop, t.effective_max_hops));
    let home_header = format_home_collab_header(sender_label, bridge_url, hop_badge);
    let (
        home_parts,
        home_attachments,
        target_peer,
        directive,
        terminal_prefix,
        summary_text,
        out_closed,
        out_silent,
        out_mention_bot,
        escalation,
    ) = match run_result {
        Ok(body) => {
            let plan = render_for_discord_delivery_with_options(
                &body,
                &RenderContext {
                    engine: render_engine,
                    workspace_root: Some(cwd),
                    home_dir,
                },
                ctx.daemon.default_locale,
                ctx.daemon.config.delivery.max_inline_chars,
                ctx.daemon.config.delivery.render_diagrams,
            );
            let formatted = plan.inline.text.clone();
            let (target_peer, is_terminal_label) = parse_collab_handoff(&formatted, route);
            let terminal_prefix = leading_terminal_prefix(&formatted);
            let out_hash = normalize_for_loop_detect(&formatted);
            let (mut directive, outcome_esc) = {
                let mut ledger = ctx
                    .collab_ledger
                    .as_ref()
                    .ok_or("record")?
                    .lock()
                    .map_err(|_| "record")?;
                let d = ledger.plan_outbound(
                    &route.surface,
                    &route.self_actor,
                    target_peer,
                    admitted_turn,
                    is_terminal_label,
                    &route.policy,
                );
                let chain_root = admitted_turn
                    .as_ref()
                    .map(|t| t.chain_root)
                    .unwrap_or(msg.id.get());
                let peer_key = target_peer
                    .filter(|_| !is_terminal_label && !d.cap_reached)
                    .map(|p| p.actor_key.as_str());
                let esc = ledger
                    .record_outbound_outcome(
                        msg.channel.get(),
                        chain_root,
                        &route.self_actor.actor_key,
                        peer_key,
                        (!out_hash.is_empty()).then_some(out_hash.as_str()),
                        false,
                        now_epoch_secs(),
                    )
                    .ok()
                    .flatten();
                (d, esc)
            };
            let escalation = outcome_esc.or_else(|| {
                if directive.cap_reached {
                    let (hop, max_hops) = admitted_turn
                        .as_ref()
                        .map(|t| (t.hop, t.effective_max_hops))
                        .unwrap_or((route.limits.max_hops, route.limits.max_hops));
                    Some(EscalationReason::HopLimitReached { hop, max_hops })
                } else {
                    None
                }
            });
            if escalation.is_some() {
                directive.mention_bot = initiator_bot;
                directive.silent = false;
                directive.cap_reached = true;
                directive.append_notice = Some(crate::collab::CAP_REACHED_NOTICE);
                if let Some(ledger_mutex) = &ctx.collab_ledger
                    && let Ok(mut ledger) = ledger_mutex.lock()
                {
                    let chain_root = admitted_turn
                        .as_ref()
                        .map(|t| t.chain_root)
                        .unwrap_or(msg.id.get());
                    if let Some(ref r) = escalation {
                        let _ = ledger.mark_chain_escalated(
                            msg.channel.get(),
                            chain_root,
                            r.clone(),
                            true,
                        );
                    }
                }
            }
            let safe_body = strip_peer_bot_mentions(&formatted, route);
            let mut full_home = format!("{home_header}\n\n{}", safe_body.trim());
            if directive.cap_reached
                && let Some(notice) = directive.append_notice
                && !full_home.contains("[已达协作跳数上限")
            {
                full_home.push_str("\n\n");
                full_home.push_str(notice);
            }
            let summary_text = extract_deterministic_summary(&formatted, 140);
            let (parts, attachments) = match plan.overflow {
                Some(pkg) => {
                    let safe_sum = strip_peer_bot_mentions(&pkg.summary_text, route);
                    let mut sum_home = format!("{home_header}\n\n{}", safe_sum.trim());
                    if directive.cap_reached
                        && let Some(notice) = directive.append_notice
                        && !sum_home.contains("[已达协作跳数上限")
                    {
                        sum_home.push_str("\n\n");
                        sum_home.push_str(notice);
                    }
                    if sum_home.encode_utf16().count() <= 2000 {
                        (vec![sum_home], vec![pkg.attachment])
                    } else {
                        match split_reply_typed(wire_text(&full_home)) {
                            Ok(p) => (p, plan.inline.attachments),
                            Err(err) => {
                                mark(err.as_code())?;
                                let _ = super::emit(json!({
                                    "reply_split_rejected": msg.id,
                                    "lane": ctx.route.spec.lane_key,
                                    "reason": err.as_code(),
                                }));
                                (
                                    vec![format!(
                                        "{home_header}\n\n{}",
                                        split_error_fallback_notice(err, ctx.daemon.default_locale)
                                    )],
                                    Vec::new(),
                                )
                            }
                        }
                    }
                }
                None => match split_reply_typed(wire_text(&full_home)) {
                    Ok(parts) => (parts, plan.inline.attachments),
                    Err(err) => {
                        mark(err.as_code())?;
                        let _ = super::emit(json!({
                            "reply_split_rejected": msg.id,
                            "lane": ctx.route.spec.lane_key,
                            "reason": err.as_code(),
                        }));
                        (
                            vec![format!(
                                "{home_header}\n\n{}",
                                split_error_fallback_notice(err, ctx.daemon.default_locale)
                            )],
                            Vec::new(),
                        )
                    }
                },
            };
            let closed = is_terminal_label || directive.cap_reached;
            let silent = directive.silent;
            let mention = directive.mention_bot;
            (
                parts,
                attachments,
                target_peer,
                directive,
                terminal_prefix,
                summary_text,
                closed,
                silent,
                mention,
                escalation,
            )
        }
        Err(reason) => {
            mark("uncertain")?;
            super::emit(
                json!({"failed": msg.id, "lane": ctx.route.spec.lane_key, "stage": reason}),
            )?;
            let chain_root = admitted_turn
                .as_ref()
                .map(|t| t.chain_root)
                .unwrap_or(msg.id.get());
            let err_esc = ctx
                .collab_ledger
                .as_ref()
                .and_then(|m| m.lock().ok())
                .and_then(|mut ledger| {
                    let esc = ledger
                        .record_outbound_outcome(
                            msg.channel.get(),
                            chain_root,
                            &route.self_actor.actor_key,
                            None,
                            None,
                            true,
                            now_epoch_secs(),
                        )
                        .ok()
                        .flatten();
                    if let Some(ref r) = esc {
                        let _ = ledger.mark_chain_escalated(
                            msg.channel.get(),
                            chain_root,
                            r.clone(),
                            true,
                        );
                    }
                    esc
                });
            let directive = OutboundDirective {
                mention_bot: initiator_bot,
                silent: false,
                cap_reached: err_esc.is_some(),
                append_notice: None,
            };
            (
                vec![format!(
                    "{home_header}\n\n{}",
                    crate::lane_runtime::failure_notice_in(reason, ctx.daemon.default_locale)
                )],
                Vec::new(),
                None,
                directive,
                None,
                String::new(),
                err_esc.is_some(),
                false,
                initiator_bot,
                err_esc,
            )
        }
    };

    let mut first_home_id: Option<Id> = None;
    // Anchor follow-up readback at the home channel's actual latest watermark (>= msg.id)
    // so prior solo traffic in `home.channel` cannot overflow the 10-row `after` window.
    let mut prev_home_id: Id =
        Id::new(home.watermark.load(Ordering::Acquire).max(msg.id.get())).unwrap_or(msg.id);
    let mut any_readback = false;
    let home_parts_count = home_parts.len();
    let base_flags = collab_turn_base_flags(out_silent, true, sender_is_bot, escalation.is_some());
    for (idx, part_text) in home_parts.iter().enumerate() {
        if !active() || !mark(&format!("home-part-{idx}-posting"))? {
            if let Some((card, ref summary)) = progress_card {
                let collapse_summary = select_collapse_summary(
                    summary,
                    super::STOPPING.load(Ordering::Acquire),
                    ctx.daemon.default_locale,
                );
                let _ = ctx
                    .api
                    .trace_collapse_v2(trace_channel, msg.id, card, collapse_summary);
            }
            return Err("inactive");
        }
        let seg_flags = segment_flags(base_flags, idx, part_text);
        let seg_attachments: &[CodeAttachment] = if idx == 0 {
            home_attachments.as_slice()
        } else {
            &[]
        };
        let req = post_followup_with_flags(home.channel.get(), part_text, seg_flags);
        let receipt = match (ReservedHomeSegment {
            bot: bot_id,
            guild,
            source_channel: msg.channel,
            home_channel: home.channel,
            sender: sender_id,
            original: msg.id,
            after_id: prev_home_id,
            part_index: idx,
            question: &msg.content,
            answer: part_text,
        }
        .deliver_with_options(
            &ctx.api,
            &json!({"bot": bot_id.get(), "request": req}),
            sender_is_bot,
            seg_flags,
            seg_attachments,
            || {
                active()
                    && super::check::check_solo_channel_scope(
                        &ctx.daemon,
                        &ctx.api,
                        home.channel.get(),
                        bot_id.get(),
                    )
                    && super::check::check_route_scope(&ctx.daemon, &ctx.api, &ctx.route)
                    && active()
            },
        )) {
            Ok(v) => v,
            Err(reason) => {
                let _ = mark("home-unconfirmed");
                if let Some((card, ref summary)) = progress_card {
                    let _ = ctx
                        .api
                        .trace_collapse_v2(trace_channel, msg.id, card, summary);
                }
                let partial_url =
                    first_home_id.map(|hid| discord_jump_url(guild, home.channel, hid));
                let chain_root = admitted_turn
                    .as_ref()
                    .map(|t| t.chain_root)
                    .unwrap_or(msg.id.get());
                notify_collab_held_failure(
                    ctx,
                    msg,
                    initiator_bot,
                    reason,
                    partial_url.as_deref(),
                    chain_root,
                );
                return Err(reason);
            }
        };
        let _ = mark(&format!("home-part-{idx}-sent"));
        let hid: Id = receipt["receipt"]["id"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or("receipt_id")?;
        if idx == 0 {
            first_home_id = Some(hid);
        }
        prev_home_id = hid;
        if receipt["readback"] == true {
            any_readback = true;
        }
    }
    if let Some((card, ref summary)) = progress_card {
        if failure.is_none() {
            let _ = ctx
                .api
                .trace_delete_or_collapse_v2_by_id(trace_channel, card, summary);
        } else {
            let _ = ctx
                .api
                .trace_collapse_v2(trace_channel, msg.id, card, summary);
        }
    }
    bump_watermark(&home.watermark, &home.state_dir, prev_home_id);
    let jump_url = first_home_id.map(|hid| discord_jump_url(guild, home.channel, hid));
    let bridge_mention_bot =
        if failure.is_none() && escalation.is_none() && terminal_prefix == Some("[完结]") {
            initiator_bot
        } else {
            out_mention_bot
        };
    let bridge_text = if let Some(reason) = failure {
        format_failure_wakeup_notice(
            initiator_bot,
            reason,
            home.channel,
            jump_url.as_deref(),
            escalation.is_some(),
        )
    } else if let Some(ref esc_reason) = escalation {
        format_escalation_notice(
            initiator_bot,
            esc_reason,
            home.channel,
            jump_url.as_deref(),
            &summary_text,
        )
    } else {
        format_bridge_receipt(
            home.channel,
            jump_url.as_deref(),
            target_peer,
            &directive,
            hop_badge,
            terminal_prefix,
            &summary_text,
            None,
            initiator_bot,
        )
    };
    if !active() || !mark("posting")? {
        return Err("inactive");
    }
    let bridge_flags = base_flags
        | if suppress_embeds_for_text(&bridge_text) {
            FLAG_SUPPRESS_EMBEDS
        } else {
            0
        };
    let rid: Id = if failure.is_none() && escalation.is_some() {
        let chain_root = admitted_turn
            .as_ref()
            .map(|t| t.chain_root)
            .unwrap_or(msg.id.get());
        let comps = build_collab_escalation_components(chain_root, false);
        ctx.api
            .post_collab_interactive(
                msg.channel,
                msg.id,
                &bridge_text,
                bridge_flags,
                bridge_mention_bot,
                &comps,
            )
            .ok_or("unconfirmed")?
    } else {
        let bridge_ping = ctx.daemon.config.notify_replied_user
            && !sender_is_bot
            && (bridge_flags & FLAG_SUPPRESS_NOTIFICATIONS == 0);
        let bridge_req = post_collab_with_options(
            msg.channel.get(),
            msg.id.get(),
            &bridge_text,
            bridge_flags,
            bridge_mention_bot,
            bridge_ping,
        );
        let bridge_receipt = ReservedReply {
            bot: bot_id,
            guild,
            channel: msg.channel,
            sender: sender_id,
            original: msg.id,
            question: &msg.content,
            answer: &bridge_text,
        }
        .deliver_collab_with_ping(
            &ctx.api,
            &json!({"bot": bot_id.get(), "request": bridge_req}),
            sender_is_bot,
            bridge_flags,
            bridge_mention_bot,
            bridge_ping,
            &[],
            || {
                active()
                    && super::check::check_route_scope(&ctx.daemon, &ctx.api, &ctx.route)
                    && active()
            },
        )?;
        if bridge_receipt["readback"] == true {
            any_readback = true;
        }
        bridge_receipt["receipt"]["id"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or("receipt_id")?
    };
    let _ = mark("part-0-sent");
    if let Some(ledger_mutex) = &ctx.collab_ledger
        && let Ok(mut ledger) = ledger_mutex.lock()
    {
        let (chain_root, out_hop) = match &admitted_turn {
            Some(admitted) => (admitted.chain_root, admitted.hop),
            None => (msg.id.get(), 0),
        };
        let _ = ledger.record_outbound(
            msg.channel.get(),
            rid.get(),
            chain_root,
            out_hop,
            out_closed,
        );
    }
    if let Some(reason) = failure {
        super::cockpit::record_recent_completion(
            &ctx.route.bot.actor_key,
            home.channel.get(),
            first_home_id.map(Id::get),
            false,
            false,
            Some(reason),
        );
        mark("notice-sent")?;
        return super::emit(json!({
            "notice_sent": msg.id,
            "lane": ctx.route.spec.lane_key,
            "home_reply": first_home_id,
            "home_parts": home_parts_count,
            "reply": rid,
            "deliver_to_home": true,
            "stage": reason,
        }));
    }
    let home_summary = super::cockpit::extract_cockpit_summary(&summary_text, 36);
    super::cockpit::record_recent_completion(
        &ctx.route.bot.actor_key,
        home.channel.get(),
        first_home_id.map(Id::get),
        false,
        true,
        home_summary.as_deref(),
    );
    mark("sent")?;
    bump_watermark(&ctx.watermark, &ctx.state_dir, rid);
    let _ = prune_turn_phase_markers(
        &ctx.state_dir,
        std::time::SystemTime::now(),
        Duration::from_secs(TURN_MARKER_RETENTION_SECS),
        TURN_MARKER_MAX_KEEP,
    );
    super::emit(json!({
        "sent": msg.id,
        "lane": ctx.route.spec.lane_key,
        "bot": ctx.route.bot.actor_key,
        "home_reply": first_home_id,
        "home_parts": home_parts_count,
        "reply": rid,
        "readback": any_readback,
        "deliver_to_home": true,
        "silent": out_silent,
    }))
}

#[allow(clippy::too_many_arguments)]
fn deliver_inline_turn(
    ctx: &LaneContext,
    collab_route: Option<&crate::lane_runtime::CollabRoute>,
    msg: &InboundMessage,
    cwd: &Path,
    render_engine: RenderEngine,
    home_dir: Option<&Path>,
    initiator_bot: Option<u64>,
    sender_id: Id,
    sender_is_bot: bool,
    is_collab: bool,
    admitted_turn: Option<&AdmittedTurn>,
    progress_card: Option<(Id, String)>,
    trace_channel: Id,
    run_result: Result<String>,
    failure: Option<&'static str>,
    model_meta: Option<&HeadlessTurnModelMeta>,
    mark: &dyn Fn(&str) -> Result<bool>,
    active: &dyn Fn() -> bool,
) -> Result<()> {
    let guild = ctx.daemon.config.guild;
    let bot_id = ctx.route.bot.bot;
    let badge_dec = (collab_route.is_none() && failure.is_none())
        .then_some(model_meta)
        .flatten()
        .and_then(|meta| {
            let scope_key = format!("route:{}", ctx.route.spec.lane_key);
            let now = crate::live_trace::now_epoch_secs();
            ctx.image_guard.record_activity(&scope_key, now);
            let base = meta.evaluate_badge(
                &scope_key,
                ctx.daemon
                    .effective_route_model_badge(&ctx.route.spec.lane_key),
                ctx.daemon.default_locale,
            );
            let ov = ctx.overrides.get(&ctx.route.spec.lane_key);
            let notice =
                super::image_guard::resolve_agy_transcript_for_route(&ctx.route, ov.as_ref())
                    .and_then(|(tp, is_desk)| {
                        ctx.image_guard.evaluate_reply_footer(
                            &scope_key,
                            &tp,
                            is_desk,
                            !is_desk && meta.engine == ActiveEngine::Agy,
                            &ctx.daemon.hot_media().image_guard,
                            ctx.daemon.default_locale,
                            now,
                        )
                    });
            super::model_badge::BadgeDecoration::with_footer_notice(base, notice)
        });
    // Inline delivery (solo routes or collab routes with deliver_to_home == false).
    let mut collab_directive: Option<(OutboundDirective, bool)> = None;
    let mut overflow_fallback_text: Option<String> = None;
    let (deliver_parts, deliver_attachments) = match run_result {
        Ok(body) => {
            let plan = render_for_discord_delivery_with_options(
                &body,
                &RenderContext {
                    engine: render_engine,
                    workspace_root: Some(cwd),
                    home_dir,
                },
                ctx.daemon.default_locale,
                ctx.daemon.config.delivery.max_inline_chars,
                ctx.daemon.config.delivery.render_diagrams,
            );
            let formatted = plan.inline.text.clone();
            let final_text = if let Some(route) = collab_route {
                let (target_peer, is_terminal_label) = parse_collab_handoff(&formatted, route);
                let directive = ctx
                    .collab_ledger
                    .as_ref()
                    .ok_or("record")?
                    .lock()
                    .map_err(|_| "record")?
                    .plan_outbound(
                        &route.surface,
                        &route.self_actor,
                        target_peer,
                        admitted_turn,
                        is_terminal_label,
                        &route.policy,
                    );
                let hop_badge = admitted_turn
                    .as_ref()
                    .map(|t| (t.hop, t.effective_max_hops));
                let directed =
                    apply_collab_directive(&formatted, target_peer, &directive, route, hop_badge);
                collab_directive = Some((directive, is_terminal_label));
                directed
            } else {
                wire_text(&formatted).to_owned()
            };
            if collab_route.is_none()
                && let Some(pkg) = plan.overflow
                && let Some(sum_text) = match badge_dec.as_ref() {
                    Some(dec) => {
                        super::model_badge::try_apply_decoration_to_summary(&pkg.summary_text, dec)
                    }
                    None => (pkg.summary_text.encode_utf16().count() <= 2000)
                        .then_some(pkg.summary_text),
                }
            {
                overflow_fallback_text = Some(final_text);
                (vec![sum_text], vec![pkg.attachment])
            } else {
                match split_reply_typed(wire_text(&final_text)) {
                    Ok(mut parts) => {
                        if let Some(dec) = badge_dec.as_ref() {
                            parts = super::model_badge::append_decoration_to_segments(parts, dec);
                        }
                        (parts, plan.inline.attachments)
                    }
                    Err(err) => {
                        mark(err.as_code())?;
                        let _ = super::emit(json!({
                            "reply_split_rejected": msg.id,
                            "lane": ctx.route.spec.lane_key,
                            "reason": err.as_code(),
                        }));
                        (
                            vec![
                                split_error_fallback_notice(err, ctx.daemon.default_locale)
                                    .to_owned(),
                            ],
                            Vec::new(),
                        )
                    }
                }
            }
        }
        Err(reason) => {
            mark("uncertain")?;
            super::emit(
                json!({"failed": msg.id, "lane": ctx.route.spec.lane_key, "stage": reason}),
            )?;
            if let Some(route) = collab_route {
                let chain_root = admitted_turn
                    .as_ref()
                    .map(|t| t.chain_root)
                    .unwrap_or(msg.id.get());
                let escalated = ctx
                    .collab_ledger
                    .as_ref()
                    .and_then(|m| m.lock().ok())
                    .and_then(|mut ledger| {
                        let esc = ledger
                            .record_outbound_outcome(
                                msg.channel.get(),
                                chain_root,
                                &route.self_actor.actor_key,
                                None,
                                None,
                                true,
                                now_epoch_secs(),
                            )
                            .ok()
                            .flatten();
                        if let Some(ref r) = esc {
                            let _ = ledger.mark_chain_escalated(
                                msg.channel.get(),
                                chain_root,
                                r.clone(),
                                true,
                            );
                        }
                        esc
                    })
                    .is_some();
                collab_directive = Some((
                    OutboundDirective {
                        mention_bot: initiator_bot,
                        silent: false,
                        cap_reached: escalated,
                        append_notice: None,
                    },
                    escalated,
                ));
                (
                    vec![format_failure_wakeup_notice(
                        initiator_bot,
                        reason,
                        msg.channel,
                        None,
                        escalated,
                    )],
                    Vec::new(),
                )
            } else {
                (
                    vec![
                        crate::lane_runtime::failure_notice_in(reason, ctx.daemon.default_locale)
                            .to_owned(),
                    ],
                    Vec::new(),
                )
            }
        }
    };
    let (out_silent, out_mention_bot, out_closed, collab_escalated) = collab_directive
        .as_ref()
        .map(|(d, term)| {
            (
                d.silent,
                d.mention_bot,
                *term || d.cap_reached || failure.is_some(),
                d.cap_reached,
            )
        })
        .unwrap_or((false, None, failure.is_some(), false));
    let base_flags = collab_turn_base_flags(out_silent, is_collab, sender_is_bot, collab_escalated);

    let mut first_reply_id: Option<Id> = None;
    let mut prev_reply_id: Option<Id> = None;
    let mut any_readback = false;
    let total_parts = deliver_parts.len();
    for (idx, part_text) in deliver_parts.iter().enumerate() {
        if !active() {
            if let Some((card, ref summary)) = progress_card {
                let collapse_summary = select_collapse_summary(
                    summary,
                    super::STOPPING.load(Ordering::Acquire),
                    ctx.daemon.default_locale,
                );
                let _ = ctx
                    .api
                    .trace_collapse_v2(trace_channel, msg.id, card, collapse_summary);
            }
            return Err("inactive");
        }
        let seg_flags = segment_flags(base_flags, idx, part_text);
        let part_res = if idx == 0 {
            if !mark("posting")? {
                return Err("inactive");
            }
            let seg_ping = ctx.daemon.config.notify_replied_user
                && !sender_is_bot
                && (seg_flags & FLAG_SUPPRESS_NOTIFICATIONS == 0);
            if is_collab {
                let req = post_collab_with_options(
                    msg.channel.get(),
                    msg.id.get(),
                    part_text,
                    seg_flags,
                    out_mention_bot,
                    seg_ping,
                );
                ReservedReply {
                    bot: bot_id,
                    guild,
                    channel: msg.channel,
                    sender: sender_id,
                    original: msg.id,
                    question: &msg.content,
                    answer: part_text,
                }
                .deliver_collab_with_ping(
                    &ctx.api,
                    &json!({"bot": bot_id.get(), "request": req}),
                    sender_is_bot,
                    seg_flags,
                    out_mention_bot,
                    seg_ping,
                    &deliver_attachments,
                    || {
                        active()
                            && super::check::check_route_scope(&ctx.daemon, &ctx.api, &ctx.route)
                            && active()
                    },
                )
            } else {
                let req = post_with_options(
                    msg.channel.get(),
                    msg.id.get(),
                    part_text,
                    seg_flags,
                    seg_ping,
                );
                ReservedReply {
                    bot: bot_id,
                    guild,
                    channel: msg.channel,
                    sender: sender_id,
                    original: msg.id,
                    question: &msg.content,
                    answer: part_text,
                }
                .deliver_rich_with_ping(
                    &ctx.api,
                    &json!({"bot": bot_id.get(), "request": req}),
                    seg_flags,
                    seg_ping,
                    &deliver_attachments,
                    || {
                        active()
                            && super::check::check_route_scope(&ctx.daemon, &ctx.api, &ctx.route)
                            && active()
                    },
                )
            }
        } else {
            let prev = prev_reply_id.ok_or("inactive")?;
            if !mark(&format!("part-{idx}-posting"))? {
                return Err("inactive");
            }
            if is_collab {
                let req = post_followup_with_flags(msg.channel.get(), part_text, seg_flags);
                ReservedFollowup {
                    bot: bot_id,
                    guild,
                    channel: msg.channel,
                    sender: sender_id,
                    original: msg.id,
                    prev_reply: prev,
                    part_index: idx,
                    question: &msg.content,
                    answer: part_text,
                }
                .deliver_with_flags(
                    &ctx.api,
                    &json!({"bot": bot_id.get(), "request": req}),
                    sender_is_bot,
                    seg_flags,
                    || {
                        active()
                            && super::check::check_route_scope(&ctx.daemon, &ctx.api, &ctx.route)
                            && active()
                    },
                )
            } else {
                let req = post_followup_with_flags(msg.channel.get(), part_text, seg_flags);
                ReservedFollowup {
                    bot: bot_id,
                    guild,
                    channel: msg.channel,
                    sender: sender_id,
                    original: msg.id,
                    prev_reply: prev,
                    part_index: idx,
                    question: &msg.content,
                    answer: part_text,
                }
                .deliver_with_flags(
                    &ctx.api,
                    &json!({"bot": bot_id.get(), "request": req}),
                    false,
                    seg_flags,
                    || {
                        active()
                            && super::check::check_route_scope(&ctx.daemon, &ctx.api, &ctx.route)
                            && active()
                    },
                )
            }
        };
        let receipt = match part_res {
            Ok(v) => v,
            Err(reason) => {
                if idx == 0
                    && matches!(reason, "receipt_no_pair" | "preflight")
                    && let Some(fb_text) = overflow_fallback_text.take()
                {
                    // Overflow attachment upload never landed on Discord; degrade cleanly
                    // to standard segmented plain-text delivery without dropping the reply.
                    if let Ok(fb_parts) = split_reply_typed(wire_text(&fb_text)) {
                        let mut fb_prev: Option<Id> = None;
                        for (fb_idx, fb_part) in fb_parts.iter().enumerate() {
                            let fb_flags = segment_flags(base_flags, fb_idx, fb_part);
                            let Some(fid) = ctx.api.send_standalone_segment(
                                msg.channel,
                                fb_part,
                                fb_flags,
                                None,
                                &[],
                            ) else {
                                return Err("discord_send_failed");
                            };
                            if first_reply_id.is_none() {
                                first_reply_id = Some(fid);
                            }
                            fb_prev = Some(fid);
                        }
                        if let Some((card, ref summary)) = progress_card {
                            if failure.is_none() {
                                let _ = ctx.api.trace_delete_or_collapse_v2_by_id(
                                    trace_channel,
                                    card,
                                    summary,
                                );
                            } else {
                                let _ =
                                    ctx.api
                                        .trace_collapse_v2(trace_channel, msg.id, card, summary);
                            }
                        }
                        let _ = mark("overflow-fallback-sent");
                        if let Some(last) = fb_prev {
                            bump_watermark(&ctx.watermark, &ctx.state_dir, last);
                        }
                        return super::emit(json!({
                            "sent": msg.id,
                            "lane": ctx.route.spec.lane_key,
                            "bot": ctx.route.bot.actor_key,
                            "reply": first_reply_id,
                            "parts": fb_parts.len(),
                            "overflow_fallback": true,
                        }));
                    }
                    return Err(reason);
                }
                let _ = mark("unconfirmed");
                if let Some((card, ref summary)) = progress_card {
                    let _ = ctx
                        .api
                        .trace_collapse_v2(trace_channel, msg.id, card, summary);
                }
                return Err(reason);
            }
        };
        let _ = mark(&format!("part-{idx}-sent"));
        let rid: Id = receipt["receipt"]["id"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or("receipt_id")?;
        if idx == 0 {
            first_reply_id = Some(rid);
        }
        prev_reply_id = Some(rid);
        if receipt["readback"] == true {
            any_readback = true;
        }
    }
    if let Some((card, ref summary)) = progress_card {
        if failure.is_none() {
            let _ = ctx
                .api
                .trace_delete_or_collapse_v2_by_id(trace_channel, card, summary);
        } else {
            let _ = ctx
                .api
                .trace_collapse_v2(trace_channel, msg.id, card, summary);
        }
    }
    if is_collab
        && let Some(ledger_mutex) = &ctx.collab_ledger
        && let Ok(mut ledger) = ledger_mutex.lock()
    {
        let (chain_root, out_hop) = match &admitted_turn {
            Some(admitted) => (admitted.chain_root, admitted.hop),
            None => (msg.id.get(), 0),
        };
        if let Some(first) = first_reply_id {
            let _ = ledger.record_outbound(
                msg.channel.get(),
                first.get(),
                chain_root,
                out_hop,
                out_closed,
            );
        }
        if let Some(last) = prev_reply_id
            && Some(last) != first_reply_id
        {
            let _ = ledger.record_outbound(
                msg.channel.get(),
                last.get(),
                chain_root,
                out_hop,
                out_closed,
            );
        }
    }
    if let Some(reason) = failure {
        if let Some(pending) = super::restart_recovery::load_pending_restart(&ctx.state_dir)
            && pending.msg_id <= msg.id.get()
        {
            super::restart_recovery::clear_pending_restart(&ctx.state_dir);
        }
        if matches!(ctx.route.spec.surface, RouteSurfaceSpec::PrivateSolo) {
            super::cockpit::record_recent_completion(
                &ctx.route.bot.actor_key,
                msg.channel.get(),
                first_reply_id.map(Id::get),
                false,
                false,
                Some(reason),
            );
        }
        mark("notice-sent")?;
        return super::emit(json!({
            "notice_sent": msg.id,
            "lane": ctx.route.spec.lane_key,
            "reply": first_reply_id,
            "stage": reason,
        }));
    }
    if let Some(pending) = super::restart_recovery::load_pending_restart(&ctx.state_dir)
        && pending.msg_id <= msg.id.get()
    {
        super::restart_recovery::clear_pending_restart(&ctx.state_dir);
    }
    if matches!(ctx.route.spec.surface, RouteSurfaceSpec::PrivateSolo) {
        if matches!(msg.origin, InboundOrigin::SoloDelegate { .. }) {
            let _ = super::cockpit::clear_stale_failure_for_channel(msg.channel.get());
        } else {
            let reply_summary = deliver_parts
                .first()
                .and_then(|p| super::cockpit::extract_cockpit_summary(p, 36));
            super::cockpit::record_recent_completion(
                &ctx.route.bot.actor_key,
                msg.channel.get(),
                first_reply_id.map(Id::get),
                false,
                true,
                reply_summary.as_deref(),
            );
        }
    }
    mark("sent")?;
    if let Some(last) = prev_reply_id {
        bump_watermark(&ctx.watermark, &ctx.state_dir, last);
    }
    let _ = prune_turn_phase_markers(
        &ctx.state_dir,
        std::time::SystemTime::now(),
        Duration::from_secs(TURN_MARKER_RETENTION_SECS),
        TURN_MARKER_MAX_KEEP,
    );
    super::emit(json!({
        "sent": msg.id,
        "lane": ctx.route.spec.lane_key,
        "bot": ctx.route.bot.actor_key,
        "reply": first_reply_id,
        "parts": total_parts,
        "readback": any_readback,
        "collab": is_collab,
        "silent": out_silent,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lane_runtime::{build_agy_resume_args, load_system_prompt_prefix};
    use std::fs;

    #[test]
    fn dual_bot_agy_args_include_add_dirs_and_prepend_system_prompt() {
        let dir = std::env::temp_dir().join(format!("batonbird-daemon-agy-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let prompt_file = dir.join("SYSTEM_RULES.md");
        fs::write(&prompt_file, "  系统守则：保持只读核对。 \n").unwrap();
        let add1 = dir.join("obsidian");
        fs::create_dir_all(&add1).unwrap();
        let models = vec![
            "gemini-pro-orchestrator-neon".to_owned(),
            "gemini-4-neon-high".to_owned(),
        ];
        let spec = AgyTurnSpec {
            guild: Id::new(3).unwrap(),
            owner: Id::new(1).unwrap(),
            bot: Id::new(20).unwrap(),
            channel: Id::new(200).unwrap(),
            profile: Id::new(8).unwrap(),
            worker: Id::new(9).unwrap(),
            conversation: "22222222-3333-4444-5555-666666666666",
            models: &models,
            executable: Path::new("/usr/bin/true"),
            cwd: &dir,
            state_dir: &dir,
            add_dirs: std::slice::from_ref(&add1),
            system_prompt_file: Some(&prompt_file),
            sandbox: false,
            model_override: None,
            planner_override: None,
            effort_override: None,
            dynamic_models: &[],
        };
        let (args, _, _) = build_agy_resume_args(&spec).unwrap();
        let pos = args.iter().position(|a| a == "--add-dir").unwrap();
        assert_eq!(args[pos + 1], add1.to_string_lossy());
        assert_eq!(
            load_system_prompt_prefix(Some(&prompt_file)).unwrap(),
            Some("系统守则：保持只读核对。".to_owned())
        );
        assert_eq!(
            load_system_prompt_prefix(Some(&dir.join("missing.md"))).unwrap_err(),
            "system_prompt_missing"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn conversation_locks_serialize_same_uuid_and_parallelize_distinct_uuids() {
        use std::sync::atomic::AtomicUsize;
        use std::thread;

        let locks = Arc::new(ConversationLocks::default());
        let active_same = Arc::new(AtomicUsize::new(0));
        let max_same = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..3 {
            let l = Arc::clone(&locks);
            let a = Arc::clone(&active_same);
            let m = Arc::clone(&max_same);
            handles.push(thread::spawn(move || {
                let _g = l.lock("agy", "uuid-shared");
                let cur = a.fetch_add(1, Ordering::AcqRel) + 1;
                m.fetch_max(cur, Ordering::AcqRel);
                thread::sleep(Duration::from_millis(40));
                a.fetch_sub(1, Ordering::AcqRel);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(max_same.load(Ordering::Acquire), 1);

        // Distinct conversation UUIDs run concurrently without blocking each other.
        let both_entered = Arc::new((Mutex::new(0usize), Condvar::new()));
        let mut distinct = Vec::new();
        for uuid in ["uuid-a", "uuid-b"] {
            let l = Arc::clone(&locks);
            let b = Arc::clone(&both_entered);
            distinct.push(thread::spawn(move || {
                let _g = l.lock("agy", uuid);
                let (lock, cvar) = &*b;
                let mut g = lock.lock().unwrap();
                *g += 1;
                cvar.notify_all();
                let (g2, res) = cvar
                    .wait_timeout_while(g, Duration::from_secs(2), |n| *n < 2)
                    .unwrap();
                assert!(!res.timed_out(), "distinct UUIDs should not serialize");
                drop(g2);
            }));
        }
        for h in distinct {
            h.join().unwrap();
        }
    }

    #[test]
    fn collab_held_failure_wakes_initiator_once_without_loop() {
        use crate::{daemon_config::DaemonConfig, preview::PreviewHttp};
        use std::io::Read;
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };

        struct CapturePost(Arc<Mutex<Vec<(String, String, Value)>>>);
        impl Middleware for CapturePost {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().to_string();
                let path = req.uri().path().to_owned();
                let mut bytes = Vec::new();
                req.into_body().into_reader().read_to_end(&mut bytes)?;
                if path == "/api/v10/users/@me" {
                    let body = json!({"id":"2","bot":true}).to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                let payload: Value = if bytes.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&bytes).unwrap()
                };
                self.0.lock().unwrap().push((method, path, payload));
                let ack = json!({"id":"900","channel_id":"500"}).to_string();
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(ack.into_bytes()))?)
            }
        }

        let dir = std::env::temp_dir().join(format!("batonbird-held-wake-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let posts = Arc::new(Mutex::new(Vec::new()));
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(CapturePost(Arc::clone(&posts))),
                Id::new(2).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let cfg = DaemonConfig::from_json_bytes(
            &serde_json::to_vec(&json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": dir.join("state"),
                "bots": [
                    {"actor_key":"batonbird","bot":2,"keychain_service":"s","keychain_account":"b"},
                    {"actor_key":"lead-main","bot":40,"keychain_service":"s","keychain_account":"a"}
                ],
                "routes": [
                    {
                        "lane_key":"batonbird-solo",
                        "channel":100,
                        "bot_actor":"batonbird",
                        "surface":{"kind":"private_solo"},
                        "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
                    },
                    {
                        "lane_key":"batonbird-collab",
                        "channel":500,
                        "bot_actor":"batonbird",
                        "surface":{"kind":"private_collab","peers":["lead-main"]},
                        "runtime":{"kind":"agy","cwd":dir,"executable":crate::platform::paths::test_dummy_executable(),"conversation":"11111111-2222-3333-4444-555555555555","profile":7,"worker":6,"models":["gemini-pro-orchestrator-neon","gemini-4-neon-high"]}
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let daemon = Arc::new(ValidatedDaemon::compile(cfg).unwrap());
        let route = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "batonbird-collab")
            .cloned()
            .unwrap();
        let ctx = LaneContext {
            daemon,
            route,
            api,
            state_dir: dir.clone(),
            watermark: Arc::new(AtomicU64::new(500)),
            home: Some(HomeTarget {
                channel: Id::new(100).unwrap(),
                state_dir: dir.clone(),
                watermark: Arc::new(AtomicU64::new(100)),
            }),
            collab_ledger: None,
            desktop_hub: None,
            conv_locks: Arc::new(ConversationLocks::default()),
            overrides: Arc::new(crate::daemon::overrides::RuntimeOverridesStore::open(&dir)),
            model_catalog: Arc::new(crate::daemon::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(1200),
                None,
            )),
            echo_store: Arc::new(super::super::media::TranscriptEchoStore::new()),
            session_pool: Arc::new(crate::daemon::session_pool::EngineSessionPool::new()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            active_cancelled: Arc::new(AtomicBool::new(false)),
            live: Arc::new(AtomicBool::new(true)),
        };
        let msg = InboundMessage {
            channel: Id::new(500).unwrap(),
            id: Id::new(700).unwrap(),
            content: "<@2> test".to_owned(),
            msg_type: 0,
            reference_id: None,
            attachments: Vec::new(),
            origin: InboundOrigin::CollabPeer {
                actor_key: "lead-main".to_owned(),
                bot_id: Id::new(40).unwrap(),
                is_notify: false,
            },
            recovery_replay_attempt: 0,
        };
        assert!(notify_collab_held_failure(
            &ctx,
            &msg,
            Some(40),
            "receipt_no_pair",
            Some("https://discord.com/channels/3/100/800"),
            700,
        ));
        // Duplicate call is suppressed by `held-wakeup-sent` marker.
        assert!(!notify_collab_held_failure(
            &ctx,
            &msg,
            Some(40),
            "receipt_no_pair",
            None,
            700,
        ));
        let sent = posts.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "POST");
        assert_eq!(sent[0].1, "/api/v10/channels/500/messages");
        let content = sent[0].2["content"].as_str().unwrap();
        assert!(content.starts_with("<@40> [失败通知]"));
        assert!(content.contains("receipt_no_pair"));
        assert_eq!(sent[0].2["allowed_mentions"]["users"], json!(["40"]));
        assert_ne!(
            sent[0].2["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
            0,
            "bot-initiated held failure notice must suppress push notifications"
        );

        // Owner-initiated collab failure keeps flags without 4096 and mentions owner.
        let owner_msg = InboundMessage {
            channel: Id::new(500).unwrap(),
            id: Id::new(701).unwrap(),
            content: "<@2> owner test".to_owned(),
            msg_type: 0,
            reference_id: None,
            attachments: Vec::new(),
            origin: InboundOrigin::SoloOwner,
            recovery_replay_attempt: 0,
        };
        assert!(notify_collab_held_failure(
            &ctx,
            &owner_msg,
            None,
            "receipt_no_pair",
            None,
            701,
        ));
        let sent_after = posts.lock().unwrap().clone();
        assert_eq!(sent_after.len(), 2);
        assert_eq!(
            sent_after[1].2["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
            0,
            "owner-initiated held failure notice must remain L1 non-silent"
        );
        assert_eq!(
            sent_after[1].2["allowed_mentions"]["users"],
            json!([ctx.daemon.config.owner.get().to_string()])
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn notification_hygiene_matrix_locks_peer_and_collab_base_flags() {
        use super::super::peer_bus::PeerIntent;
        for intent in [
            PeerIntent::Dispatch,
            PeerIntent::Followup,
            PeerIntent::Handback,
            PeerIntent::Notify,
        ] {
            assert_eq!(
                peer_reply_notify_for_intent(intent, false),
                PeerReplyNotify::SuppressPush
            );
            assert_eq!(
                peer_reply_base_flags(peer_reply_notify_for_intent(intent, false)),
                FLAG_SUPPRESS_NOTIFICATIONS
            );
        }
        assert_eq!(
            peer_reply_notify_for_intent(PeerIntent::Escalate, false),
            PeerReplyNotify::AllowPush
        );
        assert_eq!(peer_reply_base_flags(PeerReplyNotify::AllowPush), 0);
        assert_eq!(
            peer_reply_notify_for_intent(PeerIntent::Escalate, true),
            PeerReplyNotify::SuppressPush
        );

        // 6-cell collab_turn_base_flags matrix.
        assert_eq!(collab_turn_base_flags(false, false, false, false), 0);
        assert_eq!(collab_turn_base_flags(false, true, false, false), 0);
        assert_eq!(
            collab_turn_base_flags(true, true, false, false),
            FLAG_SUPPRESS_NOTIFICATIONS
        );
        assert_eq!(
            collab_turn_base_flags(true, true, true, false),
            FLAG_SUPPRESS_NOTIFICATIONS
        );
        assert_eq!(
            collab_turn_base_flags(false, true, true, false),
            FLAG_SUPPRESS_NOTIFICATIONS
        );
        assert_eq!(collab_turn_base_flags(false, true, true, true), 0);

        // Verify mock HTTP delivery sends 4096 on seg 0 & seg 1 for SuppressPush,
        // and 0 on seg 0 + 4096 on seg 1 for AllowPush (with zero user mentions).
        struct CaptureHttp(Arc<Mutex<Vec<Value>>>);
        impl ureq::middleware::Middleware for CaptureHttp {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                let mut buf = Vec::new();
                use std::io::Read;
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if path == "/api/v10/users/@me" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()),
                    )?);
                }
                let val: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                let mut guard = self.0.lock().unwrap();
                guard.push(val);
                let id = 800 + guard.len();
                Ok(ureq::http::Response::builder().status(200).body(
                    ureq::Body::builder()
                        .data(format!(r#"{{"id":"{id}","channel_id":"500"}}"#).into_bytes()),
                )?)
            }
        }
        let captured = Arc::new(Mutex::new(Vec::new()));
        let api = crate::preview::DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(CaptureHttp(Arc::clone(&captured))),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap();
        let long_text = format!("{} {}", "a".repeat(1500), "b".repeat(1500));
        let plan = crate::presentation::DeliveryPlan {
            inline: crate::presentation::RenderedMessage {
                text: long_text,
                attachments: Vec::new(),
            },
            overflow: None,
        };
        send_standalone_with_overflow_fallback(
            &api,
            Id::new(500).unwrap(),
            &plan,
            peer_reply_base_flags(PeerReplyNotify::SuppressPush),
            None,
        )
        .unwrap();
        {
            let sent = captured.lock().unwrap();
            assert_eq!(sent.len(), 2);
            assert_eq!(sent[0]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(sent[1]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(sent[0]["allowed_mentions"]["users"], Value::Null);
            assert_eq!(sent[0]["allowed_mentions"]["replied_user"], false);
        }
        captured.lock().unwrap().clear();
        send_standalone_with_overflow_fallback(
            &api,
            Id::new(500).unwrap(),
            &plan,
            peer_reply_base_flags(PeerReplyNotify::AllowPush),
            None,
        )
        .unwrap();
        {
            let sent = captured.lock().unwrap();
            assert_eq!(sent.len(), 2);
            assert_eq!(sent[0]["flags"], 0);
            assert_eq!(sent[1]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
        }
    }

    #[test]
    fn conversation_locks_serialize_same_bot_across_engines() {
        let locks = Arc::new(ConversationLocks::default());
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let l = Arc::clone(&locks);
            let a = Arc::clone(&active);
            let m = Arc::clone(&max_seen);
            handles.push(std::thread::spawn(move || {
                let _g = l.lock("bot", "batonbird");
                let cur = a.fetch_add(1, Ordering::AcqRel) + 1;
                m.fetch_max(cur, Ordering::AcqRel);
                std::thread::sleep(Duration::from_millis(20));
                a.fetch_sub(1, Ordering::AcqRel);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(max_seen.load(Ordering::Acquire), 1);
    }

    #[test]
    fn overflow_attachment_failure_falls_back_to_segmented_plain_text() {
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };
        struct RejectMultipartMw {
            calls: Arc<Mutex<Vec<bool>>>,
            next_id: AtomicU64,
        }
        impl Middleware for RejectMultipartMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"2","bot":true}"#.to_vec()))?);
                }
                let is_multipart = req
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.starts_with("multipart/form-data"));
                self.calls.lock().unwrap().push(is_multipart);
                let mut buf = Vec::new();
                use std::io::Read;
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if is_multipart {
                    return Ok(Response::builder()
                        .status(413)
                        .body(Body::builder().data(b"{}".to_vec()))?);
                }
                let id = self.next_id.fetch_add(1, Ordering::Relaxed);
                let body = json!({"id": id.to_string(), "channel_id": "500"}).to_string();
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?)
            }
        }
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(RejectMultipartMw {
                calls: Arc::clone(&calls),
                next_id: AtomicU64::new(900),
            }),
            Id::new(2).unwrap(),
            |_| false,
        )
        .unwrap();
        let big = format!("# Big Output\n\n{}", "line of content here\n".repeat(650));
        let plan = crate::presentation::render_for_discord_delivery(
            &big,
            &RenderContext {
                engine: RenderEngine::Agy,
                workspace_root: None,
                home_dir: None,
            },
            crate::i18n::Locale::En,
        );
        assert!(plan.overflow.is_some());
        let sent =
            send_standalone_with_overflow_fallback(&api, Id::new(500).unwrap(), &plan, 0, None)
                .unwrap();
        assert!(sent.len() >= 2);
        let recorded = calls.lock().unwrap();
        assert!(recorded[0], "first attempt should be multipart attachment");
        assert!(
            recorded[1..].iter().all(|m| !m),
            "fallback segments must be plain JSON without failing attachments"
        );
    }

    #[test]
    fn segment_flags_silence_only_continuations_while_preserving_first_part() {
        assert_eq!(segment_flags(0, 0, "hello"), 0);
        assert_eq!(segment_flags(0, 1, "part 2"), FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(segment_flags(0, 3, "part 4"), FLAG_SUPPRESS_NOTIFICATIONS);
        assert_eq!(
            segment_flags(FLAG_SUPPRESS_NOTIFICATIONS, 0, "silent"),
            FLAG_SUPPRESS_NOTIFICATIONS
        );
    }

    #[test]
    fn send_standalone_with_options_enforces_l1_l2_l3_and_reply_anchor() {
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let seq = Arc::new(AtomicU64::new(600));
        struct CaptureDiscord(Arc<Mutex<Vec<Value>>>, Arc<AtomicU64>);
        impl Middleware for CaptureDiscord {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
                }
                let mut buf = Vec::new();
                use std::io::Read;
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                let body: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                self.0.lock().unwrap().push(body);
                let id = self.1.fetch_add(1, Ordering::AcqRel);
                let resp = json!({"id": id.to_string(), "channel_id": "500"}).to_string();
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(resp.into_bytes()))?)
            }
        }
        let api = DiscordPreview::connect(
            crate::preview::PreviewHttp::fixture(CaptureDiscord(Arc::clone(&captured), seq)),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap();

        let make_plan = |txt: &str| crate::presentation::DeliveryPlan {
            overflow: None,
            inline: crate::presentation::RenderedMessage {
                text: txt.to_owned(),
                attachments: Vec::new(),
            },
        };

        // L1 proactive owner mention near 2000-char limit reserves bottom `-# <@999>`.
        let near_max = "x".repeat(1995);
        send_standalone_with_options(
            &api,
            Id::new(500).unwrap(),
            &make_plan(&near_max),
            0,
            None,
            Some(999),
            None,
        )
        .unwrap();
        {
            let sent = captured.lock().unwrap();
            assert_eq!(sent.len(), 2);
            let s0 = sent[0]["content"].as_str().unwrap();
            assert!(s0.encode_utf16().count() <= 2000);
            assert!(
                s0.ends_with("\n-# <@999>"),
                "got tail: {}",
                &s0[s0.len() - 20..]
            );
            assert_eq!(sent[0]["allowed_mentions"]["users"], json!(["999"]));
            assert_eq!(sent[0]["flags"], 0);
            assert_eq!(sent[1]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert!(sent[1]["allowed_mentions"].get("users").is_none());
            assert!(!sent[1]["content"].as_str().unwrap().contains("<@999>"));
        }
        captured.lock().unwrap().clear();

        // L2 --badge-only sets flags=4096 + users:[999] + replied_user:false + bottom `-# <@999>`.
        send_standalone_with_options(
            &api,
            Id::new(500).unwrap(),
            &make_plan("daily report"),
            FLAG_SUPPRESS_NOTIFICATIONS,
            None,
            Some(999),
            None,
        )
        .unwrap();
        {
            let sent = captured.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(
                sent[0]["allowed_mentions"],
                json!({"parse": [], "users": ["999"], "replied_user": false})
            );
            assert_eq!(sent[0]["content"], "daily report\n-# <@999>");
        }
        captured.lock().unwrap().clear();

        // Reply anchor (Clone Thread owner reply) uses replied_user:true with zero `@owner` text.
        send_standalone_with_options(
            &api,
            Id::new(500).unwrap(),
            &make_plan("done"),
            0,
            None,
            Some(999),
            Some((Id::new(550).unwrap(), true)),
        )
        .unwrap();
        {
            let sent = captured.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0]["content"], "done");
            assert_eq!(
                sent[0]["allowed_mentions"],
                json!({"parse": [], "replied_user": true})
            );
            assert_eq!(sent[0]["message_reference"]["message_id"], "550");
        }
    }

    #[test]
    fn conversation_locks_try_lock_fails_when_held_and_releases_cleanly() {
        let locks = ConversationLocks::default();
        let g1 = locks.try_lock("bot", "a");
        assert!(g1.is_some());
        assert!(locks.try_lock("bot", "a").is_none());
        assert!(locks.try_lock("bot", "b").is_some());
        drop(g1);
        assert!(locks.try_lock("bot", "a").is_some());
    }

    #[cfg(unix)]
    #[test]
    fn headless_agy_persistent_handles_empty_conversation_and_rotation_without_policy_error() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("batonbird-turn-empty-conv-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let rules = dir.join("SYSTEM_RULES.md");
        std::fs::write(&rules, "RULE: stay lean").unwrap();
        let log_file = dir.join("mock-acp.log");
        let seq_file = dir.join("mock-seq.txt");
        let exe = dir.join("mock-agy.py");
        let script = format!(
            r#"#!/usr/bin/env python3
import json, pathlib, sys
LOG = {log_path:?}
SEQ = pathlib.Path({seq_path:?})
def log(o):
    with open(LOG, "a") as f:
        f.write(json.dumps(o) + "\n")
def next_seq():
    n = int(SEQ.read_text()) + 1 if SEQ.exists() else 1
    SEQ.write_text(str(n))
    return n
def send(o):
    sys.stdout.write(json.dumps(o) + "\n")
    sys.stdout.flush()
for raw in sys.stdin:
    req = json.loads(raw)
    m = req.get("method")
    rid = req.get("id")
    p = req.get("params") or {{}}
    log({{"method": m, "params": p}})
    if m == "initialize":
        send({{"jsonrpc":"2.0","id":rid,"result":{{"protocolVersion":1}}}})
    elif m == "session/new":
        n = next_seq()
        send({{"jsonrpc":"2.0","id":rid,"result":{{"sessionId":f"aaaaaaaa-0000-4000-8000-00000000000{{n}}","models":{{"currentModelId":"gemini-pro-orchestrator-neon"}}}}}})
    elif m == "session/resume":
        send({{"jsonrpc":"2.0","id":rid,"result":{{"sessionId":p["sessionId"],"models":{{"currentModelId":"gemini-pro-orchestrator-neon"}}}}}})
    elif m in ("session/set_model", "session/set_config_option"):
        send({{"jsonrpc":"2.0","id":rid,"result":{{}}}})
    elif m == "session/prompt":
        sid = p["sessionId"]
        send({{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":sid,"update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":f"ok:{{sid}}"}}}}}}}})
        send({{"jsonrpc":"2.0","id":rid,"result":{{"stopReason":"end_turn"}}}})
"#,
            log_path = log_file,
            seq_path = seq_file
        );
        std::fs::write(&exe, script).unwrap();
        let mut perms = std::fs::metadata(&exe).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&exe, perms).unwrap();

        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": state_dir,
            "bots": [{"actor_key": "bot-a", "bot": 10, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "bot-a-solo",
                "channel": 100,
                "bot_actor": "bot-a",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": dir,
                    "executable": exe,
                    "conversation": "",
                    "profile": 7,
                    "worker": 6,
                    "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                    "system_prompt_file": rules,
                    "transport": "persistent"
                }
            }]
        });
        let daemon = Arc::new(
            crate::daemon_config::ValidatedDaemon::compile(
                crate::daemon_config::DaemonConfig::from_json_bytes(
                    &serde_json::to_vec(&doc).unwrap(),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(
                    |req: ureq::http::Request<ureq::SendBody>,
                     _: ureq::middleware::MiddlewareNext| {
                        let body = if req.uri().path() == "/api/v10/users/@me" {
                            br#"{"id":"10","bot":true}"#.to_vec()
                        } else {
                            br#"{}"#.to_vec()
                        };
                        Ok(ureq::http::Response::builder()
                            .status(200)
                            .body(ureq::Body::builder().data(body))?)
                    },
                ),
                Id::new(10).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let ctx = LaneContext {
            route: daemon.routes[0].clone(),
            daemon: Arc::clone(&daemon),
            api,
            state_dir: state_dir.clone(),
            watermark: Arc::new(AtomicU64::new(0)),
            home: None,
            collab_ledger: None,
            desktop_hub: None,
            conv_locks: Arc::new(ConversationLocks::default()),
            overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
                &state_dir,
            )),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
            )),
            echo_store: Arc::new(super::super::media::TranscriptEchoStore::new()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            image_guard: Arc::new(super::super::image_guard::ImageGuardStore::in_memory()),
            active_cancelled: Arc::new(AtomicBool::new(false)),
            live: Arc::new(AtomicBool::new(true)),
        };

        // Turn 1 with empty configured conversation calls session/new (never Err("policy")).
        let bot_guard = ctx.conv_locks.lock("bot", &ctx.route.bot.actor_key);
        let (out1, _, _) = run_headless_engine_turn(
            &ctx,
            &bot_guard,
            Id::new(1).unwrap(),
            Id::new(100).unwrap(),
            "hello",
            None,
            &|| true,
            || {},
        )
        .unwrap();
        assert_eq!(
            out1.session_id.as_deref(),
            Some("aaaaaaaa-0000-4000-8000-000000000001")
        );
        assert_eq!(out1.text, "ok:aaaaaaaa-0000-4000-8000-000000000001");
        assert_eq!(
            ctx.overrides
                .get("bot-a-solo")
                .unwrap()
                .engine_sessions
                .get("agy")
                .map(String::as_str),
            Some("aaaaaaaa-0000-4000-8000-000000000001")
        );

        // Turn 2 resumes the minted session.
        let (out2, _, _) = run_headless_engine_turn(
            &ctx,
            &bot_guard,
            Id::new(2).unwrap(),
            Id::new(100).unwrap(),
            "second",
            None,
            &|| true,
            || {},
        )
        .unwrap();
        assert_eq!(
            out2.session_id.as_deref(),
            Some("aaaaaaaa-0000-4000-8000-000000000001")
        );

        // Rotate forces a brand-new session/new even if static config has a non-empty UUID.
        ctx.session_pool.evict_scope("bot-a");
        ctx.overrides
            .rotate_engine_session(&["bot-a-solo".to_owned()], ActiveEngine::Agy)
            .unwrap();
        let (out3, _, _) = run_headless_engine_turn(
            &ctx,
            &bot_guard,
            Id::new(3).unwrap(),
            Id::new(100).unwrap(),
            "after-rotate",
            None,
            &|| true,
            || {},
        )
        .unwrap();
        assert_eq!(
            out3.session_id.as_deref(),
            Some("aaaaaaaa-0000-4000-8000-000000000002")
        );
        assert!(
            !ctx.overrides
                .get("bot-a-solo")
                .unwrap()
                .fresh_engines
                .contains("agy")
        );

        // Also confirm systemPrompt.append was sent on session/new.
        let logged = std::fs::read_to_string(&log_file).unwrap();
        assert_eq!(logged.matches("\"session/new\"").count(), 2);
        assert!(logged.contains("RULE: stay lean"));
        assert!(logged.contains("\"aaaaaaaa-0000-4000-8000-000000000001\""));
        assert!(logged.contains("\"aaaaaaaa-0000-4000-8000-000000000002\""));

        ctx.session_pool.shutdown_all();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn select_collapse_summary_switches_to_restart_notice_only_when_interrupted() {
        let orig = "-# ⚠️ 执行异常（12s）";
        assert_eq!(
            select_collapse_summary(orig, true, crate::i18n::Locale::ZhCn),
            crate::i18n::restart_orphan_notice(crate::i18n::Locale::ZhCn)
        );
        assert_eq!(
            select_collapse_summary(orig, true, crate::i18n::Locale::En),
            crate::i18n::restart_orphan_notice(crate::i18n::Locale::En)
        );
        assert_eq!(
            select_collapse_summary(orig, false, crate::i18n::Locale::ZhCn),
            orig
        );
        assert_eq!(
            select_collapse_summary(orig, false, crate::i18n::Locale::En),
            orig
        );
        assert!(
            select_collapse_summary_with_context(
                orig,
                true,
                Some("-# From Alpha · Sync v0.8.1"),
                crate::i18n::Locale::En
            )
            .contains("From Alpha · Sync v0.8.1")
        );
        assert_eq!(
            select_collapse_summary_with_context(
                orig,
                false,
                Some("-# From Alpha · Sync v0.8.1"),
                crate::i18n::Locale::En
            ),
            orig
        );
    }

    #[test]
    fn queued_peer_bus_turn_waits_for_conv_lock_before_clearing_cancel_or_posting_card() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-queued-slot-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": state_dir,
            "bots": [{"actor_key": "bot-a", "bot": 10, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "bot-a-solo",
                "channel": 100,
                "bot_actor": "bot-a",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": dir,
                    "executable": crate::platform::paths::test_dummy_executable(),
                    "conversation": "11111111-2222-3333-4444-555555555555",
                    "profile": 7,
                    "worker": 6,
                    "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
                }
            }]
        });
        let daemon = Arc::new(
            crate::daemon_config::ValidatedDaemon::compile(
                crate::daemon_config::DaemonConfig::from_json_bytes(
                    &serde_json::to_vec(&doc).unwrap(),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let http_posts = Arc::new(Mutex::new(0usize));
        let http_posts_mw = Arc::clone(&http_posts);
        struct CountPosts(Arc<Mutex<usize>>);
        impl ureq::middleware::Middleware for CountPosts {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                if req.uri().path() != "/api/v10/users/@me" {
                    *self.0.lock().unwrap() += 1;
                }
                let body = if req.uri().path() == "/api/v10/users/@me" {
                    br#"{"id":"10","bot":true}"#.to_vec()
                } else {
                    br#"{"id":"999"}"#.to_vec()
                };
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(body))?)
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(CountPosts(http_posts_mw)),
                Id::new(10).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let conv_locks = Arc::new(ConversationLocks::default());
        let active_cancelled = Arc::new(AtomicBool::new(true));
        let live = Arc::new(AtomicBool::new(true));
        let ctx = Arc::new(LaneContext {
            route: daemon.routes[0].clone(),
            daemon: Arc::clone(&daemon),
            api,
            state_dir: state_dir.clone(),
            watermark: Arc::new(AtomicU64::new(0)),
            home: None,
            collab_ledger: None,
            desktop_hub: None,
            conv_locks: Arc::clone(&conv_locks),
            overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
                &state_dir,
            )),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
            )),
            echo_store: Arc::new(super::super::media::TranscriptEchoStore::new()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            image_guard: Arc::new(super::super::image_guard::ImageGuardStore::in_memory()),
            active_cancelled: Arc::clone(&active_cancelled),
            live: Arc::clone(&live),
        });
        let telemetry = Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon));

        // Simulate Turn 1 holding the bot lock with active_cancelled = true.
        let held = conv_locks.lock("bot", "bot-a");
        let queued_guard = telemetry.enter_queued("bot-a-solo");
        let ctx_bg = Arc::clone(&ctx);
        let tel_bg = Arc::clone(&telemetry);
        let handle = std::thread::spawn(move || {
            execute_peer_bus_headless(
                &ctx_bg,
                &tel_bg,
                Some(queued_guard),
                1234,
                "Peer",
                "dispatch",
                Some("Sync v0.8.1"),
                "t-1234",
                Some((1, 10)),
                "hello",
                PeerReplyNotify::SuppressPush,
                super::super::cockpit::CockpitCompletionPolicy::ClearStaleOnly,
            )
        });

        std::thread::sleep(Duration::from_millis(80));
        let snap = telemetry.snapshot(&daemon, None, Path::new("/tmp/x.sock"));
        assert_eq!(snap["lanes"][0]["queued"], 1);
        assert_eq!(snap["lanes"][0]["in_flight"], false);
        assert!(
            active_cancelled.load(Ordering::Acquire),
            "queued peer_bus turn must not clear active_cancelled while waiting for lock"
        );
        assert_eq!(
            *http_posts.lock().unwrap(),
            0,
            "queued peer_bus turn must not post Discord trace card while waiting for lock"
        );

        // Shut down before lock release -> clean Err("restarting"), zero posts, guards dropped.
        live.store(false, Ordering::Release);
        drop(held);
        let res = handle.join().unwrap();
        assert_eq!(res.unwrap_err(), "restarting");
        let snap_after = telemetry.snapshot(&daemon, None, Path::new("/tmp/x.sock"));
        assert_eq!(snap_after["lanes"][0]["queued"], 0);
        assert_eq!(snap_after["lanes"][0]["in_flight"], false);
        assert_eq!(*http_posts.lock().unwrap(), 0);
        assert!(active_cancelled.load(Ordering::Acquire));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn peer_cockpit_policy_for_intent_blocks_l3_notify_and_allows_escalate_and_handback_refresh() {
        use super::super::cockpit::CockpitCompletionPolicy as P;
        use super::super::peer_bus::PeerIntent;

        for intent in [
            PeerIntent::Notify,
            PeerIntent::Dispatch,
            PeerIntent::Followup,
        ] {
            assert_eq!(
                peer_cockpit_policy_for_intent(intent, false),
                P::ClearStaleOnly
            );
            assert_eq!(
                peer_cockpit_policy_for_intent(intent, true),
                P::RefreshExistingOnly
            );
        }
        assert_eq!(
            peer_cockpit_policy_for_intent(PeerIntent::Handback, false),
            P::RefreshExistingOnly
        );
        assert_eq!(
            peer_cockpit_policy_for_intent(PeerIntent::Handback, true),
            P::RefreshExistingOnly
        );
        assert_eq!(
            peer_cockpit_policy_for_intent(PeerIntent::Escalate, false),
            P::InsertOrRefresh
        );
        assert_eq!(
            peer_cockpit_policy_for_intent(PeerIntent::Escalate, true),
            P::RefreshExistingOnly
        );
    }

    #[test]
    fn sync_headless_outbound_cockpit_refreshes_terminal_and_protects_non_terminal() {
        use super::super::cockpit::CockpitCompletionPolicy as P;
        let base_ch = 9_900_000_000_000_000u64 + (std::process::id() as u64) * 100;
        let ch_solo = base_ch + 1;
        let ch_non_term = base_ch + 2;
        let ch_shared = base_ch + 3;
        let ch_refresh_empty = base_ch + 4;
        for ch in [ch_solo, ch_non_term, ch_shared, ch_refresh_empty] {
            let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(ch);
        }

        // 1. PrivateSolo with older unread completion gets refreshed in-place on handback or InsertOrRefresh.
        let old_msg = Id::new(1001).unwrap();
        let new_msg = Id::new(1002).unwrap();
        super::super::cockpit::record_recent_completion(
            "bot-a",
            ch_solo,
            Some(old_msg.get()),
            false,
            true,
            Some("Dispatched request to peer"),
        );
        sync_headless_outbound_cockpit(
            &RouteSurfaceSpec::PrivateSolo,
            P::RefreshExistingOnly,
            "bot-a",
            ch_solo,
            Some(new_msg),
            "v0.13.2 is live now",
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_solo),
            1
        );
        let (msg_id, ok, soft_stale, summary) =
            super::super::cockpit::recent_completion_for_channel_for_test(ch_solo).unwrap();
        assert_eq!(msg_id, Some(new_msg.get()));
        assert!(ok);
        assert!(!soft_stale);
        assert!(summary.as_deref().unwrap_or("").contains("v0.13.2"));

        // ClearStaleOnly (notify/dispatch/followup) does NOT overwrite existing ok: true entry.
        sync_headless_outbound_cockpit(
            &RouteSurfaceSpec::PrivateSolo,
            P::ClearStaleOnly,
            "bot-a",
            ch_solo,
            Id::new(1003),
            "intermediate worker hop",
        );
        let (msg_id_after, ok_after, _, _) =
            super::super::cockpit::recent_completion_for_channel_for_test(ch_solo).unwrap();
        assert_eq!(msg_id_after, Some(new_msg.get()));
        assert!(ok_after);

        // RefreshExistingOnly creates no unread entry on an empty channel.
        sync_headless_outbound_cockpit(
            &RouteSurfaceSpec::PrivateSolo,
            P::RefreshExistingOnly,
            "bot-a",
            ch_refresh_empty,
            Id::new(1501),
            "internal handback with no prior unread",
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_refresh_empty),
            0
        );

        // InsertOrRefresh inserts on an empty channel (escalate / local notify).
        sync_headless_outbound_cockpit(
            &RouteSurfaceSpec::PrivateSolo,
            P::InsertOrRefresh,
            "bot-a",
            ch_refresh_empty,
            Id::new(1502),
            "owner escalation",
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_refresh_empty),
            1
        );

        // 2. ClearStaleOnly creates no unread entry on empty channel, but clears soft_stale.
        sync_headless_outbound_cockpit(
            &RouteSurfaceSpec::PrivateSolo,
            P::ClearStaleOnly,
            "bot-a",
            ch_non_term,
            Id::new(2001),
            "worker ack",
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_non_term),
            0
        );
        super::super::cockpit::record_soft_stale_completion(
            "bot-a",
            ch_non_term,
            None,
            false,
            Some("stale timeout"),
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_non_term),
            1
        );
        sync_headless_outbound_cockpit(
            &RouteSurfaceSpec::PrivateSolo,
            P::ClearStaleOnly,
            "bot-a",
            ch_non_term,
            Id::new(2002),
            "recovered worker output",
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_non_term),
            0
        );

        // 3. Non-PrivateSolo surfaces never record unread completions.
        for surface in [
            RouteSurfaceSpec::SharedLocked {
                allowed_senders: vec![],
                require_mention: true,
            },
            RouteSurfaceSpec::PrivateCollab {
                peers: vec![],
                external_peers: vec![],
                max_hops: 4,
                max_auto_turns: 4,
                deliver_to_home: true,
                escalation_channel_id: None,
            },
        ] {
            sync_headless_outbound_cockpit(
                &surface,
                P::InsertOrRefresh,
                "bot-a",
                ch_shared,
                Id::new(3001),
                "shared reply",
            );
        }
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(ch_shared),
            0
        );

        for ch in [ch_solo, ch_non_term, ch_shared, ch_refresh_empty] {
            let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(ch);
        }
    }

    #[test]
    fn resolve_agy_runtime_for_route_supports_agy_and_codex_fallback_and_rejects_desktop() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-agy-fallback-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "agybot", "bot": 10, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "codexbot", "bot": 11, "keychain_service": "s", "keychain_account": "b"},
                {"actor_key": "deskbot", "bot": 12, "keychain_service": "s", "keychain_account": "c"}
            ],
            "routes": [
                {
                    "lane_key": "agy-solo",
                    "channel": 100,
                    "bot_actor": "agybot",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": crate::platform::paths::test_dummy_executable(),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                        "transport": "persistent"
                    }
                },
                {
                    "lane_key": "codex-solo",
                    "channel": 101,
                    "bot_actor": "codexbot",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "codex",
                        "cwd": dir,
                        "executable": crate::platform::paths::test_dummy_executable(),
                        "codex_home": dir.join("codex"),
                        "model": "gpt-6.3-astra",
                        "effort": "medium"
                    }
                },
                {
                    "lane_key": "desk-solo",
                    "channel": 102,
                    "bot_actor": "deskbot",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q"),
                        "conversation": "22222222-3333-4444-5555-666666666666"
                    }
                }
            ]
        });
        let daemon = ValidatedDaemon::compile(
            crate::daemon_config::DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
                .unwrap(),
        )
        .unwrap();

        let agy_route = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "agy-solo")
            .unwrap();
        let (exe, profile, worker, models, transport) =
            resolve_agy_runtime_for_route(&daemon, agy_route).unwrap();
        assert_eq!(exe, crate::platform::paths::test_dummy_executable());
        assert_eq!(profile, Id::new(7).unwrap());
        assert_eq!(worker, Id::new(6).unwrap());
        assert_eq!(models.len(), 2);
        assert_eq!(transport, crate::daemon_config::TransportMode::Persistent);

        let codex_route = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "codex-solo")
            .unwrap();
        let (fb_exe, fb_profile, fb_worker, fb_models, fb_transport) =
            resolve_agy_runtime_for_route(&daemon, codex_route).unwrap();
        assert_eq!(fb_exe, crate::platform::paths::test_dummy_executable());
        assert_eq!(fb_profile, Id::new(7).unwrap());
        assert_eq!(fb_worker, Id::new(6).unwrap());
        assert_eq!(fb_models, models);
        assert_eq!(fb_transport, crate::daemon_config::TransportMode::OneShot);

        let desk_route = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "desk-solo")
            .unwrap();
        assert_eq!(
            resolve_agy_runtime_for_route(&daemon, desk_route).unwrap_err(),
            "runtime_unsupported"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn split_error_fallback_notice_never_reports_no_reply_or_empty_as_oversize() {
        use crate::i18n::Locale;
        let nr_zh = split_error_fallback_notice(SplitReplyError::NoReply, Locale::ZhCn);
        let nr_en = split_error_fallback_notice(SplitReplyError::NoReply, Locale::En);
        assert!(nr_zh.contains("NO_REPLY") && !nr_zh.contains("过长"));
        assert!(nr_en.contains("NO_REPLY") && !nr_en.contains("auto-split"));

        let em_zh = split_error_fallback_notice(SplitReplyError::Empty, Locale::ZhCn);
        let em_en = split_error_fallback_notice(SplitReplyError::Empty, Locale::En);
        assert!(!em_zh.contains("过长"));
        assert!(!em_en.contains("auto-split"));

        assert!(
            split_error_fallback_notice(SplitReplyError::Oversize, Locale::ZhCn).contains("过长")
        );
    }

    #[test]
    fn conversation_locks_evicts_idle_entry_without_dropping_contended_slot() {
        use std::sync::Arc;
        use std::thread;
        let table = Arc::new(ConversationLocks::default());
        let g = table.lock("codex", "conv-evict");
        assert_eq!(table.locks.lock().unwrap().len(), 1);
        drop(g);
        assert_eq!(table.locks.lock().unwrap().len(), 0);

        let g1 = table.lock("codex", "conv-contend");
        let t2 = Arc::clone(&table);
        let h = thread::spawn(move || {
            let _g2 = t2.lock("codex", "conv-contend");
            assert_eq!(t2.locks.lock().unwrap().len(), 1);
        });
        thread::sleep(Duration::from_millis(30));
        drop(g1);
        h.join().unwrap();
        assert_eq!(table.locks.lock().unwrap().len(), 0);
    }
}
