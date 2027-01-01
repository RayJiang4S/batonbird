//! Unified local structured peer task bus (Phase 3).
//!
//! Routes structured inter-agent messages (`dispatch` / `followup` / `handback` /
//! `escalate` / `notify`) directly over the daemon Unix socket with zero Discord
//! bridge latency, while keeping 100% foreground transparency in Discord-backed
//! targets' solo channels and full silence for channel-less `local_peers`.
use super::desktop_ipc::{DesktopIpcContext, resolve_desktop_target_route};
use crate::{
    collab::{
        AdmitError, CollabLedger, CollabLimits, CollabSurface, EscalationReason,
        format_budget_warning, is_restricted_shared_domain, normalize_for_loop_detect,
    },
    daemon_config::DaemonRuntimeSpec,
    desktop_pull::DesktopQueueItem,
    discord_projection::FLAG_SUPPRESS_EMBEDS,
    lane_runtime::{discord_jump_url, extract_deterministic_summary},
    live_trace::now_epoch_secs,
    presentation::suppress_embeds_for_text,
};
use ring::digest::{SHA256, digest};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    num::NonZeroU64 as Id,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{SystemTime, UNIX_EPOCH},
};

/// Synthetic ledger surface ID dedicated to the local structured task bus.
pub const LOCAL_BUS_SURFACE_ID: u64 = 0x4242_5045_4552_0001;
const SYNTH_BOT_A: u64 = 0x4242_5045_4552_0011;
const SYNTH_BOT_B: u64 = 0x4242_5045_4552_0012;

static LAST_LOCAL_MSG_ID: AtomicU64 = AtomicU64::new(0);
const MAX_EXPLICIT_HANDBACK_ENTRIES: usize = 512;

/// Tracks the latest explicit `handback` message ID sent per `(from, to)` pair
/// so the daemon skips emitting a duplicate automatic `handback` at turn end.
#[derive(Default)]
pub(crate) struct ExplicitHandbackTracker(
    std::sync::Mutex<std::collections::BTreeMap<(String, String), u64>>,
);

impl ExplicitHandbackTracker {
    pub(crate) fn record(&self, from: &str, to: &str, msg_id: u64) {
        if let Ok(mut map) = self.0.lock() {
            let key = (from.to_owned(), to.to_owned());
            let entry = map.entry(key).or_insert(0);
            if msg_id > *entry {
                *entry = msg_id;
            }
            while map.len() > MAX_EXPLICIT_HANDBACK_ENTRIES {
                let Some(oldest) = map
                    .iter()
                    .min_by_key(|(_, id)| **id)
                    .map(|(k, _)| k.clone())
                else {
                    break;
                };
                map.remove(&oldest);
            }
        }
    }

    pub(crate) fn sent_since(&self, from: &str, to: &str, since_msg_id: u64) -> bool {
        self.0
            .lock()
            .ok()
            .and_then(|map| map.get(&(from.to_owned(), to.to_owned())).copied())
            .is_some_and(|id| id > since_msg_id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerIntent {
    Dispatch,
    Followup,
    Handback,
    Escalate,
    Notify,
}

impl PeerIntent {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "dispatch" => Some(Self::Dispatch),
            "followup" => Some(Self::Followup),
            "handback" => Some(Self::Handback),
            "escalate" => Some(Self::Escalate),
            "notify" => Some(Self::Notify),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dispatch => "dispatch",
            Self::Followup => "followup",
            Self::Handback => "handback",
            Self::Escalate => "escalate",
            Self::Notify => "notify",
        }
    }

    pub fn label_zh(self) -> &'static str {
        match self {
            Self::Dispatch => "派单",
            Self::Followup => "追问",
            Self::Handback => "回执",
            Self::Escalate => "升级",
            Self::Notify => "通知",
        }
    }

    pub fn label_in(self, locale: crate::i18n::Locale) -> &'static str {
        match locale {
            crate::i18n::Locale::En => match self {
                Self::Dispatch => "dispatch",
                Self::Followup => "follow-up",
                Self::Handback => "handback",
                Self::Escalate => "escalation",
                Self::Notify => "notice",
            },
            crate::i18n::Locale::ZhCn => self.label_zh(),
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Handback | Self::Escalate | Self::Notify)
    }
}

pub fn next_local_msg_id() -> u64 {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(1)
        .max(1);
    loop {
        let prev = LAST_LOCAL_MSG_ID.load(Ordering::Acquire);
        let next = now_ms.max(prev.saturating_add(1));
        if LAST_LOCAL_MSG_ID
            .compare_exchange(prev, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return next;
        }
    }
}

pub fn thread_to_chain_root(thread: Option<&str>, fallback_msg_id: u64) -> u64 {
    let Some(raw) = thread.map(str::trim).filter(|s| !s.is_empty()) else {
        return fallback_msg_id.max(1);
    };
    let numeric_candidate = raw.strip_prefix("t-").unwrap_or(raw);
    if let Ok(num) = numeric_candidate.parse::<u64>()
        && num != 0
    {
        return num;
    }
    let hash = digest(&SHA256, raw.as_bytes());
    let bytes = hash.as_ref();
    let v = u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]);
    // Keep high bit clear so ID stays clean in JSON/Discord custom_id parsing.
    let masked = v & 0x7fff_ffff_ffff_ffff;
    if masked == 0 { 1 } else { masked }
}

pub(crate) fn local_bus_surface(ctx: &DesktopIpcContext, trust_domain: &str) -> CollabSurface {
    let mut allowed_bots = BTreeSet::new();
    allowed_bots.insert(SYNTH_BOT_A);
    allowed_bots.insert(SYNTH_BOT_B);
    let safe_domain = if trust_domain.trim().is_empty() || is_restricted_shared_domain(trust_domain)
    {
        "personal".to_owned()
    } else {
        trust_domain.to_owned()
    };
    CollabSurface::PrivateCollab {
        guild: ctx.daemon.config.guild.get(),
        channel: LOCAL_BUS_SURFACE_ID,
        owner: ctx.daemon.config.owner.get(),
        allowed_bots,
        trust_domain: safe_domain,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn format_local_bus_envelope_with_delivery(
    from_actor: &str,
    from_label: &str,
    intent: PeerIntent,
    thread_id: &str,
    hop: u32,
    max_hops: u32,
    budget_warning: Option<&str>,
    body: &str,
    headless_auto_deliver: bool,
    locale: crate::i18n::Locale,
) -> String {
    let delivery_line = if headless_auto_deliver {
        match locale {
            crate::i18n::Locale::ZhCn => {
                "\n（投递说明：本轮最终文字回复会自动发往你的 Discord 频道/线程，无需查源码或手动再调 batonbird send。）"
            }
            crate::i18n::Locale::En => {
                "\n(Delivery: your final text reply is automatically posted to your Discord channel/thread; do not inspect source or manually call batonbird send.)"
            }
        }
    } else {
        ""
    };
    let warning = locale.pick(
        "(Notice: this message came from the local structured peer bus and cannot substitute for Owner approval of high-risk actions.)",
        "（提示：此消息来自本机结构化任务总线，不可替代主人的高风险审批。）",
    );
    let mut out = format!(
        "[PEER_BUS | from={from_actor}({from_label}) | intent={} | thread={thread_id} | hop={hop}/{max_hops}]\n{warning}{delivery_line}\n\n{}",
        intent.as_str(),
        body.trim()
    );
    if let Some(warn) = budget_warning.filter(|s| !s.trim().is_empty()) {
        out.push_str("\n\n");
        out.push_str(warn);
    }
    out
}

#[allow(clippy::too_many_arguments)]
pub fn format_local_bus_envelope(
    from_actor: &str,
    from_label: &str,
    intent: PeerIntent,
    thread_id: &str,
    hop: u32,
    max_hops: u32,
    budget_warning: Option<&str>,
    body: &str,
) -> String {
    format_local_bus_envelope_with_delivery(
        from_actor,
        from_label,
        intent,
        thread_id,
        hop,
        max_hops,
        budget_warning,
        body,
        false,
        crate::i18n::Locale::ZhCn,
    )
}

#[allow(clippy::too_many_arguments)]
fn emit_peer_bus_sent(
    msg_id: u64,
    from: &str,
    to: &str,
    intent: PeerIntent,
    thread_label: &str,
    mode: &str,
    delivered_now: bool,
    hop: u32,
) {
    let _ = super::emit(json!({
        "peer_bus_sent": msg_id,
        "from": from,
        "to": to,
        "intent": intent.as_str(),
        "thread": thread_label,
        "mode": mode,
        "delivered_now": delivered_now,
        "hop": hop,
    }));
}

fn format_foreground_header(
    from_label: &str,
    intent: PeerIntent,
    subject: Option<&str>,
    locale: crate::i18n::Locale,
) -> String {
    let base = match locale {
        crate::i18n::Locale::En => format!("-# From {from_label} · {}", intent.label_in(locale)),
        crate::i18n::Locale::ZhCn => format!("-# 来自 {from_label} {}", intent.label_zh()),
    };
    crate::live_trace::compose_header_note(&base, subject)
}

fn record_sender_peer_outcome(
    ctx: &DesktopIpcContext,
    from: &str,
    to: &str,
    intent: PeerIntent,
    silent: bool,
) {
    let Some(ref hub) = ctx.hub else {
        return;
    };
    let actor_key = ctx
        .clones
        .get(from)
        .and_then(|c| c.desktop_actor.clone())
        .unwrap_or_else(|| from.to_owned());
    let target_key = ctx
        .clones
        .get(to)
        .map(|c| format!("🧬 {}", c.name))
        .unwrap_or_else(|| to.to_owned());
    hub.record_peer_send_outcome(&actor_key, &target_key, intent.as_str(), silent);
}

fn notify_sender_dispatched(
    ctx: &DesktopIpcContext,
    from: &str,
    to: &str,
    intent: PeerIntent,
    silent: bool,
) {
    if silent || !matches!(intent, PeerIntent::Dispatch | PeerIntent::Followup) {
        return;
    }
    let target = if let Some(clone) = ctx.clones.get(from) {
        Id::new(clone.thread_id).and_then(|tid| ctx.clients.get(&clone.owner_bot).map(|a| (a, tid)))
    } else {
        ctx.daemon
            .actor_solo_channel(from)
            .and_then(|ch| ctx.clients.get(from).map(|a| (a, ch)))
    };
    let Some((api, ch)) = target else {
        return;
    };
    let to_label = ctx
        .clones
        .get(to)
        .map(|c| format!("🧬 {}", c.name))
        .unwrap_or_else(|| ctx.daemon.actor_display_name(to));
    let loc = ctx.daemon.default_locale;
    let notice = match loc {
        crate::i18n::Locale::En => format!("-# 📤 Dispatched to {to_label}, awaiting handback…"),
        crate::i18n::Locale::ZhCn => format!("-# 📤 已交由 {to_label} 处理，等待回传…"),
    };
    let _ = api.send_standalone_segment(
        ch,
        &notice,
        crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
        None,
        &[],
    );
}

fn post_foreground_escalation(
    ctx: &DesktopIpcContext,
    preferred_actors: &[&str],
    chain_root: u64,
    reason: &EscalationReason,
    last_progress: &str,
) -> Option<(Id, Id)> {
    let mut target: Option<(&Arc<crate::preview::DiscordPreview>, Id, bool)> = None;
    for actor in preferred_actors {
        if let Some(clone) = ctx.clones.get(actor)
            && let Some(tid) = Id::new(clone.thread_id)
            && let Some(api) = ctx.clients.get(&clone.owner_bot)
        {
            target = Some((api, tid, true));
            break;
        }
        if let Some(ch) = ctx.daemon.actor_solo_channel(actor)
            && let Some(api) = ctx.clients.get(*actor)
        {
            target = Some((api, ch, false));
            break;
        }
    }
    if target.is_none() {
        if let Some(ch) = ctx.daemon.actor_solo_channel("batonbird")
            && let Some(api) = ctx.clients.get("batonbird")
        {
            target = Some((api, ch, false));
        } else {
            for route in &ctx.daemon.routes {
                if route.spec.mode.is_live()
                    && matches!(
                        route.spec.surface,
                        crate::daemon_config::RouteSurfaceSpec::PrivateSolo
                    )
                    && let Some(api) = ctx.clients.get(&route.bot.actor_key)
                {
                    target = Some((api, route.spec.channel, false));
                    break;
                }
            }
        }
    }
    let (api, ch, _target_is_clone) = target?;
    let mut notice = crate::lane_runtime::format_escalation_notice_in(
        None,
        reason,
        ch,
        None,
        last_progress,
        ctx.daemon.default_locale,
    );
    let mention_owner = Some(ctx.daemon.config.owner.get());
    notice = crate::lane_runtime::append_owner_subtext_mention(&notice, mention_owner);
    let flags = if suppress_embeds_for_text(&notice) {
        FLAG_SUPPRESS_EMBEDS
    } else {
        0
    };
    let comps = crate::lane_runtime::build_collab_escalation_components_in(
        chain_root,
        false,
        ctx.daemon.default_locale,
    );
    let msg_id = api.send_standalone_interactive(ch, &notice, flags, mention_owner, &comps)?;
    Some((ch, msg_id))
}

fn admit_err_to_reason(err: &AdmitError) -> (Option<u64>, Option<EscalationReason>, &'static str) {
    match err {
        AdmitError::InvalidLimits => (None, None, "peer_bus_invalid_limits"),
        AdmitError::SurfaceBlocked => (None, None, "peer_bus_surface_blocked"),
        AdmitError::GrantRevoked => (None, None, "peer_bus_grant_revoked"),
        AdmitError::BrakeActive => (None, Some(EscalationReason::OwnerBrake), "peer_bus_braked"),
        AdmitError::NotifyTerminal => (None, None, "peer_bus_chain_closed"),
        AdmitError::Duplicate => (None, None, "peer_bus_duplicate"),
        AdmitError::EscalatedToHuman {
            chain_root, reason, ..
        } => (Some(*chain_root), reason.clone(), "peer_bus_escalated"),
        AdmitError::HighFrequencyLoop {
            chain_root,
            count,
            window_secs,
        } => (
            Some(*chain_root),
            Some(EscalationReason::HighFrequencyLoop {
                count: *count,
                window_secs: *window_secs,
            }),
            "peer_bus_high_frequency",
        ),
        AdmitError::RepeatedOutput {
            chain_root,
            actor_key,
            repeats,
        } => (
            Some(*chain_root),
            Some(EscalationReason::RepeatedOutput {
                actor_key: actor_key.clone(),
                repeats: *repeats,
            }),
            "peer_bus_repeated_output",
        ),
        AdmitError::HopLimitExceeded { hop, max_hops } => (
            None,
            Some(EscalationReason::HopLimitReached {
                hop: *hop,
                max_hops: *max_hops,
            }),
            "peer_bus_hop_limit",
        ),
        AdmitError::AutoTurnLimitExceeded { turns, max_turns } => (
            None,
            Some(EscalationReason::AutoTurnLimitReached {
                turns: *turns,
                max_turns: *max_turns,
            }),
            "peer_bus_auto_turn_limit",
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_headless_clone_peer_turn(
    ctx: &Arc<DesktopIpcContext>,
    api: Arc<crate::preview::DiscordPreview>,
    to_clone_id: &str,
    target_tid_u64: u64,
    meta: super::restart_recovery::PeerBusRecoveryMeta,
    msg_id: u64,
    text_owned: String,
    recovery_replay_attempt: u8,
) -> crate::lane_runtime::Result<()> {
    let intent = PeerIntent::parse(&meta.intent).ok_or("bad_intent")?;
    let target_tid = Id::new(target_tid_u64).ok_or("clone_thread_invalid")?;
    let ctx_bg = Arc::clone(ctx);
    let from_owned = meta.from_actor.clone();
    let to_owned = to_clone_id.to_owned();
    let thread_bg = meta.thread_id.clone();
    let chain_root = meta.chain_root;
    let header_note = meta.header_note.clone().unwrap_or_else(|| {
        format_foreground_header(
            &meta.from_label,
            intent,
            meta.subject.as_deref(),
            ctx.daemon.default_locale,
        )
    });
    let peer_recovery =
        matches!(intent, PeerIntent::Dispatch | PeerIntent::Followup).then_some(meta);
    let guild = ctx.daemon.config.guild;
    thread::Builder::new()
        .name(format!("peer-bus-clone-{to_owned}"))
        .spawn(move || {
            let clone_notify = match intent {
                PeerIntent::Escalate => super::clone::CloneTurnNotifyMode::OwnerInteractive,
                PeerIntent::Handback => super::clone::CloneTurnNotifyMode::BackgroundHandback,
                _ => super::clone::CloneTurnNotifyMode::BackgroundSilent {
                    alert_owner_on_failure: false,
                },
            };
            let res = super::clone::execute_clone_turn_with_peer_recovery(
                &ctx_bg.daemon,
                &ctx_bg.clones,
                &api,
                &ctx_bg.conv_locks,
                &ctx_bg.overrides,
                &ctx_bg.model_catalog,
                &ctx_bg.session_pool,
                &ctx_bg.live,
                &to_owned,
                msg_id,
                &text_owned,
                Some(header_note),
                clone_notify,
                peer_recovery,
                recovery_replay_attempt,
            );
            match res {
                Ok((reply_text, first_sent_id)) => {
                    let out_hash = normalize_for_loop_detect(&reply_text);
                    if let Some(ledger_m) = &ctx_bg.collab_ledger
                        && let Ok(mut ledger) = ledger_m.lock()
                    {
                        let _ = ledger.record_outbound_outcome(
                            LOCAL_BUS_SURFACE_ID,
                            chain_root,
                            &to_owned,
                            (!intent.is_terminal()).then_some(from_owned.as_str()),
                            (!out_hash.is_empty()).then_some(out_hash.as_str()),
                            false,
                            now_epoch_secs(),
                        );
                    }
                    if !intent.is_terminal() {
                        if ctx_bg
                            .explicit_handbacks
                            .sent_since(&to_owned, &from_owned, msg_id)
                        {
                            let _ = super::emit(json!({
                                "peer_bus_auto_handback_skipped": msg_id,
                                "from": to_owned,
                                "to": from_owned,
                                "reason": "explicit_handback_sent",
                            }));
                        } else {
                            let loc = ctx_bg.daemon.default_locale;
                            let summary = extract_deterministic_summary(&reply_text, 220);
                            let link = first_sent_id
                                .map(|id| discord_jump_url(guild, target_tid, id))
                                .map(|u| match loc {
                                    crate::i18n::Locale::En => {
                                        format!(
                                            "\nDetails: <#{target_tid}> · [Jump to message]({u})"
                                        )
                                    }
                                    crate::i18n::Locale::ZhCn => {
                                        format!("\n详情：<#{target_tid}>：[直达消息]({u})")
                                    }
                                })
                                .unwrap_or_default();
                            let body = if summary.is_empty() {
                                match loc {
                                    crate::i18n::Locale::En => format!("Done.{link}"),
                                    crate::i18n::Locale::ZhCn => format!("已完成处理。{link}"),
                                }
                            } else {
                                format!("{summary}{link}")
                            };
                            let _ = dispatch_peer_send_inner(
                                &ctx_bg,
                                &to_owned,
                                &from_owned,
                                "handback",
                                Some(&thread_bg),
                                &body,
                                true,
                                true,
                            );
                        }
                    }
                }
                Err(reason) => {
                    if reason == "clone_archived" {
                        let _ = super::emit(json!({
                            "peer_bus_clone_archived_mid_turn": msg_id,
                            "from": from_owned,
                            "to": to_owned,
                        }));
                        return;
                    }
                    if matches!(intent, PeerIntent::Dispatch | PeerIntent::Followup)
                        && (reason == "restarting"
                            || super::STOPPING.load(std::sync::atomic::Ordering::Acquire)
                            || super::is_hard_stopping())
                    {
                        let _ = super::emit(json!({
                            "peer_bus_interrupted_pending_recovery": msg_id,
                            "from": from_owned,
                            "to": to_owned,
                            "clone_id": to_owned,
                        }));
                        return;
                    }
                    let _ = super::emit(json!({
                        "peer_bus_clone_failed": msg_id,
                        "from": from_owned,
                        "to": to_owned,
                        "stage": reason,
                    }));
                    if !intent.is_terminal() {
                        let body = match ctx_bg.daemon.default_locale {
                            crate::i18n::Locale::En => {
                                format!("Clone failed ({reason}). Thread: <#{target_tid}>.")
                            }
                            crate::i18n::Locale::ZhCn => {
                                format!("分身执行异常（{reason}），详情线程：<#{target_tid}>。")
                            }
                        };
                        let _ = dispatch_peer_send_inner(
                            &ctx_bg,
                            &to_owned,
                            &from_owned,
                            "escalate",
                            Some(&thread_bg),
                            &body,
                            false,
                            true,
                        );
                    }
                }
            }
        })
        .map_err(|_| "peer_bus_spawn_failed")?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn spawn_headless_lane_peer_turn(
    ctx: &Arc<DesktopIpcContext>,
    lane_ctx: Arc<super::turn::LaneContext>,
    meta: super::restart_recovery::PeerBusRecoveryMeta,
    msg_id: u64,
    text_owned: String,
    recovery_replay_attempt: u8,
) -> crate::lane_runtime::Result<()> {
    let intent = PeerIntent::parse(&meta.intent).ok_or("bad_intent")?;
    let ctx_bg = Arc::clone(ctx);
    let from_owned = meta.from_actor.clone();
    let to_owned = meta.to_actor.clone();
    let thread_bg = meta.thread_id.clone();
    let chain_root = meta.chain_root;
    let hop = meta.hop;
    let effective_max_hops = meta.effective_max_hops;
    let guild = ctx.daemon.config.guild;
    let target_ch = lane_ctx.route.spec.channel;
    let queued_guard = ctx.telemetry.enter_queued(&lane_ctx.route.spec.lane_key);
    thread::Builder::new()
        .name(format!("peer-bus-{to_owned}"))
        .spawn(move || {
            let lane_key = lane_ctx.route.spec.lane_key.clone();
            let loc = ctx_bg.daemon.default_locale;
            let recovery_ref = matches!(intent, PeerIntent::Dispatch | PeerIntent::Followup)
                .then_some((&meta, recovery_replay_attempt));
            let res = super::turn::execute_peer_bus_headless_with_recovery(
                &lane_ctx,
                &ctx_bg.telemetry,
                Some(queued_guard),
                msg_id,
                &meta.from_label,
                intent.label_in(loc),
                meta.subject.as_deref(),
                &thread_bg,
                Some((hop, effective_max_hops)),
                &text_owned,
                super::turn::peer_reply_notify_for_intent(intent, false),
                super::turn::peer_cockpit_policy_for_intent(intent, false),
                recovery_ref,
            );
            ctx_bg.telemetry.record_turn_result(&lane_key, res.is_ok());

            match res {
                Ok((reply_text, first_sent_id)) => {
                    let out_hash = normalize_for_loop_detect(&reply_text);
                    if let Some(ledger_m) = &ctx_bg.collab_ledger
                        && let Ok(mut ledger) = ledger_m.lock()
                    {
                        let _ = ledger.record_outbound_outcome(
                            LOCAL_BUS_SURFACE_ID,
                            chain_root,
                            &to_owned,
                            (!intent.is_terminal()).then_some(from_owned.as_str()),
                            (!out_hash.is_empty()).then_some(out_hash.as_str()),
                            false,
                            now_epoch_secs(),
                        );
                    }
                    if !intent.is_terminal() {
                        if ctx_bg
                            .explicit_handbacks
                            .sent_since(&to_owned, &from_owned, msg_id)
                        {
                            let _ = super::emit(json!({
                                "peer_bus_auto_handback_skipped": msg_id,
                                "from": to_owned,
                                "to": from_owned,
                                "reason": "explicit_handback_sent",
                            }));
                        } else {
                            let summary = extract_deterministic_summary(&reply_text, 220);
                            let link = first_sent_id
                                .map(|id| discord_jump_url(guild, target_ch, id))
                                .map(|u| match loc {
                                    crate::i18n::Locale::En => {
                                        format!(
                                            "\nDetails: <#{target_ch}> · [Jump to message]({u})"
                                        )
                                    }
                                    crate::i18n::Locale::ZhCn => {
                                        format!("\n详情：<#{target_ch}>：[直达消息]({u})")
                                    }
                                })
                                .unwrap_or_default();
                            let body = if summary.is_empty() {
                                match loc {
                                    crate::i18n::Locale::En => format!("Done.{link}"),
                                    crate::i18n::Locale::ZhCn => format!("已完成处理。{link}"),
                                }
                            } else {
                                format!("{summary}{link}")
                            };
                            let _ = dispatch_peer_send_inner(
                                &ctx_bg,
                                &to_owned,
                                &from_owned,
                                "handback",
                                Some(&thread_bg),
                                &body,
                                true,
                                true,
                            );
                        }
                    }
                }
                Err(reason) => {
                    if matches!(intent, PeerIntent::Dispatch | PeerIntent::Followup)
                        && (reason == "restarting"
                            || super::STOPPING.load(std::sync::atomic::Ordering::Acquire)
                            || super::is_hard_stopping())
                    {
                        let _ = super::emit(json!({
                            "peer_bus_interrupted_pending_recovery": msg_id,
                            "from": from_owned,
                            "to": to_owned,
                            "lane": lane_key,
                        }));
                        return;
                    }
                    if reason != "restarting"
                        && intent == PeerIntent::Escalate
                        && matches!(
                            lane_ctx.route.spec.surface,
                            crate::daemon_config::RouteSurfaceSpec::PrivateSolo
                        )
                    {
                        super::cockpit::record_recent_completion(
                            &lane_ctx.route.bot.actor_key,
                            target_ch.get(),
                            None,
                            false,
                            false,
                            Some(reason),
                        );
                    }
                    let _ = super::emit(json!({
                        "peer_bus_failed": msg_id,
                        "from": from_owned,
                        "to": to_owned,
                        "lane": lane_key,
                        "stage": reason,
                    }));
                    let escalated_reason = ctx_bg
                        .collab_ledger
                        .as_ref()
                        .and_then(|m| m.lock().ok())
                        .and_then(|mut ledger| {
                            ledger
                                .record_outbound_outcome(
                                    LOCAL_BUS_SURFACE_ID,
                                    chain_root,
                                    &to_owned,
                                    None,
                                    None,
                                    true,
                                    now_epoch_secs(),
                                )
                                .ok()
                                .flatten()
                        });
                    if let Some(ref esc_r) = escalated_reason {
                        let _ = post_foreground_escalation(
                            &ctx_bg,
                            &[&to_owned, &from_owned],
                            chain_root,
                            esc_r,
                            reason,
                        );
                    }
                    if !intent.is_terminal() {
                        let body = match loc {
                            crate::i18n::Locale::En => {
                                format!("Execution failed ({reason}). Channel: <#{target_ch}>.")
                            }
                            crate::i18n::Locale::ZhCn => {
                                format!("执行异常（{reason}），详情频道：<#{target_ch}>。")
                            }
                        };
                        let _ = dispatch_peer_send_inner(
                            &ctx_bg,
                            &to_owned,
                            &from_owned,
                            "escalate",
                            Some(&thread_bg),
                            &body,
                            false,
                            true,
                        );
                    }
                }
            }
        })
        .map_err(|_| "peer_bus_spawn_failed")?;
    Ok(())
}

/// Replay an interrupted `peer_bus` `dispatch`/`followup` headless lane or clone turn.
pub(crate) fn replay_interrupted_peer_bus_turn(
    ctx: &Arc<DesktopIpcContext>,
    rec: &super::restart_recovery::PendingRestartRecovery,
) -> bool {
    let Some(meta) = rec.peer_bus.clone() else {
        return false;
    };
    if !matches!(meta.intent.as_str(), "dispatch" | "followup") {
        return false;
    }
    if rec.is_clone {
        let Some(target_clone) = ctx.clones.get(&rec.lane_or_clone_key) else {
            return false;
        };
        if target_clone.status != super::clone::CloneStatus::Active
            || target_clone.desktop_actor.is_some()
        {
            return false;
        }
        let Some(api) = ctx.clients.get(&target_clone.owner_bot).cloned() else {
            return false;
        };
        spawn_headless_clone_peer_turn(
            ctx,
            api,
            &target_clone.clone_id,
            target_clone.thread_id,
            meta,
            rec.msg_id,
            rec.content.clone(),
            rec.replay_count,
        )
        .is_ok()
    } else {
        let Some(lane_ctx) = ctx.lane_contexts.get(&rec.lane_or_clone_key).cloned() else {
            return false;
        };
        spawn_headless_lane_peer_turn(
            ctx,
            lane_ctx,
            meta,
            rec.msg_id,
            rec.content.clone(),
            rec.replay_count,
        )
        .is_ok()
    }
}

pub(crate) fn handle_peer_send(
    ctx: &Arc<DesktopIpcContext>,
    from: &str,
    to: &str,
    intent_raw: &str,
    thread_opt: Option<&str>,
    text: &str,
    silent: bool,
) -> Value {
    dispatch_peer_send_inner(ctx, from, to, intent_raw, thread_opt, text, silent, false)
        .unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

fn clone_root_policy_allows(
    daemon: &crate::daemon_config::ValidatedDaemon,
    clone_dom: &str,
    root_actor: &str,
    root_dom: &str,
) -> bool {
    use crate::daemon_config::CloneToRootPolicy;
    if clone_dom != root_dom
        || is_restricted_shared_domain(clone_dom)
        || is_restricted_shared_domain(root_dom)
        || daemon.actor_solo_channel(root_actor).is_none()
    {
        return false;
    }
    let pb = daemon.hot_peer_bus();
    match pb.clone_to_root_policy {
        CloneToRootPolicy::OwnerOnly => false,
        CloneToRootPolicy::Allowlist => pb.allow_clone_to_roots.iter().any(|r| r == root_actor),
        CloneToRootPolicy::SameDomain => true,
    }
}

pub(crate) fn authorize_peer_bus_edge(
    ctx: &DesktopIpcContext,
    src: &str,
    dst: &str,
    is_auto_handback: bool,
) -> crate::lane_runtime::Result<String> {
    let src_clone = ctx.clones.get(src);
    let dst_clone = ctx.clones.get(dst);
    if dst_clone
        .as_ref()
        .is_some_and(|c| c.status != super::clone::CloneStatus::Active)
    {
        return Err("peer_bus_clone_archived");
    }
    if let Some(ref sc) = src_clone
        && sc.status != super::clone::CloneStatus::Active
        && !(is_auto_handback && sc.owner_bot == dst)
    {
        return Err("peer_bus_clone_archived");
    }
    let src_dom = src_clone
        .as_ref()
        .map(|c| c.trust_domain.clone())
        .or_else(|| ctx.daemon.actor_trust_domain_owned(src))
        .ok_or("peer_bus_actor_unknown")?;
    let dst_dom = dst_clone
        .as_ref()
        .map(|c| c.trust_domain.clone())
        .or_else(|| ctx.daemon.actor_trust_domain_owned(dst))
        .ok_or("peer_bus_actor_unknown")?;
    if is_restricted_shared_domain(&src_dom) || is_restricted_shared_domain(&dst_dom) {
        return Err("peer_bus_domain_restricted");
    }
    match (src_clone.as_ref(), dst_clone.as_ref()) {
        (None, None) => {
            if !is_auto_handback && !ctx.daemon.peer_bus_allowed(src, dst) {
                return Err("peer_bus_domain_denied");
            }
        }
        (Some(c), None) => {
            let promoted_ok = c.desktop_actor.as_deref() == Some(c.clone_id.as_str())
                && ctx.daemon.peer_bus_allowed(src, dst);
            let linked_root_ok = c.trust_domain == dst_dom
                && !is_restricted_shared_domain(&dst_dom)
                && ctx.daemon.actor_solo_channel(dst).is_some()
                && c.linked_roots.contains(dst);
            let policy_ok = clone_root_policy_allows(&ctx.daemon, &c.trust_domain, dst, &dst_dom);
            if c.owner_bot != dst
                && !promoted_ok
                && !linked_root_ok
                && !policy_ok
                && !is_auto_handback
            {
                return Err("peer_bus_cross_owner_clone_denied");
            }
        }
        (None, Some(c)) => {
            let promoted_ok = c.desktop_actor.as_deref() == Some(c.clone_id.as_str())
                && ctx.daemon.peer_bus_allowed(src, dst);
            let linked_root_ok = c.trust_domain == src_dom
                && !is_restricted_shared_domain(&src_dom)
                && ctx.daemon.actor_solo_channel(src).is_some()
                && c.linked_roots.contains(src);
            let policy_ok = clone_root_policy_allows(&ctx.daemon, &c.trust_domain, src, &src_dom);
            if c.owner_bot != src
                && !promoted_ok
                && !linked_root_ok
                && !policy_ok
                && !is_auto_handback
            {
                return Err("peer_bus_cross_owner_clone_denied");
            }
        }
        (Some(a), Some(b)) => {
            let same_owner = a.owner_bot == b.owner_bot;
            let linked_same_domain = a.trust_domain == b.trust_domain
                && a.linked_clones.contains(&b.clone_id)
                && b.linked_clones.contains(&a.clone_id);
            if !same_owner && !linked_same_domain && !is_auto_handback {
                return Err("peer_bus_cross_owner_clone_denied");
            }
        }
    }
    Ok(src_dom.to_owned())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn dispatch_peer_send_inner(
    ctx: &Arc<DesktopIpcContext>,
    from: &str,
    to: &str,
    intent_raw: &str,
    thread_opt: Option<&str>,
    text: &str,
    silent: bool,
    is_auto_handback: bool,
) -> crate::lane_runtime::Result<Value> {
    let from = from.trim();
    let to = to.trim();
    if from.is_empty() || to.is_empty() || from == to {
        return Err("peer_bus_invalid_actors");
    }
    if text.trim().is_empty() {
        return Err("missing_text");
    }
    let intent = PeerIntent::parse(intent_raw).ok_or("bad_intent")?;
    if to.contains(':') {
        let (remote_node, remote_actor) = super::federation::parse_federated_target(to)?;
        let fed = ctx.federation.as_ref().ok_or("federation_disabled")?;
        let resp = fed.handle_outbound_peer_send(
            ctx,
            from,
            remote_node,
            remote_actor,
            intent,
            thread_opt,
            text,
            silent,
        )?;
        if !is_auto_handback {
            record_sender_peer_outcome(ctx, from, to, intent, silent);
        }
        return Ok(resp);
    }
    let src_dom = authorize_peer_bus_edge(ctx, from, to, is_auto_handback)?;

    let msg_id = next_local_msg_id();
    let chain_root = thread_to_chain_root(thread_opt, msg_id);
    let thread_label = thread_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("t-{chain_root}"));
    let pb_limits = ctx.daemon.hot_peer_bus();
    let limits = CollabLimits {
        max_hops: pb_limits.max_hops,
        max_auto_turns: pb_limits.max_auto_turns,
    };
    let surface = local_bus_surface(ctx, &src_dom);
    let now_epoch = now_epoch_secs();
    let content_hash = normalize_for_loop_detect(text);

    // Run Collab Guardrails 2.0 on the shared local bus ledger.
    let (hop, effective_max_hops, remaining_budget) = if let Some(ledger_m) = &ctx.collab_ledger {
        let mut ledger: std::sync::MutexGuard<'_, CollabLedger> =
            ledger_m.lock().map_err(|_| "collab_ledger_lock")?;
        if ledger
            .chain_status(LOCAL_BUS_SURFACE_ID, chain_root)
            .is_none()
            && thread_opt.is_some()
        {
            let _ = ledger.record_outbound(LOCAL_BUS_SURFACE_ID, chain_root, chain_root, 0, false);
        }
        let reply_anchor = thread_opt.map(|_| chain_root);
        let admit = ledger
            .admit_peer_turn(crate::collab::PeerAdmitRequest {
                surface: &surface,
                msg_id,
                reply_to: reply_anchor,
                is_notify: intent.is_terminal(),
                limits,
                sender_actor: Some(from),
                receiver_actor: Some(to),
                normalized_content_hash: (!content_hash.is_empty())
                    .then_some(content_hash.as_str()),
                now_epoch,
                per_chain_auto_turns: true,
            })
            .map_err(|_| "collab_ledger")?;
        match admit {
            Ok(admitted) => {
                let _ = ledger.record_outbound(
                    LOCAL_BUS_SURFACE_ID,
                    chain_root,
                    admitted.chain_root,
                    admitted.hop,
                    false,
                );
                (
                    admitted.hop,
                    admitted.effective_max_hops,
                    admitted.remaining_budget,
                )
            }
            Err(AdmitError::NotifyTerminal) if intent.is_terminal() => {
                // Terminal intents intentionally close the chain and proceed one-way.
                let _ =
                    ledger.record_outbound(LOCAL_BUS_SURFACE_ID, chain_root, chain_root, 1, true);
                (1, limits.max_hops, 0)
            }
            Err(err) => {
                let (esc_root_opt, esc_reason_opt, err_code) = admit_err_to_reason(&err);
                let esc_root = esc_root_opt.unwrap_or(chain_root);
                if let Some(reason) = esc_reason_opt
                    && !matches!(
                        err,
                        AdmitError::EscalatedToHuman {
                            already_notified: true,
                            ..
                        }
                    )
                {
                    let should_notify = ledger
                        .mark_chain_escalated(LOCAL_BUS_SURFACE_ID, esc_root, reason.clone(), true)
                        .unwrap_or(false);
                    if should_notify {
                        drop(ledger);
                        let summary = extract_deterministic_summary(text, 120);
                        let _ = post_foreground_escalation(
                            ctx,
                            &[to, from],
                            esc_root,
                            &reason,
                            &summary,
                        );
                    }
                }
                return Ok(json!({
                    "ok": false,
                    "error": err_code,
                    "chain_root": esc_root,
                    "thread": thread_label,
                    "escalated": true,
                }));
            }
        }
    } else {
        (1, limits.max_hops, limits.max_hops.saturating_sub(1))
    };

    let from_label = ctx
        .clones
        .get(from)
        .map(|c| format!("🧬 {}", c.name))
        .unwrap_or_else(|| ctx.daemon.actor_display_name(from));
    if !is_auto_handback && intent == PeerIntent::Handback {
        ctx.explicit_handbacks.record(from, to, msg_id);
    }
    // Restrained quick-archive card (#4): emit ONLY when an active clone sends
    // a `handback` directly to its own `owner_bot`.
    if !is_auto_handback
        && intent == PeerIntent::Handback
        && let Some(src_clone) = ctx.clones.get(from)
        && src_clone.status == super::clone::CloneStatus::Active
        && src_clone.owner_bot == to
        && let Some(owner_ch) = ctx.daemon.actor_solo_channel(&src_clone.owner_bot)
        && let Some(owner_api) = ctx.clients.get(&src_clone.owner_bot)
    {
        let loc = ctx.daemon.default_locale;
        let line = match loc {
            crate::i18n::Locale::En => format!(
                "-# 🧬 **{}** handed back results · <#{}>",
                src_clone.name, src_clone.thread_id
            ),
            crate::i18n::Locale::ZhCn => format!(
                "-# 🧬 **{}** 已回传结论 · <#{}>",
                src_clone.name, src_clone.thread_id
            ),
        };
        let card = crate::lane_runtime::build_clone_archive_v2_card(
            &src_clone.clone_id,
            &line,
            false,
            loc,
        );
        let _ = owner_api.send_standalone_v2(owner_ch, &card, true);
    }
    let budget_warning = (!intent.is_terminal())
        .then(|| format_budget_warning(remaining_budget))
        .flatten();
    let envelope = format_local_bus_envelope(
        from,
        &from_label,
        intent,
        &thread_label,
        hop,
        effective_max_hops,
        budget_warning.as_deref(),
        text,
    );
    let headless_envelope = format_local_bus_envelope_with_delivery(
        from,
        &from_label,
        intent,
        &thread_label,
        hop,
        effective_max_hops,
        budget_warning.as_deref(),
        text,
        true,
        ctx.daemon.default_locale,
    );

    // Target class 4: active Clone Thread (desktop proxy or headless inside clone's Thread).
    if let Some(target_clone) = ctx.clones.get(to) {
        let api = ctx
            .clients
            .get(&target_clone.owner_bot)
            .cloned()
            .ok_or("clone_owner_offline")?;
        let target_tid = Id::new(target_clone.thread_id).ok_or("clone_thread_invalid")?;
        let subject = crate::live_trace::extract_task_subject(
            text,
            Some(&target_clone.cwd),
            crate::live_trace::DEFAULT_TASK_SUBJECT_COLS,
        );
        let header_note = format_foreground_header(
            &from_label,
            intent,
            subject.as_deref(),
            ctx.daemon.default_locale,
        );
        if let Some(ref desktop_actor) = target_clone.desktop_actor {
            let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
            let (_, transcript_path, ws_opt) =
                super::clone::resolve_clone_desktop_meta(&ctx.daemon, &target_clone).unwrap_or((
                    std::path::PathBuf::new(),
                    None,
                    Some(target_clone.cwd.clone()),
                ));
            let item = DesktopQueueItem {
                seq: 0,
                bot: desktop_actor.clone(),
                lane_key: target_clone.clone_id.clone(),
                guild: ctx.daemon.config.guild.get(),
                channel: target_clone.thread_id,
                channel_alias: Some(target_clone.clone_id.clone()),
                msg_id,
                reference_id: None,
                sender_id: ctx.daemon.config.owner.get(),
                sender_is_bot: true,
                sender_actor: Some(from.to_owned()),
                sender_label: from_label,
                content: text.to_owned(),
                prompt: envelope,
                is_collab: false,
                deliver_to_home: false,
                chain_root,
                hop,
                effective_max_hops,
                one_way_wakeup: true,
                received_epoch: now_epoch,
                trace_channel: target_clone.thread_id,
                trace_card_id: None,
                offline_notified: true,
                ping_owner_on_reply: false,
            };
            let delivered_now = hub.enqueue_local_notify_traced(
                item,
                api,
                transcript_path,
                ws_opt.or_else(|| Some(target_clone.cwd.clone())),
                Some(header_note),
            )?;
            if !is_auto_handback {
                record_sender_peer_outcome(ctx, from, to, intent, silent);
            }
            notify_sender_dispatched(ctx, from, to, intent, silent);
            emit_peer_bus_sent(
                msg_id,
                from,
                to,
                intent,
                &thread_label,
                "clone_desktop_proxy",
                delivered_now,
                hop,
            );
            return Ok(json!({
                "ok": true,
                "mode": "clone_desktop_proxy",
                "from": from,
                "to": to,
                "desktop_actor": desktop_actor,
                "intent": intent.as_str(),
                "thread": thread_label,
                "chain_root": chain_root,
                "hop": hop,
                "thread_id": target_clone.thread_id,
                "delivered_now": delivered_now,
                "msg_id": msg_id,
            }));
        }
        if ctx.telemetry.is_draining() {
            return Err("draining");
        }
        let target_tid_u64 = target_tid.get();
        let peer_meta = super::restart_recovery::PeerBusRecoveryMeta {
            from_actor: from.to_owned(),
            to_actor: to.to_owned(),
            from_label: from_label.clone(),
            intent: intent.as_str().to_owned(),
            thread_id: thread_label.clone(),
            chain_root,
            hop,
            effective_max_hops,
            subject: subject.clone(),
            header_note: Some(header_note.clone()),
        };
        spawn_headless_clone_peer_turn(
            ctx,
            api,
            to,
            target_tid_u64,
            peer_meta,
            msg_id,
            headless_envelope,
            0,
        )?;
        if !is_auto_handback {
            record_sender_peer_outcome(ctx, from, to, intent, silent);
        }
        notify_sender_dispatched(ctx, from, to, intent, silent);
        emit_peer_bus_sent(
            msg_id,
            from,
            to,
            intent,
            &thread_label,
            "clone_thread",
            true,
            hop,
        );
        return Ok(json!({
            "ok": true,
            "mode": "clone_thread",
            "from": from,
            "to": to,
            "intent": intent.as_str(),
            "thread": thread_label,
            "chain_root": chain_root,
            "hop": hop,
            "thread_id": target_clone.thread_id,
            "dispatched": true,
            "msg_id": msg_id,
        }));
    }

    // Target class 1: channel-less `local_peer` (silent local queue, zero Discord calls).
    if let Some(lp) = ctx.daemon.hot_local_peer(to) {
        if !lp.enabled {
            return Err("peer_bus_target_disabled");
        }
        let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
        let item = DesktopQueueItem {
            seq: 0,
            bot: to.to_owned(),
            lane_key: format!("local-{to}"),
            guild: 0,
            channel: 0,
            channel_alias: Some("local_peer".to_owned()),
            msg_id,
            reference_id: None,
            sender_id: 0,
            sender_is_bot: true,
            sender_actor: Some(from.to_owned()),
            sender_label: from_label,
            content: text.to_owned(),
            prompt: envelope,
            is_collab: false,
            deliver_to_home: false,
            chain_root,
            hop,
            effective_max_hops,
            one_way_wakeup: true,
            received_epoch: now_epoch,
            trace_channel: 0,
            trace_card_id: None,
            offline_notified: true,
            ping_owner_on_reply: false,
        };
        let delivered_now = hub.enqueue_local_notify(item)?;
        if !is_auto_handback {
            record_sender_peer_outcome(ctx, from, to, intent, silent);
        }
        notify_sender_dispatched(ctx, from, to, intent, silent);
        emit_peer_bus_sent(
            msg_id,
            from,
            to,
            intent,
            &thread_label,
            "local_peer",
            delivered_now,
            hop,
        );
        return Ok(json!({
            "ok": true,
            "mode": "local_peer",
            "from": from,
            "to": to,
            "intent": intent.as_str(),
            "thread": thread_label,
            "chain_root": chain_root,
            "hop": hop,
            "delivered_now": delivered_now,
            "msg_id": msg_id,
        }));
    }

    // Target class 2 & 3: Discord-backed bots (`desktop_pull` or headless engines).
    let route = resolve_desktop_target_route(&ctx.daemon, to, Some("solo"), None)?;
    let ws_for_subj = match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull { workspace_root, .. } => workspace_root.as_deref(),
        DaemonRuntimeSpec::Agy { cwd, .. } | DaemonRuntimeSpec::Codex { cwd, .. } => {
            Some(cwd.as_path())
        }
    };
    let subject = crate::live_trace::extract_task_subject(
        text,
        ws_for_subj,
        crate::live_trace::DEFAULT_TASK_SUBJECT_COLS,
    );
    let header_note = format_foreground_header(
        &from_label,
        intent,
        subject.as_deref(),
        ctx.daemon.default_locale,
    );
    match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull {
            transcript_path,
            workspace_root,
            ..
        } => {
            let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
            let api = ctx.clients.get(to).cloned().ok_or("desktop_bot_unknown")?;
            let item = DesktopQueueItem {
                seq: 0,
                bot: to.to_owned(),
                lane_key: route.spec.lane_key.clone(),
                guild: ctx.daemon.config.guild.get(),
                channel: route.spec.channel.get(),
                channel_alias: Some("solo".to_owned()),
                msg_id,
                reference_id: None,
                sender_id: ctx.daemon.config.owner.get(),
                sender_is_bot: true,
                sender_actor: Some(from.to_owned()),
                sender_label: from_label,
                content: text.to_owned(),
                prompt: envelope,
                is_collab: false,
                deliver_to_home: false,
                chain_root,
                hop,
                effective_max_hops,
                one_way_wakeup: true,
                received_epoch: now_epoch,
                trace_channel: route.spec.channel.get(),
                trace_card_id: None,
                offline_notified: true,
                ping_owner_on_reply: false,
            };
            let delivered_now = hub.enqueue_local_notify_traced(
                item,
                api,
                transcript_path.clone(),
                workspace_root.clone(),
                Some(header_note),
            )?;
            if !is_auto_handback {
                record_sender_peer_outcome(ctx, from, to, intent, silent);
            }
            notify_sender_dispatched(ctx, from, to, intent, silent);
            emit_peer_bus_sent(
                msg_id,
                from,
                to,
                intent,
                &thread_label,
                "desktop_pull",
                delivered_now,
                hop,
            );
            Ok(json!({
                "ok": true,
                "mode": "desktop_pull",
                "from": from,
                "to": to,
                "intent": intent.as_str(),
                "thread": thread_label,
                "chain_root": chain_root,
                "hop": hop,
                "delivered_now": delivered_now,
                "msg_id": msg_id,
            }))
        }
        DaemonRuntimeSpec::Agy { .. } | DaemonRuntimeSpec::Codex { .. } => {
            if ctx.telemetry.is_draining() {
                return Err("draining");
            }
            let lane_ctx = ctx
                .lane_contexts
                .get(&route.spec.lane_key)
                .cloned()
                .ok_or("lane_context_missing")?;
            let peer_meta = super::restart_recovery::PeerBusRecoveryMeta {
                from_actor: from.to_owned(),
                to_actor: to.to_owned(),
                from_label: from_label.clone(),
                intent: intent.as_str().to_owned(),
                thread_id: thread_label.clone(),
                chain_root,
                hop,
                effective_max_hops,
                subject: subject.clone(),
                header_note: None,
            };
            spawn_headless_lane_peer_turn(ctx, lane_ctx, peer_meta, msg_id, headless_envelope, 0)?;
            if !is_auto_handback {
                record_sender_peer_outcome(ctx, from, to, intent, silent);
            }
            notify_sender_dispatched(ctx, from, to, intent, silent);
            emit_peer_bus_sent(
                msg_id,
                from,
                to,
                intent,
                &thread_label,
                "headless",
                true,
                hop,
            );
            Ok(json!({
                "ok": true,
                "mode": "headless",
                "from": from,
                "to": to,
                "intent": intent.as_str(),
                "thread": thread_label,
                "chain_root": chain_root,
                "hop": hop,
                "dispatched": true,
                "msg_id": msg_id,
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        collab::OwnerCollabCommand,
        daemon::telemetry::DaemonTelemetry,
        daemon_config::{DaemonConfig, ValidatedDaemon},
        desktop_pull::{DesktopHub, DesktopQueue},
    };
    use std::{
        collections::BTreeMap,
        fs,
        sync::{Mutex, atomic::AtomicBool},
    };

    fn make_ctx(dir: &std::path::Path) -> Arc<DesktopIpcContext> {
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "peer_bus": {
                "allow_cross_domain": [["private", "company"]],
                "max_hops": 3,
                "max_auto_turns": 6
            },
            "local_peers": [
                {
                    "actor_key": "sub-a",
                    "display_name": "子专项A",
                    "trust_domain": "private",
                    "queue_dir": dir.join("q-sub-a")
                },
                {
                    "actor_key": "sub-b",
                    "display_name": "子专项B",
                    "trust_domain": "private",
                    "queue_dir": dir.join("q-sub-b")
                },
                {
                    "actor_key": "sub-co",
                    "display_name": "公司专项",
                    "trust_domain": "company",
                    "queue_dir": dir.join("q-sub-co")
                }
            ],
            "bots": [
                {"actor_key": "lead-main", "bot": 40, "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [
                {
                    "lane_key": "lead-main-solo",
                    "channel": 100,
                    "bot_actor": "lead-main",
                    "trust_domain": "private",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead-main"),
                        "conversation": "11111111-2222-3333-4444-555555555555"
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
        let mut qs = BTreeMap::new();
        for lp in daemon.enabled_local_peers() {
            qs.insert(
                lp.actor_key.clone(),
                DesktopQueue::open(&lp.queue_dir).unwrap(),
            );
        }
        let hub = Arc::new(DesktopHub::new(qs));
        let ledger = Arc::new(Mutex::new(CollabLedger::open(&dir.join("ledger")).unwrap()));
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let clones =
            Arc::new(super::super::clone::CloneRegistry::open(&dir.join("state")).unwrap());
        let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &dir.join("state"),
        ));
        let model_catalog = Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
            &daemon,
        ));
        Arc::new(DesktopIpcContext {
            daemon,
            hub: Some(hub),
            telemetry,
            socket_path: dir.join("d.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: Some(ledger),
            clones,
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides,
            model_catalog,
            explicit_handbacks: Arc::new(ExplicitHandbackTracker::default()),
            ask_store: Arc::new(super::super::ask::AskStore::new()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        })
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-peerbus-{tag}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn local_peer_dispatch_handback_closes_chain_and_enforces_domain() {
        let dir = temp_dir("basic");
        let ctx = make_ctx(&dir);

        // Cross-domain reverse (company -> private) denied.
        let denied = handle_peer_send(
            &ctx,
            "sub-co",
            "sub-a",
            "dispatch",
            Some("th-cross"),
            "越域测试",
            false,
        );
        assert_eq!(denied["ok"], false);
        assert_eq!(denied["error"], "peer_bus_domain_denied");

        // Same-domain dispatch succeeds and lands silently in sub-a queue.
        let ok = handle_peer_send(
            &ctx,
            "sub-b",
            "sub-a",
            "dispatch",
            Some("th-1"),
            "请核对日志",
            true,
        );
        assert_eq!(ok["ok"], true);
        assert_eq!(ok["mode"], "local_peer");
        assert_eq!(ok["hop"], 1);
        let root = ok["chain_root"].as_u64().unwrap();

        let claimed = ctx
            .hub
            .as_ref()
            .unwrap()
            .wait_for_next(
                "sub-a",
                true,
                Some(std::time::Duration::from_secs(1)),
                &ctx.stopping,
            )
            .unwrap();
        assert_eq!(claimed["ok"], true);
        assert!(claimed["item"]["prompt"].as_str().unwrap().contains(
            "[PEER_BUS | from=sub-b(子专项B) | intent=dispatch | thread=th-1 | hop=1/3]"
        ));

        // Handback closes the chain and wakes sub-b.
        let hb = handle_peer_send(
            &ctx,
            "sub-a",
            "sub-b",
            "handback",
            Some("th-1"),
            "核对完成，一切正常",
            true,
        );
        assert_eq!(hb["ok"], true);
        assert_eq!(hb["intent"], "handback");

        // Further followup on the closed chain is rejected.
        let after_close = handle_peer_send(
            &ctx,
            "sub-b",
            "sub-a",
            "followup",
            Some("th-1"),
            "继续追问",
            true,
        );
        assert_eq!(after_close["ok"], false);
        assert_eq!(after_close["error"], "peer_bus_chain_closed");
        assert_eq!(after_close["chain_root"], root);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn guardrails_hop_limit_escalates_and_owner_resume_unfreezes_local_bus() {
        let dir = temp_dir("guard");
        let ctx = make_ctx(&dir);

        for expected_hop in 1..=3 {
            let resp = handle_peer_send(
                &ctx,
                "sub-a",
                "sub-b",
                if expected_hop == 1 {
                    "dispatch"
                } else {
                    "followup"
                },
                Some("th-hops"),
                &format!("step {expected_hop}"),
                true,
            );
            assert_eq!(resp["ok"], true);
            assert_eq!(resp["hop"], expected_hop);
        }

        // 4th message exceeds max_hops=3 and escalates.
        let blocked = handle_peer_send(
            &ctx,
            "sub-a",
            "sub-b",
            "followup",
            Some("th-hops"),
            "step 4",
            true,
        );
        assert_eq!(blocked["ok"], false);
        assert_eq!(blocked["error"], "peer_bus_hop_limit");
        assert_eq!(blocked["escalated"], true);
        let chain_root = blocked["chain_root"].as_u64().unwrap();

        // Owner clicks Resume (+10 turns) on LOCAL_BUS_SURFACE_ID -> unfreezes chain.
        ctx.collab_ledger
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .apply_owner_command(
                LOCAL_BUS_SURFACE_ID,
                999,
                Some(chain_root),
                OwnerCollabCommand::ResumeGrant { extra_turns: 10 },
            )
            .unwrap();

        let resumed = handle_peer_send(
            &ctx,
            "sub-a",
            "sub-b",
            "followup",
            Some("th-hops"),
            "step 4 resumed",
            true,
        );
        assert_eq!(resumed["ok"], true);
        assert_eq!(resumed["hop"], 4);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn guardrails_blocks_repeated_identical_message_on_same_chain() {
        let dir = temp_dir("repeat");
        let ctx = make_ctx(&dir);

        let first = handle_peer_send(
            &ctx,
            "sub-a",
            "sub-b",
            "dispatch",
            Some("th-rep"),
            "重复内容测试",
            true,
        );
        assert_eq!(first["ok"], true);

        let second = handle_peer_send(
            &ctx,
            "sub-a",
            "sub-b",
            "followup",
            Some("th-rep"),
            "重复内容测试",
            true,
        );
        assert_eq!(second["ok"], false);
        assert_eq!(second["error"], "peer_bus_repeated_output");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn three_tier_clone_topology_enforces_owner_sibling_link_unlink_and_archive() {
        use super::super::clone::{CloneRecord, CloneStatus};
        use super::super::engines::ActiveEngine;
        use std::collections::BTreeSet;

        let dir = temp_dir("clone-topo");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "lead-main", "bot": 40, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "batonbird", "bot": 2, "keychain_service": "s", "keychain_account": "b"},
                {"actor_key": "lead-work", "bot": 50, "keychain_service": "s", "keychain_account": "j"},
                {"actor_key": "fam", "bot": 60, "keychain_service": "s", "keychain_account": "f"}
            ],
            "routes": [
                {
                    "lane_key": "lead-main-solo",
                    "channel": 100,
                    "bot_actor": "lead-main",
                    "trust_domain": "personal",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-lead-main"), "conversation": "11111111-2222-3333-4444-555555555555"}
                },
                {
                    "lane_key": "bb-solo",
                    "channel": 200,
                    "bot_actor": "batonbird",
                    "trust_domain": "personal",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-bb"), "conversation": "22222222-2222-3333-4444-555555555555"}
                },
                {
                    "lane_key": "lead-work-solo",
                    "channel": 300,
                    "bot_actor": "lead-work",
                    "trust_domain": "company",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-lead-work"), "conversation": "33333333-2222-3333-4444-555555555555"}
                },
                {
                    "lane_key": "fam-solo",
                    "channel": 400,
                    "bot_actor": "fam",
                    "trust_domain": "family_restricted",
                    "surface": {"kind": "shared_locked", "allowed_senders": [1], "require_mention": true},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q-fam"), "conversation": "44444444-2222-3333-4444-555555555555"}
                }
            ]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let clones =
            Arc::new(super::super::clone::CloneRegistry::open(&dir.join("state")).unwrap());
        let mk = |cid: &str, owner: &str, tid: u64, dom: &str| CloneRecord {
            clone_id: cid.to_owned(),
            owner_bot: owner.to_owned(),
            parent_channel: 100,
            thread_id: tid,
            name: cid.to_owned(),
            engine: ActiveEngine::Agy,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: dom.to_owned(),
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
        clones
            .insert(mk("c-a1", "lead-main", 1001, "personal"))
            .unwrap();
        clones
            .insert(mk("c-a2", "lead-main", 1002, "personal"))
            .unwrap();
        clones
            .insert(mk("c-b1", "batonbird", 1003, "personal"))
            .unwrap();
        clones
            .insert(mk("c-j1", "lead-work", 1004, "company"))
            .unwrap();

        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &dir.join("state"),
        ));
        let model_catalog = Arc::new(super::super::model_catalog::ModelCatalogStore::from_daemon(
            &daemon,
        ));
        let ctx = Arc::new(DesktopIpcContext {
            daemon,
            hub: None,
            telemetry,
            socket_path: dir.join("d.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides,
            model_catalog,
            explicit_handbacks: Arc::new(ExplicitHandbackTracker::default()),
            ask_store: Arc::new(super::super::ask::AskStore::new()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        });

        // Tier 1: Owner <-> own Clone allowed; non-owner bot <-> Clone denied.
        assert!(authorize_peer_bus_edge(&ctx, "lead-main", "c-a1", false).is_ok());
        assert!(authorize_peer_bus_edge(&ctx, "c-a1", "lead-main", false).is_ok());
        assert_eq!(
            authorize_peer_bus_edge(&ctx, "batonbird", "c-a1", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );

        // Tier 2: Same-owner sibling Clone <-> Clone allowed.
        assert!(authorize_peer_bus_edge(&ctx, "c-a1", "c-a2", false).is_ok());

        // Tier 3: Cross-owner Clone denied by default.
        assert_eq!(
            authorize_peer_bus_edge(&ctx, "c-a1", "c-b1", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        // Same-domain link unlocks bilateral communication.
        clones.link("c-a1", "c-b1").unwrap();
        assert!(authorize_peer_bus_edge(&ctx, "c-a1", "c-b1", false).is_ok());
        assert!(authorize_peer_bus_edge(&ctx, "c-b1", "c-a1", false).is_ok());
        // Cross-domain link rejected.
        assert_eq!(
            clones.link("c-a1", "c-j1").unwrap_err(),
            "clone_link_domain_mismatch"
        );
        // Unlink revokes access.
        clones.unlink("c-a1", "c-b1").unwrap();
        assert_eq!(
            authorize_peer_bus_edge(&ctx, "c-a1", "c-b1", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        // Clone <-> same-domain non-owner 1:1 root bot linking (both arg orders).
        let ln_root = super::super::clone::handle_clone_link(&ctx, "c-a1", "batonbird");
        assert_eq!(ln_root["ok"], true);
        assert!(authorize_peer_bus_edge(&ctx, "c-a1", "batonbird", false).is_ok());
        assert!(authorize_peer_bus_edge(&ctx, "batonbird", "c-a1", false).is_ok());
        // Cross-domain root link denied.
        let ln_cross = super::super::clone::handle_clone_link(&ctx, "lead-work", "c-a1");
        assert_eq!(ln_cross["ok"], false);
        assert_eq!(ln_cross["error"], "clone_link_domain_mismatch");
        // Non-1:1 restricted shared_locked bot cannot be linked as a root peer.
        let ln_fam = super::super::clone::handle_clone_link(&ctx, "c-a1", "fam");
        assert_eq!(ln_fam["ok"], false);
        assert_eq!(ln_fam["error"], "clone_not_found");
        // Restricted clone itself is hard-rejected with clone_domain_restricted.
        clones
            .insert(mk("c-fam", "fam", 1005, "family_restricted"))
            .unwrap();
        let ln_fam_clone = super::super::clone::handle_clone_link(&ctx, "c-fam", "batonbird");
        assert_eq!(ln_fam_clone["ok"], false);
        assert_eq!(ln_fam_clone["error"], "clone_domain_restricted");
        // Unlink revokes bilateral root access.
        let ul_root = super::super::clone::handle_clone_unlink(&ctx, "batonbird", "c-a1");
        assert_eq!(ul_root["ok"], true);
        assert_eq!(ul_root["removed"], true);
        assert_eq!(
            authorize_peer_bus_edge(&ctx, "c-a1", "batonbird", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        assert_eq!(
            authorize_peer_bus_edge(&ctx, "batonbird", "c-a1", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        // Reverse arg order link works too.
        assert_eq!(
            super::super::clone::handle_clone_link(&ctx, "batonbird", "c-a1")["ok"],
            true
        );
        assert!(
            clones
                .get("c-a1")
                .unwrap()
                .linked_roots
                .contains("batonbird")
        );

        // Archive auto-revokes BOTH linked_clones and linked_roots, and revive keeps them empty.
        clones.link("c-a1", "c-b1").unwrap();
        clones.archive("c-a1").unwrap();
        assert_eq!(
            authorize_peer_bus_edge(&ctx, "c-a1", "c-b1", false).unwrap_err(),
            "peer_bus_clone_archived"
        );
        assert!(clones.get("c-a1").unwrap().linked_clones.is_empty());
        assert!(clones.get("c-a1").unwrap().linked_roots.is_empty());
        assert!(clones.get("c-b1").unwrap().linked_clones.is_empty());
        clones.revive("c-a1").unwrap();
        assert!(clones.get("c-a1").unwrap().linked_roots.is_empty());
        assert_eq!(
            authorize_peer_bus_edge(&ctx, "c-a1", "batonbird", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        // Restricted domain remains hard-denied even if linked_roots were tampered.
        assert_eq!(
            authorize_peer_bus_edge(&ctx, "c-a1", "fam", false).unwrap_err(),
            "peer_bus_domain_restricted"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clone_to_root_policy_allowlist_and_same_domain_enforce_boundaries() {
        use crate::daemon_config::CloneToRootPolicy;

        let make_ctx = |policy: CloneToRootPolicy, allow: Vec<String>| {
            let dir = std::env::temp_dir().join(format!(
                "batonbird-p2r-bus-{}-{}",
                policy.as_str(),
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            let doc = json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": dir.join("state"),
                "peer_bus": {
                    "clone_to_root_policy": policy.as_str(),
                    "allow_clone_to_roots": allow,
                },
                "bots": [
                    {"actor_key": "lead-main", "bot": 10, "keychain_service": "s", "keychain_account": "a"},
                    {"actor_key": "batonbird", "bot": 11, "keychain_service": "s", "keychain_account": "b"},
                    {"actor_key": "other-root", "bot": 12, "keychain_service": "s", "keychain_account": "c"},
                    {"actor_key": "work-root", "bot": 13, "keychain_service": "s", "keychain_account": "d"},
                    {"actor_key": "fam", "bot": 14, "keychain_service": "s", "keychain_account": "e"}
                ],
                "routes": [
                    {"lane_key": "l1", "channel": 100, "bot_actor": "lead-main", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q1"), "conversation": "11111111-1111-1111-1111-111111111111"}},
                    {"lane_key": "l2", "channel": 101, "bot_actor": "batonbird", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q2"), "conversation": "22222222-2222-2222-2222-222222222222"}},
                    {"lane_key": "l3", "channel": 102, "bot_actor": "other-root", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q3"), "conversation": "33333333-3333-3333-3333-333333333333"}},
                    {"lane_key": "l4", "channel": 103, "bot_actor": "work-root", "trust_domain": "company", "surface": {"kind": "private_solo"}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q4"), "conversation": "44444444-4444-4444-4444-444444444444"}},
                    {"lane_key": "l5", "channel": 104, "bot_actor": "fam", "trust_domain": "family_restricted", "surface": {"kind": "shared_locked", "allowed_senders": [1], "require_mention": true}, "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q5"), "conversation": "55555555-5555-5555-5555-555555555555"}}
                ]
            });
            let daemon = Arc::new(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
                )
                .unwrap(),
            );
            let clones =
                Arc::new(super::super::clone::CloneRegistry::open(&dir.join("state")).unwrap());
            let mk =
                |cid: &str, owner: &str, tid: u64, dom: &str| super::super::clone::CloneRecord {
                    clone_id: cid.to_owned(),
                    owner_bot: owner.to_owned(),
                    thread_id: tid,
                    parent_channel: 100,
                    name: cid.to_owned(),
                    engine: super::super::engines::ActiveEngine::Codex,
                    model: None,
                    planner: None,
                    effort: None,
                    fast: None,
                    transport: None,
                    status: super::super::clone::CloneStatus::Active,
                    trust_domain: dom.to_owned(),
                    pending_fork: false,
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
                    watermark: tid,
                    desktop_actor: None,
                    desktop_conversation: None,
                    desktop_transcript_path: None,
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
                .insert(mk("c-a1", "lead-main", 2001, "personal"))
                .unwrap();
            clones
                .insert(mk("c-b1", "other-root", 2002, "personal"))
                .unwrap();
            let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
            let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
                &dir.join("state"),
            ));
            let model_catalog = Arc::new(
                super::super::model_catalog::ModelCatalogStore::from_daemon(&daemon),
            );
            let ctx = Arc::new(DesktopIpcContext {
                daemon,
                hub: None,
                telemetry,
                socket_path: dir.join("d.sock"),
                clients: BTreeMap::new(),
                homes: BTreeMap::new(),
                lane_contexts: BTreeMap::new(),
                collab_ledger: None,
                clones,
                conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
                overrides,
                model_catalog,
                explicit_handbacks: Arc::new(ExplicitHandbackTracker::default()),
                ask_store: Arc::new(super::super::ask::AskStore::new()),
                session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
                lifecycle_runner: Arc::new(
                    super::super::lifecycle_hooks::LifecycleHookRunner::new(),
                ),
                wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
                image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
                federation: None,
                live: Arc::new(AtomicBool::new(true)),
                stopping: Arc::new(AtomicBool::new(false)),
            });
            (dir, ctx)
        };

        let (d_al, ctx_al) = make_ctx(CloneToRootPolicy::Allowlist, vec!["batonbird".to_owned()]);
        assert!(authorize_peer_bus_edge(&ctx_al, "c-a1", "batonbird", false).is_ok());
        assert!(authorize_peer_bus_edge(&ctx_al, "batonbird", "c-a1", false).is_ok());
        assert_eq!(
            authorize_peer_bus_edge(&ctx_al, "c-a1", "other-root", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        assert_eq!(
            authorize_peer_bus_edge(&ctx_al, "c-a1", "work-root", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        assert_eq!(
            authorize_peer_bus_edge(&ctx_al, "c-a1", "fam", false).unwrap_err(),
            "peer_bus_domain_restricted"
        );
        assert_eq!(
            authorize_peer_bus_edge(&ctx_al, "c-a1", "c-b1", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        let _ = fs::remove_dir_all(&d_al);

        let (d_sd, ctx_sd) = make_ctx(CloneToRootPolicy::SameDomain, Vec::new());
        assert!(authorize_peer_bus_edge(&ctx_sd, "c-a1", "batonbird", false).is_ok());
        assert!(authorize_peer_bus_edge(&ctx_sd, "batonbird", "c-a1", false).is_ok());
        assert!(authorize_peer_bus_edge(&ctx_sd, "c-a1", "other-root", false).is_ok());
        assert!(authorize_peer_bus_edge(&ctx_sd, "other-root", "c-a1", false).is_ok());
        assert_eq!(
            authorize_peer_bus_edge(&ctx_sd, "c-a1", "work-root", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        assert_eq!(
            authorize_peer_bus_edge(&ctx_sd, "c-a1", "fam", false).unwrap_err(),
            "peer_bus_domain_restricted"
        );
        assert_eq!(
            authorize_peer_bus_edge(&ctx_sd, "c-a1", "c-b1", false).unwrap_err(),
            "peer_bus_cross_owner_clone_denied"
        );
        let _ = fs::remove_dir_all(&d_sd);
    }

    #[test]
    fn sender_dispatched_receipt_posts_only_on_non_silent_dispatch_or_followup() {
        use crate::preview::{DiscordPreview, PreviewHttp};
        use std::io::Read;
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };

        struct CaptureSender(Arc<Mutex<Vec<(String, Value)>>>);
        impl Middleware for CaptureSender {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
                }
                let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                self.0.lock().unwrap().push((path, payload));
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"9001","channel_id":"100"}"#.to_vec()))?)
            }
        }

        let dir = temp_dir("sender-receipt");
        let base_ctx = make_ctx(&dir);
        let posts = Arc::new(Mutex::new(Vec::new()));
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(CaptureSender(Arc::clone(&posts))),
                Id::new(40).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let mut clients = BTreeMap::new();
        clients.insert("lead-main".to_owned(), api);
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&base_ctx.daemon),
            hub: base_ctx.hub.clone(),
            telemetry: Arc::clone(&base_ctx.telemetry),
            socket_path: base_ctx.socket_path.clone(),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: base_ctx.collab_ledger.clone(),
            clones: Arc::clone(&base_ctx.clones),
            conv_locks: Arc::clone(&base_ctx.conv_locks),
            overrides: Arc::clone(&base_ctx.overrides),
            model_catalog: Arc::clone(&base_ctx.model_catalog),
            explicit_handbacks: Arc::clone(&base_ctx.explicit_handbacks),
            ask_store: Arc::clone(&base_ctx.ask_store),
            session_pool: Arc::clone(&base_ctx.session_pool),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::clone(&base_ctx.live),
            stopping: Arc::clone(&base_ctx.stopping),
        });

        // Non-silent dispatch from Discord-backed `lead-main` -> silent subtext receipt posted in #100.
        let r1 = handle_peer_send(
            &ctx,
            "lead-main",
            "sub-a",
            "dispatch",
            Some("sr-1"),
            "请核查",
            false,
        );
        assert_eq!(r1["ok"], true);
        assert_eq!(posts.lock().unwrap().len(), 1);
        assert_eq!(posts.lock().unwrap()[0].0, "/api/v10/channels/100/messages");
        let expected_receipt = match ctx.daemon.default_locale {
            crate::i18n::Locale::En => "-# 📤 Dispatched to 子专项A, awaiting handback…",
            crate::i18n::Locale::ZhCn => "-# 📤 已交由 子专项A 处理，等待回传…",
        };
        assert_eq!(posts.lock().unwrap()[0].1["content"], expected_receipt);
        assert_eq!(posts.lock().unwrap()[0].1["flags"], 4096);

        // Silent dispatch & handback -> no extra receipt.
        let _ = handle_peer_send(
            &ctx,
            "lead-main",
            "sub-a",
            "followup",
            Some("sr-1"),
            "静默",
            true,
        );
        let _ = handle_peer_send(
            &ctx,
            "lead-main",
            "sub-a",
            "handback",
            Some("sr-1"),
            "回传",
            false,
        );
        assert_eq!(posts.lock().unwrap().len(), 1);

        // Local peer sender without Discord channel -> succeeds quietly.
        let r_lp = handle_peer_send(
            &ctx,
            "sub-a",
            "sub-b",
            "dispatch",
            Some("sr-2"),
            "内部",
            false,
        );
        assert_eq!(r_lp["ok"], true);
        assert_eq!(posts.lock().unwrap().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn t_prefix_closes_chain_and_independent_dispatches_do_not_exhaust_bus() {
        let dir = temp_dir("per-chain-auto");
        let ctx = make_ctx(&dir);
        assert_eq!(
            thread_to_chain_root(Some("t-1798219016886"), 999),
            1_798_219_016_886
        );

        // Dispatch without explicit thread -> returns thread "t-<chain_root>".
        let d = handle_peer_send(&ctx, "sub-a", "sub-b", "dispatch", None, "独立任务0", true);
        assert_eq!(d["ok"], true);
        let root = d["chain_root"].as_u64().unwrap();
        let thread_lbl = d["thread"].as_str().unwrap().to_owned();
        assert_eq!(thread_lbl, format!("t-{root}"));

        // Explicit handback using returned "t-<root>" closes the exact original chain & records tracker.
        let before_hb = next_local_msg_id();
        let hb = handle_peer_send(
            &ctx,
            "sub-b",
            "sub-a",
            "handback",
            Some(&thread_lbl),
            "完成任务0",
            true,
        );
        assert_eq!(hb["ok"], true);
        assert!(
            ctx.explicit_handbacks
                .sent_since("sub-b", "sub-a", before_hb)
        );
        let after_hb = next_local_msg_id();
        assert!(
            !ctx.explicit_handbacks
                .sent_since("sub-b", "sub-a", after_hb)
        );
        let status = ctx
            .collab_ledger
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .chain_status(LOCAL_BUS_SURFACE_ID, root);
        assert_eq!(status, Some(crate::collab::ChainStatus::Closed));

        // 28 independent hop=1 dispatches (even left open, zero owner reset, spaced past 60s
        // pairwise window) must NEVER exhaust a global auto_turns_since_owner counter.
        {
            let surface = local_bus_surface(&ctx, "company");
            let limits = CollabLimits {
                max_hops: 10,
                max_auto_turns: 12,
            };
            let mut ledger = ctx.collab_ledger.as_ref().unwrap().lock().unwrap();
            let t0 = now_epoch_secs() + 120;
            for i in 0..28u64 {
                let admitted = ledger
                    .admit_peer_turn(crate::collab::PeerAdmitRequest {
                        surface: &surface,
                        msg_id: 900_000 + i,
                        reply_to: None,
                        is_notify: false,
                        limits,
                        sender_actor: Some("lead-main"),
                        receiver_actor: Some("sub-a"),
                        normalized_content_hash: None,
                        now_epoch: t0 + (i as i64) * 15,
                        per_chain_auto_turns: true,
                    })
                    .unwrap()
                    .expect("independent peer_bus dispatch must not hit global auto_turn cap");
                assert_eq!(admitted.hop, 1);
                assert_eq!(admitted.auto_turn, 1);
            }
        }

        // Single chain exceeding max_hops (default 10) still escalates/blocks cleanly.
        let loop_res = handle_peer_send(
            &ctx,
            "sub-a",
            "sub-b",
            "dispatch",
            Some("hop-cap-chain"),
            "起点",
            true,
        );
        assert_eq!(loop_res["ok"], true);
        let mut hit_cap = false;
        for i in 0..12u32 {
            let r = handle_peer_send(
                &ctx,
                "sub-b",
                "sub-a",
                "followup",
                Some("hop-cap-chain"),
                &format!("续跳-{i}"),
                true,
            );
            if r["ok"] == false {
                hit_cap = true;
                assert!(matches!(
                    r["error"].as_str(),
                    Some(
                        "peer_bus_hop_limit"
                            | "peer_bus_high_frequency"
                            | "peer_bus_auto_turn_limit"
                    )
                ));
                break;
            }
        }
        assert!(hit_cap, "single chain must still enforce guardrail limits");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn headless_envelope_includes_bilingual_delivery_hint_and_desktop_omits_it() {
        let zh = format_local_bus_envelope_with_delivery(
            "src",
            "Source",
            PeerIntent::Handback,
            "t-1",
            1,
            10,
            None,
            "done",
            true,
            crate::i18n::Locale::ZhCn,
        );
        assert!(zh.contains(
            "（投递说明：本轮最终文字回复会自动发往你的 Discord 频道/线程，无需查源码或手动再调 batonbird send。）"
        ));
        assert!(zh.ends_with("\n\ndone"));

        let en = format_local_bus_envelope_with_delivery(
            "src",
            "Source",
            PeerIntent::Dispatch,
            "t-2",
            1,
            10,
            None,
            "go",
            true,
            crate::i18n::Locale::En,
        );
        assert!(en.contains(
            "(Delivery: your final text reply is automatically posted to your Discord channel/thread; do not inspect source or manually call batonbird send.)"
        ));
        assert!(en.ends_with("\n\ngo"));

        let desktop = format_local_bus_envelope(
            "src",
            "Source",
            PeerIntent::Dispatch,
            "t-3",
            1,
            10,
            None,
            "manual",
        );
        assert!(!desktop.contains("投递说明"));
        assert!(!desktop.contains("(Delivery:"));

        assert!(
            !en.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)),
            "unexpected CJK in En peer_bus envelope: {en}"
        );
        let hdr_en =
            format_foreground_header("Alpha", PeerIntent::Dispatch, None, crate::i18n::Locale::En);
        assert_eq!(hdr_en, "-# From Alpha · dispatch");
        assert_eq!(
            format_foreground_header(
                "Alpha",
                PeerIntent::Dispatch,
                None,
                crate::i18n::Locale::ZhCn
            ),
            "-# 来自 Alpha 派单"
        );
        assert_eq!(
            format_foreground_header(
                "Alpha",
                PeerIntent::Dispatch,
                Some("Sync v0.8.1"),
                crate::i18n::Locale::ZhCn
            ),
            "-# 来自 Alpha 派单 · Sync v0.8.1"
        );
        // Non-escalate intents always map to SuppressPush regardless of sender receipt `silent`.
        for intent in [
            PeerIntent::Dispatch,
            PeerIntent::Followup,
            PeerIntent::Handback,
            PeerIntent::Notify,
        ] {
            assert_eq!(
                super::super::turn::peer_reply_notify_for_intent(intent, false),
                super::super::turn::PeerReplyNotify::SuppressPush
            );
        }
        assert_eq!(
            super::super::turn::peer_reply_notify_for_intent(PeerIntent::Escalate, false),
            super::super::turn::PeerReplyNotify::AllowPush
        );
    }
}
