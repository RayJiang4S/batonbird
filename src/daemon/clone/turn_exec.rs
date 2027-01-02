use super::super::engines;
use super::super::engines::ActiveEngine;
use super::super::engines::CodexTurnSpec;
use super::super::engines::DEFAULT_CODEX_EFFORT;
use super::super::engines::DEFAULT_CODEX_MODEL;
use super::super::engines::DEFAULT_GROK_EFFORT;
use super::super::engines::DEFAULT_GROK_MODEL;
use super::super::engines::EngineTurnOutput;
use super::super::engines::GrokTurnSpec;
use super::super::overrides::RuntimeOverridesStore;
use super::super::turn::ConversationLocks;
use super::PLACEHOLDER_AGY_CONV_ID;
use super::context::build_clone_identity_prompt_with_policy;
use super::context::fallback_agy_executable;
use super::context::fallback_agy_ids;
use super::context::resolve_clone_desktop_meta;
use super::registry::CloneRecord;
use super::registry::CloneRegistry;
use super::registry::CloneStatus;
use super::registry::FlagGuard;
use crate::daemon_config::ValidatedDaemon;
use crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;
use crate::lane_runtime::AgyTurnSpec;
use crate::lane_runtime::InboundMessage;
use crate::lane_runtime::InboundOrigin;
use crate::lane_runtime::ProgressHandle;
use crate::lane_runtime::Result;
use crate::lane_runtime::attachment_only_failure_notice;
use crate::lane_runtime::build_prompt_with_media_in;
use crate::lane_runtime::download_attachments;
use crate::lane_runtime::ensure_private_dir;
use crate::lane_runtime::format_delegate_prompt_prefix;
use crate::lane_runtime::format_quote_block_with_delegates;
use crate::lane_runtime::resolve_delegate_display_label;
use crate::lane_runtime::run_agy_turn_with_session;
use crate::lane_runtime::verify_authoritative_matches;
use crate::lane_runtime::verify_explicit_bot_mention;
use crate::live_trace::now_epoch_secs;
use crate::presentation::RenderContext;
use crate::presentation::render_for_discord_delivery_with_options;
use crate::preview::DiscordPreview;
use serde_json::json;
use std::num::NonZeroU64 as Id;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Instant;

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

    pub(crate) fn cockpit_success_policy(self) -> super::super::cockpit::CockpitCompletionPolicy {
        match self {
            Self::OwnerDirect { .. }
            | Self::OwnerInteractive
            | Self::ExternalIngress { .. }
            | Self::BackgroundSilent {
                alert_owner_on_failure: true,
            } => super::super::cockpit::CockpitCompletionPolicy::InsertOrRefresh,
            Self::BackgroundHandback => {
                super::super::cockpit::CockpitCompletionPolicy::RefreshExistingOnly
            }
            Self::DelegateDirect { .. }
            | Self::BackgroundSilent {
                alert_owner_on_failure: false,
            } => super::super::cockpit::CockpitCompletionPolicy::ClearStaleOnly,
        }
    }
}

pub(super) fn cleanup_archived_clone_turn(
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
        super::super::telemetry::record_trace_delete(deleted);
        super::super::trace_observer::unregister_global_trace(card.get());
    }
    let _ = super::super::emit(json!({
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
    model_catalog: &Arc<super::super::model_catalog::ModelCatalogStore>,
    session_pool: &Arc<super::super::session_pool::EngineSessionPool>,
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
    pub(crate) peer_bus: Option<super::super::restart_recovery::PeerBusRecoveryMeta>,
    pub(crate) recovery_replay_attempt: u8,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_clone_turn_with_peer_recovery(
    daemon: &Arc<ValidatedDaemon>,
    clones: &Arc<CloneRegistry>,
    api: &Arc<DiscordPreview>,
    conv_locks: &Arc<ConversationLocks>,
    overrides: &Arc<RuntimeOverridesStore>,
    model_catalog: &Arc<super::super::model_catalog::ModelCatalogStore>,
    session_pool: &Arc<super::super::session_pool::EngineSessionPool>,
    live: &Arc<AtomicBool>,
    clone_id: &str,
    msg_id: u64,
    prompt: &str,
    header_note: Option<String>,
    notify_mode: CloneTurnNotifyMode,
    peer_bus: Option<super::super::restart_recovery::PeerBusRecoveryMeta>,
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
    model_catalog: &Arc<super::super::model_catalog::ModelCatalogStore>,
    session_pool: &Arc<super::super::session_pool::EngineSessionPool>,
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
    model_catalog: &Arc<super::super::model_catalog::ModelCatalogStore>,
    session_pool: &Arc<super::super::session_pool::EngineSessionPool>,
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
            super::super::restart_recovery::format_recovery_guardrail_prefix(daemon.default_locale)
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
            && !super::super::is_hard_stopping()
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
                            let _ = super::super::emit(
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
                            let _ = super::super::emit(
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
                        let _ = super::super::emit(
                            json!({"clone_first_step": cid_owned, "msg_id": msg_id}),
                        );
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
                            let _ = super::super::emit(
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
                    let _ = super::super::emit(
                        json!({"clone_first_step": cid_owned, "msg_id": msg_id}),
                    );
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
        && (super::super::is_hard_stopping() || super::super::STOPPING.load(Ordering::Acquire))
        && !cancel_flag.load(Ordering::Acquire);
    let saved_restart_attempt = if interrupted_by_restart && let Some(ref rctx) = restart_ctx {
        let pending = if let Some(ref m) = rctx.msg {
            super::super::restart_recovery::PendingRestartRecovery {
                version: super::super::restart_recovery::RESTART_RECOVERY_VERSION,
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
            super::super::restart_recovery::PendingRestartRecovery {
                version: super::super::restart_recovery::RESTART_RECOVERY_VERSION,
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
        let _ = super::super::restart_recovery::save_pending_restart(&state_dir, &pending);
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
            if attempt < super::super::restart_recovery::RESTART_RECOVERY_MAX_AUTO_REPLAYS {
                let _ = api.trace_collapse_v2(
                    thread_ch,
                    synth_id,
                    card,
                    crate::i18n::restart_auto_resuming_notice(daemon.default_locale),
                );
            } else {
                let rows = super::super::restart_recovery::build_manual_resume_row(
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
            let collapse_summary = super::super::turn::select_collapse_summary_with_context(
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
            if let Some(pending) = super::super::restart_recovery::load_pending_restart(&state_dir)
                && pending.msg_id <= msg_id
            {
                super::super::restart_recovery::clear_pending_restart(&state_dir);
            }
            if let Some(ref vm) = o.observed_model {
                super::super::telemetry::record_global_clone_verified_model(clone_id, vm);
            }
            o
        }
        Err(reason) => {
            if interrupted_by_restart {
                return Err("restarting");
            }
            if let Some(pending) = super::super::restart_recovery::load_pending_restart(&state_dir)
                && pending.msg_id <= msg_id
            {
                super::super::restart_recovery::clear_pending_restart(&state_dir);
            }
            let _ = super::super::emit(json!({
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
                super::super::cockpit::record_recent_completion(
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
            let _ = super::super::cockpit::clear_stale_failure_for_channel(rec.thread_id);
        }
        return Ok((trimmed.to_owned(), None));
    }
    let badge_dec = {
        let scope_key = format!("clone:{clone_id}");
        let now = crate::live_trace::now_epoch_secs();
        let ig = super::super::image_guard::global_store();
        if let Some(ref store) = ig {
            store.record_activity(&scope_key, now);
        }
        let base = super::super::model_badge::resolve_headless_executed_badge(
            active_engine,
            &requested_model_str,
            requested_planner_opt.as_deref(),
            requested_effort_opt.as_deref(),
            out.observed_model.as_deref(),
        )
        .map(|executed| {
            let baseline = super::super::model_badge::format_headless_badge_model(
                active_engine,
                &requested_model_str,
                requested_planner_opt.as_deref(),
                requested_effort_opt.as_deref(),
            );
            super::super::model_badge::evaluate_turn(
                &scope_key,
                daemon.effective_clone_model_badge(&rec.owner_bot),
                &executed,
                baseline.as_deref(),
                daemon.default_locale,
            )
        });
        let ov_now = overrides.get(clone_id);
        let notice = ig.and_then(|store| {
            super::super::image_guard::resolve_agy_transcript_for_clone(&rec, ov_now.as_ref())
                .and_then(|tp| {
                    store.evaluate_reply_footer(
                        &scope_key,
                        &tp,
                        false,
                        active_engine == ActiveEngine::Agy,
                        &daemon.hot_media().image_guard,
                        daemon.default_locale,
                        now,
                    )
                })
        });
        super::super::model_badge::BadgeDecoration::with_footer_notice(base, notice)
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
                    super::super::model_badge::apply_decoration_to_top_header_text(&full_text, dec),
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
    let sent_ids = super::super::turn::send_standalone_with_options_and_decoration(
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
        let summary = super::super::cockpit::extract_cockpit_summary(trimmed, 36).or_else(|| {
            header_note
                .as_deref()
                .and_then(|h| super::super::cockpit::extract_cockpit_summary(h, 36))
        });
        super::super::cockpit::apply_completion_policy(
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
    model_catalog: Arc<super::super::model_catalog::ModelCatalogStore>,
    echo_store: Arc<super::super::media::TranscriptEchoStore>,
    session_pool: Arc<super::super::session_pool::EngineSessionPool>,
    ask_store: Arc<super::super::ask::AskStore>,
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
                    let _ = super::super::emit(json!({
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
                let _ = super::super::emit(evt);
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
            if let Some(pending) = super::super::restart_recovery::load_pending_restart(&state_dir)
                && msg.id.get() > pending.msg_id
            {
                super::super::restart_recovery::clear_pending_restart(&state_dir);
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
                let _ = super::super::emit(json!({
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
            let wh_target = super::super::media::webhook_echo::is_owner_inbound_origin(
                &msg.origin,
                daemon.config.owner,
            )
            .then(
                || super::super::media::webhook_echo::OwnerTranscriptWebhookTarget {
                    actor_key: &rec.owner_bot,
                    owner_id: daemon.config.owner,
                    parent_channel: Id::new(rec.parent_channel).unwrap_or(msg.channel),
                    thread_id: Some(msg.channel),
                },
            );
            let voice_ui = super::super::media::NativeVoiceProgressContext::new(
                Arc::clone(&api),
                Arc::clone(&echo_store),
                msg.channel,
                media_cfg.audio.echo_transcript,
                msg.recovery_replay_attempt,
                wh_target,
                daemon.default_locale,
            );
            let (media_batch, mut voice_placeholder) =
                super::super::media::preprocess_downloaded_attachments_with_voice_ui(
                    &media_cfg,
                    &state_dir,
                    &saved,
                    Some(voice_ui),
                    || {},
                    |_| {},
                );
            super::super::media::retain::retain_batch_async(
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
                    super::super::media::format_trace_transcript_preview(t, daemon.default_locale)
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
                    super::super::restart_recovery::format_recovery_guardrail_prefix(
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
                && super::super::codex_app_server::can_attempt_owner_steer(
                    true,
                    &rec.trust_domain,
                    true,
                    rec.thread_id,
                    &ask_store,
                    Instant::now(),
                )
                && session_pool.try_steer(&cid, &prompt, daemon.default_locale)
                    == super::super::persistent_watchdog::SteerOutcome::Steered
            {
                if media_batch.any_audio_attempted {
                    super::super::media::emit_native_voice_echo_or_fail_open_if_needed(
                        &api,
                        &echo_store,
                        msg.channel,
                        msg.id,
                        media_cfg.audio.echo_transcript,
                        media_batch.primary_audio.as_ref(),
                        media_batch.primary_audio_error.as_deref(),
                        true,
                        daemon.default_locale,
                        wh_target,
                        voice_placeholder.take(),
                    );
                } else if let Some(ph) = voice_placeholder.take() {
                    super::super::media::placeholder::cleanup_placeholder(ph);
                }
                clones.update_watermark(&cid, msg.id.get());
                if let Some(tid) = Id::new(rec.thread_id) {
                    let _ = api.add_reaction(
                        tid,
                        msg.id,
                        super::super::persistent_watchdog::STEER_ACK_EMOJI,
                    );
                }
                let _ = super::super::emit(json!({"clone_steered": cid, "msg_id": msg.id}));
                return;
            }
            if media_batch.any_audio_attempted && msg.recovery_replay_attempt == 0 {
                super::super::media::emit_native_voice_echo_or_fail_open_if_needed(
                    &api,
                    &echo_store,
                    msg.channel,
                    msg.id,
                    media_cfg.audio.echo_transcript,
                    media_batch.primary_audio.as_ref(),
                    media_batch.primary_audio_error.as_deref(),
                    false,
                    daemon.default_locale,
                    wh_target,
                    voice_placeholder.take(),
                );
            } else if let Some(ph) = voice_placeholder.take() {
                super::super::media::placeholder::cleanup_placeholder(ph);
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
    echo_store: Arc<super::super::media::TranscriptEchoStore>,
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
                    let _ = super::super::emit(json!({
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
                let _ = super::super::emit(evt);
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
                let _ = super::super::emit(json!({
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
            let wh_target = super::super::media::webhook_echo::is_owner_inbound_origin(
                &msg.origin,
                daemon.config.owner,
            )
            .then(
                || super::super::media::webhook_echo::OwnerTranscriptWebhookTarget {
                    actor_key: &rec.owner_bot,
                    owner_id: daemon.config.owner,
                    parent_channel: Id::new(rec.parent_channel).unwrap_or(msg.channel),
                    thread_id: Some(msg.channel),
                },
            );
            let voice_ui = super::super::media::NativeVoiceProgressContext::new(
                Arc::clone(&api),
                Arc::clone(&echo_store),
                msg.channel,
                media_cfg.audio.echo_transcript,
                msg.recovery_replay_attempt,
                wh_target,
                daemon.default_locale,
            );
            let (media_batch, voice_placeholder) =
                super::super::media::preprocess_downloaded_attachments_with_voice_ui(
                    &media_cfg,
                    &state_dir,
                    &saved,
                    Some(voice_ui),
                    || {},
                    |_| {},
                );
            if media_batch.any_audio_attempted && msg.recovery_replay_attempt == 0 {
                super::super::media::emit_native_voice_echo_or_fail_open_if_needed(
                    &api,
                    &echo_store,
                    msg.channel,
                    msg.id,
                    media_cfg.audio.echo_transcript,
                    media_batch.primary_audio.as_ref(),
                    media_batch.primary_audio_error.as_deref(),
                    false,
                    daemon.default_locale,
                    wh_target,
                    voice_placeholder,
                );
            } else if let Some(ph) = voice_placeholder {
                super::super::media::placeholder::cleanup_placeholder(ph);
            }
            super::super::media::retain::retain_batch_async(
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
                    super::super::media::format_trace_transcript_header_note(
                        t,
                        daemon.default_locale,
                    )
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
