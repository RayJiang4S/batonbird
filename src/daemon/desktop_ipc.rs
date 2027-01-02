//! Unix-socket IPC handlers for `desktop_pull` bots and `status` snapshots.
use super::telemetry::DaemonTelemetry;
use crate::{
    collab::{CollabLedger, OutboundDirective},
    daemon_config::{CompiledRoute, DaemonRuntimeSpec, RouteSurfaceSpec, ValidatedDaemon},
    desktop_pull::{DesktopHub, DesktopIpcRequest, DesktopQueueItem},
    discord::{ReservedFollowup, ReservedHomeSegment, ReservedReply},
    discord_projection::{
        FLAG_SUPPRESS_EMBEDS, FLAG_SUPPRESS_NOTIFICATIONS, SplitReplyError, post_collab_with_flags,
        post_followup_with_flags, post_reply_with_mentions, post_with_options, split_reply_typed,
        split_reply_typed_with_first_limit,
    },
    lane_runtime::{
        MAX_USER_MENTIONS, Result, append_user_subtext_mentions,
        append_user_subtext_to_first_segment, dedup_mention_users, discord_jump_url,
        ensure_mention_prefix, extract_deterministic_summary, format_bridge_receipt,
        format_home_collab_header, leading_terminal_prefix, parse_collab_handoff,
        strip_peer_bot_mentions, users_subtext_mention, wire_text,
    },
    presentation::{
        CodeAttachment, RenderContext, RenderEngine, render_for_discord_delivery_with_options,
        suppress_embeds_for_text,
    },
    preview::DiscordPreview,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    num::NonZeroU64 as Id,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64},
    },
    time::Duration,
};

pub(crate) struct DesktopIpcContext {
    pub(crate) daemon: Arc<ValidatedDaemon>,
    pub(crate) hub: Option<Arc<DesktopHub>>,
    pub(crate) telemetry: Arc<DaemonTelemetry>,
    pub(crate) socket_path: PathBuf,
    pub(crate) clients: BTreeMap<String, Arc<DiscordPreview>>,
    pub(crate) homes: BTreeMap<String, (Id, PathBuf, Arc<AtomicU64>)>,
    pub(crate) lane_contexts: BTreeMap<String, Arc<super::turn::LaneContext>>,
    pub(crate) collab_ledger: Option<Arc<Mutex<CollabLedger>>>,
    pub(crate) clones: Arc<super::clone::CloneRegistry>,
    pub(crate) conv_locks: Arc<super::turn::ConversationLocks>,
    pub(crate) overrides: Arc<super::overrides::RuntimeOverridesStore>,
    pub(crate) model_catalog: Arc<super::model_catalog::ModelCatalogStore>,
    pub(crate) explicit_handbacks: Arc<super::peer_bus::ExplicitHandbackTracker>,
    pub(crate) ask_store: Arc<super::ask::AskStore>,
    pub(crate) session_pool: Arc<super::session_pool::EngineSessionPool>,
    pub(crate) lifecycle_runner: Arc<super::lifecycle_hooks::LifecycleHookRunner>,
    pub(crate) wakes: Arc<super::wake::WakeStore>,
    pub(crate) image_guard: Arc<super::image_guard::ImageGuardStore>,
    pub(crate) federation: Option<Arc<super::federation::FederationManager>>,
    pub(crate) live: Arc<AtomicBool>,
    pub(crate) stopping: Arc<AtomicBool>,
}

impl DesktopIpcContext {
    pub(crate) fn merged_channel_names_snapshot(&self) -> BTreeMap<u64, String> {
        let mut names = self.daemon.ingress_channel_names_snapshot();
        if let Some(fed) = self.federation.as_deref() {
            names.extend(fed.local_channel_names_snapshot());
        }
        names
    }
}

pub(crate) fn resolve_desktop_target_route<'a>(
    daemon: &'a ValidatedDaemon,
    bot: &str,
    channel_arg: Option<&str>,
    in_flight: Option<&DesktopQueueItem>,
) -> Result<&'a CompiledRoute> {
    if let Some(raw) = channel_arg.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(ch_num) = raw.parse::<u64>() {
            return daemon
                .routes
                .iter()
                .find(|r| {
                    r.spec.mode.is_live()
                        && r.bot.actor_key == bot
                        && r.spec.channel.get() == ch_num
                })
                .ok_or("desktop_route_not_found");
        }
        let target_alias = raw.to_ascii_lowercase();
        if target_alias == "shared" {
            let mut matches = daemon.routes.iter().filter(|r| {
                r.spec.mode.is_live()
                    && r.bot.actor_key == bot
                    && matches!(r.spec.surface, RouteSurfaceSpec::SharedLocked { .. })
            });
            let first = matches.next().ok_or("desktop_route_not_found")?;
            if matches.next().is_some() {
                return Err("ambiguous_channel");
            }
            return Ok(first);
        }
        return daemon
            .routes
            .iter()
            .find(|r| {
                r.spec.mode.is_live()
                    && r.bot.actor_key == bot
                    && match (&target_alias[..], &r.spec.surface) {
                        ("solo" | "home", RouteSurfaceSpec::PrivateSolo) => true,
                        ("collab" | "bridge", RouteSurfaceSpec::PrivateCollab { .. }) => true,
                        (k, _) => r.spec.lane_key.eq_ignore_ascii_case(k),
                    }
            })
            .ok_or("desktop_route_not_found");
    }
    if let Some(item) = in_flight {
        return daemon
            .routes
            .iter()
            .find(|r| r.spec.mode.is_live() && r.spec.lane_key == item.lane_key)
            .ok_or("desktop_route_not_found");
    }
    if let Some(solo) = daemon.routes.iter().find(|r| {
        r.spec.mode.is_live()
            && r.bot.actor_key == bot
            && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
    }) {
        return Ok(solo);
    }
    let mut live_for_bot = daemon
        .routes
        .iter()
        .filter(|r| r.spec.mode.is_live() && r.bot.actor_key == bot);
    let first = live_for_bot.next().ok_or("desktop_route_not_found")?;
    if live_for_bot.next().is_some() {
        return Err("ambiguous_channel");
    }
    Ok(first)
}

fn clear_soft_stale_for_desktop_actor(ctx: &DesktopIpcContext, actor: &str) {
    for route in &ctx.daemon.routes {
        if route.spec.mode.is_live() && route.bot.actor_key == actor {
            super::cockpit::clear_stale_failure_for_channel(route.spec.channel.get());
        }
    }
    for rec in ctx.clones.find_active_by_desktop_actor(actor) {
        super::cockpit::clear_stale_failure_for_channel(rec.thread_id);
    }
}

fn handle_cockpit_seen(ctx: &DesktopIpcContext, target: Option<&str>, all: bool) -> Value {
    if all {
        let cleared = super::cockpit::clear_recent_completions();
        return json!({
            "ok": true,
            "all": true,
            "cleared": cleared,
        });
    }
    let Some(raw) = target.map(str::trim).filter(|s| !s.is_empty()) else {
        return json!({"ok": false, "error": "bad_arg"});
    };
    let channel_id = raw
        .parse::<u64>()
        .ok()
        .filter(|&n| n > 0)
        .or_else(|| ctx.clones.get(raw).map(|r| r.thread_id))
        .or_else(|| ctx.daemon.actor_solo_channel(raw).map(Id::get));
    let Some(ch) = channel_id else {
        return json!({"ok": false, "error": "cockpit_target_not_found"});
    };
    let cleared = super::cockpit::mark_channel_seen(ch);
    json!({
        "ok": true,
        "all": false,
        "target": raw,
        "channel_id": ch,
        "cleared": cleared,
    })
}

pub(crate) fn handle_desktop_ipc(ctx: &Arc<DesktopIpcContext>, req: DesktopIpcRequest) -> Value {
    match req {
        DesktopIpcRequest::Drain {
            timeout_secs,
            wait_idle_secs,
            cancel,
            headless_only,
        } => handle_drain(ctx, timeout_secs, wait_idle_secs, cancel, headless_only),
        DesktopIpcRequest::Reload => handle_reload(ctx),
        DesktopIpcRequest::IngressTestHeader { header, token_id } => {
            handle_ingress_test_header(ctx, &header, token_id.as_deref())
        }
        DesktopIpcRequest::Shutdown { grace_secs } => handle_shutdown(ctx, grace_secs),
        DesktopIpcRequest::DeliverySet { target, delivery } => {
            handle_delivery_set(ctx, &target, &delivery)
        }
        DesktopIpcRequest::CockpitSeen { target, all } => {
            handle_cockpit_seen(ctx, target.as_deref(), all)
        }
        DesktopIpcRequest::FederationStatus => match ctx.federation.as_ref() {
            Some(fed) => fed.status_snapshot(),
            None => json!({
                "ok": true,
                "enabled": false,
                "nodes": [],
            }),
        },
        DesktopIpcRequest::Status => {
            let in_flight_clones = ctx.clones.in_flight_ids();
            let mut snap = ctx.telemetry.snapshot_with_clones(
                &ctx.daemon,
                ctx.hub.as_deref(),
                &in_flight_clones,
                &ctx.socket_path,
            );
            let open_peer_chains: Vec<crate::collab::OpenChainSummary> = ctx
                .collab_ledger
                .as_ref()
                .and_then(|m| m.lock().ok())
                .map(|ledger| {
                    let archived_ids: std::collections::BTreeSet<String> = ctx
                        .clones
                        .list(None, true)
                        .into_iter()
                        .filter(|c| c.status == super::clone::CloneStatus::Archived)
                        .flat_map(|c| {
                            let mut ids = vec![c.clone_id];
                            if let Some(actor) = c.desktop_actor {
                                ids.push(actor);
                            }
                            ids
                        })
                        .collect();
                    ledger
                        .open_chains(
                            super::peer_bus::LOCAL_BUS_SURFACE_ID,
                            crate::live_trace::now_epoch_secs(),
                            24 * 3600,
                        )
                        .into_iter()
                        .filter(|ch| {
                            let from_arch =
                                ch.from.as_deref().is_some_and(|a| archived_ids.contains(a));
                            let to_arch =
                                ch.to.as_deref().is_some_and(|a| archived_ids.contains(a));
                            !from_arch && !to_arch
                        })
                        .collect()
                })
                .unwrap_or_default();
            if let Some(obj) = snap.as_object_mut() {
                obj.insert("version".to_owned(), json!(env!("CARGO_PKG_VERSION")));
                obj.insert("open_peer_chains".to_owned(), json!(open_peer_chains));
                obj.insert(
                    "in_flight_details".to_owned(),
                    json!(collect_in_flight_details(ctx)),
                );
                if let Some(fed) = ctx.federation.as_ref() {
                    obj.insert("federation".to_owned(), fed.listener_status_json());
                }
                if let Some(hub) = ctx.hub.as_ref() {
                    obj.insert("sidecar".to_owned(), hub.sidecar_status_json());
                }
            }
            snap
        }
        DesktopIpcRequest::SessionRotate {
            target,
            engine,
            model,
            title,
            handoff,
            archive_old,
        } => handle_session_rotate(
            ctx,
            &target,
            engine.as_deref(),
            model.as_deref(),
            title.as_deref(),
            handoff.as_deref(),
            archive_old,
        ),
        DesktopIpcRequest::DesktopGuard {
            conversation_id,
            has_pending_async,
        } => handle_desktop_guard(ctx, &conversation_id, has_pending_async),
        DesktopIpcRequest::SidecarPoll {
            timeout_secs,
            version,
        } => {
            let Some(hub) = ctx.hub.as_ref() else {
                return json!({"ok": false, "error": "desktop_hub_missing"});
            };
            let dur = Duration::from_secs(timeout_secs.unwrap_or(20).clamp(1, 60));
            hub.sidecar_poll_with_resolver(
                || collect_sidecar_watch_targets(ctx),
                ctx.daemon.default_locale,
                dur,
                version.as_deref(),
                &ctx.stopping,
            )
        }
        DesktopIpcRequest::SidecarAck {
            actor,
            msg_id,
            ok,
            error,
        } => {
            let Some(hub) = ctx.hub.as_ref() else {
                return json!({"ok": false, "error": "desktop_hub_missing"});
            };
            hub.sidecar_ack(&actor, msg_id, ok, error.as_deref())
        }
        DesktopIpcRequest::SidecarStateReport { states } => {
            let Some(hub) = ctx.hub.as_ref() else {
                return json!({"ok": false, "error": "desktop_hub_missing"});
            };
            let (resp, settled_actors) = hub.sidecar_report_states_with_settled(states);
            for actor in settled_actors {
                clear_soft_stale_for_desktop_actor(ctx, &actor);
            }
            resp
        }
        DesktopIpcRequest::SidecarCommandResult {
            cmd_id,
            ok,
            error,
            payload,
        } => {
            let Some(hub) = ctx.hub.as_ref() else {
                return json!({"ok": false, "error": "desktop_hub_missing"});
            };
            hub.complete_sidecar_command(cmd_id, ok, error, payload)
        }
        DesktopIpcRequest::SidecarMetadata { target } => handle_sidecar_metadata(ctx, &target),
        DesktopIpcRequest::Wait {
            bot,
            replace,
            timeout_secs,
        } => {
            let Some(hub) = ctx.hub.as_ref() else {
                return json!({"ok": false, "error": "desktop_hub_missing"});
            };
            if hub.is_push_actor(&bot) && hub.is_sidecar_healthy() {
                return json!({
                    "ok": true,
                    "mode": "desktop_push",
                    "note": "Actor uses desktop_push via Sidecar; no batonbird wait process needed."
                });
            }
            match hub.wait_for_next(
                &bot,
                replace,
                timeout_secs.map(Duration::from_secs),
                &ctx.stopping,
            ) {
                Ok(resp) => {
                    if resp["ok"] == true
                        && let Some(item) = resp.get("item").filter(|v| v.is_object())
                    {
                        let _ = super::emit(json!({
                            "desktop_claimed": item["msg_id"],
                            "bot": bot,
                            "from": item["sender_actor"],
                            "one_way_wakeup": item["one_way_wakeup"],
                        }));
                    }
                    resp
                }
                Err(e) => json!({"ok": false, "error": e}),
            }
        }
        DesktopIpcRequest::Progress { bot, for_msg, text } => {
            let Some(hub) = ctx.hub.as_ref() else {
                return json!({"ok": false, "error": "desktop_hub_missing"});
            };
            hub.push_progress(&bot, for_msg, &text)
                .map(|target| json!({"ok": true, "target": target}))
                .unwrap_or_else(|e| json!({"ok": false, "error": e}))
        }
        DesktopIpcRequest::Notify {
            bot,
            from,
            text,
            silent,
        } => handle_local_notify(ctx, &bot, from.as_deref(), &text, silent)
            .unwrap_or_else(|e| json!({"ok": false, "error": e})),
        DesktopIpcRequest::WakeAdd {
            from,
            to,
            at,
            in_secs,
            intent,
            title,
            body,
        } => super::wake::handle_wake_add(
            ctx,
            &from,
            to.as_deref(),
            at.as_deref(),
            in_secs,
            intent.as_deref(),
            title.as_deref(),
            &body,
        ),
        DesktopIpcRequest::WakeList { actor, all } => {
            super::wake::handle_wake_list(ctx, actor.as_deref(), all)
        }
        DesktopIpcRequest::WakeCancel { id } => super::wake::handle_wake_cancel(ctx, &id),
        DesktopIpcRequest::PeerSend {
            from,
            to,
            intent,
            thread,
            text,
            silent,
        } => super::peer_bus::handle_peer_send(
            ctx,
            &from,
            &to,
            &intent,
            thread.as_deref(),
            &text,
            silent,
        ),
        DesktopIpcRequest::CloneSpawn {
            owner,
            name,
            engine,
            model,
            effort,
            auto_archive_mins,
            transport,
            desktop,
            project_id,
            mirror_desktop_turns,
            mirror_scope,
            brief,
        } => super::clone::handle_clone_spawn(
            ctx,
            &owner,
            &name,
            &engine,
            model.as_deref(),
            effort.as_deref(),
            auto_archive_mins,
            transport.as_deref(),
            desktop,
            project_id.as_deref(),
            mirror_desktop_turns,
            mirror_scope.as_deref(),
            &brief,
        ),
        DesktopIpcRequest::CloneList { owner, all } => {
            super::clone::handle_clone_list(ctx, owner.as_deref(), all)
        }
        DesktopIpcRequest::CloneLink { clone_a, clone_b } => {
            super::clone::handle_clone_link(ctx, &clone_a, &clone_b)
        }
        DesktopIpcRequest::CloneUnlink { clone_a, clone_b } => {
            super::clone::handle_clone_unlink(ctx, &clone_a, &clone_b)
        }
        DesktopIpcRequest::CloneArchive { clone_id, summary } => {
            super::clone::handle_clone_archive(ctx, &clone_id, summary.as_deref())
        }
        DesktopIpcRequest::CloneRevive { clone_id } => {
            super::clone::handle_clone_revive(ctx, &clone_id)
        }
        DesktopIpcRequest::CloneAdopt {
            owner,
            name,
            thread_id,
            cwd,
            trust_domain,
            slug,
            engine,
            session_id,
            model,
            effort,
            fork,
            desktop_actor,
            desktop_conversation,
            desktop_transcript_path,
            auto_archive_mins,
            transport,
            mirror_desktop_turns,
            mirror_scope,
            desktop_delivery,
        } => super::clone::handle_clone_adopt(
            ctx,
            &owner,
            &name,
            thread_id,
            cwd.as_deref(),
            trust_domain.as_deref(),
            slug.as_deref(),
            engine.as_deref(),
            session_id.as_deref(),
            model.as_deref(),
            effort.as_deref(),
            fork,
            desktop_actor.as_deref(),
            desktop_conversation.as_deref(),
            desktop_transcript_path.as_deref(),
            auto_archive_mins,
            transport.as_deref(),
            mirror_desktop_turns,
            mirror_scope.as_deref(),
            desktop_delivery.as_deref(),
        ),
        DesktopIpcRequest::CloneDesktopDelivery { clone_id, delivery } => {
            super::clone::handle_clone_desktop_delivery(ctx, &clone_id, &delivery)
        }
        DesktopIpcRequest::CloneMirror {
            clone_id,
            enabled,
            scope,
        } => super::clone::handle_clone_mirror(ctx, &clone_id, enabled, scope.as_deref()),
        DesktopIpcRequest::CloneTransport {
            clone_id,
            transport,
        } => super::clone::handle_clone_transport(ctx, &clone_id, &transport),
        DesktopIpcRequest::CloneSwitch {
            clone_id,
            engine,
            model,
            effort,
            handoff,
            handoff_summary,
        } => super::clone::handle_clone_switch_ex(
            ctx,
            &clone_id,
            &engine,
            model.as_deref(),
            effort.as_deref(),
            handoff.as_deref(),
            handoff_summary,
        ),
        DesktopIpcRequest::HandoffExport {
            target,
            engine,
            search,
            last,
        } => handle_handoff_export(ctx, &target, engine.as_deref(), search.as_deref(), last),
        DesktopIpcRequest::IrSearch {
            target,
            query,
            kind,
            limit,
        } => handle_ir_search(ctx, &target, &query, kind.as_deref(), limit),
        DesktopIpcRequest::IrShow {
            target,
            last,
            from_seq,
            to_seq,
            include_tools,
        } => handle_ir_show(ctx, &target, last, from_seq, to_seq, include_tools),
        DesktopIpcRequest::IrInspect { target, refresh } => {
            handle_ir_inspect(ctx, &target, refresh)
        }
        DesktopIpcRequest::TeleportPlan {
            clone_id,
            target_node,
            target_owner,
            target_engine,
            target_cwd,
            skip_engine_check,
        } => super::teleport::handle_teleport_plan(
            ctx,
            &clone_id,
            &target_node,
            target_owner.as_deref(),
            target_engine.as_deref(),
            target_cwd.as_deref(),
            !skip_engine_check,
        ),
        DesktopIpcRequest::TeleportRun {
            clone_id,
            target_node,
            target_owner,
            target_engine,
            target_cwd,
            target_thread_id,
            stage_only,
            allow_degraded,
            soak_hours,
            skip_engine_check,
        } => super::teleport::handle_teleport_run(
            ctx,
            &clone_id,
            &target_node,
            target_owner.as_deref(),
            target_engine.as_deref(),
            target_cwd.as_deref(),
            target_thread_id,
            stage_only,
            allow_degraded,
            soak_hours.unwrap_or(super::teleport::DEFAULT_SOAK_HOURS),
            !skip_engine_check,
        ),
        DesktopIpcRequest::TeleportVerify {
            teleport_id,
            skip_engine_check,
        } => super::teleport::handle_teleport_verify(ctx, &teleport_id, !skip_engine_check),
        DesktopIpcRequest::TeleportCutover {
            teleport_id,
            soak_hours,
        } => super::teleport::handle_teleport_cutover(
            ctx,
            &teleport_id,
            soak_hours.unwrap_or(super::teleport::DEFAULT_SOAK_HOURS),
        ),
        DesktopIpcRequest::TeleportRollback { teleport_id } => {
            super::teleport::handle_teleport_rollback(ctx, &teleport_id)
        }
        DesktopIpcRequest::TeleportCommit { teleport_id } => {
            super::teleport::handle_teleport_commit(ctx, &teleport_id)
        }
        DesktopIpcRequest::TeleportExport {
            clone_id,
            output,
            passphrase_env,
            passphrase,
            target_engine,
            allow_degraded,
        } => super::teleport::handle_teleport_export(
            ctx,
            &clone_id,
            &output,
            passphrase_env.as_deref(),
            passphrase.as_deref(),
            target_engine.as_deref(),
            allow_degraded,
        ),
        DesktopIpcRequest::TeleportImport {
            input,
            owner,
            attach_clone_id,
            passphrase_env,
            passphrase,
            target_cwd,
            target_engine,
            target_thread_id,
            activate,
            skip_engine_check,
        } => super::teleport::handle_teleport_import(
            ctx,
            &input,
            owner.as_deref(),
            attach_clone_id.as_deref(),
            passphrase_env.as_deref(),
            passphrase.as_deref(),
            target_cwd.as_deref(),
            target_engine.as_deref(),
            target_thread_id,
            activate,
            !skip_engine_check,
        ),
        DesktopIpcRequest::TeleportBackfill {
            clone_id,
            target_node,
            target_clone_id,
            allow_degraded,
        } => super::teleport::handle_teleport_backfill(
            ctx,
            &clone_id,
            &target_node,
            &target_clone_id,
            allow_degraded,
        ),
        DesktopIpcRequest::TeleportStatus { teleport_id } => {
            super::teleport::handle_teleport_status(ctx, teleport_id.as_deref())
        }
        DesktopIpcRequest::Members {
            actor,
            channel,
            include_bots,
            refresh,
        } => handle_members(ctx, &actor, channel.as_deref(), include_bots, refresh),
        DesktopIpcRequest::CloneRename { clone_id, name } => {
            super::clone::handle_clone_rename(ctx, &clone_id, &name)
        }
        DesktopIpcRequest::Ask {
            actor,
            title,
            body,
            channel,
            options,
            confirm,
            danger,
            timeout_secs,
        } => super::ask::handle_ask(
            ctx,
            &actor,
            &title,
            body.as_deref(),
            channel.as_deref(),
            &options,
            confirm,
            danger,
            timeout_secs,
        ),
        DesktopIpcRequest::Send {
            bot,
            channel,
            reply_to,
            text,
            react,
            mention_bot,
            mention_users,
            mention_owner,
            badge_only,
            silent,
            plain,
            is_reply,
        } => {
            let Some(hub) = ctx.hub.as_ref() else {
                return json!({"ok": false, "error": "desktop_hub_missing"});
            };
            handle_desktop_send_with_mentions(
                ctx,
                hub,
                &bot,
                channel.as_deref(),
                reply_to,
                text.as_deref(),
                react.as_deref(),
                mention_bot,
                &mention_users,
                mention_owner,
                badge_only,
                silent,
                plain,
                is_reply,
            )
            .unwrap_or_else(|e| json!({"ok": false, "error": e}))
        }
    }
}

const MAX_MEMBERS_LOOKUP: usize = 32;
const MEMBER_LOOKUP_CONCURRENCY: usize = 4;

#[derive(Clone)]
struct MemberCandidate {
    uid: u64,
    is_owner: bool,
    is_delegate: bool,
    is_allowed_sender: bool,
    is_bot: bool,
    actor_key: Option<String>,
}

fn push_member_candidate(list: &mut Vec<MemberCandidate>, cand: MemberCandidate) {
    if cand.uid == 0 {
        return;
    }
    if let Some(existing) = list.iter_mut().find(|c| c.uid == cand.uid) {
        existing.is_owner |= cand.is_owner;
        existing.is_delegate |= cand.is_delegate;
        existing.is_allowed_sender |= cand.is_allowed_sender;
        existing.is_bot |= cand.is_bot;
        if existing.actor_key.is_none() {
            existing.actor_key = cand.actor_key;
        }
    } else {
        list.push(cand);
    }
}

fn resolve_members_target<'a>(
    ctx: &'a DesktopIpcContext,
    actor: &str,
    channel_arg: Option<&str>,
) -> Result<(
    &'a Arc<DiscordPreview>,
    CompiledRoute,
    Option<super::clone::CloneRecord>,
    &'static str,
)> {
    let trimmed_ch = channel_arg.map(str::trim).filter(|s| !s.is_empty());
    // 1. Active clone ID directly.
    if let Some(rec) = ctx.clones.get(actor)
        && rec.status == super::clone::CloneStatus::Active
    {
        if let Some(ch_raw) = trimmed_ch {
            let matches_clone = ch_raw
                .parse::<u64>()
                .map(|n| n == rec.thread_id)
                .unwrap_or_else(|_| ch_raw.eq_ignore_ascii_case(&rec.clone_id));
            if !matches_clone {
                return Err("route_not_found");
            }
        }
        let api = ctx
            .clients
            .get(&rec.owner_bot)
            .ok_or("desktop_bot_unknown")?;
        let synth =
            super::clone::synthesize_compiled_route(&ctx.daemon, &rec).ok_or("route_not_found")?;
        return Ok((api, synth, Some(rec), "clone_thread"));
    }
    // 2. Desktop clone actor.
    if let Some((rec, owner_api, synth, _)) =
        resolve_desktop_clone_target(ctx, actor, trimmed_ch, None)
    {
        return Ok((owner_api, synth, Some(rec), "clone_thread"));
    }
    // 3. Configured bot actor (optionally targeting one of its active clones or routes).
    let api = ctx.clients.get(actor).ok_or("actor_not_found")?;
    if let Some(ch_raw) = trimmed_ch {
        let matched_clone = ctx.clones.list(Some(actor), false).into_iter().find(|c| {
            ch_raw
                .parse::<u64>()
                .map(|n| n == c.thread_id)
                .unwrap_or_else(|_| ch_raw.eq_ignore_ascii_case(&c.clone_id))
        });
        if let Some(rec) = matched_clone {
            let synth = super::clone::synthesize_compiled_route(&ctx.daemon, &rec)
                .ok_or("route_not_found")?;
            return Ok((api, synth, Some(rec), "clone_thread"));
        }
    }
    let route =
        resolve_desktop_target_route(&ctx.daemon, actor, trimmed_ch, None).map_err(|e| {
            if e == "ambiguous_channel" {
                e
            } else {
                "route_not_found"
            }
        })?;
    let surface_label = match route.spec.surface {
        RouteSurfaceSpec::PrivateSolo => "private_solo",
        RouteSurfaceSpec::SharedLocked { .. } => "shared_locked",
        RouteSurfaceSpec::PrivateCollab { .. } => "private_collab",
    };
    Ok((api, route.clone(), None, surface_label))
}

/// Read-only scoped member lookup (`batonbird members`, Scheme 1A).
/// Resolves route-authorized members via targeted `GET /guilds/{guild}/members/{uid}`
/// REST calls without requiring privileged `GUILD_MEMBERS` intent.
fn handle_members(
    ctx: &DesktopIpcContext,
    actor: &str,
    channel_arg: Option<&str>,
    include_bots: bool,
    refresh: bool,
) -> Value {
    let actor = actor.trim();
    if actor.is_empty() {
        return json!({"ok": false, "error": "missing_actor"});
    }
    let (api, route, clone_rec, surface_label) =
        match resolve_members_target(ctx, actor, channel_arg) {
            Ok(v) => v,
            Err(e) => return json!({"ok": false, "error": e}),
        };
    let owner_uid = ctx.daemon.config.owner.get();
    let guild_id = ctx.daemon.config.guild.get();
    let self_bot_uid = route.bot.bot.get();
    let mut candidates: Vec<MemberCandidate> = Vec::new();
    match &clone_rec {
        Some(rec) => {
            push_member_candidate(
                &mut candidates,
                MemberCandidate {
                    uid: owner_uid,
                    is_owner: true,
                    is_delegate: false,
                    is_allowed_sender: true,
                    is_bot: false,
                    actor_key: None,
                },
            );
            if let Some(owner_solo) = ctx.daemon.routes.iter().find(|r| {
                r.spec.mode.is_live()
                    && r.bot.actor_key == rec.owner_bot
                    && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
            }) {
                for did in ctx.daemon.delegates_for_route(owner_solo) {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: did,
                            is_owner: false,
                            is_delegate: true,
                            is_allowed_sender: true,
                            is_bot: false,
                            actor_key: None,
                        },
                    );
                }
            }
            if include_bots {
                push_member_candidate(
                    &mut candidates,
                    MemberCandidate {
                        uid: self_bot_uid,
                        is_owner: false,
                        is_delegate: false,
                        is_allowed_sender: false,
                        is_bot: true,
                        actor_key: Some(rec.owner_bot.clone()),
                    },
                );
            }
        }
        None => match &route.spec.surface {
            RouteSurfaceSpec::PrivateSolo => {
                push_member_candidate(
                    &mut candidates,
                    MemberCandidate {
                        uid: owner_uid,
                        is_owner: true,
                        is_delegate: false,
                        is_allowed_sender: true,
                        is_bot: false,
                        actor_key: None,
                    },
                );
                for did in ctx.daemon.delegates_for_route(&route) {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: did,
                            is_owner: false,
                            is_delegate: true,
                            is_allowed_sender: true,
                            is_bot: false,
                            actor_key: None,
                        },
                    );
                }
                if include_bots {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: self_bot_uid,
                            is_owner: false,
                            is_delegate: false,
                            is_allowed_sender: false,
                            is_bot: true,
                            actor_key: Some(route.bot.actor_key.clone()),
                        },
                    );
                }
            }
            RouteSurfaceSpec::SharedLocked {
                allowed_senders, ..
            } => {
                for sid in allowed_senders {
                    let uid = sid.get();
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid,
                            is_owner: uid == owner_uid,
                            is_delegate: false,
                            is_allowed_sender: true,
                            is_bot: false,
                            actor_key: None,
                        },
                    );
                }
                if !candidates.iter().any(|c| c.uid == owner_uid) {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: owner_uid,
                            is_owner: true,
                            is_delegate: false,
                            is_allowed_sender: false,
                            is_bot: false,
                            actor_key: None,
                        },
                    );
                }
                if include_bots {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: self_bot_uid,
                            is_owner: false,
                            is_delegate: false,
                            is_allowed_sender: false,
                            is_bot: true,
                            actor_key: Some(route.bot.actor_key.clone()),
                        },
                    );
                }
            }
            RouteSurfaceSpec::PrivateCollab { .. } => {
                push_member_candidate(
                    &mut candidates,
                    MemberCandidate {
                        uid: owner_uid,
                        is_owner: true,
                        is_delegate: false,
                        is_allowed_sender: true,
                        is_bot: false,
                        actor_key: None,
                    },
                );
                if let Some(cr) = &route.collab {
                    for &bid in &cr.allowed_bots {
                        if bid == self_bot_uid && !include_bots {
                            continue;
                        }
                        let ak = ctx
                            .daemon
                            .bots
                            .values()
                            .find(|b| b.bot.get() == bid)
                            .map(|b| b.actor_key.clone())
                            .or_else(|| {
                                cr.peers
                                    .iter()
                                    .find(|(_, p)| p.transport_bot_id == bid)
                                    .map(|(k, _)| k.clone())
                            });
                        push_member_candidate(
                            &mut candidates,
                            MemberCandidate {
                                uid: bid,
                                is_owner: false,
                                is_delegate: false,
                                is_allowed_sender: true,
                                is_bot: true,
                                actor_key: ak,
                            },
                        );
                    }
                }
            }
        },
    }
    let truncated = candidates.len() > MAX_MEMBERS_LOOKUP;
    candidates.truncate(MAX_MEMBERS_LOOKUP);

    let mut members_out: Vec<Value> = Vec::with_capacity(candidates.len());
    let mut all_cached = !candidates.is_empty();
    let mut latest_epoch = 0i64;
    type MemberFetchOutcome =
        std::result::Result<(crate::preview::GuildMemberProfile, bool, i64), &'static str>;
    for chunk in candidates.chunks(MEMBER_LOOKUP_CONCURRENCY) {
        let results: Vec<(&MemberCandidate, MemberFetchOutcome)> = std::thread::scope(|scope| {
            let handles: Vec<_> = chunk
                .iter()
                .map(|cand| {
                    scope.spawn(move || {
                        (
                            cand,
                            api.fetch_guild_member_profile(guild_id, cand.uid, refresh),
                        )
                    })
                })
                .collect();
            handles.into_iter().filter_map(|h| h.join().ok()).collect()
        });
        for (cand, res) in results {
            match res {
                Ok((profile, from_cache, ep)) => {
                    all_cached &= from_cache;
                    latest_epoch = latest_epoch.max(ep);
                    let display = profile
                        .display_name()
                        .map(str::to_owned)
                        .or_else(|| cand.actor_key.clone())
                        .unwrap_or_else(|| cand.uid.to_string());
                    let mut obj = json!({
                        "uid": cand.uid.to_string(),
                        "mention": format!("<@{}>", cand.uid),
                        "username": profile.username,
                        "global_name": profile.global_name,
                        "server_nick": profile.server_nick,
                        "display_name": display,
                        "is_owner": cand.is_owner,
                        "is_delegate": cand.is_delegate,
                        "is_allowed_sender": cand.is_allowed_sender,
                        "is_bot": cand.is_bot || profile.is_bot,
                        "in_guild": profile.in_guild,
                    });
                    if let Some(ref ak) = cand.actor_key {
                        obj["actor_key"] = json!(ak);
                    }
                    members_out.push(obj);
                }
                Err(err @ ("member_lookup_denied" | "member_lookup_rate_limited")) => {
                    return json!({"ok": false, "error": err});
                }
                Err(_) => {
                    all_cached = false;
                    let mut obj = json!({
                        "uid": cand.uid.to_string(),
                        "mention": format!("<@{}>", cand.uid),
                        "username": Value::Null,
                        "global_name": Value::Null,
                        "server_nick": Value::Null,
                        "display_name": cand.actor_key.clone().unwrap_or_else(|| cand.uid.to_string()),
                        "is_owner": cand.is_owner,
                        "is_delegate": cand.is_delegate,
                        "is_allowed_sender": cand.is_allowed_sender,
                        "is_bot": cand.is_bot,
                        "in_guild": Value::Null,
                        "lookup_error": "transient",
                    });
                    if let Some(ref ak) = cand.actor_key {
                        obj["actor_key"] = json!(ak);
                    }
                    members_out.push(obj);
                }
            }
        }
    }
    if latest_epoch == 0 {
        latest_epoch = crate::live_trace::now_epoch_secs();
    }
    json!({
        "ok": true,
        "actor": actor,
        "lane_key": route.spec.lane_key,
        "channel_id": route.spec.channel.get().to_string(),
        "surface": surface_label,
        "trust_domain": route.spec.trust_domain,
        "source": "route_config+discord_member_rest",
        "cached": all_cached,
        "fetched_at_epoch": latest_epoch,
        "truncated": truncated,
        "members": members_out,
    })
}

fn ensure_ir_target_allowed(ctx: &DesktopIpcContext, target: &str) -> Result<String> {
    let key = target.trim();
    if key.is_empty() {
        return Err("missing_target");
    }
    if let Some(rec) = ctx.clones.get(key) {
        if rec.sandbox || crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
            return Err("ir_forbidden");
        }
        return Ok(rec.clone_id);
    }
    if let Some(route) = ctx
        .daemon
        .routes
        .iter()
        .find(|r| r.bot.actor_key == key || r.spec.lane_key == key)
    {
        let sandbox = matches!(
            route.spec.runtime,
            DaemonRuntimeSpec::Agy { sandbox: true, .. }
        );
        if sandbox
            || crate::collab::is_restricted_shared_domain(&route.spec.trust_domain)
            || matches!(
                route.spec.surface,
                crate::daemon_config::RouteSurfaceSpec::SharedLocked { .. }
            )
        {
            return Err("ir_forbidden");
        }
        return Ok(route.bot.actor_key.clone());
    }
    if let Some(lp) = ctx.daemon.hot_local_peer(key) {
        if crate::collab::is_restricted_shared_domain(&lp.trust_domain) {
            return Err("ir_forbidden");
        }
        return Ok(lp.actor_key);
    }
    if super::ir::IrStore::load_manifest(&ctx.daemon.config.state_dir, key).is_some() {
        return Ok(key.to_owned());
    }
    Err("target_not_found")
}

fn handle_ir_search(
    ctx: &DesktopIpcContext,
    target: &str,
    query: &str,
    kind_raw: Option<&str>,
    limit: Option<usize>,
) -> Value {
    let actor = match ensure_ir_target_allowed(ctx, target) {
        Ok(a) => a,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let kind_filter = match kind_raw {
        Some(raw) => match super::ir::IrEventKind::parse(raw) {
            Some(k) => Some(k),
            None => return json!({"ok": false, "error": "bad_ir_kind"}),
        },
        None => None,
    };
    let events = super::ir::IrStore::search(
        &ctx.daemon.config.state_dir,
        &actor,
        query,
        kind_filter,
        limit.unwrap_or(20),
    );
    json!({
        "ok": true,
        "target": actor,
        "query": query,
        "count": events.len(),
        "events": events,
    })
}

fn handle_ir_show(
    ctx: &DesktopIpcContext,
    target: &str,
    last: Option<usize>,
    from_seq: Option<u64>,
    to_seq: Option<u64>,
    include_tools: bool,
) -> Value {
    let actor = match ensure_ir_target_allowed(ctx, target) {
        Ok(a) => a,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let events = super::ir::IrStore::show(
        &ctx.daemon.config.state_dir,
        &actor,
        last.unwrap_or(20),
        from_seq,
        to_seq,
        include_tools,
    );
    json!({
        "ok": true,
        "target": actor,
        "count": events.len(),
        "events": events,
    })
}

fn handle_ir_inspect(ctx: &DesktopIpcContext, target: &str, refresh: bool) -> Value {
    let actor = match ensure_ir_target_allowed(ctx, target) {
        Ok(a) => a,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    if refresh {
        let local_node = ctx
            .federation
            .as_ref()
            .map(|f| f.config.node_id.clone())
            .unwrap_or_else(|| "local".to_owned());
        if let Some(rec) = ctx.clones.get(&actor) {
            let (eng, sid, explicit_tp) =
                super::teleport::resolve_clone_source_transcript(ctx, &rec);
            let _ = super::ir::build_and_persist_canonical_ir(&super::ir::IrBuildInput {
                state_dir: &ctx.daemon.config.state_dir,
                actor_id: &rec.clone_id,
                display_name: &rec.name,
                owner_bot: &rec.owner_bot,
                trust_domain: &rec.trust_domain,
                source_node: &local_node,
                source_engine: eng,
                source_session_id: sid.as_deref(),
                target_engine: eng,
                target_node: &local_node,
                model: rec.model.as_deref(),
                effort: rec.effort.as_deref(),
                transport: rec.transport.map(|t| t.as_str()),
                cwd: &rec.cwd,
                codex_home: None,
                system_prompt_file: rec.system_prompt_file.as_deref(),
                initial_brief: rec.initial_brief.as_deref(),
                fencing_epoch: rec.fencing_epoch,
                restricted_or_sandbox: false,
                explicit_transcript: explicit_tp.as_deref(),
            });
        } else if let Some(lp) = ctx.daemon.hot_local_peer(&actor) {
            let (conv_id, explicit_tp) = super::teleport::resolve_local_peer_transcript(&lp);
            let cwd = lp
                .workspace_root
                .clone()
                .unwrap_or_else(|| ctx.daemon.config.state_dir.clone());
            let _ = super::ir::build_and_persist_canonical_ir(&super::ir::IrBuildInput {
                state_dir: &ctx.daemon.config.state_dir,
                actor_id: &lp.actor_key,
                display_name: lp.display_name.as_deref().unwrap_or(&lp.actor_key),
                owner_bot: &lp.actor_key,
                trust_domain: &lp.trust_domain,
                source_node: &local_node,
                source_engine: super::engines::ActiveEngine::Agy,
                source_session_id: conv_id.as_deref(),
                target_engine: super::engines::ActiveEngine::Agy,
                target_node: &local_node,
                model: lp.desktop_model.as_deref(),
                effort: None,
                transport: Some("desktop_proxy"),
                cwd: &cwd,
                codex_home: None,
                system_prompt_file: None,
                initial_brief: None,
                fencing_epoch: 0,
                restricted_or_sandbox: false,
                explicit_transcript: explicit_tp.as_deref(),
            });
        }
    }
    match super::ir::IrStore::load_manifest(&ctx.daemon.config.state_dir, &actor) {
        Some(manifest) => json!({
            "ok": true,
            "target": actor,
            "fidelity": manifest.fidelity.as_str(),
            "fidelity_badge": manifest.fidelity.badge(ctx.daemon.default_locale),
            "manifest": manifest,
        }),
        None => json!({"ok": false, "error": "ir_not_found"}),
    }
}

fn handle_handoff_export(
    ctx: &DesktopIpcContext,
    target: &str,
    engine_opt: Option<&str>,
    search: Option<&str>,
    last: Option<usize>,
) -> Value {
    let key = target.trim();
    if key.is_empty() {
        return json!({"ok": false, "error": "missing_target"});
    }
    let explicit_engine = match engine_opt {
        Some(raw) => match super::engines::ActiveEngine::parse(raw) {
            Some(e) => Some(e),
            None => return json!({"ok": false, "error": "bad_engine"}),
        },
        None => None,
    };

    let (eff_engine, session_id, codex_home, fallback_actor) =
        if let Some(rec) = ctx.clones.get(key) {
            if rec.sandbox || crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
                return json!({"ok": false, "error": "handoff_export_forbidden"});
            }
            let ov = ctx.overrides.get(&rec.clone_id);
            let eng = explicit_engine
                .or_else(|| ov.as_ref().and_then(|o| o.last_active_engine))
                .or(rec.last_active_engine)
                .or_else(|| ov.as_ref().and_then(|o| o.engine))
                .unwrap_or(rec.engine);
            let sid = ov
                .as_ref()
                .and_then(|o| o.engine_sessions.get(eng.as_str()).cloned())
                .or_else(|| rec.engine_sessions.get(eng.as_str()).cloned())
                .or_else(|| {
                    (eng == super::engines::ActiveEngine::Agy)
                        .then(|| rec.desktop_conversation.clone())
                        .flatten()
                });
            (eng, sid, None, rec.clone_id)
        } else if let Some(route) = ctx
            .daemon
            .routes
            .iter()
            .find(|r| r.bot.actor_key == key || r.spec.lane_key == key)
        {
            let sandbox = matches!(
                route.spec.runtime,
                DaemonRuntimeSpec::Agy { sandbox: true, .. }
            );
            if sandbox
                || crate::collab::is_restricted_shared_domain(&route.spec.trust_domain)
                || matches!(
                    route.spec.surface,
                    crate::daemon_config::RouteSurfaceSpec::SharedLocked { .. }
                )
            {
                return json!({"ok": false, "error": "handoff_export_forbidden"});
            }
            let ov = ctx.overrides.get(&route.spec.lane_key);
            let default_eng = match &route.spec.runtime {
                DaemonRuntimeSpec::Codex { .. } => super::engines::ActiveEngine::Codex,
                _ => super::engines::ActiveEngine::Agy,
            };
            let eng = explicit_engine
                .or_else(|| ov.as_ref().and_then(|o| o.last_active_engine))
                .or_else(|| ov.as_ref().and_then(|o| o.engine))
                .unwrap_or(default_eng);
            let sid = ov
                .as_ref()
                .and_then(|o| o.engine_sessions.get(eng.as_str()).cloned())
                .or_else(|| {
                    eng.adapter()
                        .configured_session_id(&route.spec.runtime)
                        .map(str::to_owned)
                });
            let codex_home = match &route.spec.runtime {
                DaemonRuntimeSpec::Codex { codex_home, .. } => Some(codex_home.clone()),
                _ => None,
            };
            (eng, sid, codex_home, route.bot.actor_key.clone())
        } else {
            return json!({"ok": false, "error": "target_not_found"});
        };

    let transcript_path = session_id.as_deref().and_then(|sid| {
        super::engines::resolve_source_transcript_path(eff_engine, sid, codex_home.as_deref())
    });
    let mut turns = if let Some(ref tp) = transcript_path {
        super::engines::extract_transcript_ir(eff_engine, tp, 200)
    } else {
        super::engines::HandoffMemoryStore::load(&ctx.daemon.config.state_dir, &fallback_actor)
            .into_iter()
            .filter(|t| explicit_engine.is_none_or(|e| t.engine == e))
            .collect()
    };

    if let Some(kw) = search.map(str::trim).filter(|s| !s.is_empty()) {
        let needle = kw.to_ascii_lowercase();
        turns.retain(|t| {
            t.user_excerpt.to_ascii_lowercase().contains(&needle)
                || t.reply_excerpt.to_ascii_lowercase().contains(&needle)
        });
    }
    let total_matched = turns.len();
    let keep = last.unwrap_or(20).clamp(1, 100);
    if turns.len() > keep {
        let drain = turns.len() - keep;
        turns.drain(..drain);
    }
    let markdown = super::engines::format_exported_ir_markdown(
        key,
        eff_engine,
        session_id.as_deref(),
        &turns,
        search,
    );
    json!({
        "ok": true,
        "target": key,
        "engine": eff_engine.as_str(),
        "session_id": session_id,
        "transcript_path": transcript_path,
        "total_matched": total_matched,
        "turns": turns,
        "markdown": markdown,
    })
}

fn resolve_desktop_clone_target<'a>(
    ctx: &'a DesktopIpcContext,
    bot: &str,
    channel_arg: Option<&str>,
    in_flight: Option<&DesktopQueueItem>,
) -> Option<(
    super::clone::CloneRecord,
    &'a Arc<DiscordPreview>,
    CompiledRoute,
    Option<&'a CompiledRoute>,
)> {
    let candidates = ctx.clones.find_active_by_desktop_actor(bot);
    if candidates.is_empty() {
        return None;
    }
    let matched = if let Some(raw) = channel_arg.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(ch_num) = raw.parse::<u64>() {
            candidates.into_iter().find(|c| c.thread_id == ch_num)
        } else {
            candidates
                .into_iter()
                .find(|c| c.clone_id.eq_ignore_ascii_case(raw))
        }
    } else if let Some(item) = in_flight {
        candidates
            .into_iter()
            .find(|c| c.thread_id == item.channel || c.clone_id == item.lane_key)
    } else if !ctx.clients.contains_key(bot) && candidates.len() == 1 {
        candidates.into_iter().next()
    } else {
        None
    }?;
    let api = ctx.clients.get(&matched.owner_bot)?;
    let synth = super::clone::synthesize_compiled_route(&ctx.daemon, &matched)?;
    let owner_solo = ctx.daemon.routes.iter().find(|r| {
        r.spec.mode.is_live()
            && r.bot.actor_key == matched.owner_bot
            && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
    });
    Some((matched, api, synth, owner_solo))
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(crate) fn handle_desktop_send(
    ctx: &DesktopIpcContext,
    hub: &DesktopHub,
    bot: &str,
    channel_arg: Option<&str>,
    reply_to_arg: Option<u64>,
    text_opt: Option<&str>,
    react_opt: Option<&str>,
    mention_opt: Option<u64>,
    silent_opt: bool,
    plain: bool,
    is_reply: bool,
) -> Result<Value> {
    let owner_uid = ctx.daemon.config.owner.get();
    let is_owner = mention_opt == Some(owner_uid);
    handle_desktop_send_ex(
        ctx,
        hub,
        bot,
        channel_arg,
        reply_to_arg,
        text_opt,
        react_opt,
        if is_owner { None } else { mention_opt },
        is_owner,
        false,
        silent_opt,
        plain,
        is_reply,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_desktop_send_ex(
    ctx: &DesktopIpcContext,
    hub: &DesktopHub,
    bot: &str,
    channel_arg: Option<&str>,
    reply_to_arg: Option<u64>,
    text_opt: Option<&str>,
    react_opt: Option<&str>,
    mention_bot_opt: Option<u64>,
    mention_owner_opt: bool,
    badge_only: bool,
    silent_opt: bool,
    plain: bool,
    is_reply: bool,
) -> Result<Value> {
    handle_desktop_send_with_mentions(
        ctx,
        hub,
        bot,
        channel_arg,
        reply_to_arg,
        text_opt,
        react_opt,
        mention_bot_opt,
        &[],
        mention_owner_opt,
        badge_only,
        silent_opt,
        plain,
        is_reply,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_desktop_send_with_mentions(
    ctx: &DesktopIpcContext,
    hub: &DesktopHub,
    bot: &str,
    channel_arg: Option<&str>,
    reply_to_arg: Option<u64>,
    text_opt: Option<&str>,
    react_opt: Option<&str>,
    mention_bot_opt: Option<u64>,
    mention_users_opt: &[u64],
    mention_owner_opt: bool,
    badge_only: bool,
    silent_opt: bool,
    plain: bool,
    is_reply: bool,
) -> Result<Value> {
    let active_item = hub.in_flight(bot);
    let cached_item = reply_to_arg.and_then(|mid| hub.recent_item(bot, mid));
    let route_hint = is_reply
        .then_some(active_item.as_ref().or(cached_item.as_ref()))
        .flatten();
    let clone_target = resolve_desktop_clone_target(ctx, bot, channel_arg, route_hint);
    let (api, route_owned, scope_route_opt, clone_rec): (
        &Arc<DiscordPreview>,
        CompiledRoute,
        Option<&CompiledRoute>,
        Option<super::clone::CloneRecord>,
    ) = if let Some((rec, owner_api, synth_route, owner_solo)) = clone_target {
        let scope_route = owner_solo.ok_or("scope")?;
        if !super::check::check_route_scope(&ctx.daemon, owner_api, scope_route) {
            return Err("scope");
        }
        (owner_api, synth_route, Some(scope_route), Some(rec))
    } else {
        let api = ctx.clients.get(bot).ok_or("desktop_bot_unknown")?;
        let route = resolve_desktop_target_route(&ctx.daemon, bot, channel_arg, route_hint)?;
        if !super::check::check_route_scope(&ctx.daemon, api, route) {
            return Err("scope");
        }
        (api, route.clone(), None, None)
    };
    let route = &route_owned;
    let scope_route = scope_route_opt.unwrap_or(route);
    let ch = route.spec.channel;
    let target_msg_id = reply_to_arg
        .or_else(|| {
            is_reply
                .then_some(active_item.as_ref())
                .flatten()
                .filter(|item| item.channel == ch.get())
                .map(|item| item.msg_id)
        })
        .and_then(Id::new);

    let mut reacted = false;
    if let Some(emoji) = react_opt.filter(|s| !s.is_empty()) {
        let msg_id = target_msg_id.ok_or("missing_reply_to")?;
        reacted = api.add_reaction(ch, msg_id, emoji);
        if text_opt.is_none_or(|s| s.trim().is_empty()) {
            return Ok(json!({
                "ok": reacted,
                "bot": bot,
                "channel": ch,
                "reacted": emoji,
                "message_id": msg_id,
            }));
        }
    }

    let raw_text = text_opt.ok_or("missing_text")?;
    if raw_text.trim().is_empty() {
        return Err("missing_text");
    }
    let home_dir = crate::platform::paths::user_home_dir();
    let ws_root = match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull { workspace_root, .. } => workspace_root.as_deref(),
        DaemonRuntimeSpec::Agy { cwd, .. } => Some(cwd.as_path()),
        DaemonRuntimeSpec::Codex { cwd, .. } => Some(cwd.as_path()),
    };
    let (formatted, attachments, overflow_pkg) = if plain {
        (raw_text.trim().to_owned(), Vec::new(), None)
    } else {
        let plan = render_for_discord_delivery_with_options(
            raw_text,
            &RenderContext {
                engine: RenderEngine::Agy,
                workspace_root: ws_root,
                home_dir: home_dir.as_deref(),
            },
            ctx.daemon.default_locale,
            ctx.daemon.config.delivery.max_inline_chars,
            ctx.daemon.config.delivery.render_diagrams,
        );
        (plan.inline.text, plan.inline.attachments, plan.overflow)
    };

    // Resolve explicit human `--mention` targets (L1 by default, L2 with `--badge-only`,
    // stripped under `--silent`) and keep `--mention-bot` strictly for L3 peer-bot handoffs.
    let owner_uid = ctx.daemon.config.owner.get();
    let strict_silent = silent_opt && !badge_only;
    let mut raw_humans: Vec<u64> = Vec::new();
    if mention_owner_opt || (badge_only && mention_users_opt.is_empty()) {
        raw_humans.push(owner_uid);
    }
    for &uid in mention_users_opt {
        if uid != 0 && !raw_humans.contains(&uid) {
            raw_humans.push(uid);
        }
    }
    if raw_humans.len() > MAX_USER_MENTIONS {
        return Err("too_many_mentions");
    }
    if !raw_humans.is_empty() {
        let mut allowed_humans = std::collections::BTreeSet::from([owner_uid]);
        match &scope_route.spec.surface {
            RouteSurfaceSpec::PrivateSolo => {
                allowed_humans.extend(ctx.daemon.delegates_for_route(scope_route));
            }
            RouteSurfaceSpec::SharedLocked {
                allowed_senders, ..
            } => {
                allowed_humans.extend(allowed_senders.iter().map(|id| id.get()));
            }
            RouteSurfaceSpec::PrivateCollab { .. } => {}
        }
        let configured_bot_ids: std::collections::BTreeSet<u64> =
            ctx.daemon.bots.values().map(|b| b.bot.get()).collect();
        if raw_humans
            .iter()
            .any(|uid| configured_bot_ids.contains(uid) || !allowed_humans.contains(uid))
        {
            return Err("mention_target_not_allowed");
        }
    }
    let effective_human_mentions: Vec<u64> = if strict_silent {
        Vec::new()
    } else {
        raw_humans
    };
    let has_human_mention = !effective_human_mentions.is_empty();
    let want_owner_badge = (mention_owner_opt || badge_only) && !strict_silent;
    let mut allowed_bot_mention = mention_bot_opt.filter(|id| *id != 0);
    if strict_silent && allowed_bot_mention == Some(owner_uid) {
        allowed_bot_mention = None;
    }
    let is_collab = route.collab.is_some();
    if let Some(cr) = &route.collab
        && let Some(mid) = allowed_bot_mention
        && !cr.allowed_bots.contains(&mid)
    {
        allowed_bot_mention = None;
    }
    let terminal_prefix = leading_terminal_prefix(&formatted);
    let is_terminal = terminal_prefix.is_some();
    let base_flags = if silent_opt || badge_only {
        FLAG_SUPPRESS_NOTIFICATIONS
    } else {
        0
    };

    let mut sent_ids: Vec<Id> = Vec::new();
    let mut home_first_id: Option<Id> = None;

    let badge_dec: Option<super::model_badge::BadgeDecoration> = if !strict_silent && !is_collab {
        let ov = ctx.overrides.get(&scope_route.spec.lane_key);
        let eff_tp = match scope_route.spec.runtime {
            DaemonRuntimeSpec::DesktopPull { .. } => {
                super::overrides::effective_route_desktop_transcript_path(scope_route, ov.as_ref())
            }
            _ => None,
        };
        let base_dec = eff_tp
            .as_deref()
            .and_then(crate::desktop_pull::read_latest_transcript_model_observation)
            .and_then(|obs| {
                super::model_badge::format_agy_badge_model(
                    &obs.info.model,
                    obs.info.effort.as_deref(),
                )
            })
            .map(|executed| {
                let cfg_m = match &scope_route.spec.runtime {
                    DaemonRuntimeSpec::DesktopPull { desktop_model, .. } => {
                        ctx.daemon.effective_route_desktop_model(
                            &scope_route.spec.lane_key,
                            desktop_model.as_deref(),
                        )
                    }
                    _ => None,
                };
                let expected = ov
                    .as_ref()
                    .and_then(|o| o.model.clone())
                    .filter(|m| crate::neon::is_valid_desktop_model(m))
                    .or(cfg_m)
                    .and_then(|m| super::model_badge::format_agy_badge_model(&m, None));
                super::model_badge::evaluate_turn(
                    &format!("route:{}", scope_route.spec.lane_key),
                    ctx.daemon
                        .effective_route_model_badge(&scope_route.spec.lane_key),
                    &executed,
                    expected.as_deref(),
                    ctx.daemon.default_locale,
                )
            });
        let img_notice = eff_tp.as_deref().and_then(|tp| {
            ctx.image_guard.evaluate_reply_footer(
                &format!("route:{}", scope_route.spec.lane_key),
                tp,
                true,
                false,
                &ctx.daemon.hot_media().image_guard,
                ctx.daemon.default_locale,
                crate::live_trace::now_epoch_secs(),
            )
        });
        super::model_badge::BadgeDecoration::with_footer_notice(base_dec, img_notice)
    } else {
        None
    };

    let matching_item = active_item
        .as_ref()
        .filter(|i| target_msg_id.is_some_and(|m| m.get() == i.msg_id && i.channel == ch.get()));
    let collab_home_item = active_item
        .as_ref()
        .or(cached_item.as_ref())
        .filter(|i| target_msg_id.is_some_and(|m| m.get() == i.msg_id && i.channel == ch.get()));

    // Reply path with deliver_to_home for collab turns.
    if is_collab
        && let Some(cr) = &route.collab
        && cr.deliver_to_home
        && let Some(item) = collab_home_item
        && let Some((home_ch, home_dir_state, home_wm)) = ctx.homes.get(bot)
        && let Some(orig) = Id::new(item.msg_id)
        && let Some(sender_id) = Id::new(item.sender_id)
    {
        let (parsed_target, _) = parse_collab_handoff(&formatted, cr);
        let target_peer = parsed_target.or_else(|| {
            allowed_bot_mention
                .and_then(|uid| cr.peers.values().find(|p| p.transport_bot_id == uid))
        });
        let initiator_bot = item.sender_is_bot.then_some(item.sender_id);
        let out_mention = if terminal_prefix == Some("[完结]") {
            initiator_bot
        } else {
            allowed_bot_mention.or_else(|| target_peer.map(|p| p.transport_bot_id))
        };
        let home_base_flags = if !want_owner_badge
            && !has_human_mention
            && (item.sender_is_bot || (!is_terminal && out_mention.is_some()))
        {
            base_flags | FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            base_flags
        };
        let bridge_url = discord_jump_url(ctx.daemon.config.guild, ch, orig);
        let hop_badge = (item.hop >= 1).then_some((item.hop, item.effective_max_hops));
        let home_header = format_home_collab_header(&item.sender_label, &bridge_url, hop_badge);
        let safe_body = strip_peer_bot_mentions(&formatted, cr);
        let full_home = format!("{home_header}\n\n{}", safe_body.trim());
        let parts = split_reply_typed(wire_text(&full_home)).map_err(SplitReplyError::as_code)?;
        let mut prev_home = orig;
        for (idx, part) in parts.iter().enumerate() {
            let seg_flags = super::turn::segment_flags(home_base_flags, idx, part);
            let seg_att: &[CodeAttachment] = if idx == 0 { &attachments } else { &[] };
            let req = post_followup_with_flags(home_ch.get(), part, seg_flags);
            let receipt = ReservedHomeSegment {
                bot: route.bot.bot,
                guild: ctx.daemon.config.guild,
                source_channel: ch,
                home_channel: *home_ch,
                sender: sender_id,
                original: orig,
                after_id: prev_home,
                part_index: idx,
                question: &item.content,
                answer: part,
            }
            .deliver_with_options(
                api,
                &json!({"bot": route.bot.bot.get(), "request": req}),
                item.sender_is_bot,
                seg_flags,
                seg_att,
                || super::check::check_route_scope(&ctx.daemon, api, scope_route),
            )?;
            let hid: Id = receipt["receipt"]["id"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or("receipt_id")?;
            if idx == 0 {
                home_first_id = Some(hid);
            }
            prev_home = hid;
        }
        super::turn::bump_watermark(home_wm, home_dir_state, prev_home);
        let jump_url =
            home_first_id.map(|hid| discord_jump_url(ctx.daemon.config.guild, *home_ch, hid));
        let directive = OutboundDirective {
            mention_bot: if is_terminal { None } else { out_mention },
            silent: home_base_flags & FLAG_SUPPRESS_NOTIFICATIONS != 0,
            cap_reached: false,
            append_notice: None,
        };
        let summary = extract_deterministic_summary(&formatted, 140);
        let bridge_text = format_bridge_receipt(
            *home_ch,
            jump_url.as_deref(),
            target_peer,
            &directive,
            hop_badge,
            terminal_prefix,
            &summary,
            None,
            initiator_bot,
        );
        let bridge_flags = home_base_flags
            | if suppress_embeds_for_text(&bridge_text) {
                FLAG_SUPPRESS_EMBEDS
            } else {
                0
            };
        let bridge_req = post_collab_with_flags(
            ch.get(),
            orig.get(),
            &bridge_text,
            bridge_flags,
            out_mention,
        );
        let bridge_receipt = ReservedReply {
            bot: route.bot.bot,
            guild: ctx.daemon.config.guild,
            channel: ch,
            sender: sender_id,
            original: orig,
            question: &item.content,
            answer: &bridge_text,
        }
        .deliver_collab_with_options(
            api,
            &json!({"bot": route.bot.bot.get(), "request": bridge_req}),
            item.sender_is_bot,
            bridge_flags,
            out_mention,
            &[],
            || super::check::check_route_scope(&ctx.daemon, api, scope_route),
        )?;
        let rid: Id = bridge_receipt["receipt"]["id"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or("receipt_id")?;
        sent_ids.push(rid);
        if let Some(ledger_m) = &ctx.collab_ledger
            && let Ok(mut ledger) = ledger_m.lock()
        {
            let _ =
                ledger.record_outbound(ch.get(), rid.get(), item.chain_root, item.hop, is_terminal);
        }
        let _ = hub.complete_turn(bot, Some(orig.get()), true);
        hub.clear_unreplied_human_turn(bot, Some(ch.get()), Some(orig.get()));
        if let Some(ref rec) = clone_rec
            && let Some(last) = sent_ids.last()
        {
            ctx.clones.update_watermark(&rec.clone_id, last.get());
        }
        hub.bump_passive_fold(bot);
        hub.bump_channel_reply_gen_for(ch.get(), Some(orig.get()));
        hub.bump_channel_reply_gen_for(home_ch.get(), Some(orig.get()));
        return Ok(json!({
            "ok": true,
            "bot": bot,
            "channel": ch,
            "home_reply": home_first_id,
            "reply": rid,
            "reacted": reacted,
            "deliver_to_home": true,
        }));
    }

    // Standard reply (with strict receipt) or proactive standalone send.
    if let Some(item) = matching_item
        && let Some(orig) = Id::new(item.msg_id)
        && let Some(sender_id) = Id::new(item.sender_id)
    {
        // L1 human reply uses native `replied_user: true` with zero `@sender` text clutter.
        // Additional `--mention <uid>` humans are appended in a bottom `-# <@missing...>` line
        // on segment 0 only when not already inline in segment 0.
        // L2 `--badge-only [--mention ...]` sets `flags |= 4096`, `replied_user: false`.
        // L3 `--silent` sets `flags |= 4096`, `replied_user: false`, zero human mentions.
        let use_l2_human_reply = badge_only && !item.sender_is_bot;
        let force_owner_ping =
            item.ping_owner_on_reply && !item.sender_is_bot && !silent_opt && !badge_only;
        let use_l1_replied_user = ctx.daemon.config.notify_replied_user
            && !item.sender_is_bot
            && !silent_opt
            && !badge_only
            && !force_owner_ping;
        let reply_human_mentions: Vec<u64> = if force_owner_ping {
            let mut m = effective_human_mentions.clone();
            let owner_uid = ctx.daemon.config.owner.get();
            if !m.contains(&owner_uid) {
                m.insert(0, owner_uid);
            }
            m
        } else if use_l1_replied_user {
            effective_human_mentions
                .iter()
                .copied()
                .filter(|&uid| uid != item.sender_id)
                .collect()
        } else {
            effective_human_mentions.clone()
        };
        let reply_bot_mention = if is_collab {
            if terminal_prefix == Some("[完结]") && item.sender_is_bot {
                Some(item.sender_id)
            } else {
                allowed_bot_mention
            }
        } else {
            allowed_bot_mention
        };
        let mut seg0_mentions = dedup_mention_users(&reply_human_mentions);
        if let Some(bid) = reply_bot_mention.filter(|id| *id != 0)
            && !seg0_mentions.contains(&bid)
            && seg0_mentions.len() < MAX_USER_MENTIONS
        {
            seg0_mentions.push(bid);
        }
        let suffix_utf16 = users_subtext_mention(&reply_human_mentions)
            .map(|s| s.encode_utf16().count() + 1)
            .unwrap_or(0);
        let prepared_text =
            if use_l2_human_reply || use_l1_replied_user || has_human_mention || force_owner_ping {
                formatted.clone()
            } else {
                ensure_mention_prefix(&formatted, allowed_bot_mention)
            };
        let mut overflow_fallback_text: Option<String> = None;
        let (parts, reply_attachments) = if let Some(ref pkg) = overflow_pkg {
            let base_sum = if !reply_human_mentions.is_empty() {
                append_user_subtext_mentions(&pkg.summary_text, &reply_human_mentions)
            } else if use_l2_human_reply || use_l1_replied_user {
                pkg.summary_text.clone()
            } else {
                ensure_mention_prefix(&pkg.summary_text, allowed_bot_mention)
            };
            let sum_opt = match badge_dec.as_ref() {
                Some(dec) => super::model_badge::try_apply_decoration_to_summary(&base_sum, dec),
                None => (base_sum.encode_utf16().count() <= 2000).then_some(base_sum),
            };
            if let Some(sum_text) = sum_opt {
                overflow_fallback_text = Some(prepared_text.clone());
                (vec![sum_text], vec![pkg.attachment.clone()])
            } else {
                let raw_parts = split_reply_typed_with_first_limit(
                    wire_text(&prepared_text),
                    2000usize.saturating_sub(suffix_utf16),
                )
                .map_err(SplitReplyError::as_code)?;
                let mut segs =
                    append_user_subtext_to_first_segment(raw_parts, &reply_human_mentions);
                if let Some(dec) = badge_dec.as_ref() {
                    segs = super::model_badge::append_decoration_to_segments(segs, dec);
                }
                (segs, attachments.clone())
            }
        } else {
            let raw_parts = split_reply_typed_with_first_limit(
                wire_text(&prepared_text),
                2000usize.saturating_sub(suffix_utf16),
            )
            .map_err(SplitReplyError::as_code)?;
            let mut segs = append_user_subtext_to_first_segment(raw_parts, &reply_human_mentions);
            if let Some(dec) = badge_dec.as_ref() {
                segs = super::model_badge::append_decoration_to_segments(segs, dec);
            }
            (segs, attachments.clone())
        };

        let reply_base_flags = if (item.sender_is_bot && !has_human_mention)
            || (!has_human_mention
                && !want_owner_badge
                && !is_terminal
                && is_collab
                && allowed_bot_mention.is_some())
        {
            base_flags | FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            base_flags
        };
        let mut prev: Option<Id> = None;
        for (idx, part) in parts.iter().enumerate() {
            let seg_flags = super::turn::segment_flags(reply_base_flags, idx, part);
            let seg_ping =
                idx == 0 && use_l1_replied_user && (seg_flags & FLAG_SUPPRESS_NOTIFICATIONS == 0);
            let receipt_res = if idx == 0 {
                if is_collab || !seg0_mentions.is_empty() {
                    let req = post_reply_with_mentions(
                        ch.get(),
                        orig.get(),
                        part,
                        seg_flags,
                        &seg0_mentions,
                        seg_ping,
                    );
                    ReservedReply {
                        bot: route.bot.bot,
                        guild: ctx.daemon.config.guild,
                        channel: ch,
                        sender: sender_id,
                        original: orig,
                        question: &item.content,
                        answer: part,
                    }
                    .deliver_with_mentions_and_ping(
                        api,
                        &json!({"bot": route.bot.bot.get(), "request": req}),
                        item.sender_is_bot,
                        seg_flags,
                        &seg0_mentions,
                        seg_ping,
                        &reply_attachments,
                        || super::check::check_route_scope(&ctx.daemon, api, scope_route),
                    )
                } else {
                    let req = post_with_options(ch.get(), orig.get(), part, seg_flags, seg_ping);
                    ReservedReply {
                        bot: route.bot.bot,
                        guild: ctx.daemon.config.guild,
                        channel: ch,
                        sender: sender_id,
                        original: orig,
                        question: &item.content,
                        answer: part,
                    }
                    .deliver_rich_with_ping(
                        api,
                        &json!({"bot": route.bot.bot.get(), "request": req}),
                        seg_flags,
                        seg_ping,
                        &reply_attachments,
                        || super::check::check_route_scope(&ctx.daemon, api, scope_route),
                    )
                }
            } else {
                let p = prev.ok_or("inactive")?;
                let req = post_followup_with_flags(ch.get(), part, seg_flags);
                ReservedFollowup {
                    bot: route.bot.bot,
                    guild: ctx.daemon.config.guild,
                    channel: ch,
                    sender: sender_id,
                    original: orig,
                    prev_reply: p,
                    part_index: idx,
                    question: &item.content,
                    answer: part,
                }
                .deliver_with_flags(
                    api,
                    &json!({"bot": route.bot.bot.get(), "request": req}),
                    item.sender_is_bot,
                    seg_flags,
                    || super::check::check_route_scope(&ctx.daemon, api, scope_route),
                )
            };
            let receipt = match receipt_res {
                Ok(v) => v,
                Err(reason) => {
                    if idx == 0
                        && matches!(reason, "receipt_no_pair" | "preflight")
                        && let Some(fb_text) = overflow_fallback_text.take()
                    {
                        let raw_fb = split_reply_typed_with_first_limit(
                            wire_text(&fb_text),
                            2000usize.saturating_sub(suffix_utf16),
                        )
                        .map_err(SplitReplyError::as_code)?;
                        let fb_parts =
                            append_user_subtext_to_first_segment(raw_fb, &reply_human_mentions);
                        for (fb_idx, fb_part) in fb_parts.iter().enumerate() {
                            let fb_flags =
                                super::turn::segment_flags(reply_base_flags, fb_idx, fb_part);
                            let fb_mentions: &[u64] =
                                if fb_idx == 0 { &seg0_mentions } else { &[] };
                            let mid = api
                                .send_standalone_segment_with_mentions(
                                    ch,
                                    fb_part,
                                    fb_flags,
                                    fb_mentions,
                                    &[],
                                )
                                .ok_or("discord_send_failed")?;
                            sent_ids.push(mid);
                        }
                        break;
                    }
                    return Err(reason);
                }
            };
            let rid: Id = receipt["receipt"]["id"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or("receipt_id")?;
            prev = Some(rid);
            sent_ids.push(rid);
        }
        if is_collab
            && let Some(ledger_m) = &ctx.collab_ledger
            && let Ok(mut ledger) = ledger_m.lock()
        {
            if let Some(first) = sent_ids.first() {
                let _ = ledger.record_outbound(
                    ch.get(),
                    first.get(),
                    item.chain_root,
                    item.hop,
                    is_terminal,
                );
            }
            if let Some(last) = sent_ids.last()
                && sent_ids.first() != Some(last)
            {
                let _ = ledger.record_outbound(
                    ch.get(),
                    last.get(),
                    item.chain_root,
                    item.hop,
                    is_terminal,
                );
            }
        }
        let _ = hub.complete_turn(bot, Some(orig.get()), true);
        hub.clear_unreplied_human_turn(bot, Some(ch.get()), Some(orig.get()));
        if let Some(ref rec) = clone_rec
            && let Some(last) = sent_ids.last()
        {
            ctx.clones.update_watermark(&rec.clone_id, last.get());
        }
        hub.bump_passive_fold(bot);
        hub.bump_channel_reply_gen_for(ch.get(), Some(orig.get()));
        return Ok(json!({
            "ok": true,
            "bot": bot,
            "channel": ch,
            "reply": sent_ids.first(),
            "parts": sent_ids.len(),
            "reacted": reacted,
        }));
    }

    // Explicit `--reply-to <msg_id>` after `wait --replace` cleared `in_flight`
    // (or across daemon restart / repeated reply), OR proactive standalone send.
    // Preserves native `message_reference` and L1/L2/L3 badge semantics.
    if let Some(orig) = target_msg_id {
        let cached_match = cached_item
            .as_ref()
            .filter(|i| i.msg_id == orig.get() && i.channel == ch.get());
        let sender_is_bot = cached_match
            .map(|i| i.sender_is_bot)
            .unwrap_or(is_collab && !has_human_mention);
        let use_l2_human_reply = badge_only && !sender_is_bot;
        let force_owner_ping = cached_match.is_some_and(|i| i.ping_owner_on_reply)
            && !sender_is_bot
            && !silent_opt
            && !badge_only;
        let use_l1_replied_user = ctx.daemon.config.notify_replied_user
            && !sender_is_bot
            && !silent_opt
            && !badge_only
            && !force_owner_ping;
        let reply_human_mentions: Vec<u64> = if force_owner_ping {
            let mut m = effective_human_mentions.clone();
            let owner_uid = ctx.daemon.config.owner.get();
            if !m.contains(&owner_uid) {
                m.insert(0, owner_uid);
            }
            m
        } else if use_l1_replied_user {
            let sender_uid = cached_match.map(|i| i.sender_id);
            effective_human_mentions
                .iter()
                .copied()
                .filter(|&uid| Some(uid) != sender_uid)
                .collect()
        } else {
            effective_human_mentions.clone()
        };
        let reply_bot_mention = if is_collab && terminal_prefix == Some("[完结]") && sender_is_bot
        {
            cached_match.map(|i| i.sender_id).or(allowed_bot_mention)
        } else {
            allowed_bot_mention
        };
        let prepared_text =
            if use_l2_human_reply || use_l1_replied_user || has_human_mention || force_owner_ping {
                formatted.clone()
            } else {
                ensure_mention_prefix(&formatted, reply_bot_mention)
            };
        let reply_plan = crate::presentation::DeliveryPlan {
            overflow: overflow_pkg.map(|mut pkg| {
                if !use_l2_human_reply && !use_l1_replied_user && !has_human_mention {
                    pkg.summary_text = ensure_mention_prefix(&pkg.summary_text, reply_bot_mention);
                }
                pkg
            }),
            inline: crate::presentation::RenderedMessage {
                text: prepared_text,
                attachments,
            },
        };
        let reply_base_flags = if (sender_is_bot && !has_human_mention)
            || (!has_human_mention
                && !want_owner_badge
                && !use_l1_replied_user
                && !use_l2_human_reply
                && reply_bot_mention.is_some())
        {
            base_flags | FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            base_flags
        };
        sent_ids.extend(super::turn::send_standalone_with_mentions_and_decoration(
            api,
            ch,
            &reply_plan,
            reply_base_flags,
            reply_bot_mention,
            &reply_human_mentions,
            Some((orig, use_l1_replied_user)),
            badge_dec.as_ref(),
        )?);
    } else {
        // Proactive send (no target reply message ID).
        // Human `--mention <owner|uid[,uid...]>` stays L1 (`flags: 0`, or L2 with `--badge-only`),
        // appending `-# <@missing...>` only for UIDs not already inline in segment 0.
        // Peer bot `--mention-bot <uid>` keeps L3 silent + leading `<@bot_id> ` prefix unchanged.
        let proactive_bot_mention = allowed_bot_mention;
        let prepared_text = if has_human_mention {
            formatted.clone()
        } else {
            ensure_mention_prefix(&formatted, proactive_bot_mention)
        };
        let proactive_plan = crate::presentation::DeliveryPlan {
            overflow: overflow_pkg.map(|mut pkg| {
                if !has_human_mention {
                    pkg.summary_text =
                        ensure_mention_prefix(&pkg.summary_text, proactive_bot_mention);
                }
                pkg
            }),
            inline: crate::presentation::RenderedMessage {
                text: prepared_text,
                attachments,
            },
        };
        let proactive_base_flags = if !has_human_mention && proactive_bot_mention.is_some() {
            base_flags | FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            base_flags
        };
        sent_ids.extend(super::turn::send_standalone_with_mentions(
            api,
            ch,
            &proactive_plan,
            proactive_base_flags,
            proactive_bot_mention,
            &effective_human_mentions,
            None,
        )?);
    }
    if is_collab
        && let Some(ledger_m) = &ctx.collab_ledger
        && let Ok(mut ledger) = ledger_m.lock()
        && let Some(first) = sent_ids.first()
    {
        let _ = ledger.record_outbound(ch.get(), first.get(), first.get(), 0, is_terminal);
    }
    let replied_in_home = ctx
        .daemon
        .actor_solo_channel(bot)
        .is_some_and(|home| home == ch);
    if let Some(item) = active_item.as_ref().filter(|i| i.one_way_wakeup) {
        let replied_in_trace_ch = item.trace_channel == ch.get();
        let _ = hub.complete_turn_ex(bot, Some(item.msg_id), true, replied_in_trace_ch);
    } else if active_item.as_ref().is_some_and(|i| i.channel == ch.get()) {
        let _ = hub.finish_active_trace_ex(bot, true, true);
    } else if active_item.is_none() {
        let _ = hub.finish_active_trace_for_channel(bot, ch, true);
    }
    if let Some(ref rec) = clone_rec
        && let Some(last) = sent_ids.last()
    {
        ctx.clones.update_watermark(&rec.clone_id, last.get());
    }
    let desktop_summary = super::cockpit::extract_cockpit_summary(&formatted, 36);
    if let Some(ref rec) = clone_rec {
        if !crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
            super::cockpit::record_recent_completion(
                &rec.owner_bot,
                ch.get(),
                sent_ids.first().copied().map(Id::get),
                true,
                true,
                desktop_summary.as_deref(),
            );
        }
    } else if replied_in_home {
        super::cockpit::record_recent_completion(
            bot,
            ch.get(),
            sent_ids.first().copied().map(Id::get),
            false,
            true,
            desktop_summary.as_deref(),
        );
    }
    hub.bump_passive_fold_with_reply(bot, replied_in_home);
    hub.bump_channel_reply_gen_for(ch.get(), target_msg_id.map(Id::get));
    hub.clear_unreplied_human_turn(bot, Some(ch.get()), target_msg_id.map(Id::get));
    if target_msg_id.is_some() {
        Ok(json!({
            "ok": true,
            "bot": bot,
            "channel": ch,
            "reply": sent_ids.first(),
            "parts": sent_ids.len(),
            "reacted": reacted,
        }))
    } else {
        Ok(json!({
            "ok": true,
            "bot": bot,
            "channel": ch,
            "sent": sent_ids.first(),
            "parts": sent_ids.len(),
            "reacted": reacted,
        }))
    }
}

/// Intent-only last-writer-wins (LWW) desktop model resolver.
///
/// Precedence (prevents internal Orchestrator execution sub-models such as
/// `gemini-helium-high` observed in `PLANNER_RESPONSE` from overwriting
/// `config.desktop_model` or `/model` overrides and locking the session down):
/// 1. If a valid runtime `/model` override exists, an **explicit**
///    `<USER_SETTINGS_CHANGE>` transcript selection wins only when its
///    `created_at` epoch is strictly newer than the override's `updated_epoch`.
/// 2. Otherwise, an explicit `<USER_SETTINGS_CHANGE>` transcript selection
///    beats static `config.desktop_model`.
/// 3. Otherwise, static `config.desktop_model` stays authoritative (even when
///    `PLANNER_RESPONSE` reports a sub-model or `-tiered-` fallback).
/// 4. Only for bare sessions with no override, no explicit settings change, and
///    no static `config.desktop_model`, falls back to valid telemetry
///    `PLANNER_RESPONSE` observations.
/// 5. Otherwise, returns `(None, "unresolved")`.
pub(crate) fn resolve_desktop_effective_model(
    override_model: Option<(&str, i64)>,
    config_model: Option<&str>,
    observed: Option<&crate::desktop_pull::TranscriptModelObservation>,
) -> (Option<String>, &'static str) {
    let valid_ov = override_model
        .map(|(m, ep)| (m.trim(), ep))
        .filter(|(m, _)| crate::neon::is_valid_desktop_model(m));
    let valid_explicit_tr = observed.and_then(|o| {
        if !o.from_explicit_user_setting {
            return None;
        }
        let m = o.info.model.trim();
        let ep = o.last_settings_change_epoch.or(o.last_user_input_epoch);
        crate::neon::is_valid_desktop_model(m).then_some((m, ep))
    });
    let valid_telemetry_tr = observed.and_then(|o| {
        let m = o.info.model.trim();
        crate::neon::is_valid_desktop_model(m).then_some(m)
    });
    let valid_cfg = config_model
        .map(str::trim)
        .filter(|m| crate::neon::is_valid_desktop_model(m));

    if let Some((ov_m, ov_ep)) = valid_ov {
        if let Some((tr_m, Some(tr_ep))) = valid_explicit_tr
            && tr_ep > ov_ep
        {
            return (Some(tr_m.to_owned()), "transcript");
        }
        return (Some(ov_m.to_owned()), "override");
    }
    if let Some((tr_m, _)) = valid_explicit_tr {
        return (Some(tr_m.to_owned()), "transcript");
    }
    if let Some(cfg_m) = valid_cfg {
        return (Some(cfg_m.to_owned()), "config");
    }
    if let Some(tr_m) = valid_telemetry_tr {
        return (Some(tr_m.to_owned()), "transcript");
    }
    (None, "unresolved")
}

fn resolve_desktop_as_user_model(
    override_model: Option<(String, i64)>,
    config_model: Option<String>,
    transcript_path: Option<&std::path::Path>,
    conversation_id: &str,
) -> (Option<String>, String) {
    let derived_tp = transcript_path
        .map(std::path::Path::to_path_buf)
        .or_else(|| {
            crate::platform::paths::user_home_dir().and_then(|h| {
                super::context_tokens::agy_desktop_transcript_path(&h, conversation_id)
            })
        });
    let observed = derived_tp
        .filter(|tp| tp.exists())
        .and_then(|tp| crate::desktop_pull::read_latest_transcript_model_observation(&tp));
    let (m, src) = resolve_desktop_effective_model(
        override_model.as_ref().map(|(m, ep)| (m.as_str(), *ep)),
        config_model.as_deref(),
        observed.as_ref(),
    );
    (m, src.to_owned())
}

fn collect_sidecar_watch_targets(
    ctx: &DesktopIpcContext,
) -> Vec<crate::desktop_pull::SidecarWatchTarget> {
    use crate::daemon_config::DesktopDeliveryMode;
    type WatchMergeEntry = (
        DesktopDeliveryMode,
        bool,
        Option<(String, i64)>, // override_model + updated_epoch
        Option<String>,        // config_model
        Option<PathBuf>,
    );
    let mut merged: BTreeMap<(String, String), WatchMergeEntry> = BTreeMap::new();
    let mut record = |actor: String,
                      conv: String,
                      delivery: DesktopDeliveryMode,
                      as_user: bool,
                      override_model: Option<(String, i64)>,
                      config_model: Option<String>,
                      transcript_path: Option<PathBuf>| {
        if conv.trim().is_empty() {
            return;
        }
        let clean_ov = override_model
            .map(|(m, ep)| (m.trim().to_owned(), ep))
            .filter(|(m, _)| crate::neon::is_valid_desktop_model(m));
        let clean_cfg = config_model
            .as_deref()
            .map(str::trim)
            .filter(|m| crate::neon::is_valid_desktop_model(m))
            .map(str::to_owned);
        let entry = merged.entry((actor, conv)).or_insert((
            DesktopDeliveryMode::Pull,
            false,
            None,
            None,
            None,
        ));
        if delivery == DesktopDeliveryMode::Push {
            entry.0 = DesktopDeliveryMode::Push;
        }
        if as_user {
            entry.1 = true;
        }
        if let Some(ov) = clean_ov
            && entry.2.as_ref().is_none_or(|(_, ep)| ov.1 > *ep)
        {
            entry.2 = Some(ov);
        }
        if entry.3.is_none() && clean_cfg.is_some() {
            entry.3 = clean_cfg;
        }
        if entry.4.is_none() && transcript_path.is_some() {
            entry.4 = transcript_path;
        }
    };
    for route in &ctx.daemon.routes {
        if !route.spec.mode.is_live() {
            continue;
        }
        if let DaemonRuntimeSpec::DesktopPull {
            delivery,
            desktop_reply_mode,
            desktop_model,
            ..
        } = &route.spec.runtime
        {
            let ov = ctx.overrides.get(&route.spec.lane_key);
            if let Some(conv) =
                super::overrides::effective_route_desktop_conversation(route, ov.as_ref())
            {
                let eff = ctx.daemon.effective_route_delivery(
                    &route.spec.lane_key,
                    &route.bot.actor_key,
                    *delivery,
                );
                let eff_reply = ctx
                    .daemon
                    .effective_route_reply_mode(&route.spec.lane_key, *desktop_reply_mode);
                let ov_model = ov.as_ref().and_then(|o| {
                    o.model
                        .as_deref()
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(|m| (m.to_owned(), o.updated_epoch))
                });
                let cfg_model = ctx
                    .daemon
                    .effective_route_desktop_model(&route.spec.lane_key, desktop_model.as_deref());
                let eff_tp =
                    super::overrides::effective_route_desktop_transcript_path(route, ov.as_ref());
                let as_user = eff == DesktopDeliveryMode::Push
                    && eff_reply == crate::daemon_config::DesktopReplyMode::Auto
                    && matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
                    && !crate::collab::is_restricted_shared_domain(&route.spec.trust_domain);
                record(
                    route.bot.actor_key.clone(),
                    conv,
                    eff,
                    as_user,
                    ov_model,
                    cfg_model,
                    eff_tp,
                );
            }
        }
    }
    for lp in ctx.daemon.hot_enabled_local_peers() {
        let ov = ctx
            .overrides
            .get(&super::overrides::local_peer_override_key(&lp.actor_key));
        if let Some(conv) =
            super::overrides::effective_local_peer_desktop_conversation(&lp, ov.as_ref())
        {
            let eff = ctx
                .daemon
                .effective_local_peer_delivery(&lp.actor_key, lp.delivery);
            let eff_reply = ctx
                .daemon
                .effective_local_peer_reply_mode(&lp.actor_key, lp.desktop_reply_mode);
            let ov_model = ov.as_ref().and_then(|o| {
                o.model
                    .as_deref()
                    .filter(|m| crate::neon::is_valid_desktop_model(m))
                    .map(|m| (m.to_owned(), o.updated_epoch))
            });
            let cfg_model = ctx
                .daemon
                .effective_local_peer_desktop_model(&lp.actor_key, lp.desktop_model.as_deref());
            let eff_tp =
                super::overrides::effective_local_peer_desktop_transcript_path(&lp, ov.as_ref());
            let as_user = eff == DesktopDeliveryMode::Push
                && eff_reply == crate::daemon_config::DesktopReplyMode::Auto
                && !crate::collab::is_restricted_shared_domain(&lp.trust_domain);
            record(
                lp.actor_key,
                conv,
                eff,
                as_user,
                ov_model,
                cfg_model,
                eff_tp,
            );
        }
    }
    for rec in ctx.clones.list(None, false) {
        if rec.status != super::clone::CloneStatus::Active {
            continue;
        }
        if let (Some(actor), Some(conv)) = (
            rec.desktop_actor.as_deref(),
            super::clone::effective_clone_desktop_conversation_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                &rec,
            ),
        ) {
            let eff = super::clone::effective_clone_desktop_delivery(&ctx.daemon, &rec);
            let eff_reply = super::clone::effective_clone_desktop_reply_mode(&ctx.daemon, &rec);
            let as_user = eff == DesktopDeliveryMode::Push
                && eff_reply == crate::daemon_config::DesktopReplyMode::Auto
                && !crate::collab::is_restricted_shared_domain(&rec.trust_domain);
            let ov_model = ctx
                .overrides
                .get(&rec.clone_id)
                .and_then(|o| {
                    o.model
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(|m| (m, o.updated_epoch))
                })
                .or_else(|| {
                    ctx.overrides
                        .get(&super::overrides::local_peer_override_key(actor))
                        .and_then(|o| {
                            o.model
                                .filter(|m| crate::neon::is_valid_desktop_model(m))
                                .map(|m| (m, o.updated_epoch))
                        })
                });
            let cfg_model = rec
                .model
                .as_deref()
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                .map(str::to_owned)
                .or_else(|| {
                    ctx.daemon
                        .hot_local_peer(actor)
                        .and_then(|lp| lp.desktop_model)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                });
            let eff_tp = super::clone::resolve_clone_desktop_meta_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                &rec,
            )
            .and_then(|(_, tp, _)| tp)
            .or_else(|| rec.desktop_transcript_path.clone());
            record(
                actor.to_owned(),
                conv,
                eff,
                as_user,
                ov_model,
                cfg_model,
                eff_tp,
            );
        }
    }
    merged
        .into_iter()
        .map(
            |(
                (actor, conversation_id),
                (delivery, as_user_human, override_model, config_model, transcript_path),
            )| {
                let final_delivery = ctx.daemon.ephemeral_delivery(&actor).unwrap_or(delivery);
                let effective_as_user =
                    final_delivery == DesktopDeliveryMode::Push && as_user_human;
                let (as_user_model, as_user_model_source) = if effective_as_user {
                    let (m, src) = resolve_desktop_as_user_model(
                        override_model,
                        config_model,
                        transcript_path.as_deref(),
                        &conversation_id,
                    );
                    (m, Some(src))
                } else {
                    (None, None)
                };
                crate::desktop_pull::SidecarWatchTarget {
                    actor,
                    conversation_id,
                    delivery: final_delivery.as_str().to_owned(),
                    as_user_human: effective_as_user,
                    as_user_model,
                    as_user_model_source,
                }
            },
        )
        .collect()
}

const DESKTOP_GUARD_STARTUP_GRACE_SECS: u64 = 10;

fn handle_desktop_guard(
    ctx: &DesktopIpcContext,
    conversation_id: &str,
    has_pending_async: bool,
) -> Value {
    let cid = conversation_id.trim();
    if cid.is_empty() {
        return json!({"ok": true, "managed": false});
    }
    let Some(hub) = ctx.hub.as_ref() else {
        return json!({"ok": true, "managed": false});
    };
    let target = ctx
        .daemon
        .routes
        .iter()
        .find_map(|r| {
            if !r.spec.mode.is_live() {
                return None;
            }
            match &r.spec.runtime {
                DaemonRuntimeSpec::DesktopPull {
                    delivery,
                    desktop_reply_mode,
                    ..
                } => {
                    let ov = ctx.overrides.get(&r.spec.lane_key);
                    let conv =
                        super::overrides::effective_route_desktop_conversation(r, ov.as_ref())?;
                    conv.eq_ignore_ascii_case(cid).then(|| {
                        (
                            r.bot.actor_key.clone(),
                            false,
                            ctx.daemon.effective_route_delivery(
                                &r.spec.lane_key,
                                &r.bot.actor_key,
                                *delivery,
                            ),
                            ctx.daemon
                                .effective_route_reply_mode(&r.spec.lane_key, *desktop_reply_mode),
                        )
                    })
                }
                _ => None,
            }
        })
        .or_else(|| {
            ctx.clones.list(None, false).into_iter().find_map(|c| {
                if c.status != super::clone::CloneStatus::Active {
                    return None;
                }
                let actor = c.desktop_actor.as_ref()?;
                let conv = super::clone::effective_clone_desktop_conversation_with_overrides(
                    &ctx.daemon,
                    Some(&ctx.overrides),
                    &c,
                )?;
                conv.eq_ignore_ascii_case(cid).then(|| {
                    (
                        actor.clone(),
                        true,
                        super::clone::effective_clone_desktop_delivery(&ctx.daemon, &c),
                        super::clone::effective_clone_desktop_reply_mode(&ctx.daemon, &c),
                    )
                })
            })
        })
        .or_else(|| {
            ctx.daemon
                .hot_enabled_local_peers()
                .into_iter()
                .find_map(|lp| {
                    let ov = ctx
                        .overrides
                        .get(&super::overrides::local_peer_override_key(&lp.actor_key));
                    let conv = super::overrides::effective_local_peer_desktop_conversation(
                        &lp,
                        ov.as_ref(),
                    )?;
                    let eff = ctx
                        .daemon
                        .effective_local_peer_delivery(&lp.actor_key, lp.delivery);
                    let eff_reply = ctx
                        .daemon
                        .effective_local_peer_reply_mode(&lp.actor_key, lp.desktop_reply_mode);
                    conv.eq_ignore_ascii_case(cid)
                        .then_some((lp.actor_key, false, eff, eff_reply))
                })
        });
    let Some((actor, is_clone, delivery, reply_mode)) = target else {
        return json!({"ok": true, "managed": false});
    };
    let st = hub.inspect_desktop_guard(
        &actor,
        has_pending_async,
        crate::live_trace::now_epoch_secs(),
    );
    let startup_grace = ctx.telemetry.uptime_secs() < DESKTOP_GUARD_STARTUP_GRACE_SECS;
    let requires_waiter = !startup_grace
        && delivery == crate::daemon_config::DesktopDeliveryMode::Pull
        && !(hub.is_push_actor(&actor) && hub.is_sidecar_healthy());
    let auto_reply_active = delivery == crate::daemon_config::DesktopDeliveryMode::Push
        && reply_mode == crate::daemon_config::DesktopReplyMode::Auto;
    let unreplied_human_turn = if auto_reply_active {
        None
    } else {
        st.unreplied_human_turn.map(|(msg_id, channel)| {
            json!({
                "msg_id": msg_id,
                "channel": channel,
            })
        })
    };
    json!({
        "ok": true,
        "managed": true,
        "draining": st.draining,
        "startup_grace": startup_grace,
        "actor": actor,
        "is_clone": is_clone,
        "delivery": delivery.as_str(),
        "desktop_reply_mode": reply_mode.as_str(),
        "locale": ctx.daemon.default_locale.code(),
        "requires_waiter": requires_waiter,
        "has_waiter": st.has_waiter,
        "pending_count": st.pending_count,
        "unreplied_human_turn": unreplied_human_turn,
    })
}

fn handle_local_notify(
    ctx: &DesktopIpcContext,
    bot: &str,
    from_opt: Option<&str>,
    text: &str,
    silent: bool,
) -> Result<Value> {
    handle_local_notify_with_header(ctx, bot, from_opt, text, silent, None)
}

pub(crate) fn handle_local_notify_with_header(
    ctx: &DesktopIpcContext,
    bot: &str,
    from_opt: Option<&str>,
    text: &str,
    silent: bool,
    header_override: Option<String>,
) -> Result<Value> {
    if text.trim().is_empty() {
        return Err("missing_text");
    }
    let route = resolve_desktop_target_route(&ctx.daemon, bot, Some("solo"), None)?;
    let from = from_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("local-sentinel");
    let now_epoch = crate::live_trace::now_epoch_secs();
    let synthetic_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(now_epoch.max(1) as u64);

    match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull {
            transcript_path,
            workspace_root,
            ..
        } => {
            let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
            let api = ctx.clients.get(bot).cloned().ok_or("desktop_bot_unknown")?;
            let header_note = if let Some(h) = header_override {
                h
            } else {
                let base_header = if from == "jobs-panel" {
                    ctx.daemon
                        .default_locale
                        .pick(
                            "-# 🔧 Dispatched from `/jobs` troubleshooting panel",
                            "-# 🔧 来自 `/jobs` 一键排查派发",
                        )
                        .to_owned()
                } else {
                    match ctx.daemon.default_locale {
                        crate::i18n::Locale::En => format!("-# 🔔 Wakeup from {from}"),
                        crate::i18n::Locale::ZhCn => format!("-# 🔔 来自 {from} 唤醒"),
                    }
                };
                let subject = crate::live_trace::extract_task_subject(
                    text,
                    workspace_root.as_deref(),
                    crate::live_trace::DEFAULT_TASK_SUBJECT_COLS,
                );
                crate::live_trace::compose_header_note(&base_header, subject.as_deref())
            };
            let item = DesktopQueueItem {
                seq: 0,
                bot: bot.to_owned(),
                lane_key: route.spec.lane_key.clone(),
                guild: ctx.daemon.config.guild.get(),
                channel: route.spec.channel.get(),
                channel_alias: Some("solo".to_owned()),
                msg_id: synthetic_id,
                reference_id: None,
                sender_id: ctx.daemon.config.owner.get(),
                sender_is_bot: false,
                sender_actor: Some(from.to_owned()),
                sender_label: from.to_owned(),
                content: text.to_owned(),
                prompt: format!("[LOCAL_NOTIFY | from={from}]\n\n{text}"),
                is_collab: false,
                deliver_to_home: false,
                chain_root: synthetic_id,
                hop: 0,
                effective_max_hops: 0,
                one_way_wakeup: true,
                received_epoch: now_epoch,
                trace_channel: route.spec.channel.get(),
                trace_card_id: None,
                offline_notified: true,
                ping_owner_on_reply: false,
            };
            let eff_transcript = super::overrides::effective_route_desktop_transcript_path(
                route,
                ctx.overrides.get(&route.spec.lane_key).as_ref(),
            )
            .or_else(|| transcript_path.clone());
            let delivered_now = hub.enqueue_local_notify_traced(
                item,
                api,
                eff_transcript,
                workspace_root.clone(),
                Some(header_note),
            )?;
            Ok(json!({
                "ok": true,
                "bot": bot,
                "mode": "desktop_pull",
                "delivered_now": delivered_now,
                "notify_id": synthetic_id,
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
            let tel = Arc::clone(&ctx.telemetry);
            let queued_guard = tel.enter_queued(&route.spec.lane_key);
            let from_owned = from.to_owned();
            let text_owned = text.to_owned();
            let bot_owned = bot.to_owned();
            let _ = std::thread::Builder::new()
                .name(format!("local-notify-{bot}"))
                .spawn(move || {
                    let lane_key = lane_ctx.route.spec.lane_key.clone();
                    let res = super::turn::execute_local_notify_agy_with_header(
                        &lane_ctx,
                        &tel,
                        Some(queued_guard),
                        synthetic_id,
                        &from_owned,
                        &text_owned,
                        silent,
                        header_override,
                    );
                    tel.record_turn_result(&lane_key, res.is_ok());
                    if let Err(reason) = res {
                        let _ = super::emit(json!({
                            "local_notify_failed": synthetic_id,
                            "bot": bot_owned,
                            "lane": lane_key,
                            "stage": reason,
                        }));
                    }
                })
                .map_err(|_| "notify_spawn_failed")?;
            Ok(json!({
                "ok": true,
                "bot": bot,
                "mode": "headless",
                "dispatched": true,
                "notify_id": synthetic_id,
            }))
        }
    }
}

fn handle_reload(ctx: &Arc<DesktopIpcContext>) -> Value {
    let Some(path) = ctx.daemon.config_path().map(std::path::Path::to_path_buf) else {
        return json!({"ok": false, "error": "reload_config_path_missing"});
    };
    let fresh = match super::check::load_and_compile(&path) {
        Ok(d) => d,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let report = ctx.daemon.apply_hot_reload(&fresh);
    if let Some(hub) = ctx.hub.as_ref() {
        for lp in ctx.daemon.hot_enabled_local_peers() {
            let _ = hub.ensure_queue(&lp.actor_key, &lp.queue_dir);
        }
        let mut sync_actors: std::collections::BTreeSet<String> =
            report.touched_actors.iter().cloned().collect();
        for rec in ctx.clones.list(None, false) {
            if rec.status == super::clone::CloneStatus::Active
                && let Some(actor) = rec.desktop_actor
            {
                sync_actors.insert(actor);
            }
        }
        for actor in &sync_actors {
            super::clone::sync_push_actor_state(ctx, actor);
        }
        hub.notify_sidecar();
    }
    let _ = super::emit(json!({
        "config_reloaded": true,
        "reloaded_fields": report.reloaded_fields,
        "restart_required": report.restart_required,
        "cleared_ephemeral_count": report.cleared_ephemeral_count,
    }));
    super::cockpit::notify_cockpit_dirty();
    super::federation::notify_topology_dirty();
    let push_actors = ctx
        .hub
        .as_ref()
        .map(|h| h.sidecar_status_json()["push_actors"].clone())
        .unwrap_or_else(|| json!([]));
    let active_local = ctx.clones.list(None, false);
    let remote_nodes = ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let aliases = ctx.daemon.hot_ingress_aliases();
    let channel_names = ctx.merged_channel_names_snapshot();
    let name_warnings = super::ingress::lint::lint_all_names(
        &ctx.daemon,
        &active_local,
        &remote_nodes,
        &aliases,
        &channel_names,
    );
    let mut resp = json!({
        "ok": true,
        "reloaded": true,
        "config_path": path,
        "reloaded_fields": report.reloaded_fields,
        "restart_required": report.restart_required,
        "cleared_ephemeral_count": report.cleared_ephemeral_count,
        "push_actors": push_actors,
    });
    if !name_warnings.is_empty() {
        resp["name_warnings"] = json!(name_warnings);
    }
    resp
}

pub(crate) fn handle_ingress_test_header(
    ctx: &DesktopIpcContext,
    header: &str,
    token_id_opt: Option<&str>,
) -> Value {
    use super::ingress::router::{ResolvedIngressTarget, resolve_screen_header_with_remotes_diag};
    let Some(ingress_cfg) = ctx.daemon.config.ingress.as_ref().filter(|c| c.enabled) else {
        return json!({"ok": false, "error": "ingress_disabled"});
    };
    let token = match token_id_opt.map(str::trim).filter(|s| !s.is_empty()) {
        Some(tid) => match ingress_cfg.tokens.iter().find(|t| t.id == tid) {
            Some(t) => t,
            None => {
                return json!({
                    "ok": false,
                    "error": "ingress_token_not_found",
                    "token_id": tid,
                });
            }
        },
        None => match ingress_cfg.tokens.first() {
            Some(t) => t,
            None => return json!({"ok": false, "error": "ingress_tokens_empty"}),
        },
    };
    let remote_nodes = ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let aliases = ctx.daemon.hot_ingress_aliases();
    let channel_names = ctx.merged_channel_names_snapshot();
    let (hit, diag) = resolve_screen_header_with_remotes_diag(
        &ctx.daemon,
        &ctx.clones,
        &remote_nodes,
        &aliases,
        &channel_names,
        token,
        header,
    );
    let target_kind = hit.as_ref().map(|t| match t {
        ResolvedIngressTarget::SoloRoute { .. } => "solo",
        ResolvedIngressTarget::ActiveClone { .. } => "clone",
        ResolvedIngressTarget::RemoteSoloRoute { .. } => "remote_solo",
        ResolvedIngressTarget::RemoteClone { .. } => "remote_clone",
    });
    json!({
        "ok": true,
        "token_id": token.id,
        "matched": hit.is_some(),
        "target_id": hit.as_ref().map(|t| t.target_id_for_response()),
        "target_kind": target_kind,
        "channel_id": hit.as_ref().map(|t| t.channel_id().to_string()),
        "hdr_present": diag.hdr_present,
        "hdr_lines": diag.hdr_lines,
        "hdr_thread": diag.hdr_thread,
        "hdr_hit": diag.hdr_hit,
        "hdr_remote_hint": diag.hdr_remote_hint,
        "remote_clones_seen": diag.remote_clones_seen,
    })
}

fn handle_delivery_set(
    ctx: &Arc<DesktopIpcContext>,
    target_raw: &str,
    delivery_raw: &str,
) -> Value {
    let target = target_raw.trim();
    if target.is_empty() {
        return json!({"ok": false, "error": "missing_target"});
    }
    let Some(mode) = crate::daemon_config::DesktopDeliveryMode::parse(delivery_raw) else {
        return json!({"ok": false, "error": "bad_desktop_delivery"});
    };
    let mut candidates: BTreeMap<String, bool> = BTreeMap::new();
    for route in &ctx.daemon.routes {
        if route.spec.mode == crate::daemon_config::LaneMode::Active
            && let DaemonRuntimeSpec::DesktopPull { conversation, .. } = &route.spec.runtime
        {
            let entry = candidates
                .entry(route.bot.actor_key.clone())
                .or_insert(false);
            *entry |= !conversation.trim().is_empty();
        }
    }
    for lp in ctx.daemon.hot_enabled_local_peers() {
        let entry = candidates.entry(lp.actor_key.clone()).or_insert(false);
        *entry |= lp.effective_conversation().is_some();
    }
    for rec in ctx.clones.list(None, false) {
        if rec.status == super::clone::CloneStatus::Active
            && let Some(ref actor) = rec.desktop_actor
        {
            let entry = candidates.entry(actor.clone()).or_insert(false);
            *entry |=
                super::clone::effective_clone_desktop_conversation(&ctx.daemon, &rec).is_some();
        }
    }

    let mut updated_actors = Vec::new();
    let mut skipped_actors = Vec::new();
    if target == "all" {
        for (actor, has_conv) in candidates {
            if mode == crate::daemon_config::DesktopDeliveryMode::Push && !has_conv {
                skipped_actors.push(actor);
                continue;
            }
            ctx.daemon.set_ephemeral_delivery(&actor, mode);
            updated_actors.push(actor);
        }
    } else {
        let Some(&has_conv) = candidates.get(target) else {
            return json!({"ok": false, "error": "delivery_actor_unknown"});
        };
        if mode == crate::daemon_config::DesktopDeliveryMode::Push && !has_conv {
            return json!({"ok": false, "error": "missing_desktop_conversation"});
        }
        ctx.daemon.set_ephemeral_delivery(target, mode);
        updated_actors.push(target.to_owned());
    }
    for actor in &updated_actors {
        super::clone::sync_push_actor_state(ctx, actor);
    }
    if let Some(hub) = ctx.hub.as_ref() {
        hub.notify_sidecar();
    }
    super::cockpit::notify_cockpit_dirty();
    super::federation::notify_topology_dirty();
    let push_actors = ctx
        .hub
        .as_ref()
        .map(|h| h.sidecar_status_json()["push_actors"].clone())
        .unwrap_or_else(|| json!([]));
    json!({
        "ok": true,
        "ephemeral": true,
        "target": target,
        "delivery": mode.as_str(),
        "updated_actors": updated_actors,
        "skipped_actors": skipped_actors,
        "push_actors": push_actors,
    })
}

fn collect_in_flight_details(ctx: &DesktopIpcContext) -> Vec<Value> {
    let now_epoch = crate::live_trace::now_epoch_secs();
    let trace_entries = super::trace_observer::global_trace_registry()
        .map(|r| r.list())
        .unwrap_or_default();
    let mut out = Vec::new();
    for route in &ctx.daemon.routes {
        let Some(lt) = ctx.telemetry.lanes.get(&route.spec.lane_key) else {
            continue;
        };
        if !lt.is_in_flight() {
            continue;
        }
        let trace = trace_entries
            .iter()
            .filter(|e| {
                e.channel_id == route.spec.channel.get()
                    || e.actor_key == route.spec.lane_key
                    || e.actor_key == route.bot.actor_key
            })
            .max_by_key(|e| (e.started_epoch, e.card_msg_id));
        let started_epoch = lt
            .in_flight_started_epoch()
            .or_else(|| trace.map(|e| e.started_epoch));
        let elapsed_secs = started_epoch
            .map(|s| now_epoch.saturating_sub(s).max(0) as u64)
            .unwrap_or(0);
        let engine = ctx
            .overrides
            .get(&route.spec.lane_key)
            .and_then(|o| o.engine)
            .map(|e| e.as_str())
            .unwrap_or_else(|| match &route.spec.runtime {
                DaemonRuntimeSpec::Agy { .. } => "agy",
                DaemonRuntimeSpec::Codex { .. } => "codex",
                DaemonRuntimeSpec::DesktopPull { .. } => "desktop_pull",
            });
        out.push(json!({
            "id": route.spec.lane_key,
            "kind": "lane",
            "name": ctx.daemon.actor_display_name(&route.bot.actor_key),
            "owner_bot": route.bot.actor_key,
            "engine": engine,
            "elapsed_secs": elapsed_secs,
            "current_step": trace.and_then(|e| e.header_note.clone()),
        }));
    }
    for clone_id in ctx.clones.in_flight_ids() {
        let rec = ctx.clones.get(&clone_id);
        let trace = trace_entries
            .iter()
            .filter(|e| {
                rec.as_ref().is_some_and(|r| e.channel_id == r.thread_id) || e.actor_key == clone_id
            })
            .max_by_key(|e| (e.started_epoch, e.card_msg_id));
        let started_epoch = ctx
            .clones
            .in_flight_started_epoch(&clone_id)
            .or_else(|| trace.map(|e| e.started_epoch));
        let elapsed_secs = started_epoch
            .map(|s| now_epoch.saturating_sub(s).max(0) as u64)
            .unwrap_or(0);
        let engine = ctx
            .overrides
            .get(&clone_id)
            .and_then(|o| o.engine)
            .or_else(|| rec.as_ref().map(|r| r.engine))
            .map(|e| e.as_str())
            .unwrap_or("unknown");
        out.push(json!({
            "id": clone_id,
            "kind": "clone",
            "name": rec.as_ref().map(|r| r.name.clone()).unwrap_or_else(|| clone_id.clone()),
            "owner_bot": rec.as_ref().map(|r| r.owner_bot.clone()).unwrap_or_default(),
            "engine": engine,
            "elapsed_secs": elapsed_secs,
            "current_step": trace.and_then(|e| e.header_note.clone()),
        }));
    }
    if let Some(hub) = ctx.hub.as_ref() {
        for item in hub.in_flight_items() {
            let trace = trace_entries
                .iter()
                .filter(|e| {
                    (item.trace_channel != 0 && e.channel_id == item.trace_channel)
                        || e.actor_key == item.bot
                })
                .max_by_key(|e| (e.started_epoch, e.card_msg_id));
            let elapsed_secs = now_epoch.saturating_sub(item.received_epoch).max(0) as u64;
            out.push(json!({
                "id": item.bot,
                "kind": "desktop",
                "name": ctx.daemon.actor_display_name(&item.bot),
                "owner_bot": item.bot,
                "engine": "desktop_pull",
                "elapsed_secs": elapsed_secs,
                "current_step": trace.and_then(|e| e.header_note.clone()),
            }));
        }
    }
    out
}

fn handle_drain(
    ctx: &Arc<DesktopIpcContext>,
    timeout_secs: Option<u64>,
    wait_idle_secs: Option<u64>,
    cancel: bool,
    headless_only: bool,
) -> Value {
    if cancel {
        ctx.telemetry.set_draining(false);
        ctx.telemetry.bump_resume_catchup();
        if let Some(hub) = ctx.hub.as_ref() {
            hub.set_draining(false);
            hub.deliver_pending_on_undrain();
        }
        let _ = super::emit(json!({"draining": false, "reason": "cancelled"}));
        return json!({
            "ok": true,
            "draining": false,
            "cancelled": true,
            "in_flight_details": [],
        });
    }
    let start = std::time::Instant::now();
    // Phase A (zero-freeze): keep `draining = false` while waiting for active work to settle,
    // then atomically latch `draining = true` under `drain_latch` the instant all counts hit 0.
    if let Some(wait_secs) = wait_idle_secs {
        let wait_limit = Duration::from_secs(wait_secs.clamp(1, 3600));
        let mut latched = false;
        while !latched {
            let idle_gen = super::telemetry::work_idle_gen();
            let snapshot = {
                let _latch = ctx.telemetry.lock_drain_latch();
                let (queued, lanes, clones_busy, desktop_busy) =
                    ctx.telemetry
                        .active_work_summary(&ctx.daemon, &ctx.clones, ctx.hub.as_deref());
                if queued == 0
                    && lanes.is_empty()
                    && clones_busy.is_empty()
                    && (headless_only || desktop_busy.is_empty())
                {
                    ctx.telemetry.set_draining(true);
                    if let Some(hub) = ctx.hub.as_ref() {
                        hub.set_draining(true);
                    }
                    latched = true;
                    None
                } else {
                    Some((queued, lanes, clones_busy, desktop_busy))
                }
            };
            if latched {
                break;
            }
            if let Some((queued, lanes, clones_busy, desktop_busy)) = snapshot
                && (start.elapsed() >= wait_limit
                    || ctx.stopping.load(std::sync::atomic::Ordering::Acquire))
            {
                let waited_ms = start.elapsed().as_millis() as u64;
                let details = collect_in_flight_details(ctx);
                let _ = super::emit(json!({
                    "drained": false,
                    "reason": "wait_idle_timeout",
                    "headless_only": headless_only,
                    "in_flight_lanes": lanes,
                    "in_flight_clones": clones_busy,
                    "desktop_in_flight": desktop_busy,
                }));
                return json!({
                    "ok": false,
                    "drained": false,
                    "draining": ctx.telemetry.is_draining(),
                    "headless_only": headless_only,
                    "error": "drain_wait_idle_timeout",
                    "waited_ms": waited_ms,
                    "queued": queued,
                    "in_flight_lanes": lanes,
                    "in_flight_clones": clones_busy,
                    "desktop_in_flight": desktop_busy,
                    "in_flight_details": details,
                });
            }
            super::telemetry::wait_work_idle_signal(idle_gen, Duration::from_millis(250));
        }
        let (queued, lanes, clones_busy, desktop_busy) =
            ctx.telemetry
                .active_work_summary(&ctx.daemon, &ctx.clones, ctx.hub.as_deref());
        if queued == 0
            && lanes.is_empty()
            && clones_busy.is_empty()
            && (headless_only || desktop_busy.is_empty())
        {
            let waited_ms = start.elapsed().as_millis() as u64;
            let _ = super::emit(json!({
                "drained": true,
                "waited_ms": waited_ms,
                "wait_idle": true,
                "headless_only": headless_only,
            }));
            return json!({
                "ok": true,
                "drained": true,
                "draining": true,
                "headless_only": headless_only,
                "waited_ms": waited_ms,
                "queued": 0,
                "in_flight_lanes": [],
                "in_flight_clones": [],
                "desktop_in_flight": desktop_busy,
                "in_flight_details": [],
            });
        }
    }
    let limit = Duration::from_secs(timeout_secs.unwrap_or(180).clamp(1, 600));
    ctx.telemetry.set_draining(true);
    if let Some(hub) = ctx.hub.as_ref() {
        hub.set_draining(true);
    }
    let _ = super::emit(json!({
        "draining": true,
        "timeout_secs": limit.as_secs(),
        "headless_only": headless_only,
    }));
    let phase_b_start = std::time::Instant::now();
    loop {
        let idle_gen = super::telemetry::work_idle_gen();
        let (queued, lanes, clones_busy, desktop_busy) =
            ctx.telemetry
                .active_work_summary(&ctx.daemon, &ctx.clones, ctx.hub.as_deref());
        if queued == 0
            && lanes.is_empty()
            && clones_busy.is_empty()
            && (headless_only || desktop_busy.is_empty())
        {
            let waited_ms = start.elapsed().as_millis() as u64;
            let _ = super::emit(json!({
                "drained": true,
                "waited_ms": waited_ms,
                "headless_only": headless_only,
            }));
            return json!({
                "ok": true,
                "drained": true,
                "draining": true,
                "headless_only": headless_only,
                "waited_ms": waited_ms,
                "queued": 0,
                "in_flight_lanes": [],
                "in_flight_clones": [],
                "desktop_in_flight": desktop_busy,
                "in_flight_details": [],
            });
        }
        if phase_b_start.elapsed() >= limit
            || ctx.stopping.load(std::sync::atomic::Ordering::Acquire)
        {
            let waited_ms = start.elapsed().as_millis() as u64;
            let details = collect_in_flight_details(ctx);
            if !ctx.stopping.load(std::sync::atomic::Ordering::Acquire) {
                ctx.telemetry.set_draining(false);
                ctx.telemetry.bump_resume_catchup();
                if let Some(hub) = ctx.hub.as_ref() {
                    hub.set_draining(false);
                    hub.deliver_pending_on_undrain();
                }
            }
            let _ = super::emit(json!({
                "drained": false,
                "reason": "timeout",
                "headless_only": headless_only,
                "in_flight_lanes": lanes,
                "in_flight_clones": clones_busy,
                "desktop_in_flight": desktop_busy,
            }));
            return json!({
                "ok": false,
                "drained": false,
                "draining": ctx.telemetry.is_draining(),
                "headless_only": headless_only,
                "error": "drain_timeout",
                "waited_ms": waited_ms,
                "queued": queued,
                "in_flight_lanes": lanes,
                "in_flight_clones": clones_busy,
                "desktop_in_flight": desktop_busy,
                "in_flight_details": details,
            });
        }
        super::telemetry::wait_work_idle_signal(idle_gen, Duration::from_millis(200));
    }
}

fn handle_shutdown(ctx: &Arc<DesktopIpcContext>, grace_secs: Option<u64>) -> Value {
    let effective_grace = grace_secs.unwrap_or(12).clamp(0, 60);
    ctx.telemetry.request_shutdown(effective_grace);
    if let Some(hub) = ctx.hub.as_ref() {
        hub.set_draining(true);
    }
    let _ = super::emit(json!({
        "shutdown_requested": "ipc",
        "grace_secs": effective_grace,
    }));
    json!({
        "ok": true,
        "stopping": true,
        "draining": true,
        "grace_secs": effective_grace,
    })
}

fn resolve_sidecar_metadata_conversation(
    ctx: &DesktopIpcContext,
    target_raw: &str,
) -> Option<String> {
    let target = target_raw.trim();
    if target.is_empty() {
        return None;
    }
    if target.len() == 36
        && target.as_bytes().get(8).copied() == Some(b'-')
        && crate::neon::NeonRoot::valid_id(target)
    {
        return Some(target.to_owned());
    }
    if let Some(rec) = ctx
        .clones
        .get(target)
        .filter(|r| r.status == super::clone::CloneStatus::Active && r.desktop_actor.is_some())
        .or_else(|| {
            ctx.clones
                .find_active_by_desktop_actor(target)
                .into_iter()
                .next()
        })
        && let Some(conv) = super::clone::effective_clone_desktop_conversation_with_overrides(
            &ctx.daemon,
            Some(&ctx.overrides),
            &rec,
        )
    {
        return Some(conv);
    }
    if let Some(route) = ctx
        .daemon
        .routes
        .iter()
        .find(|r| {
            r.spec.mode.is_live()
                && matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
                && r.spec.lane_key == target
        })
        .or_else(|| {
            ctx.daemon.routes.iter().find(|r| {
                r.spec.mode.is_live()
                    && matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
                    && r.bot.actor_key == target
            })
        })
    {
        let ov = ctx.overrides.get(&route.spec.lane_key);
        if let Some(conv) =
            super::overrides::effective_route_desktop_conversation(route, ov.as_ref())
        {
            return Some(conv);
        }
    }
    if let Some(lp) = ctx.daemon.hot_local_peer(target).filter(|p| p.enabled) {
        let ov = ctx
            .overrides
            .get(&super::overrides::local_peer_override_key(&lp.actor_key));
        return super::overrides::effective_local_peer_desktop_conversation(&lp, ov.as_ref());
    }
    None
}

pub(crate) fn handle_sidecar_metadata(ctx: &Arc<DesktopIpcContext>, target: &str) -> Value {
    let Some(hub) = ctx.hub.as_ref() else {
        return json!({"ok": false, "error": "desktop_hub_missing"});
    };
    if !hub.is_sidecar_healthy() {
        return json!({"ok": false, "error": "sidecar_offline"});
    }
    let Some(conversation_id) = resolve_sidecar_metadata_conversation(ctx, target) else {
        return json!({"ok": false, "error": "conversation_not_found"});
    };
    let conv = match hub.execute_sidecar_command(
        crate::desktop_pull::SidecarCommandKind::GetConversation {
            conversation_id: conversation_id.clone(),
        },
        Duration::from_secs(10),
    ) {
        Ok(v) => v,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let meta = match hub.execute_sidecar_command(
        crate::desktop_pull::SidecarCommandKind::GetConversationMetadata {
            conversation_id: conversation_id.clone(),
        },
        Duration::from_secs(10),
    ) {
        Ok(v) => v,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    json!({
        "ok": true,
        "target": target.trim(),
        "conversation_id": conversation_id,
        "conversation": conv,
        "metadata": meta,
    })
}

enum DesktopRotateTarget {
    Route {
        lane_key: String,
        siblings: Vec<String>,
        actor: String,
        display_name: String,
        old_conv: String,
        old_tp: Option<PathBuf>,
        configured_model: Option<String>,
    },
    Clone {
        clone_id: String,
        actor: String,
        display_name: String,
        old_conv: String,
        old_tp: Option<PathBuf>,
        configured_model: Option<String>,
    },
    LocalPeer {
        actor: String,
        display_name: String,
        old_conv: String,
        old_tp: Option<PathBuf>,
        configured_model: Option<String>,
    },
}

fn rotate_desktop_target(
    ctx: &Arc<DesktopIpcContext>,
    target: DesktopRotateTarget,
    engine_arg: Option<&str>,
    model_opt: Option<&str>,
    title_opt: Option<&str>,
    handoff_opt: Option<&str>,
    archive_old: bool,
) -> Value {
    if engine_arg.is_some_and(|s| !s.trim().is_empty()) {
        return json!({"ok": false, "error": "desktop_engine_fixed"});
    }
    let Some(hub) = ctx.hub.as_ref() else {
        return json!({"ok": false, "error": "desktop_hub_missing"});
    };
    if !hub.is_sidecar_healthy() {
        return json!({"ok": false, "error": "sidecar_offline"});
    }
    let (lock_scope, lock_key, actor, display_name, old_conv, old_tp, configured_model) =
        match &target {
            DesktopRotateTarget::Route {
                actor,
                display_name,
                old_conv,
                old_tp,
                configured_model,
                ..
            } => (
                "bot",
                actor.clone(),
                actor.clone(),
                display_name.clone(),
                old_conv.clone(),
                old_tp.clone(),
                configured_model.clone(),
            ),
            DesktopRotateTarget::Clone {
                clone_id,
                actor,
                display_name,
                old_conv,
                old_tp,
                configured_model,
            } => (
                "clone",
                clone_id.clone(),
                actor.clone(),
                display_name.clone(),
                old_conv.clone(),
                old_tp.clone(),
                configured_model.clone(),
            ),
            DesktopRotateTarget::LocalPeer {
                actor,
                display_name,
                old_conv,
                old_tp,
                configured_model,
            } => (
                "local_peer",
                actor.clone(),
                actor.clone(),
                display_name.clone(),
                old_conv.clone(),
                old_tp.clone(),
                configured_model.clone(),
            ),
        };
    let Some(_lock_guard) = ctx.conv_locks.try_lock(lock_scope, &lock_key) else {
        return json!({"ok": false, "error": "session_busy"});
    };
    if hub.in_flight(&actor).is_some()
        || hub.has_active_trace(&actor)
        || hub.is_actor_running_authoritative(&actor)
    {
        return json!({"ok": false, "error": "session_busy"});
    }

    let prev_info = hub
        .execute_sidecar_command(
            crate::desktop_pull::SidecarCommandKind::GetConversation {
                conversation_id: old_conv.to_owned(),
            },
            Duration::from_secs(6),
        )
        .ok();
    let project_id = prev_info
        .as_ref()
        .and_then(|v| v.get("project_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let environment_id = prev_info
        .as_ref()
        .and_then(|v| v.get("environment_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let existing_title = prev_info
        .as_ref()
        .and_then(|v| v.get("title"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned);
    let new_title = title_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or(existing_title)
        .unwrap_or_else(|| display_name.to_owned());

    let mut prompt = format!(
        "{} | kind=session_rotate | actor={actor} | previous={old_conv}]\n\
This is a lossless session rotation for BatonBird desktop actor `{actor}`. \
Previous conversation `{old_conv}` is preserved read-only",
        super::sidecar::BOOTSTRAP_PROMPT_MARKER
    );
    if let Some(ref tp) = old_tp {
        prompt.push_str(&format!(" at `{}`", tp.display()));
    }
    prompt.push_str(".\n");
    if let Some(handoff) = handoff_opt.map(str::trim).filter(|s| !s.is_empty()) {
        prompt.push_str("\n**Handoff Notes**\n");
        prompt.push_str(handoff);
        prompt.push('\n');
    }
    prompt.push_str(
        "\nAcknowledge silently by replying `[SILENT]` and finish this turn directly without running `batonbird wait`.",
    );

    let effective_create_model = model_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            configured_model
                .as_deref()
                .map(str::trim)
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                .map(str::to_owned)
        });
    let rotate_expected_label = effective_create_model
        .as_deref()
        .and_then(|m| super::model_badge::format_agy_badge_model(m, None));
    let rotate_had_explicit_model = model_opt.is_some_and(|s| !s.trim().is_empty());

    let created = match hub.execute_sidecar_command(
        crate::desktop_pull::SidecarCommandKind::CreateConversation {
            project_id,
            environment_id,
            title: Some(new_title.clone()),
            tags: vec![
                "batonbird".to_owned(),
                "rotated".to_owned(),
                format!("actor:{actor}"),
            ],
            model: effective_create_model,
            prompt,
        },
        Duration::from_secs(25),
    ) {
        Ok(v) => v,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let Some(new_conv_id) = created
        .get("conversation_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| crate::neon::NeonRoot::valid_id(s))
        .map(str::to_owned)
    else {
        return json!({"ok": false, "error": "desktop_conversation_create_failed"});
    };
    let new_tp = crate::platform::paths::user_home_dir()
        .and_then(|h| super::context_tokens::agy_desktop_transcript_path(&h, &new_conv_id));

    let persist_res = match &target {
        DesktopRotateTarget::Route { siblings, .. } => {
            ctx.overrides
                .set_desktop_conversation(siblings, &new_conv_id, new_tp.clone())
        }
        DesktopRotateTarget::Clone { clone_id, .. } => ctx
            .clones
            .rotate_desktop_conversation(clone_id, &new_conv_id, new_tp.clone())
            .map(|(p, _)| p),
        DesktopRotateTarget::LocalPeer { actor, .. } => ctx.overrides.set_desktop_conversation(
            &[super::overrides::local_peer_override_key(actor)],
            &new_conv_id,
            new_tp.clone(),
        ),
    };
    if let Err(e) = persist_res {
        return json!({"ok": false, "error": e});
    }

    let old_conversation_archived = if archive_old {
        hub.execute_sidecar_command(
            crate::desktop_pull::SidecarCommandKind::UpdateConversation {
                conversation_id: old_conv.to_owned(),
                title: None,
                archived: Some(true),
            },
            Duration::from_secs(6),
        )
        .is_ok()
    } else {
        false
    };
    hub.notify_sidecar();

    match target {
        DesktopRotateTarget::Route {
            lane_key, actor, ..
        } => {
            if rotate_had_explicit_model {
                super::model_badge::record_intentional_switch(
                    &format!("route:{lane_key}"),
                    rotate_expected_label.as_deref(),
                );
            }
            let _ = super::emit(json!({
                "session_rotated": lane_key,
                "bot": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "old_conversation_archived": old_conversation_archived,
            }));
            json!({
                "ok": true,
                "kind": "desktop_route",
                "lane_key": lane_key,
                "bot": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "title": new_title,
                "transcript_path": new_tp,
                "next_turn_fresh": false,
                "old_session_preserved": true,
                "old_conversation_archived": old_conversation_archived,
            })
        }
        DesktopRotateTarget::Clone {
            clone_id, actor, ..
        } => {
            if rotate_had_explicit_model {
                super::model_badge::record_intentional_switch(
                    &format!("clone:{clone_id}"),
                    rotate_expected_label.as_deref(),
                );
            }
            let _ = super::emit(json!({
                "session_rotated": clone_id,
                "clone_id": clone_id,
                "actor": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "old_conversation_archived": old_conversation_archived,
            }));
            json!({
                "ok": true,
                "kind": "desktop_clone",
                "clone_id": clone_id,
                "actor": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "title": new_title,
                "transcript_path": new_tp,
                "next_turn_fresh": false,
                "old_session_preserved": true,
                "old_conversation_archived": old_conversation_archived,
            })
        }
        DesktopRotateTarget::LocalPeer { actor, .. } => {
            let _ = super::emit(json!({
                "session_rotated": actor,
                "actor": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "old_conversation_archived": old_conversation_archived,
            }));
            json!({
                "ok": true,
                "kind": "desktop_local_peer",
                "actor": actor,
                "engine": "agy-desktop",
                "previous_session_id": old_conv,
                "new_session_id": new_conv_id,
                "title": new_title,
                "transcript_path": new_tp,
                "next_turn_fresh": false,
                "old_session_preserved": true,
                "old_conversation_archived": old_conversation_archived,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_session_rotate(
    ctx: &Arc<DesktopIpcContext>,
    target_raw: &str,
    engine_arg: Option<&str>,
    model_opt: Option<&str>,
    title_opt: Option<&str>,
    handoff_opt: Option<&str>,
    archive_old: bool,
) -> Value {
    let target = target_raw.trim();
    if target.is_empty() {
        return json!({"ok": false, "error": "missing_target"});
    }
    let parsed_engine = match engine_arg.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => match super::engines::ActiveEngine::parse(raw) {
            Some(e) => Some(e),
            None => return json!({"ok": false, "error": "invalid_engine"}),
        },
        None => None,
    };

    // Match live routes first: exact lane_key, or bot_actor preferring PrivateSolo.
    let matched_route = ctx
        .daemon
        .routes
        .iter()
        .find(|r| r.spec.mode.is_live() && r.spec.lane_key == target)
        .or_else(|| {
            ctx.daemon
                .routes
                .iter()
                .find(|r| {
                    r.spec.mode.is_live()
                        && r.bot.actor_key == target
                        && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                })
                .or_else(|| {
                    ctx.daemon
                        .routes
                        .iter()
                        .find(|r| r.spec.mode.is_live() && r.bot.actor_key == target)
                })
        });

    if let Some(route) = matched_route {
        if let DaemonRuntimeSpec::DesktopPull { desktop_model, .. } = &route.spec.runtime {
            let ov = ctx.overrides.get(&route.spec.lane_key);
            let Some(old_conv) =
                super::overrides::effective_route_desktop_conversation(route, ov.as_ref())
            else {
                return json!({"ok": false, "error": "desktop_missing_conversation"});
            };
            let old_tp =
                super::overrides::effective_route_desktop_transcript_path(route, ov.as_ref());
            let siblings = super::overrides::sibling_lane_keys(&ctx.daemon, route);
            let display_name = ctx.daemon.actor_display_name(&route.bot.actor_key);
            let configured_model = {
                let ov_model = ov.as_ref().and_then(|o| {
                    o.model
                        .as_deref()
                        .map(str::trim)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(|m| (m, o.updated_epoch))
                });
                let cfg_model = ctx
                    .daemon
                    .effective_route_desktop_model(&route.spec.lane_key, desktop_model.as_deref());
                let old_obs = old_tp
                    .as_deref()
                    .and_then(crate::desktop_pull::read_latest_transcript_model_observation);
                resolve_desktop_effective_model(ov_model, cfg_model.as_deref(), old_obs.as_ref()).0
            };
            return rotate_desktop_target(
                ctx,
                DesktopRotateTarget::Route {
                    lane_key: route.spec.lane_key.clone(),
                    siblings,
                    actor: route.bot.actor_key.clone(),
                    display_name,
                    old_conv,
                    old_tp,
                    configured_model,
                },
                engine_arg,
                model_opt,
                title_opt,
                handoff_opt,
                archive_old,
            );
        }
        if archive_old || handoff_opt.is_some() {
            return json!({"ok": false, "error": "desktop_only_flag"});
        }
        let ov = ctx.overrides.get(&route.spec.lane_key);
        let active_engine = parsed_engine
            .unwrap_or_else(|| super::overrides::effective_engine_for_route(route, ov.as_ref()));
        let Some(_lock_guard) = ctx.conv_locks.try_lock("bot", &route.bot.actor_key) else {
            return json!({"ok": false, "error": "session_busy"});
        };
        if ctx
            .telemetry
            .lanes
            .get(&route.spec.lane_key)
            .is_some_and(super::telemetry::LaneTelemetry::is_in_flight)
        {
            return json!({"ok": false, "error": "session_busy"});
        }
        let configured_prev = if ov
            .as_ref()
            .is_some_and(|o| o.fresh_engines.contains(active_engine.as_str()))
        {
            None
        } else {
            match (active_engine, &route.spec.runtime) {
                (
                    super::engines::ActiveEngine::Agy,
                    DaemonRuntimeSpec::Agy { conversation, .. },
                ) => super::overrides::clean_session_id(conversation).map(str::to_owned),
                (
                    super::engines::ActiveEngine::Codex,
                    DaemonRuntimeSpec::Codex {
                        session_id: Some(s),
                        ..
                    },
                ) => super::overrides::clean_session_id(s).map(str::to_owned),
                _ => None,
            }
        };
        let siblings = super::overrides::sibling_lane_keys(&ctx.daemon, route);
        ctx.session_pool.evict_scope(&route.bot.actor_key);
        let ov_prev = match ctx
            .overrides
            .rotate_engine_session(&siblings, active_engine)
        {
            Ok(prev) => prev,
            Err(e) => return json!({"ok": false, "error": e}),
        };
        let previous_session_id = ov_prev.or(configured_prev);
        let _ = super::emit(json!({
            "session_rotated": route.spec.lane_key,
            "bot": route.bot.actor_key,
            "engine": active_engine.as_str(),
            "previous_session_id": previous_session_id,
        }));
        return json!({
            "ok": true,
            "kind": "route",
            "lane_key": route.spec.lane_key,
            "bot": route.bot.actor_key,
            "engine": active_engine.as_str(),
            "previous_session_id": previous_session_id,
            "next_turn_fresh": true,
            "old_session_preserved": true,
        });
    }

    if let Some(clone) = ctx.clones.get(target) {
        if clone.status == super::clone::CloneStatus::Archived {
            return json!({"ok": false, "error": "clone_archived"});
        }
        if clone.status == super::clone::CloneStatus::Standby {
            return json!({"ok": false, "error": "clone_standby"});
        }
        if let Some(ref actor) = clone.desktop_actor {
            let Some(old_conv) = super::clone::effective_clone_desktop_conversation_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                &clone,
            ) else {
                return json!({"ok": false, "error": "desktop_missing_conversation"});
            };
            let old_tp = super::clone::resolve_clone_desktop_meta_with_overrides(
                &ctx.daemon,
                Some(&ctx.overrides),
                &clone,
            )
            .and_then(|(_, tp, _)| tp);
            let configured_model = {
                let ov = ctx.overrides.get(&clone.clone_id);
                let ov_model = ov.as_ref().and_then(|o| {
                    o.model
                        .as_deref()
                        .map(str::trim)
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .map(|m| (m, o.updated_epoch))
                });
                let cfg_model = clone
                    .model
                    .as_deref()
                    .filter(|m| crate::neon::is_valid_desktop_model(m))
                    .map(str::to_owned)
                    .or_else(|| {
                        ctx.daemon
                            .hot_local_peer(actor)
                            .and_then(|lp| lp.desktop_model)
                            .filter(|m| crate::neon::is_valid_desktop_model(m))
                    });
                let old_obs = old_tp
                    .as_deref()
                    .and_then(crate::desktop_pull::read_latest_transcript_model_observation);
                resolve_desktop_effective_model(ov_model, cfg_model.as_deref(), old_obs.as_ref()).0
            };
            return rotate_desktop_target(
                ctx,
                DesktopRotateTarget::Clone {
                    clone_id: clone.clone_id.clone(),
                    actor: actor.clone(),
                    display_name: clone.name.clone(),
                    old_conv,
                    old_tp,
                    configured_model,
                },
                engine_arg,
                model_opt,
                title_opt,
                handoff_opt,
                archive_old,
            );
        }
        if archive_old || handoff_opt.is_some() {
            return json!({"ok": false, "error": "desktop_only_flag"});
        }
        if ctx.clones.is_in_flight(&clone.clone_id) {
            return json!({"ok": false, "error": "session_busy"});
        }
        let Some(_lock_guard) = ctx.conv_locks.try_lock("clone", &clone.clone_id) else {
            return json!({"ok": false, "error": "session_busy"});
        };
        let ov = ctx.overrides.get(&clone.clone_id);
        let active_engine = parsed_engine
            .or_else(|| ov.as_ref().and_then(|o| o.engine))
            .unwrap_or(clone.engine);
        ctx.session_pool.evict_scope(&clone.clone_id);
        let clone_prev = match ctx
            .clones
            .clear_engine_session(&clone.clone_id, active_engine)
        {
            Ok(prev) => prev,
            Err(e) => return json!({"ok": false, "error": e}),
        };
        let ov_prev = match ctx
            .overrides
            .rotate_engine_session(std::slice::from_ref(&clone.clone_id), active_engine)
        {
            Ok(prev) => prev,
            Err(e) => return json!({"ok": false, "error": e}),
        };
        let previous_session_id = ov_prev.or(clone_prev);
        let _ = super::emit(json!({
            "session_rotated": clone.clone_id,
            "clone_id": clone.clone_id,
            "engine": active_engine.as_str(),
            "previous_session_id": previous_session_id,
        }));
        return json!({
            "ok": true,
            "kind": "clone",
            "clone_id": clone.clone_id,
            "engine": active_engine.as_str(),
            "previous_session_id": previous_session_id,
            "next_turn_fresh": true,
            "old_session_preserved": true,
        });
    }

    if let Some(lp) = ctx.daemon.hot_local_peer(target).filter(|p| p.enabled) {
        let ov = ctx
            .overrides
            .get(&super::overrides::local_peer_override_key(&lp.actor_key));
        let Some(old_conv) =
            super::overrides::effective_local_peer_desktop_conversation(&lp, ov.as_ref())
        else {
            return json!({"ok": false, "error": "desktop_missing_conversation"});
        };
        let old_tp =
            super::overrides::effective_local_peer_desktop_transcript_path(&lp, ov.as_ref());
        let display_name = lp
            .display_name
            .clone()
            .unwrap_or_else(|| lp.actor_key.clone());
        let configured_model = {
            let ov_model = ov.as_ref().and_then(|o| {
                o.model
                    .as_deref()
                    .map(str::trim)
                    .filter(|m| crate::neon::is_valid_desktop_model(m))
                    .map(|m| (m, o.updated_epoch))
            });
            let cfg_model = ctx
                .daemon
                .effective_local_peer_desktop_model(&lp.actor_key, lp.desktop_model.as_deref());
            let old_obs = old_tp
                .as_deref()
                .and_then(crate::desktop_pull::read_latest_transcript_model_observation);
            resolve_desktop_effective_model(ov_model, cfg_model.as_deref(), old_obs.as_ref()).0
        };
        return rotate_desktop_target(
            ctx,
            DesktopRotateTarget::LocalPeer {
                actor: lp.actor_key,
                display_name,
                old_conv,
                old_tp,
                configured_model,
            },
            engine_arg,
            model_opt,
            title_opt,
            handoff_opt,
            archive_old,
        );
    }

    json!({"ok": false, "error": "session_target_unknown"})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::{DaemonConfig, ValidatedDaemon};

    fn make_ctx(dir: &std::path::Path) -> Arc<DesktopIpcContext> {
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "bot-a", "bot": 10, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
            ],
            "routes": [
                {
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
                        "models": ["neon"]
                    }
                },
                {
                    "lane_key": "bot-d-solo",
                    "channel": 200,
                    "bot_actor": "bot-d",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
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
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
        let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        ));
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        telemetry.advance_uptime_for_test(DESKTOP_GUARD_STARTUP_GRACE_SECS);
        Arc::new(DesktopIpcContext {
            daemon,
            hub: None,
            telemetry,
            socket_path: dir.join("test.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones,
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides,
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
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
        })
    }

    #[test]
    fn handle_session_rotate_covers_route_busy_desktop_clone_and_unknown() {
        let dir = std::env::temp_dir().join(format!("batonbird-sess-rot-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let ctx = make_ctx(&dir);

        // Unknown target and invalid engine fail closed.
        assert_eq!(
            handle_session_rotate(&ctx, "missing", None, None, None, None, false)["error"],
            "session_target_unknown"
        );
        assert_eq!(
            handle_session_rotate(&ctx, "bot-a", Some("nope"), None, None, None, false)["error"],
            "invalid_engine"
        );
        // Desktop pull route fails closed when no Sidecar is connected.
        assert_eq!(
            handle_session_rotate(&ctx, "bot-d", None, None, None, None, false)["error"],
            "desktop_hub_missing"
        );
        // Busy lock rejected fail-closed.
        {
            let _held = ctx.conv_locks.try_lock("bot", "bot-a").unwrap();
            assert_eq!(
                handle_session_rotate(&ctx, "bot-a", None, None, None, None, false)["error"],
                "session_busy"
            );
        }
        // Desktop-only flags rejected on headless route.
        assert_eq!(
            handle_session_rotate(&ctx, "bot-a", None, None, None, None, true)["error"],
            "desktop_only_flag"
        );
        // Headless route rotates cleanly, preserves other engines, sets fresh_engines.
        ctx.overrides
            .record_engine_session(
                &["bot-a-solo".to_owned()],
                super::super::engines::ActiveEngine::Codex,
                Some("keep-codex"),
            )
            .unwrap();
        let ok_route = handle_session_rotate(&ctx, "bot-a", Some("agy"), None, None, None, false);
        assert_eq!(ok_route["ok"], true);
        assert_eq!(ok_route["kind"], "route");
        assert_eq!(
            ok_route["previous_session_id"],
            "11111111-2222-3333-4444-555555555555"
        );
        assert_eq!(ok_route["next_turn_fresh"], true);
        let ov = ctx.overrides.get("bot-a-solo").unwrap();
        assert!(ov.fresh_engines.contains("agy"));
        assert_eq!(
            ov.engine_sessions.get("codex").map(String::as_str),
            Some("keep-codex")
        );

        // Active clone rotates cleanly and clears clones.json + overrides.
        let mut sessions = BTreeMap::new();
        sessions.insert("agy".to_owned(), "clone-old-agy".to_owned());
        ctx.clones
            .insert(super::super::clone::CloneRecord {
                clone_id: "c-1".to_owned(),
                owner_bot: "bot-a".to_owned(),
                thread_id: 999,
                name: "Test".to_owned(),
                engine: super::super::engines::ActiveEngine::Agy,
                model: None,
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
                status: super::super::clone::CloneStatus::Active,
                engine_sessions: sessions,
                last_active_engine: Some(super::super::engines::ActiveEngine::Agy),
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: std::collections::BTreeSet::new(),
                linked_roots: std::collections::BTreeSet::new(),
                created_epoch: 100,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: None,
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: true,
                parent_channel: 100,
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
        let ok_clone = handle_session_rotate(&ctx, "c-1", None, None, None, None, false);
        assert_eq!(ok_clone["ok"], true);
        assert_eq!(ok_clone["kind"], "clone");
        assert_eq!(ok_clone["previous_session_id"], "clone-old-agy");
        let rec = ctx.clones.get("c-1").unwrap();
        assert!(!rec.engine_sessions.contains_key("agy"));
        assert!(!rec.pending_fork);
        assert!(
            ctx.overrides
                .get("c-1")
                .unwrap()
                .fresh_engines
                .contains("agy")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn desktop_send_enforces_l1_l2_l3_and_closes_active_explicit_trace() {
        use std::io::Read as _;
        use std::sync::atomic::Ordering;
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };
        let dir = std::env::temp_dir().join(format!("batonbird-ipc-badge-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let posts = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let seq = Arc::new(std::sync::atomic::AtomicU64::new(600));
        struct MockBadgeDiscord(
            Arc<std::sync::Mutex<Vec<Value>>>,
            Arc<std::sync::atomic::AtomicU64>,
        );
        impl Middleware for MockBadgeDiscord {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().to_string();
                let path = req.uri().path().to_owned();
                let body = match (method.as_str(), path.as_str()) {
                    ("GET", "/api/v10/users/@me") => json!({"id":"20","bot":true}),
                    ("GET", "/api/v10/guilds/3") => {
                        json!({"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]})
                    }
                    ("GET", "/api/v10/guilds/3/members/20") => {
                        json!({"user":{"id":"20","bot":true},"roles":[]})
                    }
                    ("GET", "/api/v10/channels/200") => json!({
                        "id":"200","guild_id":"3","type":0,
                        "permission_overwrites":[
                            {"id":"3","type":0,"deny":"1024","allow":"0"},
                            {"id":"1","type":1,"allow":"1024","deny":"0"},
                            {"id":"20","type":1,"allow":"68608","deny":"0"}
                        ]
                    }),
                    ("GET", "/api/v10/channels/200/messages/500") => json!({
                        "channel_id":"200","id":"500","content":"hi","author":{"id":"1"},"type":0,
                        "timestamp":"now","tts":false,"mention_everyone":false,
                        "attachments":[],"embeds":[],"edited_timestamp":null,"flags":0
                    }),
                    ("POST", "/api/v10/channels/200/messages") => {
                        let mut buf = Vec::new();
                        let _ = req.into_body().into_reader().read_to_end(&mut buf);
                        let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                        self.0.lock().unwrap().push(payload.clone());
                        let id = self.1.fetch_add(1, Ordering::AcqRel);
                        json!({
                            "channel_id":"200","id":id.to_string(),"author":{"id":"20","bot":true},
                            "content":payload["content"],"type": if payload.get("message_reference").is_some() { 19 } else { 0 },
                            "flags":payload["flags"],"timestamp":"now","tts":false,"mention_everyone":false,
                            "attachments":[],"embeds":[],"edited_timestamp":null,
                            "nonce":payload["nonce"],"message_reference":payload["message_reference"]
                        })
                    }
                    ("POST", "/api/v10/channels/200/typing") => {
                        return Ok(Response::builder()
                            .status(204)
                            .body(Body::builder().data(Vec::new()))?);
                    }
                    _ => json!({"id":"900","channel_id":"200"}),
                };
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.to_string().into_bytes()))?)
            }
        }

        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(MockBadgeDiscord(Arc::clone(&posts), seq)),
                Id::new(20).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let template = make_ctx(&dir);
        let mut clients = BTreeMap::new();
        clients.insert("bot-d".to_owned(), Arc::clone(&api));
        let mut queues = BTreeMap::new();
        queues.insert(
            "bot-d".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
        );
        let hub = Arc::new(DesktopHub::new(queues));
        let base = DesktopIpcContext {
            daemon: Arc::clone(&template.daemon),
            hub: Some(Arc::clone(&hub)),
            telemetry: Arc::clone(&template.telemetry),
            socket_path: template.socket_path.clone(),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&template.clones),
            conv_locks: Arc::clone(&template.conv_locks),
            overrides: Arc::clone(&template.overrides),
            model_catalog: Arc::clone(&template.model_catalog),
            explicit_handbacks: Arc::clone(&template.explicit_handbacks),
            ask_store: Arc::clone(&template.ask_store),
            session_pool: Arc::clone(&template.session_pool),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::clone(&template.live),
            stopping: Arc::clone(&template.stopping),
        };

        // 1. L3 --silent strips owner mention and sets flags=4096 + replied_user=false.
        let r_l3 = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            None,
            Some("quiet note"),
            None,
            None,
            true,
            false,
            true,
            false,
            false,
        )
        .unwrap();
        assert_eq!(r_l3["ok"], true);
        {
            let p = posts.lock().unwrap();
            assert_eq!(p[0]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(
                p[0]["allowed_mentions"],
                json!({"parse":[], "replied_user":false})
            );
            assert_eq!(p[0]["content"], "quiet note");
        }
        posts.lock().unwrap().clear();

        // 2. L2 --badge-only sets flags=4096 + users:["1"] + bottom `-# <@1>`.
        let r_l2 = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            None,
            Some("digest"),
            None,
            None,
            false,
            true,
            false,
            false,
            false,
        )
        .unwrap();
        assert_eq!(r_l2["ok"], true);
        {
            let p = posts.lock().unwrap();
            assert_eq!(p[0]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(
                p[0]["allowed_mentions"],
                json!({"parse":[], "users":["1"], "replied_user":false})
            );
            assert_eq!(p[0]["content"], "digest\n-# <@1>");
        }
        posts.lock().unwrap().clear();

        // 2b. Bare proactive `send` stays flags=0; `--mention-bot` auto-adds 4096; `--mention owner` stays 0.
        let r_bare = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            None,
            Some("bare notice"),
            None,
            None,
            false,
            false,
            false,
            false,
            false,
        )
        .unwrap();
        assert_eq!(r_bare["ok"], true);
        let r_peer_ping = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            None,
            Some("check this"),
            None,
            Some(77),
            false,
            false,
            false,
            false,
            false,
        )
        .unwrap();
        assert_eq!(r_peer_ping["ok"], true);
        let r_owner_ping = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            None,
            Some("heads up"),
            None,
            None,
            true,
            false,
            false,
            false,
            false,
        )
        .unwrap();
        assert_eq!(r_owner_ping["ok"], true);
        {
            let p = posts.lock().unwrap();
            assert_eq!(p[0]["flags"], 0);
            assert_eq!(p[1]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(p[1]["allowed_mentions"]["users"], json!(["77"]));
            assert_eq!(p[2]["flags"], 0);
            assert_eq!(p[2]["allowed_mentions"]["users"], json!(["1"]));
        }
        posts.lock().unwrap().clear();

        // 3. Proactive `send` closes an active explicit trace card on the same channel!
        let item = DesktopQueueItem {
            seq: 1,
            bot: "bot-d".to_owned(),
            lane_key: "bot-d-solo".to_owned(),
            guild: 3,
            channel: 200,
            channel_alias: Some("solo".to_owned()),
            msg_id: 500,
            reference_id: None,
            sender_id: 1,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "hi".to_owned(),
            prompt: "hi".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 500,
            hop: 0,
            effective_max_hops: 0,
            one_way_wakeup: false,
            received_epoch: 100,
            trace_channel: 200,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_inbound(
            item,
            Arc::clone(&api),
            None,
            None,
            None,
            Duration::from_secs(60),
        );
        // Claim via wait so explicit trace starts.
        let _ = hub.wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &base.stopping);
        assert!(hub.has_active_trace("bot-d"));
        let r_send = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            None,
            Some("proactive status"),
            None,
            None,
            true,
            false,
            false,
            false,
            false,
        )
        .unwrap();
        assert_eq!(r_send["ok"], true);
        assert!(!hub.has_active_trace("bot-d"));
        {
            let p = posts.lock().unwrap();
            assert_eq!(p[0]["content"], "proactive status\n-# <@1>");
            assert_eq!(p[0]["allowed_mentions"]["users"], json!(["1"]));
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn desktop_reply_after_wait_replace_preserves_reference_and_replied_user_badge() {
        use std::io::Read as _;
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };
        let dir = std::env::temp_dir().join(format!(
            "batonbird-desktop-reply-replace-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let posts = Arc::new(Mutex::new(Vec::<Value>::new()));
        let seq = Arc::new(AtomicU64::new(900));
        struct CapturePost(Arc<Mutex<Vec<Value>>>, Arc<AtomicU64>);
        impl Middleware for CapturePost {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                let method = req.method().as_str().to_owned();
                let body = match (method.as_str(), path.as_str()) {
                    ("GET", "/api/v10/users/@me") => json!({"id":"20","bot":true}),
                    ("GET", "/api/v10/guilds/3") => {
                        json!({"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]})
                    }
                    ("GET", "/api/v10/guilds/3/members/20") => {
                        json!({"user":{"id":"20","bot":true},"roles":[]})
                    }
                    ("GET", "/api/v10/channels/200") => json!({
                        "id":"200","guild_id":"3","type":0,
                        "permission_overwrites":[
                            {"id":"3","type":0,"deny":"1024","allow":"0"},
                            {"id":"1","type":1,"allow":"1024","deny":"0"},
                            {"id":"20","type":1,"allow":"68608","deny":"0"}
                        ]
                    }),
                    ("POST", "/api/v10/channels/200/messages") => {
                        let mut buf = Vec::new();
                        let _ = req.into_body().into_reader().read_to_end(&mut buf);
                        let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                        self.0.lock().unwrap().push(payload);
                        let id = self.1.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        json!({"id": id.to_string(), "channel_id": "200"})
                    }
                    _ => {
                        let id = self.1.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        json!({"id": id.to_string(), "channel_id": "200"})
                    }
                };
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.to_string().into_bytes()))?)
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(CapturePost(Arc::clone(&posts), seq)),
                Id::new(20).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let template = make_ctx(&dir);
        let mut clients = BTreeMap::new();
        clients.insert("bot-d".to_owned(), Arc::clone(&api));
        let mut queues = BTreeMap::new();
        queues.insert(
            "bot-d".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-r")).unwrap(),
        );
        let hub = Arc::new(DesktopHub::new(queues));
        let base = DesktopIpcContext {
            daemon: Arc::clone(&template.daemon),
            hub: Some(Arc::clone(&hub)),
            telemetry: Arc::clone(&template.telemetry),
            socket_path: template.socket_path.clone(),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&template.clones),
            conv_locks: Arc::clone(&template.conv_locks),
            overrides: Arc::clone(&template.overrides),
            model_catalog: Arc::clone(&template.model_catalog),
            explicit_handbacks: Arc::clone(&template.explicit_handbacks),
            ask_store: Arc::clone(&template.ask_store),
            session_pool: Arc::clone(&template.session_pool),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::clone(&template.live),
            stopping: Arc::clone(&template.stopping),
        };

        let mk_item = |msg_id: u64, sender_id: u64, sender_is_bot: bool| DesktopQueueItem {
            seq: 0,
            bot: "bot-d".to_owned(),
            lane_key: "bot-d-solo".to_owned(),
            guild: 3,
            channel: 200,
            channel_alias: Some("solo".to_owned()),
            msg_id,
            reference_id: None,
            sender_id,
            sender_is_bot,
            sender_actor: None,
            sender_label: "Sender".to_owned(),
            content: "ping".to_owned(),
            prompt: "ping".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: msg_id,
            hop: 0,
            effective_max_hops: 0,
            one_way_wakeup: false,
            received_epoch: 100,
            trace_channel: 200,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };

        // Case 1: Human message claimed, then `wait --replace` clears `in_flight`.
        let _ = hub.enqueue_local_notify(mk_item(500, 1, false)).unwrap();
        let claimed = hub
            .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &base.stopping)
            .unwrap();
        assert_eq!(claimed["item"]["msg_id"], 500);
        let cleared = hub
            .wait_for_next(
                "bot-d",
                true,
                Some(Duration::from_millis(20)),
                &base.stopping,
            )
            .unwrap();
        assert_eq!(cleared["error"], "timeout");
        assert!(hub.in_flight("bot-d").is_none());

        let r1 = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            Some(500),
            Some("reply after wait replace"),
            None,
            None,
            false,
            false,
            false,
            false,
            true,
        )
        .unwrap();
        assert_eq!(r1["ok"], true);
        assert!(r1.get("reply").is_some());
        {
            let p = posts.lock().unwrap();
            assert_eq!(p[0]["message_reference"]["message_id"], "500");
            assert_eq!(
                p[0]["allowed_mentions"],
                json!({"parse":[], "replied_user":true})
            );
            assert_eq!(p[0]["flags"], 0);
            assert_eq!(p[0]["content"], "reply after wait replace");
        }
        posts.lock().unwrap().clear();

        // Case 2: Second explicit reply to the same message succeeds with reference + badge.
        let r2 = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            Some(500),
            Some("follow-up reply"),
            None,
            None,
            false,
            false,
            false,
            false,
            true,
        )
        .unwrap();
        assert_eq!(r2["ok"], true);
        {
            let p = posts.lock().unwrap();
            assert_eq!(p[0]["message_reference"]["message_id"], "500");
            assert_eq!(
                p[0]["allowed_mentions"],
                json!({"parse":[], "replied_user":true})
            );
        }
        posts.lock().unwrap().clear();

        // Case 3: Cache-miss explicit `--reply-to 999` (e.g. post-restart) across L1/L2/L3.
        let _ = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            Some(999),
            Some("l1 miss"),
            None,
            None,
            false,
            false,
            false,
            false,
            true,
        )
        .unwrap();
        let _ = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            Some(999),
            Some("l2 miss"),
            None,
            None,
            false,
            true,
            false,
            false,
            true,
        )
        .unwrap();
        let _ = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            Some(999),
            Some("l3 miss"),
            None,
            None,
            true,
            false,
            true,
            false,
            true,
        )
        .unwrap();
        {
            let p = posts.lock().unwrap();
            assert_eq!(p[0]["message_reference"]["message_id"], "999");
            assert_eq!(p[0]["flags"], 0);
            assert_eq!(
                p[0]["allowed_mentions"],
                json!({"parse":[], "replied_user":true})
            );
            assert_eq!(p[0]["content"], "l1 miss");

            assert_eq!(p[1]["message_reference"]["message_id"], "999");
            assert_eq!(p[1]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(
                p[1]["allowed_mentions"],
                json!({"parse":[], "users":["1"], "replied_user":false})
            );
            assert_eq!(p[1]["content"], "l2 miss\n-# <@1>");

            assert_eq!(p[2]["message_reference"]["message_id"], "999");
            assert_eq!(p[2]["flags"], FLAG_SUPPRESS_NOTIFICATIONS);
            assert_eq!(
                p[2]["allowed_mentions"],
                json!({"parse":[], "replied_user":false})
            );
            assert_eq!(p[2]["content"], "l3 miss");
        }
        posts.lock().unwrap().clear();

        // Case 4: Bot message after `wait --replace` keeps reference and `replied_user: false`.
        let _ = hub.enqueue_local_notify(mk_item(600, 77, true)).unwrap();
        let _ = hub.wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &base.stopping);
        let _ = hub.wait_for_next(
            "bot-d",
            true,
            Some(Duration::from_millis(20)),
            &base.stopping,
        );
        let r4 = handle_desktop_send_ex(
            &base,
            &hub,
            "bot-d",
            Some("solo"),
            Some(600),
            Some("ack bot"),
            None,
            None,
            false,
            false,
            false,
            false,
            true,
        )
        .unwrap();
        assert_eq!(r4["ok"], true);
        {
            let p = posts.lock().unwrap();
            assert_eq!(p[0]["message_reference"]["message_id"], "600");
            assert_eq!(
                p[0]["allowed_mentions"],
                json!({"parse":[], "replied_user":false})
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn status_reports_open_peer_chains_without_affecting_idle() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-status-open-chains-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let ledger_dir = dir.join("ledger");
        let mut ledger = CollabLedger::open(&ledger_dir).unwrap();
        let surf = crate::collab::CollabSurface::PrivateCollab {
            guild: 3,
            channel: super::super::peer_bus::LOCAL_BUS_SURFACE_ID,
            owner: 1,
            allowed_bots: std::collections::BTreeSet::from([10, 20]),
            trust_domain: "personal".to_owned(),
        };
        let _ = ledger
            .admit_peer_turn(crate::collab::PeerAdmitRequest {
                surface: &surf,
                msg_id: 7777,
                reply_to: None,
                is_notify: false,
                limits: crate::collab::CollabLimits {
                    max_hops: 5,
                    max_auto_turns: 5,
                },
                sender_actor: Some("bot-a"),
                receiver_actor: Some("bot-b"),
                normalized_content_hash: None,
                now_epoch: crate::live_trace::now_epoch_secs(),
                per_chain_auto_turns: true,
            })
            .unwrap()
            .unwrap();
        let mut ctx_val = make_ctx(&dir);
        let ctx = Arc::get_mut(&mut ctx_val).unwrap();
        ctx.collab_ledger = Some(Arc::new(Mutex::new(ledger)));

        let snap = handle_desktop_ipc(&ctx_val, DesktopIpcRequest::Status);
        assert_eq!(snap["ok"], true);
        assert_eq!(snap["idle"], true);
        let chains = snap["open_peer_chains"].as_array().unwrap();
        assert_eq!(chains.len(), 1);
        assert_eq!(chains[0]["chain_root"], 7777);
        assert_eq!(chains[0]["thread"], "t-7777");
        assert_eq!(chains[0]["from"], "bot-a");
        assert_eq!(chains[0]["to"], "bot-b");

        // Chains involving an archived clone are filtered out of Status output.
        let archived_id = "clone-old-temp";
        ctx_val
            .clones
            .insert(super::super::clone::CloneRecord {
                clone_id: archived_id.to_owned(),
                owner_bot: "bot-a".to_owned(),
                thread_id: 9001,
                name: "Old Temp".to_owned(),
                engine: super::super::engines::ActiveEngine::Agy,
                model: None,
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
                status: super::super::clone::CloneStatus::Active,
                engine_sessions: std::collections::BTreeMap::new(),
                last_active_engine: Some(super::super::engines::ActiveEngine::Agy),
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: std::collections::BTreeSet::new(),
                linked_roots: std::collections::BTreeSet::new(),
                created_epoch: 100,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: None,
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: false,
                parent_channel: 100,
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
        let _ = ctx_val.clones.archive(archived_id).unwrap();
        {
            let mut ledger = ctx_val.collab_ledger.as_ref().unwrap().lock().unwrap();
            let _ = ledger
                .admit_peer_turn(crate::collab::PeerAdmitRequest {
                    surface: &surf,
                    msg_id: 7778,
                    reply_to: None,
                    is_notify: false,
                    limits: crate::collab::CollabLimits {
                        max_hops: 5,
                        max_auto_turns: 5,
                    },
                    sender_actor: Some(archived_id),
                    receiver_actor: Some("bot-a"),
                    normalized_content_hash: None,
                    now_epoch: crate::live_trace::now_epoch_secs(),
                    per_chain_auto_turns: true,
                })
                .unwrap();
        }
        let snap2 = handle_desktop_ipc(&ctx_val, DesktopIpcRequest::Status);
        let chains2 = snap2["open_peer_chains"].as_array().unwrap();
        assert_eq!(chains2.len(), 1);
        assert_eq!(chains2[0]["chain_root"], 7777);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn drain_waits_for_in_flight_cancel_restores_and_timeout_auto_undrains() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-drain-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let ctx = make_ctx(&dir);

        // 1. Idle drain latches draining=true immediately; cancel clears it & bumps catchup gen.
        let r_idle = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: Some(5),
                wait_idle_secs: None,
                cancel: false,
                headless_only: false,
            },
        );
        assert_eq!(r_idle["ok"], true);
        assert_eq!(r_idle["drained"], true);
        assert_eq!(r_idle["draining"], true);
        assert!(ctx.telemetry.is_draining());
        let g0 = ctx.telemetry.resume_catchup_gen();
        let r_cancel = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: None,
                wait_idle_secs: None,
                cancel: true,
                headless_only: false,
            },
        );
        assert_eq!(r_cancel["ok"], true);
        assert_eq!(r_cancel["cancelled"], true);
        assert!(!ctx.telemetry.is_draining());
        assert!(ctx.telemetry.resume_catchup_gen() > g0);

        // 2. Active lane blocks drain until released, then returns drained=true.
        let tel_bg = Arc::clone(&ctx.telemetry);
        let release = std::thread::spawn(move || {
            let _g = tel_bg
                .lanes
                .get("bot-a-solo")
                .map(super::super::telemetry::LaneTelemetry::enter_in_flight);
            std::thread::sleep(Duration::from_millis(250));
        });
        std::thread::sleep(Duration::from_millis(50));
        let r_wait = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: Some(5),
                wait_idle_secs: None,
                cancel: false,
                headless_only: false,
            },
        );
        release.join().unwrap();
        assert_eq!(r_wait["ok"], true);
        assert_eq!(r_wait["drained"], true);
        assert!(ctx.telemetry.is_draining());
        let _ = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: None,
                wait_idle_secs: None,
                cancel: true,
                headless_only: false,
            },
        );

        // 3. Timeout while lane stays busy returns drain_timeout and auto-undrains.
        let _held = ctx
            .telemetry
            .lanes
            .get("bot-a-solo")
            .map(super::super::telemetry::LaneTelemetry::enter_in_flight);
        let g1 = ctx.telemetry.resume_catchup_gen();
        let r_to = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: Some(1),
                wait_idle_secs: None,
                cancel: false,
                headless_only: false,
            },
        );
        assert_eq!(r_to["ok"], false);
        assert_eq!(r_to["error"], "drain_timeout");
        assert_eq!(r_to["draining"], false);
        assert_eq!(r_to["in_flight_lanes"], json!(["bot-a-solo"]));
        assert!(!ctx.telemetry.is_draining());
        assert!(ctx.telemetry.resume_catchup_gen() > g1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn desktop_collab_bot_replies_suppress_push_on_home_bridge_and_inline() {
        fn mock_discord_msg(ch_id: &str, msg_id: usize, req_body: &Value) -> Value {
            let mut m = json!({
                "id": msg_id.to_string(),
                "channel_id": ch_id,
                "author": {"id": "20", "bot": true},
                "content": req_body.get("content").cloned().unwrap_or(json!("")),
                "flags": req_body.get("flags").cloned().unwrap_or(json!(0)),
                "timestamp": "now",
                "tts": false,
                "mention_everyone": false,
                "attachments": [],
                "embeds": [],
                "edited_timestamp": Value::Null,
            });
            if let Some(nonce) = req_body.get("nonce") {
                m["nonce"] = nonce.clone();
            }
            if let Some(r) = req_body
                .get("message_reference")
                .and_then(|v| v.as_object())
            {
                m["type"] = json!(19);
                m["message_reference"] = json!({
                    "channel_id": r.get("channel_id").cloned().unwrap_or(json!(ch_id)),
                    "message_id": r.get("message_id").cloned().unwrap_or(json!("0")),
                });
            } else {
                m["type"] = json!(0);
            }
            m
        }
        struct CollabFixture(Arc<Mutex<Vec<(String, Value)>>>);
        impl ureq::middleware::Middleware for CollabFixture {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let method = req.method().to_string();
                let path = req.uri().path().to_owned();
                let mut buf = Vec::new();
                use std::io::Read;
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if path == "/api/v10/users/@me" {
                    return Ok(ureq::http::Response::builder().status(200).body(
                        ureq::Body::builder().data(br#"{"id":"20","bot":true}"#.to_vec()),
                    )?);
                }
                if method == "GET" {
                    if path == "/api/v10/guilds/3" {
                        return Ok(ureq::http::Response::builder().status(200).body(
                            ureq::Body::builder().data(
                                br#"{"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]}"#
                                    .to_vec(),
                            ),
                        )?);
                    }
                    if path == "/api/v10/guilds/3/roles" {
                        return Ok(ureq::http::Response::builder().status(200).body(
                            ureq::Body::builder()
                                .data(br#"[{"id":"3","permissions":"0"}]"#.to_vec()),
                        )?);
                    }
                    if path == "/api/v10/channels/200" {
                        return Ok(ureq::http::Response::builder().status(200).body(
                            ureq::Body::builder().data(
                                br#"{"id":"200","guild_id":"3","type":0,"permission_overwrites":[{"id":"3","type":0,"deny":"1024","allow":"0"},{"id":"1","type":1,"allow":"1024","deny":"0"},{"id":"20","type":1,"allow":"68608","deny":"0"}]}"#
                                    .to_vec(),
                            ),
                        )?);
                    }
                    if path == "/api/v10/channels/300" {
                        return Ok(ureq::http::Response::builder().status(200).body(
                            ureq::Body::builder().data(
                                br#"{"id":"300","guild_id":"3","type":0,"permission_overwrites":[{"id":"3","type":0,"deny":"1024","allow":"0"},{"id":"1","type":1,"allow":"1024","deny":"0"},{"id":"20","type":1,"allow":"68608","deny":"0"},{"id":"10","type":1,"allow":"68608","deny":"0"}]}"#
                                    .to_vec(),
                            ),
                        )?);
                    }
                    if path == "/api/v10/channels/301" {
                        return Ok(ureq::http::Response::builder().status(200).body(
                            ureq::Body::builder().data(
                                br#"{"id":"301","guild_id":"3","type":0,"permission_overwrites":[{"id":"3","type":0,"deny":"1024","allow":"0"},{"id":"1","type":1,"allow":"1024","deny":"0"},{"id":"20","type":1,"allow":"68608","deny":"0"},{"id":"10","type":1,"allow":"68608","deny":"0"}]}"#
                                    .to_vec(),
                            ),
                        )?);
                    }
                    if path == "/api/v10/channels/300/messages/900" {
                        return Ok(ureq::http::Response::builder().status(200).body(
                            ureq::Body::builder().data(
                                br#"{"channel_id":"300","id":"900","content":"handoff","author":{"id":"10","bot":true},"type":0,"timestamp":"now","tts":false,"mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,"flags":0}"#
                                    .to_vec(),
                            ),
                        )?);
                    }
                    if path == "/api/v10/channels/301/messages/950" {
                        return Ok(ureq::http::Response::builder().status(200).body(
                            ureq::Body::builder().data(
                                br#"{"channel_id":"301","id":"950","content":"ping","author":{"id":"10","bot":true},"type":0,"timestamp":"now","tts":false,"mention_everyone":false,"attachments":[],"embeds":[],"edited_timestamp":null,"flags":0}"#
                                    .to_vec(),
                            ),
                        )?);
                    }
                    if path.contains("/messages/")
                        && let Some(id_str) = path.rsplit('/').next()
                        && let Ok(msg_num) = id_str.parse::<usize>()
                        && msg_num >= 1200
                    {
                        let rows = self.0.lock().unwrap();
                        if let Some((p, body)) = rows.get(msg_num - 1200) {
                            let ch_id = p
                                .strip_prefix("/api/v10/channels/")
                                .and_then(|s| s.split('/').next())
                                .unwrap_or("300");
                            let m = mock_discord_msg(ch_id, msg_num, body);
                            let data = serde_json::to_vec(&m).unwrap_or_else(|_| b"{}".to_vec());
                            return Ok(ureq::http::Response::builder()
                                .status(200)
                                .body(ureq::Body::builder().data(data))?);
                        }
                    }
                    if path.contains("/messages") {
                        let rows = self.0.lock().unwrap();
                        let ch_prefix = path.split("/messages").next().unwrap_or("");
                        let ch_id = ch_prefix
                            .strip_prefix("/api/v10/channels/")
                            .unwrap_or("300");
                        let mut msgs = Vec::new();
                        for (idx, (p, body)) in rows.iter().enumerate() {
                            if p == &format!("{ch_prefix}/messages") {
                                msgs.push(mock_discord_msg(ch_id, 1200 + idx, body));
                            }
                        }
                        let data = serde_json::to_vec(&msgs).unwrap_or_else(|_| b"[]".to_vec());
                        return Ok(ureq::http::Response::builder()
                            .status(200)
                            .body(ureq::Body::builder().data(data))?);
                    }
                    if path.contains("/members/") {
                        let uid = path.rsplit('/').next().unwrap_or("1");
                        let is_bot = uid == "20" || uid == "10";
                        return Ok(ureq::http::Response::builder().status(200).body(
                            ureq::Body::builder().data(
                                format!(r#"{{"user":{{"id":"{uid}","bot":{is_bot}}},"roles":[]}}"#)
                                    .into_bytes(),
                            ),
                        )?);
                    }
                }
                let val: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                let mut rows = self.0.lock().unwrap();
                let id = 1200 + rows.len();
                let ch_id = path
                    .strip_prefix("/api/v10/channels/")
                    .and_then(|s| s.split('/').next())
                    .unwrap_or("300");
                let resp = mock_discord_msg(ch_id, id, &val);
                rows.push((path.clone(), val));
                let data = serde_json::to_vec(&resp).unwrap_or_else(|_| b"{}".to_vec());
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(data))?)
            }
        }
        let dir = std::env::temp_dir().join(format!(
            "batonbird-dipc-collab-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "bot-a", "bot": 10, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
            ],
            "routes": [
                {
                    "lane_key": "bot-d-solo",
                    "channel": 200,
                    "bot_actor": "bot-d",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                    }
                },
                {
                    "lane_key": "bot-d-collab",
                    "channel": 300,
                    "bot_actor": "bot-d",
                    "surface": {
                        "kind": "private_collab",
                        "peers": ["bot-a"],
                        "deliver_to_home": true
                    },
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                    }
                },
                {
                    "lane_key": "bot-d-collab-inline",
                    "channel": 301,
                    "bot_actor": "bot-d",
                    "surface": {
                        "kind": "private_collab",
                        "peers": ["bot-a"],
                        "deliver_to_home": false
                    },
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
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
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
        let posts = Arc::new(Mutex::new(Vec::new()));
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(CollabFixture(Arc::clone(&posts))),
                Id::new(20).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let mut clients = BTreeMap::new();
        clients.insert("bot-d".to_owned(), Arc::clone(&api));
        let mut queues = BTreeMap::new();
        queues.insert(
            "bot-d".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
        );
        let hub = Arc::new(DesktopHub::new(queues));
        let home_dir = state_dir.join("home");
        std::fs::create_dir_all(&home_dir).unwrap();
        let mut homes = BTreeMap::new();
        homes.insert(
            "bot-d".to_owned(),
            (
                Id::new(200).unwrap(),
                home_dir,
                Arc::new(std::sync::atomic::AtomicU64::new(0)),
            ),
        );
        let ctx = DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            socket_path: dir.join("test.sock"),
            clients,
            homes,
            hub: Some(Arc::clone(&hub)),
            lane_contexts: BTreeMap::new(),
            telemetry: Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon)),
            collab_ledger: None,
            clones,
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
                &state_dir,
            )),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
            )),
            ask_store: Arc::new(super::super::ask::AskStore::new()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::new()),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        };

        // 1. deliver_to_home reply to bot-initiated collab message: BOTH #home (200) and #collab (300) set 4096.
        let bot_item = DesktopQueueItem {
            seq: 1,
            bot: "bot-d".to_owned(),
            lane_key: "bot-d-collab".to_owned(),
            guild: 3,
            channel: 300,
            channel_alias: Some("bot-d-collab".to_owned()),
            msg_id: 900,
            reference_id: None,
            sender_id: 10,
            sender_is_bot: true,
            sender_actor: Some("bot-a".to_owned()),
            sender_label: "BotA".to_owned(),
            content: "handoff".to_owned(),
            prompt: "handoff".to_owned(),
            is_collab: true,
            deliver_to_home: true,
            chain_root: 900,
            hop: 1,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: 100,
            trace_channel: 300,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(bot_item).unwrap();
        let stop = AtomicBool::new(false);
        let _ = hub
            .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &stop)
            .unwrap();
        let r = handle_desktop_send_ex(
            &ctx,
            &hub,
            "bot-d",
            Some("300"),
            Some(900),
            Some("[完结] 搞定"),
            None,
            None,
            false,
            false,
            false,
            false,
            true,
        )
        .unwrap();
        assert_eq!(r["ok"], true);
        {
            let rows = posts.lock().unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].0, "/api/v10/channels/200/messages");
            assert_ne!(
                rows[0].1["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
                0,
                "#home body for bot-initiated collab must suppress push"
            );
            assert_eq!(rows[1].0, "/api/v10/channels/300/messages");
            assert_ne!(
                rows[1].1["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
                0,
                "#collab bridge receipt for bot-initiated collab must suppress push"
            );
        }
        posts.lock().unwrap().clear();

        // 2. Inline collab reply to bot-initiated message defaults to 4096.
        let inline_bot_item = DesktopQueueItem {
            seq: 2,
            bot: "bot-d".to_owned(),
            lane_key: "bot-d-collab-inline".to_owned(),
            guild: 3,
            channel: 301,
            channel_alias: Some("bot-d-collab-inline".to_owned()),
            msg_id: 950,
            reference_id: None,
            sender_id: 10,
            sender_is_bot: true,
            sender_actor: Some("bot-a".to_owned()),
            sender_label: "BotA".to_owned(),
            content: "ping".to_owned(),
            prompt: "ping".to_owned(),
            is_collab: true,
            deliver_to_home: false,
            chain_root: 950,
            hop: 1,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: 101,
            trace_channel: 301,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(inline_bot_item).unwrap();
        let _ = hub
            .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &stop)
            .unwrap();
        let r2 = handle_desktop_send_ex(
            &ctx,
            &hub,
            "bot-d",
            Some("301"),
            Some(950),
            Some("pong"),
            None,
            None,
            false,
            false,
            false,
            false,
            true,
        )
        .unwrap();
        assert_eq!(r2["ok"], true);
        {
            let rows = posts.lock().unwrap();
            assert_eq!(rows.len(), 1);
            assert_ne!(
                rows[0].1["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
                0,
                "inline collab reply to bot message must suppress push"
            );
        }
        posts.lock().unwrap().clear();

        // 3. Explicit --reply-to after complete_turn cleared in_flight still resolves sender_is_bot from cached_item.
        let r3 = handle_desktop_send_ex(
            &ctx,
            &hub,
            "bot-d",
            Some("301"),
            Some(950),
            Some("pong follow-up"),
            None,
            None,
            false,
            false,
            false,
            false,
            true,
        )
        .unwrap();
        assert_eq!(r3["ok"], true);
        {
            let rows = posts.lock().unwrap();
            assert_eq!(rows.len(), 1);
            assert_ne!(
                rows[0].1["flags"].as_u64().unwrap_or(0) & FLAG_SUPPRESS_NOTIFICATIONS,
                0,
                "explicit --reply-to to cached bot message must suppress push"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn desktop_guard_checks_routes_clones_waiters_drain_and_unreplied_once() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-guard-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut queues = BTreeMap::new();
        queues.insert(
            "bot-d".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
        );
        queues.insert(
            "dyn-clone".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-c")).unwrap(),
        );
        let hub = Arc::new(DesktopHub::new(queues));
        let mut ctx_val = make_ctx(&dir);
        {
            let ctx = Arc::get_mut(&mut ctx_val).unwrap();
            ctx.hub = Some(Arc::clone(&hub));
            ctx.clones
                .insert(super::super::clone::CloneRecord {
                    clone_id: "clone-dyn".to_owned(),
                    owner_bot: "bot-d".to_owned(),
                    parent_channel: 200,
                    thread_id: 3001,
                    name: "Dynamic Desktop Clone".to_owned(),
                    engine: super::super::engines::ActiveEngine::Agy,
                    model: None,
                    planner: None,
                    effort: None,
                    fast: None,
                    trust_domain: "personal".to_owned(),
                    status: super::super::clone::CloneStatus::Active,
                    engine_sessions: BTreeMap::new(),
                    last_active_engine: None,
                    cwd: dir.clone(),
                    add_dirs: Vec::new(),
                    system_prompt_file: None,
                    sandbox: false,
                    linked_clones: std::collections::BTreeSet::new(),
                    linked_roots: std::collections::BTreeSet::new(),
                    created_epoch: 1,
                    archived_epoch: None,
                    watermark: 0,
                    desktop_actor: Some("dyn-clone".to_owned()),
                    desktop_conversation: Some("cccccccc-dddd-eeee-ffff-000000000001".to_owned()),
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
        }

        // 1. Unmanaged UUID -> managed: false.
        let r_un = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "99999999-9999-9999-9999-999999999999".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(r_un["ok"], true);
        assert_eq!(r_un["managed"], false);

        // 2. Managed route missing waiter -> has_waiter: false.
        let r_route = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(r_route["managed"], true);
        assert_eq!(r_route["actor"], "bot-d");
        assert_eq!(r_route["is_clone"], false);
        assert_eq!(r_route["requires_waiter"], true);
        assert_eq!(r_route["has_waiter"], false);

        // 3. Managed desktop clone missing waiter -> is_clone: true, has_waiter: false.
        let r_clone = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "CCCCCCCC-DDDD-EEEE-FFFF-000000000001".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(r_clone["managed"], true);
        assert_eq!(r_clone["actor"], "dyn-clone");
        assert_eq!(r_clone["is_clone"], true);
        assert_eq!(r_clone["has_waiter"], false);

        // 4. Active waiter thread -> has_waiter: true.
        let hub_w = Arc::clone(&hub);
        let stop_w = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop_w);
        let th = std::thread::spawn(move || {
            let _ = hub_w.wait_for_next("bot-d", true, Some(Duration::from_secs(2)), &stop_bg);
        });
        std::thread::sleep(Duration::from_millis(80));
        let r_wait = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(r_wait["has_waiter"], true);
        stop_w.store(true, std::sync::atomic::Ordering::Release);
        hub.shutdown_waiters();
        let _ = th.join();

        // 5. Draining daemon surfaces draining: true.
        hub.set_draining(true);
        let r_drain = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(r_drain["draining"], true);
        hub.set_draining(false);

        // 6. Claimed human turn: pending async suppresses without consuming; first non-async notifies once; second is null.
        let human_item = DesktopQueueItem {
            seq: 1,
            bot: "bot-d".to_owned(),
            lane_key: "bot-d-solo".to_owned(),
            guild: 3,
            channel: 200,
            channel_alias: Some("solo".to_owned()),
            msg_id: 555,
            reference_id: None,
            sender_id: 1,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "hello".to_owned(),
            prompt: "hello".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 555,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: crate::live_trace::now_epoch_secs(),
            trace_channel: 200,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(human_item).unwrap();
        let stop_claim = AtomicBool::new(false);
        let claimed = hub
            .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &stop_claim)
            .unwrap();
        assert_eq!(claimed["ok"], true);

        let r_async = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
                has_pending_async: true,
            },
        );
        assert!(r_async["unreplied_human_turn"].is_null());

        let r_first = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(r_first["unreplied_human_turn"]["msg_id"], 555);
        assert_eq!(r_first["unreplied_human_turn"]["channel"], 200);

        let r_second = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
                has_pending_async: false,
            },
        );
        assert!(r_second["unreplied_human_turn"].is_null());

        // Clear removes entry cleanly too.
        hub.clear_unreplied_human_turn("bot-d", Some(200), Some(555));
        let st_after =
            hub.inspect_desktop_guard("bot-d", false, crate::live_trace::now_epoch_secs());
        assert!(st_after.unreplied_human_turn.is_none());

        // 7. Switching clone to Push turns off requires_waiter & exits legacy wait cleanly.
        let sw = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::CloneDesktopDelivery {
                clone_id: "clone-dyn".to_owned(),
                delivery: "push".to_owned(),
            },
        );
        assert_eq!(sw["ok"], true);
        assert_eq!(sw["desktop_delivery"], "push");
        let _ = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::SidecarPoll {
                timeout_secs: Some(1),
                version: Some("0.11.0".to_owned()),
            },
        );
        let w_push = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::Wait {
                bot: "dyn-clone".to_owned(),
                replace: true,
                timeout_secs: Some(1),
            },
        );
        assert_eq!(w_push["ok"], true);
        assert_eq!(w_push["mode"], "desktop_push");
        let r_push_guard = handle_desktop_ipc(
            &ctx_val,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "cccccccc-dddd-eeee-ffff-000000000001".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(r_push_guard["requires_waiter"], false);
        assert_eq!(r_push_guard["delivery"], "push");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn local_peers_push_watch_targets_guard_and_clone_push_actor_lifecycle() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-lp-push-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let lp_push_id = "dddddddd-0000-0000-0000-000000000001";
        let lp_pull_id = "dddddddd-0000-0000-0000-000000000002";
        let lp_clone_id = "dddddddd-0000-0000-0000-000000000003";
        let dyn_clone_id = "eeeeeeee-0000-0000-0000-000000000004";
        let lp_keep_push_id = "dddddddd-0000-0000-0000-000000000005";

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
            ],
            "routes": [
                {
                    "lane_key": "bot-d-solo",
                    "channel": 200,
                    "bot_actor": "bot-d",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                    }
                }
            ],
            "local_peers": [
                {
                    "actor_key": "lp-push",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-lp-push"),
                    "transcript_path": dir.join(format!("brain/{lp_push_id}/.system_generated/logs/transcript.jsonl")),
                    "delivery": "push"
                },
                {
                    "actor_key": "lp-pull",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-lp-pull"),
                    "transcript_path": dir.join(format!("brain/{lp_pull_id}/.system_generated/logs/transcript.jsonl")),
                    "delivery": "pull"
                },
                {
                    "actor_key": "lp-for-clone",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-lp-clone"),
                    "transcript_path": dir.join(format!("brain/{lp_clone_id}/.system_generated/logs/transcript.jsonl")),
                    "delivery": "pull"
                },
                {
                    "actor_key": "lp-keep-push",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-lp-keep"),
                    "transcript_path": dir.join(format!("brain/{lp_keep_push_id}/.system_generated/logs/transcript.jsonl")),
                    "delivery": "push"
                }
            ]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
        let mut queues = BTreeMap::new();
        for (k, p) in [
            ("bot-d", "q-d"),
            ("lp-push", "q-lp-push"),
            ("lp-pull", "q-lp-pull"),
            ("lp-for-clone", "q-lp-clone"),
            ("lp-keep-push", "q-lp-keep"),
            ("dyn-push", "q-dyn-push"),
        ] {
            queues.insert(
                k.to_owned(),
                crate::desktop_pull::DesktopQueue::open(&dir.join(p)).unwrap(),
            );
        }
        let hub = Arc::new(DesktopHub::new(queues));
        hub.set_push_actor("lp-push", true);
        hub.set_push_actor("lp-keep-push", true);
        hub.set_push_actor("dyn-push", true);

        let lp_telemetry = Arc::new(DaemonTelemetry::new(
            &ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        ));
        lp_telemetry.advance_uptime_for_test(DESKTOP_GUARD_STARTUP_GRACE_SECS);
        let ctx = Arc::new(DesktopIpcContext {
            daemon,
            hub: Some(Arc::clone(&hub)),
            telemetry: lp_telemetry,
            socket_path: dir.join("test.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
                &state_dir,
            )),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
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
        });

        let base_clone =
            |clone_id: &str,
             thread_id: u64,
             actor: &str,
             conv: Option<&str>,
             delivery: crate::daemon_config::DesktopDeliveryMode| {
                super::super::clone::CloneRecord {
                    clone_id: clone_id.to_owned(),
                    owner_bot: "bot-d".to_owned(),
                    parent_channel: 200,
                    thread_id,
                    name: clone_id.to_owned(),
                    engine: super::super::engines::ActiveEngine::Agy,
                    model: None,
                    planner: None,
                    effort: None,
                    fast: None,
                    trust_domain: "personal".to_owned(),
                    status: super::super::clone::CloneStatus::Active,
                    engine_sessions: BTreeMap::new(),
                    last_active_engine: None,
                    cwd: dir.clone(),
                    add_dirs: Vec::new(),
                    system_prompt_file: None,
                    sandbox: false,
                    linked_clones: std::collections::BTreeSet::new(),
                    linked_roots: std::collections::BTreeSet::new(),
                    created_epoch: 1,
                    archived_epoch: None,
                    watermark: 0,
                    desktop_actor: Some(actor.to_owned()),
                    desktop_conversation: conv.map(str::to_owned),
                    desktop_transcript_path: None,
                    pending_fork: false,
                    transport: None,
                    mirror_desktop_turns: false,
                    mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
                    desktop_delivery: delivery,
                    desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                    initial_brief: None,
                    fencing_epoch: 0,
                    teleport_id: None,
                    pending_ir_hydration: false,
                }
            };

        ctx.clones
            .insert(base_clone(
                "clone-inherit",
                4001,
                "lp-for-clone",
                None,
                crate::daemon_config::DesktopDeliveryMode::Pull,
            ))
            .unwrap();
        ctx.clones
            .insert(base_clone(
                "clone-dyn-push",
                4002,
                "dyn-push",
                Some(dyn_clone_id),
                crate::daemon_config::DesktopDeliveryMode::Push,
            ))
            .unwrap();
        ctx.clones
            .insert(base_clone(
                "clone-keep-push",
                4003,
                "lp-keep-push",
                None,
                crate::daemon_config::DesktopDeliveryMode::Pull,
            ))
            .unwrap();

        // 1. Enqueue item for lp-push and poll via SidecarPoll -> claimed + watch_targets include both local_peers.
        let lp_item = DesktopQueueItem {
            seq: 1,
            bot: "lp-push".to_owned(),
            lane_key: "local-lp-push".to_owned(),
            guild: 0,
            channel: 0,
            channel_alias: Some("local_peer".to_owned()),
            msg_id: 901,
            reference_id: None,
            sender_id: 0,
            sender_is_bot: true,
            sender_actor: Some("bot-d".to_owned()),
            sender_label: "bot-d".to_owned(),
            content: "ping".to_owned(),
            prompt: "ping".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 901,
            hop: 1,
            effective_max_hops: 10,
            one_way_wakeup: true,
            received_epoch: crate::live_trace::now_epoch_secs(),
            trace_channel: 0,
            trace_card_id: None,
            offline_notified: true,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(lp_item).unwrap();
        let poll = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::SidecarPoll {
                timeout_secs: Some(1),
                version: Some(super::super::VERSION.to_owned()),
            },
        );
        assert_eq!(poll["ok"], true);
        let items = poll["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["actor"], "lp-push");
        assert_eq!(items[0]["conversation_id"], lp_push_id);

        let wt = poll["watch_targets"].as_array().unwrap();
        assert!(wt.iter().any(|t| {
            t["actor"] == "lp-push" && t["conversation_id"] == lp_push_id && t["delivery"] == "push"
        }));
        assert!(wt.iter().any(|t| {
            t["actor"] == "lp-pull" && t["conversation_id"] == lp_pull_id && t["delivery"] == "pull"
        }));
        assert!(wt.iter().any(|t| {
            t["actor"] == "lp-keep-push"
                && t["conversation_id"] == lp_keep_push_id
                && t["delivery"] == "push"
        }));

        // Legacy wait on push local_peer exits cleanly with desktop_push.
        let w_lp = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Wait {
                bot: "lp-push".to_owned(),
                replace: true,
                timeout_secs: Some(1),
            },
        );
        assert_eq!(w_lp["ok"], true);
        assert_eq!(w_lp["mode"], "desktop_push");

        // DesktopGuard recognizes push and pull local_peers by transcript_path UUID.
        let g_push = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: lp_push_id.to_ascii_uppercase(),
                has_pending_async: false,
            },
        );
        assert_eq!(g_push["managed"], true);
        assert_eq!(g_push["actor"], "lp-push");
        assert_eq!(g_push["is_clone"], false);
        assert_eq!(g_push["delivery"], "push");
        assert_eq!(g_push["requires_waiter"], false);

        let g_pull = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: lp_pull_id.to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(g_pull["managed"], true);
        assert_eq!(g_pull["actor"], "lp-pull");
        assert_eq!(g_pull["is_clone"], false);
        assert_eq!(g_pull["delivery"], "pull");
        assert_eq!(g_pull["requires_waiter"], true);

        // 2. Clone bound to local_peer with desktop_conversation: None inherits UUID and toggles to push.
        let toggle = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::CloneDesktopDelivery {
                clone_id: "clone-inherit".to_owned(),
                delivery: "push".to_owned(),
            },
        );
        assert_eq!(toggle["ok"], true);
        assert_eq!(toggle["desktop_delivery"], "push");
        assert!(hub.is_push_actor("lp-for-clone"));
        let wt_after_toggle = collect_sidecar_watch_targets(&ctx);
        assert!(wt_after_toggle.iter().any(|t| {
            t.actor == "lp-for-clone" && t.conversation_id == lp_clone_id && t.delivery == "push"
        }));

        // 3. Archiving dynamic push clone removes it from push_actors & watch_targets; revive restores both.
        let arch = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::CloneArchive {
                clone_id: "clone-dyn-push".to_owned(),
                summary: None,
            },
        );
        assert_eq!(arch["ok"], true);
        assert!(!hub.is_push_actor("dyn-push"));
        assert!(
            !collect_sidecar_watch_targets(&ctx)
                .iter()
                .any(|t| t.actor == "dyn-push")
        );

        let rev = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::CloneRevive {
                clone_id: "clone-dyn-push".to_owned(),
            },
        );
        assert_eq!(rev["ok"], true);
        assert!(hub.is_push_actor("dyn-push"));
        assert!(
            collect_sidecar_watch_targets(&ctx)
                .iter()
                .any(|t| t.actor == "dyn-push" && t.delivery == "push")
        );

        // 4. Native thread lock removes dynamic push clone from push_actors; native unlock restores it.
        let dec_lock = super::super::clone::handle_thread_update_sync(
            &ctx,
            "bot-d",
            &super::super::clone::ThreadUpdateEvent {
                guild_id: 3,
                thread_id: 4002,
                archived: true,
                locked: true,
                name: Some("clone-dyn-push".to_owned()),
            },
            std::time::Instant::now(),
        );
        assert_eq!(
            dec_lock,
            super::super::clone::ThreadSyncDecision::SyncedArchive
        );
        assert!(!hub.is_push_actor("dyn-push"));

        let dec_unlock = super::super::clone::handle_thread_update_sync(
            &ctx,
            "bot-d",
            &super::super::clone::ThreadUpdateEvent {
                guild_id: 3,
                thread_id: 4002,
                archived: false,
                locked: false,
                name: Some("✅ clone-dyn-push".to_owned()),
            },
            std::time::Instant::now(),
        );
        assert_eq!(
            dec_unlock,
            super::super::clone::ThreadSyncDecision::SyncedRevive
        );
        assert!(hub.is_push_actor("dyn-push"));

        // 5. Archiving a clone bound to a push local_peer preserves that local_peer in push_actors.
        let arch_keep = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::CloneArchive {
                clone_id: "clone-keep-push".to_owned(),
                summary: None,
            },
        );
        assert_eq!(arch_keep["ok"], true);
        assert!(hub.is_push_actor("lp-keep-push"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn auto_reply_mode_sets_as_user_human_target_and_suppresses_desktop_guard_prompt() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-v0130-ipc-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let conv_id = "cccccccc-0000-0000-0000-000000000001";
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
            ],
            "local_peers": [{
                "actor_key": "perf-auto",
                "trust_domain": "personal",
                "queue_dir": dir.join("q-perf"),
                "conversation": conv_id,
                "delivery": "push",
                "desktop_reply_mode": "auto"
            }],
            "routes": [{
                "lane_key": "bot-d-solo",
                "channel": 200,
                "bot_actor": "bot-d",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q-d"),
                    "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                    "delivery": "push",
                    "desktop_reply_mode": "manual"
                }
            }]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let mut queues = BTreeMap::new();
        queues.insert(
            "bot-d".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
        );
        queues.insert(
            "perf-auto".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-perf")).unwrap(),
        );
        let hub = Arc::new(DesktopHub::new(queues));
        hub.set_push_actor("perf-auto", true);
        let clones =
            Arc::new(super::super::clone::CloneRegistry::open(&daemon.config.state_dir).unwrap());
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: Some(Arc::clone(&hub)),
            telemetry: Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("desktop.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones,
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
                &daemon.config.state_dir,
            )),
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

        let wt = collect_sidecar_watch_targets(&ctx);
        assert!(
            wt.iter()
                .any(|t| { t.actor == "perf-auto" && t.delivery == "push" && t.as_user_human })
        );
        assert!(
            wt.iter()
                .any(|t| { t.actor == "bot-d" && t.delivery == "push" && !t.as_user_human })
        );

        // Enqueue + ACK human message so unreplied_human_turn is recorded inside hub.
        let item = crate::desktop_pull::DesktopQueueItem {
            seq: 1,
            bot: "perf-auto".to_owned(),
            lane_key: "local-perf-auto".to_owned(),
            guild: 3,
            channel: 200,
            channel_alias: None,
            msg_id: 9501,
            reference_id: None,
            sender_id: 1,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "hi".to_owned(),
            prompt: "hi".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 9501,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: crate::live_trace::now_epoch_secs(),
            trace_channel: 200,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(item).unwrap();
        let _ = hub.sidecar_poll(
            &wt,
            crate::i18n::Locale::ZhCn,
            Duration::from_millis(0),
            Some("0.13.0"),
            &AtomicBool::new(false),
        );
        assert_eq!(hub.sidecar_ack("perf-auto", 9501, true, None)["ok"], true);

        let guard = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: conv_id.to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(guard["ok"], true);
        assert_eq!(guard["desktop_reply_mode"], "auto");
        assert!(guard["unreplied_human_turn"].is_null());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reload_delivery_set_wait_idle_details_and_startup_grace() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-v0112-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg_path = dir.join("daemon.json");
        let lp_uuid = "bbbbbbbb-0000-0000-0000-000000000001";
        let mut doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
            ],
            "routes": [
                {
                    "lane_key": "bot-d-solo",
                    "channel": 200,
                    "bot_actor": "bot-d",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                        "delivery": "pull"
                    }
                }
            ],
            "local_peers": [
                {
                    "actor_key": "lp-a",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-lp-a"),
                    "transcript_path": dir.join(format!("brain/{lp_uuid}/.system_generated/logs/transcript.jsonl")),
                    "delivery": "pull"
                },
                {
                    "actor_key": "lp-no-uuid",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-lp-nouuid"),
                    "delivery": "pull"
                }
            ]
        });
        let write_cfg = |val: &Value| {
            let raw = serde_json::to_vec_pretty(val).unwrap();
            std::fs::write(&cfg_path, &raw).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o600))
                    .unwrap();
            }
        };
        write_cfg(&doc);

        let daemon = Arc::new(super::super::check::load_and_compile(&cfg_path).unwrap());
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
        let mut queues = BTreeMap::new();
        for (k, p) in [
            ("bot-d", "q-d"),
            ("lp-a", "q-lp-a"),
            ("lp-no-uuid", "q-lp-nouuid"),
        ] {
            queues.insert(
                k.to_owned(),
                crate::desktop_pull::DesktopQueue::open(&dir.join(p)).unwrap(),
            );
        }
        let hub = Arc::new(DesktopHub::new(queues));
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let ctx = Arc::new(DesktopIpcContext {
            daemon,
            hub: Some(Arc::clone(&hub)),
            telemetry,
            socket_path: dir.join("test.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones,
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
                &state_dir,
            )),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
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
        });

        // 1. Startup grace (<10s): requires_waiter is false with startup_grace=true,
        //    yet unreplied_human_turn is still enforced.
        let human_item = DesktopQueueItem {
            seq: 1,
            bot: "bot-d".to_owned(),
            lane_key: "bot-d-solo".to_owned(),
            guild: 3,
            channel: 200,
            channel_alias: Some("solo".to_owned()),
            msg_id: 888,
            reference_id: None,
            sender_id: 1,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "hi".to_owned(),
            prompt: "hi".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 888,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: crate::live_trace::now_epoch_secs(),
            trace_channel: 200,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(human_item).unwrap();
        let stop_claim = AtomicBool::new(false);
        let _ = hub
            .wait_for_next("bot-d", true, Some(Duration::from_secs(1)), &stop_claim)
            .unwrap();

        let g_grace = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(g_grace["startup_grace"], true);
        assert_eq!(g_grace["requires_waiter"], false);
        assert_eq!(g_grace["unreplied_human_turn"]["msg_id"], 888);

        ctx.telemetry
            .advance_uptime_for_test(DESKTOP_GUARD_STARTUP_GRACE_SECS);
        let g_strict = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DesktopGuard {
                conversation_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
                has_pending_async: false,
            },
        );
        assert_eq!(g_strict["startup_grace"], false);
        assert_eq!(g_strict["requires_waiter"], true);
        hub.complete_turn_ex("bot-d", Some(888), true, true);

        // 2. Ephemeral delivery set (`all` push skips lp-no-uuid; single pull overrides).
        let ds_all = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DeliverySet {
                target: "all".to_owned(),
                delivery: "push".to_owned(),
            },
        );
        assert_eq!(ds_all["ok"], true);
        assert_eq!(ds_all["ephemeral"], true);
        assert_eq!(ds_all["skipped_actors"], json!(["lp-no-uuid"]));
        assert!(hub.is_push_actor("bot-d"));
        assert!(hub.is_push_actor("lp-a"));
        let wt_push = collect_sidecar_watch_targets(&ctx);
        assert!(
            wt_push
                .iter()
                .any(|t| t.actor == "bot-d" && t.delivery == "push")
        );
        assert!(
            wt_push
                .iter()
                .any(|t| t.actor == "lp-a" && t.delivery == "push")
        );

        let ds_one = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::DeliverySet {
                target: "bot-d".to_owned(),
                delivery: "pull".to_owned(),
            },
        );
        assert_eq!(ds_one["ok"], true);
        assert!(!hub.is_push_actor("bot-d"));
        assert!(hub.is_push_actor("lp-a"));
        assert_eq!(
            handle_desktop_ipc(
                &ctx,
                DesktopIpcRequest::DeliverySet {
                    target: "lp-no-uuid".to_owned(),
                    delivery: "push".to_owned(),
                },
            )["error"],
            "missing_desktop_conversation"
        );
        assert_eq!(
            handle_desktop_ipc(
                &ctx,
                DesktopIpcRequest::DeliverySet {
                    target: "ghost".to_owned(),
                    delivery: "pull".to_owned(),
                },
            )["error"],
            "delivery_actor_unknown"
        );

        // 3. Reload: bad config fails closed without disturbing ephemeral state.
        let mut bad = doc.clone();
        bad["version"] = json!(99);
        write_cfg(&bad);
        assert_eq!(
            handle_desktop_ipc(&ctx, DesktopIpcRequest::Reload)["ok"],
            false
        );
        assert!(hub.is_push_actor("lp-a"));

        // Good reload applies declarative routes.delivery + local_peers + detects restart_required
        // and clears ephemeral overrides.
        doc["routes"][0]["runtime"]["delivery"] = json!("push");
        doc["local_peers"][0]["delivery"] = json!("push");
        doc["locale"] = json!("zh-CN");
        write_cfg(&doc);
        let rel = handle_desktop_ipc(&ctx, DesktopIpcRequest::Reload);
        assert_eq!(rel["ok"], true);
        assert_eq!(rel["cleared_ephemeral_count"], 2);
        let rf = rel["reloaded_fields"].as_array().unwrap();
        assert!(rf.iter().any(|v| v == "routes.delivery"));
        assert!(rf.iter().any(|v| v == "local_peers"));
        assert_eq!(rel["restart_required"], json!(["locale"]));
        assert!(hub.is_push_actor("bot-d"));
        assert!(hub.is_push_actor("lp-a"));

        // 4. Zero-freeze drain --wait-idle keeps draining=false on timeout and includes in_flight_details;
        //    then latches draining=true atomically once work finishes.
        let _lane_busy = ctx
            .telemetry
            .lanes
            .get("bot-d-solo")
            .map(super::super::telemetry::LaneTelemetry::enter_in_flight);
        let st_snap = handle_desktop_ipc(&ctx, DesktopIpcRequest::Status);
        let details = st_snap["in_flight_details"].as_array().unwrap();
        assert_eq!(details.len(), 1);
        assert_eq!(details[0]["id"], "bot-d-solo");
        assert_eq!(details[0]["kind"], "lane");
        assert_eq!(details[0]["engine"], "desktop_pull");

        let wi_to = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: Some(5),
                wait_idle_secs: Some(1),
                cancel: false,
                headless_only: false,
            },
        );
        assert_eq!(wi_to["ok"], false);
        assert_eq!(wi_to["error"], "drain_wait_idle_timeout");
        assert_eq!(wi_to["draining"], false);
        assert!(!ctx.telemetry.is_draining());
        assert_eq!(wi_to["in_flight_details"].as_array().unwrap().len(), 1);
        drop(_lane_busy);

        let tel_bg = Arc::clone(&ctx.telemetry);
        let releaser = std::thread::spawn(move || {
            let _g = tel_bg
                .lanes
                .get("bot-d-solo")
                .map(super::super::telemetry::LaneTelemetry::enter_in_flight);
            std::thread::sleep(Duration::from_millis(200));
        });
        std::thread::sleep(Duration::from_millis(40));
        let wi_ok = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: Some(5),
                wait_idle_secs: Some(5),
                cancel: false,
                headless_only: false,
            },
        );
        releaser.join().unwrap();
        assert_eq!(wi_ok["ok"], true);
        assert_eq!(wi_ok["drained"], true);
        assert_eq!(wi_ok["draining"], true);
        assert!(ctx.telemetry.is_draining());
        let _ = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: None,
                wait_idle_secs: None,
                cancel: true,
                headless_only: false,
            },
        );

        // 4b. When only an external desktop push actor has an in-flight turn,
        //     default drain times out while `--headless-only` latches
        //     immediately and still reports `desktop_in_flight`.
        let desktop_item = DesktopQueueItem {
            seq: 2,
            bot: "bot-d".to_owned(),
            lane_key: "bot-d-solo".to_owned(),
            guild: 3,
            channel: 200,
            channel_alias: Some("solo".to_owned()),
            msg_id: 889,
            reference_id: None,
            sender_id: 1,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "Owner".to_owned(),
            content: "hi".to_owned(),
            prompt: "hi".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 889,
            hop: 0,
            effective_max_hops: 10,
            one_way_wakeup: false,
            received_epoch: crate::live_trace::now_epoch_secs(),
            trace_channel: 200,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(desktop_item).unwrap();
        let watch = collect_sidecar_watch_targets(&ctx);
        let _ = hub.sidecar_poll(
            &watch,
            crate::i18n::Locale::En,
            Duration::from_millis(50),
            Some("0.20.3"),
            &stop_claim,
        );
        assert_eq!(hub.in_flight("bot-d").map(|i| i.msg_id), Some(889));
        let d_block = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: Some(5),
                wait_idle_secs: Some(1),
                cancel: false,
                headless_only: false,
            },
        );
        assert_eq!(d_block["ok"], false);
        assert_eq!(d_block["error"], "drain_wait_idle_timeout");
        assert_eq!(d_block["desktop_in_flight"], json!(["bot-d"]));
        let d_hl = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: Some(5),
                wait_idle_secs: Some(5),
                cancel: false,
                headless_only: true,
            },
        );
        assert_eq!(d_hl["ok"], true);
        assert_eq!(d_hl["drained"], true);
        assert_eq!(d_hl["headless_only"], true);
        assert_eq!(d_hl["desktop_in_flight"], json!(["bot-d"]));
        let sh_resp = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Shutdown {
                grace_secs: Some(99),
            },
        );
        assert_eq!(sh_resp["ok"], true);
        assert_eq!(sh_resp["stopping"], true);
        assert_eq!(sh_resp["draining"], true);
        assert_eq!(sh_resp["grace_secs"], 60);
        assert!(ctx.telemetry.is_shutdown_requested());
        assert_eq!(ctx.telemetry.shutdown_grace_secs(), 60);
        assert!(ctx.telemetry.is_draining());
        let _ = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Drain {
                timeout_secs: None,
                wait_idle_secs: None,
                cancel: true,
                headless_only: false,
            },
        );
        hub.complete_turn_ex("bot-d", Some(889), true, true);

        // 5. CockpitSeen resolves actor key, numeric channel ID, --all, and rejects unknown targets.
        let solo_ch = ctx.daemon.actor_solo_channel("bot-d").unwrap().get();
        let other_ch = 9_800_000_000_000_000u64 + (std::process::id() as u64) * 10 + 1;
        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(solo_ch);
        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(other_ch);
        super::super::cockpit::record_recent_completion(
            "bot-d",
            solo_ch,
            Some(101),
            false,
            true,
            Some("bot-d reply"),
        );
        super::super::cockpit::record_recent_completion(
            "bot-d",
            other_ch,
            Some(102),
            false,
            true,
            Some("other reply"),
        );
        let r_actor = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::CockpitSeen {
                target: Some("bot-d".to_owned()),
                all: false,
            },
        );
        assert_eq!(r_actor["ok"], true);
        assert_eq!(r_actor["channel_id"], solo_ch);
        assert_eq!(r_actor["cleared"], true);
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(solo_ch),
            0
        );
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(other_ch),
            1
        );
        let r_miss = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::CockpitSeen {
                target: Some("no-such-actor".to_owned()),
                all: false,
            },
        );
        assert_eq!(r_miss["ok"], false);
        assert_eq!(r_miss["error"], "cockpit_target_not_found");
        let r_num = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::CockpitSeen {
                target: Some(other_ch.to_string()),
                all: false,
            },
        );
        assert_eq!(r_num["ok"], true);
        assert_eq!(r_num["cleared"], true);
        assert_eq!(
            super::super::cockpit::recent_completions_count_for_channel(other_ch),
            0
        );
        let r_all = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::CockpitSeen {
                target: None,
                all: true,
            },
        );
        assert_eq!(r_all["ok"], true);
        assert_eq!(r_all["all"], true);
        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(solo_ch);
        let _ = super::super::cockpit::mark_channel_seen_in_global_for_test(other_ch);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn desktop_clone_spawn_sync_metadata_and_lossless_rotation_end_to_end() {
        use crate::desktop_pull::{SidecarConvState, SidecarWatchTarget};
        use crate::preview::PreviewHttp;
        use std::sync::atomic::Ordering;
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };

        struct MockDiscord;
        impl Middleware for MockDiscord {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().to_string();
                let path = req.uri().path().to_owned();
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"20","bot":true}"#.to_vec()))?);
                }
                if method == "PUT" && path.contains("/thread-members/") {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(Vec::new()))?);
                }
                if path.ends_with("/threads") {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"99990001"}"#.to_vec()))?);
                }
                if path.ends_with("/messages") {
                    return Ok(Response::builder().status(200).body(
                        Body::builder()
                            .data(br#"{"id":"99990002","channel_id":"99990001"}"#.to_vec()),
                    )?);
                }
                Ok(Response::builder().status(200).body(
                    Body::builder()
                        .data(br#"{"id":"99990001","archived":true,"locked":true}"#.to_vec()),
                )?)
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "batonbird-stage3-e2e-{}-{}",
            std::process::id(),
            crate::live_trace::now_epoch_secs()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let lp_old = "aaaaaaaa-1111-2222-3333-444444444444";
        let lp_new = "bbbbbbbb-1111-2222-3333-444444444444";
        let route_new = "cccccccc-1111-2222-3333-444444444444";
        let clone_conv = "dddddddd-1111-2222-3333-444444444444";
        let clone_new = "eeeeeeee-1111-2222-3333-444444444444";
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
            ],
            "routes": [
                {
                    "lane_key": "bot-d-solo",
                    "channel": 200,
                    "bot_actor": "bot-d",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "delivery": "push"
                    }
                }
            ],
            "local_peers": [
                {
                    "actor_key": "lp-ops",
                    "queue_dir": dir.join("q-lp"),
                    "transcript_path": dir.join(format!("brain/{lp_old}/.system_generated/logs/transcript.jsonl")),
                    "delivery": "push"
                }
            ]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let mut queues = BTreeMap::new();
        queues.insert(
            "bot-d".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
        );
        queues.insert(
            "lp-ops".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-lp")).unwrap(),
        );
        let hub = Arc::new(DesktopHub::new(queues));
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(MockDiscord),
                Id::new(20).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let mut clients = BTreeMap::new();
        clients.insert("bot-d".to_owned(), api);
        let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
        let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        ));
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: Some(Arc::clone(&hub)),
            telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("s.sock"),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::clone(&clones),
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides: Arc::clone(&overrides),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
            )),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(super::super::ask::AskStore::open(&state_dir).unwrap()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::default()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        });

        // 1. Offline sidecar fails closed before spawning any desktop clone.
        let offline = super::super::clone::handle_clone_spawn(
            &ctx, "bot-d", "Desk", "agy", None, None, None, None, true, None, false, None, "brief",
        );
        assert_eq!(offline["error"], "sidecar_offline");

        // 2. Fake sidecar responder loop handling Get / Create / Update / Metadata.
        let recorded_ops: Arc<std::sync::Mutex<Vec<Value>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let rec_bg = Arc::clone(&recorded_ops);
        let hub_bg = Arc::clone(&hub);
        let stop_sc = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop_sc);
        let create_seq = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sc_thread = std::thread::spawn(move || {
            let new_ids = [clone_conv, route_new, clone_new, lp_new];
            while !stop_bg.load(Ordering::Acquire) {
                let p = hub_bg.sidecar_poll(
                    &[] as &[SidecarWatchTarget],
                    crate::i18n::Locale::En,
                    Duration::from_millis(50),
                    Some("0.12.0"),
                    &stop_bg,
                );
                for job in p["commands"].as_array().into_iter().flatten() {
                    let cmd_id = job["cmd_id"].as_u64().unwrap();
                    let cmd = &job["command"];
                    rec_bg.lock().unwrap().push(cmd.clone());
                    let op = cmd["op"].as_str().unwrap_or("");
                    let payload = match op {
                        "get_conversation" => json!({
                            "conversation_id": cmd["conversation_id"],
                            "project_id": "proj-x",
                            "environment_id": "env-x",
                            "title": "Existing Title",
                            "run_state": "RUN_STATE_IDLE"
                        }),
                        "create_conversation" => {
                            let idx = create_seq.fetch_add(1, Ordering::AcqRel);
                            let id = new_ids[idx % new_ids.len()];
                            json!({
                                "conversation_id": id,
                                "project_id": cmd["project_id"],
                                "title": cmd["title"],
                                "run_state": "RUN_STATE_RUNNING"
                            })
                        }
                        "update_conversation" => json!({
                            "conversation_id": cmd["conversation_id"],
                            "title": cmd["title"],
                            "archived": cmd["archived"].as_bool().unwrap_or(false)
                        }),
                        "get_conversation_metadata" => json!({
                            "conversation_id": cmd["conversation_id"],
                            "workspace_uris": ["file:///ws"],
                            "root_conversation_id": cmd["conversation_id"]
                        }),
                        _ => json!({}),
                    };
                    hub_bg.complete_sidecar_command(cmd_id, true, None, Some(payload));
                }
            }
        });
        // Wait for first poll to mark sidecar healthy.
        while !hub.is_sidecar_healthy() {
            std::thread::sleep(Duration::from_millis(10));
        }

        // 3. Desktop clone spawn inherits project_id + environment_id and sets push delivery.
        let spawned = super::super::clone::handle_clone_spawn(
            &ctx,
            "bot-d",
            "Desk Worker",
            "agy",
            Some("flash_lite"),
            None,
            None,
            None,
            true,
            None,
            true,
            Some("all"),
            "Run triage",
        );
        assert_eq!(spawned["ok"], true, "spawned={spawned}");
        assert_eq!(spawned["mode"], "desktop_push");
        assert_eq!(spawned["conversation_id"], clone_conv);
        assert_eq!(spawned["project_id"], "proj-x");
        let cid = spawned["clone"]["clone_id"].as_str().unwrap().to_owned();
        let wt = collect_sidecar_watch_targets(&ctx);
        assert!(wt.iter().any(|t| {
            t.actor == cid && t.conversation_id == clone_conv && t.delivery == "push"
        }));

        // 4. sidecar metadata returns conversation + metadata.
        let meta = handle_sidecar_metadata(&ctx, "bot-d");
        assert_eq!(meta["ok"], true);
        assert_eq!(meta["conversation"]["project_id"], "proj-x");
        assert_eq!(meta["metadata"]["workspace_uris"], json!(["file:///ws"]));

        // 5. Authoritative RUN_STATE_RUNNING blocks rotation fail-closed.
        hub.sidecar_report_states(vec![SidecarConvState {
            actor: "bot-d".to_owned(),
            conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
            run_state: "RUN_STATE_RUNNING".to_owned(),
            reachable: true,
            update_time: None,
        }]);
        assert_eq!(
            handle_session_rotate(&ctx, "bot-d", None, None, None, None, false)["error"],
            "session_busy"
        );
        hub.sidecar_report_states(vec![SidecarConvState {
            actor: "bot-d".to_owned(),
            conversation_id: "11111111-2222-3333-4444-555555555555".to_owned(),
            run_state: "RUN_STATE_IDLE".to_owned(),
            reachable: true,
            update_time: None,
        }]);

        // 6. Lossless desktop rotation for route, desktop clone, and local_peer.
        let rot_route = handle_session_rotate(
            &ctx,
            "bot-d",
            None,
            Some("flash"),
            Some("Fresh Bot D"),
            Some("Carry context forward"),
            true,
        );
        assert_eq!(rot_route["ok"], true, "rot_route={rot_route}");
        assert_eq!(rot_route["kind"], "desktop_route");
        assert_eq!(rot_route["new_session_id"], route_new);
        assert_eq!(rot_route["old_conversation_archived"], true);
        assert_eq!(
            handle_desktop_guard(&ctx, route_new, false)["actor"],
            "bot-d"
        );

        let rot_clone = handle_session_rotate(&ctx, &cid, None, None, None, None, false);
        assert_eq!(rot_clone["ok"], true, "rot_clone={rot_clone}");
        assert_eq!(rot_clone["kind"], "desktop_clone");
        assert_eq!(rot_clone["new_session_id"], clone_new);
        assert_eq!(
            clones.get(&cid).unwrap().desktop_conversation.as_deref(),
            Some(clone_new)
        );

        let rot_lp =
            handle_session_rotate(&ctx, "lp-ops", None, None, None, Some("LP handoff"), true);
        assert_eq!(rot_lp["ok"], true, "rot_lp={rot_lp}");
        assert_eq!(rot_lp["kind"], "desktop_local_peer");
        assert_eq!(rot_lp["new_session_id"], lp_new);
        assert_eq!(handle_desktop_guard(&ctx, lp_new, false)["actor"], "lp-ops");

        // 7. Rename / archive / revive trigger async UpdateConversation annotations.
        let rn = super::super::clone::handle_clone_rename(&ctx, &cid, "Desk Renamed");
        assert_eq!(rn["ok"], true);
        let ar = super::super::clone::handle_clone_archive(&ctx, &cid, Some("Done"));
        assert_eq!(ar["ok"], true);
        let rv = super::super::clone::handle_clone_revive(&ctx, &cid);
        assert_eq!(rv["ok"], true);

        let wait_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < wait_deadline {
            let ops = recorded_ops.lock().unwrap();
            let has_rename = ops
                .iter()
                .any(|o| o["op"] == "update_conversation" && o["title"] == "Desk Renamed");
            let has_arch = ops.iter().any(|o| {
                o["op"] == "update_conversation"
                    && o["conversation_id"] == clone_new
                    && o["archived"] == true
            });
            let has_unarch = ops.iter().any(|o| {
                o["op"] == "update_conversation"
                    && o["conversation_id"] == clone_new
                    && o["archived"] == false
            });
            if has_rename && has_arch && has_unarch {
                break;
            }
            drop(ops);
            std::thread::sleep(Duration::from_millis(20));
        }
        let ops = recorded_ops.lock().unwrap();
        assert!(ops.iter().any(|o| {
            o["op"] == "create_conversation"
                && o["prompt"]
                    .as_str()
                    .is_some_and(|p| p.contains(super::super::sidecar::BOOTSTRAP_PROMPT_MARKER))
                && o["environment_id"] == "env-x"
        }));
        assert!(
            ops.iter()
                .any(|o| { o["op"] == "update_conversation" && o["title"] == "Desk Renamed" })
        );
        assert!(ops.iter().any(|o| {
            o["op"] == "update_conversation"
                && o["conversation_id"] == clone_new
                && o["archived"] == true
        }));
        assert!(ops.iter().any(|o| {
            o["op"] == "update_conversation"
                && o["conversation_id"] == clone_new
                && o["archived"] == false
        }));
        drop(ops);

        stop_sc.store(true, Ordering::Release);
        hub.notify_sidecar();
        sc_thread.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn collect_in_flight_details_picks_newest_trace_entry_when_duplicates_exist() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-newest-trace-{}-{}",
            std::process::id(),
            crate::live_trace::now_epoch_secs()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": &state_dir,
            "bots": [
                {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
            ],
            "routes": [
                {
                    "lane_key": "bot-d-solo",
                    "channel": 200,
                    "bot_actor": "bot-d",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "delivery": "push"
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
        let mut q = crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap();
        q.enqueue(crate::desktop_pull::DesktopQueueItem {
            seq: 0,
            bot: "bot-d".to_owned(),
            lane_key: "bot-d-solo".to_owned(),
            guild: 3,
            channel: 200,
            channel_alias: None,
            msg_id: 9001,
            reference_id: None,
            sender_id: 1,
            sender_is_bot: false,
            sender_actor: None,
            sender_label: "owner".to_owned(),
            content: "hi".to_owned(),
            prompt: "hi".to_owned(),
            is_collab: false,
            deliver_to_home: false,
            chain_root: 9001,
            hop: 0,
            effective_max_hops: 5,
            one_way_wakeup: false,
            received_epoch: 1_800_000_050,
            trace_channel: 200,
            trace_card_id: None,
            offline_notified: false,
            ping_owner_on_reply: false,
        })
        .unwrap();
        let _ = q.claim_next_push_with_policy("bot-d", true).unwrap();
        let mut queues = BTreeMap::new();
        queues.insert("bot-d".to_owned(), q);
        let hub = Arc::new(DesktopHub::new(queues));

        let reg =
            Arc::new(super::super::trace_observer::ActiveTraceRegistry::open(&state_dir).unwrap());
        let _trace_reg_guard =
            super::super::trace_observer::install_global_registry_for_test(Arc::clone(&reg));
        reg.register(super::super::trace_observer::ActiveTraceEntry {
            channel_id: 200,
            card_msg_id: 1001,
            actor_key: "bot-d".to_owned(),
            runtime_kind: super::super::trace_observer::TraceRuntimeKind::Desktop,
            started_epoch: 1_800_000_010,
            is_v2: true,
            header_note: Some("stale zombie header".to_owned()),
        });
        reg.register(super::super::trace_observer::ActiveTraceEntry {
            channel_id: 200,
            card_msg_id: 2002,
            actor_key: "bot-d".to_owned(),
            runtime_kind: super::super::trace_observer::TraceRuntimeKind::Desktop,
            started_epoch: 1_800_000_060,
            is_v2: true,
            header_note: Some("latest active header".to_owned()),
        });

        let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
        let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        ));
        let ctx = DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: Some(hub),
            telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("s.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones,
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides,
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
            )),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(super::super::ask::AskStore::open(&state_dir).unwrap()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::default()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        };

        let details = collect_in_flight_details(&ctx);
        let desk = details
            .iter()
            .find(|d| d["kind"] == "desktop")
            .expect("desktop in_flight");
        assert_eq!(desk["current_step"], "latest active header");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn status_includes_top_level_version_and_handoff_export_respects_filters_and_restrictions() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-status-ver-handoff-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let codex_home = dir.join("codex");
        let day_dir = codex_home.join("sessions/2026/12/29");
        std::fs::create_dir_all(&day_dir).unwrap();
        let rollout = day_dir.join("rollout-2026-12-29T10-00-00-sess-exp-1.jsonl");
        let lines = [
            r#"{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"type":"text","text":"Check ticket BR111"}]}}}"#,
            r#"{"type":"event_msg","payload":{"type":"task_complete","last_agent_message":"Ticket BR111 done."}}"#,
            r#"{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"type":"text","text":"Check ticket BR222"}]}}}"#,
            r#"{"type":"event_msg","payload":{"type":"task_complete","last_agent_message":"Ticket BR222 done."}}"#,
        ];
        std::fs::write(&rollout, lines.join("\n")).unwrap();

        let daemon = Arc::new(
            crate::daemon_config::ValidatedDaemon::compile(
                crate::daemon_config::DaemonConfig::from_json_bytes(
                    &serde_json::to_vec(&json!({
                        "version": 1,
                        "guild": 10,
                        "owner": 20,
                        "state_dir": state_dir,
                        "bots": [{"actor_key": "ops", "bot": 30, "keychain_service": "s", "keychain_account": "a"}],
                        "routes": [{
                            "lane_key": "ops-solo",
                            "bot_actor": "ops",
                            "channel": 40,
                            "surface": {"kind": "private_solo"},
                            "runtime": {
                                "kind": "codex",
                                "cwd": dir,
                                "executable": crate::platform::paths::test_dummy_executable(),
                                "codex_home": codex_home,
                                "session_id": "sess-exp-1",
                                "model": "gpt-5.4",
                                "effort": "medium"
                            }
                        }]
                    }))
                    .unwrap(),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
        clones
            .insert(super::super::clone::CloneRecord {
                clone_id: "c-restricted".to_owned(),
                owner_bot: "ops".to_owned(),
                parent_channel: 40,
                thread_id: 50,
                name: "Restricted".to_owned(),
                engine: super::super::engines::ActiveEngine::Codex,
                model: None,
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "family_restricted".to_owned(),
                status: super::super::clone::CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: std::collections::BTreeSet::new(),
                linked_roots: std::collections::BTreeSet::new(),
                created_epoch: 100,
                archived_epoch: None,
                watermark: 50,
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
        let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        ));
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: None,
            telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("s.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones,
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides,
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
            )),
            explicit_handbacks: Arc::new(super::super::peer_bus::ExplicitHandbackTracker::default()),
            ask_store: Arc::new(super::super::ask::AskStore::open(&state_dir).unwrap()),
            session_pool: Arc::new(super::super::session_pool::EngineSessionPool::default()),
            lifecycle_runner: Arc::new(super::super::lifecycle_hooks::LifecycleHookRunner::new()),
            wakes: Arc::new(super::super::wake::WakeStore::new_in_memory()),
            image_guard: Arc::new(crate::daemon::image_guard::ImageGuardStore::in_memory()),
            federation: None,
            live: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
        });

        let status = handle_desktop_ipc(&ctx, DesktopIpcRequest::Status);
        assert_eq!(status["version"], env!("CARGO_PKG_VERSION"));

        let exp = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::HandoffExport {
                target: "ops".to_owned(),
                engine: Some("codex".to_owned()),
                search: Some("BR222".to_owned()),
                last: Some(5),
            },
        );
        assert_eq!(exp["ok"], true);
        assert_eq!(exp["total_matched"], 1);
        assert!(
            exp["markdown"]
                .as_str()
                .unwrap()
                .contains("Ticket BR222 done.")
        );

        let denied = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::HandoffExport {
                target: "c-restricted".to_owned(),
                engine: None,
                search: None,
                last: None,
            },
        );
        assert_eq!(denied["ok"], false);
        assert_eq!(denied["error"], "handoff_export_forbidden");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn collect_sidecar_watch_targets_and_rotate_resolve_desktop_model_priority() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-ipc-desktop-model-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let c_route = "aaaaaaaa-bbbb-cccc-dddd-000000000001";
        let c_lp = "aaaaaaaa-bbbb-cccc-dddd-000000000002";
        let c_unres = "aaaaaaaa-bbbb-cccc-dddd-000000000003";
        let c_clone = "aaaaaaaa-bbbb-cccc-dddd-000000000004";
        let tp_route_logs = dir
            .join("brain")
            .join(c_route)
            .join(".system_generated/logs");
        let tp_lp_logs = dir.join("brain").join(c_lp).join(".system_generated/logs");
        let ann_dir = dir.join("annotations");
        std::fs::create_dir_all(&tp_route_logs).unwrap();
        std::fs::create_dir_all(&tp_lp_logs).unwrap();
        std::fs::create_dir_all(&ann_dir).unwrap();
        let tp_route = tp_route_logs.join("transcript.jsonl");
        let tp_lp = tp_lp_logs.join("transcript.jsonl");
        std::fs::write(
            &tp_route,
            concat!(
                r#"{"type":"USER_INPUT","created_at":"2026-12-30T01:00:00Z","content":"<USER_REQUEST>hi</USER_REQUEST>"}"#,
                "\n",
                r#"{"type":"PLANNER_RESPONSE","created_at":"2026-12-30T01:00:05Z","model":"gemini-4-hydrogen-tiered-xhigh","tool_calls":[]}"#,
                "\n",
            ),
        )
        .unwrap();
        std::fs::write(
            &tp_lp,
            concat!(
                r#"{"type":"USER_INPUT","content":"<USER_REQUEST>hi</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from None to Gemini Neon (High).</USER_SETTINGS_CHANGE>"}"#,
                "\n",
                r#"{"type":"PLANNER_RESPONSE","model":"gemini-4-hydrogen-tiered-xhigh","tool_calls":[]}"#,
                "\n",
            ),
        )
        .unwrap();
        std::fs::write(
            ann_dir.join(format!("{c_lp}.pbtxt")),
            r#"plan_execute:true"#,
        )
        .unwrap();

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "bot-d", "bot": 20, "keychain_service": "s", "keychain_account": "d"}
            ],
            "routes": [
                {
                    "lane_key": "bot-d-solo",
                    "channel": 200,
                    "bot_actor": "bot-d",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-d"),
                        "conversation": c_route,
                        "transcript_path": tp_route,
                        "delivery": "push",
                        "desktop_reply_mode": "auto",
                        "desktop_model": "gemini-4-neon-high"
                    }
                }
            ],
            "local_peers": [
                {
                    "actor_key": "lp-tr",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-lp"),
                    "transcript_path": tp_lp,
                    "delivery": "push",
                    "desktop_reply_mode": "auto"
                },
                {
                    "actor_key": "lp-unres",
                    "trust_domain": "personal",
                    "queue_dir": dir.join("q-u"),
                    "conversation": c_unres,
                    "transcript_path": dir.join("missing.jsonl"),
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
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let clones = Arc::new(super::super::clone::CloneRegistry::open(&state_dir).unwrap());
        clones
            .insert(super::super::clone::CloneRecord {
                clone_id: "c-desk".to_owned(),
                owner_bot: "bot-d".to_owned(),
                thread_id: 901,
                name: "DeskClone".to_owned(),
                engine: super::super::engines::ActiveEngine::Agy,
                model: Some("gemini-4-carbon-high".to_owned()),
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
                status: super::super::clone::CloneStatus::Active,
                engine_sessions: BTreeMap::new(),
                last_active_engine: None,
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: std::collections::BTreeSet::new(),
                linked_roots: std::collections::BTreeSet::new(),
                created_epoch: 1,
                archived_epoch: None,
                watermark: 0,
                desktop_actor: Some("c-desk-actor".to_owned()),
                desktop_conversation: Some(c_clone.to_owned()),
                desktop_transcript_path: None,
                pending_fork: false,
                parent_channel: 200,
                transport: None,
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Push,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Auto,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();
        let overrides = Arc::new(super::super::overrides::RuntimeOverridesStore::open(
            &state_dir,
        ));
        let mut queues = BTreeMap::new();
        queues.insert(
            "bot-d".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-d")).unwrap(),
        );
        let hub = Arc::new(crate::desktop_pull::DesktopHub::new(queues));
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let ctx = Arc::new(DesktopIpcContext {
            daemon,
            hub: Some(Arc::clone(&hub)),
            telemetry,
            socket_path: dir.join("test.sock"),
            clients: BTreeMap::new(),
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones,
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides,
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                Duration::from_secs(60),
                None,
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
        });

        let targets = collect_sidecar_watch_targets(&ctx);
        let find = |actor: &str| targets.iter().find(|t| t.actor == actor).unwrap();
        // Tiered transcript fallback lets static config.desktop_model rescue bot-d.
        assert_eq!(
            find("bot-d").as_user_model.as_deref(),
            Some("gemini-4-neon-high")
        );
        assert_eq!(
            find("bot-d").as_user_model_source.as_deref(),
            Some("config")
        );
        // Transcript + annotations recovers Orchestrator (Neon) from tiered fallback.
        assert_eq!(
            find("lp-tr").as_user_model.as_deref(),
            Some(crate::neon::MODEL)
        );
        assert_eq!(
            find("lp-tr").as_user_model_source.as_deref(),
            Some("transcript")
        );
        // Missing transcript yields None / unresolved.
        assert!(find("lp-unres").as_user_model.is_none());
        assert_eq!(
            find("lp-unres").as_user_model_source.as_deref(),
            Some("unresolved")
        );
        // Desktop clone resolves rec.model.
        assert_eq!(
            find("c-desk-actor").as_user_model.as_deref(),
            Some("gemini-4-carbon-high")
        );
        assert_eq!(
            find("c-desk-actor").as_user_model_source.as_deref(),
            Some("config")
        );

        // Verify handle_session_rotate preserves configured desktop_model when CLI --model is omitted.
        let stop = AtomicBool::new(false);
        let _ = hub.sidecar_poll(
            &[],
            crate::i18n::Locale::En,
            Duration::ZERO,
            Some("0.16.3"),
            &stop,
        );
        let hub_bg = Arc::clone(&hub);
        let sidecar_sim = std::thread::spawn(move || {
            let mut captured_create_model = None;
            let mut got_create = false;
            for _ in 0..40 {
                let p = hub_bg.sidecar_poll(
                    &[],
                    crate::i18n::Locale::En,
                    Duration::from_millis(50),
                    Some("0.16.3"),
                    &stop,
                );
                for cmd in p["commands"].as_array().into_iter().flatten() {
                    let cmd_id = cmd["cmd_id"].as_u64().unwrap();
                    let op = cmd["command"]["op"].as_str().unwrap_or("");
                    if op == "get_conversation" {
                        hub_bg.complete_sidecar_command(
                            cmd_id,
                            true,
                            None,
                            Some(json!({"title": "Bot D", "project_id": "p1"})),
                        );
                    } else if op == "create_conversation" {
                        captured_create_model = cmd["command"]["model"].as_str().map(str::to_owned);
                        got_create = true;
                        hub_bg.complete_sidecar_command(
                            cmd_id,
                            true,
                            None,
                            Some(
                                json!({"conversation_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"}),
                            ),
                        );
                    }
                }
                if got_create {
                    break;
                }
            }
            captured_create_model
        });
        let rot = handle_session_rotate(&ctx, "bot-d", None, None, None, None, false);
        assert_eq!(rot["ok"], true);
        assert_eq!(
            sidecar_sim.join().unwrap().as_deref(),
            Some("gemini-4-neon-high")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_desktop_as_user_model_lww_sync_all_cases() {
        let dir = std::env::temp_dir().join(format!("bb-as-user-lww-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cid = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
        let tr = dir
            .join("brain")
            .join(cid)
            .join(".system_generated")
            .join("logs")
            .join("transcript.jsonl");
        std::fs::create_dir_all(tr.parent().unwrap()).unwrap();
        let t100 = crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T01:00:00Z").unwrap();
        let t200 = crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T02:00:00Z").unwrap();
        let t300 = crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T03:00:00Z").unwrap();

        // 1. Bare PLANNER_RESPONSE without `<USER_SETTINGS_CHANGE>` must NOT overwrite
        //    static `config.desktop_model` (prevents Orchestrator downgrade lock-in).
        std::fs::write(
            &tr,
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T01:00:00Z\",\"content\":\"hi\"}\n\
             {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T01:00:05Z\",\"model\":\"gemini-helium-high\"}\n",
        )
        .unwrap();
        let (m1, s1) = resolve_desktop_as_user_model(
            None,
            Some("gemini-pro-orchestrator-neon".to_owned()),
            Some(&tr),
            cid,
        );
        assert_eq!(m1.as_deref(), Some("gemini-pro-orchestrator-neon"));
        assert_eq!(s1, "config");

        // 1b. Bare session with NO config/override/settings still falls back to telemetry.
        let (m1b, s1b) = resolve_desktop_as_user_model(None, None, Some(&tr), cid);
        assert_eq!(m1b.as_deref(), Some("gemini-helium-high"));
        assert_eq!(s1b, "transcript");

        // 2. Explicit `<USER_SETTINGS_CHANGE>` beats static config.desktop_model.
        std::fs::write(
            &tr,
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T01:00:00Z\",\"content\":\"<USER_REQUEST>hi</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from None to Gemini Hydrogen (XHigh).</USER_SETTINGS_CHANGE>\"}\n\
             {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T01:00:05Z\",\"model\":\"gemini-4-hydrogen-xhigh\"}\n",
        )
        .unwrap();
        let (m1c, s1c) = resolve_desktop_as_user_model(
            None,
            Some("gemini-4-carbon-high".to_owned()),
            Some(&tr),
            cid,
        );
        assert_eq!(m1c.as_deref(), Some("gemini-4-hydrogen-xhigh"));
        assert_eq!(s1c, "transcript");

        // 3. Newer Discord override beats older explicit settings change.
        let (m2, s2) = resolve_desktop_as_user_model(
            Some(("gemini-pro-orchestrator-neon".to_owned(), t200)),
            Some("gemini-4-carbon-high".to_owned()),
            Some(&tr),
            cid,
        );
        assert_eq!(m2.as_deref(), Some("gemini-pro-orchestrator-neon"));
        assert_eq!(s2, "override");

        // 4. Newer bare USER_INPUT + SYSTEM_MESSAGE + PLANNER_RESPONSE without
        //    `<USER_SETTINGS_CHANGE>` must NOT overwrite the pending override.
        std::fs::write(
            &tr,
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T01:00:00Z\",\"content\":\"hi\"}\n\
             {\"type\":\"SYSTEM_MESSAGE\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"task done\"}\n\
             {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-helium-high\"}\n",
        )
        .unwrap();
        let (m3, s3) = resolve_desktop_as_user_model(
            Some(("gemini-pro-orchestrator-neon".to_owned(), t200)),
            Some("gemini-4-carbon-high".to_owned()),
            Some(&tr),
            cid,
        );
        assert_eq!(m3.as_deref(), Some("gemini-pro-orchestrator-neon"));
        assert_eq!(s3, "override");

        // 5. Newer explicit `<USER_SETTINGS_CHANGE>` beats older Discord override.
        std::fs::write(
            &tr,
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"<USER_REQUEST>switched in ui</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from Orchestrator (Neon) to Gemini Neon (High).</USER_SETTINGS_CHANGE>\"}\n\
             {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-4-neon-high\"}\n",
        )
        .unwrap();
        let (m4, s4) = resolve_desktop_as_user_model(
            Some(("gemini-pro-orchestrator-neon".to_owned(), t200)),
            Some("gemini-4-carbon-high".to_owned()),
            Some(&tr),
            cid,
        );
        assert_eq!(m4.as_deref(), Some("gemini-4-neon-high"));
        assert_eq!(s4, "transcript");
        // Sanity: invalid override falls back to valid newer explicit transcript.
        let (m4b, s4b) = resolve_desktop_as_user_model(
            Some(("gemini-4-hydrogen-tiered-xhigh".to_owned(), t300 + 60)),
            Some("gemini-4-carbon-high".to_owned()),
            Some(&tr),
            cid,
        );
        assert_eq!(m4b.as_deref(), Some("gemini-4-neon-high"));
        assert_eq!(s4b, "transcript");

        // 6. Tiered-only or missing transcript falls back to static config.
        std::fs::write(
            &tr,
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"hi\"}\n\
             {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-4-hydrogen-tiered-xhigh\"}\n",
        )
        .unwrap();
        let (m5, s5) = resolve_desktop_as_user_model(
            None,
            Some("gemini-4-carbon-high".to_owned()),
            Some(&tr),
            cid,
        );
        assert_eq!(m5.as_deref(), Some("gemini-4-carbon-high"));
        assert_eq!(s5, "config");

        let (m5b, s5b) = resolve_desktop_as_user_model(
            None,
            Some("gemini-4-carbon-high".to_owned()),
            Some(&dir.join("missing.jsonl")),
            cid,
        );
        assert_eq!(m5b.as_deref(), Some("gemini-4-carbon-high"));
        assert_eq!(s5b, "config");

        // 7. Missing everything -> unresolved.
        let (m6, s6) =
            resolve_desktop_as_user_model(None, None, Some(&dir.join("missing.jsonl")), cid);
        assert!(m6.is_none());
        assert_eq!(s6, "unresolved");
        assert!(t100 < t200 && t200 < t300);

        // 8. Large transcript observation caches cleanly, preserves USER_INPUT epoch,
        //    and marks explicit user settings accurately.
        let tr_big = dir.join("big_transcript.jsonl");
        let mut big = String::new();
        big.push_str(
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T02:30:00Z\",\"content\":\"<USER_REQUEST>hi</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from None to Gemini Neon (High).</USER_SETTINGS_CHANGE>\"}\n",
        );
        let pad = "{\"type\":\"GENERIC\",\"content\":\"".to_owned() + &"x".repeat(1024) + "\"}\n";
        for _ in 0..820 {
            big.push_str(&pad);
        }
        big.push_str(
            "{\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-4-hydrogen-tiered-xhigh\"}\n",
        );
        std::fs::write(&tr_big, big).unwrap();
        let obs = crate::desktop_pull::read_latest_transcript_model_observation(&tr_big).unwrap();
        assert_eq!(obs.info.model, "gemini-4-neon-high");
        assert!(obs.from_explicit_user_setting);
        assert_eq!(
            obs.last_user_input_epoch,
            crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T02:30:00Z")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn members_and_multi_mention_send_enforce_scope_l1_l2_l3_and_segment0_dedup() {
        use crate::preview::PreviewHttp;
        use std::sync::atomic::{AtomicU64, Ordering};

        let dir = std::env::temp_dir().join(format!(
            "batonbird-members-mention-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_raw = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "host-bot", "bot": 20, "display_name": "Host", "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "peer-bot", "bot": 40, "display_name": "Peer", "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [
                {
                    "lane_key": "host-solo",
                    "channel": 200,
                    "bot_actor": "host-bot",
                    "mode": "active",
                    "surface": {"kind": "private_solo"},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q1"), "conversation": "11111111-1111-4111-8111-111111111111"}
                },
                {
                    "lane_key": "host-shared",
                    "channel": 201,
                    "bot_actor": "host-bot",
                    "trust_domain": "shared_room",
                    "mode": "active",
                    "surface": {"kind": "shared_locked", "allowed_senders": [77, 88], "require_mention": true},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q2"), "conversation": "22222222-2222-4222-8222-222222222222"}
                },
                {
                    "lane_key": "host-collab",
                    "channel": 202,
                    "bot_actor": "host-bot",
                    "mode": "active",
                    "surface": {"kind": "private_collab", "peers": ["peer-bot"], "deliver_to_home": false},
                    "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q3"), "conversation": "33333333-3333-4333-8333-333333333333"}
                }
            ]
        });
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                crate::daemon_config::DaemonConfig::from_json_bytes(
                    &serde_json::to_vec(&cfg_raw).unwrap(),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let posted: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let seq = Arc::new(AtomicU64::new(9000));
        struct MembersSendMw {
            posted: Arc<Mutex<Vec<(String, Value)>>>,
            seq: Arc<AtomicU64>,
        }
        impl ureq::middleware::Middleware for MembersSendMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                let method = req.method().as_str().to_owned();
                if method == "POST" {
                    use std::io::Read;
                    let mut buf = Vec::new();
                    let _ = req.into_body().into_reader().read_to_end(&mut buf);
                    let val: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                    self.posted.lock().unwrap().push((path, val));
                    let id = self.seq.fetch_add(1, Ordering::SeqCst);
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(
                            ureq::Body::builder().data(
                                serde_json::to_vec(
                                    &json!({"id": id.to_string(), "channel_id": "201"}),
                                )
                                .unwrap(),
                            ),
                        )
                        .unwrap());
                }
                let body = match path.as_str() {
                    "/api/v10/users/@me" => json!({"id": "20", "bot": true}),
                    "/api/v10/guilds/3" => {
                        json!({"id": "3", "owner_id": "1", "roles": [{"id": "3", "permissions": "0"}]})
                    }
                    "/api/v10/guilds/3/members/20" => {
                        json!({"user": {"id": "20", "username": "host", "bot": true}, "roles": [], "communication_disabled_until": null})
                    }
                    "/api/v10/guilds/3/members/40" => {
                        json!({"user": {"id": "40", "username": "peer", "bot": true}, "roles": [], "communication_disabled_until": null})
                    }
                    "/api/v10/guilds/3/members/1" => {
                        json!({"nick": "OwnerNick", "user": {"id": "1", "username": "owneru", "global_name": "OwnerG", "bot": false}})
                    }
                    "/api/v10/guilds/3/members/77" => {
                        json!({"nick": "AliceServer", "user": {"id": "77", "username": "alice", "global_name": "AliceG", "bot": false}})
                    }
                    "/api/v10/guilds/3/members/88" => {
                        json!({"nick": null, "user": {"id": "88", "username": "bob", "global_name": "BobG", "bot": false}})
                    }
                    "/api/v10/channels/200" => {
                        json!({"id": "200", "guild_id": "3", "type": 0, "permission_overwrites": [{"id": "3", "type": 0, "allow": "0", "deny": "1024"}, {"id": "1", "type": 1, "allow": "68608", "deny": "0"}, {"id": "20", "type": 1, "allow": "68608", "deny": "0"}]})
                    }
                    "/api/v10/channels/202" => {
                        json!({"id": "202", "guild_id": "3", "type": 0, "permission_overwrites": [{"id": "3", "type": 0, "allow": "0", "deny": "1024"}, {"id": "1", "type": 1, "allow": "68608", "deny": "0"}, {"id": "20", "type": 1, "allow": "68608", "deny": "0"}, {"id": "40", "type": 1, "allow": "68608", "deny": "0"}]})
                    }
                    _ => json!({}),
                };
                Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(serde_json::to_vec(&body).unwrap()))
                    .unwrap())
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(MembersSendMw {
                    posted: Arc::clone(&posted),
                    seq,
                }),
                Id::new(20).unwrap(),
                |_| false,
            )
            .unwrap()
            .with_scope_tuning(
                std::time::Duration::from_secs(60),
                std::time::Duration::ZERO,
            ),
        );
        let mut clients = BTreeMap::new();
        clients.insert("host-bot".to_owned(), Arc::clone(&api));
        let hub = Arc::new(DesktopHub::new(BTreeMap::new()));
        let ctx = Arc::new(DesktopIpcContext {
            daemon: Arc::clone(&daemon),
            hub: Some(Arc::clone(&hub)),
            telemetry: Arc::new(DaemonTelemetry::new(&daemon)),
            socket_path: dir.join("desktop.sock"),
            clients,
            homes: BTreeMap::new(),
            lane_contexts: BTreeMap::new(),
            collab_ledger: None,
            clones: Arc::new(
                super::super::clone::CloneRegistry::open(&daemon.config.state_dir).unwrap(),
            ),
            conv_locks: Arc::new(super::super::turn::ConversationLocks::default()),
            overrides: Arc::new(super::super::overrides::RuntimeOverridesStore::open(
                &daemon.config.state_dir,
            )),
            model_catalog: Arc::new(super::super::model_catalog::ModelCatalogStore::new(
                std::time::Duration::from_secs(60),
                None,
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

        // 1. `members` via `shared` alias returns allowed_senders + unlisted owner with string Snowflakes.
        let m_shared = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Members {
                actor: "host-bot".to_owned(),
                channel: Some("shared".to_owned()),
                include_bots: false,
                refresh: false,
            },
        );
        assert_eq!(m_shared["ok"], true, "{m_shared}");
        assert_eq!(m_shared["channel_id"], "201");
        assert_eq!(m_shared["surface"], "shared_locked");
        assert_eq!(m_shared["cached"], false);
        let arr = m_shared["members"].as_array().unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[0]["uid"], "77");
        assert_eq!(arr[0]["display_name"], "AliceServer");
        assert_eq!(arr[0]["is_allowed_sender"], true);
        assert_eq!(arr[0]["is_owner"], false);
        assert_eq!(arr[1]["uid"], "88");
        assert_eq!(arr[1]["display_name"], "BobG");
        assert_eq!(arr[2]["uid"], "1");
        assert_eq!(arr[2]["is_owner"], true);
        assert_eq!(arr[2]["is_allowed_sender"], false);

        // Second call hits 300s cache.
        let m_cached = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Members {
                actor: "host-bot".to_owned(),
                channel: Some("shared".to_owned()),
                include_bots: false,
                refresh: false,
            },
        );
        assert_eq!(m_cached["cached"], true);

        // Foreign channel fails closed.
        let m_foreign = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Members {
                actor: "host-bot".to_owned(),
                channel: Some("99999".to_owned()),
                include_bots: false,
                refresh: false,
            },
        );
        assert_eq!(m_foreign["ok"], false);
        assert_eq!(m_foreign["error"], "route_not_found");

        // PrivateCollab lists owner + peer bot actor_key.
        let m_collab = handle_desktop_ipc(
            &ctx,
            DesktopIpcRequest::Members {
                actor: "host-bot".to_owned(),
                channel: Some("collab".to_owned()),
                include_bots: false,
                refresh: false,
            },
        );
        assert_eq!(m_collab["ok"], true);
        assert_eq!(m_collab["members"][1]["actor_key"], "peer-bot");

        // 2. Multi-user L1 `--mention 77,88` sends flags=0 (push fix!) and deduplicates inline `<@77>`.
        let r_l1 = handle_desktop_send_with_mentions(
            &ctx,
            &hub,
            "host-bot",
            Some("shared"),
            None,
            Some("Heads up <@77>"),
            None,
            None,
            &[77, 88],
            false,
            false,
            false,
            true,
            false,
        )
        .unwrap();
        assert_eq!(r_l1["ok"], true);

        // 3. Long multi-segment message where `<@88>` lands on segment 1 still appends `-# <@88>` on segment 0!
        let long_msg = format!("{} <@88>", "a".repeat(2050));
        let _ = handle_desktop_send_with_mentions(
            &ctx,
            &hub,
            "host-bot",
            Some("shared"),
            None,
            Some(&long_msg),
            None,
            None,
            &[77, 88],
            false,
            false,
            false,
            true,
            false,
        )
        .unwrap();

        // 4. L2 `--badge-only --mention 77,88` sets flags=4096 while preserving allowed_mentions.users.
        let _ = handle_desktop_send_with_mentions(
            &ctx,
            &hub,
            "host-bot",
            Some("shared"),
            None,
            Some("Quiet badge"),
            None,
            None,
            &[77, 88],
            false,
            true,
            false,
            true,
            false,
        )
        .unwrap();

        // 5. L3 `--silent --mention 77,88` strips all human mentions.
        let _ = handle_desktop_send_with_mentions(
            &ctx,
            &hub,
            "host-bot",
            Some("shared"),
            None,
            Some("Fully silent"),
            None,
            None,
            &[77, 88],
            false,
            false,
            true,
            true,
            false,
        )
        .unwrap();

        // 6. Unauthorized UID or configured bot ID rejected fail-closed.
        assert_eq!(
            handle_desktop_send_with_mentions(
                &ctx,
                &hub,
                "host-bot",
                Some("shared"),
                None,
                Some("nope"),
                None,
                None,
                &[999],
                false,
                false,
                false,
                true,
                false,
            )
            .unwrap_err(),
            "mention_target_not_allowed"
        );
        assert_eq!(
            handle_desktop_send_with_mentions(
                &ctx,
                &hub,
                "host-bot",
                Some("shared"),
                None,
                Some("nope"),
                None,
                None,
                &[40],
                false,
                false,
                false,
                true,
                false,
            )
            .unwrap_err(),
            "mention_target_not_allowed"
        );

        let sent = posted.lock().unwrap();
        // [0]: L1 proactive multi-user
        assert_eq!(sent[0].1["flags"], 0);
        assert_eq!(sent[0].1["allowed_mentions"]["users"], json!(["77", "88"]));
        assert_eq!(sent[0].1["content"], "Heads up <@77>\n-# <@88>");
        // [1], [2]: long multi-segment
        assert_eq!(sent[1].1["flags"], 0);
        assert_eq!(sent[1].1["allowed_mentions"]["users"], json!(["77", "88"]));
        assert!(
            sent[1].1["content"]
                .as_str()
                .unwrap()
                .ends_with("\n-# <@77> <@88>")
        );
        assert_eq!(sent[2].1["flags"], 4096);
        assert!(sent[2].1["allowed_mentions"].get("users").is_none());
        // [3]: L2 badge-only
        assert_eq!(sent[3].1["flags"], 4096);
        assert_eq!(sent[3].1["allowed_mentions"]["users"], json!(["77", "88"]));
        // [4]: L3 silent
        assert_eq!(sent[4].1["flags"], 4096);
        assert!(sent[4].1["allowed_mentions"].get("users").is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
