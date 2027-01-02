use super::DesktopIpcContext;
use super::ir_handoff::{
    handle_handoff_export, handle_ir_inspect, handle_ir_search, handle_ir_show,
};
use super::lifecycle::{
    collect_in_flight_details, handle_delivery_set, handle_drain, handle_ingress_test_header,
    handle_reload, handle_shutdown,
};
use super::members::handle_members;
use super::rotate::{handle_session_rotate, handle_sidecar_metadata};
use super::send::handle_desktop_send_with_mentions;
use super::sidecar::{collect_sidecar_watch_targets, handle_desktop_guard, handle_local_notify};
use crate::desktop_pull::DesktopIpcRequest;
use serde_json::Value;
use serde_json::json;
use std::num::NonZeroU64 as Id;
use std::sync::Arc;
use std::time::Duration;

fn clear_soft_stale_for_desktop_actor(ctx: &DesktopIpcContext, actor: &str) {
    for route in &ctx.daemon.routes {
        if route.spec.mode.is_live() && route.bot.actor_key == actor {
            super::super::cockpit::clear_stale_failure_for_channel(route.spec.channel.get());
        }
    }
    for rec in ctx.clones.find_active_by_desktop_actor(actor) {
        super::super::cockpit::clear_stale_failure_for_channel(rec.thread_id);
    }
}

fn handle_cockpit_seen(ctx: &DesktopIpcContext, target: Option<&str>, all: bool) -> Value {
    if all {
        let cleared = super::super::cockpit::clear_recent_completions();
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
    let cleared = super::super::cockpit::mark_channel_seen(ch);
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
                        .filter(|c| c.status == super::super::clone::CloneStatus::Archived)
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
                            super::super::peer_bus::LOCAL_BUS_SURFACE_ID,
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
                        let _ = super::super::emit(json!({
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
        } => super::super::wake::handle_wake_add(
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
            super::super::wake::handle_wake_list(ctx, actor.as_deref(), all)
        }
        DesktopIpcRequest::WakeCancel { id } => super::super::wake::handle_wake_cancel(ctx, &id),
        DesktopIpcRequest::PeerSend {
            from,
            to,
            intent,
            thread,
            text,
            silent,
        } => super::super::peer_bus::handle_peer_send(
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
        } => super::super::clone::handle_clone_spawn(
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
            super::super::clone::handle_clone_list(ctx, owner.as_deref(), all)
        }
        DesktopIpcRequest::CloneLink { clone_a, clone_b } => {
            super::super::clone::handle_clone_link(ctx, &clone_a, &clone_b)
        }
        DesktopIpcRequest::CloneUnlink { clone_a, clone_b } => {
            super::super::clone::handle_clone_unlink(ctx, &clone_a, &clone_b)
        }
        DesktopIpcRequest::CloneArchive { clone_id, summary } => {
            super::super::clone::handle_clone_archive(ctx, &clone_id, summary.as_deref())
        }
        DesktopIpcRequest::CloneRevive { clone_id } => {
            super::super::clone::handle_clone_revive(ctx, &clone_id)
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
        } => super::super::clone::handle_clone_adopt(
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
            super::super::clone::handle_clone_desktop_delivery(ctx, &clone_id, &delivery)
        }
        DesktopIpcRequest::CloneMirror {
            clone_id,
            enabled,
            scope,
        } => super::super::clone::handle_clone_mirror(ctx, &clone_id, enabled, scope.as_deref()),
        DesktopIpcRequest::CloneTransport {
            clone_id,
            transport,
        } => super::super::clone::handle_clone_transport(ctx, &clone_id, &transport),
        DesktopIpcRequest::CloneSwitch {
            clone_id,
            engine,
            model,
            effort,
            handoff,
            handoff_summary,
        } => super::super::clone::handle_clone_switch_ex(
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
        } => super::super::teleport::handle_teleport_plan(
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
        } => super::super::teleport::handle_teleport_run(
            ctx,
            &clone_id,
            &target_node,
            target_owner.as_deref(),
            target_engine.as_deref(),
            target_cwd.as_deref(),
            target_thread_id,
            stage_only,
            allow_degraded,
            soak_hours.unwrap_or(super::super::teleport::DEFAULT_SOAK_HOURS),
            !skip_engine_check,
        ),
        DesktopIpcRequest::TeleportVerify {
            teleport_id,
            skip_engine_check,
        } => super::super::teleport::handle_teleport_verify(ctx, &teleport_id, !skip_engine_check),
        DesktopIpcRequest::TeleportCutover {
            teleport_id,
            soak_hours,
        } => super::super::teleport::handle_teleport_cutover(
            ctx,
            &teleport_id,
            soak_hours.unwrap_or(super::super::teleport::DEFAULT_SOAK_HOURS),
        ),
        DesktopIpcRequest::TeleportRollback { teleport_id } => {
            super::super::teleport::handle_teleport_rollback(ctx, &teleport_id)
        }
        DesktopIpcRequest::TeleportCommit { teleport_id } => {
            super::super::teleport::handle_teleport_commit(ctx, &teleport_id)
        }
        DesktopIpcRequest::TeleportExport {
            clone_id,
            output,
            passphrase_env,
            passphrase,
            target_engine,
            allow_degraded,
        } => super::super::teleport::handle_teleport_export(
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
        } => super::super::teleport::handle_teleport_import(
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
        } => super::super::teleport::handle_teleport_backfill(
            ctx,
            &clone_id,
            &target_node,
            &target_clone_id,
            allow_degraded,
        ),
        DesktopIpcRequest::TeleportStatus { teleport_id } => {
            super::super::teleport::handle_teleport_status(ctx, teleport_id.as_deref())
        }
        DesktopIpcRequest::Members {
            actor,
            channel,
            include_bots,
            refresh,
        } => handle_members(ctx, &actor, channel.as_deref(), include_bots, refresh),
        DesktopIpcRequest::CloneRename { clone_id, name } => {
            super::super::clone::handle_clone_rename(ctx, &clone_id, &name)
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
        } => super::super::ask::handle_ask(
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
