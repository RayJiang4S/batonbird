use super::super::desktop_ipc::DesktopIpcContext;
use super::super::engines;
use super::ThreadSyncDecision;
use super::ThreadUpdateEvent;
use super::context::resolve_clone_desktop_meta;
use super::context::sync_push_actor_state;
use super::format_archived_thread_title;
use super::registry::CloneRecord;
use super::registry::CloneStatus;
use super::registry::clone_name_warnings_for;
use super::spawn_ops::sync_desktop_conversation_annotations_async;
use super::strip_archived_title_prefix;
use super::turn_exec::clone_state_dir;
use crate::daemon_config::LifecycleHookEvent;
use crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;
use crate::lane_runtime::Result;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::num::NonZeroU64 as Id;
use std::sync::Arc;
#[cfg(not(test))]
use std::thread;
use std::time::Instant;

/// Rename a thread with `✅ ` prefix BEFORE archiving+locking so Discord
/// never rejects `PATCH name` with 50083. Deduplicates when the title already
/// carries `✅ `, gracefully skips title decoration on 429, and only uses a
/// brief unarchive when rename returns a non-429 failure (e.g. already closed).
/// Returns `(thread_archived, thread_locked, did_brief_unarchive)`.
pub(super) fn archive_and_rename_thread(
    api: &DiscordPreview,
    tid: Id,
    clean_name: &str,
    current_title: Option<&str>,
) -> (bool, bool, bool) {
    let archived_title = format_archived_thread_title(clean_name);
    let already_prefixed = current_title
        .is_some_and(|t| t.trim() == archived_title || t.trim_start().starts_with('✅'));
    let mut did_brief_unarchive = false;
    if !already_prefixed {
        match api.rename_thread_ex(tid, &archived_title) {
            crate::preview::ThreadRenameOutcome::Renamed => {}
            crate::preview::ThreadRenameOutcome::RateLimited => {
                // Gracefully skip title decoration without wasting a brief unarchive.
            }
            crate::preview::ThreadRenameOutcome::Failed => {
                if api.modify_thread_state(tid, false, false).is_some() {
                    did_brief_unarchive = true;
                    let _ = api.rename_thread_ex(tid, &archived_title);
                }
            }
        }
    }
    match api.modify_thread_state(tid, true, true) {
        Some(applied_locked) => (true, applied_locked, did_brief_unarchive),
        None => (false, false, did_brief_unarchive),
    }
}

/// Unlock and unarchive a thread FIRST, then restore its clean title without
/// any `✅ ` prefix (skipping the rename call when already clean).
pub(super) fn revive_and_restore_thread_title(
    api: &DiscordPreview,
    tid: Id,
    clean_name: &str,
    current_title: Option<&str>,
) -> bool {
    let ok = api.modify_thread_state(tid, false, false).is_some();
    let already_clean = current_title.is_some_and(|t| !t.trim_start().starts_with('✅'));
    let clean = strip_archived_title_prefix(clean_name);
    if !already_clean && !clean.is_empty() {
        let _ = api.rename_thread_ex(tid, &clean);
    }
    ok
}

pub(super) fn apply_native_lock_sync(
    ctx: &Arc<DesktopIpcContext>,
    archived_rec: &CloneRecord,
    ev: &ThreadUpdateEvent,
) {
    let needs_prefix = !ev
        .name
        .as_deref()
        .is_some_and(|n| n.trim_start().starts_with('✅'));
    let mut applied_locked = ev.locked;
    let mut did_brief_unarchive = false;
    if (needs_prefix || !ev.archived)
        && let Some(api) = ctx.clients.get(&archived_rec.owner_bot)
        && let Some(tid) = Id::new(archived_rec.thread_id)
    {
        let (_, locked_after, brief_unarch) =
            archive_and_rename_thread(api, tid, &archived_rec.name, ev.name.as_deref());
        applied_locked = locked_after;
        did_brief_unarchive = brief_unarch;
    }
    ctx.clones.finish_thread_sync(
        archived_rec.thread_id,
        applied_locked,
        did_brief_unarchive,
        Instant::now(),
    );
    let body = crate::i18n::clone_native_lock_handback(
        ctx.daemon.default_locale,
        &archived_rec.name,
        &archived_rec.clone_id,
    );
    // Item 5 Option A: manual Discord thread lock posts a 0-Token L3 silent
    // receipt in the parent channel instead of waking the owner bot's LLM via
    // peer_bus (CLI/agent `clone archive` still dispatches a normal handback).
    let receipt_line = format!("-# 🗄️ {body}");
    let receipt = ctx.clients.get(&archived_rec.owner_bot).and_then(|api| {
        let parent_ch = Id::new(archived_rec.parent_channel)?;
        let mid = api.send_standalone_segment(
            parent_ch,
            &receipt_line,
            FLAG_SUPPRESS_NOTIFICATIONS,
            None,
            &[],
        )?;
        Some(
            super::super::lifecycle_hooks::LifecycleReceiptTarget::PlainText {
                channel: parent_ch,
                message_id: mid,
                base_content: receipt_line.clone(),
            },
        )
    });
    let _ = super::super::emit(json!({
        "clone_native_lock_silent_archive": archived_rec.clone_id,
        "owner_bot": archived_rec.owner_bot,
        "parent_channel": archived_rec.parent_channel,
    }));
    ctx.lifecycle_runner.spawn_hooks(
        &ctx.daemon.hot_lifecycle_hooks(),
        LifecycleHookEvent::CloneArchive,
        super::super::lifecycle_hooks::LifecycleHookTrigger::ThreadLock,
        archived_rec.clone(),
        None,
        ctx.daemon.config.state_dir.clone(),
        ctx.clients.get(&archived_rec.owner_bot).cloned(),
        receipt,
    );
}

pub(super) fn apply_native_unlock_sync(
    ctx: &Arc<DesktopIpcContext>,
    revived_rec: &CloneRecord,
    current_title: Option<&str>,
) {
    if let Some(api) = ctx.clients.get(&revived_rec.owner_bot)
        && let Some(tid) = Id::new(revived_rec.thread_id)
    {
        let _ = revive_and_restore_thread_title(api, tid, &revived_rec.name, current_title);
        ctx.clones
            .finish_thread_sync(revived_rec.thread_id, false, false, Instant::now());
        let notice = crate::i18n::clone_native_unlock_notice(
            ctx.daemon.default_locale,
            &revived_rec.name,
            &revived_rec.clone_id,
        );
        let receipt = api
            .send_standalone_segment(tid, &notice, FLAG_SUPPRESS_NOTIFICATIONS, None, &[])
            .map(|mid| {
                ctx.clones
                    .update_watermark(&revived_rec.clone_id, mid.get());
                super::super::lifecycle_hooks::LifecycleReceiptTarget::PlainText {
                    channel: tid,
                    message_id: mid,
                    base_content: notice,
                }
            });
        ctx.lifecycle_runner.spawn_hooks(
            &ctx.daemon.hot_lifecycle_hooks(),
            LifecycleHookEvent::CloneRevive,
            super::super::lifecycle_hooks::LifecycleHookTrigger::ThreadUnlock,
            revived_rec.clone(),
            None,
            ctx.daemon.config.state_dir.clone(),
            Some(Arc::clone(api)),
            receipt,
        );
    } else {
        ctx.clones
            .finish_thread_sync(revived_rec.thread_id, false, false, Instant::now());
        ctx.lifecycle_runner.spawn_hooks(
            &ctx.daemon.hot_lifecycle_hooks(),
            LifecycleHookEvent::CloneRevive,
            super::super::lifecycle_hooks::LifecycleHookTrigger::ThreadUnlock,
            revived_rec.clone(),
            None,
            ctx.daemon.config.state_dir.clone(),
            None,
            None,
        );
    }
}

pub(super) fn cleanup_archived_clone_desktop_queue(ctx: &DesktopIpcContext, actor: &str) {
    let is_route = ctx.daemon.routes.iter().any(|r| r.bot.actor_key == actor);
    let is_local_peer = ctx
        .daemon
        .hot_enabled_local_peers()
        .iter()
        .any(|lp| lp.actor_key == actor);
    let shared_by_active_clone = ctx
        .clones
        .list(None, false)
        .iter()
        .any(|c| c.status == CloneStatus::Active && c.desktop_actor.as_deref() == Some(actor));
    if !is_route
        && !is_local_peer
        && !shared_by_active_clone
        && let Some(hub) = ctx.hub.as_ref()
    {
        hub.remove_queue_if_idle(actor);
    }
}

pub(super) fn post_clone_rename_warning(
    ctx: &Arc<DesktopIpcContext>,
    owner_bot: &str,
    thread_id: u64,
    clone_id: &str,
    notice: &str,
) {
    if let Some(api) = ctx.clients.get(owner_bot)
        && let Some(tid) = Id::new(thread_id)
        && let Some(mid) =
            api.send_standalone_segment(tid, notice, FLAG_SUPPRESS_NOTIFICATIONS, None, &[])
    {
        ctx.clones.update_watermark(clone_id, mid.get());
    }
}

/// Synchronize native Discord Thread state changes (`Lock` / `Unlock` / `Close` / manual rename)
/// with `CloneRegistry`. Cold sleep (`archived: true, locked: false` on an Active clone with an
/// unchanged title) leaves `clones.json` untouched so replying wakes it seamlessly.
pub(crate) fn handle_thread_update_sync(
    ctx: &Arc<DesktopIpcContext>,
    bot_actor_key: &str,
    ev: &ThreadUpdateEvent,
    now: Instant,
) -> ThreadSyncDecision {
    let Some(rec) = ctx.clones.find_by_thread_id(ev.thread_id) else {
        return ThreadSyncDecision::IgnoredNotManaged;
    };
    if rec.owner_bot != bot_actor_key {
        return ThreadSyncDecision::IgnoredWrongOwner;
    }
    if ctx
        .clones
        .should_suppress_thread_update(ev.thread_id, ev.locked, now)
    {
        return ThreadSyncDecision::IgnoredSuppressed;
    }
    match (rec.status, ev.archived, ev.locked) {
        (CloneStatus::Standby, _, _) => ThreadSyncDecision::IgnoredSuppressed,
        (CloneStatus::Active, _, true) => {
            let Ok(Some(archived_rec)) = ctx.clones.archive_if_active(&rec.clone_id) else {
                return ThreadSyncDecision::IgnoredAlreadyInState;
            };
            ctx.session_pool.evict_scope(&archived_rec.clone_id);
            ctx.wakes
                .cancel_wakes_for_target(&archived_rec.clone_id, "clone_archived");
            engines::HandoffMemoryStore::cleanup_actor(
                &ctx.daemon.config.state_dir,
                &archived_rec.clone_id,
            );
            if let Some(ref ledger_arc) = ctx.collab_ledger
                && let Ok(mut ledger) = ledger_arc.lock()
            {
                let now_epoch = crate::live_trace::now_epoch_secs();
                let _ = ledger.close_chains_for_actor(
                    super::super::peer_bus::LOCAL_BUS_SURFACE_ID,
                    &archived_rec.clone_id,
                    now_epoch,
                );
                if let Some(ref actor) = archived_rec.desktop_actor {
                    let _ = ledger.close_chains_for_actor(
                        super::super::peer_bus::LOCAL_BUS_SURFACE_ID,
                        actor,
                        now_epoch,
                    );
                }
            }
            if let Some(ref actor) = archived_rec.desktop_actor {
                if let Some(hub) = ctx.hub.as_ref() {
                    let _ = hub.abort_active_for_archive(actor, archived_rec.thread_id, false);
                }
                sync_push_actor_state(ctx, actor);
                cleanup_archived_clone_desktop_queue(ctx, actor);
            }
            let _ = super::super::cockpit::mark_channel_seen(archived_rec.thread_id);
            super::super::federation::notify_topology_dirty();
            ctx.clones.begin_thread_sync(ev.thread_id, now);
            #[cfg(test)]
            {
                apply_native_lock_sync(ctx, &archived_rec, ev);
            }
            #[cfg(not(test))]
            {
                let ctx_bg = Arc::clone(ctx);
                let ev_bg = ev.clone();
                let cid = archived_rec.clone_id.clone();
                let _ = thread::Builder::new()
                    .name(format!("thread-lock-sync-{cid}"))
                    .spawn(move || apply_native_lock_sync(&ctx_bg, &archived_rec, &ev_bg));
            }
            ThreadSyncDecision::SyncedArchive
        }
        (CloneStatus::Active, archived, false) => {
            let new_name = ev
                .name
                .as_deref()
                .map(str::trim)
                .filter(|n| {
                    !n.is_empty() && n.chars().count() <= 100 && !n.chars().any(char::is_control)
                })
                .filter(|n| *n != rec.name);
            if let Some(new_name) = new_name {
                if ctx
                    .clones
                    .should_suppress_rename_event(ev.thread_id, new_name, now)
                {
                    return ThreadSyncDecision::IgnoredSuppressed;
                }
                let Ok((_old_name, updated)) = ctx.clones.rename(&rec.clone_id, new_name) else {
                    return ThreadSyncDecision::IgnoredAlreadyInState;
                };
                sync_desktop_conversation_annotations_async(
                    ctx,
                    &updated,
                    Some(updated.name.clone()),
                    None,
                );
                let warnings = clone_name_warnings_for(ctx, &updated);
                let warning_codes: Vec<String> = warnings.iter().map(|w| w.code.clone()).collect();
                if !warnings.is_empty() {
                    let notice = crate::i18n::clone_live_rename_warning_subtext(
                        ctx.daemon.default_locale,
                        &warnings,
                    );
                    #[cfg(test)]
                    {
                        post_clone_rename_warning(
                            ctx,
                            &updated.owner_bot,
                            updated.thread_id,
                            &updated.clone_id,
                            &notice,
                        );
                    }
                    #[cfg(not(test))]
                    {
                        let ctx_bg = Arc::clone(ctx);
                        let owner_bg = updated.owner_bot.clone();
                        let cid_bg = updated.clone_id.clone();
                        let tid_bg = updated.thread_id;
                        let _ = thread::Builder::new()
                            .name(format!("thread-rename-lint-{cid_bg}"))
                            .spawn(move || {
                                post_clone_rename_warning(
                                    &ctx_bg, &owner_bg, tid_bg, &cid_bg, &notice,
                                );
                            });
                    }
                }
                super::super::telemetry::record_live_rename();
                let _ = super::super::emit(json!({
                    "clone_thread_renamed_sync": updated.clone_id,
                    "thread_id": updated.thread_id,
                    "owner_bot": updated.owner_bot,
                    "warnings_count": warnings.len(),
                    "warning_codes": warning_codes,
                }));
                return ThreadSyncDecision::SyncedRename;
            }
            if archived {
                ThreadSyncDecision::IgnoredColdSleep
            } else {
                ThreadSyncDecision::IgnoredAlreadyInState
            }
        }
        (CloneStatus::Archived, _, false) => {
            let Ok(Some(revived_rec)) = ctx.clones.revive_if_archived(&rec.clone_id) else {
                return ThreadSyncDecision::IgnoredAlreadyInState;
            };
            super::super::federation::notify_topology_dirty();
            if let Some(ref actor) = revived_rec.desktop_actor {
                if let Some(hub) = ctx.hub.as_ref()
                    && let Some((q_dir, _, _)) =
                        resolve_clone_desktop_meta(&ctx.daemon, &revived_rec)
                {
                    let _ = hub.ensure_queue(actor, &q_dir);
                }
                sync_push_actor_state(ctx, actor);
                sync_desktop_conversation_annotations_async(ctx, &revived_rec, None, Some(false));
            }
            ctx.clones.begin_thread_sync(ev.thread_id, now);
            #[cfg(test)]
            {
                apply_native_unlock_sync(ctx, &revived_rec, ev.name.as_deref());
            }
            #[cfg(not(test))]
            {
                let ctx_bg = Arc::clone(ctx);
                let cid = revived_rec.clone_id.clone();
                let cur_title = ev.name.clone();
                let _ = thread::Builder::new()
                    .name(format!("thread-unlock-sync-{cid}"))
                    .spawn(move || {
                        apply_native_unlock_sync(&ctx_bg, &revived_rec, cur_title.as_deref())
                    });
            }
            ThreadSyncDecision::SyncedRevive
        }
        (CloneStatus::Archived, _, true) => ThreadSyncDecision::IgnoredAlreadyInState,
    }
}

pub(crate) fn handle_clone_archive_core(
    ctx: &Arc<DesktopIpcContext>,
    clone_id: &str,
    summary_opt: Option<&str>,
    fire_cli_hook: bool,
) -> (Value, Option<CloneRecord>) {
    let mut transitioned: Option<CloneRecord> = None;
    let res: Result<Value> = (|| {
        let prev_status = ctx.clones.get(clone_id.trim()).map(|r| r.status);
        let rec = ctx.clones.archive(clone_id.trim())?;
        ctx.session_pool.evict_scope(&rec.clone_id);
        ctx.wakes
            .cancel_wakes_for_target(&rec.clone_id, "clone_archived");
        engines::HandoffMemoryStore::cleanup_actor(&ctx.daemon.config.state_dir, &rec.clone_id);
        if let Some(ref ledger_arc) = ctx.collab_ledger
            && let Ok(mut ledger) = ledger_arc.lock()
        {
            let now_epoch = crate::live_trace::now_epoch_secs();
            let _ = ledger.close_chains_for_actor(
                super::super::peer_bus::LOCAL_BUS_SURFACE_ID,
                &rec.clone_id,
                now_epoch,
            );
            if let Some(ref actor) = rec.desktop_actor {
                let _ = ledger.close_chains_for_actor(
                    super::super::peer_bus::LOCAL_BUS_SURFACE_ID,
                    actor,
                    now_epoch,
                );
            }
        }
        if let Some(ref actor) = rec.desktop_actor {
            if let Some(hub) = ctx.hub.as_ref() {
                let _ = hub.abort_active_for_archive(actor, rec.thread_id, true);
            }
            sync_push_actor_state(ctx, actor);
            cleanup_archived_clone_desktop_queue(ctx, actor);
        }
        let _ = super::super::cockpit::mark_channel_seen(rec.thread_id);
        super::super::restart_recovery::clear_pending_restart(&clone_state_dir(
            &ctx.daemon,
            &rec.clone_id,
        ));
        let mut thread_archived = false;
        let mut thread_locked = false;
        if let Some(api) = ctx.clients.get(&rec.owner_bot)
            && let Some(tid) = Id::new(rec.thread_id)
        {
            let assumed_title = (prev_status == Some(CloneStatus::Archived))
                .then(|| format_archived_thread_title(&rec.name));
            ctx.clones.begin_thread_sync(rec.thread_id, Instant::now());
            let (arch, locked, brief_unarch) =
                archive_and_rename_thread(api, tid, &rec.name, assumed_title.as_deref());
            thread_archived = arch;
            thread_locked = locked;
            ctx.clones.finish_thread_sync(
                rec.thread_id,
                thread_locked,
                brief_unarch,
                Instant::now(),
            );
        }
        let mut handback_ok = false;
        if let Some(summary) = summary_opt.map(str::trim).filter(|s| !s.is_empty()) {
            let body = format!(
                "分身「{}」（`{}`）已软归档并结案回收：\n\n{summary}",
                rec.name, rec.clone_id
            );
            let hb = super::super::peer_bus::dispatch_peer_send_inner(
                ctx,
                &rec.clone_id,
                &rec.owner_bot,
                "handback",
                Some(&rec.clone_id),
                &body,
                true,
                true,
            );
            handback_ok = hb.is_ok_and(|v| v["ok"] == true);
        }
        if prev_status == Some(CloneStatus::Active) {
            sync_desktop_conversation_annotations_async(ctx, &rec, None, Some(true));
            if fire_cli_hook {
                ctx.lifecycle_runner.spawn_hooks(
                    &ctx.daemon.hot_lifecycle_hooks(),
                    LifecycleHookEvent::CloneArchive,
                    super::super::lifecycle_hooks::LifecycleHookTrigger::Cli,
                    rec.clone(),
                    summary_opt.map(str::to_owned),
                    ctx.daemon.config.state_dir.clone(),
                    ctx.clients.get(&rec.owner_bot).cloned(),
                    None,
                );
            }
            transitioned = Some(rec.clone());
        }
        Ok(json!({
            "ok": true,
            "clone_id": rec.clone_id,
            "owner_bot": rec.owner_bot,
            "thread_id": rec.thread_id,
            "status": "archived",
            "thread_archived": thread_archived,
            "thread_locked": thread_locked,
            "handback_sent": handback_ok,
        }))
    })();
    (
        res.unwrap_or_else(|e| json!({"ok": false, "error": e})),
        transitioned,
    )
}

pub(crate) fn handle_clone_archive(
    ctx: &Arc<DesktopIpcContext>,
    clone_id: &str,
    summary_opt: Option<&str>,
) -> Value {
    handle_clone_archive_core(ctx, clone_id, summary_opt, true).0
}

pub(crate) fn handle_clone_revive(ctx: &Arc<DesktopIpcContext>, clone_id: &str) -> Value {
    let res: Result<Value> = (|| {
        let prev_status = ctx.clones.get(clone_id.trim()).map(|r| r.status);
        let rec = ctx.clones.revive(clone_id.trim())?;
        if let Some(ref actor) = rec.desktop_actor {
            if let Some(hub) = ctx.hub.as_ref()
                && let Some((q_dir, _, _)) = resolve_clone_desktop_meta(&ctx.daemon, &rec)
            {
                hub.ensure_queue(actor, &q_dir)?;
            }
            sync_push_actor_state(ctx, actor);
        }
        let mut thread_revived = false;
        if let Some(api) = ctx.clients.get(&rec.owner_bot)
            && let Some(tid) = Id::new(rec.thread_id)
        {
            let assumed_title =
                (prev_status == Some(CloneStatus::Active)).then_some(rec.name.as_str());
            ctx.clones.begin_thread_sync(rec.thread_id, Instant::now());
            thread_revived = revive_and_restore_thread_title(api, tid, &rec.name, assumed_title);
            ctx.clones
                .finish_thread_sync(rec.thread_id, false, false, Instant::now());
        }
        if prev_status == Some(CloneStatus::Archived) {
            sync_desktop_conversation_annotations_async(ctx, &rec, None, Some(false));
            ctx.lifecycle_runner.spawn_hooks(
                &ctx.daemon.hot_lifecycle_hooks(),
                LifecycleHookEvent::CloneRevive,
                super::super::lifecycle_hooks::LifecycleHookTrigger::Cli,
                rec.clone(),
                None,
                ctx.daemon.config.state_dir.clone(),
                ctx.clients.get(&rec.owner_bot).cloned(),
                None,
            );
        }
        Ok(json!({
            "ok": true,
            "clone_id": rec.clone_id,
            "owner_bot": rec.owner_bot,
            "thread_id": rec.thread_id,
            "status": "active",
            "thread_revived": thread_revived,
            "engine_sessions": rec.engine_sessions,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_clone_rename(
    ctx: &Arc<DesktopIpcContext>,
    clone_id: &str,
    new_name: &str,
) -> Value {
    let res: Result<Value> = (|| {
        let cid = clone_id.trim();
        let trimmed = strip_archived_title_prefix(new_name);
        if trimmed.is_empty()
            || trimmed.chars().count() > 100
            || trimmed.chars().any(char::is_control)
        {
            return Err("clone_name_invalid");
        }
        let rec = ctx.clones.get(cid).ok_or("clone_not_found")?;
        if rec.status != CloneStatus::Active {
            return Err("clone_archived");
        }
        let api = ctx
            .clients
            .get(&rec.owner_bot)
            .ok_or("clone_owner_offline")?;
        let tid = Id::new(rec.thread_id).ok_or("clone_thread_invalid")?;
        ctx.clones
            .begin_rename_sync(rec.thread_id, &trimmed, Instant::now());
        if !api.rename_thread(tid, &trimmed) {
            ctx.clones.clear_rename_sync(rec.thread_id);
            return Err("discord_thread_rename_failed");
        }
        let (old_name, updated) = match ctx.clones.rename(cid, &trimmed) {
            Ok(pair) => {
                ctx.clones
                    .finish_rename_sync(rec.thread_id, &trimmed, Instant::now());
                pair
            }
            Err(e) => {
                ctx.clones.clear_rename_sync(rec.thread_id);
                return Err(e);
            }
        };
        sync_desktop_conversation_annotations_async(
            ctx,
            &updated,
            Some(updated.name.clone()),
            None,
        );
        let name_warnings = clone_name_warnings_for(ctx, &updated);
        let mut resp = json!({
            "ok": true,
            "clone_id": updated.clone_id,
            "thread_id": updated.thread_id,
            "old_name": old_name,
            "new_name": updated.name,
            "thread_renamed": true,
        });
        if !name_warnings.is_empty() {
            resp["name_warnings"] = json!(name_warnings);
        }
        Ok(resp)
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}
