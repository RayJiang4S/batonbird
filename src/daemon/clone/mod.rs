//! Phase 4 Clone (`分身`) Thread lifecycle:
//! - `spawn`: Discord Thread under owner bot's main channel, `0600` `clones.json`
//!   persistence, workspace/rules/domain inheritance, fresh isolated engine
//!   session (AGY / Codex / Grok), and foreground first-turn execution.
//! - `list` / `link` / `unlink`: 3-tier `peer_bus` topology with explicit
//!   same-domain bilateral links for cross-owner clones.
//! - `archive` / `revive`: soft archive (`archived: true, locked: true`),
//!   bilateral link revocation, intact disk sessions, optional `handback`
//!   summary to owner, and lossless in-place revive.
use serde_json::Value;
use std::{num::NonZeroU64 as Id, time::Instant};

mod adopt_switch;
mod context;
mod registry;
mod spawn_ops;
mod sync_archive;
#[cfg(test)]
mod tests;
mod turn_exec;

pub(crate) use adopt_switch::{
    handle_clone_adopt, handle_clone_desktop_delivery, handle_clone_mirror, handle_clone_switch_ex,
    handle_clone_transport,
};
pub use context::{
    InheritedCloneContext, build_clone_identity_prompt, build_clone_identity_prompt_with_policy,
    inherit_owner_context, select_clone_thread_inbound, select_clone_thread_inbound_with_delegates,
    synthesize_compiled_route,
};
pub(crate) use context::{
    effective_clone_desktop_conversation, effective_clone_desktop_conversation_with_overrides,
    effective_clone_desktop_delivery, effective_clone_desktop_reply_mode, fallback_agy_executable,
    fallback_agy_ids, resolve_clone_desktop_meta, resolve_clone_desktop_meta_with_overrides,
    sync_push_actor_state,
};
pub(crate) use registry::load_active_clones_readonly;
pub use registry::{CloneRecord, CloneRegistry, CloneStatus};
pub(crate) use spawn_ops::{
    handle_clone_link, handle_clone_list, handle_clone_spawn, handle_clone_unlink,
};
pub(crate) use sync_archive::{
    handle_clone_archive, handle_clone_archive_core, handle_clone_rename, handle_clone_revive,
    handle_thread_update_sync,
};
pub(crate) use turn_exec::{
    CloneTurnNotifyMode, clone_state_dir, execute_clone_turn,
    execute_clone_turn_with_peer_recovery, spawn_owner_clone_desktop_proxy_turn,
    spawn_owner_clone_turn,
};

pub(super) const CLONES_FILE: &str = "clones.json";
pub(super) const MAX_CLONE_ID_LEN: usize = 48;
pub(crate) const PLACEHOLDER_AGY_CONV_ID: &str = "00000000-0000-4000-8000-000000000001";
pub const DEFAULT_THREAD_AUTO_ARCHIVE_MINS: u32 = 10080;
pub const ARCHIVED_THREAD_PREFIX: &str = "✅ ";

pub fn is_valid_auto_archive_mins(mins: u32) -> bool {
    matches!(mins, 60 | 1440 | 4320 | 10080)
}

/// Strip one or more leading `✅` markers and trailing spaces so stored
/// `CloneRecord.name` values stay clean and revive titles never drift.
pub fn strip_archived_title_prefix(name: &str) -> String {
    let mut cur = name.trim();
    while let Some(rest) = cur.strip_prefix('✅') {
        cur = rest.trim_start();
    }
    cur.to_owned()
}

/// Idempotently format a Clone Thread title for archived/locked state,
/// respecting Discord's 100-character channel name limit.
pub fn format_archived_thread_title(name: &str) -> String {
    let clean = strip_archived_title_prefix(name);
    let prefix_chars = ARCHIVED_THREAD_PREFIX.chars().count();
    let max_body = 100usize.saturating_sub(prefix_chars);
    let body: String = clean.chars().take(max_body).collect();
    format!("{ARCHIVED_THREAD_PREFIX}{}", body.trim_end())
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ThreadSyncGuard {
    in_progress: bool,
    expected_locked: Option<bool>,
    suppress_all_until: Option<Instant>,
    until: Instant,
}

pub(super) struct RenameSyncGuard {
    expected_name: String,
    until: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadUpdateEvent {
    pub guild_id: u64,
    pub thread_id: u64,
    pub name: Option<String>,
    pub archived: bool,
    pub locked: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadSyncDecision {
    IgnoredNotManaged,
    IgnoredWrongOwner,
    IgnoredSuppressed,
    IgnoredColdSleep,
    IgnoredAlreadyInState,
    SyncedArchive,
    SyncedRevive,
    SyncedRename,
}

pub fn parse_thread_update_event(frame: &Value, expected_guild: Id) -> Option<ThreadUpdateEvent> {
    if frame["t"].as_str() != Some("THREAD_UPDATE") {
        return None;
    }
    let d = frame.get("d")?;
    let guild_id = d["guild_id"].as_str()?.parse::<u64>().ok()?;
    if guild_id != expected_guild.get() {
        return None;
    }
    let thread_id = d["id"].as_str()?.parse::<u64>().ok().filter(|id| *id > 0)?;
    let name = d["name"].as_str().map(str::to_owned);
    let meta = d.get("thread_metadata");
    let archived = meta.and_then(|m| m["archived"].as_bool()).unwrap_or(false);
    let locked = meta.and_then(|m| m["locked"].as_bool()).unwrap_or(false);
    Some(ThreadUpdateEvent {
        guild_id,
        thread_id,
        name,
        archived,
        locked,
    })
}
