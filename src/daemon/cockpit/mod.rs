//! Single-message live operational dashboard (`Live Cockpit`, `v0.10.0`).
//!
//! Pure 0-token Components V2 status message edited in-place inside a dedicated
//! `PrivateSolo` channel:
//! - In-place `PATCH` produces **0 unread dots** and **0 push notifications**.
//! - Event/version-driven with debounce coalescing + content-hash deduplication:
//!   strictly **0 `PATCH`es** while idle and unchanged.
//! - Uses Discord native relative timestamps (`<t:{epoch}:R>`) so elapsed
//!   durations tick on clients without periodic REST edits.
//! - Automatically persists `message_id` in `<state_dir>/cockpit.json` (`0600`)
//!   and recreates the card cleanly if deleted (`404`), never duplicating on
//!   transient errors.
//! - Cross-host federation views carry strictly sanitized metadata counts and
//!   actor/lane identifiers only — zero chat text, titles, or remote links.

mod controller;
mod render;
mod snapshot;
mod state;
#[cfg(test)]
mod tests;

pub(crate) use controller::{CockpitController, spawn_cockpit};
pub(crate) use render::{
    render_cockpit_node_detail_v2, render_idle_clones_ephemeral_with_federation,
};
pub(crate) use state::{
    CockpitCompletionPolicy, apply_completion_policy, clear_recent_completions,
    clear_stale_failure_for_channel, extract_cockpit_summary, mark_channel_seen,
    notify_cockpit_dirty, parse_owner_seen_checkmark_reaction, record_recent_completion,
    record_soft_stale_completion, sanitize_note_text, snapshot_recent_completions,
    wake_cockpit_shutdown,
};
#[cfg(test)]
pub(crate) use state::{
    mark_channel_seen_in_global_for_test, recent_completion_for_channel_for_test,
    recent_completions_count_for_channel,
};

pub(super) const COCKPIT_STATE_FILE: &str = "cockpit.json";
pub(super) const COLOR_GREEN: u32 = 0x2ECC71;
pub(super) const COLOR_BLUE: u32 = 0x3498DB;
pub(super) const COLOR_AMBER: u32 = 0xF39C12;
pub(super) const COLOR_RED: u32 = 0xE74C3C;
pub(super) const RECENT_COMPLETION_TTL_SECS: i64 = 24 * 3600;
pub(super) const MAX_RECENT_COMPLETIONS: usize = 12;
pub(super) const MAX_RECENT_SUMMARY_CHARS: usize = 36;
pub(super) const MAX_RUNNING_GROUPS: usize = 8;
pub(super) const MAX_CLONES_PER_GROUP: usize = 6;
pub(super) const MAX_TOTAL_RUNNING_LINES: usize = 18;
pub(super) const MAX_IDLE_OWNER_ROWS: usize = 24;
pub(super) const INLINE_IDLE_CLONES_TOTAL_MAX: usize = 6;
pub(super) const INLINE_IDLE_CLONES_PER_OWNER_MAX: usize = 3;
pub(super) const MAX_BODY_CHARS: usize = 1500;
pub(super) const MAX_RECENT_CHARS: usize = 950;
pub(super) const MAX_IDLE_CHARS: usize = 600;
pub(super) const MAX_FED_CHARS: usize = 450;
pub(super) const MAX_EPHEMERAL_CLONES_CHARS: usize = 1950;
pub(super) const MAX_SELECT_OPTIONS: usize = 25;
pub(super) const MAX_NOTE_COLS: usize = 48;
pub(super) const MAX_TITLE_COLS: usize = 56;
