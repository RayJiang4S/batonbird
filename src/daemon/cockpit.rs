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
use super::{
    ask::{AskStore, PendingAskSummary},
    check::check_cockpit_scope,
    clone::{CloneRegistry, CloneStatus},
    federation::FederationManager,
    telemetry::DaemonTelemetry,
    trace_observer::ActiveTraceRegistry,
    watchdog::collect_operational_health_with_work,
};
use crate::{
    components_v2::{self, CollapsibleItem, enforce_component_budget},
    daemon_config::{CockpitConfig, RouteSurfaceSpec, ValidatedDaemon},
    desktop_pull::DesktopHub,
    i18n::Locale,
    lane_runtime::{Result, ensure_private_dir},
    live_trace::{clip_by_display_width, now_epoch_secs},
    preview::{DiscordPreview, PatchV2Outcome},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const COCKPIT_STATE_FILE: &str = "cockpit.json";
const COLOR_GREEN: u32 = 0x2ECC71;
const COLOR_BLUE: u32 = 0x3498DB;
const COLOR_AMBER: u32 = 0xF39C12;
const COLOR_RED: u32 = 0xE74C3C;
const RECENT_COMPLETION_TTL_SECS: i64 = 24 * 3600;
const MAX_RECENT_COMPLETIONS: usize = 12;
const MAX_RECENT_SUMMARY_CHARS: usize = 36;
const MAX_RUNNING_GROUPS: usize = 8;
const MAX_CLONES_PER_GROUP: usize = 6;
const MAX_TOTAL_RUNNING_LINES: usize = 18;
const MAX_IDLE_OWNER_ROWS: usize = 24;
const INLINE_IDLE_CLONES_TOTAL_MAX: usize = 6;
const INLINE_IDLE_CLONES_PER_OWNER_MAX: usize = 3;
const MAX_BODY_CHARS: usize = 1500;
const MAX_RECENT_CHARS: usize = 950;
const MAX_IDLE_CHARS: usize = 600;
const MAX_FED_CHARS: usize = 450;
const MAX_EPHEMERAL_CLONES_CHARS: usize = 1950;
const MAX_SELECT_OPTIONS: usize = 25;
const MAX_NOTE_COLS: usize = 48;
const MAX_TITLE_COLS: usize = 56;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct RecentCompletionRecord {
    owner_bot: String,
    channel_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_id: Option<u64>,
    #[serde(default)]
    is_clone: bool,
    #[serde(default = "default_recent_ok")]
    ok: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    soft_stale: bool,
    ended_epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    summary: Option<String>,
}

fn default_recent_ok() -> bool {
    true
}

fn is_false(b: &bool) -> bool {
    !*b
}

static RECENT_COMPLETIONS: OnceLock<Mutex<VecDeque<RecentCompletionRecord>>> = OnceLock::new();
static COCKPIT_STORE: OnceLock<Mutex<Option<Arc<CockpitStateStore>>>> = OnceLock::new();
static COCKPIT_CLONES: OnceLock<Mutex<Option<Arc<CloneRegistry>>>> = OnceLock::new();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CockpitCompletionPolicy {
    /// Create or refresh an unread `ok: true` entry and clear any `soft_stale` failure.
    InsertOrRefresh,
    /// Only replace an existing unread `ok: true` entry in-place; always clear `soft_stale`.
    RefreshExistingOnly,
    /// Never insert or modify `ok: true` unread entries; only clear `soft_stale` on recovery.
    ClearStaleOnly,
}

fn recent_completions_ring() -> &'static Mutex<VecDeque<RecentCompletionRecord>> {
    RECENT_COMPLETIONS.get_or_init(|| Mutex::new(VecDeque::new()))
}

fn global_store_slot() -> &'static Mutex<Option<Arc<CockpitStateStore>>> {
    COCKPIT_STORE.get_or_init(|| Mutex::new(None))
}

fn global_clones_slot() -> &'static Mutex<Option<Arc<CloneRegistry>>> {
    COCKPIT_CLONES.get_or_init(|| Mutex::new(None))
}

fn bind_global_store(store: Arc<CockpitStateStore>) {
    if let Ok(mut slot) = global_store_slot().lock() {
        *slot = Some(store);
    }
}

fn bind_global_clones(clones: Arc<CloneRegistry>) {
    if let Ok(mut slot) = global_clones_slot().lock() {
        *slot = Some(clones);
    }
}

fn global_clones() -> Option<Arc<CloneRegistry>> {
    global_clones_slot()
        .lock()
        .ok()
        .and_then(|slot| slot.clone())
}

fn resolve_record_owner_with_clones(
    clones: Option<&CloneRegistry>,
    owner_bot: &str,
    channel_id: u64,
    is_clone: bool,
) -> Option<(String, bool)> {
    if let Some(rec) = clones.and_then(|c| c.find_by_thread_id(channel_id)) {
        if rec.status != CloneStatus::Active
            || crate::collab::is_restricted_shared_domain(&rec.trust_domain)
        {
            return None;
        }
        return Some((rec.owner_bot, true));
    }
    Some((owner_bot.to_owned(), is_clone))
}

fn persist_global_recent(items: &[RecentCompletionRecord]) {
    let store = global_store_slot()
        .lock()
        .ok()
        .and_then(|slot| slot.clone());
    if let Some(store) = store {
        let _ = store.set_recent_completions(items);
    }
}

fn strip_leading_markdown_markers(mut s: &str) -> &str {
    loop {
        let trimmed = s.trim();
        let next = if let Some(rest) = trimmed.strip_prefix("-#") {
            rest
        } else if let Some(rest) = trimmed.strip_prefix(['#', '>', '•', '-', '*']) {
            rest
        } else {
            return trimmed;
        };
        if next.len() == s.len() {
            return trimmed;
        }
        s = next;
    }
}

/// Strip Discord Markdown link-breaking characters so titles/summaries inside
/// `[label](url)` never corrupt link rendering.
pub(crate) fn sanitize_markdown_link_label(raw: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    const HOME_PLACEHOLDER: &str = "\u{E000}";
    let stripped = strip_leading_markdown_markers(raw).replace("~/…", HOME_PLACEHOLDER);
    let cleaned: String = stripped
        .chars()
        .map(|c| {
            if c.is_control()
                || matches!(
                    c,
                    '[' | ']'
                        | '('
                        | ')'
                        | '`'
                        | '*'
                        | '_'
                        | '<'
                        | '>'
                        | '#'
                        | '~'
                        | '|'
                        | '\\'
                        | '\r'
                        | '\n'
                )
            {
                ' '
            } else {
                c
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace(HOME_PLACEHOLDER, "~/…");
    let final_clean = strip_leading_markdown_markers(&cleaned);
    clip_chars_with_ellipsis(final_clean, max_chars)
}

fn strip_urls_and_home_paths(text: &str) -> String {
    let mut out_lines = Vec::new();
    for line in text.lines() {
        let mut s = line.to_owned();
        // Unwrap Markdown links `[label](http...)` -> `label`.
        while let Some(mid) = s.find("](http") {
            if let Some(open) = s[..mid].rfind('[')
                && let Some(close_rel) = s[mid + 2..].find(')')
            {
                let close = mid + 2 + close_rel;
                let label = s[open + 1..mid].to_owned();
                s.replace_range(open..=close, &label);
            } else {
                break;
            }
        }
        let mut tokens = Vec::new();
        for tok in s.split_whitespace() {
            let bare = tok.trim_matches(|c| matches!(c, '(' | ')' | '`' | ',' | ';' | '。' | '，'));
            if bare.starts_with("http://") || bare.starts_with("https://") {
                continue;
            }
            if bare.starts_with("/Users/") || bare.starts_with("/home/") {
                tokens.push("~/…");
            } else {
                tokens.push(tok);
            }
        }
        out_lines.push(tokens.join(" "));
    }
    out_lines.join("\n")
}

/// Pure 0-token single-line summary extractor for Live Cockpit link labels.
/// Strips headings/code/URLs/noise markers and returns `None` for empty or
/// pure-ack bodies (`ok`, `done`, `NO_REPLY`, `SILENT`, etc.).
pub(crate) fn extract_cockpit_summary(text: &str, max_chars: usize) -> Option<String> {
    if max_chars == 0 {
        return None;
    }
    let pre = strip_urls_and_home_paths(text);
    let base = crate::lane_runtime::extract_deterministic_summary(&pre, max_chars.max(48));
    let mut s = strip_leading_markdown_markers(base.trim());
    loop {
        let mut changed = false;
        for prefix in ["[完结]", "[SILENT]", "[NO_MIRROR]"] {
            if let Some(rest) = s.strip_prefix(prefix) {
                s = strip_leading_markdown_markers(rest);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    let label = sanitize_markdown_link_label(s, max_chars);
    let low = label.to_ascii_lowercase();
    if label.is_empty()
        || matches!(
            low.as_str(),
            "ok" | "done" | "no reply" | "noreply" | "silent" | "received"
        )
        || matches!(
            label.as_str(),
            "已收到" | "收到" | "好的" | "完成" | "已完成"
        )
    {
        return None;
    }
    Some(label)
}

/// Join whole lines within `budget` characters, NEVER slicing mid-URL.
/// Overflow lines collapse cleanly into `-# 其余 N 项已折叠` / `-# N more folded`.
fn join_lines_within_char_budget(lines: &[String], budget: usize, locale: Locale) -> String {
    if lines.is_empty() || budget == 0 {
        return String::new();
    }
    let full = lines.join("\n");
    if full.chars().count() <= budget {
        return full;
    }
    let mut kept: Vec<&str> = Vec::new();
    let mut used = 0usize;
    for (idx, line) in lines.iter().enumerate() {
        let sep = usize::from(!kept.is_empty());
        let line_len = line.chars().count();
        let remaining = lines.len().saturating_sub(idx + 1);
        let overflow_note = if remaining > 0 {
            match locale {
                Locale::En => format!("\n-# {remaining} more folded"),
                Locale::ZhCn => format!("\n-# 其余 {remaining} 项已折叠"),
            }
        } else {
            String::new()
        };
        let reserve = overflow_note.chars().count();
        if used + sep + line_len + reserve > budget {
            break;
        }
        kept.push(line.as_str());
        used += sep + line_len;
    }
    let omitted = lines.len().saturating_sub(kept.len());
    if kept.is_empty() {
        let note = match locale {
            Locale::En => format!("-# {omitted} item(s) folded"),
            Locale::ZhCn => format!("-# {omitted} 项已折叠"),
        };
        return clip_chars_with_ellipsis(&note, budget);
    }
    let mut out = kept.join("\n");
    if omitted > 0 {
        out.push_str(&match locale {
            Locale::En => format!("\n-# {omitted} more folded"),
            Locale::ZhCn => format!("\n-# 其余 {omitted} 项已折叠"),
        });
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn push_recent_completion_ex_at(
    ring: &mut VecDeque<RecentCompletionRecord>,
    owner_bot: &str,
    channel_id: u64,
    message_id: Option<u64>,
    is_clone: bool,
    ok: bool,
    soft_stale: bool,
    summary: Option<&str>,
    now_epoch: i64,
) {
    if channel_id == 0 {
        return;
    }
    let cutoff = now_epoch.saturating_sub(RECENT_COMPLETION_TTL_SECS);
    ring.retain(|r| r.ended_epoch > cutoff && r.channel_id != channel_id);
    let clean_summary = summary.and_then(|s| {
        extract_cockpit_summary(s, MAX_RECENT_SUMMARY_CHARS).or_else(|| {
            let fallback = sanitize_markdown_link_label(s, MAX_RECENT_SUMMARY_CHARS);
            (!fallback.is_empty()).then_some(fallback)
        })
    });
    ring.push_front(RecentCompletionRecord {
        owner_bot: owner_bot.to_owned(),
        channel_id,
        message_id,
        is_clone,
        ok,
        soft_stale,
        ended_epoch: now_epoch,
        summary: clean_summary,
    });
    while ring.len() > MAX_RECENT_COMPLETIONS {
        ring.pop_back();
    }
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn push_recent_completion_at(
    ring: &mut VecDeque<RecentCompletionRecord>,
    owner_bot: &str,
    channel_id: u64,
    message_id: Option<u64>,
    is_clone: bool,
    ok: bool,
    summary: Option<&str>,
    now_epoch: i64,
) {
    push_recent_completion_ex_at(
        ring, owner_bot, channel_id, message_id, is_clone, ok, false, summary, now_epoch,
    );
}

fn clear_stale_failure_in(
    ring: &mut VecDeque<RecentCompletionRecord>,
    channel_id: u64,
    now_epoch: i64,
) -> bool {
    let cutoff = now_epoch.saturating_sub(RECENT_COMPLETION_TTL_SECS);
    let before = ring.len();
    ring.retain(|r| {
        r.ended_epoch > cutoff && !(r.channel_id == channel_id && !r.ok && r.soft_stale)
    });
    ring.len() != before
}

fn mark_channel_seen_in(
    ring: &mut VecDeque<RecentCompletionRecord>,
    channel_id: u64,
    now_epoch: i64,
) -> bool {
    let cutoff = now_epoch.saturating_sub(RECENT_COMPLETION_TTL_SECS);
    let before = ring.len();
    ring.retain(|r| r.ended_epoch > cutoff && r.channel_id != channel_id);
    ring.len() != before
}

fn clear_recent_in(ring: &mut VecDeque<RecentCompletionRecord>) -> bool {
    if ring.is_empty() {
        return false;
    }
    ring.clear();
    true
}

#[allow(clippy::too_many_arguments)]
fn refresh_existing_recent_completion_in(
    ring: &mut VecDeque<RecentCompletionRecord>,
    owner_bot: &str,
    channel_id: u64,
    message_id: Option<u64>,
    is_clone: bool,
    summary: Option<&str>,
    now_epoch: i64,
) -> bool {
    let cutoff = now_epoch.saturating_sub(RECENT_COMPLETION_TTL_SECS);
    let before = ring.len();
    ring.retain(|r| r.ended_epoch > cutoff);
    let mut changed = ring.len() != before;
    if clear_stale_failure_in(ring, channel_id, now_epoch) {
        changed = true;
    }
    let has_existing_ok = ring.iter().any(|r| r.channel_id == channel_id && r.ok);
    if has_existing_ok {
        push_recent_completion_ex_at(
            ring, owner_bot, channel_id, message_id, is_clone, true, false, summary, now_epoch,
        );
        changed = true;
    }
    changed
}

fn record_recent_completion_inner(
    owner_bot: &str,
    channel_id: u64,
    message_id: Option<u64>,
    is_clone: bool,
    ok: bool,
    soft_stale: bool,
    summary: Option<&str>,
) {
    if channel_id == 0 {
        return;
    }
    let clones = global_clones();
    let Some((resolved_owner, resolved_is_clone)) =
        resolve_record_owner_with_clones(clones.as_deref(), owner_bot, channel_id, is_clone)
    else {
        return;
    };
    let snapshot = if let Ok(mut ring) = recent_completions_ring().lock() {
        push_recent_completion_ex_at(
            &mut ring,
            &resolved_owner,
            channel_id,
            message_id,
            resolved_is_clone,
            ok,
            soft_stale,
            summary,
            now_epoch_secs(),
        );
        Some(ring.iter().cloned().collect::<Vec<_>>())
    } else {
        None
    };
    if let Some(items) = snapshot {
        persist_global_recent(&items);
    }
    notify_cockpit_dirty();
}

/// Update an existing unread `ok: true` entry in-place (clearing any
/// `soft_stale` timeout) without creating a brand-new inbox entry.
pub(crate) fn refresh_existing_recent_completion(
    owner_bot: &str,
    channel_id: u64,
    message_id: Option<u64>,
    is_clone: bool,
    summary: Option<&str>,
) -> bool {
    if channel_id == 0 {
        return false;
    }
    let clones = global_clones();
    let Some((resolved_owner, resolved_is_clone)) =
        resolve_record_owner_with_clones(clones.as_deref(), owner_bot, channel_id, is_clone)
    else {
        return mark_channel_seen(channel_id);
    };
    let changed = if let Ok(mut ring) = recent_completions_ring().lock() {
        if refresh_existing_recent_completion_in(
            &mut ring,
            &resolved_owner,
            channel_id,
            message_id,
            resolved_is_clone,
            summary,
            now_epoch_secs(),
        ) {
            Some(ring.iter().cloned().collect::<Vec<_>>())
        } else {
            None
        }
    } else {
        None
    };
    if let Some(items) = changed {
        persist_global_recent(&items);
        notify_cockpit_dirty();
        true
    } else {
        false
    }
}

/// Apply the caller's unread-inbox completion policy for a successful turn.
pub(crate) fn apply_completion_policy(
    policy: CockpitCompletionPolicy,
    owner_bot: &str,
    channel_id: u64,
    message_id: Option<u64>,
    is_clone: bool,
    summary: Option<&str>,
) {
    match policy {
        CockpitCompletionPolicy::InsertOrRefresh => {
            clear_stale_failure_for_channel(channel_id);
            record_recent_completion(owner_bot, channel_id, message_id, is_clone, true, summary);
        }
        CockpitCompletionPolicy::RefreshExistingOnly => {
            let _ = refresh_existing_recent_completion(
                owner_bot, channel_id, message_id, is_clone, summary,
            );
        }
        CockpitCompletionPolicy::ClearStaleOnly => {
            let _ = clear_stale_failure_for_channel(channel_id);
        }
    }
}

/// Record a persistent 24h unread-completion entry for the Live Cockpit
/// `📬 Unread Completions` inbox (deduped per channel/thread, capped at 12).
pub(crate) fn record_recent_completion(
    owner_bot: &str,
    channel_id: u64,
    message_id: Option<u64>,
    is_clone: bool,
    ok: bool,
    summary: Option<&str>,
) {
    record_recent_completion_inner(
        owner_bot, channel_id, message_id, is_clone, ok, false, summary,
    );
}

/// Record a transient passive-observation timeout (`soft_stale: true`) that
/// auto-clears once the channel subsequently finishes a healthy turn.
pub(crate) fn record_soft_stale_completion(
    owner_bot: &str,
    channel_id: u64,
    message_id: Option<u64>,
    is_clone: bool,
    summary: Option<&str>,
) {
    record_recent_completion_inner(
        owner_bot, channel_id, message_id, is_clone, false, true, summary,
    );
}

/// Remove only `soft_stale` observation-timeout entries (`!ok && soft_stale`)
/// for `channel_id`, preserving unread `ok == true` replies and hard errors.
pub(crate) fn clear_stale_failure_for_channel(channel_id: u64) -> bool {
    if channel_id == 0 {
        return false;
    }
    let changed = if let Ok(mut ring) = recent_completions_ring().lock() {
        if clear_stale_failure_in(&mut ring, channel_id, now_epoch_secs()) {
            Some(ring.iter().cloned().collect::<Vec<_>>())
        } else {
            None
        }
    } else {
        None
    };
    if let Some(items) = changed {
        persist_global_recent(&items);
        notify_cockpit_dirty();
        true
    } else {
        false
    }
}

/// Strict 3-checkmark whitelist (`✅`, `☑️`/`☑`, `✔️`/`✔`); excludes `👍`/`👌`.
pub(crate) fn is_seen_checkmark_emoji(name: &str) -> bool {
    matches!(
        name.trim(),
        "\u{2705}" | "\u{2611}\u{fe0f}" | "\u{2611}" | "\u{2714}\u{fe0f}" | "\u{2714}"
    )
}

pub(crate) fn parse_owner_seen_checkmark_reaction(
    frame: &Value,
    guild: Id,
    owner: Id,
) -> Option<Id> {
    if frame["t"] != "MESSAGE_REACTION_ADD" {
        return None;
    }
    let d = &frame["d"];
    if d["guild_id"] != guild.to_string() || d["user_id"] != owner.to_string() {
        return None;
    }
    let emoji = d["emoji"]["name"].as_str()?;
    if !is_seen_checkmark_emoji(emoji) {
        return None;
    }
    d["channel_id"].as_str()?.parse().ok()
}

/// Smart Auto-Read: remove any unread completion for `channel_id` once the
/// Owner posts a new message, resolves an `ask` card, or reacts with a checkmark.
pub(crate) fn mark_channel_seen(channel_id: u64) -> bool {
    if channel_id == 0 {
        return false;
    }
    let changed = if let Ok(mut ring) = recent_completions_ring().lock() {
        if mark_channel_seen_in(&mut ring, channel_id, now_epoch_secs()) {
            Some(ring.iter().cloned().collect::<Vec<_>>())
        } else {
            None
        }
    } else {
        None
    };
    if let Some(items) = changed {
        persist_global_recent(&items);
        notify_cockpit_dirty();
        true
    } else {
        false
    }
}

#[cfg(test)]
pub(crate) fn mark_channel_seen_in_global_for_test(channel_id: u64) -> bool {
    recent_completions_ring()
        .lock()
        .ok()
        .is_some_and(|mut ring| mark_channel_seen_in(&mut ring, channel_id, now_epoch_secs()))
}

/// Clear all unread completions (`✓ Clear read` button).
pub(crate) fn clear_recent_completions() -> bool {
    let cleared = if let Ok(mut ring) = recent_completions_ring().lock() {
        clear_recent_in(&mut ring)
    } else {
        false
    };
    if cleared {
        persist_global_recent(&[]);
        notify_cockpit_dirty();
    }
    cleared
}

#[cfg(test)]
pub(crate) fn recent_completions_count_for_channel(channel_id: u64) -> usize {
    recent_completions_ring()
        .lock()
        .ok()
        .map(|ring| ring.iter().filter(|r| r.channel_id == channel_id).count())
        .unwrap_or(0)
}

#[cfg(test)]
pub(crate) fn recent_completion_for_channel_for_test(
    channel_id: u64,
) -> Option<(Option<u64>, bool, bool, Option<String>)> {
    recent_completions_ring().lock().ok().and_then(|ring| {
        ring.iter()
            .find(|r| r.channel_id == channel_id)
            .map(|r| (r.message_id, r.ok, r.soft_stale, r.summary.clone()))
    })
}

fn prune_and_collect_recent_items_from_ring(
    ring: &mut VecDeque<RecentCompletionRecord>,
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    now_epoch: i64,
) -> (Vec<CockpitRecentItem>, bool) {
    let cutoff = now_epoch.saturating_sub(RECENT_COMPLETION_TTL_SECS);
    let restricted_channels: BTreeSet<u64> = daemon
        .routes
        .iter()
        .filter(|r| {
            !matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                || crate::collab::is_restricted_shared_domain(&r.spec.trust_domain)
        })
        .map(|r| r.spec.channel.get())
        .collect();
    let live_channels: BTreeSet<u64> = daemon
        .routes
        .iter()
        .filter(|r| r.spec.mode.is_live())
        .map(|r| r.spec.channel.get())
        .collect();
    let non_live_channels: BTreeSet<u64> = daemon
        .routes
        .iter()
        .filter(|r| !r.spec.mode.is_live())
        .map(|r| r.spec.channel.get())
        .filter(|ch| !live_channels.contains(ch))
        .collect();
    let known_bots: BTreeSet<&str> = daemon
        .config
        .bots
        .iter()
        .map(|b| b.actor_key.as_str())
        .collect();

    let mut kept = VecDeque::with_capacity(ring.len());
    let mut out = Vec::new();
    let mut mutated = false;
    for mut r in ring.drain(..) {
        if r.channel_id == 0
            || r.ended_epoch <= cutoff
            || restricted_channels.contains(&r.channel_id)
            || non_live_channels.contains(&r.channel_id)
        {
            mutated = true;
            continue;
        }
        if let Some(rec) = clones.find_by_thread_id(r.channel_id) {
            let proxy_peer_disabled = rec
                .desktop_actor
                .as_deref()
                .is_some_and(|da| daemon.hot_local_peer(da).is_some_and(|lp| !lp.enabled));
            if rec.status != CloneStatus::Active
                || crate::collab::is_restricted_shared_domain(&rec.trust_domain)
                || !known_bots.contains(rec.owner_bot.as_str())
                || proxy_peer_disabled
            {
                mutated = true;
                continue;
            }
            if r.owner_bot != rec.owner_bot || !r.is_clone {
                r.owner_bot = rec.owner_bot.clone();
                r.is_clone = true;
                mutated = true;
            }
        } else if r.is_clone
            || !known_bots.contains(r.owner_bot.as_str())
            || daemon
                .hot_local_peer(&r.owner_bot)
                .is_some_and(|lp| !lp.enabled)
        {
            mutated = true;
            continue;
        }
        out.push(CockpitRecentItem {
            owner_display: daemon.actor_display_name(&r.owner_bot),
            owner_bot: r.owner_bot.clone(),
            channel_id: r.channel_id,
            message_id: r.message_id,
            is_clone: r.is_clone,
            ok: r.ok,
            soft_stale: r.soft_stale,
            ended_epoch: r.ended_epoch,
            summary: r.summary.clone(),
            node_label: None,
        });
        kept.push_back(r);
    }
    *ring = kept;
    (out, mutated)
}

/// Read a pruned snapshot of local unread completions without mutating global state.
pub(crate) fn snapshot_recent_completions(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
) -> Vec<CockpitRecentItem> {
    recent_completions_ring()
        .lock()
        .map(|ring| {
            let mut copy = ring.clone();
            let (items, _) = prune_and_collect_recent_items_from_ring(
                &mut copy,
                daemon,
                clones,
                now_epoch_secs(),
            );
            items
        })
        .unwrap_or_default()
}

/// Sanitize a single-line cockpit/topology note (stage or ask title) safely.
pub(crate) fn sanitize_note_text(raw: &str, max_cols: usize) -> Option<String> {
    sanitize_note(raw, max_cols)
}

static REMOTE_CLEARED_BEFORE: OnceLock<Mutex<BTreeMap<String, i64>>> = OnceLock::new();

fn remote_cleared_map() -> &'static Mutex<BTreeMap<String, i64>> {
    REMOTE_CLEARED_BEFORE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn record_remote_recent_cleared(node_ids: &[String], epoch: i64) {
    if let Ok(mut map) = remote_cleared_map().lock() {
        for nid in node_ids {
            let entry = map.entry(nid.clone()).or_insert(0);
            if epoch > *entry {
                *entry = epoch;
            }
        }
    }
}

fn remote_cleared_before(node_id: &str) -> i64 {
    remote_cleared_map()
        .lock()
        .ok()
        .and_then(|map| map.get(node_id).copied())
        .unwrap_or(0)
}

#[cfg(test)]
pub(crate) fn clear_remote_cleared_for_test() {
    if let Ok(mut map) = remote_cleared_map().lock() {
        map.clear();
    }
}

#[derive(Default)]
struct CockpitSignalState {
    dirty_gen: u64,
    force_gen: u64,
}

static COCKPIT_SIGNAL: OnceLock<(Mutex<CockpitSignalState>, Condvar)> = OnceLock::new();

fn signal_pair() -> &'static (Mutex<CockpitSignalState>, Condvar) {
    COCKPIT_SIGNAL.get_or_init(|| (Mutex::new(CockpitSignalState::default()), Condvar::new()))
}

/// Coalesced dirty wake-up invoked from telemetry, trace, clone, ask, and
/// federation state transitions. Zero-cost when Live Cockpit is disabled.
pub(crate) fn notify_cockpit_dirty() {
    let Some((lock, cvar)) = COCKPIT_SIGNAL.get() else {
        return;
    };
    if let Ok(mut st) = lock.lock() {
        st.dirty_gen = st.dirty_gen.saturating_add(1);
        cvar.notify_all();
    }
}

/// Wake the cockpit loop immediately during daemon shutdown.
pub(crate) fn wake_cockpit_shutdown() {
    notify_cockpit_dirty();
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct CockpitPersistedState {
    version: u32,
    channel_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_id: Option<u64>,
    #[serde(default)]
    updated_epoch: i64,
    #[serde(default)]
    last_change_epoch: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    recent_completions: Vec<RecentCompletionRecord>,
}

/// Atomic `0600` persistence for `<state_dir>/cockpit.json`.
pub(crate) struct CockpitStateStore {
    path: PathBuf,
    channel_id: u64,
    state: Mutex<CockpitPersistedState>,
}

impl CockpitStateStore {
    pub(crate) fn open(state_dir: &Path, channel_id: u64) -> Result<Self> {
        ensure_private_dir(state_dir)?;
        let path = state_dir.join(COCKPIT_STATE_FILE);
        let mut loaded = if path.exists() {
            let raw = fs::read(&path).map_err(|_| "cockpit_state_read")?;
            serde_json::from_slice::<CockpitPersistedState>(&raw).unwrap_or_default()
        } else {
            CockpitPersistedState::default()
        };
        loaded.version = 1;
        if loaded.channel_id != channel_id {
            loaded.channel_id = channel_id;
            loaded.message_id = None;
        }
        Ok(Self {
            path,
            channel_id,
            state: Mutex::new(loaded),
        })
    }

    pub(crate) fn message_id(&self) -> Option<Id> {
        self.state
            .lock()
            .ok()
            .and_then(|s| s.message_id.and_then(Id::new))
    }

    pub(crate) fn last_change_epoch(&self) -> i64 {
        self.state
            .lock()
            .ok()
            .map(|s| s.last_change_epoch)
            .unwrap_or(0)
    }

    fn recent_completions(&self) -> Vec<RecentCompletionRecord> {
        self.state
            .lock()
            .ok()
            .map(|s| s.recent_completions.clone())
            .unwrap_or_default()
    }

    fn save_locked(&self, st: &mut CockpitPersistedState) -> Result<()> {
        st.version = 1;
        st.channel_id = self.channel_id;
        st.updated_epoch = now_epoch_secs();
        let parent = self.path.parent().ok_or("cockpit_state_path")?;
        ensure_private_dir(parent)?;
        let bytes = serde_json::to_vec_pretty(&*st).map_err(|_| "cockpit_state_encode")?;
        let mut buf = bytes;
        buf.push(b'\n');
        crate::platform::fs::write_private_file_atomic(&self.path, &buf)
            .map_err(|_| "cockpit_state_write")
    }

    pub(crate) fn set_message_and_change_epoch(
        &self,
        msg_id: Option<u64>,
        last_change_epoch: i64,
    ) -> Result<()> {
        let mut st = self.state.lock().map_err(|_| "cockpit_state_lock")?;
        if let Some(id) = msg_id {
            st.message_id = Some(id);
        }
        st.last_change_epoch = last_change_epoch;
        self.save_locked(&mut st)
    }

    fn set_recent_completions(&self, items: &[RecentCompletionRecord]) -> Result<()> {
        let mut st = self.state.lock().map_err(|_| "cockpit_state_lock")?;
        st.recent_completions = items.to_vec();
        self.save_locked(&mut st)
    }

    fn set_recent_and_change_epoch(
        &self,
        items: &[RecentCompletionRecord],
        last_change_epoch: i64,
    ) -> Result<()> {
        let mut st = self.state.lock().map_err(|_| "cockpit_state_lock")?;
        st.recent_completions = items.to_vec();
        st.last_change_epoch = last_change_epoch;
        self.save_locked(&mut st)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRunningClone {
    pub(crate) clone_id: String,
    pub(crate) thread_id: u64,
    pub(crate) runtime_tag: String,
    pub(crate) is_desktop_proxy: bool,
    pub(crate) started_epoch: Option<i64>,
    pub(crate) note: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRunningGroup {
    pub(crate) owner_bot: String,
    pub(crate) owner_display: String,
    pub(crate) main_channel_id: Option<u64>,
    pub(crate) owner_online: bool,
    pub(crate) main_running: bool,
    pub(crate) main_started_epoch: Option<i64>,
    pub(crate) main_note: Option<String>,
    pub(crate) active_clones: Vec<CockpitRunningClone>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitAttentionAsk {
    pub(crate) ask: PendingAskSummary,
    pub(crate) owner_display: String,
    pub(crate) is_clone: bool,
    pub(crate) node_label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitFaultItem {
    pub(crate) key: String,
    pub(crate) owner_display: String,
    pub(crate) channel_id: Option<u64>,
    pub(crate) is_clone: bool,
    pub(crate) api_retry: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitIdleClone {
    pub(crate) clone_id: String,
    pub(crate) thread_id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitIdleGroup {
    pub(crate) owner_bot: String,
    pub(crate) owner_display: String,
    pub(crate) main_channel_id: Option<u64>,
    pub(crate) owner_online: bool,
    pub(crate) main_busy: bool,
    pub(crate) idle_clones: Vec<CockpitIdleClone>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRemoteNode {
    pub(crate) node_id: String,
    pub(crate) reachable: bool,
    pub(crate) healthy: bool,
    pub(crate) version: String,
    pub(crate) bots_online: u64,
    pub(crate) bots_total: u64,
    pub(crate) desktop_online: u64,
    pub(crate) desktop_total: u64,
    pub(crate) active_routes: u64,
    pub(crate) active_clones: u64,
    pub(crate) active_count: u64,
    pub(crate) pending_ask_count: u64,
    pub(crate) offline_waiters_count: usize,
    pub(crate) api_retry_waiters_count: usize,
    pub(crate) degraded_lanes_count: usize,
    pub(crate) error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRecentItem {
    pub(crate) owner_bot: String,
    pub(crate) owner_display: String,
    pub(crate) channel_id: u64,
    pub(crate) message_id: Option<u64>,
    pub(crate) is_clone: bool,
    pub(crate) ok: bool,
    pub(crate) soft_stale: bool,
    pub(crate) ended_epoch: i64,
    pub(crate) summary: Option<String>,
    pub(crate) node_label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRemoteRunningRoute {
    pub(crate) channel_id: u64,
    pub(crate) display_name: String,
    pub(crate) model_label: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRemoteRunningClone {
    pub(crate) thread_id: u64,
    pub(crate) name: String,
    pub(crate) engine: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitSameOwnerNode {
    pub(crate) node_id: String,
    pub(crate) display_label: String,
    pub(crate) reachable: bool,
    pub(crate) healthy: bool,
    pub(crate) version: String,
    pub(crate) bots_online: u64,
    pub(crate) bots_total: u64,
    pub(crate) active_routes: Vec<CockpitRemoteRunningRoute>,
    pub(crate) active_clones: Vec<CockpitRemoteRunningClone>,
    pub(crate) running_groups: Vec<CockpitRunningGroup>,
    pub(crate) pending_ask_count: u64,
    pub(crate) pending_asks: Vec<CockpitAttentionAsk>,
    pub(crate) recent_completions: Vec<CockpitRecentItem>,
    pub(crate) offline_waiters_count: usize,
    pub(crate) degraded_lanes_count: usize,
    pub(crate) idle_groups: Vec<CockpitIdleGroup>,
    pub(crate) topology_conflict: Option<String>,
    pub(crate) error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CockpitSnapshot {
    pub(crate) guild_id: u64,
    pub(crate) local_node_label: String,
    pub(crate) bots_online: usize,
    pub(crate) bots_total: usize,
    pub(crate) running_groups: Vec<CockpitRunningGroup>,
    pub(crate) pending_asks: Vec<CockpitAttentionAsk>,
    pub(crate) offline_waiters: Vec<CockpitFaultItem>,
    pub(crate) degraded_lanes: Vec<CockpitFaultItem>,
    pub(crate) recent_completions: Vec<CockpitRecentItem>,
    pub(crate) idle_groups: Vec<CockpitIdleGroup>,
    pub(crate) federation_enabled: bool,
    pub(crate) federation_listener_bound: bool,
    pub(crate) same_owner_nodes: Vec<CockpitSameOwnerNode>,
    pub(crate) remote_nodes: Vec<CockpitRemoteNode>,
}

fn sanitize_note(raw: &str, max_cols: usize) -> Option<String> {
    let stripped = raw.trim().strip_prefix("-# ").unwrap_or(raw.trim()).trim();
    let single: String = stripped
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let clipped = clip_by_display_width(&single, max_cols);
    (!clipped.trim().is_empty()).then_some(clipped)
}

fn clip_chars_with_ellipsis(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = text.chars().take(keep).collect();
    out.push('…');
    out
}

fn merge_earlier_epoch(dst: &mut Option<i64>, incoming: Option<i64>) {
    match (*dst, incoming) {
        (None, Some(ep)) => *dst = Some(ep),
        (Some(cur), Some(ep)) if ep < cur => *dst = Some(ep),
        _ => {}
    }
}

fn merge_note(dst: &mut Option<String>, incoming: Option<String>) {
    if dst.is_none() && incoming.is_some() {
        *dst = incoming;
    }
}

fn resolve_clone_for_entry(
    clones: &CloneRegistry,
    channel_id: u64,
    actor_key: &str,
) -> Option<super::clone::CloneRecord> {
    clones
        .find_by_thread_id(channel_id)
        .or_else(|| clones.get(actor_key))
        .or_else(|| {
            clones
                .find_active_by_desktop_actor(actor_key)
                .into_iter()
                .next()
        })
}

fn ensure_running_group<'a>(
    groups: &'a mut BTreeMap<String, CockpitRunningGroup>,
    daemon: &ValidatedDaemon,
    bot_solo_channel: &BTreeMap<String, u64>,
    bot_online_map: &BTreeMap<String, bool>,
    owner_bot: &str,
    fallback_channel: Option<u64>,
) -> &'a mut CockpitRunningGroup {
    groups
        .entry(owner_bot.to_owned())
        .or_insert_with(|| CockpitRunningGroup {
            owner_bot: owner_bot.to_owned(),
            owner_display: daemon.actor_display_name(owner_bot),
            main_channel_id: bot_solo_channel
                .get(owner_bot)
                .copied()
                .or(fallback_channel),
            owner_online: bot_online_map.get(owner_bot).copied().unwrap_or(false),
            main_running: false,
            main_started_epoch: None,
            main_note: None,
            active_clones: Vec::new(),
        })
}

fn upsert_running_clone(
    group: &mut CockpitRunningGroup,
    rec: &super::clone::CloneRecord,
    started_epoch: Option<i64>,
    note: Option<String>,
) {
    let is_desktop_proxy = rec.desktop_actor.is_some();
    let runtime_tag = if is_desktop_proxy {
        "desktop".to_owned()
    } else {
        rec.engine.as_str().to_owned()
    };
    if let Some(existing) = group
        .active_clones
        .iter_mut()
        .find(|c| c.clone_id == rec.clone_id)
    {
        merge_earlier_epoch(&mut existing.started_epoch, started_epoch);
        merge_note(&mut existing.note, note);
        return;
    }
    group.active_clones.push(CockpitRunningClone {
        clone_id: rec.clone_id.clone(),
        thread_id: rec.thread_id,
        runtime_tag,
        is_desktop_proxy,
        started_epoch,
        note,
    });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_cockpit_snapshot(
    daemon: &ValidatedDaemon,
    hub: Option<&DesktopHub>,
    telemetry: &DaemonTelemetry,
    clones: &CloneRegistry,
    ask_store: &AskStore,
    trace_registry: &ActiveTraceRegistry,
    federation: Option<&FederationManager>,
    include_federation: bool,
    now: Instant,
) -> CockpitSnapshot {
    let (_, _, bots_online, bots_total) = telemetry.health_summary(daemon);
    let (_, in_flight_lanes, in_flight_clones, _) =
        telemetry.active_work_summary(daemon, clones, hub);
    let ops = collect_operational_health_with_work(
        daemon,
        hub,
        telemetry,
        Some(clones),
        Some(ask_store),
        Some(trace_registry),
    );

    let bot_order: BTreeMap<String, usize> = daemon
        .config
        .bots
        .iter()
        .enumerate()
        .map(|(i, b)| (b.actor_key.clone(), i))
        .collect();

    let mut bot_solo_channel: BTreeMap<String, u64> = BTreeMap::new();
    for route in &daemon.routes {
        if route.spec.mode.is_live() && matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
        {
            bot_solo_channel
                .entry(route.bot.actor_key.clone())
                .or_insert_with(|| route.spec.channel.get());
        }
    }

    let bot_online_map = telemetry.bot_online_map();

    let mut groups_map: BTreeMap<String, CockpitRunningGroup> = BTreeMap::new();
    let mut busy_main_bots: BTreeSet<String> = BTreeSet::new();
    let mut busy_clone_ids: BTreeSet<String> = BTreeSet::new();

    // 1. Live trace cards (match clones FIRST so subordinate threads never flatten as top-level owners).
    for entry in trace_registry.list() {
        if entry.channel_id == 0 {
            continue;
        }
        let started_epoch = (entry.started_epoch > 0).then_some(entry.started_epoch);
        let note = entry
            .header_note
            .as_deref()
            .and_then(|n| sanitize_note(n, MAX_NOTE_COLS));
        if let Some(rec) = resolve_clone_for_entry(clones, entry.channel_id, &entry.actor_key) {
            busy_clone_ids.insert(rec.clone_id.clone());
            let grp = ensure_running_group(
                &mut groups_map,
                daemon,
                &bot_solo_channel,
                &bot_online_map,
                &rec.owner_bot,
                Some(rec.parent_channel),
            );
            upsert_running_clone(grp, &rec, started_epoch, note);
        } else {
            let route = daemon.routes.iter().find(|r| {
                r.spec.mode.is_live()
                    && (r.spec.channel.get() == entry.channel_id
                        || r.spec.lane_key == entry.actor_key
                        || r.bot.actor_key == entry.actor_key)
            });
            let owner_bot = route
                .map(|r| r.bot.actor_key.clone())
                .unwrap_or_else(|| entry.actor_key.clone());
            let fallback_ch = route
                .map(|r| r.spec.channel.get())
                .or(Some(entry.channel_id));
            busy_main_bots.insert(owner_bot.clone());
            let grp = ensure_running_group(
                &mut groups_map,
                daemon,
                &bot_solo_channel,
                &bot_online_map,
                &owner_bot,
                fallback_ch,
            );
            grp.main_running = true;
            merge_earlier_epoch(&mut grp.main_started_epoch, started_epoch);
            merge_note(&mut grp.main_note, note);
        }
    }

    // 2. Headless in-flight lanes.
    for lane_key in in_flight_lanes {
        if let Some(route) = daemon.routes.iter().find(|r| r.spec.lane_key == lane_key) {
            let owner = route.bot.actor_key.clone();
            busy_main_bots.insert(owner.clone());
            let grp = ensure_running_group(
                &mut groups_map,
                daemon,
                &bot_solo_channel,
                &bot_online_map,
                &owner,
                Some(route.spec.channel.get()),
            );
            grp.main_running = true;
        }
    }

    // 3. Headless in-flight clones.
    for cid in in_flight_clones {
        if let Some(rec) = clones.get(&cid) {
            busy_clone_ids.insert(rec.clone_id.clone());
            let grp = ensure_running_group(
                &mut groups_map,
                daemon,
                &bot_solo_channel,
                &bot_online_map,
                &rec.owner_bot,
                Some(rec.parent_channel),
            );
            upsert_running_clone(grp, &rec, None, None);
        }
    }

    // 4. DesktopHub active bots & desktop-proxy clones.
    if let Some(hub) = hub {
        for st in hub.bot_statuses() {
            let Some(bot) = st["bot"].as_str() else {
                continue;
            };
            let is_busy = !st["in_flight"].is_null()
                || st["active_trace"].as_bool().unwrap_or(false)
                || st["run_state"].as_str() == Some("RUN_STATE_RUNNING");
            if !is_busy {
                continue;
            }
            if let Some(solo_ch) = bot_solo_channel.get(bot).copied() {
                busy_main_bots.insert(bot.to_owned());
                let grp = ensure_running_group(
                    &mut groups_map,
                    daemon,
                    &bot_solo_channel,
                    &bot_online_map,
                    bot,
                    Some(solo_ch),
                );
                grp.main_running = true;
            } else {
                for rec in clones.find_active_by_desktop_actor(bot) {
                    busy_clone_ids.insert(rec.clone_id.clone());
                    let grp = ensure_running_group(
                        &mut groups_map,
                        daemon,
                        &bot_solo_channel,
                        &bot_online_map,
                        &rec.owner_bot,
                        Some(rec.parent_channel),
                    );
                    upsert_running_clone(grp, &rec, None, None);
                }
            }
        }
    }

    let mut running_groups: Vec<CockpitRunningGroup> = groups_map
        .into_values()
        .map(|mut g| {
            g.active_clones.sort_by_key(|c| {
                (
                    c.started_epoch.is_none(),
                    c.started_epoch.unwrap_or(i64::MAX),
                    c.thread_id,
                )
            });
            g
        })
        .collect();
    running_groups.sort_by(|a, b| {
        let oa = bot_order.get(&a.owner_bot).copied().unwrap_or(usize::MAX);
        let ob = bot_order.get(&b.owner_bot).copied().unwrap_or(usize::MAX);
        (oa, &a.owner_bot).cmp(&(ob, &b.owner_bot))
    });

    // Enrich pending asks with parent › clone breadcrumbs.
    let pending_asks: Vec<CockpitAttentionAsk> = ask_store
        .list_pending(now)
        .into_iter()
        .map(|ask| {
            if let Some(rec) = resolve_clone_for_entry(clones, ask.channel_id, &ask.actor) {
                CockpitAttentionAsk {
                    ask,
                    owner_display: daemon.actor_display_name(&rec.owner_bot),
                    is_clone: true,
                    node_label: None,
                }
            } else {
                let owner_bot = daemon
                    .routes
                    .iter()
                    .find(|r| {
                        r.spec.mode.is_live()
                            && (r.spec.channel.get() == ask.channel_id
                                || r.spec.lane_key == ask.actor
                                || r.bot.actor_key == ask.actor)
                    })
                    .map(|r| r.bot.actor_key.clone())
                    .unwrap_or_else(|| ask.actor.clone());
                CockpitAttentionAsk {
                    ask,
                    owner_display: daemon.actor_display_name(&owner_bot),
                    is_clone: false,
                    node_label: None,
                }
            }
        })
        .collect();

    let api_retry_set: BTreeSet<String> = ops.api_retry_waiters.into_iter().collect();

    // Enrich degraded lanes and offline desktop waiters with owner attribution.
    let degraded_lanes: Vec<CockpitFaultItem> = ops
        .degraded_lanes
        .into_iter()
        .map(|key| {
            if let Some(route) = daemon.routes.iter().find(|r| r.spec.lane_key == key) {
                CockpitFaultItem {
                    key,
                    owner_display: daemon.actor_display_name(&route.bot.actor_key),
                    channel_id: Some(route.spec.channel.get()),
                    is_clone: false,
                    api_retry: false,
                }
            } else if let Some(rec) = clones.get(&key) {
                CockpitFaultItem {
                    key,
                    owner_display: daemon.actor_display_name(&rec.owner_bot),
                    channel_id: Some(rec.thread_id),
                    is_clone: true,
                    api_retry: false,
                }
            } else {
                let owner_display = daemon.actor_display_name(&key);
                CockpitFaultItem {
                    key,
                    owner_display,
                    channel_id: None,
                    is_clone: false,
                    api_retry: false,
                }
            }
        })
        .collect();

    let offline_waiters: Vec<CockpitFaultItem> = ops
        .offline_waiters
        .into_iter()
        .map(|key| {
            let api_retry = api_retry_set.contains(&key);
            if let Some(ch) = bot_solo_channel.get(&key).copied() {
                CockpitFaultItem {
                    owner_display: daemon.actor_display_name(&key),
                    key,
                    channel_id: Some(ch),
                    is_clone: false,
                    api_retry,
                }
            } else if let Some(rec) = clones.find_active_by_desktop_actor(&key).into_iter().next() {
                CockpitFaultItem {
                    key,
                    owner_display: daemon.actor_display_name(&rec.owner_bot),
                    channel_id: Some(rec.thread_id),
                    is_clone: true,
                    api_retry,
                }
            } else {
                let owner_display = daemon.actor_display_name(&key);
                CockpitFaultItem {
                    key,
                    owner_display,
                    channel_id: None,
                    is_clone: false,
                    api_retry,
                }
            }
        })
        .collect();

    // Aggregate idle main channels + idle subordinate clones strictly by owner_bot.
    let mut idle_map: BTreeMap<String, CockpitIdleGroup> = BTreeMap::new();
    for (owner_bot, ch) in &bot_solo_channel {
        idle_map.insert(
            owner_bot.clone(),
            CockpitIdleGroup {
                owner_bot: owner_bot.clone(),
                owner_display: daemon.actor_display_name(owner_bot),
                main_channel_id: Some(*ch),
                owner_online: bot_online_map.get(owner_bot).copied().unwrap_or(false),
                main_busy: busy_main_bots.contains(owner_bot),
                idle_clones: Vec::new(),
            },
        );
    }
    for rec in clones.list(None, false) {
        if rec.status != CloneStatus::Active || busy_clone_ids.contains(&rec.clone_id) {
            continue;
        }
        let owner_bot = rec.owner_bot.clone();
        let grp = idle_map
            .entry(owner_bot.clone())
            .or_insert_with(|| CockpitIdleGroup {
                owner_bot: owner_bot.clone(),
                owner_display: daemon.actor_display_name(&owner_bot),
                main_channel_id: bot_solo_channel
                    .get(&owner_bot)
                    .copied()
                    .or(Some(rec.parent_channel)),
                owner_online: bot_online_map.get(&owner_bot).copied().unwrap_or(true),
                main_busy: busy_main_bots.contains(&owner_bot),
                idle_clones: Vec::new(),
            });
        grp.idle_clones.push(CockpitIdleClone {
            clone_id: rec.clone_id,
            thread_id: rec.thread_id,
        });
    }
    let mut idle_groups: Vec<CockpitIdleGroup> = idle_map
        .into_values()
        .filter(|g| !g.main_busy || !g.idle_clones.is_empty())
        .map(|mut g| {
            g.idle_clones.sort_by_key(|c| c.thread_id);
            g
        })
        .collect();
    idle_groups.sort_by(|a, b| {
        let oa = bot_order.get(&a.owner_bot).copied().unwrap_or(usize::MAX);
        let ob = bot_order.get(&b.owner_bot).copied().unwrap_or(usize::MAX);
        (oa, &a.owner_bot).cmp(&(ob, &b.owner_bot))
    });

    let mut federation_enabled = false;
    let mut federation_listener_bound = true;
    let mut same_owner_nodes = Vec::new();
    let mut remote_nodes = Vec::new();
    if include_federation && let Some(fed) = federation {
        let sum = fed.cached_status_summary();
        federation_enabled = sum["enabled"].as_bool().unwrap_or(false);
        federation_listener_bound = sum["listener_bound"].as_bool().unwrap_or(true);
        let mut probed_by_id: BTreeMap<String, &Value> = BTreeMap::new();
        if let Some(arr) = sum["nodes"].as_array() {
            for n in arr {
                let Some(node_id) = n["node_id"].as_str() else {
                    continue;
                };
                probed_by_id.insert(node_id.to_owned(), n);
                if n["trust_tier"].as_str() == Some("same_owner") {
                    continue;
                }
                remote_nodes.push(CockpitRemoteNode {
                    node_id: node_id.to_owned(),
                    reachable: n["reachable"].as_bool().unwrap_or(false),
                    healthy: n["healthy"].as_bool().unwrap_or(false),
                    version: n["version"].as_str().unwrap_or("").to_owned(),
                    bots_online: n["bots_online"].as_u64().unwrap_or(0),
                    bots_total: n["bots_total"].as_u64().unwrap_or(0),
                    desktop_online: n["desktop_waiters_online"].as_u64().unwrap_or(0),
                    desktop_total: n["desktop_waiters_total"].as_u64().unwrap_or(0),
                    active_routes: n["active_routes"].as_u64().unwrap_or(0),
                    active_clones: n["active_clones"].as_u64().unwrap_or(0),
                    active_count: n["active_count"].as_u64().unwrap_or(0),
                    pending_ask_count: n["pending_ask_count"].as_u64().unwrap_or(0),
                    offline_waiters_count: n["offline_waiters"].as_array().map_or(0, Vec::len),
                    api_retry_waiters_count: n["api_retry_waiters"].as_array().map_or(0, Vec::len),
                    degraded_lanes_count: n["degraded_lanes"].as_array().map_or(0, Vec::len),
                    error: n["error"].as_str().map(str::to_owned),
                });
            }
        }
        let topo_by_id: BTreeMap<String, _> = fed
            .topology
            .same_owner_snapshots()
            .into_iter()
            .map(|p| (p.node_id.clone(), p))
            .collect();
        for cfg_node in fed.same_owner_nodes() {
            let probed = probed_by_id.get(&cfg_node.node_id).copied();
            let topo = topo_by_id.get(&cfg_node.node_id);
            let conflict = fed
                .topology
                .conflict_for(&cfg_node.node_id)
                .map(|c| format!("{}:{}", c.kind, c.conflict_id));
            let reachable = probed
                .and_then(|n| n["reachable"].as_bool())
                .or_else(|| topo.map(|t| t.connected))
                .unwrap_or_else(|| fed.tunnels.has_session(&cfg_node.node_id));
            let bots_online = probed
                .and_then(|n| n["bots_online"].as_u64())
                .or_else(|| {
                    topo.map(|t| t.snapshot.bots.iter().filter(|b| b.online).count() as u64)
                })
                .unwrap_or(0);
            let bots_total = probed
                .and_then(|n| n["bots_total"].as_u64())
                .or_else(|| topo.map(|t| t.snapshot.bots.len() as u64))
                .unwrap_or(0);
            let healthy = probed
                .and_then(|n| n["healthy"].as_bool())
                .unwrap_or(reachable && conflict.is_none());
            let version = probed
                .and_then(|n| n["version"].as_str())
                .or_else(|| topo.map(|t| t.snapshot.version.as_str()))
                .unwrap_or("")
                .to_owned();
            let active_routes = topo
                .map(|t| {
                    t.snapshot
                        .routes
                        .iter()
                        .filter(|r| r.in_flight)
                        .map(|r| CockpitRemoteRunningRoute {
                            channel_id: r.channel_id,
                            display_name: r.display_name.clone(),
                            model_label: r.model_label.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            let active_clones = topo
                .map(|t| {
                    t.snapshot
                        .clones
                        .iter()
                        .filter(|c| c.in_flight)
                        .map(|c| CockpitRemoteRunningClone {
                            thread_id: c.thread_id,
                            name: c.name.clone(),
                            engine: c.engine.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            let pending_ask_count = probed
                .and_then(|n| n["pending_ask_count"].as_u64())
                .or_else(|| topo.map(|t| t.snapshot.pending_ask_count))
                .unwrap_or(0);
            let offline_waiters_count = probed
                .and_then(|n| n["offline_waiters"].as_array().map(Vec::len))
                .or_else(|| topo.map(|t| t.snapshot.offline_waiters_count))
                .unwrap_or(0);
            let degraded_lanes_count = probed
                .and_then(|n| n["degraded_lanes"].as_array().map(Vec::len))
                .or_else(|| topo.map(|t| t.snapshot.degraded_lanes_count))
                .unwrap_or(0);
            let error = probed
                .and_then(|n| n["error"].as_str().map(str::to_owned))
                .or_else(|| (!reachable).then(|| "tunnel_disconnected".to_owned()));
            let remote_idle_groups: Vec<CockpitIdleGroup> = topo
                .map(|t| {
                    let bot_online: BTreeMap<&str, bool> = t
                        .snapshot
                        .bots
                        .iter()
                        .map(|b| (b.actor_key.as_str(), b.online))
                        .collect();
                    let bot_display: BTreeMap<&str, &str> = t
                        .snapshot
                        .bots
                        .iter()
                        .map(|b| (b.actor_key.as_str(), b.display_name.as_str()))
                        .collect();
                    let mut map: BTreeMap<String, CockpitIdleGroup> = BTreeMap::new();
                    for r in &t.snapshot.routes {
                        let entry =
                            map.entry(r.bot_actor.clone())
                                .or_insert_with(|| CockpitIdleGroup {
                                    owner_bot: r.bot_actor.clone(),
                                    owner_display: bot_display
                                        .get(r.bot_actor.as_str())
                                        .copied()
                                        .unwrap_or(&r.display_name)
                                        .to_owned(),
                                    main_channel_id: Some(r.channel_id),
                                    owner_online: reachable
                                        && bot_online
                                            .get(r.bot_actor.as_str())
                                            .copied()
                                            .unwrap_or(true),
                                    main_busy: r.in_flight,
                                    idle_clones: Vec::new(),
                                });
                        entry.main_busy |= r.in_flight;
                        if entry.main_channel_id.is_none() {
                            entry.main_channel_id = Some(r.channel_id);
                        }
                    }
                    for c in t.snapshot.clones.iter().filter(|c| !c.in_flight) {
                        let entry =
                            map.entry(c.owner_bot.clone())
                                .or_insert_with(|| CockpitIdleGroup {
                                    owner_bot: c.owner_bot.clone(),
                                    owner_display: bot_display
                                        .get(c.owner_bot.as_str())
                                        .copied()
                                        .unwrap_or(&c.owner_bot)
                                        .to_owned(),
                                    main_channel_id: Some(c.parent_channel),
                                    owner_online: reachable
                                        && bot_online
                                            .get(c.owner_bot.as_str())
                                            .copied()
                                            .unwrap_or(true),
                                    main_busy: false,
                                    idle_clones: Vec::new(),
                                });
                        entry.idle_clones.push(CockpitIdleClone {
                            clone_id: c.clone_id.clone(),
                            thread_id: c.thread_id,
                        });
                    }
                    map.into_values()
                        .filter(|g| !g.main_busy || !g.idle_clones.is_empty())
                        .map(|mut g| {
                            g.idle_clones.sort_by_key(|c| c.thread_id);
                            g
                        })
                        .collect()
                })
                .unwrap_or_default();
            let display_label = daemon.node_display_label_with_remote(
                &cfg_node.node_id,
                topo.and_then(|t| t.snapshot.display_name.as_deref()),
            );
            let cleared_before = remote_cleared_before(&cfg_node.node_id);
            let remote_running_groups: Vec<CockpitRunningGroup> = topo
                .map(|t| {
                    let bot_online: BTreeMap<&str, bool> = t
                        .snapshot
                        .bots
                        .iter()
                        .map(|b| (b.actor_key.as_str(), b.online))
                        .collect();
                    let bot_display: BTreeMap<&str, &str> = t
                        .snapshot
                        .bots
                        .iter()
                        .map(|b| (b.actor_key.as_str(), b.display_name.as_str()))
                        .collect();
                    let mut map: BTreeMap<String, CockpitRunningGroup> = BTreeMap::new();
                    for r in t.snapshot.routes.iter().filter(|r| r.in_flight) {
                        let friendly_model = format_friendly_remote_model_label(
                            r.badge_label.as_deref(),
                            &r.model_label,
                        );
                        let combined_note = combine_stage_and_model_note(
                            r.stage_note.as_deref(),
                            friendly_model.as_deref(),
                        );
                        let entry =
                            map.entry(r.bot_actor.clone())
                                .or_insert_with(|| CockpitRunningGroup {
                                    owner_bot: r.bot_actor.clone(),
                                    owner_display: bot_display
                                        .get(r.bot_actor.as_str())
                                        .copied()
                                        .unwrap_or(&r.display_name)
                                        .to_owned(),
                                    main_channel_id: Some(r.channel_id),
                                    owner_online: reachable
                                        && bot_online
                                            .get(r.bot_actor.as_str())
                                            .copied()
                                            .unwrap_or(true),
                                    main_running: false,
                                    main_started_epoch: None,
                                    main_note: None,
                                    active_clones: Vec::new(),
                                });
                        entry.main_running = true;
                        merge_earlier_epoch(&mut entry.main_started_epoch, r.started_epoch);
                        merge_note(&mut entry.main_note, combined_note);
                        if entry.main_channel_id.is_none() {
                            entry.main_channel_id = Some(r.channel_id);
                        }
                    }
                    for c in t.snapshot.clones.iter().filter(|c| c.in_flight) {
                        let friendly_model =
                            format_friendly_remote_model_label(c.badge_label.as_deref(), "");
                        let combined_note = combine_stage_and_model_note(
                            c.stage_note.as_deref(),
                            friendly_model.as_deref(),
                        );
                        let entry =
                            map.entry(c.owner_bot.clone())
                                .or_insert_with(|| CockpitRunningGroup {
                                    owner_bot: c.owner_bot.clone(),
                                    owner_display: bot_display
                                        .get(c.owner_bot.as_str())
                                        .copied()
                                        .unwrap_or(&c.owner_bot)
                                        .to_owned(),
                                    main_channel_id: Some(c.parent_channel),
                                    owner_online: reachable
                                        && bot_online
                                            .get(c.owner_bot.as_str())
                                            .copied()
                                            .unwrap_or(true),
                                    main_running: false,
                                    main_started_epoch: None,
                                    main_note: None,
                                    active_clones: Vec::new(),
                                });
                        if entry.main_channel_id.is_none() {
                            entry.main_channel_id = Some(c.parent_channel);
                        }
                        entry.active_clones.push(CockpitRunningClone {
                            clone_id: c.clone_id.clone(),
                            thread_id: c.thread_id,
                            runtime_tag: c.engine.clone(),
                            is_desktop_proxy: c.is_desktop_proxy,
                            started_epoch: c.started_epoch,
                            note: combined_note,
                        });
                    }
                    let mut out: Vec<CockpitRunningGroup> = map
                        .into_values()
                        .map(|mut g| {
                            g.active_clones.sort_by_key(|c| {
                                (
                                    c.started_epoch.is_none(),
                                    c.started_epoch.unwrap_or(i64::MAX),
                                    c.thread_id,
                                )
                            });
                            g
                        })
                        .collect();
                    out.sort_by(|a, b| a.owner_bot.cmp(&b.owner_bot));
                    out
                })
                .unwrap_or_default();
            let remote_pending_asks: Vec<CockpitAttentionAsk> = topo
                .filter(|_| reachable)
                .map(|t| {
                    t.snapshot
                        .pending_asks
                        .iter()
                        .map(|a| CockpitAttentionAsk {
                            ask: PendingAskSummary {
                                channel_id: a.channel_id,
                                message_id: a.message_id,
                                actor: a.actor.clone(),
                                title: a.title.clone(),
                                danger: a.danger,
                                expires_epoch: a.expires_epoch,
                            },
                            owner_display: a.owner_display.clone(),
                            is_clone: a.is_clone,
                            node_label: Some(display_label.clone()),
                        })
                        .collect()
                })
                .unwrap_or_default();
            let remote_recent_completions: Vec<CockpitRecentItem> = topo
                .filter(|_| reachable)
                .map(|t| {
                    t.snapshot
                        .recent_completions
                        .iter()
                        .filter(|r| r.ended_epoch > cleared_before)
                        .map(|r| CockpitRecentItem {
                            owner_bot: r.owner_bot.clone(),
                            owner_display: r.owner_display.clone(),
                            channel_id: r.channel_id,
                            message_id: r.message_id,
                            is_clone: r.is_clone,
                            ok: r.ok,
                            soft_stale: r.soft_stale,
                            ended_epoch: r.ended_epoch,
                            summary: r.summary.clone(),
                            node_label: Some(display_label.clone()),
                        })
                        .collect()
                })
                .unwrap_or_default();
            same_owner_nodes.push(CockpitSameOwnerNode {
                node_id: cfg_node.node_id.clone(),
                display_label,
                reachable,
                healthy,
                version,
                bots_online,
                bots_total,
                active_routes,
                active_clones,
                running_groups: remote_running_groups,
                pending_ask_count,
                pending_asks: remote_pending_asks,
                recent_completions: remote_recent_completions,
                offline_waiters_count,
                degraded_lanes_count,
                idle_groups: remote_idle_groups,
                topology_conflict: conflict,
                error,
            });
        }
    }

    let (recent_completions, pruned_to_persist) = recent_completions_ring()
        .lock()
        .map(|mut ring| {
            let (items, mutated) = prune_and_collect_recent_items_from_ring(
                &mut ring,
                daemon,
                clones,
                now_epoch_secs(),
            );
            let persisted = mutated.then(|| ring.iter().cloned().collect::<Vec<_>>());
            (items, persisted)
        })
        .unwrap_or_default();
    if let Some(items) = pruned_to_persist {
        persist_global_recent(&items);
    }

    CockpitSnapshot {
        guild_id: daemon.config.guild.get(),
        local_node_label: daemon.local_node_display_label(daemon.default_locale),
        bots_online,
        bots_total,
        running_groups,
        pending_asks,
        offline_waiters,
        degraded_lanes,
        recent_completions,
        idle_groups,
        federation_enabled,
        federation_listener_bound,
        same_owner_nodes,
        remote_nodes,
    }
}

fn snowflake_epoch_secs(id: u64) -> Option<i64> {
    if id < (1u64 << 32) {
        return None;
    }
    let ms = (id >> 22).saturating_add(1_420_070_400_000);
    Some((ms / 1000) as i64)
}

fn clone_last_active_epoch(rec: &super::clone::CloneRecord) -> i64 {
    let mut best = rec.created_epoch.max(0);
    if let Some(ep) = snowflake_epoch_secs(rec.watermark) {
        best = best.max(ep);
    }
    if let Some(ref p) = rec.desktop_transcript_path
        && let Ok(meta) = fs::metadata(p)
        && let Ok(modified) = meta.modified()
        && let Ok(dur) = modified.duration_since(std::time::UNIX_EPOCH)
    {
        best = best.max(dur.as_secs() as i64);
    }
    best
}

/// Render an ephemeral (`flags: 64`) clickable directory of all currently idle
/// Clone Threads under `owner_bot`, ordered by most recent activity.
#[cfg(test)]
pub(crate) fn render_idle_clones_ephemeral(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    hub: Option<&DesktopHub>,
    trace_registry: Option<&ActiveTraceRegistry>,
    owner_bot: &str,
    locale: Locale,
) -> String {
    render_idle_clones_ephemeral_with_federation(
        daemon,
        clones,
        hub,
        trace_registry,
        None,
        owner_bot,
        locale,
    )
}

pub(crate) fn render_idle_clones_ephemeral_with_federation(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    hub: Option<&DesktopHub>,
    trace_registry: Option<&ActiveTraceRegistry>,
    federation: Option<&super::federation::FederationManager>,
    owner_bot: &str,
    locale: Locale,
) -> String {
    if let Some((node_id, remote_owner)) = owner_bot.split_once(':') {
        let Some(proj) = federation.and_then(|fed| {
            fed.topology
                .same_owner_snapshots()
                .into_iter()
                .find(|p| p.node_id == node_id)
        }) else {
            let lbl = daemon.node_display_label(node_id);
            return match locale {
                Locale::En => format!("{lbl} is not currently available."),
                Locale::ZhCn => format!("{lbl} 当前不可用或未同步拓扑。"),
            };
        };
        let node_lbl =
            daemon.node_display_label_with_remote(node_id, proj.snapshot.display_name.as_deref());
        let node_hdr = crate::daemon_config::format_bold_node_heading(&node_lbl);
        let display = proj
            .snapshot
            .bots
            .iter()
            .find(|b| b.actor_key == remote_owner)
            .map(|b| b.display_name.as_str())
            .unwrap_or(remote_owner);
        let mut idle: Vec<_> = proj
            .snapshot
            .clones
            .iter()
            .filter(|c| c.owner_bot == remote_owner && !c.in_flight)
            .collect();
        if idle.is_empty() {
            return match locale {
                Locale::En => {
                    format!("{node_hdr} › 🧬 **{display}** currently has no idle clones.")
                }
                Locale::ZhCn => {
                    format!("{node_hdr} › 🧬 **{display}** 当前没有空闲分身。")
                }
            };
        }
        idle.sort_by_key(|c| c.thread_id);
        let mut lines = Vec::with_capacity(idle.len() + 1);
        lines.push(match locale {
            Locale::En => format!(
                "{node_hdr} › 🧬 **{display}** · Idle Clones ({})",
                idle.len()
            ),
            Locale::ZhCn => format!(
                "{node_hdr} › 🧬 **{display}** · 空闲分身目录（{} 个）",
                idle.len()
            ),
        });
        for c in &idle {
            let rt_label = if c.is_desktop_proxy {
                locale.pick("desktop", "桌面")
            } else {
                c.engine.as_str()
            };
            let line = match sanitize_note(&c.name, 40) {
                Some(name) => format!("• <#{}> · {name} ({rt_label})", c.thread_id),
                None => format!("• <#{}> ({rt_label})", c.thread_id),
            };
            lines.push(line);
        }
        return join_lines_within_char_budget(&lines, MAX_EPHEMERAL_CLONES_CHARS, locale);
    }
    let mut busy_clone_ids: BTreeSet<String> = clones.in_flight_ids().into_iter().collect();
    if let Some(tr) = trace_registry {
        for entry in tr.list() {
            if entry.channel_id == 0 {
                continue;
            }
            if let Some(rec) = resolve_clone_for_entry(clones, entry.channel_id, &entry.actor_key) {
                busy_clone_ids.insert(rec.clone_id);
            }
        }
    }
    if let Some(h) = hub {
        for st in h.bot_statuses() {
            let Some(bot) = st["bot"].as_str() else {
                continue;
            };
            let is_busy = !st["in_flight"].is_null()
                || st["active_trace"].as_bool().unwrap_or(false)
                || st["run_state"].as_str() == Some("RUN_STATE_RUNNING");
            if !is_busy {
                continue;
            }
            for rec in clones.find_active_by_desktop_actor(bot) {
                busy_clone_ids.insert(rec.clone_id);
            }
        }
    }

    let mut idle: Vec<(i64, super::clone::CloneRecord)> = clones
        .list(Some(owner_bot), false)
        .into_iter()
        .filter(|rec| rec.status == CloneStatus::Active && !busy_clone_ids.contains(&rec.clone_id))
        .map(|rec| {
            let ep = clone_last_active_epoch(&rec);
            (ep, rec)
        })
        .collect();

    let owner_display = daemon.actor_display_name(owner_bot);
    if idle.is_empty() {
        return match locale {
            Locale::En => format!("🧬 **{owner_display}** currently has no idle clones."),
            Locale::ZhCn => format!("🧬 **{owner_display}** 当前没有空闲分身。"),
        };
    }

    idle.sort_by(|(a_ep, a_rec), (b_ep, b_rec)| {
        b_ep.cmp(a_ep)
            .then_with(|| a_rec.thread_id.cmp(&b_rec.thread_id))
    });

    let mut lines = Vec::with_capacity(idle.len() + 1);
    lines.push(match locale {
        Locale::En => format!("🧬 **{owner_display}** · Idle Clones ({})", idle.len()),
        Locale::ZhCn => format!("🧬 **{owner_display}** · 空闲分身目录（{} 个）", idle.len()),
    });
    for (ep, rec) in &idle {
        let rt_label = if rec.desktop_actor.is_some() {
            locale.pick("desktop", "桌面")
        } else {
            rec.engine.as_str()
        };
        let ts_part = if *ep > 0 {
            format!(" · <t:{ep}:R>")
        } else {
            String::new()
        };
        let line = match sanitize_note(&rec.name, 40) {
            Some(name) => format!("• <#{}> · {name} ({rt_label}){ts_part}", rec.thread_id),
            None => format!("• <#{}> ({rt_label}){ts_part}", rec.thread_id),
        };
        lines.push(line);
    }

    join_lines_within_char_budget(&lines, MAX_EPHEMERAL_CLONES_CHARS, locale)
}

fn format_fault_breadcrumb(item: &CockpitFaultItem, locale: Locale) -> String {
    let base = match item.channel_id {
        Some(ch) if item.is_clone => format!("**{}** › 🧬 <#{ch}>", item.owner_display),
        Some(ch) => format!("<#{ch}>"),
        None => format!("`{}`", item.key),
    };
    if item.api_retry {
        format!("{base}{}", locale.pick(" (API retry)", "（API重试中）"))
    } else {
        base
    }
}

fn format_running_clone_line(branch: &str, clone: &CockpitRunningClone, locale: Locale) -> String {
    let rt_label = if clone.is_desktop_proxy {
        locale.pick("desktop", "桌面代理")
    } else {
        clone.runtime_tag.as_str()
    };
    let mut line = format!("{branch} 🧬 <#{}>", clone.thread_id);
    match clone.note.as_deref() {
        Some(note) if !note.is_empty() => line.push_str(&format!(" · {note} ({rt_label})")),
        _ => line.push_str(&format!(" · {rt_label}")),
    }
    if let Some(ep) = clone.started_epoch {
        line.push_str(&format!(" · <t:{ep}:R>"));
    }
    line
}

fn format_friendly_remote_model_label(
    badge_label: Option<&str>,
    raw_model_label: &str,
) -> Option<String> {
    if let Some(b) = badge_label.and_then(|s| sanitize_note(s, 36)) {
        return Some(b);
    }
    let raw = raw_model_label.trim();
    if raw.is_empty() {
        return None;
    }
    if let Some(pretty) = super::model_badge::format_agy_badge_model(raw, None)
        && pretty != raw.to_ascii_lowercase()
    {
        return Some(pretty);
    }
    sanitize_note(raw, 36)
}

fn combine_stage_and_model_note(
    stage_note: Option<&str>,
    model_note: Option<&str>,
) -> Option<String> {
    let st = stage_note.and_then(|s| sanitize_note(s, MAX_NOTE_COLS));
    let md = model_note.and_then(|s| sanitize_note(s, 36));
    match (st, md) {
        (Some(s), Some(m)) => {
            if s.contains(&m) {
                Some(s)
            } else {
                sanitize_note(&format!("{s} · {m}"), MAX_NOTE_COLS)
            }
        }
        (Some(s), None) => Some(s),
        (None, Some(m)) => Some(m),
        (None, None) => None,
    }
}

fn resolved_local_node_label(snap: &CockpitSnapshot, locale: Locale) -> String {
    if snap.local_node_label.trim().is_empty() {
        locale.pick("🖥️ Local", "🖥️ 本机节点").to_owned()
    } else {
        snap.local_node_label.clone()
    }
}

fn resolved_same_owner_label(sn: &CockpitSameOwnerNode) -> String {
    if sn.display_label.trim().is_empty() {
        crate::daemon_config::format_node_display_label(None, &sn.node_id)
    } else {
        sn.display_label.clone()
    }
}

fn render_running_groups_lines(
    groups: &[CockpitRunningGroup],
    max_groups: usize,
    max_lines: usize,
    locale: Locale,
) -> Vec<String> {
    let mut run_lines = Vec::new();
    let mut used_lines = 0usize;
    let mut hidden_groups = 0usize;
    let mut hidden_units = 0usize;

    for (idx, group) in groups.iter().enumerate() {
        if idx >= max_groups || used_lines >= max_lines {
            hidden_groups = hidden_groups.saturating_add(1);
            hidden_units = hidden_units
                .saturating_add(usize::from(group.main_running))
                .saturating_add(group.active_clones.len());
            continue;
        }
        let head = match group.main_channel_id {
            Some(id) => format!("<#{id}>"),
            None => format!("**{}**", group.owner_display),
        };
        let status = if group.main_running {
            let mut detail_parts = Vec::new();
            if let Some(ref note) = group.main_note {
                detail_parts.push(note.clone());
            }
            if let Some(ep) = group.main_started_epoch {
                detail_parts.push(format!("<t:{ep}:R>"));
            }
            if detail_parts.is_empty() {
                locale.pick("🔄 Running", "🔄 运行中").to_owned()
            } else {
                match locale {
                    Locale::En => format!("🔄 Running ({})", detail_parts.join(" · ")),
                    Locale::ZhCn => format!("🔄 运行中（{}）", detail_parts.join(" · ")),
                }
            }
        } else {
            let n = group.active_clones.len();
            match (locale, group.owner_online) {
                (Locale::En, true) => format!("🟢 Standby ({n} clone(s) running)"),
                (Locale::En, false) => format!("⚫ Offline ({n} clone(s) running)"),
                (Locale::ZhCn, true) => format!("🟢 待命（名下 {n} 个分身运行中）"),
                (Locale::ZhCn, false) => format!("⚫ 离线（名下 {n} 个分身运行中）"),
            }
        };
        run_lines.push(format!("{head} · {status}"));
        used_lines = used_lines.saturating_add(1);

        let total_clones = group.active_clones.len();
        if total_clones == 0 {
            continue;
        }
        let remaining = max_lines.saturating_sub(used_lines);
        if remaining == 0 {
            hidden_units = hidden_units.saturating_add(total_clones);
            continue;
        }
        let cap = remaining.min(MAX_CLONES_PER_GROUP);
        if total_clones <= cap {
            for (ci, clone) in group.active_clones.iter().enumerate() {
                let branch = if ci + 1 == total_clones { "└" } else { "├" };
                run_lines.push(format_running_clone_line(branch, clone, locale));
                used_lines = used_lines.saturating_add(1);
            }
        } else if cap >= 2 {
            let show_n = cap - 1;
            let hidden = total_clones - show_n;
            for clone in group.active_clones.iter().take(show_n) {
                run_lines.push(format_running_clone_line("├", clone, locale));
                used_lines = used_lines.saturating_add(1);
            }
            run_lines.push(match locale {
                Locale::En => format!("└ …and {hidden} more active clone(s)"),
                Locale::ZhCn => format!("└ …另有 {hidden} 个活跃分身"),
            });
            used_lines = used_lines.saturating_add(1);
        } else {
            run_lines.push(match locale {
                Locale::En => format!("└ …and {total_clones} more active clone(s)"),
                Locale::ZhCn => format!("└ …另有 {total_clones} 个活跃分身"),
            });
            used_lines = used_lines.saturating_add(1);
        }
    }

    if hidden_groups > 0 {
        run_lines.push(match locale {
            Locale::En => {
                format!("…and {hidden_groups} more main channel(s) ({hidden_units} active item(s))")
            }
            Locale::ZhCn => {
                format!("…另有 {hidden_groups} 个主通道（{hidden_units} 项运行中）")
            }
        });
    } else if hidden_units > 0 {
        run_lines.push(match locale {
            Locale::En => format!("…and {hidden_units} more active clone(s)"),
            Locale::ZhCn => format!("…另有 {hidden_units} 个活跃分身"),
        });
    }

    run_lines
}

fn format_attention_ask_line(item: &CockpitAttentionAsk, guild_id: u64, locale: Locale) -> String {
    let ask = &item.ask;
    let icon = if ask.danger { "🚨" } else { "❓" };
    let title_label = {
        let cleaned = sanitize_markdown_link_label(&ask.title, MAX_TITLE_COLS);
        if cleaned.is_empty() {
            locale.pick("View prompt", "查看确认").to_owned()
        } else {
            cleaned
        }
    };
    let title_link = if let Some(mid) = ask.message_id {
        format!(
            "[{title_label}](https://discord.com/channels/{}/{}/{})",
            guild_id, ask.channel_id, mid
        )
    } else {
        title_label
    };
    let target = if item.is_clone {
        format!("**{}** › 🧬 <#{}>", item.owner_display, ask.channel_id)
    } else {
        format!("<#{}>", ask.channel_id)
    };
    let node_prefix = match item.node_label.as_deref() {
        Some(lbl) if !lbl.trim().is_empty() => format!("{lbl} · "),
        _ => String::new(),
    };
    match locale {
        Locale::En => {
            format!(
                "{icon} {node_prefix}{target} · {title_link} · expires <t:{}:R>",
                ask.expires_epoch
            )
        }
        Locale::ZhCn => {
            format!(
                "{icon} {node_prefix}{target} · {title_link} · <t:{}:R> 过期",
                ask.expires_epoch
            )
        }
    }
}

fn format_recent_completion_line(it: &CockpitRecentItem, guild_id: u64, locale: Locale) -> String {
    let icon = if it.ok {
        "✅"
    } else if it.soft_stale {
        "⚠️"
    } else {
        "❌"
    };
    let clean_summary = it
        .summary
        .as_deref()
        .map(|s| sanitize_markdown_link_label(s, MAX_RECENT_SUMMARY_CHARS))
        .filter(|s| !s.is_empty());
    let detail = if let Some(mid) = it.message_id {
        let url = format!(
            "https://discord.com/channels/{}/{}/{}",
            guild_id, it.channel_id, mid
        );
        match clean_summary {
            Some(summary) => {
                let jump = locale.pick("Jump", "直达");
                format!("{summary} · [{jump}]({url})")
            }
            None => {
                let fallback = if it.ok {
                    locale.pick("View reply", "查看回复")
                } else if it.soft_stale {
                    locale.pick("View status", "查看状态")
                } else {
                    locale.pick("View error", "查看异常")
                };
                format!("[{fallback}]({url})")
            }
        }
    } else {
        clean_summary.unwrap_or_else(|| {
            if it.ok {
                locale.pick("Done", "已完成").to_owned()
            } else if it.soft_stale {
                locale.pick("Timed out quietly", "观察超时").to_owned()
            } else {
                locale.pick("Failed", "执行异常").to_owned()
            }
        })
    };
    let target = if it.is_clone {
        format!("**{}** › 🧬 <#{}>", it.owner_display, it.channel_id)
    } else {
        format!("<#{}>", it.channel_id)
    };
    let node_prefix = match it.node_label.as_deref() {
        Some(lbl) if !lbl.trim().is_empty() => format!("{lbl} · "),
        _ => String::new(),
    };
    format!(
        "{icon} {node_prefix}{target} · {detail} · <t:{}:R>",
        it.ended_epoch
    )
}

/// Render the single-message Components V2 Live Cockpit card (strictly `<= 40`
/// components and `< 4000` characters).
pub(crate) fn render_cockpit_v2(
    snap: &CockpitSnapshot,
    locale: Locale,
    manual_refreshed_epoch: Option<i64>,
) -> Value {
    let local_label = resolved_local_node_label(snap, locale);
    let local_running_units: usize = snap
        .running_groups
        .iter()
        .map(|g| usize::from(g.main_running).saturating_add(g.active_clones.len()))
        .sum();
    let same_owner_running_units: usize = snap
        .same_owner_nodes
        .iter()
        .filter(|n| n.reachable)
        .map(|n| {
            if !n.running_groups.is_empty() {
                n.running_groups
                    .iter()
                    .map(|g| usize::from(g.main_running).saturating_add(g.active_clones.len()))
                    .sum::<usize>()
            } else {
                n.active_routes.len().saturating_add(n.active_clones.len())
            }
        })
        .sum();
    let total_running_units = local_running_units.saturating_add(same_owner_running_units);
    let total_bots_online = snap.bots_online.saturating_add(
        snap.same_owner_nodes
            .iter()
            .filter(|n| n.reachable)
            .map(|n| n.bots_online as usize)
            .sum::<usize>(),
    );
    let total_bots_total = snap.bots_total.saturating_add(
        snap.same_owner_nodes
            .iter()
            .map(|n| n.bots_total as usize)
            .sum::<usize>(),
    );

    let mut all_pending_asks: Vec<&CockpitAttentionAsk> = snap.pending_asks.iter().collect();
    for sn in snap.same_owner_nodes.iter().filter(|n| n.reachable) {
        all_pending_asks.extend(sn.pending_asks.iter());
    }
    all_pending_asks.sort_by(|a, b| {
        b.ask
            .danger
            .cmp(&a.ask.danger)
            .then_with(|| a.ask.expires_epoch.cmp(&b.ask.expires_epoch))
    });
    let legacy_same_owner_ask_total: usize = snap
        .same_owner_nodes
        .iter()
        .filter(|n| n.reachable && n.pending_asks.is_empty() && n.pending_ask_count > 0)
        .map(|n| n.pending_ask_count as usize)
        .sum();

    let mut all_unread: Vec<&CockpitRecentItem> = snap.recent_completions.iter().collect();
    for sn in snap.same_owner_nodes.iter().filter(|n| n.reachable) {
        all_unread.extend(sn.recent_completions.iter());
    }
    all_unread.sort_by_key(|a| std::cmp::Reverse(a.ended_epoch));

    let remote_ask_total: usize = snap
        .remote_nodes
        .iter()
        .filter(|n| n.reachable)
        .map(|n| n.pending_ask_count as usize)
        .sum::<usize>()
        .saturating_add(legacy_same_owner_ask_total);
    let any_same_owner_degraded = snap
        .same_owner_nodes
        .iter()
        .any(|n| !n.reachable || !n.healthy || n.topology_conflict.is_some());
    let any_remote_degraded = (snap.federation_enabled
        && (!snap.federation_listener_bound
            || snap.remote_nodes.iter().any(|n| !n.reachable || !n.healthy)))
        || any_same_owner_degraded;
    let total_pending_attention = all_pending_asks
        .len()
        .saturating_add(snap.degraded_lanes.len())
        .saturating_add(snap.offline_waiters.len())
        .saturating_add(remote_ask_total)
        .saturating_add(usize::from(any_remote_degraded));

    let has_danger_or_fault = all_pending_asks.iter().any(|a| a.ask.danger)
        || !snap.degraded_lanes.is_empty()
        || !snap.offline_waiters.is_empty()
        || any_remote_degraded;
    let has_normal_pending = all_pending_asks.iter().any(|a| !a.ask.danger) || remote_ask_total > 0;

    let accent = if has_danger_or_fault {
        COLOR_RED
    } else if has_normal_pending {
        COLOR_AMBER
    } else if total_running_units > 0 {
        COLOR_BLUE
    } else {
        COLOR_GREEN
    };

    let title = locale.pick("📡 Live Cockpit", "📡 实时运行中枢");
    let mut kpi_parts = vec![match locale {
        Locale::En => format!("🔄 Running **{total_running_units}**"),
        Locale::ZhCn => format!("🔄 运行 **{total_running_units}**"),
    }];
    if total_pending_attention > 0 {
        let dot = if has_danger_or_fault { "🔴" } else { "🟠" };
        kpi_parts.push(match locale {
            Locale::En => {
                if has_danger_or_fault {
                    format!("{dot} Attention **{total_pending_attention}**")
                } else {
                    format!("{dot} Pending **{total_pending_attention}**")
                }
            }
            Locale::ZhCn => {
                if has_danger_or_fault {
                    format!("{dot} 待处理 **{total_pending_attention}**")
                } else {
                    format!("{dot} 待确认 **{total_pending_attention}**")
                }
            }
        });
    }
    if !all_unread.is_empty() {
        let unread_n = all_unread.len();
        kpi_parts.push(match locale {
            Locale::En => format!("📬 Unread **{unread_n}**"),
            Locale::ZhCn => format!("📬 待看 **{unread_n}**"),
        });
    }
    kpi_parts.push(match locale {
        Locale::En => format!("🟢 Online **{total_bots_online}/{total_bots_total}**"),
        Locale::ZhCn => format!("🟢 在线 **{total_bots_online}/{total_bots_total}**"),
    });
    let kpi = kpi_parts.join(" · ");

    let mut body_lines = vec![kpi];

    // 1. Attention block (merged local + same_owner pending asks with jump URLs + faults).
    if total_pending_attention > 0 {
        body_lines.push(String::new());
        let att_hdr = if has_danger_or_fault {
            locale.pick("**🔴 Needs Attention**", "**🔴 待主人处理**")
        } else {
            locale.pick("**🟠 Pending Input**", "**🟠 待主人确认**")
        };
        body_lines.push(att_hdr.to_owned());
        for item in all_pending_asks.iter().take(6) {
            body_lines.push(format_attention_ask_line(item, snap.guild_id, locale));
        }
        if all_pending_asks.len() > 6 {
            let more = all_pending_asks.len() - 6;
            body_lines.push(match locale {
                Locale::En => format!("…and {more} more pending prompt(s)"),
                Locale::ZhCn => format!("…另有 {more} 项待确认"),
            });
        }
        if !snap.degraded_lanes.is_empty() {
            let lanes = snap
                .degraded_lanes
                .iter()
                .take(4)
                .map(|it| format_fault_breadcrumb(it, locale))
                .collect::<Vec<_>>()
                .join(", ");
            let extra_cnt = snap.degraded_lanes.len().saturating_sub(4);
            let suffix = if extra_cnt > 0 {
                match locale {
                    Locale::En => format!(" (+{extra_cnt})"),
                    Locale::ZhCn => format!("（+{extra_cnt}）"),
                }
            } else {
                String::new()
            };
            body_lines.push(match locale {
                Locale::En => format!("⚠️ Degraded lane(s): {lanes}{suffix}"),
                Locale::ZhCn => format!("⚠️ 连续异常车道：{lanes}{suffix}"),
            });
        }
        if !snap.offline_waiters.is_empty() {
            let waiters = snap
                .offline_waiters
                .iter()
                .take(4)
                .map(|it| format_fault_breadcrumb(it, locale))
                .collect::<Vec<_>>()
                .join(", ");
            let extra_cnt = snap.offline_waiters.len().saturating_sub(4);
            let suffix = if extra_cnt > 0 {
                match locale {
                    Locale::En => format!(" (+{extra_cnt})"),
                    Locale::ZhCn => format!("（+{extra_cnt}）"),
                }
            } else {
                String::new()
            };
            body_lines.push(match locale {
                Locale::En => format!("⚠️ Desktop listener offline: {waiters}{suffix}"),
                Locale::ZhCn => format!("⚠️ 桌面监听离线：{waiters}{suffix}"),
            });
        }
        for sn in snap
            .same_owner_nodes
            .iter()
            .filter(|n| n.reachable && n.pending_asks.is_empty() && n.pending_ask_count > 0)
            .take(4)
        {
            let lbl = resolved_same_owner_label(sn);
            body_lines.push(match locale {
                Locale::En => format!("{lbl} · {} pending approval(s)", sn.pending_ask_count),
                Locale::ZhCn => format!("{lbl} · 待处理审批 {} 项", sn.pending_ask_count),
            });
        }
        for rn in snap
            .remote_nodes
            .iter()
            .filter(|n| n.reachable && n.pending_ask_count > 0)
            .take(4)
        {
            body_lines.push(match locale {
                Locale::En => format!(
                    "🌐 `{}` · {} pending approval(s)",
                    rn.node_id, rn.pending_ask_count
                ),
                Locale::ZhCn => format!(
                    "🌐 `{}` · 待处理审批 {} 项",
                    rn.node_id, rn.pending_ask_count
                ),
            });
        }
        if any_remote_degraded {
            if !snap.federation_listener_bound {
                body_lines.push(
                    locale
                        .pick(
                            "🌐 Federation listener rebinding…",
                            "🌐 联邦监听端口重绑中…",
                        )
                        .to_owned(),
                );
            }
            for rn in snap
                .remote_nodes
                .iter()
                .filter(|n| !n.reachable || !n.healthy)
                .take(4)
            {
                let err = rn.error.as_deref().unwrap_or("degraded");
                body_lines.push(match locale {
                    Locale::En => format!("🌐 `{}` · unreachable/degraded (`{err}`)", rn.node_id),
                    Locale::ZhCn => format!("🌐 `{}` · 失联或降级（`{err}`）", rn.node_id),
                });
            }
            for sn in snap
                .same_owner_nodes
                .iter()
                .filter(|n| !n.reachable || !n.healthy || n.topology_conflict.is_some())
                .take(4)
            {
                let lbl = resolved_same_owner_label(sn);
                let detail = sn
                    .topology_conflict
                    .as_deref()
                    .or(sn.error.as_deref())
                    .unwrap_or("degraded");
                body_lines.push(match locale {
                    Locale::En => format!("{lbl} · degraded (`{detail}`)"),
                    Locale::ZhCn => format!("{lbl} · 异常/冲突（`{detail}`）"),
                });
            }
        }
    }

    // 2. Hierarchical Running block (owner_bot -> subordinate Clone Threads tree).
    //    When `same_owner_nodes` is empty, keep single-node rendering completely unchanged.
    body_lines.push(String::new());
    body_lines.push(
        locale
            .pick("**🔄 Running Now**", "**🔄 正在运行**")
            .to_owned(),
    );
    if !snap.same_owner_nodes.is_empty() {
        let local_hdr = crate::daemon_config::format_bold_node_heading(&local_label);
        let local_dot = if snap.bots_online >= snap.bots_total {
            "🟢"
        } else {
            "⚠️"
        };
        body_lines.push(match locale {
            Locale::En => format!(
                "{local_hdr} · {local_dot} {}/{} online",
                snap.bots_online, snap.bots_total
            ),
            Locale::ZhCn => format!(
                "{local_hdr} · {local_dot} {}/{} 在线",
                snap.bots_online, snap.bots_total
            ),
        });
    }
    let mut run_lines = render_running_groups_lines(
        &snap.running_groups,
        MAX_RUNNING_GROUPS,
        MAX_TOTAL_RUNNING_LINES,
        locale,
    );
    if run_lines.is_empty() {
        run_lines.push(
            locale
                .pick("All assistants idle.", "当前全部空闲。")
                .to_owned(),
        );
    }
    body_lines.extend(run_lines);

    for sn in &snap.same_owner_nodes {
        body_lines.push(String::new());
        let sn_label = resolved_same_owner_label(sn);
        let sn_hdr = crate::daemon_config::format_bold_node_heading(&sn_label);
        if !sn.reachable {
            let err = sn.error.as_deref().unwrap_or("offline");
            body_lines.push(match locale {
                Locale::En => format!("{sn_hdr} · 🔴 offline (`{err}`)"),
                Locale::ZhCn => format!("{sn_hdr} · 🔴 离线（`{err}`）"),
            });
            continue;
        }
        let dot = if sn.healthy && sn.topology_conflict.is_none() {
            "🟢"
        } else {
            "⚠️"
        };
        let mut hdr = match locale {
            Locale::En => format!(
                "{sn_hdr} · {dot} {}/{} online",
                sn.bots_online, sn.bots_total
            ),
            Locale::ZhCn => format!("{sn_hdr} · {dot} {}/{} 在线", sn.bots_online, sn.bots_total),
        };
        let ask_n = if !sn.pending_asks.is_empty() {
            sn.pending_asks.len() as u64
        } else {
            sn.pending_ask_count
        };
        if ask_n > 0 {
            hdr.push_str(&match locale {
                Locale::En => format!(" · {ask_n} pending"),
                Locale::ZhCn => format!(" · {ask_n} 待确认"),
            });
        }
        body_lines.push(hdr);
        if !sn.running_groups.is_empty() {
            body_lines.extend(render_running_groups_lines(
                &sn.running_groups,
                MAX_RUNNING_GROUPS,
                8,
                locale,
            ));
        } else if sn.active_routes.is_empty() && sn.active_clones.is_empty() {
            body_lines.push(locale.pick("└ 🟢 All idle", "└ 🟢 当前全部空闲").to_owned());
        } else {
            for r in sn.active_routes.iter().take(4) {
                let model_pretty = format_friendly_remote_model_label(None, &r.model_label)
                    .unwrap_or_else(|| r.model_label.clone());
                body_lines.push(format!("├ <#{}> · {model_pretty}", r.channel_id));
            }
            for c in sn.active_clones.iter().take(4) {
                body_lines.push(format!("└ 🧬 <#{}> · `{}`", c.thread_id, c.engine));
            }
        }
    }

    let body = join_lines_within_char_budget(&body_lines, MAX_BODY_CHARS, locale);

    // 3. Collapsed bottom drawers: each drawer lives in its own `type: 24` block with a
    //    stable component `id` so clearing Unread Completions never shifts Idle's expand state.
    const COCKPIT_DRAWER_ID_RECENT: u32 = 1001;
    const COCKPIT_DRAWER_ID_IDLE: u32 = 1002;
    const COCKPIT_DRAWER_ID_FEDERATION: u32 = 1003;
    let mut extra: Vec<Value> = Vec::new();
    if !all_unread.is_empty() {
        let recent_lines: Vec<String> = all_unread
            .iter()
            .take(MAX_RECENT_COMPLETIONS)
            .map(|it| format_recent_completion_line(it, snap.guild_id, locale))
            .collect();
        let recent_text = join_lines_within_char_budget(&recent_lines, MAX_RECENT_CHARS, locale);
        let recent_label = match locale {
            Locale::En => format!("📬 Unread Completions ({})", all_unread.len()),
            Locale::ZhCn => format!("📬 待查看完成（{}）", all_unread.len()),
        };
        if let Some(block) = components_v2::collapsible_with_id(
            COCKPIT_DRAWER_ID_RECENT,
            vec![CollapsibleItem {
                label: recent_label,
                description: Some(
                    locale
                        .pick(
                            "Tap Jump to open · reply or react ✅ to clear",
                            "点「直达」跳转 · 回复或点 ✅ 消项",
                        )
                        .to_owned(),
                ),
                expanded: false,
                components: vec![components_v2::text_display(recent_text)],
            }],
        ) {
            extra.push(block);
        }
    }
    let format_idle_group_line = |g: &CockpitIdleGroup, allow_inline_clones: bool| -> String {
        let dot = if g.main_busy {
            "🔄"
        } else if g.owner_online {
            "🟢"
        } else {
            "⚫"
        };
        let head = match g.main_channel_id {
            Some(id) => format!("<#{id}>"),
            None => format!("**{}**", g.owner_display),
        };
        let m = g.idle_clones.len();
        let state_text = if m == 0 {
            if g.main_busy {
                locale.pick("running", "运行中").to_owned()
            } else if g.owner_online {
                locale.pick("idle", "空闲").to_owned()
            } else {
                locale.pick("offline", "离线").to_owned()
            }
        } else if allow_inline_clones && m <= INLINE_IDLE_CLONES_PER_OWNER_MAX {
            let sep = locale.pick(", ", "、");
            let links = g
                .idle_clones
                .iter()
                .map(|c| format!("<#{}>", c.thread_id))
                .collect::<Vec<_>>()
                .join(sep);
            match (locale, g.main_busy) {
                (Locale::En, false) => format!("idle · {m} clones: {links}"),
                (Locale::En, true) => format!("running · {m} idle: {links}"),
                (Locale::ZhCn, false) => format!("空闲 · {m} 分身：{links}"),
                (Locale::ZhCn, true) => format!("运行中 · {m} 空闲：{links}"),
            }
        } else {
            match (locale, g.main_busy) {
                (Locale::En, false) => format!("idle · {m} clones"),
                (Locale::En, true) => format!("running · {m} idle"),
                (Locale::ZhCn, false) => format!("空闲 · {m} 分身"),
                (Locale::ZhCn, true) => format!("运行中 · {m} 空闲"),
            }
        };
        format!("{dot} {head} · {state_text}")
    };

    let has_remote_idle_nodes = snap
        .same_owner_nodes
        .iter()
        .any(|n| !n.idle_groups.is_empty());
    let is_multinode_idle = !snap.same_owner_nodes.is_empty() && has_remote_idle_nodes;
    let idle_mains = snap.idle_groups.iter().filter(|g| !g.main_busy).count()
        + snap
            .same_owner_nodes
            .iter()
            .flat_map(|n| n.idle_groups.iter())
            .filter(|g| !g.main_busy)
            .count();
    let total_idle_clones: usize = snap
        .idle_groups
        .iter()
        .map(|g| g.idle_clones.len())
        .sum::<usize>()
        + snap
            .same_owner_nodes
            .iter()
            .flat_map(|n| n.idle_groups.iter())
            .map(|g| g.idle_clones.len())
            .sum::<usize>();
    let allow_inline_clones = total_idle_clones <= INLINE_IDLE_CLONES_TOTAL_MAX;

    let mut idle_lines: Vec<String> = Vec::new();
    if !is_multinode_idle {
        idle_lines.extend(
            snap.idle_groups
                .iter()
                .take(MAX_IDLE_OWNER_ROWS)
                .map(|g| format_idle_group_line(g, allow_inline_clones)),
        );
        if snap.idle_groups.len() > MAX_IDLE_OWNER_ROWS {
            let more = snap.idle_groups.len() - MAX_IDLE_OWNER_ROWS;
            idle_lines.push(match locale {
                Locale::En => format!("…and {more} more owner(s)"),
                Locale::ZhCn => format!("…另有 {more} 个主通道"),
            });
        }
    } else {
        let mut shown_rows = 0usize;
        let mut hidden_rows = 0usize;
        if !snap.idle_groups.is_empty() {
            idle_lines.push(crate::daemon_config::format_bold_node_heading(&local_label));
            for g in &snap.idle_groups {
                if shown_rows >= MAX_IDLE_OWNER_ROWS {
                    hidden_rows = hidden_rows.saturating_add(1);
                } else {
                    idle_lines.push(format_idle_group_line(g, allow_inline_clones));
                    shown_rows = shown_rows.saturating_add(1);
                }
            }
        }
        for sn in &snap.same_owner_nodes {
            if sn.idle_groups.is_empty() {
                continue;
            }
            if shown_rows >= MAX_IDLE_OWNER_ROWS {
                hidden_rows = hidden_rows.saturating_add(sn.idle_groups.len());
                continue;
            }
            if !idle_lines.is_empty() {
                idle_lines.push(String::new());
            }
            let sn_label = resolved_same_owner_label(sn);
            idle_lines.push(crate::daemon_config::format_bold_node_heading(&sn_label));
            for g in &sn.idle_groups {
                if shown_rows >= MAX_IDLE_OWNER_ROWS {
                    hidden_rows = hidden_rows.saturating_add(1);
                } else {
                    idle_lines.push(format_idle_group_line(g, allow_inline_clones));
                    shown_rows = shown_rows.saturating_add(1);
                }
            }
        }
        if hidden_rows > 0 {
            idle_lines.push(match locale {
                Locale::En => format!("…and {hidden_rows} more owner(s)"),
                Locale::ZhCn => format!("…另有 {hidden_rows} 个主通道"),
            });
        }
    }
    let body_slack = MAX_BODY_CHARS.saturating_sub(body.chars().count());
    let idle_char_budget = (MAX_IDLE_CHARS + body_slack / 2).min(1100);
    let idle_text = if idle_lines.is_empty() {
        locale.pick("None idle.", "无空闲会话。").to_owned()
    } else {
        join_lines_within_char_budget(&idle_lines, idle_char_budget, locale)
    };

    let is_multinode_select = !snap.same_owner_nodes.is_empty();
    let mut idle_select_options: Vec<Value> = snap
        .idle_groups
        .iter()
        .filter(|g| {
            !g.idle_clones.is_empty() && !g.owner_bot.is_empty() && g.owner_bot.len() <= 100
        })
        .take(MAX_SELECT_OPTIONS)
        .map(|g| {
            let count = g.idle_clones.len();
            let raw_desc = match locale {
                Locale::En => {
                    let noun = if count == 1 {
                        "idle clone"
                    } else {
                        "idle clones"
                    };
                    if is_multinode_select {
                        format!("{local_label} · {count} {noun}")
                    } else {
                        format!("{count} {noun}")
                    }
                }
                Locale::ZhCn => {
                    if is_multinode_select {
                        format!("{local_label} · {count} 个空闲分身")
                    } else {
                        format!("{count} 个空闲分身")
                    }
                }
            };
            json!({
                "label": clip_chars_with_ellipsis(&g.owner_display, 100),
                "value": g.owner_bot,
                "description": clip_chars_with_ellipsis(&raw_desc, 100),
            })
        })
        .collect();
    if idle_select_options.len() < MAX_SELECT_OPTIONS {
        for sn in &snap.same_owner_nodes {
            for g in &sn.idle_groups {
                if idle_select_options.len() >= MAX_SELECT_OPTIONS {
                    break;
                }
                let val = format!("{}:{}", sn.node_id, g.owner_bot);
                if g.idle_clones.is_empty() || g.owner_bot.is_empty() || val.len() > 100 {
                    continue;
                }
                let count = g.idle_clones.len();
                let sn_label = resolved_same_owner_label(sn);
                let raw_desc = match locale {
                    Locale::En => {
                        let noun = if count == 1 {
                            "idle clone"
                        } else {
                            "idle clones"
                        };
                        format!("{sn_label} · {count} {noun}")
                    }
                    Locale::ZhCn => {
                        format!("{sn_label} · {count} 个空闲分身")
                    }
                };
                idle_select_options.push(json!({
                    "label": clip_chars_with_ellipsis(&g.owner_display, 100),
                    "value": val,
                    "description": clip_chars_with_ellipsis(&raw_desc, 100),
                }));
            }
        }
    }
    let mut idle_components = vec![components_v2::text_display(idle_text)];
    if !idle_select_options.is_empty() {
        idle_components.push(json!({
            "type": 1,
            "components": [{
                "type": 3,
                "custom_id": "bb:cockpit_browse_clones",
                "placeholder": locale.pick("🔍 Browse idle clones…", "🔍 查看某位助理的空闲分身目录…"),
                "min_values": 1,
                "max_values": 1,
                "options": idle_select_options,
            }]
        }));
    }

    let idle_label = match locale {
        Locale::En => format!("🟢 Idle ({idle_mains} main · {total_idle_clones} clones)"),
        Locale::ZhCn => {
            format!("🟢 空闲总览（{idle_mains} 主 · {total_idle_clones} 分身）")
        }
    };
    let idle_desc = if is_multinode_idle {
        locale.pick("Grouped by node & main channel", "按节点与主频道聚合")
    } else {
        locale.pick("Grouped by main channel", "按主频道聚合")
    };
    if let Some(block) = components_v2::collapsible_with_id(
        COCKPIT_DRAWER_ID_IDLE,
        vec![CollapsibleItem {
            label: idle_label,
            description: Some(idle_desc.to_owned()),
            expanded: false,
            components: idle_components,
        }],
    ) {
        extra.push(block);
    }

    if snap.federation_enabled
        && (snap.same_owner_nodes.is_empty()
            || !snap.remote_nodes.is_empty()
            || !snap.federation_listener_bound)
    {
        let fed_lines: Vec<String> = if snap.remote_nodes.is_empty() {
            vec![
                locale
                    .pick("⏳ Pending first health check.", "⏳ 待首次健康检查。")
                    .to_owned(),
            ]
        } else {
            snap.remote_nodes
                .iter()
                .map(|rn| {
                    if !rn.reachable {
                        let err = rn.error.as_deref().map(str::trim).unwrap_or("");
                        return if err.is_empty() {
                            match locale {
                                Locale::En => format!("🔴 `{}` · unreachable", rn.node_id),
                                Locale::ZhCn => format!("🔴 `{}` · 失联", rn.node_id),
                            }
                        } else {
                            match locale {
                                Locale::En => {
                                    format!("🔴 `{}` · unreachable (`{err}`)", rn.node_id)
                                }
                                Locale::ZhCn => format!("🔴 `{}` · 失联（`{err}`）", rn.node_id),
                            }
                        };
                    }
                    let listener_issues = rn
                        .offline_waiters_count
                        .saturating_add(rn.api_retry_waiters_count);
                    let dot = if !rn.healthy {
                        "🔴"
                    } else if listener_issues > 0 || rn.degraded_lanes_count > 0 {
                        "⚠️"
                    } else {
                        "🟢"
                    };
                    let mut line1_parts = vec![format!("{dot} `{}`", rn.node_id)];
                    let ver = rn.version.trim().trim_start_matches('v');
                    if !ver.is_empty() && ver != "-" {
                        line1_parts.push(format!("v{ver}"));
                    }
                    line1_parts.push(match locale {
                        Locale::En => format!("{}/{} online", rn.bots_online, rn.bots_total),
                        Locale::ZhCn => format!("{}/{} 在线", rn.bots_online, rn.bots_total),
                    });
                    if !rn.healthy {
                        line1_parts.push(locale.pick("unhealthy", "不健康").to_owned());
                    }
                    if listener_issues > 0 {
                        line1_parts.push(match locale {
                            Locale::En => format!("⚠️ {listener_issues} listener issue(s)"),
                            Locale::ZhCn => format!("⚠️ 监听异常 {listener_issues}"),
                        });
                    }
                    let mut load_parts = vec![if rn.active_routes > 0 || rn.active_clones > 0 {
                        match locale {
                            Locale::En => format!(
                                "Running: {} main · {} clone(s)",
                                rn.active_routes, rn.active_clones
                            ),
                            Locale::ZhCn => {
                                format!(
                                    "运行中：主 {} · 分身 {}",
                                    rn.active_routes, rn.active_clones
                                )
                            }
                        }
                    } else if rn.active_count > 0 {
                        match locale {
                            Locale::En => format!("Running: {}", rn.active_count),
                            Locale::ZhCn => format!("运行中：{}", rn.active_count),
                        }
                    } else {
                        locale.pick("Idle", "当前空闲").to_owned()
                    }];
                    if rn.pending_ask_count > 0 {
                        load_parts.push(match locale {
                            Locale::En => format!("{} pending", rn.pending_ask_count),
                            Locale::ZhCn => format!("待处理 {}", rn.pending_ask_count),
                        });
                    }
                    if rn.degraded_lanes_count > 0 {
                        load_parts.push(match locale {
                            Locale::En => {
                                format!("{} degraded lane(s)", rn.degraded_lanes_count)
                            }
                            Locale::ZhCn => format!("异常车道 {}", rn.degraded_lanes_count),
                        });
                    }
                    format!("{}\n└ {}", line1_parts.join(" · "), load_parts.join(" · "))
                })
                .collect()
        };
        let fed_text = join_lines_within_char_budget(&fed_lines, MAX_FED_CHARS, locale);
        let fed_label = match locale {
            Locale::En => format!("🌐 Federation ({})", snap.remote_nodes.len()),
            Locale::ZhCn => format!("🌐 跨机联邦（{}）", snap.remote_nodes.len()),
        };
        let bad_nodes = snap
            .remote_nodes
            .iter()
            .filter(|n| !n.reachable || !n.healthy)
            .count();
        let ok_nodes = snap.remote_nodes.len().saturating_sub(bad_nodes);
        let fed_desc = if snap.remote_nodes.is_empty() {
            locale.pick("Connecting…", "连接中…").to_owned()
        } else if bad_nodes > 0 {
            match locale {
                Locale::En => format!("{bad_nodes} unhealthy"),
                Locale::ZhCn => format!("{bad_nodes} 台异常"),
            }
        } else {
            match locale {
                Locale::En => format!("{ok_nodes} online"),
                Locale::ZhCn => format!("{ok_nodes} 台在线"),
            }
        };
        if let Some(block) = components_v2::collapsible_with_id(
            COCKPIT_DRAWER_ID_FEDERATION,
            vec![CollapsibleItem {
                label: fed_label,
                description: Some(fed_desc),
                expanded: false,
                components: vec![components_v2::text_display(fed_text)],
            }],
        ) {
            extra.push(block);
        }
    }

    let footer_owned = manual_refreshed_epoch.map(|ep| match locale {
        Locale::En => format!("Updated <t:{ep}:R>"),
        Locale::ZhCn => format!("上次变动 <t:{ep}:R>"),
    });
    let footer_ref = footer_owned.as_deref();

    let mut rows = Vec::new();
    if !all_unread.is_empty() {
        rows.push(json!({
            "type": 1,
            "components": [{
                "type": 2,
                "style": 2,
                "label": locale.pick("✓ Mark all read", "✓ 全部已读"),
                "custom_id": "bb:cockpit_clear_recent"
            }]
        }));
    }
    if !snap.same_owner_nodes.is_empty() {
        let mut node_btns = vec![json!({
            "type": 2,
            "style": 2,
            "label": clip_chars_with_ellipsis(&local_label, 80),
            "custom_id": "bb:cockpit_node:local"
        })];
        for sn in snap.same_owner_nodes.iter().take(4) {
            if !crate::daemon_config::is_valid_federation_node_id(&sn.node_id) {
                continue;
            }
            let sn_label = resolved_same_owner_label(sn);
            node_btns.push(json!({
                "type": 2,
                "style": if sn.reachable && sn.healthy && sn.topology_conflict.is_none() {
                    2
                } else {
                    4
                },
                "label": clip_chars_with_ellipsis(&sn_label, 80),
                "custom_id": format!("bb:cockpit_node:{}", sn.node_id)
            }));
        }
        rows.push(json!({
            "type": 1,
            "components": node_btns
        }));
    }

    enforce_component_budget(components_v2::card_container_v2(
        accent, None, title, &body, None, extra, footer_ref, &rows,
    ))
}

/// Render an ephemeral Components V2 drill-down card for a single node
/// (`"local"` or a `same_owner` `node_id`), showing full asks, running tree,
/// unread completions, and idle overview within Discord's 4000-char / 40-component cap.
pub(crate) fn render_cockpit_node_detail_v2(
    snap: &CockpitSnapshot,
    target: &str,
    locale: Locale,
) -> Value {
    let footer = locale.pick(
        "0-Token node view · Only visible to you",
        "0-Token 节点详情 · 仅自己可见",
    );
    if target == "local" {
        let local_label = resolved_local_node_label(snap, locale);
        let running_units: usize = snap
            .running_groups
            .iter()
            .map(|g| usize::from(g.main_running).saturating_add(g.active_clones.len()))
            .sum();
        let accent = if snap.pending_asks.iter().any(|a| a.ask.danger)
            || !snap.degraded_lanes.is_empty()
            || !snap.offline_waiters.is_empty()
        {
            COLOR_RED
        } else if !snap.pending_asks.is_empty() {
            COLOR_AMBER
        } else if running_units > 0 {
            COLOR_BLUE
        } else {
            COLOR_GREEN
        };
        let mut lines = vec![match locale {
            Locale::En => format!(
                "🟢 Online **{}/{}** · 🔄 Running **{running_units}** · 📬 Unread **{}**",
                snap.bots_online,
                snap.bots_total,
                snap.recent_completions.len()
            ),
            Locale::ZhCn => format!(
                "🟢 在线 **{}/{}** · 🔄 运行 **{running_units}** · 📬 待看 **{}**",
                snap.bots_online,
                snap.bots_total,
                snap.recent_completions.len()
            ),
        }];
        if !snap.pending_asks.is_empty() {
            lines.push(String::new());
            lines.push(
                locale
                    .pick("**🟠 Pending Prompts**", "**🟠 待处理审批**")
                    .to_owned(),
            );
            for item in &snap.pending_asks {
                lines.push(format_attention_ask_line(item, snap.guild_id, locale));
            }
        }
        lines.push(String::new());
        lines.push(locale.pick("**🔄 Running**", "**🔄 运行中**").to_owned());
        let rl = render_running_groups_lines(&snap.running_groups, 20, 40, locale);
        if rl.is_empty() {
            lines.push(
                locale
                    .pick("All assistants idle.", "当前全部空闲。")
                    .to_owned(),
            );
        } else {
            lines.extend(rl);
        }
        if !snap.recent_completions.is_empty() {
            lines.push(String::new());
            lines.push(
                locale
                    .pick("**📬 Unread Completions**", "**📬 待查看完成**")
                    .to_owned(),
            );
            for it in snap.recent_completions.iter().take(MAX_RECENT_COMPLETIONS) {
                lines.push(format_recent_completion_line(it, snap.guild_id, locale));
            }
        }
        if !snap.idle_groups.is_empty() {
            lines.push(String::new());
            lines.push(
                locale
                    .pick("**🟢 Idle Overview**", "**🟢 空闲总览**")
                    .to_owned(),
            );
            for g in snap.idle_groups.iter().take(20) {
                let head = g
                    .main_channel_id
                    .map(|id| format!("<#{id}>"))
                    .unwrap_or_else(|| format!("**{}**", g.owner_display));
                if g.idle_clones.is_empty() {
                    lines.push(format!("🟢 {head}"));
                } else {
                    let links: Vec<String> = g
                        .idle_clones
                        .iter()
                        .take(8)
                        .map(|c| format!("<#{}>", c.thread_id))
                        .collect();
                    let extra = g.idle_clones.len().saturating_sub(links.len());
                    let suffix = if extra > 0 {
                        format!(" (+{extra})")
                    } else {
                        String::new()
                    };
                    lines.push(format!(
                        "🟢 {head} · {} {}{suffix}",
                        g.idle_clones.len(),
                        links.join("、")
                    ));
                }
            }
        }
        let body = join_lines_within_char_budget(&lines, 3400, locale);
        return enforce_component_budget(components_v2::card_container_v2(
            accent,
            None,
            &local_label,
            &body,
            None,
            Vec::new(),
            Some(footer),
            &[],
        ));
    }

    let Some(sn) = snap.same_owner_nodes.iter().find(|n| n.node_id == target) else {
        return components_v2::status_notice_card(
            COLOR_AMBER,
            locale.pick("Node Not Found", "未找到节点"),
            &format!("`{target}`"),
            footer,
        );
    };
    let sn_label = resolved_same_owner_label(sn);
    if !sn.reachable {
        let err = sn.error.as_deref().unwrap_or("offline");
        return components_v2::status_notice_card(
            COLOR_RED,
            &sn_label,
            &match locale {
                Locale::En => format!("🔴 Offline / unreachable (`{err}`)"),
                Locale::ZhCn => format!("🔴 离线或不可达（`{err}`）"),
            },
            footer,
        );
    }
    let running_units = if !sn.running_groups.is_empty() {
        sn.running_groups
            .iter()
            .map(|g| usize::from(g.main_running).saturating_add(g.active_clones.len()))
            .sum()
    } else {
        sn.active_routes
            .len()
            .saturating_add(sn.active_clones.len())
    };
    let accent = if !sn.healthy
        || sn.topology_conflict.is_some()
        || sn.pending_asks.iter().any(|a| a.ask.danger)
    {
        COLOR_RED
    } else if !sn.pending_asks.is_empty() || sn.pending_ask_count > 0 {
        COLOR_AMBER
    } else if running_units > 0 {
        COLOR_BLUE
    } else {
        COLOR_GREEN
    };
    let ver_part = if sn.version.trim().is_empty() {
        String::new()
    } else {
        format!(" · v{}", sn.version.trim().trim_start_matches('v'))
    };
    let mut lines = vec![match locale {
        Locale::En => format!(
            "🟢 Online **{}/{}** · 🔄 Running **{running_units}** · 📬 Unread **{}**{ver_part}",
            sn.bots_online,
            sn.bots_total,
            sn.recent_completions.len()
        ),
        Locale::ZhCn => format!(
            "🟢 在线 **{}/{}** · 🔄 运行 **{running_units}** · 📬 待看 **{}**{ver_part}",
            sn.bots_online,
            sn.bots_total,
            sn.recent_completions.len()
        ),
    }];
    if let Some(ref conflict) = sn.topology_conflict {
        lines.push(match locale {
            Locale::En => format!("⚠️ Topology conflict: `{conflict}`"),
            Locale::ZhCn => format!("⚠️ 拓扑冲突：`{conflict}`"),
        });
    }
    if !sn.pending_asks.is_empty() {
        lines.push(String::new());
        lines.push(
            locale
                .pick("**🟠 Pending Prompts**", "**🟠 待处理审批**")
                .to_owned(),
        );
        for item in &sn.pending_asks {
            let mut local_style = item.clone();
            local_style.node_label = None;
            lines.push(format_attention_ask_line(
                &local_style,
                snap.guild_id,
                locale,
            ));
        }
    } else if sn.pending_ask_count > 0 {
        lines.push(String::new());
        lines.push(match locale {
            Locale::En => format!("🟠 {} pending approval(s)", sn.pending_ask_count),
            Locale::ZhCn => format!("🟠 待处理审批 {} 项", sn.pending_ask_count),
        });
    }
    lines.push(String::new());
    lines.push(locale.pick("**🔄 Running**", "**🔄 运行中**").to_owned());
    if !sn.running_groups.is_empty() {
        lines.extend(render_running_groups_lines(
            &sn.running_groups,
            20,
            40,
            locale,
        ));
    } else if sn.active_routes.is_empty() && sn.active_clones.is_empty() {
        lines.push(
            locale
                .pick("All assistants idle.", "当前全部空闲。")
                .to_owned(),
        );
    } else {
        for r in &sn.active_routes {
            let model_pretty = format_friendly_remote_model_label(None, &r.model_label)
                .unwrap_or_else(|| r.model_label.clone());
            lines.push(format!("├ <#{}> · {model_pretty}", r.channel_id));
        }
        for c in &sn.active_clones {
            lines.push(format!("└ 🧬 <#{}> · `{}`", c.thread_id, c.engine));
        }
    }
    if !sn.recent_completions.is_empty() {
        lines.push(String::new());
        lines.push(
            locale
                .pick("**📬 Unread Completions**", "**📬 待查看完成**")
                .to_owned(),
        );
        for it in sn.recent_completions.iter().take(MAX_RECENT_COMPLETIONS) {
            let mut local_style = it.clone();
            local_style.node_label = None;
            lines.push(format_recent_completion_line(
                &local_style,
                snap.guild_id,
                locale,
            ));
        }
    }
    if !sn.idle_groups.is_empty() {
        lines.push(String::new());
        lines.push(
            locale
                .pick("**🟢 Idle Overview**", "**🟢 空闲总览**")
                .to_owned(),
        );
        for g in sn.idle_groups.iter().take(20) {
            let head = g
                .main_channel_id
                .map(|id| format!("<#{id}>"))
                .unwrap_or_else(|| format!("**{}**", g.owner_display));
            if g.idle_clones.is_empty() {
                lines.push(format!("🟢 {head}"));
            } else {
                let links: Vec<String> = g
                    .idle_clones
                    .iter()
                    .take(8)
                    .map(|c| format!("<#{}>", c.thread_id))
                    .collect();
                let extra = g.idle_clones.len().saturating_sub(links.len());
                let suffix = if extra > 0 {
                    format!(" (+{extra})")
                } else {
                    String::new()
                };
                lines.push(format!(
                    "🟢 {head} · {} {}{suffix}",
                    g.idle_clones.len(),
                    links.join("、")
                ));
            }
        }
    }
    let body = join_lines_within_char_budget(&lines, 3400, locale);
    enforce_component_budget(components_v2::card_container_v2(
        accent,
        None,
        &sn_label,
        &body,
        None,
        Vec::new(),
        Some(footer),
        &[],
    ))
}

#[derive(Clone, Default)]
pub(crate) struct CockpitSyncState {
    pub(crate) last_content: Option<Value>,
    pub(crate) last_change_epoch: Option<i64>,
    pub(crate) inline_gen: u64,
}

/// Perform one fail-closed sync cycle (scope check -> content-hash dedupe
/// BEFORE attaching footer timestamp -> `PATCH` or recreate on `404` ->
/// persist `cockpit.json`).
pub(crate) fn sync_cockpit_once(
    daemon: &ValidatedDaemon,
    cfg: &CockpitConfig,
    api: &DiscordPreview,
    store: &CockpitStateStore,
    sync: &mut CockpitSyncState,
    snap: &CockpitSnapshot,
    force_refresh: bool,
) -> &'static str {
    if !check_cockpit_scope(daemon, api, cfg) {
        let _ = super::emit(json!({"cockpit_scope_denied": cfg.channel.get()}));
        return "scope_denied";
    }
    let content_fingerprint = render_cockpit_v2(snap, daemon.default_locale, None);
    if !force_refresh && sync.last_content.as_ref() == Some(&content_fingerprint) {
        return "unchanged";
    }
    let change_ep = now_epoch_secs();
    let rendered = render_cockpit_v2(snap, daemon.default_locale, Some(change_ep));
    if let Some(msg_id) = store.message_id() {
        match api.patch_v2_message_checked(cfg.channel, msg_id, &rendered) {
            PatchV2Outcome::Ok => {
                sync.last_content = Some(content_fingerprint);
                sync.last_change_epoch = Some(change_ep);
                let _ = store.set_message_and_change_epoch(None, change_ep);
                return "patched";
            }
            PatchV2Outcome::NotFound => {
                // Deleted externally — fall through to post a fresh silent card.
            }
            PatchV2Outcome::Failed => {
                let _ = super::emit(json!({"cockpit_patch_failed": msg_id.get()}));
                return "patch_failed";
            }
        }
    }
    if let Some(new_id) = api.trace_post_standalone_v2_unanchored(cfg.channel, &rendered) {
        let _ = store.set_message_and_change_epoch(Some(new_id.get()), change_ep);
        sync.last_content = Some(content_fingerprint);
        sync.last_change_epoch = Some(change_ep);
        let _ = super::emit(json!({
            "cockpit_posted": new_id.get(),
            "channel": cfg.channel.get(),
        }));
        "posted"
    } else {
        let _ = super::emit(json!({"cockpit_post_failed": cfg.channel.get()}));
        "post_failed"
    }
}

pub(crate) struct CockpitController {
    daemon: Arc<ValidatedDaemon>,
    cfg: CockpitConfig,
    hub: Option<Arc<DesktopHub>>,
    telemetry: Arc<DaemonTelemetry>,
    clones: Arc<CloneRegistry>,
    ask_store: Arc<AskStore>,
    trace_registry: Arc<ActiveTraceRegistry>,
    federation: Option<Arc<FederationManager>>,
    store: Arc<CockpitStateStore>,
    sync: Arc<Mutex<CockpitSyncState>>,
}

impl CockpitController {
    /// Request an immediate manual refresh (including remote federation health probe).
    pub(crate) fn request_force_refresh(&self) {
        let (lock, cvar) = signal_pair();
        if let Ok(mut st) = lock.lock() {
            st.force_gen = st.force_gen.saturating_add(1);
            st.dirty_gen = st.dirty_gen.saturating_add(1);
            cvar.notify_all();
        }
    }

    /// Request an immediate sync without probing remote federation.
    pub(crate) fn request_immediate_sync(&self) {
        let (lock, cvar) = signal_pair();
        if let Ok(mut st) = lock.lock() {
            st.dirty_gen = st.dirty_gen.saturating_add(1);
            cvar.notify_all();
        }
    }

    /// Return a fresh cockpit snapshot with zero remote network probes.
    pub(crate) fn snapshot_no_probe(&self) -> CockpitSnapshot {
        collect_cockpit_snapshot(
            &self.daemon,
            self.hub.as_deref(),
            &self.telemetry,
            &self.clones,
            &self.ask_store,
            &self.trace_registry,
            self.federation.as_deref(),
            self.cfg.include_federation,
            Instant::now(),
        )
    }

    /// Clear unread completions in memory and render a fresh Components V2
    /// cockpit payload with zero network probes so `bb:cockpit_clear_recent`
    /// can reply instantaneously via Discord `type: 7` (`UPDATE_MESSAGE`).
    /// Idempotent even when already empty (dismisses stale buttons).
    pub(crate) fn clear_recent_and_render_v2(&self) -> Option<Value> {
        let change_ep = now_epoch_secs();
        if let Ok(mut ring) = recent_completions_ring().lock() {
            let _ = clear_recent_in(&mut ring);
        }
        if let Some(ref fed) = self.federation {
            let node_ids: Vec<String> = fed
                .same_owner_nodes()
                .into_iter()
                .map(|n| n.node_id.clone())
                .collect();
            if !node_ids.is_empty() {
                record_remote_recent_cleared(&node_ids, change_ep);
                let fed_bg = Arc::clone(fed);
                let _ = thread::Builder::new()
                    .name("bb-cockpit-clr".to_owned())
                    .spawn(move || {
                        let _ = super::federation::control::fanout_same_owner_readonly(
                            &fed_bg,
                            super::federation::control::PATH_CONTROL_COCKPIT_CLEAR_RECENT,
                            &json!({}),
                            Duration::from_secs(3),
                        );
                    });
            }
        }
        let snap = self.snapshot_no_probe();
        let content_fingerprint = render_cockpit_v2(&snap, self.daemon.default_locale, None);
        let rendered = render_cockpit_v2(&snap, self.daemon.default_locale, Some(change_ep));
        if let Ok(mut g) = self.sync.lock() {
            g.last_content = Some(content_fingerprint);
            g.last_change_epoch = Some(change_ep);
            g.inline_gen = g.inline_gen.saturating_add(1);
        }
        let _ = self.store.set_recent_and_change_epoch(&[], change_ep);
        Some(rendered)
    }

    /// Drop the cached sync fingerprint and wake the background loop after an
    /// inline `UPDATE_MESSAGE` response fails so the next sync re-patches.
    pub(crate) fn invalidate_sync_cache_and_request_sync(&self) {
        if let Ok(mut g) = self.sync.lock() {
            g.last_content = None;
            g.inline_gen = g.inline_gen.saturating_add(1);
        }
        self.request_immediate_sync();
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_cockpit(
    daemon: Arc<ValidatedDaemon>,
    hub: Option<Arc<DesktopHub>>,
    telemetry: Arc<DaemonTelemetry>,
    clones: Arc<CloneRegistry>,
    ask_store: Arc<AskStore>,
    trace_registry: Arc<ActiveTraceRegistry>,
    federation: Option<Arc<FederationManager>>,
    clients: &BTreeMap<String, Arc<DiscordPreview>>,
    stopping: Arc<AtomicBool>,
) -> Option<(Arc<CockpitController>, JoinHandle<()>)> {
    let cfg = daemon.config.cockpit.clone()?;
    if !cfg.enabled {
        return None;
    }
    let api = clients.get(cfg.bot.trim()).cloned()?;
    let store = match CockpitStateStore::open(&daemon.config.state_dir, cfg.channel.get()) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            let _ = super::emit(json!({"cockpit_init_failed": e}));
            return None;
        }
    };
    // Seed unread-completions ring from disk, pruning expired, archived, or disabled entries.
    let now_ep = now_epoch_secs();
    let cutoff = now_ep.saturating_sub(RECENT_COMPLETION_TTL_SECS);
    let loaded_recent = store.recent_completions();
    let mut seeded_ring: VecDeque<RecentCompletionRecord> = loaded_recent
        .iter()
        .filter(|r| r.ended_epoch > cutoff && r.channel_id != 0)
        .take(MAX_RECENT_COMPLETIONS)
        .cloned()
        .collect();
    let (_, pruned_mutated) =
        prune_and_collect_recent_items_from_ring(&mut seeded_ring, &daemon, &clones, now_ep);
    let pruned_recent: Vec<RecentCompletionRecord> = seeded_ring.into_iter().collect();
    if let Ok(mut ring) = recent_completions_ring().lock() {
        ring.clear();
        for item in &pruned_recent {
            ring.push_back(item.clone());
        }
    }
    if pruned_mutated || pruned_recent.len() != loaded_recent.len() {
        let _ = store.set_recent_completions(&pruned_recent);
    }
    bind_global_store(Arc::clone(&store));
    bind_global_clones(Arc::clone(&clones));

    let _ = signal_pair();
    let saved_change = store.last_change_epoch();
    let sync_shared = Arc::new(Mutex::new(CockpitSyncState {
        last_content: None,
        last_change_epoch: (saved_change > 0).then_some(saved_change),
        inline_gen: 0,
    }));
    let controller = Arc::new(CockpitController {
        daemon: Arc::clone(&daemon),
        cfg: cfg.clone(),
        hub: hub.clone(),
        telemetry: Arc::clone(&telemetry),
        clones: Arc::clone(&clones),
        ask_store: Arc::clone(&ask_store),
        trace_registry: Arc::clone(&trace_registry),
        federation: federation.clone(),
        store: Arc::clone(&store),
        sync: Arc::clone(&sync_shared),
    });
    let debounce = Duration::from_secs(cfg.debounce_secs);
    let interval = Duration::from_secs(cfg.refresh_interval_secs);

    let handle = thread::Builder::new()
        .name("live-cockpit".to_owned())
        .spawn(move || {
            let mut seen_dirty = 0u64;
            let mut seen_force = 0u64;
            // Initial render/sync on boot.
            let initial_snap = collect_cockpit_snapshot(
                &daemon,
                hub.as_deref(),
                &telemetry,
                &clones,
                &ask_store,
                &trace_registry,
                federation.as_deref(),
                cfg.include_federation,
                Instant::now(),
            );
            let (mut local_sync, start_gen) = sync_shared
                .lock()
                .map(|g| (g.clone(), g.inline_gen))
                .unwrap_or_else(|_| (CockpitSyncState::default(), 0));
            let _ = sync_cockpit_once(
                &daemon,
                &cfg,
                &api,
                &store,
                &mut local_sync,
                &initial_snap,
                false,
            );
            if let Ok(mut g) = sync_shared.lock()
                && g.inline_gen == start_gen
            {
                *g = local_sync;
            }

            while !stopping.load(Ordering::Acquire) {
                let (lock, cvar) = signal_pair();
                let mut is_force = false;
                let mut is_dirty = false;
                if let Ok(guard) = lock.lock() {
                    let (g, _) = cvar
                        .wait_timeout_while(guard, interval, |st| {
                            !stopping.load(Ordering::Acquire)
                                && st.dirty_gen == seen_dirty
                                && st.force_gen == seen_force
                        })
                        .unwrap_or_else(|e| e.into_inner());
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    is_force = g.force_gen != seen_force;
                    is_dirty = g.dirty_gen != seen_dirty;
                    seen_force = g.force_gen;
                    seen_dirty = g.dirty_gen;
                }
                if is_dirty && !is_force {
                    super::sleep_interruptible(debounce);
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    if let Ok(g) = signal_pair().0.lock() {
                        is_force = g.force_gen != seen_force;
                        seen_force = g.force_gen;
                        seen_dirty = g.dirty_gen;
                    }
                }
                if is_force
                    && cfg.include_federation
                    && let Some(ref fed) = federation
                {
                    let _ = fed.probe_all_nodes_health();
                }
                let snap = collect_cockpit_snapshot(
                    &daemon,
                    hub.as_deref(),
                    &telemetry,
                    &clones,
                    &ask_store,
                    &trace_registry,
                    federation.as_deref(),
                    cfg.include_federation,
                    Instant::now(),
                );
                let (mut local_sync, start_gen) = sync_shared
                    .lock()
                    .map(|g| (g.clone(), g.inline_gen))
                    .unwrap_or_else(|_| (CockpitSyncState::default(), 0));
                let _ = sync_cockpit_once(
                    &daemon,
                    &cfg,
                    &api,
                    &store,
                    &mut local_sync,
                    &snap,
                    is_force,
                );
                if let Ok(mut g) = sync_shared.lock()
                    && g.inline_gen == start_gen
                {
                    *g = local_sync;
                }
            }
        })
        .ok()?;
    Some((controller, handle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{daemon_config::DaemonConfig, preview::PreviewHttp};
    use std::io::Read;
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-cockpit-{tag}-{}-{}",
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

    fn base_config(dir: &Path, cockpit_json: Value) -> Value {
        json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "cockpit": cockpit_json,
            "bots": [
                {"actor_key": "ops", "bot": 40, "display_name": "Ops", "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [
                {
                    "lane_key": "ops-solo",
                    "channel": 100,
                    "bot_actor": "ops",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-ops"),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "workspace_root": dir
                    }
                },
                {
                    "lane_key": "ops-shared",
                    "channel": 200,
                    "bot_actor": "ops",
                    "trust_domain": "family_restricted",
                    "surface": {
                        "kind": "shared_locked",
                        "allowed_senders": [1],
                        "require_mention": true
                    },
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-ops-s"),
                        "conversation": "22222222-2222-3333-4444-555555555555",
                        "workspace_root": dir
                    }
                }
            ]
        })
    }

    #[test]
    fn cockpit_config_enforces_dedicated_private_solo_channel() {
        let dir = temp_dir("cfg");
        // Dedicated private channel passes.
        let ok_doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
        let ok_res = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&ok_doc).unwrap()).unwrap(),
        );
        assert!(ok_res.is_ok());

        // Restricted/shared channel rejected fail-closed.
        let bad_shared = base_config(&dir, json!({"bot": "ops", "channel": 200}));
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_shared).unwrap()).unwrap()
            )
            .unwrap_err(),
            "cockpit_channel_forbidden"
        );

        // Existing private chat route channel rejected to keep cockpit dedicated.
        let bad_conflict = base_config(&dir, json!({"bot": "ops", "channel": 100}));
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_conflict).unwrap()).unwrap()
            )
            .unwrap_err(),
            "cockpit_channel_conflict"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    fn test_total_v2_text_chars(components: &Value) -> usize {
        match components {
            Value::Array(arr) => arr.iter().map(test_total_v2_text_chars).sum(),
            Value::Object(map) => {
                let self_len = if map.get("type").and_then(Value::as_u64) == Some(10) {
                    map.get("content")
                        .and_then(Value::as_str)
                        .map_or(0, |s| s.chars().count())
                } else {
                    0
                } + map
                    .get("label")
                    .and_then(Value::as_str)
                    .map_or(0, |s| s.chars().count())
                    + map
                        .get("description")
                        .and_then(Value::as_str)
                        .map_or(0, |s| s.chars().count())
                    + map
                        .get("placeholder")
                        .and_then(Value::as_str)
                        .map_or(0, |s| s.chars().count());
                let child_len: usize = ["components", "items", "groups", "options"]
                    .iter()
                    .filter_map(|k| map.get(*k))
                    .map(test_total_v2_text_chars)
                    .sum();
                self_len + child_len
            }
            _ => 0,
        }
    }

    #[test]
    fn render_cockpit_covers_idle_active_alert_federation_and_budget() {
        let mut snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 4,
            bots_total: 4,
            ..CockpitSnapshot::default()
        };
        let idle = render_cockpit_v2(&snap, Locale::ZhCn, None);
        assert_eq!(idle[0]["accent_color"], COLOR_GREEN);
        assert!(components_v2::count_v2_components(&idle) <= components_v2::MAX_V2_COMPONENTS);
        assert!(test_total_v2_text_chars(&idle) < 4000);
        let idle_s = idle.to_string();
        // Idle & caught up: 0 buttons, no jargon, hides `待处理 0`.
        assert!(!idle_s.contains("bb:cockpit_refresh"));
        assert!(!idle_s.contains("bb:cockpit_clear_recent"));
        assert!(!idle_s.contains("0-Token"));
        assert!(!idle_s.contains("原地刷新"));
        assert!(!idle_s.contains("待处理 **0**"));

        snap.running_groups.push(CockpitRunningGroup {
            owner_bot: "lead".to_owned(),
            owner_display: "Lead".to_owned(),
            main_channel_id: Some(100),
            owner_online: true,
            main_running: true,
            main_started_epoch: Some(1_700_000_000),
            main_note: Some("Sync docs".to_owned()),
            active_clones: Vec::new(),
        });
        snap.federation_enabled = true;
        snap.federation_listener_bound = true;
        snap.remote_nodes.push(CockpitRemoteNode {
            node_id: "node-b".to_owned(),
            reachable: true,
            healthy: true,
            version: "0.10.7".to_owned(),
            bots_online: 2,
            bots_total: 2,
            desktop_online: 2,
            desktop_total: 2,
            active_routes: 1,
            active_clones: 2,
            active_count: 3,
            pending_ask_count: 0,
            offline_waiters_count: 0,
            api_retry_waiters_count: 0,
            degraded_lanes_count: 0,
            error: None,
        });
        snap.idle_groups.push(CockpitIdleGroup {
            owner_bot: "ops".to_owned(),
            owner_display: "Ops".to_owned(),
            main_channel_id: Some(101),
            owner_online: true,
            main_busy: false,
            idle_clones: (0..30u64)
                .map(|i| CockpitIdleClone {
                    clone_id: format!("c-{i}"),
                    thread_id: 500 + i,
                })
                .collect(),
        });
        let active = render_cockpit_v2(&snap, Locale::En, None);
        assert_eq!(active[0]["accent_color"], COLOR_BLUE);
        let active_s = active.to_string();
        assert!(active_s.contains("Running **1**"));
        assert!(!active_s.contains("Running **4**"));
        assert!(active_s.contains("<#100>"));
        assert!(active_s.contains("<t:1700000000:R>"));
        assert!(active_s.contains("node-b"));
        assert!(active_s.contains("v0.10.7"));
        assert!(active_s.contains("Running: 1 main · 2 clone(s)"));
        assert!(active_s.contains("idle · 30 clones"));
        assert!(active_s.contains("bb:cockpit_browse_clones"));
        assert!(!active_s.contains("tap to expand"));
        assert!(!active_s.contains("pending 0"));
        assert!(!active_s.contains("Sanitized"));
        assert!(!active_s.contains("<#500>"));
        assert!(components_v2::count_v2_components(&active) <= components_v2::MAX_V2_COMPONENTS);
        assert!(test_total_v2_text_chars(&active) < 4000);

        snap.pending_asks.push(CockpitAttentionAsk {
            ask: PendingAskSummary {
                channel_id: 100,
                message_id: Some(777),
                actor: "ops".to_owned(),
                title: "Approve [v0.10.3] deploy".to_owned(),
                danger: true,
                expires_epoch: 1_700_000_900,
            },
            owner_display: "Ops".to_owned(),
            is_clone: false,
            node_label: None,
        });
        let alert = render_cockpit_v2(&snap, Locale::En, Some(1_700_000_100));
        let alert_s = alert.to_string();
        assert_eq!(alert[0]["accent_color"], COLOR_RED);
        assert!(!alert_s.contains("[<#"));
        assert!(!alert_s.contains("**Ops** <#100>"));
        assert!(
            alert_s.contains(
                "<#100> · [Approve v0.10.3 deploy](https://discord.com/channels/3/100/777)"
            )
        );
        assert!(alert_s.contains("Updated <t:1700000100:R>"));
    }

    #[test]
    fn render_cockpit_hierarchy_main_idle_sub_busy_and_main_busy_sub_busy() {
        let snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 2,
            bots_total: 2,
            running_groups: vec![
                CockpitRunningGroup {
                    owner_bot: "chief".to_owned(),
                    owner_display: "Chief".to_owned(),
                    main_channel_id: Some(100),
                    owner_online: true,
                    main_running: false,
                    main_started_epoch: None,
                    main_note: None,
                    active_clones: vec![
                        CockpitRunningClone {
                            clone_id: "hl-1".to_owned(),
                            thread_id: 501,
                            runtime_tag: "codex".to_owned(),
                            is_desktop_proxy: false,
                            started_epoch: Some(1_700_000_010),
                            note: Some("Run audit".to_owned()),
                        },
                        CockpitRunningClone {
                            clone_id: "dpx-1".to_owned(),
                            thread_id: 502,
                            runtime_tag: "desktop".to_owned(),
                            is_desktop_proxy: true,
                            started_epoch: Some(1_700_000_020),
                            note: None,
                        },
                    ],
                },
                CockpitRunningGroup {
                    owner_bot: "ops".to_owned(),
                    owner_display: "Ops".to_owned(),
                    main_channel_id: Some(200),
                    owner_online: true,
                    main_running: true,
                    main_started_epoch: Some(1_700_000_005),
                    main_note: Some("Check alerts".to_owned()),
                    active_clones: vec![CockpitRunningClone {
                        clone_id: "hl-2".to_owned(),
                        thread_id: 601,
                        runtime_tag: "agy".to_owned(),
                        is_desktop_proxy: false,
                        started_epoch: None,
                        note: Some("Draft patch".to_owned()),
                    }],
                },
            ],
            idle_groups: vec![CockpitIdleGroup {
                owner_bot: "chief".to_owned(),
                owner_display: "Chief".to_owned(),
                main_channel_id: Some(100),
                owner_online: true,
                main_busy: false,
                idle_clones: vec![
                    CockpitIdleClone {
                        clone_id: "idle-1".to_owned(),
                        thread_id: 701,
                    },
                    CockpitIdleClone {
                        clone_id: "idle-2".to_owned(),
                        thread_id: 702,
                    },
                ],
            }],
            ..CockpitSnapshot::default()
        };

        let zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
        let zh_s = zh.to_string();
        assert!(zh_s.contains("运行 **4**"));
        assert!(!zh_s.contains("**Chief** <#100>"));
        assert!(zh_s.contains("<#100> · 🟢 待命（名下 2 个分身运行中）"));
        assert!(zh_s.contains("├ 🧬 <#501> · Run audit (codex) · <t:1700000010:R>"));
        assert!(zh_s.contains("└ 🧬 <#502> · 桌面代理 · <t:1700000020:R>"));
        assert!(!zh_s.contains("**Ops** <#200>"));
        assert!(zh_s.contains("<#200> · 🔄 运行中（Check alerts · <t:1700000005:R>）"));
        assert!(zh_s.contains("└ 🧬 <#601> · Draft patch (agy)"));
        assert!(!zh_s.contains("点击展开"));
        // Small idle clone count fits compactly inline.
        assert!(zh_s.contains("空闲 · 2 分身：<#701>、<#702>"));
        assert!(components_v2::count_v2_components(&zh) <= components_v2::MAX_V2_COMPONENTS);
        assert!(test_total_v2_text_chars(&zh) < 4000);
    }

    #[test]
    fn render_cockpit_attention_breadcrumbs_for_clone_asks_and_faults() {
        let snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 1,
            bots_total: 2,
            pending_asks: vec![CockpitAttentionAsk {
                ask: PendingAskSummary {
                    channel_id: 501,
                    message_id: Some(888),
                    actor: "hl-1".to_owned(),
                    title: "Confirm migration".to_owned(),
                    danger: true,
                    expires_epoch: 1_700_000_999,
                },
                owner_display: "Chief".to_owned(),
                is_clone: true,
                node_label: None,
            }],
            offline_waiters: vec![CockpitFaultItem {
                key: "proxy-1".to_owned(),
                owner_display: "Chief".to_owned(),
                channel_id: Some(502),
                is_clone: true,
                api_retry: true,
            }],
            degraded_lanes: vec![CockpitFaultItem {
                key: "ops-solo".to_owned(),
                owner_display: "Ops".to_owned(),
                channel_id: Some(200),
                is_clone: false,
                api_retry: false,
            }],
            ..CockpitSnapshot::default()
        };
        let zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
        let s = zh.to_string();
        assert!(!s.contains("[<#"));
        assert!(s.contains(
            "**Chief** › 🧬 <#501> · [Confirm migration](https://discord.com/channels/3/501/888)"
        ));
        assert!(s.contains("**Chief** › 🧬 <#502>（API重试中）"));
        assert!(!s.contains("**Ops** <#200>"));
        assert!(s.contains("连续异常车道：<#200>"));
        assert_eq!(zh[0]["accent_color"], COLOR_RED);
    }

    #[test]
    fn render_cockpit_large_clone_aggregation_and_4000_char_guard() {
        let running_groups: Vec<CockpitRunningGroup> = (0..10usize)
            .map(|gi| CockpitRunningGroup {
                owner_bot: format!("owner-{gi}"),
                owner_display: format!("Owner{gi}"),
                main_channel_id: Some(100 + gi as u64),
                owner_online: true,
                main_running: gi % 2 == 0,
                main_started_epoch: Some(1_700_000_000 + gi as i64),
                main_note: Some("Processing batch workflow task details".to_owned()),
                active_clones: (0..15u64)
                    .map(|ci| CockpitRunningClone {
                        clone_id: format!("c-{gi}-{ci}"),
                        thread_id: 1000 + (gi as u64) * 100 + ci,
                        runtime_tag: "codex".to_owned(),
                        is_desktop_proxy: ci % 3 == 0,
                        started_epoch: Some(1_700_000_100 + ci as i64),
                        note: Some("Long running analysis step".to_owned()),
                    })
                    .collect(),
            })
            .collect();
        let idle_groups: Vec<CockpitIdleGroup> = (0..10usize)
            .map(|gi| CockpitIdleGroup {
                owner_bot: format!("owner-{gi}"),
                owner_display: format!("Owner{gi}"),
                main_channel_id: Some(100 + gi as u64),
                owner_online: true,
                main_busy: gi % 2 == 0,
                idle_clones: (0..30u64)
                    .map(|ci| CockpitIdleClone {
                        clone_id: format!("i-{gi}-{ci}"),
                        thread_id: 5000 + (gi as u64) * 100 + ci,
                    })
                    .collect(),
            })
            .collect();
        let pending_asks: Vec<CockpitAttentionAsk> = (0..8usize)
            .map(|ai| CockpitAttentionAsk {
                ask: PendingAskSummary {
                    channel_id: 1000 + ai as u64,
                    message_id: Some(9000 + ai as u64),
                    actor: format!("c-0-{ai}"),
                    title: "High impact production approval request".to_owned(),
                    danger: true,
                    expires_epoch: 1_700_001_000 + ai as i64,
                },
                owner_display: "Owner0".to_owned(),
                is_clone: true,
                node_label: None,
            })
            .collect();
        let remote_nodes: Vec<CockpitRemoteNode> = (0..4usize)
            .map(|ni| CockpitRemoteNode {
                node_id: format!("remote-node-{ni}"),
                reachable: true,
                healthy: ni != 3,
                version: "0.10.7".to_owned(),
                bots_online: 4,
                bots_total: 4,
                desktop_online: 4,
                desktop_total: 4,
                active_routes: 2,
                active_clones: 5,
                active_count: 7,
                pending_ask_count: 1,
                offline_waiters_count: 0,
                api_retry_waiters_count: 0,
                degraded_lanes_count: 0,
                error: (ni == 3).then(|| "timeout".to_owned()),
            })
            .collect();
        let recent_completions: Vec<CockpitRecentItem> = (0..12usize)
            .map(|ri| CockpitRecentItem {
                owner_bot: format!("owner-{ri}"),
                owner_display: format!("Owner{ri}"),
                channel_id: 2000 + ri as u64,
                message_id: Some(8000 + ri as u64),
                is_clone: true,
                ok: ri % 4 != 0,
                soft_stale: false,
                ended_epoch: 1_700_000_400 + ri as i64,
                summary: Some("Completed automated check step".to_owned()),
                node_label: None,
            })
            .collect();
        let snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 10,
            bots_total: 10,
            running_groups,
            pending_asks,
            recent_completions,
            idle_groups,
            federation_enabled: true,
            federation_listener_bound: true,
            remote_nodes,
            ..CockpitSnapshot::default()
        };

        for locale in [Locale::ZhCn, Locale::En] {
            let v = render_cockpit_v2(&snap, locale, Some(1_700_000_500));
            let s = v.to_string();
            assert!(
                components_v2::count_v2_components(&v) <= components_v2::MAX_V2_COMPONENTS,
                "components exceeded for {locale:?}"
            );
            assert!(
                test_total_v2_text_chars(&v) < 4000,
                "chars exceeded ({}) for {locale:?}",
                test_total_v2_text_chars(&v)
            );
            assert!(
                s.contains("└ …") || s.contains("more folded") || s.contains("项已折叠"),
                "missing tree truncation or line fold for {locale:?}"
            );
            assert!(!s.contains("[<#"), "broken nested link for {locale:?}");
            assert!(
                !s.contains("点击展开") && !s.contains("tap to expand"),
                "unexpected expand hint for {locale:?}"
            );
            assert!(
                s.contains("bb:cockpit_browse_clones"),
                "missing idle clone select for {locale:?}"
            );
            // Idle clones are aggregated, never flat-listed.
            assert!(!s.contains("<#5000>"), "idle clone leaked for {locale:?}");
        }
    }

    #[test]
    fn render_cockpit_four_state_accent_colors() {
        let mut snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 2,
            bots_total: 2,
            ..CockpitSnapshot::default()
        };
        // 1. Idle & healthy -> GREEN.
        assert_eq!(
            render_cockpit_v2(&snap, Locale::ZhCn, None)[0]["accent_color"],
            COLOR_GREEN
        );
        // 2. Running without attention -> BLUE.
        snap.running_groups.push(CockpitRunningGroup {
            owner_bot: "ops".to_owned(),
            owner_display: "Ops".to_owned(),
            main_channel_id: Some(100),
            owner_online: true,
            main_running: true,
            main_started_epoch: Some(1_700_000_000),
            main_note: None,
            active_clones: Vec::new(),
        });
        assert_eq!(
            render_cockpit_v2(&snap, Locale::ZhCn, None)[0]["accent_color"],
            COLOR_BLUE
        );
        // 3. Normal non-danger pending ask -> AMBER (and Pending Input header).
        snap.pending_asks.push(CockpitAttentionAsk {
            ask: PendingAskSummary {
                channel_id: 100,
                message_id: Some(50),
                actor: "ops".to_owned(),
                title: "Choose option".to_owned(),
                danger: false,
                expires_epoch: 1_700_000_900,
            },
            owner_display: "Ops".to_owned(),
            is_clone: false,
            node_label: None,
        });
        let amber_zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
        assert_eq!(amber_zh[0]["accent_color"], COLOR_AMBER);
        assert!(amber_zh.to_string().contains("待主人确认"));
        // 4. Danger ask -> RED (and Needs Attention header).
        snap.pending_asks[0].ask.danger = true;
        let red_zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
        assert_eq!(red_zh[0]["accent_color"], COLOR_RED);
        assert!(red_zh.to_string().contains("待主人处理"));
    }

    #[test]
    fn recent_completions_inbox_persists_auto_reads_caps_at_12_and_preserves_zero_patch() {
        let mut ring = VecDeque::new();
        let t0 = 1_700_000_000i64;
        // Same channel pushed twice -> deduped to latest only.
        push_recent_completion_at(&mut ring, "ops", 100, Some(1), false, true, Some("old"), t0);
        push_recent_completion_at(
            &mut ring,
            "ops",
            100,
            Some(2),
            false,
            false,
            Some("new [v1](x)"),
            t0 + 10,
        );
        assert_eq!(ring.len(), 1);
        assert_eq!(ring[0].message_id, Some(2));
        assert!(!ring[0].ok);
        assert_eq!(ring[0].summary.as_deref(), Some("new v1 x"));

        // Push 13 more distinct channels -> capped at 12, newest first.
        for i in 1..=13u64 {
            push_recent_completion_at(
                &mut ring,
                "chief",
                200 + i,
                Some(900 + i),
                true,
                true,
                Some("done"),
                t0 + 20 + i as i64,
            );
        }
        assert_eq!(ring.len(), MAX_RECENT_COMPLETIONS);
        assert_eq!(ring.front().unwrap().channel_id, 213);
        assert!(ring.iter().all(|r| r.channel_id != 100));

        // Smart Auto-Read removes only the matching channel.
        assert!(mark_channel_seen_in(&mut ring, 213, t0 + 40));
        assert!(!mark_channel_seen_in(&mut ring, 213, t0 + 41));
        assert_eq!(ring.len(), MAX_RECENT_COMPLETIONS - 1);

        // Survives > 30m (e.g. 12h later) and expires after 24h.
        assert!(!mark_channel_seen_in(&mut ring, 999999, t0 + 12 * 3600));
        assert_eq!(ring.len(), MAX_RECENT_COMPLETIONS - 1);
        ring.retain(|r| r.ended_epoch > (t0 + 24 * 3600 + 60) - RECENT_COMPLETION_TTL_SECS);
        assert!(ring.is_empty());

        // Clear helper works idempotently.
        push_recent_completion_at(
            &mut ring,
            "ops",
            301,
            Some(1),
            false,
            true,
            Some("Shipped"),
            t0,
        );
        assert!(clear_recent_in(&mut ring));
        assert!(!clear_recent_in(&mut ring));

        // Checkmark reaction whitelist: all 5 variants match and clear only the reacted channel;
        // non-owner, wrong guild, and non-checkmark reactions (`👍`, `👌`, etc.) are ignored.
        let guild = Id::new(1000).unwrap();
        let owner = Id::new(2000).unwrap();
        let reaction_frame = |gid: &str, uid: &str, cid: &str, emoji: &str| {
            json!({
                "t": "MESSAGE_REACTION_ADD",
                "d": {
                    "guild_id": gid,
                    "user_id": uid,
                    "channel_id": cid,
                    "message_id": "9001",
                    "emoji": {"name": emoji}
                }
            })
        };
        for emoji in [
            "\u{2705}",
            "\u{2611}\u{fe0f}",
            "\u{2611}",
            "\u{2714}\u{fe0f}",
            "\u{2714}",
        ] {
            let mut local_ring = VecDeque::new();
            push_recent_completion_at(
                &mut local_ring,
                "ops",
                501,
                Some(1),
                true,
                true,
                Some("ok"),
                t0,
            );
            push_recent_completion_at(
                &mut local_ring,
                "ops",
                502,
                Some(2),
                true,
                true,
                Some("ok"),
                t0,
            );
            let ch = parse_owner_seen_checkmark_reaction(
                &reaction_frame("1000", "2000", "501", emoji),
                guild,
                owner,
            );
            assert_eq!(ch, Id::new(501), "expected match for {emoji:?}");
            assert!(mark_channel_seen_in(
                &mut local_ring,
                ch.unwrap().get(),
                t0 + 1
            ));
            assert!(!mark_channel_seen_in(
                &mut local_ring,
                ch.unwrap().get(),
                t0 + 2
            ));
            assert_eq!(local_ring.len(), 1);
            assert_eq!(local_ring[0].channel_id, 502);
        }
        for bad_emoji in ["👍", "👌", "📌", "🎉"] {
            assert_eq!(
                parse_owner_seen_checkmark_reaction(
                    &reaction_frame("1000", "2000", "501", bad_emoji),
                    guild,
                    owner
                ),
                None
            );
        }
        assert_eq!(
            parse_owner_seen_checkmark_reaction(
                &reaction_frame("1000", "9999", "501", "✅"),
                guild,
                owner
            ),
            None
        );
        assert_eq!(
            parse_owner_seen_checkmark_reaction(
                &reaction_frame("8888", "2000", "501", "✅"),
                guild,
                owner
            ),
            None
        );

        // Extract deterministic summary strips URLs, fences, noise, and markdown.
        assert_eq!(
            extract_cockpit_summary(
                "### Done\n**Fixed** [link](https://example.com/a/b) in `/Users/alice/app` !",
                36
            )
            .as_deref(),
            Some("Done；Fixed link in ~/… !")
        );
        assert_eq!(extract_cockpit_summary("NO_REPLY", 36), None);
        assert_eq!(extract_cockpit_summary("ok", 36), None);

        // Line-budget helper never slices mid-URL.
        let url_line_1 = "a [one](https://discord.com/channels/1/2/333333333333333333)".to_owned();
        let url_line_2 = "b [two](https://discord.com/channels/1/2/444444444444444444)".to_owned();
        let clipped =
            join_lines_within_char_budget(&[url_line_1.clone(), url_line_2], 80, Locale::ZhCn);
        assert!(clipped.contains(&url_line_1));
        assert!(clipped.contains("其余 1 项已折叠"));
        assert!(!clipped.contains("44444"));

        // 0 items hides drawer and Clear button completely.
        let empty = CockpitSnapshot {
            guild_id: 3,
            bots_online: 1,
            bots_total: 1,
            ..CockpitSnapshot::default()
        };
        let empty_s = render_cockpit_v2(&empty, Locale::ZhCn, None).to_string();
        assert!(!empty_s.contains("待查看完成"));
        assert!(!empty_s.contains("bb:cockpit_clear_recent"));
        assert!(!empty_s.contains("bb:cockpit_browse_clones"));
        assert!(!empty_s.contains("bb:cockpit_refresh"));

        // Non-empty drawer renders ABOVE Idle with `<#ch> · [summary](url)` and conditional Mark all read button.
        let with_recent = CockpitSnapshot {
            guild_id: 3,
            bots_online: 1,
            bots_total: 1,
            recent_completions: vec![CockpitRecentItem {
                owner_bot: "chief".to_owned(),
                owner_display: "Chief".to_owned(),
                channel_id: 209,
                message_id: Some(909),
                is_clone: true,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 29,
                summary: Some("Patched".to_owned()),
                node_label: None,
            }],
            ..CockpitSnapshot::default()
        };
        let rendered = render_cockpit_v2(&with_recent, Locale::ZhCn, None);
        let rs = rendered.to_string();
        let recent_pos = rs.find("待查看完成").unwrap();
        let idle_pos = rs.find("空闲总览").unwrap();
        assert!(recent_pos < idle_pos);
        assert!(!rs.contains("[<#"));
        assert!(rs.contains(
            "**Chief** › 🧬 <#209> · Patched · [直达](https://discord.com/channels/3/209/909)"
        ));
        assert!(rs.contains("点「直达」跳转 · 回复或点 ✅ 消项"));
        assert!(rs.contains("bb:cockpit_clear_recent"));
        assert!(rs.contains("✓ 全部已读"));
        let en_recent = render_cockpit_v2(&with_recent, Locale::En, None).to_string();
        assert!(en_recent.contains("✓ Mark all read"));
        assert!(en_recent.contains(
            "**Chief** › 🧬 <#209> · Patched · [Jump](https://discord.com/channels/3/209/909)"
        ));
        assert!(en_recent.contains("Tap Jump to open · reply or react ✅ to clear"));
        assert!(!rs.contains("bb:cockpit_refresh"));

        // Stable independent collapsible IDs (1001 recent, 1002 idle, 1003 federation)
        // plus emoji/CJK summaries rendered outside Markdown link brackets.
        let tricky = CockpitSnapshot {
            guild_id: 3,
            federation_enabled: true,
            recent_completions: vec![
                CockpitRecentItem {
                    owner_bot: "chief".to_owned(),
                    owner_display: "Chief".to_owned(),
                    channel_id: 210,
                    message_id: Some(910),
                    is_clone: true,
                    ok: true,
                    soft_stale: false,
                    ended_epoch: t0 + 30,
                    summary: Some("第三项已确认 ✅ 历史记录不追溯。；第四项...".to_owned()),
                    node_label: None,
                },
                CockpitRecentItem {
                    owner_bot: "chief".to_owned(),
                    owner_display: "Chief".to_owned(),
                    channel_id: 211,
                    message_id: Some(911),
                    is_clone: false,
                    ok: true,
                    soft_stale: false,
                    ended_epoch: t0 + 31,
                    summary: None,
                    node_label: None,
                },
            ],
            ..CockpitSnapshot::default()
        };
        let tricky_zh = render_cockpit_v2(&tricky, Locale::ZhCn, None);
        let tricky_en = render_cockpit_v2(&tricky, Locale::En, None);
        let tricky_zs = tricky_zh.to_string();
        let tricky_es = tricky_en.to_string();
        assert!(tricky_zs.contains(
            "第三项已确认 ✅ 历史记录不追溯。；第四项... · [直达](https://discord.com/channels/3/210/910)"
        ));
        assert!(tricky_es.contains(
            "第三项已确认 ✅ 历史记录不追溯。；第四项... · [Jump](https://discord.com/channels/3/210/910)"
        ));
        assert!(tricky_zs.contains("[查看回复](https://discord.com/channels/3/211/911)"));
        assert!(tricky_es.contains("[View reply](https://discord.com/channels/3/211/911)"));
        assert!(!tricky_zs.contains("[第三项已确认"));
        assert!(components_v2::count_v2_components(&tricky_zh) <= 40);
        assert!(tricky_zs.chars().count() < 4000);

        let drawers_with: Vec<(u64, String)> = tricky_zh[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["type"] == 24)
            .map(|c| {
                assert_eq!(c["items"].as_array().unwrap().len(), 1);
                (
                    c["id"].as_u64().unwrap(),
                    c["items"][0]["label"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        assert_eq!(drawers_with.len(), 3);
        assert_eq!(drawers_with[0].0, 1001);
        assert!(drawers_with[0].1.contains("待查看完成"));
        assert_eq!(drawers_with[1].0, 1002);
        assert!(drawers_with[1].1.contains("空闲总览"));
        assert_eq!(drawers_with[2].0, 1003);
        assert!(drawers_with[2].1.contains("跨机联邦"));

        let mut cleared = tricky;
        cleared.recent_completions.clear();
        let cleared_zh = render_cockpit_v2(&cleared, Locale::ZhCn, None);
        let drawers_without: Vec<(u64, String)> = cleared_zh[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["type"] == 24)
            .map(|c| {
                assert_eq!(c["items"].as_array().unwrap().len(), 1);
                (
                    c["id"].as_u64().unwrap(),
                    c["items"][0]["label"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        assert_eq!(drawers_without.len(), 2);
        assert_eq!(drawers_without[0].0, 1002);
        assert!(drawers_without[0].1.contains("空闲总览"));
        assert_eq!(drawers_without[1].0, 1003);
        assert!(drawers_without[1].1.contains("跨机联邦"));

        // Persist recent_completions + last_change_epoch in `0600` cockpit.json & backward-compat load.
        let dir = temp_dir("persist-inbox");
        let state_dir = dir.join("state");
        fs::create_dir_all(&state_dir).unwrap();
        // Old v0.10.0 schema without new fields loads cleanly.
        fs::write(
            state_dir.join(COCKPIT_STATE_FILE),
            r#"{"version":1,"channel_id":900,"message_id":1001,"updated_epoch":100}"#,
        )
        .unwrap();
        let store = CockpitStateStore::open(&state_dir, 900).unwrap();
        assert_eq!(store.message_id().map(Id::get), Some(1001));
        assert_eq!(store.last_change_epoch(), 0);
        assert!(store.recent_completions().is_empty());

        store
            .set_recent_completions(&[RecentCompletionRecord {
                owner_bot: "chief".to_owned(),
                channel_id: 209,
                message_id: Some(909),
                is_clone: true,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 29,
                summary: Some("Patched".to_owned()),
            }])
            .unwrap();
        store.set_message_and_change_epoch(None, t0 + 50).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(state_dir.join(COCKPIT_STATE_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let reopened = CockpitStateStore::open(&state_dir, 900).unwrap();
        assert_eq!(reopened.last_change_epoch(), t0 + 50);
        assert_eq!(reopened.recent_completions().len(), 1);
        assert_eq!(
            reopened.recent_completions()[0].summary.as_deref(),
            Some("Patched")
        );

        // Steady-state unchanged content emits 0 PATCH even with footer timestamp.
        struct CountMw {
            patches: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl Middleware for CountMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
                }
                if method == "GET" && path == "/api/v10/guilds/3" {
                    let body = json!({
                        "id": "3",
                        "owner_id": "1",
                        "roles": [{"id": "3", "permissions": "0"}]
                    })
                    .to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "GET" && path == "/api/v10/guilds/3/members/40" {
                    let body = json!({
                        "user": {"id": "40", "bot": true},
                        "roles": [],
                        "communication_disabled_until": null
                    })
                    .to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "GET" && path == "/api/v10/channels/900" {
                    let body = json!({
                        "id": "900",
                        "guild_id": "3",
                        "type": 0,
                        "permission_overwrites": [
                            {"id": "3", "type": 0, "allow": "0", "deny": "1024"},
                            {"id": "1", "type": 1, "allow": "68608", "deny": "0"},
                            {"id": "40", "type": 1, "allow": "68608", "deny": "0"}
                        ]
                    })
                    .to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "PATCH" && path.starts_with("/api/v10/channels/900/messages/") {
                    self.patches.fetch_add(1, Ordering::AcqRel);
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(b"{}".to_vec()))?);
                }
                if method == "POST" && path == "/api/v10/channels/900/messages" {
                    return Ok(Response::builder().status(201).body(
                        Body::builder().data(br#"{"id":"1002","channel_id":"900"}"#.to_vec()),
                    )?);
                }
                Ok(Response::builder()
                    .status(404)
                    .body(Body::builder().data(b"{}".to_vec()))?)
            }
        }
        let doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let cfg = daemon.config.cockpit.clone().unwrap();
        let patches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(CountMw {
                patches: Arc::clone(&patches),
            }),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap();
        let mut sync = CockpitSyncState::default();
        assert_eq!(
            sync_cockpit_once(
                &daemon,
                &cfg,
                &api,
                &reopened,
                &mut sync,
                &with_recent,
                false
            ),
            "patched"
        );
        assert_eq!(patches.load(Ordering::Acquire), 1);
        let saved_ep = sync.last_change_epoch;
        assert!(saved_ep.is_some());
        assert_eq!(
            sync_cockpit_once(
                &daemon,
                &cfg,
                &api,
                &reopened,
                &mut sync,
                &with_recent,
                false
            ),
            "unchanged"
        );
        assert_eq!(sync.last_change_epoch, saved_ep);
        assert_eq!(patches.load(Ordering::Acquire), 1);
        // Content change (unread cleared) -> exactly 1 PATCH, then 0 PATCH again.
        assert_eq!(
            sync_cockpit_once(&daemon, &cfg, &api, &reopened, &mut sync, &empty, false),
            "patched"
        );
        assert_eq!(patches.load(Ordering::Acquire), 2);
        assert_eq!(
            sync_cockpit_once(&daemon, &cfg, &api, &reopened, &mut sync, &empty, false),
            "unchanged"
        );
        assert_eq!(patches.load(Ordering::Acquire), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn collect_cockpit_snapshot_groups_headless_and_desktop_proxy_clones_by_owner() {
        use crate::daemon::ask::{AskKind, AskPrompt};
        use crate::daemon::clone::CloneRecord;
        use crate::daemon::engines::ActiveEngine;
        use crate::daemon::trace_observer::{ActiveTraceEntry, TraceRuntimeKind};

        let dir = temp_dir("collect-tree");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "cockpit": {"bot": "ops", "channel": 900},
            "bots": [
                {"actor_key": "ops", "bot": 40, "display_name": "Ops", "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "chief", "bot": 41, "display_name": "Chief", "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [
                {
                    "lane_key": "ops-solo",
                    "channel": 100,
                    "bot_actor": "ops",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-ops"),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "workspace_root": dir
                    }
                },
                {
                    "lane_key": "chief-solo",
                    "channel": 200,
                    "bot_actor": "chief",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-chief"),
                        "conversation": "22222222-2222-3333-4444-555555555555",
                        "workspace_root": dir
                    }
                }
            ]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let mut queues = BTreeMap::new();
        queues.insert(
            "ops".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-ops")).unwrap(),
        );
        queues.insert(
            "chief".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-chief")).unwrap(),
        );
        queues.insert(
            "chief-proxy".to_owned(),
            crate::desktop_pull::DesktopQueue::open(&dir.join("q-proxy")).unwrap(),
        );
        let hub = DesktopHub::new(queues);
        let tel = DaemonTelemetry::new(&daemon);
        tel.set_bot_online("ops", true);
        tel.set_bot_online("chief", true);

        let clones = CloneRegistry::open(&dir.join("state")).unwrap();
        let make_clone =
            |id: &str, owner: &str, parent: u64, tid: u64, dpx: Option<&str>| CloneRecord {
                clone_id: id.to_owned(),
                owner_bot: owner.to_owned(),
                parent_channel: parent,
                thread_id: tid,
                name: format!("Clone {id}"),
                engine: ActiveEngine::Codex,
                model: None,
                planner: None,
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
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
                watermark: 0,
                desktop_actor: dpx.map(str::to_owned),
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: false,
                transport: None,
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::All,
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            };
        clones
            .insert(make_clone("ops-hl", "ops", 100, 501, None))
            .unwrap();
        clones
            .insert(make_clone(
                "chief-dpx",
                "chief",
                200,
                601,
                Some("chief-proxy"),
            ))
            .unwrap();
        clones
            .insert(make_clone("chief-idle", "chief", 200, 602, None))
            .unwrap();
        clones
            .in_flight_flag("ops-hl")
            .store(true, Ordering::Release);

        let traces = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        traces.register(ActiveTraceEntry {
            channel_id: 100,
            card_msg_id: 9001,
            actor_key: "ops".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: 1_700_000_001,
            is_v2: true,
            header_note: Some("-# Sync".to_owned()),
        });
        traces.register(ActiveTraceEntry {
            channel_id: 601,
            card_msg_id: 9002,
            actor_key: "chief-proxy".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: 1_700_000_002,
            is_v2: true,
            header_note: Some("-# Proxy task".to_owned()),
        });

        let asks = AskStore::new();
        let now = Instant::now();
        let token = asks.register(
            AskPrompt::new(
                String::new(),
                "chief-dpx".to_owned(),
                601,
                "Ship?".to_owned(),
                None,
                AskKind::Confirm { danger: true },
                Locale::ZhCn,
                300,
                now,
            ),
            now,
        );
        asks.set_message_id(&token, 7777);

        let snap = collect_cockpit_snapshot(
            &daemon,
            Some(&hub),
            &tel,
            &clones,
            &asks,
            &traces,
            None,
            false,
            now,
        );
        assert_eq!(snap.running_groups.len(), 2);
        // `ops`: main busy + headless clone busy.
        let ops_g = &snap.running_groups[0];
        assert_eq!(ops_g.owner_bot, "ops");
        assert!(ops_g.owner_online);
        assert!(ops_g.main_running);
        assert_eq!(ops_g.active_clones.len(), 1);
        assert_eq!(ops_g.active_clones[0].clone_id, "ops-hl");
        assert!(!ops_g.active_clones[0].is_desktop_proxy);
        // `chief`: main idle + desktop-proxy clone busy attributed cleanly under `chief`.
        let chief_g = &snap.running_groups[1];
        assert_eq!(chief_g.owner_bot, "chief");
        assert!(chief_g.owner_online);
        assert!(!chief_g.main_running);
        assert_eq!(chief_g.active_clones.len(), 1);
        assert_eq!(chief_g.active_clones[0].clone_id, "chief-dpx");
        assert!(chief_g.active_clones[0].is_desktop_proxy);
        // Clone ask carries parent `Chief` breadcrumb.
        assert_eq!(snap.pending_asks.len(), 1);
        assert!(snap.pending_asks[0].is_clone);
        assert_eq!(snap.pending_asks[0].owner_display, "Chief");
        // Idle group keeps `chief` (standby main + 1 idle clone) and drops `ops` (main busy + 0 idle clones).
        assert_eq!(snap.idle_groups.len(), 1);
        assert_eq!(snap.idle_groups[0].owner_bot, "chief");
        assert!(!snap.idle_groups[0].main_busy);
        assert_eq!(snap.idle_groups[0].idle_clones.len(), 1);
        assert_eq!(snap.idle_groups[0].idle_clones[0].thread_id, 602);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sync_cockpit_persists_dedupes_recreates_on_404_and_fails_closed() {
        struct CockpitMw {
            scope_ok: Arc<AtomicBool>,
            patch_status: Arc<std::sync::atomic::AtomicU16>,
            calls: Arc<Mutex<Vec<(String, String, Value)>>>,
            next_id: Arc<std::sync::atomic::AtomicU64>,
        }
        impl Middleware for CockpitMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
                }
                if method == "GET" && path == "/api/v10/guilds/3" {
                    let owner = if self.scope_ok.load(Ordering::Acquire) {
                        "1"
                    } else {
                        "999"
                    };
                    let body = json!({
                        "id": "3",
                        "owner_id": owner,
                        "roles": [{"id": "3", "permissions": "0"}]
                    })
                    .to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "GET" && path == "/api/v10/guilds/3/members/40" {
                    let body = json!({
                        "user": {"id": "40", "bot": true},
                        "roles": [],
                        "communication_disabled_until": null
                    })
                    .to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "GET" && path == "/api/v10/channels/900" {
                    let body = json!({
                        "id": "900",
                        "guild_id": "3",
                        "type": 0,
                        "permission_overwrites": [
                            {"id": "3", "type": 0, "allow": "0", "deny": "1024"},
                            {"id": "1", "type": 1, "allow": "68608", "deny": "0"},
                            {"id": "40", "type": 1, "allow": "68608", "deny": "0"}
                        ]
                    })
                    .to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                self.calls
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone(), payload));
                if method == "POST" && path == "/api/v10/channels/900/messages" {
                    let id = self.next_id.fetch_add(1, Ordering::AcqRel);
                    let body = json!({"id": id.to_string(), "channel_id": "900"}).to_string();
                    return Ok(Response::builder()
                        .status(201)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "PATCH" && path.starts_with("/api/v10/channels/900/messages/") {
                    let st = self.patch_status.load(Ordering::Acquire);
                    return Ok(Response::builder()
                        .status(st)
                        .body(Body::builder().data(b"{}".to_vec()))?);
                }
                Ok(Response::builder()
                    .status(404)
                    .body(Body::builder().data(b"{}".to_vec()))?)
            }
        }

        let dir = temp_dir("sync");
        let doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let cfg = daemon.config.cockpit.clone().unwrap();
        let scope_ok = Arc::new(AtomicBool::new(true));
        let patch_status = Arc::new(std::sync::atomic::AtomicU16::new(200));
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(CockpitMw {
                scope_ok: Arc::clone(&scope_ok),
                patch_status: Arc::clone(&patch_status),
                calls: Arc::clone(&calls),
                next_id: Arc::new(std::sync::atomic::AtomicU64::new(1001)),
            }),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap();
        let store = CockpitStateStore::open(&dir.join("state"), 900).unwrap();
        let mut sync = CockpitSyncState::default();
        let mut snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 1,
            bots_total: 1,
            ..CockpitSnapshot::default()
        };

        // 1. Initial sync posts once and persists message_id=1001.
        assert_eq!(
            sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, false),
            "posted"
        );
        assert_eq!(store.message_id().map(Id::get), Some(1001));

        // 2. Identical snapshot skips PATCH completely (0 REST edits when idle).
        assert_eq!(
            sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, false),
            "unchanged"
        );
        assert_eq!(calls.lock().unwrap().len(), 1);

        // 3. Transient 500 keeps message_id and never posts duplicates.
        snap.running_groups.push(CockpitRunningGroup {
            owner_bot: "ops".to_owned(),
            owner_display: "Ops".to_owned(),
            main_channel_id: Some(100),
            owner_online: true,
            main_running: true,
            main_started_epoch: Some(1_700_000_000),
            main_note: None,
            active_clones: Vec::new(),
        });
        patch_status.store(500, Ordering::Release);
        assert_eq!(
            sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, false),
            "patch_failed"
        );
        assert_eq!(store.message_id().map(Id::get), Some(1001));

        // 4. 404 recreates card cleanly and persists new message_id=1002.
        patch_status.store(404, Ordering::Release);
        assert_eq!(
            sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, false),
            "posted"
        );
        assert_eq!(store.message_id().map(Id::get), Some(1002));

        // 5. Scope check failure fails closed with zero extra writes.
        let count_before = calls.lock().unwrap().len();
        let api_denied = DiscordPreview::connect(
            PreviewHttp::fixture(CockpitMw {
                scope_ok: Arc::new(AtomicBool::new(false)),
                patch_status: Arc::clone(&patch_status),
                calls: Arc::clone(&calls),
                next_id: Arc::new(std::sync::atomic::AtomicU64::new(2000)),
            }),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap();
        assert_eq!(
            sync_cockpit_once(&daemon, &cfg, &api_denied, &store, &mut sync, &snap, true),
            "scope_denied"
        );
        assert_eq!(calls.lock().unwrap().len(), count_before);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sanitize_markdown_link_label_strips_hashes_markdown_markers_and_renders_valid_link() {
        let c1 = sanitize_markdown_link_label(
            "# 来自 🐦 接力鸟 派单 · v0.10.5 （4 项修复与体验升级）",
            48,
        );
        assert!(c1.starts_with("来自 🐦 接力鸟"));
        assert!(!c1.contains('#'));
        let rendered = format!("[{c1}](https://discord.com/channels/3/100/200)");
        assert!(rendered.starts_with("[来自 🐦 接力鸟"));
        assert!(!rendered.contains('#'));

        let c2 = sanitize_markdown_link_label("-# 来自 🐦 接力鸟", 48);
        assert_eq!(c2, "来自 🐦 接力鸟");

        let c3 = sanitize_markdown_link_label("### > - # ~foo~ | bar\\baz", 48);
        for bad in ['#', '~', '|', '\\', '[', ']', '(', ')'] {
            assert!(!c3.contains(bad), "unexpected {bad:?} in {c3:?}");
        }
        assert!(
            !c3.starts_with(|c: char| c.is_whitespace() || matches!(c, '#' | '-' | '>' | '•' | '*')),
            "unexpected leading char in {c3:?}"
        );
        assert_eq!(c3, "foo bar baz");

        let extracted = extract_cockpit_summary("-# 来自 🐦 接力鸟 派单 · v0.10.5", 48).unwrap();
        assert!(extracted.starts_with("来自 🐦 接力鸟"));
        assert!(!extracted.contains('#'));
    }

    #[test]
    fn render_cockpit_strict_local_vs_remote_layering_and_two_line_federation() {
        let snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 2,
            bots_total: 2,
            federation_enabled: true,
            federation_listener_bound: true,
            remote_nodes: vec![
                CockpitRemoteNode {
                    node_id: "peer-b".to_owned(),
                    reachable: true,
                    healthy: true,
                    version: "0.10.7".to_owned(),
                    bots_online: 5,
                    bots_total: 5,
                    desktop_online: 4,
                    desktop_total: 5,
                    active_routes: 2,
                    active_clones: 3,
                    active_count: 5,
                    pending_ask_count: 2,
                    offline_waiters_count: 1,
                    api_retry_waiters_count: 1,
                    degraded_lanes_count: 1,
                    error: None,
                },
                CockpitRemoteNode {
                    node_id: "peer-idle".to_owned(),
                    reachable: true,
                    healthy: true,
                    version: "0.10.7".to_owned(),
                    bots_online: 3,
                    bots_total: 3,
                    desktop_online: 3,
                    desktop_total: 3,
                    active_routes: 0,
                    active_clones: 0,
                    active_count: 0,
                    pending_ask_count: 0,
                    offline_waiters_count: 0,
                    api_retry_waiters_count: 0,
                    degraded_lanes_count: 0,
                    error: None,
                },
                CockpitRemoteNode {
                    node_id: "peer-c".to_owned(),
                    reachable: false,
                    healthy: false,
                    version: String::new(),
                    bots_online: 0,
                    bots_total: 0,
                    desktop_online: 0,
                    desktop_total: 0,
                    active_routes: 0,
                    active_clones: 0,
                    active_count: 0,
                    pending_ask_count: 0,
                    offline_waiters_count: 0,
                    api_retry_waiters_count: 0,
                    degraded_lanes_count: 0,
                    error: None,
                },
            ],
            ..CockpitSnapshot::default()
        };

        let zh = render_cockpit_v2(&snap, Locale::ZhCn, None);
        let zs = zh.to_string();
        assert!(zs.contains("运行 **0**"));
        assert!(zs.contains("当前全部空闲。"));
        assert!(zs.contains("⚠️ `peer-b` · v0.10.7 · 5/5 在线 · ⚠️ 监听异常 2"));
        assert!(zs.contains("└ 运行中：主 2 · 分身 3 · 待处理 2 · 异常车道 1"));
        assert!(zs.contains("🟢 `peer-idle` · v0.10.7 · 3/3 在线\\n└ 当前空闲"));
        assert!(zs.contains("🔴 `peer-c` · 失联"));
        assert!(!zs.contains("点击展开"));

        // Federation collapsible stays collapsed by default in its own id=1003 drawer even when degraded.
        let coll = zh[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == 24 && c["id"] == 1003)
            .unwrap();
        let fed_item = coll["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|it| it["label"].as_str().unwrap_or("").contains("跨机联邦"))
            .unwrap();
        assert_eq!(fed_item["expanded"], false);

        let en = render_cockpit_v2(&snap, Locale::En, None);
        let es = en.to_string();
        assert!(es.contains("Running **0**"));
        assert!(es.contains("All assistants idle."));
        assert!(es.contains("⚠️ `peer-b` · v0.10.7 · 5/5 online · ⚠️ 2 listener issue(s)"));
        assert!(es.contains("└ Running: 2 main · 3 clone(s) · 2 pending · 1 degraded lane(s)"));
        assert!(es.contains("🟢 `peer-idle` · v0.10.7 · 3/3 online\\n└ Idle"));
        assert!(es.contains("🔴 `peer-c` · unreachable"));
        assert!(!es.contains("tap to expand"));
    }

    #[test]
    fn render_cockpit_idle_clone_select_cap_and_ephemeral_directory() {
        use crate::daemon::clone::CloneRecord;
        use crate::daemon::engines::ActiveEngine;
        use crate::daemon::trace_observer::{ActiveTraceEntry, TraceRuntimeKind};

        // 0 idle clones -> no select component.
        let zero_snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 1,
            bots_total: 1,
            idle_groups: vec![CockpitIdleGroup {
                owner_bot: "ops".to_owned(),
                owner_display: "Ops".to_owned(),
                main_channel_id: Some(100),
                owner_online: true,
                main_busy: false,
                idle_clones: Vec::new(),
            }],
            ..CockpitSnapshot::default()
        };
        assert!(
            !render_cockpit_v2(&zero_snap, Locale::ZhCn, None)
                .to_string()
                .contains("bb:cockpit_browse_clones")
        );

        // 30 owners with idle clones -> options capped strictly at 25.
        let many_snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 30,
            bots_total: 30,
            idle_groups: (0..30usize)
                .map(|i| CockpitIdleGroup {
                    owner_bot: format!("bot-{i}"),
                    owner_display: format!("Bot{i}"),
                    main_channel_id: Some(100 + i as u64),
                    owner_online: true,
                    main_busy: false,
                    idle_clones: vec![CockpitIdleClone {
                        clone_id: format!("c-{i}"),
                        thread_id: 500 + i as u64,
                    }],
                })
                .collect(),
            ..CockpitSnapshot::default()
        };
        let rendered = render_cockpit_v2(&many_snap, Locale::ZhCn, None);
        let coll = rendered[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == 24)
            .unwrap();
        let idle_item = coll["items"].as_array().unwrap().first().unwrap();
        let select_row = idle_item["components"].as_array().unwrap()[1]["components"][0].clone();
        assert_eq!(select_row["type"], 3);
        assert_eq!(select_row["custom_id"], "bb:cockpit_browse_clones");
        let opts = select_row["options"].as_array().unwrap();
        assert_eq!(opts.len(), 25);
        assert_eq!(opts[0]["label"], "Bot0");
        assert_eq!(opts[0]["description"], "1 个空闲分身");
        let mut plural_snap = many_snap.clone();
        plural_snap.idle_groups[0]
            .idle_clones
            .push(CockpitIdleClone {
                clone_id: "c-0b".to_owned(),
                thread_id: 9500,
            });
        let rendered_en = render_cockpit_v2(&plural_snap, Locale::En, None);
        let coll_en = rendered_en[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == 24)
            .unwrap();
        let opts_en = coll_en["items"].as_array().unwrap()[0]["components"]
            .as_array()
            .unwrap()[1]["components"][0]["options"]
            .as_array()
            .unwrap();
        assert_eq!(opts_en[0]["label"], "Bot0");
        assert_eq!(opts_en[0]["description"], "2 idle clones");
        assert_eq!(opts_en[1]["label"], "Bot1");
        assert_eq!(opts_en[1]["description"], "1 idle clone");
        assert!(components_v2::count_v2_components(&rendered) <= components_v2::MAX_V2_COMPONENTS);
        assert!(test_total_v2_text_chars(&rendered) < 4000);

        // Ephemeral directory filters busy/archived clones, sorts newest activity first, and caps at 1950 chars.
        let dir = temp_dir("ephemeral-dir");
        let doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let clones = CloneRegistry::open(&dir.join("state")).unwrap();
        let transcript_file = dir.join("newer.jsonl");
        fs::write(&transcript_file, "{}\n").unwrap();

        let make_rec = |id: &str,
                        tid: u64,
                        name: &str,
                        status: CloneStatus,
                        created: i64,
                        wm: u64,
                        dpx: Option<&str>,
                        tx: Option<PathBuf>| CloneRecord {
            clone_id: id.to_owned(),
            owner_bot: "ops".to_owned(),
            parent_channel: 100,
            thread_id: tid,
            name: name.to_owned(),
            engine: ActiveEngine::Codex,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: created,
            archived_epoch: None,
            watermark: wm,
            desktop_actor: dpx.map(str::to_owned),
            desktop_conversation: None,
            desktop_transcript_path: tx,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::All,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };

        // Real Discord snowflake for 2024-01-01T00:00:00Z (~1704067200).
        let sf_2024 = ((1_704_067_200_000u64 - 1_420_070_400_000u64) << 22) | 1;
        clones
            .insert(make_rec(
                "old",
                1001,
                "Old Clone",
                CloneStatus::Active,
                1_700_000_000,
                100,
                None,
                None,
            ))
            .unwrap();
        clones
            .insert(make_rec(
                "mid-sf",
                1002,
                "Snowflake Clone",
                CloneStatus::Active,
                1_700_000_000,
                sf_2024,
                None,
                None,
            ))
            .unwrap();
        clones
            .insert(make_rec(
                "newest-tx",
                1003,
                "Transcript Clone",
                CloneStatus::Active,
                1_700_000_000,
                0,
                Some("dpx-free"),
                Some(transcript_file),
            ))
            .unwrap();
        clones
            .insert(make_rec(
                "busy-inflight",
                1004,
                "Busy InFlight",
                CloneStatus::Active,
                1_700_000_000,
                0,
                None,
                None,
            ))
            .unwrap();
        clones
            .insert(make_rec(
                "busy-trace",
                1005,
                "Busy Trace",
                CloneStatus::Active,
                1_700_000_000,
                0,
                None,
                None,
            ))
            .unwrap();
        clones
            .insert(make_rec(
                "archived",
                1006,
                "Archived Clone",
                CloneStatus::Archived,
                1_700_000_000,
                0,
                None,
                None,
            ))
            .unwrap();
        clones
            .in_flight_flag("busy-inflight")
            .store(true, Ordering::Release);

        let traces = ActiveTraceRegistry::open(&dir.join("state")).unwrap();
        traces.register(ActiveTraceEntry {
            channel_id: 1005,
            card_msg_id: 9009,
            actor_key: "busy-trace".to_owned(),
            runtime_kind: TraceRuntimeKind::Desktop,
            started_epoch: 1_700_000_001,
            is_v2: true,
            header_note: None,
        });

        let out = render_idle_clones_ephemeral(
            &daemon,
            &clones,
            None,
            Some(&traces),
            "ops",
            Locale::ZhCn,
        );
        let p_tx = out.find("<#1003>").unwrap();
        let p_sf = out.find("<#1002>").unwrap();
        let p_old = out.find("<#1001>").unwrap();
        assert!(p_tx < p_sf && p_sf < p_old);
        assert!(out.contains("Transcript Clone (桌面)"));
        assert!(out.contains("Snowflake Clone (codex) · <t:1704067200:R>"));
        assert!(!out.contains("<#1004>"));
        assert!(!out.contains("<#1005>"));
        assert!(!out.contains("<#1006>"));
        assert_eq!(snowflake_epoch_secs(100), None);

        // Owner with no idle clones returns clean bilingual notice.
        let empty_zh = render_idle_clones_ephemeral(
            &daemon,
            &clones,
            None,
            Some(&traces),
            "ghost",
            Locale::ZhCn,
        );
        assert!(empty_zh.contains("没有空闲分身"));
        let empty_en = render_idle_clones_ephemeral(
            &daemon,
            &clones,
            None,
            Some(&traces),
            "ghost",
            Locale::En,
        );
        assert!(empty_en.contains("no idle clones"));

        // 60+ clones cap cleanly at <= 1950 chars without slicing links.
        for i in 0..65u64 {
            clones
                .insert(make_rec(
                    &format!("bulk-{i}"),
                    2000 + i,
                    &format!("Bulk Clone Item Number {i} With Extra Label"),
                    CloneStatus::Active,
                    1_700_000_000 + i as i64,
                    0,
                    None,
                    None,
                ))
                .unwrap();
        }
        let bulk =
            render_idle_clones_ephemeral(&daemon, &clones, None, Some(&traces), "ops", Locale::En);
        assert!(bulk.chars().count() <= MAX_EPHEMERAL_CLONES_CHARS);
        assert!(bulk.contains("more folded"));
        assert_eq!(
            bulk.matches("<#").count(),
            bulk.matches('>').count() - bulk.matches(":R>").count()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clear_recent_and_render_v2_updates_inline_zero_buttons_and_dedupes_next_sync() {
        struct CountMw {
            patches: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl Middleware for CountMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str();
                let path = req.uri().path();
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"40","bot":true}"#.to_vec()))?);
                }
                if path == "/api/v10/guilds/3" {
                    return Ok(Response::builder().status(200).body(
                        Body::builder().data(
                            br#"{"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]}"#
                                .to_vec(),
                        ),
                    )?);
                }
                if path == "/api/v10/guilds/3/members/40" {
                    return Ok(Response::builder().status(200).body(
                        Body::builder()
                            .data(br#"{"user":{"id":"40","bot":true},"roles":[]}"#.to_vec()),
                    )?);
                }
                if path == "/api/v10/channels/900" {
                    let body = json!({
                        "id": "900",
                        "guild_id": "3",
                        "type": 0,
                        "permission_overwrites": [
                            {"id": "3", "type": 0, "deny": "1024", "allow": "0"},
                            {"id": "40", "type": 1, "allow": "68608", "deny": "0"}
                        ]
                    })
                    .to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "PATCH" && path.starts_with("/api/v10/channels/900/messages/") {
                    self.patches.fetch_add(1, Ordering::AcqRel);
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(b"{}".to_vec()))?);
                }
                Ok(Response::builder()
                    .status(404)
                    .body(Body::builder().data(b"{}".to_vec()))?)
            }
        }

        let dir = temp_dir("inline-clear");
        let doc = base_config(&dir, json!({"bot": "ops", "channel": 900}));
        let daemon = Arc::new(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
            )
            .unwrap(),
        );
        let cfg = daemon.config.cockpit.clone().unwrap();
        let store = Arc::new(CockpitStateStore::open(&daemon.config.state_dir, 900).unwrap());
        store.set_message_and_change_epoch(Some(1001), 0).unwrap();
        let clones = Arc::new(CloneRegistry::open(&daemon.config.state_dir).unwrap());
        let telemetry = Arc::new(DaemonTelemetry::new(&daemon));
        let ask_store = Arc::new(AskStore::new());
        let trace_registry = Arc::new(ActiveTraceRegistry::open(&daemon.config.state_dir).unwrap());
        let sync = Arc::new(Mutex::new(CockpitSyncState::default()));

        let ctrl = CockpitController {
            daemon: Arc::clone(&daemon),
            cfg: cfg.clone(),
            hub: None,
            telemetry: Arc::clone(&telemetry),
            clones: Arc::clone(&clones),
            ask_store: Arc::clone(&ask_store),
            trace_registry: Arc::clone(&trace_registry),
            federation: None,
            store: Arc::clone(&store),
            sync: Arc::clone(&sync),
        };

        let patches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(CountMw {
                patches: Arc::clone(&patches),
            }),
            Id::new(40).unwrap(),
            |_| false,
        )
        .unwrap();

        // Seed an unread completion and verify initial render exposes the clear button.
        let now_ep = now_epoch_secs();
        if let Ok(mut ring) = recent_completions_ring().lock() {
            ring.clear();
            ring.push_back(RecentCompletionRecord {
                owner_bot: "ops".to_owned(),
                channel_id: 100,
                message_id: Some(200),
                is_clone: false,
                ok: true,
                soft_stale: false,
                summary: Some("Task finished".to_owned()),
                ended_epoch: now_ep,
            });
        }
        let before_snap = collect_cockpit_snapshot(
            &daemon,
            None,
            &telemetry,
            &clones,
            &ask_store,
            &trace_registry,
            None,
            false,
            Instant::now(),
        );
        let before_v2 = render_cockpit_v2(&before_snap, daemon.default_locale, None).to_string();
        assert!(before_v2.contains("bb:cockpit_clear_recent"));

        // Inline clear immediately produces a clean 0-button card & persists empty state.
        let cleared_v2 = ctrl.clear_recent_and_render_v2().unwrap().to_string();
        assert!(!cleared_v2.contains("bb:cockpit_clear_recent"));
        assert!(store.recent_completions().is_empty());
        assert!(store.last_change_epoch() > 0);
        let reopened = CockpitStateStore::open(&daemon.config.state_dir, 900).unwrap();
        assert!(reopened.recent_completions().is_empty());
        assert_eq!(reopened.last_change_epoch(), store.last_change_epoch());

        // Subsequent background sync sees identical fingerprint -> "unchanged" and 0 PATCHes.
        let after_snap = collect_cockpit_snapshot(
            &daemon,
            None,
            &telemetry,
            &clones,
            &ask_store,
            &trace_registry,
            None,
            false,
            Instant::now(),
        );
        let mut local_sync = sync.lock().unwrap().clone();
        assert_eq!(
            sync_cockpit_once(
                &daemon,
                &cfg,
                &api,
                &store,
                &mut local_sync,
                &after_snap,
                false
            ),
            "unchanged"
        );
        assert_eq!(patches.load(Ordering::Acquire), 0);

        // Idempotent second click on already-empty ring still returns a clean 0-button card.
        let idempotent_v2 = ctrl.clear_recent_and_render_v2().unwrap().to_string();
        assert!(!idempotent_v2.contains("bb:cockpit_clear_recent"));

        // Failed inline response invalidates sync cache so the next sync re-patches.
        ctrl.invalidate_sync_cache_and_request_sync();
        let mut after_inv = sync.lock().unwrap().clone();
        assert!(after_inv.last_content.is_none());
        assert_eq!(
            sync_cockpit_once(
                &daemon,
                &cfg,
                &api,
                &store,
                &mut after_inv,
                &after_snap,
                false
            ),
            "patched"
        );
        assert_eq!(patches.load(Ordering::Acquire), 1);

        if let Ok(mut ring) = recent_completions_ring().lock() {
            ring.clear();
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clear_stale_failure_only_removes_soft_stale_and_preserves_hard_errors_and_ok() {
        let mut ring = VecDeque::new();
        let t0 = 1_700_000_000i64;
        push_recent_completion_ex_at(
            &mut ring,
            "ops",
            1001,
            Some(1),
            false,
            false,
            true,
            Some("quiet"),
            t0,
        );
        push_recent_completion_ex_at(
            &mut ring,
            "ops",
            1002,
            Some(2),
            false,
            false,
            false,
            Some("hard boom"),
            t0,
        );
        push_recent_completion_ex_at(
            &mut ring,
            "ops",
            1003,
            Some(3),
            false,
            true,
            false,
            Some("ok reply"),
            t0,
        );

        assert!(!clear_stale_failure_in(&mut ring, 1002, t0 + 60));
        assert!(!clear_stale_failure_in(&mut ring, 1003, t0 + 60));
        assert!(clear_stale_failure_in(&mut ring, 1001, t0 + 60));
        assert!(!clear_stale_failure_in(&mut ring, 1001, t0 + 61));
        assert_eq!(ring.len(), 2);
        assert!(ring.iter().any(|r| r.channel_id == 1002 && !r.ok));
        assert!(ring.iter().any(|r| r.channel_id == 1003 && r.ok));

        // Backwards-compatible serde: missing defaults false; false omitted; true serialized.
        let legacy: RecentCompletionRecord = serde_json::from_value(json!({
            "owner_bot": "ops",
            "channel_id": 1002,
            "ok": false,
            "ended_epoch": t0
        }))
        .unwrap();
        assert!(!legacy.soft_stale);
        assert!(
            !serde_json::to_value(&legacy)
                .unwrap()
                .as_object()
                .unwrap()
                .contains_key("soft_stale")
        );
        let soft = RecentCompletionRecord {
            soft_stale: true,
            ..legacy
        };
        assert_eq!(serde_json::to_value(&soft).unwrap()["soft_stale"], true);
    }

    #[test]
    fn render_cockpit_v2_renders_three_state_icons_and_soft_stale_fallbacks() {
        let t0 = 1_700_000_000i64;
        let snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 1,
            bots_total: 1,
            recent_completions: vec![
                CockpitRecentItem {
                    owner_bot: "ops".to_owned(),
                    owner_display: "Ops".to_owned(),
                    channel_id: 301,
                    message_id: Some(901),
                    is_clone: false,
                    ok: true,
                    soft_stale: false,
                    ended_epoch: t0,
                    summary: None,
                    node_label: None,
                },
                CockpitRecentItem {
                    owner_bot: "ops".to_owned(),
                    owner_display: "Ops".to_owned(),
                    channel_id: 302,
                    message_id: Some(902),
                    is_clone: false,
                    ok: false,
                    soft_stale: true,
                    ended_epoch: t0 + 1,
                    summary: None,
                    node_label: None,
                },
                CockpitRecentItem {
                    owner_bot: "ops".to_owned(),
                    owner_display: "Ops".to_owned(),
                    channel_id: 303,
                    message_id: None,
                    is_clone: false,
                    ok: false,
                    soft_stale: true,
                    ended_epoch: t0 + 2,
                    summary: None,
                    node_label: None,
                },
                CockpitRecentItem {
                    owner_bot: "ops".to_owned(),
                    owner_display: "Ops".to_owned(),
                    channel_id: 304,
                    message_id: Some(904),
                    is_clone: false,
                    ok: false,
                    soft_stale: false,
                    ended_epoch: t0 + 3,
                    summary: None,
                    node_label: None,
                },
            ],
            ..CockpitSnapshot::default()
        };
        let zh = render_cockpit_v2(&snap, Locale::ZhCn, None).to_string();
        assert!(zh.contains("✅ <#301> · [查看回复]("));
        assert!(zh.contains("⚠️ <#302> · [查看状态]("));
        assert!(zh.contains("⚠️ <#303> · 观察超时 ·"));
        assert!(zh.contains("❌ <#304> · [查看异常]("));

        let en = render_cockpit_v2(&snap, Locale::En, None).to_string();
        assert!(en.contains("✅ <#301> · [View reply]("));
        assert!(en.contains("⚠️ <#302> · [View status]("));
        assert!(en.contains("⚠️ <#303> · Timed out quietly ·"));
        assert!(en.contains("❌ <#304> · [View error]("));
    }

    #[test]
    fn cockpit_keeps_single_node_unchanged_and_partitions_same_owner_nodes() {
        let single = CockpitSnapshot {
            guild_id: 3,
            bots_online: 2,
            bots_total: 2,
            federation_enabled: false,
            federation_listener_bound: true,
            ..CockpitSnapshot::default()
        };
        let single_text = render_cockpit_v2(&single, Locale::En, None).to_string();
        assert!(!single_text.contains("**Local**"));
        assert!(single_text.contains("All assistants idle."));
        assert!(!single_text.contains("Federation"));

        let multi = CockpitSnapshot {
            guild_id: 3,
            bots_online: 2,
            bots_total: 2,
            federation_enabled: true,
            federation_listener_bound: true,
            same_owner_nodes: vec![
                CockpitSameOwnerNode {
                    node_id: "workstation".to_owned(),
                    display_label: String::new(),
                    reachable: true,
                    healthy: true,
                    version: "0.18.0".to_owned(),
                    bots_online: 1,
                    bots_total: 1,
                    active_routes: vec![CockpitRemoteRunningRoute {
                        channel_id: 501,
                        display_name: "Ops".to_owned(),
                        model_label: "gemini-4-neon-high".to_owned(),
                    }],
                    active_clones: vec![CockpitRemoteRunningClone {
                        thread_id: 601,
                        name: "Fix".to_owned(),
                        engine: "agy".to_owned(),
                    }],
                    running_groups: Vec::new(),
                    pending_ask_count: 1,
                    pending_asks: Vec::new(),
                    recent_completions: Vec::new(),
                    offline_waiters_count: 0,
                    degraded_lanes_count: 0,
                    idle_groups: Vec::new(),
                    topology_conflict: None,
                    error: None,
                },
                CockpitSameOwnerNode {
                    node_id: "standby".to_owned(),
                    display_label: String::new(),
                    reachable: false,
                    healthy: false,
                    version: String::new(),
                    bots_online: 0,
                    bots_total: 0,
                    active_routes: Vec::new(),
                    active_clones: Vec::new(),
                    running_groups: Vec::new(),
                    pending_ask_count: 0,
                    pending_asks: Vec::new(),
                    recent_completions: Vec::new(),
                    offline_waiters_count: 0,
                    degraded_lanes_count: 0,
                    idle_groups: Vec::new(),
                    topology_conflict: None,
                    error: Some("tunnel_disconnected".to_owned()),
                },
            ],
            remote_nodes: vec![CockpitRemoteNode {
                node_id: "partner-mac".to_owned(),
                reachable: true,
                healthy: true,
                version: "0.18.0".to_owned(),
                bots_online: 1,
                bots_total: 1,
                desktop_online: 1,
                desktop_total: 1,
                active_routes: 0,
                active_clones: 0,
                active_count: 0,
                pending_ask_count: 0,
                offline_waiters_count: 0,
                api_retry_waiters_count: 0,
                degraded_lanes_count: 0,
                error: None,
            }],
            ..CockpitSnapshot::default()
        };
        let multi_text = render_cockpit_v2(&multi, Locale::En, None).to_string();
        assert!(multi_text.contains("**Local**"));
        assert!(multi_text.contains("**workstation**"));
        assert!(multi_text.contains("<#501>"));
        assert!(multi_text.contains("<#601>"));
        assert!(multi_text.contains("**standby**"));
        assert!(multi_text.contains("tunnel_disconnected"));
        // CrossOwnerPeer stays in the collapsed Federation drawer (`1003`).
        assert!(multi_text.contains("Federation (1)"));
        assert!(multi_text.contains("partner-mac"));
    }

    #[test]
    fn resolve_record_owner_with_clones_normalizes_active_proxy_and_drops_archived() {
        use crate::daemon::clone::CloneRecord;
        use crate::daemon::engines::ActiveEngine;

        let dir = temp_dir("resolve-owner");
        let clones = CloneRegistry::open(&dir.join("state")).unwrap();
        let make_clone = |id: &str, tid: u64, status: CloneStatus, domain: &str| CloneRecord {
            clone_id: id.to_owned(),
            owner_bot: "ops".to_owned(),
            parent_channel: 100,
            thread_id: tid,
            name: format!("Clone {id}"),
            engine: ActiveEngine::Codex,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: domain.to_owned(),
            status,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: 100,
            archived_epoch: (status == CloneStatus::Archived).then_some(200),
            watermark: 0,
            desktop_actor: Some("proxy-worker".to_owned()),
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::All,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        clones
            .insert(make_clone(
                "c-active-proxy",
                701,
                CloneStatus::Active,
                "personal",
            ))
            .unwrap();
        clones
            .insert(make_clone(
                "c-archived-proxy",
                702,
                CloneStatus::Archived,
                "personal",
            ))
            .unwrap();
        clones
            .insert(make_clone(
                "c-restricted-proxy",
                703,
                CloneStatus::Active,
                "family_restricted",
            ))
            .unwrap();

        assert_eq!(
            resolve_record_owner_with_clones(Some(&clones), "proxy-worker", 701, false),
            Some(("ops".to_owned(), true))
        );
        assert_eq!(
            resolve_record_owner_with_clones(Some(&clones), "proxy-worker", 702, false),
            None
        );
        assert_eq!(
            resolve_record_owner_with_clones(Some(&clones), "proxy-worker", 703, false),
            None
        );
        assert_eq!(
            resolve_record_owner_with_clones(Some(&clones), "ops", 100, false),
            Some(("ops".to_owned(), false))
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_and_collect_recent_items_purges_archived_disabled_and_normalizes_proxy() {
        use crate::daemon::clone::CloneRecord;
        use crate::daemon::engines::ActiveEngine;

        let dir = temp_dir("prune-self-heal");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "ops", "bot": 40, "display_name": "Ops", "keychain_service": "s", "keychain_account": "a"}
            ],
            "routes": [
                {
                    "lane_key": "ops-solo",
                    "channel": 100,
                    "bot_actor": "ops",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-ops"),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "workspace_root": dir
                    }
                }
            ],
            "local_peers": [
                {
                    "actor_key": "proxy-disabled",
                    "enabled": false,
                    "queue_dir": dir.join("q-disabled"),
                    "conversation": "22222222-2222-3333-4444-555555555555"
                },
                {
                    "actor_key": "proxy-active",
                    "enabled": true,
                    "queue_dir": dir.join("q-active"),
                    "conversation": "33333333-2222-3333-4444-555555555555"
                }
            ]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let clones = CloneRegistry::open(&dir.join("state")).unwrap();
        let make_clone = |id: &str, tid: u64, actor: &str, status: CloneStatus| CloneRecord {
            clone_id: id.to_owned(),
            owner_bot: "ops".to_owned(),
            parent_channel: 100,
            thread_id: tid,
            name: format!("Clone {id}"),
            engine: ActiveEngine::Codex,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: dir.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: 100,
            archived_epoch: (status == CloneStatus::Archived).then_some(200),
            watermark: 0,
            desktop_actor: Some(actor.to_owned()),
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::All,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        };
        clones
            .insert(make_clone(
                "c-archived-proxy",
                801,
                "proxy-disabled",
                CloneStatus::Archived,
            ))
            .unwrap();
        clones
            .insert(make_clone(
                "c-active-proxy",
                802,
                "proxy-active",
                CloneStatus::Active,
            ))
            .unwrap();
        clones
            .insert(make_clone(
                "c-disabled-peer",
                803,
                "proxy-disabled",
                CloneStatus::Active,
            ))
            .unwrap();

        let t0 = 1_700_000_000i64;
        let mut ring = VecDeque::from([
            // (a) Archived desktop-proxy clone recorded under desktop_actor + is_clone=false.
            RecentCompletionRecord {
                owner_bot: "proxy-disabled".to_owned(),
                channel_id: 801,
                message_id: Some(11),
                is_clone: false,
                ok: false,
                soft_stale: true,
                ended_epoch: t0,
                summary: None,
            },
            // (b) Active desktop-proxy clone recorded under desktop_actor + is_clone=false.
            RecentCompletionRecord {
                owner_bot: "proxy-active".to_owned(),
                channel_id: 802,
                message_id: Some(12),
                is_clone: false,
                ok: false,
                soft_stale: true,
                ended_epoch: t0 + 1,
                summary: Some("waiting".to_owned()),
            },
            // (c) Active desktop-proxy clone whose local_peer is disabled.
            RecentCompletionRecord {
                owner_bot: "ops".to_owned(),
                channel_id: 803,
                message_id: Some(13),
                is_clone: true,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 2,
                summary: Some("stale".to_owned()),
            },
            // (d) Orphaned is_clone=true record missing from CloneRegistry.
            RecentCompletionRecord {
                owner_bot: "ops".to_owned(),
                channel_id: 804,
                message_id: Some(14),
                is_clone: true,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 3,
                summary: None,
            },
            // (e) Healthy main-bot record.
            RecentCompletionRecord {
                owner_bot: "ops".to_owned(),
                channel_id: 100,
                message_id: Some(15),
                is_clone: false,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 4,
                summary: Some("ready".to_owned()),
            },
        ]);

        let (items, mutated) =
            prune_and_collect_recent_items_from_ring(&mut ring, &daemon, &clones, t0 + 60);
        assert!(mutated);
        assert_eq!(ring.len(), 2);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].channel_id, 802);
        assert_eq!(items[0].owner_bot, "ops");
        assert!(items[0].is_clone);
        assert_eq!(ring[0].owner_bot, "ops");
        assert!(ring[0].is_clone);
        assert_eq!(items[1].channel_id, 100);
        assert_eq!(items[1].owner_bot, "ops");
        assert!(!items[1].is_clone);

        // Second pass over normalized ring reports mutated == false.
        let (items2, mutated2) =
            prune_and_collect_recent_items_from_ring(&mut ring, &daemon, &clones, t0 + 61);
        assert!(!mutated2);
        assert_eq!(items2, items);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn refresh_existing_recent_completion_updates_only_ok_and_clears_soft_stale() {
        let t0 = 1_700_000_000i64;
        let mut ring = VecDeque::new();

        // Empty channel stays empty.
        assert!(!refresh_existing_recent_completion_in(
            &mut ring,
            "ops",
            9101,
            Some(1),
            false,
            Some("handback"),
            t0,
        ));
        assert!(ring.is_empty());

        // soft_stale channel clears without inserting a new entry.
        push_recent_completion_ex_at(
            &mut ring,
            "ops",
            9102,
            Some(2),
            false,
            false,
            true,
            Some("timeout"),
            t0,
        );
        assert!(refresh_existing_recent_completion_in(
            &mut ring,
            "ops",
            9102,
            Some(3),
            false,
            Some("recovered"),
            t0 + 10,
        ));
        assert!(ring.is_empty());

        // Hard error channel is preserved untouched.
        push_recent_completion_ex_at(
            &mut ring,
            "ops",
            9103,
            Some(4),
            false,
            false,
            false,
            Some("hard failure"),
            t0,
        );
        assert!(!refresh_existing_recent_completion_in(
            &mut ring,
            "ops",
            9103,
            Some(5),
            false,
            Some("later handback"),
            t0 + 20,
        ));
        assert_eq!(ring.len(), 1);
        assert_eq!(ring[0].message_id, Some(4));
        assert!(!ring[0].ok);

        // Existing ok=true channel refreshes in-place.
        push_recent_completion_ex_at(
            &mut ring,
            "ops",
            9104,
            Some(6),
            false,
            true,
            false,
            Some("old reply"),
            t0,
        );
        assert!(refresh_existing_recent_completion_in(
            &mut ring,
            "ops",
            9104,
            Some(7),
            false,
            Some("final handback"),
            t0 + 30,
        ));
        assert_eq!(ring.len(), 2);
        let updated = ring.iter().find(|r| r.channel_id == 9104).unwrap();
        assert_eq!(updated.message_id, Some(7));
        assert!(updated.ok);
        assert_eq!(updated.summary.as_deref(), Some("final handback"));
    }

    #[test]
    fn cockpit_multinode_idle_overview_groups_same_owner_nodes_and_excludes_cross_owner() {
        let mut snap = CockpitSnapshot {
            guild_id: 3,
            bots_online: 1,
            bots_total: 1,
            federation_enabled: true,
            federation_listener_bound: true,
            idle_groups: vec![CockpitIdleGroup {
                owner_bot: "local-ops".to_owned(),
                owner_display: "Local Ops".to_owned(),
                main_channel_id: Some(101),
                owner_online: true,
                main_busy: false,
                idle_clones: Vec::new(),
            }],
            same_owner_nodes: vec![CockpitSameOwnerNode {
                node_id: "node-win".to_owned(),
                display_label: String::new(),
                reachable: true,
                healthy: true,
                version: "0.20.5".to_owned(),
                bots_online: 1,
                bots_total: 1,
                active_routes: Vec::new(),
                active_clones: Vec::new(),
                running_groups: Vec::new(),
                pending_ask_count: 0,
                pending_asks: Vec::new(),
                recent_completions: Vec::new(),
                offline_waiters_count: 0,
                degraded_lanes_count: 0,
                idle_groups: vec![CockpitIdleGroup {
                    owner_bot: "win-ops".to_owned(),
                    owner_display: "Win Ops".to_owned(),
                    main_channel_id: Some(202),
                    owner_online: true,
                    main_busy: false,
                    idle_clones: vec![CockpitIdleClone {
                        clone_id: "c-win-1".to_owned(),
                        thread_id: 303,
                    }],
                }],
                topology_conflict: None,
                error: None,
            }],
            remote_nodes: vec![CockpitRemoteNode {
                node_id: "partner-mac".to_owned(),
                reachable: true,
                healthy: true,
                version: "0.20.5".to_owned(),
                bots_online: 1,
                bots_total: 1,
                desktop_online: 1,
                desktop_total: 1,
                active_routes: 0,
                active_clones: 0,
                active_count: 0,
                pending_ask_count: 0,
                offline_waiters_count: 0,
                api_retry_waiters_count: 0,
                degraded_lanes_count: 0,
                error: None,
            }],
            ..CockpitSnapshot::default()
        };

        let card = render_cockpit_v2(&snap, Locale::ZhCn, None);
        assert!(components_v2::count_v2_components(&card) <= components_v2::MAX_V2_COMPONENTS);
        assert!(test_total_v2_text_chars(&card) < 4000);
        let s = card.to_string();
        assert!(s.contains("空闲总览（2 主 · 1 分身）"), "{s}");
        assert!(s.contains("按节点与主频道聚合"), "{s}");
        assert!(s.contains("🖥️ **本机节点**"), "{s}");
        assert!(s.contains("🖥️ **node-win**"), "{s}");
        assert!(s.contains("<#101>"), "{s}");
        assert!(s.contains("<#202>"), "{s}");
        assert!(s.contains("<#303>"), "{s}");
        assert!(s.contains("node-win:win-ops"), "{s}");

        // Cross-owner partner node must never appear inside the Idle Overview drawer (id=1002).
        let idle_drawer = card[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["id"].as_u64() == Some(1002))
            .unwrap()
            .to_string();
        assert!(!idle_drawer.contains("partner-mac"), "{idle_drawer}");

        // Single-node mode keeps compact single-node copy unchanged.
        snap.same_owner_nodes.clear();
        let single_idle = render_cockpit_v2(&snap, Locale::ZhCn, None)[0]["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["id"].as_u64() == Some(1002))
            .unwrap()
            .to_string();
        assert!(single_idle.contains("空闲总览（1 主 · 0 分身）"));
        assert!(!single_idle.contains("🖥️ **本机节点**"));

        // Remote ephemeral browser reads directly from TopologyRegistry.
        let dir = temp_dir("remote-idle-ephemeral");
        let cfg_doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "local-ops", "bot": 10, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "local-ops-solo",
                "channel": 101,
                "bot_actor": "local-ops",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": dir.join("q"), "conversation": "11111111-2222-3333-4444-555555555555"}
            }],
            "federation": {
                "enabled": true,
                "node_id": "hub",
                "listen_addr": "127.0.0.1:0",
                "nodes": [{
                    "node_id": "node-win",
                    "trust_tier": "same_owner",
                    "secret_env": "BB_TEST_SECRET",
                    "allowed_trust_domains": ["personal"]
                }]
            }
        });
        let cfg: crate::daemon_config::DaemonConfig = serde_json::from_value(cfg_doc).unwrap();
        let daemon = ValidatedDaemon::compile(cfg).unwrap();
        let clones = CloneRegistry::open(&dir.join("state")).unwrap();
        let fed = super::super::federation::FederationManager::open_with_config(
            daemon.config.federation.clone().unwrap(),
            &daemon.config.state_dir,
            BTreeMap::from([("node-win".to_owned(), b"test-secret-bytes-123456".to_vec())]),
        )
        .unwrap();
        let node_cfg = fed.same_owner_nodes()[0].clone();
        fed.topology
            .register_snapshot(
                &daemon,
                &clones,
                &node_cfg,
                crate::daemon::federation::control::NodeTopologySnapshot {
                    node_id: "node-win".to_owned(),
                    display_name: None,
                    version: "0.20.5".to_owned(),
                    bots: vec![crate::daemon::federation::control::RemoteBotSummary {
                        actor_key: "win-ops".to_owned(),
                        bot_id: 22,
                        display_name: "Win Ops".to_owned(),
                        online: true,
                    }],
                    routes: Vec::new(),
                    clones: vec![
                        crate::daemon::federation::control::RemoteCloneSummary {
                            clone_id: "c-win-1".to_owned(),
                            name: "Triage".to_owned(),
                            owner_bot: "win-ops".to_owned(),
                            thread_id: 303,
                            parent_channel: 202,
                            trust_domain: "personal".to_owned(),
                            engine: "agy".to_owned(),
                            is_desktop_proxy: false,
                            in_flight: false,
                            started_epoch: None,
                            stage_note: None,
                            badge_label: None,
                        },
                        crate::daemon::federation::control::RemoteCloneSummary {
                            clone_id: "c-win-busy".to_owned(),
                            name: "Busy".to_owned(),
                            owner_bot: "win-ops".to_owned(),
                            thread_id: 304,
                            parent_channel: 202,
                            trust_domain: "personal".to_owned(),
                            engine: "agy".to_owned(),
                            is_desktop_proxy: false,
                            in_flight: true,
                            started_epoch: None,
                            stage_note: None,
                            badge_label: None,
                        },
                    ],
                    active_routes: 0,
                    active_clones: 1,
                    pending_ask_count: 0,
                    pending_asks: Vec::new(),
                    recent_completions: Vec::new(),
                    offline_waiters_count: 0,
                    degraded_lanes_count: 0,
                    updated_epoch: 100,
                },
            )
            .unwrap();
        let ephem = render_idle_clones_ephemeral_with_federation(
            &daemon,
            &clones,
            None,
            None,
            Some(&fed),
            "node-win:win-ops",
            Locale::ZhCn,
        );
        assert!(ephem.contains("node-win"), "{ephem}");
        assert!(ephem.contains("<#303>"), "{ephem}");
        assert!(ephem.contains("Triage"), "{ephem}");
        assert!(!ephem.contains("<#304>"), "{ephem}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn multinode_cockpit_merges_friendly_names_asks_completions_running_tree_and_node_drilldown() {
        let t0 = 1_700_000_000i64;
        // Single-node omits node drill-down buttons.
        let single = CockpitSnapshot {
            guild_id: 3,
            local_node_label: "🏠 Home Hub".to_owned(),
            bots_online: 2,
            bots_total: 2,
            ..CockpitSnapshot::default()
        };
        assert!(
            !render_cockpit_v2(&single, Locale::ZhCn, None)
                .to_string()
                .contains("bb:cockpit_node:")
        );

        let multi = CockpitSnapshot {
            guild_id: 3,
            local_node_label: "🏠 Home Hub".to_owned(),
            bots_online: 2,
            bots_total: 2,
            running_groups: vec![CockpitRunningGroup {
                owner_bot: "local-main".to_owned(),
                owner_display: "Main".to_owned(),
                main_channel_id: Some(101),
                owner_online: true,
                main_running: true,
                main_started_epoch: Some(t0),
                main_note: Some("Orchestrator (Neon) · High".to_owned()),
                active_clones: Vec::new(),
            }],
            pending_asks: vec![CockpitAttentionAsk {
                ask: PendingAskSummary {
                    channel_id: 101,
                    message_id: Some(901),
                    actor: "local-main".to_owned(),
                    title: "Local Approve".to_owned(),
                    danger: false,
                    expires_epoch: t0 + 600,
                },
                owner_display: "Main".to_owned(),
                is_clone: false,
                node_label: None,
            }],
            recent_completions: vec![CockpitRecentItem {
                owner_bot: "local-main".to_owned(),
                owner_display: "Main".to_owned(),
                channel_id: 101,
                message_id: Some(801),
                is_clone: false,
                ok: true,
                soft_stale: false,
                ended_epoch: t0 + 10,
                summary: Some("Local done".to_owned()),
                node_label: None,
            }],
            idle_groups: vec![CockpitIdleGroup {
                owner_bot: "local-ops".to_owned(),
                owner_display: "Local Ops".to_owned(),
                main_channel_id: Some(102),
                owner_online: true,
                main_busy: false,
                idle_clones: vec![CockpitIdleClone {
                    clone_id: "local-c1".to_owned(),
                    thread_id: 103,
                }],
            }],
            same_owner_nodes: vec![CockpitSameOwnerNode {
                node_id: "office-win".to_owned(),
                display_label: "🏢 Office PC".to_owned(),
                reachable: true,
                healthy: true,
                version: "0.23.5".to_owned(),
                bots_online: 1,
                bots_total: 1,
                active_routes: Vec::new(),
                active_clones: Vec::new(),
                running_groups: vec![CockpitRunningGroup {
                    owner_bot: "win-main".to_owned(),
                    owner_display: "Win Main".to_owned(),
                    main_channel_id: Some(201),
                    owner_online: true,
                    main_running: true,
                    main_started_epoch: Some(t0 + 5),
                    main_note: Some("Running build · Orchestrator (Neon)".to_owned()),
                    active_clones: vec![CockpitRunningClone {
                        clone_id: "win-c1".to_owned(),
                        thread_id: 202,
                        runtime_tag: "agy".to_owned(),
                        is_desktop_proxy: false,
                        started_epoch: Some(t0 + 20),
                        note: Some("Check tests · Gemini Neon · High".to_owned()),
                    }],
                }],
                pending_ask_count: 1,
                pending_asks: vec![CockpitAttentionAsk {
                    ask: PendingAskSummary {
                        channel_id: 202,
                        message_id: Some(902),
                        actor: "win-c1".to_owned(),
                        title: "Remote Confirm".to_owned(),
                        danger: true,
                        expires_epoch: t0 + 500,
                    },
                    owner_display: "Win Main".to_owned(),
                    is_clone: true,
                    node_label: Some("🏢 Office PC".to_owned()),
                }],
                recent_completions: vec![CockpitRecentItem {
                    owner_bot: "win-main".to_owned(),
                    owner_display: "Win Main".to_owned(),
                    channel_id: 201,
                    message_id: Some(802),
                    is_clone: false,
                    ok: true,
                    soft_stale: false,
                    ended_epoch: t0 + 25,
                    summary: Some("Remote finished".to_owned()),
                    node_label: Some("🏢 Office PC".to_owned()),
                }],
                offline_waiters_count: 0,
                degraded_lanes_count: 0,
                idle_groups: vec![CockpitIdleGroup {
                    owner_bot: "win-main".to_owned(),
                    owner_display: "Win Main".to_owned(),
                    main_channel_id: Some(201),
                    owner_online: true,
                    main_busy: true,
                    idle_clones: vec![CockpitIdleClone {
                        clone_id: "win-c2".to_owned(),
                        thread_id: 203,
                    }],
                }],
                topology_conflict: None,
                error: None,
            }],
            ..CockpitSnapshot::default()
        };

        let card = render_cockpit_v2(&multi, Locale::ZhCn, Some(t0 + 30));
        assert!(components_v2::count_v2_components(&card) <= components_v2::MAX_V2_COMPONENTS);
        assert!(test_total_v2_text_chars(&card) < 4000);
        let s = card.to_string();
        assert!(s.contains("在线 **3/3**"), "{s}");
        assert!(s.contains("运行 **3**"), "{s}");
        assert!(s.contains("待看 **2**"), "{s}");
        assert!(s.contains("🏠 **Home Hub**"), "{s}");
        assert!(s.contains("🏢 **Office PC**"), "{s}");
        assert!(!s.contains("🖥️ 🏠"), "{s}");
        assert!(!s.contains("🖥️ 🏢"), "{s}");
        assert!(s.contains("https://discord.com/channels/3/202/902"), "{s}");
        assert!(s.contains("https://discord.com/channels/3/201/802"), "{s}");
        assert!(
            s.contains("└ 🧬 <#202> · Check tests · Gemini Neon · High (agy) · <t:"),
            "{s}"
        );
        assert!(s.contains("bb:cockpit_node:local"), "{s}");
        assert!(s.contains("bb:cockpit_node:office-win"), "{s}");
        assert!(s.contains("bb:cockpit_clear_recent"), "{s}");

        // Idle clone select uses pure assistant name in `label` and node + count in `description`.
        let extract_browse_opts = |rendered: &Value| -> Vec<Value> {
            rendered[0]["components"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|c| c["type"] == 24)
                .filter_map(|c| c["items"].as_array())
                .flatten()
                .filter_map(|item| item["components"].as_array())
                .flatten()
                .filter_map(|row| row["components"].as_array())
                .flatten()
                .find(|c| c["custom_id"] == "bb:cockpit_browse_clones")
                .expect("missing bb:cockpit_browse_clones select")["options"]
                .as_array()
                .unwrap()
                .clone()
        };
        let zh_opts = extract_browse_opts(&card);
        assert_eq!(zh_opts.len(), 2);
        assert_eq!(zh_opts[0]["label"], "Local Ops");
        assert_eq!(zh_opts[0]["value"], "local-ops");
        assert_eq!(zh_opts[0]["description"], "🏠 Home Hub · 1 个空闲分身");
        assert_eq!(zh_opts[1]["label"], "Win Main");
        assert_eq!(zh_opts[1]["value"], "office-win:win-main");
        assert_eq!(zh_opts[1]["description"], "🏢 Office PC · 1 个空闲分身");

        let card_en = render_cockpit_v2(&multi, Locale::En, Some(t0 + 30));
        let en_opts = extract_browse_opts(&card_en);
        assert_eq!(en_opts[0]["label"], "Local Ops");
        assert_eq!(en_opts[0]["description"], "🏠 Home Hub · 1 idle clone");
        assert_eq!(en_opts[1]["label"], "Win Main");
        assert_eq!(en_opts[1]["description"], "🏢 Office PC · 1 idle clone");

        // Ephemeral drill-down cards for local, remote, and unknown nodes.
        let local_detail = render_cockpit_node_detail_v2(&multi, "local", Locale::ZhCn);
        assert!(
            components_v2::count_v2_components(&local_detail) <= components_v2::MAX_V2_COMPONENTS
        );
        assert!(test_total_v2_text_chars(&local_detail) < 4000);
        assert!(local_detail.to_string().contains("Local Approve"));

        let remote_detail = render_cockpit_node_detail_v2(&multi, "office-win", Locale::ZhCn);
        assert!(
            components_v2::count_v2_components(&remote_detail) <= components_v2::MAX_V2_COMPONENTS
        );
        assert!(test_total_v2_text_chars(&remote_detail) < 4000);
        let rs = remote_detail.to_string();
        assert!(rs.contains("🏢 Office PC"), "{rs}");
        assert!(rs.contains("Remote Confirm"), "{rs}");
        assert!(rs.contains("Remote finished"), "{rs}");
        assert!(rs.contains("<#202>"), "{rs}");
        assert!(rs.contains("<#203>"), "{rs}");

        let missing = render_cockpit_node_detail_v2(&multi, "missing-node", Locale::ZhCn);
        assert!(missing.to_string().contains("未找到节点"));

        // Verify remote clear watermark advances and resets cleanly.
        clear_remote_cleared_for_test();
        assert_eq!(remote_cleared_before("office-win"), 0);
        record_remote_recent_cleared(&["office-win".to_owned()], t0 + 50);
        assert_eq!(remote_cleared_before("office-win"), t0 + 50);
        clear_remote_cleared_for_test();
    }
}
