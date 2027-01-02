use super::super::clone::CloneRegistry;
use super::super::clone::CloneStatus;
use super::snapshot::{CockpitRecentItem, clip_chars_with_ellipsis, sanitize_note};
use super::{
    COCKPIT_STATE_FILE, MAX_RECENT_COMPLETIONS, MAX_RECENT_SUMMARY_CHARS,
    RECENT_COMPLETION_TTL_SECS,
};
use crate::daemon_config::RouteSurfaceSpec;
use crate::daemon_config::ValidatedDaemon;
use crate::i18n::Locale;
use crate::lane_runtime::Result;
use crate::lane_runtime::ensure_private_dir;
use crate::live_trace::now_epoch_secs;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::fs;
use std::num::NonZeroU64 as Id;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::OnceLock;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct RecentCompletionRecord {
    pub(super) owner_bot: String,
    pub(super) channel_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) message_id: Option<u64>,
    #[serde(default)]
    pub(super) is_clone: bool,
    #[serde(default = "default_recent_ok")]
    pub(super) ok: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub(super) soft_stale: bool,
    pub(super) ended_epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) summary: Option<String>,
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

pub(super) fn recent_completions_ring() -> &'static Mutex<VecDeque<RecentCompletionRecord>> {
    RECENT_COMPLETIONS.get_or_init(|| Mutex::new(VecDeque::new()))
}

fn global_store_slot() -> &'static Mutex<Option<Arc<CockpitStateStore>>> {
    COCKPIT_STORE.get_or_init(|| Mutex::new(None))
}

fn global_clones_slot() -> &'static Mutex<Option<Arc<CloneRegistry>>> {
    COCKPIT_CLONES.get_or_init(|| Mutex::new(None))
}

pub(super) fn bind_global_store(store: Arc<CockpitStateStore>) {
    if let Ok(mut slot) = global_store_slot().lock() {
        *slot = Some(store);
    }
}

pub(super) fn bind_global_clones(clones: Arc<CloneRegistry>) {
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

pub(super) fn resolve_record_owner_with_clones(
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

pub(super) fn persist_global_recent(items: &[RecentCompletionRecord]) {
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
pub(super) fn join_lines_within_char_budget(
    lines: &[String],
    budget: usize,
    locale: Locale,
) -> String {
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
pub(super) fn push_recent_completion_ex_at(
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
pub(super) fn push_recent_completion_at(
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

pub(super) fn clear_stale_failure_in(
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

pub(super) fn mark_channel_seen_in(
    ring: &mut VecDeque<RecentCompletionRecord>,
    channel_id: u64,
    now_epoch: i64,
) -> bool {
    let cutoff = now_epoch.saturating_sub(RECENT_COMPLETION_TTL_SECS);
    let before = ring.len();
    ring.retain(|r| r.ended_epoch > cutoff && r.channel_id != channel_id);
    ring.len() != before
}

pub(super) fn clear_recent_in(ring: &mut VecDeque<RecentCompletionRecord>) -> bool {
    if ring.is_empty() {
        return false;
    }
    ring.clear();
    true
}

#[allow(clippy::too_many_arguments)]
pub(super) fn refresh_existing_recent_completion_in(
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

pub(super) fn prune_and_collect_recent_items_from_ring(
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

pub(super) fn record_remote_recent_cleared(node_ids: &[String], epoch: i64) {
    if let Ok(mut map) = remote_cleared_map().lock() {
        for nid in node_ids {
            let entry = map.entry(nid.clone()).or_insert(0);
            if epoch > *entry {
                *entry = epoch;
            }
        }
    }
}

pub(super) fn remote_cleared_before(node_id: &str) -> i64 {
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
pub(super) struct CockpitSignalState {
    pub(super) dirty_gen: u64,
    pub(super) force_gen: u64,
}

static COCKPIT_SIGNAL: OnceLock<(Mutex<CockpitSignalState>, Condvar)> = OnceLock::new();

pub(super) fn signal_pair() -> &'static (Mutex<CockpitSignalState>, Condvar) {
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

    pub(super) fn recent_completions(&self) -> Vec<RecentCompletionRecord> {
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

    pub(super) fn set_recent_completions(&self, items: &[RecentCompletionRecord]) -> Result<()> {
        let mut st = self.state.lock().map_err(|_| "cockpit_state_lock")?;
        st.recent_completions = items.to_vec();
        self.save_locked(&mut st)
    }

    pub(super) fn set_recent_and_change_epoch(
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
