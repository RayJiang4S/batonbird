use super::super::clone::CloneRegistry;
use super::super::clone::CloneStatus;
use super::super::trace_observer::ActiveTraceRegistry;
use super::snapshot::{
    CockpitAttentionAsk, CockpitFaultItem, CockpitIdleGroup, CockpitRecentItem,
    CockpitRunningClone, CockpitRunningGroup, CockpitSameOwnerNode, CockpitSnapshot,
    clip_chars_with_ellipsis, resolve_clone_for_entry, sanitize_note,
};
use super::state::{join_lines_within_char_budget, sanitize_markdown_link_label};
use super::{
    COLOR_AMBER, COLOR_BLUE, COLOR_GREEN, COLOR_RED, INLINE_IDLE_CLONES_PER_OWNER_MAX,
    INLINE_IDLE_CLONES_TOTAL_MAX, MAX_BODY_CHARS, MAX_CLONES_PER_GROUP, MAX_EPHEMERAL_CLONES_CHARS,
    MAX_FED_CHARS, MAX_IDLE_CHARS, MAX_IDLE_OWNER_ROWS, MAX_NOTE_COLS, MAX_RECENT_CHARS,
    MAX_RECENT_COMPLETIONS, MAX_RECENT_SUMMARY_CHARS, MAX_RUNNING_GROUPS, MAX_SELECT_OPTIONS,
    MAX_TITLE_COLS, MAX_TOTAL_RUNNING_LINES,
};
use crate::components_v2;
use crate::components_v2::CollapsibleItem;
use crate::components_v2::enforce_component_budget;
use crate::daemon_config::ValidatedDaemon;
use crate::desktop_pull::DesktopHub;
use crate::i18n::Locale;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeSet;
use std::fs;

pub(super) fn snowflake_epoch_secs(id: u64) -> Option<i64> {
    if id < (1u64 << 32) {
        return None;
    }
    let ms = (id >> 22).saturating_add(1_420_070_400_000);
    Some((ms / 1000) as i64)
}

fn clone_last_active_epoch(rec: &super::super::clone::CloneRecord) -> i64 {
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
    federation: Option<&super::super::federation::FederationManager>,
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

    let mut idle: Vec<(i64, super::super::clone::CloneRecord)> = clones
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

pub(super) fn format_friendly_remote_model_label(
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
    if let Some(pretty) = super::super::model_badge::format_agy_badge_model(raw, None)
        && pretty != raw.to_ascii_lowercase()
    {
        return Some(pretty);
    }
    sanitize_note(raw, 36)
}

pub(super) fn combine_stage_and_model_note(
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
