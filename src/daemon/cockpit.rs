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
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    num::NonZeroU64 as Id,
    os::unix::fs::OpenOptionsExt,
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
const COLOR_RED: u32 = 0xE74C3C;
const MAX_RUNNING_ROWS: usize = 12;
const MAX_IDLE_ROWS: usize = 12;
const MAX_NOTE_COLS: usize = 48;
const MAX_TITLE_COLS: usize = 56;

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

    pub(crate) fn set_message_id(&self, msg_id: Option<u64>) -> Result<()> {
        let mut st = self.state.lock().map_err(|_| "cockpit_state_lock")?;
        st.version = 1;
        st.channel_id = self.channel_id;
        st.message_id = msg_id;
        st.updated_epoch = now_epoch_secs();
        let parent = self.path.parent().ok_or("cockpit_state_path")?;
        ensure_private_dir(parent)?;
        let tmp = parent.join(format!(".cockpit-{}.tmp", std::process::id()));
        let bytes = serde_json::to_vec_pretty(&*st).map_err(|_| "cockpit_state_encode")?;
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|_| "cockpit_state_write")?;
            f.write_all(&bytes).map_err(|_| "cockpit_state_write")?;
            f.write_all(b"\n").map_err(|_| "cockpit_state_write")?;
            f.sync_all().map_err(|_| "cockpit_state_write")?;
        }
        fs::rename(&tmp, &self.path).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            "cockpit_state_rename"
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRunningItem {
    pub(crate) label: String,
    pub(crate) channel_id: u64,
    pub(crate) started_epoch: Option<i64>,
    pub(crate) note: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitIdleItem {
    pub(crate) label: String,
    pub(crate) channel_id: u64,
    pub(crate) online: bool,
    pub(crate) is_clone: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CockpitRemoteNode {
    pub(crate) node_id: String,
    pub(crate) reachable: bool,
    pub(crate) healthy: bool,
    pub(crate) bots_online: u64,
    pub(crate) bots_total: u64,
    pub(crate) desktop_online: u64,
    pub(crate) desktop_total: u64,
    pub(crate) active_count: u64,
    pub(crate) pending_ask_count: u64,
    pub(crate) active_actors: Vec<String>,
    pub(crate) error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CockpitSnapshot {
    pub(crate) guild_id: u64,
    pub(crate) bots_online: usize,
    pub(crate) bots_total: usize,
    pub(crate) running: Vec<CockpitRunningItem>,
    pub(crate) pending_asks: Vec<PendingAskSummary>,
    pub(crate) offline_waiters: Vec<String>,
    pub(crate) degraded_lanes: Vec<String>,
    pub(crate) idle_items: Vec<CockpitIdleItem>,
    pub(crate) federation_enabled: bool,
    pub(crate) federation_listener_bound: bool,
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
    let (_, in_flight_lanes, in_flight_clones, desktop_in_flight) =
        telemetry.active_work_summary(daemon, clones, hub);
    let ops = collect_operational_health_with_work(
        daemon,
        hub,
        telemetry,
        Some(clones),
        Some(ask_store),
        Some(trace_registry),
    );
    let pending_asks = ask_store.list_pending(now);

    let mut running_map: BTreeMap<(u64, String), CockpitRunningItem> = BTreeMap::new();
    let mut busy_channels: BTreeSet<u64> = BTreeSet::new();

    for entry in trace_registry.list() {
        if entry.channel_id == 0 {
            continue;
        }
        let label = clones
            .get(&entry.actor_key)
            .map(|c| c.name)
            .unwrap_or_else(|| daemon.actor_display_name(&entry.actor_key));
        let note = entry
            .header_note
            .as_deref()
            .and_then(|n| sanitize_note(n, MAX_NOTE_COLS));
        busy_channels.insert(entry.channel_id);
        running_map.insert(
            (entry.channel_id, entry.actor_key),
            CockpitRunningItem {
                label,
                channel_id: entry.channel_id,
                started_epoch: (entry.started_epoch > 0).then_some(entry.started_epoch),
                note,
            },
        );
    }

    for lane_key in in_flight_lanes {
        if let Some(route) = daemon.routes.iter().find(|r| r.spec.lane_key == lane_key) {
            let ch = route.spec.channel.get();
            busy_channels.insert(ch);
            running_map
                .entry((ch, route.bot.actor_key.clone()))
                .or_insert_with(|| CockpitRunningItem {
                    label: daemon.actor_display_name(&route.bot.actor_key),
                    channel_id: ch,
                    started_epoch: None,
                    note: None,
                });
        }
    }

    for cid in in_flight_clones {
        if let Some(rec) = clones.get(&cid) {
            busy_channels.insert(rec.thread_id);
            running_map
                .entry((rec.thread_id, cid))
                .or_insert_with(|| CockpitRunningItem {
                    label: rec.name,
                    channel_id: rec.thread_id,
                    started_epoch: None,
                    note: None,
                });
        }
    }

    for bot in desktop_in_flight {
        if let Some(route) = daemon.routes.iter().find(|r| {
            r.spec.mode.is_live()
                && r.bot.actor_key == bot
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
        }) {
            let ch = route.spec.channel.get();
            busy_channels.insert(ch);
            running_map
                .entry((ch, bot.clone()))
                .or_insert_with(|| CockpitRunningItem {
                    label: daemon.actor_display_name(&bot),
                    channel_id: ch,
                    started_epoch: None,
                    note: None,
                });
        }
    }

    let running: Vec<CockpitRunningItem> = running_map.into_values().collect();
    let bot_online_map: BTreeMap<String, bool> = {
        let snap = telemetry.snapshot(daemon, hub, &daemon.resolved_desktop_socket());
        snap["bots"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|b| {
                        Some((
                            b["actor"].as_str()?.to_owned(),
                            b["online"].as_bool().unwrap_or(false),
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default()
    };

    let mut idle_items = Vec::new();
    let mut seen_idle_ch = BTreeSet::new();
    for route in &daemon.routes {
        if !route.spec.mode.is_live()
            || !matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
        {
            continue;
        }
        let ch = route.spec.channel.get();
        if busy_channels.contains(&ch) || !seen_idle_ch.insert(ch) {
            continue;
        }
        idle_items.push(CockpitIdleItem {
            label: daemon.actor_display_name(&route.bot.actor_key),
            channel_id: ch,
            online: bot_online_map
                .get(&route.bot.actor_key)
                .copied()
                .unwrap_or(false),
            is_clone: false,
        });
    }
    for rec in clones.list(None, false) {
        if rec.status != CloneStatus::Active || busy_channels.contains(&rec.thread_id) {
            continue;
        }
        if !seen_idle_ch.insert(rec.thread_id) {
            continue;
        }
        idle_items.push(CockpitIdleItem {
            label: rec.name,
            channel_id: rec.thread_id,
            online: bot_online_map.get(&rec.owner_bot).copied().unwrap_or(true),
            is_clone: true,
        });
    }

    let mut federation_enabled = false;
    let mut federation_listener_bound = true;
    let mut remote_nodes = Vec::new();
    if include_federation && let Some(fed) = federation {
        let sum = fed.cached_status_summary();
        federation_enabled = sum["enabled"].as_bool().unwrap_or(false);
        federation_listener_bound = sum["listener_bound"].as_bool().unwrap_or(true);
        if let Some(arr) = sum["nodes"].as_array() {
            for n in arr {
                let Some(node_id) = n["node_id"].as_str() else {
                    continue;
                };
                remote_nodes.push(CockpitRemoteNode {
                    node_id: node_id.to_owned(),
                    reachable: n["reachable"].as_bool().unwrap_or(false),
                    healthy: n["healthy"].as_bool().unwrap_or(false),
                    bots_online: n["bots_online"].as_u64().unwrap_or(0),
                    bots_total: n["bots_total"].as_u64().unwrap_or(0),
                    desktop_online: n["desktop_waiters_online"].as_u64().unwrap_or(0),
                    desktop_total: n["desktop_waiters_total"].as_u64().unwrap_or(0),
                    active_count: n["active_count"].as_u64().unwrap_or(0),
                    pending_ask_count: n["pending_ask_count"].as_u64().unwrap_or(0),
                    active_actors: n["active_actors"]
                        .as_array()
                        .map(|xs| {
                            xs.iter()
                                .filter_map(|v| v.as_str().map(str::to_owned))
                                .take(8)
                                .collect()
                        })
                        .unwrap_or_default(),
                    error: n["error"].as_str().map(str::to_owned),
                });
            }
        }
    }

    CockpitSnapshot {
        guild_id: daemon.config.guild.get(),
        bots_online,
        bots_total,
        running,
        pending_asks,
        offline_waiters: ops.offline_waiters,
        degraded_lanes: ops.degraded_lanes,
        idle_items,
        federation_enabled,
        federation_listener_bound,
        remote_nodes,
    }
}

/// Render the single-message Components V2 Live Cockpit card (strictly `<= 40`
/// components and `< 4000` characters).
pub(crate) fn render_cockpit_v2(
    snap: &CockpitSnapshot,
    locale: Locale,
    manual_refreshed_epoch: Option<i64>,
) -> Value {
    let remote_active_total: usize = snap
        .remote_nodes
        .iter()
        .filter(|n| n.reachable)
        .map(|n| n.active_count as usize)
        .sum();
    let remote_ask_total: usize = snap
        .remote_nodes
        .iter()
        .filter(|n| n.reachable)
        .map(|n| n.pending_ask_count as usize)
        .sum();
    let any_remote_degraded = snap.federation_enabled
        && (!snap.federation_listener_bound
            || snap.remote_nodes.iter().any(|n| !n.reachable || !n.healthy));
    let total_running = snap.running.len().saturating_add(remote_active_total);
    let total_pending_attention = snap
        .pending_asks
        .len()
        .saturating_add(snap.degraded_lanes.len())
        .saturating_add(snap.offline_waiters.len())
        .saturating_add(remote_ask_total)
        .saturating_add(usize::from(any_remote_degraded));

    let accent = if total_pending_attention > 0 {
        COLOR_RED
    } else if total_running > 0 {
        COLOR_BLUE
    } else {
        COLOR_GREEN
    };

    let title = locale.pick("📡 Live Cockpit", "📡 实时运行中枢");
    let kpi = match locale {
        Locale::En => format!(
            "🔄 Running **{total_running}** · 🔴 Attention **{total_pending_attention}** · 🟢 Online **{}/{}**",
            snap.bots_online, snap.bots_total
        ),
        Locale::ZhCn => format!(
            "🔄 运行中 **{total_running}** · 🔴 待处理 **{total_pending_attention}** · 🟢 在线 **{}/{}**",
            snap.bots_online, snap.bots_total
        ),
    };

    let mut body_sections = Vec::new();
    body_sections.push(kpi);

    // 1. Attention block (pending owner asks + degraded/offline/remote faults).
    if total_pending_attention > 0 {
        let mut att_lines = Vec::new();
        for ask in snap.pending_asks.iter().take(6) {
            let icon = if ask.danger { "🚨" } else { "❓" };
            let title_clip = sanitize_note(&ask.title, MAX_TITLE_COLS).unwrap_or_default();
            let link = if let Some(mid) = ask.message_id {
                format!(
                    "[<#{}>](https://discord.com/channels/{}/{}/{})",
                    ask.channel_id, snap.guild_id, ask.channel_id, mid
                )
            } else {
                format!("<#{}>", ask.channel_id)
            };
            att_lines.push(match locale {
                Locale::En => {
                    format!(
                        "{icon} {link} · {title_clip} · expires <t:{}:R>",
                        ask.expires_epoch
                    )
                }
                Locale::ZhCn => {
                    format!(
                        "{icon} {link} · {title_clip} · <t:{}:R> 过期",
                        ask.expires_epoch
                    )
                }
            });
        }
        if snap.pending_asks.len() > 6 {
            let more = snap.pending_asks.len() - 6;
            att_lines.push(match locale {
                Locale::En => format!("…and {more} more pending prompt(s)"),
                Locale::ZhCn => format!("…另有 {more} 项待确认"),
            });
        }
        if !snap.degraded_lanes.is_empty() {
            let lanes = snap
                .degraded_lanes
                .iter()
                .take(6)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            att_lines.push(match locale {
                Locale::En => format!("⚠️ Degraded lane(s): `{lanes}`"),
                Locale::ZhCn => format!("⚠️ 连续异常车道：`{lanes}`"),
            });
        }
        if !snap.offline_waiters.is_empty() {
            let waiters = snap
                .offline_waiters
                .iter()
                .take(6)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            att_lines.push(match locale {
                Locale::En => format!("⚠️ Desktop listener offline: `{waiters}`"),
                Locale::ZhCn => format!("⚠️ 桌面监听离线：`{waiters}`"),
            });
        }
        for rn in snap
            .remote_nodes
            .iter()
            .filter(|n| n.reachable && n.pending_ask_count > 0)
        {
            att_lines.push(match locale {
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
                att_lines.push(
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
            {
                let err = rn.error.as_deref().unwrap_or("degraded");
                att_lines.push(match locale {
                    Locale::En => format!("🌐 `{}` · unreachable/degraded (`{err}`)", rn.node_id),
                    Locale::ZhCn => format!("🌐 `{}` · 失联或降级（`{err}`）", rn.node_id),
                });
            }
        }
        let att_hdr = locale.pick("**🔴 Needs Attention**", "**🔴 待主人处理**");
        body_sections.push(format!("{att_hdr}\n{}", att_lines.join("\n")));
    }

    // 2. Running block (local active lanes/clones/traces + sanitized remote active nodes).
    let run_hdr = locale.pick("**🔄 Running Now**", "**🔄 正在运行**");
    let mut run_lines = Vec::new();
    for item in snap.running.iter().take(MAX_RUNNING_ROWS) {
        let mut line = format!("• **{}** <#{}>", item.label, item.channel_id);
        if let Some(ep) = item.started_epoch {
            line.push_str(&format!(" · <t:{ep}:R>"));
        }
        if let Some(ref note) = item.note {
            line.push_str(&format!(" · {note}"));
        }
        run_lines.push(line);
    }
    if snap.running.len() > MAX_RUNNING_ROWS {
        let more = snap.running.len() - MAX_RUNNING_ROWS;
        run_lines.push(match locale {
            Locale::En => format!("…and {more} more running"),
            Locale::ZhCn => format!("…另有 {more} 个运行中"),
        });
    }
    for rn in snap
        .remote_nodes
        .iter()
        .filter(|n| n.reachable && n.active_count > 0)
    {
        let actors = if rn.active_actors.is_empty() {
            String::new()
        } else {
            format!(" (`{}`)", rn.active_actors.join("`, `"))
        };
        run_lines.push(match locale {
            Locale::En => format!("• 🌐 `{}` · {} active{actors}", rn.node_id, rn.active_count),
            Locale::ZhCn => format!("• 🌐 `{}` · 运行中 {}{actors}", rn.node_id, rn.active_count),
        });
    }
    if run_lines.is_empty() {
        run_lines.push(
            locale
                .pick("All assistants idle.", "当前全部空闲。")
                .to_owned(),
        );
    }
    body_sections.push(format!("{run_hdr}\n{}", run_lines.join("\n")));

    let body = body_sections.join("\n\n");

    // 3. Collapsed bottom drawers (single TextDisplay per item to stay well below 40 components).
    let mut items = Vec::new();
    let idle_lines: Vec<String> = snap
        .idle_items
        .iter()
        .take(MAX_IDLE_ROWS)
        .map(|it| {
            let dot = if it.online { "🟢" } else { "⚫" };
            let kind = if it.is_clone {
                locale.pick("clone", "分身")
            } else {
                locale.pick("solo", "主通道")
            };
            format!("{dot} **{}** <#{}> · {kind}", it.label, it.channel_id)
        })
        .collect();
    let mut idle_text = if idle_lines.is_empty() {
        locale.pick("None idle.", "无空闲会话。").to_owned()
    } else {
        idle_lines.join("\n")
    };
    if snap.idle_items.len() > MAX_IDLE_ROWS {
        let more = snap.idle_items.len() - MAX_IDLE_ROWS;
        idle_text.push_str(&match locale {
            Locale::En => format!("\n…and {more} more"),
            Locale::ZhCn => format!("\n…另有 {more} 个"),
        });
    }
    let idle_label = match locale {
        Locale::En => format!("🟢 Idle & Clones ({})", snap.idle_items.len()),
        Locale::ZhCn => format!("🟢 空闲与分身总览（{}）", snap.idle_items.len()),
    };
    items.push(CollapsibleItem {
        label: idle_label,
        description: Some(
            locale
                .pick(
                    "Tap to expand local standby channels",
                    "点击展开本机待命频道与分身",
                )
                .to_owned(),
        ),
        expanded: false,
        components: vec![components_v2::text_display(idle_text)],
    });

    if snap.federation_enabled {
        let fed_lines: Vec<String> = if snap.remote_nodes.is_empty() {
            vec![
                locale
                    .pick("⏳ Pending first health probe.", "⏳ 待首次健康巡检。")
                    .to_owned(),
            ]
        } else {
            snap.remote_nodes
                .iter()
                .map(|rn| {
                    if rn.reachable && rn.healthy {
                        match locale {
                            Locale::En => format!(
                                "🟢 `{}` · bots {}/{} · desktop {}/{} · active {} · ask {}",
                                rn.node_id,
                                rn.bots_online,
                                rn.bots_total,
                                rn.desktop_online,
                                rn.desktop_total,
                                rn.active_count,
                                rn.pending_ask_count
                            ),
                            Locale::ZhCn => format!(
                                "🟢 `{}` · 机器人 {}/{} · 桌面 {}/{} · 运行 {} · 待处理 {}",
                                rn.node_id,
                                rn.bots_online,
                                rn.bots_total,
                                rn.desktop_online,
                                rn.desktop_total,
                                rn.active_count,
                                rn.pending_ask_count
                            ),
                        }
                    } else {
                        let err = rn.error.as_deref().unwrap_or("degraded");
                        match locale {
                            Locale::En => format!("🔴 `{}` · `{err}`", rn.node_id),
                            Locale::ZhCn => format!("🔴 `{}` · `{err}`", rn.node_id),
                        }
                    }
                })
                .collect()
        };
        let fed_label = match locale {
            Locale::En => format!("🌐 Cross-Host Federation ({})", snap.remote_nodes.len()),
            Locale::ZhCn => format!("🌐 跨机联邦状态（{}）", snap.remote_nodes.len()),
        };
        items.push(CollapsibleItem {
            label: fed_label,
            description: Some(
                locale
                    .pick(
                        "Sanitized metadata only · 0-Token",
                        "仅脱敏计数与角色名 · 0-Token",
                    )
                    .to_owned(),
            ),
            expanded: any_remote_degraded,
            components: vec![components_v2::text_display(fed_lines.join("\n"))],
        });
    }

    let extra: Vec<Value> = components_v2::collapsible(items).into_iter().collect();
    let footer = manual_refreshed_epoch.map(|ep| match locale {
        Locale::En => format!("0-Token · In-place edit (0 unread dot) · Refreshed <t:{ep}:R>"),
        Locale::ZhCn => format!("0-Token · 原地刷新（0 未读黑点）· 手动刷新 <t:{ep}:R>"),
    });
    let fallback_footer;
    let footer_ref = match footer.as_deref() {
        Some(f) => Some(f),
        None => {
            fallback_footer = locale.pick(
                "0-Token · In-place edit (0 unread dot) · Mute channel to hide background dots",
                "0-Token · 原地刷新（0 未读黑点）· 建议按频道静音后台频道",
            );
            Some(fallback_footer)
        }
    };

    let rows = vec![json!({
        "type": 1,
        "components": [{
            "type": 2,
            "style": 2,
            "label": locale.pick("🔄 Refresh", "🔄 刷新"),
            "custom_id": "bb:cockpit_refresh"
        }]
    })];

    enforce_component_budget(components_v2::card_container_v2(
        accent, None, title, &body, None, extra, footer_ref, &rows,
    ))
}

#[derive(Default)]
pub(crate) struct CockpitSyncState {
    pub(crate) last_sent: Option<Value>,
    pub(crate) manual_refreshed_epoch: Option<i64>,
}

/// Perform one fail-closed sync cycle (scope check -> render -> hash-dedupe ->
/// `PATCH` or recreate on `404` -> persist `cockpit.json`).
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
    if force_refresh {
        sync.manual_refreshed_epoch = Some(now_epoch_secs());
    }
    let rendered = render_cockpit_v2(snap, daemon.default_locale, sync.manual_refreshed_epoch);
    if !force_refresh && sync.last_sent.as_ref() == Some(&rendered) {
        return "unchanged";
    }
    if let Some(msg_id) = store.message_id() {
        match api.patch_v2_message_checked(cfg.channel, msg_id, &rendered) {
            PatchV2Outcome::Ok => {
                sync.last_sent = Some(rendered);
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
        let _ = store.set_message_id(Some(new_id.get()));
        sync.last_sent = Some(rendered);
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

pub(crate) struct CockpitController;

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
        Ok(s) => s,
        Err(e) => {
            let _ = super::emit(json!({"cockpit_init_failed": e}));
            return None;
        }
    };
    let _ = signal_pair();
    let controller = Arc::new(CockpitController);
    let debounce = Duration::from_secs(cfg.debounce_secs);
    let interval = Duration::from_secs(cfg.refresh_interval_secs);

    let handle = thread::Builder::new()
        .name("live-cockpit".to_owned())
        .spawn(move || {
            let mut sync = CockpitSyncState::default();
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
            let _ = sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &initial_snap, false);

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
                let _ = sync_cockpit_once(&daemon, &cfg, &api, &store, &mut sync, &snap, is_force);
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
        assert!(idle.to_string().contains("bb:cockpit_refresh"));

        snap.running.push(CockpitRunningItem {
            label: "Lead".to_owned(),
            channel_id: 100,
            started_epoch: Some(1_700_000_000),
            note: Some("Sync docs".to_owned()),
        });
        snap.federation_enabled = true;
        snap.federation_listener_bound = true;
        snap.remote_nodes.push(CockpitRemoteNode {
            node_id: "node-b".to_owned(),
            reachable: true,
            healthy: true,
            bots_online: 2,
            bots_total: 2,
            desktop_online: 2,
            desktop_total: 2,
            active_count: 1,
            pending_ask_count: 0,
            active_actors: vec!["worker-b".to_owned()],
            error: None,
        });
        for i in 0..30u64 {
            snap.idle_items.push(CockpitIdleItem {
                label: format!("Clone {i}"),
                channel_id: 500 + i,
                online: true,
                is_clone: true,
            });
        }
        let active = render_cockpit_v2(&snap, Locale::En, None);
        assert_eq!(active[0]["accent_color"], COLOR_BLUE);
        let active_s = active.to_string();
        assert!(active_s.contains("<#100>"));
        assert!(active_s.contains("<t:1700000000:R>"));
        assert!(active_s.contains("node-b"));
        assert!(active_s.contains("worker-b"));
        assert!(active_s.contains("…and 18 more"));
        assert!(components_v2::count_v2_components(&active) <= components_v2::MAX_V2_COMPONENTS);
        assert!(active_s.len() < 4000);

        snap.pending_asks.push(PendingAskSummary {
            channel_id: 100,
            message_id: Some(777),
            actor: "ops".to_owned(),
            title: "Approve deploy".to_owned(),
            danger: true,
            expires_epoch: 1_700_000_900,
        });
        let alert = render_cockpit_v2(&snap, Locale::En, Some(1_700_000_100));
        assert_eq!(alert[0]["accent_color"], COLOR_RED);
        assert!(alert.to_string().contains("Approve deploy"));
        assert!(
            alert
                .to_string()
                .contains("https://discord.com/channels/3/100/777")
        );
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
        snap.running.push(CockpitRunningItem {
            label: "Ops".to_owned(),
            channel_id: 100,
            started_epoch: Some(1_700_000_000),
            note: None,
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
}
