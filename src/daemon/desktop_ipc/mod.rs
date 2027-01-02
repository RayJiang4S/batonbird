//! Unix-socket IPC handlers for `desktop_pull` bots and `status` snapshots.
mod dispatch;
mod ir_handoff;
mod lifecycle;
mod members;
mod rotate;
mod send;
mod sidecar;
#[cfg(test)]
mod tests;

pub(crate) use dispatch::handle_desktop_ipc;
#[cfg(test)]
pub(crate) use lifecycle::handle_ingress_test_header;
pub(crate) use rotate::handle_session_rotate;
#[cfg(test)]
pub(crate) use send::handle_desktop_send;
pub(crate) use sidecar::{handle_local_notify_with_header, resolve_desktop_effective_model};

use super::telemetry::DaemonTelemetry;
use crate::{
    collab::CollabLedger,
    daemon_config::{CompiledRoute, RouteSurfaceSpec, ValidatedDaemon},
    desktop_pull::{DesktopHub, DesktopQueueItem},
    lane_runtime::Result,
    preview::DiscordPreview,
};
use std::{
    collections::BTreeMap,
    num::NonZeroU64 as Id,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64},
    },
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
