//! Multi-bot Gateway pool, `serve()` lifecycle, and interactive Discord button dispatch.
use super::{
    model_catalog::ModelCatalogStore,
    overrides::RuntimeOverridesStore,
    quota::QuotaStore,
    slash::{
        SlashContext, build_guild_command_defs_with_prefix, handle_component_interaction,
        handle_slash_interaction, is_component_interaction_authorized_for_daemon,
        parse_slash_interaction,
    },
    telemetry::DaemonTelemetry,
};
use crate::{
    collab::{CollabLedger, OWNER_RESUME_BONUS_TURNS, OwnerCollabCommand},
    daemon_config::{
        BotSpec, CompiledRoute, DaemonRuntimeSpec, LaneMode, LanePool, RouteSurfaceSpec,
        ValidatedDaemon,
    },
    desktop_pull::{DesktopHub, DesktopQueue, spawn_ipc_server, wake_ipc_server},
    discord::Reader,
    lane_runtime::{
        ButtonAction, CollabRoute, EXTERNAL_VOLUME_PROBE_TIMEOUT, InboundMessage, Result,
        build_clone_archive_v2_card, build_spawn_clone_modal, ensure_private_dir,
        load_keychain_token, load_watermark, parse_button_interaction, parse_modal_interaction,
        parse_owner_brake_reaction, probe_external_volume_dir, save_watermark,
        select_collab_inbound, select_shared_inbound, select_solo_or_delegate_inbound,
    },
    multi_gateway::PollOutcome,
    preview::{DiscordPreview, PreviewHttp},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use ureq::http::HeaderValue;

struct BotGatewaySpec {
    bot: BotSpec,
    header: HeaderValue,
    api: Arc<DiscordPreview>,
    live_routes: Vec<CompiledRoute>,
    collab_routes: Vec<CollabRoute>,
    watermarks: BTreeMap<String, Arc<AtomicU64>>,
    cancellers: BTreeMap<String, Arc<AtomicBool>>,
    desktop_hub: Option<Arc<DesktopHub>>,
    overrides: Arc<RuntimeOverridesStore>,
    quota_store: Arc<QuotaStore>,
    model_catalog: Arc<ModelCatalogStore>,
    pagination: Arc<super::pagination::PaginationStore>,
    echo_store: Arc<super::media::TranscriptEchoStore>,
    clones: Arc<super::clone::CloneRegistry>,
    conv_locks: Arc<super::turn::ConversationLocks>,
    ipc_ctx: Arc<super::desktop_ipc::DesktopIpcContext>,
    reaction_runner: Arc<super::reaction_hooks::ReactionHookRunner>,
    cockpit: Option<Arc<super::cockpit::CockpitController>>,
    live: Arc<AtomicBool>,
    socket_path: PathBuf,
}

#[cfg(test)]
fn compose_solo_steer_prompt<FRef, FAtt>(
    event: &InboundMessage,
    authoritative: &Value,
    owner: Id,
    bot_id: Id,
    bot_label: Option<&str>,
    fetch_ref: FRef,
    download_atts: FAtt,
) -> String
where
    FRef: FnOnce(Id) -> Option<Value>,
    FAtt: FnOnce(
        &[crate::lane_runtime::AttachmentMeta],
    ) -> Vec<(
        crate::lane_runtime::AttachmentMeta,
        std::result::Result<PathBuf, crate::lane_runtime::AttachmentError>,
    )>,
{
    compose_solo_steer_prompt_in(
        event,
        authoritative,
        owner,
        bot_id,
        bot_label,
        crate::i18n::Locale::ZhCn,
        fetch_ref,
        download_atts,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn compose_solo_steer_prompt_in<FRef, FAtt>(
    event: &InboundMessage,
    authoritative: &Value,
    owner: Id,
    bot_id: Id,
    bot_label: Option<&str>,
    locale: crate::i18n::Locale,
    fetch_ref: FRef,
    download_atts: FAtt,
) -> String
where
    FRef: FnOnce(Id) -> Option<Value>,
    FAtt: FnOnce(
        &[crate::lane_runtime::AttachmentMeta],
    ) -> Vec<(
        crate::lane_runtime::AttachmentMeta,
        std::result::Result<PathBuf, crate::lane_runtime::AttachmentError>,
    )>,
{
    let saved = if event.attachments.is_empty() {
        Vec::new()
    } else {
        download_atts(&event.attachments)
    };
    let items: Vec<super::media::PreprocessedAttachment> = saved
        .into_iter()
        .map(|(meta, download)| super::media::PreprocessedAttachment {
            meta,
            download,
            audio: None,
            image: None,
        })
        .collect();
    compose_solo_steer_prompt_with_media_in(
        event,
        authoritative,
        owner,
        bot_id,
        bot_label,
        locale,
        fetch_ref,
        &items,
    )
}

#[allow(clippy::too_many_arguments)]
fn compose_solo_steer_prompt_with_media_in<FRef>(
    event: &InboundMessage,
    authoritative: &Value,
    owner: Id,
    bot_id: Id,
    bot_label: Option<&str>,
    locale: crate::i18n::Locale,
    fetch_ref: FRef,
    media_items: &[super::media::PreprocessedAttachment],
) -> String
where
    FRef: FnOnce(Id) -> Option<Value>,
{
    let quote_block = event.reference_id.and_then(|ref_id| {
        let ref_id_s = ref_id.to_string();
        let ch_s = event.channel.to_string();
        let inline = authoritative
            .get("referenced_message")
            .filter(|v| {
                v.is_object()
                    && v["id"].as_str() == Some(ref_id_s.as_str())
                    && v["channel_id"].as_str() == Some(ch_s.as_str())
            })
            .cloned();
        let quote = inline.or_else(|| fetch_ref(ref_id))?;
        Some(crate::lane_runtime::format_quote_block_named(
            &quote, owner, bot_id, bot_label,
        ))
    });
    crate::lane_runtime::build_prompt_with_media_in(
        &event.content,
        quote_block.as_deref(),
        media_items,
        locale,
    )
}

pub(crate) fn serve(config_path: &Path) -> Result<()> {
    let _serve_guard = super::enter_daemon_serve_mode();
    super::install_signal_handlers();
    let daemon = Arc::new(super::check::load_and_compile(config_path)?);
    daemon.check_daemon_legacy_guard()?;
    super::check::verify_active_executables(&daemon)?;
    let probes = daemon.collect_external_volume_probes();
    for path in &probes {
        probe_external_volume_dir(path, EXTERNAL_VOLUME_PROBE_TIMEOUT)?;
    }

    ensure_private_dir(&daemon.config.state_dir)?;
    let _daemon_lock = crate::platform::instance::DaemonLock::acquire(&daemon.config.state_dir)?;

    let collab_ledger = {
        let dir = daemon.config.state_dir.join("collab-ledger");
        ensure_private_dir(&dir)?;
        Some(Arc::new(Mutex::new(
            CollabLedger::open(&dir).map_err(|_| "collab_ledger")?,
        )))
    };

    let live = Arc::new(AtomicBool::new(true));
    let mut clients: BTreeMap<String, (HeaderValue, Arc<DiscordPreview>)> = BTreeMap::new();
    for bot in daemon.enabled_bots() {
        let has_live_route = daemon
            .routes
            .iter()
            .any(|r| r.spec.mode.is_live() && r.bot.actor_key == bot.actor_key);
        if !has_live_route {
            continue;
        }
        let token = load_keychain_token(&bot.keychain_service, &bot.keychain_account)?;
        let mut header =
            HeaderValue::from_str(&format!("Bot {token}")).map_err(|_| "credential")?;
        header.set_sensitive(true);
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::new(header.clone()).ok_or("header")?,
                bot.bot,
                |_| false,
            )
            .ok_or("identity")?,
        );
        clients.insert(bot.actor_key.clone(), (header, api));
    }

    let lanes_root = daemon.config.state_dir.join("lanes");
    ensure_private_dir(&lanes_root)?;
    let mut lane_dirs: BTreeMap<String, PathBuf> = BTreeMap::new();
    let mut lane_watermarks: BTreeMap<String, Arc<AtomicU64>> = BTreeMap::new();
    let mut lane_cancels: BTreeMap<String, Arc<AtomicBool>> = BTreeMap::new();
    let mut bot_homes: BTreeMap<String, (Id, PathBuf, Arc<AtomicU64>)> = BTreeMap::new();

    for route in &daemon.routes {
        if !route.spec.mode.is_live() {
            continue;
        }
        let (_, api) = clients.get(&route.bot.actor_key).ok_or("identity")?;
        if !super::check::check_route_scope(&daemon, api, route) {
            return match route.spec.surface {
                RouteSurfaceSpec::PrivateCollab { .. } => Err("collab_scope"),
                _ => Err("scope"),
            };
        }
        let dir = lanes_root.join(&route.spec.lane_key);
        ensure_private_dir(&dir)?;
        let floor = match load_watermark(&dir) {
            Some(f) => f,
            None => {
                let head = api
                    .channel_head_id(route.spec.channel)
                    .unwrap_or(route.spec.channel.get());
                save_watermark(&dir, head)?;
                head
            }
        };
        let wm = Arc::new(AtomicU64::new(floor));
        if matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo) {
            bot_homes.insert(
                route.bot.actor_key.clone(),
                (route.spec.channel, dir.clone(), Arc::clone(&wm)),
            );
        }
        lane_dirs.insert(route.spec.lane_key.clone(), dir);
        lane_watermarks.insert(route.spec.lane_key.clone(), wm);
        lane_cancels.insert(
            route.spec.lane_key.clone(),
            Arc::new(AtomicBool::new(false)),
        );
    }

    let clones = Arc::new(super::clone::CloneRegistry::open(&daemon.config.state_dir)?);
    {
        let mut archived_ids = std::collections::BTreeSet::new();
        let mut known_active_actors = std::collections::BTreeSet::new();
        for c in clones.list(None, true) {
            if c.status == super::clone::CloneStatus::Archived {
                archived_ids.insert(c.clone_id);
            } else {
                known_active_actors.insert(c.clone_id);
            }
        }
        for k in daemon.bots.keys() {
            known_active_actors.insert(k.clone());
        }
        for r in &daemon.routes {
            known_active_actors.insert(r.bot.actor_key.clone());
        }
        for lp in daemon.enabled_local_peers() {
            known_active_actors.insert(lp.actor_key.clone());
        }
        let pruned = super::engines::HandoffMemoryStore::prune_stale(
            &daemon.config.state_dir,
            &archived_ids,
            &known_active_actors,
        );
        if pruned > 0 {
            let _ = super::emit(json!({"handoff_stale_pruned": pruned}));
        }
        let ir_pruned = super::ir::IrStore::prune_stale(
            &daemon.config.state_dir,
            &archived_ids,
            &known_active_actors,
        );
        let tp_pruned = super::teleport::TeleportStateStore::prune_stale(&daemon.config.state_dir);
        if ir_pruned > 0 || tp_pruned > 0 {
            let _ = super::emit(
                json!({"ir_stale_pruned": ir_pruned, "teleport_stale_pruned": tp_pruned}),
            );
        }
    }
    let mut desktop_queues: BTreeMap<String, DesktopQueue> = BTreeMap::new();
    for route in &daemon.routes {
        if route.spec.mode != LaneMode::Active {
            continue;
        }
        if let DaemonRuntimeSpec::DesktopPull { queue_dir, .. } = &route.spec.runtime
            && !desktop_queues.contains_key(&route.bot.actor_key)
        {
            desktop_queues.insert(route.bot.actor_key.clone(), DesktopQueue::open(queue_dir)?);
        }
    }
    for lp in daemon.enabled_local_peers() {
        if !desktop_queues.contains_key(&lp.actor_key) {
            desktop_queues.insert(lp.actor_key.clone(), DesktopQueue::open(&lp.queue_dir)?);
        }
    }
    for rec in clones.list(None, false) {
        if let Some(ref actor) = rec.desktop_actor
            && !desktop_queues.contains_key(actor)
            && let Some((q_dir, _, _)) = super::clone::resolve_clone_desktop_meta(&daemon, &rec)
        {
            desktop_queues.insert(actor.clone(), DesktopQueue::open(&q_dir)?);
        }
    }
    let actor_resolver = super::trace_observer::build_actor_display_resolver(&daemon, &clones);
    let hub_arc = Arc::new(DesktopHub::new(desktop_queues).with_actor_resolver(actor_resolver));
    for route in &daemon.routes {
        if route.spec.mode == LaneMode::Active
            && matches!(
                route.spec.runtime,
                DaemonRuntimeSpec::DesktopPull {
                    delivery: crate::daemon_config::DesktopDeliveryMode::Push,
                    ..
                }
            )
        {
            hub_arc.set_push_actor(&route.bot.actor_key, true);
        }
    }
    for lp in daemon.enabled_local_peers() {
        if lp.delivery == crate::daemon_config::DesktopDeliveryMode::Push {
            hub_arc.set_push_actor(&lp.actor_key, true);
        }
    }
    for rec in clones.list(None, false) {
        if rec.desktop_delivery == crate::daemon_config::DesktopDeliveryMode::Push
            && let Some(ref actor) = rec.desktop_actor
        {
            hub_arc.set_push_actor(actor, true);
        }
    }
    let desktop_hub = Some(hub_arc);

    let conv_locks = Arc::new(super::turn::ConversationLocks::default());
    let session_pool = Arc::new(super::session_pool::EngineSessionPool::new());
    crate::i18n::set_process_locale(daemon.default_locale);
    let overrides = Arc::new(RuntimeOverridesStore::open(&daemon.config.state_dir));
    let quota_store = Arc::new(QuotaStore::from_daemon(&daemon));
    let model_catalog = Arc::new(ModelCatalogStore::from_daemon(&daemon));
    let pagination = Arc::new(super::pagination::PaginationStore::new());
    let echo_store = Arc::new(super::media::TranscriptEchoStore::new());
    let warmup_catalog = Arc::clone(&model_catalog);
    let warmup_quota = Arc::clone(&quota_store);
    let _ = thread::Builder::new()
        .name("startup-warmup".to_owned())
        .spawn(move || {
            warmup_catalog.refresh_all_if_stale();
            let _ = warmup_quota.get_or_refresh();
        });
    let image_guard = Arc::new(super::image_guard::ImageGuardStore::open(
        &daemon.config.state_dir,
    ));
    if let Ok(clones) = super::clone::CloneRegistry::open(&daemon.config.state_dir) {
        let active_clone_ids: std::collections::BTreeSet<String> = clones
            .list(None, true)
            .into_iter()
            .filter(|c| c.status != super::clone::CloneStatus::Archived)
            .map(|c| c.clone_id)
            .collect();
        let ig_pruned = image_guard.prune_stale(&active_clone_ids);
        if ig_pruned > 0 {
            let _ = super::emit(json!({"image_guard_stale_pruned": ig_pruned}));
        }
    }
    super::image_guard::install_global_store(Arc::clone(&image_guard));
    let mut lane_contexts: BTreeMap<String, Arc<super::turn::LaneContext>> = BTreeMap::new();
    for route in &daemon.routes {
        if route.spec.mode != LaneMode::Active {
            continue;
        }
        let (_, api) = clients.get(&route.bot.actor_key).ok_or("identity")?;
        let home = if route.collab.as_ref().is_some_and(|c| c.deliver_to_home) {
            bot_homes
                .get(&route.bot.actor_key)
                .map(|(ch, dir, wm)| super::turn::HomeTarget {
                    channel: *ch,
                    state_dir: dir.clone(),
                    watermark: Arc::clone(wm),
                })
        } else {
            None
        };
        let ctx = Arc::new(super::turn::LaneContext {
            daemon: Arc::clone(&daemon),
            route: route.clone(),
            api: Arc::clone(api),
            state_dir: lane_dirs[&route.spec.lane_key].clone(),
            watermark: Arc::clone(&lane_watermarks[&route.spec.lane_key]),
            home,
            collab_ledger: collab_ledger.clone(),
            desktop_hub: desktop_hub.clone(),
            conv_locks: Arc::clone(&conv_locks),
            overrides: Arc::clone(&overrides),
            model_catalog: Arc::clone(&model_catalog),
            echo_store: Arc::clone(&echo_store),
            session_pool: Arc::clone(&session_pool),
            image_guard: Arc::clone(&image_guard),
            active_cancelled: Arc::clone(&lane_cancels[&route.spec.lane_key]),
            live: Arc::clone(&live),
        });
        lane_contexts.insert(route.spec.lane_key.clone(), ctx);
    }

    let telemetry = Arc::new(super::telemetry::DaemonTelemetry::new(&daemon));
    let sock_path = daemon.resolved_desktop_socket();
    let ipc_stopping = Arc::new(AtomicBool::new(false));
    let ipc_clients: BTreeMap<String, Arc<DiscordPreview>> = clients
        .iter()
        .map(|(k, (_, api))| (k.clone(), Arc::clone(api)))
        .collect();
    let watchdog_clients = ipc_clients.clone();
    let trace_registry = Arc::new(super::trace_observer::ActiveTraceRegistry::open(
        &daemon.config.state_dir,
    )?);
    super::trace_observer::install_global_registry(Arc::clone(&trace_registry));
    let adopted_desktop = super::trace_observer::reconcile_startup_traces(
        &daemon,
        &clones,
        &ipc_clients,
        &trace_registry,
    );
    let mirror_cursors = Arc::new(super::desktop_mirror::MirrorCursorStore::open(
        &daemon.config.state_dir,
    )?);
    let observer_handles = super::trace_observer::spawn_passive_observers(
        &daemon,
        &clones,
        Arc::clone(&overrides),
        &ipc_clients,
        desktop_hub.clone(),
        Arc::clone(&trace_registry),
        mirror_cursors,
        adopted_desktop,
        Arc::clone(&ipc_stopping),
    );
    let ask_store = Arc::new(super::ask::AskStore::open(&daemon.config.state_dir)?);
    let wakes = Arc::new(super::wake::WakeStore::open(&daemon.config.state_dir)?);
    let reaction_runner = Arc::new(super::reaction_hooks::ReactionHookRunner::new());
    let federation = super::federation::FederationManager::open(&daemon)?;
    if let Some(ref fed) = federation {
        fed.set_quota_store(Arc::clone(&quota_store));
        fed.set_echo_store(Arc::clone(&echo_store));
    }
    let ipc_ctx = Arc::new(super::desktop_ipc::DesktopIpcContext {
        daemon: Arc::clone(&daemon),
        hub: desktop_hub.clone(),
        telemetry: Arc::clone(&telemetry),
        socket_path: sock_path.clone(),
        clients: ipc_clients,
        homes: bot_homes.clone(),
        lane_contexts: lane_contexts.clone(),
        collab_ledger: collab_ledger.clone(),
        clones: Arc::clone(&clones),
        conv_locks: Arc::clone(&conv_locks),
        overrides: Arc::clone(&overrides),
        model_catalog: Arc::clone(&model_catalog),
        explicit_handbacks: Arc::new(super::peer_bus::ExplicitHandbackTracker::default()),
        ask_store,
        session_pool: Arc::clone(&session_pool),
        lifecycle_runner: Arc::new(super::lifecycle_hooks::LifecycleHookRunner::new()),
        wakes,
        image_guard,
        federation,
        live: Arc::clone(&live),
        stopping: Arc::clone(&ipc_stopping),
    });
    let fed_server = super::federation::spawn_federation_server(
        Arc::clone(&ipc_ctx),
        Arc::clone(&ipc_stopping),
    )?;
    if let Some(ref fed) = ipc_ctx.federation {
        super::federation::spawn_channel_name_discovery(Arc::clone(&ipc_ctx), Arc::clone(fed));
    }
    let ingress_server = super::ingress::spawn_ingress_server(
        Arc::clone(&ipc_ctx),
        Arc::clone(&echo_store),
        Arc::clone(&ipc_stopping),
    )?;
    let reaper_handle = session_pool.start_reaper(
        Arc::clone(&ipc_stopping),
        super::persistent_watchdog::DEFAULT_IDLE_REAP_TTL,
    );
    let ipc_ctx_for_srv = Arc::clone(&ipc_ctx);
    let ipc_handle = spawn_ipc_server(
        sock_path.clone(),
        Arc::clone(&ipc_stopping),
        Arc::new(move |req| super::desktop_ipc::handle_desktop_ipc(&ipc_ctx_for_srv, req)),
    )?;
    let watchdog_handle = super::watchdog::spawn_watchdog(super::watchdog::WatchdogContext {
        daemon: Arc::clone(&daemon),
        hub: desktop_hub.clone(),
        telemetry: Arc::clone(&telemetry),
        quota_store: Arc::clone(&quota_store),
        overrides: Some(Arc::clone(&ipc_ctx.overrides)),
        federation: ipc_ctx.federation.clone(),
        clients: watchdog_clients.clone(),
        stopping: Arc::clone(&ipc_stopping),
    });
    let wake_handle =
        super::wake::spawn_wake_scanner(Arc::clone(&ipc_ctx), Arc::clone(&ipc_stopping));
    let image_guard_handle = super::image_guard::spawn_image_guard_scanner(
        Arc::clone(&ipc_ctx),
        Arc::clone(&ipc_stopping),
    );
    let cockpit_spawned = super::cockpit::spawn_cockpit(
        Arc::clone(&daemon),
        desktop_hub.clone(),
        Arc::clone(&telemetry),
        Arc::clone(&clones),
        Arc::clone(&ipc_ctx.ask_store),
        Arc::clone(&trace_registry),
        ipc_ctx.federation.clone(),
        &watchdog_clients,
        Arc::clone(&ipc_stopping),
    );
    let (cockpit_ctrl, cockpit_handle) = match cockpit_spawned {
        Some((ctrl, handle)) => (Some(ctrl), Some(handle)),
        None => (None, None),
    };

    let active_keys: Vec<String> = lane_contexts.keys().cloned().collect();
    let contexts_for_pool = lane_contexts.clone();
    let telemetry_for_pool = Arc::clone(&telemetry);
    let pool = Arc::new(LanePool::spawn(active_keys, 16, move |lane_key| {
        let ctx = Arc::clone(&contexts_for_pool[lane_key]);
        let tel = Arc::clone(&telemetry_for_pool);
        Box::new(move |msg: InboundMessage| {
            let lane_key = &ctx.route.spec.lane_key;
            tel.dec_lane_queued(lane_key);
            let _guard = tel
                .lanes
                .get(lane_key)
                .map(super::telemetry::LaneTelemetry::enter_in_flight);
            let id = msg.id;
            let res = super::turn::execute_lane_turn(&ctx, msg);
            tel.record_turn_result(lane_key, res.is_ok());
            if let Err(reason) = res {
                if matches!(ctx.route.spec.surface, RouteSurfaceSpec::PrivateSolo) {
                    super::cockpit::record_recent_completion(
                        &ctx.route.bot.actor_key,
                        ctx.route.spec.channel.get(),
                        None,
                        false,
                        false,
                        Some(reason),
                    );
                }
                let _ = super::emit(json!({
                    "held": id,
                    "lane": ctx.route.spec.lane_key,
                    "bot": ctx.route.bot.actor_key,
                    "stage": reason,
                }));
            }
        })
    }));

    let mut gw_handles = Vec::new();
    for (actor_key, (header, api)) in clients {
        let bot = daemon.bots[&actor_key].clone();
        let live_routes: Vec<CompiledRoute> = daemon
            .routes
            .iter()
            .filter(|r| r.spec.mode.is_live() && r.bot.actor_key == actor_key)
            .cloned()
            .collect();
        let collab_routes: Vec<CollabRoute> = live_routes
            .iter()
            .filter_map(|r| r.collab.clone())
            .collect();
        let mut watermarks = BTreeMap::new();
        let cancellers = lane_cancels.clone();
        for r in &live_routes {
            watermarks.insert(
                r.spec.lane_key.clone(),
                Arc::clone(&lane_watermarks[&r.spec.lane_key]),
            );
        }
        let spec = BotGatewaySpec {
            bot,
            header,
            api,
            live_routes,
            collab_routes,
            watermarks,
            cancellers,
            desktop_hub: desktop_hub.clone(),
            overrides: Arc::clone(&overrides),
            quota_store: Arc::clone(&quota_store),
            model_catalog: Arc::clone(&model_catalog),
            pagination: Arc::clone(&pagination),
            echo_store: Arc::clone(&echo_store),
            clones: Arc::clone(&clones),
            conv_locks: Arc::clone(&conv_locks),
            ipc_ctx: Arc::clone(&ipc_ctx),
            reaction_runner: Arc::clone(&reaction_runner),
            cockpit: cockpit_ctrl.clone(),
            live: Arc::clone(&live),
            socket_path: sock_path.clone(),
        };
        let d_ref = Arc::clone(&daemon);
        let pool_ref = Arc::clone(&pool);
        let ledger_ref = collab_ledger.clone();
        let tel_ref = Arc::clone(&telemetry);
        let handle = thread::Builder::new()
            .name(format!("gw-{actor_key}"))
            .spawn(move || run_bot_gateway(spec, d_ref, pool_ref, ledger_ref, tel_ref))
            .map_err(|_| "gateway_thread")?;
        gw_handles.push(handle);
    }

    let _ = super::emit(json!({
        "serving": true,
        "mode": "daemon",
        "bots": gw_handles.len(),
        "active_lanes": lane_contexts.len(),
        "socket": sock_path,
    }));

    while !super::STOPPING.load(Ordering::Acquire) && !telemetry.is_shutdown_requested() {
        if daemon.check_daemon_legacy_guard().is_err() {
            super::STOPPING.store(true, Ordering::Release);
            let _ = super::emit(json!({"stopping": "legacy_conflict"}));
            break;
        }
        thread::sleep(Duration::from_millis(250));
    }
    if telemetry.is_shutdown_requested() {
        super::STOPPING.store(true, Ordering::Release);
    }
    telemetry.set_draining(true);
    if let Some(ref hub) = desktop_hub {
        hub.set_draining(true);
    }
    let grace = Duration::from_secs(telemetry.shutdown_grace_secs().clamp(0, 60));
    let grace_start = Instant::now();
    while grace_start.elapsed() < grace {
        if !telemetry.has_active_work(&daemon, &clones, desktop_hub.as_deref()) {
            break;
        }
        thread::sleep(Duration::from_millis(200));
    }
    super::HARD_STOP.store(true, Ordering::Release);
    live.store(false, Ordering::Release);
    ipc_stopping.store(true, Ordering::Release);
    super::cockpit::wake_cockpit_shutdown();
    if let Some(ref hub) = desktop_hub {
        hub.shutdown_waiters();
    }
    wake_ipc_server(&sock_path);
    let _ = ipc_handle.join();
    if let Some(fed_srv) = fed_server {
        fed_srv.wake_and_join();
    }
    if let Some(ing_srv) = ingress_server {
        ing_srv.wake_and_join();
    }
    if let Some(wh) = watchdog_handle {
        let _ = wh.join();
    }
    let _ = wake_handle.join();
    let _ = image_guard_handle.join();
    if let Some(ch) = cockpit_handle {
        let _ = ch.join();
    }
    let _ = reaper_handle.join();
    session_pool.shutdown_all();
    for oh in observer_handles {
        let _ = oh.join();
    }
    for h in gw_handles {
        let _ = h.join();
    }
    if let Ok(owned_pool) = Arc::try_unwrap(pool) {
        owned_pool.shutdown();
    }
    Ok(())
}

const DISCORD_EPOCH_MS: u64 = 1_420_070_400_000;
const CATCHUP_MAX_AGE_MS: u64 = 15 * 60 * 1000;
const CATCHUP_LIMIT: u8 = 20;
const RECENT_MSG_DEDUPE_CAP: usize = 512;

fn snowflake_epoch_ms(id: u64) -> u64 {
    (id >> 22).saturating_add(DISCORD_EPOCH_MS)
}

fn is_recent_catchup_message(msg_id: u64, floor: u64, now_epoch_ms: u64, max_age_ms: u64) -> bool {
    if msg_id <= floor {
        return false;
    }
    let ts_ms = snowflake_epoch_ms(msg_id);
    ts_ms <= now_epoch_ms.saturating_add(60_000) && now_epoch_ms.saturating_sub(ts_ms) <= max_age_ms
}

fn current_epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

struct RecentMsgDedupe {
    inner: Mutex<(
        std::collections::VecDeque<u64>,
        std::collections::HashSet<u64>,
    )>,
    cap: usize,
}

impl RecentMsgDedupe {
    fn new(cap: usize) -> Self {
        Self {
            inner: Mutex::new((
                std::collections::VecDeque::with_capacity(cap.min(64)),
                std::collections::HashSet::with_capacity(cap.min(64)),
            )),
            cap: cap.max(1),
        }
    }

    /// Returns `true` the first time `msg_id` is claimed, `false` if already seen recently.
    fn try_claim(&self, msg_id: u64) -> bool {
        let Ok(mut guard) = self.inner.lock() else {
            return true;
        };
        let (order, set) = &mut *guard;
        if !set.insert(msg_id) {
            return false;
        }
        order.push_back(msg_id);
        while order.len() > self.cap {
            if let Some(old) = order.pop_front() {
                set.remove(&old);
            }
        }
        true
    }
}

fn collect_catchup_frames(
    api: &DiscordPreview,
    guild: Id,
    targets: &[(Id, u64)],
    now_epoch_ms: u64,
    max_age_ms: u64,
) -> Vec<Value> {
    let mut frames = Vec::new();
    let guild_str = guild.to_string();
    for &(ch, floor) in targets {
        if super::STOPPING.load(Ordering::Acquire) {
            break;
        }
        let Some(msgs) = api.fetch_messages_after(ch, floor, CATCHUP_LIMIT) else {
            continue;
        };
        for mut msg in msgs {
            let Some(msg_id) = msg["id"].as_str().and_then(|s| s.parse::<u64>().ok()) else {
                continue;
            };
            if !is_recent_catchup_message(msg_id, floor, now_epoch_ms, max_age_ms) {
                continue;
            }
            if let Some(obj) = msg.as_object_mut() {
                obj.entry("guild_id").or_insert_with(|| json!(guild_str));
            }
            frames.push(json!({
                "t": "MESSAGE_CREATE",
                "d": msg,
            }));
        }
    }
    frames
}

fn dispatch_inbound_message(
    spec: &BotGatewaySpec,
    daemon: &Arc<ValidatedDaemon>,
    pool: &Arc<LanePool<InboundMessage>>,
    collab_ledger: &Option<Arc<Mutex<CollabLedger>>>,
    telemetry: &Arc<DaemonTelemetry>,
    dedupe: &RecentMsgDedupe,
    frame: &Value,
) -> bool {
    if telemetry.is_draining() {
        return false;
    }
    for r in &spec.live_routes {
        if r.spec.mode == LaneMode::Disabled {
            continue;
        }
        let floor = spec.watermarks[&r.spec.lane_key]
            .load(Ordering::Acquire)
            .max(r.spec.channel.get());
        let matched = match &r.collab {
            Some(cr) => select_collab_inbound(frame, cr, floor),
            None => match &r.spec.surface {
                RouteSurfaceSpec::PrivateSolo => {
                    let delegates = daemon.delegates_for_route(r);
                    select_solo_or_delegate_inbound(
                        frame,
                        daemon.config.guild,
                        r.spec.channel,
                        daemon.config.owner,
                        spec.bot.bot,
                        &delegates,
                        floor,
                    )
                }
                RouteSurfaceSpec::SharedLocked {
                    allowed_senders,
                    require_mention,
                } => select_shared_inbound(
                    frame,
                    daemon.config.guild,
                    r.spec.channel,
                    spec.bot.bot,
                    allowed_senders,
                    *require_mention,
                    floor,
                ),
                RouteSurfaceSpec::PrivateCollab { .. } => None,
            },
        };
        if let Some(event) = matched {
            if !dedupe.try_claim(event.id.get()) {
                return false;
            }
            if matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                && matches!(event.origin, crate::lane_runtime::InboundOrigin::SoloOwner)
            {
                super::cockpit::mark_channel_seen(event.channel.get());
            }
            if r.spec.mode == LaneMode::Shadow {
                let _ = super::emit(json!({
                    "shadow_observed": event.id,
                    "lane": r.spec.lane_key,
                    "bot": spec.bot.actor_key,
                }));
            } else {
                let steer_allowed = matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                    && super::codex_app_server::can_attempt_owner_steer(
                        true,
                        &r.spec.trust_domain,
                        matches!(event.origin, crate::lane_runtime::InboundOrigin::SoloOwner),
                        r.spec.channel.get(),
                        &spec.ipc_ctx.ask_store,
                        Instant::now(),
                    )
                    && spec
                        .ipc_ctx
                        .session_pool
                        .has_active_turn(&spec.bot.actor_key);
                if steer_allowed {
                    let d_bg = Arc::clone(daemon);
                    let api_bg = Arc::clone(&spec.api);
                    let pool_bg = Arc::clone(pool);
                    let sp_bg = Arc::clone(&spec.ipc_ctx.session_pool);
                    let echo_bg = Arc::clone(&spec.echo_store);
                    let wm_bg = Arc::clone(&spec.watermarks[&r.spec.lane_key]);
                    let tel_bg = Arc::clone(telemetry);
                    let actor_bg = spec.bot.actor_key.clone();
                    let bot_id_bg = spec.bot.bot;
                    let bot_label_bg = spec
                        .bot
                        .display_name
                        .clone()
                        .unwrap_or_else(|| spec.bot.actor_key.clone());
                    let lane_key_bg = r.spec.lane_key.clone();
                    let lane_dir_bg = spec
                        .ipc_ctx
                        .lane_contexts
                        .get(&r.spec.lane_key)
                        .map(|c| c.state_dir.clone());
                    let attach_dir_bg = lane_dir_bg
                        .clone()
                        .unwrap_or_else(|| d_bg.config.state_dir.join("lanes").join(&lane_key_bg));
                    let guild_bg = daemon.config.guild;
                    let owner_bg = daemon.config.owner;
                    let _ = thread::Builder::new()
                        .name(format!("steer-solo-{actor_bg}"))
                        .spawn(move || {
                            let authoritative = match api_bg.fetch_verified_message_diagnosed(
                                guild_bg,
                                event.channel,
                                owner_bg,
                                event.id,
                            ) {
                                Ok(val) => val,
                                Err(err) => {
                                    let reason = crate::preview::ScopeCheckFailure::Fetch(err)
                                        .to_diagnostic_json();
                                    let _ = super::emit(json!({
                                        "authoritative_readback_failed": event.id,
                                        "channel": event.channel,
                                        "lane": lane_key_bg,
                                        "steer": true,
                                        "reason": reason["reason"],
                                    }));
                                    if matches!(
                                        err,
                                        crate::preview::ScopeFetchError::Transient
                                            | crate::preview::ScopeFetchError::RateLimited
                                    ) {
                                        let notice = crate::i18n::transient_scope_error_notice(
                                            d_bg.default_locale,
                                        );
                                        let _ = api_bg.send_standalone_segment(
                                            event.channel,
                                            notice,
                                            0,
                                            None,
                                            &[],
                                        );
                                    }
                                    return;
                                }
                            };
                            if !crate::lane_runtime::verify_authoritative_matches(
                                &authoritative,
                                &event,
                            ) {
                                return;
                            }
                            let saved = if event.attachments.is_empty() {
                                Vec::new()
                            } else {
                                crate::lane_runtime::download_attachments(
                                    &attach_dir_bg,
                                    event.id,
                                    &event.attachments,
                                )
                            };
                            if let Some(notice) =
                                crate::lane_runtime::attachment_only_failure_notice(
                                    &event.content,
                                    &saved,
                                    d_bg.default_locale,
                                )
                            {
                                let _ = api_bg.send_reply_segment(
                                    event.channel,
                                    event.id,
                                    &notice,
                                    0,
                                    d_bg.config.notify_replied_user,
                                    &[],
                                );
                                if let Some(dir) = lane_dir_bg {
                                    super::turn::bump_watermark(&wm_bg, &dir, event.id);
                                }
                                let _ = super::emit(json!({
                                    "steer_attachment_rejected": event.id,
                                    "lane": lane_key_bg,
                                    "bot": actor_bg,
                                    "failures": crate::lane_runtime::summarize_attachment_failures(&saved),
                                }));
                                return;
                            }
                            let media_cfg = d_bg.hot_media();
                            let wh_target = super::media::webhook_echo::is_owner_inbound_origin(
                                &event.origin,
                                owner_bg,
                            )
                            .then(|| {
                                super::media::webhook_echo::OwnerTranscriptWebhookTarget {
                                    actor_key: &actor_bg,
                                    owner_id: owner_bg,
                                    parent_channel: event.channel,
                                    thread_id: None,
                                }
                            });
                            let voice_ui = super::media::NativeVoiceProgressContext::new(
                                Arc::clone(&api_bg),
                                Arc::clone(&echo_bg),
                                event.channel,
                                media_cfg.audio.echo_transcript,
                                0,
                                wh_target,
                                d_bg.default_locale,
                            );
                            let (media_batch, voice_placeholder) =
                                super::media::preprocess_downloaded_attachments_with_voice_ui(
                                    &media_cfg,
                                    &attach_dir_bg,
                                    &saved,
                                    Some(voice_ui),
                                    || {},
                                    |_| {},
                                );
                            let prompt = compose_solo_steer_prompt_with_media_in(
                                &event,
                                &authoritative,
                                owner_bg,
                                bot_id_bg,
                                Some(bot_label_bg.as_str()),
                                d_bg.default_locale,
                                |ref_id| api_bg.fetch_message_optional(event.channel, ref_id),
                                &media_batch.items,
                            );
                            let text = prompt.trim();
                            if !text.is_empty()
                                && sp_bg.try_steer(&actor_bg, text, d_bg.default_locale)
                                    == super::persistent_watchdog::SteerOutcome::Steered
                            {
                                if media_batch.any_audio_attempted {
                                    super::media::emit_native_voice_echo_or_fail_open_if_needed(
                                        &api_bg,
                                        &echo_bg,
                                        event.channel,
                                        event.id,
                                        media_cfg.audio.echo_transcript,
                                        media_batch.primary_audio.as_ref(),
                                        media_batch.primary_audio_error.as_deref(),
                                        true,
                                        d_bg.default_locale,
                                        wh_target,
                                        voice_placeholder,
                                    );
                                } else if let Some(ph) = voice_placeholder {
                                    super::media::placeholder::cleanup_placeholder(ph);
                                }
                                if let Some(dir) = lane_dir_bg {
                                    super::turn::bump_watermark(&wm_bg, &dir, event.id);
                                }
                                let _ = api_bg.add_reaction(
                                    event.channel,
                                    event.id,
                                    super::persistent_watchdog::STEER_ACK_EMOJI,
                                );
                                let _ = super::emit(json!({
                                    "steered": event.id,
                                    "lane": lane_key_bg,
                                    "bot": actor_bg,
                                }));
                                return;
                            }
                            if let Some(ph) = voice_placeholder {
                                super::media::placeholder::cleanup_placeholder(ph);
                            }
                            tel_bg.inc_lane_queued(&lane_key_bg);
                            if pool_bg.dispatch(&lane_key_bg, event).is_err() {
                                tel_bg.dec_lane_queued(&lane_key_bg);
                            }
                        });
                    return true;
                }
                telemetry.inc_lane_queued(&r.spec.lane_key);
                if pool.dispatch(&r.spec.lane_key, event).is_err() {
                    telemetry.dec_lane_queued(&r.spec.lane_key);
                    let _ = super::emit(json!({
                        "lane_dropped": r.spec.lane_key,
                        "bot": spec.bot.actor_key,
                    }));
                }
            }
            return true;
        }
    }
    if let Some((rec, event)) = super::clone::select_clone_thread_inbound_with_delegates(
        frame,
        daemon,
        &spec.clones,
        daemon.config.guild,
        daemon.config.owner,
        spec.bot.bot,
        &spec.bot.actor_key,
    ) {
        if !dedupe.try_claim(event.id.get()) {
            return false;
        }
        let is_owner = matches!(event.origin, crate::lane_runtime::InboundOrigin::SoloOwner);
        if is_owner {
            super::cockpit::mark_channel_seen(event.channel.get());
            if let Some(m) = collab_ledger
                && let Ok(mut ledger) = m.lock()
            {
                let _ = ledger.refresh_auto_turns_from_solo_owner();
            }
        }
        if rec.desktop_actor.is_some()
            && let Some(ref hub) = spec.desktop_hub
        {
            super::clone::spawn_owner_clone_desktop_proxy_turn(
                Arc::clone(daemon),
                Arc::clone(&spec.clones),
                Arc::clone(&spec.api),
                Arc::clone(hub),
                Arc::clone(&spec.echo_store),
                rec,
                event,
            );
        } else {
            super::clone::spawn_owner_clone_turn(
                Arc::clone(daemon),
                Arc::clone(&spec.clones),
                Arc::clone(&spec.api),
                Arc::clone(&spec.conv_locks),
                Arc::clone(&spec.overrides),
                Arc::clone(&spec.model_catalog),
                Arc::clone(&spec.echo_store),
                Arc::clone(&spec.ipc_ctx.session_pool),
                Arc::clone(&spec.ipc_ctx.ask_store),
                Arc::clone(&spec.live),
                rec,
                event,
            );
        }
        return true;
    }
    false
}

fn spawn_gateway_catchup(
    spec: &Arc<BotGatewaySpec>,
    daemon: &Arc<ValidatedDaemon>,
    pool: &Arc<LanePool<InboundMessage>>,
    collab_ledger: &Option<Arc<Mutex<CollabLedger>>>,
    telemetry: &Arc<DaemonTelemetry>,
    dedupe: &Arc<RecentMsgDedupe>,
) {
    let spec_cu = Arc::clone(spec);
    let d_cu = Arc::clone(daemon);
    let pool_cu = Arc::clone(pool);
    let ledger_cu = collab_ledger.clone();
    let tel_cu = Arc::clone(telemetry);
    let dedupe_cu = Arc::clone(dedupe);
    let actor_cu = spec.bot.actor_key.clone();
    let _ = thread::Builder::new()
        .name(format!("catchup-{actor_cu}"))
        .spawn(move || {
            let mut targets: Vec<(Id, u64)> = Vec::new();
            for r in &spec_cu.live_routes {
                if r.spec.mode == LaneMode::Disabled {
                    continue;
                }
                let floor = spec_cu.watermarks[&r.spec.lane_key]
                    .load(Ordering::Acquire)
                    .max(r.spec.channel.get());
                targets.push((r.spec.channel, floor));
            }
            for rec in spec_cu.clones.list(Some(&spec_cu.bot.actor_key), false) {
                if rec.status == super::clone::CloneStatus::Active
                    && rec.owner_bot == spec_cu.bot.actor_key
                    && let Some(tid) = Id::new(rec.thread_id)
                {
                    let floor = rec.watermark.max(rec.thread_id);
                    targets.push((tid, floor));
                }
            }
            let ch_count = targets.len();
            let frames = collect_catchup_frames(
                &spec_cu.api,
                d_cu.config.guild,
                &targets,
                current_epoch_ms(),
                CATCHUP_MAX_AGE_MS,
            );
            let mut recovered = 0usize;
            for frame in &frames {
                if super::STOPPING.load(Ordering::Acquire) || tel_cu.is_draining() {
                    break;
                }
                if dispatch_inbound_message(
                    &spec_cu, &d_cu, &pool_cu, &ledger_cu, &tel_cu, &dedupe_cu, frame,
                ) {
                    recovered += 1;
                }
            }
            if recovered > 0 {
                let _ = super::emit(json!({
                    "gateway_catchup": actor_cu,
                    "channels": ch_count,
                    "recovered": recovered,
                }));
            }
            let now_ep = crate::live_trace::now_epoch_secs();
            for r in &spec_cu.live_routes {
                if super::STOPPING.load(Ordering::Acquire) || tel_cu.is_draining() {
                    break;
                }
                if r.spec.mode != LaneMode::Active
                    || !matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                    || matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. })
                {
                    continue;
                }
                let Some(lctx) = spec_cu.ipc_ctx.lane_contexts.get(&r.spec.lane_key) else {
                    continue;
                };
                let Some(mut rec) = super::restart_recovery::load_pending_restart(&lctx.state_dir)
                else {
                    continue;
                };
                match super::restart_recovery::classify_recovery(&rec, now_ep) {
                    super::restart_recovery::RecoveryDecision::Expired => {
                        super::restart_recovery::clear_pending_restart(&lctx.state_dir);
                        let _ = super::emit(json!({
                            "restart_recovery_expired": rec.msg_id,
                            "lane": r.spec.lane_key,
                        }));
                    }
                    super::restart_recovery::RecoveryDecision::NeedsManualButton => {}
                    super::restart_recovery::RecoveryDecision::AutoReplay => {
                        if rec.peer_bus.is_some() {
                            rec.replay_count = rec.replay_count.saturating_add(1);
                            let _ = super::restart_recovery::save_pending_restart(
                                &lctx.state_dir,
                                &rec,
                            );
                            if super::peer_bus::replay_interrupted_peer_bus_turn(
                                &spec_cu.ipc_ctx,
                                &rec,
                            ) {
                                let _ = super::emit(json!({
                                    "restart_recovery_dispatched": rec.msg_id,
                                    "lane": r.spec.lane_key,
                                    "peer_bus": true,
                                    "attempt": rec.replay_count,
                                }));
                            }
                            continue;
                        }
                        let cur_wm = spec_cu.watermarks[&r.spec.lane_key].load(Ordering::Acquire);
                        if cur_wm > rec.msg_id {
                            super::restart_recovery::clear_pending_restart(&lctx.state_dir);
                            continue;
                        }
                        let (Some(ch), Some(mid), Some(sid)) = (
                            Id::new(rec.channel_id),
                            Id::new(rec.msg_id),
                            Id::new(rec.sender_id),
                        ) else {
                            super::restart_recovery::clear_pending_restart(&lctx.state_dir);
                            continue;
                        };
                        rec.replay_count = rec.replay_count.saturating_add(1);
                        let _ =
                            super::restart_recovery::save_pending_restart(&lctx.state_dir, &rec);
                        let origin = if rec.is_delegate {
                            crate::lane_runtime::InboundOrigin::SoloDelegate { sender_id: sid }
                        } else {
                            crate::lane_runtime::InboundOrigin::SoloOwner
                        };
                        let replay_msg = InboundMessage {
                            channel: ch,
                            id: mid,
                            content: rec.content.clone(),
                            msg_type: rec.msg_type,
                            reference_id: rec.reference_id.and_then(Id::new),
                            attachments: rec.attachments.clone(),
                            origin,
                            recovery_replay_attempt: rec.replay_count,
                        };
                        tel_cu.inc_lane_queued(&r.spec.lane_key);
                        if pool_cu.dispatch(&r.spec.lane_key, replay_msg).is_ok() {
                            let _ = super::emit(json!({
                                "restart_recovery_dispatched": rec.msg_id,
                                "lane": r.spec.lane_key,
                                "attempt": rec.replay_count,
                            }));
                        } else {
                            tel_cu.dec_lane_queued(&r.spec.lane_key);
                        }
                    }
                }
            }
            for crec in spec_cu.clones.list(Some(&spec_cu.bot.actor_key), false) {
                if super::STOPPING.load(Ordering::Acquire) || tel_cu.is_draining() {
                    break;
                }
                if crec.status != super::clone::CloneStatus::Active
                    || crec.owner_bot != spec_cu.bot.actor_key
                    || crec.desktop_actor.is_some()
                {
                    continue;
                }
                let state_dir = super::clone::clone_state_dir(&d_cu, &crec.clone_id);
                let Some(mut rec) = super::restart_recovery::load_pending_restart(&state_dir)
                else {
                    continue;
                };
                match super::restart_recovery::classify_recovery(&rec, now_ep) {
                    super::restart_recovery::RecoveryDecision::Expired => {
                        super::restart_recovery::clear_pending_restart(&state_dir);
                        let _ = super::emit(json!({
                            "restart_recovery_expired": rec.msg_id,
                            "clone_id": crec.clone_id,
                        }));
                    }
                    super::restart_recovery::RecoveryDecision::NeedsManualButton => {}
                    super::restart_recovery::RecoveryDecision::AutoReplay => {
                        if rec.peer_bus.is_some() {
                            rec.replay_count = rec.replay_count.saturating_add(1);
                            let _ = super::restart_recovery::save_pending_restart(&state_dir, &rec);
                            if super::peer_bus::replay_interrupted_peer_bus_turn(
                                &spec_cu.ipc_ctx,
                                &rec,
                            ) {
                                let _ = super::emit(json!({
                                    "restart_recovery_dispatched": rec.msg_id,
                                    "clone_id": crec.clone_id,
                                    "peer_bus": true,
                                    "attempt": rec.replay_count,
                                }));
                            }
                            continue;
                        }
                        if crec.watermark > rec.msg_id {
                            super::restart_recovery::clear_pending_restart(&state_dir);
                            continue;
                        }
                        let (Some(ch), Some(mid), Some(sid)) = (
                            Id::new(rec.channel_id),
                            Id::new(rec.msg_id),
                            Id::new(rec.sender_id),
                        ) else {
                            super::restart_recovery::clear_pending_restart(&state_dir);
                            continue;
                        };
                        rec.replay_count = rec.replay_count.saturating_add(1);
                        let _ = super::restart_recovery::save_pending_restart(&state_dir, &rec);
                        let origin = if rec.is_delegate {
                            crate::lane_runtime::InboundOrigin::SoloDelegate { sender_id: sid }
                        } else {
                            crate::lane_runtime::InboundOrigin::SoloOwner
                        };
                        let replay_msg = InboundMessage {
                            channel: ch,
                            id: mid,
                            content: rec.content.clone(),
                            msg_type: rec.msg_type,
                            reference_id: rec.reference_id.and_then(Id::new),
                            attachments: rec.attachments.clone(),
                            origin,
                            recovery_replay_attempt: rec.replay_count,
                        };
                        super::clone::spawn_owner_clone_turn(
                            Arc::clone(&d_cu),
                            Arc::clone(&spec_cu.clones),
                            Arc::clone(&spec_cu.api),
                            Arc::clone(&spec_cu.conv_locks),
                            Arc::clone(&spec_cu.overrides),
                            Arc::clone(&spec_cu.model_catalog),
                            Arc::clone(&spec_cu.echo_store),
                            Arc::clone(&spec_cu.ipc_ctx.session_pool),
                            Arc::clone(&spec_cu.ipc_ctx.ask_store),
                            Arc::clone(&spec_cu.live),
                            crec.clone(),
                            replay_msg,
                        );
                        let _ = super::emit(json!({
                            "restart_recovery_dispatched": rec.msg_id,
                            "clone_id": crec.clone_id,
                            "attempt": rec.replay_count,
                        }));
                    }
                }
            }
        });
}

fn run_bot_gateway(
    spec: BotGatewaySpec,
    daemon: Arc<ValidatedDaemon>,
    pool: Arc<LanePool<InboundMessage>>,
    collab_ledger: Option<Arc<Mutex<CollabLedger>>>,
    telemetry: Arc<DaemonTelemetry>,
) {
    let spec = Arc::new(spec);
    let dedupe = Arc::new(RecentMsgDedupe::new(RECENT_MSG_DEDUPE_CAP));
    let backoffs = [2u64, 5, 10, 20, 30];
    let mut attempt = 0usize;
    let mut commands_synced = false;
    let scopes_ok = || {
        spec.live_routes
            .iter()
            .all(|r| super::check::check_route_scope(&daemon, &spec.api, r))
    };
    while !super::STOPPING.load(Ordering::Acquire) {
        if daemon.check_daemon_legacy_guard().is_err() {
            super::STOPPING.store(true, Ordering::Release);
            break;
        }
        let open_res = Reader::open(
            spec.bot.bot.get(),
            &spec.header,
            Instant::now() + Duration::from_secs(25),
            |_| {
                Ok(!super::STOPPING.load(Ordering::Acquire)
                    && daemon.check_daemon_legacy_guard().is_ok()
                    && scopes_ok())
            },
        );
        let mut reader = match open_res {
            Ok(r) => r,
            Err(_) => {
                telemetry.set_bot_online(&spec.bot.actor_key, false);
                telemetry.inc_bot_reconnects(&spec.bot.actor_key);
                let wait = backoffs[attempt.min(backoffs.len() - 1)];
                attempt = attempt.saturating_add(1);
                let _ = super::emit(json!({
                    "reconnecting": true,
                    "bot": spec.bot.actor_key,
                    "backoff_secs": wait,
                }));
                super::sleep_interruptible(Duration::from_secs(wait));
                continue;
            }
        };
        let connected_at = Instant::now();
        telemetry.set_bot_online(&spec.bot.actor_key, true);
        if !commands_synced {
            let defs = build_guild_command_defs_with_prefix(
                &spec.bot.slash_commands,
                spec.bot.slash_description_prefix.as_deref(),
            );
            let ok = spec.api.sync_guild_commands(daemon.config.guild, &defs);
            commands_synced = ok;
            let _ = super::emit(json!({
                "slash_commands_synced": spec.bot.actor_key,
                "count": defs.len(),
                "ok": ok,
            }));
        }
        let _ = super::emit(json!({
            "bot_online": spec.bot.actor_key,
            "routes": spec.live_routes.len(),
        }));
        spawn_gateway_catchup(&spec, &daemon, &pool, &collab_ledger, &telemetry, &dedupe);
        let mut last_catchup_gen = telemetry.resume_catchup_gen();
        let dispatch = |frame: &Value| {
            if let Some(ev) = super::clone::parse_thread_update_event(frame, daemon.config.guild) {
                let decision = super::clone::handle_thread_update_sync(
                    &spec.ipc_ctx,
                    &spec.bot.actor_key,
                    &ev,
                    Instant::now(),
                );
                if matches!(
                    decision,
                    super::clone::ThreadSyncDecision::SyncedArchive
                        | super::clone::ThreadSyncDecision::SyncedRevive
                        | super::clone::ThreadSyncDecision::SyncedRename
                ) {
                    let _ = super::emit(json!({
                        "thread_sync": format!("{decision:?}"),
                        "thread_id": ev.thread_id,
                        "bot": spec.bot.actor_key,
                        "archived": ev.archived,
                        "locked": ev.locked,
                    }));
                }
                return;
            }
            if let Some(ch_names) =
                super::ingress::lint::parse_guild_create_channel_names(frame, daemon.config.guild)
            {
                super::ingress::lint::hydrate_guild_channel_names(
                    &spec.ipc_ctx,
                    &spec.bot.actor_key,
                    &ch_names,
                );
                return;
            }
            if let Some(ev) =
                super::ingress::lint::parse_channel_update_event(frame, daemon.config.guild)
            {
                let decision = super::ingress::lint::handle_channel_update_sync(
                    &spec.ipc_ctx,
                    &spec.bot.actor_key,
                    &ev,
                );
                if matches!(
                    decision,
                    super::ingress::lint::ChannelSyncDecision::SyncedRename
                ) {
                    let _ = super::emit(json!({
                        "channel_sync": format!("{decision:?}"),
                        "channel_id": ev.channel_id,
                        "bot": spec.bot.actor_key,
                    }));
                }
                return;
            }
            if let Some(parsed) =
                parse_modal_interaction(frame, daemon.config.guild, daemon.config.owner)
            {
                let locale = daemon
                    .locale_setting
                    .resolve_interaction(parsed.locale.as_deref(), parsed.guild_locale.as_deref());
                if !parsed.is_owner {
                    let _ = spec.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        crate::i18n::owner_only_notice(locale),
                    );
                    return;
                }
                if let Some(owner_bot) = parsed.custom_id.strip_prefix("bb:clone_submit:") {
                    let name = parsed
                        .fields
                        .get("name")
                        .map(|s| s.trim().to_owned())
                        .unwrap_or_default();
                    let engine = parsed
                        .fields
                        .get("engine")
                        .map(|s| s.trim().to_ascii_lowercase())
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "agy".to_owned());
                    let brief = parsed
                        .fields
                        .get("brief")
                        .map(|s| s.trim().to_owned())
                        .unwrap_or_default();
                    if !spec.api.respond_interaction_deferred_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                    ) {
                        return;
                    }
                    let ipc_bg = Arc::clone(&spec.ipc_ctx);
                    let api_bg = Arc::clone(&spec.api);
                    let owner_owned = owner_bot.to_owned();
                    let app_id = parsed.application_id;
                    let tok = parsed.token;
                    let _ = thread::Builder::new()
                        .name("modal-clone-spawn".to_owned())
                        .spawn(move || {
                            let res = super::clone::handle_clone_spawn(
                                &ipc_bg,
                                &owner_owned,
                                &name,
                                &engine,
                                None,
                                None,
                                None,
                                None,
                                false,
                                None,
                                false,
                                None,
                                &brief,
                            );
                            let card = if res["ok"] == true {
                                let tid = res["clone"]["thread_id"].as_u64().unwrap_or(0);
                                let cid = res["clone"]["clone_id"].as_str().unwrap_or("-");
                                let url = res["thread_url"].as_str().unwrap_or("");
                                let body = match locale {
                                    crate::i18n::Locale::En => format!(
                                        "Created **{name}** (`{cid}`) using `{engine}`.\nThread: <#{tid}> · [Open Thread]({url})"
                                    ),
                                    crate::i18n::Locale::ZhCn => format!(
                                        "已创建分身 **{name}**（`{cid}`，引擎 `{engine}`）。\n线程：<#{tid}> · [直达分身]({url})"
                                    ),
                                };
                                crate::components_v2::status_notice_card(
                                    0x2ECC71,
                                    locale.pick("🧬 Clone Created", "🧬 分身已创建"),
                                    &body,
                                    locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                                )
                            } else {
                                let err = res["error"].as_str().unwrap_or("unknown");
                                let body = match locale {
                                    crate::i18n::Locale::En => format!("Failed to spawn clone: `{err}`"),
                                    crate::i18n::Locale::ZhCn => format!("创建分身失败：`{err}`"),
                                };
                                crate::components_v2::status_notice_card(
                                    0xE74C3C,
                                    locale.pick("⚠️ Spawn Failed", "⚠️ 创建失败"),
                                    &body,
                                    locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                                )
                            };
                            let _ = api_bg.patch_interaction_original_v2(&app_id, &tok, &card);
                        });
                }
                return;
            }
            if let Some(parsed) =
                parse_slash_interaction(frame, daemon.config.guild, daemon.config.owner)
            {
                let slash_ctx = SlashContext {
                    daemon: &daemon,
                    api: &spec.api,
                    live_routes: &spec.live_routes,
                    cancellers: &spec.cancellers,
                    collab_ledger: collab_ledger.as_ref(),
                    desktop_hub: spec.desktop_hub.as_ref(),
                    telemetry: &telemetry,
                    overrides: &spec.overrides,
                    quota_store: &spec.quota_store,
                    model_catalog: &spec.model_catalog,
                    pagination: &spec.pagination,
                    echo_store: &spec.echo_store,
                    clones: Some(&spec.clones),
                    ipc_ctx: Some(&spec.ipc_ctx),
                    socket_path: &spec.socket_path,
                    readonly_slash_viewers: &spec.bot.readonly_slash_viewers,
                };
                handle_slash_interaction(&slash_ctx, parsed);
                return;
            }
            if let Some(parsed) =
                parse_button_interaction(frame, daemon.config.guild, daemon.config.owner)
            {
                let locale = daemon
                    .locale_setting
                    .resolve_interaction(parsed.locale.as_deref(), parsed.guild_locale.as_deref());
                if !is_component_interaction_authorized_for_daemon(
                    &daemon,
                    Some(&spec.clones),
                    &spec.bot.readonly_slash_viewers,
                    &parsed,
                ) {
                    let _ = spec.api.respond_interaction_ephemeral(
                        &parsed.interaction_id,
                        &parsed.token,
                        locale.pick("Owner only.", "仅限主人操作此按钮。"),
                    );
                    return;
                }
                match parsed.action {
                    ButtonAction::StopTurn { lane_key, msg_id } => {
                        if let Some(flag) = spec.cancellers.get(&lane_key) {
                            flag.store(true, Ordering::Release);
                        } else {
                            spec.clones.cancel(&lane_key);
                        }
                        let msg = locale.pick(
                            "-# ⏹ Stop requested; interrupting safely…",
                            "-# ⏹ 主人已点击停止，正在安全中断…",
                        );
                        if (parsed.message_flags & crate::components_v2::FLAG_IS_COMPONENTS_V2) != 0
                        {
                            let _ = spec.api.respond_interaction_update_v2(
                                &parsed.interaction_id,
                                &parsed.token,
                                crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                                &crate::components_v2::collapsed_subtext(msg),
                            );
                        } else {
                            let _ = spec.api.respond_interaction_update_clear(
                                &parsed.interaction_id,
                                &parsed.token,
                                msg,
                            );
                        }
                        let _ = super::emit(json!({
                            "owner_button_stop": msg_id,
                            "lane": lane_key,
                            "bot": spec.bot.actor_key,
                        }));
                    }
                    ButtonAction::CollabResume { chain_root } => {
                        if let Some(m) = &collab_ledger
                            && let Ok(mut ledger) = m.lock()
                        {
                            let _ = ledger.apply_owner_command(
                                parsed.channel_id,
                                parsed.message_id,
                                Some(chain_root),
                                OwnerCollabCommand::ResumeGrant {
                                    extra_turns: OWNER_RESUME_BONUS_TURNS,
                                },
                            );
                            let _ = ledger.apply_owner_command(
                                super::peer_bus::LOCAL_BUS_SURFACE_ID,
                                parsed.message_id,
                                Some(chain_root),
                                OwnerCollabCommand::ResumeGrant {
                                    extra_turns: OWNER_RESUME_BONUS_TURNS,
                                },
                            );
                        }
                        let updated = match locale {
                            crate::i18n::Locale::En => format!(
                                "{}\n-# ▶️ Owner granted +{OWNER_RESUME_BONUS_TURNS} turns.",
                                parsed.original_content.trim_end()
                            ),
                            crate::i18n::Locale::ZhCn => format!(
                                "{}\n-# ▶️ 主人已放行 +{OWNER_RESUME_BONUS_TURNS} 轮。",
                                parsed.original_content.trim_end()
                            ),
                        };
                        let _ = spec.api.respond_interaction_update(
                            &parsed.interaction_id,
                            &parsed.token,
                            Some(&updated),
                            &crate::lane_runtime::build_collab_escalation_components_in(
                                chain_root, true, locale,
                            ),
                        );
                        let _ = super::emit(json!({
                            "owner_button_resume": chain_root,
                            "channel": parsed.channel_id,
                            "bot": spec.bot.actor_key,
                        }));
                    }
                    ButtonAction::CollabClose { chain_root } => {
                        if let Some(m) = &collab_ledger
                            && let Ok(mut ledger) = m.lock()
                        {
                            let _ = ledger.apply_owner_command(
                                parsed.channel_id,
                                parsed.message_id,
                                Some(chain_root),
                                OwnerCollabCommand::HardClose,
                            );
                            let _ = ledger.apply_owner_command(
                                super::peer_bus::LOCAL_BUS_SURFACE_ID,
                                parsed.message_id,
                                Some(chain_root),
                                OwnerCollabCommand::HardClose,
                            );
                        }
                        for r in &spec.live_routes {
                            if r.spec.channel.get() == parsed.channel_id
                                && let Some(flag) = spec.cancellers.get(&r.spec.lane_key)
                            {
                                flag.store(true, Ordering::Release);
                            }
                        }
                        let updated = format!(
                            "{}\n{}",
                            parsed.original_content.trim_end(),
                            locale.pick(
                                "-# ⏹ Owner closed this collaboration chain.",
                                "-# ⏹ 主人已结案关闭此协作链。",
                            )
                        );
                        let _ = spec.api.respond_interaction_update(
                            &parsed.interaction_id,
                            &parsed.token,
                            Some(&updated),
                            &crate::lane_runtime::build_collab_escalation_components_in(
                                chain_root, true, locale,
                            ),
                        );
                        let _ = super::emit(json!({
                            "owner_button_close": chain_root,
                            "channel": parsed.channel_id,
                            "bot": spec.bot.actor_key,
                        }));
                    }
                    ButtonAction::CloneArchive { clone_id } => {
                        let (res, archived_rec) = super::clone::handle_clone_archive_core(
                            &spec.ipc_ctx,
                            &clone_id,
                            None,
                            false,
                        );
                        if res["ok"] == true {
                            let label = match locale {
                                crate::i18n::Locale::En => {
                                    format!("-# 📦 Archived `{clone_id}`")
                                }
                                crate::i18n::Locale::ZhCn => {
                                    format!("-# 📦 已软归档 `{clone_id}`")
                                }
                            };
                            let card = build_clone_archive_v2_card(&clone_id, &label, true, locale);
                            let _ = spec.api.respond_interaction_update_v2(
                                &parsed.interaction_id,
                                &parsed.token,
                                crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                                &card,
                            );
                            if let Some(rec) = archived_rec {
                                let receipt = std::num::NonZeroU64::new(parsed.channel_id)
                                    .zip(std::num::NonZeroU64::new(parsed.message_id))
                                    .map(|(channel, message_id)| {
                                        super::lifecycle_hooks::LifecycleReceiptTarget::ArchiveV2Card {
                                            channel,
                                            message_id,
                                            clone_id,
                                            base_label: label,
                                            locale,
                                        }
                                    });
                                spec.ipc_ctx.lifecycle_runner.spawn_hooks(
                                    &spec.ipc_ctx.daemon.hot_lifecycle_hooks(),
                                    crate::daemon_config::LifecycleHookEvent::CloneArchive,
                                    super::lifecycle_hooks::LifecycleHookTrigger::Button,
                                    rec,
                                    None,
                                    spec.ipc_ctx.daemon.config.state_dir.clone(),
                                    Some(Arc::clone(&spec.api)),
                                    receipt,
                                );
                            }
                        } else {
                            let err = res["error"].as_str().unwrap_or("unknown");
                            let card = crate::components_v2::status_notice_card(
                                0xE74C3C,
                                locale.pick("⚠️ Archive Failed", "⚠️ 归档失败"),
                                &format!("`{err}`"),
                                locale
                                    .pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                            );
                            let _ = spec.api.respond_interaction_ephemeral_v2(
                                &parsed.interaction_id,
                                &parsed.token,
                                &card,
                            );
                        }
                    }
                    ButtonAction::OpenCloneModal { owner_bot } => {
                        let modal = build_spawn_clone_modal(&owner_bot, locale);
                        let _ = spec.api.respond_interaction_modal(
                            &parsed.interaction_id,
                            &parsed.token,
                            &modal,
                        );
                    }
                    ButtonAction::AskAnswer {
                        ref token,
                        ref value,
                    } => {
                        super::ask::handle_ask_interaction(
                            &spec.ipc_ctx,
                            &spec.api,
                            &parsed,
                            token,
                            value,
                            locale,
                        );
                    }
                    ButtonAction::CockpitRefresh => {
                        let _ = spec.api.respond_interaction_deferred_update(
                            &parsed.interaction_id,
                            &parsed.token,
                        );
                        if let Some(ref ck) = spec.cockpit {
                            ck.request_force_refresh();
                        }
                    }
                    ButtonAction::CockpitClearRecent => {
                        let updated_inline = if let Some(ref ck) = spec.cockpit
                            && let Some(components) = ck.clear_recent_and_render_v2()
                        {
                            if spec.api.respond_interaction_update_v2(
                                &parsed.interaction_id,
                                &parsed.token,
                                crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                                &components,
                            ) {
                                true
                            } else {
                                ck.invalidate_sync_cache_and_request_sync();
                                false
                            }
                        } else {
                            false
                        };
                        if !updated_inline {
                            let _ = spec.api.respond_interaction_deferred_update(
                                &parsed.interaction_id,
                                &parsed.token,
                            );
                            if super::cockpit::clear_recent_completions()
                                && let Some(ref ck) = spec.cockpit
                            {
                                ck.request_immediate_sync();
                            }
                        }
                    }
                    ButtonAction::CockpitBrowseClones { owner_bot } => {
                        let trace_reg = super::trace_observer::global_trace_registry();
                        let content = super::cockpit::render_idle_clones_ephemeral_with_federation(
                            &daemon,
                            &spec.clones,
                            spec.desktop_hub.as_deref(),
                            trace_reg.as_deref(),
                            spec.ipc_ctx.federation.as_deref(),
                            &owner_bot,
                            locale,
                        );
                        let _ = spec.api.respond_interaction_ephemeral(
                            &parsed.interaction_id,
                            &parsed.token,
                            &content,
                        );
                    }
                    ButtonAction::CockpitNodeDetail { node_id } => {
                        if !parsed.is_owner {
                            let _ = spec.api.respond_interaction_ephemeral(
                                &parsed.interaction_id,
                                &parsed.token,
                                locale.pick("Owner only.", "仅主人可执行此操作。"),
                            );
                            return;
                        }
                        let snap = if let Some(ref ck) = spec.cockpit {
                            ck.snapshot_no_probe()
                        } else {
                            let card = crate::components_v2::status_notice_card(
                                0xF39C12,
                                locale.pick("Live Cockpit Unavailable", "运行中枢未启用"),
                                locale.pick(
                                    "Live Cockpit is disabled on this node.",
                                    "当前节点未启用实时运行中枢。",
                                ),
                                locale
                                    .pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
                            );
                            let _ = spec.api.respond_interaction_ephemeral_v2(
                                &parsed.interaction_id,
                                &parsed.token,
                                &card,
                            );
                            return;
                        };
                        let card =
                            super::cockpit::render_cockpit_node_detail_v2(&snap, &node_id, locale);
                        let _ = spec.api.respond_interaction_ephemeral_v2(
                            &parsed.interaction_id,
                            &parsed.token,
                            &card,
                        );
                    }
                    ButtonAction::ResumeInterrupted { lane_key, msg_id } => {
                        if !parsed.is_owner {
                            let _ = spec.api.respond_interaction_ephemeral(
                                &parsed.interaction_id,
                                &parsed.token,
                                locale.pick("Owner only.", "仅主人可执行此操作。"),
                            );
                            return;
                        }
                        if let Some(lctx) = spec.ipc_ctx.lane_contexts.get(&lane_key) {
                            let Some(mut rec) =
                                super::restart_recovery::load_pending_restart(&lctx.state_dir)
                                    .filter(|r| r.msg_id == msg_id)
                            else {
                                let _ = spec.api.respond_interaction_ephemeral(
                                    &parsed.interaction_id,
                                    &parsed.token,
                                    locale.pick(
                                        "This interrupted turn is no longer pending.",
                                        "该中断回合已不存在或已继续处理。",
                                    ),
                                );
                                return;
                            };
                            rec.replay_count = rec.replay_count.saturating_add(1);
                            let _ = super::restart_recovery::save_pending_restart(
                                &lctx.state_dir,
                                &rec,
                            );
                            if rec.peer_bus.is_some() {
                                let _ = super::peer_bus::replay_interrupted_peer_bus_turn(
                                    &spec.ipc_ctx,
                                    &rec,
                                );
                                let _ = spec.api.respond_interaction_update_v2(
                                    &parsed.interaction_id,
                                    &parsed.token,
                                    crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                                    &crate::components_v2::collapsed_subtext(
                                        crate::i18n::resumed_interrupted_notice(locale),
                                    ),
                                );
                                return;
                            }
                            let (Some(ch), Some(mid), Some(sid)) = (
                                Id::new(rec.channel_id),
                                Id::new(rec.msg_id),
                                Id::new(rec.sender_id),
                            ) else {
                                return;
                            };
                            let origin = if rec.is_delegate {
                                crate::lane_runtime::InboundOrigin::SoloDelegate { sender_id: sid }
                            } else {
                                crate::lane_runtime::InboundOrigin::SoloOwner
                            };
                            let replay_msg = InboundMessage {
                                channel: ch,
                                id: mid,
                                content: rec.content.clone(),
                                msg_type: rec.msg_type,
                                reference_id: rec.reference_id.and_then(Id::new),
                                attachments: rec.attachments.clone(),
                                origin,
                                recovery_replay_attempt: rec.replay_count,
                            };
                            telemetry.inc_lane_queued(&lane_key);
                            if pool.dispatch(&lane_key, replay_msg).is_err() {
                                telemetry.dec_lane_queued(&lane_key);
                            }
                            let _ = spec.api.respond_interaction_update_v2(
                                &parsed.interaction_id,
                                &parsed.token,
                                crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                                &crate::components_v2::collapsed_subtext(
                                    crate::i18n::resumed_interrupted_notice(locale),
                                ),
                            );
                            return;
                        }
                        if let Some(crec) = spec
                            .clones
                            .get(&lane_key)
                            .filter(|r| r.status == super::clone::CloneStatus::Active)
                        {
                            let state_dir = super::clone::clone_state_dir(&daemon, &crec.clone_id);
                            let Some(mut rec) =
                                super::restart_recovery::load_pending_restart(&state_dir)
                                    .filter(|r| r.msg_id == msg_id)
                            else {
                                let _ = spec.api.respond_interaction_ephemeral(
                                    &parsed.interaction_id,
                                    &parsed.token,
                                    locale.pick(
                                        "This interrupted turn is no longer pending.",
                                        "该中断回合已不存在或已继续处理。",
                                    ),
                                );
                                return;
                            };
                            rec.replay_count = rec.replay_count.saturating_add(1);
                            let _ = super::restart_recovery::save_pending_restart(&state_dir, &rec);
                            if rec.peer_bus.is_some() {
                                let _ = super::peer_bus::replay_interrupted_peer_bus_turn(
                                    &spec.ipc_ctx,
                                    &rec,
                                );
                                let _ = spec.api.respond_interaction_update_v2(
                                    &parsed.interaction_id,
                                    &parsed.token,
                                    crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                                    &crate::components_v2::collapsed_subtext(
                                        crate::i18n::resumed_interrupted_notice(locale),
                                    ),
                                );
                                return;
                            }
                            let (Some(ch), Some(mid), Some(sid)) = (
                                Id::new(rec.channel_id),
                                Id::new(rec.msg_id),
                                Id::new(rec.sender_id),
                            ) else {
                                return;
                            };
                            let origin = if rec.is_delegate {
                                crate::lane_runtime::InboundOrigin::SoloDelegate { sender_id: sid }
                            } else {
                                crate::lane_runtime::InboundOrigin::SoloOwner
                            };
                            let replay_msg = InboundMessage {
                                channel: ch,
                                id: mid,
                                content: rec.content.clone(),
                                msg_type: rec.msg_type,
                                reference_id: rec.reference_id.and_then(Id::new),
                                attachments: rec.attachments.clone(),
                                origin,
                                recovery_replay_attempt: rec.replay_count,
                            };
                            super::clone::spawn_owner_clone_turn(
                                Arc::clone(&daemon),
                                Arc::clone(&spec.clones),
                                Arc::clone(&spec.api),
                                Arc::clone(&spec.conv_locks),
                                Arc::clone(&spec.overrides),
                                Arc::clone(&spec.model_catalog),
                                Arc::clone(&spec.echo_store),
                                Arc::clone(&spec.ipc_ctx.session_pool),
                                Arc::clone(&spec.ipc_ctx.ask_store),
                                Arc::clone(&spec.live),
                                crec,
                                replay_msg,
                            );
                            let _ = spec.api.respond_interaction_update_v2(
                                &parsed.interaction_id,
                                &parsed.token,
                                crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
                                &crate::components_v2::collapsed_subtext(
                                    crate::i18n::resumed_interrupted_notice(locale),
                                ),
                            );
                            return;
                        }
                        let _ = spec.api.respond_interaction_ephemeral(
                            &parsed.interaction_id,
                            &parsed.token,
                            locale
                                .pick("Target lane or clone not found.", "未找到目标车道或分身。"),
                        );
                    }
                    ButtonAction::QuotaView { .. }
                    | ButtonAction::QuotaRefresh { .. }
                    | ButtonAction::ModelSelect { .. }
                    | ButtonAction::ModelEngine { .. }
                    | ButtonAction::ModelEngineConfirm { .. }
                    | ButtonAction::ModelEngineCancel { .. }
                    | ButtonAction::ModelEffort { .. }
                    | ButtonAction::ModelReset { .. }
                    | ButtonAction::ModelFastToggle { .. }
                    | ButtonAction::LaneCompact { .. }
                    | ButtonAction::LaneRotate { .. }
                    | ButtonAction::JobsNode { .. }
                    | ButtonAction::JobsOwner { .. }
                    | ButtonAction::JobsView { .. }
                    | ButtonAction::JobsSubfilter { .. }
                    | ButtonAction::JobsRefresh { .. }
                    | ButtonAction::JobsDispatch { .. }
                    | ButtonAction::PageTurn { .. }
                    | ButtonAction::SttToggle { .. } => {
                        let slash_ctx = SlashContext {
                            daemon: &daemon,
                            api: &spec.api,
                            live_routes: &spec.live_routes,
                            cancellers: &spec.cancellers,
                            collab_ledger: collab_ledger.as_ref(),
                            desktop_hub: spec.desktop_hub.as_ref(),
                            telemetry: &telemetry,
                            overrides: &spec.overrides,
                            quota_store: &spec.quota_store,
                            model_catalog: &spec.model_catalog,
                            pagination: &spec.pagination,
                            echo_store: &spec.echo_store,
                            clones: Some(&spec.clones),
                            ipc_ctx: Some(&spec.ipc_ctx),
                            socket_path: &spec.socket_path,
                            readonly_slash_viewers: &spec.bot.readonly_slash_viewers,
                        };
                        handle_component_interaction(&slash_ctx, parsed);
                    }
                }
                return;
            }
            if let Some((ch, msg_id)) = parse_owner_brake_reaction(
                frame,
                daemon.config.guild,
                daemon.config.owner,
                &spec.collab_routes,
            ) {
                let triggered = collab_ledger
                    .as_ref()
                    .and_then(|m| m.lock().ok())
                    .and_then(|mut l| l.trigger_owner_brake(ch.get(), msg_id.get(), "🟥").ok())
                    .unwrap_or(false);
                if triggered {
                    for r in &spec.live_routes {
                        if r.spec.channel == ch
                            && let Some(flag) = spec.cancellers.get(&r.spec.lane_key)
                        {
                            flag.store(true, Ordering::Release);
                        }
                    }
                    let _ = super::emit(json!({
                        "owner_brake": ch,
                        "message": msg_id,
                        "bot": spec.bot.actor_key,
                    }));
                }
                return;
            }
            if let Some(ch) = super::cockpit::parse_owner_seen_checkmark_reaction(
                frame,
                daemon.config.guild,
                daemon.config.owner,
            ) {
                super::cockpit::mark_channel_seen(ch.get());
            }
            if let Some((ch, msg_id, hook)) = super::reaction_hooks::parse_owner_reaction_hook(
                frame,
                daemon.config.guild,
                daemon.config.owner,
                &daemon.hot_reaction_hooks(),
            ) {
                let target_meta = spec
                    .live_routes
                    .iter()
                    .find(|r| r.spec.channel == ch)
                    .map(|r| {
                        (
                            false,
                            r.bot.actor_key.clone(),
                            None,
                            None,
                            r.spec.trust_domain.clone(),
                        )
                    })
                    .or_else(|| {
                        spec.clones
                            .find_by_thread_id(ch.get())
                            .filter(|c| c.owner_bot == spec.bot.actor_key)
                            .map(|c| {
                                (
                                    true,
                                    c.owner_bot,
                                    Some(c.clone_id),
                                    Some(c.name),
                                    c.trust_domain,
                                )
                            })
                    });
                if let Some((is_thread, bot_actor, clone_id, clone_name, trust_domain)) =
                    target_meta
                {
                    spec.reaction_runner.spawn_hook_execution(
                        Arc::clone(&spec.api),
                        daemon.config.guild,
                        ch,
                        msg_id,
                        is_thread,
                        bot_actor,
                        clone_id,
                        clone_name,
                        trust_domain,
                        hook,
                        daemon.config.state_dir.clone(),
                    );
                }
            }
            let _ = dispatch_inbound_message(
                &spec,
                &daemon,
                &pool,
                &collab_ledger,
                &telemetry,
                &dedupe,
                frame,
            );
        };
        let mut healthy = false;
        while !super::STOPPING.load(Ordering::Acquire) {
            if daemon.check_daemon_legacy_guard().is_err() {
                super::STOPPING.store(true, Ordering::Release);
                break;
            }
            if connected_at.elapsed() >= Duration::from_secs(60) {
                healthy = true;
            }
            let cur_catchup_gen = telemetry.resume_catchup_gen();
            if cur_catchup_gen != last_catchup_gen && !telemetry.is_draining() {
                last_catchup_gen = cur_catchup_gen;
                spawn_gateway_catchup(&spec, &daemon, &pool, &collab_ledger, &telemetry, &dedupe);
            }
            match reader.poll(Instant::now() + Duration::from_secs(15), |_| {
                Ok(!super::STOPPING.load(Ordering::Acquire)
                    && daemon.check_daemon_legacy_guard().is_ok()
                    && scopes_ok())
            }) {
                Ok(PollOutcome::Idle | PollOutcome::Control) => (),
                Ok(PollOutcome::Dispatch { frame, .. }) => dispatch(&frame),
                Ok(PollOutcome::Restored { frames, .. }) => {
                    for (_, frame) in frames {
                        dispatch(&frame);
                    }
                }
                Ok(PollOutcome::Unrecoverable { .. }) | Err(_) => break,
            }
        }
        telemetry.set_bot_online(&spec.bot.actor_key, false);
        if healthy {
            attempt = 0;
        }
        if !super::STOPPING.load(Ordering::Acquire) {
            telemetry.inc_bot_reconnects(&spec.bot.actor_key);
            let wait = backoffs[attempt.min(backoffs.len() - 1)];
            attempt = attempt.saturating_add(1);
            super::sleep_interruptible(Duration::from_secs(wait));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::desktop_pull::{DesktopIpcRequest, ipc_call};
    use std::fs;

    #[test]
    fn dual_bot_lane_pool_runs_concurrently_without_slow_lane_blocking_fast_lane() {
        let done = Arc::new(Mutex::new(Vec::<String>::new()));
        let done_ref = Arc::clone(&done);
        let pool = LanePool::spawn(
            vec!["batonbird-solo".to_owned(), "lead-ops-solo".to_owned()],
            8,
            move |lane| {
                let name = lane.to_owned();
                let log = Arc::clone(&done_ref);
                Box::new(move |delay_ms: u64| {
                    if delay_ms > 0 {
                        thread::sleep(Duration::from_millis(delay_ms));
                    }
                    log.lock().unwrap().push(name.clone());
                })
            },
        );
        pool.dispatch("batonbird-solo", 300).unwrap();
        pool.dispatch("lead-ops-solo", 0).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if done.lock().unwrap().iter().any(|s| s == "lead-ops-solo") {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(done.lock().unwrap().as_slice(), &["lead-ops-solo"]);
        pool.shutdown();
        assert_eq!(
            done.lock().unwrap().as_slice(),
            &["lead-ops-solo", "batonbird-solo"]
        );
    }

    #[test]
    fn status_cli_parser_and_human_formatter_and_ipc_roundtrip() {
        let a_default = vec!["status".to_owned()];
        let (_, json_default, stats_default) =
            super::super::cli::parse_cli_status_args(&a_default).unwrap();
        assert!(!json_default);
        assert!(!stats_default);

        let a_json = vec![
            "status".to_owned(),
            "--socket".to_owned(),
            "/tmp/bb-test.sock".to_owned(),
            "--json".to_owned(),
            "--stats".to_owned(),
        ];
        let (sock_arg, json_flag, stats_flag) =
            super::super::cli::parse_cli_status_args(&a_json).unwrap();
        assert_eq!(sock_arg, PathBuf::from("/tmp/bb-test.sock"));
        assert!(json_flag);
        assert!(stats_flag);

        let a_bad = vec!["status".to_owned(), "--bogus".to_owned()];
        assert_eq!(
            super::super::cli::parse_cli_status_args(&a_bad).unwrap_err(),
            "unknown_flag"
        );

        let dir =
            std::env::temp_dir().join(format!("batonbird-daemon-status-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("status.sock");
        let qdir = dir.join("q");
        let cfg = crate::daemon_config::DaemonConfig::from_json_bytes(
            &serde_json::to_vec(&json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": dir.join("state"),
                "desktop_socket": sock,
                "bots": [
                    {"actor_key": "lead-main", "bot": 40, "keychain_service": "svc", "keychain_account": "lead-main"},
                    {"actor_key": "family", "bot": 30, "keychain_service": "svc", "keychain_account": "fam"}
                ],
                "routes": [
                    {
                        "lane_key": "lead-main-solo",
                        "channel": 100,
                        "bot_actor": "lead-main",
                        "surface": {"kind": "private_solo"},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": qdir,
                            "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                        }
                    },
                    {
                        "lane_key": "family-budget",
                        "channel": 500,
                        "bot_actor": "family",
                        "trust_domain": "family_restricted",
                        "surface": {
                            "kind": "shared_locked",
                            "allowed_senders": [1, 99],
                            "require_mention": true
                        },
                        "runtime": {
                            "kind": "agy",
                            "cwd": dir,
                            "executable": crate::platform::paths::test_dummy_executable(),
                            "conversation": "33333333-4444-5555-6666-777777777777",
                            "profile": 10,
                            "worker": 11,
                            "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                            "sandbox": true
                        }
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let daemon = Arc::new(ValidatedDaemon::compile(cfg).unwrap());
        let telemetry = Arc::new(super::super::telemetry::DaemonTelemetry::new(&daemon));
        telemetry.set_bot_online("lead-main", true);
        telemetry.set_bot_online("family", true);
        telemetry.inc_lane_queued("family-budget");

        let mut queues = BTreeMap::new();
        queues.insert("lead-main".to_owned(), DesktopQueue::open(&qdir).unwrap());
        let hub = Arc::new(DesktopHub::new(queues));

        let stopping = Arc::new(AtomicBool::new(false));
        let d_srv = Arc::clone(&daemon);
        let t_srv = Arc::clone(&telemetry);
        let h_srv = Arc::clone(&hub);
        let s_srv = sock.clone();
        let srv = spawn_ipc_server(
            sock.clone(),
            Arc::clone(&stopping),
            Arc::new(move |req| match req {
                DesktopIpcRequest::Status => t_srv.snapshot(&d_srv, Some(&h_srv), &s_srv),
                _ => json!({"ok": false, "error": "unsupported"}),
            }),
        )
        .unwrap();

        let resp = ipc_call(&sock, &DesktopIpcRequest::Status).unwrap();
        assert_eq!(resp["ok"], true);
        assert_eq!(resp["healthy"], true);
        assert_eq!(resp["idle"], false);
        assert_eq!(resp["legacy_guard_ok"], true);
        assert_eq!(resp["desktop"][0]["bot"], "lead-main");
        assert_eq!(resp["desktop"][0]["waiter_online"], false);

        let human = super::super::cli::format_status_human(&resp);
        assert!(human.contains("[HEALTHY]"));
        assert!(human.contains("state=BUSY"));
        assert!(human.contains("lead-main: online"));
        assert!(human.contains("family-budget (family):"));
        assert!(human.contains("[require_mention,sandbox]"));
        assert!(human.contains("consumer=offline"));

        telemetry.dec_lane_queued("family-budget");
        let resp_idle = ipc_call(&sock, &DesktopIpcRequest::Status).unwrap();
        assert_eq!(resp_idle["idle"], true);
        assert!(super::super::cli::format_status_human(&resp_idle).contains("state=IDLE"));

        stopping.store(true, Ordering::Release);
        wake_ipc_server(&sock);
        let _ = srv.join();
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn offline_check_accepts_active_codex_runtime_route() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("batonbird-daemon-slot-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let p = dir.join("codex.json");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "vic", "bot": 20, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "vic-solo",
                "channel": 200,
                "bot_actor": "vic",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "codex",
                    "cwd": dir,
                    "executable": crate::platform::paths::test_dummy_executable(),
                    "codex_home": dir,
                    "model": "gpt-6.3-astra",
                    "effort": "high",
                    "fast": false
                }
            }]
        });
        fs::write(&p, serde_json::to_vec(&doc).unwrap()).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o600)).unwrap();
        let res = super::super::check::offline_check(&p).unwrap();
        assert_eq!(res["daemon_offline_check"], true);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn offline_check_accepts_active_agy_persistent_runtime_route() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("batonbird-daemon-agy-acp-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let p = dir.join("agy-acp.json");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "lead", "bot": 20, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "lead-solo",
                "channel": 200,
                "bot_actor": "lead",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": dir,
                    "executable": crate::platform::paths::test_dummy_executable(),
                    "conversation": "11111111-2222-3333-4444-555555555555",
                    "profile": 1,
                    "worker": 2,
                    "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                    "sandbox": true,
                    "transport": "persistent"
                }
            }]
        });
        fs::write(&p, serde_json::to_vec(&doc).unwrap()).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o600)).unwrap();
        let res = super::super::check::offline_check(&p).unwrap();
        assert_eq!(res["daemon_offline_check"], true);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn solo_steer_prompt_preserves_attachments_and_quotes() {
        let owner = Id::new(1).unwrap();
        let bot = Id::new(2).unwrap();
        let ch = Id::new(100).unwrap();
        let ref_id = Id::new(90).unwrap();
        let att_meta = crate::lane_runtime::AttachmentMeta {
            id: Id::new(500).unwrap(),
            filename: "shot.png".to_owned(),
            content_type: Some("image/png".to_owned()),
            size: 1234,
            url: "https://cdn.discordapp.com/attachments/1/2/shot.png".to_owned(),
            duration_secs: None,
            is_voice_message: false,
        };

        // 1. Attachment-only message (empty text) yields non-empty steer prompt.
        let att_event = InboundMessage {
            channel: ch,
            id: Id::new(101).unwrap(),
            content: String::new(),
            msg_type: 0,
            reference_id: None,
            attachments: vec![att_meta.clone()],
            origin: crate::lane_runtime::InboundOrigin::SoloOwner,
            recovery_replay_attempt: 0,
        };
        let prompt_att = compose_solo_steer_prompt(
            &att_event,
            &json!({}),
            owner,
            bot,
            Some("Helper"),
            |_| panic!("unexpected ref fetch"),
            |atts| {
                assert_eq!(atts.len(), 1);
                vec![(atts[0].clone(), Ok(PathBuf::from("/tmp/mock-shot.png")))]
            },
        );
        assert!(prompt_att.contains("[用户附件]"));
        assert!(prompt_att.contains("/tmp/mock-shot.png"));

        // 2. Inline referenced_message quote is preserved without extra fetch.
        let inline_event = InboundMessage {
            channel: ch,
            id: Id::new(102).unwrap(),
            content: "check this".to_owned(),
            msg_type: 19,
            reference_id: Some(ref_id),
            attachments: Vec::new(),
            origin: crate::lane_runtime::InboundOrigin::SoloOwner,
            recovery_replay_attempt: 0,
        };
        let auth_inline = json!({
            "referenced_message": {
                "id": "90",
                "channel_id": "100",
                "content": "previous bot note",
                "author": {"id": "2", "bot": true, "username": "Helper"}
            }
        });
        let prompt_inline = compose_solo_steer_prompt(
            &inline_event,
            &auth_inline,
            owner,
            bot,
            Some("Helper"),
            |_| panic!("inline quote should not trigger fetch"),
            |_| Vec::new(),
        );
        assert!(prompt_inline.contains("[引用消息 |"));
        assert!(prompt_inline.contains("previous bot note"));
        assert!(prompt_inline.contains("check this"));

        // 3. Fallback fetch_ref is used when authoritative payload has no inline quote.
        let prompt_fetched = compose_solo_steer_prompt(
            &inline_event,
            &json!({}),
            owner,
            bot,
            Some("Helper"),
            |id| {
                assert_eq!(id, ref_id);
                Some(json!({
                    "id": "90",
                    "channel_id": "100",
                    "content": "fetched owner line",
                    "author": {"id": "1", "bot": false}
                }))
            },
            |_| Vec::new(),
        );
        assert!(prompt_fetched.contains("[引用消息 |"));
        assert!(prompt_fetched.contains("fetched owner line"));
        assert!(prompt_fetched.contains("check this"));

        // 4. Empty text with no quote and no attachments remains empty.
        let empty_event = InboundMessage {
            channel: ch,
            id: Id::new(103).unwrap(),
            content: String::new(),
            msg_type: 0,
            reference_id: None,
            attachments: Vec::new(),
            origin: crate::lane_runtime::InboundOrigin::SoloOwner,
            recovery_replay_attempt: 0,
        };
        let prompt_empty = compose_solo_steer_prompt(
            &empty_event,
            &json!({}),
            owner,
            bot,
            Some("Helper"),
            |_| None,
            |_| Vec::new(),
        );
        assert!(prompt_empty.trim().is_empty());
    }

    #[test]
    fn ready_catchup_filters_15min_window_sorts_ascending_and_dedupes_idempotently() {
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };

        let now_ms = 1_798_260_000_000u64;
        let mk_id = |age_ms: u64, seq: u64| -> u64 {
            let ts = now_ms - age_ms - DISCORD_EPOCH_MS;
            (ts << 22) | seq
        };
        let floor_id = mk_id(20 * 60 * 1000, 1);
        let old_id = mk_id(16 * 60 * 1000, 2); // > 15 min old -> skip
        let recent_1 = mk_id(30 * 1000, 3);
        let recent_2 = mk_id(5 * 1000, 4);

        struct MockCatchup {
            old_id: u64,
            recent_1: u64,
            recent_2: u64,
        }
        impl Middleware for MockCatchup {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let path = req.uri().path();
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(r#"{"id":"11","bot":true}"#))
                        .unwrap());
                }
                if path == "/api/v10/channels/200/messages" {
                    let body = json!([
                        {"id": self.recent_2.to_string(), "channel_id": "200", "content": "second", "author": {"id": "1", "bot": false}},
                        {"id": self.old_id.to_string(), "channel_id": "200", "content": "too old", "author": {"id": "1", "bot": false}},
                        {"id": self.recent_1.to_string(), "channel_id": "200", "content": "first", "author": {"id": "1", "bot": false}},
                    ]);
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.to_string()))
                        .unwrap());
                }
                Ok(Response::builder()
                    .status(404)
                    .body(Body::builder().data(""))
                    .unwrap())
            }
        }

        let api = DiscordPreview::connect(
            PreviewHttp::fixture(MockCatchup {
                old_id,
                recent_1,
                recent_2,
            }),
            Id::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let guild = Id::new(3).unwrap();
        let ch = Id::new(200).unwrap();
        let frames =
            collect_catchup_frames(&api, guild, &[(ch, floor_id)], now_ms, CATCHUP_MAX_AGE_MS);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0]["t"], "MESSAGE_CREATE");
        assert_eq!(frames[0]["d"]["id"], recent_1.to_string());
        assert_eq!(frames[0]["d"]["guild_id"], "3");
        assert_eq!(frames[1]["d"]["id"], recent_2.to_string());
        assert_eq!(frames[1]["d"]["guild_id"], "3");

        let dedupe = RecentMsgDedupe::new(2);
        assert!(dedupe.try_claim(recent_1));
        assert!(!dedupe.try_claim(recent_1));
        assert!(dedupe.try_claim(recent_2));
        assert!(dedupe.try_claim(recent_2 + 1)); // evicts recent_1
        assert!(dedupe.try_claim(recent_1));
    }
}
