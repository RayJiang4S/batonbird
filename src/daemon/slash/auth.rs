use super::super::clone::CloneRegistry;
use super::super::model_catalog::ModelCatalogStore;
use super::super::overrides::RuntimeOverridesStore;
use super::super::quota::QuotaStore;
use super::super::telemetry::DaemonTelemetry;
use super::ParsedSlashInteraction;
use super::SlashInteractionKind;
use crate::collab::CollabLedger;
use crate::daemon_config::CompiledRoute;
use crate::daemon_config::ValidatedDaemon;
use crate::desktop_pull::DesktopHub;
use crate::lane_runtime::ButtonAction;
use crate::lane_runtime::ParsedButtonInteraction;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::num::NonZeroU64 as Id;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;

pub(crate) struct SlashContext<'a> {
    pub(crate) daemon: &'a Arc<ValidatedDaemon>,
    pub(crate) api: &'a Arc<DiscordPreview>,
    pub(crate) live_routes: &'a [CompiledRoute],
    pub(crate) cancellers: &'a BTreeMap<String, Arc<AtomicBool>>,
    pub(crate) collab_ledger: Option<&'a Arc<Mutex<CollabLedger>>>,
    pub(crate) desktop_hub: Option<&'a Arc<DesktopHub>>,
    pub(crate) telemetry: &'a Arc<DaemonTelemetry>,
    pub(crate) overrides: &'a Arc<RuntimeOverridesStore>,
    pub(crate) quota_store: &'a Arc<QuotaStore>,
    pub(crate) model_catalog: &'a Arc<ModelCatalogStore>,
    pub(crate) pagination: &'a Arc<super::super::pagination::PaginationStore>,
    pub(crate) echo_store: &'a Arc<super::super::media::TranscriptEchoStore>,
    pub(crate) clones: Option<&'a Arc<super::super::clone::CloneRegistry>>,
    pub(crate) ipc_ctx: Option<&'a Arc<super::super::desktop_ipc::DesktopIpcContext>>,
    pub(crate) socket_path: &'a Path,
    pub(crate) readonly_slash_viewers: &'a [Id],
}

pub(crate) fn is_readonly_slash_command(command_name: &str) -> bool {
    matches!(command_name, "status" | "quota" | "jobs")
}

pub(crate) fn is_ops_slash_command(command_name: &str) -> bool {
    matches!(command_name, "stop" | "compact" | "model" | "cmd")
}

pub(crate) fn is_channel_delegated_for_ops(
    daemon: &ValidatedDaemon,
    clones: Option<&CloneRegistry>,
    user_id: u64,
    channel_id: u64,
) -> bool {
    if let Some(c) = clones.and_then(|reg| reg.find_active_by_thread_id(channel_id)) {
        return daemon.is_delegate_ops_slash_allowed_for_clone(
            user_id,
            &c.owner_bot,
            &c.trust_domain,
        );
    }
    daemon
        .routes
        .iter()
        .find(|r| r.spec.mode.is_live() && r.spec.channel.get() == channel_id)
        .is_some_and(|r| daemon.is_delegate_ops_slash_allowed_for_route(user_id, r))
}

pub(crate) fn is_lane_key_delegated_for_ops(
    daemon: &ValidatedDaemon,
    clones: Option<&CloneRegistry>,
    user_id: u64,
    lane_key: &str,
) -> bool {
    if let Some(c) = clones
        .and_then(|reg| reg.get(lane_key))
        .filter(|c| c.status == crate::daemon::clone::CloneStatus::Active)
    {
        return daemon.is_delegate_ops_slash_allowed_for_clone(
            user_id,
            &c.owner_bot,
            &c.trust_domain,
        );
    }
    daemon
        .routes
        .iter()
        .find(|r| r.spec.mode.is_live() && r.spec.lane_key == lane_key)
        .is_some_and(|r| daemon.is_delegate_ops_slash_allowed_for_route(user_id, r))
}

#[cfg(test)]
pub(crate) fn is_slash_interaction_authorized(
    parsed: &ParsedSlashInteraction,
    readonly_viewers: &[Id],
) -> bool {
    if parsed.is_owner {
        return true;
    }
    if parsed.kind != SlashInteractionKind::Command {
        return false;
    }
    parsed.user_id.is_some_and(|uid| {
        is_readonly_slash_command(&parsed.command_name)
            && readonly_viewers.iter().any(|v| v.get() == uid)
    })
}

pub(crate) fn is_slash_interaction_authorized_for_ctx(
    ctx: &SlashContext<'_>,
    parsed: &ParsedSlashInteraction,
) -> bool {
    if parsed.is_owner {
        return true;
    }
    let Some(uid) = parsed.user_id else {
        return false;
    };
    if parsed.kind == SlashInteractionKind::Command
        && is_readonly_slash_command(&parsed.command_name)
    {
        return ctx.readonly_slash_viewers.iter().any(|v| v.get() == uid)
            || ctx.daemon.is_delegate_readonly_slash_allowed(uid);
    }
    if is_ops_slash_command(&parsed.command_name) {
        return is_channel_delegated_for_ops(
            ctx.daemon,
            ctx.clones.map(std::sync::Arc::as_ref),
            uid,
            parsed.channel_id,
        );
    }
    false
}

pub(crate) fn is_readonly_component_action(action: &ButtonAction) -> bool {
    match action {
        ButtonAction::QuotaView { .. }
        | ButtonAction::QuotaRefresh { .. }
        | ButtonAction::JobsNode { .. }
        | ButtonAction::JobsOwner { .. }
        | ButtonAction::JobsView { .. }
        | ButtonAction::JobsSubfilter { .. }
        | ButtonAction::JobsRefresh { .. } => true,
        ButtonAction::PageTurn { namespace, .. } => namespace == "jobs" || namespace == "stt",
        ButtonAction::SttToggle { .. } => true,
        ButtonAction::ResumeInterrupted { .. } => false,
        ButtonAction::StopTurn { .. }
        | ButtonAction::CollabResume { .. }
        | ButtonAction::CollabClose { .. }
        | ButtonAction::ModelSelect { .. }
        | ButtonAction::ModelEngine { .. }
        | ButtonAction::ModelEngineConfirm { .. }
        | ButtonAction::ModelEngineCancel { .. }
        | ButtonAction::ModelEffort { .. }
        | ButtonAction::ModelReset { .. }
        | ButtonAction::ModelFastToggle { .. }
        | ButtonAction::LaneCompact { .. }
        | ButtonAction::LaneRotate { .. }
        | ButtonAction::JobsDispatch { .. }
        | ButtonAction::CloneArchive { .. }
        | ButtonAction::OpenCloneModal { .. }
        | ButtonAction::AskAnswer { .. }
        | ButtonAction::CockpitRefresh
        | ButtonAction::CockpitClearRecent
        | ButtonAction::CockpitBrowseClones { .. }
        | ButtonAction::CockpitNodeDetail { .. } => false,
    }
}

pub(crate) fn ops_component_lane_key(action: &ButtonAction) -> Option<&str> {
    match action {
        ButtonAction::StopTurn { lane_key, .. }
        | ButtonAction::ModelSelect { lane_key, .. }
        | ButtonAction::ModelEngine { lane_key, .. }
        | ButtonAction::ModelEngineConfirm { lane_key, .. }
        | ButtonAction::ModelEngineCancel { lane_key }
        | ButtonAction::ModelEffort { lane_key, .. }
        | ButtonAction::ModelReset { lane_key }
        | ButtonAction::ModelFastToggle { lane_key }
        | ButtonAction::LaneCompact { lane_key } => Some(lane_key.as_str()),
        _ => None,
    }
}

pub(super) fn button_action_audit_tag(action: &ButtonAction) -> &'static str {
    match action {
        ButtonAction::StopTurn { .. } => "stop_turn",
        ButtonAction::CollabResume { .. } => "collab_resume",
        ButtonAction::CollabClose { .. } => "collab_close",
        ButtonAction::QuotaView { .. } => "quota_view",
        ButtonAction::QuotaRefresh { .. } => "quota_refresh",
        ButtonAction::ModelSelect { .. } => "model_select",
        ButtonAction::ModelEngine { .. } => "model_engine",
        ButtonAction::ModelEngineConfirm { .. } => "model_engine_confirm",
        ButtonAction::ModelEngineCancel { .. } => "model_engine_cancel",
        ButtonAction::ModelEffort { .. } => "model_effort",
        ButtonAction::ModelReset { .. } => "model_reset",
        ButtonAction::ModelFastToggle { .. } => "model_fast_toggle",
        ButtonAction::LaneCompact { .. } => "lane_compact",
        ButtonAction::LaneRotate { .. } => "lane_rotate",
        ButtonAction::JobsNode { .. } => "jobs_node",
        ButtonAction::JobsOwner { .. } => "jobs_owner",
        ButtonAction::JobsView { .. } => "jobs_view",
        ButtonAction::JobsSubfilter { .. } => "jobs_sub",
        ButtonAction::JobsRefresh { .. } => "jobs_refresh",
        ButtonAction::JobsDispatch { .. } => "jobs_dispatch",
        ButtonAction::PageTurn { .. } => "page_turn",
        ButtonAction::CockpitRefresh => "cockpit_refresh",
        ButtonAction::CockpitClearRecent => "cockpit_clear_recent",
        ButtonAction::CockpitBrowseClones { .. } => "cockpit_browse_clones",
        ButtonAction::CockpitNodeDetail { .. } => "cockpit_node_detail",
        ButtonAction::CloneArchive { .. } => "clone_archive",
        ButtonAction::OpenCloneModal { .. } => "open_clone_modal",
        ButtonAction::AskAnswer { .. } => "ask_answer",
        ButtonAction::ResumeInterrupted { .. } => "resume_interrupted",
        ButtonAction::SttToggle { .. } => "stt_toggle",
    }
}

pub(super) fn build_delegate_interaction_audit_event(
    kind_field: &str,
    target: &str,
    access: &str,
    acting_user: u64,
    resource_owner: Id,
    channel_id: u64,
    delegate_label: Option<&str>,
) -> Value {
    let mut evt = json!({
        kind_field: target,
        "access": access,
        "acting_user": acting_user,
        "resource_owner": resource_owner,
        "channel": channel_id,
    });
    if let Some(lbl) = delegate_label {
        evt["delegate_label"] = json!(lbl);
    }
    evt
}

#[cfg(test)]
pub(crate) fn is_component_interaction_authorized(
    parsed: &ParsedButtonInteraction,
    readonly_viewers: &[Id],
) -> bool {
    parsed.is_owner
        || (is_readonly_component_action(&parsed.action)
            && readonly_viewers.iter().any(|v| v.get() == parsed.user_id))
}

pub(crate) fn is_component_interaction_authorized_for_daemon(
    daemon: &ValidatedDaemon,
    clones: Option<&CloneRegistry>,
    readonly_viewers: &[Id],
    parsed: &ParsedButtonInteraction,
) -> bool {
    if parsed.is_owner {
        return true;
    }
    if is_readonly_component_action(&parsed.action) {
        return readonly_viewers.iter().any(|v| v.get() == parsed.user_id)
            || daemon.is_delegate_readonly_slash_allowed(parsed.user_id);
    }
    if let Some(lane_key) = ops_component_lane_key(&parsed.action) {
        return is_lane_key_delegated_for_ops(daemon, clones, parsed.user_id, lane_key);
    }
    false
}
