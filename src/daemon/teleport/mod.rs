//! Assistant Teleport (`v0.23.0` Phase 1 — headless Clone Threads).
//!
//! 5-stage industrial migration lifecycle modeled after Terraform `plan`,
//! Velero Pre/Post Hooks + OCI content-addressed manifests, chunked Reverse-WSS
//! streaming, 4-tier zero-write verification gates, and 2PC/Saga + `fencing_epoch`
//! single-writer cutover with cold-backup soak window and one-click rollback.
pub mod bundle;
pub mod compat;
pub mod manifest;
pub mod rpc;
pub mod verify;

use self::{
    bundle::{
        BundleCloneMeta, BundleKdfMode, TeleportPayload, build_payload_from_ir, open_bundle,
        seal_bundle,
    },
    manifest::{
        ZeroSecretManifest, collect_layer_c_assets, load_teleport_ignore, map_path_for_target_os,
        write_carried_asset_safe,
    },
    rpc::{
        PATH_CONTROL_TELEPORT_BACKFILL, PATH_CONTROL_TELEPORT_CHUNK, PATH_CONTROL_TELEPORT_COMMIT,
        PATH_CONTROL_TELEPORT_CUTOVER, PATH_CONTROL_TELEPORT_PREFLIGHT,
        PATH_CONTROL_TELEPORT_ROLLBACK, PATH_CONTROL_TELEPORT_STAGE, PATH_CONTROL_TELEPORT_VERIFY,
        TELEPORT_RAW_CHUNK_BYTES,
    },
    verify::{VerifyReport, build_local_path_vars, run_zero_write_verification_gate},
};
use crate::{
    collab::is_restricted_shared_domain,
    daemon::{
        clone::{CloneRecord, CloneStatus},
        desktop_ipc::DesktopIpcContext,
        engines::ActiveEngine,
        federation::{auth::sha256_hex, transport},
        ir::{
            CanonicalIrManifest, FidelityLevel, IrBuildInput, IrLineageHop, IrStore,
            build_and_persist_canonical_ir, extract_ledger_from_events, merge_ir_events,
        },
        media::base64_encode,
        wake::WakeRecord,
    },
    daemon_config::{NodeTrustTier, TransportMode},
    lane_runtime::{Result, ensure_private_dir},
    live_trace::now_epoch_secs,
};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub const TELEPORT_STATE_FILE: &str = "teleport-state.json";
pub const MAX_TELEPORT_HISTORY: usize = 32;
pub const TELEPORT_TERMINAL_TTL_SECS: i64 = 30 * 24 * 3600;
pub const TELEPORT_UPLOAD_TTL_SECS: i64 = 24 * 3600;
pub const DEFAULT_SOAK_HOURS: u64 = 24;
const TELEPORT_RPC_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeleportPhase {
    Planned,
    Quiesced,
    Bundled,
    Transferred,
    Staged,
    Verified,
    Soaking,
    Committed,
    RolledBack,
    Aborted,
}

impl TeleportPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Quiesced => "quiesced",
            Self::Bundled => "bundled",
            Self::Transferred => "transferred",
            Self::Staged => "staged",
            Self::Verified => "verified",
            Self::Soaking => "soaking",
            Self::Committed => "committed",
            Self::RolledBack => "rolled_back",
            Self::Aborted => "aborted",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Committed | Self::RolledBack | Self::Aborted)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TeleportRecord {
    pub teleport_id: String,
    pub clone_id: String,
    #[serde(default)]
    pub target_clone_id: String,
    pub source_node: String,
    pub target_node: String,
    pub source_owner: String,
    pub target_owner: String,
    pub source_thread_id: u64,
    #[serde(default)]
    pub target_thread_id: u64,
    pub thread_mode: String,
    pub source_engine: String,
    pub target_engine: String,
    pub fidelity: FidelityLevel,
    pub fencing_epoch: u64,
    pub phase: TeleportPhase,
    pub created_epoch: i64,
    pub updated_epoch: i64,
    #[serde(default)]
    pub soak_until_epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_sha256: Option<String>,
    #[serde(default)]
    pub bundle_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_report: Option<VerifyReport>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paused_wakes_snapshot: Vec<WakeRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct TeleportStateFile {
    version: u32,
    records: BTreeMap<String, TeleportRecord>,
}

pub struct TeleportStateStore;

impl TeleportStateStore {
    fn dir(state_dir: &Path) -> PathBuf {
        state_dir.join("teleport")
    }

    fn path(state_dir: &Path) -> PathBuf {
        Self::dir(state_dir).join(TELEPORT_STATE_FILE)
    }

    fn load(state_dir: &Path) -> TeleportStateFile {
        let Ok(raw) = fs::read(Self::path(state_dir)) else {
            return TeleportStateFile {
                version: 1,
                records: BTreeMap::new(),
            };
        };
        serde_json::from_slice(&raw).unwrap_or(TeleportStateFile {
            version: 1,
            records: BTreeMap::new(),
        })
    }

    fn save(state_dir: &Path, st: &TeleportStateFile) -> Result<()> {
        ensure_private_dir(&Self::dir(state_dir))?;
        let mut bytes = serde_json::to_vec_pretty(st).map_err(|_| "teleport_state_encode")?;
        bytes.push(b'\n');
        crate::platform::fs::write_private_file_atomic(&Self::path(state_dir), &bytes)
            .map_err(|_| "teleport_state_write")
    }

    pub fn upsert(state_dir: &Path, rec: &TeleportRecord) -> Result<()> {
        let mut st = Self::load(state_dir);
        st.version = 1;
        st.records.insert(rec.teleport_id.clone(), rec.clone());
        Self::save(state_dir, &st)
    }

    pub fn get(state_dir: &Path, teleport_id: &str) -> Option<TeleportRecord> {
        Self::load(state_dir).records.remove(teleport_id)
    }

    pub fn list(state_dir: &Path) -> Vec<TeleportRecord> {
        let mut items: Vec<TeleportRecord> = Self::load(state_dir).records.into_values().collect();
        items.sort_by_key(|r| std::cmp::Reverse(r.updated_epoch));
        items
    }

    /// Garbage-collect stale incomplete uploads (`>24h`) and old terminal records (`>30d`, keeping latest `32`).
    pub fn prune_stale(state_dir: &Path) -> usize {
        let now = now_epoch_secs();
        let mut removed = 0usize;
        let uploads = Self::dir(state_dir).join("uploads");
        if let Ok(rd) = fs::read_dir(&uploads) {
            for ent in rd.flatten() {
                let p = ent.path();
                if !p.is_dir() {
                    continue;
                }
                let mtime = fs::metadata(&p)
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .and_then(|t: SystemTime| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_secs() as i64)
                    .unwrap_or(0);
                if now.saturating_sub(mtime) > TELEPORT_UPLOAD_TTL_SECS
                    && fs::remove_dir_all(&p).is_ok()
                {
                    removed += 1;
                }
            }
        }
        if let Ok(rd) = fs::read_dir(Self::dir(state_dir)) {
            for ent in rd.flatten() {
                let p = ent.path();
                let fname = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                if !p.is_file() || !(fname.starts_with("staged-") && fname.ends_with(".json")) {
                    continue;
                }
                let mtime = fs::metadata(&p)
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .and_then(|t: SystemTime| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_secs() as i64)
                    .unwrap_or(0);
                if now.saturating_sub(mtime) > TELEPORT_TERMINAL_TTL_SECS
                    && fs::remove_file(&p).is_ok()
                {
                    removed += 1;
                }
            }
        }
        let mut st = Self::load(state_dir);
        let mut terminals: Vec<(i64, String)> = st
            .records
            .values()
            .filter(|r| r.phase.is_terminal())
            .map(|r| (r.updated_epoch, r.teleport_id.clone()))
            .collect();
        terminals.sort_by_key(|(ep, _)| *ep);
        let before = st.records.len();
        for (ep, id) in &terminals {
            if now.saturating_sub(*ep) > TELEPORT_TERMINAL_TTL_SECS {
                st.records.remove(id);
            }
        }
        for (_, id) in terminals {
            if st.records.len() <= MAX_TELEPORT_HISTORY {
                break;
            }
            st.records.remove(&id);
        }
        if st.records.len() != before {
            removed += before - st.records.len();
            let _ = Self::save(state_dir, &st);
        }
        removed
    }
}

fn generate_teleport_id() -> String {
    let mut bytes = [0u8; 6];
    let _ = SystemRandom::new().fill(&mut bytes);
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("tp-{}-{hex}", now_epoch_secs())
}

fn validate_source_clone_for_teleport(rec: &CloneRecord, allow_desktop_proxy: bool) -> Result<()> {
    if !allow_desktop_proxy && rec.desktop_actor.is_some() {
        return Err("teleport_desktop_phase2_only");
    }
    if rec.sandbox || is_restricted_shared_domain(&rec.trust_domain) {
        return Err("teleport_forbidden_domain_or_sandbox");
    }
    Ok(())
}

pub(crate) fn resolve_local_peer_transcript(
    lp: &crate::daemon_config::LocalPeerSpec,
) -> (Option<String>, Option<PathBuf>) {
    let conv_id = lp.effective_conversation();
    let explicit = lp
        .transcript_path
        .clone()
        .filter(|p| p.is_file())
        .or_else(|| {
            let cid = conv_id.as_deref()?;
            if let Some(home) = crate::platform::paths::user_home_dir() {
                let app_tp = home
                    .join(".gemini")
                    .join("antigravity")
                    .join("brain")
                    .join(cid)
                    .join(".system_generated")
                    .join("logs")
                    .join("transcript.jsonl");
                if app_tp.is_file() {
                    return Some(app_tp);
                }
            }
            ActiveEngine::Agy.adapter().resolve_native_transcript_path(
                cid,
                lp.workspace_root.as_deref(),
                None,
            )
        });
    (conv_id, explicit)
}

pub(crate) fn resolve_clone_source_transcript(
    ctx: &DesktopIpcContext,
    rec: &CloneRecord,
) -> (ActiveEngine, Option<String>, Option<PathBuf>) {
    if let Some(ref actor) = rec.desktop_actor {
        let lp = ctx.daemon.hot_local_peer(actor);
        let conv_id = rec
            .desktop_conversation
            .clone()
            .or_else(|| lp.as_ref().and_then(|p| p.effective_conversation()));
        let explicit = rec
            .desktop_transcript_path
            .clone()
            .filter(|p| p.is_file())
            .or_else(|| {
                lp.as_ref()
                    .and_then(|p| p.transcript_path.clone())
                    .filter(|p| p.is_file())
            })
            .or_else(|| {
                let cid = conv_id.as_deref()?;
                if let Some(home) = crate::platform::paths::user_home_dir() {
                    let app_tp = home
                        .join(".gemini")
                        .join("antigravity")
                        .join("brain")
                        .join(cid)
                        .join(".system_generated")
                        .join("logs")
                        .join("transcript.jsonl");
                    if app_tp.is_file() {
                        return Some(app_tp);
                    }
                }
                ActiveEngine::Agy.adapter().resolve_native_transcript_path(
                    cid,
                    Some(&rec.cwd),
                    None,
                )
            });
        return (ActiveEngine::Agy, conv_id, explicit);
    }
    let (eng, sid) = resolve_source_session(ctx, rec);
    (eng, sid, None)
}

pub(crate) struct BackfillMergeReport {
    pub prior_events: usize,
    pub incoming_events: usize,
    pub added_events: usize,
    pub merged_events: usize,
    pub fidelity: FidelityLevel,
}

/// Losslessly merge Canonical IR events from a `.bbtp` bundle into an existing active
/// headless clone without touching `clones.json`, `engine_sessions`, or workspace files.
pub(crate) fn merge_bundle_ir_into_existing_clone(
    state_dir: &Path,
    target_rec: &CloneRecord,
    payload: &TeleportPayload,
    target_cwd: &Path,
    local_node: &str,
    _locale: crate::i18n::Locale,
) -> Result<BackfillMergeReport> {
    if target_rec.desktop_actor.is_some() {
        return Err("teleport_target_desktop_unsupported");
    }
    if target_rec.sandbox || is_restricted_shared_domain(&target_rec.trust_domain) {
        return Err("teleport_forbidden_domain_or_sandbox");
    }
    if target_rec.status == CloneStatus::Archived {
        return Err("teleport_target_clone_archived");
    }
    let prior_manifest = IrStore::load_manifest(state_dir, &target_rec.clone_id);
    let prior_events = IrStore::load_events(state_dir, &target_rec.clone_id);
    let prior_ids: std::collections::BTreeSet<String> =
        prior_events.iter().map(|e| e.event_id.clone()).collect();
    let incoming_events = IrStore::decode_events_ndjson(&payload.ir_events_ndjson);
    let prior_count = prior_events.len();
    let incoming_count = incoming_events.len();

    // Place historical source events before current target events; deduplicate by event_id.
    let merged = merge_ir_events(incoming_events, prior_events);
    let added_events = merged
        .iter()
        .filter(|e| !prior_ids.contains(&e.event_id))
        .count();
    let merged_count = merged.len();
    let (decisions, open_tasks, facts) = extract_ledger_from_events(&merged);

    let mut hard_rules = prior_manifest
        .as_ref()
        .map(|m| m.hard_rules.clone())
        .unwrap_or_default();
    for rule in &payload.ir_manifest.hard_rules {
        if hard_rules.len() >= 16 {
            break;
        }
        if !hard_rules.iter().any(|h| h == rule) {
            hard_rules.push(rule.clone());
        }
    }
    let mut path_mappings = prior_manifest
        .as_ref()
        .map(|m| m.path_mappings.clone())
        .unwrap_or_default();
    let vars = build_local_path_vars(target_cwd);
    path_mappings.insert(
        "${WORKSPACE_ROOT}".to_owned(),
        map_path_for_target_os(
            "${WORKSPACE_ROOT}",
            &payload.manifest.source_os,
            crate::platform::paths::host_os_name(),
            &vars,
        ),
    );
    let mut lineage = prior_manifest
        .as_ref()
        .map(|m| m.lineage.clone())
        .unwrap_or_default();
    lineage.push(IrLineageHop {
        epoch: now_epoch_secs(),
        from_node: payload.manifest.source_node.clone(),
        to_node: local_node.to_owned(),
        from_engine: payload.ir_manifest.source_engine.clone(),
        to_engine: target_rec.engine.as_str().to_owned(),
        source_session_id: payload
            .ir_manifest
            .lineage
            .last()
            .and_then(|h| h.source_session_id.clone()),
        fidelity: payload.ir_manifest.fidelity,
        fencing_epoch: target_rec.fencing_epoch,
    });
    if lineage.len() > 32 {
        let drop_n = lineage.len() - 32;
        lineage.drain(..drop_n);
    }
    let fidelity = if !merged.is_empty()
        && (payload.ir_manifest.fidelity == FidelityLevel::L2SemanticIr
            || prior_manifest
                .as_ref()
                .is_some_and(|m| m.fidelity == FidelityLevel::L2SemanticIr))
    {
        FidelityLevel::L2SemanticIr
    } else {
        payload.ir_manifest.fidelity
    };
    let tool_calls = merged
        .iter()
        .filter(|e| e.kind == crate::daemon::ir::IrEventKind::ToolSummary)
        .count();
    let total_turns = merged
        .iter()
        .filter(|e| {
            matches!(
                e.kind,
                crate::daemon::ir::IrEventKind::UserMessage
                    | crate::daemon::ir::IrEventKind::AssistantMessage
            )
        })
        .count();
    let manifest = CanonicalIrManifest {
        schema_version: crate::daemon::ir::IR_SCHEMA_VERSION,
        actor_id: target_rec.clone_id.clone(),
        display_name: target_rec.name.clone(),
        owner_bot: target_rec.owner_bot.clone(),
        trust_domain: target_rec.trust_domain.clone(),
        source_node: payload.manifest.source_node.clone(),
        source_engine: target_rec.engine.as_str().to_owned(),
        model: target_rec.model.clone(),
        effort: target_rec.effort.clone(),
        transport: target_rec.transport.map(|t| t.as_str().to_owned()),
        cwd_logical: "${WORKSPACE_ROOT}".to_owned(),
        system_prompt_sha256: prior_manifest
            .as_ref()
            .and_then(|m| m.system_prompt_sha256.clone())
            .or_else(|| payload.ir_manifest.system_prompt_sha256.clone()),
        system_prompt_excerpt: prior_manifest
            .as_ref()
            .and_then(|m| m.system_prompt_excerpt.clone())
            .or_else(|| payload.ir_manifest.system_prompt_excerpt.clone()),
        initial_brief: target_rec
            .initial_brief
            .clone()
            .or_else(|| payload.ir_manifest.initial_brief.clone()),
        hard_rules,
        decisions,
        open_tasks,
        facts,
        workspace_git: prior_manifest.and_then(|m| m.workspace_git),
        path_mappings,
        fidelity,
        fidelity_notes: payload.ir_manifest.fidelity_notes.clone(),
        lineage,
        total_events: merged_count,
        total_turns,
        tool_calls,
        merged_from_prior_ir: prior_count > 0,
        stripped_handoff_envelopes: payload.ir_manifest.stripped_handoff_envelopes,
        updated_epoch: now_epoch_secs(),
    };
    IrStore::save(state_dir, &manifest, &merged)?;
    Ok(BackfillMergeReport {
        prior_events: prior_count,
        incoming_events: incoming_count,
        added_events,
        merged_events: merged_count,
        fidelity,
    })
}

fn forward_rpc_error(fallback_err: &str, status: u16, body: &Value) -> Value {
    let mut out = json!({
        "ok": false,
        "error": body["error"].as_str().unwrap_or(fallback_err),
        "status": status,
    });
    if let Some(map) = out.as_object_mut() {
        for key in [
            "source_trust_domain",
            "target_trust_domain",
            "allowed_trust_domains",
        ] {
            if let Some(val) = body.get(key) {
                map.insert(key.to_owned(), val.clone());
            }
        }
    }
    out
}

fn resolve_source_session<'a>(
    ctx: &'a DesktopIpcContext,
    rec: &'a CloneRecord,
) -> (ActiveEngine, Option<String>) {
    let ov = ctx.overrides.get(&rec.clone_id);
    let eng = ov
        .as_ref()
        .and_then(|o| o.last_active_engine)
        .or(rec.last_active_engine)
        .or_else(|| ov.as_ref().and_then(|o| o.engine))
        .unwrap_or(rec.engine);
    let sid = ov
        .as_ref()
        .and_then(|o| o.engine_sessions.get(eng.as_str()).cloned())
        .or_else(|| rec.engine_sessions.get(eng.as_str()).cloned());
    (eng, sid)
}

fn probe_source_fidelity(
    ctx: &DesktopIpcContext,
    rec: &CloneRecord,
    eng: ActiveEngine,
    sid: Option<&str>,
    explicit_transcript: Option<&Path>,
) -> FidelityLevel {
    if explicit_transcript.is_some_and(Path::is_file) {
        return FidelityLevel::L2SemanticIr;
    }
    if let Some(s) = sid
        && eng
            .adapter()
            .resolve_native_transcript_path(s, Some(&rec.cwd), None)
            .is_some()
    {
        return FidelityLevel::L2SemanticIr;
    }
    if IrStore::load_manifest(&ctx.daemon.config.state_dir, &rec.clone_id).is_some() {
        return FidelityLevel::L2SemanticIr;
    }
    FidelityLevel::L3SummaryFallback
}

fn probe_source_context_tokens(
    rec: &CloneRecord,
    eng: ActiveEngine,
    sid: Option<&str>,
) -> Option<u64> {
    let s = sid?;
    match eng {
        ActiveEngine::Agy => {
            let tp = eng
                .adapter()
                .resolve_native_transcript_path(s, Some(&rec.cwd), None)?;
            crate::daemon::context_tokens::read_agy_transcript_tokens(&tp).map(|u| u.used_tokens)
        }
        ActiveEngine::Codex => {
            let home = crate::platform::paths::user_home_dir()?;
            let codex_dir = home.join(".codex");
            crate::daemon::context_tokens::read_codex_session_tokens(&codex_dir.join("sessions"), s)
                .or_else(|| {
                    crate::daemon::context_tokens::read_codex_session_tokens(
                        &codex_dir.join("archived_sessions"),
                        s,
                    )
                })
                .map(|u| u.used_tokens)
        }
        ActiveEngine::Grok => None,
    }
}

fn estimate_hydration_tokens(
    ctx: &DesktopIpcContext,
    rec: &CloneRecord,
    target_engine: ActiveEngine,
) -> u64 {
    if let Some(p) = crate::daemon::ir::build_canonical_ir_hydration_prompt(
        &ctx.daemon.config.state_dir,
        &rec.clone_id,
        target_engine,
        "[PREFLIGHT_BUDGET_PROBE]",
        None,
        false,
        ctx.daemon.default_locale,
    ) {
        return compat::estimate_tokens_from_bytes(p.len() as u64);
    }
    let sys_bytes = rec
        .system_prompt_file
        .as_deref()
        .and_then(|p| fs::metadata(p).ok())
        .map(|m| m.len().min(32 * 1024))
        .unwrap_or(0);
    let brief_bytes = rec
        .initial_brief
        .as_deref()
        .map(|s| s.len() as u64)
        .unwrap_or(0);
    compat::estimate_tokens_from_bytes(sys_bytes.saturating_add(brief_bytes).saturating_add(2048))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_teleport_plan(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    target_node: &str,
    target_owner_opt: Option<&str>,
    target_engine_opt: Option<&str>,
    target_cwd_opt: Option<&str>,
    require_engine_binary: bool,
) -> Value {
    let res: Result<Value> = (|| {
        let locale = ctx.daemon.default_locale;
        let rec = ctx.clones.get(clone_id.trim()).ok_or("clone_not_found")?;
        validate_source_clone_for_teleport(&rec, true)?;
        let fed = ctx.federation.as_ref().ok_or("federation_disabled")?;
        let peer_cfg = fed
            .node_config(target_node.trim())
            .ok_or("federation_node_unknown")?;
        if peer_cfg.trust_tier != NodeTrustTier::SameOwner {
            return Err("federation_trust_tier_denied");
        }
        let (src_engine, src_sid, explicit_tp) = resolve_clone_source_transcript(ctx, &rec);
        let source_kind = if rec.desktop_actor.is_some() {
            "desktop_proxy"
        } else {
            "headless"
        };
        let target_engine = match target_engine_opt {
            Some(raw) => ActiveEngine::parse(raw).ok_or("bad_engine")?,
            None => src_engine,
        };
        let target_owner = target_owner_opt.unwrap_or(&rec.owner_bot);
        let zsm = ZeroSecretManifest::load_from_workspace(&rec.cwd)?;
        let fidelity = probe_source_fidelity(
            ctx,
            &rec,
            src_engine,
            src_sid.as_deref(),
            explicit_tp.as_deref(),
        );
        let source_os = crate::platform::paths::host_os_name();
        let resp = transport::send_rpc(
            fed,
            peer_cfg,
            "POST",
            PATH_CONTROL_TELEPORT_PREFLIGHT,
            &json!({
                "locale": locale.code(),
                "source_os": source_os,
                "target_owner": target_owner,
                "target_engine": target_engine.as_str(),
                "target_cwd": target_cwd_opt,
                "trust_domain": rec.trust_domain,
                "zero_secret_manifest": zsm,
                "require_engine_binary": require_engine_binary,
            }),
            TELEPORT_RPC_TIMEOUT,
        )?;
        if resp.status != 200 || resp.body["ok"] != true {
            return Ok(forward_rpc_error(
                "preflight_failed",
                resp.status,
                &resp.body,
            ));
        }
        let target_os = resp.body["target_os"].as_str().unwrap_or(source_os);
        let target_cwd_str = resp.body["target_cwd"]
            .as_str()
            .or(target_cwd_opt)
            .unwrap_or("");
        let source_context_tokens =
            probe_source_context_tokens(&rec, src_engine, src_sid.as_deref());
        let est_hydration_tokens = estimate_hydration_tokens(ctx, &rec, target_engine);
        let compat_report = compat::evaluate_cross_os_preflight(&compat::CrossOsPreflightInput {
            source_os,
            target_os,
            source_cwd: &rec.cwd,
            target_cwd: target_cwd_str,
            manifest: &zsm,
            target_engine,
            target_model: rec.model.as_deref(),
            source_context_tokens,
            estimated_hydration_tokens: est_hydration_tokens,
            system_prompt_file: rec.system_prompt_file.as_deref(),
            initial_brief: rec.initial_brief.as_deref(),
        });
        let mut manual_required: Vec<Value> = resp.body["manual_required"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for blocker in compat_report.blocker_messages() {
            manual_required.push(json!(blocker));
        }
        let warnings = compat_report.warning_messages();
        Ok(json!({
            "ok": true,
            "clone_id": rec.clone_id,
            "source_kind": source_kind,
            "source_node": fed.config.node_id,
            "target_node": peer_cfg.node_id,
            "source_os": source_os,
            "source_engine": src_engine.as_str(),
            "target_engine": target_engine.as_str(),
            "target_owner": target_owner,
            "target_os": target_os,
            "target_cwd": resp.body["target_cwd"],
            "disk_free_bytes": resp.body["disk_free_bytes"],
            "fidelity": fidelity.as_str(),
            "fidelity_badge": fidelity.badge(locale),
            "fidelity_explanation": fidelity.explanation(locale),
            "requires_degraded_ack": fidelity.requires_degraded_ack(),
            "satisfied": resp.body["satisfied"],
            "auto_carry": resp.body["auto_carry"],
            "manual_required": manual_required,
            "warnings": warnings,
            "cross_os_compat": compat_report,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_teleport_run(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    target_node: &str,
    target_owner_opt: Option<&str>,
    target_engine_opt: Option<&str>,
    target_cwd_opt: Option<&str>,
    target_thread_id: Option<u64>,
    stage_only: bool,
    allow_degraded: bool,
    soak_hours: u64,
    require_engine_binary: bool,
) -> Value {
    let locale = ctx.daemon.default_locale;
    let res: Result<Value> = (|| {
        let cid = clone_id.trim();
        let rec = ctx.clones.get(cid).ok_or("clone_not_found")?;
        validate_source_clone_for_teleport(&rec, true)?;
        if rec.status != CloneStatus::Active {
            return Err("clone_not_active");
        }
        let fed = ctx.federation.as_ref().ok_or("federation_disabled")?;
        let peer_cfg = fed
            .node_config(target_node.trim())
            .ok_or("federation_node_unknown")?;
        if peer_cfg.trust_tier != NodeTrustTier::SameOwner {
            return Err("federation_trust_tier_denied");
        }
        let secret = fed.load_node_secret(&peer_cfg.node_id)?;
        let (src_engine, src_sid, explicit_tp) = resolve_clone_source_transcript(ctx, &rec);
        let target_engine = match target_engine_opt {
            Some(raw) => ActiveEngine::parse(raw).ok_or("bad_engine")?,
            None => src_engine,
        };
        let target_owner = target_owner_opt.unwrap_or(&rec.owner_bot);
        let zsm = ZeroSecretManifest::load_from_workspace(&rec.cwd)?;

        // Phase 1: Preflight check (fail closed on manual gaps or unacked L3 degradation).
        let plan = handle_teleport_plan(
            ctx,
            cid,
            &peer_cfg.node_id,
            Some(target_owner),
            Some(target_engine.as_str()),
            target_cwd_opt,
            require_engine_binary,
        );
        if plan["ok"] != true {
            return Ok(plan);
        }
        if plan["manual_required"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
        {
            return Ok(json!({
                "ok": false,
                "error": "teleport_preflight_blocked",
                "plan": plan,
            }));
        }
        if plan["requires_degraded_ack"] == true && !allow_degraded {
            return Ok(json!({
                "ok": false,
                "error": "teleport_degraded_ack_required",
                "fidelity": "L3",
                "plan": plan,
            }));
        }

        // Phase 2: Quiesce source clone (Velero pre-hook freeze) with automatic rollback guard.
        let teleport_id = generate_teleport_id();
        let next_epoch = rec.fencing_epoch.saturating_add(1);
        ctx.clones.set_standby(cid, &teleport_id, next_epoch)?;
        ctx.session_pool.evict_scope_if_idle(cid);
        let paused_wakes = ctx.wakes.list_pending(Some(cid));
        let mut tp_rec = TeleportRecord {
            teleport_id: teleport_id.clone(),
            clone_id: cid.to_owned(),
            target_clone_id: cid.to_owned(),
            source_node: fed.config.node_id.clone(),
            target_node: peer_cfg.node_id.clone(),
            source_owner: rec.owner_bot.clone(),
            target_owner: target_owner.to_owned(),
            source_thread_id: rec.thread_id,
            target_thread_id: target_thread_id.unwrap_or(rec.thread_id),
            thread_mode: if target_thread_id.is_some() {
                "reuse".to_owned()
            } else {
                "create".to_owned()
            },
            source_engine: src_engine.as_str().to_owned(),
            target_engine: target_engine.as_str().to_owned(),
            fidelity: FidelityLevel::L2SemanticIr,
            fencing_epoch: next_epoch,
            phase: TeleportPhase::Quiesced,
            created_epoch: now_epoch_secs(),
            updated_epoch: now_epoch_secs(),
            soak_until_epoch: 0,
            bundle_sha256: None,
            bundle_bytes: 0,
            verify_report: None,
            paused_wakes_snapshot: paused_wakes,
            last_error: None,
        };
        let _ = TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp_rec);

        // Execute bundle -> chunked transfer -> stage -> verify; auto-unfreeze source on failure.
        let staged_res: Result<(String, VerifyReport, usize, String, CanonicalIrManifest)> =
            (|| {
                let (ir_manifest, ir_events) = build_and_persist_canonical_ir(&IrBuildInput {
                    state_dir: &ctx.daemon.config.state_dir,
                    actor_id: cid,
                    display_name: &rec.name,
                    owner_bot: &rec.owner_bot,
                    trust_domain: &rec.trust_domain,
                    source_node: &fed.config.node_id,
                    source_engine: src_engine,
                    source_session_id: src_sid.as_deref(),
                    target_engine,
                    target_node: &peer_cfg.node_id,
                    model: rec.model.as_deref(),
                    effort: rec.effort.as_deref(),
                    transport: rec.transport.map(|t| t.as_str()),
                    cwd: &rec.cwd,
                    codex_home: None,
                    system_prompt_file: rec.system_prompt_file.as_deref(),
                    initial_brief: rec.initial_brief.as_deref(),
                    fencing_epoch: next_epoch,
                    restricted_or_sandbox: false,
                    explicit_transcript: explicit_tp.as_deref(),
                })?;
                if ir_manifest.fidelity.requires_degraded_ack() && !allow_degraded {
                    return Err("teleport_degraded_ack_required");
                }
                let ignore = load_teleport_ignore(&rec.cwd);
                let assets = collect_layer_c_assets(&rec.cwd, &zsm, &ignore)?;
                let mut payload = build_payload_from_ir(
                    teleport_id.clone(),
                    fed.config.node_id.clone(),
                    BundleCloneMeta {
                        clone_id: cid.to_owned(),
                        owner_bot: target_owner.to_owned(),
                        name: rec.name.clone(),
                        engine: target_engine.as_str().to_owned(),
                        model: rec.model.clone(),
                        effort: rec.effort.clone(),
                        transport: rec.transport.map(|t| t.as_str().to_owned()),
                        trust_domain: rec.trust_domain.clone(),
                        sandbox: rec.sandbox,
                        fencing_epoch: next_epoch,
                        initial_brief: rec.initial_brief.clone(),
                    },
                    zsm,
                    ir_manifest.clone(),
                    &ir_events,
                    assets,
                    now_epoch_secs(),
                )?;
                let (bbtp, bundle_sha) =
                    seal_bundle(&mut payload, BundleKdfMode::HkdfFederation, &secret)?;

                // Phase 3: Stream `.bbtp` in 256 KiB chunks over Reverse-WSS / Direct HTTP.
                let upload_id = format!("up-{teleport_id}");
                let chunks: Vec<&[u8]> = if bbtp.is_empty() {
                    vec![&[]]
                } else {
                    bbtp.chunks(TELEPORT_RAW_CHUNK_BYTES).collect()
                };
                let total_chunks = chunks.len() as u64;
                for (idx, chunk) in chunks.iter().enumerate() {
                    let c_resp = transport::send_rpc(
                        fed,
                        peer_cfg,
                        "POST",
                        PATH_CONTROL_TELEPORT_CHUNK,
                        &json!({
                            "upload_id": upload_id,
                            "chunk_index": idx as u64,
                            "total_chunks": total_chunks,
                            "data_b64": base64_encode(chunk),
                            "chunk_sha256": sha256_hex(chunk),
                            "total_sha256": bundle_sha,
                            "assemble": idx + 1 == chunks.len(),
                        }),
                        TELEPORT_RPC_TIMEOUT,
                    )?;
                    if c_resp.status != 200 || c_resp.body["ok"] != true {
                        return Err("teleport_chunk_upload_failed");
                    }
                }

                let stage_resp = transport::send_rpc(
                    fed,
                    peer_cfg,
                    "POST",
                    PATH_CONTROL_TELEPORT_STAGE,
                    &json!({
                        "upload_id": upload_id,
                        "teleport_id": teleport_id,
                        "target_owner": target_owner,
                        "target_engine": target_engine.as_str(),
                        "target_cwd": target_cwd_opt,
                        "target_clone_id": cid,
                        "target_thread_id": target_thread_id.unwrap_or(rec.thread_id),
                        "fencing_epoch": next_epoch,
                        "locale": locale.code(),
                    }),
                    TELEPORT_RPC_TIMEOUT,
                )?;
                if stage_resp.status != 200 || stage_resp.body["ok"] != true {
                    return Err(match stage_resp.body["error"].as_str() {
                        Some("federation_trust_domain_denied") => "federation_trust_domain_denied",
                        _ => "teleport_stage_failed",
                    });
                }
                let target_cid = stage_resp.body["target_clone_id"]
                    .as_str()
                    .unwrap_or(cid)
                    .to_owned();

                // Phase 4: 4-tier zero-write verification gate.
                let verify_resp = transport::send_rpc(
                    fed,
                    peer_cfg,
                    "POST",
                    PATH_CONTROL_TELEPORT_VERIFY,
                    &json!({
                        "teleport_id": teleport_id,
                        "require_engine_binary": require_engine_binary,
                        "locale": locale.code(),
                    }),
                    TELEPORT_RPC_TIMEOUT,
                )?;
                if verify_resp.status != 200 || verify_resp.body["ok"] != true {
                    return Err("teleport_verify_rpc_failed");
                }
                let report: VerifyReport =
                    serde_json::from_value(verify_resp.body["verify_report"].clone())
                        .map_err(|_| "teleport_verify_decode")?;
                Ok((target_cid, report, bbtp.len(), bundle_sha, ir_manifest))
            })();

        let (target_cid, report, bbtp_len, bundle_sha, ir_man) = match staged_res {
            Ok(v) => v,
            Err(err) => {
                // Velero post-hook unfreeze: always restore source on pre-cutover failure.
                let _ = ctx.clones.restore_from_standby(cid, next_epoch + 1);
                tp_rec.phase = TeleportPhase::Aborted;
                tp_rec.fencing_epoch = next_epoch + 1;
                tp_rec.last_error = Some(err.to_owned());
                tp_rec.updated_epoch = now_epoch_secs();
                let _ = TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp_rec);
                return Err(err);
            }
        };

        tp_rec.target_clone_id = target_cid.clone();
        tp_rec.fidelity = ir_man.fidelity;
        tp_rec.bundle_bytes = bbtp_len;
        tp_rec.bundle_sha256 = Some(bundle_sha);
        tp_rec.verify_report = Some(report.clone());
        tp_rec.updated_epoch = now_epoch_secs();

        if !report.passed {
            let _ = ctx.clones.restore_from_standby(cid, next_epoch + 1);
            tp_rec.phase = TeleportPhase::Aborted;
            tp_rec.fencing_epoch = next_epoch + 1;
            tp_rec.last_error = Some("teleport_verification_failed".to_owned());
            let _ = TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp_rec);
            return Ok(json!({
                "ok": false,
                "error": "teleport_verification_failed",
                "teleport_id": teleport_id,
                "verify_report": report,
                "source_restored": true,
            }));
        }

        if stage_only {
            // Keep source active while operator reviews staged target before explicit cutover.
            let _ = ctx.clones.restore_from_standby(cid, next_epoch + 1);
            tp_rec.phase = TeleportPhase::Verified;
            tp_rec.fencing_epoch = next_epoch + 1;
            TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp_rec)?;
            return Ok(json!({
                "ok": true,
                "teleport_id": teleport_id,
                "phase": tp_rec.phase.as_str(),
                "source_clone_id": cid,
                "target_clone_id": target_cid,
                "target_node": peer_cfg.node_id,
                "fidelity": ir_man.fidelity.as_str(),
                "fidelity_badge": ir_man.fidelity.badge(locale),
                "bundle_bytes": bbtp_len,
                "bundle_sha256": tp_rec.bundle_sha256,
                "verify_report": report,
            }));
        }

        // Phase 5: Atomic cutover — source stays Standby (cold read-only backup), target -> Active.
        let cut_epoch = next_epoch + 1;
        let cut_resp = transport::send_rpc(
            fed,
            peer_cfg,
            "POST",
            PATH_CONTROL_TELEPORT_CUTOVER,
            &json!({
                "target_clone_id": target_cid,
                "fencing_epoch": cut_epoch,
            }),
            TELEPORT_RPC_TIMEOUT,
        )?;
        if cut_resp.status != 200 || cut_resp.body["ok"] != true {
            let _ = ctx.clones.restore_from_standby(cid, cut_epoch + 1);
            tp_rec.phase = TeleportPhase::Aborted;
            tp_rec.fencing_epoch = cut_epoch + 1;
            tp_rec.last_error = Some("teleport_cutover_failed".to_owned());
            let _ = TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp_rec);
            return Err("teleport_cutover_failed");
        }
        // Pause source wakes only after target succeeds cutover.
        ctx.wakes.cancel_wakes_for_target(cid, "teleport_soaking");
        tp_rec.phase = TeleportPhase::Soaking;
        tp_rec.fencing_epoch = cut_epoch;
        tp_rec.soak_until_epoch =
            now_epoch_secs() + (soak_hours.max(1) as i64).saturating_mul(3600);
        tp_rec.updated_epoch = now_epoch_secs();
        TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp_rec)?;

        Ok(json!({
            "ok": true,
            "teleport_id": teleport_id,
            "phase": tp_rec.phase.as_str(),
            "fencing_epoch": cut_epoch,
            "source_clone_id": cid,
            "source_status": "standby",
            "target_clone_id": target_cid,
            "target_node": peer_cfg.node_id,
            "target_status": "active",
            "fidelity": ir_man.fidelity.as_str(),
            "fidelity_badge": ir_man.fidelity.badge(locale),
            "fidelity_explanation": ir_man.fidelity.explanation(locale),
            "bundle_bytes": bbtp_len,
            "bundle_sha256": tp_rec.bundle_sha256,
            "soak_until_epoch": tp_rec.soak_until_epoch,
            "verify_report": report,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_teleport_verify(
    ctx: &DesktopIpcContext,
    teleport_id: &str,
    require_engine_binary: bool,
) -> Value {
    let res: Result<Value> = (|| {
        let mut tp = TeleportStateStore::get(&ctx.daemon.config.state_dir, teleport_id.trim())
            .ok_or("teleport_not_found")?;
        let fed = ctx.federation.as_ref().ok_or("federation_disabled")?;
        let peer_cfg = fed
            .node_config(&tp.target_node)
            .ok_or("federation_node_unknown")?;
        let resp = transport::send_rpc(
            fed,
            peer_cfg,
            "POST",
            PATH_CONTROL_TELEPORT_VERIFY,
            &json!({
                "teleport_id": tp.teleport_id,
                "require_engine_binary": require_engine_binary,
                "locale": ctx.daemon.default_locale.code(),
            }),
            TELEPORT_RPC_TIMEOUT,
        )?;
        if resp.status != 200 || resp.body["ok"] != true {
            return Err("teleport_verify_rpc_failed");
        }
        let report: VerifyReport = serde_json::from_value(resp.body["verify_report"].clone())
            .map_err(|_| "teleport_verify_decode")?;
        tp.verify_report = Some(report.clone());
        tp.updated_epoch = now_epoch_secs();
        let _ = TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp);
        Ok(json!({
            "ok": report.passed,
            "teleport_id": tp.teleport_id,
            "verify_report": report,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_teleport_cutover(
    ctx: &DesktopIpcContext,
    teleport_id: &str,
    soak_hours: u64,
) -> Value {
    let res: Result<Value> = (|| {
        let mut tp = TeleportStateStore::get(&ctx.daemon.config.state_dir, teleport_id.trim())
            .ok_or("teleport_not_found")?;
        if tp.phase != TeleportPhase::Verified {
            return Err("teleport_not_verified");
        }
        let fed = ctx.federation.as_ref().ok_or("federation_disabled")?;
        let peer_cfg = fed
            .node_config(&tp.target_node)
            .ok_or("federation_node_unknown")?;
        let cut_epoch = tp.fencing_epoch.saturating_add(1);
        ctx.clones
            .set_standby(&tp.clone_id, &tp.teleport_id, cut_epoch)?;
        ctx.session_pool.evict_scope_if_idle(&tp.clone_id);
        let resp = transport::send_rpc(
            fed,
            peer_cfg,
            "POST",
            PATH_CONTROL_TELEPORT_CUTOVER,
            &json!({
                "target_clone_id": tp.target_clone_id,
                "fencing_epoch": cut_epoch,
            }),
            TELEPORT_RPC_TIMEOUT,
        )?;
        if resp.status != 200 || resp.body["ok"] != true {
            let _ = ctx.clones.restore_from_standby(&tp.clone_id, cut_epoch + 1);
            return Err("teleport_cutover_failed");
        }
        ctx.wakes
            .cancel_wakes_for_target(&tp.clone_id, "teleport_soaking");
        tp.phase = TeleportPhase::Soaking;
        tp.fencing_epoch = cut_epoch;
        tp.soak_until_epoch = now_epoch_secs() + (soak_hours.max(1) as i64).saturating_mul(3600);
        tp.updated_epoch = now_epoch_secs();
        TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp)?;
        Ok(json!({
            "ok": true,
            "teleport_id": tp.teleport_id,
            "phase": tp.phase.as_str(),
            "fencing_epoch": cut_epoch,
            "soak_until_epoch": tp.soak_until_epoch,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_teleport_rollback(ctx: &DesktopIpcContext, teleport_id: &str) -> Value {
    let res: Result<Value> = (|| {
        let mut tp = TeleportStateStore::get(&ctx.daemon.config.state_dir, teleport_id.trim())
            .ok_or("teleport_not_found")?;
        if !matches!(tp.phase, TeleportPhase::Soaking | TeleportPhase::Verified) {
            return Err("teleport_not_rollbackable");
        }
        let fed = ctx.federation.as_ref().ok_or("federation_disabled")?;
        let peer_cfg = fed
            .node_config(&tp.target_node)
            .ok_or("federation_node_unknown")?;
        let rb_epoch = tp.fencing_epoch.saturating_add(1);
        // Deactivate target FIRST to guarantee single-writer safety.
        let resp = transport::send_rpc(
            fed,
            peer_cfg,
            "POST",
            PATH_CONTROL_TELEPORT_ROLLBACK,
            &json!({
                "target_clone_id": tp.target_clone_id,
                "fencing_epoch": rb_epoch,
            }),
            TELEPORT_RPC_TIMEOUT,
        )?;
        if resp.status != 200 || resp.body["ok"] != true {
            return Err("teleport_target_deactivate_failed");
        }
        if ctx
            .clones
            .get(&tp.clone_id)
            .is_some_and(|c| c.status == CloneStatus::Standby)
        {
            ctx.clones.restore_from_standby(&tp.clone_id, rb_epoch)?;
        }
        tp.phase = TeleportPhase::RolledBack;
        tp.fencing_epoch = rb_epoch;
        tp.updated_epoch = now_epoch_secs();
        TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp)?;
        Ok(json!({
            "ok": true,
            "teleport_id": tp.teleport_id,
            "phase": tp.phase.as_str(),
            "fencing_epoch": rb_epoch,
            "source_clone_id": tp.clone_id,
            "source_status": "active",
            "target_status": "standby",
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_teleport_commit(ctx: &DesktopIpcContext, teleport_id: &str) -> Value {
    let res: Result<Value> = (|| {
        let mut tp = TeleportStateStore::get(&ctx.daemon.config.state_dir, teleport_id.trim())
            .ok_or("teleport_not_found")?;
        if tp.phase != TeleportPhase::Soaking {
            return Err("teleport_not_soaking");
        }
        if let Some(fed) = ctx.federation.as_ref()
            && let Some(peer_cfg) = fed.node_config(&tp.target_node)
        {
            let _ = transport::send_rpc(
                fed,
                peer_cfg,
                "POST",
                PATH_CONTROL_TELEPORT_COMMIT,
                &json!({"teleport_id": tp.teleport_id}),
                TELEPORT_RPC_TIMEOUT,
            );
        }
        ctx.clones.archive_from_standby(&tp.clone_id)?;
        tp.phase = TeleportPhase::Committed;
        tp.updated_epoch = now_epoch_secs();
        TeleportStateStore::upsert(&ctx.daemon.config.state_dir, &tp)?;
        Ok(json!({
            "ok": true,
            "teleport_id": tp.teleport_id,
            "phase": tp.phase.as_str(),
            "source_clone_id": tp.clone_id,
            "source_status": "archived",
            "target_clone_id": tp.target_clone_id,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_teleport_export(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    output_path: &Path,
    passphrase_env: Option<&str>,
    passphrase_opt: Option<&str>,
    target_engine_opt: Option<&str>,
    allow_degraded: bool,
) -> Value {
    let res: Result<Value> = (|| {
        let locale = ctx.daemon.default_locale;
        let rec = ctx.clones.get(clone_id.trim()).ok_or("clone_not_found")?;
        validate_source_clone_for_teleport(&rec, true)?;
        let source_kind = if rec.desktop_actor.is_some() {
            "desktop_proxy"
        } else {
            "headless"
        };
        let pass = match passphrase_opt.filter(|s| !s.is_empty()) {
            Some(p) => p.to_owned(),
            None => {
                let env_name = passphrase_env
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("BATONBIRD_TELEPORT_PASSPHRASE");
                std::env::var(env_name)
                    .ok()
                    .filter(|s| !s.is_empty())
                    .ok_or("teleport_passphrase_env_missing")?
            }
        };
        let (src_engine, src_sid, explicit_tp) = resolve_clone_source_transcript(ctx, &rec);
        let target_engine = match target_engine_opt {
            Some(raw) => ActiveEngine::parse(raw).ok_or("bad_engine")?,
            None => src_engine,
        };
        let local_node = ctx
            .federation
            .as_ref()
            .map(|f| f.config.node_id.clone())
            .unwrap_or_else(|| "local".to_owned());
        let (ir_manifest, ir_events) = build_and_persist_canonical_ir(&IrBuildInput {
            state_dir: &ctx.daemon.config.state_dir,
            actor_id: &rec.clone_id,
            display_name: &rec.name,
            owner_bot: &rec.owner_bot,
            trust_domain: &rec.trust_domain,
            source_node: &local_node,
            source_engine: src_engine,
            source_session_id: src_sid.as_deref(),
            target_engine,
            target_node: "offline",
            model: rec.model.as_deref(),
            effort: rec.effort.as_deref(),
            transport: rec.transport.map(|t| t.as_str()),
            cwd: &rec.cwd,
            codex_home: None,
            system_prompt_file: rec.system_prompt_file.as_deref(),
            initial_brief: rec.initial_brief.as_deref(),
            fencing_epoch: rec.fencing_epoch,
            restricted_or_sandbox: false,
            explicit_transcript: explicit_tp.as_deref(),
        })?;
        if ir_manifest.fidelity.requires_degraded_ack() && !allow_degraded {
            return Ok(json!({
                "ok": false,
                "error": "teleport_degraded_ack_required",
                "fidelity": "L3",
                "fidelity_badge": ir_manifest.fidelity.badge(locale),
                "fidelity_explanation": ir_manifest.fidelity.explanation(locale),
            }));
        }
        let zsm = ZeroSecretManifest::load_from_workspace(&rec.cwd)?;
        let ignore = load_teleport_ignore(&rec.cwd);
        let assets = collect_layer_c_assets(&rec.cwd, &zsm, &ignore)?;
        let bundle_id = generate_teleport_id();
        let mut payload = build_payload_from_ir(
            bundle_id.clone(),
            local_node,
            BundleCloneMeta {
                clone_id: rec.clone_id.clone(),
                owner_bot: rec.owner_bot.clone(),
                name: rec.name.clone(),
                engine: target_engine.as_str().to_owned(),
                model: rec.model.clone(),
                effort: rec.effort.clone(),
                transport: rec.transport.map(|t| t.as_str().to_owned()),
                trust_domain: rec.trust_domain.clone(),
                sandbox: rec.sandbox,
                fencing_epoch: rec.fencing_epoch,
                initial_brief: rec.initial_brief.clone(),
            },
            zsm,
            ir_manifest.clone(),
            &ir_events,
            assets,
            now_epoch_secs(),
        )?;
        let (bbtp, sha) = seal_bundle(
            &mut payload,
            BundleKdfMode::Pbkdf2Passphrase,
            pass.as_bytes(),
        )?;
        if let Some(parent) = output_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        crate::platform::fs::write_private_file_atomic(output_path, &bbtp)
            .map_err(|_| "teleport_export_write")?;
        Ok(json!({
            "ok": true,
            "bundle_id": bundle_id,
            "source_kind": source_kind,
            "output_path": output_path,
            "bundle_bytes": bbtp.len(),
            "bundle_sha256": sha,
            "fidelity": ir_manifest.fidelity.as_str(),
            "fidelity_badge": ir_manifest.fidelity.badge(locale),
            "fidelity_explanation": ir_manifest.fidelity.explanation(locale),
            "ir_events": ir_events.len(),
            "assets_count": payload.assets.len(),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

/// Online unidirectional Canonical IR backfill from any non-restricted source clone
/// (active or archived, headless or `desktop_proxy`) into an existing active headless clone.
pub(crate) fn handle_teleport_backfill(
    ctx: &DesktopIpcContext,
    clone_id: &str,
    target_node: &str,
    target_clone_id: &str,
    allow_degraded: bool,
) -> Value {
    let locale = ctx.daemon.default_locale;
    let res: Result<Value> = (|| {
        let cid = clone_id.trim();
        let rec = ctx.clones.get(cid).ok_or("clone_not_found")?;
        validate_source_clone_for_teleport(&rec, true)?;
        let source_kind = if rec.desktop_actor.is_some() {
            "desktop_proxy"
        } else {
            "headless"
        };
        let fed = ctx.federation.as_ref().ok_or("federation_disabled")?;
        let peer_cfg = fed
            .node_config(target_node.trim())
            .ok_or("federation_node_unknown")?;
        if peer_cfg.trust_tier != NodeTrustTier::SameOwner {
            return Err("federation_trust_tier_denied");
        }
        let secret = fed.load_node_secret(&peer_cfg.node_id)?;
        let (src_engine, src_sid, explicit_tp) = resolve_clone_source_transcript(ctx, &rec);
        let (ir_manifest, ir_events) = build_and_persist_canonical_ir(&IrBuildInput {
            state_dir: &ctx.daemon.config.state_dir,
            actor_id: cid,
            display_name: &rec.name,
            owner_bot: &rec.owner_bot,
            trust_domain: &rec.trust_domain,
            source_node: &fed.config.node_id,
            source_engine: src_engine,
            source_session_id: src_sid.as_deref(),
            target_engine: src_engine,
            target_node: &peer_cfg.node_id,
            model: rec.model.as_deref(),
            effort: rec.effort.as_deref(),
            transport: rec.transport.map(|t| t.as_str()),
            cwd: &rec.cwd,
            codex_home: None,
            system_prompt_file: rec.system_prompt_file.as_deref(),
            initial_brief: rec.initial_brief.as_deref(),
            fencing_epoch: rec.fencing_epoch,
            restricted_or_sandbox: false,
            explicit_transcript: explicit_tp.as_deref(),
        })?;
        if ir_manifest.fidelity.requires_degraded_ack() && !allow_degraded {
            return Ok(json!({
                "ok": false,
                "error": "teleport_degraded_ack_required",
                "fidelity": "L3",
                "fidelity_badge": ir_manifest.fidelity.badge(locale),
                "fidelity_explanation": ir_manifest.fidelity.explanation(locale),
            }));
        }
        let bundle_id = generate_teleport_id();
        let mut payload = build_payload_from_ir(
            bundle_id.clone(),
            fed.config.node_id.clone(),
            BundleCloneMeta {
                clone_id: cid.to_owned(),
                owner_bot: rec.owner_bot.clone(),
                name: rec.name.clone(),
                engine: src_engine.as_str().to_owned(),
                model: rec.model.clone(),
                effort: rec.effort.clone(),
                transport: rec.transport.map(|t| t.as_str().to_owned()),
                trust_domain: rec.trust_domain.clone(),
                sandbox: rec.sandbox,
                fencing_epoch: rec.fencing_epoch,
                initial_brief: rec.initial_brief.clone(),
            },
            ZeroSecretManifest::default(),
            ir_manifest.clone(),
            &ir_events,
            Vec::new(),
            now_epoch_secs(),
        )?;
        let (bbtp, bundle_sha) = seal_bundle(&mut payload, BundleKdfMode::HkdfFederation, &secret)?;
        let upload_id = format!("bf-{bundle_id}");
        let chunks: Vec<&[u8]> = if bbtp.is_empty() {
            vec![&[]]
        } else {
            bbtp.chunks(TELEPORT_RAW_CHUNK_BYTES).collect()
        };
        let total_chunks = chunks.len() as u64;
        for (idx, chunk) in chunks.iter().enumerate() {
            let c_resp = transport::send_rpc(
                fed,
                peer_cfg,
                "POST",
                PATH_CONTROL_TELEPORT_CHUNK,
                &json!({
                    "upload_id": upload_id,
                    "chunk_index": idx as u64,
                    "total_chunks": total_chunks,
                    "data_b64": base64_encode(chunk),
                    "chunk_sha256": sha256_hex(chunk),
                    "total_sha256": bundle_sha,
                    "assemble": idx + 1 == chunks.len(),
                }),
                TELEPORT_RPC_TIMEOUT,
            )?;
            if c_resp.status != 200 || c_resp.body["ok"] != true {
                return Ok(forward_rpc_error(
                    "teleport_chunk_upload_failed",
                    c_resp.status,
                    &c_resp.body,
                ));
            }
        }
        let bf_resp = transport::send_rpc(
            fed,
            peer_cfg,
            "POST",
            PATH_CONTROL_TELEPORT_BACKFILL,
            &json!({
                "upload_id": upload_id,
                "target_clone_id": target_clone_id.trim(),
                "locale": locale.code(),
            }),
            TELEPORT_RPC_TIMEOUT,
        )?;
        if bf_resp.status != 200 || bf_resp.body["ok"] != true {
            return Ok(forward_rpc_error(
                "teleport_backfill_failed",
                bf_resp.status,
                &bf_resp.body,
            ));
        }
        Ok(json!({
            "ok": true,
            "mode": "backfill",
            "source_clone_id": cid,
            "source_kind": source_kind,
            "target_node": peer_cfg.node_id,
            "target_clone_id": bf_resp.body["target_clone_id"],
            "prior_events": bf_resp.body["prior_events"],
            "incoming_events": bf_resp.body["incoming_events"],
            "added_events": bf_resp.body["added_events"],
            "merged_events": bf_resp.body["merged_events"],
            "fidelity": bf_resp.body["fidelity"],
            "fidelity_badge": bf_resp.body["fidelity_badge"],
            "bundle_bytes": bbtp.len(),
            "bundle_sha256": bundle_sha,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_teleport_import(
    ctx: &DesktopIpcContext,
    input_path: &Path,
    owner_bot_opt: Option<&str>,
    attach_clone_id: Option<&str>,
    passphrase_env: Option<&str>,
    passphrase_opt: Option<&str>,
    target_cwd_opt: Option<&Path>,
    target_engine_opt: Option<&str>,
    target_thread_id: Option<u64>,
    activate: bool,
    require_engine_binary: bool,
) -> Value {
    let res: Result<Value> = (|| {
        let locale = ctx.daemon.default_locale;
        let pass = match passphrase_opt.filter(|s| !s.is_empty()) {
            Some(p) => p.to_owned(),
            None => {
                let env_name = passphrase_env
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("BATONBIRD_TELEPORT_PASSPHRASE");
                std::env::var(env_name)
                    .ok()
                    .filter(|s| !s.is_empty())
                    .ok_or("teleport_passphrase_env_missing")?
            }
        };
        let raw = fs::read(input_path).map_err(|_| "teleport_import_read")?;
        let payload = open_bundle(&raw, Some(BundleKdfMode::Pbkdf2Passphrase), pass.as_bytes())?;
        if payload.manifest.clone_meta.sandbox
            || is_restricted_shared_domain(&payload.manifest.clone_meta.trust_domain)
        {
            return Err("teleport_forbidden_domain_or_sandbox");
        }
        if let Some(target_cid) = attach_clone_id.map(str::trim).filter(|s| !s.is_empty()) {
            let target_rec = ctx.clones.get(target_cid).ok_or("target_clone_not_found")?;
            if target_rec.trust_domain != payload.manifest.clone_meta.trust_domain {
                return Ok(json!({
                    "ok": false,
                    "error": "teleport_trust_domain_mismatch",
                    "source_trust_domain": payload.manifest.clone_meta.trust_domain,
                    "target_trust_domain": target_rec.trust_domain,
                }));
            }
            let local_node = ctx
                .federation
                .as_ref()
                .map(|f| f.config.node_id.clone())
                .unwrap_or_else(|| "local".to_owned());
            let report = merge_bundle_ir_into_existing_clone(
                &ctx.daemon.config.state_dir,
                &target_rec,
                &payload,
                &target_rec.cwd,
                &local_node,
                locale,
            )?;
            return Ok(json!({
                "ok": true,
                "mode": "backfill",
                "target_clone_id": target_rec.clone_id,
                "prior_events": report.prior_events,
                "incoming_events": report.incoming_events,
                "added_events": report.added_events,
                "merged_events": report.merged_events,
                "fidelity": report.fidelity.as_str(),
                "fidelity_badge": report.fidelity.badge(locale),
            }));
        }
        let owner_bot = owner_bot_opt.ok_or("missing_owner")?;
        let owner_route = ctx
            .daemon
            .routes
            .iter()
            .find(|r| {
                r.bot.actor_key == owner_bot
                    && r.spec.mode.is_live()
                    && !is_restricted_shared_domain(&r.spec.trust_domain)
            })
            .ok_or("target_owner_not_found")?;
        if owner_route.spec.trust_domain != payload.manifest.clone_meta.trust_domain {
            return Ok(json!({
                "ok": false,
                "error": "teleport_trust_domain_mismatch",
                "source_trust_domain": payload.manifest.clone_meta.trust_domain,
                "target_trust_domain": owner_route.spec.trust_domain,
            }));
        }
        let target_engine = match target_engine_opt {
            Some(raw) => ActiveEngine::parse(raw).ok_or("bad_engine")?,
            None => ActiveEngine::parse(&payload.manifest.clone_meta.engine)
                .unwrap_or(ActiveEngine::Agy),
        };
        let cwd = target_cwd_opt.map(PathBuf::from).unwrap_or_else(|| {
            ctx.daemon
                .config
                .state_dir
                .join("workspaces")
                .join(owner_bot)
        });
        fs::create_dir_all(&cwd).map_err(|_| "cwd_create_failed")?;
        let mut asset_hashes = Vec::new();
        for asset in &payload.assets {
            write_carried_asset_safe(&cwd, &asset.rel_path, &asset.bytes)?;
            asset_hashes.push((asset.rel_path.clone(), sha256_hex(&asset.bytes)));
        }
        let cid = if ctx
            .clones
            .get(&payload.manifest.clone_meta.clone_id)
            .is_some()
        {
            ctx.clones.generate_clone_id(&ctx.daemon, owner_bot)
        } else {
            payload.manifest.clone_meta.clone_id.clone()
        };
        let mut ir_manifest = payload.ir_manifest.clone();
        ir_manifest.actor_id = cid.clone();
        let vars = build_local_path_vars(&cwd);
        ir_manifest.path_mappings.insert(
            "${WORKSPACE_ROOT}".to_owned(),
            map_path_for_target_os(
                "${WORKSPACE_ROOT}",
                &payload.manifest.source_os,
                crate::platform::paths::host_os_name(),
                &vars,
            ),
        );
        let events = IrStore::decode_events_ndjson(&payload.ir_events_ndjson);
        IrStore::save(&ctx.daemon.config.state_dir, &ir_manifest, &events)?;
        let parent_channel = ctx
            .daemon
            .actor_solo_channel(owner_bot)
            .map(|id| id.get())
            .unwrap_or(0);
        let rec = CloneRecord {
            clone_id: cid.clone(),
            owner_bot: owner_bot.to_owned(),
            parent_channel,
            thread_id: target_thread_id.unwrap_or(0),
            name: payload.manifest.clone_meta.name.clone(),
            engine: target_engine,
            model: payload.manifest.clone_meta.model.clone(),
            planner: None,
            effort: payload.manifest.clone_meta.effort.clone(),
            fast: None,
            trust_domain: payload.manifest.clone_meta.trust_domain.clone(),
            status: CloneStatus::Standby,
            engine_sessions: BTreeMap::new(),
            last_active_engine: Some(target_engine),
            cwd: cwd.clone(),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: Default::default(),
            linked_roots: Default::default(),
            created_epoch: now_epoch_secs(),
            archived_epoch: None,
            watermark: 0,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: match target_engine {
                ActiveEngine::Agy | ActiveEngine::Codex => Some(TransportMode::Persistent),
                ActiveEngine::Grok => Some(TransportMode::OneShot),
            },
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::All,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: payload.manifest.clone_meta.initial_brief.clone(),
            fencing_epoch: payload.manifest.clone_meta.fencing_epoch.saturating_add(1),
            teleport_id: Some(payload.manifest.bundle_id.clone()),
            pending_ir_hydration: true,
        };
        ctx.clones.insert_staged_standby(rec)?;
        let report = run_zero_write_verification_gate(
            &ctx.daemon.config.state_dir,
            &cid,
            target_engine,
            payload.manifest.clone_meta.model.as_deref(),
            &cwd,
            ctx.daemon.effective_jobs_dir().as_deref(),
            &payload.manifest.zero_secret_manifest,
            &asset_hashes,
            require_engine_binary,
            locale,
        );
        let final_status = if activate && report.passed {
            ctx.clones.activate_staged(
                &cid,
                payload.manifest.clone_meta.fencing_epoch.saturating_add(1),
            )?;
            "active"
        } else {
            "standby"
        };
        Ok(json!({
            "ok": report.passed || !activate,
            "clone_id": cid,
            "status": final_status,
            "cwd": cwd,
            "fidelity": ir_manifest.fidelity.as_str(),
            "fidelity_badge": ir_manifest.fidelity.badge(locale),
            "ir_events": events.len(),
            "verify_report": report,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_teleport_status(ctx: &DesktopIpcContext, teleport_id: Option<&str>) -> Value {
    if let Some(id) = teleport_id.map(str::trim).filter(|s| !s.is_empty()) {
        return match TeleportStateStore::get(&ctx.daemon.config.state_dir, id) {
            Some(rec) => json!({"ok": true, "record": rec}),
            None => json!({"ok": false, "error": "teleport_not_found"}),
        };
    }
    json!({
        "ok": true,
        "records": TeleportStateStore::list(&ctx.daemon.config.state_dir),
    })
}
