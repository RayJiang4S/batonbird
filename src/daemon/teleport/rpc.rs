//! SameOwner-only Teleport RPC endpoints (preflight, `256 KiB` chunk upload,
//! stage, 4-tier verify, cutover, rollback, commit).
use super::{
    bundle::{BundleKdfMode, open_bundle},
    manifest::{map_path_for_target_os, write_carried_asset_safe},
    verify::{build_local_path_vars, evaluate_target_readiness, run_zero_write_verification_gate},
};
use crate::{
    collab::is_restricted_shared_domain,
    daemon::{
        clone::{CloneRecord, CloneStatus},
        desktop_ipc::DesktopIpcContext,
        engines::ActiveEngine,
        federation::{FederationManager, auth::sha256_hex},
        ir::IrStore,
        media::base64_decode,
    },
    daemon_config::{FederationNodeConfig, NodeTrustTier, TransportMode},
    i18n::Locale,
    lane_runtime::ensure_private_dir,
    live_trace::now_epoch_secs,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

pub const PATH_CONTROL_TELEPORT_PREFLIGHT: &str = "/v1/federation/control/teleport/preflight";
pub const PATH_CONTROL_TELEPORT_CHUNK: &str = "/v1/federation/control/teleport/chunk";
pub const PATH_CONTROL_TELEPORT_STAGE: &str = "/v1/federation/control/teleport/stage";
pub const PATH_CONTROL_TELEPORT_VERIFY: &str = "/v1/federation/control/teleport/verify";
pub const PATH_CONTROL_TELEPORT_CUTOVER: &str = "/v1/federation/control/teleport/cutover";
pub const PATH_CONTROL_TELEPORT_ROLLBACK: &str = "/v1/federation/control/teleport/rollback";
pub const PATH_CONTROL_TELEPORT_COMMIT: &str = "/v1/federation/control/teleport/commit";
pub const PATH_CONTROL_TELEPORT_BACKFILL: &str = "/v1/federation/control/teleport/backfill";

pub const TELEPORT_CHUNK_MAX_BODY_BYTES: usize = 512 * 1024;
pub const TELEPORT_RAW_CHUNK_BYTES: usize = 256 * 1024;
pub const MAX_UPLOAD_TOTAL_BYTES: u64 = 100 * 1024 * 1024;

pub fn is_teleport_control_endpoint(path: &str) -> bool {
    matches!(
        path,
        PATH_CONTROL_TELEPORT_PREFLIGHT
            | PATH_CONTROL_TELEPORT_CHUNK
            | PATH_CONTROL_TELEPORT_STAGE
            | PATH_CONTROL_TELEPORT_VERIFY
            | PATH_CONTROL_TELEPORT_CUTOVER
            | PATH_CONTROL_TELEPORT_ROLLBACK
            | PATH_CONTROL_TELEPORT_COMMIT
            | PATH_CONTROL_TELEPORT_BACKFILL
    )
}

fn domain_denied_body(source: &str, target: Option<&str>, allowed: Option<&[String]>) -> Value {
    let mut obj = json!({
        "ok": false,
        "error": "federation_trust_domain_denied",
        "source_trust_domain": source,
        "target_trust_domain": target,
    });
    if let (Some(map), Some(list)) = (obj.as_object_mut(), allowed) {
        map.insert("allowed_trust_domains".to_owned(), json!(list));
    }
    obj
}

fn sanitize_id(raw: &str) -> Option<String> {
    let t = raw.trim();
    if t.is_empty()
        || t.len() > 80
        || !t
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return None;
    }
    Some(t.to_owned())
}

fn upload_dir(state_dir: &Path, upload_id: &str) -> PathBuf {
    state_dir.join("teleport").join("uploads").join(upload_id)
}

fn resolve_target_owner_route<'a>(
    ctx: &'a DesktopIpcContext,
    target_owner: &str,
) -> Option<&'a crate::daemon_config::CompiledRoute> {
    ctx.daemon.routes.iter().find(|r| {
        r.bot.actor_key == target_owner
            && r.spec.mode.is_live()
            && !is_restricted_shared_domain(&r.spec.trust_domain)
    })
}

fn resolve_workspace_root(
    ctx: &DesktopIpcContext,
    target_owner: &str,
    explicit_cwd: Option<&str>,
) -> std::result::Result<PathBuf, &'static str> {
    if let Some(raw) = explicit_cwd.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(PathBuf::from(raw));
    }
    if let Some(r) = resolve_target_owner_route(ctx, target_owner)
        && let Some(cwd) = match &r.spec.runtime {
            crate::daemon_config::DaemonRuntimeSpec::Agy { cwd, .. } => Some(cwd.clone()),
            crate::daemon_config::DaemonRuntimeSpec::Codex { cwd, .. } => Some(cwd.clone()),
            crate::daemon_config::DaemonRuntimeSpec::DesktopPull { workspace_root, .. } => {
                workspace_root.clone()
            }
        }
    {
        return Ok(cwd);
    }
    Ok(ctx
        .daemon
        .config
        .state_dir
        .join("workspaces")
        .join(target_owner))
}

pub(crate) fn handle_teleport_control_rpc(
    ctx: &DesktopIpcContext,
    fed: &FederationManager,
    peer_cfg: &FederationNodeConfig,
    path: &str,
    body: &Value,
) -> (u16, Value) {
    if peer_cfg.trust_tier != NodeTrustTier::SameOwner {
        return (
            403,
            json!({"ok": false, "error": "federation_trust_tier_denied"}),
        );
    }
    let locale = body["locale"]
        .as_str()
        .map(Locale::parse_tag)
        .unwrap_or(ctx.daemon.default_locale);
    match path {
        PATH_CONTROL_TELEPORT_PREFLIGHT => {
            let Some(target_owner) = body["target_owner"].as_str() else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let Some(target_engine) = body["target_engine"].as_str().and_then(ActiveEngine::parse)
            else {
                return (400, json!({"ok": false, "error": "bad_engine"}));
            };
            let domain = body["trust_domain"].as_str().unwrap_or("personal");
            if is_restricted_shared_domain(domain)
                || !super::super::federation::auth::is_domain_allowed_for_node(peer_cfg, domain)
            {
                return (
                    403,
                    domain_denied_body(domain, None, Some(&peer_cfg.allowed_trust_domains)),
                );
            }
            let Some(owner_route) = resolve_target_owner_route(ctx, target_owner) else {
                return (404, json!({"ok": false, "error": "target_owner_not_found"}));
            };
            if owner_route.spec.trust_domain != domain {
                return (
                    403,
                    domain_denied_body(domain, Some(&owner_route.spec.trust_domain), None),
                );
            }
            let manifest: super::manifest::ZeroSecretManifest =
                serde_json::from_value(body["zero_secret_manifest"].clone()).unwrap_or_default();
            let Ok(cwd) = resolve_workspace_root(ctx, target_owner, body["target_cwd"].as_str())
            else {
                return (400, json!({"ok": false, "error": "bad_cwd"}));
            };
            let require_bin = body["require_engine_binary"].as_bool().unwrap_or(true);
            let res = evaluate_target_readiness(
                &manifest,
                target_engine,
                &cwd,
                ctx.daemon.effective_jobs_dir().as_deref(),
                require_bin,
            );
            (
                200,
                json!({
                    "ok": true,
                    "target_node": fed.config.node_id,
                    "target_os": crate::platform::paths::host_os_name(),
                    "target_cwd": cwd,
                    "disk_free_bytes": crate::platform::fs::disk_free_bytes(&ctx.daemon.config.state_dir),
                    "satisfied": res.satisfied,
                    "auto_carry": res.auto_carry,
                    "manual_required": res.manual_required,
                }),
            )
        }
        PATH_CONTROL_TELEPORT_CHUNK => {
            let Some(upload_id) = body["upload_id"].as_str().and_then(sanitize_id) else {
                return (400, json!({"ok": false, "error": "bad_upload_id"}));
            };
            let Some(chunk_idx) = body["chunk_index"].as_u64() else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let Some(total_chunks) = body["total_chunks"]
                .as_u64()
                .filter(|&n| n > 0 && n <= 1024)
            else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let Some(data_b64) = body["data_b64"].as_str() else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let Some(chunk_sha) = body["chunk_sha256"].as_str() else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            if chunk_idx >= total_chunks {
                return (400, json!({"ok": false, "error": "chunk_out_of_range"}));
            }
            let Some(raw) = base64_decode(data_b64) else {
                return (400, json!({"ok": false, "error": "bad_base64"}));
            };
            if raw.len() > TELEPORT_RAW_CHUNK_BYTES + 64 {
                return (413, json!({"ok": false, "error": "chunk_too_large"}));
            }
            if sha256_hex(&raw) != chunk_sha {
                return (400, json!({"ok": false, "error": "chunk_sha_mismatch"}));
            }
            let udir = upload_dir(&ctx.daemon.config.state_dir, &upload_id);
            if ensure_private_dir(&udir).is_err() {
                return (500, json!({"ok": false, "error": "upload_dir_failed"}));
            }
            let chunk_path = udir.join(format!("part-{chunk_idx:05}.bin"));
            if crate::platform::fs::write_private_file_atomic(&chunk_path, &raw).is_err() {
                return (500, json!({"ok": false, "error": "chunk_write_failed"}));
            }
            let is_last = chunk_idx + 1 == total_chunks;
            let mut assembled_sha = None;
            let mut total_size = 0u64;
            if is_last || body["assemble"].as_bool() == Some(true) {
                let mut combined = Vec::new();
                for i in 0..total_chunks {
                    let p = udir.join(format!("part-{i:05}.bin"));
                    let Ok(part) = fs::read(&p) else {
                        return (
                            409,
                            json!({"ok": false, "error": "missing_chunk", "index": i}),
                        );
                    };
                    total_size = total_size.saturating_add(part.len() as u64);
                    if total_size > MAX_UPLOAD_TOTAL_BYTES {
                        let _ = fs::remove_dir_all(&udir);
                        return (413, json!({"ok": false, "error": "upload_too_large"}));
                    }
                    combined.extend_from_slice(&part);
                }
                let got_sha = sha256_hex(&combined);
                if let Some(exp) = body["total_sha256"].as_str()
                    && exp != got_sha
                {
                    return (400, json!({"ok": false, "error": "total_sha_mismatch"}));
                }
                if crate::platform::fs::write_private_file_atomic(
                    &udir.join("bundle.bbtp"),
                    &combined,
                )
                .is_err()
                {
                    return (500, json!({"ok": false, "error": "assemble_failed"}));
                }
                for i in 0..total_chunks {
                    let _ = fs::remove_file(udir.join(format!("part-{i:05}.bin")));
                }
                assembled_sha = Some(got_sha);
            }
            (
                200,
                json!({
                    "ok": true,
                    "upload_id": upload_id,
                    "chunk_index": chunk_idx,
                    "assembled": assembled_sha.is_some(),
                    "total_sha256": assembled_sha,
                    "total_size": total_size,
                }),
            )
        }
        PATH_CONTROL_TELEPORT_STAGE => {
            let Some(upload_id) = body["upload_id"].as_str().and_then(sanitize_id) else {
                return (400, json!({"ok": false, "error": "bad_upload_id"}));
            };
            let Some(teleport_id) = body["teleport_id"].as_str().and_then(sanitize_id) else {
                return (400, json!({"ok": false, "error": "bad_teleport_id"}));
            };
            let Some(target_owner) = body["target_owner"].as_str() else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let Some(target_engine) = body["target_engine"].as_str().and_then(ActiveEngine::parse)
            else {
                return (400, json!({"ok": false, "error": "bad_engine"}));
            };
            let fencing_epoch = body["fencing_epoch"].as_u64().unwrap_or(1);
            let bundle_path =
                upload_dir(&ctx.daemon.config.state_dir, &upload_id).join("bundle.bbtp");
            let Ok(bbtp_bytes) = fs::read(&bundle_path) else {
                return (404, json!({"ok": false, "error": "bundle_not_found"}));
            };
            let Ok(secret) = fed.load_node_secret(&peer_cfg.node_id) else {
                return (
                    403,
                    json!({"ok": false, "error": "federation_secret_missing"}),
                );
            };
            let payload =
                match open_bundle(&bbtp_bytes, Some(BundleKdfMode::HkdfFederation), &secret) {
                    Ok(p) => p,
                    Err(e) => return (400, json!({"ok": false, "error": e})),
                };
            if is_restricted_shared_domain(&payload.manifest.clone_meta.trust_domain)
                || payload.manifest.clone_meta.sandbox
                || !super::super::federation::auth::is_domain_allowed_for_node(
                    peer_cfg,
                    &payload.manifest.clone_meta.trust_domain,
                )
            {
                return (
                    403,
                    domain_denied_body(
                        &payload.manifest.clone_meta.trust_domain,
                        None,
                        Some(&peer_cfg.allowed_trust_domains),
                    ),
                );
            }
            let Some(owner_route) = resolve_target_owner_route(ctx, target_owner) else {
                return (404, json!({"ok": false, "error": "target_owner_not_found"}));
            };
            if owner_route.spec.trust_domain != payload.manifest.clone_meta.trust_domain {
                return (
                    403,
                    domain_denied_body(
                        &payload.manifest.clone_meta.trust_domain,
                        Some(&owner_route.spec.trust_domain),
                        None,
                    ),
                );
            }
            let Ok(cwd) = resolve_workspace_root(ctx, target_owner, body["target_cwd"].as_str())
            else {
                return (400, json!({"ok": false, "error": "bad_cwd"}));
            };
            if fs::create_dir_all(&cwd).is_err() {
                return (500, json!({"ok": false, "error": "cwd_create_failed"}));
            }
            // Write Layer-C non-secret assets cleanly with mapped paths & symlink refusal.
            let mut asset_hashes = Vec::new();
            for asset in &payload.assets {
                if let Err(e) = write_carried_asset_safe(&cwd, &asset.rel_path, &asset.bytes) {
                    return (400, json!({"ok": false, "error": e}));
                }
                asset_hashes.push((asset.rel_path.clone(), sha256_hex(&asset.bytes)));
            }
            // Target clone ID: reuse requested ID if free, else generate fresh scoped ID.
            let requested_cid = body["target_clone_id"]
                .as_str()
                .and_then(sanitize_id)
                .unwrap_or_else(|| payload.manifest.clone_meta.clone_id.clone());
            let target_clone_id = if ctx.clones.get(&requested_cid).is_some() {
                ctx.clones.generate_clone_id(&ctx.daemon, target_owner)
            } else {
                requested_cid
            };
            let mut ir_manifest = payload.ir_manifest.clone();
            ir_manifest.actor_id = target_clone_id.clone();
            let vars = build_local_path_vars(&cwd);
            let mapped_cwd = map_path_for_target_os(
                "${WORKSPACE_ROOT}",
                &payload.manifest.source_os,
                crate::platform::paths::host_os_name(),
                &vars,
            );
            ir_manifest
                .path_mappings
                .insert("${WORKSPACE_ROOT}".to_owned(), mapped_cwd);
            let events = IrStore::decode_events_ndjson(&payload.ir_events_ndjson);
            if IrStore::save(&ctx.daemon.config.state_dir, &ir_manifest, &events).is_err() {
                return (500, json!({"ok": false, "error": "ir_save_failed"}));
            }
            let parent_channel = resolve_target_owner_route(ctx, target_owner)
                .map(|r| r.spec.channel.get())
                .unwrap_or(0);
            let target_thread_id = body["target_thread_id"].as_u64().unwrap_or(0);
            let staged_rec = CloneRecord {
                clone_id: target_clone_id.clone(),
                owner_bot: target_owner.to_owned(),
                parent_channel,
                thread_id: target_thread_id,
                name: payload.manifest.clone_meta.name.clone(),
                engine: target_engine,
                model: body["target_model"]
                    .as_str()
                    .map(str::to_owned)
                    .or_else(|| payload.manifest.clone_meta.model.clone()),
                planner: None,
                effort: body["target_effort"]
                    .as_str()
                    .map(str::to_owned)
                    .or_else(|| payload.manifest.clone_meta.effort.clone()),
                fast: None,
                trust_domain: payload.manifest.clone_meta.trust_domain.clone(),
                status: CloneStatus::Standby,
                engine_sessions: BTreeMap::new(),
                last_active_engine: Some(target_engine),
                cwd: cwd.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: BTreeSet::new(),
                linked_roots: BTreeSet::new(),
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
                fencing_epoch,
                teleport_id: Some(teleport_id.clone()),
                pending_ir_hydration: true,
            };
            if let Err(e) = ctx.clones.insert_staged_standby(staged_rec) {
                return (409, json!({"ok": false, "error": e}));
            }
            // Persist staged metadata for subsequent verify/cutover/rollback calls.
            let stage_meta_path = ctx
                .daemon
                .config
                .state_dir
                .join("teleport")
                .join(format!("staged-{teleport_id}.json"));
            let _ = crate::platform::fs::write_private_file_atomic(
                &stage_meta_path,
                &serde_json::to_vec_pretty(&json!({
                    "teleport_id": teleport_id,
                    "upload_id": upload_id,
                    "target_clone_id": target_clone_id,
                    "target_cwd": cwd,
                    "zero_secret_manifest": payload.manifest.zero_secret_manifest,
                    "asset_hashes": asset_hashes,
                }))
                .unwrap_or_default(),
            );
            (
                200,
                json!({
                    "ok": true,
                    "teleport_id": teleport_id,
                    "target_clone_id": target_clone_id,
                    "target_cwd": cwd,
                    "fidelity": ir_manifest.fidelity.as_str(),
                    "ir_events": events.len(),
                    "assets_written": payload.assets.len(),
                }),
            )
        }
        PATH_CONTROL_TELEPORT_VERIFY => {
            let Some(teleport_id) = body["teleport_id"].as_str().and_then(sanitize_id) else {
                return (400, json!({"ok": false, "error": "bad_teleport_id"}));
            };
            let stage_meta_path = ctx
                .daemon
                .config
                .state_dir
                .join("teleport")
                .join(format!("staged-{teleport_id}.json"));
            let Ok(raw) = fs::read(&stage_meta_path) else {
                return (404, json!({"ok": false, "error": "staged_meta_not_found"}));
            };
            let Ok(meta) = serde_json::from_slice::<Value>(&raw) else {
                return (500, json!({"ok": false, "error": "staged_meta_corrupt"}));
            };
            let Some(cid) = meta["target_clone_id"].as_str() else {
                return (500, json!({"ok": false, "error": "staged_meta_corrupt"}));
            };
            let Some(rec) = ctx.clones.get(cid) else {
                return (404, json!({"ok": false, "error": "clone_not_found"}));
            };
            let manifest: super::manifest::ZeroSecretManifest =
                serde_json::from_value(meta["zero_secret_manifest"].clone()).unwrap_or_default();
            let asset_hashes: Vec<(String, String)> = meta["asset_hashes"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|it| {
                            Some((it[0].as_str()?.to_owned(), it[1].as_str()?.to_owned()))
                        })
                        .collect()
                })
                .unwrap_or_default();
            let require_bin = body["require_engine_binary"].as_bool().unwrap_or(true);
            let report = run_zero_write_verification_gate(
                &ctx.daemon.config.state_dir,
                cid,
                rec.engine,
                rec.model.as_deref(),
                &rec.cwd,
                ctx.daemon.effective_jobs_dir().as_deref(),
                &manifest,
                &asset_hashes,
                require_bin,
                locale,
            );
            (
                200,
                json!({
                    "ok": true,
                    "teleport_id": teleport_id,
                    "target_clone_id": cid,
                    "verify_report": report,
                }),
            )
        }
        PATH_CONTROL_TELEPORT_CUTOVER => {
            let Some(cid) = body["target_clone_id"].as_str().and_then(sanitize_id) else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let fencing_epoch = body["fencing_epoch"].as_u64().unwrap_or(1);
            match ctx.clones.activate_staged(&cid, fencing_epoch) {
                Ok(rec) => (
                    200,
                    json!({
                        "ok": true,
                        "target_clone_id": rec.clone_id,
                        "status": rec.status.as_str(),
                        "fencing_epoch": rec.fencing_epoch,
                    }),
                ),
                Err(e) => (409, json!({"ok": false, "error": e})),
            }
        }
        PATH_CONTROL_TELEPORT_ROLLBACK => {
            let Some(cid) = body["target_clone_id"].as_str().and_then(sanitize_id) else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let fencing_epoch = body["fencing_epoch"].as_u64().unwrap_or(1);
            ctx.session_pool.evict_scope_if_idle(&cid);
            match ctx.clones.deactivate_to_standby(&cid, fencing_epoch) {
                Ok(rec) => (
                    200,
                    json!({
                        "ok": true,
                        "target_clone_id": rec.clone_id,
                        "status": rec.status.as_str(),
                        "fencing_epoch": rec.fencing_epoch,
                    }),
                ),
                Err(e) => (409, json!({"ok": false, "error": e})),
            }
        }
        PATH_CONTROL_TELEPORT_COMMIT => {
            let Some(teleport_id) = body["teleport_id"].as_str().and_then(sanitize_id) else {
                return (400, json!({"ok": false, "error": "bad_teleport_id"}));
            };
            let stage_meta_path = ctx
                .daemon
                .config
                .state_dir
                .join("teleport")
                .join(format!("staged-{teleport_id}.json"));
            if let Ok(raw) = fs::read(&stage_meta_path)
                && let Ok(meta) = serde_json::from_slice::<Value>(&raw)
                && let Some(uid) = meta["upload_id"].as_str().and_then(sanitize_id)
            {
                let _ = fs::remove_dir_all(upload_dir(&ctx.daemon.config.state_dir, &uid));
            }
            let _ = fs::remove_file(&stage_meta_path);
            (
                200,
                json!({"ok": true, "teleport_id": teleport_id, "committed": true}),
            )
        }
        PATH_CONTROL_TELEPORT_BACKFILL => {
            let Some(upload_id) = body["upload_id"].as_str().and_then(sanitize_id) else {
                return (400, json!({"ok": false, "error": "bad_upload_id"}));
            };
            let Some(target_clone_id) = body["target_clone_id"].as_str().and_then(sanitize_id)
            else {
                return (400, json!({"ok": false, "error": "bad_target_clone_id"}));
            };
            let udir = upload_dir(&ctx.daemon.config.state_dir, &upload_id);
            let bundle_path = udir.join("bundle.bbtp");
            let Ok(bbtp_bytes) = fs::read(&bundle_path) else {
                return (404, json!({"ok": false, "error": "bundle_not_found"}));
            };
            let Ok(secret) = fed.load_node_secret(&peer_cfg.node_id) else {
                let _ = fs::remove_dir_all(&udir);
                return (
                    403,
                    json!({"ok": false, "error": "federation_secret_missing"}),
                );
            };
            let payload =
                match open_bundle(&bbtp_bytes, Some(BundleKdfMode::HkdfFederation), &secret) {
                    Ok(p) => p,
                    Err(e) => {
                        let _ = fs::remove_dir_all(&udir);
                        return (400, json!({"ok": false, "error": e}));
                    }
                };
            let src_domain = payload.manifest.clone_meta.trust_domain.as_str();
            if is_restricted_shared_domain(src_domain)
                || payload.manifest.clone_meta.sandbox
                || !super::super::federation::auth::is_domain_allowed_for_node(peer_cfg, src_domain)
            {
                let _ = fs::remove_dir_all(&udir);
                return (
                    403,
                    domain_denied_body(src_domain, None, Some(&peer_cfg.allowed_trust_domains)),
                );
            }
            let Some(target_rec) = ctx.clones.get(&target_clone_id) else {
                let _ = fs::remove_dir_all(&udir);
                return (404, json!({"ok": false, "error": "target_clone_not_found"}));
            };
            if target_rec.trust_domain != src_domain {
                let _ = fs::remove_dir_all(&udir);
                return (
                    403,
                    domain_denied_body(src_domain, Some(&target_rec.trust_domain), None),
                );
            }
            let merge_res = super::merge_bundle_ir_into_existing_clone(
                &ctx.daemon.config.state_dir,
                &target_rec,
                &payload,
                &target_rec.cwd,
                &fed.config.node_id,
                locale,
            );
            let _ = fs::remove_dir_all(&udir);
            match merge_res {
                Ok(report) => (
                    200,
                    json!({
                        "ok": true,
                        "mode": "backfill",
                        "target_clone_id": target_rec.clone_id,
                        "prior_events": report.prior_events,
                        "incoming_events": report.incoming_events,
                        "added_events": report.added_events,
                        "merged_events": report.merged_events,
                        "fidelity": report.fidelity.as_str(),
                        "fidelity_badge": report.fidelity.badge(locale),
                    }),
                ),
                Err(e) => (409, json!({"ok": false, "error": e})),
            }
        }
        _ => (404, json!({"ok": false, "error": "not_found"})),
    }
}
