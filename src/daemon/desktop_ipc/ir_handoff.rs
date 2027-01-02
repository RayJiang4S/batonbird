use super::DesktopIpcContext;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::lane_runtime::Result;
use serde_json::Value;
use serde_json::json;

fn ensure_ir_target_allowed(ctx: &DesktopIpcContext, target: &str) -> Result<String> {
    let key = target.trim();
    if key.is_empty() {
        return Err("missing_target");
    }
    if let Some(rec) = ctx.clones.get(key) {
        if rec.sandbox || crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
            return Err("ir_forbidden");
        }
        return Ok(rec.clone_id);
    }
    if let Some(route) = ctx
        .daemon
        .routes
        .iter()
        .find(|r| r.bot.actor_key == key || r.spec.lane_key == key)
    {
        let sandbox = matches!(
            route.spec.runtime,
            DaemonRuntimeSpec::Agy { sandbox: true, .. }
        );
        if sandbox
            || crate::collab::is_restricted_shared_domain(&route.spec.trust_domain)
            || matches!(
                route.spec.surface,
                crate::daemon_config::RouteSurfaceSpec::SharedLocked { .. }
            )
        {
            return Err("ir_forbidden");
        }
        return Ok(route.bot.actor_key.clone());
    }
    if let Some(lp) = ctx.daemon.hot_local_peer(key) {
        if crate::collab::is_restricted_shared_domain(&lp.trust_domain) {
            return Err("ir_forbidden");
        }
        return Ok(lp.actor_key);
    }
    if super::super::ir::IrStore::load_manifest(&ctx.daemon.config.state_dir, key).is_some() {
        return Ok(key.to_owned());
    }
    Err("target_not_found")
}

pub(super) fn handle_ir_search(
    ctx: &DesktopIpcContext,
    target: &str,
    query: &str,
    kind_raw: Option<&str>,
    limit: Option<usize>,
) -> Value {
    let actor = match ensure_ir_target_allowed(ctx, target) {
        Ok(a) => a,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let kind_filter = match kind_raw {
        Some(raw) => match super::super::ir::IrEventKind::parse(raw) {
            Some(k) => Some(k),
            None => return json!({"ok": false, "error": "bad_ir_kind"}),
        },
        None => None,
    };
    let events = super::super::ir::IrStore::search(
        &ctx.daemon.config.state_dir,
        &actor,
        query,
        kind_filter,
        limit.unwrap_or(20),
    );
    json!({
        "ok": true,
        "target": actor,
        "query": query,
        "count": events.len(),
        "events": events,
    })
}

pub(super) fn handle_ir_show(
    ctx: &DesktopIpcContext,
    target: &str,
    last: Option<usize>,
    from_seq: Option<u64>,
    to_seq: Option<u64>,
    include_tools: bool,
) -> Value {
    let actor = match ensure_ir_target_allowed(ctx, target) {
        Ok(a) => a,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let events = super::super::ir::IrStore::show(
        &ctx.daemon.config.state_dir,
        &actor,
        last.unwrap_or(20),
        from_seq,
        to_seq,
        include_tools,
    );
    json!({
        "ok": true,
        "target": actor,
        "count": events.len(),
        "events": events,
    })
}

pub(super) fn handle_ir_inspect(ctx: &DesktopIpcContext, target: &str, refresh: bool) -> Value {
    let actor = match ensure_ir_target_allowed(ctx, target) {
        Ok(a) => a,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    if refresh {
        let local_node = ctx
            .federation
            .as_ref()
            .map(|f| f.config.node_id.clone())
            .unwrap_or_else(|| "local".to_owned());
        if let Some(rec) = ctx.clones.get(&actor) {
            let (eng, sid, explicit_tp) =
                super::super::teleport::resolve_clone_source_transcript(ctx, &rec);
            let _ =
                super::super::ir::build_and_persist_canonical_ir(&super::super::ir::IrBuildInput {
                    state_dir: &ctx.daemon.config.state_dir,
                    actor_id: &rec.clone_id,
                    display_name: &rec.name,
                    owner_bot: &rec.owner_bot,
                    trust_domain: &rec.trust_domain,
                    source_node: &local_node,
                    source_engine: eng,
                    source_session_id: sid.as_deref(),
                    target_engine: eng,
                    target_node: &local_node,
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
                });
        } else if let Some(lp) = ctx.daemon.hot_local_peer(&actor) {
            let (conv_id, explicit_tp) = super::super::teleport::resolve_local_peer_transcript(&lp);
            let cwd = lp
                .workspace_root
                .clone()
                .unwrap_or_else(|| ctx.daemon.config.state_dir.clone());
            let _ =
                super::super::ir::build_and_persist_canonical_ir(&super::super::ir::IrBuildInput {
                    state_dir: &ctx.daemon.config.state_dir,
                    actor_id: &lp.actor_key,
                    display_name: lp.display_name.as_deref().unwrap_or(&lp.actor_key),
                    owner_bot: &lp.actor_key,
                    trust_domain: &lp.trust_domain,
                    source_node: &local_node,
                    source_engine: super::super::engines::ActiveEngine::Agy,
                    source_session_id: conv_id.as_deref(),
                    target_engine: super::super::engines::ActiveEngine::Agy,
                    target_node: &local_node,
                    model: lp.desktop_model.as_deref(),
                    effort: None,
                    transport: Some("desktop_proxy"),
                    cwd: &cwd,
                    codex_home: None,
                    system_prompt_file: None,
                    initial_brief: None,
                    fencing_epoch: 0,
                    restricted_or_sandbox: false,
                    explicit_transcript: explicit_tp.as_deref(),
                });
        }
    }
    match super::super::ir::IrStore::load_manifest(&ctx.daemon.config.state_dir, &actor) {
        Some(manifest) => json!({
            "ok": true,
            "target": actor,
            "fidelity": manifest.fidelity.as_str(),
            "fidelity_badge": manifest.fidelity.badge(ctx.daemon.default_locale),
            "manifest": manifest,
        }),
        None => json!({"ok": false, "error": "ir_not_found"}),
    }
}

pub(super) fn handle_handoff_export(
    ctx: &DesktopIpcContext,
    target: &str,
    engine_opt: Option<&str>,
    search: Option<&str>,
    last: Option<usize>,
) -> Value {
    let key = target.trim();
    if key.is_empty() {
        return json!({"ok": false, "error": "missing_target"});
    }
    let explicit_engine = match engine_opt {
        Some(raw) => match super::super::engines::ActiveEngine::parse(raw) {
            Some(e) => Some(e),
            None => return json!({"ok": false, "error": "bad_engine"}),
        },
        None => None,
    };

    let (eff_engine, session_id, codex_home, fallback_actor) =
        if let Some(rec) = ctx.clones.get(key) {
            if rec.sandbox || crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
                return json!({"ok": false, "error": "handoff_export_forbidden"});
            }
            let ov = ctx.overrides.get(&rec.clone_id);
            let eng = explicit_engine
                .or_else(|| ov.as_ref().and_then(|o| o.last_active_engine))
                .or(rec.last_active_engine)
                .or_else(|| ov.as_ref().and_then(|o| o.engine))
                .unwrap_or(rec.engine);
            let sid = ov
                .as_ref()
                .and_then(|o| o.engine_sessions.get(eng.as_str()).cloned())
                .or_else(|| rec.engine_sessions.get(eng.as_str()).cloned())
                .or_else(|| {
                    (eng == super::super::engines::ActiveEngine::Agy)
                        .then(|| rec.desktop_conversation.clone())
                        .flatten()
                });
            (eng, sid, None, rec.clone_id)
        } else if let Some(route) = ctx
            .daemon
            .routes
            .iter()
            .find(|r| r.bot.actor_key == key || r.spec.lane_key == key)
        {
            let sandbox = matches!(
                route.spec.runtime,
                DaemonRuntimeSpec::Agy { sandbox: true, .. }
            );
            if sandbox
                || crate::collab::is_restricted_shared_domain(&route.spec.trust_domain)
                || matches!(
                    route.spec.surface,
                    crate::daemon_config::RouteSurfaceSpec::SharedLocked { .. }
                )
            {
                return json!({"ok": false, "error": "handoff_export_forbidden"});
            }
            let ov = ctx.overrides.get(&route.spec.lane_key);
            let default_eng = match &route.spec.runtime {
                DaemonRuntimeSpec::Codex { .. } => super::super::engines::ActiveEngine::Codex,
                _ => super::super::engines::ActiveEngine::Agy,
            };
            let eng = explicit_engine
                .or_else(|| ov.as_ref().and_then(|o| o.last_active_engine))
                .or_else(|| ov.as_ref().and_then(|o| o.engine))
                .unwrap_or(default_eng);
            let sid = ov
                .as_ref()
                .and_then(|o| o.engine_sessions.get(eng.as_str()).cloned())
                .or_else(|| {
                    eng.adapter()
                        .configured_session_id(&route.spec.runtime)
                        .map(str::to_owned)
                });
            let codex_home = match &route.spec.runtime {
                DaemonRuntimeSpec::Codex { codex_home, .. } => Some(codex_home.clone()),
                _ => None,
            };
            (eng, sid, codex_home, route.bot.actor_key.clone())
        } else {
            return json!({"ok": false, "error": "target_not_found"});
        };

    let transcript_path = session_id.as_deref().and_then(|sid| {
        super::super::engines::resolve_source_transcript_path(
            eff_engine,
            sid,
            codex_home.as_deref(),
        )
    });
    let mut turns = if let Some(ref tp) = transcript_path {
        super::super::engines::extract_transcript_ir(eff_engine, tp, 200)
    } else {
        super::super::engines::HandoffMemoryStore::load(
            &ctx.daemon.config.state_dir,
            &fallback_actor,
        )
        .into_iter()
        .filter(|t| explicit_engine.is_none_or(|e| t.engine == e))
        .collect()
    };

    if let Some(kw) = search.map(str::trim).filter(|s| !s.is_empty()) {
        let needle = kw.to_ascii_lowercase();
        turns.retain(|t| {
            t.user_excerpt.to_ascii_lowercase().contains(&needle)
                || t.reply_excerpt.to_ascii_lowercase().contains(&needle)
        });
    }
    let total_matched = turns.len();
    let keep = last.unwrap_or(20).clamp(1, 100);
    if turns.len() > keep {
        let drain = turns.len() - keep;
        turns.drain(..drain);
    }
    let markdown = super::super::engines::format_exported_ir_markdown(
        key,
        eff_engine,
        session_id.as_deref(),
        &turns,
        search,
    );
    json!({
        "ok": true,
        "target": key,
        "engine": eff_engine.as_str(),
        "session_id": session_id,
        "transcript_path": transcript_path,
        "total_matched": total_matched,
        "turns": turns,
        "markdown": markdown,
    })
}
