//! `/model` panel rendering, autocomplete choices, cross-engine switch and
//! model/effort/fast mutation helpers with SWR quota refresh.
use super::{
    engines::ActiveEngine,
    model_catalog::{AgyModelCatalog, ModelCatalogStore, ModelGroup},
    overrides::{
        LaneRuntimeOverride, RuntimeOverridesStore, clean_session_id, effective_engine_for_route,
        has_active_override, sibling_lane_keys,
    },
    quota::{
        COLOR_AMBER, QuotaPool, QuotaSnapshot, alternate_healthy_pool_hint_in, format_pool_badge,
        format_pool_detail_value_in, is_pool_low, pool_color, pool_for_model,
    },
    slash::{SlashContext, human_bot_title},
};
use crate::{
    collab::is_restricted_shared_domain,
    daemon_config::{CompiledRoute, DaemonRuntimeSpec, RouteSurfaceSpec, ValidatedDaemon},
    desktop_pull::{TranscriptModelObservation, read_latest_transcript_model_observation},
    i18n::Locale,
    lane_runtime::Result,
    live_trace::now_epoch_secs,
    neon::{MODEL, default_planner_for_agy_model, is_valid_effort},
};
use serde_json::{Value, json};
use std::{sync::Arc, thread};

const MAX_DISCORD_CHOICE_NAME: usize = 100;

fn split_trailing_badge(s: &str, max_chars: usize) -> Option<(&str, &str)> {
    // 1. Trailing `[...]` badge (with optional warning marker), preceded by space.
    let without_warn = s.strip_suffix(" ⚠️").unwrap_or(s);
    if without_warn.ends_with(']')
        && let Some(open) = without_warn.rfind(" [")
    {
        let tail = &s[open..];
        if open > 0 && tail.chars().count() * 2 <= max_chars {
            return Some((s[..open].trim_end(), tail));
        }
    }
    // 2. Trailing `（...）` or `(...)` badge (e.g. `（当前）`, ` (current)`).
    for (open_ch, close_ch) in [('（', '）'), ('(', ')')] {
        if s.ends_with(close_ch)
            && let Some(open_idx) = s.rfind(open_ch)
        {
            let start_idx = if open_idx > 0 && s[..open_idx].ends_with(' ') {
                open_idx - 1
            } else {
                open_idx
            };
            let tail = &s[start_idx..];
            if start_idx > 0 && tail.chars().count() * 2 <= max_chars {
                return Some((s[..start_idx].trim_end(), tail));
            }
        }
    }
    // 3. Trailing ` · <suffix>` (e.g. ` · low/medium/high/xhigh`).
    if let Some(sep_idx) = s.rfind(" · ") {
        let tail = &s[sep_idx..];
        if sep_idx > 0 && tail.chars().count() * 2 <= max_chars {
            return Some((s[..sep_idx].trim_end(), tail));
        }
    }
    None
}

/// Truncate Discord option/choice labels while preserving trailing badges such
/// as `（当前）`, `(current)`, `[Gemini 71%/79%] ⚠️`, or ` · low/medium/high`.
pub(crate) fn truncate_choice_name_with_limit(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    if max_chars <= 1 {
        return "…".to_owned();
    }
    if let Some((head, tail)) = split_trailing_badge(s, max_chars) {
        let tail_len = tail.chars().count();
        if tail_len + 2 <= max_chars {
            let head_budget = max_chars - tail_len - 1;
            let kept: String = head.chars().take(head_budget).collect();
            return format!("{}…{tail}", kept.trim_end());
        }
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

fn truncate_choice_name(s: &str) -> String {
    truncate_choice_name_with_limit(s, MAX_DISCORD_CHOICE_NAME)
}

pub fn build_model_autocomplete_choices(
    route: &CompiledRoute,
    catalog: &AgyModelCatalog,
    focused: &str,
    cached_quota: Option<&QuotaSnapshot>,
) -> Vec<Value> {
    build_model_autocomplete_choices_in(route, catalog, focused, cached_quota, Locale::ZhCn)
}

pub fn build_model_autocomplete_choices_in(
    route: &CompiledRoute,
    catalog: &AgyModelCatalog,
    focused: &str,
    cached_quota: Option<&QuotaSnapshot>,
    locale: Locale,
) -> Vec<Value> {
    let q = focused.trim().to_ascii_lowercase();
    let mut choices = Vec::new();
    match &route.spec.runtime {
        DaemonRuntimeSpec::Agy { .. } => {
            for group in &catalog.groups {
                if !q.is_empty()
                    && !group.base_id.to_ascii_lowercase().contains(&q)
                    && !group.display_name.to_ascii_lowercase().contains(&q)
                {
                    continue;
                }
                let badge = cached_quota
                    .and_then(|s| {
                        let b = format_pool_badge(s, group.pool)?;
                        let warn = if is_pool_low(s, group.pool) {
                            " ⚠️"
                        } else {
                            ""
                        };
                        Some(format!(" {b}{warn}"))
                    })
                    .unwrap_or_default();
                let name = truncate_choice_name(&format!("{}{badge}", group.display_name));
                choices.push(json!({"name": name, "value": group.base_id}));
            }
            if q.is_empty() || "reset".contains(&q) || "恢复".contains(&q) {
                choices.push(json!({
                    "name": locale.pick("reset (restore baseline)", "reset（恢复默认基线）"),
                    "value": "reset"
                }));
            }
        }
        DaemonRuntimeSpec::Codex { model, .. } => {
            let badge = cached_quota
                .and_then(|s| {
                    let b = format_pool_badge(s, QuotaPool::Codex)?;
                    let warn = if is_pool_low(s, QuotaPool::Codex) {
                        " ⚠️"
                    } else {
                        ""
                    };
                    Some(format!(" {b}{warn}"))
                })
                .unwrap_or_default();
            if q.is_empty() || model.to_ascii_lowercase().contains(&q) {
                choices.push(json!({
                    "name": truncate_choice_name(&format!("{model}{badge}")),
                    "value": model,
                }));
            }
            if q.is_empty() || "reset".contains(&q) {
                choices.push(json!({
                    "name": locale.pick("reset (restore baseline)", "reset（恢复默认基线）"),
                    "value": "reset"
                }));
            }
        }
        DaemonRuntimeSpec::DesktopPull { desktop_model, .. } => {
            for group in &catalog.groups {
                if !desktop_group_has_valid_model(group) {
                    continue;
                }
                if !q.is_empty()
                    && !group.base_id.to_ascii_lowercase().contains(&q)
                    && !group.display_name.to_ascii_lowercase().contains(&q)
                {
                    continue;
                }
                let badge = cached_quota
                    .and_then(|s| {
                        let b = format_pool_badge(s, group.pool)?;
                        let warn = if is_pool_low(s, group.pool) {
                            " ⚠️"
                        } else {
                            ""
                        };
                        Some(format!(" {b}{warn}"))
                    })
                    .unwrap_or_default();
                let name = truncate_choice_name(&format!("{}{badge}", group.display_name));
                choices.push(json!({"name": name, "value": group.base_id}));
            }
            if let Some(m) = desktop_model
                .as_deref()
                .map(str::trim)
                .filter(|m| crate::neon::is_valid_desktop_model(m))
                && !choices.iter().any(|c| c["value"].as_str() == Some(m))
                && (q.is_empty() || m.to_ascii_lowercase().contains(&q))
            {
                choices.push(json!({
                    "name": truncate_choice_name(&format_desktop_model_label(catalog, m, None)),
                    "value": m,
                }));
            }
            if q.is_empty() || "reset".contains(&q) || "恢复".contains(&q) {
                choices.push(json!({
                    "name": locale.pick("reset (restore baseline)", "reset（恢复默认基线）"),
                    "value": "reset"
                }));
            }
        }
    }
    choices.truncate(25);
    choices
}

fn looks_like_uuid(id: &str) -> bool {
    let b = id.as_bytes();
    b.len() == 36
        && b[8] == b'-'
        && b[13] == b'-'
        && b[18] == b'-'
        && b[23] == b'-'
        && b.iter()
            .enumerate()
            .all(|(i, c)| matches!(i, 8 | 13 | 18 | 23) || c.is_ascii_hexdigit())
}

pub(crate) fn short_id(id: &str) -> &str {
    const MAX_FULL_CHARS: usize = 20;
    const PREFIX_CHARS: usize = 8;
    if looks_like_uuid(id) || id.chars().count() > MAX_FULL_CHARS {
        match id.char_indices().nth(PREFIX_CHARS) {
            Some((byte_idx, _)) => &id[..byte_idx],
            None => id,
        }
    } else {
        id
    }
}

pub(crate) fn desktop_models_match(configured: &str, observed: &str) -> bool {
    let cfg = configured.trim().to_ascii_lowercase();
    let obs = observed
        .trim()
        .to_ascii_lowercase()
        .replace("-tiered-", "-");
    if cfg == obs {
        return true;
    }
    if crate::neon::is_agy_orchestrator(&cfg) {
        return crate::neon::is_agy_orchestrator(&obs)
            && ((cfg.contains("neon") && obs.contains("neon"))
                || (cfg.contains("carbon") && obs.contains("carbon")));
    }
    false
}

fn desktop_group_valid_efforts(group: &ModelGroup) -> Vec<String> {
    if crate::neon::is_agy_orchestrator(&group.base_id) {
        return Vec::new();
    }
    group
        .efforts
        .iter()
        .filter(|eff| {
            let candidate = format!("{}-{eff}", group.base_id);
            crate::neon::is_valid_desktop_model(&candidate)
        })
        .cloned()
        .collect()
}

fn desktop_group_has_valid_model(group: &ModelGroup) -> bool {
    if crate::neon::is_valid_desktop_model(&group.base_id) {
        return true;
    }
    !desktop_group_valid_efforts(group).is_empty()
}

fn format_desktop_model_label(
    catalog: &AgyModelCatalog,
    model: &str,
    observed_effort: Option<&str>,
) -> String {
    let planner = if observed_effort.is_some() {
        None
    } else {
        default_planner_for_agy_model(model)
    };
    catalog.format_effective_label(model, planner, observed_effort)
}

fn resolve_desktop_model_selection(
    catalog: &AgyModelCatalog,
    model_arg: Option<&str>,
    effort_arg: Option<&str>,
    current_target: Option<&str>,
) -> std::result::Result<(String, String), String> {
    let raw_m = model_arg
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| current_target.map(str::trim).filter(|s| !s.is_empty()))
        .ok_or_else(|| "请指定要切换的桌面模型。".to_owned())?;
    let aliased = crate::neon::resolve_agy_model_alias(raw_m).unwrap_or(raw_m);
    let eff_norm = effort_arg
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    let resolved = if crate::neon::is_agy_orchestrator(aliased) {
        if eff_norm.is_some() {
            return Err(
                "桌面端 Orchestrator 暂不支持按消息切换思考强度（`agentapi` 仅支持单个 `--model` ID，需在 Antigravity 客户端 Settings → Models → Orchestrator Settings 调整）；切到直连单模型（如 `Gemini Neon` / `Claude Opus 5.5`）后可直接在面板切换 Low/Medium/High/XHigh。"
                    .to_owned(),
            );
        }
        aliased.to_owned()
    } else if let Some(ref eff) = eff_norm {
        let (base, _) = super::model_catalog::split_model_effort_suffix(aliased);
        let cand = format!("{base}-{eff}");
        if crate::neon::is_valid_desktop_model(&cand) {
            cand
        } else {
            return Err(format!("桌面端不支持该模型档位：`{cand}`。"));
        }
    } else if crate::neon::is_valid_desktop_model(aliased) {
        aliased.to_owned()
    } else {
        // Bare model base ID (e.g. from Select dropdown `gemini-4-neon`): pick current matching effort, else `high`, else first valid.
        let (cur_base, cur_eff) = current_target
            .map(super::model_catalog::split_model_effort_suffix)
            .unwrap_or(("", None));
        let preferred = if cur_base == aliased && cur_eff.is_some() {
            cur_eff
        } else {
            Some("high")
        };
        let pick = preferred
            .map(|e| format!("{aliased}-{e}"))
            .filter(|c| crate::neon::is_valid_desktop_model(c))
            .or_else(|| {
                ["medium", "xhigh", "low"]
                    .into_iter()
                    .map(|e| format!("{aliased}-{e}"))
                    .find(|c| crate::neon::is_valid_desktop_model(c))
            });
        pick.ok_or_else(|| format!("桌面端不支持模型：`{raw_m}`（已拒绝非白名单/tiered ID）。"))?
    };
    if !crate::neon::is_valid_desktop_model(&resolved) {
        return Err(format!(
            "桌面端不支持模型：`{resolved}`（已拒绝非白名单/tiered ID）。"
        ));
    }
    let label = format_desktop_model_label(catalog, &resolved, None);
    Ok((resolved, label))
}

fn desktop_route_lww_state(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    desktop_model: Option<&str>,
) -> (
    Option<String>,
    &'static str,
    Option<TranscriptModelObservation>,
) {
    let eff_tp = super::overrides::effective_route_desktop_transcript_path(route, ov);
    let ov_model = ov.and_then(|o| {
        o.model
            .as_deref()
            .map(str::trim)
            .filter(|m| crate::neon::is_valid_desktop_model(m))
            .map(|m| (m, o.updated_epoch))
    });
    let observed = eff_tp
        .as_deref()
        .and_then(read_latest_transcript_model_observation);
    let (eff_model, eff_source) = super::desktop_ipc::resolve_desktop_effective_model(
        ov_model,
        desktop_model,
        observed.as_ref(),
    );
    (eff_model, eff_source, observed)
}

pub(crate) fn effective_lane_model_and_pool(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    catalog: &AgyModelCatalog,
    locale: Locale,
) -> (String, String, Option<String>, QuotaPool, Option<bool>) {
    match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull { desktop_model, .. } => {
            let eff_conv = super::overrides::effective_route_desktop_conversation(route, ov)
                .unwrap_or_default();
            let (eff_model, eff_source, observed) =
                desktop_route_lww_state(route, ov, desktop_model.as_deref());
            let obs_info = observed.as_ref().map(|o| &o.info);
            let (label, pool) = match (eff_model.as_deref(), obs_info) {
                (Some(target_m), Some(obs)) => {
                    let pool = pool_for_model(target_m, "desktop_pull");
                    if eff_source == "transcript" {
                        (
                            format_desktop_model_label(catalog, &obs.model, obs.effort.as_deref()),
                            pool,
                        )
                    } else if desktop_models_match(target_m, &obs.model) {
                        (format_desktop_model_label(catalog, target_m, None), pool)
                    } else {
                        let target_label = format_desktop_model_label(catalog, target_m, None);
                        let obs_label =
                            format_desktop_model_label(catalog, &obs.model, obs.effort.as_deref());
                        let dual = match locale {
                            Locale::En => {
                                format!("{target_label} (next push; last run: {obs_label})")
                            }
                            Locale::ZhCn => {
                                format!("{target_label}（下次生效；上轮实跑：{obs_label}）")
                            }
                        };
                        (dual, pool)
                    }
                }
                (Some(target_m), None) => {
                    let pool = pool_for_model(target_m, "desktop_pull");
                    (format_desktop_model_label(catalog, target_m, None), pool)
                }
                (None, Some(obs)) => {
                    let pool = pool_for_model(&obs.model, "desktop_pull");
                    (
                        format_desktop_model_label(catalog, &obs.model, obs.effort.as_deref()),
                        pool,
                    )
                }
                (None, None) => (
                    locale.pick("Syncing session…", "等待会话同步").to_owned(),
                    QuotaPool::Gemini,
                ),
            };
            (
                locale.pick("🖥️ Desktop App", "🖥️ 桌面端").to_owned(),
                label,
                (!eff_conv.is_empty()).then(|| short_id(&eff_conv).to_owned()),
                pool,
                None,
            )
        }
        DaemonRuntimeSpec::Agy {
            conversation,
            sandbox,
            ..
        } => {
            let eng = effective_engine_for_route(route, ov);
            match eng {
                ActiveEngine::Agy => {
                    let model = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
                    let planner = ov
                        .and_then(|o| o.planner.as_deref())
                        .or_else(|| default_planner_for_agy_model(model));
                    let label = catalog.format_effective_label(
                        model,
                        planner,
                        ov.and_then(|o| o.effort.as_deref()),
                    );
                    let rt_desc = eng.adapter().runtime_badge(*sandbox, locale);
                    (
                        rt_desc.to_owned(),
                        label,
                        Some(short_id(conversation).to_owned()),
                        eng.adapter().quota_pool_for_model(model),
                        None,
                    )
                }
                ActiveEngine::Codex => {
                    let adapter = eng.adapter();
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(adapter.default_model());
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(adapter.default_effort());
                    let eff_fast = ov.and_then(|o| o.fast).unwrap_or(false);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get(adapter.id()))
                        .map(|s| short_id(s).to_owned());
                    let rt_desc = adapter.runtime_badge(*sandbox, locale);
                    (
                        rt_desc.to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        adapter.quota_pool_for_model(eff_model),
                        Some(eff_fast),
                    )
                }
                ActiveEngine::Grok => {
                    let adapter = eng.adapter();
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(adapter.default_model());
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(adapter.default_effort());
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get(adapter.id()))
                        .map(|s| short_id(s).to_owned());
                    let rt_desc = adapter.runtime_badge(*sandbox, locale);
                    (
                        rt_desc.to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        adapter.quota_pool_for_model(eff_model),
                        None,
                    )
                }
            }
        }
        DaemonRuntimeSpec::Codex {
            model,
            effort,
            fast,
            session_id,
            ..
        } => {
            let eng = effective_engine_for_route(route, ov);
            match eng {
                ActiveEngine::Codex => {
                    let eff_model = ov.and_then(|o| o.model.as_deref()).unwrap_or(model);
                    let eff_effort = ov.and_then(|o| o.effort.as_deref()).unwrap_or(effort);
                    let eff_fast = ov.and_then(|o| o.fast).unwrap_or(*fast);
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get("codex"))
                        .map(String::as_str)
                        .or(session_id.as_deref())
                        .map(|s| short_id(s).to_owned());
                    let adapter = eng.adapter();
                    (
                        adapter.runtime_badge(false, locale).to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        adapter.quota_pool_for_model(eff_model),
                        Some(eff_fast),
                    )
                }
                ActiveEngine::Agy => {
                    let adapter = eng.adapter();
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(adapter.default_model());
                    let planner = ov
                        .and_then(|o| o.planner.as_deref())
                        .or_else(|| default_planner_for_agy_model(eff_model));
                    let label = catalog.format_effective_label(
                        eff_model,
                        planner,
                        ov.and_then(|o| o.effort.as_deref()),
                    );
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get(adapter.id()))
                        .map(|s| short_id(s).to_owned());
                    (
                        adapter.runtime_badge(false, locale).to_owned(),
                        label,
                        sid,
                        adapter.quota_pool_for_model(eff_model),
                        None,
                    )
                }
                ActiveEngine::Grok => {
                    let adapter = eng.adapter();
                    let eff_model = ov
                        .and_then(|o| o.model.as_deref())
                        .unwrap_or(adapter.default_model());
                    let eff_effort = ov
                        .and_then(|o| o.effort.as_deref())
                        .unwrap_or(adapter.default_effort());
                    let sid = ov
                        .and_then(|o| o.engine_sessions.get(adapter.id()))
                        .map(|s| short_id(s).to_owned());
                    (
                        adapter.runtime_badge(false, locale).to_owned(),
                        format!("{eff_model} · {eff_effort}"),
                        sid,
                        adapter.quota_pool_for_model(eff_model),
                        None,
                    )
                }
            }
        }
    }
}

fn default_model_and_effort_for_engine(
    route: &CompiledRoute,
    engine: ActiveEngine,
) -> (String, String) {
    if engine == ActiveEngine::Codex
        && let DaemonRuntimeSpec::Codex { model, effort, .. } = &route.spec.runtime
    {
        return (model.clone(), effort.clone());
    }
    let adapter = engine.adapter();
    (
        adapter.default_model().to_owned(),
        adapter.default_effort().to_owned(),
    )
}

fn saved_sessions_summary(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
) -> Option<String> {
    let sessions = ov.map(|o| &o.engine_sessions);
    let agy_fresh = ov.is_some_and(|o| o.fresh_engines.contains("agy"));
    let codex_fresh = ov.is_some_and(|o| o.fresh_engines.contains("codex"));
    let has_agy_saved = !agy_fresh
        && (match &route.spec.runtime {
            DaemonRuntimeSpec::Agy { conversation, .. } => clean_session_id(conversation).is_some(),
            _ => false,
        } || sessions.is_some_and(|m| m.contains_key("agy")));
    let has_codex_saved = !codex_fresh
        && (match &route.spec.runtime {
            DaemonRuntimeSpec::Codex {
                session_id: Some(s),
                ..
            } => clean_session_id(s).is_some(),
            _ => false,
        } || sessions.is_some_and(|m| m.contains_key("codex")));
    let has_grok_saved = sessions.is_some_and(|m| m.contains_key("grok"));
    let extra_count =
        usize::from(has_agy_saved) + usize::from(has_codex_saved) + usize::from(has_grok_saved);
    if extra_count < 2 {
        return None;
    }
    let mut parts = Vec::new();
    if has_agy_saved {
        parts.push("AGY ✅");
    }
    if has_codex_saved {
        parts.push("Codex ✅");
    }
    if has_grok_saved {
        parts.push("Grok ✅");
    }
    Some(format!(
        "-# 会话保留：{}（切回无缝续聊）",
        parts.join(" · ")
    ))
}

fn build_engine_row_in(
    target: &CompiledRoute,
    active_engine: ActiveEngine,
    _has_override: bool,
    _locale: Locale,
) -> Value {
    let eng_btn = |eng: ActiveEngine, label: &str| {
        json!({
            "type": 2,
            "style": if active_engine == eng { 1 } else { 2 },
            "label": label,
            "custom_id": format!("bb:model_eng:{}:{}", target.spec.lane_key, eng.as_str())
        })
    };
    json!({
        "type": 1,
        "components": [
            eng_btn(ActiveEngine::Agy, "💎 AGY"),
            eng_btn(ActiveEngine::Codex, "⚡ Codex"),
            eng_btn(ActiveEngine::Grok, "🚀 Grok"),
        ]
    })
}

fn has_saved_session_for_engine(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    engine: ActiveEngine,
) -> bool {
    let key = engine.as_str();
    if ov.is_some_and(|o| o.fresh_engines.contains(key)) {
        return false;
    }
    if ov.is_some_and(|o| o.engine_sessions.contains_key(key)) {
        return true;
    }
    match (engine, &route.spec.runtime) {
        (ActiveEngine::Agy, DaemonRuntimeSpec::Agy { conversation, .. }) => {
            clean_session_id(conversation).is_some()
        }
        (
            ActiveEngine::Codex,
            DaemonRuntimeSpec::Codex {
                session_id: Some(s),
                ..
            },
        ) => clean_session_id(s).is_some(),
        _ => false,
    }
}

/// Build a stateless ephemeral confirmation card shown before switching a
/// headless route/clone across engines (`AGY <-> Codex <-> Grok`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_engine_switch_confirm_v2_in(
    target: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    quota: Option<&QuotaSnapshot>,
    cur_engine: ActiveEngine,
    new_engine: ActiveEngine,
    in_flight: bool,
    locale: Locale,
) -> Value {
    let (def_model, def_effort) = default_model_and_effort_for_engine(target, new_engine);
    let pool = new_engine.adapter().quota_pool_for_model(&def_model);
    let pool_val = match quota {
        Some(q) => format_pool_detail_value_in(q, pool, now_epoch_secs(), locale),
        None => locale
            .pick("⚪ Fetching live quota…", "⚪ 正在获取实时额度…")
            .to_owned(),
    };
    let has_saved = has_saved_session_for_engine(target, ov, new_engine);
    let context_line = match (locale, has_saved) {
        (Locale::En, true) => format!(
            "Context: resuming the saved {} session; your current {} session stays intact.",
            new_engine.display_name(),
            cur_engine.display_name()
        ),
        (Locale::En, false) => format!(
            "Context: opening a fresh {} session with cross-engine handoff; your current {} session stays intact.",
            new_engine.display_name(),
            cur_engine.display_name()
        ),
        (Locale::ZhCn, true) => format!(
            "上下文影响：将续接已保留的 {} 会话；原 {} 会话完整保留，随时可切回。",
            new_engine.display_name(),
            cur_engine.display_name()
        ),
        (Locale::ZhCn, false) => format!(
            "上下文影响：将开启 {} 新会话并注入跨引擎交接摘要；原 {} 会话完整保留不删。",
            new_engine.display_name(),
            cur_engine.display_name()
        ),
    };
    let title = match locale {
        Locale::En => format!(
            "⚠️ Confirm Engine Switch: {} {} → {} {}",
            cur_engine.icon(),
            cur_engine.display_name(),
            new_engine.icon(),
            new_engine.display_name()
        ),
        Locale::ZhCn => format!(
            "⚠️ 确认切换引擎：{} {} → {} {}",
            cur_engine.icon(),
            cur_engine.display_name(),
            new_engine.icon(),
            new_engine.display_name()
        ),
    };
    let mut parts = vec![
        format!(
            "**{}**\n`{def_model} · {def_effort}`",
            locale.pick("Target Default Model", "目标默认模型")
        ),
        format!(
            "**{}**\n{pool_val}",
            locale.pick("Target Quota Pool", "目标额度池")
        ),
        context_line,
    ];
    if in_flight {
        parts.push(
            locale
                .pick(
                    "⏳ A turn is currently running; use `/stop` to apply immediately.",
                    "⏳ 当前正在执行中，如需立即生效可先敲 `/stop`。",
                )
                .to_owned(),
        );
    }
    let footer = locale.pick(
        "No changes made yet · Applies only after confirmation · Only visible to you",
        "尚未切换 · 点击确认后才写入 · 仅自己可见",
    );
    let confirm_label = match locale {
        Locale::En => format!(
            "✅ Switch to {} {}",
            new_engine.icon(),
            new_engine.display_name()
        ),
        Locale::ZhCn => format!(
            "✅ 确认切到 {} {}",
            new_engine.icon(),
            new_engine.display_name()
        ),
    };
    let row = json!({
        "type": 1,
        "components": [
            {
                "type": 2,
                "style": 1,
                "label": confirm_label,
                "custom_id": format!("bb:model_eng_ok:{}:{}", target.spec.lane_key, new_engine.as_str())
            },
            {
                "type": 2,
                "style": 2,
                "label": locale.pick("Cancel", "取消"),
                "custom_id": format!("bb:model_eng_no:{}", target.spec.lane_key)
            }
        ]
    });
    crate::components_v2::card_container_v2(
        COLOR_AMBER,
        None,
        &title,
        &parts.join("\n\n"),
        None,
        Vec::new(),
        Some(footer),
        &[row],
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_model_v2_panel_in(
    target: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    model_catalog: &ModelCatalogStore,
    quota: Option<&QuotaSnapshot>,
    in_flight: bool,
    notice: Option<&str>,
    now_epoch: i64,
    locale: Locale,
) -> Value {
    let (embed, comps) = build_model_panel_in(
        target,
        ov,
        model_catalog,
        quota,
        in_flight,
        notice,
        now_epoch,
        locale,
    );
    let desktop_lww = match &target.spec.runtime {
        DaemonRuntimeSpec::DesktopPull { desktop_model, .. } => Some(desktop_route_lww_state(
            target,
            ov,
            desktop_model.as_deref(),
        )),
        _ => None,
    };
    let override_active = match desktop_lww.as_ref() {
        Some((_, eff_source, _)) => *eff_source == "override",
        None => has_active_override(target, ov),
    };
    let menu = crate::components_v2::overflow_menu(vec![crate::components_v2::MenuActionGroup {
        label: Some(locale.pick("Model Actions", "模型维护").to_owned()),
        items: vec![crate::components_v2::MenuActionItem {
            style: crate::components_v2::OVERFLOW_STYLE_DEFAULT,
            label: locale.pick("🔄 Reset to default", "🔄 恢复默认").to_owned(),
            description: Some(
                locale
                    .pick("Restore baseline engine & model", "恢复配置默认引擎与模型")
                    .to_owned(),
            ),
            custom_id: Some(format!("bb:model_reset:{}", target.spec.lane_key)),
            url: None,
            disabled: !override_active,
        }],
    }]);
    let color = embed["color"].as_u64().unwrap_or(0x3498DB) as u32;
    let title = embed["title"].as_str().unwrap_or("");
    let mut body_parts = Vec::new();
    if let Some(d) = embed["description"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
    {
        body_parts.push(d.trim().to_owned());
    }
    if let Some(fields) = embed["fields"].as_array() {
        for f in fields {
            let n = f["name"].as_str().unwrap_or("").trim();
            let v = f["value"].as_str().unwrap_or("").trim();
            if !n.is_empty() || !v.is_empty() {
                body_parts.push(if n.is_empty() {
                    v.to_owned()
                } else {
                    format!("**{n}**\n{v}")
                });
            }
        }
    }
    let footer = embed.pointer("/footer/text").and_then(Value::as_str);
    let rows = comps.as_array().map(Vec::as_slice).unwrap_or(&[]);
    crate::components_v2::card_container_v2(
        color,
        None,
        title,
        &body_parts.join("\n\n"),
        menu,
        Vec::new(),
        footer,
        rows,
    )
}

fn build_catalog_select_options(
    models: &[ModelGroup],
    cur_id: &str,
    quota: Option<&QuotaSnapshot>,
    locale: Locale,
    empty_effort_label: Option<&str>,
) -> Vec<Value> {
    let mut opts: Vec<Value> = models
        .iter()
        .take(25)
        .map(|g| {
            let effort_text = if g.efforts.is_empty() {
                empty_effort_label
                    .unwrap_or_else(|| locale.pick("App settings", "客户端配置"))
                    .to_owned()
            } else {
                g.efforts.join("/")
            };
            let desc = quota
                .and_then(|q| {
                    let b = format_pool_badge(q, g.pool)?;
                    Some(truncate_choice_name(&format!("{b} · {effort_text}")))
                })
                .unwrap_or_else(|| {
                    if g.efforts.is_empty() {
                        truncate_choice_name(&effort_text)
                    } else {
                        truncate_choice_name(&format!(
                            "{}{effort_text}",
                            locale.pick("Efforts: ", "档位：")
                        ))
                    }
                });
            json!({
                "label": truncate_choice_name(&g.display_name),
                "value": g.base_id,
                "description": desc,
                "default": g.base_id == cur_id
            })
        })
        .collect();
    if !opts.iter().any(|o| o["default"] == true) && !cur_id.trim().is_empty() {
        if opts.len() >= 25 {
            opts.truncate(24);
        }
        opts.insert(
            0,
            json!({
                "label": truncate_choice_name(cur_id),
                "value": cur_id,
                "description": locale.pick("Current model", "当前模型"),
                "default": true
            }),
        );
    }
    opts
}

/// Build single-layer colored Embed card + flat 3-row controls for `/model`.
/// Row 1: Engine buttons (`💎 AGY` / `⚡ Codex` / `🚀 Grok` + `恢复默认`).
/// Row 2: `StringSelect` (active engine's dynamic model catalog + pool badge).
/// Row 3: Effort buttons (plus `⚡ Fast` on Codex).
/// DesktopPull lanes expose the model select plus direct-model effort buttons
/// (Orchestrator effort follows Antigravity App settings).
#[allow(clippy::too_many_arguments)]
pub fn build_model_panel(
    target: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    model_catalog: &ModelCatalogStore,
    quota: Option<&QuotaSnapshot>,
    in_flight: bool,
    notice: Option<&str>,
    now_epoch: i64,
) -> (Value, Value) {
    build_model_panel_in(
        target,
        ov,
        model_catalog,
        quota,
        in_flight,
        notice,
        now_epoch,
        Locale::ZhCn,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_model_panel_in(
    target: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    model_catalog: &ModelCatalogStore,
    quota: Option<&QuotaSnapshot>,
    in_flight: bool,
    notice: Option<&str>,
    now_epoch: i64,
    locale: Locale,
) -> (Value, Value) {
    let catalog = model_catalog.cached_agy();
    let (rt_desc, model_label, _, pool, fast_opt) =
        effective_lane_model_and_pool(target, ov, &catalog, locale);
    let desktop_lww = match &target.spec.runtime {
        DaemonRuntimeSpec::DesktopPull { desktop_model, .. } => Some(desktop_route_lww_state(
            target,
            ov,
            desktop_model.as_deref(),
        )),
        _ => None,
    };
    let override_active = match desktop_lww.as_ref() {
        Some((_, eff_source, _)) => *eff_source == "override",
        None => has_active_override(target, ov),
    };
    let title = match locale {
        Locale::En => format!("{} · Model Settings", human_bot_title(&target.bot)),
        Locale::ZhCn => format!("{} · 模型配置", human_bot_title(&target.bot)),
    };
    let mut model_val = if override_active {
        format!(
            "{rt_desc}\n`{model_label}` · {}",
            locale.pick("overridden", "已切换")
        )
    } else {
        format!(
            "{rt_desc}\n`{model_label}` · {}",
            locale.pick("default", "默认")
        )
    };
    if let Some(fast) = fast_opt {
        model_val.push_str(&format!(
            "\n⚡ Fast: {}",
            if fast {
                locale.pick("On", "开启")
            } else {
                locale.pick("Off", "关闭")
            }
        ));
    }
    let pool_val = match quota {
        Some(q) => {
            let mut txt = format_pool_detail_value_in(q, pool, now_epoch, locale);
            if let Some(hint) = alternate_healthy_pool_hint_in(q, pool, locale) {
                txt.push_str(&format!("\n⚠️ {hint}"));
            }
            txt
        }
        None => locale
            .pick("⚪ Fetching live quota…", "⚪ 正在获取实时额度…")
            .to_owned(),
    };
    let color = if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        pool_color(quota, pool)
    } else if in_flight {
        COLOR_AMBER
    } else {
        pool_color(quota, pool)
    };

    let is_desktop = matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. });
    let is_persistent_acp_orchestrator = if is_desktop {
        false
    } else {
        let eng = effective_engine_for_route(target, ov);
        let tr = eng.adapter().configured_transport(&target.spec.runtime);
        let cur_cli = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
        eng == ActiveEngine::Agy
            && tr == crate::daemon_config::TransportMode::Persistent
            && crate::neon::is_agy_orchestrator(cur_cli)
    };
    let mut desc_parts = Vec::new();
    if let Some(n) = notice.filter(|s| !s.trim().is_empty()) {
        desc_parts.push(n.to_owned());
    }
    if is_desktop {
        desc_parts.push(
            locale
                .pick(
                    "Last-writer-wins sync: switching here applies on the next Discord push, and switching in the Antigravity client takes effect automatically after you send a turn there.",
                    "双向按最新时间生效（LWW）：在此切换将于下次 Discord 推送生效；在 Antigravity 客户端切换并发出一条消息后，Discord 后续消息也会自动跟随。",
                )
                .to_owned(),
        );
    } else {
        if let Some(sess_line) = saved_sessions_summary(target, ov) {
            desc_parts.push(sess_line);
        }
        let notice_has_inflight_hint = notice.is_some_and(|n| {
            n.contains("正在执行中") || n.contains("currently running") || n.contains("/stop")
        });
        if in_flight && !notice_has_inflight_hint {
            desc_parts.push(
                locale
                    .pick(
                        "⏳ A turn is currently running; use `/stop` to apply immediately.",
                        "⏳ 当前正在执行中，如需立即生效可先敲 `/stop`。",
                    )
                    .to_owned(),
            );
        }
    }
    let mut embed = json!({
        "title": title,
        "color": color,
        "fields": [
            {"name": locale.pick("Engine / Model", "当前引擎 / 模型"), "value": model_val, "inline": true},
            {"name": locale.pick("Quota Pool", "所属额度池"), "value": pool_val, "inline": false}
        ],
        "footer": {"text": locale.pick(
            "Applies on next message · Saved sessions kept intact · Only visible to you",
            "切换后下一条消息生效 · 原引擎会话保留不删 · 仅自己可见"
        )}
    });
    if !desc_parts.is_empty() {
        embed["description"] = json!(desc_parts.join("\n"));
    }

    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        let cur_target = desktop_lww
            .as_ref()
            .and_then(|(m, _, _)| m.as_deref())
            .unwrap_or(MODEL);
        let (cur_base, cur_eff_opt) = super::model_catalog::split_model_effort_suffix(cur_target);
        let desktop_groups: Vec<ModelGroup> = catalog
            .groups
            .iter()
            .filter(|g| desktop_group_has_valid_model(g))
            .cloned()
            .map(|mut g| {
                g.efforts = desktop_group_valid_efforts(&g);
                g
            })
            .collect();
        let options = build_catalog_select_options(&desktop_groups, cur_base, quota, locale, None);
        let mut rows = vec![json!({
            "type": 1,
            "components": [{
                "type": 3,
                "custom_id": format!("bb:model_sel:{}", target.spec.lane_key),
                "placeholder": locale.pick("Select desktop model…", "选择桌面会话模型…"),
                "options": options
            }]
        })];
        let valid_efforts = if crate::neon::is_agy_orchestrator(cur_base) {
            Vec::new()
        } else {
            catalog
                .find_group(cur_base)
                .map(desktop_group_valid_efforts)
                .unwrap_or_default()
        };
        if valid_efforts.len() > 1 {
            let cur_eff = cur_eff_opt.unwrap_or("high");
            let eff_btns: Vec<Value> = valid_efforts
                .iter()
                .map(|eff| {
                    let label = match eff.as_str() {
                        "low" => "Low",
                        "medium" => "Medium",
                        "high" => "High",
                        "xhigh" => "XHigh",
                        other => other,
                    };
                    json!({
                        "type": 2,
                        "style": if cur_eff == eff { 1 } else { 2 },
                        "label": label,
                        "custom_id": format!("bb:model_eff:{}:{eff}", target.spec.lane_key)
                    })
                })
                .collect();
            rows.push(json!({"type": 1, "components": eff_btns}));
        }
        return (embed, Value::Array(rows));
    }

    let active_engine = effective_engine_for_route(target, ov);
    let adapter = active_engine.adapter();
    let transport = adapter.configured_transport(&target.spec.runtime);
    let caps = active_engine.capabilities(transport);
    let row1 = build_engine_row_in(target, active_engine, override_active, locale);
    let placeholder = adapter.model_placeholder(locale);
    let (cur_eff, options, catalog_supported_efforts, fast_state) = match active_engine {
        ActiveEngine::Agy => {
            let cur_cli = ov.and_then(|o| o.model.as_deref()).unwrap_or(MODEL);
            let cur_planner = ov
                .and_then(|o| o.planner.as_deref())
                .or_else(|| default_planner_for_agy_model(cur_cli));
            let (cur_base, cur_eff) = if crate::neon::is_agy_orchestrator(cur_cli) {
                let eff = cur_planner
                    .and_then(|p| super::model_catalog::split_model_effort_suffix(p).1)
                    .unwrap_or("high");
                (cur_cli, eff)
            } else {
                let (b, e) = super::model_catalog::split_model_effort_suffix(cur_cli);
                (b, e.unwrap_or("high"))
            };
            let options = if transport == crate::daemon_config::TransportMode::Persistent {
                let acp_groups: Vec<ModelGroup> = catalog
                    .groups
                    .iter()
                    .cloned()
                    .map(|mut g| {
                        if g.is_orchestrator {
                            g.efforts.clear();
                        }
                        g
                    })
                    .collect();
                build_catalog_select_options(&acp_groups, cur_base, quota, locale, Some("High"))
            } else {
                build_catalog_select_options(&catalog.groups, cur_base, quota, locale, None)
            };
            let supported = catalog
                .find_group(cur_base)
                .map(|g| g.efforts.as_slice())
                .unwrap_or(&[]);
            (cur_eff.to_owned(), options, supported, None)
        }
        ActiveEngine::Codex => {
            let (def_m, def_e) = default_model_and_effort_for_engine(target, ActiveEngine::Codex);
            let cur_m = ov.and_then(|o| o.model.as_deref()).unwrap_or(&def_m);
            let cur_e = ov.and_then(|o| o.effort.as_deref()).unwrap_or(&def_e);
            let cur_f = ov
                .and_then(|o| o.fast)
                .unwrap_or(match &target.spec.runtime {
                    DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                    _ => false,
                });
            let restricted = is_restricted_shared_domain(&target.spec.trust_domain)
                || matches!(target.spec.surface, RouteSurfaceSpec::SharedLocked { .. });
            let codex_models = model_catalog.cached_codex();
            let options = build_catalog_select_options(&codex_models, cur_m, quota, locale, None);
            (
                cur_e.to_owned(),
                options,
                &[][..],
                Some((cur_f, restricted)),
            )
        }
        ActiveEngine::Grok => {
            let cur_m = ov
                .and_then(|o| o.model.as_deref())
                .unwrap_or(adapter.default_model());
            let cur_e = ov
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(adapter.default_effort());
            let grok_models = model_catalog.cached_grok();
            let options = build_catalog_select_options(&grok_models, cur_m, quota, locale, None);
            (cur_e.to_owned(), options, &[][..], None)
        }
    };
    let mut effort_only_btns = Vec::new();
    if !is_persistent_acp_orchestrator {
        for &eff in caps.effort_levels {
            if !catalog_supported_efforts.is_empty()
                && !catalog_supported_efforts.iter().any(|e| e == eff)
            {
                continue;
            }
            let label = match eff {
                "low" => "Low",
                "medium" => "Medium",
                "high" => "High",
                "xhigh" => "XHigh",
                other => other,
            };
            effort_only_btns.push(json!({
                "type": 2,
                "style": if cur_eff == eff { 1 } else { 2 },
                "label": label,
                "custom_id": format!("bb:model_eff:{}:{eff}", target.spec.lane_key)
            }));
        }
    }
    let mut eff_btns = Vec::new();
    if effort_only_btns.len() > 1 {
        eff_btns.extend(effort_only_btns);
    }
    if caps.supports_fast()
        && let Some((cur_f, restricted)) = fast_state
    {
        eff_btns.push(json!({
            "type": 2,
            "style": if cur_f { 1 } else { 2 },
            "label": "⚡ Fast",
            "custom_id": format!("bb:model_fast:{}", target.spec.lane_key),
            "disabled": restricted
        }));
    }
    let row2 = json!({
        "type": 1,
        "components": [{
            "type": 3,
            "custom_id": format!("bb:model_sel:{}", target.spec.lane_key),
            "placeholder": placeholder,
            "options": options
        }]
    });
    let mut rows = vec![row1, row2];
    if !eff_btns.is_empty() {
        rows.push(json!({"type": 1, "components": eff_btns}));
    }
    (embed, Value::Array(rows))
}

fn record_intentional_switch_for_lanes(
    daemon: &ValidatedDaemon,
    lane_keys: &[String],
    expected_label: Option<&str>,
) {
    for lane_key in lane_keys {
        let scope_key = if daemon.routes.iter().any(|r| r.spec.lane_key == *lane_key) {
            format!("route:{lane_key}")
        } else {
            format!("clone:{lane_key}")
        };
        super::model_badge::record_intentional_switch(&scope_key, expected_label);
    }
}

pub fn apply_engine_switch(
    daemon: &ValidatedDaemon,
    target: &CompiledRoute,
    overrides: &RuntimeOverridesStore,
    in_flight: bool,
    new_engine: ActiveEngine,
) -> String {
    if matches!(target.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
        return format!(
            "桌面车道 `{}` 不支持跨引擎热切，请在 Antigravity 客户端 UI 操作。",
            target.spec.lane_key
        );
    }
    let siblings = sibling_lane_keys(daemon, target);
    let current = overrides.get(&target.spec.lane_key);
    let prev_engine = effective_engine_for_route(target, current.as_ref());
    if prev_engine == new_engine {
        return format!(
            "当前已处于 {} {} 引擎。",
            new_engine.icon(),
            new_engine.display_name()
        );
    }
    let (def_model, def_effort) = default_model_and_effort_for_engine(target, new_engine);
    let (model, planner, effort) = match new_engine {
        ActiveEngine::Agy => (
            Some(def_model.clone()),
            default_planner_for_agy_model(&def_model).map(str::to_owned),
            None,
        ),
        ActiveEngine::Codex | ActiveEngine::Grok => {
            (Some(def_model.clone()), None, Some(def_effort.clone()))
        }
    };
    let next = LaneRuntimeOverride {
        engine: Some(new_engine),
        model,
        planner,
        effort,
        fast: None,
        engine_sessions: current
            .as_ref()
            .map(|c| c.engine_sessions.clone())
            .unwrap_or_default(),
        fresh_engines: current
            .as_ref()
            .map(|c| c.fresh_engines.clone())
            .unwrap_or_default(),
        last_active_engine: current.and_then(|c| c.last_active_engine),
        updated_epoch: now_epoch_secs(),
        ..LaneRuntimeOverride::default()
    };
    if overrides.set_for_lanes(&siblings, next).is_err() {
        return "写入 `runtime-overrides.json` 失败。".to_owned();
    }
    let planner_for_badge = (new_engine == ActiveEngine::Agy)
        .then(|| default_planner_for_agy_model(&def_model))
        .flatten();
    let expected = super::model_badge::format_headless_badge_model(
        new_engine,
        &def_model,
        planner_for_badge,
        match new_engine {
            ActiveEngine::Agy => None,
            ActiveEngine::Codex | ActiveEngine::Grok => Some(def_effort.as_str()),
        },
    );
    record_intentional_switch_for_lanes(daemon, &siblings, expected.as_deref());
    let busy_note = if in_flight {
        "\n- ⏳ 当前车道正在执行中，如需立即生效可先敲 `/stop`。"
    } else {
        ""
    };
    format!(
        "✅ 已切换引擎：{} {} → {} {}（默认 `{def_model} · {def_effort}`；原引擎会话已完整保留，切回可无缝续聊）{busy_note}\n-# 同步 {} 条共享会话车道 · 已写入 `runtime-overrides.json`（0600）",
        prev_engine.icon(),
        prev_engine.display_name(),
        new_engine.icon(),
        new_engine.display_name(),
        siblings.len()
    )
}

#[allow(clippy::too_many_arguments)]
pub fn apply_model_command(
    daemon: &ValidatedDaemon,
    target: &CompiledRoute,
    overrides: &RuntimeOverridesStore,
    catalog: &AgyModelCatalog,
    in_flight: bool,
    model_arg: Option<&str>,
    effort_arg: Option<&str>,
    fast_arg: Option<bool>,
) -> String {
    let siblings = sibling_lane_keys(daemon, target);
    let current = overrides.get(&target.spec.lane_key);
    let no_args = model_arg.is_none() && effort_arg.is_none() && fast_arg.is_none();
    let busy_note = if in_flight {
        "\n- ⏳ 当前车道正在执行中，如需立即生效可先敲 `/stop` 中断当前回合。"
    } else {
        ""
    };

    if no_args {
        return match &target.spec.runtime {
            DaemonRuntimeSpec::Agy { .. } => {
                let model = current
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .unwrap_or(MODEL);
                let planner = current
                    .as_ref()
                    .and_then(|o| o.planner.as_deref())
                    .or_else(|| default_planner_for_agy_model(model));
                let label = catalog.format_effective_label(
                    model,
                    planner,
                    current.as_ref().and_then(|o| o.effort.as_deref()),
                );
                let names: Vec<&str> = catalog
                    .groups
                    .iter()
                    .map(|g| g.display_name.as_str())
                    .collect();
                format!(
                    "**当前 AGY 车道配置** (`{}`)\n- 模型：`{label}` | fast：`N/A`\n- 可选：{}\n-# 恢复默认敲 `/model reset`",
                    target.spec.lane_key,
                    names.join("、")
                )
            }
            DaemonRuntimeSpec::Codex {
                model,
                effort,
                fast,
                ..
            } => {
                let m = current
                    .as_ref()
                    .and_then(|o| o.model.as_deref())
                    .unwrap_or(model);
                let e = current
                    .as_ref()
                    .and_then(|o| o.effort.as_deref())
                    .unwrap_or(effort);
                let f = current.as_ref().and_then(|o| o.fast).unwrap_or(*fast);
                format!(
                    "**当前 Codex 车道配置** (`{}`)\n- 模型：`{m} · {e}` | fast：`{f}`",
                    target.spec.lane_key
                )
            }
            DaemonRuntimeSpec::DesktopPull { desktop_model, .. } => {
                let (eff_model, eff_source, observed) =
                    desktop_route_lww_state(target, current.as_ref(), desktop_model.as_deref());
                let target_label = eff_model
                    .as_deref()
                    .map(|m| format_desktop_model_label(catalog, m, None))
                    .unwrap_or_else(|| "未配置".to_owned());
                let latest = observed
                    .as_ref()
                    .map(|obs| {
                        format_desktop_model_label(
                            catalog,
                            &obs.info.model,
                            obs.info.effort.as_deref(),
                        )
                    })
                    .unwrap_or_else(|| "未知".to_owned());
                let eff_hint = if eff_source == "transcript" {
                    "当前跟随客户端实跑"
                } else {
                    "下次推送生效"
                };
                format!(
                    "**当前桌面车道模型配置** (`{}`)\n- 当前生效目标：`{target_label}`（{eff_hint}）\n- 上轮 transcript 实跑：`{latest}`\n-# 恢复默认敲 `/model reset`",
                    target.spec.lane_key
                )
            }
        };
    }

    if let DaemonRuntimeSpec::DesktopPull { desktop_model, .. } = &target.spec.runtime {
        if model_arg.is_some_and(|m| m.trim().eq_ignore_ascii_case("reset")) {
            let (_, before_label, _, _, _) = effective_lane_model_and_pool(
                target,
                current.as_ref(),
                catalog,
                daemon.default_locale,
            );
            let (_, baseline_label, _, _, _) =
                effective_lane_model_and_pool(target, None, catalog, daemon.default_locale);
            return match overrides.reset_for_lanes(&siblings) {
                Ok(true) => {
                    let expected = desktop_model
                        .as_deref()
                        .and_then(|m| super::model_badge::format_agy_badge_model(m, None));
                    record_intentional_switch_for_lanes(daemon, &siblings, expected.as_deref());
                    format!(
                        "✅ 已恢复桌面目标模型：{before_label} → {baseline_label}（下次推送生效）{busy_note}"
                    )
                }
                Ok(false) => format!(
                    "当前桌面车道 `{}` 已处于默认基线 `{baseline_label}`。",
                    target.spec.lane_key
                ),
                Err(_) => "写入覆盖状态失败，请检查 state_dir 权限。".to_owned(),
            };
        }
        let (cur_eff, _, _) =
            desktop_route_lww_state(target, current.as_ref(), desktop_model.as_deref());
        let cur_target = cur_eff.as_deref();
        let (resolved_id, display_label) =
            match resolve_desktop_model_selection(catalog, model_arg, effort_arg, cur_target) {
                Ok(v) => v,
                Err(msg) => return msg,
            };
        let before_label = cur_target
            .map(|m| format_desktop_model_label(catalog, m, None))
            .unwrap_or_else(|| "未配置".to_owned());
        let mut next = current.unwrap_or_default();
        next.model = Some(resolved_id.clone());
        next.planner = None;
        next.effort = None;
        next.fast = None;
        next.updated_epoch = now_epoch_secs();
        if overrides.set_for_lanes(&siblings, next).is_err() {
            return "写入 `runtime-overrides.json` 失败。".to_owned();
        }
        let expected = super::model_badge::format_agy_badge_model(&resolved_id, None);
        record_intentional_switch_for_lanes(daemon, &siblings, expected.as_deref());
        return format!(
            "✅ 已切换桌面目标模型：{before_label} → {display_label}（下次 Discord 推送生效；恢复默认敲 /model reset）{busy_note}"
        );
    }

    let active_engine = effective_engine_for_route(target, current.as_ref());
    if model_arg.is_some_and(|m| m.trim().eq_ignore_ascii_case("reset")) {
        let (_, before_label, _, _, _) =
            effective_lane_model_and_pool(target, current.as_ref(), catalog, daemon.default_locale);
        let (_, baseline_label, _, _, _) =
            effective_lane_model_and_pool(target, None, catalog, daemon.default_locale);
        return match overrides.reset_for_lanes(&siblings) {
            Ok(true) => {
                record_intentional_switch_for_lanes(daemon, &siblings, None);
                format!(
                    "✅ 已切换：{before_label} → {baseline_label}（已恢复默认，下一条消息生效）{busy_note}"
                )
            }
            Ok(false) => format!(
                "当前 `{}` 已处于默认基线 `{baseline_label}`。",
                target.spec.lane_key
            ),
            Err(_) => "写入覆盖状态失败，请检查 state_dir 权限。".to_owned(),
        };
    }

    if let Some(e) = effort_arg
        && !is_valid_effort(e)
    {
        return format!("不支持的 effort `{e}`（可选：none/low/medium/high/xhigh/max）。");
    }

    match active_engine {
        ActiveEngine::Agy => {
            let cur_m = current
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.model.as_deref());
            let cur_p = current
                .as_ref()
                .filter(|o| o.engine.is_none_or(|e| e == ActiveEngine::Agy))
                .and_then(|o| o.planner.as_deref());
            let before_label = catalog.format_effective_label(
                cur_m.unwrap_or(MODEL),
                cur_p.or_else(|| default_planner_for_agy_model(cur_m.unwrap_or(MODEL))),
                current.as_ref().and_then(|o| o.effort.as_deref()),
            );
            let fast_note = if fast_arg.is_some() {
                "\n- ⚠️ AGY 无独立 `fast` 布尔开关，已忽略 `fast` 参数（可改用 `effort` 或低延迟模型）。"
            } else {
                ""
            };
            if model_arg.is_none() && effort_arg.is_none() {
                return format!("未产生有效变更{fast_note}");
            }
            let resolved = match catalog.resolve_selection_in(
                model_arg,
                effort_arg,
                cur_m,
                cur_p,
                daemon.default_locale,
            ) {
                Ok(r) => r,
                Err(msg) => return msg,
            };
            let agy_transport = ActiveEngine::Agy
                .adapter()
                .configured_transport(&target.spec.runtime);
            if agy_transport == crate::daemon_config::TransportMode::Persistent
                && crate::neon::is_agy_orchestrator(&resolved.cli_model)
                && resolved.planner.as_deref() != default_planner_for_agy_model(&resolved.cli_model)
            {
                return daemon
                    .default_locale
                    .pick(
                        "Persistent AGY ACP orchestrators only support their default planner effort; switch to one-shot mode or pick a direct model (e.g. `gemini-4-neon`) to choose another effort.",
                        "持久 AGY ACP 编排器仅支持默认 planner 档位；如需自选其他思考强度，请切至 one-shot 模式或改选直连模型（如 `gemini-4-neon`）。",
                    )
                    .to_owned();
            }
            let preserved_engine = current.as_ref().and_then(|o| o.engine);
            let preserved_sessions = current
                .as_ref()
                .map(|o| o.engine_sessions.clone())
                .unwrap_or_default();
            let preserved_last = current.as_ref().and_then(|o| o.last_active_engine);
            let resolved_planner = resolved.planner.clone();
            // Store `effort: None` so suffixed normal models and orchestrators never emit `--effort`.
            let next = LaneRuntimeOverride {
                engine: preserved_engine,
                model: Some(resolved.cli_model.clone()),
                planner: resolved.planner,
                effort: None,
                fast: None,
                engine_sessions: preserved_sessions,
                fresh_engines: current
                    .as_ref()
                    .map(|o| o.fresh_engines.clone())
                    .unwrap_or_default(),
                last_active_engine: preserved_last,
                updated_epoch: now_epoch_secs(),
                ..LaneRuntimeOverride::default()
            };
            if overrides.set_for_lanes(&siblings, next).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            let expected = super::model_badge::format_headless_agy_badge_model(
                &resolved.cli_model,
                resolved_planner.as_deref(),
                None,
            );
            record_intentional_switch_for_lanes(daemon, &siblings, expected.as_deref());
            format!(
                "✅ 已切换：{before_label} → {}（下一条消息生效；恢复默认敲 /model reset）{busy_note}{fast_note}\n-# 同步 {} 条共享会话车道 · 已写入 `runtime-overrides.json`（0600），未改 `daemon.json`",
                resolved.display_label,
                siblings.len()
            )
        }
        ActiveEngine::Codex => {
            let (def_m, def_e) = default_model_and_effort_for_engine(target, ActiveEngine::Codex);
            let def_f = match &target.spec.runtime {
                DaemonRuntimeSpec::Codex { fast, .. } => *fast,
                _ => false,
            };
            let restricted = is_restricted_shared_domain(&target.spec.trust_domain)
                || matches!(target.spec.surface, RouteSurfaceSpec::SharedLocked { .. });
            if restricted && fast_arg == Some(true) {
                return "受限/共享车道永久禁止开启 `fast: true`。".to_owned();
            }
            let before_m = current
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .unwrap_or(&def_m);
            let before_e = current
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(&def_e);
            let before_label = format!("{before_m} · {before_e}");
            let mut next = current.unwrap_or_default();
            if let Some(raw) = model_arg {
                let trimmed = raw.trim();
                if ActiveEngine::Codex
                    .adapter()
                    .validate_model_name(trimmed)
                    .is_err()
                {
                    return "非法模型名称。".to_owned();
                }
                next.model = Some(trimmed.to_owned());
            }
            if let Some(e) = effort_arg {
                next.effort = Some(e.to_owned());
            }
            if let Some(f) = fast_arg {
                next.fast = Some(f);
            }
            next.updated_epoch = now_epoch_secs();
            if overrides.set_for_lanes(&siblings, next.clone()).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            let m = next.model.as_deref().unwrap_or(&def_m);
            let e = next.effort.as_deref().unwrap_or(&def_e);
            let f = next.fast.unwrap_or(def_f);
            let expected = super::model_badge::format_badge_model(ActiveEngine::Codex, m, Some(e));
            record_intentional_switch_for_lanes(daemon, &siblings, expected.as_deref());
            format!(
                "✅ 已切换：{before_label} → {m} · {e}（fast={f}，下一条消息生效；恢复默认敲 /model reset）{busy_note}"
            )
        }
        ActiveEngine::Grok => {
            let adapter = ActiveEngine::Grok.adapter();
            let before_m = current
                .as_ref()
                .and_then(|o| o.model.as_deref())
                .unwrap_or(adapter.default_model());
            let before_e = current
                .as_ref()
                .and_then(|o| o.effort.as_deref())
                .unwrap_or(adapter.default_effort());
            let before_label = format!("{before_m} · {before_e}");
            let mut next = current.unwrap_or_default();
            next.engine = Some(ActiveEngine::Grok);
            next.planner = None;
            next.fast = None;
            if let Some(raw) = model_arg {
                let trimmed = raw.trim();
                if adapter.validate_model_name(trimmed).is_err() {
                    return format!("Grok 仅允许 `grok-*` 模型（已拦截 `{trimmed}` 防额外扣费）。");
                }
                next.model = Some(trimmed.to_owned());
            }
            if let Some(e) = effort_arg {
                next.effort = Some(e.to_owned());
            }
            next.updated_epoch = now_epoch_secs();
            if overrides.set_for_lanes(&siblings, next.clone()).is_err() {
                return "写入 `runtime-overrides.json` 失败。".to_owned();
            }
            let m = next.model.as_deref().unwrap_or(adapter.default_model());
            let e = next.effort.as_deref().unwrap_or(adapter.default_effort());
            let expected = super::model_badge::format_badge_model(ActiveEngine::Grok, m, Some(e));
            record_intentional_switch_for_lanes(daemon, &siblings, expected.as_deref());
            format!(
                "✅ 已切换：{before_label} → {m} · {e}（下一条消息生效；恢复默认敲 /model reset）{busy_note}"
            )
        }
    }
}

pub fn validate_grok_model_switch(model: &str) -> Result<()> {
    ActiveEngine::Grok.adapter().validate_model_name(model)
}

#[allow(clippy::too_many_arguments)]
fn spawn_model_panel_refresh(
    ctx: &SlashContext<'_>,
    thread_name: &str,
    application_id: &str,
    token: &str,
    target: &CompiledRoute,
    in_flight: bool,
    notice: Option<&str>,
    locale: Locale,
) {
    let api = Arc::clone(ctx.api);
    let quota_store = Arc::clone(ctx.quota_store);
    let overrides = Arc::clone(ctx.overrides);
    let clones = ctx.clones.cloned();
    let catalog = Arc::clone(ctx.model_catalog);
    let target_owned = target.clone();
    let notice_owned = notice.map(str::to_owned);
    let app_id = application_id.to_owned();
    let tok = token.to_owned();
    let _ = thread::Builder::new()
        .name(thread_name.to_owned())
        .spawn(move || {
            let fresh = quota_store.get_or_refresh();
            let latest_ov = super::overrides::effective_override_for_target(
                &overrides,
                clones.as_ref(),
                &target_owned.spec.lane_key,
            );
            let fresh_v2 = build_model_v2_panel_in(
                &target_owned,
                latest_ov.as_ref(),
                &catalog,
                Some(&fresh),
                in_flight,
                notice_owned.as_deref(),
                now_epoch_secs(),
                locale,
            );
            let _ = api.patch_interaction_original_v2(&app_id, &tok, &fresh_v2);
        });
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn respond_model_panel_with_swr_in(
    ctx: &SlashContext<'_>,
    interaction_id: &str,
    application_id: &str,
    token: &str,
    target: &CompiledRoute,
    in_flight: bool,
    notice: Option<&str>,
    is_component_update: bool,
    locale: Locale,
) {
    let cached = ctx.quota_store.cached_latest();
    let updated_ov = super::overrides::effective_override_for_target(
        ctx.overrides,
        ctx.clones,
        &target.spec.lane_key,
    );
    match cached {
        Some((snap, true)) => {
            let v2 = build_model_v2_panel_in(
                target,
                updated_ov.as_ref(),
                ctx.model_catalog,
                Some(&snap),
                in_flight,
                notice,
                now_epoch_secs(),
                locale,
            );
            if is_component_update {
                let _ = ctx.api.respond_interaction_update_v2(
                    interaction_id,
                    token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                );
            } else {
                let _ = ctx
                    .api
                    .respond_interaction_ephemeral_v2(interaction_id, token, &v2);
            }
        }
        Some((stale, false)) => {
            let v2 = build_model_v2_panel_in(
                target,
                updated_ov.as_ref(),
                ctx.model_catalog,
                Some(&stale),
                in_flight,
                notice,
                now_epoch_secs(),
                locale,
            );
            let sent = if is_component_update {
                ctx.api.respond_interaction_update_v2(
                    interaction_id,
                    token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                )
            } else {
                ctx.api
                    .respond_interaction_ephemeral_v2(interaction_id, token, &v2)
            };
            if !sent {
                return;
            }
            spawn_model_panel_refresh(
                ctx,
                "model-quota-swr",
                application_id,
                token,
                target,
                in_flight,
                notice,
                locale,
            );
        }
        None => {
            let v2 = build_model_v2_panel_in(
                target,
                updated_ov.as_ref(),
                ctx.model_catalog,
                None,
                in_flight,
                notice,
                now_epoch_secs(),
                locale,
            );
            let sent = if is_component_update {
                ctx.api.respond_interaction_update_v2(
                    interaction_id,
                    token,
                    crate::components_v2::FLAG_EPHEMERAL,
                    &v2,
                )
            } else {
                ctx.api
                    .respond_interaction_ephemeral_v2(interaction_id, token, &v2)
            };
            if !sent {
                return;
            }
            spawn_model_panel_refresh(
                ctx,
                "model-quota-cold",
                application_id,
                token,
                target,
                in_flight,
                notice,
                locale,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::{
        overrides::OVERRIDES_FILE,
        quota::{QuotaBucket, format_quota_card},
        slash::{find_route_by_lane_key, tests::sample_daemon},
    };
    use std::{fs, time::Duration};

    #[test]
    fn runtime_overrides_persist_0600_and_model_switch_rules_enforce_guardrails() {
        let dir = std::env::temp_dir().join(format!("batonbird-slash-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = sample_daemon(&dir);
        let store = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let catalog = crate::daemon::model_catalog::fallback_agy_catalog();

        let solo = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "batonbird-solo")
            .unwrap();
        let msg = apply_model_command(
            &daemon,
            solo,
            &store,
            &catalog,
            true,
            Some("claude-opus-5-5"),
            Some("medium"),
            Some(true),
        );
        assert!(msg.contains("已切换：Orchestrator (Neon) · high → Claude Opus 5.5 · medium（下一条消息生效；恢复默认敲 /model reset）"));
        assert!(msg.contains("`/stop`"));
        assert!(msg.contains("已忽略 `fast`"));
        assert!(msg.contains("同步 2 条共享会话车道"));

        let ov_path = daemon.config.state_dir.join(OVERRIDES_FILE);
        assert!(ov_path.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&ov_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let reloaded = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let solo_ov = reloaded.get("batonbird-solo").unwrap();
        assert_eq!(solo_ov.model.as_deref(), Some("claude-opus-5-5-medium"));
        assert_eq!(solo_ov.planner, None);
        assert_eq!(solo_ov.effort, None);
        assert!(solo_ov.fast.is_none());
        assert_eq!(
            reloaded.get("batonbird-collab").unwrap().model.as_deref(),
            Some("claude-opus-5-5-medium")
        );

        // Orchestrator effort switches planner strength without setting `effort`.
        let orch_msg = apply_model_command(
            &daemon,
            solo,
            &reloaded,
            &catalog,
            false,
            Some("gemini-pro-orchestrator-neon"),
            Some("xhigh"),
            None,
        );
        assert!(
            orch_msg.contains("已切换：Claude Opus 5.5 · medium → Orchestrator (Neon) · xhigh")
        );
        let orch_ov = reloaded.get("batonbird-solo").unwrap();
        assert_eq!(
            orch_ov.model.as_deref(),
            Some("gemini-pro-orchestrator-neon")
        );
        assert_eq!(orch_ov.planner.as_deref(), Some("gemini-4-neon-xhigh"));
        assert_eq!(orch_ov.effort, None);

        // Reset restores both sibling lanes with before -> after diff.
        let reset_msg = apply_model_command(
            &daemon,
            solo,
            &reloaded,
            &catalog,
            false,
            Some("reset"),
            None,
            None,
        );
        assert!(
            reset_msg.contains("已切换：Orchestrator (Neon) · xhigh → Orchestrator (Neon) · high")
        );
        assert!(reloaded.get("batonbird-solo").is_none());
        assert!(reloaded.get("batonbird-collab").is_none());

        // DesktopPull allows valid desktop AGY models (persisted to overrides) and rejects non-desktop/cross-engine.
        let desktop = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "lead-main-solo")
            .unwrap();
        let desk_msg = apply_model_command(
            &daemon,
            desktop,
            &reloaded,
            &catalog,
            false,
            Some("neon"),
            None,
            None,
        );
        assert!(desk_msg.contains("已切换桌面目标模型"));
        assert_eq!(
            reloaded
                .get("lead-main-solo")
                .and_then(|o| o.model)
                .as_deref(),
            Some("gemini-pro-orchestrator-neon")
        );
        let desk_bad = apply_model_command(
            &daemon,
            desktop,
            &reloaded,
            &catalog,
            false,
            Some("gemini-4-hydrogen-tiered-xhigh"),
            None,
            None,
        );
        assert!(desk_bad.contains("不支持"));
        let desk_eng = apply_engine_switch(&daemon, desktop, &reloaded, false, ActiveEngine::Codex);
        assert!(desk_eng.contains("不支持跨引擎热切"));
        let desk_reset = apply_model_command(
            &daemon,
            desktop,
            &reloaded,
            &catalog,
            false,
            Some("reset"),
            None,
            None,
        );
        assert!(desk_reset.contains("已恢复桌面目标模型"));

        // SharedLocked Codex rejects fast=true.
        let codex = daemon
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "family-codex")
            .unwrap();
        let fast_err = apply_model_command(
            &daemon,
            codex,
            &reloaded,
            &catalog,
            false,
            None,
            None,
            Some(true),
        );
        assert!(fast_err.contains("禁止开启 `fast: true`"));

        // Grok allowlist strictly enforces grok-* prefix.
        assert!(validate_grok_model_switch("grok-4.7-build-fast").is_ok());
        assert!(validate_grok_model_switch("claude-opus-5-5").is_err());

        // Grouped autocomplete returns 8 base models + reset with pool badges & low-quota warning.
        let snap = QuotaSnapshot {
            fetched_epoch: now_epoch_secs(),
            agy_gemini_5h: Some(QuotaBucket {
                remaining_pct: 12,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_gemini_weekly: Some(QuotaBucket {
                remaining_pct: 79,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            agy_claude_5h: Some(QuotaBucket {
                remaining_pct: 100,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            agy_claude_weekly: Some(QuotaBucket {
                remaining_pct: 100,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(10080),
            }),
            ..QuotaSnapshot::default()
        };
        let choices = build_model_autocomplete_choices(solo, &catalog, "", Some(&snap));
        assert_eq!(choices.len(), 9);
        assert!(choices.iter().any(|c| {
            c["name"]
                .as_str()
                .is_some_and(|n| n.contains("Orchestrator (Neon) [Gemini 12%/79%] ⚠️"))
        }));
        assert!(choices.iter().any(|c| {
            c["name"]
                .as_str()
                .is_some_and(|n| n.contains("Claude Opus 5.5 [Claude 100%/100%]"))
        }));
        assert!(
            choices
                .iter()
                .all(|c| c["name"].as_str().unwrap().chars().count() <= MAX_DISCORD_CHOICE_NAME)
        );
        let card = format_quota_card(&snap);
        assert!(card.contains("**12%** ⚠️"));
        assert!(card.contains("Claude 池余量充足"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cross_engine_switching_persists_separate_sessions_and_survives_reset() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-cross-eng-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = sample_daemon(&dir);
        let store = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let solo = find_route_by_lane_key(&daemon, "batonbird-solo").unwrap();
        let siblings = sibling_lane_keys(&daemon, solo);
        assert_eq!(siblings.len(), 2);

        // Save AGY session, switch to Codex, save Codex session, switch to Grok, save Grok session.
        store
            .record_engine_session(&siblings, ActiveEngine::Agy, Some("agy-sess-1"))
            .unwrap();
        let msg_codex = apply_engine_switch(&daemon, solo, &store, false, ActiveEngine::Codex);
        assert!(msg_codex.contains("AGY → ⚡ Codex"));
        store
            .record_engine_session(&siblings, ActiveEngine::Codex, Some("codex-sess-2"))
            .unwrap();

        let msg_grok = apply_engine_switch(&daemon, solo, &store, false, ActiveEngine::Grok);
        assert!(msg_grok.contains("Codex → 🚀 Grok"));
        store
            .record_engine_session(&siblings, ActiveEngine::Grok, Some("grok-sess-3"))
            .unwrap();

        let model_catalog = ModelCatalogStore::new(Duration::from_secs(1200), None);
        let grok_ov = store.get("batonbird-solo").unwrap();
        let (g_embed, g_comps) = build_model_panel(
            solo,
            Some(&grok_ov),
            &model_catalog,
            None,
            false,
            None,
            now_epoch_secs(),
        );
        assert!(
            g_embed["description"]
                .as_str()
                .unwrap()
                .contains("AGY ✅ · Codex ✅ · Grok ✅")
        );
        assert_eq!(g_comps.as_array().unwrap().len(), 3);
        assert!(
            g_comps[0]["components"]
                .as_array()
                .unwrap()
                .iter()
                .any(|b| b["label"] == "🚀 Grok" && b["style"] == 1)
        );
        let bad_grok = apply_model_command(
            &daemon,
            solo,
            &store,
            &model_catalog.cached_agy(),
            false,
            Some("claude-opus-5-5"),
            None,
            None,
        );
        assert!(bad_grok.contains("grok-*"));

        // Reset restores default AGY engine while keeping all 3 engine_sessions intact!
        let _ = apply_model_command(
            &daemon,
            solo,
            &store,
            &model_catalog.cached_agy(),
            false,
            Some("reset"),
            None,
            None,
        );
        let after_reset = store.get("batonbird-solo").unwrap();
        assert_eq!(after_reset.engine, None);
        assert_eq!(after_reset.model, None);
        assert_eq!(
            after_reset.engine_sessions.get("agy").map(String::as_str),
            Some("agy-sess-1")
        );
        assert_eq!(
            after_reset.engine_sessions.get("codex").map(String::as_str),
            Some("codex-sess-2")
        );
        assert_eq!(
            after_reset.engine_sessions.get("grok").map(String::as_str),
            Some("grok-sess-3")
        );
        assert_eq!(after_reset.last_active_engine, Some(ActiveEngine::Grok));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn truncate_choice_name_preserves_trailing_badges() {
        let zh_cur = truncate_choice_name_with_limit(
            "Super Long Model Display Name For Mobile Dropdown（当前）",
            28,
        );
        assert!(zh_cur.ends_with("（当前）"), "got: {zh_cur}");
        assert!(zh_cur.contains('…'));
        assert!(zh_cur.chars().count() <= 28);

        let en_cur = truncate_choice_name_with_limit(
            "Super Long Model Display Name For Mobile Dropdown (current)",
            30,
        );
        assert!(en_cur.ends_with(" (current)"), "got: {en_cur}");
        assert!(en_cur.contains('…'));
        assert!(en_cur.chars().count() <= 30);

        let quota_badge = truncate_choice_name_with_limit(
            "Super Long Orchestrator Model Name [Gemini 12%/79%] ⚠️",
            44,
        );
        assert!(
            quota_badge.ends_with(" [Gemini 12%/79%] ⚠️"),
            "got: {quota_badge}"
        );
        assert!(quota_badge.contains('…'));
        assert!(quota_badge.chars().count() <= 44);

        let effort_tail = truncate_choice_name_with_limit(
            "[Gemini 71%/79%] Extra Verbose Pool Details · low/medium/high",
            40,
        );
        assert!(
            effort_tail.ends_with(" · low/medium/high"),
            "got: {effort_tail}"
        );
        assert!(effort_tail.contains('…'));
        assert!(effort_tail.chars().count() <= 40);

        assert_eq!(
            truncate_choice_name_with_limit("Short（当前）", 40),
            "Short（当前）"
        );
    }

    #[test]
    fn short_id_preserves_slugs_and_truncates_uuids_and_multibyte_safely() {
        assert_eq!(short_id("d04dd54c-3dc9-40ef-8572-7b1ea21b1d84"), "d04dd54c");
        assert_eq!(short_id("pod-b4-03"), "pod-b4-03");
        assert_eq!(short_id("workbench-capacity"), "workbench-capacity");
        assert_eq!(short_id("a-very-long-opaque-actor-id-12345"), "a-very-l");
        assert_eq!(short_id("组织权限视图"), "组织权限视图");
        let long_cjk = "一二三四五六七八九十一二三四五六七八九十甲乙";
        assert_eq!(short_id(long_cjk), "一二三四五六七八");
    }

    #[test]
    fn desktop_models_match_normalizes_tiered_and_detects_real_drift() {
        assert!(desktop_models_match(
            "gemini-4-hydrogen-xhigh",
            "gemini-4-hydrogen-tiered-xhigh"
        ));
        assert!(desktop_models_match(
            "gemini-pro-orchestrator-neon",
            "gemini-pro-orchestrator-neon"
        ));
        assert!(!desktop_models_match(
            "gemini-pro-orchestrator-neon",
            "gemini-4-hydrogen-tiered-xhigh"
        ));
        assert!(!desktop_models_match(
            "gemini-pro-orchestrator-neon",
            "gemini-pro-orchestrator-carbon"
        ));
    }

    #[test]
    fn desktop_pull_dual_model_display_and_interactive_panel() {
        let dir = std::env::temp_dir().join(format!("bb-desk-panel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cid = "dddddddd-dddd-4ddd-8ddd-dddddddddddd";
        let tr = dir
            .join("brain")
            .join(cid)
            .join(".system_generated")
            .join("logs")
            .join("transcript.jsonl");
        std::fs::create_dir_all(tr.parent().unwrap()).unwrap();
        std::fs::write(
            &tr,
            "{\"type\":\"PLANNER_RESPONSE\",\"model\":\"gemini-4-hydrogen-tiered-xhigh\"}\n",
        )
        .unwrap();

        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key":"lead-main","display_name":"Lead","bot":2,"keychain_service":"s","keychain_account":"b"}
            ],
            "routes": [
                {
                    "lane_key": "lead-main-solo",
                    "channel": 200,
                    "bot_actor": "lead-main",
                    "trust_domain": "personal",
                    "mode": "active",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q"),
                        "conversation": cid,
                        "transcript_path": tr,
                        "desktop_model": "gemini-pro-orchestrator-neon"
                    }
                }
            ]
        });
        let cfg: crate::daemon_config::DaemonConfig = serde_json::from_value(doc).unwrap();
        let daemon = ValidatedDaemon::compile(cfg).unwrap();
        let route = &daemon.routes[0];
        let store = ModelCatalogStore::new(std::time::Duration::from_secs(60), None);
        let catalog = store.cached_agy();
        let (zh_rt, zh_label, _, _, _) =
            effective_lane_model_and_pool(route, None, &catalog, Locale::ZhCn);
        assert_eq!(zh_rt, "🖥️ 桌面端");
        let (en_rt, _, _, _, _) = effective_lane_model_and_pool(route, None, &catalog, Locale::En);
        assert_eq!(en_rt, "🖥️ Desktop App");
        assert!(
            zh_label.contains("Orchestrator (Neon) · high"),
            "got {zh_label}"
        );
        assert!(zh_label.contains("下次生效"), "got {zh_label}");
        assert!(zh_label.contains("Gemini Hydrogen"), "got {zh_label}");

        // Observed desktop orchestrator without explicit effort shows default `high`;
        // explicit observed effort (`xhigh`) and Carbon orchestrator are preserved.
        assert_eq!(
            format_desktop_model_label(&catalog, "gemini-pro-orchestrator-neon", None),
            "Orchestrator (Neon) · high"
        );
        assert_eq!(
            format_desktop_model_label(&catalog, "gemini-pro-orchestrator-neon", Some("xhigh")),
            "Orchestrator (Neon) · xhigh"
        );
        assert_eq!(
            format_desktop_model_label(&catalog, crate::neon::CARBON_ORCHESTRATOR, None),
            "Orchestrator (Carbon) · high"
        );
        std::fs::write(
            &tr,
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"hi\"}\n\
             {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-pro-orchestrator-neon\"}\n",
        )
        .unwrap();
        let (_, obs_orch_label, _, _, _) =
            effective_lane_model_and_pool(route, None, &catalog, Locale::ZhCn);
        assert_eq!(obs_orch_label, "Orchestrator (Neon) · high");

        let (orch_embed, comps) = build_model_panel_in(
            route,
            None,
            &store,
            None,
            false,
            None,
            now_epoch_secs(),
            Locale::En,
        );
        assert!(
            !orch_embed["description"]
                .as_str()
                .unwrap_or_default()
                .contains("Orchestrator Settings"),
            "desktop orchestrator panel should omit preemptive essay: {orch_embed}"
        );
        let arr = comps.as_array().unwrap();
        assert_eq!(
            arr.len(),
            1,
            "desktop orchestrator panel should render select row only"
        );
        assert!(comps.to_string().contains("bb:model_sel:lead-main-solo"));
        let orch_opt_desc = arr[0]["components"][0]["options"]
            .as_array()
            .unwrap()
            .iter()
            .find(|o| o["value"].as_str() == Some("gemini-pro-orchestrator-neon"))
            .and_then(|o| o["description"].as_str())
            .unwrap_or_default();
        assert!(
            orch_opt_desc.contains("App settings")
                && !orch_opt_desc.contains("low/medium/high/xhigh"),
            "unexpected desktop orchestrator description: {orch_opt_desc}"
        );
        let ov_store = RuntimeOverridesStore::open(&daemon.config.state_dir);
        let rej = apply_model_command(
            &daemon,
            route,
            &ov_store,
            &catalog,
            false,
            Some("neon"),
            Some("xhigh"),
            None,
        );
        assert!(
            rej.contains("Orchestrator") && rej.contains("Orchestrator Settings"),
            "expected explicit rejection for desktop orchestrator effort: {rej}"
        );

        // Bare USER_INPUT + PLANNER_RESPONSE without `<USER_SETTINGS_CHANGE>` must NOT
        // overwrite an explicit `/model` override.
        std::fs::write(
            &tr,
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"hi\"}\n\
             {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-helium-high\"}\n",
        )
        .unwrap();
        let older_ov = LaneRuntimeOverride {
            model: Some("gemini-4-carbon-high".to_owned()),
            updated_epoch: crate::daemon::quota::parse_iso8601_utc_epoch("2026-12-30T02:00:00Z")
                .unwrap(),
            ..Default::default()
        };
        let (_, keep_ov_label, _, _, _) =
            effective_lane_model_and_pool(route, Some(&older_ov), &catalog, Locale::ZhCn);
        assert!(
            keep_ov_label.contains("Gemini Carbon"),
            "bare PLANNER_RESPONSE must not override explicit /model: {keep_ov_label}"
        );

        // When a newer explicit `<USER_SETTINGS_CHANGE>` in the desktop transcript
        // supersedes an older `/model` override, the panel shows the observed model
        // cleanly with no stale "overridden" badge or dual-label mismatch.
        std::fs::write(
            &tr,
            "{\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-30T03:00:00Z\",\"content\":\"<USER_REQUEST>hi</USER_REQUEST><USER_SETTINGS_CHANGE>The user changed setting `Model Selection` from Gemini Carbon (High) to Gemini Neon (High).</USER_SETTINGS_CHANGE>\"}\n\
             {\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-30T03:00:05Z\",\"model\":\"gemini-4-neon-high\"}\n",
        )
        .unwrap();
        let (_, lww_label, _, _, _) =
            effective_lane_model_and_pool(route, Some(&older_ov), &catalog, Locale::ZhCn);
        assert!(lww_label.contains("Gemini Neon"), "got {lww_label}");
        assert!(!lww_label.contains("下次生效"), "got {lww_label}");
        let (lww_embed, direct_comps) = build_model_panel_in(
            route,
            Some(&older_ov),
            &store,
            None,
            false,
            None,
            now_epoch_secs(),
            Locale::ZhCn,
        );
        assert!(!lww_embed.to_string().contains("已切换"), "got {lww_embed}");
        let direct_arr = direct_comps.as_array().unwrap();
        assert_eq!(
            direct_arr.len(),
            2,
            "direct desktop model should render select + effort row: {direct_comps}"
        );
        let direct_s = direct_comps.to_string();
        for eff in ["low", "medium", "high", "xhigh"] {
            assert!(
                direct_s.contains(&format!("bb:model_eff:lead-main-solo:{eff}")),
                "missing effort button {eff} in {direct_s}"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_acp_orchestrator_panel_hides_single_effort_explains_limit_and_dedupes_inflight_notice()
     {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-acp-orch-panel-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let cfg = crate::daemon_config::DaemonConfig::from_json_bytes(
            &serde_json::to_vec(&json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": dir.join("state"),
                "bots": [{"actor_key": "bot-a", "bot": 10, "keychain_service": "s", "keychain_account": "a"}],
                "routes": [{
                    "lane_key": "acp-solo",
                    "channel": 101,
                    "bot_actor": "bot-a",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": crate::platform::paths::test_dummy_executable(),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                        "transport": "persistent"
                    }
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let daemon = ValidatedDaemon::compile(cfg).unwrap();
        let route = find_route_by_lane_key(&daemon, "acp-solo").unwrap();
        let store = ModelCatalogStore::new(Duration::from_secs(1200), None);

        // 1. Default Orchestrator (Neon) in ZhCn and En: 2 rows only, clean card, plain `High` dropdown label.
        for locale in [Locale::ZhCn, Locale::En] {
            let (embed, comps) = build_model_panel_in(
                route,
                None,
                &store,
                None,
                false,
                None,
                now_epoch_secs(),
                locale,
            );
            assert!(
                embed.get("description").is_none(),
                "expected clean card description for {locale:?}: {embed}"
            );
            let field_val = embed["fields"][0]["value"].as_str().unwrap_or_default();
            assert!(
                field_val.contains("💎 AGY CLI"),
                "expected AGY CLI badge for {locale:?}: {field_val}"
            );
            let rows = comps.as_array().unwrap();
            assert_eq!(rows.len(), 2, "expected 2 rows for {locale:?}: {comps}");
            assert!(!comps.to_string().contains("bb:model_eff:"));
            let opts = rows[1]["components"][0]["options"].as_array().unwrap();
            let orch_desc = opts
                .iter()
                .find(|o| o["value"].as_str() == Some("gemini-pro-orchestrator-neon"))
                .and_then(|o| o["description"].as_str())
                .unwrap_or_default();
            assert!(
                orch_desc.contains("High")
                    && !orch_desc.contains("ACP")
                    && !orch_desc.contains("low/medium/high/xhigh"),
                "unexpected orchestrator desc for {locale:?}: {orch_desc}"
            );
            let neon_desc = opts
                .iter()
                .find(|o| o["value"].as_str() == Some("gemini-4-neon"))
                .and_then(|o| o["description"].as_str())
                .unwrap_or_default();
            assert!(
                neon_desc.contains("low/medium/high/xhigh"),
                "direct model should keep efforts for {locale:?}: {neon_desc}"
            );
        }

        // 2. Direct model on persistent ACP exposes all 4 effort buttons without the ACP note.
        let direct_ov = LaneRuntimeOverride {
            model: Some("gemini-4-neon-high".to_owned()),
            ..Default::default()
        };
        let (direct_embed, direct_comps) = build_model_panel_in(
            route,
            Some(&direct_ov),
            &store,
            None,
            false,
            None,
            now_epoch_secs(),
            Locale::ZhCn,
        );
        let direct_desc = direct_embed["description"].as_str().unwrap_or_default();
        assert!(!direct_desc.contains("ACP 协议未对"), "{direct_desc}");
        assert_eq!(direct_comps.as_array().unwrap().len(), 3);
        let direct_s = direct_comps.to_string();
        for eff in ["low", "medium", "high", "xhigh"] {
            assert!(
                direct_s.contains(&format!("bb:model_eff:acp-solo:{eff}")),
                "missing {eff} in {direct_s}"
            );
        }

        // 3. In-flight notice deduplication.
        let (dedup_embed, _) = build_model_panel_in(
            route,
            None,
            &store,
            None,
            true,
            Some("✅ 已切换\n- ⏳ 当前车道正在执行中，如需立即生效可先敲 `/stop` 中断当前回合。"),
            now_epoch_secs(),
            Locale::ZhCn,
        );
        let dedup_desc = dedup_embed["description"].as_str().unwrap_or_default();
        assert_eq!(dedup_desc.matches('⏳').count(), 1, "{dedup_desc}");

        let (plain_busy_embed, _) = build_model_panel_in(
            route,
            None,
            &store,
            None,
            true,
            None,
            now_epoch_secs(),
            Locale::ZhCn,
        );
        let plain_busy_desc = plain_busy_embed["description"].as_str().unwrap_or_default();
        assert_eq!(
            plain_busy_desc.matches('⏳').count(),
            1,
            "{plain_busy_desc}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn engine_switch_confirm_card_previews_session_quota_and_buttons() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-eng-confirm-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = sample_daemon(&dir);
        let solo = find_route_by_lane_key(&daemon, "batonbird-solo").unwrap();
        let snap = QuotaSnapshot {
            fetched_epoch: now_epoch_secs(),
            codex_detected: true,
            codex_primary: Some(QuotaBucket {
                remaining_pct: 80,
                reset_time: None,
                reset_epoch: None,
                window_mins: Some(300),
            }),
            ..QuotaSnapshot::default()
        };

        let fresh_zh = build_engine_switch_confirm_v2_in(
            solo,
            None,
            Some(&snap),
            ActiveEngine::Agy,
            ActiveEngine::Codex,
            true,
            Locale::ZhCn,
        );
        let fresh_s = fresh_zh.to_string();
        assert!(crate::components_v2::count_v2_components(&fresh_zh) <= 40);
        assert!(fresh_s.chars().count() < 4000);
        assert!(fresh_s.contains("bb:model_eng_ok:batonbird-solo:codex"));
        assert!(fresh_s.contains("bb:model_eng_no:batonbird-solo"));
        assert!(fresh_s.contains("开启 Codex 新会话"));
        assert!(fresh_s.contains("80%"));
        assert!(fresh_s.contains("⏳"));

        let mut saved_ov = LaneRuntimeOverride::default();
        saved_ov
            .engine_sessions
            .insert("codex".to_owned(), "sess-codex-1".to_owned());
        let saved_en = build_engine_switch_confirm_v2_in(
            solo,
            Some(&saved_ov),
            None,
            ActiveEngine::Agy,
            ActiveEngine::Codex,
            false,
            Locale::En,
        );
        let saved_s = saved_en.to_string();
        assert!(saved_s.contains("resuming the saved Codex session"));
        assert!(saved_s.contains("Fetching live quota"));
        assert!(!saved_s.contains("⏳"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn catalog_select_preserves_missing_current_model_and_caps_at_25() {
        let models: Vec<ModelGroup> = (0..25)
            .map(|i| ModelGroup {
                base_id: format!("model-{i}"),
                display_name: format!("Model {i}"),
                efforts: vec!["high".to_owned()],
                default_effort: "high".to_owned(),
                is_orchestrator: false,
                planner_base: None,
                pool: QuotaPool::Gemini,
            })
            .collect();
        let en = build_catalog_select_options(&models, "custom-missing", None, Locale::En, None);
        assert_eq!(en.len(), 25);
        assert_eq!(en[0]["value"], "custom-missing");
        assert_eq!(en[0]["default"], true);
        assert_eq!(en[0]["description"], "Current model");
        assert_eq!(en[1]["default"], false);

        let zh = build_catalog_select_options(&models, "custom-missing", None, Locale::ZhCn, None);
        assert_eq!(zh[0]["value"], "custom-missing");
        assert_eq!(zh[0]["default"], true);
        assert_eq!(zh[0]["description"], "当前模型");
        assert_eq!(zh[1]["default"], false);
    }

    #[test]
    fn has_active_override_and_clone_record_fallback_match_baselines() {
        let dir = std::env::temp_dir().join(format!(
            "bb-ov-baseline-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let daemon = sample_daemon(&dir);
        let agy_route = find_route_by_lane_key(&daemon, "batonbird-solo").unwrap();
        let codex_route = find_route_by_lane_key(&daemon, "family-codex").unwrap();

        let agy_baseline = LaneRuntimeOverride {
            engine: Some(ActiveEngine::Agy),
            model: Some(MODEL.to_owned()),
            planner: default_planner_for_agy_model(MODEL).map(str::to_owned),
            ..LaneRuntimeOverride::default()
        };
        assert!(!has_active_override(agy_route, Some(&agy_baseline)));
        let agy_switched = LaneRuntimeOverride {
            engine: Some(ActiveEngine::Agy),
            model: Some("gemini-4-neon-high".to_owned()),
            ..LaneRuntimeOverride::default()
        };
        assert!(has_active_override(agy_route, Some(&agy_switched)));

        if let DaemonRuntimeSpec::Codex {
            model,
            effort,
            fast,
            ..
        } = &codex_route.spec.runtime
        {
            let codex_baseline = LaneRuntimeOverride {
                engine: Some(ActiveEngine::Codex),
                model: Some(model.clone()),
                effort: Some(effort.clone()),
                fast: Some(*fast),
                ..LaneRuntimeOverride::default()
            };
            assert!(!has_active_override(codex_route, Some(&codex_baseline)));
            let codex_switched = LaneRuntimeOverride {
                engine: Some(ActiveEngine::Codex),
                model: Some("other-codex".to_owned()),
                ..LaneRuntimeOverride::default()
            };
            assert!(has_active_override(codex_route, Some(&codex_switched)));
        } else {
            panic!("expected codex route");
        }

        // `effective_override_for_target` reads persisted headless `CloneRecord` when overrides is empty.
        let clones =
            Arc::new(crate::daemon::clone::CloneRegistry::open(&dir.join("state")).unwrap());
        let overrides = RuntimeOverridesStore::open(&dir.join("state"));
        clones
            .insert(crate::daemon::clone::CloneRecord {
                clone_id: "clone-baseline-1".to_owned(),
                owner_bot: "batonbird".to_owned(),
                parent_channel: 100,
                thread_id: 9001,
                name: "Baseline Clone".to_owned(),
                engine: ActiveEngine::Agy,
                model: Some(MODEL.to_owned()),
                planner: default_planner_for_agy_model(MODEL).map(str::to_owned),
                effort: None,
                fast: None,
                trust_domain: "personal".to_owned(),
                status: crate::daemon::clone::CloneStatus::Active,
                engine_sessions: std::collections::BTreeMap::new(),
                last_active_engine: None,
                cwd: dir.clone(),
                add_dirs: Vec::new(),
                system_prompt_file: None,
                sandbox: false,
                linked_clones: std::collections::BTreeSet::new(),
                linked_roots: std::collections::BTreeSet::new(),
                created_epoch: 100,
                archived_epoch: None,
                watermark: 9001,
                desktop_actor: None,
                desktop_conversation: None,
                desktop_transcript_path: None,
                pending_fork: false,
                transport: Some(crate::daemon_config::TransportMode::Persistent),
                mirror_desktop_turns: false,
                mirror_scope: crate::daemon_config::MirrorScope::default(),
                desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
                desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
                initial_brief: None,
                fencing_epoch: 0,
                teleport_id: None,
                pending_ir_hydration: false,
            })
            .unwrap();
        assert!(overrides.get("clone-baseline-1").is_none());
        let eff = super::super::overrides::effective_override_for_target(
            &overrides,
            Some(&clones),
            "clone-baseline-1",
        )
        .expect("should read CloneRecord");
        assert_eq!(eff.model.as_deref(), Some(MODEL));
        assert!(!has_active_override(agy_route, Some(&eff)));

        // Resetting a Codex clone back to AGY clears `rec.engine` even when `engine_sessions` are preserved.
        clones
            .sync_override_from_slash(
                "clone-baseline-1",
                Some(LaneRuntimeOverride {
                    engine: Some(ActiveEngine::Codex),
                    model: Some("gpt-5".to_owned()),
                    ..LaneRuntimeOverride::default()
                }),
            )
            .unwrap();
        assert_eq!(
            clones.get("clone-baseline-1").unwrap().engine,
            ActiveEngine::Codex
        );
        clones
            .sync_override_from_slash(
                "clone-baseline-1",
                Some(LaneRuntimeOverride {
                    engine_sessions: std::iter::once(("codex".to_owned(), "sid-1".to_owned()))
                        .collect(),
                    ..LaneRuntimeOverride::default()
                }),
            )
            .unwrap();
        assert_eq!(
            clones.get("clone-baseline-1").unwrap().engine,
            ActiveEngine::Agy
        );

        // Synthesized headless clone route places `rec.model` at index 0.
        let rec = clones.get("clone-baseline-1").unwrap();
        let synth = crate::daemon::clone::synthesize_compiled_route(&daemon, &rec).unwrap();
        if let DaemonRuntimeSpec::Agy { models, .. } = synth.spec.runtime {
            assert_eq!(models.first().map(String::as_str), Some(MODEL));
        } else {
            panic!("expected agy synthesized route");
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
