//! Compact Discord model footer/header badge (`model_badge`) and always-on Model Drift Guard.
//!
//! Strict formatting contract:
//! - Always displays **only `<Short Name> · <TitleCaseEffort>`** (e.g. `Gemini Neon · High`,
//!   `Codex 5.4 · Medium`, `Claude Opus · High`, headless `Orchestrator (Neon) · High`),
//!   or plain **`Orchestrator (Neon)`** / **`Orchestrator (Carbon)`** for Antigravity Desktop
//!   sessions where the planner effort is not independently selectable.
//! - NEVER includes context percentages, token counts, or raw internal worker IDs.
//! - Anti-sandwich rule:
//!   - Messages with a leading `-# ` source header (`-# 💻 Desktop reply`, `-# ⏰ ...`) merge the
//!     badge inline onto line 1 (`-# 💻 Desktop reply · Orchestrator (Neon)`) with no bottom line.
//!   - Messages with a trailing `-# <@uid...>` mention line merge inline onto that last line
//!     (`-# <@uid> · Orchestrator (Neon)`).
//!   - Plain messages append a single `-# <badge>` line on the last segment only.
use super::engines::ActiveEngine;
use crate::{daemon_config::ModelBadgeMode, i18n::Locale};
use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock},
};

const DISCORD_MAX_UTF16: usize = 2000;

/// Per-turn visual decoration attached to a Discord reply.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct BadgeDecoration {
    pub(crate) badge: Option<String>,
    pub(crate) drift_notice: Option<String>,
    pub(crate) footer_notice: Option<String>,
}

impl BadgeDecoration {
    pub(crate) fn is_empty(&self) -> bool {
        self.badge.is_none() && self.drift_notice.is_none() && self.footer_notice.is_none()
    }

    pub(crate) fn with_footer_notice(
        existing: Option<Self>,
        notice: Option<String>,
    ) -> Option<Self> {
        let notice = notice
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        match (existing, notice) {
            (Some(mut dec), Some(n)) => {
                dec.footer_notice = Some(n);
                Some(dec)
            }
            (None, Some(n)) => Some(Self {
                badge: None,
                drift_notice: None,
                footer_notice: Some(n),
            }),
            (other, None) => other,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct ScopeModelState {
    last_label: Option<String>,
    expected_label: Option<String>,
    intentional_pending: bool,
    last_alerted_drift: Option<(String, String)>,
}

fn tracker() -> &'static Mutex<BTreeMap<String, ScopeModelState>> {
    static TRACKER: OnceLock<Mutex<BTreeMap<String, ScopeModelState>>> = OnceLock::new();
    TRACKER.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn title_case_effort(effort: &str) -> String {
    match effort.trim().to_ascii_lowercase().as_str() {
        "minimal" => "Minimal".to_owned(),
        "low" => "Low".to_owned(),
        "medium" => "Medium".to_owned(),
        "high" => "High".to_owned(),
        "xhigh" => "XHigh".to_owned(),
        "max" => "Max".to_owned(),
        "none" => "None".to_owned(),
        other => {
            let mut chars = other.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        }
    }
}

fn split_model_effort(model: &str) -> (&str, Option<&str>) {
    for eff in crate::neon::VALID_EFFORTS {
        if let Some(base) = model
            .strip_suffix(eff)
            .and_then(|rest| rest.strip_suffix('-'))
            && !base.is_empty()
        {
            return (base, Some(*eff));
        }
    }
    (model, None)
}

/// Format an Antigravity desktop model ID into the compact badge label.
/// Always keeps desktop orchestrators pure (`Orchestrator (Neon)` / `Orchestrator (Carbon)`).
/// Never emits context percentages or raw worker IDs.
pub(crate) fn format_agy_badge_model(model: &str, effort: Option<&str>) -> Option<String> {
    let trimmed = model.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower == "neon"
        || lower == crate::neon::MODEL
        || crate::desktop_pull::is_orchestrator_worker_model(&lower)
    {
        return Some("Orchestrator (Neon)".to_owned());
    }
    if lower == "carbon" || lower == crate::neon::CARBON_ORCHESTRATOR {
        return Some("Orchestrator (Carbon)".to_owned());
    }
    let (base_raw, suffixed_eff) = split_model_effort(&lower);
    let clean_base = base_raw.strip_suffix("-tiered").unwrap_or(base_raw);
    let eff = suffixed_eff
        .or_else(|| effort.map(str::trim).filter(|s| !s.is_empty()))
        .map(title_case_effort)
        .filter(|s| !s.is_empty());
    let short_name = if clean_base.starts_with("gemini-4-neon")
        || clean_base.starts_with("gemini-neon")
    {
        "Gemini Neon".to_owned()
    } else if clean_base.starts_with("gemini-4-carbon") || clean_base.starts_with("gemini-carbon") {
        "Gemini Carbon".to_owned()
    } else if clean_base.starts_with("gemini-helium") || clean_base.starts_with("gemini-4-helium") {
        "Gemini Helium".to_owned()
    } else if clean_base.starts_with("gemini-4-hydrogen")
        || clean_base.starts_with("gemini-hydrogen")
    {
        "Gemini Hydrogen".to_owned()
    } else if clean_base.starts_with("claude-opus") {
        "Claude Opus".to_owned()
    } else if clean_base.starts_with("claude-sonnet") {
        "Claude Sonnet".to_owned()
    } else {
        clean_base.to_owned()
    };
    Some(match eff {
        Some(e) => format!("{short_name} · {e}"),
        None => short_name,
    })
}

/// Format a headless Antigravity model ID, appending the resolved planner effort
/// for orchestrators (`Orchestrator (Neon) · High`, `Orchestrator (Carbon) · Medium`).
pub(crate) fn format_headless_agy_badge_model(
    model: &str,
    planner: Option<&str>,
    effort: Option<&str>,
) -> Option<String> {
    let trimmed = model.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    let orch = if lower == "neon"
        || lower == crate::neon::MODEL
        || crate::desktop_pull::is_orchestrator_worker_model(&lower)
    {
        Some(("Orchestrator (Neon)", crate::neon::MODEL))
    } else if lower == "carbon" || lower == crate::neon::CARBON_ORCHESTRATOR {
        Some(("Orchestrator (Carbon)", crate::neon::CARBON_ORCHESTRATOR))
    } else {
        None
    };
    if let Some((orch_label, canon_id)) = orch {
        let eff_planner = planner
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| crate::neon::default_planner_for_agy_model(canon_id));
        let eff = eff_planner
            .and_then(|p| {
                let p_lower = p.to_ascii_lowercase();
                split_model_effort(&p_lower).1.map(str::to_owned)
            })
            .or_else(|| {
                effort
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            })
            .map(|e| title_case_effort(&e))
            .filter(|e| !e.is_empty());
        return Some(match eff {
            Some(e) => format!("{orch_label} · {e}"),
            None => orch_label.to_owned(),
        });
    }
    format_agy_badge_model(trimmed, effort)
}

/// Format any engine's model ID and optional effort into the compact badge label.
/// Never emits context percentages; desktop AGY orchestrators stay pure without effort suffix.
pub(crate) fn format_badge_model(
    engine: ActiveEngine,
    model: &str,
    effort: Option<&str>,
) -> Option<String> {
    let trimmed = model.trim();
    if trimmed.is_empty() {
        return None;
    }
    match engine {
        ActiveEngine::Agy => format_agy_badge_model(trimmed, effort),
        ActiveEngine::Codex => {
            let lower = trimmed.to_ascii_lowercase();
            let short = match lower.as_str() {
                "gpt-5.4" => "Codex 5.4",
                "gpt-5.3-codex" => "Codex 5.3",
                "gpt-5.2-codex" => "Codex 5.2",
                "gpt-5.1-codex-mini" => "Codex 5.1 Mini",
                "gpt-5.1-codex" => "Codex 5.1",
                "gpt-5-codex" => "Codex 5",
                _ => trimmed,
            };
            let eff = effort
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(title_case_effort);
            Some(match eff {
                Some(e) => format!("{short} · {e}"),
                None => short.to_owned(),
            })
        }
        ActiveEngine::Grok => {
            let lower = trimmed.to_ascii_lowercase();
            let short = match lower.as_str() {
                "grok-4" => "Grok 4",
                "grok-code-fast-1" => "Grok Code Fast",
                _ => trimmed,
            };
            let eff = effort
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(title_case_effort);
            Some(match eff {
                Some(e) => format!("{short} · {e}"),
                None => short.to_owned(),
            })
        }
    }
}

/// Format any engine's headless model ID, including the resolved planner effort for
/// headless AGY orchestrators (`Orchestrator (Neon) · High`).
pub(crate) fn format_headless_badge_model(
    engine: ActiveEngine,
    model: &str,
    planner: Option<&str>,
    effort: Option<&str>,
) -> Option<String> {
    match engine {
        ActiveEngine::Agy => format_headless_agy_badge_model(model, planner, effort),
        ActiveEngine::Codex | ActiveEngine::Grok => format_badge_model(engine, model, effort),
    }
}

/// Resolve the display label for a completed headless engine turn, ensuring internal
/// Orchestrator sub-steps (`gemini-4-neon-high`, `gemini-helium-high`, `gemini-flash-worker-*`)
/// never trigger false drift against an active Orchestrator request.
pub(crate) fn resolve_headless_executed_badge(
    engine: ActiveEngine,
    requested_model: &str,
    requested_planner: Option<&str>,
    requested_effort: Option<&str>,
    observed_model: Option<&str>,
) -> Option<String> {
    let obs = observed_model.map(str::trim).filter(|s| !s.is_empty());
    let req_trimmed = requested_model.trim();
    let req_canon = crate::neon::resolve_agy_model_alias(req_trimmed).unwrap_or(req_trimmed);
    if engine == ActiveEngine::Agy && crate::neon::is_agy_orchestrator(req_canon) {
        if let Some(m) = obs {
            if crate::neon::is_agy_orchestrator(m)
                || crate::desktop_pull::is_orchestrator_exec_submodel(m)
                || crate::desktop_pull::is_desktop_planner_candidate(m)
            {
                return format_headless_agy_badge_model(req_canon, requested_planner, None);
            }
            return format_agy_badge_model(m, None);
        }
        return format_headless_agy_badge_model(req_canon, requested_planner, None);
    }
    if let Some(m) = obs {
        let m_lower = m.to_ascii_lowercase();
        let (_, suffixed) = split_model_effort(&m_lower);
        let eff = if suffixed.is_some() {
            None
        } else {
            requested_effort
        };
        return format_badge_model(engine, m, eff);
    }
    format_headless_badge_model(engine, requested_model, requested_planner, requested_effort)
}

/// Record an intentional model switch (via `/model`, `clone switch`, or `session rotate --model`)
/// so the next turn suppresses false drift warnings when landing on the expected model.
pub(crate) fn record_intentional_switch(scope_key: &str, expected_label: Option<&str>) {
    if let Ok(mut map) = tracker().lock() {
        let st = map.entry(scope_key.to_owned()).or_default();
        st.expected_label = expected_label
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        st.intentional_pending = true;
        st.last_alerted_drift = None;
    }
}

fn format_drift_notice(from: &str, to: &str, locale: Locale) -> String {
    match locale {
        Locale::ZhCn => format!("> ⚠️ 模型已变化：{from} → {to}（可用 /model 切回）"),
        Locale::En => format!("> ⚠️ Model changed: {from} → {to} (use /model to switch back)"),
    }
}

/// Evaluate badge visibility and always-on Model Drift Guard for a single outbound reply.
pub(crate) fn evaluate_turn(
    scope_key: &str,
    mode: ModelBadgeMode,
    observed_label: &str,
    baseline_label: Option<&str>,
    locale: Locale,
) -> BadgeDecoration {
    let obs = observed_label.trim();
    if obs.is_empty() {
        return BadgeDecoration::default();
    }
    let baseline = baseline_label.map(str::trim).filter(|s| !s.is_empty());
    let (changed, first_turn, drift_notice) = if let Ok(mut map) = tracker().lock() {
        let st = map.entry(scope_key.to_owned()).or_default();
        let prev = st.last_label.clone();
        let first = prev.is_none();
        let changed = prev.as_deref().is_some_and(|p| p != obs);
        let expected = st
            .expected_label
            .clone()
            .or_else(|| baseline.map(str::to_owned));
        let mut alert: Option<String> = None;

        if st.intentional_pending {
            st.intentional_pending = false;
            st.last_alerted_drift = None;
            if let Some(ref exp) = expected
                && exp != obs
            {
                let pair = (exp.clone(), obs.to_owned());
                st.last_alerted_drift = Some(pair.clone());
                alert = Some(format_drift_notice(&pair.0, &pair.1, locale));
            }
        } else if let Some(ref p) = prev {
            if p != obs {
                if baseline == Some(obs) {
                    st.last_alerted_drift = None;
                } else {
                    let pair = (p.clone(), obs.to_owned());
                    if st.last_alerted_drift.as_ref() != Some(&pair) {
                        st.last_alerted_drift = Some(pair.clone());
                        alert = Some(format_drift_notice(&pair.0, &pair.1, locale));
                    }
                }
            } else if baseline == Some(obs) {
                st.last_alerted_drift = None;
            }
        } else if let Some(b) = baseline
            && b != obs
        {
            let pair = (b.to_owned(), obs.to_owned());
            if st.last_alerted_drift.as_ref() != Some(&pair) {
                st.last_alerted_drift = Some(pair.clone());
                alert = Some(format_drift_notice(&pair.0, &pair.1, locale));
            }
        }

        st.last_label = Some(obs.to_owned());
        if let Some(b) = baseline {
            st.expected_label = Some(b.to_owned());
        }
        (changed, first, alert)
    } else {
        (false, true, None)
    };

    let badge = match mode {
        ModelBadgeMode::Always => Some(obs.to_owned()),
        ModelBadgeMode::OnChange => {
            (first_turn || changed || drift_notice.is_some()).then(|| obs.to_owned())
        }
        ModelBadgeMode::Off => None,
    };
    BadgeDecoration {
        badge,
        drift_notice,
        footer_notice: None,
    }
}

fn utf16_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn merge_badge_into_top_header(text: &str, badge: &str) -> Option<String> {
    if !text.starts_with("-# ") {
        return None;
    }
    let (line1, rest) = match text.find('\n') {
        Some(idx) => (&text[..idx], &text[idx..]),
        None => (text, ""),
    };
    // Never append onto a bare `-# <@uid>` mention-only line as a top header.
    if line1.starts_with("-# <@") {
        return None;
    }
    let suffix = format!(" · {badge}");
    if line1.ends_with(&suffix) {
        return Some(text.to_owned());
    }
    Some(format!("{line1}{suffix}{rest}"))
}

fn merge_badge_into_trailing_mention_line(text: &str, badge: &str) -> Option<String> {
    let (prefix, last_line) = match text.rfind('\n') {
        Some(idx) => (&text[..=idx], &text[idx + 1..]),
        None => ("", text),
    };
    if !last_line.starts_with("-# <@") {
        return None;
    }
    let suffix = format!(" · {badge}");
    if last_line.ends_with(&suffix) {
        return Some(text.to_owned());
    }
    let merged = format!("{prefix}{last_line}{suffix}");
    (utf16_len(&merged) <= DISCORD_MAX_UTF16).then_some(merged)
}

/// Apply badge & optional drift notice to text that already carries a leading `-# ` source header
/// (e.g., `-# 💻 桌面端回复`, `-# ⏰ 定时巡检 · ...`), merging the badge onto line 1 so there is
/// never a double top+bottom gray-text sandwich.
pub(crate) fn apply_decoration_to_top_header_text(
    formatted: &str,
    dec: &BadgeDecoration,
) -> String {
    if dec.is_empty() {
        return formatted.to_owned();
    }
    let mut out = if let Some(ref b) = dec.badge {
        if let Some(merged) = merge_badge_into_top_header(formatted, b) {
            merged
        } else {
            format!("{formatted}\n-# {b}")
        }
    } else {
        formatted.to_owned()
    };
    if let Some(ref drift) = dec.drift_notice {
        out.push_str("\n\n");
        out.push_str(drift);
    }
    if let Some(ref footer) = dec.footer_notice {
        out.push('\n');
        out.push_str(footer);
    }
    out
}

/// Apply badge & optional drift notice to an overflow summary string only if it fits within 2000 UTF-16 units.
pub(crate) fn try_apply_decoration_to_summary(
    summary: &str,
    dec: &BadgeDecoration,
) -> Option<String> {
    if dec.is_empty() {
        return Some(summary.to_owned());
    }
    let mut out = summary.to_owned();
    let mut badge_merged_top = false;
    if let Some(ref b) = dec.badge
        && let Some(merged) = merge_badge_into_top_header(&out, b)
    {
        out = merged;
        badge_merged_top = true;
    }
    if let Some(ref drift) = dec.drift_notice {
        out.push_str("\n\n");
        out.push_str(drift);
    }
    if let Some(ref b) = dec.badge
        && !badge_merged_top
    {
        if let Some(merged) = merge_badge_into_trailing_mention_line(&out, b) {
            out = merged;
        } else {
            out.push_str("\n-# ");
            out.push_str(b);
        }
    }
    if let Some(ref footer) = dec.footer_notice {
        out.push('\n');
        out.push_str(footer);
    }
    (utf16_len(&out) <= DISCORD_MAX_UTF16).then_some(out)
}

/// Append badge & optional drift notice to the LAST segment only, enforcing anti-sandwich rules
/// and preserving Discord's 2000 UTF-16 code-unit ceiling per segment.
pub(crate) fn append_decoration_to_segments(
    mut parts: Vec<String>,
    dec: &BadgeDecoration,
) -> Vec<String> {
    if dec.is_empty() || parts.is_empty() {
        return parts;
    }
    let mut badge_merged_top = false;
    if parts.len() == 1
        && let Some(ref b) = dec.badge
        && let Some(merged) = merge_badge_into_top_header(&parts[0], b)
        && utf16_len(&merged) <= DISCORD_MAX_UTF16
    {
        parts[0] = merged;
        badge_merged_top = true;
    }

    if let Some(ref drift) = dec.drift_notice {
        let last = parts.last_mut().expect("non-empty");
        let candidate = format!("{last}\n\n{drift}");
        if utf16_len(&candidate) <= DISCORD_MAX_UTF16 {
            *last = candidate;
        } else {
            parts.push(drift.clone());
        }
    }

    if let Some(ref b) = dec.badge
        && !badge_merged_top
    {
        let last = parts.last_mut().expect("non-empty");
        // Prefer merging inline into a trailing `-# <@uid...>` line (no double subtext line).
        if dec.drift_notice.is_none()
            && let Some(merged) = merge_badge_into_trailing_mention_line(last, b)
        {
            *last = merged;
        } else {
            let footer = format!("-# {b}");
            let candidate = format!("{last}\n{footer}");
            if utf16_len(&candidate) <= DISCORD_MAX_UTF16 {
                *last = candidate;
            } else {
                parts.push(footer);
            }
        }
    }
    if let Some(ref notice) = dec.footer_notice {
        let last = parts.last_mut().expect("non-empty");
        let candidate = format!("{last}\n{notice}");
        if utf16_len(&candidate) <= DISCORD_MAX_UTF16 {
            *last = candidate;
        } else {
            parts.push(notice.clone());
        }
    }
    parts
}

#[cfg(test)]
pub(crate) fn clear_scope_for_test(scope_key: &str) {
    if let Ok(mut map) = tracker().lock() {
        map.remove(scope_key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_compact_labels_without_percentages_or_orchestrator_effort() {
        assert_eq!(
            format_agy_badge_model("gemini-pro-orchestrator-neon", Some("high")).as_deref(),
            Some("Orchestrator (Neon)")
        );
        assert_eq!(
            format_agy_badge_model("gemini-pro-orchestrator", Some("medium")).as_deref(),
            Some("Orchestrator (Carbon)")
        );
        assert_eq!(
            format_agy_badge_model("gemini-flash-worker-agy", None).as_deref(),
            Some("Orchestrator (Neon)")
        );
        assert_eq!(
            format_agy_badge_model("gemini-4-neon-high", None).as_deref(),
            Some("Gemini Neon · High")
        );
        assert_eq!(
            format_agy_badge_model("gemini-4-carbon-medium", None).as_deref(),
            Some("Gemini Carbon · Medium")
        );
        assert_eq!(
            format_agy_badge_model("gemini-helium-high", None).as_deref(),
            Some("Gemini Helium · High")
        );
        assert_eq!(
            format_agy_badge_model("claude-opus-5-5-high", None).as_deref(),
            Some("Claude Opus · High")
        );
        assert_eq!(
            format_badge_model(ActiveEngine::Codex, "gpt-5.4", Some("medium")).as_deref(),
            Some("Codex 5.4 · Medium")
        );
        assert_eq!(
            format_badge_model(ActiveEngine::Grok, "grok-4", Some("high")).as_deref(),
            Some("Grok 4 · High")
        );
        // Headless AGY orchestrators include resolved planner effort (ACP default & one-shot custom).
        assert_eq!(
            format_headless_agy_badge_model("gemini-pro-orchestrator-neon", None, None).as_deref(),
            Some("Orchestrator (Neon) · High")
        );
        assert_eq!(
            format_headless_agy_badge_model(
                "gemini-pro-orchestrator-neon",
                Some("gemini-4-neon-high"),
                None,
            )
            .as_deref(),
            Some("Orchestrator (Neon) · High")
        );
        assert_eq!(
            format_headless_agy_badge_model("gemini-pro-orchestrator", None, None).as_deref(),
            Some("Orchestrator (Carbon) · High")
        );
        assert_eq!(
            format_headless_agy_badge_model(
                "gemini-pro-orchestrator-neon",
                Some("gemini-4-neon-low"),
                None,
            )
            .as_deref(),
            Some("Orchestrator (Neon) · Low")
        );
        assert_eq!(
            format_headless_agy_badge_model(
                "gemini-pro-orchestrator-neon",
                Some("gemini-4-neon-medium"),
                None,
            )
            .as_deref(),
            Some("Orchestrator (Neon) · Medium")
        );
        assert_eq!(
            format_headless_agy_badge_model(
                "gemini-pro-orchestrator-neon",
                Some("gemini-4-neon-xhigh"),
                None,
            )
            .as_deref(),
            Some("Orchestrator (Neon) · XHigh")
        );
        assert_eq!(
            format_headless_agy_badge_model(
                "gemini-pro-orchestrator",
                Some("gemini-4-carbon-medium"),
                None,
            )
            .as_deref(),
            Some("Orchestrator (Carbon) · Medium")
        );
        for sample in [
            format_agy_badge_model("gemini-pro-orchestrator-neon", None).unwrap(),
            format_headless_agy_badge_model("gemini-pro-orchestrator-neon", None, None).unwrap(),
            format_headless_agy_badge_model(
                "gemini-pro-orchestrator-neon",
                Some("gemini-4-neon-xhigh"),
                None,
            )
            .unwrap(),
            format_agy_badge_model("gemini-4-neon-high", None).unwrap(),
            format_badge_model(ActiveEngine::Codex, "gpt-5.4", Some("medium")).unwrap(),
        ] {
            assert!(!sample.contains('%'), "percentage forbidden in {sample}");
        }
    }

    #[test]
    fn modes_drift_guard_dedupe_and_intentional_switch() {
        let scope = "test:badge-modes-v0233";
        clear_scope_for_test(scope);

        // `always`: emits badge on every turn; first turn matching baseline has no drift.
        let d1 = evaluate_turn(
            scope,
            ModelBadgeMode::Always,
            "Orchestrator (Neon)",
            Some("Orchestrator (Neon)"),
            Locale::ZhCn,
        );
        assert_eq!(d1.badge.as_deref(), Some("Orchestrator (Neon)"));
        assert_eq!(d1.drift_notice, None);

        // Unexpected drift alerts ONCE even in `off` mode.
        let d2 = evaluate_turn(
            scope,
            ModelBadgeMode::Off,
            "Gemini Helium · High",
            Some("Orchestrator (Neon)"),
            Locale::ZhCn,
        );
        assert_eq!(d2.badge, None);
        assert_eq!(
            d2.drift_notice.as_deref(),
            Some("> ⚠️ 模型已变化：Orchestrator (Neon) → Gemini Helium · High（可用 /model 切回）")
        );
        let d3 = evaluate_turn(
            scope,
            ModelBadgeMode::OnChange,
            "Gemini Helium · High",
            Some("Orchestrator (Neon)"),
            Locale::ZhCn,
        );
        assert_eq!(d3.badge, None);
        assert_eq!(d3.drift_notice, None);

        // Intentional switch to Claude Opus · High suppresses false drift and shows badge in `on_change`.
        record_intentional_switch(scope, Some("Claude Opus · High"));
        let d4 = evaluate_turn(
            scope,
            ModelBadgeMode::OnChange,
            "Claude Opus · High",
            Some("Claude Opus · High"),
            Locale::ZhCn,
        );
        assert_eq!(d4.badge.as_deref(), Some("Claude Opus · High"));
        assert_eq!(d4.drift_notice, None);

        // Unchanged turn under `on_change` emits nothing.
        let d5 = evaluate_turn(
            scope,
            ModelBadgeMode::OnChange,
            "Claude Opus · High",
            Some("Claude Opus · High"),
            Locale::ZhCn,
        );
        assert!(d5.is_empty());

        // Intentional switch mismatch STILL alerts!
        record_intentional_switch(scope, Some("Gemini Neon · High"));
        let d6 = evaluate_turn(
            scope,
            ModelBadgeMode::OnChange,
            "Gemini Helium · High",
            Some("Gemini Neon · High"),
            Locale::En,
        );
        assert_eq!(d6.badge.as_deref(), Some("Gemini Helium · High"));
        assert_eq!(
            d6.drift_notice.as_deref(),
            Some(
                "> ⚠️ Model changed: Gemini Neon · High → Gemini Helium · High (use /model to switch back)"
            )
        );

        // Orchestrator internal sub-steps never trigger false drift (ACP default High & one-shot XHigh).
        clear_scope_for_test(scope);
        for (planner, expected_lbl) in [
            (None, "Orchestrator (Neon) · High"),
            (Some("gemini-4-neon-xhigh"), "Orchestrator (Neon) · XHigh"),
        ] {
            for internal in [
                Some("gemini-pro-orchestrator-neon"),
                Some("gemini-4-neon-high"),
                Some("gemini-helium-high"),
                Some("gemini-flash-worker-agy"),
                None,
            ] {
                let lbl = resolve_headless_executed_badge(
                    ActiveEngine::Agy,
                    crate::neon::MODEL,
                    planner,
                    None,
                    internal,
                )
                .unwrap();
                assert_eq!(lbl, expected_lbl);
                let dec = evaluate_turn(
                    scope,
                    ModelBadgeMode::Always,
                    &lbl,
                    Some(expected_lbl),
                    Locale::ZhCn,
                );
                assert_eq!(dec.drift_notice, None);
            }
            if planner.is_none() {
                // Intentional switch from High -> XHigh suppresses false drift and emits badge on `on_change`.
                record_intentional_switch(scope, Some("Orchestrator (Neon) · XHigh"));
            }
        }
        // Check `on_change` emits badge on intentional planner effort switch without drift warning.
        clear_scope_for_test(scope);
        let _ = evaluate_turn(
            scope,
            ModelBadgeMode::Always,
            "Orchestrator (Neon) · High",
            Some("Orchestrator (Neon) · High"),
            Locale::ZhCn,
        );
        record_intentional_switch(scope, Some("Orchestrator (Neon) · XHigh"));
        let dec_sw = evaluate_turn(
            scope,
            ModelBadgeMode::OnChange,
            "Orchestrator (Neon) · XHigh",
            Some("Orchestrator (Neon) · XHigh"),
            Locale::ZhCn,
        );
        assert_eq!(dec_sw.badge.as_deref(), Some("Orchestrator (Neon) · XHigh"));
        assert_eq!(dec_sw.drift_notice, None);
        // Unexpected drift from headless Orchestrator (Neon) · High -> Claude Opus · High still alerts once.
        let drift_lbl = resolve_headless_executed_badge(
            ActiveEngine::Agy,
            crate::neon::MODEL,
            None,
            None,
            Some("claude-opus-5-5-high"),
        )
        .unwrap();
        assert_eq!(drift_lbl, "Claude Opus · High");
        let dec_drift = evaluate_turn(
            scope,
            ModelBadgeMode::OnChange,
            &drift_lbl,
            Some("Orchestrator (Neon) · High"),
            Locale::ZhCn,
        );
        assert_eq!(
            dec_drift.drift_notice.as_deref(),
            Some(
                "> ⚠️ 模型已变化：Orchestrator (Neon) · XHigh → Claude Opus · High（可用 /model 切回）"
            )
        );
        clear_scope_for_test(scope);
    }

    #[test]
    fn anti_sandwich_merges_top_header_and_trailing_mention_and_respects_utf16_limit() {
        let dec = BadgeDecoration {
            badge: Some("Orchestrator (Neon)".to_owned()),
            drift_notice: None,
            footer_notice: None,
        };
        // Top header merges inline with zero bottom `-#` line.
        let mirrored = apply_decoration_to_top_header_text("-# 💻 桌面端回复\n正文内容", &dec);
        assert_eq!(mirrored, "-# 💻 桌面端回复 · Orchestrator (Neon)\n正文内容");
        // Trailing mention merges inline onto the single bottom `-#` line.
        let with_mention =
            append_decoration_to_segments(vec!["日报正文\n-# <@12345>".to_owned()], &dec);
        assert_eq!(
            with_mention,
            vec!["日报正文\n-# <@12345> · Orchestrator (Neon)"]
        );
        // Multi-segment puts badge ONLY on the last segment.
        let multi =
            append_decoration_to_segments(vec!["第一段".to_owned(), "第二段".to_owned()], &dec);
        assert_eq!(multi[0], "第一段");
        assert_eq!(multi[1], "第二段\n-# Orchestrator (Neon)");
        // Exact 2000-UTF-16 segment cleanly overflows badge to trailing segment.
        let full = "a".repeat(1995);
        let overflowed = append_decoration_to_segments(vec![full.clone()], &dec);
        assert_eq!(overflowed.len(), 2);
        assert_eq!(overflowed[0], full);
        assert_eq!(overflowed[1], "-# Orchestrator (Neon)");

        // Footer notice coexists cleanly with badge, top headers, mentions, and UTF-16 cap.
        let dec_with_footer = BadgeDecoration::with_footer_notice(
            Some(dec),
            Some("-# 🖼️ 已累计 208 张图片 · 空闲 15 分钟后将自动轻装".to_owned()),
        )
        .unwrap();
        let top_with_footer =
            apply_decoration_to_top_header_text("-# 💻 桌面端回复\n正文", &dec_with_footer);
        assert_eq!(
            top_with_footer,
            "-# 💻 桌面端回复 · Orchestrator (Neon)\n正文\n-# 🖼️ 已累计 208 张图片 · 空闲 15 分钟后将自动轻装"
        );
        let mention_with_footer =
            append_decoration_to_segments(vec!["正文\n-# <@12345>".to_owned()], &dec_with_footer);
        assert_eq!(
            mention_with_footer,
            vec![
                "正文\n-# <@12345> · Orchestrator (Neon)\n-# 🖼️ 已累计 208 张图片 · 空闲 15 分钟后将自动轻装"
            ]
        );
        let near_cap = "a".repeat(1975);
        let footer_only = BadgeDecoration::with_footer_notice(
            None,
            Some("-# 🖼️ 自上次压缩已累计 102 张图片，方便时可 /compact 轻装一下".to_owned()),
        )
        .unwrap();
        let split_out = append_decoration_to_segments(vec![near_cap.clone()], &footer_only);
        assert_eq!(split_out.len(), 2);
        assert_eq!(split_out[0], near_cap);
        assert!(split_out[1].contains("102 张图片"));
    }
}
