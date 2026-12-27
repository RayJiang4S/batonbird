//! Dynamic model discovery, suffix-based `model × effort` grouping, unified
//! display labels, and 20-minute TTL memory caching for AGY, plus reserved
//! parsers for Grok (`grok models`, hard-locked to `grok-*`) and Codex JSON.
use super::quota::QuotaPool;
use crate::{
    daemon_config::{DaemonRuntimeSpec, ValidatedDaemon},
    neon::{
        AGY_ALLOWED_MODELS, CARBON_ORCHESTRATOR, CARBON_PLANNER, MODEL, PLANNER, VALID_EFFORTS,
        is_agy_orchestrator, is_allowed_grok_model,
    },
};
use serde_json::Value;
use std::{
    io::Read,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

pub const MODEL_CATALOG_TTL: Duration = Duration::from_secs(20 * 60);
const AGY_MODELS_TIMEOUT: Duration = Duration::from_secs(12);
const MAX_MODELS_STDOUT_BYTES: u64 = 128 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelGroup {
    pub base_id: String,
    pub display_name: String,
    pub efforts: Vec<String>,
    pub default_effort: String,
    pub is_orchestrator: bool,
    pub planner_base: Option<String>,
    pub pool: QuotaPool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgyModelCatalog {
    pub raw_ids: Vec<String>,
    pub groups: Vec<ModelGroup>,
    pub discovered_live: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedAgyTarget {
    pub cli_model: String,
    pub planner: Option<String>,
    pub base_id: String,
    pub effort: String,
    pub display_label: String,
}

pub fn split_model_effort_suffix(id: &str) -> (&str, Option<&str>) {
    for effort in VALID_EFFORTS {
        if let Some(base) = id
            .strip_suffix(effort)
            .and_then(|rest| rest.strip_suffix('-'))
            && !base.is_empty()
        {
            return (base, Some(effort));
        }
    }
    (id, None)
}

fn strip_display_effort_suffix(name: &str) -> String {
    let trimmed = name.trim();
    if let Some((head, tail)) = trimmed.rsplit_once(" (")
        && let Some(inner) = tail.strip_suffix(')')
        && VALID_EFFORTS
            .iter()
            .any(|e| inner.trim().eq_ignore_ascii_case(e))
    {
        return head.trim().to_owned();
    }
    trimmed.to_owned()
}

fn effort_rank(effort: &str) -> usize {
    VALID_EFFORTS
        .iter()
        .position(|e| *e == effort)
        .unwrap_or(VALID_EFFORTS.len())
}

fn choose_default_effort(efforts: &[String]) -> String {
    for preferred in ["high", "medium", "low", "xhigh", "max", "none"] {
        if efforts.iter().any(|e| e == preferred) {
            return preferred.to_owned();
        }
    }
    efforts
        .first()
        .cloned()
        .unwrap_or_else(|| "high".to_owned())
}

fn pool_for_base_id(base_id: &str) -> QuotaPool {
    let lower = base_id.to_ascii_lowercase();
    if lower.starts_with("claude") || lower.starts_with("gpt") {
        QuotaPool::Claude
    } else if lower.starts_with("grok-") {
        QuotaPool::Grok
    } else {
        QuotaPool::Gemini
    }
}

fn safe_model_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 96
        && !id.starts_with('-')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn planner_base_for_orchestrator(id: &str) -> Option<&'static str> {
    match id {
        MODEL => Some("gemini-4-neon"),
        CARBON_ORCHESTRATOR => Some("gemini-4-carbon"),
        _ => None,
    }
}

/// Parse `<id>\t<Display Name>` lines from `agy models` into grouped base models.
/// Orchestrators appear first and inherit their planner model's effort list.
pub fn parse_agy_models_output(raw: &str) -> Option<AgyModelCatalog> {
    let mut raw_ids = Vec::new();
    let mut orchestrators: Vec<ModelGroup> = Vec::new();
    let mut directs: Vec<ModelGroup> = Vec::new();

    for line in raw.lines() {
        let Some((id_raw, display_raw)) = line.split_once('\t') else {
            continue;
        };
        let id = id_raw.trim();
        let display = display_raw.trim();
        if !safe_model_id(id) || display.is_empty() {
            continue;
        }
        if !raw_ids.iter().any(|existing| existing == id) {
            raw_ids.push(id.to_owned());
        }
        if is_agy_orchestrator(id) {
            if !orchestrators.iter().any(|g| g.base_id == id) {
                orchestrators.push(ModelGroup {
                    base_id: id.to_owned(),
                    display_name: display.to_owned(),
                    efforts: Vec::new(),
                    default_effort: "high".to_owned(),
                    is_orchestrator: true,
                    planner_base: planner_base_for_orchestrator(id).map(str::to_owned),
                    pool: QuotaPool::Gemini,
                });
            }
            continue;
        }
        let (base_id, opt_effort) = split_model_effort_suffix(id);
        let clean_name = strip_display_effort_suffix(display);
        if let Some(group) = directs.iter_mut().find(|g| g.base_id == base_id) {
            if let Some(eff) = opt_effort
                && !group.efforts.iter().any(|e| e == eff)
            {
                group.efforts.push(eff.to_owned());
            }
        } else {
            let efforts = opt_effort
                .map(|e| vec![e.to_owned()])
                .unwrap_or_else(|| vec!["high".to_owned()]);
            directs.push(ModelGroup {
                base_id: base_id.to_owned(),
                display_name: clean_name,
                efforts,
                default_effort: "high".to_owned(),
                is_orchestrator: false,
                planner_base: None,
                pool: pool_for_base_id(base_id),
            });
        }
    }

    if raw_ids.is_empty() {
        return None;
    }
    for g in &mut directs {
        g.efforts.sort_by_key(|e| effort_rank(e));
        g.default_effort = choose_default_effort(&g.efforts);
    }
    for orch in &mut orchestrators {
        let inherited = orch
            .planner_base
            .as_deref()
            .and_then(|pb| directs.iter().find(|d| d.base_id == pb))
            .map(|d| d.efforts.clone())
            .filter(|e| !e.is_empty())
            .unwrap_or_else(|| vec!["low".to_owned(), "medium".to_owned(), "high".to_owned()]);
        orch.default_effort = choose_default_effort(&inherited);
        orch.efforts = inherited;
    }
    let mut groups = orchestrators;
    groups.extend(directs);
    Some(AgyModelCatalog {
        raw_ids,
        groups,
        discovered_live: true,
    })
}

fn title_case_effort(effort: &str) -> &'static str {
    match effort {
        "none" => "None",
        "low" => "Low",
        "medium" => "Medium",
        "high" => "High",
        "xhigh" => "XHigh",
        "max" => "Max",
        _ => "High",
    }
}

fn fallback_display_name(id: &str) -> String {
    match id {
        MODEL => return "Orchestrator (Neon)".to_owned(),
        CARBON_ORCHESTRATOR => return "Orchestrator (Carbon)".to_owned(),
        "gemini-flash-worker-agy" => return "Orchestrator (Worker)".to_owned(),
        _ if id.starts_with("gemini-flash-worker-") => return "Orchestrator (Worker)".to_owned(),
        _ => {}
    }
    let (base, eff) = split_model_effort_suffix(id);
    let label = match base {
        "gemini-4-neon" => "Gemini Neon",
        "gemini-4-carbon" => "Gemini Carbon",
        "gemini-helium" | "gemini-4-helium" => "Gemini Helium",
        "gemini-4-hydrogen" => "Gemini Hydrogen",
        "claude-opus-5-5" => "Claude Opus 5.5",
        "claude-sonnet-5-5" => "Claude Sonnet 5.5",
        other => other,
    };
    match eff {
        Some(e) => format!("{label} ({})", title_case_effort(e)),
        None => label.to_owned(),
    }
}

/// Curated fallback catalog used before the async startup `agy models` warmup finishes.
pub fn fallback_agy_catalog() -> AgyModelCatalog {
    let lines: Vec<String> = AGY_ALLOWED_MODELS
        .iter()
        .map(|id| format!("{id}\t{}", fallback_display_name(id)))
        .collect();
    let mut cat =
        parse_agy_models_output(&lines.join("\n")).expect("curated AGY allowlist always parses");
    cat.discovered_live = false;
    cat
}

impl AgyModelCatalog {
    pub fn find_group(&self, input: &str) -> Option<&ModelGroup> {
        let trimmed = input.trim();
        let lower = trimmed.to_ascii_lowercase();
        let alias = match trimmed {
            "neon" => Some(MODEL),
            "carbon" => Some(CARBON_ORCHESTRATOR),
            _ => None,
        };
        if let Some(target) = alias
            && let Some(g) = self.groups.iter().find(|g| g.base_id == target)
        {
            return Some(g);
        }
        self.groups.iter().find(|g| {
            g.base_id.eq_ignore_ascii_case(trimmed) || g.display_name.to_ascii_lowercase() == lower
        })
    }

    /// Format any active `(cli_model, planner)` as unified `<Display Name> · <effort>`
    /// without exposing internal `planner` jargon.
    pub fn format_effective_label(
        &self,
        cli_model: &str,
        planner: Option<&str>,
        fallback_effort: Option<&str>,
    ) -> String {
        if is_agy_orchestrator(cli_model) {
            let eff = planner
                .and_then(|p| split_model_effort_suffix(p).1)
                .or(fallback_effort);
            let name = self
                .find_group(cli_model)
                .map(|g| g.display_name.as_str())
                .unwrap_or(cli_model);
            return match eff {
                Some(e) => format!("{name} · {e}"),
                None => name.to_owned(),
            };
        }
        let (base, suffixed_eff) = split_model_effort_suffix(cli_model);
        let eff = suffixed_eff.or(fallback_effort);
        let clean_base = base.strip_suffix("-tiered").unwrap_or(base);
        if let Some(group) = self.find_group(base).or_else(|| {
            (clean_base != base)
                .then(|| self.find_group(clean_base))
                .flatten()
        }) {
            return match eff {
                Some(e) => format!("{} · {e}", group.display_name),
                None => group.display_name.clone(),
            };
        }
        let pretty = fallback_display_name(clean_base);
        if pretty != clean_base || clean_base != base {
            return match eff {
                Some(e) => format!("{pretty} · {e}"),
                None => pretty,
            };
        }
        match eff {
            Some(e) => format!("{base} · {e}"),
            None => cli_model.to_owned(),
        }
    }

    pub fn resolve_selection(
        &self,
        model_input: Option<&str>,
        effort_input: Option<&str>,
        current_model: Option<&str>,
        current_planner: Option<&str>,
    ) -> std::result::Result<ResolvedAgyTarget, String> {
        self.resolve_selection_in(
            model_input,
            effort_input,
            current_model,
            current_planner,
            crate::i18n::Locale::ZhCn,
        )
    }

    pub fn resolve_selection_in(
        &self,
        model_input: Option<&str>,
        effort_input: Option<&str>,
        current_model: Option<&str>,
        current_planner: Option<&str>,
        locale: crate::i18n::Locale,
    ) -> std::result::Result<ResolvedAgyTarget, String> {
        let cur_cli = current_model.unwrap_or(MODEL);
        let (cur_base, cur_eff) = if is_agy_orchestrator(cur_cli) {
            let eff = current_planner
                .or(if cur_cli == MODEL {
                    Some(PLANNER)
                } else if cur_cli == CARBON_ORCHESTRATOR {
                    Some(CARBON_PLANNER)
                } else {
                    None
                })
                .and_then(|p| split_model_effort_suffix(p).1)
                .unwrap_or("high");
            (cur_cli, Some(eff))
        } else {
            split_model_effort_suffix(cur_cli)
        };

        let (group, implied_effort) = match model_input.map(str::trim).filter(|s| !s.is_empty()) {
            None => {
                let g = self.find_group(cur_base).ok_or_else(|| match locale {
                    crate::i18n::Locale::En => {
                        format!("Current model `{cur_base}` is not in the available catalog.")
                    }
                    crate::i18n::Locale::ZhCn => {
                        format!("当前模型 `{cur_base}` 不在可用目录中。")
                    }
                })?;
                (g, cur_eff)
            }
            Some(raw) => {
                if let Some(g) = self.find_group(raw) {
                    (g, None)
                } else {
                    let (base, suffixed) = split_model_effort_suffix(raw);
                    if let Some(g) = self.find_group(base) {
                        (g, suffixed)
                    } else if is_allowed_grok_model(raw) {
                        return Err(match locale {
                            crate::i18n::Locale::En => format!(
                                "This is an AGY lane; switching to Grok model `{raw}` is not supported."
                            ),
                            crate::i18n::Locale::ZhCn => {
                                format!("当前是 AGY 车道，不支持切换 Grok 模型 `{raw}`。")
                            }
                        });
                    } else {
                        return Err(match locale {
                            crate::i18n::Locale::En => format!(
                                "Model `{raw}` is not in the AGY catalog (pick from autocomplete)."
                            ),
                            crate::i18n::Locale::ZhCn => {
                                format!("模型 `{raw}` 不在 AGY 可用目录内（请从下拉候选选择）。")
                            }
                        });
                    }
                }
            }
        };

        let effort = match effort_input.map(str::trim).filter(|s| !s.is_empty()) {
            Some(req) => {
                let lower = req.to_ascii_lowercase();
                if !group.efforts.iter().any(|e| e == &lower) {
                    return Err(match locale {
                        crate::i18n::Locale::En => format!(
                            "{} does not support `{lower}` (available: {}).",
                            group.display_name,
                            group.efforts.join("/")
                        ),
                        crate::i18n::Locale::ZhCn => format!(
                            "{} 不支持 `{lower}`（可选：{}）。",
                            group.display_name,
                            group.efforts.join("/")
                        ),
                    });
                }
                lower
            }
            None => {
                if let Some(imp) = implied_effort
                    && group.efforts.iter().any(|e| e == imp)
                {
                    imp.to_owned()
                } else if model_input.is_some()
                    && let Some(prev) = cur_eff
                    && group.efforts.iter().any(|e| e == prev)
                {
                    prev.to_owned()
                } else {
                    group.default_effort.clone()
                }
            }
        };

        let (cli_model, planner) = if group.is_orchestrator {
            let pb = group.planner_base.as_deref().ok_or_else(|| match locale {
                crate::i18n::Locale::En => {
                    format!(
                        "Orchestrator `{}` is missing planner config.",
                        group.base_id
                    )
                }
                crate::i18n::Locale::ZhCn => {
                    format!("编排模型 `{}` 缺少 planner 基座配置。", group.base_id)
                }
            })?;
            let planner_id = format!("{pb}-{effort}");
            if !self.raw_ids.iter().any(|r| r == &planner_id)
                && !AGY_ALLOWED_MODELS.contains(&planner_id.as_str())
            {
                return Err(match locale {
                    crate::i18n::Locale::En => {
                        format!("No `{effort}` variant found for `{}`.", group.display_name)
                    }
                    crate::i18n::Locale::ZhCn => {
                        format!("未找到 `{}` 对应的 `{effort}` 档位。", group.display_name)
                    }
                });
            }
            (group.base_id.clone(), Some(planner_id))
        } else {
            let suffixed_id = format!("{}-{effort}", group.base_id);
            let chosen = if self.raw_ids.iter().any(|r| r == &suffixed_id) {
                suffixed_id
            } else if self.raw_ids.iter().any(|r| r == &group.base_id) {
                group.base_id.clone()
            } else {
                return Err(match locale {
                    crate::i18n::Locale::En => {
                        format!("No `{effort}` variant found for `{}`.", group.display_name)
                    }
                    crate::i18n::Locale::ZhCn => {
                        format!("未找到 `{}` 对应的 `{effort}` 档位。", group.display_name)
                    }
                });
            };
            (chosen, None)
        };

        let display_label = format!("{} · {effort}", group.display_name);
        Ok(ResolvedAgyTarget {
            cli_model,
            planner,
            base_id: group.base_id.clone(),
            effort,
            display_label,
        })
    }
}

/// Parser for `grok models` discovery (handles `* grok-4.7 (default)` and `- grok-*`).
/// Hard-locks accepted IDs to `grok-*` to prevent switching onto paid third-party models.
pub fn parse_grok_models_output(raw: &str) -> Vec<ModelGroup> {
    let mut groups: Vec<ModelGroup> = Vec::new();
    for line in raw.lines() {
        let mut trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(rest) = trimmed
            .strip_prefix("* ")
            .or_else(|| trimmed.strip_prefix("- "))
        {
            trimmed = rest.trim();
        }
        let (id, label) = match trimmed.split_once('\t') {
            Some((a, b)) => (a.trim(), b.trim()),
            None => {
                let Some(tok) = trimmed.split_whitespace().next() else {
                    continue;
                };
                (tok, tok)
            }
        };
        if !is_allowed_grok_model(id) {
            continue;
        }
        if groups.iter().any(|g| g.base_id == id) {
            continue;
        }
        let clean_label = if label.is_empty() {
            id.to_owned()
        } else {
            label
                .strip_suffix("(default)")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(label)
                .to_owned()
        };
        groups.push(ModelGroup {
            base_id: id.to_owned(),
            display_name: clean_label,
            efforts: vec!["low".to_owned(), "medium".to_owned(), "high".to_owned()],
            default_effort: "high".to_owned(),
            is_orchestrator: false,
            planner_base: None,
            pool: QuotaPool::Grok,
        });
    }
    groups
}

/// Curated fallback list for Codex before `~/.codex/models_cache.json` is loaded.
pub fn fallback_codex_models() -> Vec<ModelGroup> {
    [
        ("gpt-6.3-astra", "GPT-6.3-Astra", "medium"),
        ("gpt-6.2-astra", "GPT-6.2-Astra", "low"),
        ("gpt-6.2-sol", "GPT-6.2-Sol", "low"),
    ]
    .into_iter()
    .map(|(id, name, def)| ModelGroup {
        base_id: id.to_owned(),
        display_name: name.to_owned(),
        efforts: vec![
            "low".to_owned(),
            "medium".to_owned(),
            "high".to_owned(),
            "xhigh".to_owned(),
        ],
        default_effort: def.to_owned(),
        is_orchestrator: false,
        planner_base: None,
        pool: QuotaPool::Codex,
    })
    .collect()
}

/// Curated fallback list for Grok Build before `grok models` completes.
pub fn fallback_grok_models() -> Vec<ModelGroup> {
    [
        ("grok-4.7", "grok-4.7"),
        ("grok-4.7-build-fast", "grok-4.7-build-fast"),
        ("grok-4.6", "grok-4.6"),
        ("grok-4.5", "grok-4.5"),
    ]
    .into_iter()
    .map(|(id, name)| ModelGroup {
        base_id: id.to_owned(),
        display_name: name.to_owned(),
        efforts: vec!["low".to_owned(), "medium".to_owned(), "high".to_owned()],
        default_effort: "high".to_owned(),
        is_orchestrator: false,
        planner_base: None,
        pool: QuotaPool::Grok,
    })
    .collect()
}

/// Parser for local Codex model JSON (`["id", ...]` or `{"models":[...]}` including
/// real `~/.codex/models_cache.json` schema with `slug`, `visibility`, and
/// `supported_reasoning_levels`).
pub fn parse_codex_models_json(raw: &str) -> Vec<ModelGroup> {
    let Ok(val) = serde_json::from_str::<Value>(raw) else {
        return Vec::new();
    };
    let arr = val
        .as_array()
        .or_else(|| val.get("models").and_then(Value::as_array));
    let Some(items) = arr else {
        return Vec::new();
    };
    let mut groups = Vec::new();
    for item in items {
        if let Some(id) = item.as_str().map(str::trim).filter(|s| safe_model_id(s)) {
            groups.push(ModelGroup {
                base_id: id.to_owned(),
                display_name: id.to_owned(),
                efforts: vec!["low".to_owned(), "medium".to_owned(), "high".to_owned()],
                default_effort: "medium".to_owned(),
                is_orchestrator: false,
                planner_base: None,
                pool: QuotaPool::Codex,
            });
            continue;
        }
        if item["visibility"].as_str() == Some("hide") {
            continue;
        }
        let Some(id) = item["id"]
            .as_str()
            .or_else(|| item["slug"].as_str())
            .map(str::trim)
            .filter(|s| safe_model_id(s))
        else {
            continue;
        };
        let display_name = item["name"]
            .as_str()
            .or_else(|| item["display_name"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(id)
            .to_owned();
        let efforts: Vec<String> = item["efforts"]
            .as_array()
            .map(|list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .filter(|e| VALID_EFFORTS.contains(e))
                    .map(str::to_owned)
                    .collect()
            })
            .filter(|v: &Vec<String>| !v.is_empty())
            .or_else(|| {
                item["supported_reasoning_levels"].as_array().map(|list| {
                    list.iter()
                        .filter_map(|e| e["effort"].as_str())
                        .filter(|e| VALID_EFFORTS.contains(e))
                        .map(str::to_owned)
                        .collect()
                })
            })
            .filter(|v: &Vec<String>| !v.is_empty())
            .unwrap_or_else(|| vec!["low".to_owned(), "medium".to_owned(), "high".to_owned()]);
        let default_effort = item["default_reasoning_level"]
            .as_str()
            .filter(|e| efforts.iter().any(|x| x == e))
            .map(str::to_owned)
            .unwrap_or_else(|| choose_default_effort(&efforts));
        groups.push(ModelGroup {
            base_id: id.to_owned(),
            display_name,
            efforts,
            default_effort,
            is_orchestrator: false,
            planner_base: None,
            pool: QuotaPool::Codex,
        });
    }
    groups
}

struct CachedModelCatalog {
    fetched_at: Option<Instant>,
    agy: AgyModelCatalog,
    codex: Vec<ModelGroup>,
    grok: Vec<ModelGroup>,
}

pub struct ModelCatalogStore {
    ttl: Duration,
    agy_executable: Option<PathBuf>,
    grok_executable: Option<PathBuf>,
    codex_models_cache: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    cache: Mutex<CachedModelCatalog>,
}

impl ModelCatalogStore {
    pub fn new(ttl: Duration, agy_executable: Option<PathBuf>) -> Self {
        Self {
            ttl,
            agy_executable,
            grok_executable: None,
            codex_models_cache: None,
            state_dir: None,
            cache: Mutex::new(CachedModelCatalog {
                fetched_at: None,
                agy: fallback_agy_catalog(),
                codex: fallback_codex_models(),
                grok: fallback_grok_models(),
            }),
        }
    }

    pub fn from_daemon(daemon: &ValidatedDaemon) -> Self {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let agy_executable = daemon
            .config
            .quota
            .agy_executable
            .clone()
            .or_else(|| {
                daemon.routes.iter().find_map(|r| match &r.spec.runtime {
                    DaemonRuntimeSpec::Agy { executable, .. } => Some(executable.clone()),
                    _ => None,
                })
            })
            .or_else(|| {
                home.as_ref()
                    .map(|h| h.join(".local/bin/agy"))
                    .filter(|p| p.is_file())
            });
        let grok_executable = home
            .as_ref()
            .map(|h| h.join(".grok/bin/grok"))
            .filter(|p| p.is_file());
        let codex_models_cache = home
            .as_ref()
            .map(|h| h.join(".codex/models_cache.json"))
            .filter(|p| p.is_file());
        let mut store = Self::new(MODEL_CATALOG_TTL, agy_executable);
        store.grok_executable = grok_executable;
        store.codex_models_cache = codex_models_cache;
        store.state_dir = Some(daemon.config.state_dir.clone());
        store
    }

    /// Non-blocking `<1ms` read of cached AGY catalog (returns curated fallback until warmed).
    pub fn cached_agy(&self) -> AgyModelCatalog {
        self.cache
            .lock()
            .map(|c| c.agy.clone())
            .unwrap_or_else(|_| fallback_agy_catalog())
    }

    pub fn cached_codex(&self) -> Vec<ModelGroup> {
        self.cache
            .lock()
            .map(|c| c.codex.clone())
            .unwrap_or_else(|_| fallback_codex_models())
    }

    pub fn cached_grok(&self) -> Vec<ModelGroup> {
        self.cache
            .lock()
            .map(|c| c.grok.clone())
            .unwrap_or_else(|_| fallback_grok_models())
    }

    pub fn all_agy_raw_ids(&self) -> Vec<String> {
        self.cache
            .lock()
            .map(|c| c.agy.raw_ids.clone())
            .unwrap_or_default()
    }

    /// Refresh AGY, Codex, and Grok catalogs if missing or older than TTL (20 min).
    pub fn refresh_all_if_stale(&self) {
        if let Ok(guard) = self.cache.lock()
            && guard.fetched_at.is_some_and(|t| t.elapsed() <= self.ttl)
        {
            return;
        }
        let next_agy = self
            .agy_executable
            .as_deref()
            .filter(|p| p.is_file())
            .and_then(|exe| run_agy_models(exe, self.state_dir.as_deref(), AGY_MODELS_TIMEOUT))
            .and_then(|raw| parse_agy_models_output(&raw));
        let next_codex = self
            .codex_models_cache
            .as_deref()
            .filter(|p| p.is_file())
            .and_then(|p| {
                let f = std::fs::File::open(p).ok()?;
                let mut buf = String::new();
                f.take(1024 * 1024).read_to_string(&mut buf).ok()?;
                let parsed = parse_codex_models_json(&buf);
                (!parsed.is_empty()).then_some(parsed)
            });
        let next_grok = self
            .grok_executable
            .as_deref()
            .filter(|p| p.is_file())
            .and_then(|exe| run_grok_models(exe, self.state_dir.as_deref(), Duration::from_secs(8)))
            .map(|raw| parse_grok_models_output(&raw))
            .filter(|v| !v.is_empty());

        if let Ok(mut guard) = self.cache.lock() {
            if let Some(a) = next_agy {
                guard.agy = a;
            }
            if let Some(c) = next_codex {
                guard.codex = c;
            }
            if let Some(g) = next_grok {
                guard.grok = g;
            }
            guard.fetched_at = Some(Instant::now());
        }
    }

    /// Refresh via `<agy> models` (and peer catalogs) if cache is missing or older than TTL (20 min).
    pub fn refresh_agy_if_stale(&self) -> AgyModelCatalog {
        self.refresh_all_if_stale();
        self.cached_agy()
    }
}

fn run_grok_models(
    executable: &Path,
    state_dir: Option<&Path>,
    timeout: Duration,
) -> Option<String> {
    let mut cmd = crate::lane_runtime::build_sandboxed_command(executable, true).ok()?;
    cmd.arg("models")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .env_clear();
    for key in ["HOME", "PATH", "LANG"] {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("TMPDIR", crate::lane_runtime::resolve_tmpdir(state_dir));
    let mut child = cmd.spawn().ok()?;
    let reader = child.stdout.take().map(|stdout| {
        thread::spawn(move || {
            let mut out = String::new();
            let _ = stdout
                .take(MAX_MODELS_STDOUT_BYTES)
                .read_to_string(&mut out);
            out
        })
    });
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let out = reader.and_then(|h| h.join().ok()).unwrap_or_default();
                return status.success().then_some(out);
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn run_agy_models(
    executable: &Path,
    state_dir: Option<&Path>,
    timeout: Duration,
) -> Option<String> {
    let mut cmd = crate::lane_runtime::build_sandboxed_command(executable, true).ok()?;
    cmd.arg("models")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .env_clear();
    for key in ["HOME", "PATH", "LANG"] {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("TMPDIR", crate::lane_runtime::resolve_tmpdir(state_dir));
    let mut child = cmd.spawn().ok()?;
    let reader = child.stdout.take().map(|stdout| {
        thread::spawn(move || {
            let mut out = String::new();
            let _ = stdout
                .take(MAX_MODELS_STDOUT_BYTES)
                .read_to_string(&mut out);
            out
        })
    });
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let out = reader.and_then(|h| h.join().ok()).unwrap_or_default();
                return status.success().then_some(out);
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_AGY_MODELS: &str = "\
Fetching available models...
gemini-4-neon-high\tGemini Neon (High)
gemini-4-neon-xhigh\tGemini Neon (XHigh)
gemini-4-neon-medium\tGemini Neon (Medium)
gemini-4-neon-low\tGemini Neon (Low)
gemini-4-carbon-medium\tGemini Carbon (Medium)
gemini-4-carbon-high\tGemini Carbon (High)
gemini-4-carbon-low\tGemini Carbon (Low)
gemini-helium-high\tGemini Helium (High)
gemini-helium-xhigh\tGemini Helium (XHigh)
gemini-helium-medium\tGemini Helium (Medium)
gemini-helium-low\tGemini Helium (Low)
gemini-4-hydrogen-high\tGemini Hydrogen (High)
gemini-4-hydrogen-xhigh\tGemini Hydrogen (XHigh)
gemini-4-hydrogen-medium\tGemini Hydrogen (Medium)
gemini-4-hydrogen-low\tGemini Hydrogen (Low)
gemini-pro-orchestrator-neon\tOrchestrator (Neon)
gemini-pro-orchestrator\tOrchestrator (Carbon)
claude-opus-5-5-low\tClaude Opus 5.5 (Low)
claude-opus-5-5-medium\tClaude Opus 5.5 (Medium)
claude-opus-5-5-high\tClaude Opus 5.5 (High)
claude-sonnet-5-5-low\tClaude Sonnet 5.5 (Low)
claude-sonnet-5-5-medium\tClaude Sonnet 5.5 (Medium)
claude-sonnet-5-5-high\tClaude Sonnet 5.5 (High)
";

    #[test]
    fn parses_real_22_lines_into_8_groups_and_supports_future_models() {
        let cat = parse_agy_models_output(SAMPLE_AGY_MODELS).unwrap();
        assert_eq!(cat.raw_ids.len(), 23);
        assert_eq!(cat.groups.len(), 8);
        assert_eq!(cat.groups[0].base_id, MODEL);
        assert!(cat.groups[0].is_orchestrator);
        assert_eq!(
            cat.groups[0].efforts,
            vec!["low", "medium", "high", "xhigh"]
        );
        assert_eq!(cat.groups[1].base_id, CARBON_ORCHESTRATOR);
        assert_eq!(cat.groups[1].efforts, vec!["low", "medium", "high"]);

        // Future model auto-discovered without code edits.
        let future = format!(
            "{SAMPLE_AGY_MODELS}gemini-5-nova-high\tGemini Nova (High)\ngemini-5-nova-low\tGemini Nova (Low)\n"
        );
        let fcat = parse_agy_models_output(&future).unwrap();
        assert_eq!(fcat.groups.len(), 9);
        let nova = fcat
            .resolve_selection(Some("gemini-5-nova"), Some("low"), None, None)
            .unwrap();
        assert_eq!(nova.cli_model, "gemini-5-nova-low");
        assert_eq!(nova.planner, None);
        assert_eq!(nova.display_label, "Gemini Nova · low");
    }

    #[test]
    fn resolves_normal_and_orchestrator_models_with_unified_labels() {
        let cat = parse_agy_models_output(SAMPLE_AGY_MODELS).unwrap();

        let opus = cat
            .resolve_selection(Some("claude-opus-5-5"), Some("medium"), None, None)
            .unwrap();
        assert_eq!(opus.cli_model, "claude-opus-5-5-medium");
        assert_eq!(opus.planner, None);
        assert_eq!(opus.display_label, "Claude Opus 5.5 · medium");
        assert!(
            cat.resolve_selection(Some("claude-opus-5-5"), Some("xhigh"), None, None)
                .is_err()
        );

        let neon_xhigh = cat
            .resolve_selection(Some(MODEL), Some("xhigh"), Some(MODEL), Some(PLANNER))
            .unwrap();
        assert_eq!(neon_xhigh.cli_model, MODEL);
        assert_eq!(neon_xhigh.planner.as_deref(), Some("gemini-4-neon-xhigh"));
        assert_eq!(neon_xhigh.display_label, "Orchestrator (Neon) · xhigh");
        assert!(!neon_xhigh.display_label.contains("planner"));

        assert!(
            cat.resolve_selection(Some(CARBON_ORCHESTRATOR), Some("xhigh"), None, None)
                .is_err()
        );
        assert_eq!(
            cat.format_effective_label(MODEL, Some("gemini-4-neon-xhigh"), None),
            "Orchestrator (Neon) · xhigh"
        );
        assert_eq!(
            cat.format_effective_label("claude-opus-5-5-medium", None, None),
            "Claude Opus 5.5 · medium"
        );
        assert_eq!(
            cat.format_effective_label(MODEL, None, Some("xhigh")),
            "Orchestrator (Neon) · xhigh"
        );
        assert_eq!(
            cat.format_effective_label("gemini-4-hydrogen-tiered-xhigh", None, None),
            "Gemini Hydrogen · xhigh"
        );
        assert_eq!(
            cat.format_effective_label(MODEL, None, None),
            "Orchestrator (Neon)"
        );
        assert_eq!(
            cat.format_effective_label(CARBON_ORCHESTRATOR, None, None),
            "Orchestrator (Carbon)"
        );
        assert_eq!(
            cat.format_effective_label(MODEL, Some("gemini-4-neon-high"), None),
            "Orchestrator (Neon) · high"
        );
        assert_eq!(
            cat.format_effective_label("gemini-4-helium", None, None),
            "Gemini Helium"
        );
        assert_eq!(
            cat.format_effective_label("gemini-4-helium-high", None, None),
            "Gemini Helium · high"
        );
        assert_eq!(
            cat.format_effective_label("gemini-flash-worker-agy", None, None),
            "Orchestrator (Worker)"
        );
        assert_eq!(
            cat.format_effective_label("gemini-helium-tiered-xhigh", None, None),
            "Gemini Helium · xhigh"
        );
    }

    #[test]
    fn grok_and_codex_reserved_parsers_enforce_allowlist_and_schema() {
        let grok = parse_grok_models_output(
            "You are logged in with grok.com.\n\nAvailable models:\n  * grok-4.7 (default)\n  - grok-4.7-build-fast\n  - claude-opus-5-5\n  - gpt-5\n",
        );
        let ids: Vec<&str> = grok.iter().map(|g| g.base_id.as_str()).collect();
        assert_eq!(ids, vec!["grok-4.7", "grok-4.7-build-fast"]);

        let codex = parse_codex_models_json(
            r#"{"models":[{"slug":"gpt-6.3-astra","display_name":"GPT-6.3-Astra","visibility":"list","default_reasoning_level":"medium","supported_reasoning_levels":[{"effort":"low"},{"effort":"medium"},{"effort":"high"},{"effort":"xhigh"}]},{"slug":"gpt-hidden","visibility":"hide"}]}"#,
        );
        assert_eq!(codex.len(), 1);
        assert_eq!(codex[0].base_id, "gpt-6.3-astra");
        assert_eq!(codex[0].display_name, "GPT-6.3-Astra");
        assert_eq!(codex[0].default_effort, "medium");
        assert_eq!(codex[0].efforts, vec!["low", "medium", "high", "xhigh"]);

        let codex_str = parse_codex_models_json(r#"["gpt-5-codex"]"#);
        assert_eq!(codex_str.len(), 1);
        assert_eq!(codex_str[0].base_id, "gpt-5-codex");
    }

    #[test]
    fn resolve_selection_in_en_emits_no_cjk_errors() {
        let cat = parse_agy_models_output(SAMPLE_AGY_MODELS).unwrap();
        for err in [
            cat.resolve_selection_in(
                Some("unknown-model"),
                None,
                None,
                None,
                crate::i18n::Locale::En,
            )
            .unwrap_err(),
            cat.resolve_selection_in(Some("grok-4.7"), None, None, None, crate::i18n::Locale::En)
                .unwrap_err(),
            cat.resolve_selection_in(
                Some("claude-opus-5-5"),
                Some("xhigh"),
                None,
                None,
                crate::i18n::Locale::En,
            )
            .unwrap_err(),
        ] {
            assert!(
                !err.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)),
                "unexpected CJK in En error: {err}"
            );
        }
    }
}
