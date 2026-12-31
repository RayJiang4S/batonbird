//! 4-tier zero-write Post-Teleport Verification Gate.
//!
//! Tier 1 — Integrity: manifest + extracted IR & Layer-C SHA-256 verification.
//! Tier 2 — Readiness: engine binary, `required_tools`, `required_skills`,
//!          `required_secrets` slot existence (never reading secret values), `cwd`, disk space.
//! Tier 3 — Scheduled jobs dry-run validation (0 execution, 0 writes).
//! Tier 4 — Zero-write semantic probe (Canonical IR parses, 3-tier hydration prompt
//!          builds with identity/SOP/lineage/fidelity disclosure).
use super::manifest::{SecretSlotSpec, ZeroSecretManifest, map_path_for_target_os};
use crate::{
    daemon::{
        engines::ActiveEngine,
        federation::auth::sha256_hex,
        ir::{FidelityLevel, IrStore, build_canonical_ir_hydration_prompt},
        jobs,
    },
    i18n::Locale,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs, path::Path};

pub const MIN_DISK_FREE_BYTES: u64 = 100 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyCheckItem {
    pub tier: u8,
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyReport {
    pub passed: bool,
    pub checks: Vec<VerifyCheckItem>,
    pub fidelity: FidelityLevel,
}

/// Evaluate a secret slot's existence without reading its value.
pub fn secret_slot_exists(slot: &SecretSlotSpec, vars: &BTreeMap<String, String>) -> bool {
    match slot {
        SecretSlotSpec::Keychain { service, account } => {
            crate::platform::secrets::secret_exists(service, account)
        }
        SecretSlotSpec::Env { name } => std::env::var_os(name).is_some_and(|v| !v.is_empty()),
        SecretSlotSpec::FileExists { path } => {
            let mapped =
                map_path_for_target_os(path, "unix", crate::platform::paths::host_os_name(), vars);
            Path::new(&mapped).is_file()
        }
    }
}

pub fn build_local_path_vars(workspace_root: &Path) -> BTreeMap<String, String> {
    let mut vars = BTreeMap::new();
    vars.insert(
        "WORKSPACE_ROOT".to_owned(),
        workspace_root.to_string_lossy().into_owned(),
    );
    if let Some(bb_home) = crate::platform::paths::batonbird_home() {
        vars.insert(
            "BATONBIRD_HOME".to_owned(),
            bb_home.to_string_lossy().into_owned(),
        );
    }
    if let Some(home) = crate::platform::paths::user_home_dir() {
        vars.insert("HOME".to_owned(), home.to_string_lossy().into_owned());
    }
    vars
}

pub struct PreflightCheckResult {
    pub satisfied: Vec<String>,
    pub auto_carry: Vec<String>,
    pub manual_required: Vec<String>,
}

/// Evaluate target-side readiness for the 3-column Preflight Diff (`satisfied` / `auto_carry` / `manual_required`).
pub fn evaluate_target_readiness(
    manifest: &ZeroSecretManifest,
    target_engine: ActiveEngine,
    workspace_root: &Path,
    jobs_dir: Option<&Path>,
    require_engine_binary: bool,
) -> PreflightCheckResult {
    let mut satisfied = Vec::new();
    let mut auto_carry = Vec::new();
    let mut manual_required = Vec::new();
    let vars = build_local_path_vars(workspace_root);

    let eng_bin = match target_engine {
        ActiveEngine::Agy => crate::platform::paths::find_agy_binary(),
        ActiveEngine::Codex => crate::platform::paths::find_codex_binary(),
        ActiveEngine::Grok => crate::platform::paths::find_grok_binary(),
    };
    if eng_bin.is_some() {
        satisfied.push(format!("engine:{}", target_engine.as_str()));
    } else if require_engine_binary {
        manual_required.push(format!(
            "engine:{} (CLI binary missing)",
            target_engine.as_str()
        ));
    } else {
        satisfied.push(format!("engine:{} (check skipped)", target_engine.as_str()));
    }

    for tool in &manifest.required_tools {
        if crate::platform::paths::find_tool_in_path(tool).is_some() {
            satisfied.push(format!("tool:{tool}"));
        } else {
            manual_required.push(format!("tool:{tool}"));
        }
    }
    for skill in &manifest.required_skills {
        let mapped =
            map_path_for_target_os(skill, "unix", crate::platform::paths::host_os_name(), &vars);
        let mut found = Path::new(&mapped).exists();
        if !found
            && !skill.contains('/')
            && !skill.contains('\\')
            && !skill.contains("${")
            && let Some(home) = vars.get("HOME")
        {
            let h = Path::new(home);
            found = h
                .join(".codex/skills")
                .join(skill)
                .join("SKILL.md")
                .is_file()
                || h.join(".gemini/antigravity/skills")
                    .join(skill)
                    .join("SKILL.md")
                    .is_file();
        }
        if found {
            satisfied.push(format!("skill:{skill}"));
        } else {
            manual_required.push(format!("skill:{skill}"));
        }
    }
    for slot in &manifest.required_secrets {
        if secret_slot_exists(slot, &vars) {
            satisfied.push(format!("secret_slot:{}", slot.display_label()));
        } else {
            manual_required.push(format!(
                "secret_slot:{} (provision locally; never bundled)",
                slot.display_label()
            ));
        }
    }
    for cp in &manifest.carry_paths {
        auto_carry.push(format!("asset:{cp}"));
    }
    if !manifest.bound_jobs.is_empty() {
        let snap = jobs::load_jobs_snapshot(jobs_dir);
        for jid in &manifest.bound_jobs {
            if snap.entries.iter().any(|j| &j.id == jid) {
                satisfied.push(format!("job:{jid}"));
            } else {
                manual_required.push(format!("job:{jid} (missing on target)"));
            }
        }
    }

    PreflightCheckResult {
        satisfied,
        auto_carry,
        manual_required,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn run_zero_write_verification_gate(
    state_dir: &Path,
    target_clone_id: &str,
    target_engine: ActiveEngine,
    target_model: Option<&str>,
    workspace_root: &Path,
    jobs_dir: Option<&Path>,
    manifest: &ZeroSecretManifest,
    expected_asset_hashes: &[(String, String)],
    require_engine_binary: bool,
    locale: Locale,
) -> VerifyReport {
    let mut checks = Vec::new();
    let vars = build_local_path_vars(workspace_root);

    // Tier 1: On-disk integrity (IR manifest + events.ndjson + carried Layer-C SHA-256).
    let ir_man_path = IrStore::manifest_path(state_dir, target_clone_id);
    let ir_ev_path = IrStore::events_path(state_dir, target_clone_id);
    let ir_files_ok = ir_man_path.is_file() && ir_ev_path.is_file();
    checks.push(VerifyCheckItem {
        tier: 1,
        name: "ir_files_present".to_owned(),
        ok: ir_files_ok,
        detail: if ir_files_ok {
            "manifest.json & events.ndjson present".to_owned()
        } else {
            "missing Canonical IR files".to_owned()
        },
    });
    for (rel, expected_sha) in expected_asset_hashes {
        let full = workspace_root.join(rel);
        let ok = fs::read(&full)
            .ok()
            .is_some_and(|b| sha256_hex(&b) == *expected_sha);
        checks.push(VerifyCheckItem {
            tier: 1,
            name: format!("asset_sha256:{rel}"),
            ok,
            detail: if ok {
                "sha256 matched".to_owned()
            } else {
                "missing or hash mismatch".to_owned()
            },
        });
    }

    // Tier 2: Runtime readiness (engine, tools, skills, secret slots existence, cwd, disk space).
    let readiness = evaluate_target_readiness(
        manifest,
        target_engine,
        workspace_root,
        jobs_dir,
        require_engine_binary,
    );
    let cwd_ok = workspace_root.is_dir();
    checks.push(VerifyCheckItem {
        tier: 2,
        name: "workspace_cwd".to_owned(),
        ok: cwd_ok,
        detail: if cwd_ok {
            "workspace directory exists".to_owned()
        } else {
            "workspace directory missing".to_owned()
        },
    });
    let disk_free = crate::platform::fs::disk_free_bytes(state_dir);
    let disk_ok = disk_free.is_none_or(|b| b >= MIN_DISK_FREE_BYTES);
    checks.push(VerifyCheckItem {
        tier: 2,
        name: "disk_free_bytes".to_owned(),
        ok: disk_ok,
        detail: match disk_free {
            Some(b) => format!("{} MiB free", b / (1024 * 1024)),
            None => "unavailable (skipped)".to_owned(),
        },
    });
    for req in &readiness.manual_required {
        checks.push(VerifyCheckItem {
            tier: 2,
            name: "readiness".to_owned(),
            ok: false,
            detail: req.clone(),
        });
    }
    if readiness.manual_required.is_empty() {
        checks.push(VerifyCheckItem {
            tier: 2,
            name: "readiness_all".to_owned(),
            ok: true,
            detail: format!("{} item(s) satisfied", readiness.satisfied.len()),
        });
    }
    let _ = vars;

    // Tier 3: Bound scheduled jobs dry-run validation (0 execution, 0 writes).
    if !manifest.bound_jobs.is_empty() {
        let snap = jobs::load_jobs_snapshot(jobs_dir);
        let missing: Vec<&str> = manifest
            .bound_jobs
            .iter()
            .filter(|jid| !snap.entries.iter().any(|e| &e.id == *jid))
            .map(String::as_str)
            .collect();
        checks.push(VerifyCheckItem {
            tier: 3,
            name: "bound_jobs_dry_run".to_owned(),
            ok: missing.is_empty(),
            detail: if missing.is_empty() {
                format!("{} job(s) validated read-only", manifest.bound_jobs.len())
            } else {
                format!("missing job definitions: {}", missing.join(", "))
            },
        });
    } else {
        checks.push(VerifyCheckItem {
            tier: 3,
            name: "bound_jobs_dry_run".to_owned(),
            ok: true,
            detail: "no bound jobs declared".to_owned(),
        });
    }

    // Tier 4: Zero-write semantic probe (parse IR + build 3-tier hydration prompt).
    let ir_man = IrStore::load_manifest(state_dir, target_clone_id);
    let fidelity = ir_man
        .as_ref()
        .map(|m| m.fidelity)
        .unwrap_or(FidelityLevel::L3SummaryFallback);
    let hydrated = build_canonical_ir_hydration_prompt(
        state_dir,
        target_clone_id,
        target_engine,
        "[READ_ONLY_VERIFICATION_PROBE]",
        None,
        false,
        locale,
    );
    let probe_ok = ir_man.is_some()
        && hydrated
            .as_deref()
            .is_some_and(|p| p.contains("[CANONICAL_IR_CONTEXT") && p.contains(fidelity.as_str()));
    checks.push(VerifyCheckItem {
        tier: 4,
        name: "zero_write_semantic_probe".to_owned(),
        ok: probe_ok,
        detail: if probe_ok {
            format!(
                "Canonical IR parsed & hydration verified ({})",
                fidelity.badge(locale)
            )
        } else {
            "Canonical IR hydration failed".to_owned()
        },
    });

    let hydrated_tokens = hydrated
        .as_deref()
        .map(|p| super::compat::estimate_tokens_from_bytes(p.len() as u64))
        .unwrap_or(0);
    let effective_limit =
        super::compat::effective_engine_input_limit(target_engine, target_model, manifest);
    let budget_ok = hydrated_tokens <= effective_limit;
    checks.push(VerifyCheckItem {
        tier: 4,
        name: "engine_input_budget".to_owned(),
        ok: budget_ok,
        detail: if budget_ok {
            format!(
                "~{hydrated_tokens} / {effective_limit} tokens ({})",
                target_engine.as_str()
            )
        } else {
            format!(
                "engine input limit exceeded: ~{hydrated_tokens} > {effective_limit} tokens ({})",
                target_engine.as_str()
            )
        },
    });

    checks.extend(super::compat::run_script_smoke_checks(
        workspace_root,
        manifest,
        expected_asset_hashes,
    ));

    let passed = checks.iter().all(|c| c.ok);
    VerifyReport {
        passed,
        checks,
        fidelity,
    }
}
