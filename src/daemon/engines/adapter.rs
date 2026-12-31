//! Object-safe engine adapter trait and static registry so control-plane code
//! queries per-engine metadata, defaults, validation, and runtime extraction
//! without scattering hardcoded engine branches.
use super::{
    ActiveEngine,
    codex::{DEFAULT_CODEX_EFFORT, DEFAULT_CODEX_MODEL},
    grok::{DEFAULT_GROK_EFFORT, DEFAULT_GROK_MODEL},
};
use crate::{
    daemon::engine_capabilities::{EngineCapabilities, EngineRuntimeKind},
    daemon::overrides::clean_session_id,
    daemon::quota::{QuotaPool, pool_for_model},
    daemon_config::{DaemonRuntimeSpec, TransportMode},
    i18n::Locale,
    neon::{MODEL, is_allowed_grok_model},
    presentation::RenderEngine,
};

use std::path::{Path, PathBuf};

/// Object-safe metadata and policy contract for a headless AI engine adapter.
pub trait EngineAdapter: Sync {
    fn engine(&self) -> ActiveEngine;
    fn id(&self) -> &'static str;
    fn display_name(&self) -> &'static str;
    fn icon(&self) -> &'static str;
    fn render_engine(&self) -> RenderEngine;
    fn runtime_kind(&self) -> EngineRuntimeKind;
    fn capabilities(&self, transport: TransportMode) -> EngineCapabilities;
    fn default_model(&self) -> &'static str;
    fn default_effort(&self) -> &'static str;
    fn model_placeholder(&self, locale: Locale) -> &'static str;
    fn runtime_badge(&self, sandbox: bool, locale: Locale) -> &'static str;
    fn validate_model_name(&self, raw: &str) -> std::result::Result<(), &'static str>;
    fn configured_session_id<'a>(&self, runtime: &'a DaemonRuntimeSpec) -> Option<&'a str>;
    fn configured_transport(&self, runtime: &DaemonRuntimeSpec) -> TransportMode;
    fn quota_pool_for_model(&self, model: &str) -> QuotaPool;
    fn max_input_tokens(&self, _model: Option<&str>) -> u64 {
        512_000
    }
    fn resolve_native_transcript_path(
        &self,
        _session_id: &str,
        _cwd: Option<&Path>,
        _codex_home: Option<&Path>,
    ) -> Option<PathBuf> {
        None
    }
    fn extract_native_ir_events(
        &self,
        _path: &Path,
        _session_id: &str,
    ) -> (Vec<crate::daemon::ir::IrEvent>, usize) {
        (Vec::new(), 0)
    }
}

fn validate_non_flag_model(raw: &str) -> std::result::Result<(), &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') || trimmed.chars().any(char::is_control) {
        Err("invalid_model")
    } else {
        Ok(())
    }
}

pub struct AgyEngineAdapter;

impl EngineAdapter for AgyEngineAdapter {
    fn engine(&self) -> ActiveEngine {
        ActiveEngine::Agy
    }

    fn id(&self) -> &'static str {
        "agy"
    }

    fn display_name(&self) -> &'static str {
        "AGY"
    }

    fn icon(&self) -> &'static str {
        "💎"
    }

    fn render_engine(&self) -> RenderEngine {
        RenderEngine::Agy
    }

    fn runtime_kind(&self) -> EngineRuntimeKind {
        EngineRuntimeKind::AgyHeadless
    }

    fn capabilities(&self, transport: TransportMode) -> EngineCapabilities {
        super::super::engine_capabilities::capabilities_for(self.runtime_kind(), transport)
    }

    fn default_model(&self) -> &'static str {
        MODEL
    }

    fn default_effort(&self) -> &'static str {
        "high"
    }

    fn model_placeholder(&self, locale: Locale) -> &'static str {
        locale.pick("Select AGY model…", "选择 AGY 模型...")
    }

    fn runtime_badge(&self, sandbox: bool, locale: Locale) -> &'static str {
        if sandbox {
            locale.pick("💎 AGY CLI · Sandbox", "💎 AGY CLI · 沙箱")
        } else {
            locale.pick("💎 AGY CLI", "💎 AGY CLI")
        }
    }

    fn validate_model_name(&self, raw: &str) -> std::result::Result<(), &'static str> {
        validate_non_flag_model(raw)
    }

    fn configured_session_id<'a>(&self, runtime: &'a DaemonRuntimeSpec) -> Option<&'a str> {
        match runtime {
            DaemonRuntimeSpec::Agy { conversation, .. } => clean_session_id(conversation),
            _ => None,
        }
    }

    fn configured_transport(&self, runtime: &DaemonRuntimeSpec) -> TransportMode {
        match runtime {
            DaemonRuntimeSpec::Agy { transport, .. } => *transport,
            _ => TransportMode::OneShot,
        }
    }

    fn quota_pool_for_model(&self, model: &str) -> QuotaPool {
        pool_for_model(model, "agy")
    }

    fn max_input_tokens(&self, model: Option<&str>) -> u64 {
        let lower = model.map(str::to_ascii_lowercase).unwrap_or_default();
        if lower.starts_with("claude") {
            200_000
        } else {
            1_000_000
        }
    }

    fn resolve_native_transcript_path(
        &self,
        session_id: &str,
        _cwd: Option<&Path>,
        _codex_home: Option<&Path>,
    ) -> Option<PathBuf> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return None;
        }
        let home = crate::platform::paths::user_home_dir()?;
        if let Some(p) = crate::daemon::context_tokens::agy_headless_transcript_path(&home, sid)
            && p.is_file()
        {
            return Some(p);
        }
        if let Some(p) = crate::daemon::context_tokens::agy_desktop_transcript_path(&home, sid)
            && p.is_file()
        {
            return Some(p);
        }
        None
    }

    fn extract_native_ir_events(
        &self,
        path: &Path,
        session_id: &str,
    ) -> (Vec<crate::daemon::ir::IrEvent>, usize) {
        crate::daemon::ir::extract_agy_ir_events(path, session_id)
    }
}

pub struct CodexEngineAdapter;

impl EngineAdapter for CodexEngineAdapter {
    fn engine(&self) -> ActiveEngine {
        ActiveEngine::Codex
    }

    fn id(&self) -> &'static str {
        "codex"
    }

    fn display_name(&self) -> &'static str {
        "Codex"
    }

    fn icon(&self) -> &'static str {
        "⚡"
    }

    fn render_engine(&self) -> RenderEngine {
        RenderEngine::Codex
    }

    fn runtime_kind(&self) -> EngineRuntimeKind {
        EngineRuntimeKind::CodexHeadless
    }

    fn capabilities(&self, transport: TransportMode) -> EngineCapabilities {
        super::super::engine_capabilities::capabilities_for(self.runtime_kind(), transport)
    }

    fn default_model(&self) -> &'static str {
        DEFAULT_CODEX_MODEL
    }

    fn default_effort(&self) -> &'static str {
        DEFAULT_CODEX_EFFORT
    }

    fn model_placeholder(&self, locale: Locale) -> &'static str {
        locale.pick("Select Codex model…", "选择 Codex 模型...")
    }

    fn runtime_badge(&self, sandbox: bool, locale: Locale) -> &'static str {
        if sandbox {
            locale.pick("⚡ Codex CLI · Sandbox", "⚡ Codex CLI · 沙箱")
        } else {
            locale.pick("⚡ Codex CLI", "⚡ Codex CLI")
        }
    }

    fn validate_model_name(&self, raw: &str) -> std::result::Result<(), &'static str> {
        validate_non_flag_model(raw)
    }

    fn configured_session_id<'a>(&self, runtime: &'a DaemonRuntimeSpec) -> Option<&'a str> {
        match runtime {
            DaemonRuntimeSpec::Codex {
                session_id: Some(sid),
                ..
            } => clean_session_id(sid),
            _ => None,
        }
    }

    fn configured_transport(&self, runtime: &DaemonRuntimeSpec) -> TransportMode {
        match runtime {
            DaemonRuntimeSpec::Codex { transport, .. } => *transport,
            _ => TransportMode::OneShot,
        }
    }

    fn quota_pool_for_model(&self, _model: &str) -> QuotaPool {
        QuotaPool::Codex
    }

    fn max_input_tokens(&self, model: Option<&str>) -> u64 {
        let lower = model.map(str::to_ascii_lowercase).unwrap_or_default();
        if lower.starts_with("gpt-5.4") {
            1_000_000
        } else {
            272_000
        }
    }

    fn resolve_native_transcript_path(
        &self,
        session_id: &str,
        _cwd: Option<&Path>,
        codex_home: Option<&Path>,
    ) -> Option<PathBuf> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return None;
        }
        let base = codex_home
            .map(PathBuf::from)
            .or_else(|| crate::platform::paths::user_home_dir().map(|h| h.join(".codex")))?;
        crate::daemon::context_tokens::find_codex_rollout_path(&base.join("sessions"), sid).or_else(
            || {
                crate::daemon::context_tokens::find_codex_rollout_path(
                    &base.join("archived_sessions"),
                    sid,
                )
            },
        )
    }

    fn extract_native_ir_events(
        &self,
        path: &Path,
        session_id: &str,
    ) -> (Vec<crate::daemon::ir::IrEvent>, usize) {
        crate::daemon::ir::extract_codex_ir_events(path, session_id)
    }
}

pub struct GrokEngineAdapter;

impl EngineAdapter for GrokEngineAdapter {
    fn engine(&self) -> ActiveEngine {
        ActiveEngine::Grok
    }

    fn id(&self) -> &'static str {
        "grok"
    }

    fn display_name(&self) -> &'static str {
        "Grok"
    }

    fn icon(&self) -> &'static str {
        "🚀"
    }

    fn render_engine(&self) -> RenderEngine {
        RenderEngine::Grok
    }

    fn runtime_kind(&self) -> EngineRuntimeKind {
        EngineRuntimeKind::GrokHeadless
    }

    fn capabilities(&self, transport: TransportMode) -> EngineCapabilities {
        super::super::engine_capabilities::capabilities_for(self.runtime_kind(), transport)
    }

    fn default_model(&self) -> &'static str {
        DEFAULT_GROK_MODEL
    }

    fn default_effort(&self) -> &'static str {
        DEFAULT_GROK_EFFORT
    }

    fn model_placeholder(&self, locale: Locale) -> &'static str {
        locale.pick("Select Grok model…", "选择 Grok 模型...")
    }

    fn runtime_badge(&self, sandbox: bool, locale: Locale) -> &'static str {
        if sandbox {
            locale.pick("🚀 Grok CLI · Sandbox", "🚀 Grok CLI · 沙箱")
        } else {
            locale.pick("🚀 Grok CLI", "🚀 Grok CLI")
        }
    }

    fn validate_model_name(&self, raw: &str) -> std::result::Result<(), &'static str> {
        if is_allowed_grok_model(raw.trim()) {
            Ok(())
        } else {
            Err("grok_model_not_allowed")
        }
    }

    fn configured_session_id<'a>(&self, _runtime: &'a DaemonRuntimeSpec) -> Option<&'a str> {
        None
    }

    fn configured_transport(&self, _runtime: &DaemonRuntimeSpec) -> TransportMode {
        TransportMode::OneShot
    }

    fn quota_pool_for_model(&self, _model: &str) -> QuotaPool {
        QuotaPool::Grok
    }

    fn resolve_native_transcript_path(
        &self,
        session_id: &str,
        cwd: Option<&Path>,
        _codex_home: Option<&Path>,
    ) -> Option<PathBuf> {
        crate::daemon::ir::resolve_grok_session_transcript_path(session_id, cwd)
    }

    fn extract_native_ir_events(
        &self,
        path: &Path,
        session_id: &str,
    ) -> (Vec<crate::daemon::ir::IrEvent>, usize) {
        crate::daemon::ir::extract_grok_ir_events(path, session_id)
    }

    fn max_input_tokens(&self, _model: Option<&str>) -> u64 {
        256_000
    }
}

static AGY_ADAPTER: AgyEngineAdapter = AgyEngineAdapter;
static CODEX_ADAPTER: CodexEngineAdapter = CodexEngineAdapter;
static GROK_ADAPTER: GrokEngineAdapter = GrokEngineAdapter;
static ALL_ADAPTERS: [&'static dyn EngineAdapter; 3] =
    [&AGY_ADAPTER, &CODEX_ADAPTER, &GROK_ADAPTER];

pub fn adapter_for(engine: ActiveEngine) -> &'static dyn EngineAdapter {
    match engine {
        ActiveEngine::Agy => &AGY_ADAPTER,
        ActiveEngine::Codex => &CODEX_ADAPTER,
        ActiveEngine::Grok => &GROK_ADAPTER,
    }
}

pub fn all_engine_adapters() -> &'static [&'static dyn EngineAdapter] {
    &ALL_ADAPTERS
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        daemon::clone::PLACEHOLDER_AGY_CONV_ID, daemon::engine_capabilities::capabilities_for,
    };
    use std::{num::NonZeroU64 as Id, path::PathBuf};

    fn sample_agy_runtime(conversation: &str, transport: TransportMode) -> DaemonRuntimeSpec {
        DaemonRuntimeSpec::Agy {
            executable: PathBuf::from("/usr/bin/true"),
            conversation: conversation.to_owned(),
            profile: Id::new(1).unwrap(),
            worker: Id::new(2).unwrap(),
            models: Vec::new(),
            cwd: PathBuf::from("/tmp"),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            transport,
        }
    }

    fn sample_codex_runtime(
        session_id: Option<&str>,
        transport: TransportMode,
    ) -> DaemonRuntimeSpec {
        DaemonRuntimeSpec::Codex {
            executable: PathBuf::from("/usr/bin/true"),
            codex_home: PathBuf::from("/tmp"),
            model: DEFAULT_CODEX_MODEL.to_owned(),
            effort: DEFAULT_CODEX_EFFORT.to_owned(),
            fast: false,
            cwd: PathBuf::from("/tmp"),
            session_id: session_id.map(str::to_owned),
            transport,
        }
    }

    #[test]
    fn registry_covers_all_engines_and_matches_capabilities() {
        let all = all_engine_adapters();
        assert_eq!(all.len(), 3);
        for adapter in all {
            assert_eq!(adapter_for(adapter.engine()).id(), adapter.id());
            assert_eq!(adapter.display_name(), adapter.engine().display_name());
            assert_eq!(adapter.icon(), adapter.engine().icon());
            assert_eq!(adapter.render_engine(), adapter.engine().render_engine());
            assert_eq!(adapter.runtime_kind(), adapter.engine().runtime_kind());
            for t in [TransportMode::OneShot, TransportMode::Persistent] {
                assert_eq!(
                    adapter.capabilities(t),
                    capabilities_for(adapter.runtime_kind(), t)
                );
            }
            assert!(!adapter.default_model().is_empty());
            assert!(!adapter.default_effort().is_empty());
            assert!(!adapter.model_placeholder(Locale::En).is_empty());
            assert!(!adapter.model_placeholder(Locale::ZhCn).is_empty());
            assert!(!adapter.runtime_badge(false, Locale::En).is_empty());
            assert!(!adapter.runtime_badge(true, Locale::ZhCn).is_empty());
        }
    }

    #[test]
    fn adapters_validate_models_and_extract_sessions_and_transport() {
        let agy = adapter_for(ActiveEngine::Agy);
        let codex = adapter_for(ActiveEngine::Codex);
        let grok = adapter_for(ActiveEngine::Grok);

        assert!(agy.validate_model_name("gemini-4-neon-high").is_ok());
        assert_eq!(agy.validate_model_name("-bad"), Err("invalid_model"));
        assert!(codex.validate_model_name("gpt-6.3-astra").is_ok());
        assert_eq!(codex.validate_model_name(""), Err("invalid_model"));
        assert!(grok.validate_model_name("grok-4.7").is_ok());
        assert_eq!(
            grok.validate_model_name("claude-opus-5-5"),
            Err("grok_model_not_allowed")
        );

        let agy_rt = sample_agy_runtime("agy-123", TransportMode::Persistent);
        let agy_placeholder = sample_agy_runtime(PLACEHOLDER_AGY_CONV_ID, TransportMode::OneShot);
        let codex_rt = sample_codex_runtime(Some("cx-456"), TransportMode::Persistent);

        assert_eq!(agy.configured_session_id(&agy_rt), Some("agy-123"));
        assert_eq!(agy.configured_session_id(&agy_placeholder), None);
        assert_eq!(agy.configured_session_id(&codex_rt), None);
        assert_eq!(agy.configured_transport(&agy_rt), TransportMode::Persistent);
        assert_eq!(agy.configured_transport(&codex_rt), TransportMode::OneShot);

        assert_eq!(codex.configured_session_id(&codex_rt), Some("cx-456"));
        assert_eq!(codex.configured_session_id(&agy_rt), None);
        assert_eq!(
            codex.configured_transport(&codex_rt),
            TransportMode::Persistent
        );
        assert_eq!(codex.configured_transport(&agy_rt), TransportMode::OneShot);

        assert_eq!(grok.configured_session_id(&codex_rt), None);
        assert_eq!(grok.configured_transport(&codex_rt), TransportMode::OneShot);

        assert_eq!(
            codex.quota_pool_for_model("gpt-6.3-astra"),
            QuotaPool::Codex
        );
        assert_eq!(grok.quota_pool_for_model("grok-4.7"), QuotaPool::Grok);
        assert_eq!(
            agy.quota_pool_for_model("gemini-4-neon-high"),
            QuotaPool::Gemini
        );
    }
}
