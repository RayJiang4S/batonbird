//! Unified multi-engine runtime adapters for headless lanes (AGY, Codex, Grok Build)
//! plus bounded cross-engine handoff memory stored under `<state_dir>/handoff/`.
pub mod adapter;
pub mod codex;
pub mod grok;
pub mod handoff;

pub use adapter::{EngineAdapter, adapter_for, all_engine_adapters};
pub use codex::{
    CodexTurnSpec, DEFAULT_CODEX_EFFORT, DEFAULT_CODEX_MODEL, build_codex_args, parse_codex_stream,
    resolve_codex_executable, run_codex_turn,
};
pub use grok::{
    DEFAULT_GROK_EFFORT, DEFAULT_GROK_MODEL, GrokTurnSpec, build_grok_args, parse_grok_stream,
    resolve_grok_executable, run_grok_turn,
};
pub use handoff::{
    HandoffContext, HandoffMemoryStore, HandoffTurn, build_handoff_prompt,
    build_handoff_prompt_with_context, consume_handoff_summary, extract_transcript_ir,
    format_exported_ir_markdown, record_handoff_turn, resolve_source_transcript_path,
};

use crate::presentation::RenderEngine;
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
};

const MAX_OUTPUT_FILE_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActiveEngine {
    #[default]
    Agy,
    Codex,
    Grok,
}

impl ActiveEngine {
    pub fn as_str(self) -> &'static str {
        self.adapter().id()
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "agy" | "antigravity" => Some(Self::Agy),
            "codex" => Some(Self::Codex),
            "grok" => Some(Self::Grok),
            _ => None,
        }
    }

    pub fn display_name(self) -> &'static str {
        self.adapter().display_name()
    }

    pub fn icon(self) -> &'static str {
        self.adapter().icon()
    }

    pub fn render_engine(self) -> RenderEngine {
        self.adapter().render_engine()
    }

    pub const fn runtime_kind(self) -> super::engine_capabilities::EngineRuntimeKind {
        match self {
            Self::Agy => super::engine_capabilities::EngineRuntimeKind::AgyHeadless,
            Self::Codex => super::engine_capabilities::EngineRuntimeKind::CodexHeadless,
            Self::Grok => super::engine_capabilities::EngineRuntimeKind::GrokHeadless,
        }
    }

    pub const fn capabilities(
        self,
        transport: crate::daemon_config::TransportMode,
    ) -> super::engine_capabilities::EngineCapabilities {
        super::engine_capabilities::capabilities_for(self.runtime_kind(), transport)
    }

    pub fn adapter(self) -> &'static dyn EngineAdapter {
        adapter::adapter_for(self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineTurnOutput {
    pub text: String,
    pub session_id: Option<String>,
}

#[derive(Debug, Default)]
pub struct ParsedStreamOutcome {
    pub session_id: Option<String>,
    pub last_message: Option<String>,
    pub failed: bool,
    pub turn_completed: bool,
}

pub(super) struct TempFileGuard(pub(super) PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

pub(super) fn generate_uuid_v4() -> String {
    let mut bytes = [0u8; 16];
    if SystemRandom::new().fill(&mut bytes).is_err() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(1);
        bytes[..8].copy_from_slice(&nanos.to_le_bytes()[..8]);
        bytes[8..12].copy_from_slice(&std::process::id().to_le_bytes());
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

pub(super) fn read_nonempty_output_file(path: &Path) -> Option<String> {
    let meta = fs::metadata(path).ok()?;
    if meta.len() == 0 || meta.len() > MAX_OUTPUT_FILE_BYTES {
        return None;
    }
    let content = fs::read_to_string(path).ok()?;
    let trimmed = content.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

pub(super) fn extract_text_from_item(item: &Value) -> Option<String> {
    if let Some(s) = item["text"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(s.to_owned());
    }
    let parts = item["content"].as_array()?;
    let joined: String = parts
        .iter()
        .filter(|p| p["type"].as_str() == Some("text") || p["type"].as_str() == Some("output_text"))
        .filter_map(|p| p["text"].as_str())
        .collect();
    let trimmed = joined.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}
