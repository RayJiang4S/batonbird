//! Declarative capability contract across supported AI engine runtimes.
//!
//! Public UI, slash command gating, and lifecycle handlers consult
//! [`EngineCapabilities`] instead of hardcoding engine-name conditionals.
use crate::daemon_config::TransportMode;
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilitySupport {
    /// Supported natively by the underlying runtime.
    Native,
    /// Provided through a BatonBird-managed fallback or adapter wrapper.
    Compensated,
    /// Not supported on this runtime; callers must degrade cleanly.
    Unsupported,
}

impl CapabilitySupport {
    pub const fn is_available(self) -> bool {
        !matches!(self, Self::Unsupported)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Compensated => "compensated",
            Self::Unsupported => "unsupported",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactCapability {
    Unsupported,
    Native,
    NativeWithFocus,
}

impl CompactCapability {
    pub const fn is_supported(self) -> bool {
        !matches!(self, Self::Unsupported)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unsupported => "unsupported",
            Self::Native => "native",
            Self::NativeWithFocus => "native_with_focus",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EngineRuntimeKind {
    AgyHeadless,
    AgyDesktop,
    CodexHeadless,
    GrokHeadless,
}

impl EngineRuntimeKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AgyHeadless => "agy_headless",
            Self::AgyDesktop => "agy_desktop",
            Self::CodexHeadless => "codex_headless",
            Self::GrokHeadless => "grok_headless",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EngineCmdSpec {
    pub name: &'static str,
    pub requires_prompt: bool,
    pub desc_en: &'static str,
    pub desc_zh: &'static str,
}

pub const AGY_CMDS: &[EngineCmdSpec] = &[
    EngineCmdSpec {
        name: "goal",
        requires_prompt: true,
        desc_en: "goal — Deep goal-driven execution (prompt required)",
        desc_zh: "goal — 长程目标模式（需填写说明）",
    },
    EngineCmdSpec {
        name: "plan",
        requires_prompt: true,
        desc_en: "plan — Draft a plan before executing (prompt required)",
        desc_zh: "plan — 先规划再执行（需填写说明）",
    },
    EngineCmdSpec {
        name: "grill-me",
        requires_prompt: true,
        desc_en: "grill-me — Interactive design interview (prompt required)",
        desc_zh: "grill-me — 交互式追问对齐方案（需填写说明）",
    },
    EngineCmdSpec {
        name: "boost",
        requires_prompt: true,
        desc_en: "boost — Deep reasoning and verification (prompt required)",
        desc_zh: "boost — 深度思考与严谨验证（需填写说明）",
    },
    EngineCmdSpec {
        name: "learn",
        requires_prompt: false,
        desc_en: "learn — Persist lessons for future tasks",
        desc_zh: "learn — 沉淀经验供后续任务复用",
    },
];

pub const CODEX_CMDS: &[EngineCmdSpec] = &[
    EngineCmdSpec {
        name: "review",
        requires_prompt: false,
        desc_en: "review — Native code review (uncommitted changes or custom instructions)",
        desc_zh: "review — 原生代码审查（默认审未提交改动）",
    },
    EngineCmdSpec {
        name: "plan",
        requires_prompt: true,
        desc_en: "plan — Native collaborationMode plan (prompt required)",
        desc_zh: "plan — 原生规划模式（需填写说明）",
    },
];

const EFFORTS_FOUR: &[&str] = &["low", "medium", "high", "xhigh"];
const EFFORTS_THREE: &[&str] = &["low", "medium", "high"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EngineCapabilities {
    pub kind: EngineRuntimeKind,
    pub persistent_session: CapabilitySupport,
    pub mid_turn_steer: CapabilitySupport,
    pub live_trace: CapabilitySupport,
    pub narration_filter: CapabilitySupport,
    pub model_switch: CapabilitySupport,
    pub effort_levels: &'static [&'static str],
    pub fast_mode: CapabilitySupport,
    pub compact: CompactCapability,
    pub native_commands: &'static [EngineCmdSpec],
    pub session_fork: CapabilitySupport,
    pub session_rotate: CapabilitySupport,
    pub context_tokens: CapabilitySupport,
    pub quota_readout: CapabilitySupport,
    pub delayed_wake: CapabilitySupport,
    pub desktop_bridge: CapabilitySupport,
}

impl EngineCapabilities {
    pub const fn supports_compact(&self) -> bool {
        self.compact.is_supported()
    }

    pub const fn supports_cmd(&self) -> bool {
        !self.native_commands.is_empty()
    }

    pub const fn supports_fast(&self) -> bool {
        self.fast_mode.is_available()
    }

    pub const fn supports_fork(&self) -> bool {
        self.session_fork.is_available()
    }

    pub const fn supports_model_switch(&self) -> bool {
        self.model_switch.is_available()
    }

    pub fn supports_effort(&self, eff: &str) -> bool {
        let low = eff.trim().to_ascii_lowercase();
        self.effort_levels.contains(&low.as_str())
    }

    pub fn to_summary_json(&self) -> Value {
        let cmd_names: Vec<&str> = self.native_commands.iter().map(|c| c.name).collect();
        json!({
            "kind": self.kind.as_str(),
            "persistent_session": self.persistent_session.as_str(),
            "mid_turn_steer": self.mid_turn_steer.as_str(),
            "live_trace": self.live_trace.as_str(),
            "narration_filter": self.narration_filter.as_str(),
            "model_switch": self.model_switch.as_str(),
            "effort_levels": self.effort_levels,
            "fast_mode": self.fast_mode.as_str(),
            "compact": self.compact.as_str(),
            "native_commands": cmd_names,
            "session_fork": self.session_fork.as_str(),
            "session_rotate": self.session_rotate.as_str(),
            "context_tokens": self.context_tokens.as_str(),
            "quota_readout": self.quota_readout.as_str(),
            "delayed_wake": self.delayed_wake.as_str(),
            "desktop_bridge": self.desktop_bridge.as_str(),
        })
    }
}

pub const fn capabilities_for(
    kind: EngineRuntimeKind,
    transport: TransportMode,
) -> EngineCapabilities {
    let is_persistent = matches!(transport, TransportMode::Persistent);
    match kind {
        EngineRuntimeKind::AgyHeadless => EngineCapabilities {
            kind,
            persistent_session: CapabilitySupport::Native,
            mid_turn_steer: if is_persistent {
                CapabilitySupport::Native
            } else {
                CapabilitySupport::Compensated
            },
            live_trace: CapabilitySupport::Native,
            narration_filter: if is_persistent {
                CapabilitySupport::Compensated
            } else {
                CapabilitySupport::Native
            },
            model_switch: CapabilitySupport::Native,
            effort_levels: EFFORTS_FOUR,
            fast_mode: CapabilitySupport::Unsupported,
            compact: CompactCapability::NativeWithFocus,
            native_commands: AGY_CMDS,
            session_fork: if is_persistent {
                CapabilitySupport::Native
            } else {
                CapabilitySupport::Unsupported
            },
            session_rotate: CapabilitySupport::Native,
            context_tokens: CapabilitySupport::Native,
            quota_readout: CapabilitySupport::Native,
            delayed_wake: CapabilitySupport::Compensated,
            desktop_bridge: CapabilitySupport::Unsupported,
        },
        EngineRuntimeKind::AgyDesktop => EngineCapabilities {
            kind,
            persistent_session: CapabilitySupport::Native,
            mid_turn_steer: CapabilitySupport::Native,
            live_trace: CapabilitySupport::Native,
            narration_filter: CapabilitySupport::Native,
            model_switch: CapabilitySupport::Compensated,
            effort_levels: EFFORTS_FOUR,
            fast_mode: CapabilitySupport::Unsupported,
            compact: CompactCapability::Unsupported,
            native_commands: &[],
            session_fork: CapabilitySupport::Unsupported,
            session_rotate: CapabilitySupport::Native,
            context_tokens: CapabilitySupport::Native,
            quota_readout: CapabilitySupport::Native,
            delayed_wake: CapabilitySupport::Native,
            desktop_bridge: CapabilitySupport::Native,
        },
        EngineRuntimeKind::CodexHeadless => EngineCapabilities {
            kind,
            persistent_session: CapabilitySupport::Native,
            mid_turn_steer: if is_persistent {
                CapabilitySupport::Native
            } else {
                CapabilitySupport::Compensated
            },
            live_trace: CapabilitySupport::Native,
            narration_filter: CapabilitySupport::Native,
            model_switch: CapabilitySupport::Native,
            effort_levels: EFFORTS_FOUR,
            fast_mode: CapabilitySupport::Native,
            compact: if is_persistent {
                CompactCapability::Native
            } else {
                CompactCapability::Unsupported
            },
            native_commands: if is_persistent { CODEX_CMDS } else { &[] },
            session_fork: CapabilitySupport::Native,
            session_rotate: CapabilitySupport::Native,
            context_tokens: CapabilitySupport::Native,
            quota_readout: CapabilitySupport::Native,
            delayed_wake: CapabilitySupport::Compensated,
            desktop_bridge: CapabilitySupport::Unsupported,
        },
        EngineRuntimeKind::GrokHeadless => EngineCapabilities {
            kind,
            persistent_session: CapabilitySupport::Unsupported,
            mid_turn_steer: CapabilitySupport::Compensated,
            live_trace: CapabilitySupport::Compensated,
            narration_filter: CapabilitySupport::Native,
            model_switch: CapabilitySupport::Native,
            effort_levels: EFFORTS_THREE,
            fast_mode: CapabilitySupport::Unsupported,
            compact: CompactCapability::Unsupported,
            native_commands: &[],
            session_fork: CapabilitySupport::Unsupported,
            session_rotate: CapabilitySupport::Compensated,
            context_tokens: CapabilitySupport::Unsupported,
            quota_readout: CapabilitySupport::Compensated,
            delayed_wake: CapabilitySupport::Compensated,
            desktop_bridge: CapabilitySupport::Unsupported,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capability_matrix_matches_live_engine_contracts() {
        let agy_p = capabilities_for(EngineRuntimeKind::AgyHeadless, TransportMode::Persistent);
        assert_eq!(agy_p.compact, CompactCapability::NativeWithFocus);
        assert!(agy_p.supports_compact());
        assert!(agy_p.supports_cmd());
        assert_eq!(agy_p.native_commands.len(), 5);
        assert!(agy_p.supports_fork());
        assert!(!agy_p.supports_fast());
        assert!(agy_p.supports_effort("xhigh"));
        assert_eq!(agy_p.narration_filter, CapabilitySupport::Compensated);
        assert_eq!(agy_p.desktop_bridge, CapabilitySupport::Unsupported);

        let agy_o = capabilities_for(EngineRuntimeKind::AgyHeadless, TransportMode::OneShot);
        assert!(agy_o.supports_compact());
        assert!(agy_o.supports_cmd());
        assert!(!agy_o.supports_fork());
        assert_eq!(agy_o.mid_turn_steer, CapabilitySupport::Compensated);
        assert_eq!(agy_o.narration_filter, CapabilitySupport::Native);

        let desktop = capabilities_for(EngineRuntimeKind::AgyDesktop, TransportMode::OneShot);
        assert!(desktop.supports_model_switch());
        assert_eq!(desktop.model_switch, CapabilitySupport::Compensated);
        assert!(!desktop.supports_compact());
        assert!(!desktop.supports_cmd());
        assert!(!desktop.supports_fork());
        assert_eq!(desktop.desktop_bridge, CapabilitySupport::Native);
        assert_eq!(desktop.delayed_wake, CapabilitySupport::Native);
        assert_eq!(desktop.session_rotate, CapabilitySupport::Native);

        let codex_p = capabilities_for(EngineRuntimeKind::CodexHeadless, TransportMode::Persistent);
        assert_eq!(codex_p.compact, CompactCapability::Native);
        assert!(codex_p.supports_cmd());
        assert_eq!(codex_p.native_commands.len(), 2);
        assert!(codex_p.supports_fast());
        assert!(codex_p.supports_fork());
        assert!(codex_p.supports_effort("xhigh"));

        let codex_o = capabilities_for(EngineRuntimeKind::CodexHeadless, TransportMode::OneShot);
        assert!(!codex_o.supports_compact());
        assert!(!codex_o.supports_cmd());
        assert!(codex_o.supports_fork());
        assert!(codex_o.supports_fast());

        let grok = capabilities_for(EngineRuntimeKind::GrokHeadless, TransportMode::OneShot);
        assert!(!grok.supports_compact());
        assert!(!grok.supports_cmd());
        assert!(!grok.supports_fork());
        assert!(!grok.supports_fast());
        assert!(grok.supports_model_switch());
        assert!(grok.supports_effort("high"));
        assert!(!grok.supports_effort("xhigh"));
        assert_eq!(grok.persistent_session, CapabilitySupport::Unsupported);
        assert_eq!(grok.session_rotate, CapabilitySupport::Compensated);
        assert_eq!(grok.quota_readout, CapabilitySupport::Compensated);

        let summary = codex_p.to_summary_json();
        assert_eq!(summary["kind"], "codex_headless");
        assert_eq!(summary["fast_mode"], "native");
        assert_eq!(summary["native_commands"], json!(["review", "plan"]));
    }
}
