//! AGY model selection and argument preparation for resumed root conversations.
//! Pure preparation: no credentials, execution permission, process launch, or
//! settings file edits.
pub mod stream;
use crate::private_root::{Engine, Grant, Root};
use serde_json::{Value, json};

pub const MODEL: &str = "gemini-pro-orchestrator-neon";
pub const PLANNER: &str = "gemini-4-neon-high";
pub const CARBON_ORCHESTRATOR: &str = "gemini-pro-orchestrator";
pub const CARBON_PLANNER: &str = "gemini-4-carbon-high";

/// Curated allowlist of AGY models across Gemini (orchestrator + direct) and Claude pools.
pub const AGY_ALLOWED_MODELS: &[&str] = &[
    "gemini-pro-orchestrator-neon",
    "gemini-pro-orchestrator",
    "gemini-4-neon-high",
    "gemini-4-neon-xhigh",
    "gemini-4-neon-medium",
    "gemini-4-neon-low",
    "gemini-4-carbon-high",
    "gemini-4-carbon-medium",
    "gemini-4-carbon-low",
    "gemini-helium-high",
    "gemini-helium-xhigh",
    "gemini-helium-medium",
    "gemini-helium-low",
    "gemini-4-hydrogen-high",
    "gemini-4-hydrogen-xhigh",
    "gemini-4-hydrogen-medium",
    "gemini-4-hydrogen-low",
    "claude-opus-5-5-high",
    "claude-opus-5-5-medium",
    "claude-opus-5-5-low",
    "claude-sonnet-5-5-high",
    "claude-sonnet-5-5-medium",
    "claude-sonnet-5-5-low",
];

pub const VALID_EFFORTS: &[&str] = &["none", "low", "medium", "high", "xhigh", "max"];

pub fn is_allowed_agy_model(model: &str) -> bool {
    AGY_ALLOWED_MODELS.contains(&model)
}

/// Strict allowlist check for Antigravity Desktop `--as-user --model=<id>`.
/// Rejects tier aliases (`pro`/`flash`/`flash_lite`), internal tiered IDs
/// (`*-tiered-*`), control/whitespace characters, and unknown model IDs
/// (which `agentapi` would otherwise accept with rc=0 and silently downgrade).
pub fn is_valid_desktop_model(model: &str) -> bool {
    !model.is_empty()
        && !model.starts_with('-')
        && !model.chars().any(|c| c.is_control() || c.is_whitespace())
        && is_allowed_agy_model(model)
}

pub fn resolve_agy_model_alias(input: &str) -> Option<&'static str> {
    let trimmed = input.trim();
    match trimmed {
        "neon" => Some(MODEL),
        "carbon" => Some(CARBON_ORCHESTRATOR),
        "claude-opus-5-5" => Some("claude-opus-5-5-high"),
        "claude-sonnet-5-5" => Some("claude-sonnet-5-5-high"),
        other => AGY_ALLOWED_MODELS.iter().copied().find(|m| *m == other),
    }
}

pub fn is_agy_orchestrator(model: &str) -> bool {
    matches!(model, MODEL | CARBON_ORCHESTRATOR)
}

pub fn default_planner_for_agy_model(model: &str) -> Option<&'static str> {
    match model {
        MODEL => Some(PLANNER),
        CARBON_ORCHESTRATOR => Some(CARBON_PLANNER),
        _ => None,
    }
}

pub fn is_valid_effort(effort: &str) -> bool {
    VALID_EFFORTS.contains(&effort)
}

/// Strictly allow only `grok-*` model IDs with safe characters to prevent
/// accidental switching onto third-party billed models.
pub fn is_allowed_grok_model(model: &str) -> bool {
    let Some(suffix) = model.strip_prefix("grok-") else {
        return false;
    };
    !suffix.is_empty()
        && model.len() <= 64
        && suffix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[derive(Clone, Debug)]
struct Selection {
    grant: Grant,
    profile: u64,
    model: String,
    planner: Option<String>,
    effort: Option<String>,
}

impl Selection {
    fn prepare(
        grant: Grant,
        profile: u64,
        current: Root,
        available: &[&str],
        allowed: &[&str],
    ) -> Option<Self> {
        Self::prepare_selected(
            grant,
            profile,
            current,
            MODEL,
            Some(PLANNER),
            None,
            available,
            allowed,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn prepare_selected(
        grant: Grant,
        profile: u64,
        current: Root,
        model: &str,
        planner: Option<&str>,
        effort: Option<&str>,
        available: &[&str],
        allowed: &[&str],
    ) -> Option<Self> {
        if grant.engine != Engine::Antigravity
            || !grant.still_bound(current)
            || profile == 0
            || model.is_empty()
            || model.starts_with('-')
            || model.chars().any(char::is_control)
            || !available.contains(&model)
            || !allowed.contains(&model)
        {
            return None;
        }
        if is_agy_orchestrator(model) {
            let p = planner?;
            if p.is_empty()
                || p.starts_with('-')
                || p.chars().any(char::is_control)
                || !available.contains(&p)
                || !allowed.contains(&p)
            {
                return None;
            }
        } else if planner.is_some() {
            return None;
        }
        if let Some(e) = effort
            && !is_valid_effort(e)
        {
            return None;
        }
        Some(Self {
            grant,
            profile,
            model: model.to_owned(),
            planner: planner.map(str::to_owned),
            effort: effort.map(str::to_owned),
        })
    }

    /// Return only the model portion of argv. The execution adapter supplies
    /// validated session settings and independently authorizes every launch.
    /// Never override an existing planner or opt the caller into extra credits.
    fn model_args(&self, current: Root, profile: u64, mut settings: Value) -> Option<[String; 4]> {
        if profile != self.profile || !self.grant.still_bound(current) {
            return None;
        }
        let opts = settings.as_object_mut()?;
        if opts.get("useG1Credits") != Some(&Value::Bool(false)) {
            return None;
        }
        if let Some(expected_planner) = self.planner.as_deref() {
            let orchestration = opts
                .entry("orchestrator")
                .or_insert_with(|| json!({}))
                .as_object_mut()?;
            let planner = orchestration
                .entry("planner")
                .or_insert_with(|| json!(expected_planner));
            if planner.as_str() != Some(expected_planner) {
                return None;
            }
        }
        Some([
            "--model".into(),
            self.model.clone(),
            "--settings".into(),
            settings.to_string(),
        ])
    }
}

/// Trusted snapshot of the *target* AGY route. The profile must cover
/// account, workspace and launch policy.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RootRoute<'a> {
    pub grant: Grant,
    pub profile: u64,
    pub conversation: &'a str,
}

/// Resume only. No prompt or host permissions are supplied by this argument builder.
pub struct NeonRoot<'a> {
    route: RootRoute<'a>,
    selection: Selection,
}

impl<'a> NeonRoot<'a> {
    pub(crate) fn valid_id(id: &str) -> bool {
        id.len() == 36
            && id.bytes().enumerate().all(|(pos, byte)| match pos {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase(),
            })
            && id.bytes().any(|b| b != b'0' && b != b'-')
    }

    pub fn prepare(
        route: RootRoute<'a>,
        current: Root,
        available: &[&str],
        allowed: &[&str],
    ) -> Option<Self> {
        if !Self::valid_id(route.conversation) {
            return None;
        }
        Some(Self {
            route,
            selection: Selection::prepare(route.grant, route.profile, current, available, allowed)?,
        })
    }

    pub fn prepare_selected(
        route: RootRoute<'a>,
        current: Root,
        model: &str,
        planner: Option<&str>,
        effort: Option<&str>,
        available: &[&str],
        allowed: &[&str],
    ) -> Option<Self> {
        if !Self::valid_id(route.conversation) {
            return None;
        }
        Some(Self {
            route,
            selection: Selection::prepare_selected(
                route.grant,
                route.profile,
                current,
                model,
                planner,
                effort,
                available,
                allowed,
            )?,
        })
    }

    pub fn expected_model(&self) -> &str {
        &self.selection.model
    }

    /// Recheck the route before launch and on the init event before
    /// accepting any output. A changed session must never trigger a retry.
    pub fn matches(&self, current: Root, observed: RootRoute<'_>) -> bool {
        observed == self.route && self.route.grant.still_bound(current)
    }

    pub fn resume_args(&self, current: Root, observed: RootRoute<'_>) -> Option<[String; 8]> {
        if !self.matches(current, observed) || self.selection.effort.is_some() {
            return None;
        }
        let [model_flag, model, settings_flag, settings] =
            self.selection
                .model_args(current, observed.profile, json!({"useG1Credits":false}))?;
        Some([
            model_flag,
            model,
            settings_flag,
            settings,
            "--output-format".into(),
            "stream-json".into(),
            "--conversation".into(),
            self.route.conversation.into(),
        ])
    }

    pub fn resume_argv(&self, current: Root, observed: RootRoute<'_>) -> Option<Vec<String>> {
        if !self.matches(current, observed) {
            return None;
        }
        let [model_flag, model, settings_flag, settings] =
            self.selection
                .model_args(current, observed.profile, json!({"useG1Credits":false}))?;
        let mut args = vec![model_flag, model, settings_flag, settings];
        if let Some(effort) = &self.selection.effort {
            args.push("--effort".into());
            args.push(effort.clone());
        }
        args.extend([
            "--output-format".into(),
            "stream-json".into(),
            "--conversation".into(),
            self.route.conversation.into(),
        ]);
        Some(args)
    }

    /// Build argv for starting a brand-new isolated AGY conversation (omits `--conversation`).
    pub fn start_argv(&self, current: Root, observed: RootRoute<'_>) -> Option<Vec<String>> {
        if !self.matches(current, observed) {
            return None;
        }
        let [model_flag, model, settings_flag, settings] =
            self.selection
                .model_args(current, observed.profile, json!({"useG1Credits":false}))?;
        let mut args = vec![model_flag, model, settings_flag, settings];
        if let Some(effort) = &self.selection.effort {
            args.push("--effort".into());
            args.push(effort.clone());
        }
        args.extend(["--output-format".into(), "stream-json".into()]);
        Some(args)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOTH: &[&str] = &[MODEL, PLANNER];

    fn route() -> (RootRoute<'static>, Root) {
        let grant = Grant {
            owner: 1,
            guild: 2,
            parent: 3,
            channel: 4,
            engine: Engine::Antigravity,
            worker: 5,
            version: 6,
        };
        let root = Root {
            grant: Some(grant),
            enabled: true,
            unique: true,
            owner_only: true,
            inherits_threads: true,
            isolated: true,
            worker_enabled: true,
        };
        (
            RootRoute {
                grant,
                profile: 11,
                conversation: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            },
            root,
        )
    }

    #[test]
    fn no_fallback_when_either_model_is_missing_and_reject_conflicts() {
        let (bound, root) = route();
        let sel = Selection::prepare(bound.grant, bound.profile, root, BOTH, BOTH).unwrap();
        let base = json!({"enableTerminalSandbox":true,"useG1Credits":false});
        let args = sel.model_args(root, 11, base).unwrap();
        assert_eq!(args[..3], ["--model", MODEL, "--settings"]);
        let parsed: Value = serde_json::from_str(&args[3]).unwrap();
        assert_eq!(
            parsed,
            json!({"enableTerminalSandbox":true,"useG1Credits":false,"orchestrator":{"planner":PLANNER}})
        );
        assert!(
            sel.model_args(root, 12, json!({"useG1Credits":false}))
                .is_none()
        );
        assert!(
            sel.model_args(
                Root {
                    owner_only: false,
                    ..root
                },
                11,
                json!({"useG1Credits":false}),
            )
            .is_none()
        );
        for invalid in [
            json!({}),
            json!({"useG1Credits":true}),
            json!({"useG1Credits":false,"orchestrator":false}),
            json!({"useG1Credits":false,"orchestrator":{"planner":"other"}}),
        ] {
            assert!(sel.model_args(root, 11, invalid).is_none());
        }
    }

    #[test]
    fn root_resume_keeps_the_exact_conversation_and_neon_high() {
        let (bound, root) = route();
        let plan = NeonRoot::prepare(bound, root, BOTH, BOTH).unwrap();
        let args = plan.resume_args(root, bound).unwrap();
        assert_eq!(args[..3], ["--model", MODEL, "--settings"]);
        assert_eq!(
            serde_json::from_str::<Value>(&args[3]).unwrap(),
            json!({"useG1Credits":false,"orchestrator":{"planner":PLANNER}})
        );
        assert_eq!(
            args[4..],
            [
                "--output-format",
                "stream-json",
                "--conversation",
                bound.conversation
            ]
        );
    }

    #[test]
    fn missing_target_or_planner_never_opens_a_fresh_conversation() {
        let (bound, root) = route();
        for conversation in [
            "",
            "--continue",
            "00000000-0000-0000-0000-000000000000",
            "aaaaaaa-aaaaa-4aaa-8aaa-aaaaaaaaaaaa",
        ] {
            assert!(
                NeonRoot::prepare(
                    RootRoute {
                        conversation,
                        ..bound
                    },
                    root,
                    BOTH,
                    BOTH
                )
                .is_none()
            );
        }
        assert!(NeonRoot::prepare(bound, root, &[MODEL], BOTH).is_none());
        assert!(NeonRoot::prepare(bound, root, BOTH, &[MODEL]).is_none());
        let grant = Grant {
            engine: Engine::Codex,
            ..bound.grant
        };
        assert!(
            NeonRoot::prepare(
                RootRoute { grant, ..bound },
                Root {
                    grant: Some(grant),
                    ..root
                },
                BOTH,
                BOTH
            )
            .is_none()
        );
    }

    #[test]
    fn changed_root_or_session_blocks_launch_and_result() {
        let (bound, root) = route();
        let plan = NeonRoot::prepare(bound, root, BOTH, BOTH).unwrap();
        let other = RootRoute {
            grant: Grant {
                channel: 44,
                ..bound.grant
            },
            ..bound
        };
        for (current, observed) in [
            (
                Root {
                    isolated: false,
                    ..root
                },
                bound,
            ),
            (
                Root {
                    grant: Some(other.grant),
                    ..root
                },
                other,
            ),
            (
                root,
                RootRoute {
                    profile: 12,
                    ..bound
                },
            ),
            (
                root,
                RootRoute {
                    conversation: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
                    ..bound
                },
            ),
        ] {
            assert!(plan.resume_args(current, observed).is_none());
            assert!(!plan.matches(current, observed));
        }
    }

    #[test]
    fn native_stream_keeps_public_deltas_and_final_text_separate() {
        let (to, root) = route();
        let plan = NeonRoot::prepare(to, root, BOTH, BOTH).unwrap();
        let id = to.conversation;
        let mut records = vec![
            json!({"event":"init","conversation_id":id,"init":{"model":MODEL,"tools":[],"cwd":"sample"}}),
            json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":0,"step_type":"user_input","text_delta":"echo"}}),
            json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":1,"step_type":"system_message","text_delta":"internal"}}),
            json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":2,"step_type":"agent_response","text_delta":"  Hello"}}),
            json!({"event":"result","result":{"conversation_id":id,"status":"SUCCESS","response":"  Hello\n world  "}}),
        ];
        let run = |rows: &[Value]| {
            let data = rows.iter().map(|v| format!("{v}\n")).collect::<String>();
            let mut events = Vec::new();
            let end = stream::normalize(
                data.as_bytes(),
                55,
                stream::Target::Resume(&plan, root, to),
                |event| {
                    events.push(event);
                    Ok(())
                },
            )?;
            Ok::<_, crate::turn_stream::Rejection>((events, end))
        };
        let (events, end) = run(&records).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1]["step_update"]["text_delta"], "  Hello");
        assert_eq!(end["result"]["text"], "  Hello\n world  ");
        assert_eq!(end["result"]["message"], 55);
        for (index, key) in [
            (0, "/conversation_id"),
            (2, "/step_update/conversation_id"),
            (4, "/result/conversation_id"),
            (4, "/result/status"),
        ] {
            let mut bad = records.clone();
            *bad[index].pointer_mut(key).unwrap() = json!("other");
            assert!(run(&bad).is_err());
        }
        assert!(run(&records[..4]).is_err());
        records.push(records[4].clone());
        assert!(run(&records).is_err());
    }

    #[test]
    fn normalize_with_activity_reports_non_response_steps() {
        let (to, root) = route();
        let plan = NeonRoot::prepare(to, root, BOTH, BOTH).unwrap();
        let id = to.conversation;
        let records = [
            json!({"event":"init","conversation_id":id,"init":{"model":MODEL,"tools":[],"cwd":"sample"}}),
            json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":0,"step_type":"thinking","text_delta":"hmm"}}),
            json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":1,"step_type":"tool_call","text_delta":""}}),
            json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":2,"step_type":"agent_response","text_delta":"ok"}}),
            json!({"event":"result","result":{"conversation_id":id,"status":"SUCCESS","response":"ok"}}),
        ];
        let data = records.iter().map(|v| format!("{v}\n")).collect::<String>();
        let mut events = Vec::new();
        let mut activities = Vec::new();
        let end = stream::normalize_with_activity(
            data.as_bytes(),
            7,
            stream::Target::Resume(&plan, root, to),
            |e| {
                events.push(e);
                Ok(())
            },
            |s| activities.push(s.to_owned()),
        )
        .unwrap();
        assert_eq!(activities, vec!["thinking", "tool_call", "agent_response"]);
        assert_eq!(events.len(), 2);
        assert_eq!(end["result"]["text"], "ok");
    }

    #[test]
    fn multi_step_agent_response_strips_intermediate_chatter() {
        let (to, root) = route();
        let plan = NeonRoot::prepare(to, root, BOTH, BOTH).unwrap();
        let id = to.conversation;
        let run = |response: &str, multi_chunk_final: bool| {
            let mut records = vec![
                json!({"event":"init","conversation_id":id,"init":{"model":MODEL,"tools":[],"cwd":"sample"}}),
                json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":0,"step_type":"agent_response","text_delta":"正在跑 clippy…"}}),
                json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":1,"step_type":"tool_call","text_delta":""}}),
                json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":2,"step_type":"agent_response","text_delta":"已通过，正在跑测试…"}}),
                json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":3,"step_type":"tool_call","text_delta":""}}),
            ];
            if multi_chunk_final {
                records.push(json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":4,"step_type":"agent_response","text_delta":"最终"}}));
                records.push(json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":4,"step_type":"agent_response","text_delta":"结论。"}}));
            } else {
                records.push(json!({"event":"step_update","step_update":{"conversation_id":id,"step_index":4,"step_type":"agent_response","text_delta":"最终结论。"}}));
            }
            records.push(json!({"event":"result","result":{"conversation_id":id,"status":"SUCCESS","response":response}}));
            let data = records.iter().map(|v| format!("{v}\n")).collect::<String>();
            let mut activities = Vec::new();
            let end = stream::normalize_with_activity(
                data.as_bytes(),
                9,
                stream::Target::Resume(&plan, root, to),
                |_| Ok(()),
                |s| activities.push(s.to_owned()),
            )
            .unwrap();
            (
                activities,
                end["result"]["text"].as_str().unwrap().to_owned(),
            )
        };

        let (acts, text) = run("正在跑 clippy…\n\n已通过，正在跑测试…\n\n最终结论。", false);
        assert_eq!(
            acts,
            vec![
                "agent_response",
                "tool_call",
                "agent_response",
                "tool_call",
                "agent_response"
            ]
        );
        assert_eq!(text, "最终结论。");

        // Single-newline concatenation.
        let (_, text) = run("正在跑 clippy…\n已通过，正在跑测试…\n最终结论。", true);
        assert_eq!(text, "最终结论。");

        // Already-clean upstream result stays exact.
        let (_, text) = run("最终结论。", true);
        assert_eq!(text, "最终结论。");
    }

    #[test]
    fn selected_claude_and_carbon_orchestrator_and_grok_allowlist() {
        let (to, root) = route();
        let claude = NeonRoot::prepare_selected(
            to,
            root,
            "claude-opus-5-5-high",
            None,
            Some("high"),
            AGY_ALLOWED_MODELS,
            AGY_ALLOWED_MODELS,
        )
        .unwrap();
        assert_eq!(claude.expected_model(), "claude-opus-5-5-high");
        let argv = claude.resume_argv(root, to).unwrap();
        assert_eq!(argv[..2], ["--model", "claude-opus-5-5-high"]);
        assert_eq!(
            serde_json::from_str::<Value>(&argv[3]).unwrap(),
            json!({"useG1Credits":false})
        );
        assert_eq!(argv[4..6], ["--effort", "high"]);

        // Stream init must match the selected Claude model.
        let id = to.conversation;
        let stream_rows = [
            json!({"event":"init","conversation_id":id,"init":{"model":"claude-opus-5-5-high","tools":[],"cwd":"sample"}}),
            json!({"event":"result","result":{"conversation_id":id,"status":"SUCCESS","response":"ok"}}),
        ];
        let data = stream_rows
            .iter()
            .map(|v| format!("{v}\n"))
            .collect::<String>();
        let mut init_seen = None;
        let end = stream::normalize(
            data.as_bytes(),
            12,
            stream::Target::Resume(&claude, root, to),
            |ev| {
                if ev["event"] == "init" {
                    init_seen = ev["init"]["model"].as_str().map(str::to_owned);
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(init_seen.as_deref(), Some("claude-opus-5-5-high"));
        assert_eq!(end["result"]["text"], "ok");

        // Carbon orchestrator requires planner and preserves useG1Credits:false.
        let carbon = NeonRoot::prepare_selected(
            to,
            root,
            CARBON_ORCHESTRATOR,
            Some(CARBON_PLANNER),
            None,
            AGY_ALLOWED_MODELS,
            AGY_ALLOWED_MODELS,
        )
        .unwrap();
        let c_argv = carbon.resume_argv(root, to).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&c_argv[3]).unwrap(),
            json!({"useG1Credits":false,"orchestrator":{"planner":CARBON_PLANNER}})
        );

        // Rejects planner on non-orchestrator, missing planner on orchestrator, bad effort, unknown model.
        assert!(
            NeonRoot::prepare_selected(
                to,
                root,
                "claude-sonnet-5-5-medium",
                Some(PLANNER),
                None,
                AGY_ALLOWED_MODELS,
                AGY_ALLOWED_MODELS,
            )
            .is_none()
        );
        assert!(
            NeonRoot::prepare_selected(
                to,
                root,
                CARBON_ORCHESTRATOR,
                None,
                None,
                AGY_ALLOWED_MODELS,
                AGY_ALLOWED_MODELS,
            )
            .is_none()
        );
        assert!(
            NeonRoot::prepare_selected(
                to,
                root,
                "claude-opus-5-5-high",
                None,
                Some("turbo"),
                AGY_ALLOWED_MODELS,
                AGY_ALLOWED_MODELS,
            )
            .is_none()
        );
        assert!(
            NeonRoot::prepare_selected(
                to,
                root,
                "gpt-5-expensive",
                None,
                None,
                AGY_ALLOWED_MODELS,
                AGY_ALLOWED_MODELS,
            )
            .is_none()
        );

        assert_eq!(
            resolve_agy_model_alias("claude-opus-5-5"),
            Some("claude-opus-5-5-high")
        );
        assert_eq!(
            resolve_agy_model_alias("claude-sonnet-5-5"),
            Some("claude-sonnet-5-5-high")
        );
        assert_eq!(resolve_agy_model_alias("neon"), Some(MODEL));
        assert_eq!(resolve_agy_model_alias("carbon"), Some(CARBON_ORCHESTRATOR));
        assert!(is_allowed_grok_model("grok-4.7"));
        assert!(is_allowed_grok_model("grok-4.7-build-fast"));
        assert!(!is_allowed_grok_model("claude-opus-5-5"));
        assert!(!is_allowed_grok_model("gpt-5"));
        assert!(!is_allowed_grok_model("grok-"));
        assert!(!is_allowed_grok_model("grok-4;rm"));
    }

    #[test]
    fn is_valid_desktop_model_accepts_exact_allowlist_and_rejects_aliases_or_tiered() {
        for ok in [
            "gemini-4-neon-high",
            "gemini-pro-orchestrator-neon",
            "gemini-4-carbon-high",
            "gemini-helium-high",
            "claude-opus-5-5-high",
        ] {
            assert!(is_valid_desktop_model(ok), "should accept {ok}");
        }
        for bad in [
            "pro",
            "flash",
            "flash_lite",
            "gemini-4-hydrogen-tiered-xhigh",
            "gemini-helium-tiered-xhigh",
            "nonexistent",
            "-bad",
            "",
            "gemini-4-neon-high\n",
        ] {
            assert!(!is_valid_desktop_model(bad), "should reject {bad:?}");
        }
    }

    #[test]
    fn start_argv_omits_conversation_and_captures_fresh_id() {
        let (to, root) = route();
        let plan =
            NeonRoot::prepare_selected(to, root, MODEL, Some(PLANNER), None, BOTH, BOTH).unwrap();
        let argv = plan.start_argv(root, to).unwrap();
        assert!(!argv.iter().any(|a| a == "--conversation"));
        assert_eq!(
            serde_json::from_str::<Value>(&argv[3]).unwrap(),
            json!({"useG1Credits":false,"orchestrator":{"planner":PLANNER}})
        );

        let fresh_id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
        let stream_data = format!(
            "{}\n",
            [
                json!({"event":"init","conversation_id":fresh_id,"init":{"model":MODEL}})
                    .to_string(),
                json!({"event":"step_update","step_update":{"conversation_id":fresh_id,"step_type":"agent_response","step_index":0,"text_delta":"你好"}}).to_string(),
                json!({"event":"result","result":{"conversation_id":fresh_id,"status":"SUCCESS","response":"你好"}}).to_string(),
            ]
            .join("\n")
        );
        let res = stream::normalize(
            stream_data.as_bytes(),
            9,
            stream::Target::Start(&plan, root, to),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(res["result"]["conversation_id"], fresh_id);
        assert_eq!(res["result"]["text"], "你好");
    }

    #[test]
    fn step_update_extracts_concise_tool_info_parameters_for_footer() {
        let (to, root) = route();
        let plan =
            NeonRoot::prepare_selected(to, root, MODEL, Some(PLANNER), None, BOTH, BOTH).unwrap();
        let stream_data = format!(
            "{}\n",
            [
                json!({"event":"init","conversation_id":to.conversation,"init":{"model":MODEL}})
                    .to_string(),
                json!({
                    "event": "step_update",
                    "step_update": {
                        "conversation_id": to.conversation,
                        "step_type": "tool_call",
                        "step_index": 1,
                        "tool_info": {
                            "name": "read_file",
                            "parameters": {"Path": "\"/Users/demo/repo/src/live_trace.rs\""}
                        }
                    }
                })
                .to_string(),
                json!({
                    "event": "step_update",
                    "step_update": {
                        "conversation_id": to.conversation,
                        "step_type": "tool_call",
                        "step_index": 2,
                        "tool_info": {
                            "name": "run_command",
                            "parameters": {"toolSummary": "\"Run unit tests\"", "CommandLine": "cargo test"}
                        }
                    }
                })
                .to_string(),
                json!({"event":"step_update","step_update":{"conversation_id":to.conversation,"step_type":"agent_response","step_index":3,"text_delta":"done"}}).to_string(),
                json!({"event":"result","result":{"conversation_id":to.conversation,"status":"SUCCESS","response":"done"}}).to_string(),
            ]
            .join("\n")
        );
        let mut details = Vec::new();
        stream::normalize_observed(
            stream_data.as_bytes(),
            10,
            stream::Target::Resume(&plan, root, to),
            |_| Ok(()),
            |ev| {
                if let stream::Observation::Step {
                    detail: Some(d), ..
                } = ev
                {
                    details.push(d);
                }
            },
        )
        .unwrap();
        assert_eq!(details[0], "read_file live_trace.rs");
        assert_eq!(details[1], "run_command Run unit tests");
    }
}
