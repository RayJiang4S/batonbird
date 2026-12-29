//! Codex headless adapter (`codex exec --json` / `codex exec -s ... resume <id>`).
use super::{
    EngineTurnOutput, ParsedStreamOutcome, TempFileGuard, extract_text_from_item,
    read_nonempty_output_file,
};
use crate::{
    daemon::persistent_watchdog::read_bounded_line,
    lane_runtime::{Result, build_sandboxed_command, ensure_private_dir, resolve_tmpdir},
    live_trace::{LiveEvent, PlanStep, now_epoch_secs, redact_and_clip},
    liveness::LivenessPolicy,
    neon::stream::Observation,
    process_watch as watch,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::mpsc,
};

pub const DEFAULT_CODEX_MODEL: &str = "gpt-6.3-astra";
pub const DEFAULT_CODEX_EFFORT: &str = "medium";

pub fn resolve_codex_executable(configured: Option<&Path>) -> PathBuf {
    if let Some(p) = configured
        && p.is_file()
    {
        return p.to_owned();
    }
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        let local = home.join(".local/bin/codex");
        if local.is_file() {
            return local;
        }
    }
    PathBuf::from("codex")
}

pub struct CodexTurnSpec<'a> {
    pub executable: &'a Path,
    pub cwd: &'a Path,
    pub state_dir: &'a Path,
    pub add_dirs: &'a [PathBuf],
    pub codex_home: Option<&'a Path>,
    pub model: &'a str,
    pub effort: &'a str,
    pub fast: bool,
    pub sandbox: bool,
    pub restricted: bool,
    pub session_id: Option<&'a str>,
    pub fork_session: bool,
}

/// Build CLI argv for `codex exec --json`.
/// Note: `-s <sandbox>` MUST precede `resume`; `-C`/`--add-dir` are only valid on fresh `exec`.
pub fn build_codex_args(spec: &CodexTurnSpec<'_>, output_file: &Path) -> Result<Vec<String>> {
    if spec.model.trim().is_empty()
        || spec.model.starts_with('-')
        || spec.model.chars().any(char::is_control)
    {
        return Err("policy");
    }
    if !spec.effort.is_empty()
        && (spec.effort.starts_with('-') || spec.effort.chars().any(char::is_control))
    {
        return Err("policy");
    }
    let sandbox_mode = if spec.sandbox || spec.restricted {
        "read-only"
    } else {
        "danger-full-access"
    };
    let mut args = vec!["exec".to_owned(), "-s".to_owned(), sandbox_mode.to_owned()];
    if let Some(sid) = spec.session_id.filter(|s| !s.trim().is_empty()) {
        args.push(if spec.fork_session { "fork" } else { "resume" }.to_owned());
        args.push("-m".to_owned());
        args.push(spec.model.trim().to_owned());
        if !spec.effort.trim().is_empty() {
            args.push("--effort".to_owned());
            args.push(spec.effort.trim().to_owned());
        }
        if spec.fast && !spec.restricted {
            args.push("-c".to_owned());
            args.push("service_tier=\"fast\"".to_owned());
            args.push("--enable".to_owned());
            args.push("fast_mode".to_owned());
        } else {
            args.push("-c".to_owned());
            args.push("service_tier=\"default\"".to_owned());
        }
        args.push("--skip-git-repo-check".to_owned());
        args.push("--json".to_owned());
        args.push("-o".to_owned());
        args.push(output_file.to_string_lossy().into_owned());
        args.push(sid.trim().to_owned());
        args.push("-".to_owned());
    } else {
        args.push("-C".to_owned());
        args.push(spec.cwd.to_string_lossy().into_owned());
        for dir in spec.add_dirs {
            args.push("--add-dir".to_owned());
            args.push(dir.to_string_lossy().into_owned());
        }
        args.push("-m".to_owned());
        args.push(spec.model.trim().to_owned());
        if !spec.effort.trim().is_empty() {
            args.push("--effort".to_owned());
            args.push(spec.effort.trim().to_owned());
        }
        if spec.fast && !spec.restricted {
            args.push("-c".to_owned());
            args.push("service_tier=\"fast\"".to_owned());
            args.push("--enable".to_owned());
            args.push("fast_mode".to_owned());
        } else {
            args.push("-c".to_owned());
            args.push("service_tier=\"default\"".to_owned());
        }
        args.push("--skip-git-repo-check".to_owned());
        args.push("--json".to_owned());
        args.push("-o".to_owned());
        args.push(output_file.to_string_lossy().into_owned());
        args.push("-".to_owned());
    }
    Ok(args)
}

fn codex_item_summary(item: &Value) -> (String, Option<String>) {
    let item_type = item["type"].as_str().unwrap_or("item");
    match item_type {
        "command_execution" => {
            let cmd = item["command"]
                .as_str()
                .map(|s| redact_and_clip(s, None, 256));
            ("command_execution".to_owned(), cmd)
        }
        "file_change" => {
            let files: Vec<String> = item["changes"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|c| c["path"].as_str().or_else(|| c.as_str()))
                        .map(|s| redact_and_clip(s, None, 256))
                        .take(3)
                        .collect()
                })
                .unwrap_or_default();
            let detail = (!files.is_empty()).then(|| files.join(", "));
            ("file_change".to_owned(), detail)
        }
        "mcp_tool_call" => {
            let tool = item["tool"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or("mcp_tool_call")
                .to_owned();
            let detail = item["server"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            (tool, detail)
        }
        "web_search" => {
            let query = item["query"].as_str().map(|s| redact_and_clip(s, None, 96));
            ("web_search".to_owned(), query)
        }
        // Keep raw event names and never leak private reasoning text.
        other => (other.to_owned(), None),
    }
}

pub fn parse_codex_stream<R: BufRead>(
    mut reader: R,
    mut on_obs: impl FnMut(Observation<'_>),
    mut on_live: impl FnMut(LiveEvent),
    mut on_first_step: impl FnMut(),
) -> Result<ParsedStreamOutcome> {
    let mut out = ParsedStreamOutcome::default();
    let mut line = String::new();
    let mut step_map: HashMap<String, u64> = HashMap::new();
    let mut next_step: u64 = 1;
    let mut first_fired = false;

    loop {
        let n = read_bounded_line(&mut reader, &mut line).map_err(|_| "stream")?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        match ev["type"].as_str().unwrap_or("") {
            "thread.started" => {
                if let Some(tid) = ev["thread_id"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    out.session_id = Some(tid.to_owned());
                }
                if let Some(m) = ev["model"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    out.observed_model = Some(m.to_owned());
                }
                let idx = next_step;
                next_step += 1;
                on_obs(Observation::Step {
                    kind: "thread.started",
                    index: Some(idx),
                    delta: true,
                    detail: None,
                    status: None,
                });
            }
            "turn.started" => {
                if let Some(m) = ev["model"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    out.observed_model = Some(m.to_owned());
                }
                if !first_fired {
                    first_fired = true;
                    on_first_step();
                }
                let idx = next_step;
                next_step += 1;
                on_obs(Observation::Step {
                    kind: "turn.started",
                    index: Some(idx),
                    delta: true,
                    detail: None,
                    status: None,
                });
            }
            "item.started" | "item.completed" => {
                let is_completed = ev["type"] == "item.completed";
                let item = &ev["item"];
                let item_type = item["type"].as_str().unwrap_or("item");
                let item_id = item["id"].as_str().unwrap_or("");
                let idx = if !item_id.is_empty() {
                    *step_map.entry(item_id.to_owned()).or_insert_with(|| {
                        let id = next_step;
                        next_step += 1;
                        id
                    })
                } else {
                    let id = next_step;
                    next_step += 1;
                    id
                };
                if !first_fired {
                    first_fired = true;
                    on_first_step();
                }
                if item_type == "agent_message" {
                    if is_completed && let Some(text) = extract_text_from_item(item) {
                        on_live(LiveEvent::StreamPreview { text: text.clone() });
                        let keep_prev = super::is_silent_reply_sentinel(&text)
                            && out.last_message.as_deref().is_some_and(|p| {
                                !p.trim().is_empty() && !super::is_silent_reply_sentinel(p)
                            });
                        if !keep_prev {
                            out.last_message = Some(text);
                        }
                    }
                    on_obs(Observation::Step {
                        kind: "agent_message",
                        index: Some(idx),
                        delta: true,
                        detail: None,
                        status: is_completed.then_some("DONE"),
                    });
                    continue;
                }
                if item_type == "todo_list" {
                    let steps: Vec<PlanStep> = item["items"]
                        .as_array()
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|it| {
                                    let title = it["text"]
                                        .as_str()
                                        .or_else(|| it["title"].as_str())
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())?;
                                    let status = if let Some(st) = it["status"].as_str() {
                                        st.trim().to_ascii_lowercase()
                                    } else if it["completed"].as_bool() == Some(true) {
                                        "done".to_owned()
                                    } else {
                                        "pending".to_owned()
                                    };
                                    Some(PlanStep {
                                        title: title.to_owned(),
                                        status,
                                    })
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    if !steps.is_empty() {
                        on_live(LiveEvent::StepsUpdate { steps });
                        on_obs(Observation::Step {
                            kind: "todo_list",
                            index: Some(idx),
                            delta: true,
                            detail: None,
                            status: is_completed.then_some("DONE"),
                        });
                        continue;
                    }
                }
                let (kind, detail) = codex_item_summary(item);
                if is_completed {
                    let ok = item["status"].as_str() != Some("failed")
                        && item["exit_code"].as_i64().unwrap_or(0) == 0;
                    on_live(LiveEvent::StepDone {
                        step_index: Some(idx),
                        ok,
                    });
                    on_obs(Observation::Step {
                        kind: "tool",
                        index: Some(idx),
                        delta: true,
                        detail,
                        status: Some(if ok { "DONE" } else { "FAILED" }),
                    });
                } else {
                    on_live(LiveEvent::StepStart {
                        step_index: Some(idx),
                        kind,
                        detail: detail.clone(),
                    });
                    on_obs(Observation::Step {
                        kind: "tool",
                        index: Some(idx),
                        delta: false,
                        detail,
                        status: Some("ACTIVE"),
                    });
                }
            }
            "turn.completed" => {
                out.turn_completed = true;
                on_obs(Observation::Finished);
            }
            "turn.failed" | "error" => {
                out.failed = true;
                return Err("stream");
            }
            _ => {}
        }
    }
    if out.failed {
        return Err("stream");
    }
    Ok(out)
}

pub fn run_codex_turn(
    spec: &CodexTurnSpec<'_>,
    prompt: &str,
    progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
    running: &dyn Fn() -> bool,
    mut on_first_step: impl FnMut(),
) -> Result<EngineTurnOutput> {
    let tmpdir = std::env::var_os("TMPDIR")
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
        .unwrap_or_else(|| resolve_tmpdir(Some(spec.state_dir)));
    let _ = ensure_private_dir(&tmpdir);
    let out_path = tmpdir.join(format!(
        "batonbird-codex-out-{}-{}.txt",
        std::process::id(),
        now_epoch_secs()
    ));
    let _out_guard = TempFileGuard(out_path.clone());
    let args = build_codex_args(spec, &out_path)?;

    let mut cmd = build_sandboxed_command(spec.executable, true)?;
    cmd.current_dir(spec.cwd).env_clear();
    for name in ["HOME", "PATH", "LANG", "CODEX_HOME"] {
        if let Some(value) = std::env::var_os(name) {
            cmd.env(name, value);
        }
    }
    if let Some(ch) = spec.codex_home {
        cmd.env("CODEX_HOME", ch);
    }
    cmd.env("TMPDIR", &tmpdir).args(args);
    if !running() {
        return Err("inactive");
    }
    if let Some(tx) = &progress_tx {
        let _ = tx.try_send(LiveEvent::ModelInfo {
            model: spec.model.to_owned(),
        });
    }
    let on_alive = |cmd_name: &str, renewed: bool| {
        if let Some(tx) = &progress_tx {
            let _ = tx.try_send(LiveEvent::SubprocessAlive {
                cmd: cmd_name.to_owned(),
                renewed,
            });
        }
    };
    let clock = watch::Watch::with_liveness(
        watch::LIVE,
        LivenessPolicy::default(),
        Some(&on_alive),
        running,
    );
    let mut parsed_sid: Option<String> = spec.session_id.map(str::to_owned);
    let mut observed_model: Option<String> = None;
    let result = watch::execute(&mut cmd, prompt.as_bytes(), &clock, |output| {
        let parsed = parse_codex_stream(
            BufReader::new(output),
            |obs| {
                clock.observe(obs);
            },
            |ev| {
                if let Some(tx) = &progress_tx {
                    let _ = tx.try_send(ev);
                }
            },
            &mut on_first_step,
        )?;
        super::verify_observed_engine_model(
            "codex",
            spec.session_id.unwrap_or("fresh"),
            spec.model,
            parsed.observed_model.as_deref(),
        )?;
        observed_model = parsed.observed_model;
        if parsed.session_id.is_some() {
            parsed_sid = parsed.session_id;
        }
        let file_text = read_nonempty_output_file(&out_path);
        let text = match (file_text, parsed.last_message) {
            (Some(ft), Some(pm))
                if super::is_silent_reply_sentinel(&ft)
                    && !pm.trim().is_empty()
                    && !super::is_silent_reply_sentinel(&pm) =>
            {
                pm
            }
            (Some(ft), _) => ft,
            (None, Some(pm)) => pm,
            (None, None) => return Err("empty"),
        };
        Ok(text)
    })?;
    Ok(EngineTurnOutput {
        text: result,
        session_id: parsed_sid,
        observed_model: observed_model.or_else(|| Some(spec.model.trim().to_owned())),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn codex_args_place_sandbox_before_resume_and_omit_cwd_flags_on_resume() {
        let cwd = Path::new("/tmp/ws");
        let add_dir = PathBuf::from("/tmp/extra");
        let out_file = Path::new("/tmp/out.txt");
        let fresh = CodexTurnSpec {
            executable: Path::new("/usr/bin/true"),
            cwd,
            state_dir: cwd,
            add_dirs: std::slice::from_ref(&add_dir),
            codex_home: None,
            model: "gpt-6.3-astra",
            effort: "high",
            fast: true,
            sandbox: false,
            restricted: false,
            session_id: None,
            fork_session: false,
        };
        let fa = build_codex_args(&fresh, out_file).unwrap();
        assert_eq!(&fa[..4], &["exec", "-s", "danger-full-access", "-C"]);
        assert!(fa.contains(&"--add-dir".to_owned()));
        assert!(fa.contains(&"fast_mode".to_owned()));
        assert_eq!(fa.last().map(String::as_str), Some("-"));

        let resumed = CodexTurnSpec {
            session_id: Some("sess-123"),
            restricted: true,
            ..fresh
        };
        let ra = build_codex_args(&resumed, out_file).unwrap();
        assert_eq!(&ra[..5], &["exec", "-s", "read-only", "resume", "-m"]);
        assert!(!ra.contains(&"-C".to_owned()));
        assert!(!ra.contains(&"--add-dir".to_owned()));
        assert!(!ra.contains(&"fast_mode".to_owned()));
        assert!(
            ra.windows(2)
                .any(|w| w == ["-c", "service_tier=\"default\""])
        );
        assert_eq!(&ra[ra.len() - 2..], &["sess-123", "-"]);

        let fresh_default = CodexTurnSpec {
            fast: false,
            ..fresh
        };
        let fda = build_codex_args(&fresh_default, out_file).unwrap();
        assert!(!fda.contains(&"fast_mode".to_owned()));
        assert!(
            fda.windows(2)
                .any(|w| w == ["-c", "service_tier=\"default\""])
        );

        let forked = CodexTurnSpec {
            session_id: Some("sess-123"),
            fork_session: true,
            ..fresh
        };
        let fka = build_codex_args(&forked, out_file).unwrap();
        assert_eq!(
            &fka[..5],
            &["exec", "-s", "danger-full-access", "fork", "-m"]
        );
        assert_eq!(&fka[fka.len() - 2..], &["sess-123", "-"]);
    }

    #[test]
    fn codex_stream_parses_items_captures_session_and_fails_on_turn_failed() {
        let sample = [
            r#"{"type":"thread.started","thread_id":"th-abc"}"#,
            r#"{"type":"turn.started"}"#,
            r#"{"type":"item.started","item":{"id":"i1","type":"command_execution","command":"cargo test"}}"#,
            r#"{"type":"item.completed","item":{"id":"i1","type":"command_execution","command":"cargo test","exit_code":0,"status":"completed"}}"#,
            r#"{"type":"item.started","item":{"id":"i2","type":"file_change","changes":[{"path":"src/main.rs"}]}}"#,
            r#"{"type":"item.started","item":{"id":"i3","type":"mcp_tool_call","server":"docs","tool":"search"}}"#,
            r#"{"type":"item.started","item":{"id":"i4","type":"web_search","query":"rust ureq"}}"#,
            r#"{"type":"item.completed","item":{"id":"i6","type":"todo_list","items":[{"text":"Inspect logs","completed":true},{"text":"Patch bug","completed":false}]}}"#,
            r#"{"type":"item.completed","item":{"id":"i5","type":"agent_message","text":"All green!"}}"#,
            r#"{"type":"turn.completed"}"#,
        ]
        .join("\n");
        let mut live = Vec::new();
        let mut first = 0usize;
        let out = parse_codex_stream(
            Cursor::new(sample),
            |_| {},
            |ev| live.push(ev),
            || first += 1,
        )
        .unwrap();
        assert_eq!(out.session_id.as_deref(), Some("th-abc"));
        assert_eq!(out.last_message.as_deref(), Some("All green!"));
        assert!(out.turn_completed);
        assert_eq!(first, 1);
        assert!(live.iter().any(|e| matches!(
            e,
            LiveEvent::StepStart { kind, detail, .. }
            if kind == "command_execution" && detail.as_deref() == Some("cargo test")
        )));
        assert!(live.iter().any(|e| matches!(
            e,
            LiveEvent::StepStart { kind, detail, .. }
            if kind == "file_change" && detail.as_deref() == Some("src/main.rs")
        )));
        assert!(live.iter().any(|e| matches!(
            e,
            LiveEvent::StepStart { kind, detail, .. }
            if kind == "search" && detail.as_deref() == Some("docs")
        )));
        assert!(live.iter().any(|e| matches!(
            e,
            LiveEvent::StepStart { kind, detail, .. }
            if kind == "web_search" && detail.as_deref() == Some("rust ureq")
        )));
        assert!(live.iter().any(|e| matches!(
            e,
            LiveEvent::StepsUpdate { steps }
            if steps.len() == 2 && steps[0].status == "done" && steps[1].status == "pending"
        )));
        assert!(
            live.iter()
                .any(|e| matches!(e, LiveEvent::StepDone { ok: true, .. }))
        );

        let failed = r#"{"type":"turn.failed","error":{"message":"boom"}}"#;
        assert!(parse_codex_stream(Cursor::new(failed), |_| {}, |_| {}, || {}).is_err());

        let trailing_silent = [
            r#"{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"Substantive answer."}}"#,
            r#"{"type":"item.completed","item":{"id":"m2","type":"agent_message","text":"NO_REPLY"}}"#,
            r#"{"type":"turn.completed"}"#,
        ]
        .join("\n");
        let preserved =
            parse_codex_stream(Cursor::new(trailing_silent), |_| {}, |_| {}, || {}).unwrap();
        assert_eq!(
            preserved.last_message.as_deref(),
            Some("Substantive answer.")
        );

        let pure_silent = [
            r#"{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"NO_REPLY"}}"#,
            r#"{"type":"turn.completed"}"#,
        ]
        .join("\n");
        let kept_silent =
            parse_codex_stream(Cursor::new(pure_silent), |_| {}, |_| {}, || {}).unwrap();
        assert_eq!(kept_silent.last_message.as_deref(), Some("NO_REPLY"));
    }
}
