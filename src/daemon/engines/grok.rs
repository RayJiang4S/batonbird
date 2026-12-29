//! Grok Build headless adapter (`grok --prompt-file ... --output-format stream-json`).
use super::{EngineTurnOutput, ParsedStreamOutcome, TempFileGuard, generate_uuid_v4};
use crate::{
    daemon::persistent_watchdog::read_bounded_line,
    lane_runtime::{Result, build_sandboxed_command, ensure_private_dir, resolve_tmpdir},
    live_trace::{LiveEvent, PlanStep, now_epoch_secs, redact_and_clip},
    liveness::LivenessPolicy,
    neon::{is_allowed_grok_model, stream::Observation},
    process_watch as watch,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    fs::OpenOptions,
    io::{BufRead, BufReader, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::mpsc,
};

pub const DEFAULT_GROK_MODEL: &str = "grok-4.7";
pub const DEFAULT_GROK_EFFORT: &str = "high";

pub fn resolve_grok_executable(configured: Option<&Path>) -> PathBuf {
    if let Some(p) = configured
        && p.is_file()
    {
        return p.to_owned();
    }
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        let local = home.join(".grok/bin/grok");
        if local.is_file() {
            return local;
        }
    }
    PathBuf::from("grok")
}

pub struct GrokTurnSpec<'a> {
    pub executable: &'a Path,
    pub cwd: &'a Path,
    pub state_dir: &'a Path,
    pub add_dirs: &'a [PathBuf],
    pub model: &'a str,
    pub effort: &'a str,
    pub sandbox: bool,
    pub restricted: bool,
    pub session_id: Option<&'a str>,
    pub fork_session: bool,
}

pub fn build_grok_args(
    spec: &GrokTurnSpec<'_>,
    prompt_file: &Path,
    fresh_session_id: Option<&str>,
) -> Result<Vec<String>> {
    if !is_allowed_grok_model(spec.model.trim()) {
        return Err("policy");
    }
    if !spec.effort.is_empty()
        && (spec.effort.starts_with('-') || spec.effort.chars().any(char::is_control))
    {
        return Err("policy");
    }
    let mut args = vec![
        "--prompt-file".to_owned(),
        prompt_file.to_string_lossy().into_owned(),
    ];
    if let Some(sid) = spec.session_id.filter(|s| !s.trim().is_empty()) {
        args.push("-r".to_owned());
        args.push(sid.trim().to_owned());
        if spec.fork_session {
            args.push("--fork-session".to_owned());
        }
    } else if let Some(fresh) = fresh_session_id.filter(|s| !s.trim().is_empty()) {
        args.push("-s".to_owned());
        args.push(fresh.trim().to_owned());
    }
    args.push("--no-memory".to_owned());
    args.push("--cwd".to_owned());
    args.push(spec.cwd.to_string_lossy().into_owned());
    for dir in spec.add_dirs {
        args.push("--add-dir".to_owned());
        args.push(dir.to_string_lossy().into_owned());
    }
    args.push("--output-format".to_owned());
    args.push("stream-json".to_owned());
    args.push("--no-alt-screen".to_owned());
    let (sb_mode, perm_mode) = if spec.sandbox || spec.restricted {
        ("enabled", "dontAsk")
    } else {
        ("disabled", "bypassPermissions")
    };
    args.push("--sandbox".to_owned());
    args.push(sb_mode.to_owned());
    args.push("--permission-mode".to_owned());
    args.push(perm_mode.to_owned());
    args.push("-m".to_owned());
    args.push(spec.model.trim().to_owned());
    if !spec.effort.trim().is_empty() {
        args.push("--reasoning-effort".to_owned());
        args.push(spec.effort.trim().to_owned());
    }
    Ok(args)
}

fn grok_tool_detail(input: &Value) -> Option<String> {
    for key in ["command", "file_path", "path", "query", "pattern"] {
        if let Some(val) = input[key].as_str().map(str::trim).filter(|s| !s.is_empty()) {
            return Some(redact_and_clip(val, None, 256));
        }
    }
    None
}

fn select_grok_final_message(
    saw_tool: bool,
    post_tool_texts: &[String],
    all_assistant_texts: &[String],
    result_text: Option<String>,
) -> Option<String> {
    let last_non_silent = |texts: &[String]| {
        texts
            .iter()
            .rev()
            .find(|t| !t.trim().is_empty() && !super::is_silent_reply_sentinel(t))
            .cloned()
    };
    if saw_tool && !post_tool_texts.is_empty() {
        if post_tool_texts
            .iter()
            .all(|t| super::is_silent_reply_sentinel(t))
            && let Some(prev) = last_non_silent(all_assistant_texts)
        {
            return Some(prev);
        }
        return Some(post_tool_texts.join("\n\n"));
    }
    if !saw_tool && all_assistant_texts.len() >= 2 {
        return Some(all_assistant_texts.join("\n\n"));
    }
    if let Some(txt) = result_text {
        if super::is_silent_reply_sentinel(&txt)
            && let Some(prev) = last_non_silent(all_assistant_texts)
        {
            return Some(prev);
        }
        return Some(txt);
    }
    (!all_assistant_texts.is_empty()).then(|| all_assistant_texts.join("\n\n"))
}

pub fn parse_grok_stream<R: BufRead>(
    mut reader: R,
    mut on_obs: impl FnMut(Observation<'_>),
    mut on_live: impl FnMut(LiveEvent),
    mut on_first_step: impl FnMut(),
) -> Result<ParsedStreamOutcome> {
    let mut out = ParsedStreamOutcome::default();
    let mut line = String::new();
    let mut call_map: HashMap<String, u64> = HashMap::new();
    let mut next_step: u64 = 1;
    let mut first_fired = false;
    let mut saw_tool = false;
    let mut post_tool_texts: Vec<String> = Vec::new();
    let mut all_assistant_texts: Vec<String> = Vec::new();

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
            "system" if ev["subtype"].as_str() == Some("init") => {
                if let Some(sid) = ev["session_id"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    out.session_id = Some(sid.to_owned());
                }
                if let Some(model) = ev["model"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    out.observed_model = Some(model.to_owned());
                    on_live(LiveEvent::ModelInfo {
                        model: model.to_owned(),
                    });
                }
                if !first_fired {
                    first_fired = true;
                    on_first_step();
                }
                let idx = next_step;
                next_step += 1;
                on_obs(Observation::Step {
                    kind: "init",
                    index: Some(idx),
                    delta: true,
                    detail: None,
                    status: None,
                });
            }
            "assistant" => {
                let Some(blocks) = ev["message"]["content"].as_array() else {
                    continue;
                };
                for block in blocks {
                    match block["type"].as_str().unwrap_or("") {
                        "tool_use" | "server_tool_use" => {
                            saw_tool = true;
                            post_tool_texts.clear();
                            let name = block["name"].as_str().unwrap_or("tool_use");
                            if name.eq_ignore_ascii_case("TodoWrite")
                                || name.eq_ignore_ascii_case("todo_write")
                            {
                                let steps: Vec<PlanStep> = block["input"]["todos"]
                                    .as_array()
                                    .map(|arr| {
                                        arr.iter()
                                            .filter_map(|it| {
                                                let title = it["content"]
                                                    .as_str()
                                                    .or_else(|| it["title"].as_str())
                                                    .map(str::trim)
                                                    .filter(|s| !s.is_empty())?;
                                                let status = it["status"]
                                                    .as_str()
                                                    .unwrap_or("pending")
                                                    .trim()
                                                    .to_ascii_lowercase();
                                                Some(PlanStep {
                                                    title: title.to_owned(),
                                                    status,
                                                })
                                            })
                                            .collect()
                                    })
                                    .unwrap_or_default();
                                if !steps.is_empty() {
                                    if !first_fired {
                                        first_fired = true;
                                        on_first_step();
                                    }
                                    on_live(LiveEvent::StepsUpdate { steps });
                                    let idx = next_step;
                                    next_step += 1;
                                    on_obs(Observation::Step {
                                        kind: "TodoWrite",
                                        index: Some(idx),
                                        delta: true,
                                        detail: None,
                                        status: Some("DONE"),
                                    });
                                    continue;
                                }
                            }
                            let name = name.to_owned();
                            let detail = grok_tool_detail(&block["input"]);
                            let call_id = block["id"].as_str().unwrap_or("");
                            let idx = next_step;
                            next_step += 1;
                            if !call_id.is_empty() {
                                call_map.insert(call_id.to_owned(), idx);
                            }
                            if !first_fired {
                                first_fired = true;
                                on_first_step();
                            }
                            on_live(LiveEvent::StepStart {
                                step_index: Some(idx),
                                kind: name,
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
                        "web_search_tool_result" => {
                            saw_tool = true;
                            post_tool_texts.clear();
                            let tid = block["tool_use_id"].as_str().unwrap_or("");
                            let ok = !block["is_error"].as_bool().unwrap_or(false);
                            let idx = call_map.get(tid).copied();
                            on_live(LiveEvent::StepDone {
                                step_index: idx,
                                ok,
                            });
                            on_obs(Observation::Step {
                                kind: "tool",
                                index: idx,
                                delta: true,
                                detail: None,
                                status: Some(if ok { "DONE" } else { "FAILED" }),
                            });
                        }
                        "text" => {
                            if let Some(txt) = block["text"]
                                .as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                all_assistant_texts.push(txt.to_owned());
                                post_tool_texts.push(txt.to_owned());
                                on_live(LiveEvent::StreamPreview {
                                    text: txt.to_owned(),
                                });
                                out.last_message = Some(txt.to_owned());
                            }
                        }
                        "thinking" => {
                            // Never emit private thinking content; raw event name only.
                            let idx = next_step;
                            next_step += 1;
                            on_live(LiveEvent::StepStart {
                                step_index: Some(idx),
                                kind: "thinking".to_owned(),
                                detail: None,
                            });
                            on_obs(Observation::Step {
                                kind: "thinking",
                                index: Some(idx),
                                delta: false,
                                detail: None,
                                status: None,
                            });
                        }
                        _ => {}
                    }
                }
            }
            "user" => {
                let Some(blocks) = ev["message"]["content"].as_array() else {
                    continue;
                };
                for block in blocks {
                    if block["type"].as_str() == Some("tool_result") {
                        saw_tool = true;
                        post_tool_texts.clear();
                        let tid = block["tool_use_id"].as_str().unwrap_or("");
                        let ok = !block["is_error"].as_bool().unwrap_or(false);
                        let idx = call_map.get(tid).copied();
                        on_live(LiveEvent::StepDone {
                            step_index: idx,
                            ok,
                        });
                        on_obs(Observation::Step {
                            kind: "tool",
                            index: idx,
                            delta: true,
                            detail: None,
                            status: Some(if ok { "DONE" } else { "FAILED" }),
                        });
                    }
                }
            }
            "result" => {
                if let Some(sid) = ev["session_id"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    out.session_id = Some(sid.to_owned());
                }
                if ev["is_error"] == true {
                    out.failed = true;
                    return Err("stream");
                }
                let result_text = ev["result"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                out.last_message = select_grok_final_message(
                    saw_tool,
                    &post_tool_texts,
                    &all_assistant_texts,
                    result_text,
                );
                out.turn_completed = true;
                on_obs(Observation::Finished);
            }
            _ => {}
        }
    }
    if out.last_message.is_none() {
        if saw_tool && !post_tool_texts.is_empty() {
            out.last_message = Some(post_tool_texts.join("\n\n"));
        } else if !all_assistant_texts.is_empty() {
            out.last_message = Some(all_assistant_texts.join("\n\n"));
        }
    }
    if out.failed {
        return Err("stream");
    }
    Ok(out)
}

pub fn run_grok_turn(
    spec: &GrokTurnSpec<'_>,
    prompt: &str,
    progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
    running: &dyn Fn() -> bool,
    mut on_first_step: impl FnMut(),
) -> Result<EngineTurnOutput> {
    if !is_allowed_grok_model(spec.model.trim()) {
        return Err("policy");
    }
    let tmpdir = std::env::var_os("TMPDIR")
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
        .unwrap_or_else(|| resolve_tmpdir(Some(spec.state_dir)));
    let _ = ensure_private_dir(&tmpdir);
    let prompt_path = tmpdir.join(format!(
        "batonbird-grok-prompt-{}-{}.txt",
        std::process::id(),
        now_epoch_secs()
    ));
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&prompt_path)
            .map_err(|_| "prompt_write")?;
        f.write_all(prompt.as_bytes()).map_err(|_| "prompt_write")?;
        f.sync_all().map_err(|_| "prompt_write")?;
    }
    let _prompt_guard = TempFileGuard(prompt_path.clone());

    let fresh_uuid = if spec.session_id.is_none_or(|s| s.trim().is_empty()) {
        Some(generate_uuid_v4())
    } else {
        None
    };
    let args = build_grok_args(spec, &prompt_path, fresh_uuid.as_deref())?;

    let mut cmd = build_sandboxed_command(spec.executable, true)?;
    cmd.current_dir(spec.cwd).env_clear();
    for name in ["HOME", "PATH", "LANG"] {
        if let Some(value) = std::env::var_os(name) {
            cmd.env(name, value);
        }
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
    let mut resolved_sid: Option<String> = spec
        .session_id
        .map(str::to_owned)
        .or_else(|| fresh_uuid.clone());
    let mut observed_model: Option<String> = None;
    let result = watch::execute(&mut cmd, b"", &clock, |output| {
        let parsed = parse_grok_stream(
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
            "grok",
            spec.session_id.unwrap_or("fresh"),
            spec.model,
            parsed.observed_model.as_deref(),
        )?;
        observed_model = parsed.observed_model;
        if parsed.session_id.is_some() {
            resolved_sid = parsed.session_id;
        }
        parsed.last_message.ok_or("empty")
    })?;
    Ok(EngineTurnOutput {
        text: result,
        session_id: resolved_sid,
        observed_model: observed_model.or_else(|| Some(spec.model.trim().to_owned())),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn grok_args_enforce_allowlist_and_sandbox_modes() {
        let cwd = Path::new("/tmp/ws");
        let pfile = Path::new("/tmp/prompt.txt");
        let bad = GrokTurnSpec {
            executable: Path::new("/usr/bin/true"),
            cwd,
            state_dir: cwd,
            add_dirs: &[],
            model: "claude-opus-5-5",
            effort: "high",
            sandbox: false,
            restricted: false,
            session_id: None,
            fork_session: false,
        };
        assert_eq!(
            build_grok_args(&bad, pfile, Some("uuid-1")).unwrap_err(),
            "policy"
        );

        let fresh = GrokTurnSpec {
            model: "grok-4.7",
            ..bad
        };
        let fa = build_grok_args(&fresh, pfile, Some("uuid-1")).unwrap();
        assert!(fa.windows(2).any(|w| w == ["-s", "uuid-1"]));
        assert!(
            fa.windows(2)
                .any(|w| w == ["--output-format", "stream-json"])
        );
        assert!(fa.windows(2).any(|w| w == ["--sandbox", "disabled"]));
        assert!(
            fa.windows(2)
                .any(|w| w == ["--permission-mode", "bypassPermissions"])
        );

        let resumed = GrokTurnSpec {
            sandbox: true,
            session_id: Some("uuid-old"),
            ..fresh
        };
        let ra = build_grok_args(&resumed, pfile, None).unwrap();
        assert!(ra.windows(2).any(|w| w == ["-r", "uuid-old"]));
        assert!(!ra.contains(&"--fork-session".to_owned()));
        assert!(ra.windows(2).any(|w| w == ["--sandbox", "enabled"]));
        assert!(ra.windows(2).any(|w| w == ["--permission-mode", "dontAsk"]));

        let forked = GrokTurnSpec {
            fork_session: true,
            ..resumed
        };
        let fka = build_grok_args(&forked, pfile, None).unwrap();
        assert!(
            fka.windows(3)
                .any(|w| w == ["-r", "uuid-old", "--fork-session"])
        );
    }

    #[test]
    fn grok_stream_parses_tools_redacts_thinking_and_handles_errors() {
        let sample = [
            r#"{"type":"system","subtype":"init","session_id":"g-sess-1","model":"grok-4.7"}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"TOP_SECRET_THOUGHT"},{"type":"tool_use","id":"t0","name":"TodoWrite","input":{"todos":[{"content":"Check repo","status":"completed"},{"content":"Run tests","status":"in_progress"}]}},{"type":"tool_use","id":"c1","name":"run_command","input":{"command":"ls -la"}},{"type":"text","text":"Working..."}]}}"#,
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"c1","is_error":false}]}}"#,
            r#"{"type":"result","session_id":"g-sess-1","is_error":false,"result":"Done on Grok!"}"#,
        ]
        .join("\n");
        let mut live = Vec::new();
        let out =
            parse_grok_stream(Cursor::new(sample), |_| {}, |ev| live.push(ev), || {}).unwrap();
        assert_eq!(out.session_id.as_deref(), Some("g-sess-1"));
        assert_eq!(out.observed_model.as_deref(), Some("grok-4.7"));
        assert_eq!(out.last_message.as_deref(), Some("Done on Grok!"));
        assert_eq!(
            super::super::verify_observed_engine_model(
                "grok",
                "g-sess-1",
                "grok-4.8",
                out.observed_model.as_deref()
            )
            .unwrap_err(),
            "model_mismatch"
        );
        assert!(out.turn_completed);
        assert!(live.iter().any(|e| matches!(
            e,
            LiveEvent::StepStart { kind, detail: None, .. } if kind == "thinking"
        )));
        assert!(!format!("{live:?}").contains("TOP_SECRET_THOUGHT"));
        assert!(live.iter().any(|e| matches!(
            e,
            LiveEvent::StepStart { kind, detail: Some(d), .. } if kind == "run_command" && d == "ls -la"
        )));
        assert!(
            live.iter()
                .any(|e| matches!(e, LiveEvent::StepDone { ok: true, .. }))
        );
        assert!(live.iter().any(|e| matches!(
            e,
            LiveEvent::StepsUpdate { steps }
            if steps.len() == 2 && steps[0].title == "Check repo" && steps[0].status == "completed" && steps[1].status == "in_progress"
        )));

        let err_sample = r#"{"type":"result","is_error":true,"result":"oops"}"#;
        assert!(parse_grok_stream(Cursor::new(err_sample), |_| {}, |_| {}, || {}).is_err());

        // Tool-split text: prefer post-tool final assistant text instead of glued ev["result"].
        let glued_tool = [
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"先回传给 lead-main。"}]}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"u1","name":"run_command","input":{"command":"echo ok"}}]}}"#,
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"u1","is_error":false}]}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"暗语是 ALPHA-77"}]}}"#,
            r#"{"type":"result","session_id":"g-sess-2","is_error":false,"result":"先回传给 lead-main。暗语是 ALPHA-77"}"#,
        ]
        .join("\n");
        let parsed_tool =
            parse_grok_stream(Cursor::new(glued_tool), |_| {}, |_| {}, || {}).unwrap();
        assert_eq!(parsed_tool.last_message.as_deref(), Some("暗语是 ALPHA-77"));

        // Two non-tool assistant text blocks: preserve paragraph break instead of glued ev["result"].
        let glued_plain = [
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"第一段。"},{"type":"text","text":"第二段。"}]}}"#,
            r#"{"type":"result","session_id":"g-sess-3","is_error":false,"result":"第一段。第二段。"}"#,
        ]
        .join("\n");
        let parsed_plain =
            parse_grok_stream(Cursor::new(glued_plain), |_| {}, |_| {}, || {}).unwrap();
        assert_eq!(
            parsed_plain.last_message.as_deref(),
            Some("第一段。\n\n第二段。")
        );

        // Trailing NO_REPLY after a background tool call preserves earlier substantive text.
        let trailing_silent = [
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Substantive Grok answer."}]}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"u2","name":"run_command","input":{"command":"true"}}]}}"#,
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"u2","is_error":false}]}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"NO_REPLY"}]}}"#,
            r#"{"type":"result","session_id":"g-sess-4","is_error":false,"result":"NO_REPLY"}"#,
        ]
        .join("\n");
        let parsed_silent =
            parse_grok_stream(Cursor::new(trailing_silent), |_| {}, |_| {}, || {}).unwrap();
        assert_eq!(
            parsed_silent.last_message.as_deref(),
            Some("Substantive Grok answer.")
        );

        // Pure NO_REPLY turn stays NO_REPLY.
        let pure_silent = [
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"NO_REPLY"}]}}"#,
            r#"{"type":"result","session_id":"g-sess-5","is_error":false,"result":"NO_REPLY"}"#,
        ]
        .join("\n");
        let parsed_pure =
            parse_grok_stream(Cursor::new(pure_silent), |_| {}, |_| {}, || {}).unwrap();
        assert_eq!(parsed_pure.last_message.as_deref(), Some("NO_REPLY"));
    }
}
