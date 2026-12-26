//! Translate one native AGY stream to the per-invocation migration pipe.
//! The message number belongs to the host. It never comes from model output.
//! The host must verify child exit, deadline and audience before delivery.
use super::{NeonRoot, Root, RootRoute, json};
use crate::turn_stream::{Rejection, read_record};
use serde_json::Value;
use std::io::BufRead;

/// Target binding for a resumed or freshly started AGY conversation.
pub enum Target<'a> {
    Resume(&'a NeonRoot<'a>, Root, RootRoute<'a>),
    Start(&'a NeonRoot<'a>, Root, RootRoute<'a>),
}

/// The sink must persist and validate the initial native ID before accepting
/// progress. Return the result separately so it can wait for a clean exit.
/// Any error is terminal for this invocation, including sink errors.
pub fn normalize(
    input: impl BufRead,
    message: u64,
    target: Target<'_>,
    sink: impl FnMut(Value) -> Result<(), Rejection>,
) -> Result<Value, Rejection> {
    normalize_with_activity(input, message, target, sink, |_| {})
}

/// Same contract as `normalize`, additionally reporting every non-empty
/// `step_type` for live progress indication before non-response filtering.
pub fn normalize_with_activity(
    input: impl BufRead,
    message: u64,
    target: Target<'_>,
    sink: impl FnMut(Value) -> Result<(), Rejection>,
    mut on_activity: impl FnMut(&str),
) -> Result<Value, Rejection> {
    normalize_observed(input, message, target, sink, |event| {
        if let Observation::Step { kind, .. } = event {
            on_activity(kind);
        }
    })
}

/// Only metadata and clipped step descriptions cross this boundary. The terminal
/// event starts a bounded drain, never authorization to publish before EOF and a clean exit.
#[derive(Clone, Debug)]
pub enum Observation<'a> {
    Step {
        kind: &'a str,
        index: Option<u64>,
        delta: bool,
        detail: Option<String>,
        status: Option<&'a str>,
    },
    Focus(String),
    Steps(Vec<crate::live_trace::PlanStep>),
    Finished,
}

fn parse_stream_steps_value(val: &Value) -> Vec<crate::live_trace::PlanStep> {
    let owned_val;
    let arr = if let Some(a) = val.as_array() {
        Some(a)
    } else if let Some(s) = val.as_str() {
        owned_val = serde_json::from_str::<Value>(s).ok();
        owned_val.as_ref().and_then(Value::as_array)
    } else {
        None
    };
    let Some(items) = arr else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|it| {
            let title = it["title"]
                .as_str()
                .or_else(|| it["content"].as_str())
                .or_else(|| it["text"].as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())?;
            let status = it["status"]
                .as_str()
                .unwrap_or("pending")
                .trim()
                .to_ascii_lowercase();
            Some(crate::live_trace::PlanStep {
                title: title.to_owned(),
                status,
            })
        })
        .collect()
}

fn format_schedule_params(params: &Value) -> Option<String> {
    let dur = params["DurationSeconds"].as_u64().or_else(|| {
        params["DurationSeconds"]
            .as_str()
            .and_then(|s| s.trim_matches('"').parse::<u64>().ok())
    });
    if let Some(secs) = dur {
        let label = if secs >= 60 && secs.is_multiple_of(60) {
            format!("{}m timer", secs / 60)
        } else {
            format!("{secs}s timer")
        };
        return Some(label);
    }
    params["CronExpression"]
        .as_str()
        .map(|s| s.trim_matches('"').trim())
        .filter(|s| !s.is_empty())
        .map(|c| format!("cron {c}"))
}

fn clean_param_value(raw: &str) -> String {
    let mut s = raw.trim();
    while s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        s = &s[1..s.len() - 1];
    }
    s = s.trim();
    s.to_owned()
}

fn extract_param_target(params: &Value) -> Option<String> {
    for key in ["toolSummary", "summary", "title"] {
        if let Some(val) = params[key].as_str() {
            let cleaned = clean_param_value(val);
            if !cleaned.is_empty() {
                return Some(cleaned);
            }
        }
    }
    for key in ["Path", "path", "file_path", "SearchPath", "DirectoryPath"] {
        if let Some(val) = params[key].as_str() {
            let cleaned = clean_param_value(val);
            if !cleaned.is_empty() {
                let short = std::path::Path::new(&cleaned)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&cleaned);
                return Some(short.to_owned());
            }
        }
    }
    for key in ["CommandLine", "command", "cmd", "Query", "query"] {
        if let Some(val) = params[key].as_str() {
            let cleaned = clean_param_value(val);
            if !cleaned.is_empty() {
                return Some(cleaned);
            }
        }
    }
    None
}

fn extract_step_detail(update: &Value, step_type: &str) -> Option<String> {
    if step_type == "agent_response" {
        return update["text_delta"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
    }
    let tool = update["tool_name"]
        .as_str()
        .or_else(|| update["tool_info"]["name"].as_str())
        .or_else(|| update["tool"].as_str())
        .or_else(|| update["name"].as_str())
        .filter(|s| !s.trim().is_empty());
    let params = update
        .pointer("/tool_info/parameters")
        .or_else(|| update.get("parameters"))
        .or_else(|| update.get("args"));
    if tool == Some("schedule")
        && let Some(p) = params
        && let Some(sched) = format_schedule_params(p)
    {
        return Some(format!("schedule {sched}"));
    }
    let target = update["command"]
        .as_str()
        .or_else(|| update["cmd"].as_str())
        .or_else(|| update["file_path"].as_str())
        .or_else(|| update["path"].as_str())
        .or_else(|| update["query"].as_str())
        .or_else(|| update["summary"].as_str())
        .or_else(|| update["title"].as_str())
        .filter(|s| !s.trim().is_empty())
        .map(clean_param_value)
        .or_else(|| params.and_then(extract_param_target));
    match (tool, target) {
        (Some(t), Some(a)) => Some(format!("{t} {a}")),
        (Some(t), None) => Some(t.to_owned()),
        (None, Some(a)) => Some(a),
        (None, None) => update["text_delta"]
            .as_str()
            .filter(|s| {
                !s.trim().is_empty() && !matches!(step_type, "user_input" | "system_message")
            })
            .map(str::to_owned),
    }
}

/// Strip earlier intermediate `agent_response` steps when AGY CLI concatenates
/// multiple response turns into `result.response`, keeping only the final step.
fn final_response_text<'a>(full: &'a str, steps: &[(u64, String)]) -> &'a str {
    let non_empty: Vec<&str> = steps
        .iter()
        .map(|(_, s)| s.as_str())
        .filter(|s| !s.trim().is_empty())
        .collect();
    if non_empty.len() <= 1 {
        return full;
    }
    let mut rest = full;
    let mut matched_all = true;
    for prev in &non_empty[..non_empty.len() - 1] {
        let skipped = rest.trim_start_matches(['\r', '\n']);
        if let Some(after) = skipped.strip_prefix(*prev) {
            rest = after;
        } else if let Some(after) = skipped.strip_prefix(prev.trim()) {
            rest = after;
        } else {
            matched_all = false;
            break;
        }
    }
    if matched_all {
        let tail = rest.trim_start_matches(['\r', '\n']);
        if !tail.trim().is_empty() {
            return tail;
        }
    }
    if let Some(last) = non_empty.last() {
        let last_trimmed = last.trim();
        let full_trimmed_end = full.trim_end();
        if let Some(prefix_len) = full_trimmed_end.len().checked_sub(last_trimmed.len())
            && full_trimmed_end.is_char_boundary(prefix_len)
            && &full_trimmed_end[prefix_len..] == last_trimmed
        {
            return &full[prefix_len..];
        }
    }
    full
}

pub fn normalize_observed(
    input: impl BufRead,
    message: u64,
    target: Target<'_>,
    sink: impl FnMut(Value) -> Result<(), Rejection>,
    observe: impl FnMut(Observation<'_>),
) -> Result<Value, Rejection> {
    normalize_observed_with_empty(input, message, target, sink, observe, false)
}

pub fn normalize_observed_with_empty(
    mut input: impl BufRead,
    message: u64,
    target: Target<'_>,
    mut sink: impl FnMut(Value) -> Result<(), Rejection>,
    mut observe: impl FnMut(Observation<'_>),
    allow_empty_response: bool,
) -> Result<Value, Rejection> {
    use Rejection::*;
    let first = read_record(&mut input)?.ok_or(Incomplete)?;
    let id = first["conversation_id"].as_str().ok_or(Identity)?;
    let expected_model = match target {
        Target::Resume(plan, _, _) | Target::Start(plan, _, _) => plan.expected_model(),
    };
    if message == 0
        || first["event"] != "init"
        || !NeonRoot::valid_id(id)
        || first["init"]["model"].as_str() != Some(expected_model)
        || !first["error"].is_null()
    {
        return Err(Identity);
    }
    let bound = match target {
        Target::Resume(plan, current, route) => {
            plan.matches(current, route) && route.conversation == id
        }
        Target::Start(plan, current, route) => plan.matches(current, route),
    };
    if !bound {
        return Err(Identity);
    }
    sink(json!({"event":"init","conversation_id":id,"init":{"model":expected_model}}))?;
    let mut updated = false;
    let mut response_steps: Vec<(u64, String)> = Vec::new();
    loop {
        let row = read_record(&mut input)?.ok_or(Incomplete)?;
        if !row["error"].is_null() {
            return Err(Failed);
        }
        match row["event"].as_str() {
            Some("step_update") => {
                let update = &row["step_update"];
                if update["conversation_id"] != id {
                    return Err(Identity);
                }
                if let Some(step_type) = update["step_type"].as_str().filter(|s| !s.is_empty()) {
                    let tool_name = update["tool_name"]
                        .as_str()
                        .or_else(|| update["tool_info"]["name"].as_str())
                        .or_else(|| update["tool"].as_str());
                    let params = update
                        .pointer("/tool_info/parameters")
                        .or_else(|| update.get("parameters"))
                        .or_else(|| update.get("args"));
                    if tool_name == Some("update_focus")
                        && let Some(focus) = params
                            .and_then(|p| p["focus"].as_str())
                            .map(|s| s.trim().trim_matches('"').trim())
                            .filter(|s| !s.is_empty())
                    {
                        observe(Observation::Focus(focus.to_owned()));
                    } else if tool_name == Some("update_steps")
                        && let Some(steps_val) = params.and_then(|p| p.get("steps"))
                    {
                        let parsed_steps = parse_stream_steps_value(steps_val);
                        if !parsed_steps.is_empty() {
                            observe(Observation::Steps(parsed_steps));
                        }
                    } else {
                        let detail = extract_step_detail(update, step_type);
                        let status = update["status"].as_str().filter(|s| !s.is_empty());
                        observe(Observation::Step {
                            kind: step_type,
                            index: update["step_index"].as_u64(),
                            delta: update["text_delta"].as_str().is_some_and(|s| !s.is_empty()),
                            detail,
                            status,
                        });
                    }
                }
                if update["step_type"] != "agent_response" {
                    continue;
                }
                let index = update["step_index"].as_u64().ok_or(InvalidRecord)?;
                let text = match update.get("text_delta") {
                    None => "",
                    Some(value) => value.as_str().ok_or(InvalidRecord)?,
                };
                if let Some((last_idx, buf)) = response_steps.last_mut()
                    && *last_idx == index
                {
                    buf.push_str(text);
                } else {
                    response_steps.push((index, text.to_owned()));
                }
                if !text.is_empty() || !updated {
                    sink(
                        json!({"event":"step_update","step_update":{"message":message,"conversation_id":id,"step_index":index,"text_delta":text}}),
                    )?;
                    updated = true;
                }
            }
            Some("result") => {
                let result = &row["result"];
                if result["conversation_id"] != id {
                    return Err(Identity);
                }
                if result["status"] != "SUCCESS" || !result["error"].is_null() {
                    return Err(Failed);
                }
                let raw_text = result["response"].as_str().unwrap_or("");
                if !allow_empty_response && raw_text.trim().is_empty() {
                    return Err(Incomplete);
                }
                let text = final_response_text(raw_text, &response_steps);
                observe(Observation::Finished);
                if read_record(&mut input)?.is_some() {
                    return Err(OutOfOrder);
                }
                if !updated {
                    // Mark actual terminal arrival when there were no public deltas.
                    sink(
                        json!({"event":"step_update","step_update":{"message":message,"conversation_id":id,"complete":true}}),
                    )?;
                }
                return Ok(
                    json!({"event":"result","result":{"conversation_id":id,"message":message,"text":text}}),
                );
            }
            _ => return Err(OutOfOrder),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::neon::{MODEL, PLANNER};
    use std::io::Cursor;

    #[test]
    fn normalize_observed_allows_empty_response_only_when_opted_in() {
        use crate::private_root::{Engine, Grant};
        let cid = "11111111-2222-3333-4444-555555555555";
        let lines = format!(
            "{{\"event\":\"init\",\"conversation_id\":\"{cid}\",\"init\":{{\"model\":\"{MODEL}\"}},\"error\":null}}\n\
             {{\"event\":\"result\",\"result\":{{\"conversation_id\":\"{cid}\",\"status\":\"SUCCESS\",\"response\":\"\",\"error\":null}}}}\n"
        );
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
        let route = RootRoute {
            grant,
            profile: 11,
            conversation: cid,
        };
        let both = &[MODEL, PLANNER];
        let plan = NeonRoot::prepare_selected(route, root, MODEL, Some(PLANNER), None, both, both)
            .unwrap();

        assert_eq!(
            normalize_observed(
                Cursor::new(lines.as_bytes()),
                1,
                Target::Resume(&plan, root, route),
                |_| Ok(()),
                |_| {},
            )
            .unwrap_err(),
            Rejection::Incomplete
        );
        let ok = normalize_observed_with_empty(
            Cursor::new(lines.as_bytes()),
            1,
            Target::Resume(&plan, root, route),
            |_| Ok(()),
            |_| {},
            true,
        )
        .unwrap();
        assert_eq!(ok["result"]["text"], "");
    }
}
