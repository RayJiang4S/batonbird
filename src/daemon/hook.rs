//! Fail-open lifecycle hook commands (Antigravity `hooks.json` `Stop` guard).
use crate::{
    desktop_pull::{
        DesktopIpcRequest, default_desktop_socket_path, ipc_call_with_timeout,
        parse_transcript_record,
    },
    lane_runtime::Result,
};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::Duration,
};

const MAX_HOOK_STDIN_BYTES: u64 = 256 * 1024;
const TRANSCRIPT_TAIL_BYTES: u64 = 64 * 1024;
const GUARD_IPC_TIMEOUT: Duration = Duration::from_millis(800);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HookCommand {
    AgyStopGuard { socket: PathBuf },
}

pub(crate) fn parse_cli_hook_args(args: &[String]) -> Result<HookCommand> {
    let sub = args.get(1).map(String::as_str).ok_or("usage")?;
    if sub != "agy-stop-guard" {
        return Err("unknown_subcommand");
    }
    let mut socket = default_desktop_socket_path();
    let mut i = 2usize;
    while i < args.len() {
        match args[i].as_str() {
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok(HookCommand::AgyStopGuard { socket })
}

/// Scan at most the trailing 64 KiB of `path` within the current turn (stopping
/// at the newest `USER_INPUT`, `SYSTEM_MESSAGE`, or `source == "USER"` record)
/// to detect active async work (subagent, timer, peer send, or non-wait bg task).
pub(crate) fn transcript_turn_has_pending_async(path: &Path) -> bool {
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let Ok(meta) = file.metadata() else {
        return false;
    };
    let len = meta.len();
    if len == 0 {
        return false;
    }
    let start = len.saturating_sub(TRANSCRIPT_TAIL_BYTES);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return false;
    }
    let mut buf = Vec::new();
    if file
        .take(TRANSCRIPT_TAIL_BYTES)
        .read_to_end(&mut buf)
        .is_err()
    {
        return false;
    }
    let text = String::from_utf8_lossy(&buf);
    let lines: Vec<&str> = text.lines().collect();
    for (idx, line) in lines.iter().enumerate().rev() {
        if start > 0 && idx == 0 {
            continue;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if matches!(val["type"].as_str(), Some("USER_INPUT" | "SYSTEM_MESSAGE"))
            || val["source"].as_str() == Some("USER")
        {
            break;
        }
        let rec = parse_transcript_record(trimmed);
        if !rec.subagent_waits.is_empty()
            || rec.scheduled_timer_secs.is_some()
            || !rec.peer_sends.is_empty()
        {
            return true;
        }
        if rec.generic_background_running
            && !trimmed.contains("batonbird wait")
            && !trimmed.contains("agent-relay wait")
        {
            return true;
        }
    }
    false
}

fn format_guard_reason(
    locale: &str,
    actor: &str,
    missing_wait: bool,
    pending_count: u64,
    unreplied: Option<(u64, u64)>,
) -> String {
    let zh = locale == "zh-CN";
    match (unreplied, missing_wait) {
        (Some((msg_id, ch)), true) => {
            if zh {
                let pending_note = if pending_count > 0 {
                    format!("（队列待收 {pending_count} 条）")
                } else {
                    String::new()
                };
                format!(
                    "检测到来自频道 {ch} 的主人消息（msg_id: {msg_id}）尚未通过 `batonbird reply` 回复，且 `{actor}` 当前未挂载 `batonbird wait` 监听{pending_note}。请先用 `batonbird reply {actor} --reply-to {msg_id} --stdin` 回复（若确实无需回复请忽略），并在结束回合前立即在后台执行 `batonbird wait {actor} --replace`（WaitMsBeforeAsync=500, IsDaemon=false）。"
                )
            } else {
                let pending_note = if pending_count > 0 {
                    format!(" ({pending_count} queued)")
                } else {
                    String::new()
                };
                format!(
                    "Owner message (msg_id: {msg_id}, channel {ch}) has not been replied to via `batonbird reply`, and `{actor}` has no active `batonbird wait` listener{pending_note}. Reply via `batonbird reply {actor} --reply-to {msg_id} --stdin` if a reply is expected, and re-arm `batonbird wait {actor} --replace` in the background (WaitMsBeforeAsync=500, IsDaemon=false) before ending the turn."
                )
            }
        }
        (None, true) => {
            if zh {
                let pending_note = if pending_count > 0 {
                    format!("（队列已有 {pending_count} 条消息等待消费）")
                } else {
                    String::new()
                };
                format!(
                    "检测到 `{actor}` 当前没有活跃的 `batonbird wait` 监听{pending_note}。请立即在后台重新执行 `batonbird wait {actor} --replace`（WaitMsBeforeAsync=500, IsDaemon=false），确认挂起后再结束本回合。"
                )
            } else {
                let pending_note = if pending_count > 0 {
                    format!(" ({pending_count} pending message(s) waiting in queue)")
                } else {
                    String::new()
                };
                format!(
                    "No active `batonbird wait` listener is mounted for `{actor}`{pending_note}. Re-arm `batonbird wait {actor} --replace` in the background (WaitMsBeforeAsync=500, IsDaemon=false) before ending the turn."
                )
            }
        }
        (Some((msg_id, ch)), false) => {
            if zh {
                format!(
                    "检测到来自频道 {ch} 的主人消息（msg_id: {msg_id}）尚未通过 `batonbird reply {actor} --reply-to {msg_id}` 回复。如需答复请补发 `batonbird reply`；若本意即为静默结束（NO_REPLY），可直接正常收尾。"
                )
            } else {
                format!(
                    "Owner message (msg_id: {msg_id}, channel {ch}) has not been replied to via `batonbird reply {actor} --reply-to {msg_id}`. Send the reply if expected, or finish cleanly if intentionally NO_REPLY."
                )
            }
        }
        (None, false) => String::new(),
    }
}

/// Pure, fail-open evaluator for Antigravity `Stop` hook JSON payloads.
pub(crate) fn evaluate_agy_stop_event(
    stdin_bytes: &[u8],
    query_daemon: impl FnOnce(&str, bool) -> Option<Value>,
) -> Value {
    let Ok(event) = serde_json::from_slice::<Value>(stdin_bytes) else {
        return json!({});
    };
    if event["terminationReason"].as_str() != Some("NO_TOOL_CALL") {
        return json!({});
    }
    match event.get("continuationActive").and_then(Value::as_bool) {
        Some(true) => return json!({}),
        None if event["executionNum"].as_u64().unwrap_or(0) > 0 => return json!({}),
        _ => {}
    }
    let Some(conv_id) = event["conversationId"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return json!({});
    };
    let has_pending_async = event["transcriptPath"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(Path::new)
        .filter(|p| p.is_file())
        .is_some_and(transcript_turn_has_pending_async);

    let Some(resp) = query_daemon(conv_id, has_pending_async) else {
        return json!({});
    };
    if resp["ok"] != true || resp["managed"] != true || resp["draining"] == true {
        return json!({});
    }
    let Some(actor) = resp["actor"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return json!({});
    };
    let locale = resp["locale"].as_str().unwrap_or("en");
    let requires_waiter = resp["requires_waiter"].as_bool().unwrap_or(false);
    let has_waiter = resp["has_waiter"].as_bool().unwrap_or(false);
    let pending_count = resp["pending_count"].as_u64().unwrap_or(0);
    let unreplied = resp
        .get("unreplied_human_turn")
        .and_then(Value::as_object)
        .and_then(|o| Some((o.get("msg_id")?.as_u64()?, o.get("channel")?.as_u64()?)));
    let missing_wait = requires_waiter && !has_waiter;
    if !missing_wait && unreplied.is_none() {
        return json!({});
    }
    let reason = format_guard_reason(locale, actor, missing_wait, pending_count, unreplied);
    if reason.is_empty() {
        return json!({});
    }
    json!({
        "decision": "continue",
        "reason": reason,
    })
}

pub(crate) fn run_agy_stop_guard(socket: &Path) -> Value {
    let mut buf = Vec::new();
    if io::stdin()
        .take(MAX_HOOK_STDIN_BYTES)
        .read_to_end(&mut buf)
        .is_err()
    {
        return json!({});
    }
    evaluate_agy_stop_event(&buf, |conversation_id, has_pending_async| {
        ipc_call_with_timeout(
            socket,
            &DesktopIpcRequest::DesktopGuard {
                conversation_id: conversation_id.to_owned(),
                has_pending_async,
            },
            GUARD_IPC_TIMEOUT,
        )
        .ok()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn parse_cli_hook_args_handles_default_and_custom_socket() {
        let cmd = parse_cli_hook_args(&["hook".to_owned(), "agy-stop-guard".to_owned()]).unwrap();
        assert_eq!(
            cmd,
            HookCommand::AgyStopGuard {
                socket: default_desktop_socket_path()
            }
        );
        let custom = parse_cli_hook_args(&[
            "hook".to_owned(),
            "agy-stop-guard".to_owned(),
            "--socket".to_owned(),
            "/tmp/custom.sock".to_owned(),
        ])
        .unwrap();
        assert_eq!(
            custom,
            HookCommand::AgyStopGuard {
                socket: PathBuf::from("/tmp/custom.sock")
            }
        );
        assert!(parse_cli_hook_args(&["hook".to_owned(), "other".to_owned()]).is_err());
        assert!(
            parse_cli_hook_args(&[
                "hook".to_owned(),
                "agy-stop-guard".to_owned(),
                "--bogus".to_owned()
            ])
            .is_err()
        );
    }

    #[test]
    fn evaluate_agy_stop_event_enforces_gates_antiloop_and_fail_open() {
        // Malformed JSON -> {}
        assert_eq!(
            evaluate_agy_stop_event(b"not-json", |_, _| panic!("must not query")),
            json!({})
        );
        // Non NO_TOOL_CALL -> {}
        let cancel = serde_json::to_vec(&json!({
            "terminationReason": "USER_CANCELED",
            "continuationActive": false,
            "conversationId": "conv-1"
        }))
        .unwrap();
        assert_eq!(
            evaluate_agy_stop_event(&cancel, |_, _| panic!("must not query")),
            json!({})
        );
        // continuationActive: true -> {}
        let cont = serde_json::to_vec(&json!({
            "terminationReason": "NO_TOOL_CALL",
            "continuationActive": true,
            "conversationId": "conv-1"
        }))
        .unwrap();
        assert_eq!(
            evaluate_agy_stop_event(&cont, |_, _| panic!("must not query")),
            json!({})
        );
        // Absent continuationActive with executionNum > 0 -> {}
        let exec1 = serde_json::to_vec(&json!({
            "terminationReason": "NO_TOOL_CALL",
            "executionNum": 1,
            "conversationId": "conv-1"
        }))
        .unwrap();
        assert_eq!(
            evaluate_agy_stop_event(&exec1, |_, _| panic!("must not query")),
            json!({})
        );
        // Daemon unreachable -> fail-open {}
        let ok_ev = serde_json::to_vec(&json!({
            "terminationReason": "NO_TOOL_CALL",
            "continuationActive": false,
            "conversationId": "conv-1"
        }))
        .unwrap();
        assert_eq!(evaluate_agy_stop_event(&ok_ev, |_, _| None), json!({}));
        // Unmanaged -> {}
        assert_eq!(
            evaluate_agy_stop_event(&ok_ev, |_, _| Some(json!({"ok": true, "managed": false}))),
            json!({})
        );
        // Draining -> {}
        assert_eq!(
            evaluate_agy_stop_event(&ok_ev, |_, _| Some(json!({
                "ok": true, "managed": true, "draining": true, "actor": "lead",
                "requires_waiter": true, "has_waiter": false
            }))),
            json!({})
        );
        // Healthy waiter & no unreplied -> {}
        assert_eq!(
            evaluate_agy_stop_event(&ok_ev, |_, _| Some(json!({
                "ok": true, "managed": true, "draining": false, "actor": "lead",
                "locale": "en", "requires_waiter": true, "has_waiter": true,
                "pending_count": 0, "unreplied_human_turn": null
            }))),
            json!({})
        );
    }

    #[test]
    fn evaluate_agy_stop_event_formats_en_and_zh_continue_reasons() {
        let ev = serde_json::to_vec(&json!({
            "terminationReason": "NO_TOOL_CALL",
            "continuationActive": false,
            "conversationId": "conv-2"
        }))
        .unwrap();

        let zh_wait = evaluate_agy_stop_event(&ev, |cid, async_flag| {
            assert_eq!(cid, "conv-2");
            assert!(!async_flag);
            Some(json!({
                "ok": true, "managed": true, "draining": false, "actor": "ops",
                "locale": "zh-CN", "requires_waiter": true, "has_waiter": false,
                "pending_count": 2, "unreplied_human_turn": null
            }))
        });
        assert_eq!(zh_wait["decision"], "continue");
        let z_reason = zh_wait["reason"].as_str().unwrap();
        assert!(z_reason.contains("batonbird wait ops --replace"));
        assert!(z_reason.contains("2"));

        let en_both = evaluate_agy_stop_event(&ev, |_, _| {
            Some(json!({
                "ok": true, "managed": true, "draining": false, "actor": "ops",
                "locale": "en", "requires_waiter": true, "has_waiter": false,
                "pending_count": 0, "unreplied_human_turn": {"msg_id": 42, "channel": 99}
            }))
        });
        assert_eq!(en_both["decision"], "continue");
        let e_reason = en_both["reason"].as_str().unwrap();
        assert!(e_reason.contains("batonbird reply ops --reply-to 42"));
        assert!(e_reason.contains("batonbird wait ops --replace"));

        let zh_reply_only = evaluate_agy_stop_event(&ev, |_, _| {
            Some(json!({
                "ok": true, "managed": true, "draining": false, "actor": "ops",
                "locale": "zh-CN", "requires_waiter": true, "has_waiter": true,
                "pending_count": 0, "unreplied_human_turn": {"msg_id": 77, "channel": 88}
            }))
        });
        assert_eq!(zh_reply_only["decision"], "continue");
        assert!(
            zh_reply_only["reason"]
                .as_str()
                .unwrap()
                .contains("msg_id: 77")
        );
    }

    #[test]
    fn transcript_turn_has_pending_async_distinguishes_wait_from_real_async() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-hook-tp-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let tp = dir.join("transcript.jsonl");

        // Only batonbird wait running -> false
        {
            let mut f = File::create(&tp).unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "hi"})
            )
            .unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "GENERIC", "status": "RUNNING", "content": "Tool is running as a background task with task id: c/task-1\nTask Description: batonbird wait ops --replace"})
            )
            .unwrap();
        }
        assert!(!transcript_turn_has_pending_async(&tp));

        // Non-wait background command in current turn -> true
        {
            let mut f = File::create(&tp).unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "hi"})
            )
            .unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "GENERIC", "status": "RUNNING", "content": "Tool is running as a background task with task id: c/task-2\nTask Description: cargo test"})
            )
            .unwrap();
        }
        assert!(transcript_turn_has_pending_async(&tp));

        // Schedule in previous turn separated by USER_INPUT -> false
        {
            let mut f = File::create(&tp).unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "PLANNER_RESPONSE", "tool_calls": [{"name": "schedule", "args": {"DurationSeconds": 60}}]})
            )
            .unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "next"})
            )
            .unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "PLANNER_RESPONSE", "content": "done"})
            )
            .unwrap();
        }
        assert!(!transcript_turn_has_pending_async(&tp));

        // Schedule in current turn -> true
        {
            let mut f = File::create(&tp).unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "wait"})
            )
            .unwrap();
            writeln!(
                f,
                "{}",
                json!({"type": "PLANNER_RESPONSE", "tool_calls": [{"name": "schedule", "args": {"DurationSeconds": 60}}]})
            )
            .unwrap();
        }
        assert!(transcript_turn_has_pending_async(&tp));

        // Missing file -> false
        assert!(!transcript_turn_has_pending_async(
            &dir.join("missing.jsonl")
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
