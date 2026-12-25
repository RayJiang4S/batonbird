//! Verify one Codex JSONL turn, with no subprocess, filesystem or retry logic.
//! The caller must pin the thread before launch, use a fresh last-message file,
//! and require a successful process exit as well as a successful verification.
//! Never resubmit a turn because verification failed.
use serde_json::Value;
use std::io::BufRead;

/// Per record, excluding LF and an optional preceding CR. No cumulative tail cap.
pub const MAX_LINE_BYTES: usize = 1024 * 1024;

/// Errors intentionally carry no raw event, identifier or message content.
#[derive(Debug, PartialEq, Eq)]
pub enum Rejection {
    Read,
    LineTooLong,
    InvalidRecord,
    Identity,
    OutOfOrder,
    Failed,
    Incomplete,
    BodyMismatch,
}

/// Borrows only the two independent inputs, never an event or a tool's output.
pub struct VerifiedTurn<'a> {
    pub thread_id: &'a str,
    pub text: &'a str,
}

enum Phase {
    NeedTurn,
    InTurn,
    Complete,
}

/// Retains the first event's identity and any read-ahead across the stdin handoff.
pub struct PinnedStream<R> {
    reader: R,
    expected: String,
    turn_id: Option<String>,
}

/// A complete stream is only one part of the proof. Wait for process success
/// before opening the invocation's own result file.
pub struct Completed {
    last: String,
}

impl Completed {
    pub fn confirm(self, file: &[u8]) -> Result<String, Rejection> {
        if self.last.trim().is_empty() || self.last.as_bytes() != file {
            return Err(Rejection::BodyMismatch);
        }
        Ok(self.last)
    }
}

/// Decode a JSON value without silently accepting duplicate keys.
pub fn decode_json(line: &[u8]) -> Result<Value, Rejection> {
    let event = serde_json::from_slice(line).map_err(|_| Rejection::InvalidRecord)?;
    if has_duplicate_keys(line, &event) {
        return Err(Rejection::InvalidRecord);
    }
    Ok(event)
}

/// Read one bounded LF-terminated child record, rejecting duplicate keys.
/// Clean EOF between records is distinct from a truncated final record.
pub fn read_record(input: &mut impl BufRead) -> Result<Option<Value>, Rejection> {
    let mut line = Vec::new();
    if next_line(input, &mut line, true)? {
        decode_json(&line).map(Some)
    } else {
        Ok(None)
    }
}

impl<R: BufRead> PinnedStream<R> {
    pub fn begin(mut reader: R, expected: &str) -> Result<Self, Rejection> {
        if !valid_id(expected) {
            return Err(Rejection::Identity);
        }
        let mut line = Vec::new();
        if !next_line(&mut reader, &mut line, true)? {
            return Err(Rejection::Incomplete);
        }
        let first = decode_json(&line)?;
        if kind_of(&first)? != "thread.started" || first["thread_id"].as_str() != Some(expected) {
            return Err(Rejection::Identity);
        }
        let mut turn_id = None;
        check_metadata(&first, expected, &mut turn_id, false, false)?;
        Ok(Self {
            reader,
            expected: expected.to_owned(),
            turn_id,
        })
    }

    /// The child pipe requires an LF on every record, including the terminal.
    pub fn finish(self) -> Result<Completed, Rejection> {
        self.drain(true)
    }

    fn drain(self, require_lf: bool) -> Result<Completed, Rejection> {
        let Self {
            mut reader,
            expected,
            mut turn_id,
        } = self;
        let expected_thread = expected.as_str();
        let mut line = Vec::new();
        let mut phase = Phase::NeedTurn;
        let mut last = None;
        while next_line(&mut reader, &mut line, require_lf)? {
            let event = decode_json(&line)?;
            let kind = kind_of(&event)?;
            let completed = matches!(kind, "turn.completed" | "item.completed");
            check_metadata(&event, expected_thread, &mut turn_id, completed, false)?;
            phase = match (&phase, kind) {
                (
                    _,
                    "error" | "turn.failed" | "turn.aborted" | "turn.interrupted"
                    | "turn.cancelled" | "turn.canceled" | "item.failed",
                ) => return Err(Rejection::Failed),
                (Phase::NeedTurn, "turn.started") => Phase::InTurn,
                (Phase::InTurn, "item.started" | "item.updated" | "item.completed") => {
                    let item = &event["item"];
                    // A command can fail and the agent can still complete the turn.
                    // Only a completed command with an explicit nonzero code qualifies.
                    let command_failure = completed
                        && item["type"] == "command_execution"
                        && item["exit_code"].as_i64().is_some_and(|code| code != 0);
                    check_metadata(
                        item,
                        expected_thread,
                        &mut turn_id,
                        completed,
                        command_failure,
                    )?;
                    match kind_of(item)? {
                        "error" | "failed" | "interrupted" => return Err(Rejection::Failed),
                        "agent_message" => {
                            last = if completed {
                                let message =
                                    item["text"].as_str().ok_or(Rejection::InvalidRecord)?;
                                match &item["phase"] {
                                    Value::Null => Some(message.to_owned()),
                                    phase if phase == "commentary" => None,
                                    phase if phase == "final_answer" => Some(message.to_owned()),
                                    _ => return Err(Rejection::InvalidRecord),
                                }
                            } else {
                                None
                            };
                        }
                        _ => {} // Never inspect tool output for message or event text.
                    }
                    Phase::InTurn
                }
                (Phase::InTurn, "turn.completed") if last.is_some() => Phase::Complete,
                (Phase::InTurn, "turn.completed") => return Err(Rejection::Incomplete),
                _ => return Err(Rejection::OutOfOrder),
            };
        }
        if !matches!(phase, Phase::Complete) {
            return Err(Rejection::Incomplete);
        }
        Ok(Completed {
            last: last.ok_or(Rejection::Incomplete)?,
        })
    }
}

/// Validate an already captured record sequence. A complete final JSON value
/// at EOF is allowed for this format, unlike the live child pipe.
pub fn verify_turn<'a>(
    input: impl BufRead,
    expected_thread: &'a str,
    final_body: &'a [u8],
) -> Result<VerifiedTurn<'a>, Rejection> {
    if final_body.len() > MAX_LINE_BYTES {
        return Err(Rejection::BodyMismatch);
    }
    let text = std::str::from_utf8(final_body).map_err(|_| Rejection::BodyMismatch)?;
    PinnedStream::begin(input, expected_thread)?
        .drain(false)?
        .confirm(final_body)?;
    Ok(VerifiedTurn {
        thread_id: expected_thread,
        text,
    })
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && !id.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn kind_of(value: &Value) -> Result<&str, Rejection> {
    value["type"]
        .as_str()
        .filter(|s| valid_id(s))
        .ok_or(Rejection::InvalidRecord)
}

// The standard stream need not repeat the thread ID or supply a turn ID.
// When present, either field must be consistent throughout the stream.
fn check_metadata(
    value: &Value,
    expected: &str,
    turn_id: &mut Option<String>,
    completed: bool,
    command_failure: bool,
) -> Result<(), Rejection> {
    if let Some(id) = value.get("thread_id")
        && id.as_str() != Some(expected)
    {
        return Err(Rejection::Identity);
    }
    if let Some(id) = value.get("turn_id") {
        let id = id
            .as_str()
            .filter(|s| valid_id(s))
            .ok_or(Rejection::Identity)?;
        match turn_id {
            Some(old) if old != id => return Err(Rejection::Identity),
            None => *turn_id = Some(id.to_owned()),
            _ => {}
        }
    }
    if command_failure
        && value["error"].is_null()
        && value
            .get("status")
            .is_none_or(|s| s == "failed" || s == "completed")
    {
        return Ok(());
    }
    if !value["error"].is_null()
        || matches!(
            value["status"].as_str(),
            Some("failed" | "interrupted" | "aborted" | "cancelled" | "canceled")
        )
        || (!value["exit_code"].is_null() && value["exit_code"].as_i64() != Some(0))
    {
        return Err(Rejection::Failed);
    }
    if completed
        && let Some(status) = value.get("status")
        && !matches!(status.as_str(), Some("completed" | "success" | "succeeded"))
    {
        return Err(Rejection::InvalidRecord);
    }
    Ok(())
}

// fill_buf avoids both unbounded read_line allocation and implicit retries on
// Interrupted. Accept a complete final JSON record without a trailing LF.
fn next_line(
    input: &mut impl BufRead,
    line: &mut Vec<u8>,
    require_lf: bool,
) -> Result<bool, Rejection> {
    line.clear();
    loop {
        let bytes = input.fill_buf().map_err(|_| Rejection::Read)?;
        if bytes.is_empty() {
            if require_lf && !line.is_empty() {
                return Err(Rejection::Incomplete);
            }
            break;
        }
        let remaining = MAX_LINE_BYTES + 1 - line.len();
        let newline = bytes.iter().take(remaining + 1).position(|&b| b == b'\n');
        let count = newline.unwrap_or(bytes.len());
        if count > remaining {
            return Err(Rejection::LineTooLong);
        }
        line.extend_from_slice(&bytes[..count]);
        if line.len() > MAX_LINE_BYTES && line.last() != Some(&b'\r') {
            return Err(Rejection::LineTooLong);
        }
        input.consume(count + usize::from(newline.is_some()));
        if newline.is_some() {
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if line.is_empty() {
                return Err(Rejection::InvalidRecord);
            }
            break;
        }
    }
    if line.len() > MAX_LINE_BYTES {
        return Err(Rejection::LineTooLong);
    }
    Ok(!line.is_empty())
}

// serde_json::Value keeps only the last duplicate field. In already valid JSON,
// each colon outside a string must correspond to one surviving object member.
// This also catches escaped aliases of a key, without parsing embedded tool text.
fn has_duplicate_keys(line: &[u8], event: &Value) -> bool {
    fn members(value: &Value) -> usize {
        match value {
            Value::Object(map) => map.len() + map.values().map(members).sum::<usize>(),
            Value::Array(list) => list.iter().map(members).sum(),
            _ => 0,
        }
    }
    let mut quoted = false;
    let mut count = 0;
    let mut bytes = line.iter();
    while let Some(byte) = bytes.next() {
        match byte {
            b'\\' if quoted => {
                bytes.next();
            }
            b'"' => quoted = !quoted,
            b':' if !quoted => count += 1,
            _ => {}
        }
    }
    count != members(event)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{self, BufReader, Read};

    const THREAD: &str = r#"{"type":"thread.started","thread_id":"session-a"}"#;
    const START: &str = r#"{"type":"turn.started"}"#;
    const ANSWER: &str =
        r#"{"type":"item.completed","item":{"id":"i1","type":"agent_message","text":"done"}}"#;
    const END: &str = r#"{"type":"turn.completed","usage":{"output_tokens":1}}"#;
    const TOOL: &str = r#"{"type":"item.completed","item":{"type":"command_execution","text":"done","aggregated_output":"done","exit_code":0}}"#;

    fn check(rows: &[&str]) -> Result<(), Rejection> {
        let stream = rows.join("\n");
        verify_turn(stream.as_bytes(), "session-a", b"done").map(|_| ())
    }

    #[test]
    fn verifies_exact_multiline_body_over_fragmented_crlf_records() {
        let answer = r#"{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"完成\n  ok "}}"#;
        let stream = [THREAD, START, ANSWER, answer, END, ""].join("\r\n");
        let input = BufReader::with_capacity(1, stream.as_bytes());
        let verified = verify_turn(input, "session-a", "完成\n  ok ".as_bytes()).unwrap();
        assert_eq!(verified.thread_id, "session-a");
        assert_eq!(verified.text, "完成\n  ok ");
        assert_eq!(
            verify_turn(stream.as_bytes(), "session-a", b"done").err(),
            Some(Rejection::BodyMismatch)
        );
    }

    #[test]
    fn keeps_initial_evidence_beyond_a_long_tool_stream() {
        let mut rows = vec![THREAD.to_owned(), START.to_owned()];
        for i in 0..80 {
            rows.push(
                serde_json::json!({
                    "type": "item.completed",
                    "item": {"type":"command_execution", "id":format!("tool-{i}"),
                        "aggregated_output":format!("{THREAD}: {}", "x".repeat(1024)),
                        "details":[{"key":"a:b"}]}
                })
                .to_string(),
            );
        }
        rows.extend([ANSWER.to_owned(), END.to_owned()]);
        let stream = rows.join("\n");
        assert!(stream.len() > 65_536);
        let input = BufReader::with_capacity(37, stream.as_bytes());
        assert_eq!(
            verify_turn(input, "session-a", b"done").unwrap().thread_id,
            "session-a"
        );
        assert_eq!(
            verify_turn(stream.as_bytes(), "session-b", b"done").err(),
            Some(Rejection::Identity)
        );
        rows.remove(0);
        assert!(verify_turn(rows.join("\n").as_bytes(), "session-a", b"done").is_err());
    }

    #[test]
    fn line_limit_applies_before_parsing_even_without_a_newline() {
        let mut padded = TOOL.to_owned();
        let offset = padded.rfind("done").unwrap();
        padded.insert_str(offset, &"x".repeat(MAX_LINE_BYTES - TOOL.len()));
        assert_eq!(padded.len(), MAX_LINE_BYTES);
        assert_eq!(check(&[THREAD, START, &padded, ANSWER, END]), Ok(()));
        let crlf = [THREAD, START, &padded, ANSWER, END, ""].join("\r\n");
        assert!(verify_turn(crlf.as_bytes(), "session-a", b"done").is_ok());
        let oversized = format!("{padded} ");
        assert_eq!(
            check(&[THREAD, START, &oversized, ANSWER, END]),
            Err(Rejection::LineTooLong)
        );
        assert_eq!(
            check(&[THREAD, START, &oversized]),
            Err(Rejection::LineTooLong)
        );
    }

    #[test]
    fn contradictory_completion_and_non_string_phase_cannot_confirm_a_result() {
        let unfinished = r#"{"type":"turn.completed","status":"in_progress"}"#;
        let malformed = r#"{"type":"item.completed","item":{"type":"agent_message","text":"done","phase":false}}"#;
        assert_eq!(
            check(&[THREAD, START, ANSWER, unfinished]),
            Err(Rejection::InvalidRecord)
        );
        assert_eq!(
            check(&[THREAD, START, malformed, END]),
            Err(Rejection::InvalidRecord)
        );
    }

    #[test]
    fn tool_reasoning_and_partial_or_commentary_messages_are_not_results() {
        for other in [
            TOOL,
            r#"{"type":"item.completed","item":{"type":"reasoning","text":"done"}}"#,
            r#"{"type":"item.started","item":{"type":"agent_message","text":"done"}}"#,
            r#"{"type":"item.updated","item":{"type":"agent_message","text":"done"}}"#,
            r#"{"type":"item.completed","item":{"type":"agent_message","phase":"commentary","text":"done"}}"#,
            r#"{"type":"item.completed","item":{"type":"agent_message","text":true}}"#,
        ] {
            assert!(check(&[THREAD, START, other, END]).is_err());
        }
        let later =
            r#"{"type":"item.completed","item":{"type":"agent_message","text":"different"}}"#;
        assert_eq!(
            check(&[THREAD, START, ANSWER, later, TOOL, END]),
            Err(Rejection::BodyMismatch)
        );
    }

    #[test]
    fn rejects_missing_wrong_or_duplicate_identity() {
        let stream = [THREAD, START, ANSWER, END].join("\n");
        for expected in ["", " ", "session-A", "session-a "] {
            assert!(verify_turn(stream.as_bytes(), expected, b"done").is_err());
        }
        for first in [
            r#"{"type":"thread.started"}"#,
            r#"{"type":"thread.started","thread_id":null}"#,
            r#"{"type":"thread.started","thread_id":"x","thread_id":"session-a"}"#,
            r#"{"type":"thread.started","thread_id":"x","thread\u005fid":"session-a"}"#,
        ] {
            assert!(check(&[first, START, ANSWER, END]).is_err());
        }
        let other = r#"{"type":"turn.completed","thread_id":"session-b"}"#;
        assert_eq!(
            check(&[THREAD, START, ANSWER, other]),
            Err(Rejection::Identity)
        );
        let start = r#"{"type":"turn.started","turn_id":"t1"}"#;
        let end = r#"{"type":"turn.completed","turn_id":"t2"}"#;
        assert_eq!(
            check(&[THREAD, start, ANSWER, end]),
            Err(Rejection::Identity)
        );
        let duplicate = r#"{"type":"item.completed","item":{"type":"tool","type":"agent_message","text":"done"}}"#;
        assert_eq!(
            check(&[THREAD, START, duplicate, END]),
            Err(Rejection::InvalidRecord)
        );
    }

    #[test]
    fn rejects_malformed_incomplete_reordered_or_extra_records() {
        for rows in [
            &[][..],
            &[START, ANSWER, END],
            &[THREAD, ANSWER, END],
            &[THREAD, START, END],
            &[THREAD, START, ANSWER],
            &[THREAD, THREAD, START, ANSWER, END],
            &[THREAD, START, START, ANSWER, END],
            &[THREAD, START, ANSWER, END, END],
            &[THREAD, START, ANSWER, END, START, ANSWER, END],
            &[THREAD, START, "", ANSWER, END],
            &[THREAD, START, "{}", ANSWER, END],
            &[THREAD, START, ANSWER, "{", END],
            &[THREAD, START, ANSWER, END, "{"],
        ] {
            assert!(check(rows).is_err());
        }
    }

    #[test]
    fn command_exit_is_not_the_outer_exit() {
        for command in [
            r#"{"type":"item.completed","item":{"type":"command_execution","exit_code":1}}"#,
            r#"{"type":"item.completed","item":{"type":"command_execution","status":"failed","exit_code":1}}"#,
        ] {
            assert_eq!(check(&[THREAD, START, command, ANSWER, END]), Ok(()));
            assert_eq!(
                check(&[THREAD, START, command, END]),
                Err(Rejection::Incomplete)
            );
            assert_eq!(
                check(&[
                    THREAD,
                    START,
                    command,
                    ANSWER,
                    r#"{"type":"turn.completed","exit_code":1}"#
                ]),
                Err(Rejection::Failed)
            );
        }
    }

    #[test]
    fn failures_are_terminal_even_if_success_is_also_reported() {
        for failure in [
            r#"{"type":"error","message":"sample"}"#,
            r#"{"type":"turn.failed"}"#,
            r#"{"type":"turn.interrupted"}"#,
            r#"{"type":"turn.cancelled"}"#,
            r#"{"type":"item.completed","item":{"type":"error"}}"#,
            r#"{"type":"item.completed","item":{"type":"command_execution","status":"failed"}}"#,
            r#"{"type":"turn.completed","exit_code":1}"#,
            r#"{"type":"item.completed","item":{"type":"command_execution","exit_code":1,"status":"interrupted"}}"#,
            r#"{"type":"turn.completed","error":{"message":"sample"}}"#,
        ] {
            assert_eq!(
                check(&[THREAD, START, failure, ANSWER, END]),
                Err(Rejection::Failed)
            );
            assert!(check(&[THREAD, START, ANSWER, END, failure]).is_err());
        }
    }

    #[test]
    fn rejects_empty_invalid_or_nonidentical_file_bytes() {
        let stream = [THREAD, START, ANSWER, END].join("\n");
        for body in [b"".as_slice(), b" ", b"\xff", b"done\n", b" done", b"Done"] {
            assert_eq!(
                verify_turn(stream.as_bytes(), "session-a", body).err(),
                Some(Rejection::BodyMismatch)
            );
        }
    }

    #[test]
    fn interrupted_read_after_completion_is_not_clean_eof_and_is_not_retried() {
        struct Interrupt(bool);
        impl Read for Interrupt {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                assert!(!self.0, "unexpected retry");
                self.0 = true;
                Err(io::ErrorKind::Interrupted.into())
            }
        }
        let stream = [THREAD, START, ANSWER, END, ""].join("\n");
        let reader = stream.as_bytes().chain(BufReader::new(Interrupt(false)));
        assert_eq!(
            verify_turn(reader, "session-a", b"done").err(),
            Some(Rejection::Read)
        );
    }
}
