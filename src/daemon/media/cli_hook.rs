//! Shell-free external CLI STT provider supervised via `process_watch`.
use crate::process_watch::{Limits, Watch, execute};
use serde_json::Value;
use std::{io::Read, path::Path, process::Command, time::Duration};

const MAX_CLI_STDOUT_BYTES: u64 = 256 * 1024;

/// Substitute only allowlisted placeholders without invoking any shell.
pub fn expand_cli_args(
    args: &[String],
    attachment_path: &Path,
    mime_type: &str,
    language: &str,
    max_chars: usize,
) -> Vec<String> {
    let path_str = attachment_path.to_string_lossy();
    let max_str = max_chars.to_string();
    args.iter()
        .map(|arg| {
            arg.replace("{{attachment_path}}", &path_str)
                .replace("{{mime_type}}", mime_type)
                .replace("{{language}}", language)
                .replace("{{max_chars}}", &max_str)
        })
        .collect()
}

pub fn parse_cli_transcript_stdout(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('{')
        && let Ok(val) = serde_json::from_str::<Value>(trimmed)
    {
        return val
            .get("text")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
    }
    Some(trimmed.to_owned())
}

pub fn transcribe_cli(
    command: &Path,
    args: &[String],
    attachment_path: &Path,
    mime_type: &str,
    max_chars: usize,
    timeout: Duration,
    state_dir: &Path,
) -> std::result::Result<String, String> {
    let expanded = expand_cli_args(args, attachment_path, mime_type, "", max_chars);
    let mut cmd = Command::new(command);
    crate::platform::process::apply_clean_subprocess_env(
        &mut cmd,
        Some(state_dir),
        &["LC_ALL", "USER"],
        &[],
    );
    cmd.args(&expanded);

    let running = || !crate::daemon::is_hard_stopping();
    let limits = Limits {
        first: timeout,
        idle: timeout,
        finish: Duration::from_secs(5),
    };
    let watch = Watch::new(limits, &running);
    let raw = execute(&mut cmd, b"", &watch, |reader| {
        let mut buf = Vec::new();
        reader
            .take(MAX_CLI_STDOUT_BYTES)
            .read_to_end(&mut buf)
            .map_err(|_| "cli_read_failed")?;
        String::from_utf8(buf).map_err(|_| "cli_utf8_failed")
    })
    .map_err(|code| format!("cli_{code}"))?;
    parse_cli_transcript_stdout(&raw).ok_or_else(|| "empty_transcript".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_only_allowlisted_placeholders_without_shell() {
        let args = vec![
            "--input".to_owned(),
            "{{attachment_path}}".to_owned(),
            "--mime".to_owned(),
            "{{mime_type}}".to_owned(),
            "--lang".to_owned(),
            "{{language}}".to_owned(),
            "--max".to_owned(),
            "{{max_chars}}".to_owned(),
            "--literal".to_owned(),
            "$(echo hi)".to_owned(),
        ];
        let expanded = expand_cli_args(
            &args,
            Path::new("/tmp/voice note.ogg"),
            "audio/ogg",
            "zh-CN",
            4096,
        );
        assert_eq!(
            expanded,
            vec![
                "--input",
                "/tmp/voice note.ogg",
                "--mime",
                "audio/ogg",
                "--lang",
                "zh-CN",
                "--max",
                "4096",
                "--literal",
                "$(echo hi)",
            ]
        );
    }

    #[test]
    fn parses_plain_and_json_cli_stdout_and_fails_cleanly_on_missing_exe() {
        assert_eq!(
            parse_cli_transcript_stdout("  hello world \n").as_deref(),
            Some("hello world")
        );
        assert_eq!(
            parse_cli_transcript_stdout(r#"{"text": "from json"}"#).as_deref(),
            Some("from json")
        );
        assert_eq!(parse_cli_transcript_stdout(r#"{"text": "   "}"#), None);
        assert_eq!(parse_cli_transcript_stdout("   \n"), None);

        let missing = std::env::temp_dir().join("batonbird-missing-stt-cli-binary");
        let err = transcribe_cli(
            &missing,
            &[],
            Path::new("voice.ogg"),
            "audio/ogg",
            1000,
            Duration::from_secs(2),
            &std::env::temp_dir(),
        )
        .unwrap_err();
        assert!(err.starts_with("cli_"), "unexpected err: {err}");
    }
}
