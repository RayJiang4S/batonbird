//! Generic 0-token owner-only emoji reaction hooks (`reaction_hooks`).
//!
//! Strictly executes deterministic local commands on `MESSAGE_REACTION_ADD`
//! events triggered by `daemon.config.owner` — never touches AI engines and
//! never hardcodes personal tools. Message context is fed as JSON on stdin.
use crate::{
    daemon_config::ReactionHookSpec,
    lane_runtime::{discord_jump_url, resolve_tmpdir},
    preview::DiscordPreview,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    num::NonZeroU64 as Id,
    path::Path,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

pub(crate) const HOOK_DEDUPE_WINDOW: Duration = Duration::from_secs(10);
const MAX_HOOK_STDERR_BYTES: u64 = 4096;
const MAX_HOOK_STDOUT_BYTES: u64 = 4096;

/// Match an owner-only `MESSAGE_REACTION_ADD` event against configured `reaction_hooks`.
pub fn parse_owner_reaction_hook(
    frame: &Value,
    guild: Id,
    owner: Id,
    hooks: &[ReactionHookSpec],
) -> Option<(Id, Id, ReactionHookSpec)> {
    if hooks.is_empty() || frame["t"] != "MESSAGE_REACTION_ADD" {
        return None;
    }
    let d = &frame["d"];
    if d["guild_id"] != guild.to_string() || d["user_id"] != owner.to_string() {
        return None;
    }
    let emoji = d["emoji"]["name"].as_str()?.trim();
    let hook = hooks.iter().find(|h| h.emoji == emoji)?.clone();
    let ch: Id = d["channel_id"].as_str()?.parse().ok()?;
    let msg_id: Id = d["message_id"].as_str()?.parse().ok()?;
    Some((ch, msg_id, hook))
}

#[allow(clippy::too_many_arguments)]
pub fn build_reaction_hook_payload(
    emoji: &str,
    guild: Id,
    channel: Id,
    message_id: Id,
    is_thread: bool,
    bot_actor: &str,
    clone_id: Option<&str>,
    clone_name: Option<&str>,
    trust_domain: &str,
    message_obj: Option<&Value>,
) -> Value {
    let jump_url = discord_jump_url(guild, channel, message_id);
    let content = message_obj
        .and_then(|m| m["content"].as_str())
        .unwrap_or("");
    let author_id = message_obj
        .and_then(|m| m["author"]["id"].as_str())
        .unwrap_or("");
    let author_is_bot = message_obj
        .and_then(|m| m["author"]["bot"].as_bool())
        .unwrap_or(false);
    let timestamp = message_obj
        .and_then(|m| m["timestamp"].as_str())
        .unwrap_or("");
    json!({
        "event": "message_reaction_add",
        "emoji": emoji,
        "guild_id": guild.to_string(),
        "channel_id": channel.to_string(),
        "message_id": message_id.to_string(),
        "is_thread": is_thread,
        "bot_actor": bot_actor,
        "clone_id": clone_id,
        "clone_name": clone_name,
        "trust_domain": trust_domain,
        "jump_url": jump_url,
        "content": content,
        "author_id": author_id,
        "author_is_bot": author_is_bot,
        "timestamp": timestamp,
    })
}

/// Run a configured local hook command with `env_clear()`, JSON stdin, and a
/// strict timeout. Captures bounded stdout when `capture_stdout` is true and
/// returns bounded stderr snippet on failure.
pub(crate) fn run_sandboxed_hook_command(
    command: &[String],
    timeout_sec: u64,
    payload_json: &[u8],
    state_dir: &Path,
    capture_stdout: bool,
) -> std::result::Result<String, String> {
    let exe = command.first().ok_or("empty_command")?;
    let mut cmd = Command::new(exe);
    cmd.env_clear();
    for key in ["HOME", "PATH", "LANG", "LC_ALL", "USER"] {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("TMPDIR", resolve_tmpdir(Some(state_dir)));
    cmd.args(&command[1..])
        .stdin(Stdio::piped())
        .stdout(if capture_stdout {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().map_err(|e| format!("spawn_failed: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(payload_json);
    }
    let deadline = Instant::now() + Duration::from_secs(timeout_sec.max(1));
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if status.success() {
                    let mut out_buf = String::new();
                    if capture_stdout && let Some(stdout) = child.stdout.take() {
                        let _ = stdout
                            .take(MAX_HOOK_STDOUT_BYTES)
                            .read_to_string(&mut out_buf);
                    }
                    return Ok(out_buf);
                }
                let mut err_buf = String::new();
                if let Some(stderr) = child.stderr.take() {
                    let _ = stderr
                        .take(MAX_HOOK_STDERR_BYTES)
                        .read_to_string(&mut err_buf);
                }
                return Err(format!(
                    "exit_{}: {}",
                    status.code().unwrap_or(-1),
                    err_buf.trim()
                ));
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("timeout".to_owned());
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("wait_failed: {e}"));
            }
        }
    }
}

/// Run a configured local hook command with `env_clear()`, JSON stdin, and a
/// strict timeout. Returns bounded stderr snippet on failure.
pub fn run_hook_command(
    hook: &ReactionHookSpec,
    payload_json: &[u8],
    state_dir: &Path,
) -> std::result::Result<(), String> {
    run_sandboxed_hook_command(
        &hook.command,
        hook.timeout_sec,
        payload_json,
        state_dir,
        false,
    )
    .map(|_| ())
}

/// Deduplicates concurrent or rapid duplicate reaction hook executions.
pub struct ReactionHookRunner {
    recent: Mutex<BTreeMap<(u64, u64, String), Instant>>,
}

impl Default for ReactionHookRunner {
    fn default() -> Self {
        Self::new()
    }
}

impl ReactionHookRunner {
    pub fn new() -> Self {
        Self {
            recent: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn try_claim(&self, channel_id: u64, msg_id: u64, emoji: &str, now: Instant) -> bool {
        let Ok(mut map) = self.recent.lock() else {
            return false;
        };
        map.retain(|_, ts| now.saturating_duration_since(*ts) < HOOK_DEDUPE_WINDOW);
        let key = (channel_id, msg_id, emoji.to_owned());
        if map.contains_key(&key) {
            return false;
        }
        map.insert(key, now);
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_hook_execution(
        self: &Arc<Self>,
        api: Arc<DiscordPreview>,
        guild: Id,
        channel: Id,
        message_id: Id,
        is_thread: bool,
        bot_actor: String,
        clone_id: Option<String>,
        clone_name: Option<String>,
        trust_domain: String,
        hook: ReactionHookSpec,
        state_dir: std::path::PathBuf,
    ) {
        if !self.try_claim(channel.get(), message_id.get(), &hook.emoji, Instant::now()) {
            return;
        }
        let _ = thread::Builder::new()
            .name("reaction-hook".to_owned())
            .spawn(move || {
                let msg_obj = api.fetch_message_optional(channel, message_id);
                let payload = build_reaction_hook_payload(
                    &hook.emoji,
                    guild,
                    channel,
                    message_id,
                    is_thread,
                    &bot_actor,
                    clone_id.as_deref(),
                    clone_name.as_deref(),
                    &trust_domain,
                    msg_obj.as_ref(),
                );
                let bytes = serde_json::to_vec(&payload).unwrap_or_default();
                match run_hook_command(&hook, &bytes, &state_dir) {
                    Ok(()) => {
                        if let Some(ref ack) = hook.ack_emoji {
                            let _ = api.add_reaction(channel, message_id, ack);
                        }
                        let _ = super::emit(json!({
                            "reaction_hook_ok": hook.emoji,
                            "channel": channel,
                            "message": message_id,
                            "bot": bot_actor,
                        }));
                    }
                    Err(err) => {
                        let _ = writeln!(
                            std::io::stderr().lock(),
                            "{}",
                            json!({
                                "reaction_hook_failed": hook.emoji,
                                "channel": channel,
                                "message": message_id,
                                "bot": bot_actor,
                                "error": err,
                            })
                        );
                    }
                }
            });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    #[test]
    fn owner_filter_dedupe_and_stdin_json_hook_execution() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-rhook-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let out_file = dir.join("captured.json");
        let script = dir.join("hook.sh");
        fs::write(
            &script,
            format!("#!/bin/sh\ncat > '{}'\n", out_file.display()),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        let hooks = vec![ReactionHookSpec {
            emoji: "📌".to_owned(),
            command: vec![script.to_string_lossy().into_owned()],
            ack_emoji: Some("✅".to_owned()),
            timeout_sec: 5,
        }];
        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();

        let frame_owner = json!({
            "t": "MESSAGE_REACTION_ADD",
            "d": {"guild_id": "3", "channel_id": "200", "message_id": "500", "user_id": "1", "emoji": {"name": "📌"}}
        });
        let frame_other = json!({
            "t": "MESSAGE_REACTION_ADD",
            "d": {"guild_id": "3", "channel_id": "200", "message_id": "500", "user_id": "99", "emoji": {"name": "📌"}}
        });
        let frame_other_emoji = json!({
            "t": "MESSAGE_REACTION_ADD",
            "d": {"guild_id": "3", "channel_id": "200", "message_id": "500", "user_id": "1", "emoji": {"name": "❤️"}}
        });
        assert!(parse_owner_reaction_hook(&frame_owner, guild, owner, &hooks).is_some());
        assert!(parse_owner_reaction_hook(&frame_other, guild, owner, &hooks).is_none());
        assert!(parse_owner_reaction_hook(&frame_other_emoji, guild, owner, &hooks).is_none());

        let runner = ReactionHookRunner::new();
        let t0 = Instant::now();
        assert!(runner.try_claim(200, 500, "📌", t0));
        assert!(!runner.try_claim(200, 500, "📌", t0 + Duration::from_secs(2)));
        assert!(runner.try_claim(200, 500, "📌", t0 + Duration::from_secs(11)));

        let msg_obj = json!({"content": "Save this link", "author": {"id": "40", "bot": true}, "timestamp": "2026-12-26T00:00:00Z"});
        let payload = build_reaction_hook_payload(
            "📌",
            guild,
            Id::new(200).unwrap(),
            Id::new(500).unwrap(),
            false,
            "lead-main",
            None,
            None,
            "personal",
            Some(&msg_obj),
        );
        run_hook_command(&hooks[0], &serde_json::to_vec(&payload).unwrap(), &dir).unwrap();
        let captured: Value = serde_json::from_slice(&fs::read(&out_file).unwrap()).unwrap();
        assert_eq!(captured["event"], "message_reaction_add");
        assert_eq!(captured["emoji"], "📌");
        assert_eq!(captured["content"], "Save this link");
        assert_eq!(captured["bot_actor"], "lead-main");
        assert_eq!(captured["trust_domain"], "personal");
        assert_eq!(
            captured["jump_url"],
            "https://discord.com/channels/3/200/500"
        );

        // Timeout kills hung command cleanly.
        let slow = ReactionHookSpec {
            emoji: "⏳".to_owned(),
            command: vec!["/bin/sleep".to_owned(), "5".to_owned()],
            ack_emoji: None,
            timeout_sec: 1,
        };
        let err = run_hook_command(&slow, b"{}", &dir).unwrap_err();
        assert_eq!(err, "timeout");

        let _ = fs::remove_dir_all(&dir);
    }
}
