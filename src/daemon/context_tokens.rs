//! Zero-token read-only context Token watermark reader (`<= 64 KiB` tail scan).
//!
//! Reads the latest observed context occupancy directly from local engine
//! transcripts (AGY headless, AGY desktop, Codex rollout logs) so `/status` and
//! `/compact` work immediately on cold start without calling any model API.
use super::{
    clone::CloneRecord,
    engines::ActiveEngine,
    overrides::{LaneRuntimeOverride, clean_session_id, default_engine_for_route},
};
use crate::daemon_config::{CompiledRoute, DaemonRuntimeSpec};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::SystemTime,
};

pub const CONTEXT_TAIL_MAX_BYTES: u64 = 64 * 1024;
const DEFAULT_AGY_WINDOW: u64 = 512_000;
const CLAUDE_WINDOW: u64 = 200_000;
const ONE_MILLION_WINDOW: u64 = 1_000_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextTokenUsage {
    pub used_tokens: u64,
    pub window_tokens: u64,
    pub model: Option<String>,
    pub post_checkpoint: bool,
    pub checkpoint_output_tokens: Option<u64>,
}

impl ContextTokenUsage {
    pub fn pct(&self) -> u8 {
        if self.window_tokens == 0 {
            return 0;
        }
        let pct = (u128::from(self.used_tokens) * 100 + u128::from(self.window_tokens) / 2)
            / u128::from(self.window_tokens);
        pct.min(100) as u8
    }

    pub fn format_compact(&self) -> String {
        format!(
            "{} / {} ({}%)",
            format_token_count(self.used_tokens),
            format_token_count(self.window_tokens),
            self.pct()
        )
    }
}

pub fn format_token_count(n: u64) -> String {
    if n >= 1_000_000 {
        let tenths = (n + 50_000) / 100_000;
        if tenths.is_multiple_of(10) {
            format!("{}M", tenths / 10)
        } else {
            format!("{}.{}M", tenths / 10, tenths % 10)
        }
    } else if n >= 1_000 {
        format!("{}K", (n + 500) / 1_000)
    } else {
        n.to_string()
    }
}

pub fn agy_reference_context_window(model: Option<&str>, used_tokens: u64) -> u64 {
    let lower = model.map(str::to_ascii_lowercase).unwrap_or_default();
    if lower.starts_with("claude") {
        if used_tokens > CLAUDE_WINDOW {
            ONE_MILLION_WINDOW
        } else {
            CLAUDE_WINDOW
        }
    } else if used_tokens > DEFAULT_AGY_WINDOW {
        ONE_MILLION_WINDOW
    } else {
        DEFAULT_AGY_WINDOW
    }
}

fn read_tail_utf8(path: &Path) -> Option<String> {
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    if len == 0 {
        return None;
    }
    let start = len.saturating_sub(CONTEXT_TAIL_MAX_BYTES);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::new();
    file.take(CONTEXT_TAIL_MAX_BYTES)
        .read_to_end(&mut buf)
        .ok()?;
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    // If we seeked mid-line, drop the partial first line so JSON parsing stays clean.
    if start > 0
        && let Some(idx) = text.find('\n')
    {
        text = text[idx + 1..].to_owned();
    }
    Some(text)
}

pub fn read_agy_transcript_tokens(path: &Path) -> Option<ContextTokenUsage> {
    let text = read_tail_utf8(path)?;
    let mut saw_newer_checkpoint = false;
    let mut checkpoint_output_tokens: Option<u64> = None;

    for line in text.lines().rev() {
        let trimmed = line.trim();
        if trimmed.is_empty()
            || (!trimmed.contains("PLANNER_RESPONSE") && !trimmed.contains("CHECKPOINT"))
        {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        match val["type"].as_str() {
            Some("CHECKPOINT") => {
                if !saw_newer_checkpoint {
                    saw_newer_checkpoint = true;
                    checkpoint_output_tokens = val["output_tokens"].as_u64();
                }
            }
            Some("PLANNER_RESPONSE") => {
                let input = val["input_tokens"].as_u64();
                let cache_read = val["cache_read_tokens"].as_u64().unwrap_or(0);
                let Some(in_tok) = input else {
                    continue;
                };
                let used = in_tok.saturating_add(cache_read);
                let model = val["model"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let window = agy_reference_context_window(model.as_deref(), used);
                return Some(ContextTokenUsage {
                    used_tokens: used,
                    window_tokens: window,
                    model,
                    post_checkpoint: saw_newer_checkpoint,
                    checkpoint_output_tokens,
                });
            }
            _ => {}
        }
    }
    None
}

fn is_safe_thread_id(tid: &str) -> bool {
    !tid.is_empty()
        && tid.len() <= 128
        && tid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn collect_matching_rollouts(
    dir: &Path,
    thread_id: &str,
    depth: usize,
    out: &mut Vec<(SystemTime, PathBuf)>,
) {
    if depth == 0 {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_matching_rollouts(&path, thread_id, depth - 1, out);
        } else if path.file_name().and_then(|n| n.to_str()).is_some_and(|n| {
            n.starts_with("rollout-") && n.ends_with(".jsonl") && n.contains(thread_id)
        }) {
            let mtime = entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            out.push((mtime, path));
        }
    }
}

pub fn parse_codex_token_count_line(line: &str) -> Option<ContextTokenUsage> {
    let trimmed = line.trim();
    if trimmed.is_empty() || !trimmed.contains("token_count") {
        return None;
    }
    let val: Value = serde_json::from_str(trimmed).ok()?;
    if val["type"].as_str() != Some("event_msg")
        || val.pointer("/payload/type").and_then(Value::as_str) != Some("token_count")
    {
        return None;
    }
    let info = val.pointer("/payload/info")?;
    if !info.is_object() {
        return None;
    }
    // `last_token_usage.total_tokens` tracks latest context occupancy;
    // `total_token_usage.total_tokens` is cumulative across turns and is only a fallback.
    let used = info
        .pointer("/last_token_usage/total_tokens")
        .and_then(Value::as_u64)
        .or_else(|| {
            info.pointer("/total_token_usage/total_tokens")
                .and_then(Value::as_u64)
        })?;
    let window = info["model_context_window"].as_u64().filter(|&w| w > 0)?;
    Some(ContextTokenUsage {
        used_tokens: used,
        window_tokens: window,
        model: None,
        post_checkpoint: false,
        checkpoint_output_tokens: None,
    })
}

pub(crate) fn find_codex_rollout_path(sessions_dir: &Path, thread_id: &str) -> Option<PathBuf> {
    let tid = thread_id.trim();
    if !is_safe_thread_id(tid) || !sessions_dir.is_dir() {
        return None;
    }
    let mut files = Vec::new();
    collect_matching_rollouts(sessions_dir, tid, 4, &mut files);
    files.sort_by_key(|a| std::cmp::Reverse(a.0));
    files.into_iter().next().map(|(_, path)| path)
}

pub fn read_codex_session_tokens(
    sessions_dir: &Path,
    thread_id: &str,
) -> Option<ContextTokenUsage> {
    let tid = thread_id.trim();
    if !is_safe_thread_id(tid) || !sessions_dir.is_dir() {
        return None;
    }
    let mut files = Vec::new();
    collect_matching_rollouts(sessions_dir, tid, 4, &mut files);
    files.sort_by_key(|a| std::cmp::Reverse(a.0));
    for (_, path) in files.into_iter().take(3) {
        let Some(text) = read_tail_utf8(&path) else {
            continue;
        };
        for line in text.lines().rev() {
            if let Some(usage) = parse_codex_token_count_line(line) {
                return Some(usage);
            }
        }
    }
    None
}

pub(crate) fn agy_headless_transcript_path(home: &Path, sid: &str) -> Option<PathBuf> {
    let clean = sid.trim();
    if !is_safe_thread_id(clean) {
        return None;
    }
    Some(
        home.join(".gemini/antigravity-cli/brain")
            .join(clean)
            .join(".system_generated/logs/transcript.jsonl"),
    )
}

pub(crate) fn agy_desktop_transcript_path(home: &Path, sid: &str) -> Option<PathBuf> {
    let clean = sid.trim();
    if !is_safe_thread_id(clean) {
        return None;
    }
    Some(
        home.join(".gemini/antigravity/brain")
            .join(clean)
            .join(".system_generated/logs/transcript.jsonl"),
    )
}

pub fn resolve_target_context_tokens(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
    clone_rec: Option<&CloneRecord>,
) -> Option<ContextTokenUsage> {
    let home = crate::platform::paths::user_home_dir();
    if let DaemonRuntimeSpec::DesktopPull { .. } = &route.spec.runtime {
        if let Some(p) = super::overrides::effective_route_desktop_transcript_path(route, ov) {
            return read_agy_transcript_tokens(&p);
        }
        let h = home.as_deref()?;
        let conv = super::overrides::effective_route_desktop_conversation(route, ov)?;
        let fallback = agy_desktop_transcript_path(h, &conv)?;
        return read_agy_transcript_tokens(&fallback);
    }

    let active_engine = ov
        .and_then(|o| o.engine)
        .or_else(|| clone_rec.map(|c| c.engine))
        .unwrap_or_else(|| default_engine_for_route(route));

    match active_engine {
        ActiveEngine::Agy => {
            if ov.is_some_and(|o| o.fresh_engines.contains("agy")) {
                return None;
            }
            let sid = ov
                .and_then(|o| o.engine_sessions.get("agy").map(String::as_str))
                .and_then(clean_session_id)
                .or_else(|| {
                    clone_rec
                        .and_then(|c| c.engine_sessions.get("agy").map(String::as_str))
                        .and_then(clean_session_id)
                })
                .or_else(|| match &route.spec.runtime {
                    DaemonRuntimeSpec::Agy { conversation, .. } => clean_session_id(conversation),
                    _ => None,
                })?;
            let h = home.as_deref()?;
            let path = agy_headless_transcript_path(h, sid)?;
            read_agy_transcript_tokens(&path)
        }
        ActiveEngine::Codex => {
            if ov.is_some_and(|o| o.fresh_engines.contains("codex")) {
                return None;
            }
            let tid = ov
                .and_then(|o| o.engine_sessions.get("codex").map(String::as_str))
                .and_then(clean_session_id)
                .or_else(|| {
                    clone_rec
                        .and_then(|c| c.engine_sessions.get("codex").map(String::as_str))
                        .and_then(clean_session_id)
                })
                .or_else(|| match &route.spec.runtime {
                    DaemonRuntimeSpec::Codex { session_id, .. } => {
                        session_id.as_deref().and_then(clean_session_id)
                    }
                    _ => None,
                })?;
            if let DaemonRuntimeSpec::Codex { codex_home, .. } = &route.spec.runtime {
                let sessions_dir = codex_home.join("sessions");
                if let Some(usage) = read_codex_session_tokens(&sessions_dir, tid) {
                    return Some(usage);
                }
            }
            let h = home.as_deref()?;
            read_codex_session_tokens(&h.join(".codex/sessions"), tid)
        }
        ActiveEngine::Grok => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::{DaemonConfig, ValidatedDaemon};
    use serde_json::json;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("batonbird-ctx-tokens-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn format_token_count_and_compact_watermark() {
        assert_eq!(format_token_count(420), "420");
        assert_eq!(format_token_count(259_100), "259K");
        assert_eq!(format_token_count(512_000), "512K");
        assert_eq!(format_token_count(1_000_000), "1M");
        assert_eq!(format_token_count(1_250_000), "1.3M");
        let usage = ContextTokenUsage {
            used_tokens: 259_000,
            window_tokens: 512_000,
            model: Some("gemini-4-neon-high".to_owned()),
            post_checkpoint: false,
            checkpoint_output_tokens: None,
        };
        assert_eq!(usage.pct(), 51);
        assert_eq!(usage.format_compact(), "259K / 512K (51%)");
    }

    #[test]
    fn agy_window_table_handles_claude_gemini_and_large_context() {
        assert_eq!(
            agy_reference_context_window(Some("claude-opus-5-5"), 50_000),
            200_000
        );
        assert_eq!(
            agy_reference_context_window(Some("claude-opus-5-5"), 250_000),
            1_000_000
        );
        assert_eq!(
            agy_reference_context_window(Some("gemini-4-neon-high"), 259_000),
            512_000
        );
        assert_eq!(
            agy_reference_context_window(Some("gemini-pro-orchestrator-neon"), 600_000),
            1_000_000
        );
        assert_eq!(agy_reference_context_window(None, 100_000), 512_000);
    }

    #[test]
    fn read_agy_transcript_detects_planner_tokens_checkpoint_and_tail_boundary() {
        let dir = temp_dir("agy");
        let path = dir.join("transcript.jsonl");
        let pad = "x".repeat(70 * 1024);
        let content = format!(
            "{{\"type\":\"USER_INPUT\",\"text\":\"{pad}\"}}\n\
             {{\"type\":\"PLANNER_RESPONSE\",\"model\":\"gemini-4-neon-high\",\"input_tokens\":22509,\"cache_read_tokens\":236491,\"output_tokens\":100}}\n\
             {{\"type\":\"CHECKPOINT\",\"input_tokens\":3140,\"cache_read_tokens\":23142,\"output_tokens\":394}}\n"
        );
        fs::write(&path, content).unwrap();
        let usage = read_agy_transcript_tokens(&path).unwrap();
        assert_eq!(usage.used_tokens, 259_000);
        assert_eq!(usage.window_tokens, 512_000);
        assert_eq!(usage.model.as_deref(), Some("gemini-4-neon-high"));
        assert!(usage.post_checkpoint);
        assert_eq!(usage.checkpoint_output_tokens, Some(394));
        assert_eq!(usage.format_compact(), "259K / 512K (51%)");

        // A newer PLANNER_RESPONSE clears `post_checkpoint`.
        let content2 = "{\"type\":\"PLANNER_RESPONSE\",\"model\":\"claude-sonnet-4\",\"input_tokens\":10000,\"cache_read_tokens\":40000,\"output_tokens\":50}\n";
        fs::write(&path, content2).unwrap();
        let usage2 = read_agy_transcript_tokens(&path).unwrap();
        assert_eq!(usage2.used_tokens, 50_000);
        assert_eq!(usage2.window_tokens, 200_000);
        assert!(!usage2.post_checkpoint);
        assert_eq!(usage2.checkpoint_output_tokens, None);
        assert_eq!(usage2.format_compact(), "50K / 200K (25%)");

        assert!(read_agy_transcript_tokens(&dir.join("missing.jsonl")).is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_codex_rollout_uses_last_token_usage_and_rejects_traversal() {
        let dir = temp_dir("codex");
        let sub = dir.join("2026/12/26");
        fs::create_dir_all(&sub).unwrap();
        let tid = "01a2b10b-a657-7992-a107-995ffe8e8aa3";
        let file = sub.join(format!("rollout-2026-12-26T12-00-00-{tid}.jsonl"));
        let line = json!({
            "type": "event_msg",
            "payload": {
                "type": "token_count",
                "info": {
                    "total_token_usage": {"input_tokens": 94524, "cached_input_tokens": 77111, "output_tokens": 1203, "total_tokens": 95727},
                    "last_token_usage": {"input_tokens": 28540, "cached_input_tokens": 27511, "output_tokens": 312, "total_tokens": 28852},
                    "model_context_window": 258400
                }
            }
        });
        fs::write(&file, format!("{line}\n")).unwrap();
        let usage = read_codex_session_tokens(&dir, tid).unwrap();
        assert_eq!(usage.used_tokens, 28_852);
        assert_eq!(usage.window_tokens, 258_400);
        assert_eq!(usage.format_compact(), "29K / 258K (11%)");

        // Fallback to total_token_usage when last_token_usage is absent.
        let fallback_line = json!({
            "type": "event_msg",
            "payload": {
                "type": "token_count",
                "info": {
                    "total_token_usage": {"total_tokens": 129200},
                    "model_context_window": 258400
                }
            }
        });
        assert_eq!(
            parse_codex_token_count_line(&fallback_line.to_string())
                .unwrap()
                .format_compact(),
            "129K / 258K (50%)"
        );

        // Path traversal / unsafe IDs fail closed.
        assert!(read_codex_session_tokens(&dir, "../secret").is_none());
        assert!(read_codex_session_tokens(&dir, "").is_none());
        assert!(read_codex_session_tokens(&dir, "no-such-thread").is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_target_returns_none_for_grok_and_missing_files() {
        let dir = temp_dir("resolve");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "bot1", "bot": 2, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "bot1-solo",
                "channel": 100,
                "bot_actor": "bot1",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "agy", "cwd": dir, "executable": crate::platform::paths::test_dummy_executable(), "conversation": "00000000-0000-4000-8000-000000009999", "profile": 7, "worker": 6, "models": ["gemini-4-neon-high"]}
            }]
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let grok_ov = LaneRuntimeOverride {
            engine: Some(ActiveEngine::Grok),
            ..Default::default()
        };
        assert!(resolve_target_context_tokens(&daemon.routes[0], Some(&grok_ov), None).is_none());
        let mut rotated_ov = LaneRuntimeOverride::default();
        rotated_ov.fresh_engines.insert("agy".to_owned());
        assert!(
            resolve_target_context_tokens(&daemon.routes[0], Some(&rotated_ov), None).is_none()
        );
        assert!(resolve_target_context_tokens(&daemon.routes[0], None, None).is_none());
        let _ = fs::remove_dir_all(&dir);
    }
}
