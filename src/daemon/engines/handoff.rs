//! Bounded cross-engine handoff memory stored under `<state_dir>/handoff/`.
use super::ActiveEngine;
use crate::{
    lane_runtime::{Result, ensure_private_dir},
    live_trace::{now_epoch_secs, redact_and_clip},
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

const MAX_HANDOFF_TURNS: usize = 6;
const MAX_HANDOFF_USER_CHARS: usize = 320;
const MAX_HANDOFF_REPLY_CHARS: usize = 480;
const MAX_HANDOFF_BLOCK_CHARS: usize = 2400;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffTurn {
    pub epoch: i64,
    pub engine: ActiveEngine,
    pub user_excerpt: String,
    pub reply_excerpt: String,
}

pub struct HandoffMemoryStore;

impl HandoffMemoryStore {
    fn path(state_dir: &Path, bot_actor: &str) -> PathBuf {
        let safe_actor: String = bot_actor
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            .collect();
        let name = if safe_actor.is_empty() {
            "bot".to_owned()
        } else {
            safe_actor
        };
        state_dir
            .join("handoff")
            .join(format!("{name}-recent.json"))
    }

    pub fn load(state_dir: &Path, bot_actor: &str) -> Vec<HandoffTurn> {
        let path = Self::path(state_dir, bot_actor);
        let Ok(bytes) = fs::read(&path) else {
            return Vec::new();
        };
        serde_json::from_slice(&bytes).unwrap_or_default()
    }

    pub fn record_turn(
        state_dir: &Path,
        bot_actor: &str,
        engine: ActiveEngine,
        user_prompt: &str,
        reply_text: &str,
    ) -> Result<()> {
        let path = Self::path(state_dir, bot_actor);
        let parent = path.parent().ok_or("handoff_path")?;
        ensure_private_dir(parent)?;
        let mut turns = Self::load(state_dir, bot_actor);
        turns.push(HandoffTurn {
            epoch: now_epoch_secs(),
            engine,
            user_excerpt: redact_and_clip(user_prompt, None, MAX_HANDOFF_USER_CHARS),
            reply_excerpt: redact_and_clip(reply_text, None, MAX_HANDOFF_REPLY_CHARS),
        });
        if turns.len() > MAX_HANDOFF_TURNS {
            let drain = turns.len() - MAX_HANDOFF_TURNS;
            turns.drain(..drain);
        }
        let bytes = serde_json::to_vec_pretty(&turns).map_err(|_| "handoff_encode")?;
        let tmp = parent.join(format!(".{}-{}.tmp", bot_actor, std::process::id()));
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|_| "handoff_write")?;
            file.write_all(&bytes).map_err(|_| "handoff_write")?;
            file.write_all(b"\n").map_err(|_| "handoff_write")?;
            file.sync_all().map_err(|_| "handoff_write")?;
        }
        fs::rename(&tmp, &path).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            "handoff_rename"
        })
    }
}

pub fn record_handoff_turn(
    state_dir: &Path,
    bot_actor: &str,
    engine: ActiveEngine,
    user_prompt: &str,
    reply_text: &str,
) {
    let _ = HandoffMemoryStore::record_turn(state_dir, bot_actor, engine, user_prompt, reply_text);
}

fn format_handoff_entries(turns: &[HandoffTurn]) -> String {
    let mut lines = Vec::new();
    let mut total = 0usize;
    for t in turns.iter().rev() {
        let entry = format!(
            "- [{}] Owner: {} | 回复: {}",
            t.engine.display_name(),
            t.user_excerpt,
            t.reply_excerpt
        );
        let len = entry.chars().count() + 1;
        if !lines.is_empty() && total + len > MAX_HANDOFF_BLOCK_CHARS {
            break;
        }
        total += len;
        lines.push(entry);
    }
    lines.reverse();
    lines.join("\n")
}

/// Build an engine-aware prompt carrying role rules and recent cross-engine summary
/// when entering a fresh session on a new engine or returning after other-engine turns.
pub fn build_handoff_prompt(
    state_dir: &Path,
    bot_actor: &str,
    target_engine: ActiveEngine,
    is_fresh_session: bool,
    last_active_engine: Option<ActiveEngine>,
    system_prompt_file: Option<&Path>,
    base_prompt: &str,
) -> Result<String> {
    if target_engine == ActiveEngine::Agy
        && !is_fresh_session
        && last_active_engine.is_none_or(|e| e == ActiveEngine::Agy)
    {
        return Ok(base_prompt.to_owned());
    }

    if is_fresh_session {
        let mut sections = Vec::new();
        if let Some(prefix) = crate::lane_runtime::load_system_prompt_prefix(system_prompt_file)?
            && !prefix.trim().is_empty()
        {
            sections.push(prefix);
        }
        let recent = HandoffMemoryStore::load(state_dir, bot_actor);
        if !recent.is_empty() {
            let summary = format_handoff_entries(&recent);
            let is_cross = last_active_engine.is_some_and(|prev| prev != target_engine);
            if is_cross {
                sections.push(format!(
                    "[CROSS_ENGINE_HANDOFF | target={}]\n\
                     （提示：你刚刚通过 /model 切换至 {} 引擎并开启新会话，原引擎会话已保留未删。以下是最近几轮对话摘要供无缝衔接：）\n\
                     {summary}",
                    target_engine.as_str(),
                    target_engine.display_name()
                ));
            } else {
                sections.push(format!(
                    "[SESSION_HANDOFF | engine={}]\n\
                     （提示：你刚刚开启了一个全新纯净会话，原会话已只读保留未删。以下是最近几轮纯文字对话摘要供无缝衔接：）\n\
                     {summary}",
                    target_engine.as_str()
                ));
            }
        }
        if sections.is_empty() {
            return Ok(base_prompt.to_owned());
        }
        sections.push(base_prompt.to_owned());
        return Ok(sections.join("\n\n"));
    }

    if last_active_engine.is_some_and(|prev| prev != target_engine) {
        let recent = HandoffMemoryStore::load(state_dir, bot_actor);
        let delta: Vec<HandoffTurn> = recent
            .into_iter()
            .rev()
            .take_while(|t| t.engine != target_engine)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        if !delta.is_empty() {
            let summary = format_handoff_entries(&delta);
            return Ok(format!(
                "[CROSS_ENGINE_HANDOFF | delta | target={}]\n\
                 （提示：你刚刚切回 {} 引擎的原会话。以下是切走期间在其它引擎上发生的最新对话摘要：）\n\
                 {summary}\n\n{base_prompt}",
                target_engine.as_str(),
                target_engine.display_name()
            ));
        }
    }

    Ok(base_prompt.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handoff_memory_caps_turns_injects_rules_and_builds_return_delta() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-handoff-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let rules = dir.join("SYSTEM_RULES.md");
        fs::write(&rules, "RULE: Stay concise.").unwrap();

        for i in 0..8 {
            let eng = if i < 6 {
                ActiveEngine::Agy
            } else {
                ActiveEngine::Codex
            };
            HandoffMemoryStore::record_turn(
                &dir,
                "batonbird",
                eng,
                &format!("user-{i}"),
                &format!("reply-{i}"),
            )
            .unwrap();
        }
        let loaded = HandoffMemoryStore::load(&dir, "batonbird");
        assert_eq!(loaded.len(), MAX_HANDOFF_TURNS);
        assert_eq!(loaded[0].user_excerpt, "user-2");

        // Same-engine resume returns base prompt untouched.
        let same = build_handoff_prompt(
            &dir,
            "batonbird",
            ActiveEngine::Agy,
            false,
            Some(ActiveEngine::Agy),
            Some(&rules),
            "ping",
        )
        .unwrap();
        assert_eq!(same, "ping");

        // Fresh session on Grok includes SYSTEM_RULES.md + recent turns.
        let fresh = build_handoff_prompt(
            &dir,
            "batonbird",
            ActiveEngine::Grok,
            true,
            Some(ActiveEngine::Codex),
            Some(&rules),
            "next step",
        )
        .unwrap();
        assert!(fresh.contains("RULE: Stay concise."));
        assert!(fresh.contains("CROSS_ENGINE_HANDOFF"));
        assert!(fresh.contains("user-7"));
        assert!(fresh.ends_with("next step"));

        // Same-engine fresh rotation uses SESSION_HANDOFF instead of CROSS_ENGINE_HANDOFF.
        let rotated = build_handoff_prompt(
            &dir,
            "batonbird",
            ActiveEngine::Agy,
            true,
            Some(ActiveEngine::Agy),
            Some(&rules),
            "after rotate",
        )
        .unwrap();
        assert!(rotated.contains("RULE: Stay concise."));
        assert!(rotated.contains("SESSION_HANDOFF | engine=agy"));
        assert!(!rotated.contains("CROSS_ENGINE_HANDOFF"));
        assert!(rotated.ends_with("after rotate"));

        // Returning to AGY includes only Codex delta turns (user-6, user-7).
        let delta = build_handoff_prompt(
            &dir,
            "batonbird",
            ActiveEngine::Agy,
            false,
            Some(ActiveEngine::Codex),
            Some(&rules),
            "back to agy",
        )
        .unwrap();
        assert!(delta.contains("delta"));
        assert!(delta.contains("user-6"));
        assert!(delta.contains("user-7"));
        assert!(!delta.contains("user-5"));
        let _ = fs::remove_dir_all(&dir);
    }
}
