//! Unified multi-engine runtime adapters for headless lanes (AGY, Codex, Grok Build)
//! plus bounded cross-engine handoff memory stored under `<state_dir>/handoff/`.
use crate::{
    lane_runtime::{Result, build_sandboxed_command, ensure_private_dir, resolve_tmpdir},
    live_trace::{LiveEvent, PlanStep, now_epoch_secs, redact_and_clip},
    liveness::LivenessPolicy,
    neon::{is_allowed_grok_model, stream::Observation},
    presentation::RenderEngine,
    process_watch as watch,
};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    io::{self, BufRead, BufReader, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::mpsc,
};

pub const DEFAULT_CODEX_MODEL: &str = "gpt-6.3-astra";
pub const DEFAULT_CODEX_EFFORT: &str = "medium";
pub const DEFAULT_GROK_MODEL: &str = "grok-4.7";
pub const DEFAULT_GROK_EFFORT: &str = "high";

const MAX_HANDOFF_TURNS: usize = 6;
const MAX_HANDOFF_USER_CHARS: usize = 320;
const MAX_HANDOFF_REPLY_CHARS: usize = 480;
const MAX_HANDOFF_BLOCK_CHARS: usize = 2400;
const MAX_STREAM_LINE_BYTES: usize = 256 * 1024;
const MAX_OUTPUT_FILE_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActiveEngine {
    #[default]
    Agy,
    Codex,
    Grok,
}

impl ActiveEngine {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agy => "agy",
            Self::Codex => "codex",
            Self::Grok => "grok",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "agy" | "antigravity" => Some(Self::Agy),
            "codex" => Some(Self::Codex),
            "grok" => Some(Self::Grok),
            _ => None,
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Self::Agy => "AGY",
            Self::Codex => "Codex",
            Self::Grok => "Grok",
        }
    }

    pub fn icon(self) -> &'static str {
        match self {
            Self::Agy => "💎",
            Self::Codex => "⚡",
            Self::Grok => "🚀",
        }
    }

    pub fn render_engine(self) -> RenderEngine {
        match self {
            Self::Agy => RenderEngine::Agy,
            Self::Codex => RenderEngine::Codex,
            Self::Grok => RenderEngine::Grok,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineTurnOutput {
    pub text: String,
    pub session_id: Option<String>,
}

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

struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn generate_uuid_v4() -> String {
    let mut bytes = [0u8; 16];
    if SystemRandom::new().fill(&mut bytes).is_err() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(1);
        bytes[..8].copy_from_slice(&nanos.to_le_bytes()[..8]);
        bytes[8..12].copy_from_slice(&std::process::id().to_le_bytes());
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

fn read_bounded_line<R: BufRead>(reader: &mut R, out: &mut String) -> io::Result<usize> {
    out.clear();
    let mut buf = Vec::new();
    let mut total = 0usize;
    let mut overflow = false;
    loop {
        let avail = reader.fill_buf()?;
        if avail.is_empty() {
            break;
        }
        if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
            let chunk = &avail[..=pos];
            if !overflow && buf.len() + chunk.len() <= MAX_STREAM_LINE_BYTES {
                buf.extend_from_slice(chunk);
            } else {
                overflow = true;
            }
            let n = chunk.len();
            reader.consume(n);
            total += n;
            break;
        }
        let n = avail.len();
        if !overflow && buf.len() + n <= MAX_STREAM_LINE_BYTES {
            buf.extend_from_slice(avail);
        } else {
            overflow = true;
        }
        reader.consume(n);
        total += n;
    }
    if !overflow && !buf.is_empty() {
        out.push_str(&String::from_utf8_lossy(&buf));
    }
    Ok(total)
}

fn read_nonempty_output_file(path: &Path) -> Option<String> {
    let meta = fs::metadata(path).ok()?;
    if meta.len() == 0 || meta.len() > MAX_OUTPUT_FILE_BYTES {
        return None;
    }
    let content = fs::read_to_string(path).ok()?;
    let trimmed = content.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn extract_text_from_item(item: &Value) -> Option<String> {
    if let Some(s) = item["text"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(s.to_owned());
    }
    let parts = item["content"].as_array()?;
    let joined: String = parts
        .iter()
        .filter(|p| p["type"].as_str() == Some("text") || p["type"].as_str() == Some("output_text"))
        .filter_map(|p| p["text"].as_str())
        .collect();
    let trimmed = joined.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

// ============================================================================
// Codex Adapter (`codex exec --json` / `codex exec -s ... resume <id>`)
// ============================================================================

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
        }
        args.push("--skip-git-repo-check".to_owned());
        args.push("--json".to_owned());
        args.push("-o".to_owned());
        args.push(output_file.to_string_lossy().into_owned());
        args.push("-".to_owned());
    }
    Ok(args)
}

#[derive(Debug, Default)]
pub struct ParsedStreamOutcome {
    pub session_id: Option<String>,
    pub last_message: Option<String>,
    pub failed: bool,
    pub turn_completed: bool,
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
                        out.last_message = Some(text);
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
        if parsed.session_id.is_some() {
            parsed_sid = parsed.session_id;
        }
        let text = read_nonempty_output_file(&out_path)
            .or(parsed.last_message)
            .ok_or("empty")?;
        Ok(text)
    })?;
    Ok(EngineTurnOutput {
        text: result,
        session_id: parsed_sid,
    })
}

// ============================================================================
// Grok Build Adapter (`grok --prompt-file ... --output-format stream-json`)
// ============================================================================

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
                if saw_tool && !post_tool_texts.is_empty() {
                    out.last_message = Some(post_tool_texts.join("\n\n"));
                } else if !saw_tool && all_assistant_texts.len() >= 2 {
                    out.last_message = Some(all_assistant_texts.join("\n\n"));
                } else if let Some(txt) = result_text {
                    out.last_message = Some(txt);
                } else if !all_assistant_texts.is_empty() {
                    out.last_message = Some(all_assistant_texts.join("\n\n"));
                }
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
        if parsed.session_id.is_some() {
            resolved_sid = parsed.session_id;
        }
        parsed.last_message.ok_or("empty")
    })?;
    Ok(EngineTurnOutput {
        text: result,
        session_id: resolved_sid,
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
        assert_eq!(&ra[ra.len() - 2..], &["sess-123", "-"]);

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
    }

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
        assert_eq!(out.last_message.as_deref(), Some("Done on Grok!"));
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
    }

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
