//! Generic 0-token Clone Thread lifecycle hooks (`lifecycle_hooks`).
//!
//! Executes deterministic local commands asynchronously in a dedicated worker
//! thread when clones transition cleanly into `Archived` or back to `Active`
//! via CLI, Discord button, or native Thread `Lock` / `Unlock` events. Cold
//! sleep (`Close Thread`, `archived: true, locked: false`) never fires hooks.
//! Zero personal tools are hardcoded; metadata is piped as JSON on stdin using
//! the shared `env_clear()` sandboxed runner from `reaction_hooks`.
use super::{
    clone::CloneRecord,
    reaction_hooks::{HOOK_DEDUPE_WINDOW, run_sandboxed_hook_command},
};
use crate::{
    daemon_config::{LifecycleHookEvent, LifecycleHookSpec},
    preview::DiscordPreview,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::Write,
    num::NonZeroU64 as Id,
    path::PathBuf,
    sync::{Arc, Mutex},
    thread,
    time::Instant,
};

const MAX_NOTE_CHARS: usize = 80;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleHookTrigger {
    Cli,
    Button,
    ThreadLock,
    ThreadUnlock,
}

impl LifecycleHookTrigger {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cli => "cli",
            Self::Button => "button",
            Self::ThreadLock => "thread_lock",
            Self::ThreadUnlock => "thread_unlock",
        }
    }
}

/// Optional receipt message edited in place when one or more hooks return a
/// non-empty single-line `note` (0 extra messages, 0 unread dots).
#[derive(Clone, Debug)]
pub enum LifecycleReceiptTarget {
    ArchiveV2Card {
        channel: Id,
        message_id: Id,
        clone_id: String,
        base_label: String,
        locale: crate::i18n::Locale,
    },
    PlainText {
        channel: Id,
        message_id: Id,
        base_content: String,
    },
}

pub fn build_lifecycle_hook_payload(
    event: LifecycleHookEvent,
    trigger: LifecycleHookTrigger,
    rec: &CloneRecord,
    summary: Option<&str>,
) -> Value {
    json!({
        "event": event.as_str(),
        "trigger": trigger.as_str(),
        "clone_id": rec.clone_id,
        "clone_name": rec.name,
        "owner_bot": rec.owner_bot,
        "thread_id": rec.thread_id,
        "parent_channel": rec.parent_channel,
        "trust_domain": rec.trust_domain,
        "summary": summary.unwrap_or(""),
    })
}

/// Parse an optional concise single-line `note` from a successful hook's stdout.
/// Prefers JSON `{"note": "..."}` when stdout is a JSON object (returning `None`
/// if `note` is missing, null, or blank so raw JSON never leaks into chat);
/// otherwise uses the first non-empty plain-text line. Controls/newlines are
/// normalized to spaces and clipped safely to `<= 80` Unicode scalar values.
pub fn parse_lifecycle_hook_note(stdout: &str) -> Option<String> {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return None;
    }
    let raw = if trimmed.starts_with('{')
        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed)
    {
        map.get("note").and_then(Value::as_str)?.to_owned()
    } else {
        trimmed.lines().find(|l| !l.trim().is_empty())?.to_owned()
    };
    let normalized = raw
        .chars()
        .map(|c| {
            if c.is_control() || c.is_whitespace() {
                ' '
            } else {
                c
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if normalized.is_empty() {
        return None;
    }
    let clipped: String = normalized.chars().take(MAX_NOTE_CHARS).collect();
    let final_note = clipped.trim().to_owned();
    (!final_note.is_empty()).then_some(final_note)
}

type LifecycleDedupeKey = (LifecycleHookEvent, String, Vec<String>);

/// Deduplicates rapid duplicate `(event, clone_id, command)` lifecycle hook runs.
pub struct LifecycleHookRunner {
    recent: Mutex<BTreeMap<LifecycleDedupeKey, Instant>>,
}

impl Default for LifecycleHookRunner {
    fn default() -> Self {
        Self::new()
    }
}

impl LifecycleHookRunner {
    pub fn new() -> Self {
        Self {
            recent: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn try_claim(
        &self,
        event: LifecycleHookEvent,
        clone_id: &str,
        command: &[String],
        now: Instant,
    ) -> bool {
        let Ok(mut map) = self.recent.lock() else {
            return false;
        };
        map.retain(|_, ts| now.saturating_duration_since(*ts) < HOOK_DEDUPE_WINDOW);
        let key = (event, clone_id.to_owned(), command.to_vec());
        if map.contains_key(&key) {
            return false;
        }
        map.insert(key, now);
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_hooks(
        &self,
        hooks: &[LifecycleHookSpec],
        event: LifecycleHookEvent,
        trigger: LifecycleHookTrigger,
        rec: CloneRecord,
        summary: Option<String>,
        state_dir: PathBuf,
        api: Option<Arc<DiscordPreview>>,
        receipt: Option<LifecycleReceiptTarget>,
    ) {
        let now = Instant::now();
        let claimed: Vec<LifecycleHookSpec> = hooks
            .iter()
            .filter(|h| h.event == event)
            .filter(|h| self.try_claim(event, &rec.clone_id, &h.command, now))
            .cloned()
            .collect();
        if claimed.is_empty() {
            return;
        }
        let _ = thread::Builder::new()
            .name("lifecycle-hook".to_owned())
            .spawn(move || {
                let payload =
                    build_lifecycle_hook_payload(event, trigger, &rec, summary.as_deref());
                let bytes = serde_json::to_vec(&payload).unwrap_or_default();
                let mut notes = Vec::new();
                for hook in claimed {
                    match run_sandboxed_hook_command(
                        &hook.command,
                        hook.timeout_sec,
                        &bytes,
                        &state_dir,
                        true,
                    ) {
                        Ok(stdout) => {
                            let note = parse_lifecycle_hook_note(&stdout);
                            let note_present = note.is_some();
                            if let Some(n) = note {
                                notes.push(n);
                            }
                            let _ = super::emit(json!({
                                "lifecycle_hook_ok": event.as_str(),
                                "trigger": trigger.as_str(),
                                "clone_id": rec.clone_id,
                                "note_present": note_present,
                            }));
                        }
                        Err(err) => {
                            let _ = writeln!(
                                std::io::stderr().lock(),
                                "{}",
                                json!({
                                    "lifecycle_hook_failed": event.as_str(),
                                    "trigger": trigger.as_str(),
                                    "clone_id": rec.clone_id,
                                    "error": err,
                                })
                            );
                        }
                    }
                }
                if notes.is_empty() {
                    return;
                }
                if let (Some(api), Some(receipt)) = (api, receipt) {
                    let joined = notes.join(" · ");
                    match receipt {
                        LifecycleReceiptTarget::ArchiveV2Card {
                            channel,
                            message_id,
                            clone_id,
                            base_label,
                            locale,
                        } => {
                            let updated = format!("{base_label} · {joined}");
                            let card = crate::discord_interactions::build_clone_archive_v2_card(
                                &clone_id, &updated, true, locale,
                            );
                            let _ = api.patch_v2_message_checked(channel, message_id, &card);
                        }
                        LifecycleReceiptTarget::PlainText {
                            channel,
                            message_id,
                            base_content,
                        } => {
                            let updated = format!("{base_content} · {joined}");
                            let _ = api.patch_plain_text_message(channel, message_id, &updated);
                        }
                    }
                }
            });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{daemon::clone::CloneStatus, daemon::engines::ActiveEngine};
    #[cfg(unix)]
    use crate::{i18n::Locale, preview::PreviewHttp};
    use std::{
        collections::BTreeSet,
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };
    #[cfg(unix)]
    use std::{io::Read, sync::mpsc, time::Duration};
    #[cfg(unix)]
    use ureq::{
        Body, SendBody,
        http::Response,
        middleware::{Middleware, MiddlewareNext},
    };

    fn sample_clone_record() -> CloneRecord {
        CloneRecord {
            clone_id: "demo-clone".to_owned(),
            owner_bot: "lead".to_owned(),
            parent_channel: 67890,
            thread_id: 12345,
            name: "Demo Clone".to_owned(),
            engine: ActiveEngine::Codex,
            model: None,
            planner: None,
            effort: None,
            fast: None,
            trust_domain: "personal".to_owned(),
            status: CloneStatus::Archived,
            engine_sessions: BTreeMap::new(),
            last_active_engine: None,
            cwd: PathBuf::from("/tmp"),
            add_dirs: Vec::new(),
            system_prompt_file: None,
            sandbox: false,
            linked_clones: BTreeSet::new(),
            linked_roots: BTreeSet::new(),
            created_epoch: 100,
            archived_epoch: Some(200),
            watermark: 0,
            desktop_actor: None,
            desktop_conversation: None,
            desktop_transcript_path: None,
            pending_fork: false,
            transport: None,
            mirror_desktop_turns: false,
            mirror_scope: crate::daemon_config::MirrorScope::UserOnly,
            desktop_delivery: crate::daemon_config::DesktopDeliveryMode::Pull,
            desktop_reply_mode: crate::daemon_config::DesktopReplyMode::Manual,
            initial_brief: None,
            fencing_epoch: 0,
            teleport_id: None,
            pending_ir_hydration: false,
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-lhook-{tag}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    fn write_script(dir: &std::path::Path, name: &str, body: &str) -> String {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join(name);
        fs::write(&p, body).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
        p.to_string_lossy().into_owned()
    }

    #[test]
    fn lifecycle_hook_payload_and_note_parsing_cover_json_text_empty_and_utf8_clipping() {
        let rec = sample_clone_record();
        let payload = build_lifecycle_hook_payload(
            LifecycleHookEvent::CloneArchive,
            LifecycleHookTrigger::Button,
            &rec,
            Some("All checks green"),
        );
        assert_eq!(payload["event"], "clone_archive");
        assert_eq!(payload["trigger"], "button");
        assert_eq!(payload["clone_id"], "demo-clone");
        assert_eq!(payload["clone_name"], "Demo Clone");
        assert_eq!(payload["owner_bot"], "lead");
        assert_eq!(payload["thread_id"], 12345);
        assert_eq!(payload["parent_channel"], 67890);
        assert_eq!(payload["trust_domain"], "personal");
        assert_eq!(payload["summary"], "All checks green");

        let revive = build_lifecycle_hook_payload(
            LifecycleHookEvent::CloneRevive,
            LifecycleHookTrigger::ThreadUnlock,
            &rec,
            None,
        );
        assert_eq!(revive["event"], "clone_revive");
        assert_eq!(revive["trigger"], "thread_unlock");
        assert_eq!(revive["summary"], "");

        assert_eq!(
            parse_lifecycle_hook_note(r#"{"ok":true,"note":"  done\n2 items\tclosed  "}"#),
            Some("done 2 items closed".to_owned())
        );
        assert_eq!(parse_lifecycle_hook_note(r#"{"ok":true,"note":""}"#), None);
        assert_eq!(parse_lifecycle_hook_note(r#"{"ok":true}"#), None);
        assert_eq!(parse_lifecycle_hook_note("  \n\t  "), None);
        assert_eq!(
            parse_lifecycle_hook_note("\n  first line\nsecond line"),
            Some("first line".to_owned())
        );

        let long_cjk = "甲".repeat(120);
        let clipped = parse_lifecycle_hook_note(&format!(r#"{{"note":"{long_cjk}"}}"#)).unwrap();
        assert_eq!(clipped.chars().count(), 80);
    }

    #[cfg(unix)]
    #[test]
    fn lifecycle_hook_runner_async_nonblocking_timeout_dedupe_and_receipt_patch() {
        let dir = temp_dir("runner");
        let rec = sample_clone_record();
        let captured = Arc::new(Mutex::new(Vec::<(String, String, String)>::new()));
        let (patch_tx, patch_rx) = mpsc::channel::<(String, String, String)>();
        let captured_mw = Arc::clone(&captured);
        struct PatchFixture {
            captured: Arc<Mutex<Vec<(String, String, String)>>>,
            tx: mpsc::Sender<(String, String, String)>,
        }
        impl Middleware for PatchFixture {
            fn handle(
                &self,
                req: ureq::http::Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"20","bot":true}"#.to_vec()))?);
                }
                let method = req.method().to_string();
                let mut buf = String::new();
                let _ = req.into_body().into_reader().read_to_string(&mut buf);
                self.captured
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone(), buf.clone()));
                let _ = self.tx.send((method, path, buf));
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{}"#.to_vec()))?)
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(PatchFixture {
                    captured: captured_mw,
                    tx: patch_tx,
                }),
                Id::new(20).unwrap(),
                |_| false,
            )
            .unwrap(),
        );

        let stdin_dump = dir.join("payload.json");
        let script_v2 = write_script(
            &dir,
            "archive.sh",
            &format!(
                "#!/bin/sh\ncat > '{}'\nprintf '{{\"note\":\"已自动勾选 2 条关联待办\"}}\\n'\n",
                stdin_dump.display()
            ),
        );
        let script_plain = write_script(
            &dir,
            "revive.sh",
            "#!/bin/sh\ncat >/dev/null\nprintf 'restored 1 reminder\\nextra ignored\\n'\n",
        );
        let script_empty = write_script(
            &dir,
            "empty.sh",
            "#!/bin/sh\ncat >/dev/null\nprintf '{\"ok\":true,\"note\":\"\"}\\n'\n",
        );
        let done_file = dir.join("slow.done");
        let script_slow = write_script(
            &dir,
            "slow.sh",
            &format!(
                "#!/bin/sh\nsleep 5\necho done > '{}'\n",
                done_file.display()
            ),
        );

        let runner = LifecycleHookRunner::new();
        let t0 = Instant::now();
        assert!(runner.try_claim(
            LifecycleHookEvent::CloneArchive,
            "dedupe-clone",
            std::slice::from_ref(&script_empty),
            t0
        ));
        assert!(!runner.try_claim(
            LifecycleHookEvent::CloneArchive,
            "dedupe-clone",
            std::slice::from_ref(&script_empty),
            t0 + Duration::from_secs(1)
        ));

        // Case A: ArchiveV2Card receives PATCH with JSON note asynchronously.
        let start = Instant::now();
        runner.spawn_hooks(
            &[LifecycleHookSpec {
                event: LifecycleHookEvent::CloneArchive,
                command: vec![script_v2],
                timeout_sec: 5,
            }],
            LifecycleHookEvent::CloneArchive,
            LifecycleHookTrigger::Button,
            rec.clone(),
            Some("done summary".to_owned()),
            dir.clone(),
            Some(Arc::clone(&api)),
            Some(LifecycleReceiptTarget::ArchiveV2Card {
                channel: Id::new(100).unwrap(),
                message_id: Id::new(200).unwrap(),
                clone_id: rec.clone_id.clone(),
                base_label: "-# 📦 已软归档 `demo-clone`".to_owned(),
                locale: Locale::ZhCn,
            }),
        );
        assert!(start.elapsed() < Duration::from_millis(200));
        let (m, p, body) = patch_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(m, "PATCH");
        assert_eq!(p, "/api/v10/channels/100/messages/200");
        assert!(body.contains("已自动勾选 2 条关联待办"), "got: {body}");
        let saved: Value = serde_json::from_slice(&fs::read(&stdin_dump).unwrap()).unwrap();
        assert_eq!(saved["event"], "clone_archive");
        assert_eq!(saved["trigger"], "button");
        assert_eq!(saved["thread_id"], 12345);
        assert_eq!(saved["parent_channel"], 67890);

        // Case B: PlainText unlock receipt appends first-line plain-text note.
        runner.spawn_hooks(
            &[LifecycleHookSpec {
                event: LifecycleHookEvent::CloneRevive,
                command: vec![script_plain],
                timeout_sec: 5,
            }],
            LifecycleHookEvent::CloneRevive,
            LifecycleHookTrigger::ThreadUnlock,
            rec.clone(),
            None,
            dir.clone(),
            Some(Arc::clone(&api)),
            Some(LifecycleReceiptTarget::PlainText {
                channel: Id::new(100).unwrap(),
                message_id: Id::new(201).unwrap(),
                base_content: "-# 🔓 Revived `demo-clone`".to_owned(),
            }),
        );
        let (m2, p2, body2) = patch_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(m2, "PATCH");
        assert_eq!(p2, "/api/v10/channels/100/messages/201");
        assert!(body2.contains("restored 1 reminder"), "got: {body2}");
        assert!(!body2.contains("extra ignored"), "got: {body2}");

        // Case C: Empty note produces ZERO Discord HTTP calls.
        let before_empty = captured.lock().unwrap().len();
        runner.spawn_hooks(
            &[LifecycleHookSpec {
                event: LifecycleHookEvent::CloneArchive,
                command: vec![script_empty],
                timeout_sec: 5,
            }],
            LifecycleHookEvent::CloneArchive,
            LifecycleHookTrigger::Cli,
            rec.clone(),
            None,
            dir.clone(),
            Some(Arc::clone(&api)),
            Some(LifecycleReceiptTarget::PlainText {
                channel: Id::new(100).unwrap(),
                message_id: Id::new(202).unwrap(),
                base_content: "-# archived".to_owned(),
            }),
        );
        thread::sleep(Duration::from_millis(250));
        assert_eq!(captured.lock().unwrap().len(), before_empty);

        // Case D: Timeout terminates slow hook deterministically and spawn_hooks returns non-blockingly.
        assert_eq!(
            run_sandboxed_hook_command(std::slice::from_ref(&script_slow), 1, b"{}", &dir, true),
            Err("timeout".to_owned())
        );
        assert!(!done_file.exists());
        let slow_start = Instant::now();
        runner.spawn_hooks(
            &[LifecycleHookSpec {
                event: LifecycleHookEvent::CloneArchive,
                command: vec![script_slow],
                timeout_sec: 1,
            }],
            LifecycleHookEvent::CloneArchive,
            LifecycleHookTrigger::ThreadLock,
            rec,
            None,
            dir.clone(),
            None,
            None,
        );
        assert!(slow_start.elapsed() < Duration::from_millis(200));
        assert!(!done_file.exists());
        assert_eq!(captured.lock().unwrap().len(), before_empty);
        let _ = fs::remove_dir_all(&dir);
    }
}
