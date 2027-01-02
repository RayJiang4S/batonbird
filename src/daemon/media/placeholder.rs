//! Shared progressive voice transcription UX state machine for both native Discord voice
//! messages and External Voice Ingress.
//!
//! Guarantees:
//! - Immediate `0ms` typing indicator with periodic renewal (`typing_interval`, default `8s`)
//!   so long STT retries never go silent after Discord's 10s typing TTL.
//! - Zero extra webhook API calls when STT finishes faster than `delay` (`800ms`).
//! - At most one L3 silent (`flags: 4096`) Owner-branded Channel Webhook placeholder
//!   (`BatonBird Voice Echo`), updated at most once on the first retry (`⏳ ...`).
//! - Race-free transitions (`Pending -> Posting -> Posted <-> Patching -> Settled`) so
//!   completion during an in-flight POST or PATCH never leaves an orphaned message behind.
use super::TranscriptEchoStore;
use super::webhook_echo::format_voice_placeholder_username;
use crate::{
    discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
    i18n::{Locale, stt_retrying_placeholder_subtext},
    preview::{ChannelWebhookCreds, DiscordPreview, WebhookSendOutcome},
};
use std::{
    num::NonZeroU64 as Id,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

pub(crate) const VOICE_PLACEHOLDER_DELAY: Duration = Duration::from_millis(800);

#[derive(Clone)]
pub(crate) struct PostedVoicePlaceholder {
    pub(crate) api: Arc<DiscordPreview>,
    pub(crate) creds: ChannelWebhookCreds,
    pub(crate) message_id: Id,
    pub(crate) parent_channel: Id,
    pub(crate) thread_id: Option<Id>,
    pub(crate) actor_key: String,
    pub(crate) target_channel_id: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct VoicePlaceholderWebhookSpec {
    pub(crate) actor_key: String,
    pub(crate) owner_id: Id,
    pub(crate) parent_channel: Id,
    pub(crate) thread_id: Option<Id>,
    pub(crate) is_ingress: bool,
}

pub(crate) struct VoicePlaceholderSpec {
    pub(crate) api: Arc<DiscordPreview>,
    pub(crate) echo_store: Arc<TranscriptEchoStore>,
    pub(crate) channel_id: Id,
    pub(crate) webhook: Option<VoicePlaceholderWebhookSpec>,
    pub(crate) delay: Duration,
    pub(crate) typing_interval: Duration,
    pub(crate) locale: Locale,
}

enum PlaceholderPhase {
    Pending,
    Posting,
    Posted(PostedVoicePlaceholder),
    Patching,
    Settled,
}

struct PlaceholderState {
    phase: PlaceholderPhase,
    retry_reason: Option<String>,
    retry_rendered: bool,
}

enum BgAction {
    Exit,
    SendTyping,
    PostPlaceholder {
        retry_reason: Option<String>,
    },
    PatchRetry {
        posted: PostedVoicePlaceholder,
        reason: String,
    },
}

/// Race-free coordinator driving typing keepalive, delayed L3 webhook placeholder creation,
/// and a single retry-state `PATCH` during voice transcription.
pub(crate) struct VoicePlaceholderHandle {
    shared: Arc<(Mutex<PlaceholderState>, Condvar)>,
}

impl VoicePlaceholderHandle {
    pub(crate) fn spawn(tag: &str, spec: VoicePlaceholderSpec) -> Self {
        let shared = Arc::new((
            Mutex::new(PlaceholderState {
                phase: PlaceholderPhase::Pending,
                retry_reason: None,
                retry_rendered: false,
            }),
            Condvar::new(),
        ));
        let shared_bg = Arc::clone(&shared);
        let thread_name = format!("voice-ph-{tag}");
        let _ = std::thread::Builder::new()
            .name(thread_name)
            .spawn(move || run_placeholder_loop(shared_bg, spec));
        Self { shared }
    }

    /// Record the first retryable STT error so the placeholder transitions to the `⏳`
    /// retrying notice at most once. Zero network I/O on the caller thread.
    pub(crate) fn notify_retry(&self, reason: &str) {
        let (lock, cvar) = &*self.shared;
        if let Ok(mut g) = lock.lock()
            && !matches!(g.phase, PlaceholderPhase::Settled)
            && g.retry_reason.is_none()
        {
            g.retry_reason = Some(reason.to_owned());
            cvar.notify_all();
        }
    }

    fn finish(&self) -> Option<PostedVoicePlaceholder> {
        let (lock, cvar) = &*self.shared;
        let mut g = lock.lock().ok()?;
        while matches!(
            g.phase,
            PlaceholderPhase::Posting | PlaceholderPhase::Patching
        ) {
            g = cvar.wait(g).ok()?;
        }
        let prev = std::mem::replace(&mut g.phase, PlaceholderPhase::Settled);
        cvar.notify_all();
        match prev {
            PlaceholderPhase::Posted(posted) => Some(posted),
            _ => None,
        }
    }

    pub(crate) fn take_or_cancel(self) -> Option<PostedVoicePlaceholder> {
        self.finish()
    }
}

impl Drop for VoicePlaceholderHandle {
    fn drop(&mut self) {
        if let Some(posted) = self.finish() {
            cleanup_placeholder(posted);
        }
    }
}

fn run_placeholder_loop(
    shared: Arc<(Mutex<PlaceholderState>, Condvar)>,
    spec: VoicePlaceholderSpec,
) {
    let still_pending = shared
        .0
        .lock()
        .ok()
        .is_some_and(|g| matches!(g.phase, PlaceholderPhase::Pending));
    if !still_pending {
        return;
    }
    let _ = spec.api.trigger_typing(spec.channel_id);
    let now = Instant::now();
    let mut next_typing = (!spec.typing_interval.is_zero()).then(|| now + spec.typing_interval);
    let mut post_at = spec.webhook.is_some().then(|| now + spec.delay);

    loop {
        let action = {
            let (lock, cvar) = &*shared;
            let Ok(mut g) = lock.lock() else {
                return;
            };
            loop {
                if matches!(g.phase, PlaceholderPhase::Settled) {
                    return;
                }
                let cur = Instant::now();
                if matches!(g.phase, PlaceholderPhase::Pending)
                    && post_at.is_some_and(|at| cur >= at)
                {
                    let retry_reason = g.retry_reason.clone();
                    g.retry_rendered = retry_reason.is_some();
                    g.phase = PlaceholderPhase::Posting;
                    post_at = None;
                    break BgAction::PostPlaceholder { retry_reason };
                }
                if let PlaceholderPhase::Posted(ref posted) = g.phase
                    && !g.retry_rendered
                    && let Some(reason) = g.retry_reason.clone()
                {
                    let moved = posted.clone();
                    g.retry_rendered = true;
                    g.phase = PlaceholderPhase::Patching;
                    break BgAction::PatchRetry {
                        posted: moved,
                        reason,
                    };
                }
                if next_typing.is_some_and(|at| cur >= at) {
                    next_typing = Some(cur + spec.typing_interval);
                    break BgAction::SendTyping;
                }
                let next_deadline = match (post_at, next_typing) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                match next_deadline {
                    Some(dl) => {
                        let Some(rem) = dl.checked_duration_since(cur) else {
                            continue;
                        };
                        let (next, _) =
                            cvar.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
                        g = next;
                    }
                    None => {
                        let Ok(next) = cvar.wait(g) else {
                            break BgAction::Exit;
                        };
                        g = next;
                    }
                }
            }
        };

        match action {
            BgAction::Exit => return,
            BgAction::SendTyping => {
                let _ = spec.api.trigger_typing(spec.channel_id);
            }
            BgAction::PostPlaceholder { retry_reason } => {
                let outcome = spec.webhook.as_ref().and_then(|wh| {
                    let echo_cache = spec.echo_store.webhook_cache();
                    let creds =
                        echo_cache.resolve_webhook(&spec.api, &wh.actor_key, wh.parent_channel)?;
                    let profile = echo_cache.get_or_fetch_owner_profile(&spec.api, wh.owner_id);
                    let owner_name = profile
                        .as_ref()
                        .map(|p| p.display_name.as_str())
                        .unwrap_or_else(|| spec.locale.pick("Owner", "主人"));
                    let avatar_url = profile.as_ref().and_then(|p| p.avatar_url.as_deref());
                    let username =
                        format_voice_placeholder_username(owner_name, wh.is_ingress, spec.locale);
                    let content = match retry_reason.as_deref() {
                        Some(r) => stt_retrying_placeholder_subtext(r, spec.locale),
                        None => spec
                            .locale
                            .pick("-# 🎙️ Transcribing voice…", "-# 🎙️ 正在转写语音…")
                            .to_owned(),
                    };
                    match spec.api.send_webhook_message(
                        &creds,
                        spec.channel_id,
                        wh.thread_id,
                        &username,
                        avatar_url,
                        &content,
                        FLAG_SUPPRESS_NOTIFICATIONS,
                        &[],
                        &[],
                    ) {
                        WebhookSendOutcome::Sent(mid) => Some(PostedVoicePlaceholder {
                            api: Arc::clone(&spec.api),
                            creds,
                            message_id: mid,
                            parent_channel: wh.parent_channel,
                            thread_id: wh.thread_id,
                            actor_key: wh.actor_key.clone(),
                            target_channel_id: spec.channel_id.get(),
                        }),
                        WebhookSendOutcome::NotFoundOrInvalid => {
                            echo_cache.invalidate_webhook(&wh.actor_key, wh.parent_channel.get());
                            None
                        }
                        WebhookSendOutcome::Failed => None,
                    }
                });
                let (lock, cvar) = &*shared;
                if let Ok(mut g) = lock.lock() {
                    g.phase = match outcome {
                        Some(posted) => PlaceholderPhase::Posted(posted),
                        // Webhook unavailable (403 cooldown / transient error): keep typing keepalive.
                        None => PlaceholderPhase::Pending,
                    };
                    cvar.notify_all();
                }
            }
            BgAction::PatchRetry { posted, reason } => {
                let retry_text = stt_retrying_placeholder_subtext(&reason, spec.locale);
                let res = posted.api.edit_webhook_message(
                    &posted.creds,
                    posted.message_id,
                    posted.thread_id,
                    &retry_text,
                    &[],
                    &[],
                );
                let (lock, cvar) = &*shared;
                if let Ok(mut g) = lock.lock() {
                    match res {
                        WebhookSendOutcome::Sent(_) | WebhookSendOutcome::Failed => {
                            g.phase = PlaceholderPhase::Posted(posted);
                        }
                        WebhookSendOutcome::NotFoundOrInvalid => {
                            spec.echo_store
                                .webhook_cache()
                                .invalidate_webhook(&posted.actor_key, posted.parent_channel.get());
                            g.phase = PlaceholderPhase::Pending;
                        }
                    }
                    cvar.notify_all();
                }
            }
        }
    }
}

pub(crate) fn cleanup_placeholder(posted: PostedVoicePlaceholder) {
    let _ = posted
        .api
        .delete_webhook_message(&posted.creds, posted.message_id, posted.thread_id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[derive(Clone, Debug)]
    struct Rec {
        method: String,
        path: String,
        body: String,
    }

    struct MockDiscord {
        calls: Arc<Mutex<Vec<Rec>>>,
        list_status: Arc<Mutex<u16>>,
    }

    impl ureq::middleware::Middleware for MockDiscord {
        fn handle(
            &self,
            req: ureq::http::Request<ureq::SendBody<'_>>,
            _next: ureq::middleware::MiddlewareNext<'_>,
        ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
            let method = req.method().as_str().to_owned();
            let path_q = req
                .uri()
                .path_and_query()
                .map(|p| p.as_str().to_owned())
                .unwrap_or_else(|| req.uri().path().to_owned());
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            let body = String::from_utf8_lossy(&buf).into_owned();
            self.calls.lock().unwrap().push(Rec {
                method: method.clone(),
                path: path_q.clone(),
                body,
            });
            if path_q == "/api/v10/users/@me" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"10","bot":true}"#))?);
            }
            if path_q.ends_with("/typing") {
                return Ok(ureq::http::Response::builder()
                    .status(204)
                    .body(ureq::Body::builder().data(""))?);
            }
            if method == "GET" && path_q == "/api/v10/users/1" {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(
                    r#"{"id":"1","username":"owner","global_name":"OwnerDisplay","avatar":null}"#,
                ))?);
            }
            if path_q.ends_with("/webhooks") {
                if *self.list_status.lock().unwrap() == 403 {
                    return Ok(ureq::http::Response::builder()
                        .status(403)
                        .body(ureq::Body::builder().data(r#"{"code":50013}"#))?);
                }
                if method == "GET" {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data("[]"))?);
                }
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"7001","token":"ph-wh-tok-1"}"#))?);
            }
            if path_q.starts_with("/api/v10/webhooks/7001/") {
                return Ok(ureq::http::Response::builder()
                    .status(200)
                    .body(ureq::Body::builder().data(r#"{"id":"555001"}"#))?);
            }
            Ok(ureq::http::Response::builder()
                .status(200)
                .body(ureq::Body::builder().data("{}"))?)
        }
    }

    fn make_api(list_status: u16) -> (Arc<DiscordPreview>, Arc<Mutex<Vec<Rec>>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = Arc::new(
            DiscordPreview::connect(
                crate::preview::PreviewHttp::fixture(MockDiscord {
                    calls: Arc::clone(&calls),
                    list_status: Arc::new(Mutex::new(list_status)),
                }),
                Id::new(10).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        (api, calls)
    }

    fn wait_for(calls: &Arc<Mutex<Vec<Rec>>>, pred: impl Fn(&[Rec]) -> bool) -> bool {
        let dl = Instant::now() + Duration::from_secs(2);
        while Instant::now() < dl {
            if pred(&calls.lock().unwrap()) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }

    #[test]
    fn fast_stt_completion_skips_webhook_post_and_keeps_only_initial_typing() {
        let (api, calls) = make_api(200);
        let store = Arc::new(TranscriptEchoStore::new());
        let handle = VoicePlaceholderHandle::spawn(
            "fast",
            VoicePlaceholderSpec {
                api,
                echo_store: store,
                channel_id: Id::new(200).unwrap(),
                webhook: Some(VoicePlaceholderWebhookSpec {
                    actor_key: "bot".to_owned(),
                    owner_id: Id::new(1).unwrap(),
                    parent_channel: Id::new(200).unwrap(),
                    thread_id: None,
                    is_ingress: false,
                }),
                delay: Duration::from_millis(300),
                typing_interval: Duration::from_secs(5),
                locale: Locale::ZhCn,
            },
        );
        assert!(handle.take_or_cancel().is_none());
        std::thread::sleep(Duration::from_millis(40));
        let snap = calls.lock().unwrap();
        assert!(
            snap.iter()
                .all(|r| !r.path.starts_with("/api/v10/webhooks/7001/")),
            "fast path must never POST placeholder: {snap:?}"
        );
    }

    #[test]
    fn slow_stt_posts_once_patches_retry_at_most_once_and_drop_deletes_unclaimed() {
        let (api, calls) = make_api(200);
        let store = Arc::new(TranscriptEchoStore::new());
        let handle = VoicePlaceholderHandle::spawn(
            "slow",
            VoicePlaceholderSpec {
                api,
                echo_store: store,
                channel_id: Id::new(200).unwrap(),
                webhook: Some(VoicePlaceholderWebhookSpec {
                    actor_key: "bot".to_owned(),
                    owner_id: Id::new(1).unwrap(),
                    parent_channel: Id::new(200).unwrap(),
                    thread_id: None,
                    is_ingress: true,
                }),
                delay: Duration::from_millis(30),
                typing_interval: Duration::from_secs(5),
                locale: Locale::ZhCn,
            },
        );
        assert!(wait_for(&calls, |v| v.iter().any(
            |r| r.method == "POST" && r.path.starts_with("/api/v10/webhooks/7001/")
        )));
        handle.notify_retry("http_429");
        handle.notify_retry("http_429");
        handle.notify_retry("network_error");
        assert!(wait_for(&calls, |v| v.iter().any(
            |r| r.method == "PATCH" && r.path.starts_with("/api/v10/webhooks/7001/")
        )));
        std::thread::sleep(Duration::from_millis(40));
        drop(handle);
        assert!(wait_for(&calls, |v| v.iter().any(
            |r| r.method == "DELETE" && r.path.starts_with("/api/v10/webhooks/7001/")
        )));
        let snap = calls.lock().unwrap();
        let posts: Vec<_> = snap
            .iter()
            .filter(|r| r.method == "POST" && r.path.starts_with("/api/v10/webhooks/7001/"))
            .collect();
        let patches: Vec<_> = snap
            .iter()
            .filter(|r| r.method == "PATCH" && r.path.starts_with("/api/v10/webhooks/7001/"))
            .collect();
        assert_eq!(posts.len(), 1);
        assert!(posts[0].body.contains("正在转写语音…"));
        assert_eq!(patches.len(), 1);
        assert!(
            patches[0]
                .body
                .contains("语音接口限流繁忙（429），正在重试…")
        );
    }

    #[test]
    fn retry_before_delay_posts_retry_text_directly_without_extra_patch() {
        let (api, calls) = make_api(200);
        let store = Arc::new(TranscriptEchoStore::new());
        let handle = VoicePlaceholderHandle::spawn(
            "early-retry",
            VoicePlaceholderSpec {
                api,
                echo_store: store,
                channel_id: Id::new(200).unwrap(),
                webhook: Some(VoicePlaceholderWebhookSpec {
                    actor_key: "bot".to_owned(),
                    owner_id: Id::new(1).unwrap(),
                    parent_channel: Id::new(200).unwrap(),
                    thread_id: None,
                    is_ingress: false,
                }),
                delay: Duration::from_millis(60),
                typing_interval: Duration::from_secs(5),
                locale: Locale::En,
            },
        );
        handle.notify_retry("http_429");
        assert!(wait_for(&calls, |v| v.iter().any(
            |r| r.method == "POST" && r.path.starts_with("/api/v10/webhooks/7001/")
        )));
        std::thread::sleep(Duration::from_millis(30));
        let posted = handle.take_or_cancel().expect("posted placeholder");
        cleanup_placeholder(posted);
        let snap = calls.lock().unwrap();
        let posts: Vec<_> = snap
            .iter()
            .filter(|r| r.method == "POST" && r.path.starts_with("/api/v10/webhooks/7001/"))
            .collect();
        let patches: Vec<_> = snap
            .iter()
            .filter(|r| r.method == "PATCH" && r.path.starts_with("/api/v10/webhooks/7001/"))
            .collect();
        assert_eq!(posts.len(), 1);
        assert!(posts[0].body.contains("STT rate-limited (429), retrying…"));
        assert_eq!(patches.len(), 0);
    }

    #[test]
    fn typing_keepalive_continues_without_webhook_or_on_403() {
        for status in [200u16, 403u16] {
            let (api, calls) = make_api(status);
            let store = Arc::new(TranscriptEchoStore::new());
            let wh = (status == 403).then(|| VoicePlaceholderWebhookSpec {
                actor_key: "bot".to_owned(),
                owner_id: Id::new(1).unwrap(),
                parent_channel: Id::new(200).unwrap(),
                thread_id: None,
                is_ingress: false,
            });
            let handle = VoicePlaceholderHandle::spawn(
                "typing",
                VoicePlaceholderSpec {
                    api,
                    echo_store: store,
                    channel_id: Id::new(200).unwrap(),
                    webhook: wh,
                    delay: Duration::from_millis(15),
                    typing_interval: Duration::from_millis(45),
                    locale: Locale::ZhCn,
                },
            );
            assert!(
                wait_for(&calls, |v| {
                    v.iter().filter(|r| r.path.ends_with("/typing")).count() >= 3
                }),
                "typing keepalive should renew repeatedly when status={status}"
            );
            assert!(handle.take_or_cancel().is_none());
            let snap = calls.lock().unwrap();
            assert!(
                snap.iter()
                    .all(|r| !r.path.starts_with("/api/v10/webhooks/7001/"))
            );
        }
    }
}
