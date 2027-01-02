//! End-to-end execution for accepted External Voice Ingress requests:
//! STT -> 4-tier routing -> L3 silent Discord echo (Owner-branded Channel Webhook with
//! graceful Owner-attributed Bot fallback; optional ASCII-named `.m4a` <= 9.5 MiB with
//! text-only fallback) -> direct internal dispatch (desktop auto-reply or headless turn /
//! mid-turn Steer) -> async side-channel retention & temp cleanup.
use super::{
    auth::SoftWarnInfo,
    router::{
        ResolvedIngressTarget, RouteResolution, ScreenHeaderDiag, count_allowed_remote_clones,
        resolve_default_target, resolve_ingress_route_with_remotes,
        resolve_screen_header_with_remotes_diag,
    },
};
use crate::{
    collab::is_restricted_shared_domain,
    daemon::{
        clone::{CloneStatus, CloneTurnNotifyMode},
        desktop_ipc::DesktopIpcContext,
        federation::{
            FederationManager,
            auth::is_domain_allowed_for_node,
            control::{
                INGRESS_FORWARD_MAX_AUDIO_BYTES, INGRESS_FORWARD_MAX_BODY_BYTES,
                PATH_CONTROL_INGRESS_FORWARD, REMOTE_INGRESS_FORWARD_TIMEOUT,
            },
            transport,
        },
        media::{self, AudioPreprocessOutcome, AudioTranscriptResult, TranscriptEchoStore},
        peer_bus::next_local_msg_id,
        persistent_watchdog::SteerOutcome,
        turn::execute_ingress_headless_turn,
    },
    daemon_config::{
        DaemonRuntimeSpec, FederationNodeConfig, IngressTokenConfig, LaneMode, RouteSurfaceSpec,
    },
    desktop_pull::{DEFAULT_OFFLINE_NOTICE_DELAY, DesktopQueueItem},
    discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
    i18n::Locale,
    lane_runtime::AttachmentMeta,
    live_trace::now_epoch_secs,
    presentation::CodeAttachment,
    preview::{ChannelWebhookCreds, DiscordPreview, WebhookSendOutcome},
};
use serde_json::json;
use std::{
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

pub(crate) const VOICE_PLACEHOLDER_DELAY: Duration = Duration::from_millis(800);

#[derive(Clone, Debug)]
pub(crate) struct VoicePlaceholderAnchor {
    pub(crate) target: ResolvedIngressTarget,
    pub(crate) delay: Duration,
}

#[derive(Clone)]
struct PostedPlaceholder {
    api: Arc<DiscordPreview>,
    creds: ChannelWebhookCreds,
    message_id: Id,
    parent_channel: Id,
    thread_id: Option<Id>,
    actor_key: String,
    target_channel_id: u64,
}

enum PlaceholderPhase {
    Pending,
    Posting,
    Posted(PostedPlaceholder),
    Settled,
}

/// Race-free coordinator between the 0.8s L3 webhook placeholder timer and STT completion.
/// Transitions strictly follow `Pending -> Posting -> Posted | Settled` so STT finishing
/// before or during a placeholder POST can never leave an orphaned message behind.
struct VoicePlaceholderHandle {
    shared: Arc<(Mutex<PlaceholderPhase>, Condvar)>,
}

impl VoicePlaceholderHandle {
    fn spawn(
        req_id: &str,
        ctx: &DesktopIpcContext,
        echo_store: &Arc<TranscriptEchoStore>,
        anchor: VoicePlaceholderAnchor,
        locale: Locale,
    ) -> Option<Self> {
        let api = find_client_for_target(ctx, &anchor.target)?;
        let channel_id = Id::new(anchor.target.channel_id())?;
        let parent_channel =
            Id::new(anchor.target.webhook_parent_channel_id()).unwrap_or(channel_id);
        let thread_id = anchor.target.webhook_thread_id().and_then(Id::new);
        let actor_key = match &anchor.target {
            ResolvedIngressTarget::SoloRoute { actor_key, .. } => actor_key.clone(),
            ResolvedIngressTarget::ActiveClone { owner_bot, .. } => owner_bot.clone(),
            ResolvedIngressTarget::RemoteSoloRoute { .. }
            | ResolvedIngressTarget::RemoteClone { .. } => return None,
        };
        let owner_id = ctx.daemon.config.owner;
        let delay = anchor.delay;
        let shared = Arc::new((Mutex::new(PlaceholderPhase::Pending), Condvar::new()));
        let shared_bg = Arc::clone(&shared);
        let echo_bg = Arc::clone(echo_store);
        let _ = std::thread::Builder::new()
            .name(format!("ingress-ph-{req_id}"))
            .spawn(move || {
                let fire_at = Instant::now() + delay;
                // 0ms immediate typing indicator (skipped only if already settled).
                let still_pending = shared_bg
                    .0
                    .lock()
                    .ok()
                    .is_some_and(|g| matches!(*g, PlaceholderPhase::Pending));
                if still_pending {
                    let _ = api.trigger_typing(channel_id);
                }
                let proceed = {
                    let (lock, cvar) = &*shared_bg;
                    let Ok(mut g) = lock.lock() else {
                        return;
                    };
                    loop {
                        if !matches!(*g, PlaceholderPhase::Pending) {
                            return;
                        }
                        let Some(rem) = fire_at.checked_duration_since(Instant::now()) else {
                            break;
                        };
                        let (next, res) =
                            cvar.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
                        g = next;
                        if !matches!(*g, PlaceholderPhase::Pending) {
                            return;
                        }
                        if res.timed_out() {
                            break;
                        }
                    }
                    *g = PlaceholderPhase::Posting;
                    true
                };
                if !proceed {
                    return;
                }
                let echo_cache = echo_bg.webhook_cache();
                let Some(creds) = echo_cache.resolve_webhook(&api, &actor_key, parent_channel)
                else {
                    // 403 cooldown or webhook unavailable: keep 0ms typing only, no Bot placeholder.
                    if let Ok(mut g) = shared_bg.0.lock() {
                        *g = PlaceholderPhase::Settled;
                        shared_bg.1.notify_all();
                    }
                    return;
                };
                let profile = echo_cache.get_or_fetch_owner_profile(&api, owner_id);
                let owner_name = profile
                    .as_ref()
                    .map(|p| p.display_name.as_str())
                    .unwrap_or_else(|| locale.pick("Owner", "主人"));
                let avatar_url = profile.as_ref().and_then(|p| p.avatar_url.as_deref());
                let username = format_webhook_echo_username(owner_name, true, locale);
                let content = locale.pick("-# 🎙️ Transcribing voice…", "-# 🎙️ 正在转写语音…");
                let outcome = api.send_webhook_message(
                    &creds,
                    channel_id,
                    thread_id,
                    &username,
                    avatar_url,
                    content,
                    FLAG_SUPPRESS_NOTIFICATIONS,
                    &[],
                    &[],
                );
                if let Ok(mut g) = shared_bg.0.lock() {
                    *g = match outcome {
                        WebhookSendOutcome::Sent(mid) => {
                            PlaceholderPhase::Posted(PostedPlaceholder {
                                api,
                                creds,
                                message_id: mid,
                                parent_channel,
                                thread_id,
                                actor_key,
                                target_channel_id: channel_id.get(),
                            })
                        }
                        WebhookSendOutcome::NotFoundOrInvalid => {
                            echo_cache.invalidate_webhook(&actor_key, parent_channel.get());
                            PlaceholderPhase::Settled
                        }
                        WebhookSendOutcome::Failed => PlaceholderPhase::Settled,
                    };
                    shared_bg.1.notify_all();
                }
            });
        Some(Self { shared })
    }

    fn finish(&self) -> Option<PostedPlaceholder> {
        let (lock, cvar) = &*self.shared;
        let mut g = lock.lock().ok()?;
        while matches!(*g, PlaceholderPhase::Posting) {
            g = cvar.wait(g).ok()?;
        }
        let prev = std::mem::replace(&mut *g, PlaceholderPhase::Settled);
        cvar.notify_all();
        match prev {
            PlaceholderPhase::Posted(posted) => Some(posted),
            _ => None,
        }
    }

    fn take_or_cancel(self) -> Option<PostedPlaceholder> {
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

fn cleanup_placeholder(posted: PostedPlaceholder) {
    let _ = posted
        .api
        .delete_webhook_message(&posted.creds, posted.message_id, posted.thread_id);
}

/// Produce a strictly ASCII-safe multipart filename matching native Discord voice messages
/// (`voice-message.<ext>`) so localized mobile filenames never trip `build_multipart_body`.
pub(crate) fn safe_ascii_audio_filename(ext: &str) -> String {
    let safe_ext: String = ext
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .take(10)
        .collect();
    let ext_part = if safe_ext.is_empty() {
        "m4a"
    } else {
        safe_ext.as_str()
    };
    format!("voice-message.{ext_part}")
}

pub(crate) struct IngressAudioInput {
    pub(crate) temp_path: PathBuf,
    pub(crate) filename: String,
    pub(crate) content_type: &'static str,
    pub(crate) ext: &'static str,
    pub(crate) size: u64,
    pub(crate) bytes: Vec<u8>,
}

pub(crate) struct IngressDispatchJob {
    pub(crate) request_id: String,
    pub(crate) token: IngressTokenConfig,
    pub(crate) explicit_target: Option<String>,
    pub(crate) screen_header: Option<String>,
    pub(crate) channel_names: std::collections::BTreeMap<u64, String>,
    pub(crate) direct_text: Option<String>,
    pub(crate) audio: Option<IngressAudioInput>,
    pub(crate) pre_resolved: Option<(ResolvedIngressTarget, &'static str, bool)>,
    pub(crate) placeholder_anchor: Option<VoicePlaceholderAnchor>,
    pub(crate) idempotency_key: Option<String>,
    pub(crate) soft_warn: Option<SoftWarnInfo>,
    pub(crate) started: Instant,
}

fn clip_blockquote_for_header(header: &str, text: &str) -> String {
    let max_body_utf16 = 1950usize.saturating_sub(header.encode_utf16().count() + 1);
    let trimmed = text.trim();
    let mut body = String::new();
    let mut used = 0usize;
    for line in trimmed.lines() {
        let prefix = if body.is_empty() { "> " } else { "\n> " };
        let pu = prefix.encode_utf16().count();
        if used + pu >= max_body_utf16 {
            break;
        }
        body.push_str(prefix);
        used += pu;
        for ch in line.chars() {
            let cu = ch.len_utf16();
            if used + cu > max_body_utf16 {
                return format!("{header}\n{body}");
            }
            body.push(ch);
            used += cu;
        }
    }
    if body.is_empty() {
        format!("{header}\n> ...")
    } else {
        format!("{header}\n{body}")
    }
}

pub(super) fn format_owner_fallback_echo(
    owner_name: &str,
    text: &str,
    audio_transcript: Option<&AudioTranscriptResult>,
    is_audio: bool,
    is_steer: bool,
    locale: Locale,
) -> String {
    let dur_suffix = audio_transcript
        .and_then(|t| t.duration_secs)
        .map(|s| format!(" · {s}s"))
        .unwrap_or_default();
    let header = match (is_audio, is_steer, locale) {
        (true, false, Locale::ZhCn) => format!("-# 🎙️ {owner_name}（快捷语音{dur_suffix}）"),
        (true, true, Locale::ZhCn) => {
            format!("-# 🎙️ {owner_name}（快捷语音{dur_suffix} · 已融入当前回合）")
        }
        (true, false, Locale::En) => format!("-# 🎙️ {owner_name} (Voice ingress{dur_suffix})"),
        (true, true, Locale::En) => {
            format!("-# 🎙️ {owner_name} (Voice ingress{dur_suffix} · steered)")
        }
        (false, false, Locale::ZhCn) => format!("-# ⌨️ {owner_name}（快捷输入）"),
        (false, true, Locale::ZhCn) => format!("-# ⌨️ {owner_name}（快捷输入 · 已融入当前回合）"),
        (false, false, Locale::En) => format!("-# ⌨️ {owner_name} (Quick input)"),
        (false, true, Locale::En) => format!("-# ⌨️ {owner_name} (Quick input · steered)"),
    };
    if (is_audio && audio_transcript.is_none()) || text.trim_start().starts_with("-# ") {
        return format!("{header}\n{}", text.trim());
    }
    clip_blockquote_for_header(&header, text)
}

fn format_webhook_echo_username(owner_name: &str, is_audio: bool, locale: Locale) -> String {
    match (is_audio, locale) {
        (true, Locale::ZhCn) => format!("{owner_name} · 快捷语音"),
        (true, Locale::En) => format!("{owner_name} · Voice"),
        (false, Locale::ZhCn) => format!("{owner_name} · 快捷输入"),
        (false, Locale::En) => format!("{owner_name} · Quick Input"),
    }
}

fn build_webhook_echo_payload(
    echo_store: &TranscriptEchoStore,
    channel: Id,
    text: &str,
    audio_transcript: Option<&AudioTranscriptResult>,
    is_audio: bool,
    is_steer: bool,
    locale: Locale,
) -> (String, Vec<serde_json::Value>) {
    if is_audio
        && let Some(tr) = audio_transcript
        && let Some(pair) =
            media::build_transcript_echo_payload(echo_store, channel.get(), tr, is_steer, locale)
    {
        return pair;
    }
    if is_audio && audio_transcript.is_none() {
        let trimmed = text.trim();
        if is_steer {
            let hdr = match locale {
                Locale::ZhCn => "-# 🎙️ 已融入当前回合",
                Locale::En => "-# 🎙️ Steered into active turn",
            };
            return (format!("{hdr}\n{trimmed}"), Vec::new());
        }
        return (trimmed.to_owned(), Vec::new());
    }
    if is_steer {
        let hdr = match (is_audio, locale) {
            (true, Locale::ZhCn) => "-# 🎙️ 已融入当前回合",
            (true, Locale::En) => "-# 🎙️ Steered into active turn",
            (false, Locale::ZhCn) => "-# ⌨️ 已融入当前回合",
            (false, Locale::En) => "-# ⌨️ Steered into active turn",
        };
        return (clip_blockquote_for_header(hdr, text), Vec::new());
    }
    let body: String = text.trim().chars().take(1800).collect();
    let quoted: String = body
        .lines()
        .map(|l| format!("> {l}"))
        .collect::<Vec<_>>()
        .join("\n");
    (quoted, Vec::new())
}

#[allow(clippy::too_many_arguments)]
fn send_or_patch_echo_message(
    api: &DiscordPreview,
    echo_store: &TranscriptEchoStore,
    actor_key: &str,
    owner_id: Id,
    parent_channel: Id,
    thread_id: Option<Id>,
    channel: Id,
    text: &str,
    audio_transcript: Option<&AudioTranscriptResult>,
    is_audio: bool,
    is_steer: bool,
    attachment: Option<&CodeAttachment>,
    placeholder: Option<PostedPlaceholder>,
    locale: Locale,
) -> Option<Id> {
    if let Some(ph) = placeholder {
        let echo_cache = echo_store.webhook_cache();
        let (wh_content, wh_components) = build_webhook_echo_payload(
            echo_store,
            channel,
            text,
            audio_transcript,
            is_audio,
            is_steer,
            locale,
        );
        let att_slice = attachment.map(std::slice::from_ref).unwrap_or(&[]);
        match api.edit_webhook_message(
            &ph.creds,
            ph.message_id,
            ph.thread_id,
            &wh_content,
            &wh_components,
            att_slice,
        ) {
            WebhookSendOutcome::Sent(mid) => return Some(mid),
            WebhookSendOutcome::NotFoundOrInvalid => {
                echo_cache.invalidate_webhook(&ph.actor_key, ph.parent_channel.get());
                let _ = crate::daemon::emit(json!({
                    "ingress_webhook_fallback": true,
                    "channel": channel.get(),
                    "reason": "placeholder_patch_invalid",
                }));
            }
            WebhookSendOutcome::Failed => {
                if let Some(att) = attachment {
                    let _ = crate::daemon::emit(json!({
                        "ingress_audio_echo_fallback": true,
                        "channel": channel.get(),
                        "bytes": att.bytes.len(),
                    }));
                    match api.edit_webhook_message(
                        &ph.creds,
                        ph.message_id,
                        ph.thread_id,
                        &wh_content,
                        &wh_components,
                        &[],
                    ) {
                        WebhookSendOutcome::Sent(mid) => return Some(mid),
                        WebhookSendOutcome::NotFoundOrInvalid => {
                            echo_cache.invalidate_webhook(&ph.actor_key, ph.parent_channel.get());
                        }
                        WebhookSendOutcome::Failed => {
                            cleanup_placeholder(ph);
                        }
                    }
                } else {
                    cleanup_placeholder(ph);
                }
            }
        }
    }
    send_echo_message(
        api,
        echo_store,
        actor_key,
        owner_id,
        parent_channel,
        thread_id,
        channel,
        text,
        audio_transcript,
        is_audio,
        is_steer,
        attachment,
        locale,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn send_echo_message(
    api: &DiscordPreview,
    echo_store: &TranscriptEchoStore,
    actor_key: &str,
    owner_id: Id,
    parent_channel: Id,
    thread_id: Option<Id>,
    channel: Id,
    text: &str,
    audio_transcript: Option<&AudioTranscriptResult>,
    is_audio: bool,
    is_steer: bool,
    attachment: Option<&CodeAttachment>,
    locale: Locale,
) -> Option<Id> {
    let echo_cache = echo_store.webhook_cache();
    let profile = echo_cache.get_or_fetch_owner_profile(api, owner_id);
    let owner_name = profile
        .as_ref()
        .map(|p| p.display_name.as_str())
        .unwrap_or_else(|| locale.pick("Owner", "主人"));
    let avatar_url = profile.as_ref().and_then(|p| p.avatar_url.as_deref());
    let att_slice = attachment.map(std::slice::from_ref).unwrap_or(&[]);

    // Plan A: Owner-branded Channel Webhook (`BatonBird Voice Echo`, L3 silent, zero mentions).
    if let Some(creds) = echo_cache.resolve_webhook(api, actor_key, parent_channel) {
        let username = format_webhook_echo_username(owner_name, is_audio, locale);
        let (wh_content, wh_components) = build_webhook_echo_payload(
            echo_store,
            channel,
            text,
            audio_transcript,
            is_audio,
            is_steer,
            locale,
        );
        match api.send_webhook_message(
            &creds,
            channel,
            thread_id,
            &username,
            avatar_url,
            &wh_content,
            FLAG_SUPPRESS_NOTIFICATIONS,
            &wh_components,
            att_slice,
        ) {
            WebhookSendOutcome::Sent(mid) => return Some(mid),
            WebhookSendOutcome::NotFoundOrInvalid => {
                echo_cache.invalidate_webhook(actor_key, parent_channel.get());
                let _ = crate::daemon::emit(json!({
                    "ingress_webhook_fallback": true,
                    "channel": channel.get(),
                    "reason": "webhook_invalid",
                }));
            }
            WebhookSendOutcome::Failed => {
                if let Some(att) = attachment {
                    let _ = crate::daemon::emit(json!({
                        "ingress_audio_echo_fallback": true,
                        "channel": channel.get(),
                        "bytes": att.bytes.len(),
                    }));
                    match api.send_webhook_message(
                        &creds,
                        channel,
                        thread_id,
                        &username,
                        avatar_url,
                        &wh_content,
                        FLAG_SUPPRESS_NOTIFICATIONS,
                        &wh_components,
                        &[],
                    ) {
                        WebhookSendOutcome::Sent(mid) => return Some(mid),
                        WebhookSendOutcome::NotFoundOrInvalid => {
                            echo_cache.invalidate_webhook(actor_key, parent_channel.get());
                            let _ = crate::daemon::emit(json!({
                                "ingress_webhook_fallback": true,
                                "channel": channel.get(),
                                "reason": "webhook_invalid",
                            }));
                        }
                        WebhookSendOutcome::Failed => {
                            let _ = crate::daemon::emit(json!({
                                "ingress_webhook_fallback": true,
                                "channel": channel.get(),
                                "reason": "webhook_send_failed",
                            }));
                        }
                    }
                } else {
                    let _ = crate::daemon::emit(json!({
                        "ingress_webhook_fallback": true,
                        "channel": channel.get(),
                        "reason": "webhook_send_failed",
                    }));
                }
            }
        }
    }

    // Plan B: Graceful Bot fallback with explicit Owner-attributed header.
    let fallback_content = format_owner_fallback_echo(
        owner_name,
        text,
        audio_transcript,
        is_audio,
        is_steer,
        locale,
    );
    if let Some(att) = attachment {
        if let Some(mid) = api.send_standalone_with_components_and_attachments(
            channel,
            &fallback_content,
            FLAG_SUPPRESS_NOTIFICATIONS,
            &[],
            std::slice::from_ref(att),
        ) {
            return Some(mid);
        }
        let _ = crate::daemon::emit(json!({
            "ingress_audio_echo_fallback": true,
            "channel": channel.get(),
            "bytes": att.bytes.len(),
        }));
    }
    api.send_standalone_with_components_and_attachments(
        channel,
        &fallback_content,
        FLAG_SUPPRESS_NOTIFICATIONS,
        &[],
        &[],
    )
}

fn find_client_for_target(
    ctx: &DesktopIpcContext,
    target: &ResolvedIngressTarget,
) -> Option<Arc<DiscordPreview>> {
    let key = match target {
        ResolvedIngressTarget::SoloRoute { actor_key, .. } => actor_key,
        ResolvedIngressTarget::ActiveClone { owner_bot, .. } => owner_bot,
        ResolvedIngressTarget::RemoteSoloRoute { .. }
        | ResolvedIngressTarget::RemoteClone { .. } => return None,
    };
    ctx.clients.get(key).cloned()
}

fn cleanup_temp_audio_only(audio: Option<&IngressAudioInput>) {
    if let Some(a) = audio {
        media::retain::remove_temp_media_and_sidecar(&a.temp_path);
    }
}

pub(super) struct TempAudioCleanupGuard(Option<PathBuf>);

impl TempAudioCleanupGuard {
    pub(super) fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    pub(super) fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for TempAudioCleanupGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            media::retain::remove_temp_media_and_sidecar(&path);
        }
    }
}

fn is_remote_reachable(fed: &FederationManager, node_id: &str) -> Option<FederationNodeConfig> {
    let peer = fed.node_config(node_id)?;
    if peer.trust_tier != crate::daemon_config::NodeTrustTier::SameOwner {
        return None;
    }
    if fed.tunnels.has_session(node_id) || !peer.base_url.trim().is_empty() {
        Some(peer.clone())
    } else {
        None
    }
}

fn emit_remote_offline_alert(
    ctx: &DesktopIpcContext,
    token: &IngressTokenConfig,
    node_id: &str,
    target_name: &str,
) {
    let loc = ctx.daemon.default_locale;
    let text = match loc {
        Locale::ZhCn => format!(
            "⚠️ 远端节点 `{node_id}` 当前离线或不可达，未投递至「{target_name}」（已取消转发）。"
        ),
        Locale::En => format!(
            "⚠️ Remote node `{node_id}` is offline or unreachable; voice turn for **{target_name}** was not forwarded."
        ),
    };
    emit_owner_alert(ctx, token, &text);
}

#[allow(clippy::too_many_arguments)]
fn forward_ingress_to_remote(
    ctx: &DesktopIpcContext,
    fed: &FederationManager,
    peer_cfg: &FederationNodeConfig,
    target: &ResolvedIngressTarget,
    job: &IngressDispatchJob,
    final_prompt: &str,
    audio_transcript: Option<&AudioTranscriptResult>,
) -> std::result::Result<(), &'static str> {
    let target_kind = match target {
        ResolvedIngressTarget::RemoteSoloRoute { .. } => "solo",
        ResolvedIngressTarget::RemoteClone { .. } => "clone",
        _ => return Err("not_remote"),
    };
    let is_audio = job.audio.is_some();
    let idem_key = job
        .idempotency_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&job.request_id);
    let mut payload = json!({
        "request_id": job.request_id,
        "idempotency_key": idem_key,
        "forwarded": true,
        "hop": 1,
        "source_node": fed.config.node_id,
        "target_kind": target_kind,
        "target_id": target.actor_or_clone_id(),
        "channel_id": target.channel_id(),
        "trust_domain": target.trust_domain(),
        "text": final_prompt,
        "is_audio": is_audio,
        "audio_dropped": false,
    });
    if let Some(tr) = audio_transcript {
        payload["transcript"] = json!({
            "text": tr.text,
            "provider_kind": tr.provider_kind,
            "model": tr.model,
            "duration_secs": tr.duration_secs,
            "elapsed_ms": tr.elapsed_ms,
            "truncated": tr.truncated,
        });
    }
    let mut attached_audio = false;
    if let Some(ref audio) = job.audio {
        if audio.bytes.len() <= INGRESS_FORWARD_MAX_AUDIO_BYTES {
            payload["audio"] = json!({
                "data_b64": media::base64_encode(&audio.bytes),
                "ext": audio.ext,
                "content_type": audio.content_type,
            });
            attached_audio = true;
        } else {
            payload["audio_dropped"] = json!(true);
        }
    }
    if attached_audio
        && serde_json::to_vec(&payload).map_or(usize::MAX, |v| v.len())
            > INGRESS_FORWARD_MAX_BODY_BYTES
    {
        if let Some(m) = payload.as_object_mut() {
            m.remove("audio");
        }
        payload["audio_dropped"] = json!(true);
        attached_audio = false;
    }
    let mut res = transport::send_rpc(
        fed,
        peer_cfg,
        "POST",
        PATH_CONTROL_INGRESS_FORWARD,
        &payload,
        REMOTE_INGRESS_FORWARD_TIMEOUT,
    );
    if attached_audio
        && (matches!(
            res,
            Err("tunnel_frame_too_large") | Err("federation_body_too_large")
        ) || matches!(&res, Ok(r) if r.status == 413))
    {
        if let Some(m) = payload.as_object_mut() {
            m.remove("audio");
        }
        payload["audio_dropped"] = json!(true);
        res = transport::send_rpc(
            fed,
            peer_cfg,
            "POST",
            PATH_CONTROL_INGRESS_FORWARD,
            &payload,
            REMOTE_INGRESS_FORWARD_TIMEOUT,
        );
    }
    match res {
        Ok(resp) if (200..300).contains(&resp.status) => Ok(()),
        Ok(resp) => {
            let reason = resp.body["error"].as_str().unwrap_or("remote_rejected");
            let _ = crate::daemon::emit(json!({
                "ingress_forward_failed": true,
                "request_id": job.request_id,
                "remote_node": peer_cfg.node_id,
                "status": resp.status,
                "reason": reason,
            }));
            Err("remote_rejected")
        }
        Err(err) => {
            let _ = crate::daemon::emit(json!({
                "ingress_forward_failed": true,
                "request_id": job.request_id,
                "remote_node": peer_cfg.node_id,
                "reason": err,
            }));
            let _ = ctx;
            Err(err)
        }
    }
}

pub(crate) fn is_stt_fail_open_eligible(outcome: &AudioPreprocessOutcome) -> bool {
    let AudioPreprocessOutcome::Failed { reason } = outcome else {
        return false;
    };
    if matches!(
        reason.as_str(),
        "network_error"
            | "read_failed"
            | "invalid_json"
            | "empty_transcript"
            | "concurrency_timeout"
            | "no_providers"
            | "api_key_missing"
    ) {
        return true;
    }
    if reason.starts_with("cli_") {
        return true;
    }
    reason
        .strip_prefix("http_")
        .and_then(|s| s.parse::<u16>().ok())
        .is_some_and(|code| code == 408 || code == 429 || (500..=599).contains(&code))
}

pub(super) fn format_stt_fallback_echo_notice(reason: &str, locale: Locale) -> String {
    crate::i18n::stt_fail_open_echo_subtext(reason, locale)
}

fn resolve_local_target_state_dir(
    daemon: &crate::daemon_config::ValidatedDaemon,
    target: &ResolvedIngressTarget,
) -> Option<PathBuf> {
    match target {
        ResolvedIngressTarget::SoloRoute { lane_key, .. } => {
            Some(daemon.config.state_dir.join("lanes").join(lane_key))
        }
        ResolvedIngressTarget::ActiveClone { clone_id, .. } => {
            Some(crate::daemon::clone::clone_state_dir(daemon, clone_id))
        }
        ResolvedIngressTarget::RemoteSoloRoute { .. }
        | ResolvedIngressTarget::RemoteClone { .. } => None,
    }
}

fn save_ingress_fallback_audio(
    state_dir: &Path,
    turn_id: u64,
    audio: &IngressAudioInput,
) -> std::io::Result<PathBuf> {
    let turn_dir = state_dir
        .join("attachments")
        .join(format!("turn-{turn_id}"));
    crate::platform::fs::ensure_private_dir(&turn_dir).map_err(std::io::Error::other)?;
    let filename = format!("0-{}", safe_ascii_audio_filename(audio.ext));
    let dest = turn_dir.join(filename);
    crate::platform::fs::write_private_file_atomic(&dest, &audio.bytes)?;
    Ok(dest)
}

fn build_ingress_stt_fallback_prompt(
    audio: &IngressAudioInput,
    saved_path: PathBuf,
    turn_id: u64,
    reason: &str,
    locale: Locale,
) -> String {
    let meta = AttachmentMeta {
        id: Id::new(turn_id.max(1)).expect("nonzero"),
        filename: safe_ascii_audio_filename(audio.ext),
        content_type: Some(audio.content_type.to_owned()),
        size: audio.size,
        url: String::new(),
        duration_secs: None,
        is_voice_message: true,
    };
    let item = media::PreprocessedAttachment {
        meta,
        download: Ok(saved_path),
        audio: Some(AudioPreprocessOutcome::Failed {
            reason: reason.to_owned(),
        }),
        image: None,
    };
    crate::lane_runtime::build_prompt_with_media_in("", None, &[item], locale)
}

#[allow(clippy::too_many_arguments)]
fn dispatch_local_ingress_target(
    ctx: &Arc<DesktopIpcContext>,
    echo_store: &Arc<TranscriptEchoStore>,
    target: &ResolvedIngressTarget,
    final_prompt: String,
    audio_transcript: Option<&AudioTranscriptResult>,
    is_audio: bool,
    audio_att: Option<&CodeAttachment>,
    reusable_placeholder: Option<PostedPlaceholder>,
    stt_fallback: Option<(&IngressAudioInput, &str)>,
    locale: Locale,
) -> Option<Id> {
    let synth_id = next_local_msg_id();
    let Some(api) = find_client_for_target(ctx, target) else {
        if let Some(p) = reusable_placeholder {
            cleanup_placeholder(p);
        }
        return None;
    };
    let Some(channel_id) = Id::new(target.channel_id()) else {
        if let Some(p) = reusable_placeholder {
            cleanup_placeholder(p);
        }
        return None;
    };
    let fallback_state_dir = if stt_fallback.is_some() {
        let Some(sd) = resolve_local_target_state_dir(&ctx.daemon, target) else {
            if let Some(p) = reusable_placeholder {
                cleanup_placeholder(p);
            }
            return None;
        };
        if crate::platform::fs::ensure_private_dir(&sd.join("attachments")).is_err() {
            if let Some(p) = reusable_placeholder {
                cleanup_placeholder(p);
            }
            return None;
        }
        Some(sd)
    } else {
        None
    };
    let owner_id = ctx.daemon.config.owner;
    let parent_channel_id = Id::new(target.webhook_parent_channel_id()).unwrap_or(channel_id);
    let thread_id = target.webhook_thread_id().and_then(Id::new);
    let webhook_actor_key = match target {
        ResolvedIngressTarget::SoloRoute { actor_key, .. } => actor_key.as_str(),
        ResolvedIngressTarget::ActiveClone { owner_bot, .. } => owner_bot.as_str(),
        ResolvedIngressTarget::RemoteSoloRoute { .. }
        | ResolvedIngressTarget::RemoteClone { .. } => return None,
    };
    match target {
        ResolvedIngressTarget::SoloRoute {
            lane_key,
            actor_key,
            is_desktop,
            ..
        } => {
            super::super::cockpit::mark_channel_seen(channel_id.get());
            let steer_scope = (!*is_desktop).then_some(actor_key.as_str());
            let (echo_msg_id, prompt_to_send, steered) = if let Some((audio, reason)) = stt_fallback
            {
                let echo_text = format_stt_fallback_echo_notice(reason, locale);
                let echo_msg_id = send_or_patch_echo_message(
                    &api,
                    echo_store,
                    webhook_actor_key,
                    owner_id,
                    parent_channel_id,
                    thread_id,
                    channel_id,
                    &echo_text,
                    None,
                    true,
                    false,
                    audio_att,
                    reusable_placeholder,
                    locale,
                );
                let turn_id = echo_msg_id.map(Id::get).unwrap_or(synth_id);
                let Some(sd) = fallback_state_dir.as_deref() else {
                    return echo_msg_id;
                };
                let saved_path = match save_ingress_fallback_audio(sd, turn_id, audio) {
                    Ok(p) => p,
                    Err(err) => {
                        let _ = crate::daemon::emit(json!({
                            "ingress_fallback_save_failed": true,
                            "target": actor_key,
                            "error": err.kind().to_string(),
                        }));
                        return echo_msg_id;
                    }
                };
                let model_prompt =
                    build_ingress_stt_fallback_prompt(audio, saved_path, turn_id, reason, locale);
                let steered = steer_scope.is_some_and(|scope| {
                    ctx.session_pool.has_active_turn(scope)
                        && matches!(
                            ctx.session_pool.try_steer(scope, &model_prompt, locale),
                            SteerOutcome::Steered
                        )
                });
                (echo_msg_id, model_prompt, steered)
            } else {
                let steered = steer_scope.is_some_and(|scope| {
                    ctx.session_pool.has_active_turn(scope)
                        && matches!(
                            ctx.session_pool.try_steer(scope, &final_prompt, locale),
                            SteerOutcome::Steered
                        )
                });
                let echo_msg_id = send_or_patch_echo_message(
                    &api,
                    echo_store,
                    webhook_actor_key,
                    owner_id,
                    parent_channel_id,
                    thread_id,
                    channel_id,
                    &final_prompt,
                    audio_transcript,
                    is_audio,
                    steered,
                    audio_att,
                    reusable_placeholder,
                    locale,
                );
                (echo_msg_id, final_prompt, steered)
            };
            if !steered {
                if *is_desktop {
                    let _ = enqueue_desktop_ingress(
                        ctx,
                        api,
                        target,
                        &prompt_to_send,
                        echo_msg_id.map(Id::get).unwrap_or(synth_id),
                    );
                } else if let Some(lane_ctx) = ctx.lane_contexts.get(lane_key).cloned() {
                    let tel = Arc::clone(&ctx.telemetry);
                    let guard = tel.enter_queued(lane_key);
                    let lk = lane_key.clone();
                    let _ = std::thread::Builder::new()
                        .name(format!("ingress-{actor_key}"))
                        .spawn(move || {
                            let res = execute_ingress_headless_turn(
                                &lane_ctx,
                                &tel,
                                Some(guard),
                                synth_id,
                                echo_msg_id,
                                &prompt_to_send,
                            );
                            tel.record_turn_result(&lk, res.is_ok());
                        });
                }
            }
            echo_msg_id
        }
        ResolvedIngressTarget::ActiveClone {
            clone_id,
            is_desktop_proxy,
            ..
        } => {
            let (echo_msg_id, prompt_to_send, steered) = if let Some((audio, reason)) = stt_fallback
            {
                let echo_text = format_stt_fallback_echo_notice(reason, locale);
                let echo_msg_id = send_or_patch_echo_message(
                    &api,
                    echo_store,
                    webhook_actor_key,
                    owner_id,
                    parent_channel_id,
                    thread_id,
                    channel_id,
                    &echo_text,
                    None,
                    true,
                    false,
                    audio_att,
                    reusable_placeholder,
                    locale,
                );
                let turn_id = echo_msg_id.map(Id::get).unwrap_or(synth_id);
                let Some(sd) = fallback_state_dir.as_deref() else {
                    return echo_msg_id;
                };
                let saved_path = match save_ingress_fallback_audio(sd, turn_id, audio) {
                    Ok(p) => p,
                    Err(err) => {
                        let _ = crate::daemon::emit(json!({
                            "ingress_fallback_save_failed": true,
                            "target": clone_id,
                            "error": err.kind().to_string(),
                        }));
                        return echo_msg_id;
                    }
                };
                let model_prompt =
                    build_ingress_stt_fallback_prompt(audio, saved_path, turn_id, reason, locale);
                let steered = !*is_desktop_proxy
                    && ctx.session_pool.has_active_turn(clone_id)
                    && matches!(
                        ctx.session_pool.try_steer(clone_id, &model_prompt, locale),
                        SteerOutcome::Steered
                    );
                (echo_msg_id, model_prompt, steered)
            } else {
                let steered = !*is_desktop_proxy
                    && ctx.session_pool.has_active_turn(clone_id)
                    && matches!(
                        ctx.session_pool.try_steer(clone_id, &final_prompt, locale),
                        SteerOutcome::Steered
                    );
                let echo_msg_id = send_or_patch_echo_message(
                    &api,
                    echo_store,
                    webhook_actor_key,
                    owner_id,
                    parent_channel_id,
                    thread_id,
                    channel_id,
                    &final_prompt,
                    audio_transcript,
                    is_audio,
                    steered,
                    audio_att,
                    reusable_placeholder,
                    locale,
                );
                (echo_msg_id, final_prompt, steered)
            };
            if !steered {
                if *is_desktop_proxy {
                    let _ = enqueue_desktop_ingress(
                        ctx,
                        api,
                        target,
                        &prompt_to_send,
                        echo_msg_id.map(Id::get).unwrap_or(synth_id),
                    );
                } else {
                    let d = Arc::clone(&ctx.daemon);
                    let clones = Arc::clone(&ctx.clones);
                    let conv_locks = Arc::clone(&ctx.conv_locks);
                    let overrides = Arc::clone(&ctx.overrides);
                    let model_catalog = Arc::clone(&ctx.model_catalog);
                    let session_pool = Arc::clone(&ctx.session_pool);
                    let live = Arc::clone(&ctx.live);
                    let cid = clone_id.clone();
                    let owner_id = ctx.daemon.config.owner.get();
                    let _ = std::thread::Builder::new()
                        .name(format!("ingress-{cid}"))
                        .spawn(move || {
                            let _ = crate::daemon::clone::execute_clone_turn(
                                &d,
                                &clones,
                                &api,
                                &conv_locks,
                                &overrides,
                                &model_catalog,
                                &session_pool,
                                &live,
                                &cid,
                                echo_msg_id.map(Id::get).unwrap_or(synth_id),
                                &prompt_to_send,
                                None,
                                CloneTurnNotifyMode::ExternalIngress {
                                    reply_to: echo_msg_id,
                                    owner_id,
                                },
                            );
                        });
                }
            }
            echo_msg_id
        }
        ResolvedIngressTarget::RemoteSoloRoute { .. }
        | ResolvedIngressTarget::RemoteClone { .. } => None,
    }
}

/// Handle `POST /v1/federation/control/ingress/forward` on a `same_owner` spoke node:
/// enforces single-hop loop guard, 10m idempotency, strict local target & trust-domain checks,
/// optional bounded audio magic verification + spoke-only retention, and local Owner Webhook echo.
pub(crate) fn handle_federated_ingress_forward(
    ctx: &Arc<DesktopIpcContext>,
    fed: &Arc<FederationManager>,
    peer_cfg: &FederationNodeConfig,
    sender_node: &str,
    body: &serde_json::Value,
    locale: Locale,
) -> (u16, serde_json::Value) {
    if body["forwarded"].as_bool() != Some(true) || body["hop"].as_u64() != Some(1) {
        return (400, json!({"ok": false, "error": "ingress_forward_loop"}));
    }
    let Some(req_id) = body["request_id"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 96)
    else {
        return (400, json!({"ok": false, "error": "bad_payload"}));
    };
    let Some(idem_key) = body["idempotency_key"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128)
    else {
        return (400, json!({"ok": false, "error": "bad_payload"}));
    };
    let Some(target_kind) = body["target_kind"].as_str().map(str::trim) else {
        return (400, json!({"ok": false, "error": "bad_payload"}));
    };
    let Some(target_id) = body["target_id"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 96)
    else {
        return (400, json!({"ok": false, "error": "bad_payload"}));
    };
    let Some(text) = body["text"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return (400, json!({"ok": false, "error": "bad_payload"}));
    };

    let idem_guard = match fed.ingress_forward_idempotency.claim_or_get(
        sender_node,
        idem_key,
        Instant::now(),
        Duration::from_secs(10),
    ) {
        super::auth::IdempotencyClaim::Hit(mut cached) => {
            cached["deduped"] = json!(true);
            return (200, cached);
        }
        super::auth::IdempotencyClaim::InFlightTimeout => {
            return (
                409,
                json!({"ok": false, "error": "idempotency_in_progress"}),
            );
        }
        super::auth::IdempotencyClaim::Acquired(guard) => guard,
    };

    let requested_channel_id = body["channel_id"].as_u64();
    let local_target = match target_kind {
        "solo" => ctx
            .daemon
            .routes
            .iter()
            .find(|r| {
                r.spec.mode == LaneMode::Active
                    && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                    && (r.bot.actor_key == target_id || r.spec.lane_key == target_id)
                    && requested_channel_id.is_none_or(|cid| r.spec.channel.get() == cid)
            })
            .map(|r| {
                let display_name = r
                    .bot
                    .display_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&r.bot.actor_key)
                    .to_owned();
                let is_desktop = matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. });
                ResolvedIngressTarget::SoloRoute {
                    lane_key: r.spec.lane_key.clone(),
                    actor_key: r.bot.actor_key.clone(),
                    display_name,
                    channel_id: r.spec.channel.get(),
                    trust_domain: r.spec.trust_domain.clone(),
                    is_desktop,
                }
            }),
        "clone" => ctx
            .clones
            .get(target_id)
            .filter(|c| {
                c.status == CloneStatus::Active
                    && requested_channel_id.is_none_or(|cid| c.thread_id == cid)
            })
            .map(|c| ResolvedIngressTarget::ActiveClone {
                clone_id: c.clone_id,
                owner_bot: c.owner_bot,
                display_name: c.name,
                parent_channel: c.parent_channel,
                thread_id: c.thread_id,
                trust_domain: c.trust_domain,
                is_desktop_proxy: c.desktop_actor.is_some(),
            }),
        _ => return (400, json!({"ok": false, "error": "bad_target_kind"})),
    };
    let Some(target) = local_target else {
        return (
            404,
            json!({"ok": false, "error": "ingress_target_not_found"}),
        );
    };
    if is_restricted_shared_domain(target.trust_domain())
        || !is_domain_allowed_for_node(peer_cfg, target.trust_domain())
    {
        return (
            403,
            json!({"ok": false, "error": "federation_trust_domain_denied"}),
        );
    }

    let is_audio = body["is_audio"].as_bool().unwrap_or(false);
    let audio_transcript = body.get("transcript").and_then(|tv| {
        let tr_text = tv["text"].as_str()?.trim();
        if tr_text.is_empty() {
            return None;
        }
        Some(AudioTranscriptResult {
            text: tr_text.to_owned(),
            provider_kind: tv["provider_kind"]
                .as_str()
                .unwrap_or("federated")
                .to_owned(),
            model: tv["model"].as_str().unwrap_or("remote").to_owned(),
            duration_secs: tv["duration_secs"]
                .as_u64()
                .and_then(|v| u32::try_from(v).ok()),
            elapsed_ms: tv["elapsed_ms"].as_u64().unwrap_or(0),
            cached: false,
            truncated: tv["truncated"].as_bool().unwrap_or(false),
        })
    });

    let mut audio_att: Option<CodeAttachment> = None;
    let mut retained_tmp_guard = TempAudioCleanupGuard(None);
    let mut retained_tmp: Option<(std::path::PathBuf, &'static str)> = None;
    if let Some(av) = body.get("audio").filter(|v| v.is_object()) {
        let Some(b64) = av["data_b64"].as_str().filter(|s| !s.is_empty()) else {
            return (400, json!({"ok": false, "error": "invalid_audio"}));
        };
        let Some(bytes) = media::base64_decode(b64) else {
            return (400, json!({"ok": false, "error": "invalid_audio"}));
        };
        if bytes.is_empty() || bytes.len() > INGRESS_FORWARD_MAX_AUDIO_BYTES {
            return (413, json!({"ok": false, "error": "audio_too_large"}));
        }
        let Some((mime, ext)) = super::detect_audio_magic(&bytes) else {
            return (400, json!({"ok": false, "error": "invalid_audio"}));
        };
        let attach_max = ctx
            .daemon
            .config
            .ingress
            .as_ref()
            .map(|c| c.discord_attach_max_bytes)
            .unwrap_or(crate::daemon_config::DEFAULT_INGRESS_DISCORD_ATTACH_MAX_BYTES);
        if ctx.daemon.hot_ingress_echo_audio()
            && attach_max > 0
            && (bytes.len() as u64) <= attach_max
        {
            audio_att = Some(CodeAttachment {
                filename: safe_ascii_audio_filename(ext),
                content_type: mime,
                bytes: bytes.clone(),
            });
        }
        let media_cfg = ctx.daemon.hot_media();
        let state_dir = ctx.daemon.config.state_dir.clone();
        if media_cfg.effective_retain_dir(&state_dir).is_some() {
            let safe_id: String = req_id
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                .take(64)
                .collect();
            let file_id = if safe_id.is_empty() {
                format!("fwd-{}", next_local_msg_id())
            } else {
                safe_id
            };
            if let Ok(tp) = super::safe_temp_audio_path(&state_dir, &file_id, ext)
                && crate::platform::fs::write_private_file_atomic(&tp, &bytes).is_ok()
            {
                retained_tmp_guard = TempAudioCleanupGuard::new(tp.clone());
                retained_tmp = Some((tp, ext));
            }
        }
    }

    let actor_label = target.actor_or_clone_id().to_owned();
    let echo_store = fed.echo_store();
    let echo_msg_id = dispatch_local_ingress_target(
        ctx,
        &echo_store,
        &target,
        text.to_owned(),
        audio_transcript.as_ref(),
        is_audio,
        audio_att.as_ref(),
        None,
        None,
        locale,
    );
    if let Some((tp, _)) = retained_tmp {
        retained_tmp_guard.disarm();
        media::retain::retain_and_cleanup_temp_async(
            ctx.daemon.hot_media(),
            ctx.daemon.config.state_dir.clone(),
            "ingress",
            actor_label.clone(),
            req_id.to_owned(),
            tp,
            audio_transcript,
        );
    }
    let resp = json!({
        "ok": true,
        "request_id": req_id,
        "target": actor_label,
        "echo_message_id": echo_msg_id.map(|id| id.get().to_string()),
        "deduped": false,
    });
    idem_guard.complete(resp.clone(), Instant::now());
    let _ = crate::daemon::emit(json!({
        "ingress_forwarded_received": true,
        "request_id": req_id,
        "from_node": sender_node,
        "target": actor_label,
        "is_audio": is_audio,
        "has_audio": audio_att.is_some(),
        "audio_dropped": body["audio_dropped"].as_bool().unwrap_or(false),
    }));
    (200, resp)
}

fn emit_owner_alert(ctx: &DesktopIpcContext, token: &IngressTokenConfig, text: &str) {
    let Some(def) = resolve_default_target(&ctx.daemon, token) else {
        return;
    };
    let Some(api) = find_client_for_target(ctx, &def) else {
        return;
    };
    let Some(ch) = Id::new(def.channel_id()) else {
        return;
    };
    let owner = ctx.daemon.config.owner.get();
    let msg = format!("{text}\n-# <@{owner}>");
    let _ = api.send_standalone_segment_with_mentions(ch, &msg, 0, &[owner], &[]);
}

pub(crate) fn emit_soft_warn_alert(
    ctx: &DesktopIpcContext,
    token: &IngressTokenConfig,
    w: &SoftWarnInfo,
) {
    let loc = ctx.daemon.default_locale;
    let mb_used = (w.bytes_used as f64) / (1024.0 * 1024.0);
    let mb_max = (w.max_bytes as f64) / (1024.0 * 1024.0);
    let text = match loc {
        Locale::ZhCn => format!(
            "⚠️ 外部语音入口令牌 `{}` 今日额度已达 **{}%**（{} / {} 轮，{:.1} / {:.1} MiB）。达到 100% 将自动熔断。",
            w.token_id, w.percent, w.turns_used, w.max_turns, mb_used, mb_max
        ),
        Locale::En => format!(
            "⚠️ External voice ingress token `{}` reached **{}%** of its daily budget ({} / {} turns, {:.1} / {:.1} MiB). Requests halt at 100%.",
            w.token_id, w.percent, w.turns_used, w.max_turns, mb_used, mb_max
        ),
    };
    emit_owner_alert(ctx, token, &text);
}

pub(crate) fn emit_auth_burst_alert(ctx: &DesktopIpcContext, count: u32) {
    let Some(first_tok) = ctx
        .daemon
        .config
        .ingress
        .as_ref()
        .and_then(|c| c.tokens.first())
    else {
        return;
    };
    let loc = ctx.daemon.default_locale;
    let text = match loc {
        Locale::ZhCn => format!(
            "🚨 外部语音入口检测到连续 **{count}** 次 `401` 鉴权失败，请检查令牌配置或公网边缘限流规则。"
        ),
        Locale::En => format!(
            "🚨 External voice ingress observed **{count}** consecutive `401` authentication failures. Check token config and edge rate limits."
        ),
    };
    emit_owner_alert(ctx, first_tok, &text);
}

fn emit_domain_denied_alert(
    ctx: &DesktopIpcContext,
    token: &IngressTokenConfig,
    target_name: &str,
) {
    let loc = ctx.daemon.default_locale;
    let text = match loc {
        Locale::ZhCn => format!(
            "⚠️ 语音路由已拦截：当前令牌 `{}` 无权向「{target_name}」投递指令（域隔离策略）。",
            token.id
        ),
        Locale::En => format!(
            "⚠️ Voice route blocked: token `{}` is not permitted to reach **{target_name}** (trust-domain isolation).",
            token.id
        ),
    };
    emit_owner_alert(ctx, token, &text);
}

fn enqueue_desktop_ingress(
    ctx: &DesktopIpcContext,
    api: Arc<DiscordPreview>,
    target: &ResolvedIngressTarget,
    prompt: &str,
    echo_msg_id: u64,
) -> crate::lane_runtime::Result<()> {
    let Some(hub) = ctx.hub.as_ref() else {
        return Err("desktop_hub_unavailable");
    };
    let owner = ctx.daemon.config.owner.get();
    let guild = ctx.daemon.config.guild.get();
    let (bot, lane_key, channel, transcript_path, workspace_root, delay) = match target {
        ResolvedIngressTarget::SoloRoute {
            lane_key,
            actor_key,
            channel_id,
            ..
        } => {
            let route = ctx
                .daemon
                .routes
                .iter()
                .find(|r| r.spec.lane_key == *lane_key)
                .ok_or("desktop_route_not_found")?;
            let (tp, ws, d) = match &route.spec.runtime {
                DaemonRuntimeSpec::DesktopPull {
                    transcript_path,
                    workspace_root,
                    offline_notice_delay_secs,
                    ..
                } => (
                    crate::daemon::overrides::effective_route_desktop_transcript_path(
                        route,
                        ctx.overrides.get(&route.spec.lane_key).as_ref(),
                    )
                    .or_else(|| transcript_path.clone()),
                    workspace_root.clone(),
                    offline_notice_delay_secs
                        .map(Duration::from_secs)
                        .unwrap_or(DEFAULT_OFFLINE_NOTICE_DELAY),
                ),
                _ => return Err("runtime_unsupported"),
            };
            (actor_key.clone(), lane_key.clone(), *channel_id, tp, ws, d)
        }
        ResolvedIngressTarget::ActiveClone {
            clone_id,
            thread_id,
            ..
        } => {
            let rec = ctx.clones.get(clone_id).ok_or("clone_not_found")?;
            let actor = rec
                .desktop_actor
                .clone()
                .unwrap_or_else(|| clone_id.clone());
            (
                actor,
                clone_id.clone(),
                *thread_id,
                rec.desktop_transcript_path.clone(),
                Some(rec.cwd.clone()),
                DEFAULT_OFFLINE_NOTICE_DELAY,
            )
        }
        ResolvedIngressTarget::RemoteSoloRoute { .. }
        | ResolvedIngressTarget::RemoteClone { .. } => {
            return Err("remote_target_unsupported");
        }
    };
    let item = DesktopQueueItem {
        seq: 0,
        bot,
        lane_key,
        guild,
        channel,
        channel_alias: Some("solo".to_owned()),
        msg_id: echo_msg_id,
        sender_id: owner,
        sender_label: "owner".to_owned(),
        sender_is_bot: false,
        sender_actor: None,
        content: prompt.to_owned(),
        prompt: prompt.to_owned(),
        reference_id: None,
        received_epoch: now_epoch_secs(),
        is_collab: false,
        deliver_to_home: false,
        one_way_wakeup: false,
        hop: 0,
        effective_max_hops: 0,
        chain_root: echo_msg_id,
        trace_channel: channel,
        trace_card_id: None,
        offline_notified: false,
        ping_owner_on_reply: true,
    };
    hub.enqueue_inbound(item, api, transcript_path, workspace_root, None, delay)
        .map(|_| ())
}

fn build_audio_code_attachment_for_echo(
    ctx: &DesktopIpcContext,
    audio: &IngressAudioInput,
    force_attach_within_limit: bool,
) -> Option<CodeAttachment> {
    if !force_attach_within_limit && !ctx.daemon.hot_ingress_echo_audio() {
        return None;
    }
    let max_bytes = ctx
        .daemon
        .config
        .ingress
        .as_ref()
        .map(|c| c.discord_attach_max_bytes)
        .unwrap_or(crate::daemon_config::DEFAULT_INGRESS_DISCORD_ATTACH_MAX_BYTES);
    if max_bytes == 0 || audio.size > max_bytes || audio.bytes.is_empty() {
        return None;
    }
    Some(CodeAttachment {
        filename: safe_ascii_audio_filename(audio.ext),
        content_type: audio.content_type,
        bytes: audio.bytes.clone(),
    })
}

pub(crate) fn build_audio_code_attachment(
    ctx: &DesktopIpcContext,
    audio: &IngressAudioInput,
) -> Option<CodeAttachment> {
    build_audio_code_attachment_for_echo(ctx, audio, false)
}

/// Process a single accepted ingress job; invokes `on_route_resolved` as soon as the final
/// destination is known (supporting the `wait_route_ms` fast-path response).
pub(crate) fn process_ingress_job(
    ctx: &Arc<DesktopIpcContext>,
    echo_store: &Arc<TranscriptEchoStore>,
    job: IngressDispatchJob,
    on_route_resolved: impl FnOnce(Option<ResolvedIngressTarget>, &'static str, bool),
) {
    let locale = ctx.daemon.default_locale;
    let media_cfg = ctx.daemon.hot_media();
    let state_dir = ctx.daemon.config.state_dir.clone();
    let mut temp_guard = TempAudioCleanupGuard(job.audio.as_ref().map(|a| a.temp_path.clone()));

    if let Some(ref w) = job.soft_warn {
        emit_soft_warn_alert(ctx, &job.token, w);
    }

    // 1. Resolve text via STT (for audio) or direct text payload.
    let remote_nodes = ctx
        .federation
        .as_deref()
        .map(|f| f.topology.same_owner_snapshots())
        .unwrap_or_default();
    let aliases = ctx.daemon.hot_ingress_aliases();
    let (screen_target_opt, screen_diag) = match job.screen_header.as_deref() {
        Some(hdr) => resolve_screen_header_with_remotes_diag(
            &ctx.daemon,
            &ctx.clones,
            &remote_nodes,
            &aliases,
            &job.channel_names,
            &job.token,
            hdr,
        ),
        None => (
            None,
            ScreenHeaderDiag::absent(count_allowed_remote_clones(&remote_nodes, &job.token)),
        ),
    };
    let screen_is_remote = job.explicit_target.is_none()
        && (screen_target_opt
            .as_ref()
            .is_some_and(|t| t.remote_node_id().is_some())
            || screen_diag.hdr_remote_hint);
    let target_is_remote = job
        .pre_resolved
        .as_ref()
        .is_some_and(|(t, _, _)| t.remote_node_id().is_some())
        || screen_is_remote;
    let mut audio_transcript: Option<AudioTranscriptResult> = None;
    let mut placeholder_handle: Option<VoicePlaceholderHandle> = None;
    let raw_text = if let Some(ref audio) = job.audio {
        if !media_cfg.audio.enabled {
            let _ = crate::daemon::emit(json!({
                "ingress_stt_failed": true,
                "request_id": job.request_id,
                "reason": "media_audio_disabled",
            }));
            on_route_resolved(None, "stt_disabled", false);
            let notice = match locale {
                Locale::ZhCn => "⚠️ 外部语音入口已收到音频，但本机未开启 `media.audio` 转写服务。",
                Locale::En => {
                    "⚠️ External voice ingress received audio, but `media.audio` transcription is disabled."
                }
            };
            emit_owner_alert(ctx, &job.token, notice);
            if target_is_remote {
                cleanup_temp_audio_only(job.audio.as_ref());
            } else {
                temp_guard.disarm();
                media::retain::retain_and_cleanup_temp_async(
                    media_cfg,
                    state_dir,
                    "ingress",
                    job.token.default_target.clone(),
                    job.request_id,
                    audio.temp_path.clone(),
                    None,
                );
            }
            return;
        }
        if let Some(anchor) = job.placeholder_anchor.clone() {
            placeholder_handle =
                VoicePlaceholderHandle::spawn(&job.request_id, ctx, echo_store, anchor, locale);
        }
        let meta = AttachmentMeta {
            id: Id::new(next_local_msg_id().max(1)).expect("nonzero"),
            filename: audio.filename.clone(),
            content_type: Some(audio.content_type.to_owned()),
            size: audio.size,
            url: String::new(),
            duration_secs: None,
            is_voice_message: true,
        };
        match media::transcribe_audio_file(&media_cfg, &state_dir, &audio.temp_path, &meta) {
            AudioPreprocessOutcome::Transcribed(res) => {
                let text = res.text.clone();
                audio_transcript = Some(res);
                text
            }
            stt_outcome @ (AudioPreprocessOutcome::Failed { .. }
            | AudioPreprocessOutcome::Skipped { .. }) => {
                let reason = match &stt_outcome {
                    AudioPreprocessOutcome::Failed { reason }
                    | AudioPreprocessOutcome::Skipped { reason } => reason.clone(),
                    AudioPreprocessOutcome::Transcribed(_) => unreachable!(),
                };
                if !target_is_remote && is_stt_fail_open_eligible(&stt_outcome) {
                    let local_target = if let Some((t, src, in_target)) = job.pre_resolved.clone() {
                        (t.remote_node_id().is_none()).then_some((t, src, in_target))
                    } else if let Some(t) = screen_target_opt.clone() {
                        (t.remote_node_id().is_none()).then_some((t, "screen_header", true))
                    } else if job.explicit_target.is_none() {
                        resolve_default_target(&ctx.daemon, &job.token)
                            .filter(|t| t.remote_node_id().is_none())
                            .map(|t| (t, "default", false))
                    } else {
                        None
                    };
                    if let Some((target, route_source, in_target_channel)) = local_target
                        && target.remote_node_id().is_none()
                        && let Some(target_sd) =
                            resolve_local_target_state_dir(&ctx.daemon, &target)
                        && crate::platform::fs::ensure_private_dir(&target_sd.join("attachments"))
                            .is_ok()
                    {
                        let _ = crate::daemon::emit(json!({
                            "ingress_stt_failed": true,
                            "request_id": job.request_id,
                            "reason": reason,
                            "stt_fallback": true,
                        }));
                        on_route_resolved(Some(target.clone()), route_source, in_target_channel);
                        let posted_placeholder =
                            placeholder_handle.take().and_then(|ph| ph.take_or_cancel());
                        let reusable_placeholder = match posted_placeholder {
                            Some(p) if p.target_channel_id == target.channel_id() => Some(p),
                            Some(p) => {
                                cleanup_placeholder(p);
                                None
                            }
                            None => None,
                        };
                        let actor_label = target.actor_or_clone_id().to_owned();
                        crate::daemon::telemetry::record_ingress_accepted();
                        crate::daemon::telemetry::record_stt_fail_open();
                        let _ = crate::daemon::emit(json!({
                            "ingress_accepted": true,
                            "request_id": job.request_id,
                            "token_id": job.token.id,
                            "kind": "voice",
                            "bytes": audio.size,
                            "route_source": route_source,
                            "in_target_channel": in_target_channel,
                            "target": actor_label,
                            "stt_fallback": true,
                            "stt_fallback_reason": reason,
                            "hdr_present": screen_diag.hdr_present,
                            "hdr_lines": screen_diag.hdr_lines,
                            "hdr_thread": screen_diag.hdr_thread,
                            "hdr_hit": screen_diag.hdr_hit,
                            "remote_clones_seen": screen_diag.remote_clones_seen,
                            "elapsed_ms": job.started.elapsed().as_millis() as u64,
                        }));
                        let audio_att = build_audio_code_attachment_for_echo(ctx, audio, true);
                        let _ = dispatch_local_ingress_target(
                            ctx,
                            echo_store,
                            &target,
                            String::new(),
                            None,
                            true,
                            audio_att.as_ref(),
                            reusable_placeholder,
                            Some((audio, &reason)),
                            locale,
                        );
                        temp_guard.disarm();
                        media::retain::retain_and_cleanup_temp_async(
                            media_cfg,
                            state_dir,
                            "ingress",
                            actor_label,
                            job.request_id,
                            audio.temp_path.clone(),
                            None,
                        );
                        return;
                    }
                }
                if let Some(ph) = placeholder_handle.take()
                    && let Some(posted) = ph.take_or_cancel()
                {
                    cleanup_placeholder(posted);
                }
                let _ = crate::daemon::emit(json!({
                    "ingress_stt_failed": true,
                    "request_id": job.request_id,
                    "reason": reason,
                    "stt_fallback": false,
                }));
                on_route_resolved(None, "stt_failed", false);
                let notice = crate::i18n::stt_fail_closed_owner_alert(&reason, locale);
                emit_owner_alert(ctx, &job.token, &notice);
                if target_is_remote {
                    cleanup_temp_audio_only(job.audio.as_ref());
                } else {
                    temp_guard.disarm();
                    media::retain::retain_and_cleanup_temp_async(
                        media_cfg,
                        state_dir,
                        "ingress",
                        job.token.default_target.clone(),
                        job.request_id,
                        audio.temp_path.clone(),
                        None,
                    );
                }
                return;
            }
        }
    } else {
        job.direct_text.clone().unwrap_or_default()
    };

    // 2. Finalize routing.
    let (target, route_source, in_target_channel, final_prompt) =
        if let Some((t, src, in_target)) = job.pre_resolved.clone() {
            (t, src, in_target, raw_text.trim().to_owned())
        } else {
            match resolve_ingress_route_with_remotes(
                &ctx.daemon,
                &ctx.clones,
                &remote_nodes,
                &aliases,
                &job.channel_names,
                &job.token,
                job.explicit_target.as_deref(),
                job.screen_header.as_deref(),
                Some(&raw_text),
            ) {
                Some(RouteResolution::Matched {
                    target,
                    route_source,
                    stripped_text,
                    in_target_channel,
                }) => {
                    let body = stripped_text.unwrap_or_else(|| raw_text.trim().to_owned());
                    (target, route_source, in_target_channel, body)
                }
                Some(RouteResolution::DomainDenied {
                    target_name,
                    target_domain,
                }) => {
                    if let Some(ph) = placeholder_handle.take()
                        && let Some(posted) = ph.take_or_cancel()
                    {
                        cleanup_placeholder(posted);
                    }
                    let _ = crate::daemon::emit(json!({
                        "ingress_route_denied": true,
                        "request_id": job.request_id,
                        "token_id": job.token.id,
                        "target_domain": target_domain,
                    }));
                    on_route_resolved(None, "domain_denied", false);
                    emit_domain_denied_alert(ctx, &job.token, &target_name);
                    cleanup_temp_audio_only(job.audio.as_ref());
                    return;
                }
                Some(RouteResolution::ExplicitForbidden) | None => {
                    if let Some(ph) = placeholder_handle.take()
                        && let Some(posted) = ph.take_or_cancel()
                    {
                        cleanup_placeholder(posted);
                    }
                    on_route_resolved(None, "forbidden", false);
                    cleanup_temp_audio_only(job.audio.as_ref());
                    return;
                }
            }
        };

    // Remote federated target: verify reachability before resolving `202`, forward over
    // existing `same_owner` Reverse-WSS tunnel, and NEVER retain remote audio in Hub's
    // personal archive directory.
    if let Some(remote_node_id) = target.remote_node_id().map(str::to_owned) {
        if let Some(ph) = placeholder_handle.take()
            && let Some(posted) = ph.take_or_cancel()
        {
            cleanup_placeholder(posted);
        }
        let Some(fed) = ctx.federation.as_deref() else {
            on_route_resolved(None, "remote_offline", false);
            emit_remote_offline_alert(ctx, &job.token, &remote_node_id, target.display_name());
            cleanup_temp_audio_only(job.audio.as_ref());
            return;
        };
        let Some(peer_cfg) = is_remote_reachable(fed, &remote_node_id) else {
            let _ = crate::daemon::emit(json!({
                "ingress_forward_failed": true,
                "request_id": job.request_id,
                "remote_node": remote_node_id,
                "reason": "remote_offline",
            }));
            on_route_resolved(None, "remote_offline", false);
            emit_remote_offline_alert(ctx, &job.token, &remote_node_id, target.display_name());
            cleanup_temp_audio_only(job.audio.as_ref());
            return;
        };
        on_route_resolved(Some(target.clone()), route_source, in_target_channel);
        let is_audio = job.audio.is_some();
        let audio_bytes_len = job.audio.as_ref().map(|a| a.size).unwrap_or(0);
        crate::daemon::telemetry::record_ingress_accepted();
        let _ = crate::daemon::emit(json!({
            "ingress_accepted": true,
            "request_id": job.request_id,
            "token_id": job.token.id,
            "kind": if is_audio { "voice" } else { "text" },
            "bytes": audio_bytes_len,
            "route_source": route_source,
            "in_target_channel": in_target_channel,
            "target": target.target_id_for_response(),
            "remote_node": remote_node_id,
            "hdr_present": screen_diag.hdr_present,
            "hdr_lines": screen_diag.hdr_lines,
            "hdr_thread": screen_diag.hdr_thread,
            "hdr_hit": screen_diag.hdr_hit,
            "remote_clones_seen": screen_diag.remote_clones_seen,
            "elapsed_ms": job.started.elapsed().as_millis() as u64,
        }));
        if forward_ingress_to_remote(
            ctx,
            fed,
            &peer_cfg,
            &target,
            &job,
            &final_prompt,
            audio_transcript.as_ref(),
        )
        .is_err()
        {
            emit_remote_offline_alert(ctx, &job.token, &remote_node_id, target.display_name());
        }
        cleanup_temp_audio_only(job.audio.as_ref());
        return;
    }

    on_route_resolved(Some(target.clone()), route_source, in_target_channel);

    // Finalize any 0.8s placeholder: reuse for in-place PATCH when staying on the same channel,
    // or DELETE immediately with zero residue on Strategy Y cross-channel redirects.
    let posted_placeholder = placeholder_handle.take().and_then(|ph| ph.take_or_cancel());
    let reusable_placeholder = match posted_placeholder {
        Some(p) if p.target_channel_id == target.channel_id() => Some(p),
        Some(p) => {
            cleanup_placeholder(p);
            None
        }
        None => None,
    };

    let is_audio = job.audio.is_some();
    let audio_bytes_len = job.audio.as_ref().map(|a| a.size).unwrap_or(0);
    let actor_label = target.actor_or_clone_id().to_owned();
    crate::daemon::telemetry::record_ingress_accepted();
    let _ = crate::daemon::emit(json!({
        "ingress_accepted": true,
        "request_id": job.request_id,
        "token_id": job.token.id,
        "kind": if is_audio { "voice" } else { "text" },
        "bytes": audio_bytes_len,
        "route_source": route_source,
        "in_target_channel": in_target_channel,
        "target": actor_label,
        "hdr_present": screen_diag.hdr_present,
        "hdr_lines": screen_diag.hdr_lines,
        "hdr_thread": screen_diag.hdr_thread,
        "hdr_hit": screen_diag.hdr_hit,
        "remote_clones_seen": screen_diag.remote_clones_seen,
        "elapsed_ms": job.started.elapsed().as_millis() as u64,
    }));

    // 3. Emit L3 silent echo (with `.m4a` if <= 9.5 MiB) and dispatch internally.
    let audio_att = job
        .audio
        .as_ref()
        .and_then(|a| build_audio_code_attachment(ctx, a));
    let _ = dispatch_local_ingress_target(
        ctx,
        echo_store,
        &target,
        final_prompt,
        audio_transcript.as_ref(),
        is_audio,
        audio_att.as_ref(),
        reusable_placeholder,
        None,
        locale,
    );

    if let Some(ref audio) = job.audio {
        temp_guard.disarm();
        media::retain::retain_and_cleanup_temp_async(
            media_cfg,
            state_dir,
            "ingress",
            actor_label,
            job.request_id,
            audio.temp_path.clone(),
            audio_transcript,
        );
    }
}

/// Remove stale temporary audio files under `<state_dir>/ingress/tmp/` older than `max_age`.
pub(crate) fn cleanup_stale_ingress_tmp(state_dir: &Path, max_age: Duration) -> usize {
    let dir = state_dir.join("ingress").join("tmp");
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return 0;
    };
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_file() {
            continue;
        }
        let stale = meta
            .modified()
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age >= max_age);
        if stale && std::fs::remove_file(&path).is_ok() {
            removed += 1;
        }
    }
    removed
}
