//! End-to-end execution for accepted External Voice Ingress requests:
//! STT -> 4-tier routing -> L3 silent Discord echo (optional `.m4a` <= 9.5 MiB with
//! graceful text-only fallback) -> direct internal dispatch (desktop auto-reply or
//! headless turn / mid-turn Steer) -> async side-channel retention & temp cleanup.
use super::{
    auth::SoftWarnInfo,
    router::{
        ResolvedIngressTarget, RouteResolution, resolve_default_target, resolve_ingress_route,
    },
};
use crate::{
    daemon::{
        clone::CloneTurnNotifyMode,
        desktop_ipc::DesktopIpcContext,
        media::{self, AudioPreprocessOutcome, AudioTranscriptResult, TranscriptEchoStore},
        peer_bus::next_local_msg_id,
        persistent_watchdog::SteerOutcome,
        turn::execute_ingress_headless_turn,
    },
    daemon_config::{DaemonRuntimeSpec, IngressTokenConfig},
    desktop_pull::{DEFAULT_OFFLINE_NOTICE_DELAY, DesktopQueueItem},
    discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
    i18n::Locale,
    lane_runtime::AttachmentMeta,
    live_trace::now_epoch_secs,
    presentation::CodeAttachment,
    preview::DiscordPreview,
};
use serde_json::json;
use std::{
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

pub(crate) struct IngressAudioInput {
    pub(crate) temp_path: PathBuf,
    pub(crate) filename: String,
    pub(crate) content_type: &'static str,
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
    pub(crate) pre_resolved: Option<(ResolvedIngressTarget, &'static str)>,
    pub(crate) soft_warn: Option<SoftWarnInfo>,
    pub(crate) started: Instant,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn send_echo_message(
    api: &DiscordPreview,
    echo_store: &TranscriptEchoStore,
    channel: Id,
    text: &str,
    audio_transcript: Option<&AudioTranscriptResult>,
    is_audio: bool,
    is_steer: bool,
    attachment: Option<&CodeAttachment>,
    locale: Locale,
) -> Option<Id> {
    let (content, components) = if is_audio
        && let Some(tr) = audio_transcript
        && let Some(pair) =
            media::build_transcript_echo_payload(echo_store, channel.get(), tr, is_steer, locale)
    {
        pair
    } else {
        let header = match (is_audio, is_steer, locale) {
            (true, true, Locale::ZhCn) => "-# 🎙️ 快捷语音（已融入当前回合）",
            (true, true, Locale::En) => "-# 🎙️ Voice ingress (steered into active turn)",
            (true, false, Locale::ZhCn) => "-# 🎙️ 快捷语音",
            (true, false, Locale::En) => "-# 🎙️ Voice ingress",
            (false, true, Locale::ZhCn) => "-# ⌨️ 快捷输入（已融入当前回合）",
            (false, true, Locale::En) => "-# ⌨️ Quick input (steered into active turn)",
            (false, false, Locale::ZhCn) => "-# ⌨️ 快捷输入",
            (false, false, Locale::En) => "-# ⌨️ Quick input",
        };
        let body: String = text.trim().chars().take(1800).collect();
        let quoted: String = body
            .lines()
            .map(|l| format!("> {l}"))
            .collect::<Vec<_>>()
            .join("\n");
        (format!("{header}\n{quoted}"), Vec::new())
    };
    if let Some(att) = attachment {
        if let Some(mid) = api.send_standalone_with_components_and_attachments(
            channel,
            &content,
            FLAG_SUPPRESS_NOTIFICATIONS,
            &components,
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
        &content,
        FLAG_SUPPRESS_NOTIFICATIONS,
        &components,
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
    };
    ctx.clients.get(key).cloned()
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

pub(crate) fn build_audio_code_attachment(
    ctx: &DesktopIpcContext,
    audio: &IngressAudioInput,
) -> Option<CodeAttachment> {
    if !ctx.daemon.hot_ingress_echo_audio() {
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
        filename: audio.filename.clone(),
        content_type: audio.content_type,
        bytes: audio.bytes.clone(),
    })
}

/// Process a single accepted ingress job; invokes `on_route_resolved` as soon as the final
/// destination is known (supporting the `wait_route_ms` fast-path response).
pub(crate) fn process_ingress_job(
    ctx: &Arc<DesktopIpcContext>,
    echo_store: &Arc<TranscriptEchoStore>,
    job: IngressDispatchJob,
    on_route_resolved: impl FnOnce(Option<ResolvedIngressTarget>, &'static str),
) {
    let locale = ctx.daemon.default_locale;
    let media_cfg = ctx.daemon.hot_media();
    let state_dir = ctx.daemon.config.state_dir.clone();

    if let Some(ref w) = job.soft_warn {
        emit_soft_warn_alert(ctx, &job.token, w);
    }

    // 1. Resolve text via STT (for audio) or direct text payload.
    let mut audio_transcript: Option<AudioTranscriptResult> = None;
    let raw_text = if let Some(ref audio) = job.audio {
        if !media_cfg.audio.enabled {
            let _ = crate::daemon::emit(json!({
                "ingress_stt_failed": true,
                "request_id": job.request_id,
                "reason": "media_audio_disabled",
            }));
            on_route_resolved(None, "stt_disabled");
            let notice = match locale {
                Locale::ZhCn => "⚠️ 外部语音入口已收到音频，但本机未开启 `media.audio` 转写服务。",
                Locale::En => {
                    "⚠️ External voice ingress received audio, but `media.audio` transcription is disabled."
                }
            };
            emit_owner_alert(ctx, &job.token, notice);
            media::retain::retain_and_cleanup_temp_async(
                media_cfg,
                state_dir,
                "ingress",
                job.token.default_target.clone(),
                job.request_id,
                audio.temp_path.clone(),
                None,
            );
            return;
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
            AudioPreprocessOutcome::Failed { reason }
            | AudioPreprocessOutcome::Skipped { reason } => {
                let _ = crate::daemon::emit(json!({
                    "ingress_stt_failed": true,
                    "request_id": job.request_id,
                    "reason": reason,
                }));
                on_route_resolved(None, "stt_failed");
                let notice = match locale {
                    Locale::ZhCn => format!("⚠️ 快捷语音转写失败（`{reason}`），未派发任务。"),
                    Locale::En => {
                        format!("⚠️ Voice ingress transcription failed (`{reason}`); turn skipped.")
                    }
                };
                emit_owner_alert(ctx, &job.token, &notice);
                media::retain::retain_and_cleanup_temp_async(
                    media_cfg,
                    state_dir,
                    "ingress",
                    job.token.default_target.clone(),
                    job.request_id,
                    audio.temp_path.clone(),
                    None,
                );
                return;
            }
        }
    } else {
        job.direct_text.clone().unwrap_or_default()
    };

    // 2. Finalize routing.
    let aliases = ctx.daemon.hot_ingress_aliases();
    let (target, route_source, final_prompt) = if let Some((t, src)) = job.pre_resolved {
        (t, src, raw_text.trim().to_owned())
    } else {
        match resolve_ingress_route(
            &ctx.daemon,
            &ctx.clones,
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
            }) => {
                let body = stripped_text.unwrap_or_else(|| raw_text.trim().to_owned());
                (target, route_source, body)
            }
            Some(RouteResolution::DomainDenied {
                target_name,
                target_domain,
            }) => {
                let _ = crate::daemon::emit(json!({
                    "ingress_route_denied": true,
                    "request_id": job.request_id,
                    "token_id": job.token.id,
                    "target_domain": target_domain,
                }));
                on_route_resolved(None, "domain_denied");
                emit_domain_denied_alert(ctx, &job.token, &target_name);
                if let Some(ref audio) = job.audio {
                    media::retain::retain_and_cleanup_temp_async(
                        media_cfg,
                        state_dir,
                        "ingress",
                        job.token.default_target.clone(),
                        job.request_id,
                        audio.temp_path.clone(),
                        audio_transcript,
                    );
                }
                return;
            }
            Some(RouteResolution::ExplicitForbidden) | None => {
                on_route_resolved(None, "forbidden");
                if let Some(ref audio) = job.audio {
                    media::retain::retain_and_cleanup_temp_async(
                        media_cfg,
                        state_dir,
                        "ingress",
                        job.token.default_target.clone(),
                        job.request_id,
                        audio.temp_path.clone(),
                        audio_transcript,
                    );
                }
                return;
            }
        }
    };

    on_route_resolved(Some(target.clone()), route_source);

    let is_audio = job.audio.is_some();
    let audio_bytes_len = job.audio.as_ref().map(|a| a.size).unwrap_or(0);
    let actor_label = target.actor_or_clone_id().to_owned();
    let _ = crate::daemon::emit(json!({
        "ingress_accepted": true,
        "request_id": job.request_id,
        "token_id": job.token.id,
        "kind": if is_audio { "voice" } else { "text" },
        "bytes": audio_bytes_len,
        "route_source": route_source,
        "target": actor_label,
        "elapsed_ms": job.started.elapsed().as_millis() as u64,
    }));

    // 3. Emit L3 silent echo (with `.m4a` if <= 9.5 MiB) and dispatch internally.
    let synth_id = next_local_msg_id();
    let Some(api) = find_client_for_target(ctx, &target) else {
        if let Some(ref audio) = job.audio {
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
        return;
    };
    let Some(channel_id) = Id::new(target.channel_id()) else {
        if let Some(ref audio) = job.audio {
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
        return;
    };
    let audio_att = job
        .audio
        .as_ref()
        .and_then(|a| build_audio_code_attachment(ctx, a));

    match &target {
        ResolvedIngressTarget::SoloRoute {
            lane_key,
            actor_key,
            is_desktop,
            ..
        } => {
            super::super::cockpit::mark_channel_seen(channel_id.get());
            let steer_scope = (!*is_desktop).then_some(actor_key.as_str());
            let steered = steer_scope.is_some_and(|scope| {
                ctx.session_pool.has_active_turn(scope)
                    && matches!(
                        ctx.session_pool.try_steer(scope, &final_prompt, locale),
                        SteerOutcome::Steered
                    )
            });
            let echo_msg_id = send_echo_message(
                &api,
                echo_store,
                channel_id,
                &final_prompt,
                audio_transcript.as_ref(),
                is_audio,
                steered,
                audio_att.as_ref(),
                locale,
            );
            if !steered {
                if *is_desktop {
                    let _ = enqueue_desktop_ingress(
                        ctx,
                        api,
                        &target,
                        &final_prompt,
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
                                &final_prompt,
                            );
                            tel.record_turn_result(&lk, res.is_ok());
                        });
                }
            }
        }
        ResolvedIngressTarget::ActiveClone {
            clone_id,
            is_desktop_proxy,
            ..
        } => {
            let steered = !*is_desktop_proxy
                && ctx.session_pool.has_active_turn(clone_id)
                && matches!(
                    ctx.session_pool.try_steer(clone_id, &final_prompt, locale),
                    SteerOutcome::Steered
                );
            let echo_msg_id = send_echo_message(
                &api,
                echo_store,
                channel_id,
                &final_prompt,
                audio_transcript.as_ref(),
                is_audio,
                steered,
                audio_att.as_ref(),
                locale,
            );
            if !steered {
                if *is_desktop_proxy {
                    let _ = enqueue_desktop_ingress(
                        ctx,
                        api,
                        &target,
                        &final_prompt,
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
                                &final_prompt,
                                None,
                                CloneTurnNotifyMode::ExternalIngress {
                                    reply_to: echo_msg_id,
                                    owner_id,
                                },
                            );
                        });
                }
            }
        }
    }

    if let Some(ref audio) = job.audio {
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
