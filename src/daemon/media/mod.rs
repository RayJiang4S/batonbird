//! Pluggable inbound media preprocessing pipeline (voice STT + zero-token image metadata).
//!
//! Zero new Rust crates, zero non-PAL OS `#[cfg]`, fail-open on STT failures so
//! inbound Discord messages are never dropped.
pub mod cli_hook;
pub mod gemini;
pub mod image_meta;
pub mod openai_compat;

use crate::{
    daemon_config::{EchoTranscriptMode, MediaAudioProviderSpec, MediaConfig, SecretRefConfig},
    i18n::Locale,
    lane_runtime::{AttachmentError, AttachmentMeta},
    preview::DiscordPreview,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fs,
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{Condvar, Mutex, OnceLock},
    time::{Duration, Instant},
};
use ureq::Agent;

pub use image_meta::{ImageAttachmentInfo, ImageDimensions};

const DEFAULT_SEMAPHORE_WAIT: Duration = Duration::from_secs(15);
const TRACE_PREVIEW_MAX_CHARS: usize = 200;
const REPLY_SUBTEXT_MAX_CHARS: usize = 1_500;
const SIDE_CACHE_SUFFIX: &str = ".transcript.json";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AudioTranscriptResult {
    pub text: String,
    pub provider_kind: String,
    pub model: String,
    pub duration_secs: Option<u32>,
    pub elapsed_ms: u64,
    pub cached: bool,
    pub truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AudioPreprocessOutcome {
    Transcribed(AudioTranscriptResult),
    Failed { reason: String },
    Skipped { reason: String },
}

#[derive(Clone, Debug)]
pub struct PreprocessedAttachment {
    pub meta: AttachmentMeta,
    pub download: std::result::Result<PathBuf, AttachmentError>,
    pub audio: Option<AudioPreprocessOutcome>,
    pub image: Option<ImageAttachmentInfo>,
}

#[derive(Clone, Debug, Default)]
pub struct MediaPreprocessBatch {
    pub items: Vec<PreprocessedAttachment>,
    pub primary_transcript: Option<String>,
    pub any_audio_attempted: bool,
}

struct MediaSemaphoreState {
    in_flight: usize,
}

pub(crate) struct MediaSemaphore {
    lock: Mutex<MediaSemaphoreState>,
    cvar: Condvar,
}

pub(crate) struct MediaSlotGuard<'a> {
    sem: &'a MediaSemaphore,
}

impl Drop for MediaSlotGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut g) = self.sem.lock.lock() {
            g.in_flight = g.in_flight.saturating_sub(1);
            self.sem.cvar.notify_one();
        }
    }
}

impl MediaSemaphore {
    pub(crate) const fn new() -> Self {
        Self {
            lock: Mutex::new(MediaSemaphoreState { in_flight: 0 }),
            cvar: Condvar::new(),
        }
    }

    pub(crate) fn acquire(&self, limit: usize, timeout: Duration) -> Option<MediaSlotGuard<'_>> {
        let cap = limit.max(1);
        let deadline = Instant::now() + timeout;
        let mut g = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        while g.in_flight >= cap {
            let rem = deadline.checked_duration_since(Instant::now())?;
            let (next, res) = self
                .cvar
                .wait_timeout(g, rem)
                .unwrap_or_else(|e| e.into_inner());
            g = next;
            if res.timed_out() && g.in_flight >= cap {
                return None;
            }
        }
        g.in_flight += 1;
        Some(MediaSlotGuard { sem: self })
    }
}

fn global_media_semaphore() -> &'static MediaSemaphore {
    static SEM: OnceLock<MediaSemaphore> = OnceLock::new();
    SEM.get_or_init(MediaSemaphore::new)
}

pub(crate) fn is_loopback_http_url(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    let Some(rest) = lower.strip_prefix("http://") else {
        return false;
    };
    let host_port = rest.split('/').next().unwrap_or("");
    host_port == "127.0.0.1"
        || host_port.starts_with("127.0.0.1:")
        || host_port == "localhost"
        || host_port.starts_with("localhost:")
        || host_port == "[::1]"
        || host_port.starts_with("[::1]:")
}

pub(crate) fn build_media_http_agent(base_url: &str, timeout: Duration) -> Agent {
    let allow_http = is_loopback_http_url(base_url);
    Agent::config_builder()
        .https_only(!allow_http)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(timeout))
        .max_response_header_size(16_384)
        .build()
        .into()
}

/// Pure-Rust RFC 4648 standard Base64 encoder (zero extra dependencies).
pub fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut i = 0usize;
    while i < input.len() {
        let b0 = input[i];
        let b1 = if i + 1 < input.len() { input[i + 1] } else { 0 };
        let b2 = if i + 2 < input.len() { input[i + 2] } else { 0 };
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if i + 1 < input.len() {
            out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if i + 2 < input.len() {
            out.push(TABLE[(b2 & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        i += 3;
    }
    out
}

pub fn resolve_provider_api_key(
    secret: Option<&SecretRefConfig>,
    env_name: Option<&str>,
) -> std::result::Result<Option<String>, String> {
    if let Some(s) = secret {
        let token = crate::platform::secrets::load_secret(&s.service, &s.account)
            .map_err(|_| "secret_unavailable".to_owned())?;
        return Ok(Some(token));
    }
    if let Some(name) = env_name.map(str::trim).filter(|s| !s.is_empty()) {
        let val = std::env::var(name).map_err(|_| "env_secret_missing".to_owned())?;
        let trimmed = val.trim();
        if trimmed.is_empty() || trimmed.bytes().any(|b| b.is_ascii_whitespace()) {
            return Err("env_secret_invalid".to_owned());
        }
        return Ok(Some(trimmed.to_owned()));
    }
    Ok(None)
}

/// Live `--check` verification that all referenced STT credentials exist without printing them.
pub fn verify_media_credentials(cfg: &MediaConfig) -> crate::lane_runtime::Result<()> {
    if !cfg.audio.enabled {
        return Ok(());
    }
    for provider in &cfg.audio.providers {
        match provider {
            MediaAudioProviderSpec::GeminiInteractions {
                api_key_secret,
                api_key_env,
                ..
            } => {
                let key = resolve_provider_api_key(api_key_secret.as_ref(), api_key_env.as_deref())
                    .map_err(|_| "media_credential_missing")?;
                if key.is_none() {
                    return Err("media_credential_missing");
                }
            }
            MediaAudioProviderSpec::OpenaiCompatible {
                base_url,
                api_key_secret,
                api_key_env,
                ..
            } => {
                let key = resolve_provider_api_key(api_key_secret.as_ref(), api_key_env.as_deref())
                    .map_err(|_| "media_credential_missing")?;
                if base_url.trim().to_ascii_lowercase().starts_with("https://") && key.is_none() {
                    return Err("media_credential_missing");
                }
            }
            MediaAudioProviderSpec::Cli { .. } => {}
        }
    }
    Ok(())
}

fn sanitize_and_clip_transcript(raw: &str, max_chars: usize) -> (String, bool) {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c == '\n' || c == '\t' || !c.is_control() {
                c
            } else {
                ' '
            }
        })
        .collect();
    let trimmed = cleaned.trim();
    let mut out = String::new();
    let mut truncated = false;
    for (count, ch) in trimmed.chars().enumerate() {
        if count >= max_chars {
            truncated = true;
            break;
        }
        out.push(ch);
    }
    (out.trim().to_owned(), truncated)
}

fn sidecar_cache_path(audio_path: &Path) -> PathBuf {
    let mut os = audio_path.as_os_str().to_os_string();
    os.push(SIDE_CACHE_SUFFIX);
    PathBuf::from(os)
}

fn load_cached_transcript(audio_path: &Path) -> Option<AudioTranscriptResult> {
    let raw = fs::read(sidecar_cache_path(audio_path)).ok()?;
    let mut res: AudioTranscriptResult = serde_json::from_slice(&raw).ok()?;
    if res.text.trim().is_empty() {
        return None;
    }
    res.cached = true;
    Some(res)
}

fn save_cached_transcript(audio_path: &Path, res: &AudioTranscriptResult) {
    let Ok(bytes) = serde_json::to_vec(res) else {
        return;
    };
    let _ = crate::platform::fs::write_private_file_atomic(&sidecar_cache_path(audio_path), &bytes);
}

#[allow(clippy::too_many_arguments)]
fn run_provider_once<FSecret>(
    provider: &MediaAudioProviderSpec,
    audio_path: &Path,
    audio_bytes: &[u8],
    meta: &AttachmentMeta,
    default_timeout: Duration,
    max_transcript_chars: usize,
    state_dir: &Path,
    resolve_secret: &FSecret,
) -> std::result::Result<(String, &'static str, String), String>
where
    FSecret:
        Fn(Option<&SecretRefConfig>, Option<&str>) -> std::result::Result<Option<String>, String>,
{
    let mime = gemini::normalize_audio_mime(meta.content_type.as_deref(), audio_path);
    match provider {
        MediaAudioProviderSpec::GeminiInteractions {
            base_url,
            model,
            api_key_secret,
            api_key_env,
            mode,
            language_codes,
            custom_vocabulary,
            diarization,
            word_timestamps,
            timeout_secs,
        } => {
            let api_key = resolve_secret(api_key_secret.as_ref(), api_key_env.as_deref())?
                .ok_or_else(|| "secret_missing".to_owned())?;
            let timeout = timeout_secs
                .map(Duration::from_secs)
                .unwrap_or(default_timeout);
            let text = gemini::transcribe_gemini(
                base_url,
                &api_key,
                model,
                audio_bytes,
                mime,
                *mode,
                language_codes,
                custom_vocabulary,
                *diarization,
                *word_timestamps,
                timeout,
            )?;
            Ok((text, "gemini_interactions", model.clone()))
        }
        MediaAudioProviderSpec::OpenaiCompatible {
            base_url,
            model,
            api_key_secret,
            api_key_env,
            language,
            prompt,
            timeout_secs,
        } => {
            let api_key = resolve_secret(api_key_secret.as_ref(), api_key_env.as_deref())?;
            let timeout = timeout_secs
                .map(Duration::from_secs)
                .unwrap_or(default_timeout);
            let text = openai_compat::transcribe_openai(
                base_url,
                api_key.as_deref(),
                model,
                &meta.filename,
                mime,
                audio_bytes,
                language.as_deref(),
                prompt.as_deref(),
                timeout,
            )?;
            Ok((text, "openai_compatible", model.clone()))
        }
        MediaAudioProviderSpec::Cli {
            command,
            args,
            timeout_secs,
        } => {
            let timeout = timeout_secs
                .map(Duration::from_secs)
                .unwrap_or(default_timeout);
            let text = cli_hook::transcribe_cli(
                command,
                args,
                audio_path,
                mime,
                max_transcript_chars,
                timeout,
                state_dir,
            )?;
            let label = command
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("cli")
                .to_owned();
            Ok((text, "cli", label))
        }
    }
}

pub(crate) fn transcribe_audio_with_runner<FRun>(
    cfg: &MediaConfig,
    audio_path: &Path,
    meta: &AttachmentMeta,
    sem: &MediaSemaphore,
    wait_timeout: Duration,
    mut run_provider: FRun,
) -> AudioPreprocessOutcome
where
    FRun: FnMut(
        &MediaAudioProviderSpec,
        &[u8],
    ) -> std::result::Result<(String, &'static str, String), String>,
{
    if !cfg.audio.enabled {
        return AudioPreprocessOutcome::Skipped {
            reason: "disabled".to_owned(),
        };
    }
    if let Some(cached) = load_cached_transcript(audio_path) {
        return AudioPreprocessOutcome::Transcribed(cached);
    }
    if meta.size > cfg.audio.max_bytes {
        return AudioPreprocessOutcome::Skipped {
            reason: "exceeds_max_bytes".to_owned(),
        };
    }
    if let Some(dur) = meta.duration_secs
        && dur > cfg.audio.max_duration_secs
    {
        return AudioPreprocessOutcome::Skipped {
            reason: "exceeds_max_duration".to_owned(),
        };
    }
    let Some(_slot) = sem.acquire(cfg.concurrency, wait_timeout) else {
        return AudioPreprocessOutcome::Failed {
            reason: "concurrency_timeout".to_owned(),
        };
    };
    let Ok(audio_bytes) = fs::read(audio_path) else {
        return AudioPreprocessOutcome::Failed {
            reason: "audio_read_failed".to_owned(),
        };
    };
    if audio_bytes.is_empty() {
        return AudioPreprocessOutcome::Skipped {
            reason: "empty_audio".to_owned(),
        };
    }
    if audio_bytes.len() as u64 > cfg.audio.max_bytes {
        return AudioPreprocessOutcome::Skipped {
            reason: "exceeds_max_bytes".to_owned(),
        };
    }
    let started = Instant::now();
    let mut last_err = "no_providers".to_owned();
    for provider in &cfg.audio.providers {
        match run_provider(provider, &audio_bytes) {
            Ok((raw_text, kind, model)) => {
                let (text, truncated) =
                    sanitize_and_clip_transcript(&raw_text, cfg.audio.max_transcript_chars);
                if text.is_empty() {
                    last_err = "empty_transcript".to_owned();
                    continue;
                }
                let res = AudioTranscriptResult {
                    text,
                    provider_kind: kind.to_owned(),
                    model,
                    duration_secs: meta.duration_secs,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                    cached: false,
                    truncated,
                };
                save_cached_transcript(audio_path, &res);
                return AudioPreprocessOutcome::Transcribed(res);
            }
            Err(err) => {
                last_err = err;
            }
        }
    }
    AudioPreprocessOutcome::Failed { reason: last_err }
}

/// Preprocess downloaded turn attachments:
/// - Always computes zero-token pure-Rust image metadata (`WxH` + `[heavy_image]`).
/// - Optionally runs ordered audio STT providers when `cfg.audio.enabled` is true.
/// - Emits sanitized JSONL audit events (`media_audio_transcribed` / `media_preprocess_failed`).
pub fn preprocess_downloaded_attachments(
    cfg: &MediaConfig,
    state_dir: &Path,
    downloaded: &[(
        AttachmentMeta,
        std::result::Result<PathBuf, AttachmentError>,
    )],
    mut on_audio_start: impl FnMut(),
) -> MediaPreprocessBatch {
    let total_images_in_turn = downloaded
        .iter()
        .filter(|(m, r)| r.is_ok() && m.is_image())
        .count();
    let has_audio_to_transcribe =
        cfg.audio.enabled && downloaded.iter().any(|(m, r)| r.is_ok() && m.is_audio());
    if has_audio_to_transcribe {
        on_audio_start();
    }

    let default_timeout = Duration::from_secs(cfg.audio.timeout_secs);
    let mut items = Vec::with_capacity(downloaded.len());
    let mut primary_transcript: Option<String> = None;

    for (meta, res) in downloaded {
        let image = match res {
            Ok(path) if meta.is_image() => Some(image_meta::inspect_image_file(
                path,
                meta,
                total_images_in_turn,
            )),
            _ => None,
        };
        let audio = match res {
            Ok(path) if meta.is_audio() && cfg.audio.enabled => {
                let outcome = transcribe_audio_with_runner(
                    cfg,
                    path,
                    meta,
                    global_media_semaphore(),
                    DEFAULT_SEMAPHORE_WAIT,
                    |provider, bytes| {
                        run_provider_once(
                            provider,
                            path,
                            bytes,
                            meta,
                            default_timeout,
                            cfg.audio.max_transcript_chars,
                            state_dir,
                            &resolve_provider_api_key,
                        )
                    },
                );
                match &outcome {
                    AudioPreprocessOutcome::Transcribed(t) => {
                        if primary_transcript.is_none() {
                            primary_transcript = Some(t.text.clone());
                        }
                        let _ = super::emit(json!({
                            "media_audio_transcribed": true,
                            "provider": t.provider_kind,
                            "model": t.model,
                            "duration_secs": t.duration_secs,
                            "elapsed_ms": t.elapsed_ms,
                            "cached": t.cached,
                            "chars": t.text.chars().count(),
                            "truncated": t.truncated,
                        }));
                    }
                    AudioPreprocessOutcome::Failed { reason } => {
                        let _ = super::emit(json!({
                            "media_preprocess_failed": true,
                            "kind": "audio",
                            "reason": reason,
                        }));
                    }
                    AudioPreprocessOutcome::Skipped { .. } => {}
                }
                Some(outcome)
            }
            _ => None,
        };
        items.push(PreprocessedAttachment {
            meta: meta.clone(),
            download: res.clone(),
            audio,
            image,
        });
    }

    MediaPreprocessBatch {
        items,
        primary_transcript,
        any_audio_attempted: has_audio_to_transcribe,
    }
}

fn collapse_and_clip(raw: &str, max_chars: usize) -> String {
    let flat = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = flat.chars();
    let taken: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{taken}…")
    } else {
        taken
    }
}

pub fn transcribing_status_text(locale: Locale) -> String {
    locale
        .pick("🎙️ Transcribing voice…", "🎙️ 正在转写语音…")
        .to_owned()
}

pub fn format_trace_transcript_preview(text: &str, locale: Locale) -> String {
    let clipped = collapse_and_clip(text, TRACE_PREVIEW_MAX_CHARS);
    match locale {
        Locale::En => format!("🎙️ {clipped}"),
        Locale::ZhCn => format!("🎙️ {clipped}"),
    }
}

pub fn format_trace_transcript_header_note(text: &str, locale: Locale) -> String {
    let clipped = collapse_and_clip(text, TRACE_PREVIEW_MAX_CHARS);
    match locale {
        Locale::En => format!("-# 🎙️ {clipped}"),
        Locale::ZhCn => format!("-# 🎙️ {clipped}"),
    }
}

pub fn format_reply_subtext_echo(text: &str, locale: Locale) -> String {
    let clipped = collapse_and_clip(text, REPLY_SUBTEXT_MAX_CHARS);
    match locale {
        Locale::En => format!("-# 🎙️ {clipped}"),
        Locale::ZhCn => format!("-# 🎙️ {clipped}"),
    }
}

/// Emit an L3 silent subtext echo (`flags: 4096`) when `echo_transcript == ReplySubtext`.
pub fn emit_reply_subtext_echo_if_needed(
    api: &DiscordPreview,
    channel: Id,
    reply_to: Id,
    mode: EchoTranscriptMode,
    primary_transcript: Option<&str>,
    locale: Locale,
) {
    if mode != EchoTranscriptMode::ReplySubtext {
        return;
    }
    let Some(text) = primary_transcript.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    let line = format_reply_subtext_echo(text, locale);
    let _ = api.send_reply_segment(
        channel,
        reply_to,
        &line,
        crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
        false,
        &[],
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_config::{GeminiTranscribeMode, MediaAudioConfig};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    fn mk_audio_meta(name: &str, size: u64, dur: Option<u32>) -> AttachmentMeta {
        AttachmentMeta {
            id: Id::new(10).unwrap(),
            filename: name.to_owned(),
            content_type: Some("audio/ogg; codecs=opus".to_owned()),
            size,
            url: "https://cdn.discordapp.com/attachments/1/2/voice-message.ogg".to_owned(),
            duration_secs: dur,
            is_voice_message: true,
        }
    }

    fn mk_cfg(enabled: bool, providers: Vec<MediaAudioProviderSpec>) -> MediaConfig {
        MediaConfig {
            concurrency: 2,
            audio: MediaAudioConfig {
                enabled,
                echo_transcript: EchoTranscriptMode::Trace,
                max_bytes: 1024,
                max_duration_secs: 60,
                timeout_secs: 10,
                max_transcript_chars: 12,
                providers,
            },
        }
    }

    #[test]
    fn base64_encode_matches_rfc4648_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foob"), "Zm9vYg==");
        assert_eq!(base64_encode(b"fooba"), "Zm9vYmE=");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn semaphore_bounds_concurrency_and_queues_cleanly() {
        let sem = Arc::new(MediaSemaphore::new());
        let active = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..5 {
            let s = Arc::clone(&sem);
            let a = Arc::clone(&active);
            let m = Arc::clone(&max_seen);
            handles.push(std::thread::spawn(move || {
                let _guard = s.acquire(2, Duration::from_secs(5)).unwrap();
                let cur = a.fetch_add(1, Ordering::SeqCst) + 1;
                m.fetch_max(cur, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(30));
                a.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert!(max_seen.load(Ordering::SeqCst) <= 2);
    }

    #[test]
    fn audio_fallback_cache_limits_and_fail_open_work() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-media-mod-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let audio = dir.join("voice.ogg");
        fs::write(&audio, b"OggS123456").unwrap();

        let p1 = MediaAudioProviderSpec::GeminiInteractions {
            base_url: "https://generativelanguage.googleapis.com".to_owned(),
            model: "gemini-3.5-transcribe".to_owned(),
            api_key_secret: None,
            api_key_env: Some("TEST_KEY".to_owned()),
            mode: GeminiTranscribeMode::Smart,
            language_codes: vec![],
            custom_vocabulary: vec![],
            diarization: false,
            word_timestamps: false,
            timeout_secs: None,
        };
        let p2 = MediaAudioProviderSpec::OpenaiCompatible {
            base_url: "https://api.openai.com/v1".to_owned(),
            model: "gpt-4o-transcribe".to_owned(),
            api_key_secret: None,
            api_key_env: Some("TEST_OAI".to_owned()),
            language: None,
            prompt: None,
            timeout_secs: None,
        };
        let cfg = mk_cfg(true, vec![p1.clone(), p2.clone()]);
        let sem = MediaSemaphore::new();

        // Limits skip before calling any provider.
        let mut called = 0usize;
        let skip_bytes = transcribe_audio_with_runner(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 2048, Some(10)),
            &sem,
            Duration::from_secs(1),
            |_, _| {
                called += 1;
                Ok(("x".to_owned(), "g", "m".to_owned()))
            },
        );
        assert!(matches!(skip_bytes, AudioPreprocessOutcome::Skipped { .. }));
        let skip_dur = transcribe_audio_with_runner(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(90)),
            &sem,
            Duration::from_secs(1),
            |_, _| {
                called += 1;
                Ok(("x".to_owned(), "g", "m".to_owned()))
            },
        );
        assert!(matches!(skip_dur, AudioPreprocessOutcome::Skipped { .. }));
        assert_eq!(called, 0);

        // Provider 1 fails -> Provider 2 succeeds + truncates + writes sidecar cache.
        let mut attempts = 0usize;
        let ok = transcribe_audio_with_runner(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(12)),
            &sem,
            Duration::from_secs(1),
            |p, _| {
                attempts += 1;
                match p {
                    MediaAudioProviderSpec::GeminiInteractions { .. } => Err("http_429".to_owned()),
                    MediaAudioProviderSpec::OpenaiCompatible { .. } => Ok((
                        "hello\x07world-truncated".to_owned(),
                        "openai_compatible",
                        "gpt-4o-transcribe".to_owned(),
                    )),
                    MediaAudioProviderSpec::Cli { .. } => unreachable!(),
                }
            },
        );
        assert_eq!(attempts, 2);
        match ok {
            AudioPreprocessOutcome::Transcribed(t) => {
                assert_eq!(t.provider_kind, "openai_compatible");
                assert_eq!(t.text, "hello world-");
                assert!(t.truncated);
                assert!(!t.cached);
            }
            other => panic!("unexpected {other:?}"),
        }

        // Second call hits `.transcript.json` cache with 0 provider calls.
        let mut cached_calls = 0usize;
        let hit = transcribe_audio_with_runner(
            &cfg,
            &audio,
            &mk_audio_meta("voice.ogg", 10, Some(12)),
            &sem,
            Duration::from_secs(1),
            |_, _| {
                cached_calls += 1;
                Err("should_not_run".to_owned())
            },
        );
        assert_eq!(cached_calls, 0);
        assert!(matches!(
            hit,
            AudioPreprocessOutcome::Transcribed(ref t) if t.cached && t.text == "hello world-"
        ));

        // All providers fail on an uncached file -> fail-open Failed.
        let audio2 = dir.join("voice2.ogg");
        fs::write(&audio2, b"OggS99").unwrap();
        let failed = transcribe_audio_with_runner(
            &cfg,
            &audio2,
            &mk_audio_meta("voice2.ogg", 6, Some(5)),
            &sem,
            Duration::from_secs(1),
            |_, _| Err("network_error".to_owned()),
        );
        assert_eq!(
            failed,
            AudioPreprocessOutcome::Failed {
                reason: "network_error".to_owned()
            }
        );

        assert!(!is_loopback_http_url("https://api.openai.com/v1"));
        assert!(!is_loopback_http_url("http://example.com/v1"));
        assert!(is_loopback_http_url("http://127.0.0.1:8080/v1"));
        assert!(is_loopback_http_url("http://localhost:11434/v1"));
        assert!(is_loopback_http_url("http://[::1]:9000/v1"));
        let _ = fs::remove_dir_all(&dir);
    }
}
