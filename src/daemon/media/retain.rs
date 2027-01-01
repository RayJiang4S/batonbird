//! Optional, non-blocking side-channel media retention (`media.retain_media` / `media.retain_dir`).
//!
//! Keeps BatonBird strictly mechanism-only (local disk retention without cloud sync or policy):
//! - Disabled by default (existing 20-turn / 256 MiB rolling attachment cleanup stays intact).
//! - Verifies mounted external volume roots (e.g. macOS `/Volumes/<VolName>`) BEFORE creating any
//!   directory so an unmounted drive never creates shadow folders on the boot volume.
//! - Uses same-filesystem hard links (`0` extra space) with atomic `0600` stream-copy fallback.
use super::{AudioTranscriptResult, MediaSemaphore};
use crate::{daemon_config::MediaConfig, lane_runtime::Result};
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::OnceLock,
    thread,
    time::Duration,
};

const RETAIN_MAX_CONCURRENCY: usize = 4;
const RETAIN_SEMAPHORE_WAIT: Duration = Duration::from_secs(30);

fn retain_semaphore() -> &'static MediaSemaphore {
    static SEM: OnceLock<MediaSemaphore> = OnceLock::new();
    SEM.get_or_init(MediaSemaphore::new)
}

fn sanitize_segment(raw: &str, max_len: usize, fallback: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(max_len)
        .collect();
    if cleaned.is_empty() {
        fallback.to_owned()
    } else {
        cleaned
    }
}

fn safe_extension(path: &Path, fallback: &str) -> String {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    let cleaned: String = ext
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(10)
        .collect();
    if cleaned.is_empty() {
        fallback.to_owned()
    } else {
        cleaned
    }
}

fn utc_date_from_epoch_secs(epoch_secs: i64) -> String {
    let rfc = crate::daemon::wake::format_utc_rfc3339(epoch_secs);
    rfc.get(..10).unwrap_or("1970-01-01").to_owned()
}

fn build_retained_path(
    root: &Path,
    epoch_ms: u128,
    source: &str,
    actor: &str,
    item_id: &str,
    src_path: &Path,
) -> PathBuf {
    let epoch_secs = (epoch_ms / 1000) as i64;
    let day = utc_date_from_epoch_secs(epoch_secs);
    let safe_source = sanitize_segment(source, 24, "media");
    let safe_actor = sanitize_segment(actor, 48, "actor");
    let safe_id = sanitize_segment(item_id, 48, "item");
    let ext = safe_extension(src_path, "bin");
    root.join(day).join(format!(
        "{epoch_ms}-{safe_source}-{safe_actor}-{safe_id}.{ext}"
    ))
}

fn transcript_sidecar_path(media_path: &Path) -> PathBuf {
    let mut os = media_path.as_os_str().to_os_string();
    os.push(".transcript.json");
    PathBuf::from(os)
}

/// Synchronously retain a media file into `<retain_dir>/<YYYY-MM-DD>/<ts>-<source>-<actor>-<id>.<ext>`.
/// Returns `Ok(None)` when retention is disabled.
pub fn retain_media_sync(
    cfg: &MediaConfig,
    state_dir: &Path,
    source: &str,
    actor: &str,
    item_id: &str,
    src_path: &Path,
    transcript: Option<&AudioTranscriptResult>,
) -> Result<Option<PathBuf>> {
    let Some(root) = cfg.effective_retain_dir(state_dir) else {
        return Ok(None);
    };
    if let Err(err) = crate::platform::fs::verify_retain_root_mounted(&root) {
        let _ = crate::daemon::emit(json!({
            "media_retain_skipped": true,
            "reason": err,
            "source": source,
            "actor": actor,
        }));
        return Err(err);
    }
    let epoch_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let dst = build_retained_path(&root, epoch_ms, source, actor, item_id, src_path);
    let day_dir = dst.parent().ok_or("media_retain_path")?;
    crate::platform::fs::ensure_private_dir(day_dir).map_err(|_| "media_retain_dir_failed")?;
    let hard_linked = crate::platform::fs::hard_link_or_copy_private(src_path, &dst)?;
    if let Some(t) = transcript
        && let Ok(bytes) = serde_json::to_vec(t)
    {
        let _ =
            crate::platform::fs::write_private_file_atomic(&transcript_sidecar_path(&dst), &bytes);
    }
    let _ = crate::daemon::emit(json!({
        "media_retained": true,
        "source": source,
        "actor": actor,
        "hard_linked": hard_linked,
    }));
    Ok(Some(dst))
}

/// Fire-and-forget bounded background retention so primary chat turns never block on disk I/O.
pub fn retain_media_async(
    cfg: MediaConfig,
    state_dir: PathBuf,
    source: &'static str,
    actor: String,
    item_id: String,
    src_path: PathBuf,
    transcript: Option<AudioTranscriptResult>,
) {
    if cfg.effective_retain_dir(&state_dir).is_none() {
        return;
    }
    let _ = thread::Builder::new()
        .name("media-retain".to_owned())
        .spawn(move || {
            let Some(_slot) =
                retain_semaphore().acquire(RETAIN_MAX_CONCURRENCY, RETAIN_SEMAPHORE_WAIT)
            else {
                let _ = crate::daemon::emit(json!({
                    "media_retain_skipped": true,
                    "reason": "concurrency_timeout",
                    "source": source,
                    "actor": actor,
                }));
                return;
            };
            let _ = retain_media_sync(
                &cfg,
                &state_dir,
                source,
                &actor,
                &item_id,
                &src_path,
                transcript.as_ref(),
            );
        });
}

/// Remove a temporary media file together with its optional `.transcript.json` sidecar.
pub(crate) fn remove_temp_media_and_sidecar(path: &Path) {
    let _ = fs::remove_file(path);
    let _ = fs::remove_file(transcript_sidecar_path(path));
}

/// Retain a temporary ingress audio file in the background and always delete `src_path`
/// and any companion `.transcript.json` sidecar afterward.
pub fn retain_and_cleanup_temp_async(
    cfg: MediaConfig,
    state_dir: PathBuf,
    source: &'static str,
    actor: String,
    item_id: String,
    src_path: PathBuf,
    transcript: Option<AudioTranscriptResult>,
) {
    let has_retain = cfg.effective_retain_dir(&state_dir).is_some();
    if !has_retain {
        remove_temp_media_and_sidecar(&src_path);
        return;
    }
    let src_for_thread = src_path.clone();
    let spawned = thread::Builder::new()
        .name("media-retain-tmp".to_owned())
        .spawn(move || {
            struct Cleanup(PathBuf);
            impl Drop for Cleanup {
                fn drop(&mut self) {
                    remove_temp_media_and_sidecar(&self.0);
                }
            }
            let _cleanup = Cleanup(src_for_thread.clone());
            let Some(_slot) =
                retain_semaphore().acquire(RETAIN_MAX_CONCURRENCY, RETAIN_SEMAPHORE_WAIT)
            else {
                let _ = crate::daemon::emit(json!({
                    "media_retain_skipped": true,
                    "reason": "concurrency_timeout",
                    "source": source,
                    "actor": actor,
                }));
                return;
            };
            let _ = retain_media_sync(
                &cfg,
                &state_dir,
                source,
                &actor,
                &item_id,
                &src_for_thread,
                transcript.as_ref(),
            );
        });
    if spawned.is_err() {
        remove_temp_media_and_sidecar(&src_path);
    }
}

/// Retain all successfully downloaded attachments (voice & images) from a preprocessing batch.
pub fn retain_batch_async(
    cfg: &MediaConfig,
    state_dir: &Path,
    source: &'static str,
    actor: &str,
    turn_id: u64,
    batch: &super::MediaPreprocessBatch,
) {
    if cfg.effective_retain_dir(state_dir).is_none() {
        return;
    }
    for (idx, item) in batch.items.iter().enumerate() {
        let Ok(ref path) = item.download else {
            continue;
        };
        if !item.meta.is_audio() && !item.meta.is_image() {
            continue;
        }
        let transcript = match &item.audio {
            Some(super::AudioPreprocessOutcome::Transcribed(t)) => Some(t.clone()),
            _ => None,
        };
        retain_media_async(
            cfg.clone(),
            state_dir.to_path_buf(),
            source,
            actor.to_owned(),
            format!("{turn_id}-{idx}"),
            path.clone(),
            transcript,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_dir(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "batonbird-media-retain-{tag}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ))
    }

    #[test]
    fn retain_disabled_is_noop_and_enabled_hard_links_with_transcript_sidecar() {
        let dir = unique_dir("ok");
        let state = dir.join("state");
        let retain = dir.join("archive");
        fs::create_dir_all(&state).unwrap();
        let src = dir.join("sample.m4a");
        fs::write(&src, b"\x00\x00\x00\x18ftypM4A ").unwrap();

        let off_cfg = MediaConfig::default();
        assert_eq!(
            retain_media_sync(&off_cfg, &state, "discord", "bot-a", "1-0", &src, None).unwrap(),
            None
        );
        assert!(!retain.exists());

        let on_cfg = MediaConfig {
            retain_media: true,
            retain_dir: Some(retain.clone()),
            ..MediaConfig::default()
        };
        let tr = AudioTranscriptResult {
            text: "hello world".to_owned(),
            provider_kind: "gemini_interactions".to_owned(),
            model: "gemini-3.5-transcribe".to_owned(),
            duration_secs: Some(5),
            elapsed_ms: 120,
            cached: false,
            truncated: false,
        };
        let saved = retain_media_sync(&on_cfg, &state, "ingress", "bot-a", "req1", &src, Some(&tr))
            .unwrap()
            .expect("retained path");
        assert!(saved.is_file());
        assert_eq!(saved.extension().and_then(|s| s.to_str()), Some("m4a"));
        assert!(saved.to_string_lossy().contains("ingress-bot-a-req1"));
        assert_eq!(fs::read(&saved).unwrap(), fs::read(&src).unwrap());

        let sidecar = transcript_sidecar_path(&saved);
        assert!(sidecar.is_file());
        let parsed: AudioTranscriptResult =
            serde_json::from_slice(&fs::read(&sidecar).unwrap()).unwrap();
        assert_eq!(parsed.text, "hello world");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn retain_default_dir_uses_state_dir_and_unmounted_volumes_fail_closed() {
        let dir = unique_dir("default");
        let state = dir.join("state");
        fs::create_dir_all(&state).unwrap();
        let src = dir.join("pic.png");
        fs::write(&src, b"pngdata").unwrap();

        let default_on = MediaConfig {
            retain_media: true,
            retain_dir: None,
            ..MediaConfig::default()
        };
        let saved = retain_media_sync(&default_on, &state, "discord", "bot-b", "2-0", &src, None)
            .unwrap()
            .expect("retained path");
        assert!(saved.starts_with(state.join("retained-media")));
        assert!(saved.is_file());

        #[cfg(target_os = "macos")]
        {
            let fake_root = PathBuf::from("/Volumes/__bb_unmounted_retain_test__/archive");
            let unmounted_cfg = MediaConfig {
                retain_media: true,
                retain_dir: Some(fake_root.clone()),
                ..MediaConfig::default()
            };
            assert_eq!(
                retain_media_sync(&unmounted_cfg, &state, "ingress", "bot-b", "3", &src, None),
                Err("external_volume_unmounted")
            );
            assert!(!Path::new("/Volumes/__bb_unmounted_retain_test__").exists());
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn retain_and_cleanup_temp_always_removes_source_file() {
        let dir = unique_dir("cleanup");
        let state = dir.join("state");
        let retain = dir.join("archive");
        fs::create_dir_all(&state).unwrap();

        // 1. retain disabled: removes both temp audio and companion `.transcript.json`.
        let src_off = dir.join("tmp-off.m4a");
        let sidecar_off = transcript_sidecar_path(&src_off);
        fs::write(&src_off, b"audio").unwrap();
        fs::write(&sidecar_off, b"{\"text\":\"secret\"}").unwrap();
        retain_and_cleanup_temp_async(
            MediaConfig::default(),
            state.clone(),
            "ingress",
            "bot-a".to_owned(),
            "tmp1".to_owned(),
            src_off.clone(),
            None,
        );
        assert!(!src_off.exists());
        assert!(!sidecar_off.exists());

        // 2. retain enabled: archives audio and removes both temp audio and sidecar.
        let src_on = dir.join("tmp-on.m4a");
        let sidecar_on = transcript_sidecar_path(&src_on);
        fs::write(&src_on, b"audio2").unwrap();
        fs::write(&sidecar_on, b"{\"text\":\"cached\"}").unwrap();
        retain_and_cleanup_temp_async(
            MediaConfig {
                retain_media: true,
                retain_dir: Some(retain),
                ..MediaConfig::default()
            },
            state,
            "ingress",
            "bot-a".to_owned(),
            "tmp2".to_owned(),
            src_on.clone(),
            None,
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while (src_on.exists() || sidecar_on.exists()) && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(15));
        }
        assert!(!src_on.exists());
        assert!(!sidecar_on.exists());

        let _ = fs::remove_dir_all(&dir);
    }
}
