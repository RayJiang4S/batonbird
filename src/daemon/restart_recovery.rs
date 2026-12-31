//! Durable, bounded restart recovery metadata for interrupted headless turns.
//!
//! Stores one compact `0600` JSON record (`restart-pending.json`) per lane or
//! clone state directory whenever a headless `PrivateSolo` owner/delegate turn
//! is interrupted by daemon shutdown/restart. On next startup (within 10 min),
//! BatonBird automatically replays the turn at most once with an explicit
//! anti-duplicate guardrail prefix; a second interruption surfaces a manual
//! owner-only Resume button instead of looping indefinitely.
use crate::{
    i18n::Locale,
    lane_runtime::{AttachmentMeta, Result, ensure_private_dir},
};
use serde::{Deserialize, Serialize};
use std::{fs, path::Path};

pub const RESTART_RECOVERY_MAX_AGE_SECS: i64 = 600;
pub const RESTART_RECOVERY_MAX_AUTO_REPLAYS: u8 = 1;
pub const RESTART_PENDING_FILE: &str = "restart-pending.json";
pub const RESTART_RECOVERY_VERSION: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerBusRecoveryMeta {
    pub from_actor: String,
    pub to_actor: String,
    pub from_label: String,
    pub intent: String,
    pub thread_id: String,
    pub chain_root: u64,
    pub hop: u32,
    pub effective_max_hops: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header_note: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRestartRecovery {
    pub version: u8,
    pub msg_id: u64,
    pub channel_id: u64,
    pub sender_id: u64,
    #[serde(default)]
    pub msg_type: u64,
    #[serde(default)]
    pub is_delegate: bool,
    #[serde(default)]
    pub is_clone: bool,
    pub lane_or_clone_key: String,
    pub bot_actor: String,
    pub interrupted_epoch: i64,
    #[serde(default)]
    pub replay_count: u8,
    #[serde(default)]
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<AttachmentMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_card_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_bus: Option<PeerBusRecoveryMeta>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryDecision {
    AutoReplay,
    NeedsManualButton,
    Expired,
}

pub fn pending_restart_path(state_dir: &Path) -> std::path::PathBuf {
    state_dir.join(RESTART_PENDING_FILE)
}

pub fn save_pending_restart(state_dir: &Path, rec: &PendingRestartRecovery) -> Result<()> {
    ensure_private_dir(state_dir)?;
    let bytes = serde_json::to_vec_pretty(rec).map_err(|_| "restart_recovery_encode")?;
    let mut buf = bytes;
    buf.push(b'\n');
    crate::platform::fs::write_private_file_atomic(&pending_restart_path(state_dir), &buf)
        .map_err(|_| "restart_recovery_write")
}

pub fn load_pending_restart(state_dir: &Path) -> Option<PendingRestartRecovery> {
    let raw = fs::read(pending_restart_path(state_dir)).ok()?;
    let rec: PendingRestartRecovery = serde_json::from_slice(&raw).ok()?;
    if rec.version != RESTART_RECOVERY_VERSION || rec.msg_id == 0 || rec.channel_id == 0 {
        return None;
    }
    Some(rec)
}

pub fn clear_pending_restart(state_dir: &Path) {
    let _ = fs::remove_file(pending_restart_path(state_dir));
}

pub fn classify_recovery(rec: &PendingRestartRecovery, now_epoch: i64) -> RecoveryDecision {
    let age = now_epoch.saturating_sub(rec.interrupted_epoch);
    if !(-60..=RESTART_RECOVERY_MAX_AGE_SECS).contains(&age) {
        return RecoveryDecision::Expired;
    }
    if rec.replay_count < RESTART_RECOVERY_MAX_AUTO_REPLAYS {
        RecoveryDecision::AutoReplay
    } else {
        RecoveryDecision::NeedsManualButton
    }
}

pub fn format_recovery_guardrail_prefix(locale: Locale) -> &'static str {
    locale.pick(
        "[SYSTEM_RECOVERY] The previous turn was interrupted by a background daemon restart. First inspect existing progress/file state read-only — do NOT repeat write actions or external sends that already succeeded — then continue completing the original request.",
        "[SYSTEM_RECOVERY] 上一回合因后台服务重启中断，请先只读核对已有进度/文件状态，切勿重复执行已发生的写操作或外发动作，再继续完成原请求。",
    )
}

/// Build the manual Resume button action row attached when a turn hits a second restart.
pub fn build_manual_resume_row(
    lane_or_clone_key: &str,
    msg_id: u64,
    locale: Locale,
) -> serde_json::Value {
    serde_json::json!([{
        "type": 1,
        "components": [{
            "type": 2,
            "style": 1,
            "label": crate::i18n::resume_interrupted_button_label(locale),
            "custom_id": format!("bb:resume:{lane_or_clone_key}:{msg_id}")
        }]
    }])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU64 as Id;

    fn sample_rec(interrupted_epoch: i64, replay_count: u8) -> PendingRestartRecovery {
        PendingRestartRecovery {
            version: RESTART_RECOVERY_VERSION,
            msg_id: 9001,
            channel_id: 2001,
            sender_id: 1001,
            msg_type: 19,
            is_delegate: false,
            is_clone: false,
            lane_or_clone_key: "alpha-solo".to_owned(),
            bot_actor: "alpha".to_owned(),
            interrupted_epoch,
            replay_count,
            content: "continue work".to_owned(),
            reference_id: Some(8999),
            attachments: vec![AttachmentMeta {
                id: Id::new(77).unwrap(),
                filename: "voice-message.ogg".to_owned(),
                content_type: Some("audio/ogg".to_owned()),
                size: 1234,
                url: "https://cdn.discordapp.com/attachments/1/2/voice-message.ogg".to_owned(),
                duration_secs: Some(12),
                is_voice_message: true,
            }],
            trace_card_id: Some(9002),
            peer_bus: None,
        }
    }

    #[test]
    fn round_trips_legacy_and_peer_bus_recovery_records() {
        let legacy_json = serde_json::json!({
            "version": 1,
            "msg_id": 9001,
            "channel_id": 2001,
            "sender_id": 1001,
            "lane_or_clone_key": "alpha-solo",
            "bot_actor": "alpha",
            "interrupted_epoch": 1700000000,
            "content": "legacy turn"
        });
        let parsed: PendingRestartRecovery = serde_json::from_value(legacy_json).unwrap();
        assert!(parsed.peer_bus.is_none());

        let mut pb = sample_rec(1_700_000_000, 0);
        pb.sender_id = 0;
        pb.peer_bus = Some(PeerBusRecoveryMeta {
            from_actor: "coord".to_owned(),
            to_actor: "worker".to_owned(),
            from_label: "Coord".to_owned(),
            intent: "dispatch".to_owned(),
            thread_id: "t-123".to_owned(),
            chain_root: 123,
            hop: 1,
            effective_max_hops: 10,
            subject: Some("audit".to_owned()),
            header_note: Some("-# From Coord".to_owned()),
        });
        let encoded = serde_json::to_vec(&pb).unwrap();
        let decoded: PendingRestartRecovery = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, pb);
    }

    #[test]
    fn save_load_clear_round_trips_atomically() {
        let dir = std::env::temp_dir().join(format!(
            "bb-restart-rec-test-{}-{}",
            std::process::id(),
            crate::live_trace::now_epoch_secs()
        ));
        let _ = fs::remove_dir_all(&dir);
        let rec = sample_rec(1_700_000_000, 0);
        save_pending_restart(&dir, &rec).unwrap();
        let loaded = load_pending_restart(&dir).expect("should load");
        assert_eq!(loaded, rec);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(pending_restart_path(&dir))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        clear_pending_restart(&dir);
        assert!(load_pending_restart(&dir).is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn classify_recovery_enforces_age_and_single_auto_replay() {
        let base = 1_700_000_000;
        assert_eq!(
            classify_recovery(&sample_rec(base, 0), base + 30),
            RecoveryDecision::AutoReplay
        );
        assert_eq!(
            classify_recovery(&sample_rec(base, 0), base + RESTART_RECOVERY_MAX_AGE_SECS),
            RecoveryDecision::AutoReplay
        );
        assert_eq!(
            classify_recovery(
                &sample_rec(base, 0),
                base + RESTART_RECOVERY_MAX_AGE_SECS + 1
            ),
            RecoveryDecision::Expired
        );
        assert_eq!(
            classify_recovery(&sample_rec(base, 1), base + 30),
            RecoveryDecision::NeedsManualButton
        );
        assert_eq!(
            classify_recovery(
                &sample_rec(base, 2),
                base + RESTART_RECOVERY_MAX_AGE_SECS + 5
            ),
            RecoveryDecision::Expired
        );
    }
}
