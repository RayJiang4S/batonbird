//! Windows `batonbird permissions` handler (macOS TCC does not apply).
use super::PermissionsCommand;
use crate::lane_runtime::Result;
use serde_json::{Value, json};
use std::sync::atomic::AtomicBool;

pub(super) fn run_permissions_command(
    cmd: &PermissionsCommand,
    stopping: &AtomicBool,
) -> Result<(Value, String, bool)> {
    let _ = (cmd, stopping);
    let resp = json!({
        "ok": true,
        "platform": "windows",
        "tcc_required": false,
        "note": "macOS TCC checks and batonbird-shim warmup do not apply on Windows. Use Task Scheduler in an interactive session (session >= 1) and Windows Credential Manager."
    });
    let human = "batonbird permissions: Windows does not use macOS TCC. Run daemon via Task Scheduler in an interactive session (session >= 1).".to_owned();
    Ok((resp, human, true))
}
