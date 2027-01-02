//! Modular multi-bot BatonBird daemon runtime (Phase P2).
//!
//! Splits validation, telemetry, per-conversation locking & turn execution,
//! desktop-pull IPC, multi-bot Gateway supervision, and CLI parsing into
//! focused submodules while keeping `src/bin/batonbird-daemon.rs` minimal.
pub mod agy_acp;
pub mod ask;
pub mod check;
pub mod cli;
pub mod clone;
pub mod cockpit;
pub mod codex_app_server;
pub mod context_tokens;
pub mod desktop_ipc;
pub mod desktop_mirror;
pub mod engine_capabilities;
pub mod engines;
pub mod federation;
pub mod gateway_loop;
pub mod grok_pty;
pub mod hook;
pub mod image_guard;
pub mod ingress;
pub mod init;
pub mod ir;
pub mod jobs;
pub mod lifecycle_hooks;
pub mod media;
pub mod model_badge;
pub mod model_catalog;
pub mod overrides;
pub mod pagination;
pub mod peer_bus;
pub mod permissions;
pub mod persistent_watchdog;
pub mod quota;
pub mod reaction_hooks;
pub mod restart_recovery;
pub mod session_pool;
pub mod sidecar;
pub mod slash;
pub mod slash_exec;
pub mod slash_model;
pub mod telemetry;
pub mod teleport;
pub mod trace_observer;
pub mod turn;
pub mod wake;
pub mod watchdog;

use crate::{
    desktop_pull::{DesktopIpcRequest, ipc_call, ipc_call_with_timeout, wait_with_reconnect},
    lane_runtime::Result,
};
use serde_json::Value;
use std::{
    io::{self, Write},
    path::Path,
    process::ExitCode,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub fn format_version_line() -> String {
    format!("batonbird {VERSION}")
}

pub(crate) fn is_version_flag(arg: &str) -> bool {
    matches!(arg, "--version" | "-V")
}

pub(crate) static STOPPING: AtomicBool = AtomicBool::new(false);
pub(crate) static HARD_STOP: AtomicBool = AtomicBool::new(false);
static DAEMON_SERVE_MODE: AtomicBool = AtomicBool::new(false);

pub(crate) struct ServeModeGuard;

impl Drop for ServeModeGuard {
    fn drop(&mut self) {
        DAEMON_SERVE_MODE.store(false, Ordering::Release);
    }
}

pub(crate) fn enter_daemon_serve_mode() -> ServeModeGuard {
    DAEMON_SERVE_MODE.store(true, Ordering::Release);
    ServeModeGuard
}

pub(crate) fn is_daemon_serve_mode() -> bool {
    DAEMON_SERVE_MODE.load(Ordering::Acquire)
}

pub(crate) fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

pub(crate) fn stamp_event_value(mut v: Value, serve_mode: bool, ts_ms: u64) -> Value {
    if serve_mode
        && let Some(obj) = v.as_object_mut()
        && !obj.contains_key("ts")
    {
        obj.insert("ts".to_owned(), Value::from(ts_ms));
    }
    v
}

pub(crate) fn is_hard_stopping() -> bool {
    HARD_STOP.load(Ordering::Acquire)
}

pub(crate) fn install_signal_handlers() {
    crate::platform::signals::install_stop_handlers(&STOPPING);
}

pub(crate) fn sleep_interruptible(duration: Duration) {
    let deadline = Instant::now() + duration;
    while !STOPPING.load(Ordering::Acquire) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(200));
    }
}

pub(crate) fn emit(v: Value) -> Result<()> {
    let stamped = stamp_event_value(v, DAEMON_SERVE_MODE.load(Ordering::Acquire), now_epoch_ms());
    let mut out = io::stdout().lock();
    writeln!(out, "{stamped}")
        .and_then(|_| out.flush())
        .map_err(|_| "operator")
}

fn start() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let action = args.first().map(String::as_str).ok_or("usage")?;
    match action {
        flag if is_version_flag(flag) => {
            let mut out = io::stdout().lock();
            writeln!(out, "{}", format_version_line())
                .and_then(|_| out.flush())
                .map_err(|_| "operator")
        }
        "--offline-check" => {
            let path = args.get(1).ok_or("config_path")?;
            emit(check::offline_check(Path::new(path))?)
        }
        "--check" => {
            let path = args.get(1).ok_or("config_path")?;
            emit(check::live_check(Path::new(path))?)
        }
        "--serve" => {
            let path = args.get(1).ok_or("config_path")?;
            gateway_loop::serve(Path::new(path))
        }
        "init" => {
            let opts = init::parse_init_args(&args)?;
            let resp = init::run_init(&opts)?;
            if opts.json {
                emit(resp)?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", init::format_init_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            Ok(())
        }
        "status" => {
            let (socket, as_json, show_stats) = cli::parse_cli_status_args(&args)?;
            let resp = ipc_call(&socket, &DesktopIpcRequest::Status)?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_status_human_ext(&resp, show_stats))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ipc_failed")
            }
        }
        "wait" => {
            install_signal_handlers();
            let (socket, req) = cli::parse_cli_ipc_command(&args)?;
            let DesktopIpcRequest::Wait {
                bot,
                replace,
                timeout_secs,
            } = req
            else {
                return Err("usage");
            };
            let resp = wait_with_reconnect(&socket, &bot, replace, timeout_secs, &STOPPING)?;
            emit(resp.clone())?;
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ipc_failed")
            }
        }
        "clone" => {
            let (socket, req, as_json) = cli::parse_cli_clone_command(&args)?;
            let is_list = matches!(req, DesktopIpcRequest::CloneList { .. });
            let timeout = if matches!(
                req,
                DesktopIpcRequest::CloneSwitch {
                    handoff_summary: true,
                    ..
                }
            ) {
                Duration::from_secs(75)
            } else {
                Duration::from_secs(45)
            };
            let resp = ipc_call_with_timeout(&socket, &req, timeout)?;
            if is_list && !as_json {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_clone_list_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            } else {
                emit(resp.clone())?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ipc_failed")
            }
        }
        "permissions" => {
            let cmd = permissions::parse_permissions_args(&args)?;
            if cmd.is_warmup() {
                install_signal_handlers();
            }
            let (resp, human, ok) = permissions::run_permissions_command(&cmd, &STOPPING)?;
            if cmd.as_json() {
                emit(resp)?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{human}")
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if ok {
                Ok(())
            } else {
                Err("permissions_failed")
            }
        }
        "session" => {
            let (socket, req, as_json) = cli::parse_cli_session_command(&args)?;
            let resp = ipc_call_with_timeout(&socket, &req, Duration::from_secs(45))?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_session_rotate_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ipc_failed")
            }
        }
        "wake" => {
            let (socket, req, as_json) = cli::parse_cli_wake_command(&args)?;
            let resp = ipc_call(&socket, &req)?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let human = match req {
                    DesktopIpcRequest::WakeAdd { .. } => cli::format_wake_add_human(&resp),
                    DesktopIpcRequest::WakeList { .. } => cli::format_wake_list_human(&resp),
                    DesktopIpcRequest::WakeCancel { .. } => cli::format_wake_cancel_human(&resp),
                    _ => resp.to_string(),
                };
                let mut out = io::stdout().lock();
                writeln!(out, "{human}")
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ipc_failed")
            }
        }
        "drain" => {
            let opts = cli::parse_cli_drain_args(&args)?;
            let ipc_timeout = Duration::from_secs(
                opts.wait_idle_secs
                    .unwrap_or(0)
                    .saturating_add(opts.timeout_secs.unwrap_or(180))
                    .saturating_add(15),
            );
            let resp = ipc_call_with_timeout(
                &opts.socket,
                &DesktopIpcRequest::Drain {
                    timeout_secs: opts.timeout_secs,
                    wait_idle_secs: opts.wait_idle_secs,
                    cancel: opts.cancel,
                    headless_only: opts.headless_only,
                },
                ipc_timeout,
            )?;
            if opts.as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_drain_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("drain_failed")
            }
        }
        "reload" => {
            let (socket, as_json) = cli::parse_cli_reload_args(&args)?;
            let resp = ipc_call(&socket, &DesktopIpcRequest::Reload)?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_reload_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("reload_failed")
            }
        }
        "shutdown" => {
            let (socket, grace_secs, as_json) = cli::parse_cli_shutdown_args(&args)?;
            let resp = ipc_call(&socket, &DesktopIpcRequest::Shutdown { grace_secs })?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_shutdown_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("shutdown_failed")
            }
        }
        "delivery" => {
            let (socket, target, delivery, as_json) = cli::parse_cli_delivery_args(&args)?;
            let resp = ipc_call(
                &socket,
                &DesktopIpcRequest::DeliverySet { target, delivery },
            )?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_delivery_set_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("delivery_set_failed")
            }
        }
        "handoff" => {
            let (socket, req, as_json) = cli::parse_cli_handoff_args(&args)?;
            let resp = ipc_call_with_timeout(&socket, &req, Duration::from_secs(30))?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_handoff_export_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("handoff_export_failed")
            }
        }
        "ir" => {
            let (socket, req, as_json) = cli::parse_cli_ir_args(&args)?;
            let resp = ipc_call_with_timeout(&socket, &req, Duration::from_secs(30))?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_ir_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ir_failed")
            }
        }
        "teleport" => {
            let (socket, req, as_json) = cli::parse_cli_teleport_args(&args)?;
            let resp = ipc_call_with_timeout(&socket, &req, Duration::from_secs(90))?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_teleport_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("teleport_failed")
            }
        }
        "members" => {
            let (socket, req, as_json) = cli::parse_cli_members_args(&args)?;
            let resp = ipc_call_with_timeout(&socket, &req, Duration::from_secs(20))?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_members_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("members_failed")
            }
        }
        "ingress" => {
            let (socket, req, as_json) = cli::parse_cli_ingress_command(&args)?;
            let resp = ipc_call(&socket, &req)?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_ingress_test_header_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ingress_failed")
            }
        }
        "cockpit" => {
            let (socket, target, all, as_json) = cli::parse_cli_cockpit_args(&args)?;
            let resp = ipc_call(&socket, &DesktopIpcRequest::CockpitSeen { target, all })?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_cockpit_seen_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("cockpit_seen_failed")
            }
        }
        "federation" => {
            let (socket, as_json) = cli::parse_cli_federation_args(&args)?;
            let resp = ipc_call(&socket, &DesktopIpcRequest::FederationStatus)?;
            if as_json {
                emit(resp.clone())?;
            } else {
                let mut out = io::stdout().lock();
                writeln!(out, "{}", cli::format_federation_status_human(&resp))
                    .and_then(|_| out.flush())
                    .map_err(|_| "operator")?;
            }
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ipc_failed")
            }
        }
        "hook" => {
            let cmd = match hook::parse_cli_hook_args(&args) {
                Ok(cmd) => cmd,
                Err(reason) => {
                    if args.get(1).map(String::as_str) == Some("agy-stop-guard") {
                        let mut out = io::stdout().lock();
                        let _ = writeln!(out, "{{}}").and_then(|_| out.flush());
                        return Ok(());
                    }
                    return Err(reason);
                }
            };
            match cmd {
                hook::HookCommand::AgyStopGuard { socket } => {
                    let result = hook::run_agy_stop_guard(&socket);
                    let mut out = io::stdout().lock();
                    writeln!(out, "{result}")
                        .and_then(|_| out.flush())
                        .map_err(|_| "operator")
                }
            }
        }
        "sidecar" => {
            let cmd = sidecar::parse_cli_sidecar_args(&args)?;
            if matches!(cmd, sidecar::SidecarCommand::Run { .. }) {
                install_signal_handlers();
            }
            sidecar::run_sidecar_command(cmd, &STOPPING)
        }
        "send" | "reply" | "progress" | "notify" | "peer" | "ask" => {
            let (socket, req) = cli::parse_cli_ipc_command(&args)?;
            let resp = ipc_call(&socket, &req)?;
            emit(resp.clone())?;
            if resp["ok"] == true {
                Ok(())
            } else {
                Err("ipc_failed")
            }
        }
        _ => Err("usage"),
    }
}

pub fn main_entry() -> ExitCode {
    match start() {
        Ok(()) => ExitCode::SUCCESS,
        Err(reason) => {
            eprintln!("daemon: {reason}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_flag_and_line_match_cargo_pkg_version() {
        assert_eq!(VERSION, env!("CARGO_PKG_VERSION"));
        assert_eq!(
            format_version_line(),
            format!("batonbird {}", env!("CARGO_PKG_VERSION"))
        );
        assert!(is_version_flag("--version"));
        assert!(is_version_flag("-V"));
        assert!(!is_version_flag("-v"));
        assert!(!is_version_flag("status"));
    }

    #[test]
    fn stamp_event_value_adds_ts_only_in_serve_mode_and_preserves_existing_ts() {
        let cli_val = stamp_event_value(serde_json::json!({"ok": true}), false, 1234);
        assert!(cli_val.get("ts").is_none());

        let serve_val = stamp_event_value(serde_json::json!({"bot_online": "a"}), true, 5678);
        assert_eq!(serve_val["ts"], 5678);

        let existing = stamp_event_value(serde_json::json!({"ev": 1, "ts": 99}), true, 5678);
        assert_eq!(existing["ts"], 99);
    }
}
