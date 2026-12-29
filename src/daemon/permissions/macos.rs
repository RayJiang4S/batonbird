//! macOS TCC inspection and temporary `launchd` warmup probes.
use super::format_warmup_guide;
use crate::daemon::permissions::{
    TccEntry, WarmupApp, WarmupOptions, classify_warmup_exit, default_home_path,
    parse_tcc_sqlite_output, render_warmup_plist_xml, render_warmup_script,
};
use crate::lane_runtime::Result;
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

pub(super) fn validate_shim_executable(path: &Path) -> Result<()> {
    let s = path.to_str().ok_or("shim_invalid")?;
    if s.is_empty() || s.chars().any(char::is_control) {
        return Err("shim_invalid");
    }
    if !path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("shim_invalid");
    }
    let meta = fs::metadata(path).map_err(|_| "shim_missing")?;
    if !meta.is_file() {
        return Err("shim_invalid");
    }
    if meta.permissions().mode() & 0o111 == 0 {
        return Err("shim_not_executable");
    }
    Ok(())
}

pub(super) fn inspect_user_tcc_for_shim() -> (&'static str, Vec<TccEntry>, &'static str) {
    let db_path = default_home_path("Library/Application Support/com.apple.TCC/TCC.db");
    if !db_path.exists() {
        return (
            "missing",
            Vec::new(),
            "User TCC database not found; run on macOS interactively if needed.",
        );
    }
    if File::open(&db_path).is_err() {
        return (
            "unreadable_needs_fda",
            Vec::new(),
            "Cannot read TCC.db without Full Disk Access (graceful downgrade). Inspect System Settings → Privacy & Security or pass --open-fda.",
        );
    }
    let mut child = match Command::new("/usr/bin/sqlite3")
        .arg("-readonly")
        .arg("-separator")
        .arg("|")
        .arg(&db_path)
        .arg("SELECT service, client, auth_value, indirect_object_identifier FROM access WHERE client LIKE '%batonbird-shim%';")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(_) => {
            return (
                "sqlite_unavailable",
                Vec::new(),
                "sqlite3 unavailable; skipping read-only TCC inspection.",
            );
        }
    };
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return (
                        "unreadable_needs_fda",
                        Vec::new(),
                        "TCC.db query denied or unsupported; graceful downgrade.",
                    );
                }
                let mut stdout = String::new();
                if let Some(mut pipe) = child.stdout.take() {
                    let _ = pipe.read_to_string(&mut stdout);
                }
                let entries = parse_tcc_sqlite_output(&stdout);
                return (
                    "ok",
                    entries,
                    "Read-only summary of user TCC grants referencing batonbird-shim.",
                );
            }
            Ok(None) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(25));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return (
                    "timeout",
                    Vec::new(),
                    "Timed out reading TCC.db; graceful downgrade.",
                );
            }
        }
    }
}

pub(crate) struct WarmupLaunchdGuard<F: FnOnce(&str, &Path)> {
    label: String,
    temp_dir: PathBuf,
    cleanup: Option<F>,
}

#[cfg(any(target_os = "macos", all(test, unix)))]
impl<F: FnOnce(&str, &Path)> WarmupLaunchdGuard<F> {
    pub(crate) fn new(label: String, temp_dir: PathBuf, cleanup: F) -> Self {
        Self {
            label,
            temp_dir,
            cleanup: Some(cleanup),
        }
    }
}

#[cfg(any(target_os = "macos", all(test, unix)))]
impl<F: FnOnce(&str, &Path)> Drop for WarmupLaunchdGuard<F> {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
            cleanup(&self.label, &self.temp_dir);
        }
    }
}

fn copy_path_and_open_fda(shim: &Path) -> Result<()> {
    let mut pbcopy = Command::new("/usr/bin/pbcopy")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "pbcopy_failed")?;
    if let Some(mut stdin) = pbcopy.stdin.take() {
        stdin
            .write_all(shim.to_string_lossy().as_bytes())
            .map_err(|_| "pbcopy_failed")?;
    }
    let pb_status = pbcopy.wait().map_err(|_| "pbcopy_failed")?;
    if !pb_status.success() {
        return Err("pbcopy_failed");
    }
    let open_status = Command::new("/usr/bin/open")
        .arg("x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map_err(|_| "open_fda_failed")?;
    if !open_status.success() {
        return Err("open_fda_failed");
    }
    Ok(())
}

fn current_uid() -> u32 {
    // SAFETY: `getuid` has no preconditions and cannot fail.
    unsafe { libc::getuid() }
}

fn warmup_single_app(shim: &Path, app: WarmupApp, seq: usize, stopping: &AtomicBool) -> Value {
    let pid = std::process::id();
    let uid = current_uid();
    let label = format!("com.batonbird.permissions.warmup.{pid}.{seq}");
    let temp_dir = PathBuf::from("/tmp").join(format!("batonbird-perm-warmup-{pid}-{seq}"));
    let _ = fs::remove_dir_all(&temp_dir);
    if fs::create_dir_all(&temp_dir).is_err()
        || fs::set_permissions(&temp_dir, fs::Permissions::from_mode(0o700)).is_err()
    {
        return json!({
            "app": app.key(),
            "status": "error",
            "error": "temp_dir_failed",
        });
    }

    let plist_path = temp_dir.join(format!("{label}.plist"));
    let script_path = temp_dir.join("probe.sh");
    let stdout_path = temp_dir.join("stdout.log");
    let stderr_path = temp_dir.join("stderr.log");
    let exit_path = temp_dir.join("exit.code");

    let script_body = render_warmup_script(app, &exit_path);
    let plist_body =
        render_warmup_plist_xml(&label, shim, &script_path, &stdout_path, &stderr_path);

    let write_ok = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o700)
        .open(&script_path)
        .and_then(|mut f| f.write_all(script_body.as_bytes()))
        .is_ok()
        && OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&plist_path)
            .and_then(|mut f| f.write_all(plist_body.as_bytes()))
            .is_ok();
    if !write_ok {
        let _ = fs::remove_dir_all(&temp_dir);
        return json!({
            "app": app.key(),
            "status": "error",
            "error": "write_failed",
        });
    }

    let _guard = WarmupLaunchdGuard::new(label.clone(), temp_dir.clone(), move |lbl, dir| {
        let target = format!("gui/{uid}/{lbl}");
        let _ = Command::new("/bin/launchctl")
            .args(["bootout", &target])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = fs::remove_dir_all(dir);
    });

    let domain = format!("gui/{uid}");
    let boot = Command::new("/bin/launchctl")
        .args(["bootstrap", &domain])
        .arg(&plist_path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if !boot.is_ok_and(|s| s.success()) {
        return json!({
            "app": app.key(),
            "status": "error",
            "error": "launchctl_bootstrap_failed",
        });
    }

    let deadline = Instant::now() + Duration::from_secs(190);
    while Instant::now() < deadline {
        if stopping.load(Ordering::Acquire) {
            return json!({
                "app": app.key(),
                "status": "cancelled",
            });
        }
        if let Ok(raw) = fs::read_to_string(&exit_path) {
            let code = raw.trim().parse::<i32>().unwrap_or(1);
            let stderr_text = fs::read_to_string(&stderr_path).unwrap_or_default();
            let (status, detail) = classify_warmup_exit(code, &stderr_text);
            return json!({
                "app": app.key(),
                "status": status,
                "exit_code": code,
                "detail": detail,
            });
        }
        thread::sleep(Duration::from_millis(200));
    }
    json!({
        "app": app.key(),
        "status": "timeout",
    })
}

pub(super) fn run_warmup(opts: &WarmupOptions, stopping: &AtomicBool) -> (Value, String, bool) {
    if opts.apps.is_none() && !opts.open_fda {
        return format_warmup_guide(&opts.shim);
    }
    if let Err(err) = validate_shim_executable(&opts.shim) {
        let resp = json!({
            "ok": false,
            "command": "permissions warmup",
            "shim": opts.shim.display().to_string(),
            "error": err,
        });
        let human = format!(
            "batonbird permissions warmup failed: {err} ({})",
            opts.shim.display()
        );
        return (resp, human, false);
    }

    let mut fda_opened = false;
    let mut fda_error: Option<&'static str> = None;
    if opts.open_fda {
        match copy_path_and_open_fda(&opts.shim) {
            Ok(()) => fda_opened = true,
            Err(e) => fda_error = Some(e),
        }
    }

    let mut results = Vec::new();
    let mut all_ok = fda_error.is_none();
    if let Some(ref apps) = opts.apps {
        for (idx, app) in apps.iter().copied().enumerate() {
            let item = warmup_single_app(&opts.shim, app, idx, stopping);
            if item["status"] != "allowed" {
                all_ok = false;
            }
            results.push(item);
            if stopping.load(Ordering::Acquire) {
                break;
            }
        }
    }

    let resp = json!({
        "ok": all_ok,
        "command": "permissions warmup",
        "shim": opts.shim.display().to_string(),
        "open_fda": opts.open_fda,
        "fda_opened": fda_opened,
        "fda_error": fda_error,
        "results": results,
    });
    let mut lines = vec![format!(
        "BatonBird Permissions Warmup ({})",
        if all_ok { "OK" } else { "INCOMPLETE" }
    )];
    if opts.open_fda {
        if fda_opened {
            lines.push(format!(
                "  Full Disk Access: opened System Settings and copied {}",
                opts.shim.display()
            ));
        } else {
            lines.push(format!(
                "  Full Disk Access: failed ({})",
                fda_error.unwrap_or("unknown")
            ));
        }
    }
    for r in &results {
        let app = r["app"].as_str().unwrap_or("-");
        let st = r["status"].as_str().unwrap_or("-");
        let extra = r["detail"]
            .as_str()
            .or_else(|| r["error"].as_str())
            .map(|d| format!(" — {d}"))
            .unwrap_or_default();
        lines.push(format!("  - {app}: {st}{extra}"));
    }
    (resp, lines.join("\n"), all_ok)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;
    #[test]
    fn warmup_guard_drop_always_boots_out_and_cleans_temp_dir() {
        let dir =
            std::env::temp_dir().join(format!("batonbird-perm-guard-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("probe.sh"), "#!/bin/sh\n").unwrap();

        let booted_label = Rc::new(Cell::new(false));
        let flag = Rc::clone(&booted_label);
        let dir_clone = dir.clone();
        {
            let _guard = WarmupLaunchdGuard::new(
                "com.batonbird.permissions.warmup.test".to_owned(),
                dir_clone,
                move |lbl, tmp| {
                    assert_eq!(lbl, "com.batonbird.permissions.warmup.test");
                    flag.set(true);
                    let _ = fs::remove_dir_all(tmp);
                },
            );
            assert!(dir.exists());
        }
        assert!(booted_label.get());
        assert!(!dir.exists());
    }
}
