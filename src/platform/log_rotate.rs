//! Cross-platform in-place stdout log rotation helpers.
#[cfg(unix)]
use std::{
    fs,
    io::{Seek, SeekFrom},
    path::Path,
};

/// Safely rotate an append-mode log file in place (preserving its open inode)
/// once it reaches `max_bytes`: copies to `<path>.1` atomically, truncates to 0,
/// and rewinds the fd offset.
#[cfg(unix)]
pub(crate) fn rotate_file_in_place(
    file: &fs::File,
    path: Option<&Path>,
    max_bytes: u64,
) -> Option<u64> {
    if max_bytes == 0 {
        return None;
    }
    let prev_len = file.metadata().ok()?.len();
    if prev_len < max_bytes {
        return None;
    }
    if let Some(p) = path
        && let Some(parent) = p.parent()
    {
        let mut backup_name = p.file_name()?.to_os_string();
        backup_name.push(".1");
        let backup_path = parent.join(&backup_name);
        let mut tmp_name = backup_name;
        tmp_name.push(format!(".tmp.{}", std::process::id()));
        let tmp_path = parent.join(tmp_name);
        if fs::copy(p, &tmp_path).is_ok() {
            let _ = crate::platform::fs::replace_file_atomic(&tmp_path, &backup_path);
        } else {
            let _ = fs::remove_file(&tmp_path);
        }
    }
    file.set_len(0).ok()?;
    let mut handle = file;
    let _ = handle.seek(SeekFrom::Start(0));
    Some(prev_len)
}

#[cfg(unix)]
fn resolve_fd_path(fd: libc::c_int) -> Option<std::path::PathBuf> {
    #[cfg(target_os = "macos")]
    {
        let mut buf = vec![0u8; libc::PATH_MAX as usize];
        // SAFETY: `buf` is a writable buffer of `PATH_MAX` bytes required by `F_GETPATH`.
        if unsafe { libc::fcntl(fd, libc::F_GETPATH, buf.as_mut_ptr()) } == -1 {
            return None;
        }
        let nul = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        let s = std::str::from_utf8(&buf[..nul]).ok()?;
        (!s.is_empty()).then(|| std::path::PathBuf::from(s))
    }
    #[cfg(not(target_os = "macos"))]
    {
        fs::read_link(format!("/proc/self/fd/{fd}")).ok()
    }
}

/// Rotate stdout log file in place on Unix when stdout is a regular file >= `max_bytes`.
pub fn maybe_rotate_stdout_log(max_bytes: u64) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::io::FromRawFd;
        let _guard = std::io::stdout().lock();
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `st` is a valid out-pointer for `fstat`.
        if unsafe { libc::fstat(libc::STDOUT_FILENO, &mut st) } != 0 {
            return None;
        }
        if (st.st_mode & libc::S_IFMT) != libc::S_IFREG || (st.st_size as u64) < max_bytes {
            return None;
        }
        let path = resolve_fd_path(libc::STDOUT_FILENO);
        // SAFETY: `dup` yields an owned descriptor distinct from stdout fd 1.
        let dup_fd = unsafe { libc::dup(libc::STDOUT_FILENO) };
        if dup_fd < 0 {
            return None;
        }
        // SAFETY: `dup_fd` is newly created and exclusively owned by `dup_file`.
        let dup_file = unsafe { fs::File::from_raw_fd(dup_fd) };
        rotate_file_in_place(&dup_file, path.as_deref(), max_bytes)
    }
    #[cfg(not(unix))]
    {
        let _ = max_bytes;
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::io::Write;
    #[cfg(unix)]
    use std::time::{SystemTime, UNIX_EPOCH};

    #[cfg(unix)]
    #[test]
    fn rotate_file_in_place_copies_backup_and_truncates_over_threshold() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-log-rotate-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let log_path = dir.join("daemon.stdout.log");
        let mut f = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&log_path)
            .unwrap();
        f.write_all(b"short\n").unwrap();
        assert_eq!(rotate_file_in_place(&f, Some(&log_path), 64), None);
        assert!(!dir.join("daemon.stdout.log.1").exists());

        let payload = "x".repeat(80);
        f.write_all(payload.as_bytes()).unwrap();
        let prev = rotate_file_in_place(&f, Some(&log_path), 64).unwrap();
        assert_eq!(prev, 6 + 80);
        assert_eq!(
            fs::read_to_string(dir.join("daemon.stdout.log.1"))
                .unwrap()
                .len(),
            86
        );
        assert_eq!(fs::metadata(&log_path).unwrap().len(), 0);
        // Subsequent writes continue appending cleanly on the same open fd/inode.
        f.write_all(b"after\n").unwrap();
        assert_eq!(fs::read_to_string(&log_path).unwrap(), "after\n");
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(not(unix))]
    #[test]
    fn maybe_rotate_stdout_log_is_noop_on_non_unix() {
        assert_eq!(maybe_rotate_stdout_log(0), None);
        assert_eq!(maybe_rotate_stdout_log(1024), None);
    }
}
