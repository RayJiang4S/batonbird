//! Private file creation, ownership validation, atomic replacement, and directory checks.
use crate::lane_runtime::Result;
use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

#[cfg(windows)]
pub(crate) fn to_wide_null(s: &str) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    std::ffi::OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

#[cfg(windows)]
pub(crate) fn path_to_wide_null(path: &Path) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    path.as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

#[cfg(windows)]
pub(crate) fn current_user_sid_string() -> io::Result<String> {
    use std::{ffi::c_void, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{CloseHandle, GetLastError, HANDLE},
        Security::{GetTokenInformation, TOKEN_QUERY, TOKEN_USER, TokenUser},
        System::Threading::{GetCurrentProcess, OpenProcessToken},
    };

    let mut token: HANDLE = null_mut();
    // SAFETY: valid process pseudo-handle and stack output pointer.
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) };
    if ok == 0 {
        return Err(io::Error::from_raw_os_error(unsafe {
            GetLastError() as i32
        }));
    }
    struct TokenGuard(HANDLE);
    impl Drop for TokenGuard {
        fn drop(&mut self) {
            // SAFETY: exclusively owned token handle.
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
    let _token_guard = TokenGuard(token);

    let mut needed: u32 = 0;
    // SAFETY: probes required buffer size.
    unsafe {
        GetTokenInformation(token, TokenUser, null_mut(), 0, &mut needed);
    }
    if needed == 0 {
        return Err(io::Error::other("token_info_size_zero"));
    }
    let mut buf = vec![0u8; needed as usize];
    // SAFETY: `buf` is allocated with `needed` bytes.
    let ok = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            buf.as_mut_ptr().cast::<c_void>(),
            needed,
            &mut needed,
        )
    };
    if ok == 0 {
        return Err(io::Error::from_raw_os_error(unsafe {
            GetLastError() as i32
        }));
    }
    // SAFETY: buffer holds a valid `TOKEN_USER` structure returned by Windows.
    let user = unsafe { &*(buf.as_ptr().cast::<TOKEN_USER>()) };
    sid_ptr_to_string(user.User.Sid)
}

#[cfg(windows)]
fn sid_ptr_to_string(sid: *mut std::ffi::c_void) -> io::Result<String> {
    use std::{ffi::c_void, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{GetLastError, LocalFree},
        Security::Authorization::ConvertSidToStringSidW,
    };

    let mut sid_str_ptr: windows_sys::core::PWSTR = null_mut();
    // SAFETY: `sid` is a valid PSID from Windows security APIs.
    let ok = unsafe { ConvertSidToStringSidW(sid, &mut sid_str_ptr) };
    if ok == 0 || sid_str_ptr.is_null() {
        return Err(io::Error::from_raw_os_error(unsafe {
            GetLastError() as i32
        }));
    }
    // SAFETY: Windows allocated a NUL-terminated UTF-16 string freed via `LocalFree`.
    unsafe {
        let mut len = 0usize;
        while *sid_str_ptr.add(len) != 0 {
            len += 1;
        }
        let slice = std::slice::from_raw_parts(sid_str_ptr, len);
        let text = String::from_utf16_lossy(slice);
        LocalFree(sid_str_ptr.cast::<c_void>());
        Ok(text)
    }
}

#[cfg(windows)]
pub(crate) fn with_user_only_security_attributes<T, F>(f: F) -> io::Result<T>
where
    F: FnOnce(&windows_sys::Win32::Security::SECURITY_ATTRIBUTES) -> io::Result<T>,
{
    use std::{ffi::c_void, mem::size_of, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{GetLastError, LocalFree},
        Security::{
            Authorization::{
                ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
            },
            PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES,
        },
    };

    let sid = current_user_sid_string()?;
    let sddl = format!("D:P(A;;GA;;;{sid})");
    let sddl_w = to_wide_null(&sddl);
    let mut sd: PSECURITY_DESCRIPTOR = null_mut();
    // SAFETY: valid NUL-terminated SDDL string and output pointer.
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl_w.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            null_mut(),
        )
    };
    if ok == 0 || sd.is_null() {
        return Err(io::Error::from_raw_os_error(unsafe {
            GetLastError() as i32
        }));
    }
    struct LocalGuard(*mut c_void);
    impl Drop for LocalGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: allocated by `ConvertStringSecurityDescriptorToSecurityDescriptorW`.
                unsafe {
                    LocalFree(self.0);
                }
            }
        }
    }
    let _guard = LocalGuard(sd);
    let sa = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: sd,
        bInheritHandle: 0,
    };
    f(&sa)
}

#[cfg(windows)]
fn open_windows_private_file(
    path: &Path,
    access: u32,
    share_mode: u32,
    disposition: u32,
) -> io::Result<File> {
    use std::{os::windows::io::FromRawHandle, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{GetLastError, INVALID_HANDLE_VALUE},
        Storage::FileSystem::{CreateFileW, FILE_ATTRIBUTE_NORMAL},
    };

    let path_w = path_to_wide_null(path);
    with_user_only_security_attributes(|sa| {
        // SAFETY: valid wide path, security attributes, and creation flags.
        let handle = unsafe {
            CreateFileW(
                path_w.as_ptr(),
                access,
                share_mode,
                sa,
                disposition,
                FILE_ATTRIBUTE_NORMAL,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE || handle.is_null() {
            return Err(io::Error::from_raw_os_error(unsafe {
                GetLastError() as i32
            }));
        }
        // SAFETY: newly opened exclusive file handle wrapped in `std::fs::File`.
        Ok(unsafe { File::from_raw_handle(handle) })
    })
}

/// Open a private write-only file (`0600` on Unix, current-user SID SDDL on Windows).
pub fn open_private_write(path: &Path, create_new: bool) -> io::Result<File> {
    #[cfg(unix)]
    {
        let mut opts = fs::OpenOptions::new();
        opts.write(true).mode(0o600);
        if create_new {
            opts.create_new(true);
        } else {
            opts.create(true).truncate(true);
        }
        opts.open(path)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::{
            Foundation::GENERIC_WRITE,
            Storage::FileSystem::{CREATE_ALWAYS, CREATE_NEW, FILE_SHARE_READ},
        };
        let disposition = if create_new {
            CREATE_NEW
        } else {
            CREATE_ALWAYS
        };
        open_windows_private_file(path, GENERIC_WRITE, FILE_SHARE_READ, disposition)
    }
}

/// Open a private read-write file for advisory/exclusive lock coordination.
pub fn open_private_rw_lock(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::{
            Foundation::{GENERIC_READ, GENERIC_WRITE},
            Storage::FileSystem::{
                FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_ALWAYS,
            },
        };
        open_windows_private_file(
            path,
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            OPEN_ALWAYS,
        )
    }
}

/// Open a private read-write-append file (`0600` on Unix, current-user SID SDDL on Windows).
pub fn open_private_append(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)
    }
    #[cfg(windows)]
    {
        let existed = path.exists();
        if !existed {
            let _ = open_private_write(path, true);
        }
        fs::OpenOptions::new().create(true).append(true).open(path)
    }
}

/// Atomically replace `dst` with `src`, retrying brief Windows sharing violations.
pub fn replace_file_atomic(src: &Path, dst: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::rename(src, dst)
    }
    #[cfg(windows)]
    {
        use std::{thread, time::Duration};
        use windows_sys::Win32::{
            Foundation::{ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION, GetLastError},
            Storage::FileSystem::{MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW},
        };

        let src_w = path_to_wide_null(src);
        let dst_w = path_to_wide_null(dst);
        let flags = MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH;
        let delays_ms = [10u64, 20, 40, 80, 120, 200];
        let mut last_err = 0u32;
        for attempt in 0..=delays_ms.len() {
            // SAFETY: valid NUL-terminated wide paths.
            let ok = unsafe { MoveFileExW(src_w.as_ptr(), dst_w.as_ptr(), flags) };
            if ok != 0 {
                return Ok(());
            }
            last_err = unsafe { GetLastError() };
            if (last_err == ERROR_SHARING_VIOLATION || last_err == ERROR_ACCESS_DENIED)
                && attempt < delays_ms.len()
            {
                thread::sleep(Duration::from_millis(delays_ms[attempt]));
                continue;
            }
            break;
        }
        Err(io::Error::from_raw_os_error(last_err as i32))
    }
}

/// Write `bytes` to a private sibling temp file, fsync, close, and atomically replace `path`.
pub fn write_private_file_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing_parent"))?;
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("tmp");
    let tmp = parent.join(format!(".{name}.tmp.{}", std::process::id()));
    let mut file = open_private_write(&tmp, false)?;
    if let Err(err) = file.write_all(bytes).and_then(|_| file.sync_all()) {
        drop(file);
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    drop(file);
    if let Err(err) = replace_file_atomic(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

/// Ensure `dir` exists as a real private directory (never a symlink/reparse point).
pub fn ensure_private_dir(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir).map_err(|_| "state_dir")?;
    let meta = fs::symlink_metadata(dir).map_err(|_| "state_dir")?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err("state_dir");
    }
    #[cfg(unix)]
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).map_err(|_| "state_dir")?;
    Ok(())
}

/// Apply owner-only permissions on Unix; validate regular file on Windows.
pub fn set_private_file_permissions(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
    }
    #[cfg(windows)]
    {
        let meta = fs::symlink_metadata(path)?;
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "not_regular_file",
            ));
        }
        Ok(())
    }
}

/// Verify a sensitive config file is a real regular file owned by the current user.
pub fn check_private_file(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path).map_err(|_| "config_missing")?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err("config_type");
    }
    #[cfg(unix)]
    {
        // SAFETY: `getuid` has no preconditions and cannot fail.
        let uid = unsafe { libc::getuid() };
        if meta.uid() != uid {
            return Err("config_owner");
        }
        if meta.mode() & 0o777 != 0o600 {
            return Err("config_mode");
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        use std::{ffi::c_void, ptr::null_mut};
        use windows_sys::Win32::{
            Foundation::LocalFree,
            Security::{
                Authorization::{GetNamedSecurityInfoW, SE_FILE_OBJECT},
                OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID,
            },
        };

        let path_w = path_to_wide_null(path);
        let mut owner_sid: PSID = null_mut();
        let mut sd: PSECURITY_DESCRIPTOR = null_mut();
        // SAFETY: queries owner SID from a verified regular file path.
        let status = unsafe {
            GetNamedSecurityInfoW(
                path_w.as_ptr(),
                SE_FILE_OBJECT,
                OWNER_SECURITY_INFORMATION,
                &mut owner_sid,
                null_mut(),
                null_mut(),
                null_mut(),
                &mut sd,
            )
        };
        if status != 0 || owner_sid.is_null() || sd.is_null() {
            if !sd.is_null() {
                // SAFETY: allocated by `GetNamedSecurityInfoW`.
                unsafe {
                    LocalFree(sd.cast::<c_void>());
                }
            }
            return Err("config_owner");
        }
        let owner_res = sid_ptr_to_string(owner_sid);
        // SAFETY: `owner_sid` points inside `sd`, so extract string before freeing `sd`.
        unsafe {
            LocalFree(sd.cast::<c_void>());
        }
        let owner = owner_res.map_err(|_| "config_owner")?;
        let current = current_user_sid_string().map_err(|_| "config_owner")?;
        if owner != current && owner != "S-1-5-32-544" {
            return Err("config_owner");
        }
        Ok(())
    }
}

/// Safely read a private cutover proof file with anti-tamper checks.
pub fn read_private_proof_file(
    path: &Path,
) -> std::result::Result<(Vec<u8>, (u64, u64)), &'static str> {
    use std::io::Read;

    if !path.is_absolute() {
        return Err("proof_path_not_absolute");
    }
    #[cfg(unix)]
    {
        let meta = fs::symlink_metadata(path).map_err(|_| "proof_stat_failed")?;
        // SAFETY: geteuid takes no arguments.
        let uid = unsafe { libc::geteuid() };
        if !meta.is_file()
            || meta.nlink() != 1
            || meta.mode() & 0o077 != 0
            || meta.uid() != uid
            || meta.len() == 0
            || meta.len() > 16 * 1024 * 1024
        {
            return Err("proof_file_unsafe");
        }
        let mut file = File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|_| "proof_open_failed")?;
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        file.read_to_end(&mut bytes)
            .map_err(|_| "proof_read_failed")?;
        let after = file.metadata().map_err(|_| "proof_meta_failed")?;
        let stat_after = fs::symlink_metadata(path).map_err(|_| "proof_recheck_failed")?;
        if (after.dev(), after.ino(), after.len(), after.mode())
            != (meta.dev(), meta.ino(), meta.len(), meta.mode())
            || (
                stat_after.dev(),
                stat_after.ino(),
                stat_after.len(),
                stat_after.mode(),
            ) != (meta.dev(), meta.ino(), meta.len(), meta.mode())
            || bytes.len() as u64 != meta.len()
        {
            return Err("proof_file_changed");
        }
        Ok((bytes, (meta.dev(), meta.ino())))
    }
    #[cfg(windows)]
    {
        let meta = fs::symlink_metadata(path).map_err(|_| "proof_stat_failed")?;
        if meta.file_type().is_symlink()
            || !meta.file_type().is_file()
            || meta.len() == 0
            || meta.len() > 16 * 1024 * 1024
        {
            return Err("proof_file_unsafe");
        }
        check_private_file(path).map_err(|_| "proof_file_unsafe")?;
        let mod_before = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos() as u64);
        let mut file = File::open(path).map_err(|_| "proof_open_failed")?;
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        file.read_to_end(&mut bytes)
            .map_err(|_| "proof_read_failed")?;
        let stat_after = fs::symlink_metadata(path).map_err(|_| "proof_recheck_failed")?;
        let mod_after = stat_after
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos() as u64);
        if stat_after.len() != meta.len()
            || mod_after != mod_before
            || bytes.len() as u64 != meta.len()
        {
            return Err("proof_file_changed");
        }
        Ok((bytes, (meta.len(), mod_before)))
    }
}

/// Flush directory metadata to durable storage on Unix; no-op on non-Unix platforms.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Run a short probe command with a strict wall-clock deadline.
pub fn probe_command_bounded(cmd: &mut Command, timeout: Duration) -> Result<()> {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "external_volume_unavailable")?;
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                return if status.success() {
                    Ok(())
                } else {
                    Err("external_volume_unavailable")
                };
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("external_volume_tcc_blocked");
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("external_volume_unavailable");
            }
        }
    }
}

/// Query available disk space (bytes) for the filesystem backing `path`.
/// Walks up to the nearest existing ancestor if `path` does not exist yet.
pub fn disk_free_bytes(path: &Path) -> Option<u64> {
    let mut cur = path;
    while !cur.exists() {
        cur = cur.parent()?;
    }
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c_path = CString::new(cur.as_os_str().as_bytes()).ok()?;
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `c_path` is a valid NUL-terminated path and `st` is writable.
        if unsafe { libc::statvfs(c_path.as_ptr(), &mut st) } != 0 {
            return None;
        }
        #[allow(clippy::unnecessary_cast)]
        let avail_blocks = st.f_bavail as u64;
        #[allow(clippy::unnecessary_cast)]
        let block_size = if st.f_frsize > 0 {
            st.f_frsize as u64
        } else {
            st.f_bsize as u64
        };
        avail_blocks.checked_mul(block_size)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
        let wide = path_to_wide_null(cur);
        let mut free_avail: u64 = 0;
        // SAFETY: `wide` is a valid NUL-terminated UTF-16 path and `free_avail` is writable.
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut free_avail,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        (ok != 0).then_some(free_avail)
    }
}

/// Reject macOS `/Volumes/<VolName>` mount points that share the parent `/Volumes` device ID
/// (indicating an unmounted directory sitting on the internal boot volume).
#[cfg(any(target_os = "macos", test))]
pub(crate) fn check_mount_device_ids(vol_dev: u64, parent_dev: u64) -> Result<()> {
    if vol_dev != parent_dev {
        Ok(())
    } else {
        Err("external_volume_unmounted")
    }
}

/// Fail-closed check ensuring an external volume path is actually mounted before any
/// directory creation or write is attempted. Never creates directories on an unmounted volume.
pub fn verify_retain_root_mounted(root: &Path) -> Result<()> {
    #[cfg(target_os = "macos")]
    {
        if !root.starts_with("/Volumes") {
            return Ok(());
        }
        let mut comps = root.components();
        // Expect RootDir, Normal("Volumes"), Normal("<VolName>").
        let Some(std::path::Component::RootDir) = comps.next() else {
            return Err("external_volume_unmounted");
        };
        let Some(std::path::Component::Normal(v)) = comps.next() else {
            return Err("external_volume_unmounted");
        };
        if v != "Volumes" {
            return Ok(());
        }
        let Some(std::path::Component::Normal(vol_name)) = comps.next() else {
            return Err("external_volume_unmounted");
        };
        let parent_meta = fs::metadata("/Volumes").map_err(|_| "external_volume_unmounted")?;
        let vol_root = Path::new("/Volumes").join(vol_name);
        let vol_meta = fs::metadata(&vol_root).map_err(|_| "external_volume_unmounted")?;
        if !vol_meta.is_dir() {
            return Err("external_volume_unmounted");
        }
        check_mount_device_ids(vol_meta.dev(), parent_meta.dev())
    }
    #[cfg(target_os = "linux")]
    {
        let under_mount = root.starts_with("/mnt") || root.starts_with("/media");
        if !under_mount {
            return Ok(());
        }
        let mut comps = root.components();
        let Some(std::path::Component::RootDir) = comps.next() else {
            return Err("external_volume_unmounted");
        };
        let Some(std::path::Component::Normal(base)) = comps.next() else {
            return Err("external_volume_unmounted");
        };
        let Some(std::path::Component::Normal(vol_name)) = comps.next() else {
            return Err("external_volume_unmounted");
        };
        let mount_root = Path::new("/").join(base).join(vol_name);
        if !mount_root.is_dir() {
            return Err("external_volume_unmounted");
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        let mut comps = root.components();
        if let Some(std::path::Component::Prefix(prefix)) = comps.next() {
            let mut drive_root = std::path::PathBuf::from(prefix.as_os_str());
            drive_root.push(std::path::MAIN_SEPARATOR_STR);
            if !drive_root.is_dir() {
                return Err("external_volume_unmounted");
            }
        }
        Ok(())
    }
}

/// Hard-link `src` to `dst` when on the same filesystem (`Ok(true)`), otherwise fall back
/// to an atomic `0600` stream copy (`Ok(false)`).
pub fn hard_link_or_copy_private(src: &Path, dst: &Path) -> Result<bool> {
    if fs::hard_link(src, dst).is_ok() {
        return Ok(true);
    }
    let parent = dst.parent().ok_or("media_retain_copy_failed")?;
    ensure_private_dir(parent)?;
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp = parent.join(format!(".bb-retain-{}-{unique}.tmp", std::process::id()));
    let copy_res = (|| -> io::Result<()> {
        let mut reader = File::open(src)?;
        let mut writer = open_private_write(&tmp, false)?;
        io::copy(&mut reader, &mut writer)?;
        writer.sync_all()?;
        Ok(())
    })();
    if copy_res.is_err() {
        let _ = fs::remove_file(&tmp);
        return Err("media_retain_copy_failed");
    }
    replace_file_atomic(&tmp, dst).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        "media_retain_copy_failed"
    })?;
    let _ = sync_dir(parent);
    Ok(false)
}

/// Probe macOS external volumes (`/Volumes/*`) with a bounded `/bin/ls -A` call.
pub fn probe_external_volume(path: &Path, timeout: Duration) -> Result<()> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (path, timeout);
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        if !path.is_absolute() || !path.starts_with("/Volumes") {
            return Err("external_volume_path");
        }
        let mut cmd = Command::new("/bin/ls");
        cmd.env_clear().args(["-A"]).arg(path);
        probe_command_bounded(&mut cmd, timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_private_file_atomic_replaces_existing_content() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-pal-fs-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        ensure_private_dir(&dir).unwrap();
        let target = dir.join("state.json");
        write_private_file_atomic(&target, br#"{"v":1}"#).unwrap();
        check_private_file(&target).unwrap();
        write_private_file_atomic(&target, br#"{"v":2}"#).unwrap();
        assert_eq!(fs::read_to_string(&target).unwrap(), r#"{"v":2}"#);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn disk_free_bytes_reports_positive_space_and_walks_up_missing_child() {
        let base = std::env::temp_dir();
        let bytes = disk_free_bytes(&base).expect("temp dir filesystem space");
        assert!(bytes > 0);
        let missing = base.join(format!("bb-nonexistent-disk-probe-{}", std::process::id()));
        let child_bytes = disk_free_bytes(&missing).expect("ancestor filesystem space");
        assert!(child_bytes > 0);
    }

    #[test]
    fn retain_mount_guard_and_hard_link_or_copy_private() {
        assert!(check_mount_device_ids(10, 20).is_ok());
        assert_eq!(
            check_mount_device_ids(42, 42),
            Err("external_volume_unmounted")
        );

        #[cfg(target_os = "macos")]
        {
            let fake_vol = Path::new("/Volumes/__bb_nonexistent_volume_test__");
            let fake_target = fake_vol.join("archive");
            assert_eq!(
                verify_retain_root_mounted(&fake_target),
                Err("external_volume_unmounted")
            );
            assert!(!fake_vol.exists());
            assert!(!fake_target.exists());
        }

        let dir = std::env::temp_dir().join(format!(
            "batonbird-retain-fs-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        ensure_private_dir(&dir).unwrap();
        let src = dir.join("src.m4a");
        let dst = dir.join("dst.m4a");
        fs::write(&src, b"ftypM4A hello").unwrap();
        let linked = hard_link_or_copy_private(&src, &dst).unwrap();
        assert!(linked);
        assert_eq!(fs::read(&dst).unwrap(), b"ftypM4A hello");
        let _ = fs::remove_file(&src);
        assert_eq!(fs::read(&dst).unwrap(), b"ftypM4A hello");
        let _ = fs::remove_dir_all(&dir);
    }
}
