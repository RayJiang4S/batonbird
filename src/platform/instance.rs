//! Single-instance daemon lock (`daemon.lock` + Windows named mutex).
use crate::{lane_runtime::Result, platform::fs::open_private_rw_lock};
use std::{fs::File, path::Path};

#[cfg(windows)]
struct MutexHandle(windows_sys::Win32::Foundation::HANDLE);

#[cfg(windows)]
// SAFETY: kernel mutex handle is owned exclusively and closed once on drop.
unsafe impl Send for MutexHandle {}
#[cfg(windows)]
// SAFETY: handle is never mutated after creation.
unsafe impl Sync for MutexHandle {}

#[cfg(windows)]
impl Drop for MutexHandle {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: exclusively owned handle from `CreateMutexW`.
            unsafe {
                windows_sys::Win32::Foundation::CloseHandle(self.0);
            }
        }
    }
}

pub struct DaemonLock {
    _file: File,
    #[cfg(windows)]
    _mutex: MutexHandle,
}

#[cfg(any(windows, test))]
pub(crate) fn daemon_mutex_name(state_dir: &Path) -> String {
    use ring::digest::{Context, SHA256};
    let normalized = state_dir
        .to_string_lossy()
        .replace('/', "\\")
        .to_ascii_lowercase();
    let mut ctx = Context::new(&SHA256);
    ctx.update(normalized.as_bytes());
    let digest = ctx.finish();
    let mut hex = String::with_capacity(16);
    for b in &digest.as_ref()[..8] {
        hex.push_str(&format!("{b:02x}"));
    }
    format!(r"Local\BatonBirdDaemon-{hex}")
}

impl DaemonLock {
    /// Acquire an exclusive per-`state_dir` daemon lock without blocking.
    pub fn acquire(state_dir: &Path) -> Result<Self> {
        let lock_path = state_dir.join("daemon.lock");
        let file = open_private_rw_lock(&lock_path).map_err(|_| "lock")?;
        file.try_lock().map_err(|_| "busy")?;

        #[cfg(windows)]
        let mutex = {
            use std::ptr::null;
            use windows_sys::Win32::{
                Foundation::{ERROR_ALREADY_EXISTS, GetLastError},
                System::Threading::CreateMutexW,
            };
            let name = daemon_mutex_name(state_dir);
            let name_w = crate::platform::fs::to_wide_null(&name);
            // SAFETY: valid NUL-terminated local mutex name.
            let handle = unsafe { CreateMutexW(null(), 0, name_w.as_ptr()) };
            if handle.is_null() {
                return Err("lock");
            }
            let guard = MutexHandle(handle);
            // SAFETY: immediately follows `CreateMutexW`.
            if unsafe { GetLastError() } == ERROR_ALREADY_EXISTS {
                return Err("busy");
            }
            guard
        };

        Ok(Self {
            _file: file,
            #[cfg(windows)]
            _mutex: mutex,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daemon_lock_rejects_second_holder_and_releases_on_drop() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-pal-lock-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        crate::platform::fs::ensure_private_dir(&dir).unwrap();
        let first = DaemonLock::acquire(&dir).unwrap();
        assert_eq!(DaemonLock::acquire(&dir).err(), Some("busy"));
        drop(first);
        let second = DaemonLock::acquire(&dir).unwrap();
        drop(second);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mutex_name_normalizes_case_and_separators() {
        let a = daemon_mutex_name(Path::new(r"C:\App\State"));
        let b = daemon_mutex_name(Path::new("c:/app/state"));
        assert_eq!(a, b);
        assert!(a.starts_with(r"Local\BatonBirdDaemon-"));
    }
}
