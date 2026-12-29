//! Graceful shutdown signal registration (POSIX signals / Windows Console Ctrl Handler).
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(windows)]
use std::sync::atomic::AtomicPtr;

#[cfg(windows)]
static WINDOWS_STOP_FLAG: AtomicPtr<AtomicBool> = AtomicPtr::new(std::ptr::null_mut());

#[cfg(unix)]
static UNIX_STOP_FLAG: std::sync::atomic::AtomicPtr<AtomicBool> =
    std::sync::atomic::AtomicPtr::new(std::ptr::null_mut());

#[cfg(unix)]
extern "C" fn handle_unix_stop(_sig: libc::c_int) {
    let ptr = UNIX_STOP_FLAG.load(Ordering::Acquire);
    if !ptr.is_null() {
        // SAFETY: points to a `'static AtomicBool`; atomic store is async-signal-safe.
        unsafe {
            (*ptr).store(true, Ordering::Release);
        }
    }
}

#[cfg(windows)]
unsafe extern "system" fn handle_windows_ctrl(
    ctrl_type: u32,
) -> windows_sys::Win32::Foundation::BOOL {
    use windows_sys::Win32::System::Console::{
        CTRL_BREAK_EVENT, CTRL_C_EVENT, CTRL_CLOSE_EVENT, CTRL_LOGOFF_EVENT, CTRL_SHUTDOWN_EVENT,
    };
    if matches!(
        ctrl_type,
        CTRL_C_EVENT
            | CTRL_BREAK_EVENT
            | CTRL_CLOSE_EVENT
            | CTRL_LOGOFF_EVENT
            | CTRL_SHUTDOWN_EVENT
    ) {
        let ptr = WINDOWS_STOP_FLAG.load(Ordering::Acquire);
        if !ptr.is_null() {
            // SAFETY: points to a `'static AtomicBool`.
            unsafe {
                (*ptr).store(true, Ordering::Release);
            }
        }
        return 1;
    }
    0
}

/// Register OS stop handlers that flip `stopping` to `true`.
pub fn install_stop_handlers(stopping: &'static AtomicBool) {
    #[cfg(unix)]
    {
        UNIX_STOP_FLAG.store(std::ptr::from_ref(stopping).cast_mut(), Ordering::Release);
        // SAFETY: `handle_unix_stop` only performs an atomic store.
        unsafe {
            libc::signal(
                libc::SIGTERM,
                handle_unix_stop as *const () as libc::sighandler_t,
            );
            libc::signal(
                libc::SIGINT,
                handle_unix_stop as *const () as libc::sighandler_t,
            );
        }
    }
    #[cfg(windows)]
    {
        WINDOWS_STOP_FLAG.store(std::ptr::from_ref(stopping).cast_mut(), Ordering::Release);
        // SAFETY: registers static extern "system" handler callback.
        unsafe {
            windows_sys::Win32::System::Console::SetConsoleCtrlHandler(
                Some(handle_windows_ctrl),
                1,
            );
        }
    }
}
