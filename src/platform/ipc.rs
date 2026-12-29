//! Cross-platform local IPC transport (Unix domain sockets / Windows Named Pipes).
use crate::lane_runtime::Result;
use std::{
    io::{self, Read, Write},
    path::Path,
    time::Duration,
};

#[cfg(any(windows, test))]
pub(crate) fn pipe_name_for_path(socket_path: &Path) -> String {
    let raw = socket_path.to_string_lossy();
    if raw.starts_with(r"\\.\pipe\") {
        return raw.into_owned();
    }
    use ring::digest::{Context, SHA256};
    let normalized = raw.replace('/', "\\").to_ascii_lowercase();
    let mut ctx = Context::new(&SHA256);
    ctx.update(normalized.as_bytes());
    let digest = ctx.finish();
    let mut hex = String::with_capacity(16);
    for b in &digest.as_ref()[..8] {
        hex.push_str(&format!("{b:02x}"));
    }
    format!(r"\\.\pipe\batonbird-{hex}")
}

/// Return true when a write error indicates the peer closed before reading.
pub fn is_early_write_close(err: &io::Error) -> bool {
    let base = matches!(
        err.kind(),
        io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset | io::ErrorKind::NotConnected
    );
    #[cfg(unix)]
    {
        base || err.raw_os_error() == Some(libc::EPROTOTYPE)
    }
    #[cfg(not(unix))]
    {
        base
    }
}

#[cfg(unix)]
mod imp {
    use super::*;
    use crate::platform::fs::ensure_private_dir;
    use std::{
        fs,
        os::unix::{
            fs::PermissionsExt,
            io::AsRawFd,
            net::{UnixListener, UnixStream},
        },
        path::PathBuf,
    };

    pub struct IpcStream(UnixStream);

    impl IpcStream {
        pub fn try_clone(&self) -> io::Result<Self> {
            self.0.try_clone().map(Self)
        }

        pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
            self.0.set_read_timeout(timeout)
        }

        pub fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
            self.0.set_write_timeout(timeout)
        }

        pub fn shutdown_write(&self) -> io::Result<()> {
            self.0.shutdown(std::net::Shutdown::Write)
        }

        pub(crate) fn peer_authorized(&self) -> bool {
            peer_uid_matches(&self.0)
        }
    }

    impl Read for IpcStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.0.read(buf)
        }
    }

    impl Write for IpcStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.0.flush()
        }
    }

    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    fn peer_uid_matches(stream: &UnixStream) -> bool {
        let mut euid: libc::uid_t = 0;
        let mut egid: libc::gid_t = 0;
        // SAFETY: valid file descriptor and output pointers.
        let rc = unsafe { libc::getpeereid(stream.as_raw_fd(), &mut euid, &mut egid) };
        if rc != 0 {
            return false;
        }
        // SAFETY: `geteuid` has no preconditions.
        euid == unsafe { libc::geteuid() }
    }

    #[cfg(target_os = "linux")]
    fn peer_uid_matches(stream: &UnixStream) -> bool {
        let mut cred = libc::ucred {
            pid: 0,
            uid: u32::MAX,
            gid: u32::MAX,
        };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        // SAFETY: valid socket fd, `ucred` buffer, and matching byte length.
        let rc = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&mut cred as *mut libc::ucred).cast(),
                &mut len,
            )
        };
        if rc != 0 || (len as usize) < std::mem::size_of::<libc::ucred>() {
            return false;
        }
        // SAFETY: `geteuid` has no preconditions.
        cred.uid == unsafe { libc::geteuid() }
    }

    #[cfg(not(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "linux"
    )))]
    fn peer_uid_matches(_stream: &UnixStream) -> bool {
        false
    }

    pub struct IpcListener {
        listener: UnixListener,
        path: PathBuf,
    }

    impl IpcListener {
        pub fn bind(socket_path: &Path) -> Result<Self> {
            if let Some(parent) = socket_path.parent() {
                ensure_private_dir(parent)?;
            }
            if socket_path.exists() {
                let _ = fs::remove_file(socket_path);
            }
            let listener = UnixListener::bind(socket_path).map_err(|_| "desktop_socket_bind")?;
            fs::set_permissions(socket_path, fs::Permissions::from_mode(0o600))
                .map_err(|_| "desktop_socket_mode")?;
            Ok(Self {
                listener,
                path: socket_path.to_path_buf(),
            })
        }

        pub fn accept(&mut self) -> io::Result<IpcStream> {
            let (stream, _) = self.listener.accept()?;
            Ok(IpcStream(stream))
        }
    }

    impl Drop for IpcListener {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.path);
        }
    }

    pub fn connect_ipc(socket_path: &Path, timeout: Option<Duration>) -> Result<IpcStream> {
        let stream = UnixStream::connect(socket_path).map_err(|_| "desktop_socket_connect")?;
        if let Some(t) = timeout {
            let _ = stream.set_read_timeout(Some(t));
            let _ = stream.set_write_timeout(Some(t));
        }
        Ok(IpcStream(stream))
    }

    pub fn wake_ipc_listener(socket_path: &Path) {
        let _ = UnixStream::connect(socket_path);
    }
}

#[cfg(windows)]
mod imp {
    use super::*;
    use crate::platform::fs::{
        ensure_private_dir, to_wide_null, with_user_only_security_attributes,
    };
    use std::{
        ptr::{null, null_mut},
        sync::Arc,
        time::Instant,
    };
    use windows_sys::Win32::{
        Foundation::{
            CloseHandle, DUPLICATE_SAME_ACCESS, DuplicateHandle, ERROR_BROKEN_PIPE,
            ERROR_IO_INCOMPLETE, ERROR_IO_PENDING, ERROR_NO_DATA, ERROR_PIPE_BUSY,
            ERROR_PIPE_CONNECTED, GENERIC_READ, GENERIC_WRITE, GetLastError, HANDLE,
            INVALID_HANDLE_VALUE, WAIT_OBJECT_0, WAIT_TIMEOUT,
        },
        Storage::FileSystem::{
            CreateFileW, FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, OPEN_EXISTING,
            PIPE_ACCESS_DUPLEX, ReadFile, WriteFile,
        },
        System::{
            IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED},
            Pipes::{
                ConnectNamedPipe, CreateNamedPipeW, PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS,
                PIPE_TYPE_BYTE, PIPE_WAIT, WaitNamedPipeW,
            },
            Threading::{CreateEventW, GetCurrentProcess, INFINITE, WaitForSingleObject},
        },
    };

    const PIPE_BUF_BYTES: u32 = 64 * 1024;
    const PIPE_MAX_INSTANCES: u32 = 255;

    struct RawPipeHandle {
        handle: HANDLE,
    }

    // SAFETY: Windows pipe handles may be transferred and duplicated across threads.
    unsafe impl Send for RawPipeHandle {}
    // SAFETY: overlapped reads/writes synchronize via per-operation events.
    unsafe impl Sync for RawPipeHandle {}

    impl Drop for RawPipeHandle {
        fn drop(&mut self) {
            if !self.handle.is_null() && self.handle != INVALID_HANDLE_VALUE {
                // SAFETY: each accepted connection owns a unique pipe instance handle.
                // Closing without `FlushFileBuffers`/`DisconnectNamedPipe` avoids
                // symmetric deadlocks when a peer has unread bytes and lets the client
                // drain any queued response before observing EOF (`ERROR_BROKEN_PIPE`).
                unsafe {
                    CloseHandle(self.handle);
                }
            }
        }
    }

    struct EventGuard(HANDLE);

    impl Drop for EventGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: exclusively owned event handle.
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    fn timeout_to_ms(timeout: Option<Duration>) -> u32 {
        match timeout {
            Some(d) => d.as_millis().clamp(1, u32::MAX as u128 - 1) as u32,
            None => INFINITE,
        }
    }

    fn create_manual_event() -> io::Result<EventGuard> {
        // SAFETY: anonymous manual-reset unsignaled event.
        let ev = unsafe { CreateEventW(null(), 1, 0, null()) };
        if ev.is_null() {
            return Err(io::Error::from_raw_os_error(unsafe {
                GetLastError() as i32
            }));
        }
        Ok(EventGuard(ev))
    }

    fn wait_overlapped(
        handle: HANDLE,
        ov: &mut OVERLAPPED,
        event: HANDLE,
        timeout: Option<Duration>,
    ) -> io::Result<u32> {
        let wait_rc = unsafe { WaitForSingleObject(event, timeout_to_ms(timeout)) };
        if wait_rc == WAIT_TIMEOUT {
            // SAFETY: cancel pending I/O and wait until kernel releases `ov`/buffer.
            unsafe {
                CancelIoEx(handle, ov);
                let mut ignored = 0u32;
                let _ = GetOverlappedResult(handle, ov, &mut ignored, 1);
            }
            return Err(io::Error::new(io::ErrorKind::TimedOut, "pipe_timeout"));
        }
        if wait_rc != WAIT_OBJECT_0 {
            unsafe {
                CancelIoEx(handle, ov);
                let mut ignored = 0u32;
                let _ = GetOverlappedResult(handle, ov, &mut ignored, 1);
            }
            return Err(io::Error::from_raw_os_error(unsafe {
                GetLastError() as i32
            }));
        }
        let mut transferred = 0u32;
        // SAFETY: event signaled; retrieve final byte count and error status.
        let ok = unsafe { GetOverlappedResult(handle, ov, &mut transferred, 0) };
        if ok == 0 {
            let err = unsafe { GetLastError() };
            return Err(io::Error::from_raw_os_error(err as i32));
        }
        Ok(transferred)
    }

    pub struct IpcStream {
        inner: Arc<RawPipeHandle>,
        read_timeout: Option<Duration>,
        write_timeout: Option<Duration>,
    }

    impl IpcStream {
        pub fn try_clone(&self) -> io::Result<Self> {
            let mut dup: HANDLE = null_mut();
            let proc_handle = unsafe { GetCurrentProcess() };
            // SAFETY: duplicates handle within current process with same access.
            let ok = unsafe {
                DuplicateHandle(
                    proc_handle,
                    self.inner.handle,
                    proc_handle,
                    &mut dup,
                    0,
                    0,
                    DUPLICATE_SAME_ACCESS,
                )
            };
            if ok == 0 || dup.is_null() {
                return Err(io::Error::from_raw_os_error(unsafe {
                    GetLastError() as i32
                }));
            }
            Ok(Self {
                inner: Arc::new(RawPipeHandle { handle: dup }),
                read_timeout: self.read_timeout,
                write_timeout: self.write_timeout,
            })
        }

        pub fn set_read_timeout(&self, _timeout: Option<Duration>) -> io::Result<()> {
            // Note: `IpcStream` is shared behind immutable refs in existing callers;
            // timeouts are configured through `set_read_timeout_mut` or connect/accept helpers.
            Ok(())
        }

        pub fn set_write_timeout(&self, _timeout: Option<Duration>) -> io::Result<()> {
            Ok(())
        }

        pub fn set_read_timeout_mut(&mut self, timeout: Option<Duration>) {
            self.read_timeout = timeout;
        }

        pub fn set_write_timeout_mut(&mut self, timeout: Option<Duration>) {
            self.write_timeout = timeout;
        }

        pub fn shutdown_write(&self) -> io::Result<()> {
            // `WriteFile` writes directly to the kernel pipe buffer; avoid
            // `FlushFileBuffers` because it blocks until the peer drains reads.
            Ok(())
        }

        pub(crate) fn peer_authorized(&self) -> bool {
            // Pipe ACL enforces `D:P(A;;GA;;;<USER_SID>)` plus `PIPE_REJECT_REMOTE_CLIENTS`.
            true
        }
    }

    impl Read for IpcStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if buf.is_empty() {
                return Ok(0);
            }
            let event = create_manual_event()?;
            let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
            ov.hEvent = event.0;
            let mut read_n = 0u32;
            let max_len = buf.len().min(u32::MAX as usize) as u32;
            // SAFETY: `buf` and `ov` stay valid until synchronous return or `wait_overlapped` completes.
            let ok = unsafe {
                ReadFile(
                    self.inner.handle,
                    buf.as_mut_ptr(),
                    max_len,
                    &mut read_n,
                    &mut ov,
                )
            };
            if ok != 0 {
                return Ok(read_n as usize);
            }
            let err = unsafe { GetLastError() };
            if err == ERROR_BROKEN_PIPE || err == ERROR_NO_DATA {
                return Ok(0);
            }
            if err != ERROR_IO_PENDING {
                return Err(io::Error::from_raw_os_error(err as i32));
            }
            match wait_overlapped(self.inner.handle, &mut ov, event.0, self.read_timeout) {
                Ok(n) => Ok(n as usize),
                Err(e)
                    if matches!(
                        e.raw_os_error().map(|v| v as u32),
                        Some(ERROR_BROKEN_PIPE | ERROR_NO_DATA)
                    ) =>
                {
                    Ok(0)
                }
                Err(e) => Err(e),
            }
        }
    }

    impl Write for IpcStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if buf.is_empty() {
                return Ok(0);
            }
            let event = create_manual_event()?;
            let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
            ov.hEvent = event.0;
            let mut written = 0u32;
            let max_len = buf.len().min(u32::MAX as usize) as u32;
            // SAFETY: `buf` and `ov` stay valid until synchronous return or `wait_overlapped` completes.
            let ok = unsafe {
                WriteFile(
                    self.inner.handle,
                    buf.as_ptr(),
                    max_len,
                    &mut written,
                    &mut ov,
                )
            };
            if ok != 0 {
                return Ok(written as usize);
            }
            let err = unsafe { GetLastError() };
            if err == ERROR_BROKEN_PIPE || err == ERROR_NO_DATA {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "pipe_closed"));
            }
            if err != ERROR_IO_PENDING {
                return Err(io::Error::from_raw_os_error(err as i32));
            }
            match wait_overlapped(self.inner.handle, &mut ov, event.0, self.write_timeout) {
                Ok(n) => Ok(n as usize),
                Err(e)
                    if matches!(
                        e.raw_os_error().map(|v| v as u32),
                        Some(ERROR_BROKEN_PIPE | ERROR_NO_DATA)
                    ) =>
                {
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, "pipe_closed"))
                }
                Err(e) => Err(e),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            // Kernel pipe writes need no blocking `FlushFileBuffers` roundtrip.
            Ok(())
        }
    }

    fn create_server_pipe_instance(pipe_w: &[u16], first: bool) -> io::Result<HANDLE> {
        let open_mode = PIPE_ACCESS_DUPLEX
            | FILE_FLAG_OVERLAPPED
            | if first {
                FILE_FLAG_FIRST_PIPE_INSTANCE
            } else {
                0
            };
        let pipe_mode =
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS;
        with_user_only_security_attributes(|sa| {
            // SAFETY: valid wide pipe name and user-only SDDL security attributes.
            let handle = unsafe {
                CreateNamedPipeW(
                    pipe_w.as_ptr(),
                    open_mode,
                    pipe_mode,
                    PIPE_MAX_INSTANCES,
                    PIPE_BUF_BYTES,
                    PIPE_BUF_BYTES,
                    0,
                    sa,
                )
            };
            if handle == INVALID_HANDLE_VALUE || handle.is_null() {
                return Err(io::Error::from_raw_os_error(unsafe {
                    GetLastError() as i32
                }));
            }
            Ok(handle)
        })
    }

    pub struct IpcListener {
        pipe_w: Vec<u16>,
        next_handle: Option<RawPipeHandle>,
    }

    impl IpcListener {
        pub fn bind(socket_path: &Path) -> Result<Self> {
            if let Some(parent) = socket_path.parent() {
                ensure_private_dir(parent)?;
            }
            let pipe_name = pipe_name_for_path(socket_path);
            let pipe_w = to_wide_null(&pipe_name);
            let first_handle =
                create_server_pipe_instance(&pipe_w, true).map_err(|_| "desktop_socket_bind")?;
            Ok(Self {
                pipe_w,
                next_handle: Some(RawPipeHandle {
                    handle: first_handle,
                }),
            })
        }

        pub fn accept(&mut self) -> io::Result<IpcStream> {
            let current = match self.next_handle.take() {
                Some(h) => h,
                None => RawPipeHandle {
                    handle: create_server_pipe_instance(&self.pipe_w, false)?,
                },
            };
            let event = create_manual_event()?;
            let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
            ov.hEvent = event.0;
            // SAFETY: overlapped accept against freshly created server pipe instance.
            let ok = unsafe { ConnectNamedPipe(current.handle, &mut ov) };
            if ok == 0 {
                let err = unsafe { GetLastError() };
                if err == ERROR_IO_PENDING {
                    let _ = wait_overlapped(current.handle, &mut ov, event.0, None)?;
                } else if err != ERROR_PIPE_CONNECTED && err != ERROR_IO_INCOMPLETE {
                    return Err(io::Error::from_raw_os_error(err as i32));
                }
            }
            // Pre-create next instance before returning so concurrent clients never hit ENOENT.
            if let Ok(next) = create_server_pipe_instance(&self.pipe_w, false) {
                self.next_handle = Some(RawPipeHandle { handle: next });
            }
            Ok(IpcStream {
                inner: Arc::new(current),
                read_timeout: None,
                write_timeout: None,
            })
        }
    }

    pub fn connect_ipc(socket_path: &Path, timeout: Option<Duration>) -> Result<IpcStream> {
        let pipe_name = pipe_name_for_path(socket_path);
        let pipe_w = to_wide_null(&pipe_name);
        let deadline = timeout.map(|d| Instant::now() + d);
        loop {
            // SAFETY: opens existing local named pipe in overlapped mode.
            let handle = unsafe {
                CreateFileW(
                    pipe_w.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    0,
                    null(),
                    OPEN_EXISTING,
                    FILE_FLAG_OVERLAPPED,
                    null_mut(),
                )
            };
            if handle != INVALID_HANDLE_VALUE && !handle.is_null() {
                return Ok(IpcStream {
                    inner: Arc::new(RawPipeHandle { handle }),
                    read_timeout: timeout,
                    write_timeout: timeout,
                });
            }
            let err = unsafe { GetLastError() };
            if err == ERROR_PIPE_BUSY {
                let wait_ms = deadline
                    .and_then(|dl| dl.checked_duration_since(Instant::now()))
                    .map_or(2000u32, |rem| rem.as_millis().clamp(1, 2000) as u32);
                if deadline.is_some_and(|dl| Instant::now() >= dl) {
                    return Err("desktop_socket_connect");
                }
                // SAFETY: waits briefly for a free server pipe instance.
                unsafe {
                    WaitNamedPipeW(pipe_w.as_ptr(), wait_ms);
                }
                continue;
            }
            return Err("desktop_socket_connect");
        }
    }

    pub fn wake_ipc_listener(socket_path: &Path) {
        let _ = connect_ipc(socket_path, Some(Duration::from_millis(500)));
    }
}

pub use imp::{IpcListener, IpcStream, connect_ipc, wake_ipc_listener};

#[cfg(unix)]
pub fn set_stream_read_timeout(stream: &mut IpcStream, timeout: Option<Duration>) {
    let _ = stream.set_read_timeout(timeout);
}

#[cfg(windows)]
pub fn set_stream_read_timeout(stream: &mut IpcStream, timeout: Option<Duration>) {
    stream.set_read_timeout_mut(timeout);
}

#[cfg(unix)]
pub fn set_stream_write_timeout(stream: &mut IpcStream, timeout: Option<Duration>) {
    let _ = stream.set_write_timeout(timeout);
}

#[cfg(windows)]
pub fn set_stream_write_timeout(stream: &mut IpcStream, timeout: Option<Duration>) {
    stream.set_write_timeout_mut(timeout);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn pipe_name_preserves_explicit_pipe_and_hashes_file_paths() {
        let explicit = r"\\.\pipe\custom-pipe";
        assert_eq!(pipe_name_for_path(Path::new(explicit)), explicit);
        let a = pipe_name_for_path(Path::new(r"D:\App\State\desktop.sock"));
        let b = pipe_name_for_path(Path::new("d:/app/state/desktop.sock"));
        assert_eq!(a, b);
        assert!(a.starts_with(r"\\.\pipe\batonbird-"));
    }

    #[test]
    fn ipc_roundtrip_transfers_line() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-pal-ipc-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let sock = dir.join("desktop.sock");
        let mut listener = IpcListener::bind(&sock).unwrap();
        let sock_client = sock.clone();
        let server = thread::spawn(move || {
            let mut conn = listener.accept().unwrap();
            assert!(conn.peer_authorized());
            let mut buf = [0u8; 32];
            let n = conn.read(&mut buf).unwrap();
            assert_eq!(&buf[..n], b"ping\n");
            conn.write_all(b"pong\n").unwrap();
            conn.flush().unwrap();
        });
        let mut client = connect_ipc(&sock_client, Some(Duration::from_secs(3))).unwrap();
        client.write_all(b"ping\n").unwrap();
        client.flush().unwrap();
        let mut resp = [0u8; 32];
        let n = client.read(&mut resp).unwrap();
        assert_eq!(&resp[..n], b"pong\n");
        server.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ipc_busy_write_without_reading_request_never_deadlocks() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-pal-ipc-busy-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let sock = dir.join("desktop.sock");
        let mut listener = IpcListener::bind(&sock).unwrap();
        let sock_client = sock.clone();
        let server = thread::spawn(move || {
            let mut conn = listener.accept().unwrap();
            // Intentionally do not read the client's request before replying and closing.
            conn.write_all(b"{\"ok\":false,\"error\":\"ipc_busy\"}\n")
                .unwrap();
            conn.flush().unwrap();
            let _ = conn.shutdown_write();
        });
        let mut client = connect_ipc(&sock_client, Some(Duration::from_secs(3))).unwrap();
        client.write_all(b"{\"op\":\"status\"}\n").unwrap();
        client.flush().unwrap();
        let mut resp = String::new();
        {
            use std::io::BufRead;
            std::io::BufReader::new(&mut client)
                .read_line(&mut resp)
                .unwrap();
        }
        assert_eq!(resp, "{\"ok\":false,\"error\":\"ipc_busy\"}\n");
        server.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
