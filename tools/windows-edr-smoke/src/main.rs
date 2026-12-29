use serde_json::{Value, json};
use std::{
    env,
    io::{Read, Write},
    net::{TcpStream, ToSocketAddrs},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use tungstenite::{Message, protocol::WebSocketConfig};

const DEFAULT_DISCORD_WSS: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
const DEFAULT_HOLD_SECS: u64 = 5;
const MAX_HOLD_SECS: u64 = 30;
const NET_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_WS_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;
#[cfg(windows)]
const SYNCHRONIZE_RIGHT: u32 = 0x0010_0000;
#[cfg(windows)]
const SMOKE_CRED_TARGET: &str = "batonbird-edr-smoke-test";
#[cfg(windows)]
const SMOKE_TASK_NAME: &str = "BatonBirdPhase05Smoke";

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedUrl {
    host: String,
    port: u16,
    path_and_query: String,
    raw: String,
}

#[derive(Clone, Debug)]
struct CliOptions {
    discord_wss: String,
    https_url: Option<String>,
    extra_wss_url: Option<String>,
    hold_secs: u64,
    skip_network: bool,
    run_schtasks: bool,
    as_json: bool,
}

#[derive(Clone, Debug)]
enum SubMode {
    Run(CliOptions),
    Help,
    ChildEcho,
    ChildTreeWorker,
    ChildSleep(u64),
    SchtasksChild(PathBuf),
    SidecarEnvProbe(PathBuf),
}

#[derive(Clone, Debug)]
struct CheckReport {
    name: &'static str,
    status: &'static str, // "PASS", "FAIL", "SKIP"
    elapsed_ms: u64,
    detail: String,
}

impl CheckReport {
    fn pass(name: &'static str, started: Instant, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: "PASS",
            elapsed_ms: started.elapsed().as_millis() as u64,
            detail: detail.into(),
        }
    }

    fn fail(name: &'static str, started: Instant, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: "FAIL",
            elapsed_ms: started.elapsed().as_millis() as u64,
            detail: detail.into(),
        }
    }

    fn skip(name: &'static str, started: Instant, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: "SKIP",
            elapsed_ms: started.elapsed().as_millis() as u64,
            detail: detail.into(),
        }
    }

    fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "status": self.status,
            "elapsed_ms": self.elapsed_ms,
            "detail": self.detail,
        })
    }
}

fn parse_url(raw: &str, allowed_schemes: &[&str]) -> Result<ParsedUrl, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("invalid_url_chars".to_owned());
    }
    let (scheme, rest) = trimmed
        .split_once("://")
        .ok_or_else(|| "missing_scheme".to_owned())?;
    let scheme_lc = scheme.to_ascii_lowercase();
    if !allowed_schemes.iter().any(|s| *s == scheme_lc) {
        return Err(format!("unsupported_scheme:{scheme_lc}"));
    }
    let (authority, path_and_query) = match rest.find('/') {
        Some(idx) => (&rest[..idx], rest[idx..].to_owned()),
        None => (rest, "/".to_owned()),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err("invalid_authority".to_owned());
    }
    let (host, port) = if let Some(after_bracket) = authority.strip_prefix('[') {
        let (ipv6, tail) = after_bracket
            .split_once(']')
            .ok_or_else(|| "invalid_ipv6".to_owned())?;
        let p = if let Some(port_s) = tail.strip_prefix(':') {
            port_s.parse::<u16>().map_err(|_| "invalid_port")?
        } else if tail.is_empty() {
            443
        } else {
            return Err("invalid_ipv6_tail".to_owned());
        };
        (ipv6.to_owned(), p)
    } else if let Some((h, port_s)) = authority.rsplit_once(':') {
        let p = port_s.parse::<u16>().map_err(|_| "invalid_port")?;
        (h.to_owned(), p)
    } else {
        (authority.to_owned(), 443)
    };
    if host.is_empty() || port == 0 {
        return Err("empty_host_or_port".to_owned());
    }
    Ok(ParsedUrl {
        host,
        port,
        path_and_query,
        raw: trimmed.to_owned(),
    })
}

fn validate_loopback_ls_address(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.contains("://")
        || trimmed.contains('/')
        || trimmed.contains('?')
        || trimmed.contains('#')
        || trimmed.contains('@')
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return false;
    }
    let (host, port_str) = if let Some(rest) = trimmed.strip_prefix("[::1]:") {
        ("[::1]", rest)
    } else if let Some((h, p)) = trimmed.rsplit_once(':') {
        (h, p)
    } else {
        return false;
    };
    if !matches!(host, "localhost" | "127.0.0.1" | "[::1]") {
        return false;
    }
    port_str.parse::<u16>().is_ok_and(|p| p > 0)
}

#[cfg(any(windows, test))]
fn build_user_only_pipe_sddl(user_sid: &str) -> String {
    format!("D:P(A;;GA;;;{user_sid})")
}

fn parse_args(args: &[String]) -> Result<SubMode, String> {
    if args.len() == 1 {
        return Ok(SubMode::Run(CliOptions {
            discord_wss: DEFAULT_DISCORD_WSS.to_owned(),
            https_url: None,
            extra_wss_url: None,
            hold_secs: DEFAULT_HOLD_SECS,
            skip_network: false,
            run_schtasks: false,
            as_json: false,
        }));
    }
    match args[1].as_str() {
        "--help" | "-h" => return Ok(SubMode::Help),
        "--child-echo" => return Ok(SubMode::ChildEcho),
        "--child-tree-worker" => return Ok(SubMode::ChildTreeWorker),
        "--child-sleep" => {
            let ms = args
                .get(2)
                .ok_or("missing_sleep_ms")?
                .parse::<u64>()
                .map_err(|_| "bad_sleep_ms")?;
            return Ok(SubMode::ChildSleep(ms));
        }
        "--schtasks-child" => {
            let p = args.get(2).ok_or("missing_log_path")?;
            return Ok(SubMode::SchtasksChild(PathBuf::from(p)));
        }
        "--sidecar-env-probe" => {
            let p = args.get(2).ok_or("missing_probe_path")?;
            return Ok(SubMode::SidecarEnvProbe(PathBuf::from(p)));
        }
        _ => {}
    }

    let mut opts = CliOptions {
        discord_wss: DEFAULT_DISCORD_WSS.to_owned(),
        https_url: None,
        extra_wss_url: None,
        hold_secs: DEFAULT_HOLD_SECS,
        skip_network: false,
        run_schtasks: false,
        as_json: false,
    };
    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--discord-wss" => {
                i += 1;
                let v = args.get(i).ok_or("missing_discord_wss")?;
                parse_url(v, &["wss"])?;
                opts.discord_wss = v.clone();
            }
            "--https-url" => {
                i += 1;
                let v = args.get(i).ok_or("missing_https_url")?;
                parse_url(v, &["https"])?;
                opts.https_url = Some(v.clone());
            }
            "--extra-wss-url" => {
                i += 1;
                let v = args.get(i).ok_or("missing_extra_wss_url")?;
                parse_url(v, &["wss"])?;
                opts.extra_wss_url = Some(v.clone());
            }
            "--hold-secs" => {
                i += 1;
                let n = args
                    .get(i)
                    .ok_or("missing_hold_secs")?
                    .parse::<u64>()
                    .map_err(|_| "bad_hold_secs")?;
                if !(1..=MAX_HOLD_SECS).contains(&n) {
                    return Err("hold_secs_out_of_range".to_owned());
                }
                opts.hold_secs = n;
            }
            "--skip-network" => opts.skip_network = true,
            "--run-schtasks" => opts.run_schtasks = true,
            "--json" => opts.as_json = true,
            other => return Err(format!("unknown_flag:{other}")),
        }
        i += 1;
    }
    Ok(SubMode::Run(opts))
}

fn print_help() {
    println!(
        "batonbird-edr-smoke 0.17.0-smoke.1\n\
         Read-only, self-cleaning Windows environment preflight for BatonBird.\n\n\
         USAGE:\n\
           batonbird-edr-smoke [OPTIONS]\n\n\
         OPTIONS:\n\
           --discord-wss <URL>    Discord gateway WSS URL (default: {DEFAULT_DISCORD_WSS})\n\
           --https-url <URL>      Optional HTTPS URL for TLS + Upgrade header probe\n\
           --extra-wss-url <URL>  Optional extra WSS URL for 101 + Ping/Pong probe\n\
           --hold-secs <1..=30>   Seconds to hold WSS connection (default: {DEFAULT_HOLD_SECS})\n\
           --skip-network         Skip outbound TLS/WSS probes\n\
           --run-schtasks         Create, run, verify, and delete one-shot Task Scheduler check\n\
           --json                 Append single-line JSON summary\n\
           --help                 Show this help\n\n\
         INTERNAL PROBES:\n\
           --sidecar-env-probe <PATH>  Write sanitized env check JSON (never logs CSRF token)"
    );
}

fn current_session_id() -> Option<u32> {
    #[cfg(windows)]
    {
        let mut session_id: u32 = 0;
        let pid = unsafe { windows_sys::Win32::System::Threading::GetCurrentProcessId() };
        let ok = unsafe {
            windows_sys::Win32::System::RemoteDesktop::ProcessIdToSessionId(pid, &mut session_id)
        };
        (ok != 0).then_some(session_id)
    }
    #[cfg(not(windows))]
    {
        None
    }
}

fn run_sidecar_env_probe(out_path: &Path) -> ExitCode {
    let ls_addr = env::var("ANTIGRAVITY_LS_ADDRESS").ok();
    let csrf_len = env::var("ANTIGRAVITY_CSRF_TOKEN").ok().map(|s| s.len());
    let payload = json!({
        "ok": true,
        "pid": std::process::id(),
        "session_id": current_session_id(),
        "ls_address_present": ls_addr.is_some(),
        "ls_address_value": ls_addr.as_deref().unwrap_or(""),
        "ls_address_valid_loopback_host_port": ls_addr.as_deref().is_some_and(validate_loopback_ls_address),
        "csrf_token_present": csrf_len.is_some_and(|n| n > 0),
        "csrf_token_len": csrf_len.unwrap_or(0),
    });
    if let Some(parent) = out_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    match serde_json::to_vec_pretty(&payload)
        .ok()
        .and_then(|mut bytes| {
            bytes.push(b'\n');
            std::fs::write(out_path, bytes).ok()
        }) {
        Some(()) => ExitCode::SUCCESS,
        None => ExitCode::FAILURE,
    }
}

fn run_schtasks_child(log_path: &Path) -> ExitCode {
    let pid = std::process::id();
    let sid = current_session_id()
        .map(|s| s.to_string())
        .unwrap_or_else(|| "unknown".to_owned());
    let line = format!("SCHTASKS_OK pid={pid} session={sid}\n");
    if let Some(parent) = log_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    match std::fs::write(log_path, line.as_bytes()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

fn run_child_tree_worker() -> ExitCode {
    use std::io::BufRead;
    let stdin = std::io::stdin();
    let mut line = String::new();
    if stdin.lock().read_line(&mut line).is_err() {
        return ExitCode::FAILURE;
    }
    let Ok(exe) = env::current_exe() else {
        return ExitCode::FAILURE;
    };
    let mut cmd = std::process::Command::new(exe);
    cmd.args(["--child-sleep", "30000"]);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let Ok(mut child) = cmd.spawn() else {
        return ExitCode::FAILURE;
    };
    println!("GRANDCHILD {}", child.id());
    let _ = std::io::stdout().flush();
    thread::sleep(Duration::from_secs(30));
    let _ = child.kill();
    let _ = child.wait();
    ExitCode::SUCCESS
}

fn check_runtime_env() -> CheckReport {
    let started = Instant::now();
    let exe = env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "unknown".to_owned());
    let pid = std::process::id();
    let arch = env::consts::ARCH;
    let os = env::consts::OS;
    let session = current_session_id()
        .map(|s| s.to_string())
        .unwrap_or_else(|| "n/a".to_owned());
    CheckReport::pass(
        "runtime_env",
        started,
        format!("os={os} arch={arch} pid={pid} session={session} exe={exe}"),
    )
}

#[cfg(windows)]
fn check_job_object_subprocess() -> CheckReport {
    use std::{
        io::{BufRead, BufReader},
        mem::size_of,
        os::windows::{io::AsRawHandle, process::CommandExt},
        process::{Command, Stdio},
        ptr::null,
    };
    use windows_sys::Win32::{
        Foundation::{CloseHandle, HANDLE, WAIT_OBJECT_0},
        System::{
            JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
                SetInformationJobObject, TerminateJobObject,
            },
            Threading::{OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject},
        },
    };

    let started = Instant::now();
    let exe = match env::current_exe() {
        Ok(p) => p,
        Err(e) => return CheckReport::fail("job_object_subprocess", started, format!("exe:{e}")),
    };

    // 2a: CREATE_NO_WINDOW harmless echo child.
    let echo_out = match Command::new(&exe)
        .arg("--child-echo")
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
    {
        Ok(o) => o,
        Err(e) => {
            return CheckReport::fail("job_object_subprocess", started, format!("echo_spawn:{e}"));
        }
    };
    let echo_text = String::from_utf8_lossy(&echo_out.stdout).trim().to_owned();
    if !echo_out.status.success() || echo_text != "batonbird-child-ok" {
        return CheckReport::fail(
            "job_object_subprocess",
            started,
            format!("echo_mismatch status={} out={echo_text}", echo_out.status),
        );
    }

    // 2b: Nested Job Object with KILL_ON_JOB_CLOSE + grandchild termination proof.
    let job: HANDLE = unsafe { CreateJobObjectW(null(), null()) };
    if job.is_null() {
        let code = unsafe { windows_sys::Win32::Foundation::GetLastError() };
        return CheckReport::fail(
            "job_object_subprocess",
            started,
            format!("create_job:{code}"),
        );
    }
    struct HandleGuard(HANDLE);
    impl Drop for HandleGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }
    let job_guard = HandleGuard(job);

    let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    let set_ok = unsafe {
        SetInformationJobObject(
            job_guard.0,
            JobObjectExtendedLimitInformation,
            &info as *const _ as *const _,
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    };
    if set_ok == 0 {
        let code = unsafe { windows_sys::Win32::Foundation::GetLastError() };
        return CheckReport::fail(
            "job_object_subprocess",
            started,
            format!("set_job_info:{code}"),
        );
    }

    let mut worker = match Command::new(&exe)
        .arg("--child-tree-worker")
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            return CheckReport::fail(
                "job_object_subprocess",
                started,
                format!("worker_spawn:{e}"),
            );
        }
    };

    let assigned = unsafe { AssignProcessToJobObject(job_guard.0, worker.as_raw_handle()) };
    if assigned == 0 {
        let code = unsafe { windows_sys::Win32::Foundation::GetLastError() };
        let _ = worker.kill();
        let _ = worker.wait();
        return CheckReport::fail(
            "job_object_subprocess",
            started,
            format!("assign_job:{code}"),
        );
    }

    if let Some(mut stdin) = worker.stdin.take() {
        let _ = stdin.write_all(b"GO\n");
        let _ = stdin.flush();
    } else {
        let _ = worker.kill();
        let _ = worker.wait();
        return CheckReport::fail("job_object_subprocess", started, "worker_stdin_missing");
    }

    let Some(stdout) = worker.stdout.take() else {
        let _ = worker.kill();
        let _ = worker.wait();
        return CheckReport::fail("job_object_subprocess", started, "worker_stdout_missing");
    };
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    if reader.read_line(&mut line).is_err() {
        let _ = worker.kill();
        let _ = worker.wait();
        return CheckReport::fail("job_object_subprocess", started, "grandchild_read_failed");
    }
    let Some(gpid_str) = line.trim().strip_prefix("GRANDCHILD ") else {
        let _ = worker.kill();
        let _ = worker.wait();
        return CheckReport::fail(
            "job_object_subprocess",
            started,
            format!("grandchild_line_bad:{line}"),
        );
    };
    let Ok(gpid) = gpid_str.parse::<u32>() else {
        let _ = worker.kill();
        let _ = worker.wait();
        return CheckReport::fail("job_object_subprocess", started, "grandchild_pid_bad");
    };

    let g_handle = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE_RIGHT,
            0,
            gpid,
        )
    };
    let g_guard = HandleGuard(g_handle);

    let term_ok = unsafe { TerminateJobObject(job_guard.0, 1) };
    if term_ok == 0 {
        let code = unsafe { windows_sys::Win32::Foundation::GetLastError() };
        let _ = worker.kill();
        let _ = worker.wait();
        return CheckReport::fail(
            "job_object_subprocess",
            started,
            format!("terminate_job:{code}"),
        );
    }
    let _ = worker.wait();

    if !g_guard.0.is_null() {
        let wait_rc = unsafe { WaitForSingleObject(g_guard.0, 3000) };
        if wait_rc != WAIT_OBJECT_0 {
            return CheckReport::fail(
                "job_object_subprocess",
                started,
                format!("grandchild_alive_after_terminate rc={wait_rc} gpid={gpid}"),
            );
        }
    }

    CheckReport::pass(
        "job_object_subprocess",
        started,
        format!("echo=ok nested_job=ok grandchild_pid={gpid} reaped=true"),
    )
}

#[cfg(not(windows))]
fn check_job_object_subprocess() -> CheckReport {
    CheckReport::skip("job_object_subprocess", Instant::now(), "non_windows_host")
}

#[cfg(windows)]
fn to_wide_null(s: &str) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    std::ffi::OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

#[cfg(windows)]
fn current_user_sid_string() -> Result<String, String> {
    use std::{ffi::c_void, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{CloseHandle, GetLastError, HANDLE, LocalFree},
        Security::{
            Authorization::ConvertSidToStringSidW, GetTokenInformation, TOKEN_QUERY, TOKEN_USER,
            TokenUser,
        },
        System::Threading::{GetCurrentProcess, OpenProcessToken},
    };

    let mut token: HANDLE = null_mut();
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) };
    if ok == 0 {
        return Err(format!("open_token:{}", unsafe { GetLastError() }));
    }
    struct TokenGuard(HANDLE);
    impl Drop for TokenGuard {
        fn drop(&mut self) {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
    let _token_guard = TokenGuard(token);

    let mut needed: u32 = 0;
    unsafe {
        GetTokenInformation(token, TokenUser, null_mut(), 0, &mut needed);
    }
    if needed == 0 {
        return Err("token_info_size_zero".to_owned());
    }
    let mut buf = vec![0u8; needed as usize];
    let ok = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            buf.as_mut_ptr() as *mut c_void,
            needed,
            &mut needed,
        )
    };
    if ok == 0 {
        return Err(format!("get_token_info:{}", unsafe { GetLastError() }));
    }
    let user = unsafe { &*(buf.as_ptr() as *const TOKEN_USER) };
    let mut sid_str_ptr: windows_sys::core::PWSTR = null_mut();
    let ok = unsafe { ConvertSidToStringSidW(user.User.Sid, &mut sid_str_ptr) };
    if ok == 0 || sid_str_ptr.is_null() {
        return Err(format!("convert_sid:{}", unsafe { GetLastError() }));
    }
    let mut len = 0usize;
    unsafe {
        while *sid_str_ptr.add(len) != 0 {
            len += 1;
        }
        let slice = std::slice::from_raw_parts(sid_str_ptr, len);
        let s = String::from_utf16_lossy(slice);
        LocalFree(sid_str_ptr as *mut c_void);
        Ok(s)
    }
}

#[cfg(windows)]
fn run_named_pipe_roundtrip() -> Result<String, String> {
    use std::{
        ffi::c_void,
        mem::size_of,
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::{
        Foundation::{
            CloseHandle, ERROR_PIPE_CONNECTED, GENERIC_READ, GENERIC_WRITE, GetLastError, HANDLE,
            INVALID_HANDLE_VALUE, LocalFree,
        },
        Security::{
            Authorization::{
                ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
            },
            PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES,
        },
        Storage::FileSystem::{
            CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_FLAG_FIRST_PIPE_INSTANCE, FlushFileBuffers,
            OPEN_EXISTING, PIPE_ACCESS_DUPLEX, ReadFile, WriteFile,
        },
        System::Pipes::{
            ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, PIPE_READMODE_BYTE,
            PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT,
        },
    };

    let sid = current_user_sid_string()?;
    let sddl = build_user_only_pipe_sddl(&sid);
    let sddl_w = to_wide_null(&sddl);
    let mut sd: PSECURITY_DESCRIPTOR = null_mut();
    let sd_ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl_w.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            null_mut(),
        )
    };
    if sd_ok == 0 || sd.is_null() {
        return Err(format!("sddl_parse:{}", unsafe { GetLastError() }));
    }
    struct LocalMemGuard(*mut c_void);
    impl Drop for LocalMemGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    LocalFree(self.0);
                }
            }
        }
    }
    let _sd_guard = LocalMemGuard(sd);

    let pipe_name = format!(r"\\.\pipe\batonbird-smoke-{}", std::process::id());
    let pipe_w = to_wide_null(&pipe_name);
    let sa = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: sd,
        bInheritHandle: 0,
    };

    let server_pipe: HANDLE = unsafe {
        CreateNamedPipeW(
            pipe_w.as_ptr(),
            PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
            1,
            4096,
            4096,
            0,
            &sa,
        )
    };
    if server_pipe == INVALID_HANDLE_VALUE || server_pipe.is_null() {
        return Err(format!("create_pipe:{}", unsafe { GetLastError() }));
    }
    struct PipeGuard(HANDLE, bool);
    impl Drop for PipeGuard {
        fn drop(&mut self) {
            if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
                unsafe {
                    if self.1 {
                        FlushFileBuffers(self.0);
                        DisconnectNamedPipe(self.0);
                    }
                    CloseHandle(self.0);
                }
            }
        }
    }
    let mut server_guard = PipeGuard(server_pipe, false);

    let client_name = pipe_name.clone();
    let client_thread = thread::spawn(move || -> Result<(), String> {
        let cname_w = to_wide_null(&client_name);
        let client_pipe = unsafe {
            CreateFileW(
                cname_w.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                0,
                null(),
                OPEN_EXISTING,
                FILE_ATTRIBUTE_NORMAL,
                null_mut(),
            )
        };
        if client_pipe == INVALID_HANDLE_VALUE || client_pipe.is_null() {
            return Err(format!("client_open:{}", unsafe { GetLastError() }));
        }
        let _cg = PipeGuard(client_pipe, false);
        let req = b"ping-batonbird\n";
        let mut written = 0u32;
        let ok = unsafe {
            WriteFile(
                client_pipe,
                req.as_ptr(),
                req.len() as u32,
                &mut written,
                null_mut(),
            )
        };
        if ok == 0 || written as usize != req.len() {
            return Err(format!("client_write:{}", unsafe { GetLastError() }));
        }
        let mut buf = [0u8; 64];
        let mut read_n = 0u32;
        let ok = unsafe {
            ReadFile(
                client_pipe,
                buf.as_mut_ptr(),
                buf.len() as u32,
                &mut read_n,
                null_mut(),
            )
        };
        if ok == 0 {
            return Err(format!("client_read:{}", unsafe { GetLastError() }));
        }
        let resp = &buf[..read_n as usize];
        if resp != b"pong-batonbird\n" {
            return Err("client_resp_mismatch".to_owned());
        }
        Ok(())
    });

    let conn_ok = unsafe { ConnectNamedPipe(server_guard.0, null_mut()) };
    if conn_ok == 0 {
        let err = unsafe { GetLastError() };
        if err != ERROR_PIPE_CONNECTED {
            let _ = client_thread.join();
            return Err(format!("connect_pipe:{err}"));
        }
    }
    server_guard.1 = true;

    let mut sbuf = [0u8; 64];
    let mut sread = 0u32;
    let ok = unsafe {
        ReadFile(
            server_guard.0,
            sbuf.as_mut_ptr(),
            sbuf.len() as u32,
            &mut sread,
            null_mut(),
        )
    };
    if ok == 0 || &sbuf[..sread as usize] != b"ping-batonbird\n" {
        let _ = client_thread.join();
        return Err("server_read_mismatch".to_owned());
    }
    let reply = b"pong-batonbird\n";
    let mut swritten = 0u32;
    let ok = unsafe {
        WriteFile(
            server_guard.0,
            reply.as_ptr(),
            reply.len() as u32,
            &mut swritten,
            null_mut(),
        )
    };
    if ok == 0 || swritten as usize != reply.len() {
        let _ = client_thread.join();
        return Err("server_write_failed".to_owned());
    }
    client_thread
        .join()
        .map_err(|_| "client_thread_panic".to_owned())??;
    Ok(format!("pipe={pipe_name} sddl=ok"))
}

#[cfg(windows)]
fn run_credman_roundtrip() -> Result<String, String> {
    use std::{ffi::c_void, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{ERROR_NOT_FOUND, FILETIME, GetLastError},
        Security::Credentials::{
            CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC, CREDENTIALW, CredDeleteW, CredFree,
            CredReadW, CredWriteW,
        },
    };

    let mut target_w = to_wide_null(SMOKE_CRED_TARGET);
    let mut user_w = to_wide_null("batonbird-smoke");
    let mut secret_bytes = b"bb-preflight-dummy-not-a-secret".to_vec();

    struct CredCleanup(Vec<u16>);
    impl Drop for CredCleanup {
        fn drop(&mut self) {
            unsafe {
                CredDeleteW(self.0.as_ptr(), CRED_TYPE_GENERIC, 0);
            }
        }
    }
    let _cleanup = CredCleanup(target_w.clone());

    let cred = CREDENTIALW {
        Flags: 0,
        Type: CRED_TYPE_GENERIC,
        TargetName: target_w.as_mut_ptr(),
        Comment: null_mut(),
        LastWritten: FILETIME {
            dwLowDateTime: 0,
            dwHighDateTime: 0,
        },
        CredentialBlobSize: secret_bytes.len() as u32,
        CredentialBlob: secret_bytes.as_mut_ptr(),
        Persist: CRED_PERSIST_LOCAL_MACHINE,
        AttributeCount: 0,
        Attributes: null_mut(),
        TargetAlias: null_mut(),
        UserName: user_w.as_mut_ptr(),
    };

    let wrote = unsafe { CredWriteW(&cred, 0) };
    if wrote == 0 {
        return Err(format!("cred_write:{}", unsafe { GetLastError() }));
    }

    let mut out_ptr: *mut CREDENTIALW = null_mut();
    let read_ok = unsafe { CredReadW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0, &mut out_ptr) };
    if read_ok == 0 || out_ptr.is_null() {
        return Err(format!("cred_read:{}", unsafe { GetLastError() }));
    }
    let matched = unsafe {
        let c = &*out_ptr;
        let slice = std::slice::from_raw_parts(c.CredentialBlob, c.CredentialBlobSize as usize);
        let ok = slice == secret_bytes.as_slice();
        CredFree(out_ptr as *mut c_void);
        ok
    };
    if !matched {
        return Err("cred_value_mismatch".to_owned());
    }

    let del_ok = unsafe { CredDeleteW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0) };
    if del_ok == 0 {
        return Err(format!("cred_delete:{}", unsafe { GetLastError() }));
    }

    let mut check_ptr: *mut CREDENTIALW = null_mut();
    let still_exists =
        unsafe { CredReadW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0, &mut check_ptr) };
    if still_exists != 0 {
        unsafe {
            CredFree(check_ptr as *mut c_void);
        }
        return Err("cred_still_present_after_delete".to_owned());
    }
    let err = unsafe { GetLastError() };
    if err != ERROR_NOT_FOUND {
        return Err(format!("cred_verify_unexpected_err:{err}"));
    }

    Ok("credman=write_read_delete_verified".to_owned())
}

#[cfg(windows)]
fn check_ipc_and_credman() -> CheckReport {
    let started = Instant::now();
    let pipe_res = run_named_pipe_roundtrip();
    let cred_res = run_credman_roundtrip();
    match (pipe_res, cred_res) {
        (Ok(p), Ok(c)) => CheckReport::pass("ipc_and_credman", started, format!("{p} {c}")),
        (Err(pe), Ok(_)) => CheckReport::fail("ipc_and_credman", started, format!("pipe:{pe}")),
        (Ok(_), Err(ce)) => CheckReport::fail("ipc_and_credman", started, format!("credman:{ce}")),
        (Err(pe), Err(ce)) => CheckReport::fail(
            "ipc_and_credman",
            started,
            format!("pipe:{pe} credman:{ce}"),
        ),
    }
}

#[cfg(not(windows))]
fn check_ipc_and_credman() -> CheckReport {
    CheckReport::skip("ipc_and_credman", Instant::now(), "non_windows_host")
}

fn build_tls_client(
    host: &str,
    port: u16,
) -> Result<rustls::StreamOwned<rustls::ClientConnection, TcpStream>, String> {
    let addrs: Vec<_> = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("dns:{e}"))?
        .collect();
    if addrs.is_empty() {
        return Err("dns_empty".to_owned());
    }
    let mut tcp = None;
    let mut last_err = String::new();
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, NET_TIMEOUT) {
            Ok(s) => {
                tcp = Some(s);
                break;
            }
            Err(e) => last_err = e.to_string(),
        }
    }
    let tcp = tcp.ok_or_else(|| format!("tcp:{last_err}"))?;
    let _ = tcp.set_nodelay(true);
    let _ = tcp.set_read_timeout(Some(NET_TIMEOUT));
    let _ = tcp.set_write_timeout(Some(NET_TIMEOUT));

    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| "tls_versions".to_owned())?
    .with_root_certificates(roots)
    .with_no_client_auth();
    let server_name = host
        .to_owned()
        .try_into()
        .map_err(|_| "tls_server_name".to_owned())?;
    let conn = rustls::ClientConnection::new(Arc::new(tls_cfg), server_name)
        .map_err(|e| format!("tls_conn:{e}"))?;
    Ok(rustls::StreamOwned::new(conn, tcp))
}

fn probe_wss(raw_url: &str, hold_secs: u64, expect_discord_hello: bool) -> Result<String, String> {
    let parsed = parse_url(raw_url, &["wss"])?;
    let stream = build_tls_client(&parsed.host, parsed.port)?;
    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(MAX_WS_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_WS_MESSAGE_BYTES));
    let (mut ws, resp) =
        tungstenite::client::client_with_config(parsed.raw.as_str(), stream, Some(ws_cfg))
            .map_err(|e| format!("ws_handshake:{e}"))?;
    let tls_ver = ws
        .get_ref()
        .conn
        .protocol_version()
        .map(|v| format!("{v:?}"))
        .unwrap_or_else(|| "unknown".to_owned());
    let status = resp.status().as_u16();
    if status != 101 {
        return Err(format!("ws_status_{status}"));
    }

    let mut heartbeat_ms: Option<u64> = None;
    let mut got_hello = false;
    if expect_discord_hello {
        let deadline = Instant::now() + Duration::from_secs(6);
        while Instant::now() < deadline {
            match ws.read() {
                Ok(Message::Text(txt)) => {
                    if let Ok(v) = serde_json::from_str::<Value>(txt.as_str())
                        && v["op"].as_u64() == Some(10)
                    {
                        got_hello = true;
                        heartbeat_ms = v["d"]["heartbeat_interval"].as_u64();
                        break;
                    }
                }
                Ok(Message::Ping(p)) => {
                    let _ = ws.send(Message::Pong(p));
                }
                Ok(Message::Pong(_)) => {}
                Ok(Message::Close(_)) => return Err("ws_closed_before_hello".to_owned()),
                Err(e) => return Err(format!("ws_read_hello:{e}")),
                _ => {}
            }
        }
        if !got_hello {
            return Err("missing_discord_op10_hello".to_owned());
        }
    }

    let _ = ws.send(Message::Ping(b"bb1".to_vec().into()));
    let pong1 = wait_for_pong(&mut ws, Duration::from_secs(3));

    thread::sleep(Duration::from_secs(hold_secs));

    let _ = ws.send(Message::Ping(b"bb2".to_vec().into()));
    let pong2 = wait_for_pong(&mut ws, Duration::from_secs(3));

    let _ = ws.close(None);
    let _ = ws.flush();

    let mut summary = format!(
        "host={} status=101 tls={} hold={}s pong1={} pong2={}",
        parsed.host, tls_ver, hold_secs, pong1, pong2
    );
    if expect_discord_hello {
        summary.push_str(&format!(
            " op10=true hb_ms={}",
            heartbeat_ms
                .map(|n| n.to_string())
                .unwrap_or_else(|| "none".to_owned())
        ));
    }
    if !pong1 || !pong2 {
        return Err(format!("ping_pong_incomplete ({summary})"));
    }
    Ok(summary)
}

fn wait_for_pong<S: Read + Write>(ws: &mut tungstenite::WebSocket<S>, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match ws.read() {
            Ok(Message::Pong(_)) => return true,
            Ok(Message::Ping(p)) => {
                let _ = ws.send(Message::Pong(p));
            }
            Ok(Message::Close(_)) | Err(_) => return false,
            _ => {}
        }
    }
    false
}

fn http_probe_once(
    parsed: &ParsedUrl,
    send_ws_upgrade: bool,
) -> Result<(String, String, Option<String>, Option<String>), String> {
    let mut stream = build_tls_client(&parsed.host, parsed.port)?;
    let req = if send_ws_upgrade {
        format!(
            "GET {} HTTP/1.1\r\nHost: {}\r\nUser-Agent: BatonBird-Preflight/0.17.0\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
            parsed.path_and_query, parsed.host
        )
    } else {
        format!(
            "GET {} HTTP/1.1\r\nHost: {}\r\nUser-Agent: BatonBird-Preflight/0.17.0\r\nConnection: close\r\n\r\n",
            parsed.path_and_query, parsed.host
        )
    };
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("http_write:{e}"))?;
    stream.flush().map_err(|e| format!("http_flush:{e}"))?;

    let mut raw = Vec::new();
    let mut chunk = [0u8; 2048];
    while raw.len() < MAX_HTTP_HEADER_BYTES {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&chunk[..n]);
                if raw.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                break;
            }
            Err(e) => return Err(format!("http_read:{e}")),
        }
    }
    let tls_ver = stream
        .conn
        .protocol_version()
        .map(|v| format!("{v:?}"))
        .unwrap_or_else(|| "unknown".to_owned());
    let text = String::from_utf8_lossy(&raw);
    let mut lines = text.split("\r\n");
    let status_line = lines.next().unwrap_or("").trim();
    if !status_line.starts_with("HTTP/") {
        return Err("missing_http_status_line".to_owned());
    }
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .to_owned();
    let mut server = None;
    let mut cf_ray = None;
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            let k_lc = k.trim().to_ascii_lowercase();
            if k_lc == "server" {
                server = Some(v.trim().to_owned());
            } else if k_lc == "cf-ray" {
                cf_ray = Some(v.trim().to_owned());
            }
        }
    }
    Ok((tls_ver, status_code, server, cf_ray))
}

fn check_network(opts: &CliOptions) -> CheckReport {
    let started = Instant::now();
    if opts.skip_network {
        return CheckReport::skip("network_tls_wss", started, "skipped_by_flag");
    }
    let mut parts = Vec::new();
    let mut errors = Vec::new();

    match probe_wss(&opts.discord_wss, opts.hold_secs, true) {
        Ok(s) => parts.push(format!("discord_wss[{s}]")),
        Err(e) => errors.push(format!("discord_wss:{e}")),
    }

    if let Some(ref https_url) = opts.https_url {
        match parse_url(https_url, &["https"]) {
            Ok(parsed) => {
                match http_probe_once(&parsed, false) {
                    Ok((tls, st, server, cf_ray)) => parts.push(format!(
                        "https[host={} tls={} status={} server={} cf_ray={}]",
                        parsed.host,
                        tls,
                        st,
                        server.as_deref().unwrap_or("none"),
                        cf_ray.as_deref().unwrap_or("none")
                    )),
                    Err(e) => errors.push(format!("https_get:{e}")),
                }
                match http_probe_once(&parsed, true) {
                    Ok((tls, st, _, cf_ray)) => parts.push(format!(
                        "https_upgrade_hdr[host={} tls={} status={} cf_ray={}]",
                        parsed.host,
                        tls,
                        st,
                        cf_ray.as_deref().unwrap_or("none")
                    )),
                    Err(e) => errors.push(format!("https_upgrade_hdr:{e}")),
                }
            }
            Err(e) => errors.push(format!("https_url:{e}")),
        }
    }

    if let Some(ref extra_wss) = opts.extra_wss_url {
        match probe_wss(extra_wss, opts.hold_secs.min(5), false) {
            Ok(s) => parts.push(format!("extra_wss[{s}]")),
            Err(e) => errors.push(format!("extra_wss:{e}")),
        }
    }

    if errors.is_empty() {
        CheckReport::pass("network_tls_wss", started, parts.join(" "))
    } else {
        CheckReport::fail(
            "network_tls_wss",
            started,
            format!("errors={} ok={}", errors.join(";"), parts.join(" ")),
        )
    }
}

#[cfg(windows)]
fn check_schtasks(run_schtasks: bool) -> CheckReport {
    use std::process::Command;

    let started = Instant::now();
    if !run_schtasks {
        return CheckReport::skip(
            "schtasks_session1",
            started,
            "pass --run-schtasks to create, run, verify, and delete temporary task",
        );
    }
    let exe = match env::current_exe() {
        Ok(p) => p,
        Err(e) => return CheckReport::fail("schtasks_session1", started, format!("exe:{e}")),
    };
    let log_path = env::temp_dir().join(format!("batonbird-smoke-task-{}.log", std::process::id()));
    let _ = std::fs::remove_file(&log_path);

    struct TaskCleanup {
        log_path: PathBuf,
    }
    impl Drop for TaskCleanup {
        fn drop(&mut self) {
            let _ = Command::new("schtasks")
                .args(["/Delete", "/F", "/TN", SMOKE_TASK_NAME])
                .output();
            let _ = std::fs::remove_file(&self.log_path);
        }
    }
    let _cleanup = TaskCleanup {
        log_path: log_path.clone(),
    };

    let tr = format!(
        "\"{}\" --schtasks-child \"{}\"",
        exe.display(),
        log_path.display()
    );

    let mut schedule_mode = "ONLOGON";
    let create_onlogon = Command::new("schtasks")
        .args([
            "/Create",
            "/F",
            "/TN",
            SMOKE_TASK_NAME,
            "/SC",
            "ONLOGON",
            "/RL",
            "LIMITED",
            "/TR",
            &tr,
        ])
        .output();
    let created = match create_onlogon {
        Ok(o) if o.status.success() => true,
        _ => {
            schedule_mode = "ONCE";
            matches!(
                Command::new("schtasks")
                    .args([
                        "/Create",
                        "/F",
                        "/TN",
                        SMOKE_TASK_NAME,
                        "/SC",
                        "ONCE",
                        "/ST",
                        "23:59",
                        "/RL",
                        "LIMITED",
                        "/TR",
                        &tr,
                    ])
                    .output(),
                Ok(o) if o.status.success()
            )
        }
    };
    if !created {
        return CheckReport::fail("schtasks_session1", started, "schtasks_create_failed");
    }

    let run_out = match Command::new("schtasks")
        .args(["/Run", "/TN", SMOKE_TASK_NAME])
        .output()
    {
        Ok(o) => o,
        Err(e) => return CheckReport::fail("schtasks_session1", started, format!("run_err:{e}")),
    };
    if !run_out.status.success() {
        return CheckReport::fail(
            "schtasks_session1",
            started,
            format!(
                "schtasks_run_failed:{}",
                String::from_utf8_lossy(&run_out.stderr).trim()
            ),
        );
    }

    let deadline = Instant::now() + Duration::from_secs(12);
    let mut observed = None;
    while Instant::now() < deadline {
        if let Ok(raw) = std::fs::read_to_string(&log_path)
            && raw.contains("SCHTASKS_OK")
        {
            observed = Some(raw.trim().to_owned());
            break;
        }
        thread::sleep(Duration::from_millis(200));
    }

    // Explicit delete and verify absence before reporting success.
    let del_out = Command::new("schtasks")
        .args(["/Delete", "/F", "/TN", SMOKE_TASK_NAME])
        .output();
    let del_ok = matches!(del_out, Ok(o) if o.status.success());
    let query_absent = matches!(
        Command::new("schtasks")
            .args(["/Query", "/TN", SMOKE_TASK_NAME])
            .output(),
        Ok(o) if !o.status.success()
    );
    let _ = std::fs::remove_file(&log_path);

    match observed {
        Some(line) if del_ok && query_absent => CheckReport::pass(
            "schtasks_session1",
            started,
            format!("mode={schedule_mode} output=[{line}] deleted=true"),
        ),
        Some(line) => CheckReport::fail(
            "schtasks_session1",
            started,
            format!("mode={schedule_mode} output=[{line}] deleted={del_ok} absent={query_absent}"),
        ),
        None => CheckReport::fail(
            "schtasks_session1",
            started,
            format!("mode={schedule_mode} timeout_waiting_log deleted={del_ok}"),
        ),
    }
}

#[cfg(not(windows))]
fn check_schtasks(_run_schtasks: bool) -> CheckReport {
    CheckReport::skip("schtasks_session1", Instant::now(), "non_windows_host")
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let mode = match parse_args(&args) {
        Ok(m) => m,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::from(2);
        }
    };

    let opts = match mode {
        SubMode::Help => {
            print_help();
            return ExitCode::SUCCESS;
        }
        SubMode::ChildEcho => {
            println!("batonbird-child-ok");
            return ExitCode::SUCCESS;
        }
        SubMode::ChildTreeWorker => return run_child_tree_worker(),
        SubMode::ChildSleep(ms) => {
            thread::sleep(Duration::from_millis(ms.min(60_000)));
            return ExitCode::SUCCESS;
        }
        SubMode::SchtasksChild(path) => return run_schtasks_child(&path),
        SubMode::SidecarEnvProbe(path) => return run_sidecar_env_probe(&path),
        SubMode::Run(o) => o,
    };

    let total_started = Instant::now();
    let reports = vec![
        check_runtime_env(),
        check_job_object_subprocess(),
        check_ipc_and_credman(),
        check_network(&opts),
        check_schtasks(opts.run_schtasks),
    ];

    let mut failed = 0usize;
    for r in &reports {
        if r.status == "FAIL" {
            failed += 1;
        }
        println!(
            "[{}] {} ({}ms): {}",
            r.status, r.name, r.elapsed_ms, r.detail
        );
    }
    let total_ms = total_started.elapsed().as_millis() as u64;
    let overall = if failed == 0 { "PASS" } else { "FAIL" };
    println!("OVERALL: {overall} (failed={failed}, total_ms={total_ms})");

    if opts.as_json {
        let summary = json!({
            "overall": overall,
            "failed": failed,
            "total_ms": total_ms,
            "checks": reports.iter().map(CheckReport::to_json).collect::<Vec<_>>(),
        });
        println!("{summary}");
    }

    if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_url_accepts_wss_and_https() {
        let u = parse_url("wss://gateway.discord.gg/?v=10&encoding=json", &["wss"]).unwrap();
        assert_eq!(u.host, "gateway.discord.gg");
        assert_eq!(u.port, 443);
        assert_eq!(u.path_and_query, "/?v=10&encoding=json");

        let h = parse_url("https://example.com", &["https"]).unwrap();
        assert_eq!(h.host, "example.com");
        assert_eq!(h.port, 443);
        assert_eq!(h.path_and_query, "/");

        assert!(parse_url("http://example.com", &["https"]).is_err());
        assert!(parse_url("wss://user:pass@example.com/", &["wss"]).is_err());
    }

    #[test]
    fn loopback_ls_address_validator_is_strict() {
        assert!(validate_loopback_ls_address("127.0.0.1:51234"));
        assert!(validate_loopback_ls_address("localhost:8080"));
        assert!(validate_loopback_ls_address("[::1]:9000"));
        assert!(!validate_loopback_ls_address("http://127.0.0.1:51234"));
        assert!(!validate_loopback_ls_address("0.0.0.0:51234"));
        assert!(!validate_loopback_ls_address("127.0.0.1:0"));
    }

    #[test]
    fn user_only_pipe_sddl_formats_cleanly() {
        assert_eq!(
            build_user_only_pipe_sddl("S-1-5-21-100-200-300-1001"),
            "D:P(A;;GA;;;S-1-5-21-100-200-300-1001)"
        );
    }

    #[test]
    fn parse_args_supports_flags_and_internal_modes() {
        let args: Vec<String> = [
            "batonbird-edr-smoke",
            "--https-url",
            "https://example.com",
            "--hold-secs",
            "3",
            "--run-schtasks",
            "--json",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let SubMode::Run(opts) = parse_args(&args).unwrap() else {
            panic!("expected Run mode");
        };
        assert_eq!(opts.https_url.as_deref(), Some("https://example.com"));
        assert_eq!(opts.hold_secs, 3);
        assert!(opts.run_schtasks);
        assert!(opts.as_json);

        let probe_args = vec![
            "batonbird-edr-smoke".to_owned(),
            "--sidecar-env-probe".to_owned(),
            "probe.json".to_owned(),
        ];
        assert!(matches!(
            parse_args(&probe_args).unwrap(),
            SubMode::SidecarEnvProbe(_)
        ));
    }
}
