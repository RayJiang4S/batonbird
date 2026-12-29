//! Native POSIX PTY 0-Token Grok `/usage` collector (pure Rust, zero Python).
//!
//! Spawns `grok --no-memory --no-alt-screen --cwd <tmp> --leader-socket <tmp>/leader.sock`
//! inside a 120x40 PTY via `libc::openpty`, sends `/usage\r`, captures the TUI
//! `Weekly limit` / `Monthly limit` + `Resets:` frame, tears down the entire
//! process group (`SIGTERM` -> `SIGKILL`), and removes both the temporary work
//! directory and `~/.grok/sessions/<percent_encoded_realpath_tmp>`.
use super::quota::parse_iso8601_utc_epoch;
#[cfg(unix)]
use crate::{lane_runtime::resolve_tmpdir, live_trace::now_epoch_secs};
#[cfg(unix)]
use std::{
    fs,
    os::unix::{
        fs::DirBuilderExt,
        io::{AsRawFd, FromRawFd, OwnedFd},
        process::CommandExt,
    },
    path::PathBuf,
    process::{Command, Stdio},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use std::{path::Path, time::Duration};

pub const GROK_PTY_TIMEOUT: Duration = Duration::from_secs(8);
#[cfg(unix)]
const MAX_PTY_CAPTURE_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrokPtyQuota {
    pub remaining_pct: u8,
    pub reset_epoch: Option<i64>,
    pub window_mins: u64,
    pub plan_type: Option<String>,
}

/// Match JavaScript `encodeURIComponent` for Grok session directory naming.
pub fn percent_encode_uri_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for b in input.bytes() {
        if b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
            )
        {
            out.push(b as char);
        } else {
            out.push('%');
            let hi = (b >> 4) & 0x0f;
            let lo = b & 0x0f;
            out.push(if hi < 10 {
                (b'0' + hi) as char
            } else {
                (b'A' + hi - 10) as char
            });
            out.push(if lo < 10 {
                (b'0' + lo) as char
            } else {
                (b'A' + lo - 10) as char
            });
        }
    }
    out
}

/// Strip ANSI CSI/OSC/ESC sequences and normalize cursor-forward & `\r` for TUI parsing.
pub fn strip_ansi_for_tui(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == 0x1b && i + 1 < bytes.len() {
            match bytes[i + 1] {
                b'[' => {
                    let mut j = i + 2;
                    let mut digits = String::new();
                    while j < bytes.len() && (0x30..=0x3f).contains(&bytes[j]) {
                        digits.push(bytes[j] as char);
                        j += 1;
                    }
                    while j < bytes.len() && (0x20..=0x2f).contains(&bytes[j]) {
                        j += 1;
                    }
                    if j < bytes.len() && (0x40..=0x7e).contains(&bytes[j]) {
                        if bytes[j] == b'C' {
                            let n = digits.parse::<usize>().unwrap_or(1).clamp(1, 20);
                            for _ in 0..n {
                                out.push(' ');
                            }
                        }
                        i = j + 1;
                        continue;
                    }
                    i = j;
                    continue;
                }
                b']' => {
                    let mut j = i + 2;
                    while j < bytes.len() {
                        if bytes[j] == 0x07 {
                            j += 1;
                            break;
                        }
                        if bytes[j] == 0x1b && j + 1 < bytes.len() && bytes[j + 1] == b'\\' {
                            j += 2;
                            break;
                        }
                        j += 1;
                    }
                    i = j;
                    continue;
                }
                b'@'..=b'Z' | b'\\' | b'-' | b'_' => {
                    i += 2;
                    continue;
                }
                _ => {
                    i += 1;
                    continue;
                }
            }
        }
        let Some(ch) = raw[i..].chars().next() else {
            break;
        };
        if ch == '\r' {
            out.push('\n');
        } else {
            out.push(ch);
        }
        i += ch.len_utf8();
    }
    out
}

fn month_number(name: &str) -> Option<i64> {
    match name.to_ascii_lowercase().as_str() {
        "jan" | "january" => Some(1),
        "feb" | "february" => Some(2),
        "mar" | "march" => Some(3),
        "apr" | "april" => Some(4),
        "may" => Some(5),
        "jun" | "june" => Some(6),
        "jul" | "july" => Some(7),
        "aug" | "august" => Some(8),
        "sep" | "sept" | "september" => Some(9),
        "oct" | "october" => Some(10),
        "nov" | "november" => Some(11),
        "dec" | "december" => Some(12),
        _ => None,
    }
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

fn ymd_to_epoch_with_offset(
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    min: i64,
    offset_secs: i64,
) -> Option<i64> {
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
    {
        return None;
    }
    Some(days_from_civil(year, month, day) * 86_400 + hour * 3600 + min * 60 - offset_secs)
}

#[cfg(unix)]
fn local_date_ymd(epoch_secs: i64) -> (i64, i64, i64) {
    let t = epoch_secs as libc::time_t;
    let mut tm = std::mem::MaybeUninit::<libc::tm>::zeroed();
    // SAFETY: valid pointers; `localtime_r` populates `tm` in host local timezone.
    let res = unsafe { libc::localtime_r(&t, tm.as_mut_ptr()) };
    if res.is_null() {
        return civil_from_days(epoch_secs.div_euclid(86_400));
    }
    // SAFETY: initialized by `localtime_r`.
    let tm = unsafe { tm.assume_init() };
    (
        i64::from(tm.tm_year) + 1900,
        i64::from(tm.tm_mon) + 1,
        i64::from(tm.tm_mday),
    )
}

#[cfg(not(unix))]
fn local_date_ymd(epoch_secs: i64) -> (i64, i64, i64) {
    civil_from_days(epoch_secs.div_euclid(86_400))
}

#[cfg(unix)]
fn local_ymd_to_epoch(year: i64, month: i64, day: i64, hour: i64, min: i64) -> Option<i64> {
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
    {
        return None;
    }
    // SAFETY: all-zero `libc::tm` is valid across macOS, Linux glibc, and musl; fields are set below.
    let mut tm: libc::tm = unsafe { std::mem::MaybeUninit::<libc::tm>::zeroed().assume_init() };
    tm.tm_min = i32::try_from(min).ok()?;
    tm.tm_hour = i32::try_from(hour).ok()?;
    tm.tm_mday = i32::try_from(day).ok()?;
    tm.tm_mon = i32::try_from(month - 1).ok()?;
    tm.tm_year = i32::try_from(year - 1900).ok()?;
    tm.tm_isdst = -1;
    // SAFETY: `tm` is fully initialized with valid calendar fields and `tm_isdst = -1`.
    let t = unsafe { libc::mktime(&mut tm) };
    if t == -1 {
        return None;
    }
    Some(t as i64)
}

#[cfg(not(unix))]
fn local_ymd_to_epoch(year: i64, month: i64, day: i64, hour: i64, min: i64) -> Option<i64> {
    ymd_to_epoch_with_offset(year, month, day, hour, min, 0)
}

fn parse_hm_ampm(tok: &str, ampm: Option<&str>) -> Option<(i64, i64)> {
    let (h_s, m_s) = tok.split_once(':')?;
    let mut hour: i64 = h_s.trim().parse().ok()?;
    let min: i64 = m_s.trim().parse().ok()?;
    if !(0..=59).contains(&min) {
        return None;
    }
    if let Some(ap) = ampm {
        if !(1..=12).contains(&hour) {
            return None;
        }
        if ap.eq_ignore_ascii_case("PM") && hour < 12 {
            hour += 12;
        } else if ap.eq_ignore_ascii_case("AM") && hour == 12 {
            hour = 0;
        }
    }
    (0..=23).contains(&hour).then_some((hour, min))
}

/// Parse Grok TUI `Resets: ...` text in the host OS local timezone.
pub fn parse_grok_reset_text(raw: &str, now_epoch: i64) -> Option<i64> {
    parse_grok_reset_text_inner(
        raw,
        now_epoch,
        local_date_ymd(now_epoch),
        local_ymd_to_epoch,
    )
}

/// Parse Grok TUI `Resets: ...` text with an explicit fixed UTC offset (seconds).
pub fn parse_grok_reset_text_with_offset(
    raw: &str,
    now_epoch: i64,
    offset_secs: i64,
) -> Option<i64> {
    let shifted_days = (now_epoch + offset_secs).div_euclid(86_400);
    let cur_ymd = civil_from_days(shifted_days);
    parse_grok_reset_text_inner(raw, now_epoch, cur_ymd, |y, m, d, h, min| {
        ymd_to_epoch_with_offset(y, m, d, h, min, offset_secs)
    })
}

fn parse_grok_reset_text_inner(
    raw: &str,
    now_epoch: i64,
    cur_ymd: (i64, i64, i64),
    to_epoch: impl Fn(i64, i64, i64, i64, i64) -> Option<i64>,
) -> Option<i64> {
    let mut cleaned = raw.trim();
    for marker in ["Tab switch", "Esc close", "scroll"] {
        if let Some(idx) = cleaned
            .to_ascii_lowercase()
            .find(&marker.to_ascii_lowercase())
        {
            cleaned = cleaned[..idx].trim();
        }
    }
    if let Some(idx) = cleaned.find(['│', '┌', '┐', '└', '┘', '─']) {
        cleaned = cleaned[..idx].trim();
    }
    if cleaned.is_empty() {
        return None;
    }
    if let Some(iso) = parse_iso8601_utc_epoch(cleaned) {
        return Some(iso);
    }

    let (cur_year, cur_month, cur_day) = cur_ymd;
    let cur_days = days_from_civil(cur_year, cur_month, cur_day);
    let tokens: Vec<&str> = cleaned
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|t| !t.is_empty() && !t.eq_ignore_ascii_case("at"))
        .collect();
    if tokens.is_empty() {
        return None;
    }

    // Case 1: `HH:MM [AM|PM]`
    if tokens[0].contains(':') {
        let ampm = tokens
            .get(1)
            .copied()
            .filter(|t| t.eq_ignore_ascii_case("AM") || t.eq_ignore_ascii_case("PM"));
        let (hour, min) = parse_hm_ampm(tokens[0], ampm)?;
        let mut ep = to_epoch(cur_year, cur_month, cur_day, hour, min)?;
        if ep < now_epoch - 60 {
            ep += 86_400;
        }
        return Some(ep);
    }

    // Case 2: `Today|Tomorrow [at] HH:MM [AM|PM]`
    if (tokens[0].eq_ignore_ascii_case("today") || tokens[0].eq_ignore_ascii_case("tomorrow"))
        && tokens.len() >= 2
    {
        let day_offset = if tokens[0].eq_ignore_ascii_case("tomorrow") {
            1
        } else {
            0
        };
        let ampm = tokens
            .get(2)
            .copied()
            .filter(|t| t.eq_ignore_ascii_case("AM") || t.eq_ignore_ascii_case("PM"));
        let (hour, min) = parse_hm_ampm(tokens[1], ampm)?;
        let (y, m, d) = civil_from_days(cur_days + day_offset);
        return to_epoch(y, m, d, hour, min);
    }

    // Case 3: `Mon DD [YYYY] [at] HH:MM [AM|PM]`
    if let Some(month) = month_number(tokens[0])
        && tokens.len() >= 3
    {
        let day: i64 = tokens[1].parse().ok()?;
        let mut idx = 2usize;
        let explicit_year = tokens
            .get(idx)
            .and_then(|t| (t.len() == 4).then(|| t.parse::<i64>().ok()).flatten());
        let mut year = explicit_year.unwrap_or(cur_year);
        if explicit_year.is_some() {
            idx += 1;
        }
        let time_tok = *tokens.get(idx)?;
        let ampm = tokens
            .get(idx + 1)
            .copied()
            .filter(|t| t.eq_ignore_ascii_case("AM") || t.eq_ignore_ascii_case("PM"));
        let (hour, min) = parse_hm_ampm(time_tok, ampm)?;
        let mut ep = to_epoch(year, month, day, hour, min)?;
        if explicit_year.is_none() {
            if ep < now_epoch - 30 * 86_400 {
                year += 1;
                ep = to_epoch(year, month, day, hour, min)?;
            } else if ep > now_epoch + 335 * 86_400 {
                year -= 1;
                ep = to_epoch(year, month, day, hour, min)?;
            }
        }
        return Some(ep);
    }

    None
}

fn find_window_entry(clean: &str, keyword: &str, now_epoch: i64) -> Option<GrokPtyQuota> {
    let lower = clean.to_ascii_lowercase();
    let needle = keyword.to_ascii_lowercase();
    let mut search_from = 0usize;
    let mut latest: Option<GrokPtyQuota> = None;

    while let Some(rel) = lower[search_from..].find(&needle) {
        let start = search_from + rel;
        search_from = start + needle.len();
        let tail_start = start + needle.len();
        let tail: String = clean[tail_start..].chars().take(360).collect();

        // Optional `(<plan name>)` immediately after `Weekly limit` / `Monthly limit`.
        let trimmed_tail = tail.trim_start();
        let (plan_type, after_plan) = if let Some(rest) = trimmed_tail.strip_prefix('(') {
            match rest.find(')') {
                Some(close) => {
                    let plan = rest[..close].trim();
                    (
                        (!plan.is_empty()).then(|| plan.to_owned()),
                        &rest[close + 1..],
                    )
                }
                None => (None, trimmed_tail),
            }
        } else {
            (None, trimmed_tail)
        };

        // Locate bar (`█`/`░`) if present and percentage `<num>%` on the same window segment.
        let line_end = after_plan
            .find("Resets:")
            .or_else(|| after_plan.find('\n').map(|p| p + 120))
            .unwrap_or(after_plan.len())
            .min(after_plan.len());
        let segment = &after_plan[..line_end];

        let mut bar_filled = 0usize;
        let mut bar_len = 0usize;
        let mut cur_filled = 0usize;
        let mut cur_len = 0usize;
        for ch in segment.chars() {
            if ch == '█' || ch == '░' {
                cur_len += 1;
                if ch == '█' {
                    cur_filled += 1;
                }
            } else {
                if cur_len >= 10 {
                    bar_filled = cur_filled;
                    bar_len = cur_len;
                }
                cur_filled = 0;
                cur_len = 0;
            }
        }
        if cur_len >= 10 {
            bar_filled = cur_filled;
            bar_len = cur_len;
        }

        let Some(pct_pos) = segment.find('%') else {
            continue;
        };
        let before_pct = &segment[..pct_pos];
        let num_start = before_pct
            .rfind(|c: char| !c.is_ascii_digit() && c != '.')
            .map(|p| p + before_pct[p..].chars().next().map_or(0, char::len_utf8))
            .unwrap_or(0);
        let Ok(pct_val) = before_pct[num_start..].parse::<f64>() else {
            continue;
        };
        if !pct_val.is_finite() || !(0.0..=100.0).contains(&pct_val) {
            continue;
        }

        let after_pct = segment[pct_pos + 1..].trim_start().to_ascii_lowercase();
        let remaining_f = if after_pct.starts_with("remaining") || after_pct.starts_with("left") {
            Some(pct_val)
        } else if after_pct.starts_with("used") {
            Some(100.0 - pct_val)
        } else if bar_len >= 10 {
            let fill_ratio = bar_filled as f64 / bar_len as f64;
            let pct_ratio = pct_val / 100.0;
            if (fill_ratio - pct_ratio).abs() <= 0.15 {
                Some(100.0 - pct_val)
            } else {
                None
            }
        } else {
            None
        };
        let Some(rem_f) = remaining_f else {
            continue;
        };
        let remaining_pct = rem_f.round().clamp(0.0, 100.0) as u8;

        let reset_epoch = after_plan.find("Resets:").and_then(|rp| {
            let after_r = &after_plan[rp + "Resets:".len()..];
            let line = after_r.lines().next().unwrap_or(after_r).trim();
            parse_grok_reset_text(line, now_epoch)
        });

        let window_mins = if needle.starts_with("monthly") {
            43_200
        } else {
            10_080
        };
        latest = Some(GrokPtyQuota {
            remaining_pct,
            reset_epoch,
            window_mins,
            plan_type,
        });
    }
    latest
}

/// Parse captured Grok `/usage` TUI output (with ANSI escapes).
pub fn parse_grok_usage_tui_output(raw: &str, now_epoch: i64) -> Option<GrokPtyQuota> {
    let stripped = strip_ansi_for_tui(raw);
    let clean: String = stripped
        .chars()
        .map(|c| match c {
            '│' | '╭' | '╮' | '╯' | '╰' | '─' | '┌' | '┐' | '└' | '┘' => ' ',
            _ => c,
        })
        .collect();
    let lower = clean.to_ascii_lowercase();
    if lower.contains("usage limits are managed by your team.")
        || lower.contains("no billing data available.")
        || lower.contains("couldn't load usage")
    {
        return None;
    }
    find_window_entry(&clean, "Weekly limit", now_epoch)
        .or_else(|| find_window_entry(&clean, "Monthly limit", now_epoch))
}

#[cfg(unix)]
struct GrokTempGuard {
    tmp_dir: PathBuf,
    session_dir: Option<PathBuf>,
}

#[cfg(unix)]
impl Drop for GrokTempGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.tmp_dir);
        if let Some(sess) = &self.session_dir {
            let _ = fs::remove_dir_all(sess);
        }
    }
}

/// Collect live 0-Token Grok quota over a native POSIX 120x40 PTY (`libc::openpty`).
/// Unconditionally kills the process group and cleans up temporary & session dirs.
#[cfg(unix)]
pub fn run_grok_pty_quota(
    grok_bin: &Path,
    state_dir: Option<&Path>,
    timeout: Duration,
) -> Option<GrokPtyQuota> {
    if !grok_bin.is_file() {
        return None;
    }
    let tmp_root = resolve_tmpdir(state_dir);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_dir = tmp_root.join(format!("grok-usage-{}-{nanos}", std::process::id()));
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder.create(&tmp_dir).ok()?;
    let real_tmp = fs::canonicalize(&tmp_dir).unwrap_or_else(|_| tmp_dir.clone());
    let grok_home = std::env::var_os("GROK_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".grok")));
    let session_dir = grok_home.map(|gh| {
        gh.join("sessions")
            .join(percent_encode_uri_component(&real_tmp.to_string_lossy()))
    });
    let _guard = GrokTempGuard {
        tmp_dir,
        session_dir,
    };

    let mut master_raw: libc::c_int = -1;
    let mut slave_raw: libc::c_int = -1;
    let ws = libc::winsize {
        ws_row: 40,
        ws_col: 120,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: valid pointers for `openpty` and `winsize`.
    let rc = unsafe {
        libc::openpty(
            &mut master_raw,
            &mut slave_raw,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &ws as *const libc::winsize as *mut libc::winsize,
        )
    };
    if rc != 0 || master_raw < 0 || slave_raw < 0 {
        return None;
    }
    // Prevent child from inheriting `master` (or duplicate `slave`) across `exec`.
    // SAFETY: `master_raw` and `slave_raw` are valid open fds from `openpty`.
    unsafe {
        let _ = libc::fcntl(master_raw, libc::F_SETFD, libc::FD_CLOEXEC);
        let _ = libc::fcntl(slave_raw, libc::F_SETFD, libc::FD_CLOEXEC);
    }
    // SAFETY: `master_raw` and `slave_raw` are freshly opened owned fds.
    let master = unsafe { OwnedFd::from_raw_fd(master_raw) };
    let slave = unsafe { OwnedFd::from_raw_fd(slave_raw) };
    // SAFETY: valid fd and winsize pointer.
    unsafe {
        let _ = libc::ioctl(slave.as_raw_fd(), libc::TIOCSWINSZ, &ws);
    }

    let stdin_fd = slave.try_clone().ok()?;
    let stdout_fd = slave.try_clone().ok()?;
    let stderr_fd = slave;
    let leader_sock = real_tmp.join("leader.sock");

    let mut cmd = Command::new(grok_bin);
    cmd.args([
        "--no-memory",
        "--no-alt-screen",
        "--cwd",
        &real_tmp.to_string_lossy(),
        "--leader-socket",
        &leader_sock.to_string_lossy(),
    ])
    .current_dir(&real_tmp)
    .stdin(Stdio::from(stdin_fd))
    .stdout(Stdio::from(stdout_fd))
    .stderr(Stdio::from(stderr_fd))
    .env_clear();
    for key in ["HOME", "PATH", "LANG", "GROK_HOME"] {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("TMPDIR", &tmp_root)
        .env("TERM", "xterm-256color")
        .env("COLORTERM", "truecolor")
        .env("COLUMNS", "120")
        .env("LINES", "40");
    // SAFETY: `setsid` and `ioctl(TIOCSCTTY)` are async-signal-safe in child pre_exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            #[allow(clippy::useless_conversion)]
            libc::ioctl(0, libc::TIOCSCTTY.into(), 0);
            Ok(())
        });
    }

    let mut child = cmd.spawn().ok()?;
    // Release parent's copies of the slave PTY fds immediately so EOF/SIGHUP work cleanly.
    drop(cmd);
    let child_pid = child.id() as libc::pid_t;
    let start = Instant::now();
    let mut captured = Vec::<u8>::new();
    let mut buf = [0u8; 8192];
    let mut sent_usage = false;
    let mut found_at: Option<Instant> = None;

    while start.elapsed() < timeout {
        let mut pfd = libc::pollfd {
            fd: master.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid single `pollfd` pointer.
        let ready = unsafe { libc::poll(&mut pfd, 1, 150) };
        if ready > 0 && (pfd.revents & (libc::POLLIN | libc::POLLHUP)) != 0 {
            // SAFETY: valid fd and buffer.
            let n = unsafe {
                libc::read(
                    master.as_raw_fd(),
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                )
            };
            if n <= 0 {
                break;
            }
            let take = (n as usize).min(MAX_PTY_CAPTURE_BYTES.saturating_sub(captured.len()));
            captured.extend_from_slice(&buf[..take]);
            let clean = strip_ansi_for_tui(&String::from_utf8_lossy(&captured));
            if !sent_usage
                && (clean.contains('❯')
                    || clean.contains("Help improve Grok")
                    || clean.contains("Grok"))
            {
                let cmd_bytes = b"/usage\r";
                // SAFETY: valid master fd.
                unsafe {
                    let _ = libc::write(
                        master.as_raw_fd(),
                        cmd_bytes.as_ptr() as *const libc::c_void,
                        cmd_bytes.len(),
                    );
                }
                sent_usage = true;
            }
            if sent_usage {
                let has_window = clean.contains("Weekly limit") || clean.contains("Monthly limit");
                let has_done = clean.contains("Resets:") || clean.contains('%');
                let has_terminal = clean.contains("Usage limits are managed by your team.")
                    || clean.contains("No billing data available.")
                    || clean.contains("Couldn't load usage");
                if (has_window && has_done) || has_terminal {
                    if let Some(t) = found_at {
                        if t.elapsed() >= Duration::from_millis(350) {
                            break;
                        }
                    } else {
                        found_at = Some(Instant::now());
                    }
                }
            }
        } else if !sent_usage && start.elapsed() >= Duration::from_millis(1500) {
            let cmd_bytes = b"/usage\r";
            // SAFETY: valid master fd.
            unsafe {
                let _ = libc::write(
                    master.as_raw_fd(),
                    cmd_bytes.as_ptr() as *const libc::c_void,
                    cmd_bytes.len(),
                );
            }
            sent_usage = true;
        }
        if found_at.is_some_and(|t| t.elapsed() >= Duration::from_millis(350)) {
            break;
        }
    }

    // Brief drain after finding usage frame.
    if found_at.is_some() {
        let drain_end = Instant::now() + Duration::from_millis(150);
        while Instant::now() < drain_end {
            let mut pfd = libc::pollfd {
                fd: master.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: valid pollfd.
            if unsafe { libc::poll(&mut pfd, 1, 50) } <= 0 {
                break;
            }
            // SAFETY: valid fd and buffer.
            let n = unsafe {
                libc::read(
                    master.as_raw_fd(),
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                )
            };
            if n <= 0 {
                break;
            }
            let take = (n as usize).min(MAX_PTY_CAPTURE_BYTES.saturating_sub(captured.len()));
            captured.extend_from_slice(&buf[..take]);
        }
    }

    // Graceful interrupt, then close PTY master BEFORE waiting so macOS XNU
    // `ttyclose()`/`ttydrain()` can never deadlock the exiting child in `?Es`.
    let ctrl = b"\x1b\x03";
    // SAFETY: valid master fd.
    unsafe {
        let _ = libc::write(
            master.as_raw_fd(),
            ctrl.as_ptr() as *const libc::c_void,
            ctrl.len(),
        );
    }
    drop(master);

    // SAFETY: terminate owned process group and child pid.
    unsafe {
        let _ = libc::kill(-child_pid, libc::SIGTERM);
        let _ = libc::kill(child_pid, libc::SIGTERM);
    }
    let term_deadline = Instant::now() + Duration::from_millis(600);
    let mut exited = false;
    while Instant::now() < term_deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            exited = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    if !exited {
        // SAFETY: force-kill owned process group and child pid.
        unsafe {
            let _ = libc::kill(-child_pid, libc::SIGKILL);
            let _ = libc::kill(child_pid, libc::SIGKILL);
        }
        // Bounded wait so a stuck kernel state can never freeze `/quota` forever.
        let kill_deadline = Instant::now() + Duration::from_millis(1500);
        while Instant::now() < kill_deadline {
            if matches!(child.try_wait(), Ok(Some(_))) {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    let text = String::from_utf8_lossy(&captured);
    parse_grok_usage_tui_output(&text, now_epoch_secs())
}

#[cfg(not(unix))]
pub fn run_grok_pty_quota(
    _grok_bin: &Path,
    _state_dir: Option<&Path>,
    _timeout: Duration,
) -> Option<GrokPtyQuota> {
    None
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn percent_encode_matches_uri_component() {
        assert_eq!(
            percent_encode_uri_component("/private/tmp/a b-1_2.3"),
            "%2Fprivate%2Ftmp%2Fa%20b-1_2.3"
        );
    }

    #[test]
    fn strips_ansi_and_parses_grok_usage_tui_output() {
        let now = parse_iso8601_utc_epoch("2026-12-25T13:40:00Z").unwrap();
        let tui = "\x1b[2J\x1b[32m╭────────────────────────────────────────╮\x1b[0m\r\n\
│ Weekly limit (SuperGrok Heavy)\x1b[2C██░░░░░░░░ 18% used │\r\n\
│ Resets: Dec 30, 8:48 PM   Tab switch   │\r\n\
╰────────────────────────────────────────╯\r\n";
        let q = parse_grok_usage_tui_output(tui, now).unwrap();
        assert_eq!(q.remaining_pct, 82);
        assert_eq!(q.window_mins, 10_080);
        assert_eq!(q.plan_type.as_deref(), Some("SuperGrok Heavy"));
        let expected_reset = local_ymd_to_epoch(2026, 12, 30, 20, 48).unwrap();
        assert_eq!(q.reset_epoch, Some(expected_reset));

        // Multi-timezone offset parsing (UTC+0, UTC-5, UTC+8).
        assert_eq!(
            parse_grok_reset_text_with_offset("Dec 30, 8:48 PM", now, 0),
            ymd_to_epoch_with_offset(2026, 12, 30, 20, 48, 0)
        );
        assert_eq!(
            parse_grok_reset_text_with_offset("Dec 30, 8:48 PM", now, -5 * 3600),
            ymd_to_epoch_with_offset(2026, 12, 30, 20, 48, -5 * 3600)
        );
        assert_eq!(
            parse_grok_reset_text_with_offset("Dec 30, 8:48 PM", now, 8 * 3600),
            ymd_to_epoch_with_offset(2026, 12, 30, 20, 48, 8 * 3600)
        );
        // Month/year rollover for "Tomorrow at 9:00 AM".
        let nye = parse_iso8601_utc_epoch("2026-12-31T20:00:00Z").unwrap();
        assert_eq!(
            parse_grok_reset_text_with_offset("Tomorrow at 9:00 AM", nye, 0),
            ymd_to_epoch_with_offset(2027, 1, 1, 9, 0, 0)
        );

        // Monthly limit with explicit remaining unit.
        let monthly = "Monthly limit (SuperGrok) 65.4% remaining\nResets: Tomorrow at 9:00 AM\n";
        let mq = parse_grok_usage_tui_output(monthly, now).unwrap();
        assert_eq!(mq.remaining_pct, 65);
        assert_eq!(mq.window_mins, 43_200);
        assert_eq!(mq.plan_type.as_deref(), Some("SuperGrok"));
        assert!(mq.reset_epoch.is_some());

        // Bar-only semantics (no `used`/`remaining` suffix).
        let bar_only = "Weekly limit ███░░░░░░░ 30%\nResets: 22:30\n";
        let bq = parse_grok_usage_tui_output(bar_only, now).unwrap();
        assert_eq!(bq.remaining_pct, 70);
        assert!(bq.reset_epoch.is_some());

        // Terminal notices return None honestly.
        assert!(parse_grok_usage_tui_output("No billing data available.", now).is_none());
        assert!(
            parse_grok_usage_tui_output("Usage limits are managed by your team.", now).is_none()
        );
    }

    #[test]
    fn pty_collector_never_deadlocks_on_unread_slave_output() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("batonbird-grok-pty-test-{}", std::process::id()));
        let _ = fs::create_dir_all(&dir);
        let fake_grok = dir.join("fake-grok.sh");
        let script = "#!/bin/sh\n\
trap 'printf \"shutting down...\\n\"' TERM INT\n\
printf '❯ Grok\\n'\n\
IFS= read -r _line\n\
printf 'Weekly limit (SuperGrok Heavy) ██░░░░░░░░ 12%% used\\nResets: Tomorrow at 9:00 AM\\n'\n\
i=0\n\
while [ $i -lt 50 ]; do\n\
  printf 'trailing-tui-redraw-line-%d\\n' \"$i\"\n\
  i=$((i + 1))\n\
done\n\
sleep 15\n";
        fs::write(&fake_grok, script).unwrap();
        let mut perms = fs::metadata(&fake_grok).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&fake_grok, perms).unwrap();

        let t0 = Instant::now();
        let res = run_grok_pty_quota(&fake_grok, Some(&dir), Duration::from_secs(6));
        let elapsed = t0.elapsed();
        let _ = fs::remove_dir_all(&dir);

        assert!(
            elapsed < Duration::from_secs(6),
            "PTY collector hung for {elapsed:?}"
        );
        let q = res.expect("should parse fake grok usage");
        assert_eq!(q.remaining_pct, 88);
        assert_eq!(q.plan_type.as_deref(), Some("SuperGrok Heavy"));
    }
}
