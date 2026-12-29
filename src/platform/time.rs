//! Local wall-clock calendar conversion (Unix `localtime_r` / Windows `SystemTimeToTzSpecificLocalTime`).

/// Convert Unix epoch seconds to local `(year, month_1_12, day_1_31, hour, minute, second)`.
pub fn local_calendar_hms(epoch_secs: i64) -> Option<(i32, i32, i32, i32, i32, i32)> {
    #[cfg(unix)]
    {
        let t = epoch_secs as libc::time_t;
        let mut tm = std::mem::MaybeUninit::<libc::tm>::zeroed();
        // SAFETY: valid pointers; `localtime_r` writes into stack `tm`.
        let res = unsafe { libc::localtime_r(&t, tm.as_mut_ptr()) };
        if res.is_null() {
            return None;
        }
        // SAFETY: initialized by `localtime_r`.
        let tm = unsafe { tm.assume_init() };
        Some((
            tm.tm_year + 1900,
            tm.tm_mon + 1,
            tm.tm_mday,
            tm.tm_hour,
            tm.tm_min,
            tm.tm_sec,
        ))
    }
    #[cfg(windows)]
    {
        use std::ptr::null;
        use windows_sys::Win32::{
            Foundation::{FILETIME, SYSTEMTIME},
            System::Time::{FileTimeToSystemTime, SystemTimeToTzSpecificLocalTime},
        };
        const UNIX_TO_FILETIME_SECS: i128 = 11_644_473_600;
        let ticks = (i128::from(epoch_secs) + UNIX_TO_FILETIME_SECS).checked_mul(10_000_000)?;
        if ticks < 0 || ticks > u64::MAX as i128 {
            return None;
        }
        let ticks_u64 = ticks as u64;
        let ft = FILETIME {
            dwLowDateTime: ticks_u64 as u32,
            dwHighDateTime: (ticks_u64 >> 32) as u32,
        };
        let mut utc: SYSTEMTIME = unsafe { std::mem::zeroed() };
        let mut local: SYSTEMTIME = unsafe { std::mem::zeroed() };
        // SAFETY: valid stack structs.
        if unsafe { FileTimeToSystemTime(&ft, &mut utc) } == 0 {
            return None;
        }
        // SAFETY: converts UTC SYSTEMTIME into active local timezone.
        if unsafe { SystemTimeToTzSpecificLocalTime(null(), &utc, &mut local) } == 0 {
            return None;
        }
        Some((
            i32::from(local.wYear),
            i32::from(local.wMonth),
            i32::from(local.wDay),
            i32::from(local.wHour),
            i32::from(local.wMinute),
            i32::from(local.wSecond),
        ))
    }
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

/// Convert Unix epoch seconds to local `(year, month_1_12, day_1_31)`.
pub fn local_date_ymd(epoch_secs: i64) -> (i64, i64, i64) {
    match local_calendar_hms(epoch_secs) {
        Some((y, m, d, _, _, _)) => (i64::from(y), i64::from(m), i64::from(d)),
        None => civil_from_days(epoch_secs.div_euclid(86_400)),
    }
}

/// Convert a local wall-clock `(year, month_1_12, day_1_31, hour, min)` into Unix epoch seconds.
pub fn local_ymd_to_epoch(year: i64, month: i64, day: i64, hour: i64, min: i64) -> Option<i64> {
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
    {
        return None;
    }
    #[cfg(unix)]
    {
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
    #[cfg(windows)]
    {
        use std::ptr::null;
        use windows_sys::Win32::{
            Foundation::{FILETIME, SYSTEMTIME},
            System::Time::{SystemTimeToFileTime, TzSpecificLocalTimeToSystemTime},
        };
        const UNIX_TO_FILETIME_SECS: i128 = 11_644_473_600;
        if year < 1970 {
            return None;
        }
        let local = SYSTEMTIME {
            wYear: u16::try_from(year).ok()?,
            wMonth: u16::try_from(month).ok()?,
            wDayOfWeek: 0,
            wDay: u16::try_from(day).ok()?,
            wHour: u16::try_from(hour).ok()?,
            wMinute: u16::try_from(min).ok()?,
            wSecond: 0,
            wMilliseconds: 0,
        };
        let mut utc: SYSTEMTIME = unsafe { std::mem::zeroed() };
        let mut ft: FILETIME = unsafe { std::mem::zeroed() };
        // SAFETY: converts active local wall-clock time to UTC SYSTEMTIME.
        if unsafe { TzSpecificLocalTimeToSystemTime(null(), &local, &mut utc) } == 0 {
            return None;
        }
        // SAFETY: valid stack pointers.
        if unsafe { SystemTimeToFileTime(&utc, &mut ft) } == 0 {
            return None;
        }
        let ticks = (u64::from(ft.dwHighDateTime) << 32) | u64::from(ft.dwLowDateTime);
        let unix_secs = i128::from(ticks / 10_000_000) - UNIX_TO_FILETIME_SECS;
        i64::try_from(unix_secs).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_calendar_hms_decodes_known_epoch() {
        let (y, m, d, h, min, sec) = local_calendar_hms(1_700_000_000).unwrap();
        assert!((2023..=2023).contains(&y));
        assert!((1..=12).contains(&m));
        assert!((1..=31).contains(&d));
        assert!((0..=23).contains(&h));
        assert!((0..=59).contains(&min));
        assert!((0..=59).contains(&sec));
    }

    #[test]
    fn local_ymd_to_epoch_roundtrips_with_local_calendar_hms() {
        let epoch = local_ymd_to_epoch(2026, 6, 15, 14, 30).unwrap();
        assert_eq!(local_calendar_hms(epoch), Some((2026, 6, 15, 14, 30, 0)));
        assert_eq!(local_date_ymd(epoch), (2026, 6, 15));
    }
}
