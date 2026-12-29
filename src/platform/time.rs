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
}
