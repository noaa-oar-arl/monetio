#[inline]
pub const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

#[inline]
pub const fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

#[inline]
pub fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i64> {
    let max_day = days_in_month(year, month);
    if max_day == 0 || day == 0 || day > max_day {
        return None;
    }
    let y = (year as i64) - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month as i64;
    let d = day as i64;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

#[inline]
pub fn ymd_hms_ns(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    nanos: u32,
) -> Option<i64> {
    if hour > 24 || minute > 59 || second > 60 || nanos >= 1_000_000_000 {
        return None;
    }
    if hour == 24 && (minute > 0 || second > 0 || nanos > 0) {
        return None;
    }
    let days = days_from_civil(year, month, day)?;
    let secs = days * 86_400 + (hour as i64) * 3_600 + (minute as i64) * 60 + (second as i64);
    i64::try_from(i128::from(secs) * 1_000_000_000 + i128::from(nanos))
        .ok()
        .filter(|&ns| ns != i64::MIN) // datetime64 reserves this value for NaT.
}

#[inline]
pub fn y_jday_hm_ns(year: i32, jday: u32, hour: u32, minute: u32) -> Option<i64> {
    let max_jday = if is_leap_year(year) { 366 } else { 365 };
    if jday == 0 || jday > max_jday || hour > 24 || minute > 59 || (hour == 24 && minute > 0) {
        return None;
    }
    let jan1 = days_from_civil(year, 1, 1)?;
    let days = jan1 + (jday as i64 - 1);
    let secs = days * 86_400 + (hour as i64) * 3_600 + (minute as i64) * 60;
    secs.checked_mul(1_000_000_000)
}

pub fn parse_pandora_iso_ns(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 15 || b[8] != b'T' {
        return None;
    }
    let year: i32 = s.get(0..4)?.parse().ok()?;
    let month: u32 = s.get(4..6)?.parse().ok()?;
    let day: u32 = s.get(6..8)?.parse().ok()?;
    let hour: u32 = s.get(9..11)?.parse().ok()?;
    let minute: u32 = s.get(11..13)?.parse().ok()?;
    let second: u32 = s.get(13..15)?.parse().ok()?;

    let mut nanos: u32 = 0;
    if let Some(dot_pos) = s.find('.') {
        let end = s.find('Z').unwrap_or(s.len());
        if end > dot_pos + 1 {
            let frac = &s[dot_pos + 1..end];
            let frac_len = frac.len().min(9);
            let val: u32 = frac.get(..frac_len)?.parse().ok()?;
            nanos = val * 10u32.pow((9 - frac_len) as u32);
        }
    }
    ymd_hms_ns(year, month, day, hour, minute, second, nanos)
}

/// Inspect a sample of date strings (`DD-MM-YYYY` vs `MM-DD-YYYY`) to detect day-first ordering.
pub fn detect_dmy_order<'a>(dates: impl IntoIterator<Item = &'a str>) -> bool {
    for d in dates {
        let mut dp = d.trim().split(['-', '/', ':']);
        let (Some(s0), Some(s1), Some(_)) = (dp.next(), dp.next(), dp.next()) else {
            continue;
        };
        let (Ok(p0), Ok(p1)) = (s0.parse::<u32>(), s1.parse::<u32>()) else {
            continue;
        };
        if p0 > 31 {
            return false; // YYYY-MM-DD
        }
        if p0 > 12 && p1 <= 12 {
            return true; // Unambiguous DD-MM-YYYY
        }
        if p1 > 12 && p0 <= 12 {
            return false; // Unambiguous MM-DD-YYYY
        }
    }
    false
}

/// Parse `YYYY-MM-DD`, `MM/DD/YY[YY]`, or `DD-MM-YY[YY]` + optional `HH:MM[:SS]`.
/// Unambiguous day-first dates (`p0 > 12 && p1 <= 12`, e.g. `15-06-2024`) always resolve to `DD-MM-YYYY`;
/// ambiguous dates (`p0 <= 12 && p1 <= 12`) use `prefer_dmy`.
pub fn parse_date_time_ordered_ns(date_str: &str, time_str: &str, prefer_dmy: bool) -> Option<i64> {
    let mut dp = date_str.trim().split(['-', '/']);
    let p0: i32 = dp.next()?.parse().ok()?;
    let p1: u32 = dp.next()?.parse().ok()?;
    let p2: u32 = dp.next()?.parse().ok()?;

    let (year, month, day) = if p0 > 31 {
        (p0, p1, p2)
    } else {
        let mut yy = p2 as i32;
        if yy < 100 {
            yy += if yy < 70 { 2000 } else { 1900 };
        }
        let p0_u = p0 as u32;
        if p0_u > 12 && p1 <= 12 {
            (yy, p1, p0_u)
        } else if p1 > 12 && p0_u <= 12 {
            (yy, p0_u, p1)
        } else if prefer_dmy {
            (yy, p1, p0_u)
        } else {
            (yy, p0_u, p1)
        }
    };

    if time_str.trim().is_empty() {
        return ymd_hms_ns(year, month, day, 0, 0, 0, 0);
    }
    let clean_t = time_str.trim().trim_end_matches('Z');
    let mut tp = clean_t.split(':');
    let hour: u32 = tp.next()?.parse().ok()?;
    let minute: u32 = tp.next().and_then(|v| v.parse().ok()).unwrap_or(0);
    let sec_part = tp.next().unwrap_or("0");
    let second: u32 = sec_part.split('.').next()?.parse().ok()?;
    ymd_hms_ns(year, month, day, hour, minute, second, 0)
}

#[inline]
pub fn parse_ymd_hm_str_ns(date_str: &str, time_str: &str) -> Option<i64> {
    parse_date_time_ordered_ns(date_str, time_str, false)
}

pub fn parse_iso8601_utc_ns(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    let (d, rest) = trimmed.split_once(['T', ' '])?;
    let rest_no_z = rest.trim_end_matches('Z');
    let (t_part, offset_secs) = if let Some(idx) = rest_no_z.find(['+', '-']) {
        let (t, tz) = rest_no_z.split_at(idx);
        let offset = &tz[1..];
        let (hour, minute) = if let Some(parts) = offset.split_once(':') {
            parts
        } else if offset.len() == 4 {
            (offset.get(..2)?, offset.get(2..)?)
        } else {
            (offset, "0")
        };
        let hour: u32 = hour.parse().ok()?;
        let minute: u32 = minute.parse().ok()?;
        if hour > 23 || minute > 59 {
            return None;
        }
        let correction = i64::from(hour * 3600 + minute * 60);
        (
            t,
            if tz.starts_with('+') {
                -correction
            } else {
                correction
            },
        )
    } else {
        (rest_no_z, 0)
    };
    let (clock, nanos) = if let Some((clock, fraction)) = t_part.split_once('.') {
        if fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let digits = fraction.len().min(9);
        let value: i64 = fraction[..digits].parse().ok()?;
        (clock, value * 10i64.pow((9 - digits) as u32))
    } else {
        (t_part, 0)
    };
    let base_ns = parse_ymd_hm_str_ns(d, clock)?;
    base_ns
        .checked_add(offset_secs * 1_000_000_000 + nanos)
        .filter(|&ns| ns != i64::MIN)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_overflow_and_iso_fraction() {
        assert_eq!(ymd_hms_ns(2500, 1, 1, 0, 0, 0, 0), None);
        assert_eq!(y_jday_hm_ns(1500, 1, 0, 0), None);
        assert_eq!(
            parse_iso8601_utc_ns("1970-01-01T01:00:00.123456789+0100"),
            Some(123_456_789)
        );
        assert_eq!(parse_iso8601_utc_ns("1970-01-01T00:00:00+99:00"), None);
    }

    #[test]
    fn test_epoch_leap_and_dmy_disambiguation() {
        assert_eq!(days_from_civil(1970, 1, 1), Some(0));
        assert_eq!(days_from_civil(2024, 2, 29), Some(19782));
        assert_eq!(days_from_civil(2023, 2, 29), None);
        assert_eq!(days_from_civil(2024, 4, 31), None);
        assert_eq!(y_jday_hm_ns(2023, 366, 0, 0), None);
        assert_eq!(ymd_hms_ns(2024, 6, 1, 24, 15, 0, 0), None);
        // Unambiguous DD-MM-YYYY (day=18 > 12) resolves to Aug 18, 2024
        assert_eq!(
            parse_ymd_hm_str_ns("18-08-2024", "12:00:00"),
            ymd_hms_ns(2024, 8, 18, 12, 0, 0, 0)
        );
        // Ambiguous DD-MM-YYYY with prefer_dmy=true resolves 06-08-2024 to Aug 6, 2024
        assert!(detect_dmy_order(["06-08-2024", "15-08-2024"]));
        assert_eq!(
            parse_date_time_ordered_ns("06-08-2024", "09:30", true),
            ymd_hms_ns(2024, 8, 6, 9, 30, 0, 0)
        );
    }
}
