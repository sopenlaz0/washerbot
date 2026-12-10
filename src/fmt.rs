//! Time zone math and text formatting. Everything the family sees goes through
//! here, so day boundaries always use the configured `TZ`, never the Mac zone.

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use chrono_tz::Tz;

pub fn local_date(tz: Tz, t: DateTime<Utc>) -> NaiveDate {
    t.with_timezone(&tz).date_naive()
}

/// `14:05` when `t` is on the same local day as `now`, else `Mon 24 Nov 14:05`.
pub fn time(tz: Tz, now: DateTime<Utc>, t: DateTime<Utc>) -> String {
    if local_date(tz, t) == local_date(tz, now) {
        hm(tz, t)
    } else {
        t.with_timezone(&tz).format("%a %-d %b %H:%M").to_string()
    }
}

/// `14:05`.
pub fn hm(tz: Tz, t: DateTime<Utc>) -> String {
    t.with_timezone(&tz).format("%H:%M").to_string()
}

/// `Mon 24 Nov`.
pub fn day_label(d: NaiveDate) -> String {
    d.format("%a %-d %b").to_string()
}

/// `45 min`, `1h 05m`.
pub fn duration(minutes: i64) -> String {
    let m = minutes.max(0);
    if m < 60 {
        format!("{m} min")
    } else {
        format!("{}h {:02}m", m / 60, m % 60)
    }
}

/// `450 Wh`, `1.50 kWh`.
pub fn energy(wh: f64) -> String {
    if wh < 1000.0 {
        format!("{wh:.0} Wh")
    } else {
        format!("{:.2} kWh", wh / 1000.0)
    }
}

/// `1 wash`, `2 washes`.
pub fn washes(n: usize) -> String {
    if n == 1 {
        "1 wash".to_string()
    } else {
        format!("{n} washes")
    }
}

/// First instant of a local day. Tries 00:00 then 01:00.. for zones where
/// midnight does not exist (DST gap).
pub fn day_start(tz: Tz, date: NaiveDate) -> DateTime<Utc> {
    for h in 0..4 {
        if let Some(naive) = date.and_hms_opt(h, 0, 0)
            && let Some(dt) = tz.from_local_datetime(&naive).earliest()
        {
            return dt.with_timezone(&Utc);
        }
    }
    Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).unwrap_or_default())
}

/// Percent-encode everything except RFC 3986 unreserved characters.
pub fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
