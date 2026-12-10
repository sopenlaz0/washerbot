//! Text for the Telegram commands. Pure reads from the database; no network.

use std::collections::BTreeMap;

use anyhow::Result;
use chrono::{DateTime, Datelike, Days, NaiveDate, Utc};
use chrono_tz::Tz;
use rusqlite::{Connection, OptionalExtension};

use crate::config::Config;
use crate::fmt;
use crate::tracker::minutes_left;

#[derive(Clone, Debug)]
struct Cy {
    name: Option<String>,
    start: DateTime<Utc>,
    end: Option<DateTime<Utc>>,
    minutes: Option<i64>,
    energy: Option<f64>,
    est_finish: Option<DateTime<Utc>>,
    progress: Option<i64>,
    paused: bool,
}

impl Cy {
    fn is_open(&self) -> bool {
        self.end.is_none()
    }

    fn minutes(&self) -> i64 {
        self.minutes
            .or_else(|| {
                self.end
                    .map(|e| ((e - self.start).num_seconds().max(0) + 30) / 60)
            })
            .unwrap_or(0)
    }
}

fn ts(t: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(t, 0).unwrap_or_default()
}

const COLS: &str =
    "cycle_name, start_at, end_at, duration_minutes, energy_wh, est_finish_at, progress, paused";

fn row_to_cy(r: &rusqlite::Row) -> rusqlite::Result<Cy> {
    Ok(Cy {
        name: r.get(0)?,
        start: ts(r.get(1)?),
        end: r.get::<_, Option<i64>>(2)?.map(ts),
        minutes: r.get(3)?,
        energy: r.get(4)?,
        est_finish: r.get::<_, Option<i64>>(5)?.map(ts),
        progress: r.get(6)?,
        paused: r.get::<_, i64>(7)? != 0,
    })
}

fn between(conn: &Connection, from: DateTime<Utc>, to: DateTime<Utc>) -> Result<Vec<Cy>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {COLS} FROM cycles WHERE start_at >= ?1 AND start_at < ?2 ORDER BY start_at, id"
    ))?;
    let rows = stmt.query_map([from.timestamp(), to.timestamp()], row_to_cy)?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

pub const HELP: &str = "Washer bot commands:\n\
/status - what the washer is doing now\n\
/today - washes today\n\
/week - last 7 days\n\
/month - this calendar month\n\
/history - last 10 washes\n\
/chatid - show the id of this chat\n\
/help - this message";

/// Answer to a command from the family chat. `None` = unknown command (stay silent).
pub fn reply(
    conn: &Connection,
    cfg: &Config,
    now: DateTime<Utc>,
    cmd: &str,
) -> Result<Option<String>> {
    Ok(match cmd {
        "start" | "help" => Some(HELP.to_string()),
        "status" => Some(status(conn, cfg, now)?),
        "today" => Some(today(conn, cfg.tz, now)?),
        "week" => Some(week(conn, cfg.tz, now)?),
        "month" => Some(month(conn, cfg.tz, now)?),
        "history" => Some(history(conn, cfg.tz, now)?),
        _ => None,
    })
}

/// One line for a cycle: `Mon 24 Nov 18:00 -> 19:15 (1h 15m), Quick, 400 Wh`.
fn cycle_line(tz: Tz, now: DateTime<Utc>, c: &Cy) -> String {
    let start = fmt::time(tz, now, c.start);
    let mut s = match c.end {
        None => format!("{start} -> running"),
        Some(e) => {
            let end = if fmt::local_date(tz, e) == fmt::local_date(tz, c.start) {
                fmt::hm(tz, e)
            } else {
                fmt::time(tz, now, e)
            };
            format!("{start} -> {end} ({})", fmt::duration(c.minutes()))
        }
    };
    if let Some(n) = &c.name {
        s.push_str(&format!(", {n}"));
    }
    if let Some(e) = c.energy {
        s.push_str(&format!(", {}", fmt::energy(e)));
    }
    s
}

/// `Total`, `Busiest day` and `Energy` lines for the finished cycles of a period.
fn totals(tz: Tz, cycles: &[Cy], with_busiest: bool) -> Vec<String> {
    let closed: Vec<&Cy> = cycles.iter().filter(|c| !c.is_open()).collect();
    let n = closed.len();
    if n == 0 {
        return vec!["Total: 0 washes".to_string()];
    }
    let total: i64 = closed.iter().map(|c| c.minutes()).sum();
    let avg = (total + n as i64 / 2) / n as i64;
    let mut lines = vec![format!(
        "Total: {}, {}, average {}",
        fmt::washes(n),
        fmt::duration(total),
        fmt::duration(avg)
    )];
    if with_busiest {
        let mut per_day: BTreeMap<NaiveDate, usize> = BTreeMap::new();
        for c in &closed {
            *per_day.entry(fmt::local_date(tz, c.start)).or_default() += 1;
        }
        // BTreeMap iterates oldest first; keep the first maximum (earliest day wins ties)
        let mut best: Option<(NaiveDate, usize)> = None;
        for (d, k) in per_day {
            if best.is_none_or(|(_, bk)| k > bk) {
                best = Some((d, k));
            }
        }
        if let Some((d, k)) = best {
            lines.push(format!(
                "Busiest day: {} ({})",
                fmt::day_label(d),
                fmt::washes(k)
            ));
        }
    }
    let known: Vec<f64> = closed.iter().filter_map(|c| c.energy).collect();
    if !known.is_empty() {
        let sum: f64 = known.iter().sum();
        if known.len() == n {
            lines.push(format!("Energy: {}", fmt::energy(sum)));
        } else {
            lines.push(format!(
                "Energy: {} (known for {} of {} washes)",
                fmt::energy(sum),
                known.len(),
                n
            ));
        }
    }
    lines
}

fn day_line(date: NaiveDate, cycles: &[&Cy]) -> String {
    let closed: Vec<&&Cy> = cycles.iter().filter(|c| !c.is_open()).collect();
    let running = cycles.len() - closed.len();
    let mut s = format!("{}: ", fmt::day_label(date));
    if closed.is_empty() {
        s.push('-');
    } else {
        let total: i64 = closed.iter().map(|c| c.minutes()).sum();
        s.push_str(&format!(
            "{}, {}",
            fmt::washes(closed.len()),
            fmt::duration(total)
        ));
    }
    if running > 0 {
        s.push_str(&format!(" (+{running} running)"));
    }
    s
}

fn group_by_day(tz: Tz, cycles: &[Cy]) -> BTreeMap<NaiveDate, Vec<&Cy>> {
    let mut m: BTreeMap<NaiveDate, Vec<&Cy>> = BTreeMap::new();
    for c in cycles {
        // a cycle that crosses midnight counts on its START day
        m.entry(fmt::local_date(tz, c.start)).or_default().push(c);
    }
    m
}

fn today(conn: &Connection, tz: Tz, now: DateTime<Utc>) -> Result<String> {
    let d = fmt::local_date(tz, now);
    let next = d.checked_add_days(Days::new(1)).unwrap_or(d);
    let cycles = between(conn, fmt::day_start(tz, d), fmt::day_start(tz, next))?;
    let mut lines = vec![format!("Today ({})", fmt::day_label(d))];
    if cycles.is_empty() {
        lines.push("No washes yet.".to_string());
    } else {
        lines.extend(cycles.iter().map(|c| cycle_line(tz, now, c)));
        if cycles.iter().any(|c| !c.is_open()) {
            lines.extend(totals(tz, &cycles, false));
        }
    }
    Ok(lines.join("\n"))
}

fn week(conn: &Connection, tz: Tz, now: DateTime<Utc>) -> Result<String> {
    let today = fmt::local_date(tz, now);
    let first = today.checked_sub_days(Days::new(6)).unwrap_or(today);
    let next = today.checked_add_days(Days::new(1)).unwrap_or(today);
    let cycles = between(conn, fmt::day_start(tz, first), fmt::day_start(tz, next))?;
    let by_day = group_by_day(tz, &cycles);
    let mut lines = vec![format!(
        "Last 7 days ({} - {})",
        fmt::day_label(first),
        fmt::day_label(today)
    )];
    for i in 0..7 {
        let d = first.checked_add_days(Days::new(i)).unwrap_or(first);
        let list = by_day.get(&d).cloned().unwrap_or_default();
        lines.push(day_line(d, &list));
    }
    lines.extend(totals(tz, &cycles, true));
    Ok(lines.join("\n"))
}

fn month(conn: &Connection, tz: Tz, now: DateTime<Utc>) -> Result<String> {
    let today = fmt::local_date(tz, now);
    let first = today.with_day(1).unwrap_or(today);
    let next_first = first
        .checked_add_months(chrono::Months::new(1))
        .unwrap_or(first);
    let cycles = between(
        conn,
        fmt::day_start(tz, first),
        fmt::day_start(tz, next_first),
    )?;
    let by_day = group_by_day(tz, &cycles);
    let mut lines = vec![first.format("%B %Y").to_string()];
    for (d, list) in &by_day {
        lines.push(day_line(*d, list));
    }
    lines.extend(totals(tz, &cycles, true));
    Ok(lines.join("\n"))
}

fn history(conn: &Connection, tz: Tz, now: DateTime<Utc>) -> Result<String> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {COLS} FROM cycles ORDER BY start_at DESC, id DESC LIMIT 10"
    ))?;
    let cycles = stmt
        .query_map([], row_to_cy)?
        .collect::<Result<Vec<_>, _>>()?;
    if cycles.is_empty() {
        return Ok("No washes recorded yet.".to_string());
    }
    let mut lines = vec!["Last 10 washes (newest first)".to_string()];
    lines.extend(cycles.iter().map(|c| cycle_line(tz, now, c)));
    Ok(lines.join("\n"))
}

fn status(conn: &Connection, cfg: &Config, now: DateTime<Utc>) -> Result<String> {
    let tz = cfg.tz;
    if cfg.washer_device_id.is_none() {
        return Ok(
            "Washer is not set up yet. Put WASHER_DEVICE_ID in .env and restart the bot."
                .to_string(),
        );
    }
    let (last_good, ok, err): (Option<i64>, i64, Option<String>) = conn.query_row(
        "SELECT last_good_poll_at, last_poll_ok, last_poll_error FROM poller_state WHERE id = 1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let open = conn
        .query_row(
            &format!("SELECT {COLS} FROM cycles WHERE end_at IS NULL AND device_id = ?1"),
            [cfg.washer_device_id.as_deref().unwrap_or("")],
            row_to_cy,
        )
        .optional()?;
    let mut lines = Vec::new();
    match &open {
        Some(c) => {
            let state = if c.paused { "paused" } else { "running" };
            match &c.name {
                Some(n) => lines.push(format!("Washer: {state} ({n})")),
                None => lines.push(format!("Washer: {state}")),
            }
            lines.push(format!("Started: {}", fmt::time(tz, now, c.start)));
            if let Some(e) = c.est_finish {
                lines.push(format!(
                    "Estimated finish: {} ({} min left)",
                    fmt::time(tz, now, e),
                    minutes_left(now, e)
                ));
            }
            if let Some(p) = c.progress {
                lines.push(format!("Progress: {p}%"));
            }
        }
        None => {
            lines.push(if last_good.is_none() {
                "Washer: no data yet".to_string()
            } else {
                "Washer: idle".to_string()
            });
            let last: Option<Cy> = conn
                .query_row(
                    &format!(
                        "SELECT {COLS} FROM cycles WHERE end_at IS NOT NULL ORDER BY start_at DESC, id DESC LIMIT 1"
                    ),
                    [],
                    row_to_cy,
                )
                .optional()?;
            if let Some(c) = last {
                lines.push(format!("Last cycle: {}", cycle_line(tz, now, &c)));
            }
        }
    }
    let good = last_good.map(ts);
    if ok == 0 {
        lines.push(format!(
            "Data is stale. Last check failed: {}",
            err.unwrap_or_else(|| "unknown error".to_string())
        ));
        lines.push(format!(
            "Last good check: {}",
            good.map_or_else(|| "never".to_string(), |g| fmt::time(tz, now, g))
        ));
    } else {
        lines.push(format!(
            "Last check: {}",
            good.map_or_else(|| "never".to_string(), |g| fmt::time(tz, now, g))
        ));
    }
    Ok(lines.join("\n"))
}
