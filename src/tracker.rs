//! The wash cycle state machine.
//!
//! Every state change happens inside ONE SQLite transaction together with the
//! notification (an `outbox` row). The `UNIQUE (cycle_id, kind)` index makes
//! "at most once per cycle" a database fact, not a promise of this code.

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use anyhow::Result;

use crate::config::Config;
use crate::fmt;
use crate::smartthings::{AuthProblem, PollError};
use crate::washer::{Effective, Snapshot};

struct PollerState {
    last_good_poll_at: Option<i64>,
    last_machine_state: Option<String>,
    consecutive_failures: i64,
    last_energy_wh: Option<f64>,
    auth_alert_sent: bool,
}

struct OpenCycle {
    id: i64,
    name: Option<String>,
    start_at: i64,
    energy_start_wh: Option<f64>,
}

fn load_state(tx: &Transaction) -> Result<PollerState> {
    Ok(tx.query_row(
        "SELECT last_good_poll_at, last_machine_state, consecutive_failures, last_energy_wh, auth_alert_sent
         FROM poller_state WHERE id = 1",
        [],
        |r| {
            Ok(PollerState {
                last_good_poll_at: r.get(0)?,
                last_machine_state: r.get(1)?,
                consecutive_failures: r.get(2)?,
                last_energy_wh: r.get(3)?,
                auth_alert_sent: r.get::<_, i64>(4)? != 0,
            })
        },
    )?)
}

fn load_open(tx: &Transaction, device: &str) -> Result<Option<OpenCycle>> {
    Ok(tx
        .query_row(
            "SELECT id, cycle_name, start_at, energy_start_wh FROM cycles
             WHERE device_id = ?1 AND end_at IS NULL",
            [device],
            |r| {
                Ok(OpenCycle {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    start_at: r.get(2)?,
                    energy_start_wh: r.get(3)?,
                })
            },
        )
        .optional()?)
}

/// Queue a message. A second insert of the same (cycle, kind) is ignored.
fn enqueue(
    tx: &Transaction,
    cycle_id: Option<i64>,
    kind: &str,
    text: &str,
    now: i64,
) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO outbox (cycle_id, kind, text, created_at) VALUES (?1, ?2, ?3, ?4)",
        params![cycle_id, kind, text, now],
    )?;
    Ok(())
}

fn ts(t: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(t, 0).unwrap_or_default()
}

fn name_or_unknown(name: &Option<String>) -> &str {
    name.as_deref().unwrap_or("unknown")
}

fn finish_line(
    tz: Tz,
    now: DateTime<Utc>,
    est: Option<DateTime<Utc>>,
    remaining: Option<i64>,
) -> String {
    match (est, remaining) {
        (Some(e), Some(r)) => format!("{} ({} min left)", fmt::time(tz, now, e), r),
        (Some(e), None) => fmt::time(tz, now, e),
        _ => "unknown".to_string(),
    }
}

/// Apply one good poll. `first_since_start` is true for the first good poll of
/// this process (a stop seen then is only an estimate).
pub fn apply_snapshot(
    conn: &mut Connection,
    cfg: &Config,
    device: &str,
    now: DateTime<Utc>,
    first_since_start: bool,
    snap: &Snapshot,
    eff: Effective,
) -> Result<()> {
    let tx = conn.transaction()?;
    let tz = cfg.tz;
    let now_ts = now.timestamp();
    let ps = load_state(&tx)?;
    let interval = cfg.poll_interval.as_secs() as i64;
    let gap = ps.last_good_poll_at.map_or(0, |t| (now_ts - t).max(0));
    let estimated_end = first_since_start || ps.consecutive_failures > 0 || gap > 2 * interval;

    // An open cycle of another device (id changed in .env) can never be closed
    // by a status of this device: close it as an estimate.
    tx.execute(
        "UPDATE cycles
         SET end_at = MAX(?1, start_at),
             duration_minutes = MAX(0, (MAX(?1, start_at) - start_at + 30) / 60),
             end_estimated = 1, paused = 0
         WHERE end_at IS NULL AND device_id != ?2",
        params![now_ts, device],
    )?;

    let open = load_open(&tx, device)?;
    let remaining = snap.remaining_at(now);
    let est = snap.est_finish(now);

    match (open, eff) {
        (None, Effective::Stopped) => {}
        (None, Effective::Running | Effective::Paused) => {
            // Best "before" reading of the energy counter: the one from the last
            // idle poll, if we really saw the washer stopped just before.
            let was_idle =
                ps.last_machine_state.as_deref() == Some("stopped") && gap <= 2 * interval;
            let energy_start = if was_idle {
                ps.last_energy_wh.or(snap.energy_wh)
            } else {
                snap.energy_wh
            };
            tx.execute(
                "INSERT INTO cycles
                   (device_id, cycle_name, start_at, est_finish_at, remaining_minutes, progress, paused, energy_start_wh)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    device,
                    snap.cycle_name,
                    now_ts,
                    est.map(|e| e.timestamp()),
                    remaining,
                    snap.progress,
                    i64::from(eff == Effective::Paused),
                    energy_start
                ],
            )?;
            let id = tx.last_insert_rowid();
            let text = format!(
                "Washer started\nCycle: {}\nStarted: {}\nEstimated finish: {}",
                name_or_unknown(&snap.cycle_name),
                fmt::time(tz, now, now),
                finish_line(tz, now, est, remaining)
            );
            enqueue(&tx, Some(id), "start", &text, now_ts)?;
        }
        (Some(c), Effective::Running | Effective::Paused) => {
            tx.execute(
                "UPDATE cycles
                 SET cycle_name = COALESCE(cycle_name, ?1),
                     est_finish_at = COALESCE(?2, est_finish_at),
                     remaining_minutes = COALESCE(?3, remaining_minutes),
                     progress = COALESCE(?4, progress),
                     paused = ?5
                 WHERE id = ?6",
                params![
                    snap.cycle_name,
                    est.map(|e| e.timestamp()),
                    remaining,
                    snap.progress,
                    i64::from(eff == Effective::Paused),
                    c.id
                ],
            )?;
            if eff == Effective::Running
                && let Some(r) = remaining
                && r > 0
                && r <= cfg.notify_before_minutes
            {
                let name = c.name.clone().or_else(|| snap.cycle_name.clone());
                let text = format!(
                    "Washer: ~{} minute{} left\nCycle: {}\nEstimated finish: {}",
                    r,
                    if r == 1 { "" } else { "s" },
                    name_or_unknown(&name),
                    est.map_or_else(|| "unknown".to_string(), |e| fmt::time(tz, now, e)),
                );
                enqueue(&tx, Some(c.id), "warn", &text, now_ts)?;
            }
        }
        (Some(c), Effective::Stopped) => {
            let end_ts = now_ts.max(c.start_at);
            let minutes = (end_ts - c.start_at + 30) / 60;
            let end_energy = snap.energy_wh.or(ps.last_energy_wh);
            let energy = c
                .energy_start_wh
                .zip(end_energy)
                .map(|(s, e)| e - s)
                .filter(|d| *d > 0.0);
            let name = c.name.clone().or_else(|| snap.cycle_name.clone());
            tx.execute(
                "UPDATE cycles
                 SET end_at = ?1, duration_minutes = ?2, energy_wh = ?3, end_estimated = ?4,
                     paused = 0, cycle_name = COALESCE(cycle_name, ?5)
                 WHERE id = ?6",
                params![
                    end_ts,
                    minutes,
                    energy,
                    i64::from(estimated_end),
                    snap.cycle_name,
                    c.id
                ],
            )?;
            let mut text = format!(
                "Washer finished\nCycle: {}\nStarted: {}\nFinished: {}{}\nDuration: {}",
                name_or_unknown(&name),
                fmt::time(tz, now, ts(c.start_at)),
                fmt::time(tz, now, ts(end_ts)),
                if estimated_end { " (estimated)" } else { "" },
                fmt::duration(minutes),
            );
            if let Some(e) = energy {
                text.push_str(&format!("\nEnergy: {}", fmt::energy(e)));
            }
            enqueue(&tx, Some(c.id), "finish", &text, now_ts)?;
        }
    }

    tx.execute(
        "UPDATE poller_state
         SET last_good_poll_at = ?1, last_poll_ok = 1, last_poll_error = NULL,
             last_machine_state = ?2, consecutive_failures = 0, auth_alert_sent = 0,
             last_energy_wh = COALESCE(?3, last_energy_wh)
         WHERE id = 1",
        params![now_ts, eff.as_str(), snap.energy_wh],
    )?;
    tx.commit()?;
    Ok(())
}

/// Record a failed poll. Cycle state is never touched.
pub fn record_failure(conn: &mut Connection, now: DateTime<Utc>, err: &PollError) -> Result<()> {
    let tx = conn.transaction()?;
    let ps = load_state(&tx)?;
    tx.execute(
        "UPDATE poller_state
         SET last_poll_ok = 0, last_poll_error = ?1, consecutive_failures = consecutive_failures + 1
         WHERE id = 1",
        [err.to_string()],
    )?;
    if let PollError::Auth(problem) = err
        && !ps.auth_alert_sent
    {
        let why = match problem {
            AuthProblem::NoTokens => "no login saved yet",
            AuthProblem::Expired => "the login expired",
        };
        let text = format!(
            "Washer bot cannot log in to SmartThings ({why}). Run on the Mac: washerbot oauth-setup"
        );
        enqueue(&tx, None, "auth_alert", &text, now.timestamp())?;
        tx.execute(
            "UPDATE poller_state SET auth_alert_sent = 1 WHERE id = 1",
            [],
        )?;
    }
    tx.commit()?;
    Ok(())
}

/// Minutes between two instants, rounded up, never negative.
pub fn minutes_left(now: DateTime<Utc>, est: DateTime<Utc>) -> i64 {
    let secs = (est - now).num_seconds().max(0);
    (secs + 59) / 60
}
