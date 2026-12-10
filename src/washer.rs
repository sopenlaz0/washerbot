//! Defensive parsing of the SmartThings device status JSON.
//!
//! Nothing here can panic: every missing or wrongly typed field becomes `None`.

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Machine {
    Running,
    Paused,
    Stopped,
}

#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub machine: Option<Machine>,
    pub op_ts: Option<DateTime<Utc>>,
    pub job_state: Option<String>,
    pub job_ts: Option<DateTime<Utc>>,
    pub remaining_minutes: Option<i64>,
    pub progress: Option<i64>,
    pub completion_time: Option<DateTime<Utc>>,
    pub cycle_name: Option<String>,
    pub energy_wh: Option<f64>,
}

/// The state the tracker acts on, after the "stale finish" rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effective {
    Running,
    Paused,
    Stopped,
}

impl Effective {
    pub fn as_str(self) -> &'static str {
        match self {
            Effective::Running => "running",
            Effective::Paused => "paused",
            Effective::Stopped => "stopped",
        }
    }
}

fn parse_ts(v: Option<&Value>) -> Option<DateTime<Utc>> {
    let s = v?.as_str()?;
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|d| d.with_timezone(&Utc))
}

fn as_number(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
    .filter(|f| f.is_finite())
}

fn as_minutes(v: Option<&Value>) -> Option<i64> {
    as_number(v).map(|f| f.round() as i64).filter(|m| *m >= 0)
}

fn as_text(v: Option<&Value>) -> Option<String> {
    let s = v?.as_str()?.trim();
    (!s.is_empty()).then(|| s.to_string())
}

fn machine_from(s: &str) -> Option<Machine> {
    match s.to_ascii_lowercase().as_str() {
        "running" | "run" => Some(Machine::Running),
        "paused" | "pause" => Some(Machine::Paused),
        "ready" | "stop" | "stopped" | "idle" => Some(Machine::Stopped),
        _ => None,
    }
}

impl Snapshot {
    pub fn parse(v: &Value) -> Snapshot {
        let empty = Value::Null;
        let main = v.pointer("/components/main").unwrap_or(&empty);
        let cap = |name: &str| main.get(name);
        let attr =
            |capability: &str, attribute: &str| cap(capability).and_then(|c| c.get(attribute));
        fn value(a: Option<&Value>) -> Option<&Value> {
            a.and_then(|a| a.get("value"))
        }
        fn ts(a: Option<&Value>) -> Option<DateTime<Utc>> {
            parse_ts(a.and_then(|a| a.get("timestamp")))
        }

        let mut s = Snapshot::default();

        // machine state: samsungce first, legacy second
        let sce_op = attr("samsungce.washerOperatingState", "operatingState");
        let leg_op = attr("washerOperatingState", "machineState");
        for a in [sce_op, leg_op] {
            if let Some(m) = as_text(value(a)).and_then(|t| machine_from(&t)) {
                s.machine = Some(m);
                s.op_ts = ts(a);
                break;
            }
        }

        // job state: first capability that has a text value
        let sce_job = attr("samsungce.washerOperatingState", "washerJobState");
        let leg_job = attr("washerOperatingState", "washerJobState");
        for a in [sce_job, leg_job] {
            if let Some(t) = as_text(value(a)) {
                s.job_state = Some(t);
                s.job_ts = ts(a);
                break;
            }
        }

        s.remaining_minutes = as_minutes(value(attr(
            "samsungce.washerOperatingState",
            "remainingTime",
        )));
        s.progress = as_number(value(attr("samsungce.washerOperatingState", "progress")))
            .map(|f| f.round() as i64)
            .filter(|p| (0..=100).contains(p));
        s.completion_time = parse_ts(value(attr("washerOperatingState", "completionTime")));

        for c in ["samsungce.washerCycle", "custom.washerCycle", "washerCycle"] {
            if let Some(name) = as_text(value(attr(c, "washerCycle"))) {
                s.cycle_name = Some(name);
                break;
            }
        }

        // energy: Wh unless the unit says kWh
        let pc = attr("powerConsumptionReport", "powerConsumption");
        if let Some(pc) = pc {
            let val = pc.get("value");
            let number = match val {
                Some(Value::Object(o)) => as_number(o.get("energy")),
                other => as_number(other),
            };
            let unit = pc
                .get("unit")
                .or_else(|| val.and_then(|v| v.get("unit")))
                .and_then(|u| u.as_str())
                .unwrap_or("Wh");
            s.energy_wh = number.map(|n| {
                let wh = if unit.eq_ignore_ascii_case("kwh") {
                    n * 1000.0
                } else {
                    n
                };
                wh.round()
            });
        }
        s
    }

    /// Running / paused / stopped after applying the stale `finish` rule.
    /// `None` means the payload has no usable operating state.
    pub fn effective(&self) -> Option<Effective> {
        match self.machine? {
            Machine::Stopped => Some(Effective::Stopped),
            m => {
                let finished = self
                    .job_state
                    .as_deref()
                    .is_some_and(|j| j.eq_ignore_ascii_case("finish"));
                // A finish only counts when it is NOT older than the running state.
                // Without both timestamps the running machine is trusted.
                let fresh_finish = match (self.job_ts, self.op_ts) {
                    (Some(j), Some(o)) => j >= o,
                    _ => false,
                };
                if finished && fresh_finish {
                    Some(Effective::Stopped)
                } else if m == Machine::Paused {
                    Some(Effective::Paused)
                } else {
                    Some(Effective::Running)
                }
            }
        }
    }

    /// Minutes left: `remainingTime`, else derived from `completionTime`.
    pub fn remaining_at(&self, now: DateTime<Utc>) -> Option<i64> {
        if let Some(r) = self.remaining_minutes {
            return Some(r);
        }
        let c = self.completion_time?;
        let secs = (c - now).num_seconds().max(0);
        Some((secs + 59) / 60)
    }

    /// Estimated finish time.
    pub fn est_finish(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self.remaining_minutes {
            Some(r) => Some(now + TimeDelta::minutes(r)),
            None => self.completion_time,
        }
    }
}
