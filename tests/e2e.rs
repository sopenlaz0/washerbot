//! End-to-end test for washerbot.
//!
//! The real app (the `washerbot` library and the `washerbot` binary) runs against
//! two fake servers on random local ports:
//!
//! * a fake SmartThings (token endpoint, device list, device status driven by a
//!   scripted timeline that follows the fake clock), and
//! * a fake Telegram Bot API (records `sendMessage`, injects updates).
//!
//! Time is a fake clock, so a 70 minute wash takes a few milliseconds.
//!
//! The test writes `artifacts/e2e-report.json` (steps, messages sent, DB rows,
//! pass/fail for every assertion). The whole run is done TWICE in the same
//! process and both reports must be byte-identical; nothing random (ports, temp
//! paths, real time) may leak into the report.
//!
//! Test-first note: this file and `docs/failure-modes.md` were written before
//! the tracker code.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::Response;
use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use chrono_tz::Asia::Phnom_Penh;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::task::JoinHandle;
use washerbot::{App, Clock, Config, Db, FakeClock, PollOutcome};

const BOT_TOKEN: &str = "123456:TEST-TOKEN";
const BASIC: &str = "Basic dGVzdC1jbGllbnQ6dGVzdC1zZWNyZXQ=";
const CHAT: i64 = -1001;

// ---------------------------------------------------------------------------
// time helpers
// ---------------------------------------------------------------------------

fn at(date: &str, hm: &str) -> DateTime<Utc> {
    let naive =
        chrono::NaiveDateTime::parse_from_str(&format!("{date} {hm}"), "%Y-%m-%d %H:%M").unwrap();
    Phnom_Penh
        .from_local_datetime(&naive)
        .unwrap()
        .with_timezone(&Utc)
}

/// 2025-11-24 (a Monday) at HH:MM Phnom Penh time.
fn lt(hm: &str) -> DateTime<Utc> {
    at("2025-11-24", hm)
}

fn local_iso(secs: i64) -> String {
    Phnom_Penh
        .timestamp_opt(secs, 0)
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%S%:z")
        .to_string()
}

fn tsz(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

fn mins(n: i64) -> TimeDelta {
    TimeDelta::minutes(n)
}

// ---------------------------------------------------------------------------
// recorder (the verifiable artifact)
// ---------------------------------------------------------------------------

struct Recorder {
    scenario: String,
    steps: Vec<Value>,
    assertions: Vec<Value>,
    messages: Vec<Value>,
    db: BTreeMap<String, Value>,
    failed: usize,
}

impl Recorder {
    fn new() -> Self {
        Recorder {
            scenario: String::new(),
            steps: vec![],
            assertions: vec![],
            messages: vec![],
            db: BTreeMap::new(),
            failed: 0,
        }
    }

    fn scenario(&mut self, name: &str) {
        self.scenario = name.to_string();
    }

    fn step(&mut self, text: &str) {
        self.steps.push(json!({
            "n": self.steps.len() + 1,
            "scenario": self.scenario,
            "action": text,
        }));
    }

    fn eq<A: Serialize, B: Serialize>(&mut self, name: &str, actual: A, expected: B) {
        let a = serde_json::to_value(actual).unwrap();
        let e = serde_json::to_value(expected).unwrap();
        let pass = a == e;
        let mut o = json!({
            "id": self.assertions.len() + 1,
            "scenario": self.scenario,
            "step": self.steps.len(),
            "name": name,
            "pass": pass,
        });
        if pass {
            o["value"] = a;
        } else {
            self.failed += 1;
            o["actual"] = a;
            o["expected"] = e;
        }
        self.assertions.push(o);
    }

    fn ok(&mut self, name: &str, cond: bool) {
        self.eq(name, cond, true);
    }

    fn messages_of(&mut self, label: &str, msgs: Vec<(i64, String)>) {
        for (i, (chat, text)) in msgs.into_iter().enumerate() {
            self.messages.push(json!({
                "scenario": self.scenario,
                "harness": label,
                "seq": i + 1,
                "chat_id": chat,
                "text": text,
            }));
        }
    }

    fn db_dump(&mut self, label: &str, tables: Value) {
        self.db
            .insert(format!("{}/{}", self.scenario, label), tables);
    }

    fn to_json(&self) -> String {
        let passed = self.assertions.len() - self.failed;
        let report = json!({
            "report": "washerbot e2e",
            "summary": {
                "steps": self.steps.len(),
                "assertions": self.assertions.len(),
                "passed": passed,
                "failed": self.failed,
                "messages_sent": self.messages.len(),
            },
            "steps": self.steps,
            "assertions": self.assertions,
            "messages_sent": self.messages,
            "db": self.db,
        });
        let mut s = serde_json::to_string_pretty(&report).unwrap();
        s.push('\n');
        s
    }
}

fn outcome_str(o: &PollOutcome) -> String {
    match o {
        PollOutcome::Ok => "ok".into(),
        PollOutcome::Skipped => "skipped".into(),
        PollOutcome::Failed(m) => format!("failed: {m}"),
    }
}

// ---------------------------------------------------------------------------
// small http helpers for the fakes
// ---------------------------------------------------------------------------

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => {
                let h = std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("00");
                out.push(u8::from_str_radix(h, 16).unwrap_or(b'?'));
                i += 2;
            }
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn parse_form(s: &str) -> BTreeMap<String, String> {
    s.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (pct_decode(k), pct_decode(v))
        })
        .collect()
}

fn reply(code: u16, body: String) -> Response {
    Response::builder()
        .status(code)
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap()
}

struct Server {
    base: String,
    handle: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn serve(router: Router) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    Server {
        base: format!("http://127.0.0.1:{port}"),
        handle,
    }
}

// ---------------------------------------------------------------------------
// fake SmartThings
// ---------------------------------------------------------------------------

struct StState {
    clock: Arc<FakeClock>,
    base: String,
    script: Vec<(DateTime<Utc>, Value)>,
    fail_next: VecDeque<u16>,
    raw: Option<(u16, String)>,
    access: Option<(String, DateTime<Utc>)>,
    refresh: Option<String>,
    counter: u32,
    reject_refresh: bool,
    expires_in: i64,
    log: Vec<String>,
}

impl StState {
    fn issue(&mut self) -> String {
        self.counter += 1;
        let n = self.counter;
        let now = self.clock.now();
        self.access = Some((
            format!("fake-access-{n}"),
            now + TimeDelta::seconds(self.expires_in),
        ));
        self.refresh = Some(format!("fake-refresh-{n}"));
        json!({
            "access_token": format!("fake-access-{n}"),
            "refresh_token": format!("fake-refresh-{n}"),
            "token_type": "bearer",
            "expires_in": self.expires_in,
            "scope": "r:devices:* x:devices:*",
        })
        .to_string()
    }

    fn bearer(&self, auth: &str) -> (bool, String) {
        let tok = auth.strip_prefix("Bearer ").unwrap_or("").to_string();
        let ok = match &self.access {
            Some((t, exp)) => *t == tok && self.clock.now() < *exp,
            None => false,
        };
        (ok, tok)
    }

    fn handle(
        &mut self,
        method: &str,
        path: &str,
        query: &str,
        auth: &str,
        body: &str,
    ) -> (u16, String) {
        if method == "POST" && path == "/oauth/token" {
            let f = parse_form(body);
            let grant = f.get("grant_type").cloned().unwrap_or_default();
            let basic = if auth == BASIC { "ok" } else { "bad" };
            let client_ok = f.get("client_id").map(String::as_str) == Some("test-client");
            if grant == "authorization_code" {
                let code = f.get("code").cloned().unwrap_or_default();
                let redirect = f.get("redirect_uri").cloned().unwrap_or_default();
                let good = auth == BASIC
                    && client_ok
                    && code.starts_with("FAKECODE")
                    && redirect == "https://httpbin.org/get";
                let (c, b) = if good {
                    (200, self.issue())
                } else {
                    (400, json!({"error": "invalid_grant"}).to_string())
                };
                self.log.push(format!(
                    "token grant=authorization_code code={code} redirect_uri={redirect} client_id={} basic={basic} -> {c}",
                    f.get("client_id").cloned().unwrap_or_default()
                ));
                return (c, b);
            }
            if grant == "refresh_token" {
                let rt = f.get("refresh_token").cloned().unwrap_or_default();
                let good = !self.reject_refresh
                    && auth == BASIC
                    && client_ok
                    && self.refresh.as_deref() == Some(rt.as_str());
                let (c, b) = if good {
                    (200, self.issue())
                } else {
                    (400, json!({"error": "invalid_grant"}).to_string())
                };
                self.log.push(format!(
                    "token grant=refresh_token refresh={rt} basic={basic} -> {c}"
                ));
                return (c, b);
            }
            self.log.push(format!("token grant={grant} -> 400"));
            return (400, json!({"error": "unsupported_grant_type"}).to_string());
        }

        let (ok, tok) = self.bearer(auth);
        if method == "GET" && path == "/v1/devices" {
            let page = parse_form(query).get("page").cloned().unwrap_or("1".into());
            if !ok {
                self.log
                    .push(format!("devices page={page} bearer={tok} -> 401"));
                return (401, json!({"error": {"code": "Unauthorized"}}).to_string());
            }
            self.log
                .push(format!("devices page={page} bearer={tok} -> 200"));
            let body = if page == "1" {
                json!({
                    "items": [
                        {"deviceId": "washer-1", "label": "Washer", "name": "Samsung Washer",
                         "deviceTypeName": "Samsung OCF Washer",
                         "components": [{"id": "main", "categories": [{"name": "Washer"}]}]},
                        {"deviceId": "tv-1", "label": "Living room TV",
                         "deviceTypeName": "Samsung OCF TV",
                         "components": [{"id": "main", "categories": [{"name": "Television"}]}]}
                    ],
                    "_links": {"next": {"href": format!("{}/v1/devices?page=2", self.base)}}
                })
            } else {
                json!({
                    "items": [{"deviceId": "hub-1", "name": "Hub", "type": "HUB", "components": []}],
                    "_links": {}
                })
            };
            return (200, body.to_string());
        }

        if method == "GET" && path.starts_with("/v1/devices/") && path.ends_with("/status") {
            let id = path
                .trim_start_matches("/v1/devices/")
                .trim_end_matches("/status")
                .to_string();
            if !ok {
                self.log.push(format!("status {id} bearer={tok} -> 401"));
                return (401, json!({"error": {"code": "Unauthorized"}}).to_string());
            }
            if let Some(code) = self.fail_next.pop_front() {
                self.log.push(format!("status {id} bearer={tok} -> {code}"));
                return (code, "oops".into());
            }
            if let Some((code, body)) = self.raw.clone() {
                self.log
                    .push(format!("status {id} bearer={tok} -> {code} (raw)"));
                return (code, body);
            }
            if id != "washer-1" {
                self.log.push(format!("status {id} bearer={tok} -> 404"));
                return (404, json!({"error": {"code": "NotFound"}}).to_string());
            }
            let now = self.clock.now();
            let payload = self
                .script
                .iter()
                .rev()
                .find(|(t, _)| *t <= now)
                .or(self.script.first())
                .map(|(_, v)| v.clone())
                .unwrap_or(json!({"components": {"main": {}}}));
            self.log.push(format!("status {id} bearer={tok} -> 200"));
            return (200, payload.to_string());
        }
        self.log.push(format!("{method} {path} -> 404"));
        (404, "{}".into())
    }
}

async fn st_handler(State(s): State<Arc<Mutex<StState>>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let bytes = axum::body::to_bytes(body, 1 << 20)
        .await
        .unwrap_or_default();
    let body = String::from_utf8_lossy(&bytes).to_string();
    let auth = parts
        .headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let (code, out) = s.lock().unwrap().handle(
        parts.method.as_str(),
        parts.uri.path(),
        parts.uri.query().unwrap_or(""),
        &auth,
        &body,
    );
    reply(code, out)
}

#[derive(Clone)]
struct FakeSt {
    state: Arc<Mutex<StState>>,
    base: String,
    _server: Arc<Server>,
}

impl FakeSt {
    async fn start(clock: Arc<FakeClock>) -> FakeSt {
        let state = Arc::new(Mutex::new(StState {
            clock,
            base: String::new(),
            script: vec![],
            fail_next: VecDeque::new(),
            raw: None,
            access: None,
            refresh: None,
            counter: 0,
            reject_refresh: false,
            expires_in: 3600,
            log: vec![],
        }));
        let router = Router::new().fallback(st_handler).with_state(state.clone());
        let server = serve(router).await;
        state.lock().unwrap().base = server.base.clone();
        FakeSt {
            state,
            base: server.base.clone(),
            _server: Arc::new(server),
        }
    }

    fn script(&self, s: Vec<(DateTime<Utc>, Value)>) {
        let mut st = self.state.lock().unwrap();
        st.script = s;
        st.raw = None;
    }

    /// One payload that stays until the test changes it.
    fn set(&self, v: Value) {
        self.script(vec![(at("2000-01-01", "00:00"), v)]);
    }

    fn set_raw(&self, code: u16, body: &str) {
        self.state.lock().unwrap().raw = Some((code, body.to_string()));
    }

    fn clear_raw(&self) {
        self.state.lock().unwrap().raw = None;
    }

    fn fail_next(&self, codes: &[u16]) {
        self.state
            .lock()
            .unwrap()
            .fail_next
            .extend(codes.iter().copied());
    }

    /// Server forgets the current access token (as if it was revoked early).
    fn revoke_access(&self) {
        self.state.lock().unwrap().access = None;
    }

    fn reject_refresh(&self, on: bool) {
        self.state.lock().unwrap().reject_refresh = on;
    }

    fn preload(&self, access: &str, refresh: &str, expires: DateTime<Utc>, counter: u32) {
        let mut st = self.state.lock().unwrap();
        st.access = Some((access.to_string(), expires));
        st.refresh = Some(refresh.to_string());
        st.counter = counter;
        st.reject_refresh = false;
    }

    fn log(&self) -> Vec<String> {
        self.state.lock().unwrap().log.clone()
    }

    fn log_len(&self) -> usize {
        self.state.lock().unwrap().log.len()
    }

    fn log_from(&self, from: usize) -> Vec<String> {
        self.state.lock().unwrap().log[from..].to_vec()
    }
}

// ---------------------------------------------------------------------------
// fake Telegram
// ---------------------------------------------------------------------------

struct TgState {
    sent: Vec<(i64, String)>,
    updates: Vec<Value>,
    next_id: i64,
    fail_sends: VecDeque<u16>,
    down: bool,
    offsets: Vec<i64>,
    username: String,
    bad_token_calls: usize,
}

async fn tg_handler(State(s): State<Arc<Mutex<TgState>>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let bytes = axum::body::to_bytes(body, 1 << 20)
        .await
        .unwrap_or_default();
    let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let path = parts.uri.path().to_string();
    let mut st = s.lock().unwrap();
    let prefix = format!("/bot{BOT_TOKEN}/");
    let Some(method) = path.strip_prefix(&prefix) else {
        st.bad_token_calls += 1;
        return reply(
            401,
            json!({"ok": false, "error_code": 401, "description": "Unauthorized"}).to_string(),
        );
    };
    match method {
        "getMe" => reply(
            200,
            json!({"ok": true, "result": {"id": 42, "is_bot": true, "username": st.username}})
                .to_string(),
        ),
        "getUpdates" => {
            let offset = body["offset"].as_i64().unwrap_or(0);
            st.offsets.push(offset);
            let list: Vec<Value> = st
                .updates
                .iter()
                .filter(|u| u["update_id"].as_i64().unwrap_or(0) >= offset)
                .cloned()
                .collect();
            reply(200, json!({"ok": true, "result": list}).to_string())
        }
        "sendMessage" => {
            if st.down {
                return reply(500, json!({"ok": false, "error_code": 500}).to_string());
            }
            if let Some(code) = st.fail_sends.pop_front() {
                return reply(
                    code,
                    json!({"ok": false, "error_code": code, "description": "injected failure"})
                        .to_string(),
                );
            }
            let chat = body["chat_id"].as_i64().unwrap_or(0);
            let text = body["text"].as_str().unwrap_or("").to_string();
            st.sent.push((chat, text));
            let n = st.sent.len();
            reply(
                200,
                json!({"ok": true, "result": {"message_id": n}}).to_string(),
            )
        }
        _ => reply(404, json!({"ok": false}).to_string()),
    }
}

#[derive(Clone)]
struct FakeTg {
    state: Arc<Mutex<TgState>>,
    base: String,
    _server: Arc<Server>,
}

impl FakeTg {
    async fn start() -> FakeTg {
        let state = Arc::new(Mutex::new(TgState {
            sent: vec![],
            updates: vec![],
            next_id: 100,
            fail_sends: VecDeque::new(),
            down: false,
            offsets: vec![],
            username: "WasherBot".into(),
            bad_token_calls: 0,
        }));
        let router = Router::new().fallback(tg_handler).with_state(state.clone());
        let server = serve(router).await;
        FakeTg {
            state,
            base: server.base.clone(),
            _server: Arc::new(server),
        }
    }

    fn inject(&self, chat: i64, text: &str) {
        let mut st = self.state.lock().unwrap();
        st.next_id += 1;
        let id = st.next_id;
        st.updates.push(json!({
            "update_id": id,
            "message": {
                "message_id": id,
                "from": {"id": 1, "is_bot": false, "first_name": "Tester"},
                "chat": {"id": chat, "type": "group"},
                "text": text,
            }
        }));
    }

    fn inject_raw(&self, mut v: Value) {
        let mut st = self.state.lock().unwrap();
        st.next_id += 1;
        v["update_id"] = json!(st.next_id);
        st.updates.push(v);
    }

    fn sent(&self) -> Vec<(i64, String)> {
        self.state.lock().unwrap().sent.clone()
    }

    fn sent_len(&self) -> usize {
        self.state.lock().unwrap().sent.len()
    }

    fn sent_from(&self, from: usize) -> Vec<(i64, String)> {
        self.state.lock().unwrap().sent[from..].to_vec()
    }

    fn fail_sends(&self, codes: &[u16]) {
        self.state
            .lock()
            .unwrap()
            .fail_sends
            .extend(codes.iter().copied());
    }

    fn set_down(&self, down: bool) {
        self.state.lock().unwrap().down = down;
    }

    fn offsets(&self) -> Vec<i64> {
        self.state.lock().unwrap().offsets.clone()
    }

    fn bad_token_calls(&self) -> usize {
        self.state.lock().unwrap().bad_token_calls
    }
}

// ---------------------------------------------------------------------------
// washer payload builders
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Sam {
    op: &'static str,
    job: &'static str,
    rem: Option<Value>,
    op_ts: Option<DateTime<Utc>>,
    job_ts: Option<DateTime<Utc>>,
    cycle: Option<&'static str>,
    energy: Option<i64>,
    progress: Option<i64>,
}

fn sam(op: &'static str, job: &'static str, rem: Option<i64>, at: DateTime<Utc>) -> Sam {
    Sam {
        op,
        job,
        rem: rem.map(|r| json!(r)),
        op_ts: Some(at),
        job_ts: Some(at),
        cycle: None,
        energy: None,
        progress: None,
    }
}

impl Sam {
    fn job_ts(mut self, t: DateTime<Utc>) -> Self {
        self.job_ts = Some(t);
        self
    }
    fn no_ts(mut self) -> Self {
        self.op_ts = None;
        self.job_ts = None;
        self
    }
    fn cycle(mut self, c: &'static str) -> Self {
        self.cycle = Some(c);
        self
    }
    fn energy(mut self, wh: i64) -> Self {
        self.energy = Some(wh);
        self
    }
    fn progress(mut self, p: i64) -> Self {
        self.progress = Some(p);
        self
    }
    fn json(&self) -> Value {
        let attr = |v: Value, t: Option<DateTime<Utc>>| {
            let mut o = json!({ "value": v });
            if let Some(t) = t {
                o["timestamp"] = json!(tsz(t));
            }
            o
        };
        let mut os = json!({
            "operatingState": attr(json!(self.op), self.op_ts),
            "washerJobState": attr(json!(self.job), self.job_ts),
        });
        if let Some(r) = &self.rem {
            os["remainingTime"] = json!({"value": r, "unit": "min"});
        }
        if let Some(p) = self.progress {
            os["progress"] = json!({"value": p, "unit": "%"});
        }
        let mut main = json!({ "samsungce.washerOperatingState": os });
        if let Some(c) = self.cycle {
            main["samsungce.washerCycle"] = json!({"washerCycle": {"value": c}});
        }
        if let Some(e) = self.energy {
            main["powerConsumptionReport"] = json!({
                "powerConsumption": {"value": {"energy": e, "deltaEnergy": 0, "power": 0}}
            });
        }
        json!({"components": {"main": main}})
    }
}

/// Old style payload: only `washerOperatingState`.
fn legacy(
    machine: &str,
    job: &str,
    completion: Option<DateTime<Utc>>,
    at: DateTime<Utc>,
    cycle: Option<&str>,
    energy_kwh: Option<f64>,
) -> Value {
    let mut os = json!({
        "machineState": {"value": machine, "timestamp": tsz(at)},
        "washerJobState": {"value": job, "timestamp": tsz(at)},
    });
    if let Some(c) = completion {
        os["completionTime"] = json!({"value": tsz(c).replace(".000Z", "Z")});
    }
    let mut main = json!({ "washerOperatingState": os });
    if let Some(c) = cycle {
        main["washerCycle"] = json!({"washerCycle": {"value": c}});
    }
    if let Some(e) = energy_kwh {
        main["powerConsumptionReport"] = json!({
            "powerConsumption": {"value": {"energy": e}, "unit": "kWh"}
        });
    }
    json!({"components": {"main": main}})
}

fn idle(at: DateTime<Utc>) -> Value {
    sam("ready", "none", None, at).energy(10000).json()
}

// ---------------------------------------------------------------------------
// harness
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Opts {
    interval: u64,
    chat: Option<i64>,
    washer: bool,
    tokens: bool,
    start: DateTime<Utc>,
}

impl Default for Opts {
    fn default() -> Self {
        Opts {
            interval: 60,
            chat: Some(CHAT),
            washer: true,
            tokens: true,
            start: lt("13:50"),
        }
    }
}

struct Harness {
    _dir: tempfile::TempDir,
    clock: Arc<FakeClock>,
    st: FakeSt,
    tg: FakeTg,
    db: Db,
    app: Arc<App>,
    cfg: Config,
    interval: i64,
}

fn env_for(opts: &Opts, st: &FakeSt, tg: &FakeTg, db_path: &Path) -> BTreeMap<String, String> {
    let mut e = BTreeMap::new();
    e.insert("TELEGRAM_BOT_TOKEN".into(), BOT_TOKEN.into());
    if let Some(c) = opts.chat {
        e.insert("TELEGRAM_CHAT_ID".into(), c.to_string());
    }
    e.insert("SMARTTHINGS_CLIENT_ID".into(), "test-client".into());
    e.insert("SMARTTHINGS_CLIENT_SECRET".into(), "test-secret".into());
    if opts.washer {
        e.insert("WASHER_DEVICE_ID".into(), "washer-1".into());
    }
    e.insert("POLL_INTERVAL_SECONDS".into(), opts.interval.to_string());
    e.insert(
        "DATABASE_PATH".into(),
        db_path.to_string_lossy().to_string(),
    );
    e.insert("SMARTTHINGS_API_BASE".into(), st.base.clone());
    e.insert("SMARTTHINGS_AUTH_BASE".into(), st.base.clone());
    e.insert("TELEGRAM_API_BASE".into(), tg.base.clone());
    e
}

impl Harness {
    async fn new(opts: Opts) -> Harness {
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::new(FakeClock::new(opts.start));
        let st = FakeSt::start(clock.clone()).await;
        let tg = FakeTg::start().await;
        let db_path = dir.path().join("data").join("washerbot.db");
        let env = env_for(&opts, &st, &tg, &db_path);
        let cfg = Config::from_lookup(&|k| env.get(k).cloned()).unwrap();
        let db = Db::open(&cfg.database_path).unwrap();
        let dyn_clock: Arc<dyn Clock> = clock.clone();
        let app = App::new(cfg.clone(), db.clone(), dyn_clock).unwrap();
        app.init_bot_identity().await;
        let h = Harness {
            _dir: dir,
            clock,
            st,
            tg,
            db,
            app,
            cfg,
            interval: opts.interval as i64,
        };
        if opts.tokens {
            h.seed_tokens("fake-access-1", "fake-refresh-1", 1);
        }
        h
    }

    /// Put tokens in the DB and make the fake server accept them.
    fn seed_tokens(&self, access: &str, refresh: &str, counter: u32) {
        let now = self.clock.now();
        let exp = now + TimeDelta::seconds(3600);
        self.st.preload(access, refresh, exp, counter);
        let (a, r) = (access.to_string(), refresh.to_string());
        self.db
            .with(|c| {
                c.execute(
                    "INSERT OR REPLACE INTO oauth_tokens (id, access_token, refresh_token, expires_at, updated_at) VALUES (1, ?1, ?2, ?3, ?4)",
                    rusqlite::params![a, r, exp.timestamp(), now.timestamp()],
                )?;
                Ok(())
            })
            .unwrap();
    }

    /// Simulate a process restart: new `App` on the same DB file.
    async fn restart(&mut self) {
        let db = Db::open(&self.cfg.database_path).unwrap();
        let dyn_clock: Arc<dyn Clock> = self.clock.clone();
        self.app = App::new(self.cfg.clone(), db.clone(), dyn_clock).unwrap();
        self.db = db;
        self.app.init_bot_identity().await;
    }

    async fn tick(&self) -> PollOutcome {
        self.clock.advance(TimeDelta::seconds(self.interval));
        let o = self.app.poll_once().await;
        self.app.flush_outbox().await;
        o
    }

    /// Tick every interval until the fake clock reaches `target`.
    async fn advance_to(&self, target: DateTime<Utc>) -> Vec<PollOutcome> {
        let mut out = vec![];
        while self.clock.now() < target {
            out.push(self.tick().await);
        }
        assert_eq!(
            self.clock.now(),
            target,
            "interval does not divide the target time"
        );
        out
    }

    fn sent(&self) -> Vec<String> {
        self.tg.sent().into_iter().map(|(_, t)| t).collect()
    }

    /// Send a command as a chat message and return the replies.
    async fn say(&self, chat: i64, text: &str) -> Vec<(i64, String)> {
        let before = self.tg.sent_len();
        self.tg.inject(chat, text);
        self.app.process_updates(0).await.unwrap();
        self.tg.sent_from(before)
    }

    /// Reply texts for a command from the configured chat (expects one reply).
    async fn ask(&self, text: &str) -> String {
        let mut r = self.say(CHAT, text).await;
        assert_eq!(r.len(), 1, "expected exactly one reply to {text}");
        let (chat, t) = r.remove(0);
        assert_eq!(chat, CHAT);
        t
    }

    fn table(&self, table: &str) -> Vec<Value> {
        dump_table(&self.db, table)
    }

    fn cycles(&self) -> Vec<Value> {
        self.table("cycles")
    }

    fn dump(&self, r: &mut Recorder, label: &str) {
        let tables = json!({
            "cycles": self.table("cycles"),
            "outbox": self.table("outbox"),
            "poller_state": self.table("poller_state"),
            "oauth_tokens": self.table("oauth_tokens"),
        });
        r.db_dump(label, tables);
        r.messages_of(label, self.tg.sent());
    }

    fn outbox_status(&self) -> Vec<String> {
        self.table("outbox")
            .iter()
            .map(|o| {
                format!(
                    "{}:{}",
                    o["kind"].as_str().unwrap(),
                    o["status"].as_str().unwrap()
                )
            })
            .collect()
    }
}

fn dump_table(db: &Db, table: &str) -> Vec<Value> {
    use rusqlite::types::ValueRef;
    db.with(|c| {
        let mut stmt = c.prepare(&format!("SELECT * FROM {table} ORDER BY id"))?;
        let names: Vec<String> = stmt.column_names().map(|s| s.to_string()).collect();
        let rows = stmt
            .query_map([], |row| {
                let mut m = serde_json::Map::new();
                for (i, n) in names.iter().enumerate() {
                    let v = match row.get_ref(i)? {
                        ValueRef::Null => Value::Null,
                        ValueRef::Integer(x) if n.ends_with("_at") => json!(local_iso(x)),
                        ValueRef::Integer(x) => json!(x),
                        ValueRef::Real(f) => json!(f),
                        ValueRef::Text(t) => json!(String::from_utf8_lossy(t)),
                        ValueRef::Blob(_) => json!("<blob>"),
                    };
                    m.insert(n.clone(), v);
                }
                Ok(Value::Object(m))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    })
    .unwrap()
}

fn is_notification(t: &str) -> bool {
    t.starts_with("Washer started")
        || t.starts_with("Washer: ~")
        || t.starts_with("Washer finished")
}

fn notifs(h: &Harness) -> Vec<String> {
    h.sent()
        .into_iter()
        .filter(|t| is_notification(t))
        .collect()
}

fn check_no_duplicates(r: &mut Recorder, h: &Harness) {
    let dups: i64 = h
        .db
        .with(|c| {
            Ok(c.query_row(
                "SELECT COUNT(*) FROM (SELECT 1 FROM outbox WHERE cycle_id IS NOT NULL GROUP BY cycle_id, kind HAVING COUNT(*) > 1)",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    r.eq("no kind is queued twice for one cycle", dups, 0);
    let texts: Vec<String> = h
        .sent()
        .into_iter()
        .filter(|t| is_notification(t))
        .collect();
    let mut uniq = texts.clone();
    uniq.sort();
    uniq.dedup();
    r.eq(
        "no notification text was delivered twice",
        texts.len(),
        uniq.len(),
    );
}

// ---------------------------------------------------------------------------
// the main wash script (14:00 start, pause 14:20-14:30, finish 15:10)
// ---------------------------------------------------------------------------

fn main_script() -> Vec<(DateTime<Utc>, Value)> {
    let base = lt("14:00");
    let mut v = vec![(lt("13:00"), idle(lt("13:00")))];
    for m in 0..=72i64 {
        let t = base + mins(m);
        let (op, rem, op_ts) = if m < 20 {
            ("running", 60 - m, base)
        } else if m < 30 {
            ("paused", 40, base + mins(20))
        } else if m < 70 {
            ("running", 70 - m, base + mins(30))
        } else if m < 72 {
            ("running", 0, base + mins(30))
        } else {
            ("ready", 0, base + mins(72))
        };
        let (job, job_ts) = if m < 1 {
            ("weightSensing", base)
        } else if m < 40 {
            ("wash", base + mins(1))
        } else if m < 60 {
            ("rinse", base + mins(40))
        } else if m < 70 {
            ("spin", base + mins(60))
        } else {
            ("finish", base + mins(70))
        };
        let energy = 10000 + 450 * m.min(70) / 70;
        let progress = (m * 100 / 70).min(100);
        let s = sam(op, job, Some(rem), op_ts)
            .job_ts(job_ts)
            .cycle("Cotton")
            .energy(energy)
            .progress(progress);
        v.push((t, s.json()));
    }
    v
}

// ===========================================================================
// scenarios
// ===========================================================================

async fn s_config(r: &mut Recorder) {
    r.scenario("config");
    r.step("load config with only the bot token");
    let mut env = BTreeMap::new();
    env.insert("TELEGRAM_BOT_TOKEN".to_string(), "t".to_string());
    let cfg = Config::from_lookup(&|k| env.get(k).cloned()).unwrap();
    r.eq(
        "default TZ is Asia/Phnom_Penh",
        cfg.tz.name(),
        "Asia/Phnom_Penh",
    );
    r.eq(
        "default poll interval is 60 s",
        cfg.poll_interval.as_secs(),
        60,
    );
    r.eq("default warning is 5 minutes", cfg.notify_before_minutes, 5);
    r.eq(
        "default SmartThings API base",
        cfg.smartthings_api_base.as_str(),
        "https://api.smartthings.com",
    );
    r.eq(
        "default SmartThings auth base",
        cfg.smartthings_auth_base.as_str(),
        "https://auth-global.api.smartthings.com",
    );
    r.eq(
        "default Telegram base",
        cfg.telegram_api_base.as_str(),
        "https://api.telegram.org",
    );
    r.eq(
        "chat id is unset by default",
        cfg.telegram_chat_id,
        None::<i64>,
    );
    r.eq(
        "washer id is unset by default",
        cfg.washer_device_id.clone(),
        None::<String>,
    );

    r.step("bad values are rejected with a clear error");
    let bad = |k: &str, v: &str| {
        let mut e = env.clone();
        e.insert(k.to_string(), v.to_string());
        Config::from_lookup(&|key| e.get(key).cloned())
            .err()
            .map(|e| e.to_string())
    };
    r.ok(
        "invalid TZ is rejected",
        bad("TZ", "Mars/Olympus").is_some_and(|m| m.contains("TZ")),
    );
    r.ok(
        "invalid chat id is rejected",
        bad("TELEGRAM_CHAT_ID", "abc").is_some_and(|m| m.contains("TELEGRAM_CHAT_ID")),
    );
    r.ok(
        "zero poll interval is rejected",
        bad("POLL_INTERVAL_SECONDS", "0").is_some_and(|m| m.contains("POLL_INTERVAL_SECONDS")),
    );
    r.ok(
        "negative warning minutes are rejected",
        bad("NOTIFY_BEFORE_MINUTES", "-1").is_some_and(|m| m.contains("NOTIFY_BEFORE_MINUTES")),
    );

    r.step("`run` without a bot token stops with a clear error");
    let dir = tempfile::tempdir().unwrap();
    let mut e = BTreeMap::new();
    e.insert(
        "DATABASE_PATH".to_string(),
        dir.path().join("x.db").to_string_lossy().to_string(),
    );
    let cfg = Config::from_lookup(&|k| e.get(k).cloned()).unwrap();
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::new(lt("13:50")));
    let app = App::new(cfg.clone(), Db::open(&cfg.database_path).unwrap(), clock).unwrap();
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let res = app.run(rx).await;
    r.ok(
        "run fails and names TELEGRAM_BOT_TOKEN",
        res.err()
            .is_some_and(|e| e.to_string().contains("TELEGRAM_BOT_TOKEN")),
    );
}

async fn run_cli(
    args: &[&str],
    env: &[(&str, String)],
    stdin: &str,
    cwd: &Path,
) -> (i32, String, String) {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_washerbot"));
    cmd.args(args)
        .env_clear()
        .envs(env.iter().map(|(k, v)| (*k, v.as_str())))
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd.spawn().unwrap();
    let mut si = child.stdin.take().unwrap();
    si.write_all(stdin.as_bytes()).await.unwrap();
    drop(si);
    let out = child.wait_with_output().await.unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

async fn s_cli_oauth_and_devices(r: &mut Recorder) {
    r.scenario("cli_oauth_and_devices");
    let clock = Arc::new(FakeClock::new(lt("13:50")));
    let st = FakeSt::start(clock.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("data").join("washerbot.db");
    let env = vec![
        ("SMARTTHINGS_CLIENT_ID", "test-client".to_string()),
        ("SMARTTHINGS_CLIENT_SECRET", "test-secret".to_string()),
        ("SMARTTHINGS_API_BASE", st.base.clone()),
        ("SMARTTHINGS_AUTH_BASE", st.base.clone()),
        ("DATABASE_PATH", db_path.to_string_lossy().to_string()),
    ];

    r.step("devices before oauth-setup fails and points to oauth-setup");
    let (code, _out, err) = run_cli(&["devices"], &env, "", dir.path()).await;
    r.ok("devices without tokens exits non-zero", code != 0);
    r.ok(
        "error message mentions oauth-setup",
        err.contains("oauth-setup"),
    );

    r.step("oauth-setup with a bare code");
    let (code, out, _err) = run_cli(&["oauth-setup"], &env, "FAKECODE\n", dir.path()).await;
    r.eq("oauth-setup exit code", code, 0);
    let url_line = out
        .lines()
        .find(|l| l.starts_with("http"))
        .unwrap_or("")
        .to_string();
    let url = reqwest::Url::parse(&url_line).unwrap();
    r.eq("authorize path", url.path(), "/oauth/authorize");
    let q: BTreeMap<String, String> = url
        .query_pairs()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    r.eq(
        "authorize query decodes to the expected values",
        &q,
        json!({
            "client_id": "test-client",
            "redirect_uri": "https://httpbin.org/get",
            "response_type": "code",
            "scope": "r:devices:* x:devices:*",
        }),
    );
    r.ok(
        "scope space is percent-encoded (no raw space, no plus)",
        !url_line.contains(' ') && !url_line.contains('+'),
    );
    r.ok(
        "no token is printed",
        !out.contains("fake-access") && !out.contains("fake-refresh"),
    );
    let tokens = dump_table(&Db::open(&db_path).unwrap(), "oauth_tokens");
    r.eq("one token row stored", tokens.len(), 1);
    r.eq(
        "access token stored",
        &tokens[0]["access_token"],
        "fake-access-1",
    );
    r.eq(
        "refresh token stored",
        &tokens[0]["refresh_token"],
        "fake-refresh-1",
    );
    r.ok("expiry is in the future", {
        let exp = Db::open(&db_path)
            .unwrap()
            .with(|c| {
                Ok(c.query_row(
                    "SELECT expires_at FROM oauth_tokens WHERE id = 1",
                    [],
                    |row| row.get::<_, i64>(0),
                )?)
            })
            .unwrap();
        exp > Utc::now().timestamp()
    });

    r.step("oauth-setup again with the whole redirect URL");
    let (code, _out, _err) = run_cli(
        &["oauth-setup"],
        &env,
        "https://httpbin.org/get?code=FAKECODE2&state=abc\n",
        dir.path(),
    )
    .await;
    r.eq("second oauth-setup exit code", code, 0);
    let tokens = dump_table(&Db::open(&db_path).unwrap(), "oauth_tokens");
    r.eq("still one token row after re-auth", tokens.len(), 1);
    r.eq(
        "new access token replaced the old",
        &tokens[0]["access_token"],
        "fake-access-2",
    );

    r.step("devices lists all pages");
    let before = st.log_len();
    let (code, out, _err) = run_cli(&["devices"], &env, "", dir.path()).await;
    r.eq("devices exit code", code, 0);
    let lines: Vec<&str> = out.lines().collect();
    r.ok("header line", lines.contains(&"DEVICE_ID\tLABEL\tTYPE"));
    r.ok(
        "washer row",
        lines.contains(&"washer-1\tWasher\tSamsung OCF Washer [Washer]"),
    );
    r.ok(
        "tv row",
        lines.contains(&"tv-1\tLiving room TV\tSamsung OCF TV [Television]"),
    );
    r.ok(
        "row from page 2 (pagination followed)",
        lines.contains(&"hub-1\tHub\tHUB"),
    );
    r.eq(
        "fake server saw both pages",
        st.log_from(before),
        vec![
            "devices page=1 bearer=fake-access-2 -> 200".to_string(),
            "devices page=2 bearer=fake-access-2 -> 200".to_string(),
        ],
    );

    r.step("token endpoint requests as the fake saw them");
    r.eq("token calls", st.log().into_iter().filter(|l| l.starts_with("token")).collect::<Vec<_>>(), vec![
        "token grant=authorization_code code=FAKECODE redirect_uri=https://httpbin.org/get client_id=test-client basic=ok -> 200".to_string(),
        "token grant=authorization_code code=FAKECODE2 redirect_uri=https://httpbin.org/get client_id=test-client basic=ok -> 200".to_string(),
    ]);
}

async fn s_chatid_before_config(r: &mut Recorder) {
    r.scenario("chatid_before_config");
    let h = Harness::new(Opts {
        chat: None,
        washer: false,
        tokens: false,
        ..Opts::default()
    })
    .await;

    r.step("/chatid in a group before TELEGRAM_CHAT_ID exists");
    let rep = h.say(-555, "/chatid").await;
    r.eq("one reply to the asking chat", rep.len(), 1);
    r.eq("reply goes to chat -555", rep[0].0, -555);
    r.eq(
        "reply text",
        &rep[0].1,
        "Chat id: -555\nPut this in .env as TELEGRAM_CHAT_ID=-555 and restart the bot.",
    );

    r.step("other commands are ignored before config");
    r.eq(
        "/status gets no reply",
        h.say(-555, "/status").await.len(),
        0,
    );
    r.eq("/help gets no reply", h.say(-555, "/help").await.len(), 0);

    r.step("/chatid@WasherBot works, /chatid@OtherBot is for another bot");
    r.eq(
        "addressed to us",
        h.say(-555, "/chatid@WasherBot").await.len(),
        1,
    );
    r.eq(
        "addressed to another bot",
        h.say(-555, "/chatid@OtherBot").await.len(),
        0,
    );

    r.step("private chat (positive id)");
    let rep = h.say(777, "/chatid").await;
    r.eq(
        "private chat reply",
        &rep[0].1,
        "Chat id: 777\nPut this in .env as TELEGRAM_CHAT_ID=777 and restart the bot.",
    );

    r.step("noise: plain text, update without text, update without message");
    h.tg.inject(-555, "hello there");
    h.tg.inject_raw(json!({"message": {"message_id": 1, "chat": {"id": -555, "type": "group"}}}));
    h.tg.inject_raw(json!({"my_chat_member": {"chat": {"id": -555}}}));
    let before = h.tg.sent_len();
    let n = h.app.process_updates(0).await.unwrap();
    r.eq("three updates were consumed", n, 3);
    r.eq("noise got no reply", h.tg.sent_len(), before);

    r.step("poll without washer config is skipped, no send");
    let o = h.app.poll_once().await;
    r.eq("poll outcome", outcome_str(&o), "skipped");
    r.eq("nothing in the outbox", h.table("outbox").len(), 0);
    r.eq(
        "fake Telegram saw no call with a wrong token",
        h.tg.bad_token_calls(),
        0,
    );
    h.dump(r, "main");
}

async fn s_main_cycle(r: &mut Recorder) {
    r.scenario("main_cycle");
    let h = Harness::new(Opts::default()).await;
    h.st.script(main_script());

    r.step("idle from 13:51 to 13:59");
    let outs = h.advance_to(lt("13:59")).await;
    r.ok(
        "all polls ok",
        outs.iter().all(|o| matches!(o, PollOutcome::Ok)),
    );
    r.eq("no cycle yet", h.cycles().len(), 0);
    r.eq("no message yet", h.tg.sent_len(), 0);
    r.eq(
        "/status while idle and no cycle yet",
        h.ask("/status").await,
        "Washer: idle\nLast check: 13:59",
    );

    r.step("14:00 the washer starts");
    h.advance_to(lt("14:00")).await;
    let c = h.cycles();
    r.eq("one cycle row", c.len(), 1);
    r.eq("cycle name", &c[0]["cycle_name"], "Cotton");
    r.eq("start time", &c[0]["start_at"], "2025-11-24T14:00:00+07:00");
    r.eq(
        "estimated finish",
        &c[0]["est_finish_at"],
        "2025-11-24T15:00:00+07:00",
    );
    r.eq("energy counter at start", &c[0]["energy_start_wh"], 10000.0);
    r.eq(
        "start message",
        notifs(&h),
        vec![
            "Washer started\nCycle: Cotton\nStarted: 14:00\nEstimated finish: 15:00 (60 min left)"
                .to_string(),
        ],
    );
    let id = c[0]["id"].clone();

    r.step("remaining time decreases while running (14:10)");
    h.advance_to(lt("14:10")).await;
    r.eq(
        "remaining at 14:10",
        &h.cycles()[0]["remaining_minutes"],
        50,
    );

    r.step("14:20 pause");
    h.advance_to(lt("14:20")).await;
    let c = h.cycles();
    r.eq("paused flag", &c[0]["paused"], 1);
    r.eq("same cycle id while paused", &c[0]["id"], &id);
    r.eq("remaining frozen at 40", &c[0]["remaining_minutes"], 40);
    r.eq("pause sends no message", notifs(&h).len(), 1);
    h.advance_to(lt("14:25")).await;
    r.eq(
        "ETA moves while paused",
        &h.cycles()[0]["est_finish_at"],
        "2025-11-24T15:05:00+07:00",
    );
    r.eq(
        "/status while paused",
        h.ask("/status").await.lines().next().unwrap(),
        "Washer: paused (Cotton)",
    );

    r.step("14:30 resume");
    h.advance_to(lt("14:30")).await;
    let c = h.cycles();
    r.eq("still one cycle", c.len(), 1);
    r.eq("same cycle id after resume", &c[0]["id"], &id);
    r.eq("not paused any more", &c[0]["paused"], 0);
    r.eq(
        "ETA after resume",
        &c[0]["est_finish_at"],
        "2025-11-24T15:10:00+07:00",
    );
    r.eq("resume sends no message", notifs(&h).len(), 1);

    r.step("14:45 /status while running");
    h.advance_to(lt("14:45")).await;
    r.eq(
        "status text",
        h.ask("/status").await,
        "Washer: running (Cotton)\nStarted: 14:00\nEstimated finish: 15:10 (25 min left)\nProgress: 64%\nLast check: 14:45",
    );
    // the /status reply is a bot answer, count notifications only
    let notif = |h: &Harness| notifs(h).len();

    r.step("15:04 no warning yet, 15:05 warning (5 minutes left)");
    h.advance_to(lt("15:04")).await;
    r.eq("no warning at 6 minutes left", notif(&h), 1);
    h.advance_to(lt("15:05")).await;
    r.eq("warning at 5 minutes left", notif(&h), 2);
    let warn = notifs(&h).remove(1);
    r.eq(
        "warning text",
        warn,
        "Washer: ~5 minutes left\nCycle: Cotton\nEstimated finish: 15:10",
    );
    h.advance_to(lt("15:09")).await;
    r.eq("warning is sent only once", notif(&h), 2);

    r.step("15:10 job state finish ends the cycle");
    h.advance_to(lt("15:10")).await;
    let c = h.cycles();
    r.eq("end time", &c[0]["end_at"], "2025-11-24T15:10:00+07:00");
    r.eq("duration minutes", &c[0]["duration_minutes"], 70);
    r.eq("energy used (Wh)", &c[0]["energy_wh"], 450.0);
    r.eq("not an estimate", &c[0]["end_estimated"], 0);
    let fin = notifs(&h).remove(2);
    r.eq(
        "finish text",
        fin,
        "Washer finished\nCycle: Cotton\nStarted: 14:00\nFinished: 15:10\nDuration: 1h 10m\nEnergy: 450 Wh",
    );

    r.step("15:11 still running+finish and 15:12 ready: no phantom cycle");
    h.advance_to(lt("15:20")).await;
    r.eq("still exactly one cycle", h.cycles().len(), 1);
    r.eq("still exactly 3 notifications", notif(&h), 3);
    r.eq(
        "/status when idle shows the last cycle",
        h.ask("/status").await,
        "Washer: idle\nLast cycle: 14:00 -> 15:10 (1h 10m), Cotton, 450 Wh\nLast check: 15:20",
    );
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_token_expiry_and_rotation(r: &mut Recorder) {
    r.scenario("token_expiry_and_rotation");
    let h = Harness::new(Opts {
        interval: 300,
        ..Opts::default()
    })
    .await;
    h.st.set(idle(lt("13:00")));
    // fake clock 13:50, access token valid until 14:50

    r.step("poll every 5 minutes until 14:40: no refresh yet");
    let outs = h.advance_to(lt("14:40")).await;
    r.ok(
        "all polls ok",
        outs.iter().all(|o| matches!(o, PollOutcome::Ok)),
    );
    r.eq(
        "no token call before the 5 minute window",
        h.st.log().iter().filter(|l| l.starts_with("token")).count(),
        0,
    );

    r.step("14:45 is 5 minutes before expiry: refresh first, then status");
    let from = h.st.log_len();
    h.advance_to(lt("14:45")).await;
    r.eq(
        "call order",
        h.st.log_from(from),
        vec![
            "token grant=refresh_token refresh=fake-refresh-1 basic=ok -> 200".to_string(),
            "status washer-1 bearer=fake-access-2 -> 200".to_string(),
        ],
    );
    let t = h.table("oauth_tokens");
    r.eq(
        "rotated refresh token persisted",
        &t[0]["refresh_token"],
        "fake-refresh-2",
    );
    r.eq(
        "new access token persisted",
        &t[0]["access_token"],
        "fake-access-2",
    );
    r.eq(
        "new expiry persisted",
        &t[0]["expires_at"],
        "2025-11-24T15:45:00+07:00",
    );

    r.step("second rotation uses the NEW refresh token");
    let outs = h.advance_to(lt("15:45")).await;
    r.ok(
        "all polls ok",
        outs.iter().all(|o| matches!(o, PollOutcome::Ok)),
    );
    let refreshes: Vec<String> =
        h.st.log()
            .into_iter()
            .filter(|l| l.starts_with("token"))
            .collect();
    r.eq(
        "exactly two refreshes, each with the latest token",
        refreshes,
        vec![
            "token grant=refresh_token refresh=fake-refresh-1 basic=ok -> 200".to_string(),
            "token grant=refresh_token refresh=fake-refresh-2 basic=ok -> 200".to_string(),
        ],
    );
    let t = h.table("oauth_tokens");
    r.eq(
        "refresh token after second rotation",
        &t[0]["refresh_token"],
        "fake-refresh-3",
    );
    r.eq("still a single token row", t.len(), 1);
    r.eq("no messages from token handling", h.tg.sent_len(), 0);
    h.dump(r, "main");
}

async fn s_unauthorized_mid_run(r: &mut Recorder) {
    r.scenario("unauthorized_mid_run");
    let h = Harness::new(Opts::default()).await;
    h.st.script(main_script());
    r.step("run until 14:05");
    h.advance_to(lt("14:05")).await;
    let id = h.cycles()[0]["id"].clone();
    r.eq("one start message", h.tg.sent_len(), 1);

    r.step("server revokes the access token, next poll gets 401");
    h.st.revoke_access();
    let from = h.st.log_len();
    let o = h.tick().await;
    r.eq("poll still succeeds", outcome_str(&o), "ok");
    r.eq(
        "401, one refresh, retry",
        h.st.log_from(from),
        vec![
            "status washer-1 bearer=fake-access-1 -> 401".to_string(),
            "token grant=refresh_token refresh=fake-refresh-1 basic=ok -> 200".to_string(),
            "status washer-1 bearer=fake-access-2 -> 200".to_string(),
        ],
    );
    let c = h.cycles();
    r.eq("same cycle continues", &c[0]["id"], &id);
    r.eq("no second cycle", c.len(), 1);
    r.eq(
        "rotated refresh token saved",
        &h.table("oauth_tokens")[0]["refresh_token"],
        "fake-refresh-2",
    );
    r.eq("no extra message", h.tg.sent_len(), 1);
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_refresh_token_rejected(r: &mut Recorder) {
    r.scenario("refresh_token_rejected");
    let h = Harness::new(Opts {
        tokens: false,
        ..Opts::default()
    })
    .await;
    h.st.set(
        sam("running", "wash", Some(30), lt("13:40"))
            .cycle("Cotton")
            .json(),
    );

    r.step("no tokens at all: polls fail, ONE alert");
    let o1 = h.tick().await;
    let o2 = h.tick().await;
    let o3 = h.tick().await;
    r.eq(
        "first poll",
        outcome_str(&o1),
        "failed: no SmartThings login yet; run washerbot oauth-setup",
    );
    r.ok(
        "second poll fails too",
        matches!(o2, PollOutcome::Failed(_)),
    );
    r.ok("third poll fails too", matches!(o3, PollOutcome::Failed(_)));
    let alerts = |h: &Harness| {
        h.sent()
            .into_iter()
            .filter(|t| t.starts_with("Washer bot cannot log in to SmartThings"))
            .count()
    };
    r.eq("exactly one alert for the failure streak", alerts(&h), 1);
    r.eq("no cycle invented", h.cycles().len(), 0);
    let s = h.ask("/status").await;
    r.ok(
        "/status says the data is stale",
        s.contains("Data is stale"),
    );

    r.step("user runs oauth-setup (tokens appear), bot recovers without restart");
    h.seed_tokens("fake-access-1", "fake-refresh-1", 1);
    let o = h.tick().await;
    r.eq("poll ok again", outcome_str(&o), "ok");
    r.eq("cycle started after recovery", h.cycles().len(), 1);

    r.step("refresh token gets rejected by SmartThings");
    h.st.reject_refresh(true);
    h.st.revoke_access();
    let o = h.tick().await;
    r.eq(
        "poll fails with a login problem",
        outcome_str(&o),
        "failed: SmartThings login expired; run washerbot oauth-setup",
    );
    h.tick().await;
    h.tick().await;
    r.eq(
        "one more alert for the new streak, not one per poll",
        alerts(&h),
        2,
    );
    r.eq(
        "cycle stays open during the outage",
        &h.cycles()[0]["end_at"],
        Value::Null,
    );

    r.step("re-auth again: recovery and alert flag reset");
    h.seed_tokens("fake-access-9", "fake-refresh-9", 9);
    let o = h.tick().await;
    r.eq("poll ok", outcome_str(&o), "ok");
    r.eq(
        "alert flag reset by good poll",
        &h.table("poller_state")[0]["auth_alert_sent"],
        0,
    );
    r.eq("still one cycle", h.cycles().len(), 1);
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_transient_500(r: &mut Recorder) {
    r.scenario("transient_500");
    let h = Harness::new(Opts::default()).await;
    // 14:00 start, 60 min, finish at 15:00, ready at 15:01
    let base = lt("14:00");
    let mut script = vec![(lt("13:00"), idle(lt("13:00")))];
    for m in 0..60 {
        script.push((
            base + mins(m),
            sam("running", "wash", Some(60 - m), base)
                .cycle("Cotton")
                .json(),
        ));
    }
    script.push((
        lt("15:00"),
        sam("ready", "finish", Some(0), lt("15:00"))
            .cycle("Cotton")
            .json(),
    ));
    h.st.script(script);

    r.step("running at 14:10");
    h.advance_to(lt("14:10")).await;
    let id = h.cycles()[0]["id"].clone();
    r.eq("start message sent", h.tg.sent_len(), 1);
    r.eq(
        "normal delay is the interval",
        h.app.next_poll_delay().as_secs(),
        60,
    );

    r.step("one 500: state kept, no phantom cycle, stale in /status");
    h.st.fail_next(&[500]);
    let o = h.tick().await;
    r.eq("outcome", outcome_str(&o), "failed: SmartThings HTTP 500");
    r.eq("cycle untouched", h.cycles().len(), 1);
    r.eq("same id", &h.cycles()[0]["id"], &id);
    r.eq("no message", h.tg.sent_len(), 1);
    r.eq(
        "backoff after 1 failure",
        h.app.next_poll_delay().as_secs(),
        120,
    );
    let s = h.ask("/status").await;
    r.eq(
        "status shows stale data",
        s,
        "Washer: running (Cotton)\nStarted: 14:00\nEstimated finish: 15:00 (49 min left)\nData is stale. Last check failed: SmartThings HTTP 500\nLast good check: 14:10",
    );
    r.step("recovery: back to the normal delay, still the same cycle and one start message");
    let o = h.tick().await;
    r.eq("recovered", outcome_str(&o), "ok");
    r.eq(
        "delay back to the interval",
        h.app.next_poll_delay().as_secs(),
        60,
    );
    r.eq("no second start message", h.tg.sent_len(), 2); // start + the /status reply
    r.eq("same id after recovery", &h.cycles()[0]["id"], &id);

    r.step("a long outage: backoff grows and is capped");
    h.st.fail_next(&[500, 503, 502, 500, 500]);
    let mut delays = vec![];
    for _ in 0..5 {
        h.tick().await;
        delays.push(h.app.next_poll_delay().as_secs());
    }
    r.eq(
        "backoff delays in seconds",
        delays,
        vec![120, 240, 480, 600, 600],
    );
    h.tick().await;

    r.step("the wash ends while polls fail: end is flagged estimated");
    h.advance_to(lt("14:57")).await;
    r.eq(
        "cycle still open at 14:57",
        &h.cycles()[0]["end_at"],
        Value::Null,
    );
    h.st.fail_next(&[500, 500, 500]);
    let outs = h.advance_to(lt("15:00")).await;
    r.ok(
        "three failing polls",
        outs.iter().all(|o| matches!(o, PollOutcome::Failed(_))),
    );
    r.eq(
        "still open, no finish message yet",
        &h.cycles()[0]["end_at"],
        Value::Null,
    );
    let o = h.tick().await;
    r.eq("recovery poll", outcome_str(&o), "ok");
    let c = h.cycles();
    r.eq(
        "closed at the first good poll",
        &c[0]["end_at"],
        "2025-11-24T15:01:00+07:00",
    );
    r.eq("end is an estimate", &c[0]["end_estimated"], 1);
    r.eq("duration", &c[0]["duration_minutes"], 61);
    let fin = h
        .sent()
        .into_iter()
        .filter(|t| t.starts_with("Washer finished"))
        .collect::<Vec<_>>();
    r.eq("finish message says estimated", fin, vec![
        "Washer finished\nCycle: Cotton\nStarted: 14:00\nFinished: 15:01 (estimated)\nDuration: 1h 01m".to_string(),
    ]);
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_restart_mid_cycle(r: &mut Recorder) {
    r.scenario("restart_mid_cycle");
    let mut h = Harness::new(Opts::default()).await;
    // 30 minute wash: 14:00 start, finish 14:30
    let base = lt("14:00");
    let mut script = vec![(lt("13:00"), idle(lt("13:00")))];
    for m in 0..30 {
        script.push((
            base + mins(m),
            sam("running", "wash", Some(30 - m), base)
                .cycle("Cotton")
                .json(),
        ));
    }
    script.push((
        lt("14:30"),
        sam("ready", "finish", Some(0), lt("14:30"))
            .cycle("Cotton")
            .json(),
    ));
    h.st.script(script);

    h.advance_to(lt("14:10")).await;
    let id = h.cycles()[0]["id"].clone();
    r.step("restart at 14:10 while the washer runs");
    h.restart().await;
    let o = h.tick().await;
    r.eq("poll after restart ok", outcome_str(&o), "ok");
    let c = h.cycles();
    r.eq("same cycle resumed", c.len(), 1);
    r.eq("same cycle id", &c[0]["id"], &id);
    r.eq(
        "start time unchanged",
        &c[0]["start_at"],
        "2025-11-24T14:00:00+07:00",
    );
    r.eq("no second start message", h.tg.sent_len(), 1);

    r.step("14:25 warning, then restart inside the warning window");
    h.advance_to(lt("14:25")).await;
    let notif = |h: &Harness| h.sent().into_iter().filter(|t| is_notification(t)).count();
    r.eq("warning sent", notif(&h), 2);
    h.restart().await;
    h.tick().await;
    h.restart().await;
    h.tick().await;
    r.eq("restarts inside the window do not re-warn", notif(&h), 2);
    r.eq(
        "outbox has one warn row",
        h.outbox_status(),
        vec!["start:sent", "warn:sent"],
    );

    r.step("restart at 14:28, washer is stopped when the bot is back (14:30)");
    h.advance_to(lt("14:28")).await;
    h.restart().await;
    h.tick().await; // 14:29
    h.restart().await;
    h.tick().await; // 14:30: first poll of the new process sees "stopped"
    let c = h.cycles();
    r.eq("cycle closed", &c[0]["end_at"], "2025-11-24T14:30:00+07:00");
    r.eq(
        "closed after restart means estimated",
        &c[0]["end_estimated"],
        1,
    );
    r.eq(
        "finish message",
        h.sent().into_iter().filter(|t| t.starts_with("Washer finished")).collect::<Vec<_>>(),
        vec!["Washer finished\nCycle: Cotton\nStarted: 14:00\nFinished: 14:30 (estimated)\nDuration: 30 min".to_string()],
    );
    r.eq("one cycle only", h.cycles().len(), 1);
    check_no_duplicates(r, &h);
    h.dump(r, "restarts");

    r.step("fresh DB: bot starts while the washer already runs; a leftover cycle of another device is closed");
    let h2 = Harness::new(Opts::default()).await;
    h2.st.set(
        sam("running", "wash", Some(40), lt("13:40"))
            .cycle("Cotton")
            .json(),
    );
    h2.db
        .with(|c| {
            c.execute(
                "INSERT INTO cycles (device_id, start_at) VALUES ('old-washer', ?1)",
                [lt("13:00").timestamp()],
            )?;
            Ok(())
        })
        .unwrap();
    let o = h2.tick().await;
    r.eq("poll ok", outcome_str(&o), "ok");
    let c = h2.cycles();
    r.eq("two rows", c.len(), 2);
    r.eq(
        "leftover cycle closed",
        &c[0]["end_at"],
        "2025-11-24T13:51:00+07:00",
    );
    r.eq(
        "leftover cycle flagged estimated",
        &c[0]["end_estimated"],
        1,
    );
    r.eq(
        "new cycle opened for the washer",
        &c[1]["device_id"],
        "washer-1",
    );
    r.eq("new cycle is open", &c[1]["end_at"], Value::Null);
    r.eq(
        "only the real cycle was announced",
        h2.sent(),
        vec![
            "Washer started\nCycle: Cotton\nStarted: 13:51\nEstimated finish: 14:31 (40 min left)"
                .to_string(),
        ],
    );
    h2.dump(r, "mid_cycle_detection");
}

async fn s_stale_finish_ignored(r: &mut Recorder) {
    r.scenario("stale_finish_ignored");
    let h = Harness::new(Opts::default()).await;
    let t = lt;
    let script = vec![
        (t("13:00"), idle(t("13:00"))),
        // cycle 1: 14:00 - 14:20
        (
            t("14:00"),
            sam("running", "wash", Some(20), t("14:00"))
                .cycle("Cotton")
                .json(),
        ),
        (
            t("14:20"),
            sam("ready", "finish", Some(0), t("14:20"))
                .cycle("Cotton")
                .json(),
        ),
        // cycle 2 starts 15:00, but the job state still says the OLD finish (14:20)
        (
            t("15:00"),
            sam("running", "finish", Some(40), t("15:00"))
                .job_ts(t("14:20"))
                .cycle("Eco")
                .json(),
        ),
        (
            t("15:06"),
            sam("running", "wash", Some(34), t("15:00"))
                .job_ts(t("15:06"))
                .cycle("Eco")
                .json(),
        ),
        // running + finish without any timestamps: trust the running machine
        (
            t("15:30"),
            sam("running", "finish", Some(10), t("15:00"))
                .no_ts()
                .cycle("Eco")
                .json(),
        ),
        // real finish: newer than the running state
        (
            t("15:40"),
            sam("running", "finish", Some(0), t("15:00"))
                .job_ts(t("15:40"))
                .cycle("Eco")
                .json(),
        ),
        (
            t("15:42"),
            sam("ready", "finish", Some(0), t("15:42"))
                .job_ts(t("15:40"))
                .cycle("Eco")
                .json(),
        ),
    ];
    h.st.script(script);

    r.step("cycle 1 runs and finishes (14:00-14:20)");
    h.advance_to(t("14:30")).await;
    r.eq(
        "cycle 1 closed",
        &h.cycles()[0]["end_at"],
        "2025-11-24T14:20:00+07:00",
    );
    r.eq("2 notifications so far", h.sent().len(), 2);

    r.step("15:00-15:05 cycle 2 runs but the finish state is stale");
    h.advance_to(t("15:05")).await;
    let c = h.cycles();
    r.eq("cycle 2 started", c.len(), 2);
    r.eq(
        "cycle 2 is still open (stale finish ignored)",
        &c[1]["end_at"],
        Value::Null,
    );
    r.eq(
        "cycle 2 start message",
        h.sent()[2].clone(),
        "Washer started\nCycle: Eco\nStarted: 15:00\nEstimated finish: 15:40 (40 min left)",
    );
    r.eq("no finish message for cycle 2", h.sent().len(), 3);

    r.step("15:30-15:35 running + finish without timestamps is ignored");
    h.advance_to(t("15:35")).await;
    r.eq("cycle 2 still open", &h.cycles()[1]["end_at"], Value::Null);
    r.eq("no new messages", h.sent().len(), 3);
    h.advance_to(t("15:39")).await;

    r.step("15:40 a finish newer than the running state ends cycle 2");
    h.advance_to(t("15:45")).await;
    let c = h.cycles();
    r.eq(
        "cycle 2 closed at 15:40",
        &c[1]["end_at"],
        "2025-11-24T15:40:00+07:00",
    );
    r.eq("not an estimate", &c[1]["end_estimated"], 0);
    let started = h
        .sent()
        .iter()
        .filter(|m| m.starts_with("Washer started"))
        .count();
    let finished = h
        .sent()
        .iter()
        .filter(|m| m.starts_with("Washer finished"))
        .count();
    r.eq("two starts", started, 2);
    r.eq("two finishes", finished, 2);
    r.eq("still two cycles", h.cycles().len(), 2);
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_legacy_capability_payload(r: &mut Recorder) {
    r.scenario("legacy_capability_payload");
    let h = Harness::new(Opts::default()).await;
    let t = lt;
    let mut script = vec![(
        t("13:00"),
        legacy("stop", "none", None, t("13:00"), Some("Normal"), Some(12.5)),
    )];
    // run 14:00 - 14:15, completion 14:40
    for m in 0..15 {
        script.push((
            t("14:00") + mins(m),
            legacy(
                "run",
                "wash",
                Some(t("14:40")),
                t("14:00"),
                Some("Normal"),
                Some(12.5),
            ),
        ));
    }
    // pause 14:15 - 14:20, completion slides to 14:45
    for m in 15..20 {
        script.push((
            t("14:00") + mins(m),
            legacy(
                "pause",
                "wash",
                Some(t("14:45")),
                t("14:15"),
                Some("Normal"),
                Some(12.6),
            ),
        ));
    }
    // resume
    for m in 20..45 {
        script.push((
            t("14:00") + mins(m),
            legacy(
                "run",
                "rinse",
                Some(t("14:45")),
                t("14:20"),
                Some("Normal"),
                Some(12.7),
            ),
        ));
    }
    script.push((
        t("14:45"),
        legacy(
            "stop",
            "finish",
            Some(t("14:45")),
            t("14:45"),
            Some("Normal"),
            Some(12.9),
        ),
    ));
    h.st.script(script);

    r.step("14:00 legacy run");
    h.advance_to(t("14:00")).await;
    let c = h.cycles();
    r.eq("cycle opened", c.len(), 1);
    r.eq(
        "cycle name from the legacy capability",
        &c[0]["cycle_name"],
        "Normal",
    );
    r.eq(
        "ETA from completionTime",
        &c[0]["est_finish_at"],
        "2025-11-24T14:40:00+07:00",
    );
    r.eq(
        "remaining derived from completionTime",
        &c[0]["remaining_minutes"],
        40,
    );
    r.eq("kWh converted to Wh", &c[0]["energy_start_wh"], 12500.0);
    r.eq(
        "start message",
        h.sent(),
        vec![
            "Washer started\nCycle: Normal\nStarted: 14:00\nEstimated finish: 14:40 (40 min left)"
                .to_string(),
        ],
    );

    r.step("14:15 pause, 14:20 resume with a new completion time");
    h.advance_to(t("14:15")).await;
    r.eq("paused (machineState pause)", &h.cycles()[0]["paused"], 1);
    h.advance_to(t("14:20")).await;
    let c = h.cycles();
    r.eq("same cycle", c.len(), 1);
    r.eq("resumed", &c[0]["paused"], 0);
    r.eq(
        "ETA updated",
        &c[0]["est_finish_at"],
        "2025-11-24T14:45:00+07:00",
    );

    r.step("14:40 warning, 14:45 machineState stop");
    h.advance_to(t("14:45")).await;
    r.eq(
        "notifications",
        h.sent(),
        vec![
            "Washer started\nCycle: Normal\nStarted: 14:00\nEstimated finish: 14:40 (40 min left)".to_string(),
            "Washer: ~5 minutes left\nCycle: Normal\nEstimated finish: 14:45".to_string(),
            "Washer finished\nCycle: Normal\nStarted: 14:00\nFinished: 14:45\nDuration: 45 min\nEnergy: 400 Wh".to_string(),
        ],
    );
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_missing_capabilities(r: &mut Recorder) {
    r.scenario("missing_capabilities");
    let h = Harness::new(Opts::default()).await;

    r.step("payloads without any operating state never crash and never invent a cycle");
    let bad: Vec<(&str, Value)> = vec![
        ("empty main component", json!({"components": {"main": {}}})),
        ("empty object", json!({})),
        ("null", Value::Null),
        ("components is a string", json!({"components": "nope"})),
        (
            "operating state present but unusable",
            json!({"components": {"main": {"samsungce.washerOperatingState": {"remainingTime": {"value": "abc"}}}}}),
        ),
        (
            "unknown operating state value",
            json!({"components": {"main": {"samsungce.washerOperatingState": {"operatingState": {"value": 42}}}}}),
        ),
    ];
    let mut outs = vec![];
    for (name, v) in bad {
        h.st.set(v);
        let o = h.tick().await;
        outs.push(json!({"payload": name, "outcome": outcome_str(&o)}));
    }
    r.eq("outcomes", outs, json!([
        {"payload": "empty main component", "outcome": "failed: washer status has no operating state"},
        {"payload": "empty object", "outcome": "failed: washer status has no operating state"},
        {"payload": "null", "outcome": "failed: washer status has no operating state"},
        {"payload": "components is a string", "outcome": "failed: washer status has no operating state"},
        {"payload": "operating state present but unusable", "outcome": "failed: washer status has no operating state"},
        {"payload": "unknown operating state value", "outcome": "failed: washer status has no operating state"},
    ]));
    h.st.set_raw(200, "<html>not json</html>");
    let o = h.tick().await;
    r.eq(
        "html body",
        outcome_str(&o),
        "failed: SmartThings sent an unreadable answer",
    );
    h.st.clear_raw();
    r.eq("no cycle", h.cycles().len(), 0);
    r.eq("no message", h.tg.sent_len(), 0);

    r.step("minimal payload: only the running state");
    h.st.set(json!({"components": {"main": {"samsungce.washerOperatingState": {"operatingState": {"value": "running"}}}}}));
    let o = h.tick().await;
    r.eq("ok", outcome_str(&o), "ok");
    let c = h.cycles();
    r.eq("cycle opened", c.len(), 1);
    r.eq("cycle name is null", &c[0]["cycle_name"], Value::Null);
    r.eq("remaining is null", &c[0]["remaining_minutes"], Value::Null);
    r.eq("ETA is null", &c[0]["est_finish_at"], Value::Null);
    r.eq("energy is null", &c[0]["energy_start_wh"], Value::Null);
    r.eq(
        "start message with unknowns",
        h.sent(),
        vec![
            "Washer started\nCycle: unknown\nStarted: 13:58\nEstimated finish: unknown".to_string(),
        ],
    );

    r.step("cycle name appears later (custom.washerCycle), remainingTime is garbage");
    h.st.set(json!({"components": {"main": {
        "samsungce.washerOperatingState": {
            "operatingState": {"value": "running"},
            "remainingTime": {"value": "abc"}
        },
        "custom.washerCycle": {"washerCycle": {"value": "Eco"}}
    }}}));
    let o = h.tick().await;
    r.eq("ok", outcome_str(&o), "ok");
    r.eq("name filled in", &h.cycles()[0]["cycle_name"], "Eco");
    r.eq(
        "remaining still null",
        &h.cycles()[0]["remaining_minutes"],
        Value::Null,
    );

    r.step("stops");
    h.st.set(json!({"components": {"main": {"samsungce.washerOperatingState": {"operatingState": {"value": "ready"}}}}}));
    let o = h.tick().await;
    r.eq("ok", outcome_str(&o), "ok");
    r.eq(
        "energy delta unknown",
        &h.cycles()[0]["energy_wh"],
        Value::Null,
    );
    r.eq(
        "finish message without energy",
        h.sent()[1].clone(),
        "Washer finished\nCycle: Eco\nStarted: 13:58\nFinished: 14:00\nDuration: 2 min",
    );
    r.eq("2 messages total", h.sent().len(), 2);
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_sleep_restart(r: &mut Recorder) {
    r.scenario("sleep_restart");
    let mut h = Harness::new(Opts::default()).await;
    let t = lt;
    let mut script = vec![(t("13:00"), idle(t("13:00")))];
    for m in 0..60 {
        script.push((
            t("14:00") + mins(m),
            sam("running", "wash", Some(60 - m), t("14:00"))
                .cycle("Cotton")
                .json(),
        ));
    }
    script.push((
        t("15:00"),
        sam("ready", "finish", Some(0), t("15:00"))
            .cycle("Cotton")
            .json(),
    ));
    for m in 0..50 {
        script.push((
            t("17:10") + mins(m),
            sam("running", "wash", Some(50 - m), t("17:10"))
                .cycle("Quick")
                .json(),
        ));
    }
    script.push((
        t("18:00"),
        sam("ready", "finish", Some(0), t("18:00"))
            .cycle("Quick")
            .json(),
    ));
    h.st.script(script);

    r.step("14:30, wash in progress");
    h.advance_to(t("14:30")).await;
    r.eq("cycle open", &h.cycles()[0]["end_at"], Value::Null);

    r.step("the Mac sleeps until 17:00 and the bot is restarted");
    h.clock.set(t("17:00"));
    h.restart().await;
    let o = h.tick().await; // 17:01
    r.eq("poll ok", outcome_str(&o), "ok");
    let c = h.cycles();
    r.eq(
        "closed at wake-up",
        &c[0]["end_at"],
        "2025-11-24T17:01:00+07:00",
    );
    r.eq("flagged estimated", &c[0]["end_estimated"], 1);
    r.eq(
        "finish message says estimated",
        h.sent().into_iter().filter(|m| m.starts_with("Washer finished")).collect::<Vec<_>>(),
        vec!["Washer finished\nCycle: Cotton\nStarted: 14:00\nFinished: 17:01 (estimated)\nDuration: 3h 01m".to_string()],
    );

    r.step("second wash 17:10-18:00, the Mac sleeps WITHOUT a restart");
    h.advance_to(t("17:30")).await;
    r.eq("second cycle open", &h.cycles()[1]["end_at"], Value::Null);
    r.eq(
        "normal polling: not estimated yet",
        &h.cycles()[1]["end_estimated"],
        0,
    );
    h.clock.set(t("19:00"));
    let o = h.tick().await; // 19:01
    r.eq("poll ok", outcome_str(&o), "ok");
    let c = h.cycles();
    r.eq(
        "closed at wake-up",
        &c[1]["end_at"],
        "2025-11-24T19:01:00+07:00",
    );
    r.eq(
        "gap of more than 2 intervals flags estimated",
        &c[1]["end_estimated"],
        1,
    );
    r.eq(
        "second finish message",
        h.sent().into_iter().filter(|m| m.starts_with("Washer finished")).nth(1).unwrap(),
        "Washer finished\nCycle: Quick\nStarted: 17:10\nFinished: 19:01 (estimated)\nDuration: 1h 51m",
    );
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_lost_telegram_send(r: &mut Recorder) {
    r.scenario("lost_telegram_send");
    let h = Harness::new(Opts::default()).await;
    let t = lt;
    let mut script = vec![(t("13:00"), idle(t("13:00")))];
    // wash 1: 14:00 - 14:10 (10 minutes)
    for m in 0..10 {
        script.push((
            t("14:00") + mins(m),
            sam("running", "wash", Some(10 - m), t("14:00"))
                .cycle("Quick")
                .json(),
        ));
    }
    script.push((
        t("14:10"),
        sam("ready", "finish", Some(0), t("14:10"))
            .cycle("Quick")
            .json(),
    ));
    // wash 2: 14:20 - 14:30
    for m in 0..10 {
        script.push((
            t("14:20") + mins(m),
            sam("running", "wash", Some(10 - m), t("14:20"))
                .cycle("Eco")
                .json(),
        ));
    }
    script.push((
        t("14:30"),
        sam("ready", "finish", Some(0), t("14:30"))
            .cycle("Eco")
            .json(),
    ));
    h.st.script(script);

    r.step("14:00 start message hits a Telegram 500");
    h.tg.fail_sends(&[500]);
    let o = {
        h.advance_to(t("13:59")).await;
        h.tick().await
    };
    r.eq("poll itself is fine", outcome_str(&o), "ok");
    r.eq("nothing delivered", h.tg.sent_len(), 0);
    r.eq(
        "outbox keeps it pending",
        h.outbox_status(),
        vec!["start:pending"],
    );
    r.eq("attempt counted", &h.table("outbox")[0]["attempts"], 1);

    r.step("14:01 retry delivers it exactly once");
    h.tick().await;
    r.eq(
        "delivered once",
        h.sent(),
        vec![
            "Washer started\nCycle: Quick\nStarted: 14:00\nEstimated finish: 14:10 (10 min left)"
                .to_string(),
        ],
    );
    r.eq("outbox", h.outbox_status(), vec!["start:sent"]);
    h.advance_to(t("14:04")).await;
    r.eq("no resend while healthy", h.tg.sent_len(), 1);

    r.step("14:05 warning hits a permanent error (400): failed, never retried");
    h.tg.fail_sends(&[400]);
    h.tick().await;
    r.eq("warning not delivered", h.tg.sent_len(), 1);
    r.eq(
        "outbox marks it failed",
        h.outbox_status(),
        vec!["start:sent", "warn:failed"],
    );
    h.advance_to(t("14:09")).await;
    r.eq("no retry of a permanent failure", h.tg.sent_len(), 1);

    r.step("14:10 finish goes out normally after the failed warning");
    h.tick().await;
    r.eq("finish delivered", h.tg.sent_len(), 2);
    r.eq(
        "outbox",
        h.outbox_status(),
        vec!["start:sent", "warn:failed", "finish:sent"],
    );

    r.step("14:20-14:30 Telegram is down for the whole second wash");
    h.advance_to(t("14:19")).await;
    h.tg.set_down(true);
    h.advance_to(t("14:31")).await;
    r.eq("nothing delivered while down", h.tg.sent_len(), 2);
    r.eq(
        "all three are pending",
        h.outbox_status(),
        vec![
            "start:sent",
            "warn:failed",
            "finish:sent",
            "start:pending",
            "warn:pending",
            "finish:pending",
        ],
    );

    r.step("14:32 Telegram is back: start and finish go out, the late warning is dropped");
    h.tg.set_down(false);
    h.tick().await;
    let late: Vec<String> = h.sent().into_iter().skip(2).collect();
    r.eq(
        "delivered in order, warning skipped",
        late,
        vec![
            "Washer started\nCycle: Eco\nStarted: 14:20\nEstimated finish: 14:30 (10 min left)"
                .to_string(),
            "Washer finished\nCycle: Eco\nStarted: 14:20\nFinished: 14:30\nDuration: 10 min"
                .to_string(),
        ],
    );
    r.eq(
        "outbox statuses",
        h.outbox_status(),
        vec![
            "start:sent",
            "warn:failed",
            "finish:sent",
            "start:sent",
            "warn:dropped",
            "finish:sent",
        ],
    );
    h.tick().await;
    r.eq("nothing more is sent later", h.tg.sent_len(), 4);
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

struct Seed {
    start: (&'static str, &'static str),
    end: Option<(&'static str, &'static str)>,
    name: Option<&'static str>,
    energy: Option<f64>,
}

fn seed(
    start: (&'static str, &'static str),
    end: Option<(&'static str, &'static str)>,
    name: Option<&'static str>,
    energy: Option<f64>,
) -> Seed {
    Seed {
        start,
        end,
        name,
        energy,
    }
}

async fn s_stats_commands(r: &mut Recorder) {
    r.scenario("stats_commands");
    // "now" is Wed 26 Nov 2025 20:00 in Phnom Penh
    let h = Harness::new(Opts {
        start: at("2025-11-26", "20:00"),
        tokens: false,
        ..Opts::default()
    })
    .await;
    let seeds = vec![
        seed(
            ("2025-10-05", "08:00"),
            Some(("2025-10-05", "09:00")),
            None,
            None,
        ),
        seed(
            ("2025-10-12", "08:00"),
            Some(("2025-10-12", "09:00")),
            None,
            None,
        ),
        seed(
            ("2025-10-20", "08:00"),
            Some(("2025-10-20", "09:00")),
            None,
            None,
        ),
        seed(
            ("2025-10-31", "22:00"),
            Some(("2025-10-31", "23:00")),
            None,
            None,
        ),
        // crosses midnight AND the month border: counts on Oct 31
        seed(
            ("2025-10-31", "23:30"),
            Some(("2025-11-01", "00:40")),
            None,
            None,
        ),
        seed(
            ("2025-11-17", "09:00"),
            Some(("2025-11-17", "10:00")),
            None,
            None,
        ),
        seed(
            ("2025-11-20", "08:00"),
            Some(("2025-11-20", "09:30")),
            Some("Bedding"),
            Some(600.0),
        ),
        // crosses midnight: counts on Sat 22 Nov
        seed(
            ("2025-11-22", "23:30"),
            Some(("2025-11-23", "00:45")),
            Some("Towels"),
            None,
        ),
        seed(
            ("2025-11-24", "07:10"),
            Some(("2025-11-24", "08:10")),
            Some("Cotton"),
            Some(400.0),
        ),
        seed(
            ("2025-11-24", "18:00"),
            Some(("2025-11-24", "19:15")),
            Some("Quick"),
            None,
        ),
        seed(
            ("2025-11-26", "09:00"),
            Some(("2025-11-26", "10:00")),
            Some("Cotton"),
            Some(500.0),
        ),
        seed(("2025-11-26", "19:30"), None, Some("Cotton"), None),
    ];
    r.step("seed 12 cycles over two months, two of them crossing midnight, one still running");
    h.db
        .with(|c| {
            for s in &seeds {
                let start = at(s.start.0, s.start.1).timestamp();
                let end = s.end.map(|e| at(e.0, e.1).timestamp());
                let dur = end.map(|e| (e - start) / 60);
                c.execute(
                    "INSERT INTO cycles (device_id, cycle_name, start_at, end_at, duration_minutes, energy_wh) VALUES ('washer-1', ?1, ?2, ?3, ?4, ?5)",
                    rusqlite::params![s.name, start, end, dur, s.energy],
                )?;
            }
            Ok(())
        })
        .unwrap();

    r.step("/today");
    r.eq(
        "/today",
        h.ask("/today").await,
        "Today (Wed 26 Nov)\n09:00 -> 10:00 (1h 00m), Cotton, 500 Wh\n19:30 -> running, Cotton\nTotal: 1 wash, 1h 00m, average 1h 00m\nEnergy: 500 Wh",
    );
    r.eq(
        "/today@WasherBot",
        h.ask("/today@WasherBot").await.lines().next().unwrap(),
        "Today (Wed 26 Nov)",
    );

    r.step("/week (last 7 days, per day, midnight crossing counts on its start day)");
    r.eq(
        "/week",
        h.ask("/week").await,
        "Last 7 days (Thu 20 Nov - Wed 26 Nov)\n\
Thu 20 Nov: 1 wash, 1h 30m\n\
Fri 21 Nov: -\n\
Sat 22 Nov: 1 wash, 1h 15m\n\
Sun 23 Nov: -\n\
Mon 24 Nov: 2 washes, 2h 15m\n\
Tue 25 Nov: -\n\
Wed 26 Nov: 1 wash, 1h 00m (+1 running)\n\
Total: 5 washes, 6h 00m, average 1h 12m\n\
Busiest day: Mon 24 Nov (2 washes)\n\
Energy: 1.50 kWh (known for 3 of 5 washes)",
    );

    r.step("/month (calendar month in TZ; Oct 31 23:30 cycle belongs to October)");
    r.eq(
        "/month",
        h.ask("/month").await,
        "November 2025\n\
Mon 17 Nov: 1 wash, 1h 00m\n\
Thu 20 Nov: 1 wash, 1h 30m\n\
Sat 22 Nov: 1 wash, 1h 15m\n\
Mon 24 Nov: 2 washes, 2h 15m\n\
Wed 26 Nov: 1 wash, 1h 00m (+1 running)\n\
Total: 6 washes, 7h 00m, average 1h 10m\n\
Busiest day: Mon 24 Nov (2 washes)\n\
Energy: 1.50 kWh (known for 3 of 6 washes)",
    );

    r.step("/history (last 10, newest first)");
    r.eq(
        "/history",
        h.ask("/history").await,
        "Last 10 washes (newest first)\n\
19:30 -> running, Cotton\n\
09:00 -> 10:00 (1h 00m), Cotton, 500 Wh\n\
Mon 24 Nov 18:00 -> 19:15 (1h 15m), Quick\n\
Mon 24 Nov 07:10 -> 08:10 (1h 00m), Cotton, 400 Wh\n\
Sat 22 Nov 23:30 -> Sun 23 Nov 00:45 (1h 15m), Towels\n\
Thu 20 Nov 08:00 -> 09:30 (1h 30m), Bedding, 600 Wh\n\
Mon 17 Nov 09:00 -> 10:00 (1h 00m)\n\
Fri 31 Oct 23:30 -> Sat 1 Nov 00:40 (1h 10m)\n\
Fri 31 Oct 22:00 -> 23:00 (1h 00m)\n\
Mon 20 Oct 08:00 -> 09:00 (1h 00m)",
    );

    r.step("/help lists every command");
    let help = h.ask("/help").await;
    for cmd in [
        "/status", "/today", "/week", "/month", "/history", "/chatid", "/help",
    ] {
        r.ok(&format!("help mentions {cmd}"), help.contains(cmd));
    }
    r.eq("seeded rows untouched by commands", h.cycles().len(), 12);
    h.dump(r, "main");
}

async fn s_foreign_chat_and_offsets(r: &mut Recorder) {
    r.scenario("foreign_chat_and_offsets");
    let mut h = Harness::new(Opts::default()).await;
    h.st.set(idle(lt("13:00")));
    h.tick().await;

    r.step("a foreign chat gets nothing except /chatid");
    r.eq(
        "/status from foreign chat ignored",
        h.say(-999, "/status").await.len(),
        0,
    );
    r.eq(
        "/today from foreign chat ignored",
        h.say(-999, "/today").await.len(),
        0,
    );
    r.eq(
        "/history from foreign chat ignored",
        h.say(-999, "/history").await.len(),
        0,
    );
    r.eq(
        "/help from foreign chat ignored",
        h.say(-999, "/help").await.len(),
        0,
    );
    let rep = h.say(-999, "/chatid").await;
    r.eq(
        "/chatid still answers there",
        &rep[0].1,
        "Chat id: -999\nPut this in .env as TELEGRAM_CHAT_ID=-999 and restart the bot.",
    );
    r.eq("no state change from foreign chat", h.cycles().len(), 0);

    r.step("configured chat: @BotName suffix");
    r.eq(
        "/status@WasherBot answered",
        h.say(CHAT, "/status@WasherBot").await.len(),
        1,
    );
    r.eq(
        "/status@OtherBot ignored",
        h.say(CHAT, "/status@OtherBot").await.len(),
        0,
    );
    r.eq(
        "unknown command ignored",
        h.say(CHAT, "/dance").await.len(),
        0,
    );
    r.eq(
        "upper case command works",
        h.say(CHAT, "/STATUS").await.len(),
        1,
    );
    r.eq(
        "command with arguments works",
        h.say(CHAT, "/history please").await.len(),
        1,
    );

    r.step("offsets are persisted: a restart does not ask for old updates");
    let last_id = h.tg.state.lock().unwrap().next_id;
    h.app.process_updates(0).await.unwrap();
    h.restart().await;
    h.app.process_updates(0).await.unwrap();
    let offs = h.tg.offsets();
    r.eq(
        "first request of the new process uses offset last+1",
        *offs.last().unwrap(),
        last_id + 1,
    );
    r.eq(
        "stored offset in the DB",
        &h.table("poller_state")[0]["telegram_offset"],
        last_id + 1,
    );
    r.eq("no reply to old commands after restart", h.tg.sent_len(), 4);
    h.dump(r, "main");
}

async fn s_midnight_crossing_live(r: &mut Recorder) {
    r.scenario("midnight_crossing_live");
    let h = Harness::new(Opts {
        interval: 300,
        start: at("2025-11-22", "23:00"),
        ..Opts::default()
    })
    .await;
    // 23:30 -> 00:45 (75 min), polled every 5 minutes
    let mut script = vec![(at("2025-11-22", "22:00"), idle(at("2025-11-22", "22:00")))];
    for k in 0..15 {
        let t = at("2025-11-22", "23:30") + mins(5 * k);
        script.push((
            t,
            sam(
                "running",
                "wash",
                Some(75 - 5 * k),
                at("2025-11-22", "23:30"),
            )
            .cycle("Towels")
            .json(),
        ));
    }
    script.push((
        at("2025-11-23", "00:45"),
        sam("ready", "finish", Some(0), at("2025-11-23", "00:45"))
            .cycle("Towels")
            .json(),
    ));
    h.st.script(script);

    r.step("23:30 start, shown with the finish on the next day");
    h.advance_to(at("2025-11-22", "23:30")).await;
    r.eq(
        "start message",
        h.sent(),
        vec!["Washer started\nCycle: Towels\nStarted: 23:30\nEstimated finish: Sun 23 Nov 00:45 (75 min left)".to_string()],
    );

    r.step("00:00 midnight passes in the middle of the cycle");
    h.advance_to(at("2025-11-23", "00:00")).await;
    r.eq("still one open cycle", h.cycles().len(), 1);
    r.eq(
        "/status after midnight",
        h.ask("/status").await,
        "Washer: running (Towels)\nStarted: Sat 22 Nov 23:30\nEstimated finish: 00:45 (45 min left)\nLast check: 00:00",
    );

    r.step("00:40 warning, 00:45 finish");
    h.advance_to(at("2025-11-23", "00:45")).await;
    let notif: Vec<String> = h
        .sent()
        .into_iter()
        .filter(|t| is_notification(t))
        .collect();
    r.eq("notifications", notif, vec![
        "Washer started\nCycle: Towels\nStarted: 23:30\nEstimated finish: Sun 23 Nov 00:45 (75 min left)".to_string(),
        "Washer: ~5 minutes left\nCycle: Towels\nEstimated finish: 00:45".to_string(),
        "Washer finished\nCycle: Towels\nStarted: Sat 22 Nov 23:30\nFinished: 00:45\nDuration: 1h 15m".to_string(),
    ]);

    r.step("00:50 stats: the cycle counts on its start day (Sat), not on Sun");
    h.advance_to(at("2025-11-23", "00:50")).await;
    r.eq(
        "/today is empty on the new day",
        h.ask("/today").await,
        "Today (Sun 23 Nov)\nNo washes yet.",
    );
    r.eq(
        "/week lists it on Saturday",
        h.ask("/week").await,
        "Last 7 days (Mon 17 Nov - Sun 23 Nov)\n\
Mon 17 Nov: -\n\
Tue 18 Nov: -\n\
Wed 19 Nov: -\n\
Thu 20 Nov: -\n\
Fri 21 Nov: -\n\
Sat 22 Nov: 1 wash, 1h 15m\n\
Sun 23 Nov: -\n\
Total: 1 wash, 1h 15m, average 1h 15m\n\
Busiest day: Sat 22 Nov (1 wash)",
    );
    check_no_duplicates(r, &h);
    h.dump(r, "main");
}

async fn s_run_loop(r: &mut Recorder) {
    r.scenario("run_loop");
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(FakeClock::new(lt("13:50")));
    let st = FakeSt::start(clock.clone()).await;
    let tg = FakeTg::start().await;
    let opts = Opts::default();
    let env = env_for(&opts, &st, &tg, &dir.path().join("w.db"));
    let mut cfg = Config::from_lookup(&|k| env.get(k).cloned()).unwrap();
    cfg.poll_interval = Duration::from_millis(40);
    cfg.telegram_long_poll_secs = 0;
    let db = Db::open(&cfg.database_path).unwrap();
    let exp = lt("13:50") + TimeDelta::seconds(3600);
    st.preload("fake-access-1", "fake-refresh-1", exp, 1);
    db.with(|c| {
        c.execute(
            "INSERT INTO oauth_tokens (id, access_token, refresh_token, expires_at, updated_at) VALUES (1, 'fake-access-1', 'fake-refresh-1', ?1, ?2)",
            [exp.timestamp(), lt("13:50").timestamp()],
        )?;
        Ok(())
    })
    .unwrap();
    st.set(
        sam("running", "wash", Some(30), lt("13:40"))
            .cycle("Cotton")
            .json(),
    );
    let dyn_clock: Arc<dyn Clock> = clock.clone();
    let app = App::new(cfg, db.clone(), dyn_clock).unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);

    r.step("start the real run loop with a 40 ms interval");
    let a2 = app.clone();
    let task = tokio::spawn(async move { a2.run(rx).await });
    let mut got_start = false;
    for _ in 0..500 {
        if tg
            .sent()
            .iter()
            .any(|(_, t)| t.starts_with("Washer started"))
        {
            got_start = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    r.ok("start message delivered by the loop", got_start);

    r.step("a command sent while the loop runs gets an answer");
    tg.inject(CHAT, "/status");
    let mut got_status = false;
    for _ in 0..500 {
        if tg
            .sent()
            .iter()
            .any(|(_, t)| t.starts_with("Washer: running"))
        {
            got_status = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    r.ok("/status answered by the loop", got_status);

    r.step("wait for several polls, then shut down gracefully");
    for _ in 0..500 {
        if st.log().iter().filter(|l| l.starts_with("status")).count() >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    r.ok(
        "at least 5 polls happened",
        st.log().iter().filter(|l| l.starts_with("status")).count() >= 5,
    );
    tx.send(true).unwrap();
    let res = tokio::time::timeout(Duration::from_secs(10), task).await;
    r.ok(
        "loop stops after the shutdown signal",
        matches!(res, Ok(Ok(Ok(())))),
    );
    let started = tg
        .sent()
        .iter()
        .filter(|(_, t)| t.starts_with("Washer started"))
        .count();
    r.eq("exactly one start message despite many polls", started, 1);
    r.eq("exactly one cycle", dump_table(&db, "cycles").len(), 1);
}

// ---------------------------------------------------------------------------
// entry point
// ---------------------------------------------------------------------------

async fn run_all() -> Recorder {
    let mut r = Recorder::new();
    s_config(&mut r).await;
    s_cli_oauth_and_devices(&mut r).await;
    s_chatid_before_config(&mut r).await;
    s_main_cycle(&mut r).await;
    s_token_expiry_and_rotation(&mut r).await;
    s_unauthorized_mid_run(&mut r).await;
    s_refresh_token_rejected(&mut r).await;
    s_transient_500(&mut r).await;
    s_restart_mid_cycle(&mut r).await;
    s_stale_finish_ignored(&mut r).await;
    s_legacy_capability_payload(&mut r).await;
    s_missing_capabilities(&mut r).await;
    s_sleep_restart(&mut r).await;
    s_lost_telegram_send(&mut r).await;
    s_stats_commands(&mut r).await;
    s_foreign_chat_and_offsets(&mut r).await;
    s_midnight_crossing_live(&mut r).await;
    s_run_loop(&mut r).await;
    r
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e() {
    let first = run_all().await;
    let second = run_all().await;
    let a = first.to_json();
    let b = second.to_json();

    let path: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("artifacts")
        .join("e2e-report.json");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, &a).unwrap();

    let failures: Vec<&Value> = first
        .assertions
        .iter()
        .filter(|a| a["pass"] == json!(false))
        .collect();
    assert!(
        failures.is_empty(),
        "{} assertion(s) failed, see artifacts/e2e-report.json: {}",
        failures.len(),
        serde_json::to_string_pretty(&failures).unwrap()
    );
    assert_eq!(a, b, "report differs between two runs in the same process");
    println!(
        "e2e: {} steps, {} assertions, {} passed, {} messages recorded",
        first.steps.len(),
        first.assertions.len(),
        first.assertions.len() - first.failed,
        first.messages.len()
    );
}
