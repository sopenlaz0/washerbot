//! The running bot: washer polling, Telegram commands and the notification outbox.
//!
//! `poll_once`, `flush_outbox` and `process_updates` are the three steps the
//! E2E test drives by hand; `run` just loops them with real sleeps.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use rusqlite::{OptionalExtension, params};
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, watch};

use crate::clock::Clock;
use crate::commands;
use crate::config::Config;
use crate::db::Db;
use crate::smartthings::{ApiError, PollError, SmartThings, TokenManager};
use crate::telegram::{Incoming, SendError, Telegram};
use crate::tracker;
use crate::washer::Snapshot;

/// Messages older than this are not worth sending any more.
const OUTBOX_MAX_AGE_SECS: i64 = 12 * 3600;
/// Longest wait between polls while SmartThings keeps failing.
const MAX_BACKOFF: Duration = Duration::from_secs(600);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PollOutcome {
    /// No washer configured yet.
    Skipped,
    Ok,
    Failed(String),
}

pub struct App {
    cfg: Config,
    db: Db,
    clock: Arc<dyn Clock>,
    st: Arc<SmartThings>,
    tg: Option<Telegram>,
    tokens: TokenManager,
    /// True until the first good poll of this process.
    first_poll: AtomicBool,
    bot_username: Mutex<Option<String>>,
    flush_lock: AsyncMutex<()>,
}

impl App {
    pub fn new(cfg: Config, db: Db, clock: Arc<dyn Clock>) -> Result<Arc<App>> {
        let st = Arc::new(SmartThings::new(&cfg)?);
        let tg = match &cfg.telegram_bot_token {
            Some(t) => Some(Telegram::new(&cfg.telegram_api_base, t)?),
            None => None,
        };
        let tokens = TokenManager::new(db.clone(), st.clone(), clock.clone());
        Ok(Arc::new(App {
            cfg,
            db,
            clock,
            st,
            tg,
            tokens,
            first_poll: AtomicBool::new(true),
            bot_username: Mutex::new(None),
            flush_lock: AsyncMutex::new(()),
        }))
    }

    /// Ask Telegram for the bot name so `/cmd@OtherBot` can be ignored.
    pub async fn init_bot_identity(&self) {
        let Some(tg) = &self.tg else { return };
        match tg.get_me().await {
            Ok(name) => {
                tracing::info!("Telegram bot is @{name}");
                *self.bot_username.lock().unwrap_or_else(|e| e.into_inner()) = Some(name);
            }
            Err(e) => tracing::warn!("cannot read the bot name: {e:#}"),
        }
    }

    // ---------------------------------------------------------------- washer

    async fn fetch_status(&self, device: &str) -> Result<Value, PollError> {
        let token = self.tokens.access_token().await?;
        match self.st.get_status(&token, device).await {
            Err(ApiError::Unauthorized) => {
                // one refresh, one retry
                let fresh = self.tokens.force_refresh(&token).await?;
                self.st
                    .get_status(&fresh, device)
                    .await
                    .map_err(PollError::from)
            }
            other => other.map_err(PollError::from),
        }
    }

    /// Ask SmartThings once and apply the answer. Never panics, never changes
    /// cycle state on failure.
    pub async fn poll_once(&self) -> PollOutcome {
        let Some(device) = self.cfg.washer_device_id.clone() else {
            return PollOutcome::Skipped;
        };
        let fetched = self.fetch_status(&device).await;
        let now = self.clock.now();
        let result: Result<(), PollError> = match fetched {
            Err(e) => Err(e),
            Ok(v) => {
                let snap = Snapshot::parse(&v);
                match snap.effective() {
                    None => Err(PollError::NoOperatingState),
                    Some(eff) => {
                        let first = self.first_poll.load(Ordering::SeqCst);
                        let applied = self.db.with(|c| {
                            tracker::apply_snapshot(c, &self.cfg, &device, now, first, &snap, eff)
                        });
                        match applied {
                            Ok(()) => {
                                self.first_poll.store(false, Ordering::SeqCst);
                                Ok(())
                            }
                            Err(e) => {
                                tracing::error!("database error while applying a poll: {e:#}");
                                return PollOutcome::Failed("internal database error".to_string());
                            }
                        }
                    }
                }
            }
        };
        match result {
            Ok(()) => PollOutcome::Ok,
            Err(e) => {
                tracing::warn!("poll failed: {e}");
                if let Err(db_err) = self.db.with(|c| tracker::record_failure(c, now, &e)) {
                    tracing::error!("cannot record the failed poll: {db_err:#}");
                }
                PollOutcome::Failed(e.to_string())
            }
        }
    }

    /// Delay before the next poll: the interval, doubled per failure, capped.
    pub fn next_poll_delay(&self) -> Duration {
        let failures: i64 = self
            .db
            .with(|c| {
                Ok(c.query_row(
                    "SELECT consecutive_failures FROM poller_state WHERE id = 1",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap_or(0);
        let interval = self.cfg.poll_interval;
        if failures <= 0 {
            return interval;
        }
        let mult = 1u32 << failures.min(10);
        let cap = interval.max(MAX_BACKOFF);
        interval.saturating_mul(mult).min(cap)
    }

    // ---------------------------------------------------------------- outbox

    /// Send pending notifications, oldest first. Stops at the first transient
    /// failure so order is kept. Returns how many were delivered.
    pub async fn flush_outbox(&self) -> usize {
        let _guard = self.flush_lock.lock().await;
        let (Some(tg), Some(chat)) = (&self.tg, self.cfg.telegram_chat_id) else {
            return 0;
        };
        let rows = match self.db.with(|c| {
            let mut stmt = c.prepare(
                "SELECT id, cycle_id, kind, text, created_at FROM outbox
                 WHERE status = 'pending' ORDER BY id LIMIT 50",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, Option<i64>>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        }) {
            Ok(r) => r,
            Err(e) => {
                tracing::error!("cannot read the outbox: {e:#}");
                return 0;
            }
        };
        let mut delivered = 0;
        for (id, cycle_id, kind, text, created_at) in rows {
            let now = self.clock.now().timestamp();
            if self.is_stale(cycle_id, &kind, created_at, now) {
                self.mark(id, "dropped", now, false);
                continue;
            }
            match tg.send_message(chat, &text).await {
                Ok(()) => {
                    self.mark(id, "sent", now, true);
                    delivered += 1;
                }
                Err(SendError::Permanent(m)) => {
                    tracing::warn!("notification {id} ({kind}) failed for good: {m}");
                    self.mark(id, "failed", now, false);
                }
                Err(SendError::Transient(m)) => {
                    tracing::warn!("notification {id} ({kind}) not sent, will retry: {m}");
                    self.bump_attempts(id);
                    break;
                }
            }
        }
        delivered
    }

    fn is_stale(&self, cycle_id: Option<i64>, kind: &str, created_at: i64, now: i64) -> bool {
        if now - created_at > OUTBOX_MAX_AGE_SECS {
            return true;
        }
        if kind == "warn"
            && let Some(cid) = cycle_id
        {
            // "almost done" is useless once the cycle has ended
            return self
                .db
                .with(|c| {
                    Ok(c.query_row(
                        "SELECT end_at IS NOT NULL FROM cycles WHERE id = ?1",
                        [cid],
                        |r| r.get::<_, bool>(0),
                    )
                    .optional()?
                    .unwrap_or(false))
                })
                .unwrap_or(false);
        }
        false
    }

    fn mark(&self, id: i64, status: &str, now: i64, sent: bool) {
        let r = self.db.with(|c| {
            c.execute(
                "UPDATE outbox SET status = ?1, attempts = attempts + ?2, sent_at = ?3 WHERE id = ?4",
                params![status, i64::from(status != "dropped"), sent.then_some(now), id],
            )?;
            Ok(())
        });
        if let Err(e) = r {
            tracing::error!("cannot update the outbox: {e:#}");
        }
    }

    fn bump_attempts(&self, id: i64) {
        let r = self.db.with(|c| {
            c.execute(
                "UPDATE outbox SET attempts = attempts + 1 WHERE id = ?1",
                [id],
            )?;
            Ok(())
        });
        if let Err(e) = r {
            tracing::error!("cannot update the outbox: {e:#}");
        }
    }

    // -------------------------------------------------------------- telegram

    /// Fetch updates once (long poll when `timeout_secs > 0`) and answer commands.
    /// Returns the number of updates received.
    pub async fn process_updates(&self, timeout_secs: u64) -> Result<usize> {
        let tg = self
            .tg
            .as_ref()
            .ok_or_else(|| anyhow!("TELEGRAM_BOT_TOKEN is not set"))?;
        let offset: i64 = self.db.with(|c| {
            Ok(c.query_row(
                "SELECT telegram_offset FROM poller_state WHERE id = 1",
                [],
                |r| r.get(0),
            )?)
        })?;
        let updates = tg.get_updates(offset, timeout_secs).await?;
        let n = updates.len();
        for u in updates {
            self.handle_incoming(tg, &u).await;
            // persist after each update so a restart never repeats a command
            self.db.with(|c| {
                c.execute(
                    "UPDATE poller_state SET telegram_offset = MAX(telegram_offset, ?1) WHERE id = 1",
                    [u.update_id + 1],
                )?;
                Ok(())
            })?;
        }
        Ok(n)
    }

    async fn handle_incoming(&self, tg: &Telegram, u: &Incoming) {
        let (Some(chat), Some(text)) = (u.chat_id, &u.text) else {
            return;
        };
        let Some((cmd, target)) = parse_command(text) else {
            return;
        };
        if let Some(t) = target {
            let me = self
                .bot_username
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(me) = me
                && !t.eq_ignore_ascii_case(&me)
            {
                return; // addressed to another bot
            }
        }
        let reply = if cmd == "chatid" {
            Some(format!(
                "Chat id: {chat}\nPut this in .env as TELEGRAM_CHAT_ID={chat} and restart the bot."
            ))
        } else if Some(chat) == self.cfg.telegram_chat_id {
            let now = self.clock.now();
            match self.db.with(|c| commands::reply(c, &self.cfg, now, &cmd)) {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!("command /{cmd} failed: {e:#}");
                    None
                }
            }
        } else {
            None // foreign chat: stay silent
        };
        if let Some(text) = reply
            && let Err(e) = tg.send_message(chat, &text).await
        {
            tracing::warn!("cannot answer /{cmd}: {e:?}");
        }
    }

    // ------------------------------------------------------------------- run

    /// Run until `shutdown` turns true: one task polls the washer and flushes
    /// the outbox, another long-polls Telegram.
    pub async fn run(self: Arc<Self>, shutdown: watch::Receiver<bool>) -> Result<()> {
        if self.tg.is_none() {
            bail!("TELEGRAM_BOT_TOKEN is not set in .env (create one with @BotFather)");
        }
        self.init_bot_identity().await;
        if self.cfg.washer_device_id.is_none() {
            tracing::warn!(
                "WASHER_DEVICE_ID is not set: washer polling is off. Telegram commands (/chatid) still work."
            );
        }
        if self.cfg.telegram_chat_id.is_none() {
            tracing::warn!(
                "TELEGRAM_CHAT_ID is not set: send /chatid in the family group to find it."
            );
        }
        let poller = tokio::spawn(self.clone().poll_loop(shutdown.clone()));
        let talker = tokio::spawn(self.clone().telegram_loop(shutdown));
        let (a, b) = tokio::join!(poller, talker);
        a?;
        b?;
        Ok(())
    }

    async fn poll_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        loop {
            self.poll_once().await;
            self.flush_outbox().await;
            if sleep_or_stop(self.next_poll_delay(), &mut shutdown).await {
                break;
            }
        }
    }

    async fn telegram_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let started = Instant::now();
            let result = tokio::select! {
                r = self.process_updates(self.cfg.telegram_long_poll_secs) => r,
                c = shutdown.changed() => {
                    if c.is_err() || *shutdown.borrow() { break; }
                    continue;
                }
            };
            match result {
                Ok(0) if started.elapsed() < Duration::from_millis(200) => {
                    // an answer that came back at once: do not spin
                    if sleep_or_stop(Duration::from_millis(200), &mut shutdown).await {
                        break;
                    }
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!("getUpdates failed: {e:#}");
                    if sleep_or_stop(Duration::from_secs(5), &mut shutdown).await {
                        break;
                    }
                }
            }
        }
    }
}

/// Sleep, but wake up early on shutdown. True means "stop now".
async fn sleep_or_stop(d: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    tokio::select! {
        _ = tokio::time::sleep(d) => false,
        c = shutdown.changed() => c.is_err() || *shutdown.borrow(),
    }
}

/// `/status@WasherBot extra` -> (`status`, Some(`WasherBot`)).
fn parse_command(text: &str) -> Option<(String, Option<String>)> {
    let first = text.split_whitespace().next()?;
    let body = first.strip_prefix('/')?;
    let (cmd, target) = match body.split_once('@') {
        Some((c, t)) => (c, Some(t.to_string())),
        None => (body, None),
    };
    if cmd.is_empty() {
        return None;
    }
    Some((cmd.to_ascii_lowercase(), target))
}
