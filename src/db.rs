//! SQLite storage. One connection behind a mutex; callers never hold the lock
//! across an `await` (they use [`Db::with`] with a plain closure).

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use rusqlite::{Connection, OptionalExtension};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS oauth_tokens (
    id            INTEGER PRIMARY KEY CHECK (id = 1),
    access_token  TEXT    NOT NULL,
    refresh_token TEXT    NOT NULL,
    expires_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS cycles (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id         TEXT    NOT NULL,
    cycle_name        TEXT,
    start_at          INTEGER NOT NULL,
    end_at            INTEGER,
    duration_minutes  INTEGER,
    est_finish_at     INTEGER,
    remaining_minutes INTEGER,
    progress          INTEGER,
    paused            INTEGER NOT NULL DEFAULT 0,
    energy_start_wh   REAL,
    energy_wh         REAL,
    end_estimated     INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_cycle_per_device
    ON cycles (device_id) WHERE end_at IS NULL;
CREATE INDEX IF NOT EXISTS cycles_by_start ON cycles (start_at);

CREATE TABLE IF NOT EXISTS outbox (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    cycle_id   INTEGER REFERENCES cycles (id),
    kind       TEXT    NOT NULL,
    text       TEXT    NOT NULL,
    created_at INTEGER NOT NULL,
    sent_at    INTEGER,
    status     TEXT    NOT NULL DEFAULT 'pending',
    attempts   INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS outbox_once_per_cycle
    ON outbox (cycle_id, kind) WHERE cycle_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS poller_state (
    id                   INTEGER PRIMARY KEY CHECK (id = 1),
    last_good_poll_at    INTEGER,
    last_poll_ok         INTEGER NOT NULL DEFAULT 1,
    last_poll_error      TEXT,
    last_machine_state   TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    last_energy_wh       REAL,
    auth_alert_sent      INTEGER NOT NULL DEFAULT 0,
    telegram_offset      INTEGER NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO poller_state (id) VALUES (1);
";

#[derive(Clone)]
pub struct Db {
    conn: Arc<Mutex<Connection>>,
}

impl Db {
    /// Open (and create if needed) the database file and its parent folder.
    pub fn open(path: &Path) -> Result<Db> {
        if let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("cannot create folder {}", dir.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("cannot open database {}", path.display()))?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get::<_, String>(0))?;
        conn.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;")?;
        conn.execute_batch(SCHEMA)?;
        Ok(Db {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn with<R>(&self, f: impl FnOnce(&mut Connection) -> Result<R>) -> Result<R> {
        let mut guard = self
            .conn
            .lock()
            .map_err(|_| anyhow!("database lock is poisoned"))?;
        f(&mut guard)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Tokens {
    pub access_token: String,
    pub refresh_token: String,
    /// Unix seconds.
    pub expires_at: i64,
}

pub fn load_tokens(conn: &Connection) -> Result<Option<Tokens>> {
    Ok(conn
        .query_row(
            "SELECT access_token, refresh_token, expires_at FROM oauth_tokens WHERE id = 1",
            [],
            |r| {
                Ok(Tokens {
                    access_token: r.get(0)?,
                    refresh_token: r.get(1)?,
                    expires_at: r.get(2)?,
                })
            },
        )
        .optional()?)
}

/// One statement, so the new (rotated) refresh token replaces the old one atomically.
pub fn save_tokens(conn: &Connection, t: &Tokens, now: i64) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO oauth_tokens (id, access_token, refresh_token, expires_at, updated_at)
         VALUES (1, ?1, ?2, ?3, ?4)",
        rusqlite::params![t.access_token, t.refresh_token, t.expires_at, now],
    )?;
    Ok(())
}
