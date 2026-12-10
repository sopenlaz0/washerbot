//! Configuration from environment variables (loaded from `.env` by `main`).

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, bail};
use chrono_tz::Tz;

/// All settings. Secrets live in this struct only; it has no `Debug` on purpose.
#[derive(Clone)]
pub struct Config {
    pub telegram_bot_token: Option<String>,
    pub telegram_chat_id: Option<i64>,
    pub smartthings_client_id: Option<String>,
    pub smartthings_client_secret: Option<String>,
    pub smartthings_redirect_uri: String,
    pub washer_device_id: Option<String>,
    pub poll_interval: Duration,
    pub notify_before_minutes: i64,
    pub tz: Tz,
    pub database_path: PathBuf,
    pub smartthings_api_base: String,
    pub smartthings_auth_base: String,
    pub telegram_api_base: String,
    /// Telegram long polling time in seconds (`0` = answer at once, for tests).
    pub telegram_long_poll_secs: u64,
}

impl Config {
    pub fn from_env() -> Result<Config> {
        Config::from_lookup(&|k| std::env::var(k).ok())
    }

    /// Build the config from any key lookup (tests pass a map).
    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Result<Config> {
        let val = |k: &str| -> Option<String> {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let base = |k: &str, default: &str| -> String {
            val(k)
                .unwrap_or_else(|| default.to_string())
                .trim_end_matches('/')
                .to_string()
        };

        let tz: Tz = match val("TZ") {
            None => chrono_tz::Asia::Phnom_Penh,
            Some(s) => match s.parse() {
                Ok(tz) => tz,
                Err(_) => bail!("TZ is not a valid time zone name: {s} (example: Asia/Phnom_Penh)"),
            },
        };
        let telegram_chat_id = match val("TELEGRAM_CHAT_ID") {
            None => None,
            Some(s) => match s.parse::<i64>() {
                Ok(n) => Some(n),
                Err(_) => bail!("TELEGRAM_CHAT_ID must be a number like -1001234567890, got: {s}"),
            },
        };
        let poll_secs = match val("POLL_INTERVAL_SECONDS") {
            None => 60,
            Some(s) => match s.parse::<u64>() {
                Ok(n) if n >= 1 => n,
                _ => bail!("POLL_INTERVAL_SECONDS must be a whole number of 1 or more, got: {s}"),
            },
        };
        let notify_before_minutes = match val("NOTIFY_BEFORE_MINUTES") {
            None => 5,
            Some(s) => match s.parse::<i64>() {
                Ok(n) if n >= 0 => n,
                _ => bail!("NOTIFY_BEFORE_MINUTES must be a whole number of 0 or more, got: {s}"),
            },
        };

        Ok(Config {
            telegram_bot_token: val("TELEGRAM_BOT_TOKEN"),
            telegram_chat_id,
            smartthings_client_id: val("SMARTTHINGS_CLIENT_ID"),
            smartthings_client_secret: val("SMARTTHINGS_CLIENT_SECRET"),
            smartthings_redirect_uri: val("SMARTTHINGS_REDIRECT_URI")
                .unwrap_or_else(|| "https://httpbin.org/get".to_string()),
            washer_device_id: val("WASHER_DEVICE_ID"),
            poll_interval: Duration::from_secs(poll_secs),
            notify_before_minutes,
            tz,
            database_path: PathBuf::from(
                val("DATABASE_PATH").unwrap_or_else(|| "data/washerbot.db".to_string()),
            ),
            smartthings_api_base: base("SMARTTHINGS_API_BASE", "https://api.smartthings.com"),
            smartthings_auth_base: base(
                "SMARTTHINGS_AUTH_BASE",
                "https://auth-global.api.smartthings.com",
            ),
            telegram_api_base: base("TELEGRAM_API_BASE", "https://api.telegram.org"),
            telegram_long_poll_secs: 30,
        })
    }
}
