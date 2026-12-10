//! Telegram Bot API over plain reqwest (getMe, getUpdates, sendMessage).
//!
//! The bot token is part of every URL, so reqwest errors are always stripped of
//! their URL before they are logged or returned.

use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use serde_json::{Value, json};

#[derive(Debug, PartialEq, Eq)]
pub enum SendError {
    /// Retrying will not help (bad chat id, bot was removed, ...).
    Permanent(String),
    /// Try again later (network, 5xx, 429).
    Transient(String),
}

/// A text message from an update (anything else is skipped by the caller).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Incoming {
    pub update_id: i64,
    pub chat_id: Option<i64>,
    pub text: Option<String>,
}

pub struct Telegram {
    http: reqwest::Client,
    base: String,
    token: String,
}

impl Telegram {
    pub fn new(base: &str, token: &str) -> Result<Telegram> {
        Ok(Telegram {
            http: reqwest::Client::builder().build()?,
            base: base.trim_end_matches('/').to_string(),
            token: token.to_string(),
        })
    }

    fn url(&self, method: &str) -> String {
        format!("{}/bot{}/{}", self.base, self.token, method)
    }

    async fn call(
        &self,
        method: &str,
        body: Value,
        timeout: Duration,
    ) -> Result<Value, (u16, String)> {
        let resp = self
            .http
            .post(self.url(method))
            .timeout(timeout)
            .json(&body)
            .send()
            .await
            .map_err(|e| (0u16, format!("network error: {}", e.without_url())))?;
        let code = resp.status().as_u16();
        let text = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&code) {
            let desc = serde_json::from_str::<Value>(&text)
                .ok()
                .and_then(|v| {
                    v.get("description")
                        .and_then(|d| d.as_str())
                        .map(str::to_string)
                })
                .unwrap_or_default();
            return Err((code, desc));
        }
        serde_json::from_str(&text).map_err(|_| (code, "unreadable answer".to_string()))
    }

    /// The bot's user name (without `@`).
    pub async fn get_me(&self) -> Result<String> {
        let v = self
            .call("getMe", json!({}), Duration::from_secs(15))
            .await
            .map_err(|(c, d)| anyhow!("getMe failed (HTTP {c}) {d}"))?;
        match v.pointer("/result/username").and_then(|u| u.as_str()) {
            Some(u) => Ok(u.to_string()),
            None => bail!("getMe answer has no username"),
        }
    }

    pub async fn get_updates(&self, offset: i64, timeout_secs: u64) -> Result<Vec<Incoming>> {
        let v = self
            .call(
                "getUpdates",
                json!({"offset": offset, "timeout": timeout_secs, "allowed_updates": ["message"]}),
                Duration::from_secs(timeout_secs + 15),
            )
            .await
            .map_err(|(c, d)| anyhow!("getUpdates failed (HTTP {c}) {d}"))?;
        let list = v
            .get("result")
            .and_then(|r| r.as_array())
            .cloned()
            .unwrap_or_default();
        Ok(list
            .iter()
            .filter_map(|u| {
                Some(Incoming {
                    update_id: u.get("update_id")?.as_i64()?,
                    chat_id: u.pointer("/message/chat/id").and_then(|c| c.as_i64()),
                    text: u
                        .pointer("/message/text")
                        .and_then(|t| t.as_str())
                        .map(str::to_string),
                })
            })
            .collect())
    }

    pub async fn send_message(&self, chat_id: i64, text: &str) -> Result<(), SendError> {
        match self
            .call(
                "sendMessage",
                json!({"chat_id": chat_id, "text": text}),
                Duration::from_secs(20),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err((code, desc)) => {
                let msg = format!("sendMessage failed (HTTP {code}) {desc}");
                if code == 0 || code == 429 || code >= 500 {
                    Err(SendError::Transient(msg))
                } else {
                    Err(SendError::Permanent(msg))
                }
            }
        }
    }
}
