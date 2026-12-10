//! SmartThings HTTP client, poll error type and the OAuth token manager.
//!
//! Error values carry fixed short texts only. They never include a URL or a
//! token, so they are safe for logs, `/status` and chat messages.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Mutex as AsyncMutex;

use crate::clock::Clock;
use crate::config::Config;
use crate::db::{self, Db, Tokens};
use crate::fmt::urlencode;

/// Refresh the access token when it expires within this many seconds.
pub const REFRESH_BEFORE_EXPIRY_SECS: i64 = 300;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthProblem {
    NoTokens,
    Expired,
}

/// Why one poll failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PollError {
    Network,
    Http(u16),
    Auth(AuthProblem),
    NoOperatingState,
    BadJson,
}

impl fmt::Display for PollError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PollError::Network => write!(f, "SmartThings unreachable"),
            PollError::Http(c) => write!(f, "SmartThings HTTP {c}"),
            PollError::Auth(AuthProblem::NoTokens) => {
                write!(f, "no SmartThings login yet; run washerbot oauth-setup")
            }
            PollError::Auth(AuthProblem::Expired) => {
                write!(f, "SmartThings login expired; run washerbot oauth-setup")
            }
            PollError::NoOperatingState => write!(f, "washer status has no operating state"),
            PollError::BadJson => write!(f, "SmartThings sent an unreadable answer"),
        }
    }
}

impl std::error::Error for PollError {}

#[derive(Debug)]
pub enum ApiError {
    Unauthorized,
    Http(u16),
    Network,
    BadBody,
}

impl From<ApiError> for PollError {
    fn from(e: ApiError) -> Self {
        match e {
            ApiError::Unauthorized => PollError::Auth(AuthProblem::Expired),
            ApiError::Http(c) => PollError::Http(c),
            ApiError::Network => PollError::Network,
            ApiError::BadBody => PollError::BadJson,
        }
    }
}

#[derive(Debug)]
pub enum TokenError {
    /// The token endpoint said no (bad code, revoked or already used refresh token).
    Rejected,
    Http(u16),
    Network,
    BadBody,
    NotConfigured,
}

impl fmt::Display for TokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TokenError::Rejected => write!(f, "SmartThings refused the code or token"),
            TokenError::Http(c) => write!(f, "SmartThings token endpoint HTTP {c}"),
            TokenError::Network => write!(f, "SmartThings token endpoint unreachable"),
            TokenError::BadBody => write!(f, "SmartThings token answer was unreadable"),
            TokenError::NotConfigured => write!(
                f,
                "SMARTTHINGS_CLIENT_ID and SMARTTHINGS_CLIENT_SECRET are not set in .env"
            ),
        }
    }
}

impl std::error::Error for TokenError {}

#[derive(Deserialize)]
pub struct TokenResponse {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_in: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Device {
    pub id: String,
    pub label: String,
    pub type_name: String,
    pub category: Option<String>,
}

pub struct SmartThings {
    http: reqwest::Client,
    api_base: String,
    auth_base: String,
    client_id: Option<String>,
    client_secret: Option<String>,
}

impl SmartThings {
    pub fn new(cfg: &Config) -> Result<SmartThings> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(SmartThings {
            http,
            api_base: cfg.smartthings_api_base.clone(),
            auth_base: cfg.smartthings_auth_base.clone(),
            client_id: cfg.smartthings_client_id.clone(),
            client_secret: cfg.smartthings_client_secret.clone(),
        })
    }

    async fn token_request(&self, form: &[(&str, &str)]) -> Result<TokenResponse, TokenError> {
        let (Some(id), Some(secret)) = (&self.client_id, &self.client_secret) else {
            return Err(TokenError::NotConfigured);
        };
        let resp = self
            .http
            .post(format!("{}/oauth/token", self.auth_base))
            .basic_auth(id, Some(secret))
            .form(form)
            .send()
            .await
            .map_err(|e| {
                tracing::debug!("token request failed: {}", e.without_url());
                TokenError::Network
            })?;
        let code = resp.status().as_u16();
        if matches!(code, 400 | 401 | 403) {
            return Err(TokenError::Rejected);
        }
        if !resp.status().is_success() {
            return Err(TokenError::Http(code));
        }
        resp.json::<TokenResponse>()
            .await
            .map_err(|_| TokenError::BadBody)
    }

    pub async fn exchange_code(
        &self,
        code: &str,
        redirect_uri: &str,
    ) -> Result<TokenResponse, TokenError> {
        let id = self.client_id.clone().unwrap_or_default();
        self.token_request(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", redirect_uri),
            ("client_id", &id),
        ])
        .await
    }

    pub async fn refresh(&self, refresh_token: &str) -> Result<TokenResponse, TokenError> {
        let id = self.client_id.clone().unwrap_or_default();
        self.token_request(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", &id),
        ])
        .await
    }

    async fn get_json(&self, url: &str, token: &str) -> Result<Value, ApiError> {
        let resp = self
            .http
            .get(url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(|e| {
                tracing::debug!("request failed: {}", e.without_url());
                ApiError::Network
            })?;
        let status = resp.status();
        if status.as_u16() == 401 {
            return Err(ApiError::Unauthorized);
        }
        if !status.is_success() {
            return Err(ApiError::Http(status.as_u16()));
        }
        let text = resp.text().await.map_err(|_| ApiError::Network)?;
        serde_json::from_str(&text).map_err(|_| ApiError::BadBody)
    }

    pub async fn get_status(&self, token: &str, device_id: &str) -> Result<Value, ApiError> {
        let url = format!(
            "{}/v1/devices/{}/status",
            self.api_base,
            urlencode(device_id)
        );
        self.get_json(&url, token).await
    }

    /// All devices, following `_links.next.href`.
    pub async fn list_devices(&self, token: &str) -> Result<Vec<Device>, ApiError> {
        let mut url = format!("{}/v1/devices", self.api_base);
        let mut out = Vec::new();
        for _ in 0..100 {
            let page = self.get_json(&url, token).await?;
            if let Some(items) = page.get("items").and_then(|i| i.as_array()) {
                out.extend(items.iter().filter_map(parse_device));
            }
            let next = page
                .pointer("/_links/next/href")
                .and_then(|h| h.as_str())
                .map(str::to_string);
            match next {
                // never send the token to another host
                Some(n) if n.starts_with(&self.api_base) => url = n,
                _ => break,
            }
        }
        Ok(out)
    }
}

fn parse_device(v: &Value) -> Option<Device> {
    let id = v.get("deviceId")?.as_str()?.to_string();
    let text = |k: &str| {
        v.get(k)
            .and_then(|x| x.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let label = text("label")
        .or_else(|| text("name"))
        .unwrap_or_else(|| "(no label)".to_string());
    let type_name = text("deviceTypeName")
        .or_else(|| text("type"))
        .unwrap_or_else(|| "?".to_string());
    let category = v
        .get("components")
        .and_then(|c| c.as_array())
        .and_then(|comps| {
            comps.iter().find_map(|c| {
                c.pointer("/categories/0/name")
                    .and_then(|n| n.as_str())
                    .map(str::to_string)
            })
        });
    Some(Device {
        id,
        label,
        type_name,
        category,
    })
}

/// Keeps the access token fresh and stores rotated refresh tokens.
pub struct TokenManager {
    db: Db,
    st: Arc<SmartThings>,
    clock: Arc<dyn Clock>,
    lock: AsyncMutex<()>,
}

impl TokenManager {
    pub fn new(db: Db, st: Arc<SmartThings>, clock: Arc<dyn Clock>) -> TokenManager {
        TokenManager {
            db,
            st,
            clock,
            lock: AsyncMutex::new(()),
        }
    }

    fn load(&self) -> Result<Option<Tokens>, PollError> {
        self.db.with(|c| db::load_tokens(c)).map_err(|e| {
            tracing::error!("cannot read tokens: {e:#}");
            PollError::Auth(AuthProblem::NoTokens)
        })
    }

    /// A usable access token; refreshes first when it expires within 5 minutes.
    pub async fn access_token(&self) -> Result<String, PollError> {
        let t = self.load()?.ok_or(PollError::Auth(AuthProblem::NoTokens))?;
        if t.expires_at - self.clock.now().timestamp() > REFRESH_BEFORE_EXPIRY_SECS {
            return Ok(t.access_token);
        }
        self.refresh(None).await
    }

    /// Refresh after a 401. `rejected` is the access token that got the 401.
    pub async fn force_refresh(&self, rejected: &str) -> Result<String, PollError> {
        self.refresh(Some(rejected)).await
    }

    async fn refresh(&self, rejected: Option<&str>) -> Result<String, PollError> {
        let _guard = self.lock.lock().await;
        // Re-read: someone else may have rotated the tokens while we waited.
        let cur = self.load()?.ok_or(PollError::Auth(AuthProblem::NoTokens))?;
        let now = self.clock.now().timestamp();
        match rejected {
            None if cur.expires_at - now > REFRESH_BEFORE_EXPIRY_SECS => {
                return Ok(cur.access_token);
            }
            Some(r) if cur.access_token != r => return Ok(cur.access_token),
            _ => {}
        }
        let resp = self
            .st
            .refresh(&cur.refresh_token)
            .await
            .map_err(|e| match e {
                TokenError::Rejected | TokenError::NotConfigured => {
                    PollError::Auth(AuthProblem::Expired)
                }
                TokenError::Http(c) => PollError::Http(c),
                TokenError::Network => PollError::Network,
                TokenError::BadBody => PollError::BadJson,
            })?;
        let now = self.clock.now().timestamp();
        let new = Tokens {
            access_token: resp.access_token.clone(),
            // keep the old one if the server did not send a new one
            refresh_token: resp.refresh_token.unwrap_or(cur.refresh_token),
            expires_at: now + resp.expires_in.unwrap_or(3600),
        };
        self.db
            .with(|c| db::save_tokens(c, &new, now))
            .map_err(|e| {
                tracing::error!("cannot save tokens: {e:#}");
                PollError::Auth(AuthProblem::Expired)
            })?;
        tracing::info!("SmartThings access token refreshed");
        Ok(resp.access_token)
    }
}
