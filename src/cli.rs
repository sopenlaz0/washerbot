//! The two helper commands: `oauth-setup` and `devices`.

use std::io::{BufRead, Write};
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};

use crate::clock::Clock;
use crate::config::Config;
use crate::db::{self, Db, Tokens};
use crate::fmt::urlencode;
use crate::smartthings::{ApiError, SmartThings, TokenManager};

pub const SCOPE: &str = "r:devices:* x:devices:*";

/// The address the user opens in a browser to approve the app.
pub fn authorize_url(cfg: &Config, client_id: &str) -> String {
    format!(
        "{}/oauth/authorize?client_id={}&response_type=code&redirect_uri={}&scope={}",
        cfg.smartthings_api_base,
        urlencode(client_id),
        urlencode(&cfg.smartthings_redirect_uri),
        urlencode(SCOPE),
    )
}

/// Accepts the bare code or the whole redirect URL (`...?code=XYZ&state=..`).
pub fn extract_code(input: &str) -> Result<String> {
    let s = input.trim();
    if s.is_empty() {
        bail!("nothing was pasted");
    }
    if s.starts_with("http") || s.contains("code=") {
        let url = if s.starts_with("http") {
            reqwest::Url::parse(s).map_err(|_| anyhow!("that is not a valid address"))?
        } else {
            reqwest::Url::parse(&format!("http://localhost/?{}", s.trim_start_matches('?')))
                .map_err(|_| anyhow!("that is not a valid code"))?
        };
        return url
            .query_pairs()
            .find(|(k, _)| k == "code")
            .map(|(_, v)| v.to_string())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| anyhow!("the address has no code= part"));
    }
    Ok(s.to_string())
}

pub async fn oauth_setup(
    cfg: &Config,
    db: &Db,
    clock: &dyn Clock,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> Result<()> {
    let (Some(id), Some(_)) = (&cfg.smartthings_client_id, &cfg.smartthings_client_secret) else {
        bail!("SMARTTHINGS_CLIENT_ID and SMARTTHINGS_CLIENT_SECRET are not set in .env");
    };
    writeln!(
        out,
        "Step 1. Open this address in your browser and approve the app:"
    )?;
    writeln!(out)?;
    writeln!(out, "{}", authorize_url(cfg, id))?;
    writeln!(out)?;
    writeln!(
        out,
        "Step 2. After you approve, the browser opens {}.",
        cfg.smartthings_redirect_uri
    )?;
    writeln!(
        out,
        "Copy the value of \"code\" (or the whole address) and paste it here, then press Enter:"
    )?;
    out.flush()?;

    let mut line = String::new();
    input.read_line(&mut line)?;
    let code = extract_code(&line)?;

    let st = SmartThings::new(cfg)?;
    let resp = st
        .exchange_code(&code, &cfg.smartthings_redirect_uri)
        .await
        .map_err(|e| {
            anyhow!("{e}. The code can be used only once and expires fast; start again.")
        })?;
    let refresh = resp
        .refresh_token
        .ok_or_else(|| anyhow!("SmartThings did not send a refresh token"))?;
    let expires_in = resp.expires_in.unwrap_or(3600);
    let now = clock.now().timestamp();
    db.with(|c| {
        db::save_tokens(
            c,
            &Tokens {
                access_token: resp.access_token.clone(),
                refresh_token: refresh,
                expires_at: now + expires_in,
            },
            now,
        )
    })?;
    writeln!(
        out,
        "Done. The SmartThings login is saved (valid for {expires_in} seconds, renewed by the bot)."
    )?;
    writeln!(
        out,
        "Next: run `washerbot devices` and find your washer id."
    )?;
    Ok(())
}

pub async fn list_devices(
    cfg: &Config,
    db: &Db,
    clock: Arc<dyn Clock>,
    out: &mut dyn Write,
) -> Result<()> {
    let st = Arc::new(SmartThings::new(cfg)?);
    let tokens = TokenManager::new(db.clone(), st.clone(), clock);
    let token = tokens.access_token().await.map_err(|e| anyhow!("{e}"))?;
    let devices = match st.list_devices(&token).await {
        Err(ApiError::Unauthorized) => {
            let fresh = tokens
                .force_refresh(&token)
                .await
                .map_err(|e| anyhow!("{e}"))?;
            st.list_devices(&fresh).await
        }
        other => other,
    }
    .map_err(|e| {
        anyhow!(
            "cannot list devices: {}",
            crate::smartthings::PollError::from(e)
        )
    })?;

    writeln!(out, "DEVICE_ID\tLABEL\tTYPE")?;
    for d in &devices {
        match &d.category {
            Some(cat) => writeln!(out, "{}\t{}\t{} [{}]", d.id, d.label, d.type_name, cat)?,
            None => writeln!(out, "{}\t{}\t{}", d.id, d.label, d.type_name)?,
        }
    }
    writeln!(out)?;
    writeln!(
        out,
        "Put the DEVICE_ID of your washer in .env as WASHER_DEVICE_ID=..."
    )?;
    Ok(())
}
