use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

use washerbot::{App, Clock, Config, Db, SystemClock, cli};

#[derive(Parser)]
#[command(
    name = "washerbot",
    version,
    about = "Telegram bot that tracks a Samsung SmartThings washer"
)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the bot (polls the washer, answers Telegram commands).
    Run,
    /// Log in to SmartThings once (OAuth) and save the tokens.
    OauthSetup,
    /// List your SmartThings devices so you can find the washer id.
    Devices,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Logs go to stderr so `devices` output on stdout stays clean.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(io::stderr)
        .init();

    // Only a .env in the current folder; real environment variables win.
    if Path::new(".env").is_file() {
        dotenvy::from_path(".env")?;
    }
    let args = Args::parse();
    let cfg = Config::from_env()?;
    let db = Db::open(&cfg.database_path)?;
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);

    match args.command {
        Command::OauthSetup => {
            let stdin = io::stdin();
            let mut input = stdin.lock();
            let mut out = io::stdout();
            cli::oauth_setup(&cfg, &db, clock.as_ref(), &mut input, &mut out).await?;
            out.flush()?;
        }
        Command::Devices => {
            let mut out = io::stdout();
            cli::list_devices(&cfg, &db, clock, &mut out).await?;
            out.flush()?;
        }
        Command::Run => {
            let app = App::new(cfg, db, clock)?;
            let (tx, rx) = watch::channel(false);
            tokio::spawn(async move {
                wait_for_stop().await;
                tracing::info!("stop signal received, shutting down");
                let _ = tx.send(true);
            });
            app.run(rx).await?;
        }
    }
    Ok(())
}

async fn wait_for_stop() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
