//! washerbot: a Telegram bot that tracks a Samsung SmartThings washer.
//!
//! The binary (`src/main.rs`) is a thin shell; everything the E2E test needs
//! to drive the real app lives here.

pub mod app;
pub mod cli;
pub mod clock;
pub mod commands;
pub mod config;
pub mod db;
pub mod fmt;
pub mod smartthings;
pub mod telegram;
pub mod tracker;
pub mod washer;

pub use app::{App, PollOutcome};
pub use clock::{Clock, FakeClock, SystemClock};
pub use config::Config;
pub use db::Db;
