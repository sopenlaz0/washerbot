# washerbot

A small Telegram bot that watches your Samsung washer (through SmartThings).
It writes a message in your family group when:

- a wash **starts** (cycle name, start time, estimated finish),
- the wash has about **5 minutes left**,
- the wash is **finished** (start, end, how long, how much energy).

It also keeps a history, so you can ask `/today`, `/week`, `/month` and `/history`.

It runs on a Mac at home. It does not need a server.

## How it works (short)

1. Every 60 seconds the bot asks SmartThings: "what is the washer doing?"
2. It saves every wash in a small database file (`data/washerbot.db`).
3. It sends a Telegram message when something important happens.

SmartThings "Personal Access Tokens" stop working after 24 hours. So this bot
uses OAuth. You log in once, and the bot renews the login by itself.

## 0. Install Rust and build

```sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
. "$HOME/.cargo/env"
cargo build --release
```

The program is then `target/release/washerbot`.

Copy the settings file:

```sh
cp .env.example .env
```

You will fill in `.env` step by step below. Never share `.env` and never commit it.

## 1. Add the washer to SmartThings

The washer must already be in the **SmartThings phone app** (the app must show
the washer and its status). If the app cannot see it, this bot cannot see it.

## 2. Make the Telegram bot

1. In Telegram, open **@BotFather** and send `/newbot`. Follow the questions.
2. BotFather gives you a token. Put it in `.env`:
   `TELEGRAM_BOT_TOKEN=123456:ABC...`
3. Add your new bot to the **family group**.
4. Start the bot: `./target/release/washerbot run`
5. In the family group, send `/chatid`. The bot answers with a number such as
   `-1001234567890`.
6. Put the number in `.env`: `TELEGRAM_CHAT_ID=-1001234567890`
7. Stop the bot with Ctrl+C.

The bot only talks to this one group. Every other chat is ignored
(only `/chatid` works everywhere).

## 3. Make the SmartThings OAuth app

You need Node.js for the SmartThings command line tool.

```sh
npm i -g @smartthings/cli
smartthings apps:create
```

Answer the questions like this:

- Type: **OAuth-In App**
- Target URL: not needed (leave it empty or press Enter)
- Redirect URI: `https://httpbin.org/get`
- Scopes: `r:devices:*` and `x:devices:*`

At the end the tool prints a **client id** and a **client secret**. Put them in `.env`:

```
SMARTTHINGS_CLIENT_ID=...
SMARTTHINGS_CLIENT_SECRET=...
SMARTTHINGS_REDIRECT_URI=https://httpbin.org/get
```

The secret is shown only once. Save it now.

## 4. Log in once (`oauth-setup`)

```sh
./target/release/washerbot oauth-setup
```

1. The bot prints a long address. Open it in your browser and approve.
2. The browser goes to `httpbin.org` and shows a page with some text.
3. Copy the value after `code=` (or copy the whole address from the browser bar).
4. Paste it in the terminal and press Enter.

The bot saves the login in `data/washerbot.db`. You do not do this again, unless
the bot tells you in the chat that the login is no longer valid.

## 5. Find the washer id (`devices`)

```sh
./target/release/washerbot devices
```

You see a list: id, name and type. The washer has `[Washer]` at the end of the
type. Copy its id into `.env`:

```
WASHER_DEVICE_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
```

## 6. Run it

Try it first in the terminal:

```sh
./target/release/washerbot run
```

Send `/status` in the family group. You should get an answer.

To run it all the time (starts at login, restarts if it stops):

```sh
scripts/install-launchd.sh
```

To remove it again: `scripts/uninstall-launchd.sh`. Logs are in `data/logs/`.

**The Mac must stay awake.** If the Mac sleeps, the bot cannot ask SmartThings.
The launchd file already starts the bot with `caffeinate -i`, which stops
"idle sleep". If you close the lid of a laptop, it will still sleep. A Mac mini
or a laptop with the lid open works best. If you run the bot by hand, use:

```sh
caffeinate -i ./target/release/washerbot run
```

If the Mac slept during a wash, the bot still closes the wash when it wakes up
and marks the end time as "(estimated)".

## Commands

| Command | What it does |
|---------|--------------|
| `/status` | Now: running, paused or idle, estimated finish, last check. Says "stale" if the last check failed. |
| `/today` | Washes that started today, with totals. |
| `/week` | Last 7 days, one line per day, with totals. |
| `/month` | This calendar month, one line per day with washes, with totals. |
| `/history` | The last 10 washes. |
| `/chatid` | Shows the id of the chat. Works in any chat. |
| `/help` | Shows this list. |

Totals are: number of washes, total time, average time, busiest day and total
energy (when the washer reports it). Times use your time zone (`TZ`, default
`Asia/Phnom_Penh`). A wash that crosses midnight counts on the day it started.
In a group you can also write `/status@YourBotName`.

## Settings (`.env`)

| Name | Default | Meaning |
|------|---------|---------|
| `TELEGRAM_BOT_TOKEN` | none | Token from BotFather (needed). |
| `TELEGRAM_CHAT_ID` | none | The family group id (negative number). |
| `SMARTTHINGS_CLIENT_ID` / `SMARTTHINGS_CLIENT_SECRET` | none | From `smartthings apps:create`. |
| `SMARTTHINGS_REDIRECT_URI` | `https://httpbin.org/get` | Must match the OAuth app. |
| `WASHER_DEVICE_ID` | none | From `washerbot devices`. |
| `POLL_INTERVAL_SECONDS` | `60` | How often to ask SmartThings. |
| `NOTIFY_BEFORE_MINUTES` | `5` | When to send the "almost done" message. `0` turns it off. |
| `TZ` | `Asia/Phnom_Penh` | Time zone for all times and days. |
| `DATABASE_PATH` | `data/washerbot.db` | Where the database is. |
| `SMARTTHINGS_API_BASE`, `SMARTTHINGS_AUTH_BASE`, `TELEGRAM_API_BASE` | the real servers | Only changed by the tests. |

## If something is wrong

- **No messages at all:** send `/status`. If it says "Data is stale", read the
  reason on the next line. Also look in `data/logs/washerbot.err.log`.
- **"login expired; run washerbot oauth-setup":** stop the bot
  (`scripts/uninstall-launchd.sh`), run step 4 again, start the bot again.
  Run `oauth-setup` and `devices` only while the bot is stopped: SmartThings
  changes the refresh token every time, and two programs at the same time can
  break the login.
- **The bot says nothing in the group:** check `TELEGRAM_CHAT_ID` (send `/chatid`
  again) and that the bot is a member of the group.
- **Wrong times:** set `TZ` in `.env`.

More detail about every failure the bot handles is in `docs/failure-modes.md`.

## Tests

The main test is one end-to-end test. It starts fake SmartThings and Telegram
servers on your computer, runs the real bot against them with a fake clock and
plays a whole wash, a login that expires, errors, restarts and more.

```sh
. "$HOME/.cargo/env"
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
```

`cargo test` writes `artifacts/e2e-report.json`: every step, every message the
bot sent, the database rows and a pass/fail for every check. The test runs
everything twice and fails if the two reports are not byte-identical, so the
file is the same every time you run the tests.

The tests never call the real SmartThings or Telegram.
