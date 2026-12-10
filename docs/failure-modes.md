# Failure modes

This file was written BEFORE the tracker code and the E2E test. It lists every
way the bot can fail and what the bot does about it. `tests/e2e.rs` has at least
one scenario for each row (the "E2E" column names it).

Core rules that everything below builds on:

1. **State only changes inside one SQLite transaction.** The cycle row, the
   poller state and the notification (outbox row) are written together.
2. **A failed poll never changes cycle state.** It only records the error.
3. **Each notification kind exists at most once per cycle.** This is enforced
   by a `UNIQUE (cycle_id, kind)` index on the `outbox` table, not by code
   that "remembers".
4. **Sending is separate from deciding.** The outbox is flushed after the
   transaction. A failed send is retried; it is never re-decided.
5. **No secret is ever logged, stored in a report or sent to the chat.**

## A. SmartThings API

| # | Failure | What happens | E2E |
|---|---------|--------------|-----|
| A1 | API down / network error / timeout | Poll is recorded as failed (`consecutive_failures + 1`). Cycle state is untouched. No phantom start or end. Next poll is delayed with backoff (`interval * 2^failures`, capped at 10 min). `/status` says the data is stale. | `transient_500` |
| A2 | HTTP 5xx or 429 | Same as A1. | `transient_500` |
| A3 | HTTP 401 (token expired or revoked early) | Refresh once, retry the request once in the same poll. If the retry is also 401, the poll fails like A1. | `unauthorized_mid_run` |
| A4 | Access token near expiry | Refresh about 5 minutes before `expires_at`, before the request. | `token_expiry_and_rotation` |
| A5 | Refresh token ROTATES on every refresh | The new refresh token replaces the old one in a single `UPDATE` of the single `oauth_tokens` row. The tokens are re-read from the DB right before a refresh, so a second refresher cannot use a stale token. If the response has no new refresh token, the old one is kept. | `token_expiry_and_rotation` |
| A6 | Refresh token rejected (`invalid_grant`, revoked app, 30 days idle) | Poll fails with an "auth" error. The bot sends ONE chat message "run `washerbot oauth-setup`" per failure streak (flag `auth_alert_sent`, reset by the next good poll). `/status` shows stale. After re-running `oauth-setup` the bot recovers without a restart. | `refresh_token_rejected` |
| A7 | No tokens in DB at all (`oauth-setup` never run) | Same as A6, with a different hint. | `refresh_token_rejected` |
| A8 | Status JSON has no operating-state capability (washer offline, wrong device id, capability missing) | Poll counts as failed with "no operating state". No cycle change. No crash. | `missing_capabilities` |
| A9 | Some optional fields missing (`remainingTime`, `progress`, cycle name, energy) | They become `null`. The cycle still tracks. Messages leave the line out or say "unknown". | `missing_capabilities` |
| A10 | Wrong types or garbage JSON (`remainingTime: "abc"`, `{}`, `null`, HTML body) | Parser returns `None` for the field, or the poll fails like A8/A1. Never panics. | `missing_capabilities` |
| A11 | Old (legacy) payload with only `washerOperatingState` | Parsed with the fallback rules: `machineState` run/pause/stop, `completionTime` gives the ETA. | `legacy_capability_payload` |
| A12 | Device list has several pages (`devices`) | `_links.next.href` is followed until it is empty. | `cli_oauth_and_devices` |
| A13 | Error text contains the URL | reqwest errors are stripped of the URL (`without_url`) and mapped to short fixed texts, so tokens in a URL (Telegram) never reach logs or `/status`. | all (report has no secrets) |

## B. Cycle detection

| # | Failure | What happens | E2E |
|---|---------|--------------|-----|
| B1 | Stale `finish` job state from the PREVIOUS cycle while the new cycle already runs | A `finish` job state counts only if the machine is stopped, or if the job-state timestamp is NOT older than the operating-state timestamp. If a timestamp is missing, a running machine is trusted and `finish` is ignored. | `stale_finish_ignored` |
| B2 | Finish shown while machine still says "running" (job state `finish`, newer timestamp) | Treated as the end of the cycle. Next polls (still running + finish) do not start a new cycle, because the "finished" state is not "running". | `main_cycle` |
| B3 | Washer paused | Same cycle. `paused=1`, ETA recomputed from `remainingTime` each poll. No notification. The "~N minutes left" warning is not sent while paused. | `main_cycle` |
| B4 | Washer paused and never resumed | Cycle stays open. It is closed when the machine finally stops (or when the bot sees it stopped). Nothing is invented. | `main_cycle` |
| B5 | Unknown operating state string | Field is `None`. If no other source gives a state, A8 applies. | `missing_capabilities` |
| B6 | Bot started while the washer already runs and no cycle is open | A cycle is opened at the time of the first good poll (the real start is unknown). | `restart_mid_cycle` |
| B7 | Two open cycles | Impossible: partial unique index `one_open_cycle_per_device`. A leftover open cycle of ANOTHER device id (id changed in `.env`) is closed as estimated. | `restart_mid_cycle` |
| B8 | Energy counter missing at the start, reset, or going down | Energy of a cycle = end reading minus the last reading seen before the start. A delta of 0 or less is stored as unknown (`NULL`). | `main_cycle` |
| B9 | Very short cycle or `remainingTime` already below the warning limit when the cycle is first seen | The warning is never sent in the same poll that created the cycle. It needs `0 < remaining <= N` while running. | `main_cycle` |

## C. Restarts, sleep, clock

| # | Failure | What happens | E2E |
|---|---------|--------------|-----|
| C1 | Bot restarted in the middle of a cycle | The open cycle is found in the DB. If the machine still runs, the same cycle goes on (no new row, no new "started"). | `restart_mid_cycle` |
| C2 | Restart inside the warning window | The warning already exists in the outbox (UNIQUE index), so it is not sent again. | `restart_mid_cycle` |
| C3 | Restart, and the machine has stopped meanwhile | Cycle is closed with `end_at = now` and `end_estimated = 1`. The finished message says "(estimated)". This is true for the first poll after every start. | `restart_mid_cycle` |
| C4 | Mac slept through the end (process never stopped) | Gap since the last good poll is more than 2 intervals, so the end is flagged `end_estimated = 1`. | `sleep_restart` |
| C5 | Mac slept AND the bot was restarted | C3 and C4 both apply. | `sleep_restart` |
| C6 | Polls failed before the end was seen | `consecutive_failures > 0`, so the end is flagged estimated. | `transient_500` |
| C7 | Telegram long poll offset lost on restart | The offset is stored in the DB after each batch, so old commands are not run again. | `foreign_chat_and_offsets` |
| C8 | Wall clock jumps backwards | Durations are clamped to 0 or more. Gap checks treat negative gaps as "no gap". | covered by clamping in `main_cycle` (duration math) |
| C9 | Clock is a trait | Tests use a fake clock. Nothing in the app calls `Utc::now()` outside `SystemClock`. | all |

## D. Notifications and Telegram

| # | Failure | What happens | E2E |
|---|---------|--------------|-----|
| D1 | Duplicate notification (restart, retry, two ticks) | UNIQUE `(cycle_id, kind)` on `outbox`; inserts use `INSERT OR IGNORE`. | `restart_mid_cycle`, `main_cycle` |
| D2 | Telegram send lost (5xx, network, 429) | Row stays `pending`, `attempts + 1`. Retried on the next tick, oldest first, in order. Delivered exactly once. A crash between "sent" and "marked sent" can in theory send twice; this is chosen on purpose (never lose a message). | `lost_telegram_send` |
| D3 | Permanent send error (400/403: wrong chat id, bot kicked) | Row becomes `failed` at once and is not retried. Later messages still go. | `lost_telegram_send` |
| D4 | Telegram was down so long that a warning is useless | A `warn` row whose cycle has ended is marked `dropped` and not sent. Any row older than 12 h is dropped too. | `lost_telegram_send` |
| D5 | `TELEGRAM_CHAT_ID` not set | Rows stay pending; nothing is sent. `/chatid` still works. | `chatid_before_config` |
| D6 | Message from a foreign chat | Ignored (no reply, no state change). Only `/chatid` answers anywhere. | `foreign_chat_and_offsets` |
| D7 | Command addressed to another bot (`/status@OtherBot`) | Ignored when the bot name is known from `getMe`. | `chatid_before_config` |
| D8 | `getUpdates` fails | Logged, short backoff, loop continues. Washer polling is a separate task and is not affected. | run loop |
| D9 | Reply to a command cannot be sent | Logged. Commands are not queued (the user can ask again). | n/a |
| D10 | Message text with Markdown characters | Plain text is sent (no `parse_mode`), so nothing needs escaping. | all |

## E. Time zones and day boundaries

| # | Failure | What happens | E2E |
|---|---------|--------------|-----|
| E1 | Mac TZ differs from the family TZ | All formatting and day math uses `TZ` from `.env` (default `Asia/Phnom_Penh`), never the Mac zone. | `stats_commands` |
| E2 | Cycle crosses midnight | Counted on its START day in `/today`, `/week`, `/month`. Time formatting shows the date when it is not today. | `stats_commands`, `midnight_crossing_live` |
| E3 | Cycle crosses a month border | Counted in the month of its start. | `stats_commands` |
| E4 | Local midnight does not exist or is doubled (DST zones) | Day start is the earliest valid local time of that date (tries 00:00, 01:00, 02:00, 03:00). | by construction (no DST in the default zone) |
| E5 | Invalid `TZ` value | Config load fails with a clear error. | `config` |
| E6 | `/week` is "last 7 days" | Today and the 6 days before it, every day listed, also empty ones. | `stats_commands` |

## F. Config, files and operations

| # | Failure | What happens | E2E |
|---|---------|--------------|-----|
| F1 | `WASHER_DEVICE_ID` or OAuth not configured yet | `run` still starts: Telegram works (`/chatid`), washer polling is skipped with a log line. | `chatid_before_config` |
| F2 | Missing `TELEGRAM_BOT_TOKEN` | `run` stops with a clear error. | `config` |
| F3 | Pasted OAuth input is the full redirect URL | Code is taken from the `code` query parameter. A bare code also works. | `cli_oauth_and_devices` |
| F4 | `oauth-setup` / `devices` run while `run` is also refreshing | Refresh tokens rotate, so two processes may race. Run them while the bot is stopped, or accept one failed poll and re-run `oauth-setup`. Documented in the README. | not tested (documented) |
| F5 | SQLite busy | WAL mode and a 5 s busy timeout. DB access is short and never held across an `await`. | all |
| F6 | `.env` committed by accident | `.gitignore` has `.env`, `/data/`, `/artifacts/`, `/target/`. | n/a |
| F7 | Process killed by launchd (SIGTERM) | Shutdown is graceful (signals handled), state is already in the DB. | run loop |
