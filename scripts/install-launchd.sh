#!/usr/bin/env bash
# Install washerbot as a launchd user agent (starts at login, restarts if it stops).
set -euo pipefail

LABEL="com.home.washerbot"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEMPLATE="$ROOT/deploy/$LABEL.plist"
TARGET="$HOME/Library/LaunchAgents/$LABEL.plist"
BIN="$ROOT/target/release/washerbot"

case "$ROOT" in
  *"|"*|*"&"*) echo "The project path must not contain | or &." >&2; exit 1 ;;
esac
[ -x "$BIN" ] || { echo "Build first: cargo build --release" >&2; exit 1; }
[ -f "$ROOT/.env" ] || { echo "Create $ROOT/.env first (copy .env.example)." >&2; exit 1; }

mkdir -p "$ROOT/data/logs" "$HOME/Library/LaunchAgents"
sed "s|__PROJECT_DIR__|$ROOT|g" "$TEMPLATE" > "$TARGET"
plutil -lint "$TARGET" >/dev/null

# Replace an older copy if there is one.
launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$TARGET"
launchctl kickstart -k "gui/$(id -u)/$LABEL"

echo "Installed. Logs: $ROOT/data/logs/"
echo "Check:   launchctl print gui/$(id -u)/$LABEL | head"
echo "Remove:  $ROOT/scripts/uninstall-launchd.sh"
