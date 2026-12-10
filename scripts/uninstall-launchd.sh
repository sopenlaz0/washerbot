#!/usr/bin/env bash
# Stop washerbot and remove the launchd user agent. Data and logs are kept.
set -euo pipefail

LABEL="com.home.washerbot"
TARGET="$HOME/Library/LaunchAgents/$LABEL.plist"

launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
rm -f "$TARGET"
echo "Removed $LABEL. The database in data/ was not touched."
