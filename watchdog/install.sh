#!/bin/bash
# Installs the collector watchdog as a launchd agent (every 10 minutes).
#   bash watchdog/install.sh            install or update
#   bash watchdog/install.sh uninstall  remove
set -eu
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"
LABEL="com.mannheim-nextbike.watchdog"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
LOG="$HOME/Library/Logs/nextbike-watchdog.log"
DIR="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="$DIR/nextbike_watchdog.sh"

if [ "${1:-}" = "uninstall" ]; then
  launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
  rm -f "$PLIST"
  echo "Watchdog removed."
  exit 0
fi

command -v gh >/dev/null || { echo "Install the GitHub CLI first: brew install gh"; exit 1; }
gh auth status >/dev/null 2>&1 || { echo "Sign in first: gh auth login"; exit 1; }
chmod +x "$SCRIPT"

echo "Test run (dry run, dispatches nothing):"
"$SCRIPT" --dry-run || { echo "Test run failed, not installing."; exit 1; }

mkdir -p "$HOME/Library/LaunchAgents" "$HOME/Library/Logs"
cat > "$PLIST" <<PL
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key>
  <array><string>/bin/bash</string><string>$SCRIPT</string></array>
  <key>StartInterval</key><integer>600</integer>
  <key>RunAtLoad</key><true/>
  <key>StandardOutPath</key><string>$LOG</string>
  <key>StandardErrorPath</key><string>$LOG</string>
</dict>
</plist>
PL

launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$PLIST"
echo "Installed. It checks every 10 minutes while your Mac is awake."
echo "Log: $LOG   (tail -f \"$LOG\")"
