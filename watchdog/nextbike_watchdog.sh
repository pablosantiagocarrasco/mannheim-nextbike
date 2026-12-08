#!/bin/bash
# Restarts the nextbike collector if its self-chain has broken.
#
# Runs every 10 minutes from launchd (see install.sh). If no collector batch
# has started for STALE_MIN minutes and none was dispatched in the last
# 15 minutes, it starts one with workflow_dispatch. The running chain then
# carries on by itself. Respects the kill switch: repo variable
# COLLECT_CHAIN=off means do nothing.
#
# Needs the GitHub CLI (gh), signed in with access to the repository.
# Usage: nextbike_watchdog.sh [--dry-run]
set -u
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:$PATH"

REPO="${REPO:-pablosantiagocarrasco/mannheim-nextbike}"
WF="${WF:-collect_nextbike.yml}"
STALE_MIN="${STALE_MIN:-30}"   # a batch is 13.5 min, timeout 25 min
DRY_RUN=0
[ "${1:-}" = "--dry-run" ] && DRY_RUN=1

log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*"; }

command -v gh >/dev/null 2>&1 || { log "ERROR gh not found (brew install gh)"; exit 1; }

# Kill switch. An unset variable returns 404, which means "on".
chain=$(gh api "repos/$REPO/actions/variables/COLLECT_CHAIN" --jq .value 2>/dev/null || true)
if [ "$chain" = "off" ]; then
  log "COLLECT_CHAIN=off, not restarting"
  exit 0
fi

# Minutes since the newest batch started, and how many runs were
# dispatched in the last 15 min but have not started yet.
read -r since_start fresh_queued < <(gh api "repos/$REPO/actions/workflows/$WF/runs?per_page=20" --jq '
  ([.workflow_runs[] | select(.status=="in_progress" or .status=="completed")
    | .run_started_at | fromdateiso8601] | max // 0 | (now - .) / 60 | floor | tostring)
  + " " +
  ([.workflow_runs[] | select(.status=="queued" or .status=="pending" or .status=="waiting" or .status=="requested")
    | .created_at | fromdateiso8601 | select(now - . < 900)] | length | tostring)
' 2>/dev/null)

if [ -z "${since_start:-}" ]; then
  log "ERROR could not read workflow runs (network or gh auth?)"
  exit 1
fi

if [ "$since_start" -lt "$STALE_MIN" ]; then
  log "ok: last batch started ${since_start} min ago"
  exit 0
fi
if [ "${fresh_queued:-0}" -gt 0 ]; then
  log "waiting: last start ${since_start} min ago, but a run was dispatched in the last 15 min"
  exit 0
fi

log "STALE: last batch started ${since_start} min ago, starting a new one"
if [ "$DRY_RUN" = 1 ]; then
  log "dry run, not dispatching"
  exit 0
fi
if gh api -X POST "repos/$REPO/actions/workflows/$WF/dispatches" \
     -f ref=main -f 'inputs[duration]=810' >/dev/null; then
  log "dispatched"
else
  log "ERROR dispatch failed"
  exit 1
fi
