#!/usr/bin/env bash
# Local dev launcher (Phase 8). Brings up docker-compose infra (redpanda,
# chroma, postgres, taut), runs migrations, then launches the five
# newsagg entry points plus a daily RSS-ingest loop (producer_daily.sh —
# dev stand-in for the cron job README §5 describes for production).
#
# On macOS with iTerm2, each gets its own tab in the current iTerm window
# (readable logs, Cmd+W to kill one at a time). Anywhere else, falls back
# to backgrounding all six in this shell — Ctrl-C kills everything.
#
# Requires: docker compose, `pip install -e ".[test]"` already done, and a
# .env with at least TELEGRAM_BOT_TOKEN + ANTHROPIC_API_KEY.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO_DIR="$(pwd)"

echo "==> Starting docker-compose infra (redpanda, chroma, postgres, taut)..."
docker compose up -d

echo "==> Running Alembic migrations..."
alembic upgrade head

# badge label -> command to run. newsagg-producer isn't a long-running
# service (README §5) — producer_daily.sh is the dev-only stand-in for a
# real cron, running it once a day at 05:00 America/New_York.
BADGES=(newsagg-api newsagg-triage newsagg-storage newsagg-bot newsagg-scheduler newsagg-producer)
COMMANDS=(newsagg-api newsagg-triage newsagg-storage newsagg-bot newsagg-scheduler "bash scripts/producer_daily.sh")

if [[ "$(uname)" == "Darwin" ]] && osascript -e 'id of app "iTerm"' >/dev/null 2>&1; then
  echo "==> Launching newsagg services in separate iTerm tabs (api, triage, storage, bot, scheduler, producer)..."
  for i in "${!BADGES[@]}"; do
    badge="${BADGES[$i]}"
    cmd="${COMMANDS[$i]}"
    # iTerm's own job-name auto-titling keeps overwriting the tab-bar label
    # for as long as the tab's foreground job changes (uvicorn's --reload
    # watcher subprocess, etc.) — no tab-name assignment survives that for
    # long. A badge (OSC 1337 SetBadgeFormat, sent from inside the shell) is
    # a separate, persistent on-screen label iTerm never touches on its own.
    badge_b64=$(printf '%s' "${badge}" | base64)
    osascript <<EOF
tell application "iTerm2"
  tell current window
    create tab with default profile
    tell current session of current tab
      write text "cd '${REPO_DIR}' && source .venv/bin/activate && printf '\\\\033]1337;SetBadgeFormat=%s\\\\a' '${badge_b64}' && ${cmd}"
    end tell
  end tell
end tell
EOF
  done
else
  trap 'echo "==> Shutting down..."; kill 0' EXIT
  echo "==> Launching newsagg services (api, triage, storage, bot, scheduler, producer)..."
  for i in "${!COMMANDS[@]}"; do
    eval "${COMMANDS[$i]}" &
  done
  wait
fi
