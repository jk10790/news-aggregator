#!/usr/bin/env bash
# Runs newsagg-producer once a day at 05:00 America/New_York. Dev-only stand-in
# for what would be a real cron job in production (README §5). Polls every 20s
# rather than sleeping until the next occurrence so it self-corrects across
# DST transitions and system sleep/wake without any date-math of its own.
set -euo pipefail

LAST_RUN_DATE=""

while true; do
  now_hm="$(TZ="America/New_York" date +%H:%M)"
  today="$(TZ="America/New_York" date +%Y-%m-%d)"

  if [[ "$now_hm" == "05:00" && "$LAST_RUN_DATE" != "$today" ]]; then
    echo "==> $(date): running newsagg-producer (05:00 ET)"
    newsagg-producer || echo "==> newsagg-producer failed, will retry tomorrow"
    LAST_RUN_DATE="$today"
  fi

  sleep 20
done
