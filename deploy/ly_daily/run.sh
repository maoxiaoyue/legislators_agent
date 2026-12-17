#!/bin/sh
# Daily Legislative Yuan update, run by cron on .104 (user llm):
#   30 3 * * * ~/legagent_sync/run.sh
# Layout of ~/legagent_sync: run.sh, scripts/import_proceedings.py, config/config.yaml (database.dsn only, mode 600).
# Build the image once: podman build -t legagent-ly-daily -f Containerfile .
set -eu
cd "$(dirname "$0")"
mkdir -p logs data/raw/import_state
# Logs are small (a few hundred KB a day); keep 30 days.
find logs -name 'ly_daily-*.log' -mtime +30 -delete
log="logs/ly_daily-$(date +%Y%m%d).log"
# One run at a time: a slow day must not overlap the next.
exec flock -n .ly_daily.lock \
  podman run --rm --network host -v "$PWD":/app:Z -w /app localhost/legagent-ly-daily \
  python scripts/import_proceedings.py ly-daily >>"$log" 2>&1
