#!/bin/bash
# update-jukebox.sh
# Scrape recent Deadpod posts, export shows.json, copy it to deadpod-data,
# then pull/rebase, commit, and push safely.
# Sends a one-line email alert on failure using mail_config.ini.

set -euo pipefail

LOG="$HOME/python/update-jukebox.log"
REPO="$HOME/python/deadpod-data"
SRC_JSON="$HOME/python/shows.json"
DEST_JSON="$REPO/shows.json"
MAIL_CONFIG="$HOME/python/mail_config.ini"

log() {
    local msg="$1"
    local line="[$(date '+%Y-%m-%d %H:%M:%S')] $msg"
    # Cron already redirects stdout into $LOG, so only echo to the
    # terminal when run interactively; otherwise write to $LOG once.
    if [[ -t 1 ]]; then
        echo "$line" | tee -a "$LOG"
    else
        echo "$line" >> "$LOG"
    fi
}

send_email_alert() {
    local subject="$1"
    local body="$2"

    python3 - "$MAIL_CONFIG" "$subject" "$body" >> "$LOG" 2>&1 <<'PY'
import configparser
import smtplib
import sys
from email.message import EmailMessage

config_file, subject, body = sys.argv[1], sys.argv[2], sys.argv[3]

cfg = configparser.ConfigParser()
cfg.read(config_file)

smtp_host = cfg.get("mail", "smtp_host", fallback="smtp.gmail.com")
smtp_port = cfg.getint("mail", "smtp_port", fallback=587)
username  = cfg.get("mail", "username")
password  = cfg.get("mail", "password")
from_addr = cfg.get("mail", "from_addr")
to_addr   = cfg.get("mail", "to_addr")

msg = EmailMessage()
msg["Subject"] = subject
msg["From"] = from_addr
msg["To"] = to_addr
msg.set_content(body)

with smtplib.SMTP(smtp_host, smtp_port) as smtp:
    smtp.ehlo()
    smtp.starttls()
    smtp.login(username, password)
    smtp.send_message(msg)
PY
}

fail() {
    local msg="$1"
    log "FAIL: $msg"
    send_email_alert "[Deadpod] update-jukebox FAILED" "$msg" || log "WARN: email alert failed"
    exit 1
}

log "=== update-jukebox.sh started ==="

log "Scraping recent posts..."
python3 "$HOME/python/scrape_recent.py" >> "$LOG" 2>&1 || fail "scrape_recent.py failed"

log "Exporting shows from deadpod.db..."
python3 "$HOME/python/export_shows.py" >> "$LOG" 2>&1 || fail "export_shows.py failed"

if [[ ! -f "$SRC_JSON" ]]; then
    fail "shows.json was not created at $SRC_JSON"
fi

if [[ ! -d "$REPO/.git" ]]; then
    fail "git repo not found at $REPO"
fi

cd "$REPO"

log "Syncing local repo with origin/main (git pull --rebase)..."
if ! git pull --rebase origin main >> "$LOG" 2>&1; then
    log "git pull --rebase failed; aborting any in-progress rebase"
    git rebase --abort >> "$LOG" 2>&1 || true
    fail "git pull --rebase origin main failed; repo needs attention"
fi

log "Copying shows.json to deadpod-data..."
cp "$SRC_JSON" "$DEST_JSON" || fail "copy to $DEST_JSON failed"

log "Checking for changes..."
git add shows.json

if git diff --cached --quiet; then
    log "No changes detected in shows.json after export; nothing to commit"
    log "=== update-jukebox.sh completed successfully ==="
    exit 0
fi

COMMIT_MSG="update shows $(date +%Y-%m-%d)"
log "Committing changes: $COMMIT_MSG"
git commit -m "$COMMIT_MSG" >> "$LOG" 2>&1 || fail "git commit failed"

log "Pushing to GitHub..."
git push origin main >> "$LOG" 2>&1 || fail "git push origin main failed"

log "Done! Jukebox updated."
log "=== update-jukebox.sh completed successfully ==="
