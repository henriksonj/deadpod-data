#!/bin/bash
# update-sheet.sh
# Add new Deadpod episodes to Deadpod-scraped-GOOD.xlsx, then copy the
# spreadsheet to the media_2tb share (for Fennario), and the spreadsheet and
# updater into deadpod-data and pull/rebase, commit, push.
# Runs from cron Fridays 20:30, after update-jukebox.sh (20:00).
# Sends a one-line email alert on failure using mail_config.ini.

set -euo pipefail

PY="$HOME/python"
LOG="$PY/deadpod_sheet_update.log"
REPO="$PY/deadpod-data"
SHEET="Deadpod-scraped-GOOD.xlsx"
UPDATER="deadpod_sheet_update.py"
MAIL_CONFIG="$PY/mail_config.ini"
SHARE="/mnt/media_2tb"   # Samba share media_2tb, opened from Fennario

log() {
    local line="[$(date '+%Y-%m-%d %H:%M:%S')] $1"
    if [[ -t 1 ]]; then echo "$line" | tee -a "$LOG"; else echo "$line" >> "$LOG"; fi
}

send_email_alert() {
    python3 - "$MAIL_CONFIG" "$1" "$2" >> "$LOG" 2>&1 <<'PYEOF'
import configparser, smtplib, sys
from email.message import EmailMessage
config_file, subject, body = sys.argv[1], sys.argv[2], sys.argv[3]
cfg = configparser.ConfigParser(); cfg.read(config_file)
msg = EmailMessage()
msg["Subject"] = subject
msg["From"] = cfg.get("mail", "from_addr")
msg["To"] = cfg.get("mail", "to_addr")
msg.set_content(body)
with smtplib.SMTP(cfg.get("mail", "smtp_host", fallback="smtp.gmail.com"),
                  cfg.getint("mail", "smtp_port", fallback=587)) as smtp:
    smtp.ehlo(); smtp.starttls()
    smtp.login(cfg.get("mail", "username"), cfg.get("mail", "password"))
    smtp.send_message(msg)
PYEOF
}

fail() {
    log "FAIL: $1"
    send_email_alert "[Deadpod] update-sheet FAILED" "$1" || log "WARN: email alert failed"
    exit 1
}

log "=== update-sheet.sh started ==="
cd "$PY"

log "Adding new episodes to $SHEET..."
"$PY/deadpod-env/bin/python" "$UPDATER" "$SHEET" --write >> "$LOG" 2>&1 || fail "$UPDATER failed"

log "Copying $SHEET to the media_2tb share..."
if mountpoint -q "$SHARE"; then
    cp "$PY/$SHEET" "$SHARE/.$SHEET.tmp" && mv -f "$SHARE/.$SHEET.tmp" "$SHARE/$SHEET" \
        || fail "copy to $SHARE failed"
else
    fail "$SHARE is not mounted; share copy not updated"
fi

[[ -d "$REPO/.git" ]] || fail "git repo not found at $REPO"
cd "$REPO"

log "Syncing local repo with origin/main (git pull --rebase)..."
if ! git pull --rebase origin main >> "$LOG" 2>&1; then
    git rebase --abort >> "$LOG" 2>&1 || true
    fail "git pull --rebase origin main failed; repo needs attention"
fi

log "Copying $SHEET and $UPDATER to deadpod-data..."
cp -p "$PY/$SHEET" "$PY/$UPDATER" "$REPO/" || fail "copy to $REPO failed"
git add "$SHEET" "$UPDATER"

if git diff --cached --quiet; then
    log "No spreadsheet changes; nothing to commit"
    log "=== update-sheet.sh completed successfully ==="
    exit 0
fi

COMMIT_MSG="update spreadsheet $(date +%Y-%m-%d)"
log "Committing changes: $COMMIT_MSG"
git commit -m "$COMMIT_MSG" >> "$LOG" 2>&1 || fail "git commit failed"
log "Pushing to GitHub..."
git push origin main >> "$LOG" 2>&1 || fail "git push origin main failed"
log "=== update-sheet.sh completed successfully ==="
