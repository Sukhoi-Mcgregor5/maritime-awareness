#!/bin/bash
# Installed on the server as /usr/local/sbin/maritime-update and run every 3 minutes as root.
# Follows the `live` branch on GitHub: new commit -> install -> health check -> keep, or roll back.
# It never runs scripts from the repository as root. Changes to deploy/ need deploy/deploy.sh from a trusted machine.
# Usage: maritime-update [file.tgz]     (a file, laid out like a GitHub tarball, is installed instead of the branch)
set -euo pipefail
REPO=Sukhoi-Mcgregor5/maritime-awareness BRANCH=live
APP=/opt/maritime PREV=/opt/maritime.prev STATE=/var/lib/maritime-update
exec 9>/run/maritime-update.lock; flock -n 9 || exit 0
install -d -m 700 $STATE
t=$(mktemp -d); trap 'rm -rf "$t"' EXIT

tell() {
  echo "$1"
  local tok chat; tok=$(sed -n 's/^TELEGRAM_BOT_TOKEN=//p' /etc/maritime.env); chat=$(sed -n 's/^TELEGRAM_ALLOWED_CHAT_ID=//p' /etc/maritime.env)
  [ -n "$tok" ] && [ -n "$chat" ] || return 0
  printf 'url = "https://api.telegram.org/bot%s/sendMessage"\n' "$tok" | curl -s -m 20 -o /dev/null -K - --data-urlencode "chat_id=$chat" --data-urlencode "text=$1" || true
}
swap() {   # replace the code in $APP with the contents of $1, keeping the Python environment
  find $APP -mindepth 1 -maxdepth 1 ! -name .venv -exec rm -rf {} +
  cp -r "$1"/. $APP/
  chown -R root:root $APP; chmod -R u=rwX,go=rX $APP
}
deps() { $APP/.venv/bin/pip install -q --disable-pip-version-check --no-cache-dir --only-binary :all: -r $APP/requirements.txt; }
healthy() {
  local i; for i in $(seq 45); do
    sleep 2
    if curl -fs -m 5 -o /dev/null http://127.0.0.1:8100/healthz && curl -fs -m 5 -o /dev/null http://127.0.0.1:8100/ &&
       [ "$(curl -s -m 5 -o /dev/null -w '%{http_code}' http://127.0.0.1:8100/api/live)" = 401 ]; then
      sleep 15; curl -fs -m 5 -o /dev/null http://127.0.0.1:8100/healthz && return 0
    fi
  done; return 1
}

if [ $# -gt 0 ]; then
  sha=manual-$(sha256sum "$1" | cut -c1-12); what="local file"; cp "$1" "$t/a.tgz"
else
  code=$(curl -s -m 20 -o "$t/sha" -w '%{http_code}' -H 'Accept: application/vnd.github.sha' "https://api.github.com/repos/$REPO/commits/$BRANCH") || exit 0
  [ "$code" = 200 ] || exit 0                         # branch not there yet, or GitHub unavailable: try again later
  sha=$(cat "$t/sha"); [[ $sha =~ ^[0-9a-f]{40}$ ]] || exit 0
  [ "$sha" != "$(cat $STATE/tried 2>/dev/null)" ] || exit 0
  curl -fsL -m 120 -o "$t/a.tgz" "https://codeload.github.com/$REPO/tar.gz/$sha" || exit 0
  what=${sha:0:7}
fi
echo "$sha" > $STATE/tried
mkdir "$t/new"; tar -xzf "$t/a.tgz" -C "$t/new" --strip-components=1 --no-same-owner
if ! [ -f "$t/new/main.py" -a -f "$t/new/requirements.txt" -a -f "$t/new/frontend/static/index.html" ] || ! python3 -m compileall -q "$t/new" >/dev/null; then
  tell "Maritime: update $what was not installed. Files are missing or do not compile. The current version keeps running."; exit 1
fi
rm -rf $PREV; mkdir $PREV; find $APP -mindepth 1 -maxdepth 1 ! -name .venv -exec cp -r {} $PREV/ \;
if swap "$t/new" && deps && systemctl restart maritime && healthy; then
  tell "Maritime: update $what is live."
else
  log=$(journalctl -u maritime -n 40 --no-pager -o cat | grep -E 'Error|error' | tail -1 | cut -c1-200) || true
  swap $PREV; deps || true; systemctl restart maritime
  if healthy; then tell "Maritime: update $what failed and was rolled back. The previous version is running. ${log:+Reason: $log}"
  else tell "Maritime: update $what failed and the previous version is not answering either. ${log:+Reason: $log}"; fi
  exit 1
fi
