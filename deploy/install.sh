#!/bin/bash
# Runs on the server as root, called by deploy.sh. Safe to repeat.
set -euo pipefail
src=$1
id maritime &>/dev/null || useradd --system --home-dir /var/lib/maritime --shell /usr/sbin/nologin maritime
command -v caddy >/dev/null || { apt-get update -q; DEBIAN_FRONTEND=noninteractive apt-get install -yq caddy; }
install -d -m 755 /opt/maritime
find /opt/maritime -mindepth 1 -maxdepth 1 ! -name .venv -exec rm -rf {} +
tar -xzf "$src/app.tgz" -C /opt/maritime --no-same-owner
chmod -R u=rwX,go=rX /opt/maritime
[ -x /opt/maritime/.venv/bin/python ] || python3 -m venv /opt/maritime/.venv
/opt/maritime/.venv/bin/pip install -q --disable-pip-version-check --no-cache-dir -r /opt/maritime/requirements.txt
/opt/maritime/.venv/bin/python -m compileall -q /opt/maritime -x '\.venv' || true
if [ -f "$src/env" ]; then      # new values win, settings made on the server stay
  touch /etc/maritime.env; chmod 600 /etc/maritime.env
  cut -d= -f1 "$src/env" | sed 's/.*/^&=/' > "$src/keys"
  { grep -vf "$src/keys" /etc/maritime.env || true; cat "$src/env"; } > "$src/merged"
  install -m 600 -o root -g root "$src/merged" /etc/maritime.env
fi
cd /opt/maritime/deploy
install -m 644 maritime*.service maritime*.timer /etc/systemd/system/
install -m 755 maritime-update.sh /usr/local/sbin/maritime-update
install -d /etc/systemd/system/caddy.service.d
install -m 644 caddy-host.conf /etc/systemd/system/caddy.service.d/host.conf
install -m 644 Caddyfile /etc/caddy/Caddyfile
systemctl daemon-reload
if [ -f "$src/pw" ]; then
  install -d -m 700 -o maritime -g maritime /var/lib/maritime
  runuser -u maritime -- env DB_PATH=/var/lib/maritime/maritime.db sh -c 'cd /opt/maritime && .venv/bin/python -m tools.set_password admin' < "$src/pw"
fi
systemctl enable -q maritime caddy maritime-backup.timer maritime-health.timer maritime-update.timer
systemctl restart maritime caddy
systemctl start maritime-backup.timer maritime-health.timer maritime-update.timer
