#!/bin/bash
# Deploy from this machine:  deploy/deploy.sh            code only
#                            deploy/deploy.sh --secrets  also send .env keys and, the first time, create the admin login
set -euo pipefail
cd "$(dirname "$0")/.."
VM=${VM:-jarvis} ZONE=${ZONE:-us-east1-b}
umask 077
t=$(mktemp -d); trap 'rm -rf "$t"' EXIT
COPYFILE_DISABLE=1 tar --no-xattrs -czf "$t/app.tgz" --exclude __pycache__ --exclude .DS_Store api data deploy detection frontend ingestion ontology tools config.py database.py fleet.py main.py notify.py webhooks.py requirements.txt
if [ "${1:-}" = --secrets ]; then
  grep -E '^(ANTHROPIC_API_KEY|AIS_CONTACT|ANALYST_[A-Z_]+)=' .env > "$t/env"
  if [ ! -f .credentials ]; then
    python3 -c 'import secrets; print(secrets.token_urlsafe(18))' > "$t/pw"
  fi
fi
d=$(gcloud compute ssh "$VM" --zone "$ZONE" --command 'mktemp -d')
gcloud compute scp --zone "$ZONE" "$t"/* "$VM:$d/"
gcloud compute ssh "$VM" --zone "$ZONE" --command "tar -xzf $d/app.tgz -C $d deploy/install.sh; sudo bash $d/deploy/install.sh $d; r=\$?; rm -rf $d; exit \$r"
gcloud compute ssh "$VM" --zone "$ZONE" --command 'for i in $(seq 30); do curl -fs -m 5 http://127.0.0.1:8100/healthz && break; sleep 2; done; echo; echo "https://$(sudo sed s/SITE_HOST=// /run/caddy-host/env)"'
if [ -f "$t/pw" ]; then printf 'user: admin\npassword: %s\n' "$(cat "$t/pw")" > .credentials; echo "Admin login saved in $PWD/.credentials"; fi
