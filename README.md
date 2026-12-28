# Maritime Awareness

Live ship tracking with sanctions and ownership screening, satellite checks, behaviour detection and an AI analyst. One Python process and one SQLite file.

## What it does
- **Worldwide live map** of ships heard by shore receivers, with search by name, MMSI, IMO or call sign, and tracks.
- **Continuous analysis** of 25 areas (chokepoints and hotspots in `ontology/models.py`): AIS gaps, possible ship-to-ship transfers, loitering, slow passage over cables, position anomalies, identity changes, distress beacons, sanctioned vessels, custom zones and a watchlist.
- **Ship file**: an assessment with its evidence and confidence, voyage and cargo estimates, owners and managers, satellite pictures, news, and a printable report.
- **Satellite checks**: Sentinel-1 radar and Sentinel-2 photographs show whether a ship is where it says. Radar passes over the analysed areas are scanned for large ships that nobody heard.
- **Signals**: maritime news, navigation warnings, weather and other hazards. Signed webhooks send alerts to other systems.
- **Explainable risk score**: every point comes from a named factor. A ship is called sanctioned only when a sanctions list names it and the match is firm (`FIRM` in `ontology/entities.py`).
- Alert triage with findings and notes, vessel reports, traffic counts, replay, CSV and GeoJSON export, user roles and an audit log.

## Layout
`ingestion/` fetch and parse · `ontology/` data models and geography · `detection/` alerts and risk · `fleet.py` live state · `webhooks.py` · `api/` · `frontend/static/` (no build step) · `deploy/` · `tools/build_ref.py` and `tools/build_terminals.py` rebuild `data/`.

- Detection rules live in `detection/engine.py`. After changing them, raise `RULES` so that open alerts are looked at again, and use `python -m tools.replay` to run stored traffic through them.
- A silence counts as "went dark" only where other ships were still being heard (`detection/baseline.py`).
- Every download goes through `ingestion/fetch.py`, which limits size and time.

## Run locally
    python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
    cp .env.example .env
    COOKIE_SECURE=false ADMIN_PASSWORD='choose-a-password' .venv/bin/python main.py     # http://localhost:8000
    .venv/bin/pip install pytest && .venv/bin/python -m pytest tests

## Deploy
    deploy/deploy.sh              # code only
    deploy/deploy.sh --secrets    # also send keys from .env; creates the admin login the first time

The server also updates itself: every 3 minutes it checks the `live` branch and installs new commits. If the new version does not start, it rolls back. Either way Jarvis's bot reports it on Telegram. Files in `deploy/` are the exception and need `deploy/deploy.sh`. Do not push to `main`: an old Railway project redeploys from it.

The server runs `maritime.service` behind Caddy, which gets its own HTTPS certificate. Firewall rule `allow-maritime-web` opens ports 80 and 443 for machines tagged `maritime-web`.

- Logs: `journalctl -u maritime -f`
- Settings: `/etc/maritime.env` (then `systemctl restart maritime`)
- Data: `/var/lib/maritime`, with the last three daily backups in `backup/` on the same disk
- Sign-in messages use Jarvis's Telegram bot: `TELEGRAM_BOT_TOKEN` and `TELEGRAM_ALLOWED_CHAT_ID` in `/etc/maritime.env`, copied from Jarvis's `.env`. Copy them again if the bot token changes.
- Webhook secrets are derived from `webhook.key`, next to the database. Backups leave it out, so after a restore on a new machine receivers need the new secrets.
- The oldest admin can only be managed on the server.
- Passwords cannot be changed in the app. Reset one on the server: `cd /opt/maritime && echo 'new-password' | sudo -u maritime env DB_PATH=/var/lib/maritime/maritime.db .venv/bin/python -m tools.set_password admin`
- The address is built from the machine's IP. It changes if the VM is stopped and started; a reboot keeps it.

## Limits
- Shore receivers only. Mid-ocean, and much of the Middle East and Africa, are thin or empty.
- Open Waters allows 100 square degrees per stream without an account, hence fixed analysis areas, swept every 15 minutes to stay inside the free 1 GB of monthly traffic.
- From 1 February 2027 Open Waters requires a contact URL or email: set `AIS_CONTACT`. Wikidata lookups use it too and stay off without it.
- Automatic satellite scans need enough ships heard nearby to call one silent. Ports, waters close to shore and ships under about 80 m are not judged.
- Cargo, fuel, crew and arrival figures are estimates from size, draught and speed.
- Position, sanctions, weather and cable data are licensed for non-commercial use. See Data sources in the app.
- Not for navigation. Alerts are leads, not proof.
