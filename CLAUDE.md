# Maritime Awareness

Read README.md first. The owner often works from a phone in a cloud session, so keep replies short and do the testing yourself.

## Shipping a change
- `live` is production. The server installs whatever is merged there within about 3 minutes and rolls back if it fails to start.
- Work on a branch from `live`, open a pull request **into `live`**, and let the owner merge it. Never push to or target `main`: an old Railway project deploys from it.
- Before every pull request: `pip install -r requirements.txt pytest && python -m pytest -q tests`, and `node --check --input-type=module < frontend/static/app.js`.
- Cloud sessions cannot reach the server. Changes under `deploy/` or to `/etc/maritime.env` need the owner's laptop: say so.

## Rules
- The repository is public. Never commit keys, passwords, IP addresses of users, or the contents of `.env` or `.credentials`.
- Data models belong in `ontology/`; `ingestion/` only fetches and parses.
- The server has 1 GB of RAM shared with another service (this app is capped at 440 MB) and 1 GB of free monthly outbound traffic. Keep area data on the 15-minute sweep: continuous streams break the traffic budget.
- No new paid services or accounts. Stay inside the Open Waters keyless limits (2 streams, 100 square degrees each).
- Dependencies must have binary wheels for Python 3.11 on x86-64 Linux; the server refuses source builds.
- No frontend build step. Scripts must satisfy the CSP in `main.py`.
