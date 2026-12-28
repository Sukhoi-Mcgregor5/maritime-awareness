"""Outgoing webhooks: new alerts posted to addresses an admin chooses (Slack, Discord, Teams or your own system).

An address typed into a form must never let this server be used to reach its own network. So: https only, every address the
name resolves to must be public, the connection goes to the very address that was checked, and redirects are not followed.
Secrets are derived from a key file next to the database, so neither the database, its backups nor the API contain them.
"""

import asyncio
import base64
import hashlib
import hmac
import http.client
import ipaddress
import json
import logging
import os
import re
import secrets
import socket
import ssl
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

from config import settings
from database import audit, db
from fleet import fleet
from ontology.models import ALERT_TYPES, TYPES

log = logging.getLogger("webhooks")
FORMATS = ("json", "slack", "discord", "teams")
MAX_HOOKS, BATCH, QUEUE, HOURLY = 10, 20, 200, 60           # hooks, alerts per message, alerts waiting per hook, messages per hook and hour
MONTHLY = 50 << 20                                          # bytes: 5% of the free outbound allowance
OVERHEAD = 4096                                             # TLS handshake, headers and acknowledgements per message, rounded up
BACKOFF = (30, 120, 600, 1800, 3600, 7200, 14400)           # after the last wait fails too, the webhook is switched off (about 8 hours)
SEV = ["", "Low", "Medium", "High", "Critical"]

db.ensure("""
CREATE TABLE IF NOT EXISTS webhooks(id INTEGER PRIMARY KEY, name TEXT, url TEXT, nonce TEXT, format TEXT, min_severity INTEGER, types TEXT, watch_only INTEGER, enabled INTEGER,
  origin TEXT, created_by TEXT, ts INTEGER, last_ok INTEGER, error TEXT);
CREATE TABLE IF NOT EXISTS webhook_log(id INTEGER PRIMARY KEY, hook INTEGER, ts INTEGER, alerts INTEGER, status INTEGER, ms INTEGER, error TEXT, test INTEGER);
CREATE INDEX IF NOT EXISTS webhook_log_hook ON webhook_log(hook,id);
""")


# ---------------------------------------------------------------- secrets
_keys = threading.Lock()


def _key() -> bytes:
    """Never less than whole: a file cut short by a full disk or a crash would make every signature guessable."""
    p = Path(settings.db_path).parent / "webhook.key"
    with _keys:
        if p.exists() and len(k := p.read_bytes()) == 32: return k
        tmp, k = p.with_suffix(".new"), secrets.token_bytes(32)
        tmp.unlink(missing_ok=True)
        with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f: f.write(k); f.flush(); os.fsync(f.fileno())
        tmp.replace(p)
        return k


def secret(hook: dict) -> str:
    return "whsec_" + base64.urlsafe_b64encode(hmac.new(_key(), f"{hook['id']}:{hook['nonce']}".encode(), hashlib.sha256).digest()).decode().rstrip("=")


def sign(key: str, ts: int, body: bytes) -> str:
    """Receiver: compute HMAC-SHA256(secret, timestamp + "." + body), compare in constant time, refuse old timestamps."""
    return "v1=" + hmac.new(key.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()


# ---------------------------------------------------------------- where we may connect
class Refused(ValueError):
    """A reason that is safe to show."""


def public(ip: str) -> bool:
    """Whether an address is on the open internet, looking through every way of writing an IPv4 address inside IPv6."""
    a = ipaddress.ip_address(ip.split("%")[0])
    if a.version == 6:
        inner = a.ipv4_mapped or a.sixtofour or (a.teredo or (None, None))[1]
        if not inner and (a in ipaddress.ip_network("64:ff9b::/96") or int(a) >> 32 == 0): inner = ipaddress.ip_address(int(a) & 0xffffffff)
        if inner: return public(str(inner))
        if a in ipaddress.ip_network("64:ff9b:1::/48"): return False
    return a.is_global and not (a.is_multicast or a.is_reserved or a.is_private or a.is_loopback or a.is_link_local or a.is_unspecified)


def check_url(url: str):
    """(host, port, path with query) of an acceptable address. No network."""
    try:
        p = urlsplit(url.strip())
        port, host = p.port or 443, (p.hostname or "").rstrip(".")
        host.encode("ascii") if host.isascii() else host.encode("idna")
    except (ValueError, UnicodeError): raise Refused("That address is not valid") from None
    if p.scheme != "https": raise Refused("The address must start with https://")
    if p.username or p.password or "@" in p.netloc: raise Refused("Leave usernames and passwords out of the address")
    if not host or len(url) > 1000 or not url.isprintable() or " " in url.strip(): raise Refused("That address is not valid")
    if port not in (443, 8443): raise Refused("Only ports 443 and 8443 are allowed")
    host = host if host.isascii() else host.encode("idna").decode()
    try: ok = public(host)
    except ValueError: ok = "." in host and not re.search(r"(?:^|\.)(?:localhost|local|internal|lan|home|corp|intranet)$", host, re.I) and not re.fullmatch(r"[\d.]+|0x[0-9a-f.x]+", host, re.I)
    if not ok: raise Refused("That address points to a private or local network")
    return host, port, (p.path or "/") + (f"?{p.query}" if p.query else "")


def resolve(host: str, port: int) -> str:
    """One address for the host. If any of its addresses is not public the host is refused, so mixed answers cannot slip through."""
    try: ips = list(dict.fromkeys(i[4][0] for i in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)))
    except (socket.gaierror, UnicodeError): raise Refused("The name does not resolve") from None
    if not ips or not all(public(i) for i in ips): raise Refused("That address points to a private or local network")
    return next((i for i in ips if ":" not in i), ips[0])


class _Pinned(http.client.HTTPSConnection):
    """Connects to the address that was checked, while still verifying the certificate for the name."""

    def __init__(self, host, port, ip, **k):
        super().__init__(host, port, **k)
        self.ip = ip

    def connect(self):
        self.sock = self._context.wrap_socket(socket.create_connection((self.ip, self.port), self.timeout), server_hostname=self.host)


def _cut(s):
    try: s.shutdown(socket.SHUT_RDWR)
    except OSError: pass


def post(url: str, body: bytes, headers: dict) -> tuple[int, str]:
    """(HTTP status or 0, problem in plain words or ''). Blocking, at most about 25 seconds."""
    c = timer = None
    try:
        host, port, path = check_url(url)
        c = _Pinned(host, port, resolve(host, port), timeout=8, context=ssl.create_default_context())
        c.connect()
        timer = threading.Timer(15, _cut, (c.sock,))            # an endpoint that trickles bytes cannot hold the thread
        timer.daemon = True
        timer.start()
        c.request("POST", path, body, {"Content-Type": "application/json", "User-Agent": "maritime-awareness/2.0", **headers})
        r = c.getresponse()
        r.read(2048)
        if 200 <= r.status < 300: return r.status, ""
        return r.status, "Redirects are not followed" if 300 <= r.status < 400 else f"The receiver answered {r.status}"
    except Refused as e: return 0, str(e)
    except ssl.SSLCertVerificationError: return 0, "The certificate is not valid for that name"
    except ssl.SSLError: return 0, "A secure connection could not be set up"
    except (TimeoutError, socket.timeout): return 0, "The receiver did not answer in time"
    except (OSError, http.client.HTTPException, ValueError): return 0, "The connection failed"
    finally:
        if timer: timer.cancel()
        if c: c.close()


# ---------------------------------------------------------------- what we send
def describe(a: dict, origin: str) -> dict:
    v = fleet.v.get(a["mmsi"] or 0)
    d = {"id": a["id"], "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(a["ts"])), "type": a["type"], "label": ALERT_TYPES.get(a["type"], a["type"]), "severity": a["severity"], "severity_label": SEV[a["severity"]],
         "title": a["title"], "name": a["name"], "mmsi": a["mmsi"], "imo": v.imo if v and v.imo else None, "ship_type": TYPES[v.type] if v else None, "other_mmsi": a["mmsi2"], "lat": a["lat"], "lon": a["lon"],
         "link": f"{origin}/#v={a['mmsi']}" if origin and a["mmsi"] else origin or None}
    return {k: x for k, x in d.items() if x is not None}


def _line(d):
    at = f" at {abs(d['lat']):.2f}{'S' if d['lat'] < 0 else 'N'} {abs(d['lon']):.2f}{'W' if d['lon'] < 0 else 'E'}" if d.get("lat") is not None and d.get("lon") is not None else ""
    return f"{d['severity_label']}: {d['label']}, {d['name'] or 'Unidentified ship'}{at}. {d['title']}"


def message(fmt: str, alerts: list[dict], test=False) -> bytes:
    """Alert text comes from ships' own broadcasts, so chat formats neutralise mark-up and mentions."""
    if fmt == "json": d = {"event": "test" if test else "alerts", "sent": int(time.time()), "alerts": alerts}
    else:
        head = "Test message from Maritime Awareness" if test else f"{len(alerts)} new alert{'s' if len(alerts) > 1 else ''}"
        rows = [(_line(a), a.get("link")) for a in alerts[:10]]
        more = [f"and {len(alerts) - 10} more in the app"] if len(alerts) > 10 else []
        if fmt == "slack":
            q = lambda s: re.sub(r"([*_~`])", "\u200b\\1", s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))
            d = {"text": "\n".join([f"*{head}*"] + [f"• {q(t)}" + (f" <{u}|Open>" if u else "") for t, u in rows] + more)}
        elif fmt == "discord":
            q = lambda s: re.sub(r"([\\*_~`|>\[\]()#])", r"\\\1", s).replace("@", "@\u200b")
            d = {"content": "\n".join([f"**{head}**"] + [f"- {q(t)[:170]}" for t, _ in rows] + more)[:1990], "allowed_mentions": {"parse": []}}
        else:
            q = lambda s: re.sub(r"([\\*_\[\]()`#])", r"\\\1", s)
            d = {"type": "message", "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "content": {"$schema": "http://adaptivecards.io/schemas/adaptive-card.json", "type": "AdaptiveCard", "version": "1.4",
                 "body": [{"type": "TextBlock", "text": head, "weight": "Bolder", "wrap": True}] + [{"type": "TextBlock", "text": q(t), "wrap": True, "spacing": "Small"} for t in [r[0] for r in rows] + more]}}]}
    return json.dumps(d, separators=(",", ":"), ensure_ascii=False).encode()


EXAMPLE = {"id": 0, "time": "2026-01-01T00:00:00Z", "type": "test", "label": "Example alert", "severity": 1, "severity_label": "Low", "title": "This is a test. No ship is involved.", "name": "Example ship"}


def spent() -> int: return db.get("webhook_bytes:" + time.strftime("%Y-%m"), 0)


def deliver(hook: dict, alerts: list[dict], test=False) -> tuple[int, str]:
    """One signed message, logged and counted. Blocking."""
    body, ts, t0 = message(hook["format"], alerts, test), int(time.time()), time.time()
    if spent() + len(body) + OVERHEAD > MONTHLY: status, err = 0, "This month's sending allowance is used up"
    else:
        with _count: db.set("webhook_bytes:" + time.strftime("%Y-%m"), spent() + len(body) + OVERHEAD)
        status, err = post(hook["url"], body, {"X-Maritime-Timestamp": str(ts), "X-Maritime-Signature": sign(secret(hook), ts, body), "X-Maritime-Delivery": secrets.token_hex(8)})
    db.write("INSERT INTO webhook_log(hook,ts,alerts,status,ms,error,test) VALUES(?,?,?,?,?,?,?)", (hook["id"], ts, len(alerts), status, int((time.time() - t0) * 1000), err, int(test)))
    db.write("DELETE FROM webhook_log WHERE hook=? AND id NOT IN (SELECT id FROM webhook_log WHERE hook=? ORDER BY id DESC LIMIT 50)", (hook["id"], hook["id"]))
    db.write("UPDATE webhooks SET last_ok=coalesce(?,last_ok),error=? WHERE id=?", (None if err else ts, err, hook["id"]))
    return status, err


_count = threading.Lock()


# ---------------------------------------------------------------- sending new alerts
class Sender:
    """Reads new rows of the alerts table by id and hands each webhook what it asked for."""

    def __init__(self):
        self.cursor, self.wait, self.tries, self.next, self.sent = 0, {}, {}, {}, {}

    def start(self):
        self.cursor = db.read("SELECT coalesce(max(id),0) n FROM alerts")[0]["n"]

    def collect(self, watch: set):
        """New alerts into each webhook's queue. Blocking, short."""
        hooks = {h["id"]: h for h in db.read("SELECT * FROM webhooks WHERE enabled=1")}
        for d in (self.wait, self.tries, self.next, self.sent):
            for k in [k for k in d if k not in hooks]: del d[k]
        top = db.read("SELECT coalesce(max(id),0) n FROM alerts")[0]["n"]
        if top < self.cursor: self.cursor = top           # the newest rows were deleted
        if top == self.cursor or not hooks:
            self.cursor = top
            return hooks
        rows = db.read("SELECT id,ts,type,severity,mmsi,mmsi2,name,lat,lon,title FROM alerts WHERE id>? ORDER BY id LIMIT 500", (self.cursor,))
        self.cursor = rows[-1]["id"] if rows else top
        for i, h in hooks.items():
            kinds = set(h["types"].split(",")) if h["types"] else None
            q = self.wait.setdefault(i, [])
            q += [r for r in rows if r["severity"] >= h["min_severity"] and (not kinds or r["type"] in kinds) and (not h["watch_only"] or {r["mmsi"], r["mmsi2"]} & watch)]
            del q[:-QUEUE]
        return hooks

    def send(self, h, now):
        """The oldest waiting alerts for one webhook, if it is due. Blocking."""
        i, q = h["id"], self.wait.get(h["id"])
        if not q or now < self.next.get(i, 0): return
        times = self.sent[i] = [t for t in self.sent.get(i, []) if now - t < 3600]
        if len(times) >= HOURLY: return
        times.append(now)
        batch = q[:BATCH]
        status, err = deliver(h, [describe(a, h["origin"]) for a in batch])
        if not err:
            done = {a["id"] for a in batch}
            q[:] = [a for a in q if a["id"] not in done]
            self.tries[i] = 0
            return
        n = self.tries[i] = self.tries.get(i, 0) + 1
        if n > len(BACKOFF) or status == 410:            # 410 Gone: the receiver says never again
            self.wait.pop(i, None)
            why = f"Switched off after {n} failed attempt{'s' if n > 1 else ''}. {err}"
            db.write("UPDATE webhooks SET enabled=0,error=? WHERE id=?", (why, i))
            audit("system", "webhook_disabled", f"{h['name']}: {err}")
            log.warning("webhook %s switched off: %s", i, err)
        else: self.next[i] = now + BACKOFF[n - 1]

    async def run(self):
        await asyncio.to_thread(self.start)
        while True:
            await asyncio.sleep(10)
            try:
                hooks = await asyncio.to_thread(self.collect, set(fleet.watch))
                await asyncio.gather(*(asyncio.to_thread(self.send, h, time.time()) for h in hooks.values() if self.wait.get(h["id"])))
            except Exception: log.exception("webhook round failed")


sender = Sender()


def masked(url: str) -> str:
    """Host and the last characters: chat webhook addresses are themselves a password."""
    p = urlsplit(url)
    tail = (p.path + ("?" + p.query if p.query else "")).rstrip("/")
    return f"https://{p.netloc}/" + (f"…{tail[-4:]}" if len(tail) > 9 else "…" if tail else "")
