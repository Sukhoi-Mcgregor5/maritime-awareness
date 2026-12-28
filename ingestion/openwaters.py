"""Open Waters AIS (openwaters.io/ais): keyless live streams, lookups, tracks and search.

Anonymous limits, which this module stays inside: 2 streams per address, 100 square degrees and 10
followed MMSIs per stream, 20 area queries and 12 tracks a minute. Non-commercial use only.
"""

import asyncio
import json
import logging
import threading
import time
from collections import OrderedDict, deque
from datetime import datetime, timezone

import httpx
import websockets

from config import settings
from ingestion import fetch
from ingestion.ais import parse

log = logging.getLogger("openwaters")
HOST = "ais.openwaters.io"
STREAM = f"wss://{HOST}/v1/stream"
UA = "maritime-awareness/2.0" + (f" ({settings.ais_contact})" if settings.ais_contact else "")
_http = httpx.Client(base_url=f"https://{HOST}/v1", headers={"User-Agent": UA}, timeout=12)
_lock, _calls, _cache = threading.Lock(), {"area": deque(), "track": deque(), "any": deque()}, OrderedDict()
SWEEP = 900       # seconds; keeps the average below the 20 messages a second each stream may use
_LIMIT = {"area": 15, "track": 10, "any": 90}
_held = {"until": 0.0}      # refused until then: asking again during a hold only lengthens it
CACHE = 2 << 20             # bytes of answers kept for a few minutes; as Python objects they take several times that


class Busy(Exception):
    """Our own request budget is used up for this minute."""


def _get(path, params, kind="any", ttl=60):
    key, now = (path, tuple(sorted(params.items()))), time.time()
    with _lock:
        if (c := _cache.get(key)) and now - c[0] < ttl: return c[1]
        if now < _held["until"]: raise Busy("The position network asked us to wait")
        for k in {kind, "any"}:
            q = _calls[k]
            while q and now - q[0] > 60: q.popleft()
            if len(q) >= _LIMIT[k]: raise Busy("Too many lookups this minute, try again shortly")
        for k in {kind, "any"}: _calls[k].append(now)
    r = fetch.get(path, _http, limit=6 << 20, seconds=30, params=params)
    if r.status_code == 429:
        hold(r.headers)
        raise Busy("The position network asked us to wait")
    if r.status_code == 404: data = None
    else:
        r.raise_for_status()
        data = r.json()
    with _lock:
        _cache.pop(key, None); _cache[key] = (now, data, len(r.content) + 200)
        while _cache and (now - next(iter(_cache.values()))[0] > 300 or sum(c[2] for c in _cache.values()) > CACHE): _cache.popitem(last=False)
    return data


def hold(headers):
    """Refused: stay away as long as we are told, on every connection."""
    after = headers.get("retry-after", "")
    _held["until"] = time.time() + (min(7200, int(after)) if after.isdecimal() else 60) + 5


def stamp(s) -> int:
    return int(datetime.fromisoformat(s[:19]).replace(tzinfo=timezone.utc).timestamp()) if s else 0


def lookup(mmsi: int) -> dict | None:
    """Last known state anywhere in the world."""
    f = _get(f"/vessels/{mmsi:09d}", {})
    return feature(f) if f and f.get("geometry") else None


def feature(f: dict) -> dict:
    p, g = f["properties"], f["geometry"]["coordinates"]
    num = lambda k: p[k] if isinstance(p.get(k), (int, float)) else None
    return {"mmsi": int(p["mmsi"]), "name": p.get("name") or "", "imo": int(p.get("imo") or 0), "callsign": p.get("callsign") or "", "code": int(p.get("type") or 0),
            "length": num("length") or 0, "beam": num("beam") or 0, "draught": num("draught") or 0, "dest": p.get("destination") or "", "eta": p.get("eta") or "",
            "klass": p.get("class") or "A", "lat": g[1], "lon": g[0], "sog": num("sog"), "cog": num("cog"), "hdg": num("heading"), "nav": p.get("nav_status"),
            "ts": stamp(p.get("seen")), "first_seen": stamp(p.get("first_seen")), "via": p.get("source") or "", "built": (p.get("particulars") or {}).get("year_built")}


def search(q: str) -> list[dict]:
    d = _get("/vessels", {"q": q}, ttl=120) or {}
    return [feature(f) for f in d.get("features", []) if f.get("geometry") and f["properties"].get("kind", "vessel") == "vessel"]


def area(box) -> tuple[list[dict], bool]:
    """Vessels heard in the last 30 minutes in a box of at most 100 square degrees."""
    s, w, n, e = box
    if not (n > s and e > w and (n - s) * (e - w) <= 100): raise ValueError("The area must be at most 100 square degrees, for example 10 by 10")
    d = _get("/vessels", {"bbox": f"{s},{w},{n},{e}", "max_age": "30m", "kind": "vessel"}, "area") or {}
    return [feature(f) for f in d.get("features", [])], bool(d.get("truncated"))


def track(mmsi: int, t0: float, t1: float) -> list[tuple]:
    iso = lambda t: time.strftime("%Y-%m-%dT%H:%M:00Z", time.gmtime(t))
    d = _get(f"/vessels/{mmsi:09d}/track", {"from": iso(t0), "to": iso(t1 + 60)}, "track", 300)
    if not d or not d.get("geometry"): return []
    p, c = d["properties"], d["geometry"]["coordinates"]
    if d["geometry"]["type"] == "Point": c = [c]
    at = lambda k, i: (p.get(k) or [None] * len(c))[i]
    return [(stamp(p["times"][i]), round(x[1], 5), round(x[0], 5), at("sog", i), at("cog", i)) for i, x in enumerate(c)]


async def stream(boxes, follow, on_message, on_state, changed: asyncio.Event | None = None, delay=0):
    """Hold one connection. Every SWEEP seconds ask it for the state of all ships in the boxes, then listen only to
    the ships follow() names, until the next sweep. A continuous area stream would deliver thousands of tiny packets
    an hour, whose acknowledgements alone exceed the server's free monthly traffic."""
    backoff, bad = 5, 0
    await asyncio.sleep(delay)

    def handle(raw):
        """1 for a ship report. One that cannot be read is skipped: it would come again in every sweep and end each connection."""
        nonlocal bad
        try: return take(json.loads(raw))
        except Exception as e:
            if bad % 1000 == 0: log.warning("report skipped (%s: %s), %d so far", type(e).__name__, str(e)[:100], bad)
            bad += 1
            return 0

    def take(e):
        if e["type"] == "error": log.warning("stream: %s", str(e)[:300])
        if e["type"] != "event": return 0
        on_state(True, "")
        r = parse({"MessageType": e["msg_type"], "MetaData": {"MMSI": e["mmsi"]}, "Message": {e["msg_type"]: e["message"]}}, stamp(e["time"]))
        if r: on_message(r | {"via": e["source"].split(":")[0]})
        return 1

    async def sweep(ws):
        await ws.send(json.dumps({"type": "subscribe", "bbox": [list(b) for b in boxes], "snapshot": True}))
        t0 = mark = time.monotonic()
        total = n = 0
        while (t := time.monotonic()) - t0 < 90:
            if t - mark >= 3:
                if total and n < 150: break          # back to the live trickle, so the replay is over
                mark, n = t, 0
            try: got = handle(await asyncio.wait_for(ws.recv(), 10))
            except TimeoutError: break
            total, n = total + got, n + got
            if total % 50 == 0: await asyncio.sleep(0)
        if not total: raise ConnectionError("snapshot was empty")
        log.info("sweep: %d messages in %.0fs", total, time.monotonic() - t0)

    async def listen(ws, until):
        def send(): return ws.send(json.dumps({"type": "subscribe", "mmsi": m} if (m := follow()) else {"type": "unsubscribe"}))
        await send()
        while (left := until - time.monotonic()) > 0:
            if changed and changed.is_set():
                changed.clear()
                await send()
            try: handle(await asyncio.wait_for(ws.recv(), min(left, 15)))
            except TimeoutError: pass

    while True:
        if (left := _held["until"] - time.time()) > 0:
            on_state(False, "The position network asked us to wait")
            await asyncio.sleep(min(left, 7200))
            continue
        try:
            async with websockets.connect(STREAM, user_agent_header=UA, open_timeout=30, max_queue=4096, max_size=2**22, ping_interval=55, ping_timeout=40) as ws:
                while True:
                    due = time.monotonic() + SWEEP
                    await sweep(ws)
                    backoff = 5
                    await listen(ws, due)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if isinstance(e, websockets.exceptions.InvalidStatus) and e.response.status_code == 429: hold(e.response.headers)
            on_state(False, f"{type(e).__name__}: {e}"[:200])
            log.warning("stream down (%s: %s), retry in %ds", type(e).__name__, e, backoff)
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 300)
