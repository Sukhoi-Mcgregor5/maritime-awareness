"""Finnish government AIS (Fintraffic / digitraffic.fi, CC BY 4.0): Gulf of Finland and northern Baltic. No key."""

import asyncio
import logging
import time

import httpx

from ontology.models import vessel_type

log = logging.getLogger("digitraffic")
BASE = "https://meri.digitraffic.fi/api/ais/v1"
ok = lambda m: 200_000_000 <= m <= 799_999_999


def position(f):
    p, (lon, lat) = f["properties"], f["geometry"]["coordinates"]
    if not ok(p["mmsi"]) or abs(lat) > 90 or abs(lon) > 180: return None
    return {"kind": "pos", "mmsi": p["mmsi"], "ts": p["timestampExternal"] // 1000, "name": "", "klass": "A", "lat": lat, "lon": lon, "sog": p["sog"] if p["sog"] < 102 else None,
            "cog": p["cog"] if p["cog"] < 360 else None, "hdg": p["heading"] if p["heading"] < 360 else None, "nav": p["navStat"], "via": "digitraffic"}


def static(v):
    if not ok(v["mmsi"]): return None
    e = v.get("eta") or 0
    mo, d, h, mi = e >> 16 & 15, e >> 11 & 31, e >> 6 & 31, e & 63
    return {"kind": "static", "mmsi": v["mmsi"], "ts": v["timestamp"] // 1000, "name": " ".join((v.get("name") or "").split()), "klass": "A", "imo": v.get("imo") or 0,
            "callsign": v.get("callSign") or "", "type": vessel_type(v.get("shipType")), "length": (v.get("referencePointA") or 0) + (v.get("referencePointB") or 0),
            "beam": (v.get("referencePointC") or 0) + (v.get("referencePointD") or 0), "draught": (v.get("draught") or 0) / 10, "dest": (v.get("destination") or "").strip(),
            "eta": f"{mo:02d}-{d:02d} {h % 24:02d}:{mi % 60:02d}" if 1 <= mo <= 12 and d else "", "via": "digitraffic"}


async def poll(on_message, on_state):
    since, meta = 0, 0
    async with httpx.AsyncClient(timeout=40, limits=httpx.Limits(keepalive_expiry=150), headers={"Digitraffic-User": "maritime-awareness", "Accept-Encoding": "gzip"}) as c:
        while True:
            try:
                now = time.time()
                if now - meta > 1800:
                    r = await c.get(BASE + "/vessels"); r.raise_for_status()
                    for v in r.json():
                        if now - v["timestamp"] / 1000 < 172800 and (m := static(v)): on_message(m)
                    meta = now
                r = await c.get(BASE + "/locations", params={"from": since or int((now - 1800) * 1000)}); r.raise_for_status()
                fs = r.json()["features"]
                for f in fs:
                    if m := position(f): on_message(m)
                since = max([f["properties"]["timestampExternal"] for f in fs] + [since]) + 1 if fs else since
                on_state(True, "")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                on_state(False, f"{type(e).__name__}: {e}"[:200])
                log.warning("poll failed: %s: %s", type(e).__name__, e)
            await asyncio.sleep(60)
