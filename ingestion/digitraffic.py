"""Finnish government AIS (Fintraffic / digitraffic.fi, CC BY 4.0): Gulf of Finland and northern Baltic. No key."""

import asyncio
import logging
import time

import httpx

from ingestion import fetch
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


def stamped(f): return f["properties"]["timestampExternal"], position(f)


async def poll(on_message, on_state):
    since, meta = 0, 0
    with httpx.Client(base_url=BASE, timeout=40, limits=httpx.Limits(keepalive_expiry=150), headers={"Digitraffic-User": "maritime-awareness"}) as c:
        def rows(path, make, find=lambda d: d, **q):
            """(messages, records). A record that cannot be read is left out: it would otherwise stop every poll it is in."""
            r = fetch.get(path, c, limit=40 << 20, seconds=60, params=q); r.raise_for_status()
            out, records = [], find(r.json())
            for x in records:
                try: out.append(make(x))
                except (KeyError, TypeError, ValueError, AttributeError): pass
            if records and not out: raise ValueError("no record could be read")
            return [m for m in out if m]

        async def give(messages):
            for i, m in enumerate(messages):
                on_message(m)
                if i % 200 == 199: await asyncio.sleep(0)

        while True:
            try:
                now = time.time()
                if now - meta > 1800:
                    await give(await asyncio.to_thread(rows, "/vessels", lambda v: static(v) if now - v["timestamp"] / 1000 < 172800 else None))
                    meta = now
                ms = await asyncio.to_thread(rows, "/locations", stamped, lambda d: d["features"], **{"from": since or int((now - 1800) * 1000)})
                await give([m for _, m in ms if m])
                since = max([min(t, int((now + 60) * 1000)) + 1 for t, _ in ms] + [since])           # a wrong clock far ahead must not end the feed
                on_state(True, "")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                on_state(False, f"{type(e).__name__}: {e}"[:200])
                log.warning("poll failed: %s: %s", type(e).__name__, e)
            await asyncio.sleep(60)
