"""Free reference feeds: OpenSanctions maritime list and GDACS hazards."""

import asyncio
import csv
import io

from ingestion import fetch

SANCTIONS_URL = "https://data.opensanctions.org/datasets/latest/maritime/maritime.csv"
HAZARDS_URL = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/EVENTS4APP"


def parse_listings(text: str) -> list[tuple]:
    rows = []
    for r in csv.DictReader(io.StringIO(text)):
        if r["type"] != "VESSEL" or not r["risk"]:
            continue
        imo = r["imo"].split(";")[0].removeprefix("IMO")
        mmsi = r["mmsi"].split(";")[0]
        rows.append((r["id"], r["caption"], int(imo) if len(imo) == 7 and imo.isdecimal() else 0, int(mmsi) if len(mmsi) == 9 and mmsi.isdecimal() else 0,
                     r["risk"], r["datasets"], r["flag"], r["url"] if r["url"].startswith("https://") else "", r["aliases"][:400]))
    return rows


def _get(url, limit) -> fetch.Answer:
    r = fetch.get(url, limit=limit, seconds=300, timeout=60, follow_redirects=True)
    r.raise_for_status()
    return r


async def fetch_listings() -> list[tuple]:
    return await asyncio.to_thread(lambda: parse_listings(_get(SANCTIONS_URL, 40 << 20).content.decode("utf-8", "replace")))


async def fetch_hazards() -> list[dict]:
    return await asyncio.to_thread(lambda: parse_hazards(_get(HAZARDS_URL, 8 << 20).json()))


def parse_hazards(d: dict) -> list[dict]:
    kinds = {"TC": "Tropical cyclone", "EQ": "Earthquake", "VO": "Volcano", "FL": "Flood", "TS": "Tsunami"}
    out = []
    for f in d.get("features") or []:
        try:
            p, g = f["properties"], f["geometry"]
            if g["type"] != "Point" or p.get("eventtype") not in kinds or p.get("alertlevel") not in ("Orange", "Red") and p["eventtype"] != "TC": continue
            lon, lat = (float(x) for x in g["coordinates"][:2])
            if abs(lat) <= 90 and abs(lon) <= 180:
                out.append({"kind": kinds[p["eventtype"]], "name": str(p.get("name") or p.get("eventname") or "")[:120], "level": p.get("alertlevel"), "lon": lon, "lat": lat, "from": p.get("fromdate"), "to": p.get("todate")})
        except (KeyError, TypeError, ValueError): continue
    return out[:300]
