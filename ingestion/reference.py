"""Free reference feeds: OpenSanctions maritime list and GDACS hazards."""

import csv
import io

import httpx

SANCTIONS_URL = "https://data.opensanctions.org/datasets/latest/maritime/maritime.csv"
HAZARDS_URL = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/EVENTS4APP"


def parse_listings(text: str) -> list[tuple]:
    rows = []
    for r in csv.DictReader(io.StringIO(text)):
        if r["type"] != "VESSEL" or not r["risk"]:
            continue
        imo = r["imo"].split(";")[0].removeprefix("IMO")
        mmsi = r["mmsi"].split(";")[0]
        rows.append((r["id"], r["caption"], int(imo) if imo.isdigit() else 0, int(mmsi) if mmsi.isdigit() else 0,
                     r["risk"], r["datasets"], r["flag"], r["url"], r["aliases"][:400]))
    return rows


async def fetch_listings() -> list[tuple]:
    async with httpx.AsyncClient(timeout=120, follow_redirects=True) as c:
        r = await c.get(SANCTIONS_URL)
        r.raise_for_status()
        return parse_listings(r.text)


async def fetch_hazards() -> list[dict]:
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as c:
        r = await c.get(HAZARDS_URL)
        r.raise_for_status()
    kinds = {"TC": "Tropical cyclone", "EQ": "Earthquake", "VO": "Volcano", "FL": "Flood", "TS": "Tsunami"}
    out = []
    for f in r.json().get("features", []):
        p, g = f.get("properties", {}), f.get("geometry", {})
        if p.get("eventtype") in kinds and g.get("type") == "Point" and p.get("alertlevel") in ("Orange", "Red") or p.get("eventtype") == "TC" and g.get("type") == "Point":
            out.append({"kind": kinds[p["eventtype"]], "name": p.get("name") or p.get("eventname") or "", "level": p.get("alertlevel"),
                        "lon": g["coordinates"][0], "lat": g["coordinates"][1], "from": p.get("fromdate"), "to": p.get("todate")})
    return out
