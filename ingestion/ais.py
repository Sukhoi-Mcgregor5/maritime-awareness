"""Turns decoded AIS messages (go-ais JSON layout) into plain dicts. No state, no network."""

import time

from ontology.models import vessel_type

MESSAGES = ["PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport", "ShipStaticData", "StaticDataReport",
            "LongRangeAisBroadcastMessage"]


def _text(s):
    return " ".join(s.replace("@", " ").split()) if isinstance(s, str) else ""


def sane(r: dict) -> dict | None:
    """The report with impossible values removed, None when no use is left. Every ship goes into one packed answer, so a single
    impossible number from any feed would take the map away from everybody."""
    def num(k, lo, hi, other=None):
        x = r.get(k)
        return x if type(x) in (int, float) and lo <= x <= hi else other          # not-a-number fails both comparisons
    if type(r["mmsi"]) is not int or not 0 < r["mmsi"] < 10**9 or type(r["ts"]) is not int or r["ts"] < 0: return None
    out = r | {"name": _text(r["name"])[:40]}
    if r["kind"] == "pos":
        out |= {"lat": num("lat", -90, 90), "lon": num("lon", -180, 180), "sog": num("sog", 0, 102.2), "cog": num("cog", 0, 360), "hdg": num("hdg", 0, 360), "nav": num("nav", 0, 15)}
        return out if out["lat"] is not None and out["lon"] is not None else None
    for k in ("callsign", "dest", "eta"): out[k] = _text(r.get(k))[:40]
    return out | {"imo": int(num("imo", 0, 2**30, 0)), "type": int(num("type", 0, 10, 0)), "length": num("length", 0, 1022, 0), "beam": num("beam", 0, 126, 0), "draught": num("draught", 0, 25.5, 0)}


def _dims(d):
    d = d or {}
    return (d.get("A") or 0) + (d.get("B") or 0), (d.get("C") or 0) + (d.get("D") or 0)


def parse(msg: dict, now: float | None = None) -> dict | None:
    """Normalise one message to {kind: pos|static, mmsi, ts, ...}; None if unusable."""
    kind, meta = msg.get("MessageType"), msg.get("MetaData") or {}
    body = (msg.get("Message") or {}).get(kind)
    if kind not in MESSAGES or not body:
        return None
    mmsi = meta.get("MMSI") or body.get("UserID") or 0
    ship = 200_000_000 <= mmsi <= 799_999_999
    if not ship and mmsi // 1_000_000 not in (970, 972, 974):   # vessels and distress devices only
        return None
    out = {"mmsi": mmsi, "ts": int(now or time.time()), "name": _text(meta.get("ShipName"))}

    if kind == "ShipStaticData":
        length, beam = _dims(body.get("Dimension"))
        e = body.get("Eta") or {}
        eta = f"{e['Month']:02d}-{e['Day']:02d} {e.get('Hour', 0) % 24:02d}:{e.get('Minute', 0) % 60:02d}" if e.get("Month") and e.get("Day") else ""
        return out | {"kind": "static", "klass": "A", "name": _text(body.get("Name")) or out["name"], "imo": body.get("ImoNumber") or 0,
                      "callsign": _text(body.get("CallSign")), "type": vessel_type(body.get("Type")), "length": length, "beam": beam,
                      "draught": body.get("MaximumStaticDraught") or 0, "dest": _text(body.get("Destination")), "eta": eta}
    if kind == "StaticDataReport":
        a, b = body.get("ReportA") or {}, body.get("ReportB") or {}
        length, beam = _dims(b.get("Dimension"))
        return out | {"kind": "static", "klass": "B", "name": _text(a.get("Name")) or out["name"], "callsign": _text(b.get("CallSign")),
                      "type": vessel_type(b.get("ShipType")), "length": length, "beam": beam}

    lat, lon = body.get("Latitude"), body.get("Longitude")
    if lat is None or lon is None or abs(lat) > 90 or abs(lon) > 180 or (lat == 0 and lon == 0):
        return None
    sog, cog, hdg = body.get("Sog"), body.get("Cog"), body.get("TrueHeading")
    return out | {"kind": "pos", "klass": "B" if "ClassB" in kind else "A", "lat": lat, "lon": lon,
                  "sog": sog if sog is not None and sog < 102 else None, "cog": cog if cog is not None and cog < 360 else None,
                  "hdg": hdg if hdg is not None and hdg < 360 else None, "nav": body.get("NavigationalStatus")}
