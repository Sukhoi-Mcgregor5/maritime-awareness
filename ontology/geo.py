"""Geometry helpers and the pre-computed shoreline / cable rasters (built by tools/build_ref.py)."""

import json
import zlib
from functools import lru_cache
from math import asin, atan2, cos, degrees, radians, sin, sqrt

from config import ROOT

DATA = ROOT / "data"
_SHORE = zlib.decompress((DATA / "shore.bin.z").read_bytes())       # uint8 NM to land, 0.1 deg, 250 = far
_CABLE = zlib.decompress((DATA / "cablemask.bin.z").read_bytes())   # 1 bit, 0.05 deg


def nm(lat1, lon1, lat2, lon2) -> float:
    a = sin(radians(lat2 - lat1) / 2) ** 2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(radians(lon2 - lon1) / 2) ** 2
    return 6880.13 * asin(min(1.0, sqrt(a)))


def dead_reckon(lat, lon, cog, dist_nm):
    la = max(-89.9, min(89.9, lat + dist_nm / 60 * cos(radians(cog))))
    lo = lon + dist_nm / 60 * sin(radians(cog)) / max(0.05, cos(radians(lat)))
    return la, (lo + 180) % 360 - 180


def shore_nm(lat, lon) -> int:
    """Distance to the nearest land in NM (0 on land or within the cell, 250 = 250 or more)."""
    r, c = min(1799, max(0, int((90 - lat) * 10))), int((lon + 180) * 10) % 3600
    return _SHORE[r * 3600 + c]


def on_cable(lat, lon) -> bool:
    r, c = min(3599, max(0, int((90 - lat) * 20))), int((lon + 180) * 20) % 7200
    return bool(_CABLE[r * 900 + (c >> 3)] & (0x80 >> (c & 7)))


def nearest_cable(lat, lon):
    """(name, NM) of the closest charted cable route. Reads the file: call it only when raising an alert."""
    best = ("", 1e9)
    k = cos(radians(lat))
    for f in json.loads((DATA / "cables.json").read_text())["features"]:
        for line in f["geometry"]["coordinates"]:
            for (x1, y1), (x2, y2) in zip(line, line[1:]):
                ax, ay, bx, by = (x1 - lon) * k, y1 - lat, (x2 - lon) * k, y2 - lat
                dx, dy = bx - ax, by - ay
                t = max(0, min(1, -(ax * dx + ay * dy) / ((dx * dx + dy * dy) or 1)))
                d = 60 * sqrt((ax + t * dx) ** 2 + (ay + t * dy) ** 2)
                if d < best[1]: best = (f["properties"]["name"], d)
    return best


def cables_near(track, reach=.1):
    """[(name, closest NM, times crossed)] of charted cables near a track [(ts, lat, lon, ...)]. Reads the file, like nearest_cable."""
    la, lo = [p[1] for p in track], [p[2] for p in track]
    s, n, w, e, k = min(la) - reach, max(la) + reach, min(lo) - 2 * reach, max(lo) + 2 * reach, cos(radians(la[0]))
    side = lambda a, b, p: (b[0] - a[0]) * (p[1] - a[1]) - (b[1] - a[1]) * (p[0] - a[0])
    pts, out = [(p[2], p[1]) for p in track], []
    for f in json.loads((DATA / "cables.json").read_text())["features"]:
        best, hits = 1e9, 0
        for line in f["geometry"]["coordinates"]:
            for a, b in zip(line, line[1:]):
                if max(a[0], b[0]) < w or min(a[0], b[0]) > e or max(a[1], b[1]) < s or min(a[1], b[1]) > n: continue
                dx, dy = (b[0] - a[0]) * k, b[1] - a[1]
                for x, y in pts:
                    t = max(0, min(1, ((x - a[0]) * k * dx + (y - a[1]) * dy) / ((dx * dx + dy * dy) or 1)))
                    best = min(best, 60 * sqrt(((x - a[0]) * k - t * dx) ** 2 + (y - a[1] - t * dy) ** 2))
                hits += sum(side(a, b, p) * side(a, b, q) < 0 and side(p, q, a) * side(p, q, b) < 0 for p, q in zip(pts, pts[1:]))
        if best < 60 * reach: out.append((f["properties"]["name"], best, hits))
    return out


def thin(track, step=.4):
    """The shape of a track without the wobble of a ship at rest: points at least `step` NM apart, plus the last."""
    out = track[:1]
    for p in track[1:]:
        if nm(*out[-1][1:3], *p[1:3]) >= step: out.append(p)
    return out + track[-1:] if track and out[-1] is not track[-1] else out


def bearing(a, b) -> float:
    """Course from (lat, lon) a to b over the short distances used here."""
    return degrees(atan2((b[1] - a[1]) * cos(radians(a[0])), b[0] - a[0])) % 360


def reversals(track) -> int:
    """How often a thinned track turned back on itself (more than 120 degrees)."""
    c = [bearing(a[1:3], b[1:3]) for a, b in zip(track, track[1:])]
    n, was = 0, c[0] if c else 0
    for x in c[1:]:
        if abs((x - was + 180) % 360 - 180) > 120: n += 1; was = x
        elif abs((x - was + 180) % 360 - 180) < 45: was = x
    return n


@lru_cache(1)
def ports():
    return json.loads((DATA / "ports.json").read_text())


def nearest_port(lat, lon):
    k = cos(radians(lat))
    p = min(ports(), key=lambda p: (p[1] - lat) ** 2 + ((p[2] - lon) * k) ** 2)
    return p[0], round(nm(lat, lon, p[1], p[2]), 1)


def in_box(lat, lon, box) -> bool:
    s, w, n, e = box
    return s <= lat <= n and (w <= lon <= e if w <= e else lon >= w or lon <= e)


def in_polygon(lat, lon, ring) -> bool:
    """ring: [[lon, lat], ...]"""
    inside, j = False, len(ring) - 1
    for i in range(len(ring)):
        xi, yi = ring[i]; xj, yj = ring[j]
        if (yi > lat) != (yj > lat) and lon < (xj - xi) * (lat - yi) / (yj - yi) + xi: inside = not inside
        j = i
    return inside
