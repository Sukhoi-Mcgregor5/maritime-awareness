"""Geometry helpers and the pre-computed shoreline / cable rasters (built by tools/build_ref.py)."""

import json
import zlib
from functools import lru_cache
from math import asin, cos, radians, sin, sqrt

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
